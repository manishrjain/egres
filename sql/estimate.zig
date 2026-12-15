// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! Row estimates for a plan: how many of a table's rows a WHERE keeps,
//! read off the table's statistics (stats.TableStats) the way Postgres
//! reads pg_stats. A term the statistics can answer is a bare column
//! against a constant: an equality from the common values, a range
//! from the histogram, a NULL test from the NULL fraction, a boolean
//! test from the common values too. A constant outside the column's
//! bounds matches nothing, and an equality on a unique column one row,
//! statistics or not. Any other term takes Postgres's default. AND
//! multiplies, except that two bounds on one column are one interval;
//! OR adds less the overlap, NOT complements: independence assumed, as
//! Postgres does without extended statistics.

const std = @import("std");
const utils = @import("utils");
const String = utils.String;
const zdb = @import("zdb");
const sketch = zdb.sketch;
const _expr = @import("expr.zig");
const _key = @import("key.zig");
const _parse = @import("parse.zig");
const _pred = @import("pred.zig");
const _stats = @import("stats.zig");
const _table = @import("table.zig");
const _value = @import("value.zig");

const Pred = _pred.Pred;
const ColumnStats = _stats.ColumnStats;
const TableStats = _stats.TableStats;
const Table = _table.Table;

const log = std.log.scoped(.sql_estimate);

/// Postgres's selectivity of a term its statistics cannot answer: an
/// equality, an inequality, both bounds of a range on one column (its
/// DEFAULT_RANGE_INEQ_SEL: a range is far tighter than either bound),
/// a NULL test (DEFAULT_UNK_SEL), and anything else.
pub const default_eq_sel: f64 = 0.005;
pub const default_ineq_sel: f64 = 1.0 / 3.0;
pub const default_range_sel: f64 = 0.005;
/// A LIKE pattern, Postgres's DEFAULT_MATCH_SEL: no statistic reads
/// a pattern yet.
pub const default_like_sel: f64 = 0.005;
pub const default_null_sel: f64 = 0.005;
pub const default_sel: f64 = 0.5;

/// Rows of `tbl` that `pred` keeps (null: every row), off `tstats`. At
/// least 1 while the table has rows, as Postgres clamps, so a plan's
/// costs never divide by zero; 0 only for a table with no rows.
pub fn rows(
    arloc: std.mem.Allocator,
    tbl: *const Table,
    tstats: *const TableStats,
    pred: ?*const Pred,
) !u64 {
    if (tstats.rows_live == 0) return 0;

    const p = pred orelse return tstats.rows_live;
    const sel = try selectivity(arloc, tbl, tstats, p);
    const est = @as(f64, @floatFromInt(tstats.rows_live)) * sel;
    return @max(1, @as(u64, @intFromFloat(@round(est))));
}

/// The share of the table's rows `pred` keeps, in [0, 1].
pub fn selectivity(
    arloc: std.mem.Allocator,
    tbl: *const Table,
    tstats: *const TableStats,
    pred: *const Pred,
) error{OutOfMemory}!f64 {
    const est = Estimator{ .arloc = arloc, .tbl = tbl, .tstats = tstats };
    return est.selectivity(pred);
}

const Estimator = struct {
    arloc: std.mem.Allocator,
    tbl: *const Table,
    tstats: *const TableStats,

    const Error = error{OutOfMemory};

    fn selectivity(self: Estimator, pred: *const Pred) Error!f64 {
        const sel: f64 = switch (pred.*) {
            .never => 0,
            .not => |child| 1 - try self.selectivity(child),
            .and_ => |kids| try self.andSel(kids),
            .or_ => |kids| blk: {
                var s: f64 = 0;
                for (kids) |*kid| {
                    const k = try self.selectivity(kid);
                    s = s + k - s * k;
                }
                break :blk s;
            },
            .is_null => |t| self.nullTestSel(t),
            .bool_test => |t| try self.boolTestSel(t),
            .cmp => |c| try self.cmpSel(c),
            .like => |l| if (l.negate)
                1 - default_like_sel
            else
                default_like_sel,
        };
        return std.math.clamp(sel, 0, 1);
    }

    /// The terms multiply as independent, except the bounds of a range
    /// on one column, which read as one interval off the histogram:
    /// `a > 5 AND a < 10` is the rows between, not a third of a third
    /// (Postgres pairs them in clauselist_selectivity). As the planner
    /// does with its index ranges, every bound is a range open on the
    /// other side and the AND intersects them per column.
    fn andSel(self: Estimator, kids: []const Pred) Error!f64 {
        var ranges: std.ArrayList(Range) = .empty;
        var s: f64 = 1;
        for (kids) |*kid| {
            const r = if (kid.* == .cmp) try self.rangeOf(kid.cmp) else null;
            const range = r orelse {
                s *= try self.selectivity(kid);
                continue;
            };
            for (ranges.items) |*have| {
                if (have.column_id == range.column_id) {
                    have.intersect(range);
                    break;
                }
            } else try ranges.append(self.arloc, range);
        }
        for (ranges.items) |r| s *= rangeSel(r);
        return s;
    }

    /// One end of a range on a column: `cut` as the statistics hold a
    /// cell, and whether the rows at it are kept.
    const Bound = struct {
        cut: String,
        inclusive: bool,
    };

    /// The bounds on one column, a side null when open, as kv.KeyRange
    /// has them: `[lo, hi]` less the ends a bound excludes.
    const Range = struct {
        column_id: u32,
        cs: ?ColumnStats,
        lo: ?Bound = null,
        hi: ?Bound = null,

        /// Tighten to the overlap with `other`, as KeyRange.intersect
        /// does: the larger low bound and the smaller high bound, and
        /// at the same cut the one that drops the rows at it.
        fn intersect(self: *Range, other: Range) void {
            if (other.lo) |b| {
                self.lo = if (self.lo) |have| tighterLo(have, b) else b;
            }
            if (other.hi) |b| {
                self.hi = if (self.hi) |have| tighterHi(have, b) else b;
            }
        }

        fn tighterLo(a: Bound, b: Bound) Bound {
            return switch (std.mem.order(u8, a.cut, b.cut)) {
                .gt => a,
                .lt => b,
                .eq => if (a.inclusive) b else a,
            };
        }

        fn tighterHi(a: Bound, b: Bound) Bound {
            return switch (std.mem.order(u8, a.cut, b.cut)) {
                .lt => a,
                .gt => b,
                .eq => if (a.inclusive) b else a,
            };
        }
    };

    /// `column <op> constant` with an inequality as a range on the
    /// column, open on the other side; null for every other comparison,
    /// and for a constant the statistics cannot compare.
    fn rangeOf(self: Estimator, c: Pred.Cmp) Error!?Range {
        const col = switch (c.lhs.*) {
            .column => |at| at.col,
            else => return null,
        };
        const v = switch (c.rhs.*) {
            .value => |v| v,
            else => return null,
        };
        if (v == .null_value) return null;

        const cut = try self.cutOf(v) orelse return null;
        const bound = Bound{
            .cut = cut,
            .inclusive = c.op == .le or c.op == .ge,
        };
        var range = Range{
            .column_id = col.column_id,
            .cs = _stats.column(self.tstats.*, col.column_id),
        };
        switch (c.op) {
            .lt, .le => range.hi = bound,
            .gt, .ge => range.lo = bound,
            .eq, .same, .ne, .differs => return null,
        }
        return range;
    }

    /// `v` as a cell of the statistics: its index key, cut as the
    /// sink cuts (stats.cell_cut). Null for a value with no key.
    fn cutOf(self: Estimator, v: _value.Value) Error!?String {
        const key = _key.encodeIndexKey(self.arloc, v, null) catch |err|
            switch (err) {
                error.Unencodable => return null,
                error.OutOfMemory => return error.OutOfMemory,
            };
        return key[0..@min(key.len, _stats.cell_cut)];
    }

    fn nullTestSel(self: Estimator, t: Pred.NullTest) f64 {
        const nulls: f64 = switch (t.node.*) {
            .column => |at| blk: {
                const cs = _stats.column(self.tstats.*, at.col.column_id) orelse
                    break :blk default_null_sel;
                break :blk _stats.nullFrac(cs);
            },
            else => default_null_sel,
        };
        return if (t.negate) 1 - nulls else nulls;
    }

    /// IS [NOT] TRUE / FALSE / UNKNOWN on a bare column: UNKNOWN is the
    /// NULL fraction, TRUE and FALSE the rows at that value (Postgres's
    /// booltestsel reads the same off its common values). The negation
    /// keeps the NULL rows, as IS NOT TRUE does.
    fn boolTestSel(self: Estimator, t: Pred.BoolTest) Error!f64 {
        const sel: f64 = blk: {
            const col = switch (t.node.*) {
                .column => |at| at.col,
                else => break :blk default_sel,
            };
            const cs = _stats.column(self.tstats.*, col.column_id) orelse
                break :blk default_sel;
            const total = cs.rows + cs.null_rows;
            if (total == 0) break :blk default_sel;
            if (t.is == .unknown) break :blk _stats.nullFrac(cs);

            const cut = try self.cutOf(.{ .bool_ = t.is == .true_ }) orelse
                break :blk default_sel;
            break :blk rowsAt(cs, cut) / @as(f64, @floatFromInt(total));
        };
        return if (t.negate) 1 - sel else sel;
    }

    /// `column op constant`, the shape bind leaves a comparison in (the
    /// column on the left). The fractions are over every row the
    /// column's statistics saw, NULLs included, so a value comparison
    /// already leaves the NULL rows out.
    fn cmpSel(self: Estimator, c: Pred.Cmp) Error!f64 {
        const col = switch (c.lhs.*) {
            .column => |at| at.col,
            else => return defaultFor(c.op),
        };
        const v = switch (c.rhs.*) {
            .value => |v| v,
            else => return defaultFor(c.op),
        };
        const cs_opt = _stats.column(self.tstats.*, col.column_id);
        if (v == .null_value) {
            // `a = NULL` is never true; only IS [NOT] DISTINCT FROM NULL
            // decides on the NULL rows.
            const nulls: f64 = if (cs_opt) |cs|
                _stats.nullFrac(cs)
            else
                default_null_sel;
            return switch (c.op) {
                .same => nulls,
                .differs => 1 - nulls,
                else => 0,
            };
        }
        // A unique column holds a value once: one row of the table,
        // whatever the statistics say or whether there are any
        // (Postgres's var_eq_const, off a unique index).
        if (try self.isUnique(col)) {
            const nulls = if (cs_opt) |cs| _stats.nullFrac(cs) else 0;
            const live = @max(1, self.tstats.rows_live);
            const one = 1 / @as(f64, @floatFromInt(live));
            switch (c.op) {
                .eq, .same => return one,
                .ne => return 1 - one - nulls,
                .differs => return 1 - one,
                .lt, .le, .gt, .ge => {},
            }
        }
        if (try self.rangeOf(c)) |r| return rangeSel(r);
        const cs = cs_opt orelse return defaultFor(c.op);
        const total = cs.rows + cs.null_rows;
        if (total == 0) return defaultFor(c.op);

        const total_f: f64 = @floatFromInt(total);
        const cut = try self.cutOf(v) orelse return defaultFor(c.op);
        const rows_f: f64 = @floatFromInt(cs.rows);
        return switch (c.op) {
            .eq, .same => rowsAt(cs, cut) / total_f,
            .ne => (rows_f - rowsAt(cs, cut)) / total_f,
            .differs => (total_f - rowsAt(cs, cut)) / total_f,
            // An inequality is a range, or had no key to compare.
            .lt, .le, .gt, .ge => unreachable,
        };
    }

    /// Whether a built unique index keys `col`: the primary key's or a
    /// UNIQUE one.
    fn isUnique(self: Estimator, col: *const _table.Column) Error!bool {
        const unique = try self.tbl.uniqueIndexes(self.arloc, col);
        return unique.len > 0;
    }
};

fn defaultFor(op: _parse.CmpOp) f64 {
    return switch (op) {
        .eq, .same => default_eq_sel,
        .ne, .differs => 1 - default_eq_sel,
        .lt, .le, .gt, .ge => default_ineq_sel,
    };
}

/// The share of the rows a range keeps: those below its high bound
/// less those its low bound excludes, both off the one histogram, so a
/// side left open takes nothing off. Where the statistics cannot place
/// a side, a range with both sides takes the range default and one
/// side the inequality default, as Postgres does when either side had
/// to.
fn rangeSel(r: Estimator.Range) f64 {
    const both = r.lo != null and r.hi != null;
    const fallback = if (both) default_range_sel else default_ineq_sel;
    const cs = r.cs orelse return fallback;
    const total = cs.rows + cs.null_rows;
    if (total == 0) return fallback;

    const rows_f: f64 = @floatFromInt(cs.rows);
    const under_hi = if (r.hi) |hi|
        _stats.rowsBelow(cs, hi.cut, hi.inclusive) orelse return fallback
    else
        rows_f;
    const under_lo = if (r.lo) |lo|
        _stats.rowsBelow(cs, lo.cut, !lo.inclusive) orelse return fallback
    else
        0;
    return @max(0, under_hi - under_lo) / @as(f64, @floatFromInt(total));
}

/// `stats.rowsAt`, with Postgres's default share of the rows where the
/// column has no distinct count to divide by.
fn rowsAt(cs: ColumnStats, cut: String) f64 {
    const total: f64 = @floatFromInt(cs.rows + cs.null_rows);
    return _stats.rowsAt(cs, cut) orelse default_eq_sel * total;
}
