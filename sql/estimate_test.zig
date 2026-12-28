// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const testing = std.testing;
const sql = @import("sql");
const zdb = @import("zdb");

const Node = sql.expr.Node;
const Pred = sql.pred.Pred;
const Point = zdb.sketch.Point;
const TableStats = sql.stats.TableStats;
const Value = sql.Value;

/// The table's columns, a `var` so the table can hold the slice; the
/// nodes point into it, as bind's do.
var columns = [_]sql.table.Column{
    column(1, "a", .int4),
    // No statistics: the defaults.
    column(2, "b", .int4),
    // Bounds but no histogram: under the gate.
    column(3, "c", .int4),
    column(4, "d", .bool_),
    // The primary key, with no statistics yet.
    .{
        .column_id = 5,
        .pos = 4,
        .name = "id",
        .ty = .int4,
        .pkey_position = 0,
    },
};

fn column(id: u32, name: []const u8, ty: sql.value.Type) sql.table.Column {
    return .{
        .column_id = id,
        .pos = @intCast(id - 1),
        .name = name,
        .ty = ty,
        .pkey_position = null,
    };
}
const col_a = &columns[0];
const col_b = &columns[1];
const col_c = &columns[2];
const col_d = &columns[3];
const col_id = &columns[4];
var indexes = [_]sql.table.Index{
    .{ .index_table_id = 17, .unique = true, .valid_ts = 10, .column = col_id },
};

/// 10,000 rows. `a`: 9,000 with a value and 1,000 NULL, 100 distinct,
/// 3 in 900 rows and 10 in 450, a histogram with a boundary every 10
/// up to 100 and 900 rows per bucket. `c`: 9,000 rows between 1 and
/// 100, no histogram. `d`: 6,000 true, 3,000 false, 1,000 NULL, true
/// the one common value.
const Fixture = struct {
    arena: std.heap.ArenaAllocator,
    tbl: sql.table.Table,
    stats: TableStats,

    fn setup(alloc: std.mem.Allocator) !Fixture {
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const arloc = arena.allocator();

        const logical = [_]sql.schema.LogicalColumn{
            .{ .column_id = 1, .name = "a", .ty = .int4 },
            .{ .column_id = 2, .name = "b", .ty = .int4 },
            .{ .column_id = 3, .name = "c", .ty = .int4 },
            .{ .column_id = 4, .name = "d", .ty = .bool_ },
            .{ .column_id = 5, .name = "id", .ty = .int4 },
        };
        const ps = try sql.schema.compile(
            arloc,
            .{ .columns = &logical, .current_version = 1 },
            1,
        );

        const hist = try arloc.alloc(Point, 10);
        for (hist, 1..) |*p, i| {
            p.* = .{
                .key = try encoded(arloc, .{ .int4 = @intCast(i * 10) }),
                .count = @intCast(i * 900),
            };
        }
        const common = try arloc.alloc(Point, 2);
        common[0] = .{
            .key = try encoded(arloc, .{ .int4 = 3 }),
            .count = 900,
        };
        common[1] = .{
            .key = try encoded(arloc, .{ .int4 = 10 }),
            .count = 450,
        };
        const true_common = try arloc.alloc(Point, 1);
        true_common[0] = .{
            .key = try encoded(arloc, .{ .bool_ = true }),
            .count = 6000,
        };

        // The record as zdb's merge leaves it: `a`, `c`, `d` in that
        // order, so a test can reach `a` as the first.
        const column_stats = try arloc.alloc(sql.stats.ColumnStats, 3);
        column_stats[0] = .{
            .column_id = col_a.column_id,
            .rows = 9000,
            .null_rows = 1000,
            .ndistinct = 100,
            .min = try encoded(arloc, .{ .int4 = 1 }),
            .max = try encoded(arloc, .{ .int4 = 100 }),
            .hist = hist,
            .common_values = common,
        };
        column_stats[1] = .{
            .column_id = col_c.column_id,
            .rows = 9000,
            .null_rows = 1000,
            .ndistinct = 100,
            .min = try encoded(arloc, .{ .int4 = 1 }),
            .max = try encoded(arloc, .{ .int4 = 100 }),
        };
        column_stats[2] = .{
            .column_id = col_d.column_id,
            .rows = 9000,
            .null_rows = 1000,
            .ndistinct = 2,
            .min = try encoded(arloc, .{ .bool_ = false }),
            .max = try encoded(arloc, .{ .bool_ = true }),
            .common_values = true_common,
        };
        const stats = TableStats{
            .rows_live = 10000,
            .tree_bytes = 400_000,
            .as_of_ts = 1,
            .sst = .{
                .state_keys = 10000,
                .value_bytes = 320_000,
                .rows = .{ .column_stats = column_stats },
            },
        };
        // Before `arena` is copied into the fixture: a block the arena
        // takes after that is one the copy never frees.
        const logical_columns = try arloc.dupe(
            sql.schema.LogicalColumn,
            &logical,
        );
        return .{
            .arena = arena,
            .tbl = .{
                .name = "t",
                .key = .{ .namespace = 1, .table_id = 1 },
                .columns = &columns,
                .indexes = &indexes,
                .ps = ps,
                .version = 1,
                .logical = .{
                    .columns = logical_columns,
                    .current_version = 1,
                },
                .arena = std.heap.ArenaAllocator.init(alloc),
            },
            .stats = stats,
        };
    }

    fn teardown(self: *Fixture) void {
        self.tbl.deinit();
        self.arena.deinit();
    }

    fn rows(self: *Fixture, pred: ?*const Pred) !u64 {
        return sql.estimate.rows(
            self.arena.allocator(),
            &self.tbl,
            &self.stats,
            pred,
        );
    }

    fn sel(self: *Fixture, pred: *const Pred) !f64 {
        return sql.estimate.selectivity(
            self.arena.allocator(),
            &self.tbl,
            &self.stats,
            pred,
        );
    }
};

fn encoded(arloc: std.mem.Allocator, v: Value) ![]u8 {
    return sql.key.encodeIndexKey(arloc, v, null);
}

/// `col op v` as bind leaves it: the column on the left.
fn cmp(
    arloc: std.mem.Allocator,
    col: *const sql.table.Column,
    op: sql.parse.CmpOp,
    v: Value,
) !Pred {
    const lhs = try arloc.create(Node);
    lhs.* = .{ .column = .{ .slot = 0, .col = col } };
    const rhs = try arloc.create(Node);
    rhs.* = .{ .value = v };
    return .{ .cmp = .{ .lhs = lhs, .op = op, .rhs = rhs } };
}

fn isNull(
    arloc: std.mem.Allocator,
    col: *const sql.table.Column,
    negate: bool,
) !Pred {
    const node = try arloc.create(Node);
    node.* = .{ .column = .{ .slot = 0, .col = col } };
    return .{ .is_null = .{ .node = node, .negate = negate } };
}

fn boolTest(
    arloc: std.mem.Allocator,
    col: *const sql.table.Column,
    is: sql.parse.Where.BoolIs,
    negate: bool,
) !Pred {
    const node = try arloc.create(Node);
    node.* = .{ .column = .{ .slot = 0, .col = col } };
    return .{ .bool_test = .{ .node = node, .is = is, .negate = negate } };
}

/// `AND` of `terms`, copied so a test can reuse them.
fn andOf(arloc: std.mem.Allocator, terms: []const Pred) !Pred {
    return .{ .and_ = try arloc.dupe(Pred, terms) };
}

test "sql.estimate: no predicate is every row, none for an empty table" {
    var fx = try Fixture.setup(testing.allocator);
    defer fx.teardown();
    try testing.expectEqual(@as(u64, 10000), try fx.rows(null));

    fx.stats.rows_live = 0;
    const p = try cmp(fx.arena.allocator(), col_a, .eq, .{ .int4 = 3 });
    try testing.expectEqual(@as(u64, 0), try fx.rows(&p));
}

test "sql.estimate: equality from the common values, else an even share" {
    var fx = try Fixture.setup(testing.allocator);
    defer fx.teardown();
    const arloc = fx.arena.allocator();

    const hit = try cmp(arloc, col_a, .eq, .{ .int4 = 3 });
    try testing.expectEqual(@as(u64, 900), try fx.rows(&hit));
    // 9000 - 1350 rows over 100 - 2 values.
    const miss = try cmp(arloc, col_a, .eq, .{ .int4 = 5 });
    try testing.expectEqual(@as(u64, 78), try fx.rows(&miss));
    // <> leaves the NULL rows out; IS DISTINCT FROM keeps them.
    const ne = try cmp(arloc, col_a, .ne, .{ .int4 = 3 });
    try testing.expectEqual(@as(u64, 8100), try fx.rows(&ne));
    const differs = try cmp(arloc, col_a, .differs, .{ .int4 = 3 });
    try testing.expectEqual(@as(u64, 9100), try fx.rows(&differs));
}

test "sql.estimate: an uncommon value weighs at most the lightest common" {
    var fx = try Fixture.setup(testing.allocator);
    defer fx.teardown();
    const arloc = fx.arena.allocator();

    // 7650 rows over 8 values would be 956 each, past 10's 450.
    fx.stats.sst.?.rows.?.column_stats[0].ndistinct = 10;
    const miss = try cmp(arloc, col_a, .eq, .{ .int4 = 5 });
    try testing.expectEqual(@as(u64, 450), try fx.rows(&miss));
}

test "sql.estimate: ranges from the histogram" {
    var fx = try Fixture.setup(testing.allocator);
    defer fx.teardown();
    const arloc = fx.arena.allocator();

    // On a boundary: exact, less the value's own share (78) for `<`.
    // Inside a bucket: its share by distance, 5 of 10 between 20 and
    // 30, and 4 of 9 of the first bucket from the minimum 1 to 10.
    // Past the last: nothing, clamped to one row.
    const on = try cmp(arloc, col_a, .lt, .{ .int4 = 20 });
    try testing.expectEqual(@as(u64, 1722), try fx.rows(&on));
    const inside = try cmp(arloc, col_a, .le, .{ .int4 = 25 });
    try testing.expectEqual(@as(u64, 2250), try fx.rows(&inside));
    const low = try cmp(arloc, col_a, .lt, .{ .int4 = 5 });
    try testing.expectEqual(@as(u64, 322), try fx.rows(&low));
    const above = try cmp(arloc, col_a, .gt, .{ .int4 = 25 });
    try testing.expectEqual(@as(u64, 6750), try fx.rows(&above));
    const past = try cmp(arloc, col_a, .ge, .{ .int4 = 200 });
    try testing.expectEqual(@as(u64, 1), try fx.rows(&past));
}

test "sql.estimate: < and <= differ by the rows at the constant" {
    var fx = try Fixture.setup(testing.allocator);
    defer fx.teardown();
    const arloc = fx.arena.allocator();

    // 10 is a boundary at 900 rows and a common value in 450 of them.
    const le = try cmp(arloc, col_a, .le, .{ .int4 = 10 });
    try testing.expectEqual(@as(u64, 900), try fx.rows(&le));
    const lt = try cmp(arloc, col_a, .lt, .{ .int4 = 10 });
    try testing.expectEqual(@as(u64, 450), try fx.rows(&lt));
    const ge = try cmp(arloc, col_a, .ge, .{ .int4 = 10 });
    try testing.expectEqual(@as(u64, 8550), try fx.rows(&ge));
    const gt = try cmp(arloc, col_a, .gt, .{ .int4 = 10 });
    try testing.expectEqual(@as(u64, 8100), try fx.rows(&gt));
}

test "sql.estimate: a constant outside the bounds matches no row" {
    var fx = try Fixture.setup(testing.allocator);
    defer fx.teardown();
    const arloc = fx.arena.allocator();

    // With a histogram and without one alike; `rows` clamps to 1.
    const high = try cmp(arloc, col_a, .eq, .{ .int4 = 500 });
    try testing.expectEqual(@as(f64, 0), try fx.sel(&high));
    const low = try cmp(arloc, col_a, .eq, .{ .int4 = 0 });
    try testing.expectEqual(@as(f64, 0), try fx.sel(&low));
    const below = try cmp(arloc, col_a, .lt, .{ .int4 = 0 });
    try testing.expectEqual(@as(f64, 0), try fx.sel(&below));
    const above = try cmp(arloc, col_a, .gt, .{ .int4 = 100 });
    try testing.expectEqual(@as(f64, 0), try fx.sel(&above));
    const no_hist = try cmp(arloc, col_c, .eq, .{ .int4 = 500 });
    try testing.expectEqual(@as(f64, 0), try fx.sel(&no_hist));
    // At the maximum itself: the value's share, and everything below.
    const at_max = try cmp(arloc, col_a, .ge, .{ .int4 = 100 });
    try testing.expectEqual(@as(u64, 78), try fx.rows(&at_max));
    const to_max = try cmp(arloc, col_a, .le, .{ .int4 = 100 });
    try testing.expectEqual(@as(u64, 9000), try fx.rows(&to_max));
}

test "sql.estimate: two bounds on one column are an interval" {
    var fx = try Fixture.setup(testing.allocator);
    defer fx.teardown();
    const arloc = fx.arena.allocator();

    // 4422 at or below 50 less 1800 at or below 20; the product of
    // the two bounds would say 3184.
    const open = try andOf(arloc, &.{
        try cmp(arloc, col_a, .gt, .{ .int4 = 20 }),
        try cmp(arloc, col_a, .lt, .{ .int4 = 50 }),
    });
    try testing.expectEqual(@as(u64, 2622), try fx.rows(&open));
    // BETWEEN keeps the rows at both ends.
    const closed = try andOf(arloc, &.{
        try cmp(arloc, col_a, .ge, .{ .int4 = 20 }),
        try cmp(arloc, col_a, .le, .{ .int4 = 50 }),
    });
    try testing.expectEqual(@as(u64, 2778), try fx.rows(&closed));
    // Two lower bounds: the tighter one.
    const tighter = try andOf(arloc, &.{
        try cmp(arloc, col_a, .gt, .{ .int4 = 20 }),
        try cmp(arloc, col_a, .gt, .{ .int4 = 40 }),
        try cmp(arloc, col_a, .lt, .{ .int4 = 50 }),
    });
    try testing.expectEqual(@as(u64, 822), try fx.rows(&tighter));
    // Bounds that cross keep nothing.
    const crossed = try andOf(arloc, &.{
        try cmp(arloc, col_a, .gt, .{ .int4 = 50 }),
        try cmp(arloc, col_a, .lt, .{ .int4 = 20 }),
    });
    try testing.expectEqual(@as(f64, 0), try fx.sel(&crossed));
    // The other terms still multiply in.
    const with_null = try andOf(arloc, &.{
        try cmp(arloc, col_a, .gt, .{ .int4 = 20 }),
        try cmp(arloc, col_a, .lt, .{ .int4 = 50 }),
        try isNull(arloc, col_a, false),
    });
    try testing.expectEqual(@as(u64, 262), try fx.rows(&with_null));
    // One bound in an AND reads as the bound alone.
    const one_bound = try andOf(arloc, &.{
        try cmp(arloc, col_a, .lt, .{ .int4 = 20 }),
        try isNull(arloc, col_a, false),
    });
    try testing.expectEqual(@as(u64, 172), try fx.rows(&one_bound));
    // Without statistics a pair takes the range default, a single
    // bound the inequality default.
    const no_stats = try andOf(arloc, &.{
        try cmp(arloc, col_b, .gt, .{ .int4 = 5 }),
        try cmp(arloc, col_b, .lt, .{ .int4 = 10 }),
    });
    try testing.expectEqual(@as(u64, 50), try fx.rows(&no_stats));
    const no_stats_one = try andOf(arloc, &.{
        try cmp(arloc, col_b, .gt, .{ .int4 = 5 }),
        try cmp(arloc, col_a, .eq, .{ .int4 = 3 }),
    });
    try testing.expectEqual(@as(u64, 300), try fx.rows(&no_stats_one));
}

test "sql.estimate: an equality on a unique column is one row" {
    var fx = try Fixture.setup(testing.allocator);
    defer fx.teardown();
    const arloc = fx.arena.allocator();

    // No statistics for `id`: the default would say 50 rows.
    const eq = try cmp(arloc, col_id, .eq, .{ .int4 = 5 });
    try testing.expectApproxEqAbs(@as(f64, 0.0001), try fx.sel(&eq), 1e-12);
    try testing.expectEqual(@as(u64, 1), try fx.rows(&eq));
    const ne = try cmp(arloc, col_id, .ne, .{ .int4 = 5 });
    try testing.expectEqual(@as(u64, 9999), try fx.rows(&ne));
    // `id = NULL` never holds; a range on it takes the default.
    const eq_null = try cmp(arloc, col_id, .eq, .null_value);
    try testing.expectEqual(@as(f64, 0), try fx.sel(&eq_null));
    const gt = try cmp(arloc, col_id, .gt, .{ .int4 = 5 });
    try testing.expectEqual(@as(u64, 3333), try fx.rows(&gt));
}

test "sql.estimate: NULL tests from the NULL fraction" {
    var fx = try Fixture.setup(testing.allocator);
    defer fx.teardown();
    const arloc = fx.arena.allocator();

    const nulls = try isNull(arloc, col_a, false);
    try testing.expectEqual(@as(u64, 1000), try fx.rows(&nulls));
    const values = try isNull(arloc, col_a, true);
    try testing.expectEqual(@as(u64, 9000), try fx.rows(&values));
    // `a = NULL` never holds; IS NOT DISTINCT FROM NULL is IS NULL.
    const eq_null = try cmp(arloc, col_a, .eq, .null_value);
    try testing.expectEqual(@as(u64, 1), try fx.rows(&eq_null));
    const same_null = try cmp(arloc, col_a, .same, .null_value);
    try testing.expectEqual(@as(u64, 1000), try fx.rows(&same_null));
}

test "sql.estimate: boolean tests from the common values" {
    var fx = try Fixture.setup(testing.allocator);
    defer fx.teardown();
    const arloc = fx.arena.allocator();

    // true is common; false is what the one other value is left.
    const is_true = try boolTest(arloc, col_d, .true_, false);
    try testing.expectEqual(@as(u64, 6000), try fx.rows(&is_true));
    const is_false = try boolTest(arloc, col_d, .false_, false);
    try testing.expectEqual(@as(u64, 3000), try fx.rows(&is_false));
    // IS NOT TRUE keeps the NULL rows.
    const not_true = try boolTest(arloc, col_d, .true_, true);
    try testing.expectEqual(@as(u64, 4000), try fx.rows(&not_true));
    const unknown = try boolTest(arloc, col_d, .unknown, false);
    try testing.expectEqual(@as(u64, 1000), try fx.rows(&unknown));
    const known = try boolTest(arloc, col_d, .unknown, true);
    try testing.expectEqual(@as(u64, 9000), try fx.rows(&known));
    // Without statistics: half.
    const no_stats = try boolTest(arloc, col_b, .true_, false);
    try testing.expectEqual(@as(u64, 5000), try fx.rows(&no_stats));
}

test "sql.estimate: AND multiplies, OR adds less the overlap, NOT flips" {
    var fx = try Fixture.setup(testing.allocator);
    defer fx.teardown();
    const arloc = fx.arena.allocator();

    const kids = try arloc.alloc(Pred, 2);
    kids[0] = try cmp(arloc, col_a, .eq, .{ .int4 = 3 });
    kids[1] = try isNull(arloc, col_a, false);
    const and_ = Pred{ .and_ = kids };
    try testing.expectEqual(@as(u64, 90), try fx.rows(&and_));
    const or_ = Pred{ .or_ = kids };
    try testing.expectEqual(@as(u64, 1810), try fx.rows(&or_));
    const not = Pred{ .not = &kids[0] };
    try testing.expectEqual(@as(u64, 9100), try fx.rows(&not));
    const never: Pred = .never;
    try testing.expectEqual(@as(u64, 1), try fx.rows(&never));
}

test "sql.estimate: a column without statistics takes the defaults" {
    var fx = try Fixture.setup(testing.allocator);
    defer fx.teardown();
    const arloc = fx.arena.allocator();

    const eq = try cmp(arloc, col_b, .eq, .{ .int4 = 3 });
    try testing.expectEqual(@as(u64, 50), try fx.rows(&eq));
    const lt = try cmp(arloc, col_b, .lt, .{ .int4 = 3 });
    try testing.expectEqual(@as(u64, 3333), try fx.rows(&lt));
    const nulls = try isNull(arloc, col_b, false);
    try testing.expectEqual(@as(u64, 50), try fx.rows(&nulls));
    // An expression on the left is not a shape the statistics answer.
    var expr_pred = try cmp(arloc, col_a, .eq, .{ .int4 = 3 });
    const bin = try arloc.create(Node);
    bin.* = .{ .binop = .{
        .op = .add,
        .lhs = expr_pred.cmp.lhs,
        .rhs = expr_pred.cmp.rhs,
        .ty = .int4,
    } };
    expr_pred.cmp.lhs = bin;
    try testing.expectEqual(@as(u64, 50), try fx.rows(&expr_pred));
}

test "sql.estimate: without a histogram the bounds decide the disjoint cases" {
    var fx = try Fixture.setup(testing.allocator);
    defer fx.teardown();
    const arloc = fx.arena.allocator();

    const below = try cmp(arloc, col_c, .lt, .{ .int4 = 0 });
    try testing.expectEqual(@as(u64, 1), try fx.rows(&below));
    const all = try cmp(arloc, col_c, .le, .{ .int4 = 100 });
    try testing.expectEqual(@as(u64, 9000), try fx.rows(&all));
    // Inside them the inequality default, and for a pair the range
    // default rather than two defaults cancelling.
    const inside = try cmp(arloc, col_c, .lt, .{ .int4 = 50 });
    try testing.expectEqual(@as(u64, 3333), try fx.rows(&inside));
    const pair = try andOf(arloc, &.{
        try cmp(arloc, col_c, .gt, .{ .int4 = 20 }),
        try cmp(arloc, col_c, .lt, .{ .int4 = 50 }),
    });
    try testing.expectEqual(@as(u64, 50), try fx.rows(&pair));
}
