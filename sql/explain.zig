// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! EXPLAIN: a SELECT's plan as text, one line per node in Postgres's
//! shape, each with the rows the statistics estimate for it
//! (estimate.zig). The plan is built exactly as the SELECT's would be
//! and never run, so what prints is what would execute. A source's
//! estimate is its own: the rows its predicate keeps of its table.
//! The nodes above pass it through, LIMIT cuts it, and a join's rows
//! are unknown until the join estimator lands.

const std = @import("std");
const utils = @import("utils");
const String = utils.String;
const _estimate = @import("estimate.zig");
const _exec = @import("exec.zig");
const _expr = @import("expr.zig");
const _parse = @import("parse.zig");
const _plan = @import("plan.zig");
const _pred = @import("pred.zig");
const _stats = @import("stats.zig");
const _value = @import("value.zig");

const BitmapNode = _exec.BitmapNode;
const Node = _expr.Node;
const Pred = _pred.Pred;
const RowNode = _exec.RowNode;
const Scope = _expr.Scope;

const log = std.log.scoped(.sql_explain);

/// The plan's lines, on `arloc`. `stats` is each source's statistics
/// by slot; a null or not `known` entry prints that source's rows as
/// unknown: the table has no SST yet, so nothing says how big it is.
pub fn render(
    arloc: std.mem.Allocator,
    scope: Scope,
    plan: *const _plan.Plan,
    stats: []const ?_stats.TableStats,
) ![]const String {
    var r = Renderer{
        .arloc = arloc,
        .scope = scope,
        .stats = stats,
        .lines = .empty,
    };
    try r.node(plan.root, 0);
    return r.lines.items;
}

/// What a line says about its rows: a row node's estimate, or that
/// the statistics cannot give one; a bitmap leaf says nothing, since
/// its cardinality is exact once read and never guessed.
const Rows = union(enum) {
    est: u64,
    unknown,
    none,

    fn of(est: ?u64) Rows {
        return if (est) |r| .{ .est = r } else .unknown;
    }
};

const Renderer = struct {
    arloc: std.mem.Allocator,
    scope: Scope,
    stats: []const ?_stats.TableStats,
    lines: std.ArrayList(String),

    /// The rows the statistics estimate for `n`: a source's own, the
    /// child's above it, cut by LIMIT and OFFSET at the root; null when
    /// the statistics cannot say, which a join's are until it has an
    /// estimator.
    fn rowsOf(self: *Renderer, n: *const RowNode) !?u64 {
        switch (n.*) {
            .seq_scan => |s| return self.sourceRows(s.slot, s.pred),
            // A memory table's rows are counted, not estimated; what
            // a predicate keeps of them, nothing says.
            .mem_scan => |m| return if (m.pred == null)
                m.mem.rows.items.len
            else
                null,
            .fetch => |f| return self.sourceRows(f.slot, f.pred),
            .index_join => return null,
            .filter => |f| return self.rowsOf(f.child),
            .sort => |s| return self.rowsOf(s.child),
            .aggregate => return 1,
            .materialize => |m| {
                const rows = (try self.rowsOf(m.child)) orelse return null;
                const left = rows -| m.skip;
                return if (m.remaining) |lim| @min(lim, left) else left;
            },
        }
    }

    fn sourceRows(self: *Renderer, slot: u8, pred: ?*const Pred) !?u64 {
        const tstats = self.stats[slot] orelse return null;
        if (!_stats.known(tstats)) return null;

        const tbl = self.scope.sources[slot].table;
        return try _estimate.rows(self.arloc, tbl, &tstats, pred);
    }

    fn alias(self: *const Renderer, slot: u8) String {
        return self.scope.sources[slot].alias;
    }

    /// Columns print qualified when a line could mean two tables.
    fn qualifier(self: *const Renderer) ?Scope {
        return if (self.scope.sources.len > 1) self.scope else null;
    }

    /// One node line: Postgres's layout, a child under `->` six
    /// columns in from its parent, a detail line two in from its node.
    fn node(self: *Renderer, n: *const RowNode, depth: usize) !void {
        switch (n.*) {
            .materialize => |m| {
                // The root bounds the result only under LIMIT or OFFSET;
                // otherwise it is the plumbing every plan has.
                if (m.remaining == null and m.skip == 0) {
                    return self.node(m.child, depth);
                }
                var aw: std.Io.Writer.Allocating = .init(self.arloc);
                const w = &aw.writer;
                try w.writeAll("Limit");
                if (m.remaining) |lim| try w.print(" {d}", .{lim});
                if (m.skip > 0) try w.print(" offset {d}", .{m.skip});
                try self.line(depth, aw.written(), Rows.of(try self.rowsOf(n)));
                try self.node(m.child, depth + 1);
            },
            .sort => |s| {
                var aw: std.Io.Writer.Allocating = .init(self.arloc);
                const w = &aw.writer;
                try w.writeAll("Sort by ");
                for (s.keys, 0..) |key, i| {
                    if (i > 0) try w.writeAll(", ");
                    try writeNode(w, key.node, self.qualifier());
                    if (key.desc) try w.writeAll(" desc");
                    // Postgres's defaults go unsaid: ASC puts NULLs
                    // last, DESC first.
                    if (key.nulls_first != key.desc) {
                        try w.writeAll(if (key.nulls_first)
                            " nulls first"
                        else
                            " nulls last");
                    }
                }
                try self.line(depth, aw.written(), Rows.of(try self.rowsOf(n)));
                try self.node(s.child, depth + 1);
            },
            .index_join => |j| {
                var aw: std.Io.Writer.Allocating = .init(self.arloc);
                const w = &aw.writer;
                try w.print("{s} join using {s} on {s}", .{
                    if (j.kind == .left) "Left index" else "Index",
                    try self.indexName(j.inner.index_table_id),
                    self.alias(j.inner.slot),
                });
                try self.line(depth, aw.written(), Rows.of(null));
                var kw: std.Io.Writer.Allocating = .init(self.arloc);
                try kw.writer.writeAll("Key: ");
                try writeNode(&kw.writer, j.key_expr, self.qualifier());
                try self.detail(depth, kw.written());
                if (j.match) |pred| {
                    var mw: std.Io.Writer.Allocating = .init(self.arloc);
                    try mw.writer.writeAll("Match: ");
                    try writePred(&mw.writer, pred, self.qualifier());
                    try self.detail(depth, mw.written());
                }
                try self.node(j.outer, depth + 1);
            },
            .fetch => |f| {
                const rows = Rows.of(try self.rowsOf(n));
                switch (f.egids) {
                    .walk => |walk| {
                        var aw: std.Io.Writer.Allocating = .init(self.arloc);
                        const w = &aw.writer;
                        try w.print("Index walk using {s} on {s}", .{
                            try self.indexName(walk.range.index_table_id),
                            self.alias(f.slot),
                        });
                        if (walk.dir == .reverse) try w.writeAll(" backward");
                        try self.line(depth, aw.written(), rows);
                        try self.filterLine(depth, f.pred);
                    },
                    .set => |set| {
                        const text = try std.fmt.allocPrint(
                            self.arloc,
                            "Fetch on {s} by bitmap",
                            .{self.alias(f.slot)},
                        );
                        try self.line(depth, text, rows);
                        try self.filterLine(depth, f.pred);
                        try self.bitmap(set.node, depth + 1);
                    },
                }
            },
            .seq_scan => |s| {
                const text = try std.fmt.allocPrint(
                    self.arloc,
                    "Seq scan on {s}",
                    .{self.alias(s.slot)},
                );
                try self.line(depth, text, Rows.of(try self.rowsOf(n)));
                try self.filterLine(depth, s.pred);
            },
            .mem_scan => |m| {
                const text = try std.fmt.allocPrint(
                    self.arloc,
                    "Memory scan on {s}",
                    .{self.alias(m.slot)},
                );
                try self.line(depth, text, Rows.of(try self.rowsOf(n)));
                try self.filterLine(depth, m.pred);
            },
            .filter => |f| {
                try self.line(depth, "Filter", Rows.of(try self.rowsOf(n)));
                try self.filterLine(depth, f.pred);
                try self.node(f.child, depth + 1);
            },
            .aggregate => |a| {
                try self.line(depth, "Aggregate", .{ .est = 1 });
                // The rows below are the FROM's: their names resolve
                // there, not in the output table above.
                const outer = self.scope;
                self.scope = a.scope;
                defer self.scope = outer;
                try self.node(a.child, depth + 1);
            },
        }
    }

    /// The egid set's tree: what each leaf reads and how they combine.
    fn bitmap(self: *Renderer, n: *const BitmapNode, depth: usize) !void {
        switch (n.*) {
            .index_lookup => |lu| try self.line(depth, try std.fmt.allocPrint(
                self.arloc,
                "Index lookup using {s}",
                .{try self.indexName(lu.index_table_id)},
            ), .none),
            .index_range => |r| try self.line(depth, try std.fmt.allocPrint(
                self.arloc,
                "Index range using {s}",
                .{try self.indexName(r.index_table_id)},
            ), .none),
            .egids => |*bm| try self.line(depth, try std.fmt.allocPrint(
                self.arloc,
                "Egid set of {d}",
                .{bm.getCardinality()},
            ), .none),
            .and_ => |kids| {
                try self.line(depth, "Bitmap AND", .none);
                for (kids) |*kid| try self.bitmap(kid, depth + 1);
            },
            .or_ => |kids| {
                try self.line(depth, "Bitmap OR", .none);
                for (kids) |*kid| try self.bitmap(kid, depth + 1);
            },
        }
    }

    fn filterLine(self: *Renderer, depth: usize, pred: ?*const Pred) !void {
        const p = pred orelse return;
        var aw: std.Io.Writer.Allocating = .init(self.arloc);
        try aw.writer.writeAll("Filter: ");
        try writePred(&aw.writer, p, self.qualifier());
        try self.detail(depth, aw.written());
    }

    /// `text  (rows=N)` at the node's column.
    fn line(
        self: *Renderer,
        depth: usize,
        text: String,
        rows: Rows,
    ) !void {
        var aw: std.Io.Writer.Allocating = .init(self.arloc);
        const w = &aw.writer;
        if (depth > 0) {
            try w.splatByteAll(' ', 6 * (depth - 1) + 2);
            try w.writeAll("->  ");
        }
        try w.writeAll(text);
        switch (rows) {
            .est => |r| try w.print("  (rows={d})", .{r}),
            .unknown => try w.writeAll("  (rows=unknown)"),
            .none => {},
        }
        try self.lines.append(self.arloc, aw.written());
    }

    fn detail(self: *Renderer, depth: usize, text: String) !void {
        var aw: std.Io.Writer.Allocating = .init(self.arloc);
        try aw.writer.splatByteAll(' ', 6 * depth + 2);
        try aw.writer.writeAll(text);
        try self.lines.append(self.arloc, aw.written());
    }

    /// The index's SQL name under its source's alias, or its table id
    /// for one no source's schema lists (the plan was built from these
    /// schemas, so never).
    fn indexName(self: *Renderer, index_table_id: u32) ![]u8 {
        for (self.scope.sources) |src| for (src.table.indexes) |*idx| {
            if (idx.index_table_id == index_table_id) {
                return idx.nameFor(self.arloc, src.table.name);
            }
        };
        return std.fmt.allocPrint(self.arloc, "index {d}", .{index_table_id});
    }
};

/// A predicate as SQL, close to how it was written; a column under
/// `scope` carries its source's alias.
pub fn writePred(
    w: *std.Io.Writer,
    p: *const Pred,
    scope: ?Scope,
) anyerror!void {
    switch (p.*) {
        .cmp => |c| {
            try writeNode(w, c.lhs, scope);
            try w.print(" {s} ", .{cmpSymbol(c.op)});
            try writeNode(w, c.rhs, scope);
        },
        .like => |l| {
            try writeNode(w, l.node, scope);
            try w.writeAll(if (l.negate) " NOT" else "");
            try w.writeAll(if (l.ignore_case) " ILIKE " else " LIKE ");
            try writeNode(w, l.pattern, scope);
        },
        .is_null => |t| {
            try writeNode(w, t.node, scope);
            try w.writeAll(if (t.negate) " IS NOT NULL" else " IS NULL");
        },
        .bool_test => |b| {
            try writeNode(w, b.node, scope);
            try w.writeAll(if (b.negate) " IS NOT " else " IS ");
            try w.writeAll(switch (b.is) {
                .true_ => "TRUE",
                .false_ => "FALSE",
                .unknown => "UNKNOWN",
            });
        },
        .and_ => |kids| try writeJoined(w, kids, " AND ", scope),
        .or_ => |kids| try writeJoined(w, kids, " OR ", scope),
        .not => |kid| {
            try w.writeAll("NOT (");
            try writePred(w, kid, scope);
            try w.writeAll(")");
        },
        .never => try w.writeAll("false"),
    }
}

fn writeJoined(
    w: *std.Io.Writer,
    kids: []const Pred,
    sep: String,
    scope: ?Scope,
) anyerror!void {
    try w.writeAll("(");
    for (kids, 0..) |*kid, i| {
        if (i > 0) try w.writeAll(sep);
        try writePred(w, kid, scope);
    }
    try w.writeAll(")");
}

fn cmpSymbol(op: _parse.CmpOp) String {
    return switch (op) {
        .eq => "=",
        .ne => "<>",
        .lt => "<",
        .le => "<=",
        .gt => ">",
        .ge => ">=",
        .differs => "IS DISTINCT FROM",
        .same => "IS NOT DISTINCT FROM",
    };
}

/// An expression as SQL: a column by name, qualified by its source's
/// alias under `scope`, a literal as Postgres prints it (strings
/// quoted), a bound parameter as `$n` would be.
pub fn writeNode(
    w: *std.Io.Writer,
    n: *const Node,
    scope: ?Scope,
) anyerror!void {
    switch (n.*) {
        .value => |v| try writeValue(w, v),
        .column => |at| {
            if (scope) |sc| try w.print("{s}.", .{sc.sources[at.slot].alias});
            try w.writeAll(at.col.name);
        },
        .param => try w.writeAll("$param"),
        .binop => |b| {
            try w.writeAll("(");
            try writeNode(w, b.lhs, scope);
            try w.print(" {s} ", .{switch (b.op) {
                .add => "+",
                .sub => "-",
                .mul => "*",
                .div => "/",
                .mod => "%",
                .pow => "^",
                .concat => "||",
            }});
            try writeNode(w, b.rhs, scope);
            try w.writeAll(")");
        },
        .call => |call| {
            try w.print("{s}(", .{call.func.name});
            for (call.args, 0..) |arg, i| {
                if (i > 0) try w.writeAll(", ");
                try writeNode(w, arg, scope);
            }
            try w.writeAll(")");
        },
        .cast => |cast| {
            try w.writeAll("(");
            try writeNode(w, cast.node, scope);
            try w.print(")::{s}", .{@tagName(cast.col.ty)});
        },
    }
}

fn writeValue(w: *std.Io.Writer, v: _value.Value) !void {
    switch (v) {
        .null_value => try w.writeAll("NULL"),
        .text, .bytea => {
            try w.writeAll("'");
            try _value.valueToText(w, null, v);
            try w.writeAll("'");
        },
        else => try _value.valueToText(w, null, v),
    }
}
