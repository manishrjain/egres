// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! EXPLAIN: a SELECT's plan as text, one line per node in Postgres's
//! shape, each with the rows the statistics estimate for it
//! (estimate.zig). The plan is built exactly as the SELECT's would be
//! and never run, so what prints is what would execute. The estimate
//! is one number for the statement, the rows its WHERE keeps: every
//! node of today's single-table plans passes them through, and LIMIT
//! cuts them.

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
const _table = @import("table.zig");
const _value = @import("value.zig");

const BitmapNode = _exec.BitmapNode;
const Node = _expr.Node;
const Pred = _pred.Pred;
const RowNode = _exec.RowNode;

const log = std.log.scoped(.sql_explain);

/// The plan's lines, on `arloc`. `tstats` null, or not `known`, prints
/// the rows as unknown: the table has no SST yet, so nothing says how
/// big it is.
pub fn render(
    arloc: std.mem.Allocator,
    tbl: *const _table.Table,
    table: String,
    plan: *const _plan.Plan,
    tstats: ?*const _stats.TableStats,
) ![]const String {
    var r = Renderer{
        .arloc = arloc,
        .tbl = tbl,
        .table = table,
        .lines = .empty,
        .est = null,
    };
    if (tstats) |ts| if (_stats.known(ts.*)) {
        r.est = try _estimate.rows(arloc, tbl, ts, sourcePred(plan.root));
    };
    try r.node(plan.root, 0);
    return r.lines.items;
}

/// The predicate the plan's source re-checks every row with: the
/// statement's WHERE, the one estimate every node shares.
fn sourcePred(n: *const RowNode) ?*const Pred {
    return switch (n.*) {
        .seq_scan => |s| s.pred,
        .fetch => |f| f.pred,
        .filter => |f| f.pred,
        .sort => |s| sourcePred(s.child),
        .materialize => |m| sourcePred(m.child),
    };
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
    tbl: *const _table.Table,
    table: String,
    lines: std.ArrayList(String),
    /// The rows the WHERE keeps; null when the statistics cannot say.
    est: ?u64,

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
                var rows = self.est;
                if (rows) |r| {
                    const left = r -| m.skip;
                    rows = if (m.remaining) |lim| @min(lim, left) else left;
                }
                var aw: std.Io.Writer.Allocating = .init(self.arloc);
                const w = &aw.writer;
                try w.writeAll("Limit");
                if (m.remaining) |lim| try w.print(" {d}", .{lim});
                if (m.skip > 0) try w.print(" offset {d}", .{m.skip});
                try self.line(depth, aw.written(), Rows.of(rows));
                try self.node(m.child, depth + 1);
            },
            .sort => |s| {
                var aw: std.Io.Writer.Allocating = .init(self.arloc);
                const w = &aw.writer;
                try w.writeAll("Sort by ");
                for (s.keys, 0..) |key, i| {
                    if (i > 0) try w.writeAll(", ");
                    try writeNode(w, key.node);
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
                try self.line(depth, aw.written(), Rows.of(self.est));
                try self.node(s.child, depth + 1);
            },
            .fetch => |f| {
                switch (f.egids) {
                    .walk => |walk| {
                        var aw: std.Io.Writer.Allocating = .init(self.arloc);
                        const w = &aw.writer;
                        try w.print("Index walk using {s} on {s}", .{
                            try self.indexName(walk.range.index_table_id),
                            self.table,
                        });
                        if (walk.dir == .reverse) try w.writeAll(" backward");
                        try self.line(depth, aw.written(), Rows.of(self.est));
                        try self.filterLine(depth, f.pred);
                    },
                    .set => |set| {
                        const text = try std.fmt.allocPrint(
                            self.arloc,
                            "Fetch on {s} by bitmap",
                            .{self.table},
                        );
                        try self.line(depth, text, Rows.of(self.est));
                        try self.filterLine(depth, f.pred);
                        try self.bitmap(set.node, depth + 1);
                    },
                }
            },
            .seq_scan => |s| {
                const text = try std.fmt.allocPrint(
                    self.arloc,
                    "Seq scan on {s}",
                    .{self.table},
                );
                try self.line(depth, text, Rows.of(self.est));
                try self.filterLine(depth, s.pred);
            },
            .filter => |f| {
                try self.line(depth, "Filter", Rows.of(self.est));
                try self.filterLine(depth, f.pred);
                try self.node(f.child, depth + 1);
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
        try writePred(&aw.writer, p);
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

    /// The index's SQL name, or its table id for one the schema does
    /// not list (the plan was built from this schema, so never).
    fn indexName(self: *Renderer, index_table_id: u32) ![]u8 {
        for (self.tbl.indexes) |*idx| {
            if (idx.index_table_id == index_table_id) {
                return idx.nameFor(self.arloc, self.table);
            }
        }
        return std.fmt.allocPrint(self.arloc, "index {d}", .{index_table_id});
    }
};

/// A predicate as SQL, close to how it was written.
pub fn writePred(w: *std.Io.Writer, p: *const Pred) anyerror!void {
    switch (p.*) {
        .cmp => |c| {
            try writeNode(w, c.lhs);
            try w.print(" {s} ", .{cmpSymbol(c.op)});
            try writeNode(w, c.rhs);
        },
        .is_null => |t| {
            try writeNode(w, t.expr);
            try w.writeAll(if (t.negate) " IS NOT NULL" else " IS NULL");
        },
        .bool_test => |b| {
            try writeNode(w, b.node);
            try w.writeAll(if (b.negate) " IS NOT " else " IS ");
            try w.writeAll(switch (b.is) {
                .true_ => "TRUE",
                .false_ => "FALSE",
                .unknown => "UNKNOWN",
            });
        },
        .and_ => |kids| try writeJoined(w, kids, " AND "),
        .or_ => |kids| try writeJoined(w, kids, " OR "),
        .not => |kid| {
            try w.writeAll("NOT (");
            try writePred(w, kid);
            try w.writeAll(")");
        },
        .never => try w.writeAll("false"),
    }
}

fn writeJoined(
    w: *std.Io.Writer,
    kids: []const Pred,
    sep: String,
) anyerror!void {
    try w.writeAll("(");
    for (kids, 0..) |*kid, i| {
        if (i > 0) try w.writeAll(sep);
        try writePred(w, kid);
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

/// An expression as SQL: a column by name, a literal as Postgres
/// prints it (strings quoted), a bound parameter as `$n` would be.
pub fn writeNode(w: *std.Io.Writer, n: *const Node) anyerror!void {
    switch (n.*) {
        .value => |v| try writeValue(w, v),
        .column => |at| try w.writeAll(at.col.name),
        .param => try w.writeAll("$param"),
        .binop => |b| {
            try w.writeAll("(");
            try writeNode(w, b.lhs);
            try w.print(" {s} ", .{switch (b.op) {
                .add => "+",
                .sub => "-",
                .mul => "*",
                .div => "/",
                .mod => "%",
                .concat => "||",
            }});
            try writeNode(w, b.rhs);
            try w.writeAll(")");
        },
        .call => |call| {
            try w.print("{s}(", .{call.func.name});
            for (call.args, 0..) |arg, i| {
                if (i > 0) try w.writeAll(", ");
                try writeNode(w, arg);
            }
            try w.writeAll(")");
        },
        .cast => |cast| {
            try w.writeAll("(");
            try writeNode(w, cast.expr);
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
