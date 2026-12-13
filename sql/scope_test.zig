// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const testing = std.testing;
const sql = @import("sql");
const zdb = @import("zdb");

const Scope = sql.scope.Scope;
const Source = sql.scope.Source;
const String = sql.value.String;

/// `t (a int4, b int4)` in slot 0 and `u (b int4, c text)` in slot 1:
/// `b` is in both.
const Fixture = struct {
    arena: std.heap.ArenaAllocator,
    t: sql.table.Table,
    u: sql.table.Table,
    sources: [2]Source,

    fn init() !*Fixture {
        const self = try testing.allocator.create(Fixture);
        errdefer testing.allocator.destroy(self);
        self.arena = std.heap.ArenaAllocator.init(testing.allocator);
        errdefer self.arena.deinit();
        const arloc = self.arena.allocator();
        self.t = try table(arloc, "t", 1, &.{
            .{ .column_id = 1, .name = "a", .ty = .int4 },
            .{ .column_id = 2, .name = "b", .ty = .int4 },
        });
        self.u = try table(arloc, "u", 2, &.{
            .{ .column_id = 1, .name = "b", .ty = .int4 },
            .{ .column_id = 2, .name = "c", .ty = .text },
        });
        self.sources = .{
            .{
                .alias = "t",
                .table = &self.t,
                .slot = 0,
            },
            .{
                .alias = "u",
                .table = &self.u,
                .slot = 1,
            },
        };
        return self;
    }

    fn deinit(self: *Fixture) void {
        self.arena.deinit();
        testing.allocator.destroy(self);
    }

    fn scope(self: *const Fixture) Scope {
        return .{ .sources = &self.sources };
    }

    fn table(
        arloc: std.mem.Allocator,
        name: String,
        table_id: u32,
        logical: []const sql.schema.LogicalColumn,
    ) !sql.table.Table {
        const ps = try sql.schema.compile(
            arloc,
            .{ .columns = logical, .current_version = 1 },
            1,
        );
        const columns = try arloc.alloc(sql.table.Column, logical.len);
        for (logical, columns, 0..) |lc, *col, pos| {
            col.* = .{
                .column_id = lc.column_id,
                .pos = pos,
                .name = lc.name,
                .ty = lc.ty,
                .pkey_position = null,
            };
        }
        return .{
            .name = name,
            .key = .{ .namespace = 1, .table_id = table_id },
            .columns = columns,
            .indexes = try arloc.alloc(sql.table.Index, 0),
            .ps = ps,
            .version = 1,
            .logical = .{
                .columns = try arloc.dupe(sql.schema.LogicalColumn, logical),
                .current_version = 1,
            },
            // Owns nothing: every slice above is the fixture arena's.
            .arena = std.heap.ArenaAllocator.init(testing.allocator),
        };
    }
};

test "sql.scope: a name resolves to one source's column, by slot" {
    var fx = try Fixture.init();
    defer fx.deinit();
    const scope = fx.scope();

    // Bare: the one source that has it. Qualified: that source.
    const a = try scope.resolve(.{ .name = "a" });
    try testing.expectEqual(@as(u8, 0), a.slot);
    try testing.expectEqualStrings("a", a.col.name);
    const c = try scope.resolve(.{ .name = "c" });
    try testing.expectEqual(@as(u8, 1), c.slot);
    const ub = try scope.resolve(.{ .qualifier = "u", .name = "b" });
    try testing.expectEqual(@as(u8, 1), ub.slot);
    try testing.expectEqual(fx.u.column("b").?, ub.col);
    const tb = try scope.resolve(.{ .qualifier = "t", .name = "b" });
    try testing.expectEqual(@as(u8, 0), tb.slot);

    // egid is every source's column: qualified it is that source's.
    const t_egid = try scope.resolve(.{ .qualifier = "t", .name = "egid" });
    try testing.expect(t_egid.col.isEgid());
    try testing.expectEqual(@as(u8, 0), t_egid.slot);
}

test "sql.scope: ambiguous, missing table and undefined column" {
    var fx = try Fixture.init();
    defer fx.deinit();
    const scope = fx.scope();

    try testing.expectError(
        error.AmbiguousColumn,
        scope.resolve(.{ .name = "b" }),
    );
    try testing.expectError(
        error.AmbiguousColumn,
        scope.resolve(.{ .name = "egid" }),
    );
    try testing.expectError(
        error.UndefinedTable,
        scope.resolve(.{ .qualifier = "x", .name = "a" }),
    );
    try testing.expectError(
        error.UndefinedColumn,
        scope.resolve(.{ .qualifier = "t", .name = "c" }),
    );
    try testing.expectError(
        error.UndefinedColumn,
        scope.resolve(.{ .name = "zz" }),
    );
    // No sources: nothing resolves.
    try testing.expectError(
        error.UndefinedColumn,
        (Scope{}).resolve(.{ .name = "a" }),
    );
}

test "sql.scope: a WHERE and an ON bind across two sources" {
    var fx = try Fixture.init();
    defer fx.deinit();
    const arloc = fx.arena.allocator();
    const scope = fx.scope();

    const stmt = try sql.parse.statement(
        arloc,
        "SELECT * FROM t JOIN u ON t.b = u.b WHERE c = 'x' AND t.a > 1;",
    );
    const on_cond = stmt.select.from.join.cond.on;
    const on = try sql.pred.bind(arloc, scope, on_cond, .{});
    try testing.expectEqual(@as(u8, 0), on.cmp.lhs.column.slot);
    try testing.expectEqual(@as(u8, 1), on.cmp.rhs.column.slot);
    try testing.expectEqual(fx.u.column("b").?, on.cmp.rhs.column.col);

    const where = try sql.pred.bind(arloc, scope, stmt.select.where.?, .{});
    const terms = where.and_;
    try testing.expectEqual(@as(u8, 1), terms[0].cmp.lhs.column.slot);
    try testing.expectEqualStrings("x", terms[0].cmp.rhs.value.text);
    try testing.expectEqual(@as(u8, 0), terms[1].cmp.lhs.column.slot);

    // The errors come through bind as its own.
    const amb = try sql.parse.statement(
        arloc,
        "SELECT * FROM t, u WHERE b = 1;",
    );
    try testing.expectError(
        error.AmbiguousColumn,
        sql.pred.bind(arloc, scope, amb.select.where.?, .{}),
    );
    const missing = try sql.parse.statement(
        arloc,
        "SELECT * FROM t, u WHERE x.b = 1;",
    );
    try testing.expectError(
        error.UndefinedTable,
        sql.pred.bind(arloc, scope, missing.select.where.?, .{}),
    );
}

test "sql.scope: a row's empty slot reads NULL for every column" {
    var fx = try Fixture.init();
    defer fx.deinit();
    const arloc = fx.arena.allocator();
    const scope = fx.scope();

    var buf: std.ArrayList(u8) = .empty;
    const cells = [_]sql.Value{ .{ .int4 = 7 }, .{ .int4 = 8 } };
    const bytes = try sql.row.marshalRow(arloc, &fx.t.ps, &cells, &buf);
    const t_row = zdb.kv.Item{
        .key = .{
            .namespace = 1,
            .table_id = 16,
            .primary = try arloc.dupe(u8, &sql.key.encodeEgid(1)),
        },
        .versions = .{ .one = .{ .ts = 1, .meta = .{}, .value = bytes } },
    };
    // t has a row, u is the null-extended side.
    const slots = [_]sql.expr.Row.Slot{
        .{ .tbl = &fx.t, .item = &t_row },
        .{ .tbl = &fx.u, .item = null },
    };
    const row = sql.expr.Row{ .scratch = arloc, .slots = &slots };

    const stmt = try sql.parse.statement(
        arloc,
        "SELECT * FROM t, u WHERE t.a = 7 AND u.c IS NULL AND u.b = 1;",
    );
    const p = try sql.pred.bind(arloc, scope, stmt.select.where.?, .{});
    try testing.expectEqual(@as(?bool, true), try p.and_[0].eval(row));
    try testing.expectEqual(@as(?bool, true), try p.and_[1].eval(row));
    // A comparison on the empty side is unknown, as against NULL.
    try testing.expectEqual(@as(?bool, null), try p.and_[2].eval(row));
}
