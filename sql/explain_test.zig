// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const testing = std.testing;
const sql = @import("sql");
const zdb = @import("zdb");

const Plan = sql.plan.Plan;
const Point = zdb.sketch.Point;
const Pred = sql.pred.Pred;
const String = sql.value.String;
const TableStats = sql.stats.TableStats;

const pkey_index_id: u32 = 17;
const b_index_id: u32 = 18;
const read_ts: u64 = 50;
const built_ts: u64 = 10;
const stream = sql.plan.Options{ .read_ts = read_ts };

/// `t (a int4 primary key, b int4, c text)` with a posting index on
/// `b`, and statistics for 1,000 rows: `a` 1 to 1,000 with a boundary
/// every 100, `b` 3 in 100 rows, `c` none.
const Fixture = struct {
    arena: std.heap.ArenaAllocator,
    tbl: sql.table.Table,
    stats: TableStats,
    /// The scope's one source, over `tbl`; set by `scope`, once the
    /// fixture has its final address.
    sources: [1]sql.scope.Source = undefined,

    fn init() !Fixture {
        var arena = std.heap.ArenaAllocator.init(testing.allocator);
        errdefer arena.deinit();
        const arloc = arena.allocator();

        const logical = [_]sql.schema.LogicalColumn{
            .{ .column_id = 1, .name = "a", .ty = .int4 },
            .{ .column_id = 2, .name = "b", .ty = .int4 },
            .{ .column_id = 3, .name = "c", .ty = .text },
        };
        const ps = try sql.schema.compile(
            arloc,
            .{ .columns = &logical, .current_version = 1 },
            1,
        );
        const columns = try arloc.alloc(sql.table.Column, 3);
        columns[0] = .{
            .column_id = 1,
            .pos = 0,
            .name = "a",
            .ty = .int4,
            .pkey_position = 0,
        };
        columns[1] = .{
            .column_id = 2,
            .pos = 1,
            .name = "b",
            .ty = .int4,
            .pkey_position = null,
        };
        columns[2] = .{
            .column_id = 3,
            .pos = 2,
            .name = "c",
            .ty = .text,
            .pkey_position = null,
        };
        const indexes = try arloc.alloc(sql.table.Index, 2);
        indexes[0] = .{
            .index_table_id = pkey_index_id,
            .unique = true,
            .valid_ts = built_ts,
            .column = &columns[0],
        };
        indexes[1] = .{
            .index_table_id = b_index_id,
            .unique = false,
            .valid_ts = built_ts,
            .column = &columns[1],
        };

        const hist = try arloc.alloc(Point, 10);
        for (hist, 1..) |*p, i| {
            p.* = .{
                .key = try encoded(arloc, @intCast(i * 100)),
                .count = @intCast(i * 100),
            };
        }
        const common = try arloc.alloc(Point, 1);
        common[0] = .{ .key = try encoded(arloc, 3), .count = 100 };
        const column_stats = try arloc.alloc(sql.stats.ColumnStats, 2);
        column_stats[0] = .{
            .column_id = 1,
            .rows = 1000,
            .null_rows = 0,
            .ndistinct = 1000,
            .min = try encoded(arloc, 1),
            .max = try encoded(arloc, 1000),
            .hist = hist,
        };
        column_stats[1] = .{
            .column_id = 2,
            .rows = 1000,
            .null_rows = 0,
            .ndistinct = 10,
            .min = try encoded(arloc, 0),
            .max = try encoded(arloc, 9),
            .common_values = common,
        };
        // 1,000 rows of 32 value bytes: 40 a row with the key.
        const stats = TableStats{
            .rows_live = 1000,
            .tree_bytes = 40_000,
            .as_of_ts = 1,
            .sst = .{
                .state_keys = 1000,
                .value_bytes = 32_000,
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
                .key = .{ .namespace = 1, .table_id = 7 },
                .columns = columns,
                .indexes = indexes,
                .ps = ps,
                .version = 1,
                .logical = .{
                    .columns = logical_columns,
                    .current_version = 1,
                },
                .arena = std.heap.ArenaAllocator.init(testing.allocator),
            },
            .stats = stats,
        };
    }

    fn deinit(self: *Fixture) void {
        self.tbl.deinit();
        self.arena.deinit();
    }

    fn oneScope(self: *Fixture) sql.expr.Scope {
        self.sources = .{.{
            .alias = "t",
            .table = &self.tbl,
            .slot = 0,
        }};
        return .{ .sources = &self.sources };
    }

    /// `SELECT * FROM t WHERE <where>` planned with `opts`; an empty
    /// `where` is no WHERE at all.
    fn planFor(self: *Fixture, where: String, opts: sql.plan.Options) !Plan {
        const arloc = self.arena.allocator();
        const scope = self.oneScope();
        if (where.len == 0) {
            return sql.plan.plan(arloc, scope, &.{ .source = 0 }, null, opts);
        }
        const text = try std.fmt.allocPrint(
            arloc,
            "SELECT * FROM t WHERE {s}",
            .{where},
        );
        const stmt = try sql.parse.statement(arloc, text);
        const pred = try arloc.create(Pred);
        pred.* = try sql.pred.bind(arloc, scope, stmt.select.where.?, .{});
        return sql.plan.plan(arloc, scope, &.{ .source = 0 }, pred, opts);
    }

    fn sortKey(self: *Fixture, name: String, desc: bool) !sql.exec.SortKey {
        const node = try self.arena.allocator().create(sql.expr.Node);
        node.* = .{ .column = .{ .slot = 0, .col = self.tbl.column(name).? } };
        return .{ .node = node, .desc = desc, .nulls_first = desc };
    }

    /// The EXPLAIN lines of `where` under `opts`, with the statistics
    /// unless `stats` is false.
    fn explain(
        self: *Fixture,
        where: String,
        opts: sql.plan.Options,
        stats: bool,
    ) ![]const String {
        var plan = try self.planFor(where, opts);
        defer plan.deinit();
        return sql.explain.render(
            self.arena.allocator(),
            self.oneScope(),
            &plan,
            &.{if (stats) self.stats else null},
        );
    }
};

fn encoded(arloc: std.mem.Allocator, v: i32) ![]u8 {
    return sql.key.encodeIndexKey(arloc, .{ .int4 = v }, null);
}

fn expectLines(got: []const String, want: []const String) !void {
    for (want, 0..) |w, i| {
        if (i >= got.len) {
            std.debug.print("missing line {d}: {s}\n", .{ i, w });
            return error.TestExpectedEqual;
        }
        try testing.expectEqualStrings(w, got[i]);
    }
    try testing.expectEqual(want.len, got.len);
}

test "sql.explain: a scan with its filter and the estimate" {
    var fx = try Fixture.init();
    defer fx.deinit();
    // `c` has no statistics: Postgres's default equality share.
    try expectLines(try fx.explain("c = 'x'", stream, true), &.{
        "Seq scan on t  (rows=5)",
        "  Filter: c = 'x'",
    });
    try expectLines(try fx.explain("", stream, true), &.{
        "Seq scan on t  (rows=1000)",
    });
}

test "sql.explain: a bitmap fetch shows the index it reads" {
    var fx = try Fixture.init();
    defer fx.deinit();
    try expectLines(try fx.explain("b = 3", stream, true), &.{
        "Fetch on t by bitmap  (rows=100)",
        "  Filter: b = 3",
        "  ->  Index lookup using t_b_idx",
    });
    try expectLines(try fx.explain("b = 3 AND c = 'x'", stream, true), &.{
        "Fetch on t by bitmap  (rows=1)",
        "  Filter: (b = 3 AND c = 'x')",
        "  ->  Index lookup using t_b_idx",
    });
    try expectLines(try fx.explain("egid = 7 OR b = 3", stream, true), &.{
        "Fetch on t by bitmap  (rows=105)",
        "  Filter: (egid = 7 OR b = 3)",
        "  ->  Bitmap OR",
        "        ->  Egid set of 1",
        "        ->  Index lookup using t_b_idx",
    });
}

test "sql.explain: an index walk under a limit" {
    var fx = try Fixture.init();
    defer fx.deinit();
    const by_a = [_]sql.exec.SortKey{try fx.sortKey("a", false)};
    try expectLines(try fx.explain("", .{
        .read_ts = read_ts,
        .order_by = &by_a,
        .limit = 10,
    }, true), &.{
        "Limit 10  (rows=10)",
        "  ->  Index walk using t_pkey on t  (rows=1000)",
    });
    const by_a_desc = [_]sql.exec.SortKey{try fx.sortKey("a", true)};
    try expectLines(try fx.explain("a > 500", .{
        .read_ts = read_ts,
        .order_by = &by_a_desc,
        .limit = 10,
        .offset = 5,
    }, true), &.{
        "Limit 10 offset 5  (rows=10)",
        "  ->  Index walk using t_pkey on t backward  (rows=500)",
        "        Filter: a > 500",
    });
}

test "sql.explain: a sort over a scan" {
    var fx = try Fixture.init();
    defer fx.deinit();
    const by_c = [_]sql.exec.SortKey{try fx.sortKey("c", false)};
    // 250 rows at or below 250, less the one at it.
    try expectLines(try fx.explain("a < 250", .{
        .read_ts = read_ts,
        .order_by = &by_c,
    }, true), &.{
        "Sort by c  (rows=249)",
        "  ->  Fetch on t by bitmap  (rows=249)",
        "        Filter: a < 250",
        "        ->  Index range using t_pkey",
    });
}

test "sql.explain: without statistics the rows are unknown" {
    var fx = try Fixture.init();
    defer fx.deinit();
    try expectLines(try fx.explain("b = 3", .{
        .read_ts = read_ts,
        .limit = 10,
    }, false), &.{
        "Limit 10  (rows=unknown)",
        "  ->  Fetch on t by bitmap  (rows=unknown)",
        "        Filter: b = 3",
        "        ->  Index lookup using t_b_idx",
    });
}

test "sql.explain: EXPLAIN parses, ANALYZE and other formats do not" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const arloc = arena.allocator();

    // Each statement's kind, EXPLAIN's inner SELECT where it parses.
    const cases = [_]struct { sql: String, kind: std.meta.Tag(sql.parse.Stmt) }{
        .{ .sql = "EXPLAIN SELECT * FROM t WHERE b = 3", .kind = .explain },
        .{ .sql = "EXPLAIN (COSTS OFF) SELECT a FROM t", .kind = .explain },
        .{ .sql = "EXPLAIN (ANALYZE OFF) SELECT * FROM t", .kind = .explain },
        .{ .sql = "EXPLAIN ANALYZE SELECT * FROM t", .kind = .invalid },
        .{ .sql = "EXPLAIN (ANALYZE) SELECT * FROM t", .kind = .invalid },
        .{ .sql = "EXPLAIN (FORMAT JSON) SELECT * FROM t", .kind = .invalid },
        .{ .sql = "EXPLAIN SELECT 1", .kind = .invalid },
        .{ .sql = "EXPLAIN INSERT INTO t VALUES (1)", .kind = .invalid },
    };
    for (cases) |case| {
        const stmt = try sql.parse.statement(arloc, case.sql);
        try testing.expectEqual(case.kind, std.meta.activeTag(stmt));
        if (stmt == .explain) {
            try testing.expectEqualStrings(
                "t",
                stmt.explain.select.from.sole().?.table,
            );
        }
    }
}

/// `t` and `t u`, the same table twice, planned as dml.zig would plan
/// the statement: each source its slot, the ON bound. Statistics for
/// `t` only.
fn explainJoin(fx: *Fixture, text: String) ![]const String {
    const arloc = fx.arena.allocator();
    const sources = try arloc.alloc(sql.scope.Source, 2);
    sources[0] = .{
        .alias = "t",
        .table = &fx.tbl,
        .slot = 0,
    };
    sources[1] = .{
        .alias = "u",
        .table = &fx.tbl,
        .slot = 1,
    };
    const scope = sql.expr.Scope{ .sources = sources };
    const stmt = try sql.parse.statement(arloc, text);
    const j = stmt.select.from.join;
    const on = try arloc.create(Pred);
    on.* = try sql.pred.bind(arloc, scope, j.cond.on, .{});
    const left = try arloc.create(sql.plan.From);
    left.* = .{ .source = 0 };
    const right = try arloc.create(sql.plan.From);
    right.* = .{ .source = 1 };
    const from = sql.plan.From{ .join = .{
        .kind = j.kind,
        .left = left,
        .right = right,
        .on = on,
    } };
    var pred: ?*const Pred = null;
    if (stmt.select.where) |where| {
        const p = try arloc.create(Pred);
        p.* = try sql.pred.bind(arloc, scope, where, .{});
        pred = p;
    }
    var plan = try sql.plan.plan(arloc, scope, &from, pred, stream);
    defer plan.deinit();
    return sql.explain.render(arloc, scope, &plan, &.{ fx.stats, null });
}

test "sql.explain: an index join names its index, key and outer plan" {
    var fx = try Fixture.init();
    defer fx.deinit();
    try expectLines(try explainJoin(&fx,
        \\SELECT * FROM t JOIN t u ON t.b = u.a WHERE t.c = 'x'
    ), &.{
        "Index join using t_pkey on u  (rows=unknown)",
        "  Key: t.b",
        "  ->  Seq scan on t  (rows=5)",
        "        Filter: t.c = 'x'",
    });
    try expectLines(try explainJoin(&fx,
        \\SELECT * FROM t JOIN t u ON t.b = u.a AND u.c = 'x'
    ), &.{
        "Index join using t_pkey on u  (rows=unknown)",
        "  Key: t.b",
        "  Match: u.c = 'x'",
        "  ->  Seq scan on t  (rows=1000)",
    });
    try expectLines(try explainJoin(&fx,
        \\SELECT * FROM t LEFT JOIN t u ON t.b = u.a WHERE u.c = 'x'
    ), &.{
        "Filter  (rows=unknown)",
        "  Filter: u.c = 'x'",
        "  ->  Left index join using t_pkey on u  (rows=unknown)",
        "        Key: t.b",
        "        ->  Seq scan on t  (rows=1000)",
    });
}

test "sql.explain: a memory table is a Memory scan with its rows counted" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const arloc = arena.allocator();
    const mem = try sql.memtable.MemTable.init(arloc, 1, "m", &.{
        .{ .name = "n", .ty = .int4 },
    });
    try mem.append(&.{.{ .int4 = 1 }});
    try mem.append(&.{.{ .int4 = 2 }});
    var sources = [_]sql.scope.Source{mem.source("m", 0)};
    const scope = sql.scope.Scope{ .sources = &sources };

    var plan = try sql.plan.plan(arloc, scope, &.{ .source = 0 }, null, .{
        .read_ts = 1,
    });
    defer plan.deinit();
    try expectLines(try sql.explain.render(arloc, scope, &plan, &.{null}), &.{
        "Memory scan on m  (rows=2)",
    });

    const stmt = try sql.parse.statement(arloc, "SELECT * FROM m WHERE n > 1;");
    const pred = try arloc.create(Pred);
    pred.* = try sql.pred.bind(arloc, scope, stmt.select.where.?, .{});
    var filtered = try sql.plan.plan(arloc, scope, &.{ .source = 0 }, pred, .{
        .read_ts = 1,
    });
    defer filtered.deinit();
    const lines = try sql.explain.render(arloc, scope, &filtered, &.{null});
    try expectLines(lines, &.{
        "Memory scan on m  (rows=unknown)",
        "  Filter: n > 1",
    });
}
