// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const testing = std.testing;
const zdb = @import("zdb");
const createTree = @import("../zdb/testing.zig").createTree;
const flags = @import("flags");
const sql = @import("sql");
const utils = @import("utils");
const String = utils.String;

const vfs = zdb.vfs;
const Forest = zdb.forest.Forest;
const Config = zdb.config.Config;
const Key = zdb.kv.Key;
const Item = zdb.kv.Item;
const catalog = sql.catalog;
const Value = sql.Value;

const ns: u64 = 16;
const user_table_id: u32 = 16;

/// A forest with namespace 16's catalogs, a user table (a int4, b text,
/// c int8) described in them, and a `rows` tree for it.
const Fixture = struct {
    tmp: vfs.TmpDir,
    live: *flags.Live(Config),
    store: vfs.Store,
    forest: *Forest,
    catalogs: catalog.Layouts,
    arena: std.heap.ArenaAllocator,
    ps: sql.PhysicalSchema,
    tree_id: u64,
    index: u64 = 1,

    const cols = [_]sql.LogicalColumn{
        .{ .column_id = 1, .name = "a", .ty = .int4 },
        .{ .column_id = 2, .name = "b", .ty = .text },
        .{ .column_id = 3, .name = "c", .ty = .int8 },
    };

    fn setup() !*Fixture {
        const alloc = testing.allocator;
        const self = try alloc.create(Fixture);
        errdefer alloc.destroy(self);
        self.tmp = try vfs.TmpDir.init(alloc);
        errdefer self.tmp.deinit();
        self.live = try flags.Live(Config).create(alloc, .{});
        errdefer self.live.destroy();
        self.store = try vfs.Store.initFile(alloc, self.tmp.path, vfs.g());
        errdefer self.store.deinit();
        self.forest = try Forest.open(alloc, self.live, &self.store);
        errdefer self.forest.close();
        self.catalogs = try catalog.Layouts.init(alloc);
        errdefer self.catalogs.deinit(alloc);
        self.arena = std.heap.ArenaAllocator.init(alloc);
        errdefer self.arena.deinit();
        self.index = 1;
        const arloc = self.arena.allocator();

        const f = self.forest;
        // The id-0 placeholder memtable is released, never flushed:
        // the catalog rows go into a real one.
        try f.newMemtable(self.index);
        _ = try createTree(f, .{
            .namespace = ns,
            .table_id = catalog.table_id,
        }, .{}, .posting_index);
        _ = try createTree(f, .{
            .namespace = ns,
            .table_id = catalog.index_table_id,
        }, .{}, .posting_index);
        self.tree_id = try createTree(f, .{
            .namespace = ns,
            .table_id = user_table_id,
        }, .{}, .rows);

        var buf: std.ArrayList(u8) = .empty;
        defer buf.deinit(alloc);
        var items: std.ArrayList(Item) = .empty;
        defer items.deinit(alloc);
        const user: zdb.kv.TableKey = .{
            .namespace = ns,
            .table_id = user_table_id,
        };
        for (cols) |c| {
            const bytes = try self.catalogs.columnRow(
                alloc,
                user_table_id,
                c,
                &buf,
            );
            try items.append(alloc, .{
                .key = Key.init(
                    try sql.table.columnRowKey(arloc, user, c.column_id),
                ),
                .versions = .{ .one = .{
                    .ts = 1,
                    .meta = .{},
                    .value = try arloc.dupe(u8, bytes),
                } },
            });
        }
        try f.put(items.items);
        self.ps = try sql.compile(
            arloc,
            .{ .columns = &cols, .current_version = 1 },
            1,
        );
        return self;
    }

    fn teardown(self: *Fixture) void {
        const alloc = testing.allocator;
        self.arena.deinit();
        self.catalogs.deinit(alloc);
        self.forest.close();
        self.store.deinit();
        self.live.destroy();
        self.tmp.deinit();
        alloc.destroy(self);
    }

    /// Rows for egids `from..to`: a = egid % 10, b = "v<egid>", c = egid
    /// or NULL every fourth row.
    fn putRows(self: *Fixture, from: u64, to: u64) !void {
        const arloc = self.arena.allocator();
        var buf: std.ArrayList(u8) = .empty;
        const items = try arloc.alloc(Item, to - from + 1);
        for (items, from..) |*it, egid| {
            const cells = [_]Value{
                .{ .int4 = @intCast(egid % 10) },
                .{ .text = try std.fmt.allocPrint(arloc, "v{d}", .{egid}) },
                if (egid % 4 == 0) .null_value else .{ .int8 = @intCast(egid) },
            };
            const bytes = try sql.marshalRow(arloc, &self.ps, &cells, &buf);
            it.* = .{
                .key = .{
                    .namespace = ns,
                    .table_id = user_table_id,
                    .primary = try arloc.dupe(u8, &sql.key.encodeEgid(egid)),
                },
                .versions = .{ .one = .{
                    .ts = 10,
                    .meta = .{},
                    .value = try arloc.dupe(u8, bytes),
                } },
            };
        }
        try self.forest.put(items);
    }

    /// Flush the memtable to one L0 table per tree.
    fn flush(self: *Fixture) !void {
        const alloc = testing.allocator;
        self.index += 1;
        try self.forest.newMemtable(self.index);
        var fl = (try self.forest.buildFlush()) orelse
            return error.TestExpectedFlush;
        defer fl.changes.deinit(alloc);
        self.index += 1;
        try self.forest.applyFlush(
            self.index,
            fl.changes.items,
            fl.newest_memtable_id,
        );
    }

    fn merged(self: *Fixture) !sql.stats.TableStats {
        const alloc = testing.allocator;
        const f = self.forest;
        const cstats = (try f.treeColumnStats(alloc, ns, self.tree_id)) orelse
            return error.TestExpectedTree;
        defer {
            for (cstats) |*cs| cs.deinit(alloc);
            alloc.free(cstats);
        }
        return sql.stats.merge(alloc, cstats);
    }
};

fn encoded(arloc: std.mem.Allocator, v: Value) ![]u8 {
    return sql.key.encodeIndexKey(arloc, v, null);
}

test "sql.stats: the sink counts a flushed table's columns" {
    const alloc = testing.allocator;
    var fx = try Fixture.setup();
    defer fx.teardown();
    var sink = sql.stats.ColumnSink{
        .forest = fx.forest,
        .catalogs = &fx.catalogs,
    };
    fx.forest.setStatsSink(sink.sink());

    // 5000 rows past the gate in one table.
    try fx.putRows(1, 5000);
    try fx.flush();
    var m = try fx.merged();
    defer m.deinit();
    try testing.expectEqual(@as(usize, 3), m.columns.count());

    // a: ten values, no NULL; exact while the sketch is sparse. Every
    // value is common, the counts near a tenth each and adding up to
    // the rows within the rounding of 256 samples.
    const col_a = m.columns.get(1) orelse return error.TestExpectedColumn;
    try testing.expectEqual(@as(u64, 5000), col_a.rows);
    try testing.expectEqual(@as(u64, 0), col_a.null_rows);
    try testing.expectEqual(@as(u64, 10), col_a.ndistinct);
    const a_min = try encoded(alloc, .{ .int4 = 0 });
    defer alloc.free(a_min);
    const a_max = try encoded(alloc, .{ .int4 = 9 });
    defer alloc.free(a_max);
    try testing.expectEqualSlices(u8, a_min, col_a.min);
    try testing.expectEqualSlices(u8, a_max, col_a.max);
    try testing.expectEqual(@as(usize, 10), col_a.common_values.len);
    var common_total: u64 = 0;
    for (col_a.common_values) |p| {
        try testing.expect(p.count >= 200 and p.count <= 900);
        common_total += p.count;
    }
    try testing.expect(common_total >= 4800 and common_total <= 5000);
    try testing.expect(col_a.hist.len > 0 and col_a.hist.len <= 10);
    const a_last = col_a.hist[col_a.hist.len - 1];
    try testing.expectEqual(@as(u64, 5000), a_last.count);
    try testing.expectEqualSlices(u8, a_max, a_last.key);

    // b: every row its own value; the sketch is dense by 5000 and
    // within a few percent. No value repeats, so none is common; the
    // histogram has every boundary.
    const col_b = m.columns.get(2) orelse return error.TestExpectedColumn;
    try testing.expectEqual(@as(u64, 5000), col_b.rows);
    try testing.expect(col_b.ndistinct > 4750 and col_b.ndistinct < 5250);
    try testing.expectEqual(@as(usize, 0), col_b.common_values.len);
    try testing.expectEqual(
        @as(usize, zdb.sketch.Histogram.bins),
        col_b.hist.len,
    );
    const b_min = try encoded(alloc, .{ .text = "v1" });
    defer alloc.free(b_min);
    try testing.expectEqualSlices(u8, b_min, col_b.min);

    // c: NULL every fourth row.
    const col_c = m.columns.get(3) orelse return error.TestExpectedColumn;
    try testing.expectEqual(@as(u64, 3750), col_c.rows);
    try testing.expectEqual(@as(u64, 1250), col_c.null_rows);
    try testing.expectApproxEqAbs(@as(f64, 0.25), col_c.nullFrac(), 0.001);
    const c_max = try encoded(alloc, .{ .int8 = 4999 });
    defer alloc.free(c_max);
    try testing.expectEqualSlices(u8, c_max, col_c.max);
}

test "sql.stats: merge adds the tables of a tree" {
    const alloc = testing.allocator;
    var fx = try Fixture.setup();
    defer fx.teardown();
    var sink = sql.stats.ColumnSink{
        .forest = fx.forest,
        .catalogs = &fx.catalogs,
    };
    fx.forest.setStatsSink(sink.sink());

    // Two tables past the gate, then one under it that writes nothing.
    try fx.putRows(1, 5000);
    try fx.flush();
    try fx.putRows(5001, 10000);
    try fx.flush();
    try fx.putRows(10001, 10100);
    try fx.flush();
    var m = try fx.merged();
    defer m.deinit();

    const col_a = m.columns.get(1) orelse return error.TestExpectedColumn;
    try testing.expectEqual(@as(u64, 10000), col_a.rows);
    try testing.expectEqual(@as(u64, 10), col_a.ndistinct);
    try testing.expectEqual(@as(usize, 10), col_a.common_values.len);
    var common_total: u64 = 0;
    for (col_a.common_values) |p| common_total += p.count;
    try testing.expect(common_total >= 9600 and common_total <= 10000);

    const col_c = m.columns.get(3) orelse return error.TestExpectedColumn;
    try testing.expectEqual(@as(u64, 7500), col_c.rows);
    try testing.expectEqual(@as(u64, 2500), col_c.null_rows);
    const c_min = try encoded(alloc, .{ .int8 = 1 });
    defer alloc.free(c_min);
    const c_max = try encoded(alloc, .{ .int8 = 9999 });
    defer alloc.free(c_max);
    try testing.expectEqualSlices(u8, c_min, col_c.min);
    try testing.expectEqualSlices(u8, c_max, col_c.max);
    // The merged histogram closes at the rows the two tables cover.
    try testing.expect(col_c.hist.len > 0);
    const c_last = col_c.hist[col_c.hist.len - 1];
    try testing.expectEqual(@as(u64, 7500), c_last.count);

    // b: 10000 distinct within the sketch's error.
    const col_b = m.columns.get(2) orelse return error.TestExpectedColumn;
    try testing.expect(col_b.ndistinct > 9500 and col_b.ndistinct < 10500);
}

test "sql.stats: a tree without a schema gets no column stats" {
    const alloc = testing.allocator;
    var fx = try Fixture.setup();
    defer fx.teardown();
    var sink = sql.stats.ColumnSink{
        .forest = fx.forest,
        .catalogs = &fx.catalogs,
    };
    fx.forest.setStatsSink(sink.sink());

    // A rows tree of a table the catalog does not describe.
    const other_id = try createTree(fx.forest, .{
        .namespace = ns,
        .table_id = user_table_id + 1,
    }, .{}, .rows);
    const arloc = fx.arena.allocator();
    const items = try arloc.alloc(Item, 5000);
    for (items, 1..) |*it, egid| {
        it.* = .{
            .key = .{
                .namespace = ns,
                .table_id = user_table_id + 1,
                .primary = try arloc.dupe(u8, &sql.key.encodeEgid(egid)),
            },
            .versions = .{ .one = .{ .ts = 10, .meta = .{}, .value = "xx" } },
        };
    }
    try fx.forest.put(items);
    try fx.flush();
    const cstats = (try fx.forest.treeColumnStats(alloc, ns, other_id)) orelse
        return error.TestExpectedTree;
    defer alloc.free(cstats);
    try testing.expectEqual(@as(usize, 0), cstats.len);
}
