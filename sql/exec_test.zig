// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const testing = std.testing;
const fiber = @import("zfiber");
const sql = @import("sql");
const String = sql.value.String;
const utils = @import("utils");
const zdb = @import("zdb");
const createTree = @import("../zdb/testing.zig").createTree;
const flags = @import("flags");

const exec = sql.exec;
const Batch = exec.Batch;
const BitmapNode = exec.BitmapNode;
const RowNode = exec.RowNode;
const Pred = sql.pred.Pred;
const Table = sql.table.Table;
const Txn = sql.txn.Txn;
const Forest = zdb.forest.Forest;
const Config = zdb.config.Config;
const Item = zdb.kv.Item;
const Key = zdb.kv.Key;
const Meta = zdb.kv.Meta;
const Value = sql.value.Value;
const zroar = zdb.zroar;

const ns: u64 = 16;
const tid: u32 = 16;
/// A posting index's table id, for the tests that create one.
const itid: u32 = 17;
/// A second rows table, the inner side of a join.
const utid: u32 = 18;
const read_ts: u64 = 500;

/// Builds a fixture's committed rows under the table's layout.
const RowBuilder = *const fn (
    a: std.mem.Allocator,
    tbl: *const Table,
) anyerror![]const Item;

/// A Forest in a tmpdir with one tree for (ns, tid) and the built rows,
/// the lock map and oracle a Txn needs, and a hand-built table
/// (a int4, b text) whose layout the rows were marshalled under.
const Fixture = struct {
    tmp: zdb.vfs.TmpDir,
    forest: *Forest,
    /// The forest reads its options through this; freed after it.
    live: *flags.Live(Config),
    /// The forest's SSTs; heap-held so its address survives the move out
    /// of setup. Freed after the forest.
    store: *zdb.vfs.Store,
    /// The database's commit oracle, the server's in a real one;
    /// heap-held for the same reason as the store. Freed after `db`.
    oracle: *sql.oracle.Oracle,
    db: sql.database.Database,
    arena: std.heap.ArenaAllocator,
    tbl: Table,
    /// `u` for the join tests: t's schema under its own name and id,
    /// sharing t's arena (innerTable).
    utbl: Table = undefined,
    /// The scope's one source, over `tbl`; set by `ctx`, once the
    /// fixture has its final address.
    sources: [1]sql.scope.Source = undefined,

    fn setup(build: RowBuilder) !Fixture {
        return setupWith(build, false);
    }

    /// `setup`, with the rows flushed to an L0 SST rather than left in
    /// the memtable.
    fn setupOnDisk(build: RowBuilder) !Fixture {
        return setupWith(build, true);
    }

    fn setupWith(build: RowBuilder, on_disk: bool) !Fixture {
        var arena = std.heap.ArenaAllocator.init(testing.allocator);
        errdefer arena.deinit();
        const a = arena.allocator();

        const logical = [_]sql.schema.LogicalColumn{
            .{ .column_id = 1, .name = "a", .ty = .int4 },
            .{ .column_id = 2, .name = "b", .ty = .text },
        };
        const ps = try sql.schema.compile(
            a,
            .{ .columns = &logical, .current_version = 1 },
            1,
        );
        const columns = try a.alloc(sql.table.Column, 2);
        columns[0] = .{
            .column_id = 1,
            .pos = 0,
            .name = "a",
            .ty = .int4,
            .pkey_position = null,
        };
        columns[1] = .{
            .column_id = 2,
            .pos = 1,
            .name = "b",
            .ty = .text,
            .pkey_position = null,
        };
        const tbl = Table{
            .name = "t",
            .key = .{ .namespace = ns, .table_id = tid },
            .columns = columns,
            .indexes = try a.alloc(sql.table.Index, 0),
            .ps = ps,
            .version = 1,
            .logical = .{
                .columns = try a.dupe(sql.schema.LogicalColumn, &logical),
                .current_version = 1,
            },
            .arena = std.heap.ArenaAllocator.init(testing.allocator),
        };

        var tmp = try zdb.vfs.TmpDir.init(testing.allocator);
        errdefer tmp.deinit();
        const store = try testing.allocator.create(zdb.vfs.Store);
        errdefer testing.allocator.destroy(store);
        store.* = try zdb.vfs.Store.initFile(
            testing.allocator,
            tmp.path,
            zdb.vfs.g(),
        );
        errdefer store.deinit();

        const f_live = try flags.Live(Config).create(
            testing.allocator,
            .{},
        );
        errdefer f_live.destroy();
        const f = try Forest.open(testing.allocator, f_live, store);
        errdefer f.close();
        _ = try createTree(f, .{
            .namespace = ns,
            .table_id = tid,
        }, .{}, .posting_index);
        if (on_disk) {
            // The id-0 placeholder memtable is released, never flushed:
            // write into a real one.
            try f.newMemtable(1);
        }
        try f.put(try build(a, &tbl));
        if (on_disk) {
            try f.newMemtable(2);
            const fl = (try f.buildFlush()) orelse
                return error.TestExpectedFlush;
            var changes = fl.changes;
            defer changes.deinit(testing.allocator);
            try f.applyFlush(3, changes.items, fl.newest_memtable_id);
        }

        const oracle = try testing.allocator.create(sql.oracle.Oracle);
        errdefer testing.allocator.destroy(oracle);
        oracle.* = try sql.oracle.Oracle.init(testing.allocator, 1024);
        errdefer oracle.deinit();

        return .{
            .tmp = tmp,
            .forest = f,
            .live = f_live,
            .store = store,
            .oracle = oracle,
            .db = sql.database.Database.init(
                testing.allocator,
                ns,
                oracle,
            ),
            .arena = arena,
            .tbl = tbl,
        };
    }

    fn teardown(self: *Fixture) void {
        self.tbl.deinit();
        self.db.deinit();
        self.oracle.deinit();
        testing.allocator.destroy(self.oracle);
        self.forest.close();
        self.live.destroy();
        self.store.deinit();
        testing.allocator.destroy(self.store);
        self.tmp.deinit();
        self.arena.deinit();
    }

    fn txn(self: *Fixture) Txn {
        return Txn.init(
            testing.allocator,
            1,
            read_ts,
            1,
            &self.db,
            self.forest,
        );
    }

    fn ctx(self: *Fixture, tx: *Txn, lock: bool) exec.ExecCtx {
        self.sources = .{.{
            .alias = "t",
            .table = &self.tbl,
            .slot = 0,
        }};
        return .{
            .arloc = self.arena.allocator(),
            .scratch = .init(self.arena.allocator()),
            .tx = tx,
            .tbl = &self.tbl,
            .scope = .{ .sources = &self.sources },
            .lock = lock,
        };
    }

    fn col(self: *const Fixture, name: String) *const sql.table.Column {
        return self.tbl.column(name).?;
    }
};

/// A stored row: the egid in the key, (a, b) marshalled under `tbl`.
fn row(
    a: std.mem.Allocator,
    tbl: *const Table,
    egid: u64,
    a_val: i32,
    b_val: String,
) !Item {
    var buf: std.ArrayList(u8) = .empty;
    const cells = [_]Value{ .{ .int4 = a_val }, .{ .text = b_val } };
    const bytes = try sql.row.marshalRow(a, &tbl.ps, &cells, &buf);
    return .{
        .key = .{
            .namespace = ns,
            .table_id = tid,
            .primary = try a.dupe(u8, &sql.key.encodeEgid(egid)),
        },
        .versions = .{ .one = .{ .ts = 100, .meta = .{}, .value = bytes } },
    };
}

fn noRows(_: std.mem.Allocator, _: *const Table) anyerror![]const Item {
    return &.{};
}

/// 2500 rows: a = egid, b alternates "x" (even egid) / "y".
fn alternatingRows(
    a: std.mem.Allocator,
    tbl: *const Table,
) anyerror![]const Item {
    const items = try a.alloc(Item, 2500);
    for (items, 1..) |*it, egid| {
        const b_val: String = if (egid % 2 == 0) "x" else "y";
        it.* = try row(a, tbl, egid, @intCast(egid), b_val);
    }
    return items;
}

/// 400 rows with 1 KiB text — a batch's byte cap fills before its row cap.
fn wideRows(a: std.mem.Allocator, tbl: *const Table) anyerror![]const Item {
    const wide = try a.alloc(u8, 1024);
    @memset(wide, 'w');
    const items = try a.alloc(Item, 400);
    for (items, 1..) |*it, egid| {
        it.* = try row(a, tbl, egid, @intCast(egid), wide);
    }
    return items;
}

/// A one-version row whose value is the caller's storage, pinned.
fn tinyItem(primary: *const [8]u8, value: String) Item {
    return .{
        .key = .{
            .namespace = ns,
            .table_id = tid,
            .primary = primary,
        },
        .versions = .{ .one = .{ .ts = 1, .meta = .{}, .value = value } },
    };
}

/// Commit a txn's wire kvs into the forest the way apply does: every
/// write stamped with the commit ts, then forest.put.
fn commit(
    a: std.mem.Allocator,
    fx: *Fixture,
    tx: *Txn,
    commit_ts: u64,
) !void {
    const kvs = try tx.wireKvs(a);
    const items = try a.alloc(Item, kvs.len);
    for (kvs, items) |kv, *item| {
        item.* = .{
            .key = Key.init(kv.key),
            .versions = .{ .one = .{
                .ts = commit_ts,
                .meta = Meta.fromByte(kv.meta),
                .value = kv.value,
            } },
        };
    }
    try fx.forest.put(items);
}

fn int4Key(a: std.mem.Allocator, v: i32) ![]u8 {
    return sql.key.encodeIndexKey(a, .{ .int4 = v }, null);
}

/// Every egid a fetch over `walk` hands out, in order.
fn walkEgids(
    a: std.mem.Allocator,
    ctx: *exec.ExecCtx,
    walk: exec.IndexWalk,
) ![]const u64 {
    var b = try Batch.init(testing.allocator);
    defer b.deinit();
    var node = RowNode{ .fetch = .{
        .table_id = tid,
        .egids = .{ .walk = walk },
    } };
    defer node.deinit();
    var out: std.ArrayList(u64) = .empty;
    while (try node.next(ctx, &b)) {
        var it = b.selected();
        while (it.next()) |items| {
            const r = &items[0];
            try out.append(a, sql.key.decodeEgid(r.key.primary).?);
        }
    }
    return out.toOwnedSlice(a);
}

fn firstEgid(b: *const Batch) u64 {
    return egidOf(b.row(0));
}

/// The egid of a row's first item.
fn egidOf(items: []const zdb.kv.Item) u64 {
    return sql.key.decodeEgid(items[0].key.primary).?;
}

/// Does `slice` lie inside the batch's own byte buffer?
fn withinBytes(b: *const Batch, slice: String) bool {
    const start = @intFromPtr(b.bytes.items.ptr);
    const end = start + b.bytes.capacity;
    const p = @intFromPtr(slice.ptr);
    return p >= start and p < end;
}

test "sql.exec: Batch row cap, byte cap, growth only when empty" {
    var b = try Batch.init(testing.allocator);
    defer b.deinit();
    const cap0 = b.bytes.capacity;
    try testing.expectEqual(exec.byte_cap, cap0);

    // Row cap: 1024 tiny rows in, the 1025th refused, every slice resolves.
    var keys: [exec.row_cap][8]u8 = undefined;
    for (&keys, 1..) |*k, egid| k.* = sql.key.encodeEgid(egid);
    for (&keys) |*k| {
        try testing.expect(try b.append(&tinyItem(k, "v"), .copy, 0));
    }
    try testing.expect(b.full());
    try testing.expect(!try b.append(&tinyItem(&keys[0], "v"), .copy, 0));
    try testing.expectEqual(@as(usize, exec.row_cap), b.sel.count());
    try testing.expectEqual(cap0, b.bytes.capacity);
    var n: usize = 0;
    var it = b.selected();
    while (it.next()) |items| : (n += 1) {
        const r = &items[0];
        try testing.expectEqual(n + 1, sql.key.decodeEgid(r.key.primary).?);
        try testing.expectEqualStrings("v", r.newest().value);
    }
    try testing.expectEqual(@as(usize, exec.row_cap), n);

    // Byte cap: 1 KiB values fill the bytes long before 1024 rows; the
    // first row that does not fit is refused and the capacity is untouched.
    try b.reset(1);
    try testing.expectEqual(@as(usize, 0), b.sel.count());
    const big: [1024]u8 = @splat(0xAB);
    n = 0;
    try testing.expect(!b.full());
    while (try b.append(&tinyItem(&keys[n], &big), .copy, 0)) n += 1;
    try testing.expectEqual(exec.byte_cap / (8 + big.len), n);
    try testing.expectEqual(n, b.numRows());
    try testing.expectEqual(cap0, b.bytes.capacity);
    // A refusal for bytes closes the fill: full() agrees with append()
    // even though the row limit is far away, and a tiny row that would
    // fit is refused too. reset() reopens.
    try testing.expect(b.full());
    try testing.expect(!try b.append(&tinyItem(&keys[0], "v"), .copy, 0));
    try b.reset(1);
    try testing.expect(!b.full());

    // .none copies the key only; .borrow copies the key only too and
    // keeps the value slice as given — the caller's storage, pinned.
    try testing.expect(try b.append(&tinyItem(&keys[0], &big), .none, 0));
    try testing.expectEqual(@as(usize, 8), b.bytes.items.len);
    try testing.expectEqualStrings("", b.row(0)[0].newest().value);
    try b.reset(1);
    try testing.expect(try b.append(&tinyItem(&keys[0], &big), .borrow, 0));
    try testing.expectEqual(@as(usize, 8), b.bytes.items.len);
    const kept = b.row(0)[0].newest().value;
    try testing.expectEqual(@as([*]const u8, &big), kept.ptr);
    try testing.expectEqual(big.len, kept.len);

    // Borrowed bytes count against the cap as copied ones do: the
    // same number of 1 KiB rows fit, with only their keys in `bytes`.
    try b.reset(1);
    n = 0;
    while (try b.append(&tinyItem(&keys[n], &big), .borrow, 0)) n += 1;
    try testing.expectEqual(exec.byte_cap / (8 + big.len), n);
    try testing.expectEqual(n * 8, b.bytes.items.len);
    try testing.expectEqual(n * big.len, b.borrowed);
    try testing.expect(b.full());

    // One oversized row is admitted into an EMPTY batch by growing.
    try b.reset(1);
    const huge = try testing.allocator.alloc(u8, exec.byte_cap + 1);
    defer testing.allocator.free(huge);
    @memset(huge, 1);
    try testing.expect(try b.append(&tinyItem(&keys[0], huge), .copy, 0));
    try testing.expectEqual(@as(usize, 1), b.numRows());
    try testing.expect(b.bytes.capacity > cap0);
    try testing.expectEqualSlices(u8, huge, b.row(0)[0].newest().value);

    // Borrowed, it is admitted alone too, and the next row is refused.
    try b.reset(1);
    try testing.expect(try b.append(&tinyItem(&keys[0], huge), .borrow, 0));
    try testing.expectEqual(@as(usize, 1), b.numRows());
    try testing.expect(!try b.append(&tinyItem(&keys[1], "v"), .borrow, 0));
    try testing.expect(b.full());
}

test "sql.exec: BitmapNode and_/or_/egids algebra" {
    var fx = try Fixture.setup(&noRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, false);

    const leaf = struct {
        fn make(vals: []const u64) !BitmapNode {
            var bm = try zroar.Bitmap.init(testing.allocator);
            errdefer bm.deinit();
            for (vals) |v| _ = try bm.set(v);
            return .{ .egids = bm };
        }
    }.make;

    var and_kids = [_]BitmapNode{
        try leaf(&.{ 1, 2, 3 }),
        try leaf(&.{ 2, 3, 4 }),
    };
    var and_node = BitmapNode{ .and_ = &and_kids };
    defer and_node.deinit();
    try testing.expect(!and_node.fromIndex());
    var got = try and_node.eval(&ctx);
    defer got.deinit();
    try testing.expectEqual(@as(u64, 2), got.getCardinality());
    try testing.expect(got.contains(2) and got.contains(3));

    var or_kids = [_]BitmapNode{
        try leaf(&.{ 1, 2, 3 }),
        try leaf(&.{ 2, 3, 4 }),
        try leaf(&.{9}),
    };
    var or_node = BitmapNode{ .or_ = &or_kids };
    defer or_node.deinit();
    var got_or = try or_node.eval(&ctx);
    defer got_or.deinit();
    try testing.expectEqual(@as(u64, 5), got_or.getCardinality());
    try testing.expect(got_or.contains(1));
    try testing.expect(got_or.contains(4) and got_or.contains(9));

    // AND with an empty leaf is empty; the leaf's own bitmap is untouched
    // (eval hands out clones).
    var empty_kids = [_]BitmapNode{ try leaf(&.{}), try leaf(&.{ 1, 2 }) };
    var empty_and = BitmapNode{ .and_ = &empty_kids };
    defer empty_and.deinit();
    var got_empty = try empty_and.eval(&ctx);
    defer got_empty.deinit();
    try testing.expect(got_empty.isEmpty());
    try testing.expectEqual(@as(u64, 2), empty_kids[1].egids.getCardinality());
}

test "sql.exec: seq_scan: full ascending batches; pred skips without copying" {
    var fx = try Fixture.setup(&alternatingRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, false);
    var b = try Batch.init(testing.allocator);
    defer b.deinit();

    // No predicate: 2500 rows in 3 batches, all full but the last.
    {
        var node = RowNode{ .seq_scan = .{ .table_id = tid } };
        defer node.deinit();
        var batches: usize = 0;
        var total: usize = 0;
        var last: u64 = 0;
        while (try node.next(&ctx, &b)) : (batches += 1) {
            if (batches < 2) try testing.expect(b.full());
            try testing.expectEqual(b.numRows(), b.sel.count());
            var it = b.selected();
            while (it.next()) |items| : (total += 1) {
                const r = &items[0];
                const egid = sql.key.decodeEgid(r.key.primary).?;
                try testing.expect(egid > last);
                last = egid;
                const a_val = fx.tbl.parseCol(r, fx.col("a"));
                try testing.expectEqual(Value{ .int4 = @intCast(egid) }, a_val);
            }
        }
        try testing.expectEqual(@as(usize, 3), batches);
        try testing.expectEqual(@as(usize, 2500), total);
        try testing.expect(!try node.next(&ctx, &b)); // sticky
    }

    // b = 'x': half the rows. The batch holds the KEYS of matches only;
    // values are borrows into storage the cursor pins, never copied.
    {
        const pred = try sql.pred.colCmp(
            fx.arena.allocator(),
            fx.col("b"),
            .eq,
            .{ .text = "x" },
        );
        var node = RowNode{ .seq_scan = .{ .table_id = tid, .pred = &pred } };
        defer node.deinit();
        var total: usize = 0;
        while (try node.next(&ctx, &b)) {
            try testing.expectEqual(b.numRows() * 8, b.bytes.items.len);
            var it = b.selected();
            while (it.next()) |items| : (total += 1) {
                const r = &items[0];
                try testing.expect(!withinBytes(&b, r.newest().value));
                const b_val = fx.tbl.parseCol(r, fx.col("b"));
                try testing.expectEqualStrings("x", b_val.text);
            }
        }
        try testing.expectEqual(@as(usize, 1250), total);
    }
}

test "sql.exec: seq_scan: count_only counts past its yield points" {
    var fx = try Fixture.setup(&alternatingRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, false);
    var b = try Batch.init(testing.allocator);
    defer b.deinit();

    // 2500 rows: the count yields twice on the way and hands no row over.
    {
        var node = RowNode{ .seq_scan = .{
            .table_id = tid,
            .keep_value = false,
            .count_only = true,
        } };
        defer node.deinit();
        try testing.expect(try node.next(&ctx, &b));
        try testing.expectEqual(@as(u64, 2500), b.counted);
        try testing.expectEqual(@as(usize, 0), b.numRows());
        try testing.expect(!try node.next(&ctx, &b)); // sticky
    }

    // b = 'x': a row the predicate skips still counts toward the yield.
    {
        const pred = try sql.pred.colCmp(
            fx.arena.allocator(),
            fx.col("b"),
            .eq,
            .{ .text = "x" },
        );
        var node = RowNode{ .seq_scan = .{
            .table_id = tid,
            .pred = &pred,
            .keep_value = false,
            .count_only = true,
        } };
        defer node.deinit();
        try testing.expect(try node.next(&ctx, &b));
        try testing.expectEqual(@as(u64, 1250), b.counted);
    }
}

test "sql.exec: seq_scan: borrowed values outlive the blocks the walk left" {
    var fx = try Fixture.setupOnDisk(&wideRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, false);
    var b = try Batch.init(testing.allocator);
    defer b.deinit();

    // 400 rows of 1 KiB across several 16 KiB SST blocks: only keys
    // land in `bytes`; values are borrows into blocks the cursor
    // pinned — and every one still reads after the walk moved past
    // its block. The borrows count against the byte cap, so the rows
    // come in two fills, the first as many as the cap holds.
    var node = RowNode{ .seq_scan = .{ .table_id = tid } };
    defer node.deinit();
    try testing.expect(try node.next(&ctx, &b));
    const per_row = 8 + b.row(0)[0].newest().value.len;
    try testing.expectEqual(exec.byte_cap / per_row, b.numRows());
    try testing.expectEqual(b.numRows() * 8, b.bytes.items.len);
    const pins = &node.seq_scan.cursor.?.pins;
    try testing.expect(pins.items.len >= 2);
    var seen: u64 = 0;
    var fills: usize = 1;
    while (true) {
        var it = b.selected();
        while (it.next()) |items| {
            const r = &items[0];
            try testing.expect(!withinBytes(&b, r.newest().value));
            seen += 1;
            try testing.expectEqual(seen, sql.key.decodeEgid(r.key.primary).?);
            const a_val = fx.tbl.parseCol(r, fx.col("a"));
            try testing.expectEqual(Value{ .int4 = @intCast(seen) }, a_val);
            const b_val = fx.tbl.parseCol(r, fx.col("b"));
            try testing.expectEqual(@as(usize, 1024), b_val.text.len);
            try testing.expectEqual(@as(u8, 'w'), b_val.text[1023]);
        }
        // The next fill lets the previous rows go.
        if (!try node.next(&ctx, &b)) break;
        fills += 1;
    }
    try testing.expectEqual(@as(u64, 400), seen);
    try testing.expectEqual(@as(usize, 2), fills);
    try testing.expectEqual(@as(usize, 0), pins.items.len);
}

/// Three rows whose values alone are past the batch's byte cap.
fn hugeRows(a: std.mem.Allocator, tbl: *const Table) anyerror![]const Item {
    const huge = try a.alloc(u8, exec.byte_cap + 1024);
    @memset(huge, 'h');
    const items = try a.alloc(Item, 3);
    for (items, 1..) |*it, egid| {
        it.* = try row(a, tbl, egid, @intCast(egid), huge);
    }
    return items;
}

test "sql.exec: seq_scan: a row past the byte cap is a fill of its own" {
    var fx = try Fixture.setupOnDisk(&hugeRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, false);
    var b = try Batch.init(testing.allocator);
    defer b.deinit();

    // `SELECT b FROM rec` over rows wider than the cap: each fill
    // holds one row, borrowed, and its block is let go before the
    // next is pinned, so a scan holds one row's block at a time.
    var node = RowNode{ .seq_scan = .{ .table_id = tid } };
    defer node.deinit();
    var fills: u64 = 0;
    while (try node.next(&ctx, &b)) {
        fills += 1;
        try testing.expectEqual(@as(usize, 1), b.numRows());
        try testing.expectEqual(exec.byte_cap, b.bytes.capacity);
        var it = b.selected();
        const r = &it.next().?[0];
        try testing.expectEqual(fills, sql.key.decodeEgid(r.key.primary).?);
        const b_val = fx.tbl.parseCol(r, fx.col("b"));
        try testing.expectEqual(exec.byte_cap + 1024, b_val.text.len);
        try testing.expectEqual(@as(u8, 'h'), b_val.text[b_val.text.len - 1]);
    }
    try testing.expectEqual(@as(u64, 3), fills);
    const pins = &node.seq_scan.cursor.?.pins;
    try testing.expectEqual(@as(usize, 0), pins.items.len);
}

test "sql.exec: row_limit bounds a fill — a LIMIT pulls only what it needs" {
    var fx = try Fixture.setup(&alternatingRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, false);
    var b = try Batch.init(testing.allocator);
    defer b.deinit();
    b.row_limit = 10;

    var node = RowNode{ .seq_scan = .{ .table_id = tid } };
    defer node.deinit();
    try testing.expect(try node.next(&ctx, &b));
    try testing.expectEqual(@as(usize, 10), b.numRows());
    try testing.expect(b.full());
    // The scan stopped AT the limit — nothing was pulled past row 10.
    try testing.expect(try node.next(&ctx, &b));
    try testing.expectEqual(@as(u64, 11), firstEgid(&b));
    // Raising the limit takes effect on the next fill.
    b.row_limit = exec.row_cap;
    try testing.expect(try node.next(&ctx, &b));
    try testing.expectEqual(@as(usize, exec.row_cap), b.numRows());
    try testing.expectEqual(@as(u64, 21), firstEgid(&b));
}

test "sql.exec: fetch: no row locks of its own, held row across batches" {
    var fx = try Fixture.setup(&wideRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, true);
    var b = try Batch.init(testing.allocator);
    defer b.deinit();

    // egids 1..300 plus one that does not exist — a literal id, so it
    // is skipped quietly.
    var bm = try zroar.Bitmap.init(testing.allocator);
    for (1..301) |egid| _ = try bm.set(egid);
    _ = try bm.set(9_999);
    var leaf = BitmapNode{ .egids = bm };

    // The fetch owns its bitmap tree: one deinit frees the leaf too.
    var node = RowNode{ .fetch = .{
        .table_id = tid,
        .egids = .{ .set = .{ .node = &leaf } },
    } };
    defer node.deinit();
    try testing.expectEqual(@as(usize, 0), tx.held_rows.items.len);
    var batches: usize = 0;
    var total: usize = 0;
    var last: u64 = 0;
    while (try node.next(&ctx, &b)) : (batches += 1) {
        // 1 KiB rows, copied: the byte cap ends a batch well before
        // 300 rows.
        try testing.expect(b.numRows() < 300);
        var it = b.selected();
        while (it.next()) |items| : (total += 1) {
            const r = &items[0];
            const egid = sql.key.decodeEgid(r.key.primary).?;
            try testing.expect(egid > last);
            last = egid;
        }
    }
    try testing.expectEqual(@as(usize, 300), total);
    try testing.expect(batches >= 2);
    // Row locks are Materialize's, on the output: a bare fetch under a
    // locking ctx takes none.
    try testing.expectEqual(@as(usize, 0), tx.held_rows.items.len);
}

test "sql.exec: fetch: a bitmap wider than one chunk, with a residual" {
    var fx = try Fixture.setup(&alternatingRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, false);
    var b = try Batch.init(testing.allocator);
    defer b.deinit();

    // Every egid, so the fetch reads three chunks (1024 + 1024 + 452),
    // and a residual that keeps the odd ones.
    var bm = try zroar.Bitmap.init(testing.allocator);
    for (1..2501) |egid| _ = try bm.set(egid);
    var leaf = BitmapNode{ .egids = bm };
    const pred = try sql.pred.colCmp(
        fx.arena.allocator(),
        fx.col("b"),
        .eq,
        .{ .text = "y" },
    );
    var node = RowNode{ .fetch = .{
        .table_id = tid,
        .egids = .{ .set = .{ .node = &leaf } },
        .pred = &pred,
    } };
    defer node.deinit();

    var total: usize = 0;
    var last: u64 = 0;
    while (try node.next(&ctx, &b)) {
        var it = b.selected();
        while (it.next()) |items| : (total += 1) {
            const r = &items[0];
            const egid = sql.key.decodeEgid(r.key.primary).?;
            try testing.expect(egid > last);
            try testing.expect(egid % 2 == 1);
            last = egid;
        }
    }
    try testing.expectEqual(@as(usize, 1250), total);
    try testing.expectEqual(@as(u64, 2499), last);
    // Every key of the bitmap was recorded as a read.
    try testing.expectEqual(@as(usize, 2500), tx.cur.reads.items.len);
}

test "sql.exec: filter clears bits and copies nothing" {
    var fx = try Fixture.setup(&alternatingRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, false);
    var b = try Batch.init(testing.allocator);
    defer b.deinit();

    const pred = try sql.pred.colCmp(
        fx.arena.allocator(),
        fx.col("b"),
        .eq,
        .{ .text = "y" },
    );
    var scan = RowNode{ .seq_scan = .{ .table_id = tid } };
    var node = RowNode{ .filter = .{ .child = &scan, .pred = &pred } };
    defer node.deinit();
    var total: usize = 0;
    while (try node.next(&ctx, &b)) {
        // Every scanned row is still in the batch; only the bits changed.
        try testing.expectEqual(b.numRows() * 8, b.bytes.items.len);
        try testing.expect(b.sel.count() < b.numRows());
        var it = b.selected();
        while (it.next()) |items| : (total += 1) {
            const r = &items[0];
            const b_val = fx.tbl.parseCol(r, fx.col("b"));
            try testing.expectEqualStrings("y", b_val.text);
        }
    }
    try testing.expectEqual(@as(usize, 1250), total);
}

test "sql.exec: materialize: ascending arena copies, locks held, streams back" {
    var fx = try Fixture.setup(&alternatingRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, true);
    var b = try Batch.init(testing.allocator);
    defer b.deinit();

    const pred = try sql.pred.colCmp(
        fx.arena.allocator(),
        fx.col("b"),
        .eq,
        .{ .text = "x" },
    );
    var scan = RowNode{ .seq_scan = .{ .table_id = tid, .pred = &pred } };
    var node = RowNode{ .materialize = .{ .child = &scan } };
    defer node.deinit();

    const rows = try node.materialize.gatherAndLockRows(&ctx, &b);
    try testing.expectEqual(@as(usize, 1250), rows.len);
    try testing.expectEqual(@as(usize, 1250), tx.held_rows.items.len);
    var last: u64 = 0;
    for (rows) |*r| {
        const egid = sql.key.decodeEgid(r.key.primary).?;
        try testing.expect(egid > last);
        last = egid;
        const a_val = fx.tbl.parseCol(r, fx.col("a"));
        try testing.expectEqual(Value{ .int4 = @intCast(egid) }, a_val);
    }
    // The copies outlive the batch: refill it and the rows still read.
    try b.reset(1);
    const first = fx.tbl.parseCol(&rows[0], fx.col("a"));
    try testing.expectEqual(Value{ .int4 = 2 }, first);

    // Second call is idempotent; next() streams the capture in batches
    // by reference: the batch's bytes stay empty, rows point into the
    // arena.
    const again = try node.materialize.gatherAndLockRows(&ctx, &b);
    try testing.expectEqual(rows.ptr, again.ptr);
    var total: usize = 0;
    var batches: usize = 0;
    while (try node.next(&ctx, &b)) : (batches += 1) {
        try testing.expectEqual(@as(usize, 0), b.bytes.items.len);
        var it = b.selected();
        while (it.next()) |items| : (total += 1) {
            const r = &items[0];
            const want = rows[total].key.primary.ptr;
            try testing.expectEqual(want, r.key.primary.ptr);
        }
    }
    try testing.expectEqual(@as(usize, 1250), total);
    try testing.expectEqual(@as(usize, 2), batches);
}

test "sql.exec: materialize over a fetch locks the output rows only" {
    var fx = try Fixture.setup(&alternatingRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, true);
    var b = try Batch.init(testing.allocator);
    defer b.deinit();

    // egids 1..300 plus an absent one; the residual keeps the even
    // ones. Locks land on the 150 rows that come OUT — not on the odd
    // rows the residual dropped, not on the absent id.
    var bm = try zroar.Bitmap.init(testing.allocator);
    for (1..301) |egid| _ = try bm.set(egid);
    _ = try bm.set(9_999);
    var leaf = BitmapNode{ .egids = bm };
    const pred = try sql.pred.colCmp(
        fx.arena.allocator(),
        fx.col("b"),
        .eq,
        .{ .text = "x" },
    );
    var fetch = RowNode{ .fetch = .{
        .table_id = tid,
        .egids = .{ .set = .{ .node = &leaf } },
        .pred = &pred,
    } };
    var node = RowNode{ .materialize = .{ .child = &fetch } };
    defer node.deinit();

    const rows = try node.materialize.gatherAndLockRows(&ctx, &b);
    try testing.expectEqual(@as(usize, 150), rows.len);
    try testing.expectEqual(@as(usize, 150), tx.held_rows.items.len);
    for (rows) |r| {
        const egid = sql.key.decodeEgid(r.key.primary).?;
        try testing.expect(egid % 2 == 0);
    }
}

test "sql.exec: materialize without lock streams the child, bounded" {
    var fx = try Fixture.setup(&alternatingRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, false);
    var b = try Batch.init(testing.allocator);
    defer b.deinit();

    // LIMIT 1500 across two fills: a full batch, then exactly the rest
    // — the source is never asked past row 1500.
    var scan = RowNode{ .seq_scan = .{ .table_id = tid } };
    var capped = RowNode{ .materialize = .{
        .child = &scan,
        .remaining = 1500,
    } };
    defer capped.deinit();
    try testing.expect(try capped.next(&ctx, &b));
    try testing.expectEqual(@as(usize, exec.row_cap), b.numRows());
    try testing.expect(try capped.next(&ctx, &b));
    try testing.expectEqual(@as(usize, 476), b.numRows());
    try testing.expectEqual(@as(u64, 1025), firstEgid(&b));
    try testing.expect(!try capped.next(&ctx, &b));
    try testing.expectEqual(@as(usize, 0), b.numRows());

    // LIMIT 0 never touches the child: no cursor, no scan recorded.
    var scan2 = RowNode{ .seq_scan = .{ .table_id = tid } };
    var none = RowNode{ .materialize = .{ .child = &scan2, .remaining = 0 } };
    defer none.deinit();
    try testing.expect(!try none.next(&ctx, &b));
    try testing.expect(scan2.seq_scan.cursor == null);

    // Unbounded, on the same batch the LIMIT left at 476: the root
    // sets the bound before every fill, so the batches are full again
    // and the scan's rows pass straight through — keys in the batch's
    // bytes, nothing gathered, nothing locked.
    var scan3 = RowNode{ .seq_scan = .{ .table_id = tid } };
    var node = RowNode{ .materialize = .{ .child = &scan3 } };
    defer node.deinit();
    var total: usize = 0;
    var batches: usize = 0;
    while (try node.next(&ctx, &b)) : (batches += 1) {
        try testing.expect(b.bytes.items.len > 0);
        if (batches < 2)
            try testing.expectEqual(@as(usize, exec.row_cap), b.numRows());
        total += b.sel.count();
    }
    try testing.expectEqual(@as(usize, 2500), total);
    try testing.expectEqual(@as(usize, 3), batches);
    try testing.expectEqual(@as(usize, 0), tx.held_rows.items.len);
    try testing.expect(node.materialize.rows == null);
}

test "sql.exec: materialize with lock and a limit locks the limited rows" {
    var fx = try Fixture.setup(&alternatingRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, true);
    var b = try Batch.init(testing.allocator);
    defer b.deinit();

    // FOR UPDATE ... LIMIT 100 over the 1250 matches: the gather stops
    // at 100, so 100 rows are locked — the first 100 even egids — and
    // next() streams exactly those back.
    const pred = try sql.pred.colCmp(
        fx.arena.allocator(),
        fx.col("b"),
        .eq,
        .{ .text = "x" },
    );
    var scan = RowNode{ .seq_scan = .{ .table_id = tid, .pred = &pred } };
    var node = RowNode{ .materialize = .{ .child = &scan, .remaining = 100 } };
    defer node.deinit();

    const rows = try node.materialize.gatherAndLockRows(&ctx, &b);
    try testing.expectEqual(@as(usize, 100), rows.len);
    try testing.expectEqual(@as(usize, 100), tx.held_rows.items.len);
    for (rows, 1..) |r, i| {
        const egid = sql.key.decodeEgid(r.key.primary).?;
        try testing.expectEqual(@as(u64, 2 * i), egid);
    }
    try testing.expect(try node.next(&ctx, &b));
    try testing.expectEqual(@as(usize, 100), b.sel.count());
    try testing.expect(!try node.next(&ctx, &b));
}

test "sql.exec: sort under max_rows holds and returns the first rows only" {
    var fx = try Fixture.setup(&alternatingRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, false);
    var b = try Batch.init(testing.allocator);
    defer b.deinit();

    const on_a = sql.expr.Node{ .column = .{ .slot = 0, .col = fx.col("a") } };
    const on_b = sql.expr.Node{ .column = .{ .slot = 0, .col = fx.col("b") } };
    const K = exec.SortKey;
    const b_asc = K{ .node = &on_b, .desc = false, .nulls_first = false };
    const a_desc = K{ .node = &on_a, .desc = true, .nulls_first = true };

    // ORDER BY b LIMIT 5: 1250 rows tie on "x", and the five that came
    // first stay first, as the unbounded sort has them.
    var scan = RowNode{ .seq_scan = .{ .table_id = tid } };
    var ties = RowNode{ .sort = .{
        .child = &scan,
        .keys = &.{b_asc},
        .max_rows = 5,
    } };
    defer ties.deinit();
    try testing.expect(try ties.next(&ctx, &b));
    try testing.expectEqual(@as(usize, 5), b.sel.count());
    var it = b.selected();
    var want: u64 = 2;
    while (it.next()) |items| : (want += 2)
        try testing.expectEqual(want, egidOf(items));
    try testing.expect(!try ties.next(&ctx, &b));

    // ORDER BY b, a DESC with LIMIT 3 OFFSET 4: the rows that win
    // arrive last, so every one held is pushed out on the way.
    var scan2 = RowNode{ .seq_scan = .{ .table_id = tid } };
    var top = RowNode{ .sort = .{
        .child = &scan2,
        .keys = &.{ b_asc, a_desc },
        .max_rows = 7,
    } };
    defer top.deinit();
    try testing.expect(try top.next(&ctx, &b));
    try testing.expectEqual(@as(usize, 7), b.sel.count());
    it = b.selected();
    want = 2500;
    while (it.next()) |items| : (want -= 2)
        try testing.expectEqual(want, egidOf(items));

    // A max_rows past the table is the whole sort; LIMIT 0 reads nothing.
    var scan3 = RowNode{ .seq_scan = .{ .table_id = tid } };
    var all = RowNode{ .sort = .{
        .child = &scan3,
        .keys = &.{a_desc},
        .max_rows = 5000,
    } };
    defer all.deinit();
    var total: usize = 0;
    want = 2500;
    while (try all.next(&ctx, &b)) {
        it = b.selected();
        while (it.next()) |items| : (want -= 1)
            try testing.expectEqual(want, egidOf(items));
        total += b.sel.count();
    }
    try testing.expectEqual(@as(usize, 2500), total);

    // What a sort holds follows its max_rows: the few rows of the
    // first two against the table of the third.
    const whole = all.sort.row_arena.?.queryCapacity();
    try testing.expect(ties.sort.row_arena.?.queryCapacity() < whole / 20);
    try testing.expect(top.sort.row_arena.?.queryCapacity() < whole / 20);

    var scan4 = RowNode{ .seq_scan = .{ .table_id = tid } };
    var none = RowNode{ .sort = .{
        .child = &scan4,
        .keys = &.{a_desc},
        .max_rows = 0,
    } };
    defer none.deinit();
    try testing.expect(!try none.next(&ctx, &b));
}

test "sql.exec: orderKeys: direction, NULLs, and the first key that differs" {
    const int = struct {
        fn of(n: i32) Value {
            return .{ .int4 = n };
        }
    }.of;
    const leaf = sql.expr.Node{ .value = .null_value };
    const K = exec.SortKey;
    const asc = K{ .node = &leaf, .desc = false, .nulls_first = false };
    const desc = K{ .node = &leaf, .desc = true, .nulls_first = true };
    const asc_nf = K{ .node = &leaf, .desc = false, .nulls_first = true };
    const ord = exec.orderKeys;
    const lt = std.math.Order.lt;
    const gt = std.math.Order.gt;
    const eq = std.math.Order.eq;
    const nul = Value.null_value;

    try testing.expectEqual(lt, ord(&.{asc}, &.{int(1)}, &.{int(2)}));
    try testing.expectEqual(gt, ord(&.{desc}, &.{int(1)}, &.{int(2)}));
    try testing.expectEqual(eq, ord(&.{asc}, &.{int(2)}, &.{int(2)}));
    // ASC: NULL after every value; DESC: before; NULLS FIRST on ASC too.
    try testing.expectEqual(gt, ord(&.{asc}, &.{nul}, &.{int(9)}));
    try testing.expectEqual(lt, ord(&.{desc}, &.{nul}, &.{int(9)}));
    try testing.expectEqual(lt, ord(&.{asc_nf}, &.{nul}, &.{int(9)}));
    try testing.expectEqual(eq, ord(&.{asc}, &.{nul}, &.{nul}));
    // The second key decides a tie on the first.
    try testing.expectEqual(
        gt,
        ord(&.{ asc, desc }, &.{ int(1), int(5) }, &.{ int(1), int(7) }),
    );
    // Numbers of different kinds compare by value.
    try testing.expectEqual(
        lt,
        ord(&.{asc}, &.{.{ .int8 = 2 }}, &.{.{ .float8 = 2.5 }}),
    );
    // NaN sorts above every number, equal to itself, and before NULL.
    const nan = Value{ .float8 = std.math.nan(f64) };
    const inf = Value{ .float8 = std.math.inf(f64) };
    try testing.expectEqual(gt, ord(&.{asc}, &.{nan}, &.{inf}));
    try testing.expectEqual(lt, ord(&.{asc}, &.{inf}, &.{nan}));
    try testing.expectEqual(eq, ord(&.{asc}, &.{nan}, &.{nan}));
    try testing.expectEqual(lt, ord(&.{desc}, &.{nan}, &.{inf}));
    try testing.expectEqual(lt, ord(&.{asc}, &.{nan}, &.{nul}));
    try testing.expectEqual(
        gt,
        ord(&.{asc}, &.{.{ .float4 = std.math.nan(f32) }}, &.{inf}),
    );
}

test "sql.exec: fetch over an index walk: key order, pending ops merged" {
    var fx = try Fixture.setup(&alternatingRows);
    defer fx.teardown();
    _ = try createTree(fx.forest, .{
        .namespace = ns,
        .table_id = itid,
    }, .{}, .posting_index);
    const a = fx.arena.allocator();
    const k5 = try int4Key(a, 5);
    const k10 = try int4Key(a, 10);
    const k20 = try int4Key(a, 20);
    const k30 = try int4Key(a, 30);
    const k_null = try sql.key.encodeIndexKey(a, .null_value, null);

    // Committed postings: 10 → {2, 5}, 20 → {1, 6}, 30 → {3}, NULL →
    // {4}. The rows' own a is their egid; the walk trusts the index,
    // as a statement does, and nothing here re-checks it.
    {
        var tx = fx.txn();
        defer tx.deinit();
        try tx.putPosting(itid, k10, 2, .add);
        try tx.putPosting(itid, k10, 5, .add);
        try tx.putPosting(itid, k20, 1, .add);
        try tx.putPosting(itid, k20, 6, .add);
        try tx.putPosting(itid, k30, 3, .add);
        try tx.putPosting(itid, k_null, 4, .add);
        try commit(a, &fx, &tx, 300);
    }

    var tx = fx.txn();
    defer tx.deinit();
    var ctx = fx.ctx(&tx, false);
    const whole = exec.IndexRange{
        .index_table_id = itid,
        .lo = sql.key.values_from,
        .hi = sql.key.keys_end,
        .unique = false,
    };
    // Keys ascending, NULL's last, egids ascending within a key.
    try testing.expectEqualSlices(
        u64,
        &.{ 2, 5, 1, 6, 3, 4 },
        try walkEgids(a, &ctx, .{ .range = whole }),
    );

    // Pending in this txn: a key only it knows (5 → {7}) takes its
    // turn first; 30 is emptied and skipped; 10 swaps 5 for 8.
    try tx.putPosting(itid, k5, 7, .add);
    try tx.putPosting(itid, k30, 3, .remove);
    try tx.putPosting(itid, k10, 5, .remove);
    try tx.putPosting(itid, k10, 8, .add);
    try testing.expectEqualSlices(
        u64,
        &.{ 7, 2, 8, 1, 6, 4 },
        try walkEgids(a, &ctx, .{ .range = whole }),
    );
    // A range: from 10, and values_end leaves NULL's entry out.
    const from10 = exec.IndexRange{
        .index_table_id = itid,
        .lo = k10,
        .hi = sql.key.values_end,
        .unique = false,
    };
    try testing.expectEqualSlices(
        u64,
        &.{ 2, 8, 1, 6 },
        try walkEgids(a, &ctx, .{ .range = from10 }),
    );

    // ORDER BY n DESC: keys descending, NULL's first, the same range
    // and pending fold; egids within a key still ascend.
    try testing.expectEqualSlices(
        u64,
        &.{ 4, 1, 6, 2, 8, 7 },
        try walkEgids(a, &ctx, .{ .range = whole, .dir = .reverse }),
    );
    try testing.expectEqualSlices(
        u64,
        &.{ 1, 6, 2, 8 },
        try walkEgids(a, &ctx, .{ .range = from10, .dir = .reverse }),
    );
}

test "sql.exec: Batch rows of two slots, one left absent" {
    var b = try Batch.init(testing.allocator);
    defer b.deinit();
    const k1 = sql.key.encodeEgid(1);
    const k2 = sql.key.encodeEgid(2);
    const one = itemOf(&k1, "a");
    const two = itemOf(&k2, "b");
    // (1, 2) matched; 1 again with nothing on the other side.
    const rows = [_]zdb.kv.Item{ one, two, one, sql.expr.Row.absent };

    try b.reset(2);
    try testing.expectEqual(@as(usize, 4), b.appendRefs(&rows));
    try testing.expectEqual(@as(usize, 2), b.numRows());
    var it = b.selected();
    const first = it.next().?;
    try testing.expectEqual(@as(usize, 2), first.len);
    try testing.expectEqual(@as(u64, 1), egidOf(first));
    try testing.expectEqual(@as(u64, 2), egidOf(first[1..]));
    const second = it.next().?;
    try testing.expect(sql.expr.Row.present(&second[0]));
    try testing.expect(!sql.expr.Row.present(&second[1]));
    try testing.expect(it.next() == null);
    try testing.expectEqualSlices(zdb.kv.Item, &rows, b.row(0).ptr[0..4]);

    // The row limit bounds rows, not items, and a narrower reset keeps
    // the wider capacity.
    b.row_limit = 1;
    try b.reset(2);
    try testing.expectEqual(@as(usize, 2), b.appendRefs(&rows));
    try testing.expectEqual(@as(usize, 1), b.numRows());
    try b.reset(1);
    try testing.expect(b.items.capacity >= 2 * exec.row_cap);
}

fn itemOf(key: *const [8]u8, value: String) zdb.kv.Item {
    return .{
        .key = .{ .namespace = 1, .table_id = tid, .primary = key },
        .versions = .{ .one = .{ .ts = 1, .meta = .raw, .value = value } },
    };
}

/// `u`, the inner table of the join tests: three rows under table
/// `utid`, a = 10, 20, 30 (egids 1, 2, 3), with a posting index on a
/// in tree `itid`, committed.
fn innerTable(fx: *Fixture) !void {
    const a = fx.arena.allocator();
    fx.utbl = fx.tbl;
    fx.utbl.name = "u";
    fx.utbl.key.table_id = utid;
    _ = try createTree(fx.forest, .{
        .namespace = ns,
        .table_id = utid,
    }, .{}, .rows);
    _ = try createTree(fx.forest, .{
        .namespace = ns,
        .table_id = itid,
    }, .{}, .posting_index);
    const items = try a.alloc(Item, 3);
    for (items, 1..) |*it, egid| {
        it.* = try row(a, &fx.tbl, egid, @intCast(egid * 10), "u");
        it.key.table_id = utid;
    }
    try fx.forest.put(items);

    var tx = fx.txn();
    defer tx.deinit();
    for (1..4) |egid| {
        const key = try int4Key(a, @intCast(egid * 10));
        try tx.putPosting(itid, key, egid, .add);
    }
    try commit(a, &fx.*, &tx, 300);
}

/// `t` in slot 0 and `u` in slot 1, the join tests' scope; the same
/// schema under two table ids.
fn joinSources(fx: *Fixture) [2]sql.scope.Source {
    return .{
        .{
            .alias = "t",
            .table = &fx.tbl,
            .slot = 0,
        },
        .{
            .alias = "u",
            .table = &fx.utbl,
            .slot = 1,
        },
    };
}

/// A pair's egids, outer then inner; 0 for an absent inner.
const Pair = struct { outer: u64, inner: u64 };

fn pairsOf(
    a: std.mem.Allocator,
    ctx: *exec.ExecCtx,
    join: *RowNode,
) ![]const Pair {
    var b = try Batch.init(testing.allocator);
    defer b.deinit();
    var out: std.ArrayList(Pair) = .empty;
    while (try join.next(ctx, &b)) {
        var it = b.selected();
        while (it.next()) |items| {
            try testing.expectEqual(@as(usize, 2), items.len);
            try out.append(a, .{
                .outer = egidOf(items),
                .inner = if (sql.expr.Row.present(&items[1]))
                    egidOf(items[1..])
                else
                    0,
            });
        }
    }
    return out.toOwnedSlice(a);
}

test "sql.exec: index join pairs outer rows with the rows their key names" {
    var fx = try Fixture.setup(&alternatingRows);
    defer fx.teardown();
    try innerTable(&fx);
    const a = fx.arena.allocator();

    var tx = fx.txn();
    defer tx.deinit();
    const sources = joinSources(&fx);
    var ctx = fx.ctx(&tx, false);
    ctx.scope = .{ .sources = &sources };

    // t.a = u.a over t's first 40 rows: 10, 20 and 30 have a partner.
    const key = try a.create(sql.expr.Node);
    key.* = .{ .column = .{ .slot = 0, .col = fx.col("a") } };
    const upto40 = try sql.pred.colCmp(a, fx.col("a"), .le, .{ .int4 = 40 });
    const inner = exec.IndexJoin.Inner{
        .table_id = utid,
        .slot = 1,
        .index_table_id = itid,
        .unique = false,
    };
    var outer = RowNode{ .seq_scan = .{ .table_id = tid, .pred = &upto40 } };
    var join = RowNode{ .index_join = .{
        .outer = &outer,
        .key_expr = key,
        .inner = inner,
        .kind = .inner,
    } };
    defer join.deinit();
    try testing.expectEqualSlices(Pair, &.{
        .{ .outer = 10, .inner = 1 },
        .{ .outer = 20, .inner = 2 },
        .{ .outer = 30, .inner = 3 },
    }, try pairsOf(a, &ctx, &join));

    // LEFT keeps every outer row, the 37 without a partner once with
    // the inner slot absent; a match term on the inner side turns the
    // pairs it fails into unmatched rows.
    const u_is_20 = try a.create(Pred);
    const u_a = try a.create(sql.expr.Node);
    u_a.* = .{ .column = .{ .slot = 1, .col = fx.col("a") } };
    const twenty = try a.create(sql.expr.Node);
    twenty.* = .{ .value = .{ .int4 = 20 } };
    u_is_20.* = .{ .cmp = .{ .lhs = u_a, .op = .eq, .rhs = twenty } };
    var outer2 = RowNode{ .seq_scan = .{ .table_id = tid, .pred = &upto40 } };
    var left = RowNode{ .index_join = .{
        .outer = &outer2,
        .key_expr = key,
        .inner = inner,
        .kind = .left,
        .match = u_is_20,
    } };
    defer left.deinit();
    const pairs = try pairsOf(a, &ctx, &left);
    try testing.expectEqual(@as(usize, 40), pairs.len);
    for (pairs, 1..) |p, egid| {
        try testing.expectEqual(egid, p.outer);
        try testing.expectEqual(@as(u64, if (egid == 20) 2 else 0), p.inner);
    }
}

test "sql.exec: index join resumes across batches and fills" {
    var fx = try Fixture.setup(&alternatingRows);
    defer fx.teardown();
    try innerTable(&fx);
    const a = fx.arena.allocator();

    var tx = fx.txn();
    defer tx.deinit();
    const sources = joinSources(&fx);
    var ctx = fx.ctx(&tx, false);
    ctx.scope = .{ .sources = &sources };

    // Every row of t under LEFT: 2500 rows over three outer fills,
    // each row out once, in order, 3 of them paired.
    const key = try a.create(sql.expr.Node);
    key.* = .{ .column = .{ .slot = 0, .col = fx.col("a") } };
    var outer = RowNode{ .seq_scan = .{ .table_id = tid } };
    var left = RowNode{ .index_join = .{
        .outer = &outer,
        .key_expr = key,
        .inner = .{
            .table_id = utid,
            .slot = 1,
            .index_table_id = itid,
            .unique = false,
        },
        .kind = .left,
    } };
    defer left.deinit();
    const pairs = try pairsOf(a, &ctx, &left);
    try testing.expectEqual(@as(usize, 2500), pairs.len);
    var matched: usize = 0;
    for (pairs, 1..) |p, egid| {
        try testing.expectEqual(egid, p.outer);
        if (p.inner != 0) matched += 1;
    }
    try testing.expectEqual(@as(usize, 3), matched);
}

/// A memory table of (n int4, s text) with three rows, the second's
/// text NULL, as a FROM source under `alias`.
fn memRows(arloc: std.mem.Allocator) !*sql.memtable.MemTable {
    const mem = try sql.memtable.MemTable.init(arloc, ns, "m", &.{
        .{ .name = "n", .ty = .int4 },
        .{ .name = "s", .ty = .text },
    });
    try mem.append(&.{ .{ .int4 = 1 }, .{ .text = "one" } });
    try mem.append(&.{ .{ .int4 = 2 }, .null_value });
    try mem.append(&.{ .{ .int4 = 3 }, .{ .text = "three" } });
    return mem;
}

test "sql.exec: a memory table scans like a stored one; cells and egids read" {
    var fx = try Fixture.setup(noRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    const arloc = fx.arena.allocator();

    const mem = try memRows(arloc);
    var sources = [_]sql.scope.Source{mem.source("m", 0)};
    var ctx = exec.ExecCtx{
        .arloc = arloc,
        .scratch = .init(arloc),
        .tx = &tx,
        .tbl = &mem.tbl,
        .scope = .{ .sources = &sources },
        .lock = false,
    };
    defer ctx.deinit();
    var plan = try sql.plan.plan(arloc, ctx.scope, &.{ .source = 0 }, null, .{
        .read_ts = read_ts,
    });
    defer plan.deinit();
    try testing.expect(plan.root.materialize.child.* == .mem_scan);

    var batch = try Batch.init(testing.allocator);
    defer batch.deinit();
    try testing.expect(try plan.root.next(&ctx, &batch));
    try testing.expectEqual(3, batch.sel.count());

    const n_col = sql.scope.ColumnAt{ .slot = 0, .col = mem.tbl.column("n").? };
    const s_col = sql.scope.ColumnAt{ .slot = 0, .col = mem.tbl.column("s").? };
    const egid = sql.scope.ColumnAt{
        .slot = 0,
        .col = mem.tbl.column("egid").?,
    };
    var it = batch.selected();
    const r1 = ctx.row(it.next().?);
    try testing.expectEqual(Value{ .int4 = 1 }, r1.cell(n_col));
    try testing.expectEqualStrings("one", r1.cell(s_col).text);
    try testing.expectEqual(Value{ .uint8 = 1 }, r1.cell(egid));
    const r2 = ctx.row(it.next().?);
    try testing.expectEqual(Value{ .int4 = 2 }, r2.cell(n_col));
    try testing.expectEqual(Value.null_value, r2.cell(s_col));
    const r3 = ctx.row(it.next().?);
    try testing.expectEqual(Value{ .uint8 = 3 }, r3.cell(egid));
    try testing.expectEqual(null, it.next());
    // One fill holds them all; the next says the table is read.
    try testing.expect(!try plan.root.next(&ctx, &batch));
}

test "sql.exec: a memory scan takes a predicate and a LIMIT as a scan does" {
    var fx = try Fixture.setup(noRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    const arloc = fx.arena.allocator();

    const mem = try memRows(arloc);
    var sources = [_]sql.scope.Source{mem.source("m", 0)};
    const scope = sql.scope.Scope{ .sources = &sources };
    var ctx = exec.ExecCtx{
        .arloc = arloc,
        .scratch = .init(arloc),
        .tx = &tx,
        .tbl = &mem.tbl,
        .scope = scope,
        .lock = false,
    };
    defer ctx.deinit();
    const stmt = try sql.parse.statement(arloc, "SELECT * FROM m WHERE n > 1;");
    const pred = try arloc.create(Pred);
    pred.* = try sql.pred.bind(arloc, scope, stmt.select.where.?, .{});
    var plan = try sql.plan.plan(arloc, scope, &.{ .source = 0 }, pred, .{
        .read_ts = read_ts,
        .limit = 1,
    });
    defer plan.deinit();

    var batch = try Batch.init(testing.allocator);
    defer batch.deinit();
    try testing.expect(try plan.root.next(&ctx, &batch));
    try testing.expectEqual(1, batch.sel.count());
    const n_col = sql.scope.ColumnAt{ .slot = 0, .col = mem.tbl.column("n").? };
    var it = batch.selected();
    const first = ctx.row(it.next().?);
    try testing.expectEqual(Value{ .int4 = 2 }, first.cell(n_col));
    // The LIMIT is met: the root stops without pulling the third row.
    try testing.expect(!try plan.root.next(&ctx, &batch));
}

test "sql.exec: an Aggregate folds every row into one row of its output table" {
    var fx = try Fixture.setup(alternatingRows);
    defer fx.teardown();
    var tx = fx.txn();
    defer tx.deinit();
    const arloc = fx.arena.allocator();
    // The FROM: t, which the arguments read against.
    var from_ctx = fx.ctx(&tx, false);
    defer from_ctx.deinit();
    const from = from_ctx.scope;

    const a_node = try arloc.create(sql.expr.Node);
    a_node.* = .{ .column = .{ .slot = 0, .col = fx.col("a") } };
    const b_node = try arloc.create(sql.expr.Node);
    b_node.* = .{ .column = .{ .slot = 0, .col = fx.col("b") } };
    const accs = try arloc.alloc(sql.aggregate.Accum, 5);
    accs[0] = .{ .func = .count, .arg = null, .ty = .int8 };
    accs[1] = .{ .func = .sum, .arg = a_node, .ty = .int8 };
    accs[2] = .{ .func = .max, .arg = a_node, .ty = .int4 };
    accs[3] = .{ .func = .min, .arg = b_node, .ty = .text };
    accs[4] = .{ .func = .count, .arg = b_node, .ty = .int8 };
    const out = try sql.memtable.MemTable.init(arloc, ns, "aggregate", &.{
        .{ .name = "count", .ty = .int8 },
        .{ .name = "sum", .ty = .int8 },
        .{ .name = "max", .ty = .int4 },
        .{ .name = "min", .ty = .text },
        .{ .name = "count_b", .ty = .int8 },
    });
    // The statement's context reads the output table: the node gives
    // its child one over the FROM.
    var out_sources = [_]sql.scope.Source{out.source("aggregate", 0)};
    var ctx = exec.ExecCtx{
        .arloc = arloc,
        .scratch = .init(arloc),
        .tx = &tx,
        .tbl = &out.tbl,
        .scope = .{ .sources = &out_sources },
        .lock = false,
    };
    defer ctx.deinit();
    var plan = try sql.plan.plan(arloc, from, &.{ .source = 0 }, null, .{
        .read_ts = read_ts,
        .aggregate = .{ .accs = accs, .out = out },
    });
    defer plan.deinit();
    try testing.expect(plan.root.materialize.child.* == .aggregate);

    var batch = try Batch.init(testing.allocator);
    defer batch.deinit();
    try testing.expect(try plan.root.next(&ctx, &batch));
    try testing.expectEqual(1, batch.sel.count());
    var it = batch.selected();
    const folded = ctx.row(it.next().?);
    const at = struct {
        fn cell(r: sql.expr.Row, tbl: *const Table, name: String) Value {
            return r.cell(.{ .slot = 0, .col = tbl.column(name).? });
        }
    }.cell;
    // 2500 rows, a = 1..2500, b = "x" or "y".
    const tbl = &out.tbl;
    try testing.expectEqual(Value{ .int8 = 2500 }, at(folded, tbl, "count"));
    try testing.expectEqual(Value{ .int8 = 3126250 }, at(folded, tbl, "sum"));
    try testing.expectEqual(Value{ .int4 = 2500 }, at(folded, tbl, "max"));
    try testing.expectEqualStrings("x", at(folded, tbl, "min").text);
    try testing.expectEqual(Value{ .int8 = 2500 }, at(folded, tbl, "count_b"));
    // One row is all there is.
    try testing.expect(!try plan.root.next(&ctx, &batch));
}
