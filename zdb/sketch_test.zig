// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const zdb = @import("zdb");
const Hll = zdb.sketch.Hll;
const Histogram = zdb.sketch.Histogram;
const Point = zdb.sketch.Point;

fn hashOf(i: u64) u64 {
    return std.hash.Wyhash.hash(0, std.mem.asBytes(&i));
}

test "hll: exact while sparse, within 3% dense, merges without loss" {
    const alloc = std.testing.allocator;

    // 500 distinct keys, each added three times: sparse and exact.
    var small = Hll.init(alloc);
    defer small.deinit();
    for (0..3) |_| {
        for (0..500) |i| try small.add(hashOf(i));
    }
    try std.testing.expectEqual(@as(u64, 500), try small.estimate());
    try std.testing.expect(small.form == .sparse);

    // 200,000 distinct keys: dense, within the sketch's error.
    var big = Hll.init(alloc);
    defer big.deinit();
    for (0..200_000) |i| try big.add(hashOf(i));
    try std.testing.expect(big.form == .dense);
    const est = try big.estimate();
    try std.testing.expect(est > 194_000 and est < 206_000);

    // Two halves merged through their serialized forms estimate what
    // one sketch over everything does: a key in both halves counts
    // once.
    var left = Hll.init(alloc);
    defer left.deinit();
    var right = Hll.init(alloc);
    defer right.deinit();
    for (0..120_000) |i| try left.add(hashOf(i));
    for (80_000..200_000) |i| try right.add(hashOf(i));
    var left_bytes: std.ArrayList(u8) = .empty;
    defer left_bytes.deinit(alloc);
    try left.toBytes(&left_bytes);
    var right_bytes: std.ArrayList(u8) = .empty;
    defer right_bytes.deinit(alloc);
    try right.toBytes(&right_bytes);
    var merged = Hll.init(alloc);
    defer merged.deinit();
    try merged.mergeBytes(left_bytes.items);
    try merged.mergeBytes(right_bytes.items);
    try std.testing.expectEqual(est, try merged.estimate());

    // A sparse sketch folded into a dense one lands in the same
    // registers as its keys would have.
    var sparse_bytes: std.ArrayList(u8) = .empty;
    defer sparse_bytes.deinit(alloc);
    try small.toBytes(&sparse_bytes);
    try std.testing.expectEqual(@as(u8, 0), sparse_bytes.items[0]);
    try std.testing.expectEqual(@as(usize, 2001), sparse_bytes.items.len);
    var direct = Hll.init(alloc);
    defer direct.deinit();
    for (0..200_000) |i| try direct.add(hashOf(i));
    for (0..500) |i| try direct.add(hashOf(i));
    try big.mergeBytes(sparse_bytes.items);
    try std.testing.expectEqual(try direct.estimate(), try big.estimate());

    // Bytes nobody wrote are refused.
    try std.testing.expectError(error.CorruptSketch, merged.mergeBytes("\x07"));
    try std.testing.expectError(
        error.CorruptSketch,
        merged.mergeBytes("\x00abc"),
    );
}

fn keyOf(buf: *[8]u8, i: u64) []const u8 {
    std.mem.writeInt(u64, buf, i, .big);
    return buf;
}

test "histogram: equi-depth boundaries from one pass, by key and by rows" {
    const alloc = std.testing.allocator;

    // 10,000 keys of weight 1: 64 boundaries, each within one stride of
    // its share, the last at the total.
    var by_key = Histogram.init(alloc);
    defer by_key.deinit();
    var buf: [8]u8 = undefined;
    for (1..10_001) |i| try by_key.add(keyOf(&buf, i), 1);
    try by_key.finish(keyOf(&buf, 10_000));
    const pts = by_key.points.items;
    try std.testing.expectEqual(@as(usize, 64), pts.len);
    try std.testing.expectEqual(@as(u64, 10_000), pts[pts.len - 1].count);
    for (pts, 1..) |p, k| {
        const target = 10_000 * k / 64;
        try std.testing.expect(p.count >= target);
        try std.testing.expect(p.count < target + by_key.stride);
        // The boundary is the key at which the count was taken.
        const at = std.mem.readInt(u64, p.key[0..8], .big);
        try std.testing.expectEqual(p.count, at);
    }

    // By rows: 1,000 keys, key 500 holding half of all rows. The
    // boundary that takes the heavy key's rows sits within a stride
    // past it, and the targets it jumps past collapse into it.
    var by_rows = Histogram.init(alloc);
    defer by_rows.deinit();
    for (1..1001) |i| {
        try by_rows.add(keyOf(&buf, i), if (i == 500) 999 else 1);
    }
    try by_rows.finish(keyOf(&buf, 1000));
    const rp = by_rows.points.items;
    try std.testing.expectEqual(@as(u64, 1998), rp[rp.len - 1].count);
    var at_heavy: usize = 0;
    for (rp) |p| {
        const k = std.mem.readInt(u64, p.key[0..8], .big);
        if (k >= 500 and k < 500 + by_rows.stride) at_heavy += 1;
    }
    try std.testing.expectEqual(@as(usize, 1), at_heavy);
    try std.testing.expect(rp.len < 64 and rp.len > 30);

    // Keys longer than the cut are cut; the order survives.
    var long = Histogram.init(alloc);
    defer long.deinit();
    const key = @import("utils").repeat("k", 40);
    try long.add(key, 1);
    try long.finish(key);
    const cut_len = long.points.items[0].key.len;
    try std.testing.expectEqual(@as(usize, Histogram.key_cut), cut_len);
}

test "histogram: tables merge by summing their totals below a key" {
    const alloc = std.testing.allocator;

    // Table A: keys 1..1000 evenly. Table B: keys 500..520, 50 rows
    // each, 1,050 rows crammed into a sliver of A's range. The merged
    // histogram puts about half its boundaries inside 500..520.
    var a = Histogram.init(alloc);
    defer a.deinit();
    var buf: [8]u8 = undefined;
    for (1..1001) |i| try a.add(keyOf(&buf, i), 1);
    try a.finish(keyOf(&buf, 1000));
    var b = Histogram.init(alloc);
    defer b.deinit();
    for (500..521) |i| try b.add(keyOf(&buf, i), 50);
    try b.finish(keyOf(&buf, 520));

    const merged = try zdb.sketch.mergeHistograms(alloc, &.{
        a.points.items,
        b.points.items,
    });
    defer zdb.sketch.freePoints(alloc, merged);
    try std.testing.expect(merged.len > 0);
    try std.testing.expectEqual(@as(u64, 2050), merged[merged.len - 1].count);
    var inside: usize = 0;
    var prev: u64 = 0;
    for (merged) |p| {
        // Ascending by key and by count.
        const k = std.mem.readInt(u64, p.key[0..8], .big);
        try std.testing.expect(k > prev);
        prev = k;
        if (k >= 500 and k <= 520) inside += 1;
    }
    try std.testing.expect(inside >= merged.len / 3);
    try std.testing.expect(inside <= merged.len * 2 / 3);

    // Nothing to merge is an empty histogram.
    const none = try zdb.sketch.mergeHistograms(alloc, &.{});
    defer zdb.sketch.freePoints(alloc, none);
    try std.testing.expectEqual(@as(usize, 0), none.len);
}

test "heavy keys: lists merge by key and keep the heaviest" {
    const alloc = std.testing.allocator;
    const l1 = [_]Point{
        .{ .key = "a", .count = 100 },
        .{ .key = "b", .count = 40 },
        .{ .key = "c", .count = 10 },
    };
    const l2 = [_]Point{
        .{ .key = "b", .count = 70 },
        .{ .key = "d", .count = 50 },
    };
    const top = try zdb.sketch.mergeHeavyKeys(alloc, &.{ &l1, &l2 }, 3);
    defer zdb.sketch.freePoints(alloc, top);
    try std.testing.expectEqual(@as(usize, 3), top.len);
    try std.testing.expectEqualStrings("b", top[0].key);
    try std.testing.expectEqual(@as(u64, 110), top[0].count);
    try std.testing.expectEqualStrings("a", top[1].key);
    try std.testing.expectEqualStrings("d", top[2].key);
}
