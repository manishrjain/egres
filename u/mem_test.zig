// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const utils = @import("utils");
const CountingAlloc = utils.mem.CountingAlloc;

test "counting allocator: live bytes follow alloc, resize and free" {
    var counting = CountingAlloc.init(std.testing.allocator);
    const alloc = counting.allocator();

    var a = try alloc.alloc(u8, 1000);
    const b = try alloc.alloc(u64, 10);
    try std.testing.expectEqual(@as(u64, 1080), live(&counting));

    // A resize counts only when the allocator does it in place; the
    // testing allocator may refuse either direction.
    var want: u64 = 1080;
    if (alloc.resize(a, 500)) {
        a.len = 500;
        want -= 500;
    }
    try std.testing.expectEqual(want, live(&counting));
    if (alloc.resize(a, 4096)) {
        want += 4096 - a.len;
        a.len = 4096;
    }
    try std.testing.expectEqual(want, live(&counting));

    alloc.free(a);
    alloc.free(b);
    try std.testing.expectEqual(@as(u64, 0), live(&counting));
}

fn live(c: *CountingAlloc) u64 {
    return c.liveBytes();
}

test "counting allocator: a free on another thread comes off the sum" {
    var counting = CountingAlloc.init(std.testing.allocator);
    const alloc = counting.allocator();

    const a = try alloc.alloc(u8, 1000);
    const b = try alloc.alloc(u8, 500);
    const freer = try std.Thread.spawn(.{}, freeOn, .{ alloc, a });
    freer.join();
    // The freeing thread's slot went 1000 under; only the sum counts.
    try std.testing.expectEqual(@as(u64, 500), live(&counting));

    alloc.free(b);
    try std.testing.expectEqual(@as(u64, 0), live(&counting));
}

fn freeOn(alloc: std.mem.Allocator, memory: []u8) void {
    alloc.free(memory);
}
