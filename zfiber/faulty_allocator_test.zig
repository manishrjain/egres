// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const fiber = @import("zfiber");

const testing = std.testing;
const FaultyAllocator = fiber.FaultyAllocator;

test "FaultyAllocator: nothing is refused, or drawn for, at rate zero" {
    var faulty = FaultyAllocator.init(testing.allocator, 1);
    const alloc = faulty.allocator();

    var list: std.ArrayList(u64) = .empty;
    defer list.deinit(alloc);
    for (0..1000) |n| try list.append(alloc, n);
    try testing.expectEqual(@as(u64, 0), faulty.asked);
    try testing.expectEqual(@as(u64, 0), faulty.refused);
}

test "FaultyAllocator: every request is refused at one in one" {
    var faulty = FaultyAllocator.init(testing.allocator, 1);
    const alloc = faulty.allocator();

    var list: std.ArrayList(u64) = .empty;
    defer list.deinit(alloc);
    try list.appendSlice(alloc, &.{ 1, 2, 3 });
    const held = try alloc.alloc(u8, 64);

    faulty.one_in = 1;
    try testing.expectError(error.OutOfMemory, alloc.alloc(u8, 8));
    try testing.expectError(error.OutOfMemory, alloc.create(u64));
    try testing.expectError(
        error.OutOfMemory,
        list.ensureTotalCapacity(alloc, 4096),
    );
    try testing.expect(!alloc.resize(held, 128));
    // What is held is still there, and goes back.
    try testing.expectEqualSlices(u64, &.{ 1, 2, 3 }, list.items);
    alloc.free(held);
    try testing.expect(faulty.refused >= 4);
    try testing.expectEqual(faulty.asked, faulty.refused);
}

test "FaultyAllocator: one seed refuses the same requests" {
    var refused: [2][256]bool = undefined;
    for (&refused) |*run| {
        var faulty = FaultyAllocator.init(testing.allocator, 42);
        const alloc = faulty.allocator();
        faulty.one_in = 4;
        for (run) |*was| {
            const got = alloc.alloc(u8, 16) catch null;
            was.* = got == null;
            if (got) |bytes| alloc.free(bytes);
        }
        try testing.expectEqual(@as(u64, 256), faulty.asked);
        // About one in four: far from none and far from all.
        try testing.expect(faulty.refused > 20 and faulty.refused < 130);
    }
    try testing.expectEqualSlices(bool, &refused[0], &refused[1]);
}
