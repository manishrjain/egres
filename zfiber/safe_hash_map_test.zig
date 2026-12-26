// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const fiber = @import("zfiber");

test "SafeHashMap: countValue tallies matching entries" {
    const Status = enum(u8) { sent, ok, fail };
    var m = fiber.SafeHashMap(u64, Status).init(std.testing.allocator);
    defer m.deinit();

    try std.testing.expectEqual(@as(u32, 0), m.countValue(.ok));

    try m.put(1, .sent);
    try m.put(2, .ok);
    try m.put(3, .fail);
    try m.put(4, .ok);
    try std.testing.expectEqual(@as(u32, 2), m.countValue(.ok));
    try std.testing.expectEqual(@as(u32, 1), m.countValue(.fail));
    try std.testing.expectEqual(@as(u32, 1), m.countValue(.sent));

    // Overwrite flips the tally, mirroring an announce response arriving.
    try m.put(1, .ok);
    try std.testing.expectEqual(@as(u32, 3), m.countValue(.ok));
    try std.testing.expectEqual(@as(u32, 0), m.countValue(.sent));
}

test "SafeHashMap: a remove leaves the other entries reachable" {
    var m = fiber.SafeHashMap(u64, u64).init(std.testing.allocator);
    defer m.deinit();

    for (0..100) |key| try m.put(key, key * 2);
    for (0..100) |key| {
        if (key % 3 == 0) try std.testing.expect(m.remove(key));
    }
    try std.testing.expect(!m.remove(0));
    try std.testing.expectEqual(@as(u32, 66), m.count());
    for (0..100) |key| {
        const want: ?u64 = if (key % 3 == 0) null else key * 2;
        try std.testing.expectEqual(want, m.get(key));
    }

    const taken = m.fetchRemove(1).?;
    try std.testing.expectEqual(@as(u64, 2), taken.value);
    try std.testing.expect(!m.contains(1));

    var seen: u32 = 0;
    var it = m.iterator();
    defer it.deinit();
    while (it.next()) |entry| {
        try std.testing.expectEqual(entry.key_ptr.* * 2, entry.value_ptr.*);
        seen += 1;
    }
    try std.testing.expectEqual(@as(u32, 65), seen);
}
