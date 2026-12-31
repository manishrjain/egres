// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The simulation's wall clocks, read as the code above reads a clock.
//! Only a sim has them, so these skip without it. Each test has
//! machines of its own: a clock that was stepped stays stepped.

const std = @import("std");
const fiber = @import("zfiber");
const utils = @import("utils");

const testing = std.testing;
const hour_ms: i64 = 60 * 60 * 1000;

fn wallMs() i64 {
    return utils.timestampNow(.realtime, .millis);
}

fn monoMs() i64 {
    return utils.timestampNow(.monotonic, .millis);
}

test "simclock: a step moves the wall clock and leaves the monotonic one" {
    const clock = fiber.simClock() orelse return error.SkipZigTest;
    const was = fiber.setHost(0x0a00fe01);
    defer _ = fiber.setHost(was);

    const wall = wallMs();
    const mono = monoMs();
    try clock.step(0x0a00fe01, hour_ms);
    try testing.expectEqual(wall + hour_ms, wallMs());
    try testing.expectEqual(wall + hour_ms, utils.coarseMs());
    try testing.expectEqual(mono, monoMs());

    try clock.step(0x0a00fe01, -2 * hour_ms);
    try testing.expectEqual(wall - hour_ms, wallMs());
    try testing.expectEqual(mono, monoMs());
    try testing.expectEqual(-hour_ms, clock.offsetMs(0x0a00fe01));
}

test "simclock: a sleep takes as long whichever way the clock steps" {
    const clock = fiber.simClock() orelse return error.SkipZigTest;
    const was = fiber.setHost(0x0a00fe02);
    defer _ = fiber.setHost(was);

    for ([_]i64{ hour_ms, -3 * hour_ms }) |by_ms| {
        const mono = monoMs();
        try clock.step(0x0a00fe02, by_ms);
        fiber.sleepMs(250);
        try testing.expectEqual(mono + 250, monoMs());
    }
}

test "simclock: the coarse clock waits for a wall clock that stepped back" {
    const clock = fiber.simClock() orelse return error.SkipZigTest;
    const was = fiber.setHost(0x0a00fe03);
    defer _ = fiber.setHost(was);

    const coarse = utils.coarseMs();
    try clock.step(0x0a00fe03, -5000);
    try testing.expectEqual(coarse, utils.coarseMs());
    try testing.expectEqual(coarse - 5000, wallMs());

    // Still behind what the cache holds.
    fiber.sleepMs(3000);
    try testing.expectEqual(coarse, utils.coarseMs());
    // Past it: the cache follows again.
    fiber.sleepMs(3000);
    try testing.expectEqual(coarse + 1000, utils.coarseMs());
    try testing.expectEqual(wallMs(), utils.coarseMs());
}

fn readClocks(host: u32, wall: *i64, coarse: *i64) void {
    _ = fiber.setHost(host);
    fiber.sleepMs(10);
    wall.* = wallMs();
    coarse.* = utils.coarseMs();
}

test "simclock: each machine reads its own clock" {
    const clock = fiber.simClock() orelse return error.SkipZigTest;
    const was = fiber.setHost(0x0a00fe04);
    defer _ = fiber.setHost(was);
    try clock.step(0x0a00fe04, hour_ms);
    try clock.step(0x0a00fe05, -hour_ms);

    var walls: [3]i64 = undefined;
    var coarses: [3]i64 = undefined;
    const hosts = [_]u32{ 0x0a00fe04, 0x0a00fe05, 0x0a00fe06 };
    var group = fiber.Group(void).init(testing.allocator);
    defer group.deinit();
    for (hosts, 0..) |host, idx| try group.spawn(
        .{},
        readClocks,
        .{ host, &walls[idx], &coarses[idx] },
    );
    group.wait();

    // All three read at the same virtual ms, which is the third's
    // wall clock.
    try testing.expectEqual(walls[2] + hour_ms, walls[0]);
    try testing.expectEqual(walls[2] - hour_ms, walls[1]);
    try testing.expectEqual(walls[0], coarses[0]);
    try testing.expectEqual(walls[2], coarses[2]);
    // The second's cache held the time before the step, and stands.
    try testing.expect(coarses[1] > walls[1]);
    try testing.expect(coarses[1] <= walls[2]);
}
