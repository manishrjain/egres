// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const fiber = @import("zfiber");
const utils = @import("utils");

test "CoarseClock: ms() advances during a parked fiber's sleep" {
    // Measure elapsed via direct vDSO CLOCK_MONOTONIC, not
    // `utils.coarseMs()`. The coarse clock cache is what we'd be
    // observing in production code, but using it as the test's
    // source of truth conflates two things: (1) whether `sleep`
    // actually slept, and (2) whether worker 0's 1 ms tick stayed
    // current. Under heavy parallel load the tick can lag, making
    // `coarseMs` deltas under-report by 10+ ms even when the sleep
    // ran fine. We sidestep that here by reading a fresh clock.
    // Under the simulation both the sleep and this read are virtual.
    const before_ms = utils.timestampNow(.monotonic, .millis);
    fiber.sleepMs(30);
    const after_ms = utils.timestampNow(.monotonic, .millis);
    const observed_delta = after_ms - before_ms;

    if (observed_delta < 25 or observed_delta >= 250) {
        std.log.err("observed_delta = {d} ms (expected 25 <= delta < 250)", .{observed_delta});
    }
    try std.testing.expect(observed_delta >= 25);
    try std.testing.expect(observed_delta < 250);
}

test "CoarseClock: ms() is stable across many cheap reads" {
    var last = utils.coarseMs();
    // Read the clock many times; verify monotonicity. Without a
    // sleep, all reads land between two ticks and should return the
    // same cached value — but even across a yield, the value must
    // never go backwards.
    for (0..1000) |_| {
        const now = utils.coarseMs();
        try std.testing.expect(now >= last);
        last = now;
        fiber.yield();
    }
}

test "CoarseClock: UUIDv7 issuer carries at a fixed millisecond" {
    // The simulation advances time only when fibers park; this test
    // never parks, so sequence exhaustion cannot wait for a clock tick.
    if (fiber.runtime().simState() == null) return error.SkipZigTest;
    const clock = utils.coarse_clock;
    const frozen_ms = clock.ms();
    const floor = @as(u64, @intCast(frozen_ms)) << 12;
    const first = try clock.nextUuidv7Timestamp();
    try std.testing.expect(first >= floor);

    var previous = first;
    // 4096 increments cross the 12-bit boundary from any starting seq.
    for (0..4096) |_| {
        const next = try clock.nextUuidv7Timestamp();
        try std.testing.expectEqual(previous + 1, next);
        previous = next;
    }
    try std.testing.expect((previous >> 12) > (first >> 12));
    try std.testing.expectEqual(frozen_ms, clock.ms());
}

test "CoarseClock: UUIDv7 issuer follows a later clock, not a backward one" {
    var issuer: utils.coarse_clock.Uuidv7Issuer = .{};
    try std.testing.expectEqual(@as(u64, 37 * 4096), try issuer.next(37));
    try std.testing.expectEqual(@as(u64, 37 * 4096 + 1), try issuer.next(37));
    try std.testing.expectEqual(@as(u64, 37 * 4096 + 2), try issuer.next(36));
    try std.testing.expectEqual(@as(u64, 39 * 4096), try issuer.next(39));
    try std.testing.expectEqual(@as(u64, 39 * 4096 + 1), try issuer.next(39));
}

test "CoarseClock: UUIDv7 issuer rejects invalid time without advancing" {
    var issuer: utils.coarse_clock.Uuidv7Issuer = .{};
    const max_ms: i64 = std.math.maxInt(u48);
    try std.testing.expectEqual(@as(u64, 1), try issuer.next(0));
    try std.testing.expectError(error.TimestampOutOfRange, issuer.next(-1));
    try std.testing.expectError(
        error.TimestampOutOfRange,
        issuer.next(max_ms + 1),
    );
    try std.testing.expectEqual(@as(u64, 2), try issuer.next(0));
}

test "CoarseClock: UUIDv7 issuer exhausts its final millisecond" {
    var issuer: utils.coarse_clock.Uuidv7Issuer = .{};
    const max_ms: i64 = std.math.maxInt(u48);
    const last_prefix: u64 = std.math.maxInt(u60);
    // All 4096 sequences in the last valid millisecond are usable.
    for (0..4096) |seq| {
        try std.testing.expectEqual(
            last_prefix - 4095 + seq,
            try issuer.next(max_ms),
        );
    }
    try std.testing.expectError(error.TimestampOutOfRange, issuer.next(max_ms));
    // A backward clock cannot recover an exhausted issuer by wrapping it.
    try std.testing.expectError(error.TimestampOutOfRange, issuer.next(0));
}

test "CoarseClock: concurrent UUIDv7 callers get distinct increasing values" {
    const clock = utils.coarse_clock;
    const caller_count = 8;
    const per_caller = 4096;
    const alloc = std.testing.allocator;
    const values = try alloc.alloc(u64, caller_count * per_caller);
    defer alloc.free(values);
    var start: fiber.Event = .{};
    var group = try fiber.Group(anyerror!void).initCapacity(alloc, caller_count);
    defer group.deinit();
    start.setRunning();
    defer {
        if (start.isRunning()) start.setDone();
        _ = group.wait();
    }

    const Caller = struct {
        fn run(start_event: *fiber.Event, out: []u64) anyerror!void {
            start_event.waitForDone();
            for (out) |*value|
                value.* = try utils.coarse_clock.nextUuidv7Timestamp();
        }
    };
    const before = try clock.nextUuidv7Timestamp();
    const worker_count = @min(4, fiber.runtime().workers.len);
    for (0..caller_count) |caller_idx| {
        const offset = caller_idx * per_caller;
        // High-priority fibers stay on their assigned worker.
        try group.spawn(.{
            .priority = .high,
            .worker_id = @intCast(caller_idx % worker_count),
        }, Caller.run, .{ &start, values[offset..][0..per_caller] });
    }
    start.setDone();
    for (group.wait()) |result| try result;
    const after = try clock.nextUuidv7Timestamp();

    for (0..caller_count) |caller_idx| {
        const offset = caller_idx * per_caller;
        const issued = values[offset..][0..per_caller];
        try std.testing.expect(issued[0] > before);
        for (issued[0 .. issued.len - 1], issued[1..]) |previous, next|
            try std.testing.expect(next > previous);
        try std.testing.expect(issued[issued.len - 1] < after);
    }
    // Collection order is not issuance order; only sorted values
    // must increase across callers, with no duplicates.
    std.mem.sort(u64, values, {}, comptime std.sort.asc(u64));
    for (values[0 .. values.len - 1], values[1..]) |previous, next|
        try std.testing.expect(next > previous);
}

test "CoarseClock: a gap lands in the first bound it fits under" {
    const clock = utils.coarse_clock;
    var buf: [512]u8 = undefined;
    var w: std.Io.Writer = .fixed(&buf);

    // Bounds 2, 5, 10, 50, 100 exclusive, then over: 1 goes under 2,
    // 3 under 5, 51 under 100, and the max is the largest seen.
    clock.recordGap(1);
    clock.recordGap(2);
    clock.recordGap(3);
    clock.recordGap(51);
    try clock.writeGapMetrics(&w);
    const text = w.buffered();
    try std.testing.expect(std.mem.startsWith(
        u8,
        text,
        "# TYPE coarse_clock_gap_ms histogram\n",
    ));
    try std.testing.expect(std.mem.indexOf(
        u8,
        text,
        "coarse_clock_gap_ms_bucket{le=\"+Inf\"} ",
    ) != null);
    // The clock runs under every test, so other gaps may be counted
    // too; only the max is exact enough to check, and only its floor.
    // Past the TYPE line, which names the gauge too.
    const max_key = "\ncoarse_clock_gap_max_ms ";
    const max_at = std.mem.indexOf(u8, text, max_key).?;
    const max_str = std.mem.trimEnd(u8, text[max_at + max_key.len ..], "\n");
    const max = try std.fmt.parseInt(i64, max_str, 10);
    try std.testing.expect(max >= 51);
}
