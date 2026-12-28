// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

// What a fiber switch costs, bare and through the scheduler. The bare
// number is `coro.zig` alone: into a coroutine and back out, two
// switches. The scheduled one is what a caller of `fiber.yield()`
// pays with nothing else runnable: the same two switches plus the
// re-queue and the dispatch around them.
//
// `zig build bench -- --filter switch`.

const std = @import("std");
const fiber = @import("zfiber");
const bench = fiber.bench;

const Loop = struct {
    parent: fiber.coro.Context = undefined,
    co: fiber.coro.Coroutine = undefined,

    fn run(arg: *anyopaque) void {
        const self: *Loop = @ptrCast(@alignCast(arg));
        while (true) self.co.yield();
    }
};

test "BENCH: switch bare step+yield" {
    const b = bench.current();
    var loop: Loop = .{};
    loop.co = .{
        .parent_context_ptr = &loop.parent,
        .stack = try .map(64 * 1024),
    };
    defer loop.co.stack.unmap();
    loop.co.setup(&Loop.run, &loop);
    b.resetTimer();

    var done: u64 = 0;
    while (done < b.n) : (done += 1) loop.co.step();
}

test "BENCH: switch scheduled yield" {
    const b = bench.current();
    b.resetTimer();

    var done: u64 = 0;
    while (done < b.n) : (done += 1) fiber.yield();
}
