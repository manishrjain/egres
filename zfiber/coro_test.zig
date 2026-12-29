// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const builtin = @import("builtin");
const coro = @import("zfiber").coro;
const utils = @import("utils");

const Coroutine = coro.Coroutine;
const String = utils.String;

/// A coroutine on a stack of its own, stepped by the test.
const Rig = struct {
    parent: coro.Context = undefined,
    co: Coroutine = undefined,

    fn init(
        self: *Rig,
        body: *const fn (*anyopaque) void,
        arg: *anyopaque,
    ) !void {
        self.co = .{
            .parent_context_ptr = &self.parent,
            .stack = try .map(256 * 1024),
        };
        self.co.setup(body, arg);
    }

    fn deinit(self: *Rig) void {
        self.co.stack.unmap();
    }
};

test "coro: a body runs in steps and finishes" {
    const Sum = struct {
        rig: Rig = .{},
        total: u64 = 0,
        done: bool = false,

        fn run(arg: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(arg));
            for (1..5) |num| {
                self.total += num;
                self.rig.co.yield();
            }
            self.done = true;
        }
    };
    var sum: Sum = .{};
    try sum.rig.init(&Sum.run, &sum);
    defer sum.rig.deinit();

    var steps: usize = 0;
    while (!sum.done) : (steps += 1) sum.rig.co.step();
    try std.testing.expectEqual(10, sum.total);
    try std.testing.expectEqual(5, steps);
}

test "coro: recursion runs on the coroutine's stack" {
    const Fib = struct {
        rig: Rig = .{},
        result: u64 = 0,
        deepest: usize = std.math.maxInt(usize),

        fn fib(self: *@This(), num: u64) u64 {
            self.deepest = @min(self.deepest, @frameAddress());
            if (num <= 1) return 1;

            return self.fib(num - 1) + self.fib(num - 2);
        }

        fn run(arg: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(arg));
            self.result = self.fib(15);
        }
    };
    var fib: Fib = .{};
    try fib.rig.init(&Fib.run, &fib);
    defer fib.rig.deinit();

    fib.rig.co.step();
    try std.testing.expectEqual(987, fib.result);
    const stack = fib.rig.co.stack;
    try std.testing.expect(fib.deepest > stack.limit);
    try std.testing.expect(fib.deepest < stack.base);
}

test "coro: two coroutines pass messages through a slot" {
    const rounds = 10;
    const Slot = struct {
        value: ?i32 = null,

        fn send(self: *@This(), co: *Coroutine, value: i32) void {
            while (self.value != null) co.yield();
            self.value = value;
        }

        fn recv(self: *@This(), co: *Coroutine) i32 {
            while (self.value == null) co.yield();
            defer self.value = null;
            return self.value.?;
        }
    };
    const Peer = struct {
        rig: Rig = .{},
        out: *Slot,
        in: *Slot,
        last: i32 = -1,
        done: bool = false,

        fn sender(arg: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(arg));
            for (0..rounds) |num| {
                self.out.send(&self.rig.co, @intCast(num));
                self.last = self.in.recv(&self.rig.co);
            }
            self.done = true;
        }

        fn echo(arg: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(arg));
            for (0..rounds) |_| {
                self.last = self.in.recv(&self.rig.co);
                self.out.send(&self.rig.co, self.last);
            }
            self.done = true;
        }
    };
    var there: Slot = .{};
    var back: Slot = .{};
    var sender: Peer = .{ .out = &there, .in = &back };
    var echo: Peer = .{ .out = &back, .in = &there };
    try sender.rig.init(&Peer.sender, &sender);
    defer sender.rig.deinit();
    try echo.rig.init(&Peer.echo, &echo);
    defer echo.rig.deinit();

    while (!sender.done or !echo.done) {
        if (!sender.done) sender.rig.co.step();
        if (!echo.done) echo.rig.co.step();
    }
    try std.testing.expectEqual(rounds - 1, sender.last);
    try std.testing.expectEqual(rounds - 1, echo.last);
}

test "coro: a coroutine allocates and frees" {
    const Churn = struct {
        rig: Rig = .{},
        failed: bool = false,
        done: bool = false,

        fn run(arg: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(arg));
            for (0..8) |round| {
                const buf = std.testing.allocator.alloc(u8, 1024) catch {
                    self.failed = true;
                    break;
                };
                defer std.testing.allocator.free(buf);
                @memset(buf, @intCast(round));
                self.rig.co.yield();
                for (buf) |byte| if (byte != round) {
                    self.failed = true;
                };
            }
            self.done = true;
        }
    };
    var churn: Churn = .{};
    try churn.rig.init(&Churn.run, &churn);
    defer churn.rig.deinit();

    while (!churn.done) churn.rig.co.step();
    try std.testing.expect(!churn.failed);
}

test "coro: a backtrace from a coroutine ends at its entry" {
    const Trace = struct {
        rig: Rig = .{},
        addrs: [32]usize = undefined,
        len: usize = 0,
        done: bool = false,

        fn run(arg: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(arg));
            self.rig.co.yield();
            const trace = std.debug.captureCurrentStackTrace(
                .{},
                &self.addrs,
            );
            self.len = trace.return_addresses.len;
            self.done = true;
        }
    };
    var trace: Trace = .{};
    try trace.rig.init(&Trace.run, &trace);
    defer trace.rig.deinit();

    while (!trace.done) trace.rig.co.step();
    // A build without debug info has nothing to walk with.
    if (builtin.strip_debug_info) return error.SkipZigTest;

    // The body and the launch frame under it, and nothing of the test
    // that stepped it: the walk stops at the zeroed frame `enter` left.
    try std.testing.expect(trace.len >= 1);
    try std.testing.expect(trace.len < 7);
}

test "coro: a stack is whole pages above a guard" {
    const page = std.heap.pageSize();
    const guard = coro.Stack.guardSize();
    const stack: coro.Stack = try .map(page + 1);
    defer stack.unmap();

    try std.testing.expectEqual(2 * page, stack.size());
    try std.testing.expectEqual(0, stack.limit % page);
    const bytes: [*]u8 = @ptrFromInt(stack.limit);
    bytes[0] = 1;
    bytes[stack.size() - 1] = 2;

    // Larger than the largest frame, so that none can step over it,
    // and whole pages itself.
    try std.testing.expect(guard >= 256 * 1024);
    try std.testing.expectEqual(0, guard % page);
    // The guard is mapped and unreadable. mincore reports a mapping
    // whatever its protection, and fails on a hole.
    var vec: [256 * 1024 / std.heap.page_size_min]u8 = undefined;
    const below: [*]align(std.heap.page_size_min) u8 =
        @ptrFromInt(stack.limit - guard);
    try std.posix.mincore(below, guard, &vec);

    try std.testing.expect(stack.guards(stack.limit - 1));
    try std.testing.expect(stack.guards(stack.limit - guard));
    try std.testing.expect(!stack.guards(stack.limit));
    try std.testing.expect(!stack.guards(stack.limit - guard - 1));
}

/// `fmt` once for each number from `first` up to, not including, `end`.
fn each(
    comptime fmt: String,
    comptime first: usize,
    comptime end: usize,
) String {
    comptime {
        @setEvalBranchQuota(100_000);
        var out: String = "";
        for (first..end) |num| {
            out = out ++ std.fmt.comptimePrint(fmt ++ "\n", .{num});
        }
        return out;
    }
}

/// Writes ones into every register the switch declares lost, so a
/// value another coroutine left in one cannot survive by luck.
inline fn overwriteRegisters() void {
    switch (builtin.cpu.arch) {
        .x86_64 => asm volatile ("" ++
                \\ movq $-1, %%rax
                \\ movq $-1, %%rcx
                \\ movq $-1, %%rdx
                \\ movq $-1, %%rbx
                \\ movq $-1, %%rsi
                \\ movq $-1, %%rdi
                \\
            ++ each("movq $-1, %%r{0d}", 8, 16) ++
                each("pcmpeqd %%xmm{0d}, %%xmm{0d}", 0, 16) ::: coro.clobbers),
        .aarch64 => asm volatile ("" ++
                each("mov x{0d}, #-1", 0, 18) ++
                each("mov x{0d}, #-1", 19, 29) ++
                each("movi v{0d}.16b, #0xff", 0, 32) ::: coro.clobbers),
        else => unreachable,
    }
}

/// The registers each ABI says a callee hands back as it found them,
/// in the order `callHolding` stores them.
const preserved: []const String = switch (builtin.cpu.arch) {
    .x86_64 => &.{ "rbx", "rbp", "r12", "r13", "r14", "r15" },
    .aarch64 => &.{
        "x19", "x20", "x21", "x22", "x23", "x24", "x25", "x26",
        "x27", "x28", "x29", "d8",  "d9",  "d10", "d11", "d12",
        "d13", "d14", "d15",
    },
    else => unreachable,
};

/// What `callHolding` loads into `preserved[idx]`.
fn sentinel(idx: usize) u64 {
    return 101 + idx;
}

/// Loads a sentinel into every preserved register, calls `func(arg)`
/// and stores what the registers hold afterwards into `out`. Plain
/// assembly, so no compiler decides which registers are in use.
fn callHolding() callconv(.naked) void {
    switch (builtin.cpu.arch) {
        // Seven pushes on top of the return address leave the stack
        // pointer on a 16-byte boundary for the call.
        .x86_64 => asm volatile (
            \\ pushq %%rbp
            \\ pushq %%rbx
            \\ pushq %%r12
            \\ pushq %%r13
            \\ pushq %%r14
            \\ pushq %%r15
            \\ pushq %%rdx
            \\ movq %%rdi, %%rax
            \\ movq %%rsi, %%rdi
            \\ movq $101, %%rbx
            \\ movq $102, %%rbp
            \\ movq $103, %%r12
            \\ movq $104, %%r13
            \\ movq $105, %%r14
            \\ movq $106, %%r15
            \\ callq *%%rax
            \\ popq %%rdx
            \\ movq %%rbx, 0(%%rdx)
            \\ movq %%rbp, 8(%%rdx)
            \\ movq %%r12, 16(%%rdx)
            \\ movq %%r13, 24(%%rdx)
            \\ movq %%r14, 32(%%rdx)
            \\ movq %%r15, 40(%%rdx)
            \\ popq %%r15
            \\ popq %%r14
            \\ popq %%r13
            \\ popq %%r12
            \\ popq %%rbx
            \\ popq %%rbp
            \\ retq
        ),
        .aarch64 => asm volatile ("" ++
                \\ stp x29, x30, [sp, #-176]!
                \\ stp x19, x20, [sp, #16]
                \\ stp x21, x22, [sp, #32]
                \\ stp x23, x24, [sp, #48]
                \\ stp x25, x26, [sp, #64]
                \\ stp x27, x28, [sp, #80]
                \\ stp d8, d9, [sp, #96]
                \\ stp d10, d11, [sp, #112]
                \\ stp d12, d13, [sp, #128]
                \\ stp d14, d15, [sp, #144]
                \\ str x2, [sp, #160]
                \\ mov x9, x0
                \\ mov x0, x1
                \\ mov x19, #101
                \\ mov x20, #102
                \\ mov x21, #103
                \\ mov x22, #104
                \\ mov x23, #105
                \\ mov x24, #106
                \\ mov x25, #107
                \\ mov x26, #108
                \\ mov x27, #109
                \\ mov x28, #110
                \\ mov x29, #111
                \\ mov x10, #112
                \\ fmov d8, x10
                \\ mov x10, #113
                \\ fmov d9, x10
                \\ mov x10, #114
                \\ fmov d10, x10
                \\ mov x10, #115
                \\ fmov d11, x10
                \\ mov x10, #116
                \\ fmov d12, x10
                \\ mov x10, #117
                \\ fmov d13, x10
                \\ mov x10, #118
                \\ fmov d14, x10
                \\ mov x10, #119
                \\ fmov d15, x10
                \\ blr x9
                \\ ldr x2, [sp, #160]
                \\ stp x19, x20, [x2, #0]
                \\ stp x21, x22, [x2, #16]
                \\ stp x23, x24, [x2, #32]
                \\ stp x25, x26, [x2, #48]
                \\ stp x27, x28, [x2, #64]
                \\ str x29, [x2, #80]
                \\ stp d8, d9, [x2, #88]
                \\ stp d10, d11, [x2, #104]
                \\ stp d12, d13, [x2, #120]
                \\ stp d14, d15, [x2, #136]
                \\ ldp x19, x20, [sp, #16]
                \\ ldp x21, x22, [sp, #32]
                \\ ldp x23, x24, [sp, #48]
                \\ ldp x25, x26, [sp, #64]
                \\ ldp x27, x28, [sp, #80]
                \\ ldp d8, d9, [sp, #96]
                \\ ldp d10, d11, [sp, #112]
                \\ ldp d12, d13, [sp, #128]
                \\ ldp d14, d15, [sp, #144]
                \\ ldp x29, x30, [sp], #176
                \\ ret
        ),
        else => unreachable,
    }
}

/// A coroutine that overwrites every register and yields, for ever.
const Vandal = struct {
    rig: Rig = .{},

    fn run(arg: *anyopaque) void {
        const self: *Vandal = @ptrCast(@alignCast(arg));
        while (true) {
            overwriteRegisters();
            self.rig.co.yield();
        }
    }

    fn step(arg: *anyopaque) callconv(.c) void {
        const self: *Vandal = @ptrCast(@alignCast(arg));
        self.rig.co.step();
    }
};

const Held = [preserved.len]u64;

const callHoldingAsC: *const fn (
    func: *const fn (*anyopaque) callconv(.c) void,
    arg: *anyopaque,
    out: *Held,
) callconv(.c) void = @ptrCast(&callHolding);

fn expectPreserved(held: Held) !void {
    for (preserved, held, 0..) |name, value, idx| {
        std.testing.expectEqual(sentinel(idx), value) catch |err| {
            std.debug.print("{s} was not preserved\n", .{name});
            return err;
        };
    }
}

test "coro: a step hands back every register a callee must" {
    var vandal: Vandal = .{};
    try vandal.rig.init(&Vandal.run, &vandal);
    defer vandal.rig.deinit();

    // The first round enters the coroutine through `enter`, the rest
    // resume it where it yielded.
    for (0..3) |_| {
        var held: Held = @splat(0);
        callHoldingAsC(&Vandal.step, &vandal, &held);
        try expectPreserved(held);
    }
}

test "coro: a yield hands back every register a callee must" {
    const Holder = struct {
        rig: Rig = .{},
        held: Held = @splat(0),
        rounds: usize = 0,

        fn yield(arg: *anyopaque) callconv(.c) void {
            const self: *@This() = @ptrCast(@alignCast(arg));
            self.rig.co.yield();
        }

        fn run(arg: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(arg));
            while (true) {
                callHoldingAsC(&yield, self, &self.held);
                self.rounds += 1;
                self.rig.co.yield();
            }
        }
    };
    var holder: Holder = .{};
    try holder.rig.init(&Holder.run, &holder);
    defer holder.rig.deinit();

    for (1..4) |round| {
        // In, up to the yield made with the sentinels loaded.
        holder.rig.co.step();
        overwriteRegisters();
        // Back in, to store what the registers hold now.
        holder.rig.co.step();
        try std.testing.expectEqual(round, holder.rounds);
        try expectPreserved(holder.held);
    }
}

test "coro: live values outlast a coroutine that overwrites registers" {
    const Holder = struct {
        rig: Rig = .{},
        vandal: *Vandal,
        seed: u64,
        wrong: usize = 0,
        done: bool = false,

        fn run(arg: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(arg));
            // Derived from a field, so none of it folds to a constant
            // and all of it is live across the yield.
            var ints: [8]u64 = undefined;
            for (&ints, 1..) |*int, mul| int.* = self.seed *% mul;
            var floats: [8]f64 = undefined;
            for (&floats, ints) |*float, int| {
                float.* = @floatFromInt(int % 1000);
            }
            var vec: @Vector(4, f64) = floats[0..4].*;
            for (0..100) |round| {
                const want_ints = ints;
                const want_floats = floats;
                const want_vec = vec;
                self.rig.co.yield();
                if (!std.mem.eql(u64, &want_ints, &ints)) self.wrong += 1;
                for (want_floats, floats) |want, got| {
                    if (want != got) self.wrong += 1;
                }
                if (@reduce(.Or, want_vec != vec)) self.wrong += 1;
                for (&ints) |*int| int.* +%= round;
                for (&floats) |*float| float.* += 0.5;
                vec += @splat(0.25);
            }
            self.done = true;
        }
    };
    var vandal: Vandal = .{};
    try vandal.rig.init(&Vandal.run, &vandal);
    defer vandal.rig.deinit();
    var holder: Holder = .{ .vandal = &vandal, .seed = 0x9E37_79B9 };
    try holder.rig.init(&Holder.run, &holder);
    defer holder.rig.deinit();

    while (!holder.done) {
        holder.rig.co.step();
        vandal.rig.co.step();
    }
    try std.testing.expectEqual(0, holder.wrong);
}
