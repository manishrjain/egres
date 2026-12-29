// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0 AND MIT
//
// The context switch, the entry stub and the stack layout come from
// zio's coro module, https://github.com/lalinsky/zio, under the MIT
// license:
//
// Copyright (c) 2025 Lukas Lalinsky
//
// Permission is hereby granted, free of charge, to any person obtaining
// a copy of this software and associated documentation files (the
// "Software"), to deal in the Software without restriction, including
// without limitation the rights to use, copy, modify, merge, publish,
// distribute, sublicense, and/or sell copies of the Software, and to
// permit persons to whom the Software is furnished to do so, subject to
// the following conditions:
//
// The above copyright notice and this permission notice shall be
// included in all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND,
// EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF
// MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND
// NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS
// BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN
// ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN
// CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

//! The coroutine under a fiber: a stack of its own and the handful of
//! registers that say where it stopped. `step` runs it until it calls
//! `yield`; who runs when is the scheduler's business, not this file's.
//!
//! A switch saves the stack pointer, the frame pointer and the address
//! to come back to, and nothing else. Every other register is declared
//! lost, so the compiler keeps what it still needs on the stack, where
//! the switch leaves it alone. Correctness rests on that declaration
//! being complete, and it cannot name every register: `yield` says how
//! the rest are covered.

const std = @import("std");
const builtin = @import("builtin");
const utils = @import("utils");

const log = std.log.scoped(.coro);
const String = utils.String;
const Clobbers = std.lang.assembly.Clobbers;

/// Where a coroutine, or the thread that steps it, stopped. The switch
/// addresses the fields by offset.
pub const Context = switch (builtin.cpu.arch) {
    .x86_64 => extern struct {
        rsp: u64,
        rbp: u64,
        rip: u64,
    },
    .aarch64 => extern struct {
        sp: u64,
        fp: u64,
        /// Not needed to resume, but it rides in the same store pair
        /// and the compiler would otherwise save it itself.
        lr: u64,
        pc: u64,
    },
    else => @compileError("zfiber runs on x86_64 and aarch64"),
};

/// Both ABIs want the stack pointer on a 16-byte boundary at a call.
const stack_align = 16;

/// A coroutine's stack: one mapping, an unreadable guard at the bottom
/// and the stack above it, writable from the start. The kernel backs a
/// page only once it is touched, so a large stack costs address space,
/// not memory. It does not grow: running off the bottom hits the guard
/// and crashes, which `Runtime.reportOverflow` names.
pub const Stack = struct {
    /// Lowest usable address; the guard lies just below.
    limit: usize,
    /// One past the highest. The stack pointer starts here.
    base: usize,

    /// A guard stops only a frame smaller than itself: a larger one
    /// can step over it and write into whatever is mapped below, most
    /// often another stack. So the guard is larger than any frame in
    /// a release build: 132 KiB in std's TLS client, 20 KiB in its
    /// sort. Stack probes would catch a frame of any size, but Zig
    /// has them for x86 alone, and they took 1.7% off the orders
    /// benchmark's reads: zroar's `Bitmap.set` keeps a 6 KiB frame
    /// and runs once for every posting.
    const guard_bytes = 256 * 1024;

    /// The guard's size: `guard_bytes` in whole pages.
    pub fn guardSize() usize {
        return std.mem.alignForward(
            usize,
            guard_bytes,
            std.heap.pageSize(),
        );
    }

    /// Whether `addr` lies in the guard: what a fault's address is
    /// when the stack overflowed.
    pub fn guards(self: Stack, addr: usize) bool {
        return addr < self.limit and addr >= self.limit - guardSize();
    }

    /// A stack of `bytes` bytes, rounded up to whole pages.
    pub fn map(bytes: usize) error{OutOfMemory}!Stack {
        const page = std.heap.pageSize();
        const len = std.mem.alignForward(usize, bytes, page);
        const guard = guardSize();
        // One mapping, addresses rising left to right:
        //
        // mem.ptr .. guard, 256 KiB .. limit .. stack, `len` bytes .. base
        //
        // All of it is mapped without access, and only the stack is
        // opened, further down. The stack grows down from `base`, so
        // one that overflows runs into the guard and faults.
        //
        // MAP_STACK exists on Linux only.
        var flags: std.posix.MAP = .{ .TYPE = .PRIVATE, .ANONYMOUS = true };
        if (builtin.os.tag == .linux) flags.STACK = true;
        const mem = std.posix.mmap(
            null,
            guard + len,
            .{},
            flags,
            -1,
            0,
        ) catch |err| {
            log.err("mapping a {d} byte stack: {t}", .{ len, err });
            return error.OutOfMemory;
        };
        errdefer std.posix.munmap(mem);

        // A huge page under a stack that touches a few KiB is 2 MiB
        // of memory for nothing. Only a hint: a kernel built without
        // huge pages refuses it.
        if (builtin.os.tag == .linux) std.posix.madvise(
            mem.ptr,
            mem.len,
            std.posix.MADV.NOHUGEPAGE,
        ) catch {};

        // The mapping starts with the guard. `limit` steps over it,
        // and only the stack above it is opened, so the guard keeps
        // no access.
        const limit = @intFromPtr(mem.ptr) + guard;
        const errno = utils.mprotect(
            limit,
            len,
            .{ .READ = true, .WRITE = true },
        );
        if (errno != .SUCCESS) {
            log.err("opening a {d} byte stack: {t}", .{ len, errno });
            return error.OutOfMemory;
        }

        return .{ .limit = limit, .base = limit + len };
    }

    pub fn unmap(self: Stack) void {
        const guard = guardSize();
        const mem: [*]align(std.heap.page_size_min) u8 =
            @ptrFromInt(self.limit - guard);
        std.posix.munmap(mem[0 .. self.base - self.limit + guard]);
    }

    pub fn size(self: Stack) usize {
        return self.base - self.limit;
    }
};

pub const Coroutine = struct {
    context: Context = undefined,
    /// Where `yield` returns to: the context of whoever calls `step`.
    parent_context_ptr: *Context,
    stack: Stack = undefined,

    /// What the entry stub finds at the top of a new stack.
    const Entry = extern struct {
        func: *const fn (*Launch) callconv(.c) noreturn,
        launch: *Launch,
    };

    /// Kept on the coroutine's own stack, above `Entry`.
    const Launch = struct {
        coro: *Coroutine,
        body: *const fn (*anyopaque) void,
        arg: *anyopaque,

        fn run(self: *Launch) callconv(.c) noreturn {
            self.body(self.arg);
            // The body is done and there is no frame to return into.
            // Whoever steps the coroutine tracks that it finished and
            // does not step it again.
            self.coro.yield();
            unreachable;
        }
    };

    /// Points the coroutine at `body(arg)`, to start on the first
    /// `step`. `stack` must be mapped already.
    pub fn setup(
        self: *Coroutine,
        body: *const fn (*anyopaque) void,
        arg: *anyopaque,
    ) void {
        var top = self.stack.base;
        top = std.mem.alignBackward(
            usize,
            top - @sizeOf(Launch),
            @alignOf(Launch),
        );
        const launch: *Launch = @ptrFromInt(top);
        launch.* = .{ .coro = self, .body = body, .arg = arg };

        top = std.mem.alignBackward(
            usize,
            top - @sizeOf(Entry),
            stack_align,
        );
        std.debug.assert(top > self.stack.limit);
        const entry: *Entry = @ptrFromInt(top);
        entry.* = .{ .func = &Launch.run, .launch = launch };

        switch (builtin.cpu.arch) {
            .x86_64 => self.context = .{
                .rsp = top,
                .rbp = 0,
                .rip = @intFromPtr(&enter),
            },
            .aarch64 => self.context = .{
                .sp = top,
                .fp = 0,
                .lr = 0,
                .pc = @intFromPtr(&enter),
            },
            else => unreachable,
        }
    }

    /// Runs the coroutine until it yields or its body returns.
    ///
    /// Inline, and for the worker loop alone. The processor pairs
    /// every return with the latest call, so a call made on one stack
    /// and returned from on the other is mispredicted, both ways, on
    /// every dispatch. The loop is scheduler code that keeps nothing
    /// in a vector register across the step, which `yield` cannot
    /// assume of its callers.
    pub inline fn step(self: *Coroutine) void {
        switchTo(self.parent_context_ptr, &self.context);
    }

    /// From inside the coroutine: back to whoever called `step`.
    ///
    /// A real call, as C, never inlined. Anything may be running on a
    /// coroutine, and at a call the caller holds nothing in the
    /// registers the ABI lets a callee overwrite. That covers the ones
    /// `clobbers` cannot name, the AVX-512 mask registers among them.
    /// What is left is the short list a callee must preserve, and
    /// `coro_test.zig` checks those one by one.
    pub noinline fn yield(self: *Coroutine) callconv(.c) void {
        switchTo(&self.context, self.parent_context_ptr);
    }
};

/// The first code on a new stack, reached by the switch's jump with
/// the stack pointer at `Entry`. It calls `entry.func(entry.launch)`
/// from a frame that ends the chain, a zero return address and a zero
/// frame pointer, so a backtrace from inside a coroutine stops here.
fn enter() callconv(.naked) noreturn {
    switch (builtin.cpu.arch) {
        .x86_64 => asm volatile (
            \\ pushq $0
            \\ movq 16(%%rsp), %%rdi
            \\ jmpq *8(%%rsp)
        ),
        .aarch64 => asm volatile (
            \\ stp xzr, xzr, [sp, #-16]!
            \\ mov x29, sp
            \\ mov x30, xzr
            \\ ldp x2, x0, [sp, #16]
            \\ br x2
        ),
        else => unreachable,
    }
}

/// Saves where this thread is into `from` and carries on from `to`.
/// It comes back when something switches to `from` again, possibly on
/// another thread.
inline fn switchTo(noalias from: *Context, noalias to: *Context) void {
    switch (builtin.cpu.arch) {
        .x86_64 => asm volatile (
            \\ leaq 0f(%%rip), %%rdx
            \\ movq %%rsp, 0(%%rax)
            \\ movq %%rbp, 8(%%rax)
            \\ movq %%rdx, 16(%%rax)
            \\ movq 0(%%rcx), %%rsp
            \\ movq 8(%%rcx), %%rbp
            \\ jmpq *16(%%rcx)
            \\0:
            :
            : [from] "{rax}" (from),
              [to] "{rcx}" (to),
            : clobbers),
        .aarch64 => asm volatile (
            \\ adr x9, 0f
            \\ mov x10, sp
            \\ stp x10, fp, [x0, #0]
            \\ stp lr, x9, [x0, #16]
            \\ ldp x9, fp, [x1, #0]
            \\ mov sp, x9
            \\ ldp lr, x9, [x1, #16]
            \\ br x9
            \\0:
            :
            : [from] "{x0}" (from),
              [to] "{x1}" (to),
            : clobbers),
        else => unreachable,
    }
}

/// Every register the switch does not save, which is all of them but
/// the stack and frame pointers.
pub const clobbers: Clobbers = switch (builtin.cpu.arch) {
    .x86_64 => clobbersX86(),
    .aarch64 => clobbersArm(),
    else => unreachable,
};

fn clobbersX86() Clobbers {
    var set: Clobbers = .{
        .memory = true,
        .cc = true,
        .rflags = true,
        .dirflag = true,
        .fpsr = true,
        .fpcr = true,
        .mxcsr = true,
        .rax = true,
        .rcx = true,
        .rdx = true,
        .rbx = true,
        .rsi = true,
        .rdi = true,
    };
    clobber(&set, "r", 8, 16);
    clobber(&set, "mm", 0, 8);
    clobber(&set, "st", 0, 8);
    // All three widths: a target without AVX-512 has no zmm names,
    // LLVM drops those, and xmm must still be covered.
    clobber(&set, "xmm", 0, 16);
    clobber(&set, "ymm", 0, 16);
    clobber(&set, "zmm", 0, 32);
    return set;
}

fn clobbersArm() Clobbers {
    var set: Clobbers = .{
        .memory = true,
        .nzcv = true,
        .fpcr = true,
        .fpsr = true,
        // The platform's own on macOS, free on Linux.
        .x18 = !builtin.os.tag.isDarwin(),
    };
    clobber(&set, "x", 0, 18);
    clobber(&set, "x", 19, 29);
    // NEON by name as well as through the SVE registers that alias
    // it, so v8-v15 never depend on that aliasing.
    clobber(&set, "v", 0, 32);
    clobber(&set, "z", 0, 32);
    clobber(&set, "p", 0, 16);
    return set;
}

/// Marks `prefix{first}` up to, not including, `prefix{end}`.
fn clobber(
    set: *Clobbers,
    comptime prefix: String,
    comptime first: usize,
    comptime end: usize,
) void {
    @setEvalBranchQuota(100_000);
    inline for (first..end) |num| {
        const name = std.fmt.comptimePrint("{s}{d}", .{ prefix, num });
        @field(set, name) = true;
    }
}
