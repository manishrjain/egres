// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! Fiber stacks, reused. A stack is an mmap with a guard below it,
//! and a server starts and finishes a thousand fibers a second: an
//! mmap, an mprotect and a munmap each, the munmap a TLB shootdown on
//! every core, and two mappings per live fiber, the guard and the
//! stack (88K at 300K tenants' 44K fibers, against a kernel limit,
//! vm.max_map_count, of 65K where it is not raised). A finished
//! fiber's stack goes on the free list and the next spawn of that
//! size takes it. Only the default size is pooled, and the list is
//! capped so idle stacks do not hold their pages for good.
//!
//! A stack is wiped before it is kept. Fibers are not tenant-bound,
//! and a read of an undefined local on a fresh mapping saw zeros; on
//! a reused stack it would see the rows or query of whoever ran there
//! last. Only the pages the fiber touched are written, as mincore
//! reports them.

const std = @import("std");
const builtin = @import("builtin");
const utils = @import("utils");
const _fb = @import("fiber.zig");
const Spinlock = @import("spinlock.zig").Spinlock;
const Stack = @import("coro.zig").Stack;

pub const StackPool = struct {
    sl: Spinlock = .{},
    /// Capacity reserved at init, so a put under the spinlock never
    /// allocates.
    free: std.ArrayList(Stack),
    allocator: std.mem.Allocator,

    /// Idle stacks kept. Past it a stack is unmapped as before.
    pub const cap = 4096;

    pub fn init(allocator: std.mem.Allocator) !StackPool {
        var free: std.ArrayList(Stack) = .empty;
        try free.ensureTotalCapacityPrecise(allocator, cap);
        return .{ .free = free, .allocator = allocator };
    }

    pub fn deinit(self: *StackPool) void {
        for (self.free.items) |stack| stack.unmap();
        self.free.deinit(self.allocator);
    }

    /// A stack of `size` bytes: a pooled one when the size is the
    /// default and one is idle, else freshly mapped.
    pub fn get(self: *StackPool, size: usize) !Stack {
        if (size == _fb.default_stack_size) {
            self.sl.lock();
            const pooled = self.free.pop();
            self.sl.unlock();
            if (pooled) |stack| return stack;
        }
        return Stack.map(size);
    }

    /// Keeps a default-size stack for the next `get`, wiped, or unmaps
    /// it. The wipe runs outside the spinlock, and only once there is
    /// room: a stack the pool will not keep is unmapped as it is.
    pub fn put(self: *StackPool, stack: Stack) void {
        if (stack.size() == _fb.default_stack_size and self.hasRoom()) {
            wipe(stack);
            self.sl.lock();
            defer self.sl.unlock();
            if (self.free.items.len < cap) {
                self.free.appendAssumeCapacity(stack);
                return;
            }
        }
        stack.unmap();
    }

    fn hasRoom(self: *StackPool) bool {
        self.sl.lock();
        defer self.sl.unlock();
        return self.free.items.len < cap;
    }
};

/// What a fresh `undefined` reads as: the compiler's fill in Debug, so
/// a stale read trips the same checks, zero as a new mapping elsewhere.
const fill_byte: u8 = if (builtin.mode == .debug) 0xAA else 0;

/// Overwrites what the fiber wrote. A stack grows down from `base`, so
/// the touched pages run from the deepest one up to it, and the deepest
/// is the lowest page mincore reports resident. A page never touched
/// still maps the zero page and costs nothing to skip.
fn wipe(stack: Stack) void {
    const page = std.heap.pageSize();
    const len = stack.size();
    const bytes: [*]align(std.heap.page_size_min) u8 =
        @ptrFromInt(stack.limit);
    var vec: [_fb.default_stack_size / std.heap.page_size_min]u8 =
        undefined;
    std.posix.mincore(bytes, len, &vec) catch {
        utils.fill(bytes[0..len], fill_byte);
        return;
    };
    for (vec[0 .. len / page], 0..) |resident, idx| {
        if (resident & 1 == 0) continue;
        utils.fill(bytes[idx * page .. len], fill_byte);
        return;
    }
}
