// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! Process memory accounting. `CountingAlloc` passes every call to the
//! allocator under it and counts what the program holds, in live
//! bytes, one atomic add per call on a slot the calling thread owns.
//! The process allocator is always one (`context.gpa`, read through
//! `context.counting()`); the admin `mem` command and the cache
//! governor read it.
const std = @import("std");
const Allocator = std.mem.Allocator;
const Alignment = std.mem.Alignment;

pub const CountingAlloc = struct {
    inner: Allocator,
    /// The live bytes, split by thread: a thread adds what it allocates
    /// to its slot and takes what it frees from it, whichever thread
    /// allocated that, so a slot may be negative and only the sum is
    /// the count. One shared counter was a cache line every allocating
    /// thread wrote: 8 to 9% of the orders benchmark's read throughput
    /// on 32 threads.
    slots: [slot_count]Slot = @splat(.{}),
    /// The slot the next thread to allocate takes, modulo `slot_count`.
    next_slot: std.atomic.Value(u32) = .init(0),

    /// More than the threads that allocate, so that each has its own;
    /// past it two threads share one, which is still counted right.
    const slot_count = 64;
    const Slot = struct {
        bytes: std.atomic.Value(i64) = .init(0),
        /// Puts the next slot a cache line on. Spacing and not an
        /// alignment of the type: zig 0.16 placed the process's
        /// CountingAlloc, a global, off a 128-byte alignment in a Debug
        /// build, and slots a line apart share none wherever they start.
        pad: [std.atomic.cache_line - @sizeOf(i64)]u8 = undefined,
    };
    /// The calling thread's slot, in every CountingAlloc: taken on its
    /// first call.
    threadlocal var thread_slot: ?u32 = null;

    pub fn init(inner: Allocator) CountingAlloc {
        return .{ .inner = inner };
    }

    pub fn allocator(self: *CountingAlloc) Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    /// The live bytes: the slots summed. A read that falls between an
    /// allocation's add and its free's subtraction on another thread
    /// may see only the second, so the sum is floored at zero.
    pub fn liveBytes(self: *const CountingAlloc) u64 {
        var sum: i64 = 0;
        for (&self.slots) |*slot| sum += slot.bytes.load(.monotonic);
        return @intCast(@max(sum, 0));
    }

    fn add(self: *CountingAlloc, bytes: i64) void {
        const idx = thread_slot orelse self.takeSlot();
        _ = self.slots[idx].bytes.fetchAdd(bytes, .monotonic);
    }

    fn takeSlot(self: *CountingAlloc) u32 {
        const idx = self.next_slot.fetchAdd(1, .monotonic) % slot_count;
        thread_slot = idx;
        return idx;
    }

    const vtable: Allocator.VTable = .{
        .alloc = alloc,
        .resize = resize,
        .remap = remap,
        .free = free,
    };

    fn of(ctx: *anyopaque) *CountingAlloc {
        return @ptrCast(@alignCast(ctx));
    }

    fn alloc(ctx: *anyopaque, len: usize, al: Alignment, ra: usize) ?[*]u8 {
        const self = of(ctx);
        const p = self.inner.rawAlloc(len, al, ra) orelse return null;

        self.add(@intCast(len));
        return p;
    }

    fn resize(
        ctx: *anyopaque,
        memory: []u8,
        al: Alignment,
        new_len: usize,
        ra: usize,
    ) bool {
        const self = of(ctx);
        if (!self.inner.rawResize(memory, al, new_len, ra)) return false;
        self.resized(memory.len, new_len);
        return true;
    }

    fn remap(
        ctx: *anyopaque,
        memory: []u8,
        al: Alignment,
        new_len: usize,
        ra: usize,
    ) ?[*]u8 {
        const self = of(ctx);
        const p = self.inner.rawRemap(memory, al, new_len, ra) orelse
            return null;
        self.resized(memory.len, new_len);
        return p;
    }

    fn free(ctx: *anyopaque, memory: []u8, al: Alignment, ra: usize) void {
        const self = of(ctx);
        self.inner.rawFree(memory, al, ra);
        self.add(-@as(i64, @intCast(memory.len)));
    }

    fn resized(self: *CountingAlloc, old_len: usize, new_len: usize) void {
        const grown: i64 = @intCast(new_len);
        self.add(grown - @as(i64, @intCast(old_len)));
    }
};
