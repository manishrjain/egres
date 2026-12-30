// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! An allocator that refuses some of what is asked of it, for the
//! simulation: a node is opened on one, and the run sets the rate at
//! which its allocations fail, as it sets a disk's errors
//! (`simdisk.Faults`). The refusals are drawn from the allocator's own
//! PRNG, so a run of one seed fails the same allocations.
//!
//! An allocation is refused by a null, which the caller sees as
//! `error.OutOfMemory`. A resize or a remap that grows is refused as
//! an allocator that cannot grow in place refuses it: the caller asks
//! for a new allocation, which is drawn for as well. A free, and a
//! resize or a remap that shrinks, always go through.
//!
//! One worker runs every fiber under a sim, so nothing in here locks.

const std = @import("std");
const Allocator = std.mem.Allocator;
const Alignment = std.mem.Alignment;

pub const FaultyAllocator = struct {
    backing: Allocator,
    prng: std.Random.DefaultPrng,
    /// One request for memory in this many is refused; none at zero,
    /// and no draw either, so a run without refusals replays as it did
    /// on the backing allocator.
    one_in: u32 = 0,
    /// The requests drawn for, and the ones refused.
    asked: u64 = 0,
    refused: u64 = 0,

    pub fn init(backing: Allocator, seed: u64) FaultyAllocator {
        return .{ .backing = backing, .prng = .init(seed) };
    }

    pub fn allocator(self: *FaultyAllocator) Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    const vtable: Allocator.VTable = .{
        .alloc = alloc,
        .resize = resize,
        .remap = remap,
        .free = free,
    };

    fn refuses(self: *FaultyAllocator) bool {
        if (self.one_in == 0) return false;

        self.asked += 1;
        if (self.prng.random().uintLessThan(u32, self.one_in) != 0)
            return false;

        self.refused += 1;
        return true;
    }

    fn alloc(ptr: *anyopaque, len: usize, al: Alignment, ra: usize) ?[*]u8 {
        const self: *FaultyAllocator = @ptrCast(@alignCast(ptr));
        if (self.refuses()) return null;

        return self.backing.rawAlloc(len, al, ra);
    }

    fn resize(
        ptr: *anyopaque,
        memory: []u8,
        al: Alignment,
        new_len: usize,
        ra: usize,
    ) bool {
        const self: *FaultyAllocator = @ptrCast(@alignCast(ptr));
        if (new_len > memory.len and self.refuses()) return false;

        return self.backing.rawResize(memory, al, new_len, ra);
    }

    fn remap(
        ptr: *anyopaque,
        memory: []u8,
        al: Alignment,
        new_len: usize,
        ra: usize,
    ) ?[*]u8 {
        const self: *FaultyAllocator = @ptrCast(@alignCast(ptr));
        if (new_len > memory.len and self.refuses()) return null;

        return self.backing.rawRemap(memory, al, new_len, ra);
    }

    fn free(ptr: *anyopaque, memory: []u8, al: Alignment, ra: usize) void {
        const self: *FaultyAllocator = @ptrCast(@alignCast(ptr));
        self.backing.rawFree(memory, al, ra);
    }
};
