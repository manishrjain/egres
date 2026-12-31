// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The wall clocks of a simulated cluster, one per machine
//! (`Fiber.host`). The simulation has one virtual time, which is every
//! machine's monotonic clock: sleeps and deadlines run on it and never
//! step. A machine's wall clock is that time plus an offset, and
//! `step` moves the offset, forward or back, as an operator's `date`
//! or a clock sync that steps does.
//!
//! What a node reads is its own machine's (`timestampNow(.realtime)`):
//! the simulation hands the process the offset of the fiber it runs
//! next (`enter`). `coarse_clock.monoMs` is the virtual time on every
//! machine.

const std = @import("std");
const _coarse = @import("utils").coarse_clock;
const _rt = @import("runtime.zig");

pub const SimClock = struct {
    alloc: std.mem.Allocator,
    /// How far each machine's wall clock is from the virtual time, for
    /// the machines whose clock was stepped. Any other is at it.
    offsets: std.AutoArrayHashMapUnmanaged(u32, i64) = .empty,

    pub fn init(alloc: std.mem.Allocator) SimClock {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *SimClock) void {
        self.offsets.deinit(self.alloc);
    }

    /// Moves `host`'s wall clock by `by_ms`: forward, or back when
    /// negative. Its monotonic clock goes on as it was.
    pub fn step(self: *SimClock, host: u32, by_ms: i64) !void {
        const slot = try self.offsets.getOrPut(self.alloc, host);
        if (!slot.found_existing) slot.value_ptr.* = 0;
        slot.value_ptr.* += by_ms;
        if (_rt.currentFiber().host == host) self.enter(host);
    }

    /// `host`'s wall clock, from the virtual time.
    pub fn offsetMs(self: *const SimClock, host: u32) i64 {
        return self.offsets.get(host) orelse 0;
    }

    /// A fiber of `host` runs next: the process reads that machine's
    /// wall clock from here on.
    pub fn enter(self: *SimClock, host: u32) void {
        _coarse.enterMachine(self.offsetMs(host));
    }
};
