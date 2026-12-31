// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The wall clocks of a simulated cluster, one per machine
//! (`Fiber.host`). The simulation has one virtual time, which is every
//! machine's monotonic clock: sleeps and deadlines run on it and never
//! step. A machine's wall clock is that time plus an offset, and
//! `step` moves the offset, forward or back, as an operator's `date`
//! or a clock sync that steps does.
//!
//! What a node reads is its own machine's: `timestampNow(.realtime)`,
//! and the coarse clock, whose cache stands still after a step back
//! until the wall clock has caught up with it (`coarse_clock.update`).
//! The simulation keeps one such cache per machine and hands the
//! process the one of the fiber it runs next (`enter`).

const std = @import("std");
const _coarse = @import("utils").coarse_clock;
const _rt = @import("runtime.zig");

pub const SimClock = struct {
    alloc: std.mem.Allocator,
    /// The machines whose clock was stepped. Any other is at the
    /// virtual time.
    machines: std.AutoArrayHashMapUnmanaged(u32, Machine) = .empty,

    const Machine = struct {
        /// Its wall clock, from the virtual time.
        offset_ms: i64 = 0,
        /// What its coarse cache holds: never back.
        cache_ms: i64 = 0,
    };

    pub fn init(alloc: std.mem.Allocator) SimClock {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *SimClock) void {
        self.machines.deinit(self.alloc);
    }

    /// Moves `host`'s wall clock by `by_ms`: forward, or back when
    /// negative. Its monotonic clock goes on as it was.
    pub fn step(self: *SimClock, host: u32, by_ms: i64) !void {
        const now_ms = _coarse.timestampNow(.monotonic, .millis);
        const slot = try self.machines.getOrPut(self.alloc, host);
        // Until now its cache followed the virtual time.
        if (!slot.found_existing) slot.value_ptr.* = .{ .cache_ms = now_ms };
        slot.value_ptr.offset_ms += by_ms;
        if (_rt.currentFiber().host == host) self.enter(host, now_ms);
    }

    /// `host`'s wall clock, from the virtual time.
    pub fn offsetMs(self: *const SimClock, host: u32) i64 {
        const machine = self.machines.getPtr(host) orelse return 0;
        return machine.offset_ms;
    }

    /// A fiber of `host` runs next, at the virtual time `now_ms`: the
    /// process reads that machine's clocks from here on.
    pub fn enter(self: *SimClock, host: u32, now_ms: i64) void {
        const machine = self.machines.getPtr(host) orelse
            return _coarse.enterMachine(0, now_ms);
        // As `coarse_clock.update` on a machine of its own.
        machine.cache_ms = @max(machine.cache_ms, now_ms + machine.offset_ms);
        _coarse.enterMachine(machine.offset_ms, machine.cache_ms);
    }
};
