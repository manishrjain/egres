// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! Process-wide coarse clock: one atomic that any fiber on any worker
//! reads with one acquire load, syscall-free on the hot path, for a
//! timeout, an age or an elapsed time (`monoMs()`). It lives in utils,
//! below the fiber runtime, so code with no runtime dependency
//! (rate-limited logs, clocks) can read it; the runtime is what drives
//! it.
//!
//! Who advances it: EVERY fiber worker, from the top of its run loop,
//! gated to ~once per millisecond by a per-worker TSC check (see
//! `Worker.run` in zfiber). Two guards keep this cheap regardless of
//! worker count:
//!   - the per-worker TSC gate turns "every loop" into "once per ms", so
//!     the `clock_gettime` vDSO + atomic happen ~once/ms/worker, not per
//!     dispatch;
//!   - the `if (last < now)` write-guard in `update` means only the
//!     first worker past a millisecond boundary actually stores — every
//!     other worker that ms reads `last == now` and does nothing but a
//!     load. So the read-hot cache lines are invalidated ~once/ms
//!     TOTAL, not once per worker.
//!
//! No `xev.Timer`. The clock is driven by work, not by a wall-time
//! interrupt: as long as ANY worker is dispatching fibers it stays
//! fresh. When EVERY worker is idle (all parked in `loop.run(.once)`)
//! the clock freezes — which is benign, because a reader only exists on
//! a running fiber, and the first worker to wake runs the top-of-loop
//! gated `update` before it dispatches anything, so no fiber ever
//! observes the stale value. Dropping the timer also lets idle workers
//! deep-sleep instead of being kicked awake every millisecond.
//!
//! `monoMs()` is the monotonic clock's ms, counted from the machine's
//! start and not a date: a wall clock that is stepped, by an operator
//! or by a clock sync, moves it neither way. Whatever waits or ages
//! runs on it, by the difference of two reads. A timer on the wall
//! clock stood still for as long as the clock was set back, and fired
//! at once when it was set forward.
//!
//! The wall clock has no cache: a timestamp that is kept or compared
//! with another machine's, the HLC's seconds, is read from it as it is
//! (`timestampNow(.realtime, ..)`), once per stamp. A cache of it would
//! have to stand still after a step back, and whoever read it then got
//! a time the machine no longer had. (Deadline math lives in
//! `Deadlines`, which reads CLOCK_MONOTONIC directly.)
//!
//! Per-worker deadline heaps for I/O timeouts live in `Deadlines`
//! (`fiber/deadlines.zig`), not here — cancellation has to run on the
//! loop that owns the op, which forces a per-worker design.
//!
//! Staleness contract: either is at most ~1 ms stale while the runtime
//! is doing any work at all. A CPU-bound fiber that never yields stalls
//! only ITS worker's contribution; peers keep the clock current. The
//! clock only stops when the whole runtime is idle.

const std = @import("std");
const m = @import("metrics");
const context = @import("context.zig");

pub const ClockKind = enum { monotonic, realtime };
pub const TimeUnit = enum { secs, millis, micros, nanos };

/// The simulation's clock when one runs (`zfiber/sim.zig` installs
/// it): every time read in the process, this file's `update` included,
/// is then virtual, so a replay of one seed sees the same timestamps.
/// Null in production.
pub var virtual_ms: ?*const std.atomic.Value(i64) = null;

/// How far the wall clock of the machine whose fiber runs is from
/// `virtual_ms`. The simulation sets it before each fiber it runs
/// (`enterMachine`): a machine's wall clock can be stepped, forward
/// and back, and the monotonic one, which is `virtual_ms` on every
/// machine, cannot.
var virtual_wall_offset_ms: i64 = 0;

/// Under the simulation, before a fiber of another machine runs: that
/// machine's wall clock is `wall_offset_ms` from the virtual one.
pub fn enterMachine(wall_offset_ms: i64) void {
    virtual_wall_offset_ms = wall_offset_ms;
}

/// The current time on `kind`'s clock, in `unit`, via `std.Io.Timestamp.now`
/// on the process io (`context.g().io`) — the same time source the rest of
/// the codebase uses. `context.g()` asserts the process context was
/// initialized; every caller here (`update`, Deadlines, the tests) runs
/// inside a started runtime, which is well after `context.initGlobal`.
///
/// A full clock read, uncached — unlike the caches, which can be up to ~1 ms
/// stale. Fine in init/calibration paths, once per tick, per timeout
/// registration or per timeline mark; the hot-path CPU accounting in
/// `Worker.run` sticks to `rdtsc`.
pub fn timestampNow(comptime kind: ClockKind, comptime unit: TimeUnit) i64 {
    if (virtual_ms) |v| {
        // One virtual clock serves both kinds: a monotonic reader only
        // takes differences. The wall clock is the machine's.
        const virt = v.load(.acquire) + switch (kind) {
            .monotonic => 0,
            .realtime => virtual_wall_offset_ms,
        };
        return switch (unit) {
            .secs => @divFloor(virt, std.time.ms_per_s),
            .millis => virt,
            .micros => virt * std.time.us_per_ms,
            .nanos => virt * std.time.ns_per_ms,
        };
    }
    // std.Io.Clock spells monotonic as `.awake` (Linux CLOCK_MONOTONIC,
    // macOS CLOCK_UPTIME_RAW); `.real` is wall-clock Unix time.
    const ts = std.Io.Timestamp.now(context.g().io, switch (kind) {
        .monotonic => .awake,
        .realtime => .real,
    });
    return switch (unit) {
        .secs => @intCast(@divFloor(ts.nanoseconds, std.time.ns_per_s)),
        .millis => ts.toMilliseconds(),
        .micros => ts.toMicroseconds(),
        .nanos => @intCast(ts.nanoseconds),
    };
}

/// The cache. Many writers (any worker's gated `update`, but only the
/// ms-boundary-crosser actually stores), many readers (any fiber on any
/// worker). Its own cache line, so reader fan-out doesn't invalidate
/// neighboring globals on a writing worker. Zero until the runtime
/// seeds it in `Runtime.init`, so it is valid the instant the runtime
/// exists.
var cached_mono_ms: std.atomic.Value(i64) align(std.atomic.cache_line) =
    .init(0);

/// Publish the current millisecond if it's newer than the cached
/// value. Called by every worker, gated to ~once/ms, and by
/// the simulation's loop at every pass. The `last < now` check makes
/// all but the first writer each ms a plain load (no store, no
/// invalidation); the surviving CAS is best effort — if a peer won the
/// boundary, ours no-ops harmlessly.
pub fn update() void {
    const mono = timestampNow(.monotonic, .millis);
    const last = cached_mono_ms.load(.monotonic);
    if (last >= mono) return;

    if (cached_mono_ms.cmpxchgWeak(last, mono, .acquire, .monotonic) == null and
        last != 0) recordGap(mono - last);
}

/// How long the clock went undriven: the store that moves it records
/// the gap it closed, in ms. A gap is at least 1, the normal case,
/// and the buckets are exclusive upper bounds, so the first holds the
/// 1 ms gaps. Over a few ms while the runtime is busy means every
/// worker sat in a long slice; an idle runtime shows up here too, so
/// it is read against the load at the time. Once per ms at most, so
/// the cost is nothing.
const gap_bounds_ms: []const u64 = &.{ 2, 5, 10, 50, 100 };
pub var gap_hist = m.Histogram(u64, gap_bounds_ms).init(
    "coarse_clock_gap_ms",
    .{},
    .{},
);
/// The largest gap seen, which a histogram loses.
pub var gap_max = m.Gauge(i64).init("coarse_clock_gap_max_ms", .{}, .{});
/// The gauge only stores; this is what a new gap is compared with. A
/// statistic: two racing stores may keep the smaller, never a wrong
/// one.
var max_gap_ms: std.atomic.Value(i64) = .init(0);

pub fn recordGap(gap_ms: i64) void {
    gap_hist.observe(@intCast(gap_ms));
    if (gap_ms > max_gap_ms.load(.monotonic)) {
        max_gap_ms.store(gap_ms, .monotonic);
        gap_max.set(gap_ms);
    }
}

/// Both series in Prometheus text.
pub fn writeGapMetrics(w: *std.Io.Writer) !void {
    try gap_hist.write(w);
    try gap_max.write(w);
}

/// Coarse monotonic milliseconds, counted from the machine's start:
/// what a timeout, an age or an elapsed time is measured on, by the
/// difference of two reads, since no step of the wall clock moves it.
/// It is no date, and a machine just started reads a small one: a
/// stamp that was never taken is a null, not a zero. One atomic load,
/// cheap on every call, safe from any thread. Stale by up to ~1 ms
/// while the runtime is busy; never torn.
pub inline fn monoMs() i64 {
    return cached_mono_ms.load(.acquire);
}
