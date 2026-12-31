// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The meter: how a shared rate is split by class and by tenant, for
//! cpu and io alike.
//!
//! A `Resource` is one shared rate's buckets, one per class in class order,
//! filled in that order: `rate` units arrive per second, the fg bucket
//! takes them up to `burst`, and only the overflow reaches bg. So bg
//! holds what fg left, and "foreground first" is arithmetic, not a
//! rank; a third class would be one more enum value.
//! A request of either class waits until its bucket is out of debt
//! (`pay`), then takes its whole cost, as far below zero as the cost
//! says (`charge`): a debt is at most one request and is paid before
//! the next. A balance below zero is debt, there is no other word for
//! it here. No floor anywhere: a 1 GB read on a 100 MB/s share holds
//! that tenant for ten seconds.
//!
//! A `Tenant` is what one database's statements are charged to: a
//! resource per kind (cpu in the machine's ticks, io in pages), a
//! balance for memory, the lifetime totals, and a `Limit`, its size in
//! the units a plan is sold in. The policy looks at the tenant's own
//! buckets and nothing else: `pay` waits on them, `charge` and `take`
//! draw on them. Work no session resolved, the WAL, the manifest,
//! raft, runs as the `shared` tenant, which never waits and only
//! counts what it spent.
//!
//! The `Tenants` set turns the limits into rates once a tick. What the
//! shared tenant spent since the last tick comes off `capacity` first, and
//! the active tenants split the rest by the fair-share rule:
//!
//!     rate_i = left × limit_i / Σ limit_j over the active tenants
//!
//! so the limit is the share a tenant is guaranteed when the box is
//! sold out and its weight when it is not. A tenant alone gets the
//! box; idle tenants are not in the sum. What no one spent over the
//! last tick is the set's `slack`, set once a tick, not accrued: a
//! foreground request in debt settles the debt from there before it
//! waits, so the share is a floor and the slack is how a tenant goes
//! past it, by demand in the tick rather than by a rate guessed at the
//! last one. Background work waits on its share alone.
//!
//! Memory is held, not spent, so it has no bucket: the tick gives
//! each active tenant a share of `capacity.mem_bytes`, the statement
//! pool, as its soft limit, and a tenant holding more than that waits
//! (`payForMem`) only while the pool is full, read live from what
//! every tenant holds. Any other time it just runs and the cache
//! shrinks. The frame a statement arrived in is on the tenant's
//! allocator before the wait, so a burst of large statements fills
//! the pool as it arrives rather than after each is admitted. The
//! wait is bounded, since a waiting statement can hold a lock a
//! running one needs, and ends in a refusal. A running statement is
//! refused at its next yield once it alone holds more than its
//! tenant's soft limit while the pool is full (`overShare`), so one
//! statement grows as far as the pool has room and no further; and
//! past `query_mem_bytes` whatever the pool, when that is set.
//!
//! Time is the caller's: every call takes `now_ms`, a monotonic
//! millisecond clock, so all of it is testable and the runtime passes
//! its coarse clock. A resource is lock free: a CAS on `last_ms` picks one
//! filler per window. Where a charge comes from (the worker loop, the
//! bandwidth grant, a statement arena) and where a fiber parks
//! (`Ctx.maybeYield`, the grant) is the callers' business; see
//! notes/egres-multi-tenancy-plan.md.

const std = @import("std");
const _rt = @import("runtime.zig");
const _counting = @import("counting.zig");
const _clock = @import("utils").coarse_clock;
const sleepMs = @import("deadlines.zig").sleepMs;

/// The class of a piece of work: foreground is what a user waits on,
/// queries, the WAL, flushes; background is compactions, log file
/// prezero, index builds. Nothing ranks one background job over
/// another.
pub const IoClass = enum(u1) { fg, bg };

/// The two resources a tenant is metered on.
pub const Kind = enum { cpu, io };

const classes = @typeInfo(IoClass).@"enum".field_names.len;
const kinds = @typeInfo(Kind).@"enum".field_names.len;

/// One balance: filled by its resource, taken by the policy.
pub const Bucket = struct {
    tokens: std.atomic.Value(i64) = .init(0),

    /// Negative is debt.
    pub fn balance(self: *const Bucket) i64 {
        return self.tokens.load(.monotonic);
    }

    /// All of `cost`, as far below zero as it goes. Never waits.
    pub fn take(self: *Bucket, cost: i64) void {
        _ = self.tokens.fetchSub(cost, .monotonic);
    }

    /// All of `cost` only if the balance holds it, else nothing: how
    /// the slack is drawn, whole debts, never a part of one.
    pub fn tryTake(self: *Bucket, cost: i64) bool {
        var old = self.tokens.load(.monotonic);
        while (old >= cost) {
            old = self.tokens.cmpxchgWeak(
                old,
                old - cost,
                .monotonic,
                .monotonic,
            ) orelse return true;
        }
        return false;
    }

    /// Adds `amount` with no cap: what was borrowed on the bucket's
    /// behalf.
    pub fn credit(self: *Bucket, amount: i64) void {
        _ = self.tokens.fetchAdd(amount, .monotonic);
    }

    /// Adds up to `amount`, stopping at `cap`; returns what went in,
    /// so the resource can pass the rest down the class order.
    pub fn fill(self: *Bucket, amount: i64, cap: i64) i64 {
        while (true) {
            const old = self.tokens.load(.monotonic);
            const new = @min(old +| amount, cap);
            if (new <= old) return 0;
            if (self.tokens.cmpxchgWeak(
                old,
                new,
                .monotonic,
                .monotonic,
            ) == null) return new - old;
        }
    }
};

/// One shared rate's buckets, one per class, filled in class order.
pub const Resource = struct {
    /// Units per second. Never negative; signed so a balance, a debt
    /// and a rate are one arithmetic with no casts between them.
    rate: std.atomic.Value(i64),
    /// The most any bucket holds: what an idle stretch saves up.
    burst: std.atomic.Value(i64),
    last_ms: std.atomic.Value(i64),
    /// Indexed by `IoClass`, in the order the refill fills them.
    buckets: [classes]Bucket,

    /// The wait when the rate is zero: nothing refills, so a waiter
    /// re-checks on the next tick.
    pub const idle_wait_ms = 100;
    pub const max_wait_ms = 1000;

    /// Every bucket full.
    pub fn init(rate: i64, burst: i64, now_ms: i64) Resource {
        return .{
            .rate = .init(rate),
            .burst = .init(burst),
            .last_ms = .init(now_ms),
            .buckets = @splat(.{ .tokens = .init(burst) }),
        };
    }

    /// A new rate and burst, from the next refill on. The balances
    /// stay: a debt is still owed, a saving still spends.
    pub fn setRate(self: *Resource, rate: i64, burst: i64) void {
        self.rate.store(rate, .monotonic);
        self.burst.store(burst, .monotonic);
    }

    pub fn bucket(self: *Resource, class: IoClass) *Bucket {
        return &self.buckets[@backingInt(class)];
    }

    /// Adds what the rate earned since the last refill to the buckets
    /// in class order: each takes its debt and then room up to
    /// `burst`, and the next gets what is left. A window too short to
    /// earn one unit is left for the next call, so a low rate still
    /// accrues.
    pub fn refill(self: *Resource, now_ms: i64) void {
        const last = self.last_ms.load(.monotonic);
        const elapsed = now_ms - last;
        if (elapsed <= 0) return;

        const rate = self.rate.load(.monotonic);
        if (rate <= 0) return;

        // The shared tenant's rate is 2^62: the product needs the width, and
        // the clamp is what `fill` saturates on.
        const wide = @divTrunc(@as(i128, elapsed) * rate, 1000);
        const earned: i64 = @intCast(@min(wide, std.math.maxInt(i64)));
        if (earned == 0) return;

        if (self.last_ms.cmpxchgStrong(
            last,
            now_ms,
            .monotonic,
            .monotonic,
        ) != null) return;

        const cap = self.burst.load(.monotonic);
        var rest = earned;
        for (&self.buckets) |*b| rest -= b.fill(rest, cap);
    }

    pub fn take(self: *Resource, class: IoClass, cost: i64, now_ms: i64) void {
        self.refill(now_ms);
        self.bucket(class).take(cost);
    }

    /// The class's balance after the refill; negative is debt.
    pub fn balance(self: *Resource, class: IoClass, now_ms: i64) i64 {
        self.refill(now_ms);
        return self.bucket(class).balance();
    }

    /// Milliseconds until the rate has paid the class's debt, at least
    /// 1 and at most `max_wait_ms`; 0 when there is none. The rate
    /// fills the buckets before this one first, so their room is in
    /// the sum: bg sleeps once for fg to fill, not once per unit.
    pub fn waitMs(self: *Resource, class: IoClass) u64 {
        const own = self.bucket(class).tokens.load(.monotonic);
        if (own >= 0) return 0;

        const rate = self.rate.load(.monotonic);
        if (rate <= 0) return idle_wait_ms;

        const cap = self.burst.load(.monotonic);
        var need: i128 = -own;
        for (self.buckets[0..@backingInt(class)]) |*ahead| {
            need += @max(cap - ahead.tokens.load(.monotonic), 0);
        }
        // `need` units at `rate` per second, in whole ms, rounded up.
        const ms = std.math.divCeil(i128, need * 1000, rate) catch unreachable;
        return @intCast(@min(ms, max_wait_ms));
    }
};

pub const Tenant = struct {
    id: u64,
    limit: Limit,
    /// Ticks of the machine's counter, what the worker loop reads.
    cpu: Resource,
    /// Pages; a write costs the device's write cost in pages.
    io: Resource,
    /// Live bytes held by the tenant's statements and the compactions
    /// of its trees.
    mem_held: std.atomic.Value(i64) = .init(0),
    /// The tenant's share of the pool, the tick's number. Held past
    /// it, the tenant waits while the pool is full; with room in the
    /// pool a spike goes through.
    mem_soft_limit: std.atomic.Value(i64) = .init(0),
    last_active_ms: std.atomic.Value(i64),
    totals: Totals = .{},
    /// The set this tenant is in; null outside one (the shared tenant,
    /// a test's), which waits on its own share alone and is in no
    /// tick's split.
    tenants: ?*Tenants = null,
    /// In the set's `active` stack, or in the tick's hands between its
    /// take and its push back: the next tick settles it, so nobody
    /// pushes it again. The first charge or touch after a tick let the
    /// tenant go sets this and pushes it; the tick clears it when it
    /// lets the tenant go.
    listed: std.atomic.Value(bool) = .init(false),
    /// The `active` stack's link: written by the push, and by the tick
    /// for the tenants it keeps; nobody else writes a listed tenant's.
    next: ?*Tenant = null,
    /// `totals` as the tick last read them, by `Kind`: the difference
    /// is the spend since.
    at_tick: [kinds]i64 = @splat(0),

    /// A tenant's size, in the units a plan is sold in: cpu in
    /// millicores (1000 per core, so 500 is half a core), io in pages
    /// per second, memory in bytes. The three are independent, so a
    /// plan can be cpu-heavy or memory-heavy. Each is positive: a
    /// zero would be a tenant with none of that resource, whose rate
    /// never refills and whose park never ends. Signed like the rates
    /// they become.
    pub const Limit = struct {
        cpu_milli: i64,
        io_pages_per_s: i64,
        mem_bytes: i64,

        pub fn assertPositive(self: Limit) void {
            std.debug.assert(self.cpu_milli > 0);
            std.debug.assert(self.io_pages_per_s > 0);
            std.debug.assert(self.mem_bytes > 0);
        }

        /// `other` summed in: the split's denominator.
        pub fn add(self: *Limit, other: Limit) void {
            self.cpu_milli += other.cpu_milli;
            self.io_pages_per_s += other.io_pages_per_s;
            self.mem_bytes += other.mem_bytes;
        }

        /// The cpu limit in ticks per second on a machine whose tick
        /// counter runs at `hz`: what the tenant gets when the box is
        /// exactly sold out.
        pub fn cpuTicks(self: Limit, hz: u64) i64 {
            return @intCast(@divTrunc(@as(i128, hz) * self.cpu_milli, 1000));
        }
    };

    /// Lifetime counters, for the admin `tenants` line and metrics.
    pub const Totals = struct {
        cpu_ticks: std.atomic.Value(i64) = .init(0),
        io_pages: std.atomic.Value(i64) = .init(0),
        /// Operations behind `io_pages`: the pages say how much was
        /// moved, the count says in how many requests, which is what
        /// a device short of iops runs out of.
        io_ops: std.atomic.Value(i64) = .init(0),
        mem_peak: std.atomic.Value(i64) = .init(0),
        /// Of `cpu_ticks` and `io_pages`, what was settled from the
        /// slack, by `Kind`: how far past its share the tenant ran.
        borrowed: [kinds]std.atomic.Value(i64) = @splat(.init(0)),
        parked_ms: std.atomic.Value(u64) = .init(0),
        statements: std.atomic.Value(u64) = .init(0),
        failed: std.atomic.Value(u64) = .init(0),
    };

    /// A tenant with anything to its name in this window is in the
    /// share split. Longer than a tick so a tenant with a statement
    /// every few hundred ms does not flap in and out.
    pub const active_window_ms = 1000;

    /// Starts with its limit as its rate, the sold-out box's answer,
    /// and full buckets; the next tick sets the real rate.
    pub fn init(id: u64, limit: Limit, now_ms: i64) Tenant {
        limit.assertPositive();
        const cpu = limit.cpuTicks(_rt.ticksPerSecond());
        const io = limit.io_pages_per_s;
        return .{
            .id = id,
            .limit = limit,
            .cpu = Resource.init(cpu, burstFor(cpu), now_ms),
            .io = Resource.init(io, burstFor(io), now_ms),
            .last_active_ms = .init(now_ms),
        };
    }

    pub fn resource(self: *Tenant, kind: Kind) *Resource {
        return switch (kind) {
            .cpu => &self.cpu,
            .io => &self.io,
        };
    }

    pub fn total(self: *Tenant, kind: Kind) *std.atomic.Value(i64) {
        return switch (kind) {
            .cpu => &self.totals.cpu_ticks,
            .io => &self.totals.io_pages,
        };
    }

    pub fn isActive(self: *const Tenant, now_ms: i64) bool {
        const last = self.last_active_ms.load(.monotonic);
        return now_ms - last < active_window_ms;
    }

    /// A statement started: in the split from now.
    pub fn touch(self: *Tenant, now_ms: i64) void {
        self.last_active_ms.store(now_ms, .monotonic);
        _ = self.totals.statements.fetchAdd(1, .monotonic);
        self.list();
    }

    /// Before the next tick: once per quiet spell, by the first charge
    /// or touch after the tick let the tenant go. A load first: the
    /// charge after every step must not write a shared line each time.
    fn list(self: *Tenant) void {
        const set = self.tenants orelse return;
        if (self.listed.load(.monotonic)) return;
        if (self.listed.swap(true, .acq_rel)) return;

        set.push(self, self);
    }

    /// `n` bytes taken from, or given back to, an allocator counted
    /// on the tenant: its own held and peak, and the pool's total
    /// unless it is the shared tenant (`mem_held_total`).
    pub fn holdMem(self: *Tenant, n: i64) void {
        const held = self.mem_held.fetchAdd(n, .monotonic) + n;
        // A load first: the peak rarely moves, and the max is a CAS loop.
        if (held > self.totals.mem_peak.load(.monotonic))
            _ = self.totals.mem_peak.fetchMax(held, .monotonic);
        if (self != &shared) _ = mem_held_total.fetchAdd(n, .monotonic);
    }

    pub fn releaseMem(self: *Tenant, n: i64) void {
        _ = self.mem_held.fetchSub(n, .monotonic);
        if (self != &shared) _ = mem_held_total.fetchSub(n, .monotonic);
    }

    /// The runtime's allocator, counted on the tenant alone: for work
    /// done on its behalf off any statement, a compaction of its
    /// trees. Not held against any statement's cap.
    pub fn allocator(self: *Tenant) std.mem.Allocator {
        return .{ .ptr = self, .vtable = _counting.vtable(Tenant) };
    }

    /// Past the soft limit while the pool is full.
    pub fn overMem(self: *const Tenant) bool {
        const held = self.mem_held.load(.monotonic);
        return memPressure() and held > self.mem_soft_limit.load(.monotonic);
    }

    /// One statement holding `held` bytes is past the tenant's whole
    /// soft limit while the pool is full: no wait frees that, so the
    /// statement is refused. Alone on the box the soft limit is the
    /// pool, and that is how far a single sort or scan can grow.
    pub fn overShare(self: *const Tenant, held: i64) bool {
        return memPressure() and held > self.mem_soft_limit.load(.monotonic);
    }

    /// Room for a statement: the wait while the tenant is past its
    /// soft limit under pressure, at most `mem_wait_ms`, then a
    /// refusal. Polls: a waiter exists only under pressure, and a
    /// wake on every release would cost more than a sleep this short.
    pub fn payForMem(self: *Tenant) error{MemShare}!void {
        if (!self.overMem()) return;

        // The bound is on the clock, not the polls: a sleep on a
        // loaded box runs long, and the parked time is what it took.
        const start = _clock.monoMs();
        defer _ = self.totals.parked_ms.fetchAdd(
            @intCast(@max(_clock.monoMs() - start, 0)),
            .monotonic,
        );
        const wait: i64 = @intCast(mem_wait_ms);
        while (self.overMem()) {
            if (_clock.monoMs() - start >= wait) return error.MemShare;
            sleepMs(mem_poll_ms);
        }
    }

    pub fn failed(self: *Tenant) void {
        _ = self.totals.failed.fetchAdd(1, .monotonic);
    }

    /// The cpu rate in millicores, for a reader: ticks per second over
    /// the counter's rate. 0 before the counter is calibrated.
    pub fn cpuRateMilli(self: *Tenant) i64 {
        return _rt.ticksTo(self.cpu.rate.load(.monotonic), .ms);
    }

    /// A cpu balance as milliseconds of a core, for a reader.
    pub fn cpuBalanceMs(self: *Tenant, class: IoClass) i64 {
        return _rt.ticksTo(self.cpu.bucket(class).balance(), .ms);
    }

    /// The policy, for cpu and io alike: the tenant's own buckets, the
    /// tick made them its share of the box, and the set's slack.
    ///
    /// Waits until the class's bucket is out of debt, a foreground
    /// debt the slack can cover first settled from there. True when
    /// it was: the caller is running on borrowed time. The ms slept
    /// go to `stats` and the tenant's `parked_ms`.
    pub fn pay(self: *Tenant, kind: Kind, class: IoClass) bool {
        const own = self.resource(kind);
        while (true) {
            const balance = own.balance(class, _clock.monoMs());
            if (balance >= 0) return false;
            if (class == .fg and self.borrow(kind, -balance)) return true;

            self.sleep(kind, class, own.waitMs(class));
        }
    }

    /// `debt` taken from the set's slack when it holds that much, and
    /// put in the fg bucket; false, and nothing moves, when it does not
    /// or there is no set. The cost stays in the totals: the slack is
    /// where the units came from, not a discount on them.
    fn borrow(self: *Tenant, kind: Kind, debt: i64) bool {
        const set = self.tenants orelse return false;
        if (!set.slack[@backingInt(kind)].tryTake(debt)) return false;

        self.resource(kind).bucket(.fg).credit(debt);
        _ = self.totals.borrowed[@backingInt(kind)].fetchAdd(debt, .monotonic);
        return true;
    }

    /// A sleep is a wait, charged at what was asked for: an oversleep
    /// under load goes uncounted.
    fn sleep(self: *Tenant, kind: Kind, class: IoClass, ms: u64) void {
        sleepMs(ms);
        _ = statsFor(kind, class).wait_ms.fetchAdd(ms, .monotonic);
        _ = self.totals.parked_ms.fetchAdd(ms, .monotonic);
    }

    /// A grant before the work: pay, then charge the whole cost. Cpu,
    /// charged after the fact, never asks.
    pub fn acquire(
        self: *Tenant,
        kind: Kind,
        class: IoClass,
        cost: i64,
    ) void {
        std.debug.assert(cost > 0);
        _ = statsFor(kind, class).grants.fetchAdd(1, .monotonic);
        _ = self.pay(kind, class);
        self.charge(kind, class, cost, _clock.monoMs());
    }

    /// Operations granted on the metered device, beside the pages
    /// `acquire` charged for them.
    pub fn countOps(self: *Tenant, ops: i64) void {
        _ = self.totals.io_ops.fetchAdd(ops, .monotonic);
    }

    /// A cost that is not refused: taken whole and counted in the
    /// totals.
    pub fn charge(
        self: *Tenant,
        kind: Kind,
        class: IoClass,
        cost: i64,
        now_ms: i64,
    ) void {
        self.resource(kind).take(class, cost, now_ms);
        _ = self.total(kind).fetchAdd(cost, .monotonic);
        self.last_active_ms.store(now_ms, .monotonic);
        self.list();
    }
};

/// What every grant paid, process wide, by kind and class: grants
/// asked for and the ms slept waiting in all. A tenant's own waits
/// are in its `totals`.
pub const Stats = struct {
    grants: std.atomic.Value(u64) = .init(0),
    wait_ms: std.atomic.Value(u64) = .init(0),
};

pub var stats: [kinds][classes]Stats = @splat(@splat(.{}));

pub fn statsFor(kind: Kind, class: IoClass) *Stats {
    return &stats[@backingInt(kind)][@backingInt(class)];
}

/// The shared tenant, id 0: the default on every Ctx, and what the
/// WAL, the manifest, raft and anything no session resolved runs as.
/// Its buckets are never short: the rate is as large as a balance
/// allows, and it is not in the `Tenants` map. Its totals are what
/// the tick takes off the box before the tenants split it.
pub var shared: Tenant = .{
    .id = 0,
    .limit = .{ .cpu_milli = 1, .io_pages_per_s = 1, .mem_bytes = 1 },
    .cpu = Resource.init(never_short, never_short, 0),
    .io = Resource.init(never_short, never_short, 0),
    .mem_soft_limit = .init(never_short),
    .last_active_ms = .init(0),
};
const never_short: i64 = 1 << 62;

/// The box, in a limit's units: the default lane's workers in
/// millicores, the pages per second of the device the tenants' data
/// is on, and the statement pool, `--memory query_ratio` of the live
/// target. Main sets cpu and io at startup; the governor sets memory
/// every tick. Zero until then, a sold-out box.
pub var capacity: Tenant.Limit = .{
    .cpu_milli = 0,
    .io_pages_per_s = 0,
    .mem_bytes = 0,
};

/// A tenant past its soft limit waits: the tenants' held bytes
/// together fill the pool, read live. No pool until the governor's
/// first tick sizes it.
pub fn memPressure() bool {
    const pool = capacity.mem_bytes;
    return pool > 0 and mem_held_total.load(.monotonic) >= pool;
}

/// Live bytes the tenants hold, against the pool (`memPressure`). The
/// shared tenant's are left out: its memory is the server's own work,
/// a flush's tables or the WAL, which the governor sizes the cache
/// around already. Counted here it filled the pool with no statement
/// behind it, and statements were refused for a flush.
pub var mem_held_total: std.atomic.Value(i64) = .init(0);

/// A statement's live bytes past which its next yield refuses it,
/// whatever the pool holds; 0 = only `Tenant.overShare` bounds it.
/// `--memory query_bytes`, written by the governor's
/// fiber and read at every statement's yield.
pub var query_mem_bytes: std.atomic.Value(i64) = .init(0);

/// How long `payForMem` waits for room before the statement is
/// refused.
pub var mem_wait_ms: u64 = 5000;

const mem_poll_ms: u64 = 2;

/// Every tenant's limit until one is set for it, so they weigh the
/// same; the units matter once a limit can differ.
pub const default_limit: Tenant.Limit = .{
    .cpu_milli = 1000,
    .io_pages_per_s = 25_000,
    .mem_bytes = 1 << 30,
};

/// The process's tenants, ticked by the cache governor, on the
/// runtime's allocator from the first session on.
pub var tenants: Tenants = .{ .default_limit = default_limit };

/// One tick's worth of a rate: what a bucket holds at most.
pub fn burstFor(rate: i64) i64 {
    return @divTrunc(rate * Tenants.tick_ms, 1000);
}

/// Every tenant the process has seen, by id, and the tick that sets
/// their rates. Each is made on first sight with the default limit.
pub const Tenants = struct {
    /// Null until the first `get`, which takes the runtime's: a global
    /// has no allocator to name at comptime. A test gives its own.
    alloc: ?std.mem.Allocator = null,
    map: std.AutoHashMapUnmanaged(u64, *Tenant) = .empty,
    /// Readers share `map`: a lookup, `forEach`, and the tick, which
    /// writes only the tenants' atomics and its own fields. A writer
    /// holds it alone: the insert of a new tenant, and a new limit, a
    /// plain field the tick reads.
    lock: RWMutex = .{},
    default_limit: Limit,
    /// The active tenants, as a stack: the ones the last tick kept,
    /// pushed back as a chain, and the ones that charged or ran a
    /// statement since, pushed by `Tenant.list` from any fiber. Taken
    /// whole by the tick, which settles them and pushes back the ones
    /// still in the window.
    active: std.atomic.Value(?*Tenant) = .init(null),
    /// The shared tenant's totals at the last tick, by `Kind`: what it
    /// spent since is off the box this tick.
    shared_at_tick: [kinds]i64 = @splat(0),
    last_tick_ms: i64 = 0,
    /// `slack_lent_pct` of what the box had over the last tick and no
    /// tenant, the shared one included, spent; by `Kind`, set by the
    /// tick, drawn by `Tenant.pay`. Empty until the second tick: the
    /// first has no window to measure.
    slack: [kinds]Bucket = @splat(.{}),

    const Limit = Tenant.Limit;
    const RWMutex = @import("sync.zig").RWMutex(.untracked);

    /// How often `tick` runs, the governor's cadence.
    pub const tick_ms: i64 = 100;

    /// Of what nobody spent last tick, the share lent out. The rest
    /// stays idle so a statement arriving mid-tick finds a worker: a
    /// box lent to the hilt queues the quiet tenants behind the heavy
    /// ones.
    pub const slack_lent_pct: i64 = 80;

    pub fn init(alloc: std.mem.Allocator, limit: Limit) Tenants {
        limit.assertPositive();
        return .{ .alloc = alloc, .default_limit = limit };
    }

    pub fn deinit(self: *Tenants) void {
        const alloc = self.alloc orelse return;
        var it = self.map.valueIterator();
        while (it.next()) |t| alloc.destroy(t.*);
        self.map.deinit(alloc);
    }

    /// The tenant for `id`, made with the default limit on first sight.
    pub fn get(self: *Tenants, id: u64, now_ms: i64) !*Tenant {
        self.lock.lockShared(@src());
        const known = self.map.get(id);
        self.lock.unlockShared();
        if (known) |t| return t;

        // First sight, or a race with another first sight: getOrPut
        // under the write lock settles it.
        self.lock.lock(@src());
        defer self.lock.unlock();
        if (self.alloc == null) self.alloc = _rt.runtime().allocator;
        const alloc = self.alloc.?;
        const gop = try self.map.getOrPut(alloc, id);
        if (gop.found_existing) return gop.value_ptr.*;

        // The key went in with no value: a failed create takes it out
        // again, or the next lookup returns that value as a tenant.
        errdefer self.map.removeByPtr(gop.key_ptr);
        const t = try alloc.create(Tenant);
        t.* = Tenant.init(id, self.default_limit, now_ms);
        t.tenants = self;
        gop.value_ptr.* = t;
        // In the first tick's split, as a touched one is.
        t.list();
        return t;
    }

    /// A new size for a tenant; its rates follow at the next tick.
    pub fn setLimit(self: *Tenants, id: u64, limit: Limit, now_ms: i64) !void {
        limit.assertPositive();
        const t = try self.get(id, now_ms);
        self.lock.lock(@src());
        defer self.lock.unlock();
        t.limit = limit;
    }

    pub fn count(self: *Tenants) usize {
        self.lock.lockShared(@src());
        defer self.lock.unlockShared();
        return self.map.count();
    }

    /// `f(arg, tenant)` for every tenant, under the shared lock: the
    /// admin's lines and metrics. Nothing in `f` may take a tenant.
    pub fn forEach(self: *Tenants, arg: anytype, comptime f: anytype) !void {
        self.lock.lockShared(@src());
        defer self.lock.unlockShared();
        var it = self.map.valueIterator();
        while (it.next()) |t| try f(arg, t.*);
    }

    /// Splits `capacity`, less what the shared tenant spent since the last
    /// tick, among the active tenants by their limits, and sets each
    /// one's rates and memory soft limit. An idle tenant keeps its last
    /// rates: it is not in the sum, and it has nothing to spend them
    /// on. Then sets the slack to what the whole box had over the tick
    /// and nobody spent. Sees the `active` stack only: the ones it kept
    /// last tick and the ones that spent or ran a statement since. The
    /// rest spent nothing, by construction; a walk of every tenant ran
    /// a second at 441,000 of them, under the lock an onboarding needs.
    pub fn tick(self: *Tenants, now_ms: i64) void {
        self.lock.lockShared(@src());
        defer self.lock.unlockShared();

        const first = self.last_tick_ms == 0;
        const elapsed = @max(now_ms - self.last_tick_ms, 1);
        self.last_tick_ms = now_ms;
        // The box's cores in ticks once, so the shares round once.
        const box_ticks = capacity.cpuTicks(_rt.ticksPerSecond());
        const caps: [kinds]i64 = .{ box_ticks, capacity.io_pages_per_s };
        // Spend since the last tick, by `Kind`. The shared tenant's
        // comes off the box before the tenants split it.
        var used: [kinds]i64 = @splat(0);
        settle(&shared, &self.shared_at_tick, &used);
        const left_cpu = leftOf(caps[0], used[0], elapsed);
        const left_io = leftOf(caps[1], used[1], elapsed);

        // The active tenants, taken whole. One in the window is kept,
        // chained for the push back below; one out of it is let go,
        // and its next charge or touch lists it again, with the spend
        // since this read counted then, `at_tick` having stayed.
        var sum: Limit = .{
            .cpu_milli = 0,
            .io_pages_per_s = 0,
            .mem_bytes = 0,
        };
        var head: ?*Tenant = null;
        var tail: ?*Tenant = null;
        var next = self.active.swap(null, .acq_rel);
        while (next) |t| {
            next = t.next;
            settle(t, &t.at_tick, &used);
            if (!t.isActive(now_ms)) {
                t.listed.store(false, .release);
                continue;
            }
            if (head == null) tail = t;
            t.next = head;
            head = t;
            sum.add(t.limit);
        }

        for (&self.slack, used, caps) |*pool, spent, cap| {
            // The first tick's window is the whole clock: no slack from it.
            if (first) continue;

            const had = @divTrunc(@as(i128, cap) * elapsed, 1000);
            const lent = @divTrunc(@max(had - spent, 0) * slack_lent_pct, 100);
            pool.tokens.store(@intCast(lent), .monotonic);
        }

        var it = head;
        while (it) |tenant| : (it = tenant.next) {
            const lim = tenant.limit;
            const cpu = share(left_cpu, lim.cpu_milli, sum.cpu_milli);
            const io = share(left_io, lim.io_pages_per_s, sum.io_pages_per_s);
            tenant.cpu.setRate(cpu, burstFor(cpu));
            tenant.io.setRate(io, burstFor(io));
            tenant.mem_soft_limit.store(
                share(capacity.mem_bytes, lim.mem_bytes, sum.mem_bytes),
                .monotonic,
            );
        }
        if (tail) |last| self.push(head.?, last);
    }

    /// The chain `head` to `tail` onto the `active` stack, under whatever
    /// was pushed meanwhile: one tenant from `Tenant.list`, on any
    /// fiber, or the kept tenants from the tick. Lock-free.
    fn push(self: *Tenants, head: *Tenant, tail: *Tenant) void {
        var prev = self.active.load(.acquire);
        while (true) {
            // tail points to what was there on active.
            // head becomes the new active.
            // head (new active) -> ... -> tail -> prev active -> ...
            tail.next = prev;
            prev = self.active.cmpxchgWeak(
                prev,
                head,
                .acq_rel,
                .acquire,
            ) orelse return;
        }
    }
};

/// `t`'s spend since `at` was last taken added to `used`, by `Kind`,
/// and `at` moved to now. A tenant's `at` is its own `at_tick`; the
/// shared tenant's is the set's, so a test's set has its own window.
fn settle(t: *Tenant, at: *[kinds]i64, used: *[kinds]i64) void {
    for (std.enums.values(Kind)) |kind| {
        const k = @backingInt(kind);
        const total = t.total(kind).load(.monotonic);
        used[k] += total - at[k];
        at[k] = total;
    }
}

/// `cap` less `used` over `elapsed_ms` as a rate: what the tenants
/// split, zero when the shared tenant took it all.
fn leftOf(cap: i64, used: i64, elapsed_ms: i64) i64 {
    const rate = @divTrunc(@as(i128, used) * 1000, elapsed_ms);
    return cap - @as(i64, @intCast(@min(rate, cap)));
}

/// `cap × limit / sum`, exact in i128. Called for an active tenant,
/// whose positive limit is in the sum, so the sum is never zero.
fn share(cap: i64, limit: i64, sum: i64) i64 {
    std.debug.assert(sum >= limit and limit > 0 and cap >= 0);
    return @intCast(@divTrunc(@as(i128, cap) * limit, sum));
}
