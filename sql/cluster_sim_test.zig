// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! SQL under the simulation, on one node or on a cluster: several
//! nodes in one process, each the engine and the SQL server
//! `egres/main.zig` starts, on its own machine of the simulated
//! network (`fiber.simnet.Host`) with its own WAL directory, and all
//! on one object store. The first node starts alone; the others join
//! it through their seeds as the binary would (`Engine.join`) and are
//! then made voters. A node that runs alone has the store on its own
//! machine: a power cut takes it with the log, and no other node has
//! what this one lost.
//!
//! The clients speak pgwire to whichever node takes them. Each writer
//! owns its rows, and a write is acknowledged only by a leader, so a
//! writer's session starts with a write of its own row of `beat`: once
//! a node has acknowledged that, it has applied every entry committed
//! before it, and what the writer reads there is exact. The statement
//! a lost connection or a moved leader left in flight is read back
//! behind that write: all of it applied or none, and an acknowledged
//! write is never gone. The tellers move money between accounts any of
//! them may touch, on the leader. The observers read from any node, a
//! follower or a deposed leader included, which may be behind: a
//! writer's rows there must be its rows after some number of its
//! steps, never half a transaction, and never older than the same
//! connection read before, and the accounts must add up.
//!
//! A node that is alone is held to more. It has nobody to lose its
//! lead to, so while it runs on it never ends a session, refuses one
//! or answers that it does not lead, and it leads one term for as
//! long as its boot runs. A writer's session there starts with the
//! read, with no write before it: a node that listens has applied
//! all its log held.
//!
//! Each round disturbs the cluster while the clients run: a node cut
//! from the others, one direction or both, or a node that loses power
//! and comes back with what was durable. Then the links heal, the
//! nodes that were down start again, and the round ends with a check:
//! every node has applied the same log, shows the same rows, and those
//! are the rows that were acknowledged. Raft is watched throughout: no
//! term has two leaders, and no index two terms.
//!
//! A shape may ask for more kinds of round: a bad network, disks with
//! errors, allocations that fail, clocks that step. With
//! `faltering_disks` a node's WAL and the store are each a `Resource`
//! that comes and goes under it. Each draws its kinds of error, their
//! rates and its outages from the seed, so the seeds between them run
//! the kinds alone and together, on one and on both at once. The log
//! must not give up, and a statement is answered with an error only
//! by a kind the server cannot retry.
//!
//! A shape may also branch its database and drop it while the clients
//! run (`Brancher`). A branch is a `Site` with clients of its own, and
//! must start as its source was at one moment.
//!
//! A shape may keep the store in S3 (`Shape.store`): a simulated one
//! on a machine of its own (`vfs.sims3`), which each node reaches with
//! the server's S3 client over the simulated network. Its rounds are
//! requests that fail, answers that never come or come late, and with
//! `bad_clocks` a clock of its own that steps: S3 takes no request
//! dated more than 15 minutes from it.
//!
//! At the end every node is stopped cleanly and started again, and
//! then the leader's WAL stops taking writes: that node must stop
//! by itself once the log gives up, and with the disk working again
//! every node must have every acknowledged row.
//!
//! One sim seed is one workload and one schedule. A process runs one
//! of these tests: `zig build test -- --sim-seed N --filter
//! "sim: cluster keeps"`. The tests of one node are "sim: sql ...".

const std = @import("std");
const testing = std.testing;
const engine = @import("engine");
const fiber = @import("zfiber");
const flags = @import("flags");
const pgwire = @import("pgwire");
const raft = @import("raft");
const sql = @import("sql");
const utils = @import("utils");
const zdb = @import("zdb");

const String = utils.String;
const Host = fiber.simnet.Host;
const Faults = fiber.simdisk.Faults;
const vfs = zdb.vfs;
const sims3 = vfs.sims3;
const log = std.log.scoped(.cluster_sim);

/// The most rows a shape gives a writer.
const max_rows = 48;
const num_tellers = 3;
const num_observers = 3;
/// Account `a` is a row of table `a % bank_tables`.
const bank_tables = 2;
/// What account 0 opens with when the others open with nothing.
const account0_opening = 300;
const max_transfer = 10;
/// What a transfer that backs out writes first. No account ever holds
/// a balance this far under zero.
const poison = 1000;
/// Writer `w` has the ids and the seqs in [w * span, (w + 1) * span).
const span = 1_000_000;
/// A site's writers take their seqs from its own slice of that range,
/// so a version written in one database never reads as another's.
const seqs_per_site = span / 8;
/// The databases a run branches, in the order it makes them.
const branch_names = [_]String{ "b1", "b2", "b3" };
/// What a node answers for a database that is not there.
const gone_code = "3D000";

/// What one run does. The values here are the test every run of the
/// suite includes: seconds per seed.
/// Where the nodes keep their tables.
const StoreKind = enum {
    /// A directory: one every node opens, or the one node's own.
    dir,
    /// A bucket of the simulated S3.
    s3,
};

const Shape = struct {
    nodes: u32 = 3,
    /// With `s3` a round may also be the store's: requests that fail,
    /// an outage, answers that are late.
    store: StoreKind = .dir,
    /// How many of them the run adds itself, after the rest have
    /// agreed.
    late: u32 = 0,
    /// Disturbances, each followed by a heal, a restart and a check.
    rounds: u32 = 5,
    /// What a round may do to the cluster.
    partitions: bool = true,
    crashes: bool = true,
    /// Links that are cut between two nodes or two groups, that go
    /// down and up, that reset their connections, or that are slow.
    bad_network: bool = false,
    /// A WAL's disk, or the store every node shares, with errors, out
    /// altogether, or with a filesystem that shuts.
    bad_disks: bool = false,
    /// A node's WAL and the store on disks that come and go under it.
    /// Two times in five they then work again. Else the node loses
    /// power, whatever `crashes` says.
    faltering_disks: bool = false,
    /// A node whose allocations fail.
    bad_memory: bool = false,
    /// Wall clocks that step, a node's forward or back or every
    /// node's its own way, and step again when they are set right.
    /// S3's steps too.
    bad_clocks: bool = false,
    /// The clients run this long before the disturbance, under it,
    /// and after it is over, and up to as long again each.
    quiet_ms: u64 = 400,
    disturbed_ms: u64 = 2500,
    healed_ms: u64 = 1500,
    /// A raft tick: a heartbeat is 2, an election timeout 10 to 20.
    tick_ms: u32 = 100,
    /// Writers in each database, and the rows each writes over.
    writers: u32 = 3,
    rows: u32 = 16,
    /// One transfer in four locks the rows it reads, not one in two.
    few_locks: bool = false,
    /// Six rounds in eight end in a power cut: anywhere in the round,
    /// or with `faltering_disks` after the disks came and went. One
    /// more cuts the power and starts the node again under load, and
    /// one has no cut. `crashes` is not asked.
    mostly_cuts: bool = false,
    /// The most bytes a row's body is the hex of.
    body_max: usize = 300,
    /// The same for an account's memo.
    memo_max: usize = 120,
    /// Accounts across the bank tables.
    accounts: u32 = 8,
    /// What each account opens with. Null puts all of
    /// `account0_opening` in account 0.
    opening: ?i64 = null,
    /// The database the clients work in.
    db: String = sql.default_database,
    /// In each of these rounds a branch is made of the newest database
    /// while its clients run. It has clients of its own from then on.
    branch_after: []const u32 = &.{},
    /// In this round the first database is dropped while its clients
    /// run. They end there. Only once a branch was made.
    drop_first_after: ?u32 = null,
    /// Every database left at the end must have compacted.
    compacts: bool = false,
    /// Each bank table of a database left at the end has split.
    splits: bool = false,

    /// The clients of one database.
    fn clients(self: Shape) usize {
        return self.writers + num_tellers + num_observers;
    }

    /// What the accounts hold between them, for the whole run.
    fn bankTotal(self: Shape) i64 {
        const each = self.opening orelse return account0_opening;
        return each * self.accounts;
    }
};

/// Sizes that make a few virtual seconds of writes reach every loop:
/// memtables freeze, flush and compact, the WAL rotates and a
/// snapshot trims it.
const zdb_cfg: zdb.config.Config = .{
    .table_bytes = 64 << 10,
    .block_bytes = 4 << 10,
    .flush_min_memtables = 2,
    .flush_max_age_seconds = 1,
    .lmax_target_bytes = 1 << 20,
};
const snapshot_cfg: engine.SnapshotCfg = .{
    .min_bytes = 256 << 10,
    .min_age_seconds = 2,
    .poll_interval_seconds = 1,
    .orphan_min_age_seconds = 10,
    .orphan_scan_interval_seconds = 5,
};
/// A log file is a 16 MiB header and then entries: 2 MiB of them here.
const wal_opts: raft.diskwal.OpenOptions = .{
    .log_file_size = raft.diskwal.log_file_offset + (2 << 20),
    .max_spare_log_files = 2,
    .write_retry_ms = 2000,
};

/// A disk without power: every op fails, on a file or by path.
const dead_disk: Faults = .{
    .read = 1000,
    .write = 1000,
    .sync = 1000,
    .set_size = 1000,
    .path_ops = 1000,
};

/// A disk with errors: each kind off one time in two, and else at
/// 0.2%, 1% or 5% of its ops. Its filesystem never shuts: that is a
/// disturbance of its own.
fn drawFaults() Faults {
    const rates = [_]u16{ 2, 10, 50 };
    const rand = fiber.random();
    var faults: Faults = .{};
    inline for (@typeInfo(Faults).@"struct".field_names) |name| {
        if (rand.boolean()) @field(faults, name) =
            rates[rand.uintLessThan(usize, rates.len)];
    }
    faults.shutdown = 0;
    return faults;
}

/// S3 with errors: each kind off one time in two, and else at 1%, 5%
/// or 30% of its requests, so that some fail all three tries of one.
fn drawS3Faults() sims3.Faults {
    const rates = [_]u16{ 10, 50, 300 };
    const rand = fiber.random();
    var faults: sims3.Faults = .{};
    inline for (@typeInfo(sims3.Faults).@"struct".field_names) |name| {
        if (rand.boolean()) @field(faults, name) =
            rates[rand.uintLessThan(usize, rates.len)];
    }
    faults.slow = 0;
    return faults;
}

/// The simulated S3: its machine, and what the nodes sign with.
const s3_addr = "10.0.1.1:9000";
const s3_bucket = "depot";
const s3_keys: vfs.s3.Keys = .{ .access = "AKIASIM", .secret = "sim" };
/// How late a slow answer is.
const s3_slow_ms = 400;
/// How long a node waits on a connection to S3 that moves nothing.
const s3_limit_ms: u64 = vfs.s3.idle_limit_ms;
/// The longest S3 is out: the limit and half again, so a request's
/// first try runs into it. No longer, and once a run: with the store
/// out nothing is flushed or compacted, and the reads of a simulated
/// second then take seconds of the machine's.
const s3_outage_max_ms: u64 = s3_limit_ms + s3_limit_ms / 2;
/// A node this far from the store's clock is refused, or soon will
/// be: a minute under S3's bound, for the seconds a request is under
/// way and the rounding of its date.
const s3_skew_ms: u64 = (sims3.max_skew_s - 60) * 1000;
/// A clock this far off may stay so after its round: two of them are
/// then well within S3's bound of each other.
const s3_skew_kept_ms: u64 = s3_skew_ms / 3;

/// A directory on a disk that comes and goes: it works, has the errors
/// it drew, or fails every op, each for a time it draws.
const Resource = struct {
    disk: *fiber.simdisk.SimDisk,
    name: String,
    path: String,
    rates: Faults,
    /// `outage` is one of its states.
    outages: bool,
    state: State = .works,
    /// When `state` next changes, in ms since the first.
    change_at: u64 = 0,

    const State = enum { works, errors, outage };
    /// How long it stays in `works` or in `errors`.
    const period_min_ms = 300;
    const period_max_ms = 1500;
    /// An outage lasts a period over this: much shorter than the log's
    /// retry bound, and the period after it takes several retries, so
    /// the log must not give up.
    const outage_fraction = 4;

    /// Goes to `state` at `change_at` and draws how long it stays.
    fn enter(self: *Resource, state: State) !void {
        try self.disk.setFaults(self.path, switch (state) {
            .works => .{},
            .errors => self.rates,
            .outage => dead_disk,
        });
        self.state = state;
        log.debug("{s}: {t} from {d} ms", .{
            self.name, state, self.change_at,
        });
        const period = fiber.random().intRangeAtMost(
            u64,
            period_min_ms,
            period_max_ms,
        );
        self.change_at += switch (state) {
            .works, .errors => period,
            .outage => period / outage_fraction,
        };
    }

    /// The next state, one of the other two.
    fn change(self: *Resource) !void {
        const first = fiber.random().boolean();
        const out = self.outages and first;
        try self.enter(switch (self.state) {
            .works => if (out) .outage else .errors,
            .errors => if (out) .outage else .works,
            .outage => if (first) .works else .errors,
        });
    }

    /// Whether its faults may have a statement answered with an error.
    /// The server retries a failed write. A failed read, sync, resize
    /// or path op may fail the statement that needed it, as the sync
    /// of the WAL's directory at a rotation does, and so may an outage.
    fn refuses(self: Resource) bool {
        const rates = self.rates;
        return self.outages or rates.read != 0 or rates.sync != 0 or
            rates.sync_drop != 0 or rates.set_size != 0 or
            rates.path_ops != 0 or rates.shutdown != 0;
    }
};

/// How far a wall clock steps: under a raft tick, about an election
/// timeout, past every age the sizes above set, or by hours.
fn drawStep() i64 {
    const sizes = [_]i64{ 50, 1500, 30_000, 7_200_000 };
    const rand = fiber.random();
    const size = sizes[rand.uintLessThan(usize, sizes.len)];
    return size + rand.intRangeLessThan(i64, 0, size);
}

const raft_port = 7000;
const sql_port = 5432;
/// How long the nodes get to agree once nothing disturbs them. A run
/// past it is a node that cannot catch up, not a slow one.
const converge_ms = 60_000;
/// How often a waiting test looks again.
const poll_ms = 20;
/// Longer than a node takes to end a session whose client is gone,
/// its statement held up by a store that is out: a wait past it
/// fails the run.
const session_end_ms = 120_000;

/// One boot of a node: the store and the flags `egres/main.zig` hands
/// to `Engine.open`, then its calls in its order, without the admin
/// listener.
const Instance = struct {
    alloc: std.mem.Allocator,
    store: vfs.Store,
    /// Null when this boot drew none.
    block_cache: ?zdb.cache.ShardedCache(u128),
    zdb_live: *flags.Live(zdb.config.Config),
    snapshot_live: *flags.Live(engine.SnapshotCfg),
    runtime_live: *flags.Live(fiber.Runtime.Cfg),
    eng: *engine.Engine,
    sqlsrv: *sql.Server,

    /// Open on the member's WAL, fresh or left by an earlier boot. With
    /// `seeds` the node asks them to be let in before it starts. Does
    /// not wait for the listener: a node that cannot reach the others
    /// has none yet.
    fn open(
        alloc: std.mem.Allocator,
        member: *const Member,
        store_kind: StoreKind,
        store_dir: String,
        seeds: []const String,
        tick_ms: u32,
    ) !*Instance {
        // Every fiber the node spawns is on its machine from here.
        const was = fiber.setHost(member.host);
        defer _ = fiber.setHost(was);

        const self = try alloc.create(Instance);
        errdefer alloc.destroy(self);
        self.alloc = alloc;

        // One object store, and each node's own handle on it.
        self.store = switch (store_kind) {
            .dir => try vfs.Store.initFile(alloc, store_dir, vfs.g()),
            .s3 => try vfs.Store.initS3(alloc, .{
                .endpoint = "http://" ++ s3_addr,
                .bucket = s3_bucket,
                .prefix = "sim",
                .keys = s3_keys,
            }),
        };
        errdefer self.store.deinit();
        self.zdb_live = try flags.Live(zdb.config.Config).create(
            alloc,
            zdb_cfg,
        );
        errdefer self.zdb_live.destroy();
        self.snapshot_live = try flags.Live(engine.SnapshotCfg).create(
            alloc,
            snapshot_cfg,
        );
        errdefer self.snapshot_live.destroy();
        self.runtime_live = try flags.Live(fiber.Runtime.Cfg).create(
            alloc,
            .{},
        );
        errdefer self.runtime_live.destroy();

        // A restart has an empty cache. Each boot draws one that
        // evicts within the run, one that holds every block or none,
        // and direct or buffered reads.
        const cache_sizes = [_]usize{ 0, 256 << 10, 16 << 20 };
        const cache_bytes =
            cache_sizes[fiber.random().uintLessThan(usize, cache_sizes.len)];
        const mode: vfs.Mode =
            if (fiber.random().boolean()) .direct else .default;
        log.info("node {d}: block cache {d} KiB, {t} reads", .{
            member.id, cache_bytes >> 10, mode,
        });
        self.block_cache = null;
        if (cache_bytes > 0) self.block_cache =
            try zdb.cache.ShardedCache(u128).init(alloc, cache_bytes, 4);
        errdefer if (self.block_cache) |*cache| cache.deinit();
        self.store.setReadMode(mode);
        self.store.setBlockCache(
            if (self.block_cache) |*cache| cache else null,
        );

        self.eng = try engine.Engine.open(alloc, .{
            .wal_dir = member.wal_dir,
            .wal = wal_opts,
            .raft = .{
                .id = member.id,
                .listen_addr = member.raft_addr,
                .learner = seeds.len > 0,
                .tick_interval_ms = tick_ms,
            },
            .store = &self.store,
            .database = sql.default_database,
            .zdb_cfg = self.zdb_live,
            .snapshot_cfg = self.snapshot_live,
            .runtime_cfg = self.runtime_live,
        });
        errdefer self.eng.deinit();
        self.sqlsrv = try sql.Server.create(self.eng, member.sql_addr, 128);
        errdefer self.sqlsrv.deinit();

        if (seeds.len > 0) try self.eng.join(seeds);
        try self.eng.start();
        errdefer self.eng.stop();
        // A node waiting for the leader's snapshot answers nobody, as
        // the binary has it.
        if (!self.eng.awaitsSnapshot()) try self.sqlsrv.start();
        return self;
    }

    /// Stops the node, with its sessions open: each is ended by the
    /// server, as a client of a node that restarts sees it.
    fn close(self: *Instance, member: *const Member) void {
        const was = fiber.setHost(member.host);
        defer _ = fiber.setHost(was);
        self.eng.stop();
        self.sqlsrv.deinit();
        self.eng.deinit();
        if (self.block_cache) |*cache| cache.deinit();
        self.store.deinit();
        self.runtime_live.destroy();
        self.snapshot_live.destroy();
        self.zdb_live.destroy();
        self.alloc.destroy(self);
    }
};

/// One node of the cluster: its machine, and its boot while it is up.
const Member = struct {
    id: u64,
    host: Host,
    raft_addr: []u8,
    sql_addr: []u8,
    wal_dir: []u8,
    /// What every boot of the node allocates from. On the heap: an
    /// engine holds it, and `putLast` moves the Member.
    mem: *fiber.FaultyAllocator,
    boot: ?*Instance = null,
    /// How many times it was started: a session names the boot it is
    /// on.
    boots: u32 = 0,
    /// Cut from the other nodes by `Cluster.isolate`.
    isolated: bool = false,
    /// Without power, by `Cluster.crash`, until `Cluster.restart`.
    down: bool = false,
    /// Its WAL's disk, the store or its allocator has errors this
    /// round: a statement it refuses is theirs, and it may stop by
    /// itself. Until the round's clients are done, which is after
    /// they work again.
    faulty: bool = false,
    /// Its disks come and go this round, never out for as long as its
    /// log retries: it stops by itself only when its filesystem shut,
    /// and refuses a statement only when `faulty` says so too.
    faltering: bool = false,
    /// Its WAL's disk has errors at this moment, until `mendDisks`.
    wal_faults: bool = false,
    /// Stopped by itself, to be started again by `Cluster.supervise`.
    exited: bool = false,
    /// Why its last start failed, on a disk with errors.
    start_error: ?anyerror = null,
    /// The boot that last took a session: its listener was open.
    served: u32 = 0,
    /// The boot a client last found it leading in as it sent a
    /// statement. A node that is alone keeps the lead it takes: from
    /// then on in that boot it has no cause to answer that it does
    /// not lead.
    led: u32 = 0,

    fn node(self: *const Member) ?*raft.Node {
        const inst = self.boot orelse return null;
        return inst.eng.node;
    }

    /// Whether its boot `boots` is stopping, or over.
    fn stopping(self: *const Member, boots: u32) bool {
        if (self.boots != boots) return true;
        const running = self.node() orelse return true;
        return running.isShuttingDown() or running.shutdown.hasFailed();
    }
};

/// What a node's raft state was at one look, for the checks between
/// looks.
const Seen = struct {
    boots: u32 = 0,
    commit: u64 = 0,
    /// The term it was last seen to lead in this boot.
    led: ?u64 = null,
};

const Cluster = struct {
    alloc: std.mem.Allocator,
    disk: *fiber.simdisk.SimDisk,
    net: *fiber.simnet.SimNet,
    clock: *fiber.simclock.SimClock,
    store_dir: String,
    /// The store when it is S3; `store_dir` is then an empty
    /// directory nothing opens.
    s3: ?*sims3.SimS3 = null,
    /// An S3 outage of this run has outlasted the client's limit.
    outlasted: bool = false,
    /// The store is on the one node's own machine, and loses power
    /// with it. Several nodes share one that never does, and S3 is
    /// no node's own.
    own_store: bool = false,
    /// Where each node's WAL directory is made.
    dir: String,
    members: std.ArrayList(Member) = .empty,
    /// The node `remove` took out of the cluster, until it has
    /// stopped by itself (`retire`): no client goes to it and nothing
    /// is checked on it.
    removed: ?Member = null,
    /// The leader each term had, as far as `watch` saw one.
    leaders: std.AutoHashMapUnmanaged(u64, u64) = .empty,
    seen: std.ArrayList(Seen) = .empty,
    /// What `watch` found wrong first, or a session's close.
    failed: ?anyerror = null,
    elections: u64 = 0,
    /// Manifest changes the boots so far skipped at apply.
    stale_changes: u64 = 0,
    /// The store has errors at this moment, until it is mended.
    store_faults: bool = false,
    /// Held across a node's stop and its start: the test's fiber
    /// crashes and restarts nodes while `supervise` starts the ones
    /// that stopped themselves. A fault ends under it as well, so
    /// that no start begins under one and fails after it.
    lifecycle: fiber.Mutex(.tracked) = .{},
    /// The run's, for its tick and the sizes the clients write.
    shape: Shape,
    /// While the run has clients: a boot that ends is counted for
    /// what it compacted in each of their databases.
    clients: ?*Clients = null,
    /// The ids given out so far (`add`).
    made: u64 = 0,
    /// The first seed of every node started while it is set: an
    /// address that takes a connection and answers nothing.
    silent_seed: ?String = null,
    /// Nodes that stopped to load a snapshot the leader sent, and were
    /// started again.
    reloads: u64 = 0,
    /// Nodes that stopped on a disk with errors or an apply out of
    /// memory, and were started again.
    gave_up: u64 = 0,

    fn deinit(self: *Cluster) void {
        if (self.removed) |*member| self.members.appendAssumeCapacity(
            member.*,
        );
        // A node that stops waits for its requests to the store,
        // which a run that failed may have left out.
        if (self.s3 != null) self.mendStore() catch {};
        for (self.members.items) |*member| {
            if (member.boot) |inst| inst.close(member);
            self.alloc.destroy(member.mem);
            self.alloc.free(member.raft_addr);
            self.alloc.free(member.sql_addr);
            self.alloc.free(member.wal_dir);
        }
        self.members.deinit(self.alloc);
        self.leaders.deinit(self.alloc);
        self.seen.deinit(self.alloc);
        self.lifecycle.deinit();
        self.net.healAll();
        self.net.undelayAll();
    }

    /// Node `id` gets machine 10.0.0.`id`, not started yet. An id is
    /// a node's for good: one that was removed is not given again.
    fn add(self: *Cluster, dir: String) !*Member {
        const alloc = self.alloc;
        self.made += 1;
        const id = self.made;
        const raft_addr = try std.fmt.allocPrint(
            alloc,
            "10.0.0.{d}:{d}",
            .{ id, raft_port },
        );
        errdefer alloc.free(raft_addr);
        const sql_addr = try std.fmt.allocPrint(
            alloc,
            "10.0.0.{d}:{d}",
            .{ id, sql_port },
        );
        errdefer alloc.free(sql_addr);
        const wal_dir = try std.fmt.allocPrint(alloc, "{s}/wal{d}", .{
            dir, id,
        });
        errdefer alloc.free(wal_dir);
        // Seeded when its allocations are made to fail (`breakMem`).
        const mem = try alloc.create(fiber.FaultyAllocator);
        errdefer alloc.destroy(mem);
        mem.* = .init(alloc, 0);

        const addr = try fiber.net.IpAddress.parseIpAndPort(raft_addr);
        try self.members.append(alloc, .{
            .id = id,
            .host = fiber.simnet.hostOf(addr.inner),
            .raft_addr = raft_addr,
            .sql_addr = sql_addr,
            .wal_dir = wal_dir,
            .mem = mem,
        });
        try self.seen.append(alloc, .{});
        return &self.members.items[self.members.items.len - 1];
    }

    /// Starts `member`. The first node of the cluster has no seeds and
    /// elects itself; every other one names the rest as its seeds,
    /// which lets it in on its first boot and is not asked again once
    /// its log has a leader's entry.
    fn start(self: *Cluster, member: *Member) !void {
        self.lifecycle.lock(@src());
        defer self.lifecycle.unlock();
        try self.open(member);
    }

    /// `lifecycle` held.
    fn open(self: *Cluster, member: *Member) !void {
        std.debug.assert(member.boot == null);
        var seeds: std.ArrayList(String) = .empty;
        defer seeds.deinit(self.alloc);
        if (member.id != 1) {
            if (self.silent_seed) |addr| try seeds.append(self.alloc, addr);
            for (self.members.items) |other| {
                if (other.id != member.id)
                    try seeds.append(self.alloc, other.raft_addr);
            }
        }
        member.boots += 1;
        member.boot = try Instance.open(
            member.mem.allocator(),
            member,
            self.shape.store,
            self.store_dir,
            seeds.items,
            self.shape.tick_ms,
        );
        log.info("node {d}: started, boot {d}{s}", .{
            member.id,
            member.boots,
            if (member.boot.?.eng.awaitsSnapshot())
                ", waiting for a snapshot"
            else
                "",
        });
    }

    /// Stops `member` as it is, without a power cut.
    fn halt(self: *Cluster, member: *Member) void {
        self.lifecycle.lock(@src());
        defer self.lifecycle.unlock();
        self.close(member);
    }

    /// `lifecycle` held.
    fn close(self: *Cluster, member: *Member) void {
        const inst = member.boot orelse return;
        self.stale_changes += inst.eng.staleChanges();
        if (self.clients) |clients| clients.countCompactions(inst);
        member.boot = null;
        inst.close(member);
    }

    /// The machine loses power: its WAL, and the store when that is
    /// its own, shows what was durable at this instant, and the others
    /// hear nothing more from it. The node runs on for a while on its
    /// dead disk, long enough one time in two for its log to give up,
    /// and is then stopped with statements still waiting: an apply
    /// that reads the store fails for as long as the disk is dead, and
    /// only the stop answers a COMMIT queued behind it.
    fn crash(self: *Cluster, member: *Member) !void {
        const rand = fiber.random();
        {
            self.lifecycle.lock(@src());
            defer self.lifecycle.unlock();
            const mode: fiber.simdisk.Crash =
                if (rand.boolean()) .lose_all else .lose_some;
            log.info("node {d}: power cut, {t}", .{ member.id, mode });
            // `supervise` looks only now and then, and never at a
            // node that is down: one that gave up just before the cut
            // is judged here.
            if (member.node()) |node| {
                const gave_up = node.shutdown.hasFailed() and
                    !node.adopted_snapshot;
                if (gave_up and !self.mayGiveUp(member))
                    return error.NodeGaveUp;
            }
            try self.isolate(member);
            // Down from here, so `supervise` leaves it alone, and what
            // it refuses on the dead disk is the cut's.
            member.down = true;
            member.faulty = true;
            self.disk.crash(member.wal_dir, mode);
            try self.disk.setFaults(member.wal_dir, dead_disk);
            if (self.own_store) {
                self.disk.crash(self.store_dir, mode);
                try self.disk.setFaults(self.store_dir, dead_disk);
            }
        }
        fiber.sleepMs(rand.uintLessThan(u64, 2 * wal_opts.write_retry_ms));

        self.lifecycle.lock(@src());
        defer self.lifecycle.unlock();
        self.close(member);
    }

    /// The machine has power again and the node starts on its disk.
    fn restart(self: *Cluster, member: *Member) !void {
        self.lifecycle.lock(@src());
        defer self.lifecycle.unlock();
        try self.disk.setFaults(member.wal_dir, .{});
        member.wal_faults = false;
        if (self.own_store) {
            try self.disk.setFaults(self.store_dir, .{});
            self.store_faults = false;
        }
        self.rejoin(member);
        try self.open(member);
        member.down = false;
        member.faulty = false;
        member.exited = false;
    }

    /// Every node is stopped as an operator stops it, and started
    /// again on the disks as they were left. Back once each listens:
    /// the one that comes to lead may not yet when it is elected, and
    /// one whose snapshot names files the others have since removed
    /// stops once more, to load the leader's.
    fn restartAll(self: *Cluster) !void {
        {
            self.lifecycle.lock(@src());
            defer self.lifecycle.unlock();
            log.info("every node stops and starts again", .{});
            for (self.members.items) |*member| self.close(member);
            for (self.members.items) |*member| {
                try self.open(member);
                member.exited = false;
            }
        }
        for (self.members.items) |*member| {
            var waited_ms: u64 = 0;
            while (true) : (waited_ms += poll_ms) {
                var at = Session.open(
                    self,
                    member,
                    sql.default_database,
                ) catch |err| {
                    const starting = err == error.ConnectionRefused or
                        err == error.NodeDown;
                    if (!starting) return err;
                    if (waited_ms >= converge_ms)
                        return error.NodeNeverListened;

                    fiber.sleepMs(poll_ms);
                    continue;
                };
                at.close();
                break;
            }
        }
    }

    /// What runs a node in production: one that stopped itself is
    /// started again. A node stops itself to load a snapshot the
    /// leader sent it (`raft.Node.handleInstallSnapshot`), which the
    /// binary answers by opening it again in the same process
    /// (egres/main.zig), or when a disk with errors made it give up
    /// on its log or an apply ran out of memory, where the process
    /// exits and is started again; any other reason fails the run.
    /// Until `stop`.
    fn supervise(self: *Cluster, stop: *const bool) void {
        while (!stop.*) : (fiber.sleepMs(poll_ms)) {
            for (self.members.items) |*member| {
                self.revive(member) catch |err| {
                    log.err("node {d}: {t}", .{ member.id, err });
                    if (self.failed == null) self.failed = err;
                    return;
                };
            }
        }
    }

    fn revive(self: *Cluster, member: *Member) !void {
        if (member.down) return;
        if (member.boot) |inst| {
            if (!inst.eng.node.shutdown.hasFailed()) return;
        } else if (!member.exited) return;

        self.lifecycle.lock(@src());
        defer self.lifecycle.unlock();
        // A power cut stops a node on its dead disk, which it gives
        // up on first: that one stays down.
        if (member.down) return;
        if (member.node()) |node| {
            if (!node.shutdown.hasFailed()) return;
            if (node.adopted_snapshot) {
                self.reloads += 1;
            } else {
                if (!self.mayGiveUp(member)) return error.NodeGaveUp;

                self.gave_up += 1;
                log.info("node {d}: gave up", .{member.id});
            }
            self.close(member);
            member.exited = true;
        }
        if (!member.exited) return;

        // On a disk or a store with errors the start may fail too,
        // and is tried again; once they work it has to succeed.
        self.open(member) catch |err| {
            if (!self.faultsOn(member)) return err;
            const failed: anyerror = err;
            if (member.start_error == null or member.start_error.? != failed)
                log.info("node {d}: no start: {t}", .{ member.id, failed });
            member.start_error = failed;
            return;
        };
        member.exited = false;
        member.start_error = null;
    }

    /// Whether `member`, which stopped by itself and not to load a
    /// snapshot, had cause. Only a disk that fails it for long enough
    /// makes a node give up on its log, and only an allocation that
    /// fails under an apply makes it give up there. Disks that come
    /// and go are never out for that long: there its filesystem has
    /// to have shut.
    fn mayGiveUp(self: *const Cluster, member: *const Member) bool {
        if (!member.faulty) return false;
        if (!member.faltering) return true;
        return self.disk.shutAt(member.wal_dir) != null;
    }

    /// Whether `member`'s disk, the store or its allocator has errors
    /// at this moment, or S3 takes no request from it.
    fn faultsOn(self: *const Cluster, member: *const Member) bool {
        return member.wal_faults or self.store_faults or
            member.mem.one_in != 0 or self.refused(member);
    }

    /// One node, with nobody to lose its lead to or to fall behind.
    fn alone(self: *const Cluster) bool {
        return self.shape.nodes == 1;
    }

    /// Whether `member` may end a session of its boot `boots` or
    /// refuse one, and whether it may answer that it does not lead
    /// once it has led in that boot. Among several nodes any may, at
    /// any time: it is cut off, deposed or behind. A node that is
    /// alone may only while it is without power, stopping, a later
    /// boot by now, or on a filesystem that shut.
    fn mayEndSession(
        self: *const Cluster,
        member: *const Member,
        boots: u32,
    ) bool {
        if (!self.alone()) return true;
        if (member.down or member.stopping(boots)) return true;
        return self.disk.shutAt(member.wal_dir) != null;
    }

    /// Whether `err` is a session that ended under the client rather
    /// than a wrong answer: the node stopped, was never reached, or is
    /// not the leader. What was in flight is then in doubt. A node
    /// that is alone has every database a client asks for, so only
    /// among several is a session's start refused: by a node behind.
    fn sessionOver(self: *const Cluster, err: anyerror) bool {
        return switch (err) {
            error.LeaderMoved,
            error.DiskFault,
            error.NodeDown,
            error.EOF,
            error.BrokenPipe,
            error.ConnectionRefused,
            error.ConnectionResetByPeer,
            error.TimedOut,
            => true,
            error.StartupRefused => !self.alone(),
            else => false,
        };
    }

    /// What `err`, which ended a session on boot `boots` of `member`
    /// or kept one from starting, is to the run: itself, for the
    /// client to go on from, or `SessionDropped`.
    fn sessionEnded(
        self: *const Cluster,
        member: *const Member,
        boots: u32,
        err: anyerror,
    ) anyerror {
        if (!self.sessionOver(err)) return err;
        if (self.mayEndSession(member, boots)) return err;

        log.err("node {d}: {t} on a node that runs", .{ member.id, err });
        return error.SessionDropped;
    }

    /// Cuts `member` from every other node, both directions. Clients
    /// still reach it: they are on no machine of the cluster.
    fn isolate(self: *Cluster, member: *Member) !void {
        for (self.members.items) |other| {
            if (other.id == member.id) continue;
            try self.net.cut(member.host, other.host);
            try self.net.cut(other.host, member.host);
        }
        member.isolated = true;
    }

    /// Nothing sent by `member` arrives at the others (`out`), or
    /// nothing of theirs at it.
    fn cutOneWay(self: *Cluster, member: *Member, out: bool) !void {
        for (self.members.items) |other| {
            if (other.id == member.id) continue;
            if (out)
                try self.net.cut(member.host, other.host)
            else
                try self.net.cut(other.host, member.host);
        }
        member.isolated = true;
    }

    fn rejoin(self: *Cluster, member: *Member) void {
        for (self.members.items) |other| {
            if (other.id == member.id) continue;
            self.net.heal(member.host, other.host);
            self.net.heal(other.host, member.host);
        }
        member.isolated = false;
    }

    /// Cuts the link between `member` and one other node, both
    /// directions: each still reaches the rest.
    fn bridge(self: *Cluster, member: *Member) !void {
        const others = self.members.items.len - 1;
        var nth = fiber.random().uintLessThan(usize, others);
        for (self.members.items) |other| {
            if (other.id == member.id) continue;
            if (nth > 0) {
                nth -= 1;
                continue;
            }
            log.info("nodes {d} and {d} cut from each other", .{
                member.id, other.id,
            });
            try self.net.cut(member.host, other.host);
            return self.net.cut(other.host, member.host);
        }
    }

    /// Cuts the cluster in two, `member` and some of the others on
    /// one side: with a majority, or without one.
    fn split(self: *Cluster, member: *Member) !void {
        const rand = fiber.random();
        var side: std.ArrayList(bool) = .empty;
        defer side.deinit(self.alloc);
        for (self.members.items) |other| try side.append(
            self.alloc,
            other.id == member.id or rand.boolean(),
        );
        log.info("the cluster is split, node {d}'s side: {any}", .{
            member.id, side.items,
        });
        for (self.members.items, side.items) |a, a_side| {
            for (self.members.items, side.items) |b, b_side| {
                if (a_side != b_side) try self.net.cut(a.host, b.host);
            }
        }
    }

    /// `member`'s links to the others go down and come up again, for
    /// `ms` in all, each state for less than an election takes.
    fn flap(self: *Cluster, member: *Member, ms: u64) !void {
        const rand = fiber.random();
        var left = ms;
        var cut = false;
        while (left > 0) {
            cut = !cut;
            if (cut) try self.isolate(member) else self.rejoin(member);
            const nap = @min(left, 50 + rand.uintLessThan(u64, 750));
            fiber.sleepMs(nap);
            left -= nap;
        }
    }

    /// Every connection between `member` and the others is reset, and
    /// one time in two its clients' as well, again and again for `ms`.
    fn resetLinks(self: *Cluster, member: *Member, ms: u64) void {
        const rand = fiber.random();
        var left = ms;
        while (left > 0) {
            const nap = @min(left, 100 + rand.uintLessThan(u64, 900));
            fiber.sleepMs(nap);
            left -= nap;
            for (self.members.items) |other| {
                if (other.id != member.id)
                    self.net.reset(member.host, other.host);
            }
            // The clients are on no machine: host 0.
            if (rand.boolean()) self.net.reset(0, member.host);
        }
    }

    /// What goes between `member` and the others, or between any two
    /// nodes, takes longer: from a busy link to one slower than an
    /// election.
    fn slow(self: *Cluster, member: *Member) !void {
        const rand = fiber.random();
        const delays = [_]u64{ 20, 100, 300, 1000 };
        const ms = delays[rand.uintLessThan(usize, delays.len)];
        const every = rand.boolean();
        log.info("{s} {d} ms slower", .{
            if (every) "every link" else "the node's links", ms,
        });
        for (self.members.items) |a| {
            for (self.members.items) |b| {
                if (a.id == b.id) continue;
                if (!every and a.id != member.id and b.id != member.id)
                    continue;
                try self.net.delay(a.host, b.host, ms);
            }
        }
    }

    /// Every link works, at its own speed.
    fn mendNet(self: *Cluster) void {
        self.net.healAll();
        self.net.undelayAll();
        for (self.members.items) |*member| member.isolated = false;
    }

    /// `member`'s allocations fail, from one in a hundred thousand to
    /// one in a hundred: the node is short of memory, not out of it.
    fn breakMem(self: *Cluster, member: *Member) void {
        _ = self;
        const rand = fiber.random();
        const rates = [_]u32{ 100, 1_000, 10_000, 100_000 };
        const one_in = rates[rand.uintLessThan(usize, rates.len)];
        log.info("node {d}: one allocation in {d} fails", .{
            member.id, one_in,
        });
        member.faulty = true;
        member.mem.prng = .init(rand.int(u64));
        member.mem.one_in = one_in;
    }

    /// Every allocation is granted again.
    fn mendMem(self: *Cluster) void {
        self.lifecycle.lock(@src());
        defer self.lifecycle.unlock();
        for (self.members.items) |*member| {
            if (member.mem.one_in == 0) continue;

            log.info("node {d}: {d} of {d} allocations failed", .{
                member.id, member.mem.refused, member.mem.asked,
            });
            member.mem.one_in = 0;
        }
    }

    /// `member`'s wall clock steps by `by_ms`, back when negative, as
    /// an operator's `date` or a clock sync that steps does. Its
    /// timers run on the monotonic clock, which goes on.
    fn stepClock(self: *Cluster, member: *Member, by_ms: i64) !void {
        log.info("node {d}: its clock steps {d} ms, to {d} ms off", .{
            member.id, by_ms, self.clock.offsetMs(member.host) + by_ms,
        });
        try self.clock.step(member.host, by_ms);
        self.markRefused();
    }

    /// Every node's wall clock steps, each by its own draw and its own
    /// way: no two agree on the time from here on.
    fn spreadClocks(self: *Cluster) !void {
        for (self.members.items) |*member| {
            const by_ms = drawStep();
            const back = fiber.random().boolean();
            try self.stepClock(member, if (back) -by_ms else by_ms);
        }
    }

    /// S3's wall clock steps by `by_ms`, back when negative: every
    /// object is stamped by it from here, and a node's request is
    /// dated against it.
    fn stepStoreClock(self: *Cluster, by_ms: i64) !void {
        const host = self.s3.?.host;
        log.info("the store's clock steps {d} ms, to {d} ms off", .{
            by_ms, self.clock.offsetMs(host) + by_ms,
        });
        try self.clock.step(host, by_ms);
        self.markRefused();
    }

    /// Whether S3 takes no request from `member`, with the clocks as
    /// they are.
    fn refused(self: *const Cluster, member: *const Member) bool {
        const store = self.s3 orelse return false;
        const apart_ms = self.clock.offsetMs(member.host) -
            self.clock.offsetMs(store.host);
        return @abs(apart_ms) > s3_skew_ms;
    }

    /// With the clocks as they are: a node S3 takes no request from
    /// fails a statement that reads the store, and may not start.
    fn markRefused(self: *Cluster) void {
        for (self.members.items) |*member| {
            if (self.refused(member)) member.faulty = true;
        }
    }

    /// Every wall clock more than `kept_ms` off is set right: it steps
    /// once more, the other way. S3 then takes every node's requests
    /// again, which is a fault's end.
    fn mendClocks(self: *Cluster, kept_ms: u64) !void {
        self.lifecycle.lock(@src());
        defer self.lifecycle.unlock();
        for (self.members.items) |*member| {
            const off_ms = self.clock.offsetMs(member.host);
            if (@abs(off_ms) > kept_ms) try self.stepClock(member, -off_ms);
        }
        const store = self.s3 orelse return;
        const off_ms = self.clock.offsetMs(store.host);
        if (@abs(off_ms) > kept_ms) try self.stepStoreClock(-off_ms);
    }

    /// `member`'s WAL is on a disk with `rates`.
    fn breakWal(self: *Cluster, member: *Member, rates: Faults) !void {
        log.info("node {d}: its disk has {any}", .{ member.id, rates });
        member.faulty = true;
        member.wal_faults = true;
        try self.disk.setFaults(member.wal_dir, rates);
    }

    /// The store every node shares has `rates`.
    fn breakStore(self: *Cluster, rates: Faults) !void {
        log.info("the store has {any}", .{rates});
        for (self.members.items) |*member| member.faulty = true;
        self.store_faults = true;
        try self.disk.setFaults(self.store_dir, rates);
    }

    /// The store has errors: its disk at the rates it draws, or S3
    /// failing requests at its own.
    fn storeErrors(self: *Cluster) !void {
        const store = self.s3 orelse return self.breakStore(drawFaults());
        const faults = drawS3Faults();
        log.info("the store has {any}", .{faults});
        for (self.members.items) |*member| member.faulty = true;
        self.store_faults = true;
        store.setFaults(faults);
    }

    /// The store is out: its disk fails every op. S3 takes a request
    /// and never answers it, or one time in two no node reaches it.
    fn storeOutage(self: *Cluster) !void {
        const store = self.s3 orelse return self.breakStore(dead_disk);
        const cut = fiber.random().boolean();
        log.info("the store {s}", .{
            if (cut) "is cut off" else "answers nothing",
        });
        for (self.members.items) |*member| member.faulty = true;
        self.store_faults = true;
        if (!cut) return store.setOutage(true);

        for (self.members.items) |member| {
            try self.net.cut(member.host, store.host);
            try self.net.cut(store.host, member.host);
        }
    }

    /// S3 answers late: every request, or one in ten.
    fn storeSlow(self: *Cluster) void {
        const rate: u16 = if (fiber.random().boolean()) 1000 else 100;
        log.info("the store answers {d} ms late, {d} times in 1000", .{
            s3_slow_ms, rate,
        });
        self.s3.?.setFaults(.{ .slow = rate });
    }

    /// `member`'s WAL and the store are on disks that come and go for
    /// `ms`, each by its own draws, and are left as they are then: for
    /// `mendDisks`, or for a power cut.
    fn falter(self: *Cluster, member: *Member, ms: u64) !void {
        const rand = fiber.random();
        var wal_rates = drawFaults();
        // Here its filesystem may shut as well, in the middle of the
        // rest. The store's never does: a flush that fails is tried
        // again for ever (#45), so the node would not stop.
        const shut_rates = [_]u16{ 0, 0, 0, 2, 10, 50 };
        wal_rates.shutdown =
            shut_rates[rand.uintLessThan(usize, shut_rates.len)];
        var wal: Resource = .{
            .disk = self.disk,
            .name = "wal",
            .path = member.wal_dir,
            .rates = wal_rates,
            .outages = rand.boolean(),
        };
        var store: Resource = .{
            .disk = self.disk,
            .name = "store",
            .path = self.store_dir,
            .rates = drawFaults(),
            .outages = rand.boolean(),
        };
        log.info("node {d}: its disk comes and goes with {any}, outages" ++
            " {}; the store with {any}, outages {}", .{
            member.id,   wal.rates,     wal.outages,
            store.rates, store.outages,
        });
        // S3 is on no disk: there the directory is one nothing
        // opens, and only the WAL's changes are felt.
        const on_disk = self.s3 == null;
        for (self.members.items) |*other| {
            other.faltering = true;
            other.faulty = (on_disk and store.refuses()) or
                (other == member and wal.refuses());
        }
        member.wal_faults = true;
        self.store_faults = on_disk;
        try wal.enter(if (rand.boolean()) .works else .errors);
        try store.enter(if (rand.boolean()) .works else .errors);

        var elapsed_ms: u64 = 0;
        while (true) {
            const next = if (wal.change_at <= store.change_at)
                &wal
            else
                &store;
            if (next.change_at >= ms) break;

            fiber.sleepMs(next.change_at - elapsed_ms);
            elapsed_ms = next.change_at;
            try next.change();
        }
        fiber.sleepMs(ms - elapsed_ms);
    }

    /// The store the nodes share works again: its directory's disk,
    /// or S3, which answers every request. A link to S3 that was cut
    /// is `mendNet`'s.
    fn mendStore(self: *Cluster) !void {
        std.debug.assert(!self.own_store);
        // Before the lock: a node that is being stopped waits for the
        // store's answers, with the lock held. A start that ran into
        // the faults is over once the lock is had.
        if (self.s3) |store| {
            store.setFaults(.{});
            store.setOutage(false);
        } else try self.disk.setFaults(self.store_dir, .{});
        self.lifecycle.lock(@src());
        defer self.lifecycle.unlock();
        self.store_faults = false;
    }

    /// Every disk works again, but one without power: that is
    /// `restart`'s to clear. A filesystem that shut is mounted again,
    /// which is a reboot of its machine: the node is stopped if it
    /// has not stopped by itself, and `supervise` starts it.
    fn mendDisks(self: *Cluster) !void {
        if (!self.own_store) try self.mendStore();
        self.lifecycle.lock(@src());
        defer self.lifecycle.unlock();
        for (self.members.items) |*member| {
            if (member.down) continue;

            if (self.disk.shutAt(member.wal_dir) != null) {
                log.info("node {d}: its filesystem shut", .{member.id});
                self.close(member);
                self.disk.crash(member.wal_dir, .lose_some);
                if (self.own_store)
                    self.disk.crash(self.store_dir, .lose_some);
                member.exited = true;
            }
            try self.disk.setFaults(member.wal_dir, .{});
            member.wal_faults = false;
            if (!self.own_store) continue;

            try self.disk.setFaults(self.store_dir, .{});
            self.store_faults = false;
        }
    }

    /// The round's clients are done: from here a statement a node
    /// refuses fails the run again.
    fn settle(self: *Cluster) void {
        for (self.members.items) |*member| {
            member.faulty = false;
            member.faltering = false;
        }
    }

    /// The node that leads the highest term, if one is up.
    fn leader(self: *Cluster) ?*Member {
        var found: ?*Member = null;
        var term: u64 = 0;
        for (self.members.items) |*member| {
            const node = member.node() orelse continue;
            if (!node.isLeader() or node.standing.term < term) continue;
            found = member;
            term = node.standing.term;
        }
        return found;
    }

    fn waitForLeader(self: *Cluster) !*Member {
        var waited_ms: u64 = 0;
        while (waited_ms < converge_ms) : (waited_ms += poll_ms) {
            if (self.leader()) |member| return member;
            fiber.sleepMs(poll_ms);
        }
        self.dump();
        return error.NoLeader;
    }

    /// Makes `member`, a learner the leader has brought up to its log,
    /// a voter, as the operator's `conf to-voter` does.
    fn promote(self: *Cluster, member: *Member) !void {
        var waited_ms: u64 = 0;
        while (waited_ms < converge_ms) : (waited_ms += poll_ms) {
            fiber.sleepMs(poll_ms);
            const lead = self.leader() orelse continue;
            const lead_node = lead.node().?;
            // Down between the two boots of a node that loads the
            // leader's snapshot.
            const node = member.node() orelse continue;
            if (node.standing.state != .learner) return;
            if (node.log.lastIndex() < lead_node.commit_index.load())
                continue;

            var waiter: raft.ProposalWaiter = .{};
            lead_node.proposeConfChange(.{
                .change_type = .to_voter,
                .node_id = member.id,
                .addr = "",
            }, &waiter) catch continue;
            const status = waiter.wait();
            log.info("node {d}: to voter, {t}", .{ member.id, status });
        }
        self.dump();
        return error.NeverAVoter;
    }

    /// `member` is the last one from here on, the one `remove`
    /// takes. Between rounds: a client holds the members it goes to.
    fn putLast(self: *Cluster, member: *Member) void {
        self.lifecycle.lock(@src());
        defer self.lifecycle.unlock();
        const items = self.members.items;
        const last = items.len - 1;
        for (items, self.seen.items) |*other, *seen| {
            if (other.id != member.id) continue;

            std.mem.swap(Member, other, &items[last]);
            std.mem.swap(Seen, seen, &self.seen.items[last]);
            return;
        }
    }

    /// The last node leaves the cluster, as the operator's `conf
    /// remove` has it, whether it leads or follows. Between rounds: a
    /// client holds the members it goes to.
    fn remove(self: *Cluster) !void {
        const member = &self.members.items[self.members.items.len - 1];
        var waited_ms: u64 = 0;
        while (waited_ms < converge_ms) : (waited_ms += poll_ms) {
            fiber.sleepMs(poll_ms);
            const lead = self.leader() orelse continue;
            var waiter: raft.ProposalWaiter = .{};
            lead.node().?.proposeConfChange(.{
                .change_type = .remove_node,
                .node_id = member.id,
                .addr = "",
            }, &waiter) catch continue;
            const status = waiter.wait();
            log.info("node {d}: removed by node {d}, {t}", .{
                member.id, lead.id, status,
            });
            // Unknown: an earlier try went in under a leader that
            // then gave up.
            if (status != .committed and status != .unknown_node) continue;

            self.lifecycle.lock(@src());
            defer self.lifecycle.unlock();
            self.removed = self.members.pop().?;
            _ = self.seen.pop();
            return;
        }
        self.dump();
        return error.NeverRemoved;
    }

    /// The removed node stops by itself, as a process that exits:
    /// its log has the removal as committed, or a member that it
    /// dialed refused it.
    fn stopped(self: *Cluster) !void {
        const member = &self.removed.?;
        var waited_ms: u64 = 0;
        while (true) : (waited_ms += poll_ms) {
            const node = member.node().?;
            if (node.isShuttingDown()) {
                if (!node.adopted_snapshot) break;

                // It stopped to load a snapshot the leader sent it
                // before the removal: opened again, as whoever runs
                // a node does, it dials the others and is refused.
                self.lifecycle.lock(@src());
                defer self.lifecycle.unlock();
                self.close(member);
                try self.open(member);
                self.reloads += 1;
            }
            if (waited_ms >= converge_ms) {
                self.dump();
                return error.RemovedNodeStays;
            }
            fiber.sleepMs(poll_ms);
        }
        try testing.expect(!member.node().?.shutdown.hasFailed());
        log.info("node {d}: left after {d} ms", .{ member.id, waited_ms });

        self.lifecycle.lock(@src());
        defer self.lifecycle.unlock();
        self.close(member);
    }

    /// The removed node, once it has stopped, is gone for good.
    fn retire(self: *Cluster) !void {
        try self.stopped();
        const member = &self.removed.?;
        self.alloc.destroy(member.mem);
        self.alloc.free(member.raft_addr);
        self.alloc.free(member.sql_addr);
        self.alloc.free(member.wal_dir);
        self.removed = null;
    }

    /// The removed node's id is asked for again, as the operator's
    /// `conf add` has it: no leader takes it.
    fn refusesBack(self: *Cluster) !void {
        const member = self.removed.?;
        var waited_ms: u64 = 0;
        while (waited_ms < converge_ms) : (waited_ms += poll_ms) {
            fiber.sleepMs(poll_ms);
            const lead = self.leader() orelse continue;
            var waiter: raft.ProposalWaiter = .{};
            lead.node().?.proposeConfChange(.{
                .change_type = .add_voter,
                .node_id = member.id,
                .addr = member.raft_addr,
            }, &waiter) catch continue;
            const status = waiter.wait();
            log.info("node {d}: asked for again of node {d}, {t}", .{
                member.id, lead.id, status,
            });
            if (status == .removed_node) return;
            if (status == .committed or status == .existing_node)
                return error.RemovedIdTaken;
            // A leader that has yet to commit in its term, or that
            // gave up: asked again.
        }
        self.dump();
        return error.NoLeader;
    }

    /// The removed node starts again on the log it stopped with, as
    /// an operator who missed that it was removed starts it.
    fn startRemoved(self: *Cluster) !void {
        self.lifecycle.lock(@src());
        defer self.lifecycle.unlock();
        return self.open(&self.removed.?);
    }

    /// Whether every node is up and has applied the leader's whole
    /// log, at this instant.
    fn agreed(self: *Cluster) bool {
        const lead = self.leader() orelse return false;
        const lead_node = lead.node().?;
        const last = lead_node.log.lastIndex();
        if (lead_node.commit_index.load() != last) return false;
        for (self.members.items) |*member| {
            const node = member.node() orelse return false;
            if (node.isShuttingDown()) return false;
            const state = node.standing.state;
            if (state == .learner or state == .candidate) return false;
            if (node.log.lastIndex() != last) return false;
            if (node.apply_index.load(.acquire) != last) return false;
        }
        return true;
    }

    /// Waits until the nodes agree. Nothing disturbs them and no
    /// client writes: a node that still differs after `converge_ms`
    /// never will agree.
    fn converge(self: *Cluster) !void {
        var waited_ms: u64 = 0;
        while (waited_ms < converge_ms) : (waited_ms += poll_ms) {
            // A node `supervise` could not start again never agrees.
            if (self.failed) |err| return err;
            if (self.agreed()) {
                log.info("agreed after {d} ms", .{waited_ms});
                return self.expectOneLog();
            }
            fiber.sleepMs(poll_ms);
        }
        self.dump();
        return error.ClusterDidNotConverge;
    }

    /// Log matching, on what every node still holds: one term at each
    /// index.
    fn expectOneLog(self: *Cluster) !void {
        const first = &self.members.items[0];
        const want = first.node().?;
        var lo: u64 = 1;
        // An entry the leader has just taken is not on the others yet.
        var last = want.log.lastIndex();
        for (self.members.items) |*member| {
            const node_log = member.node().?.log;
            lo = @max(lo, node_log.firstIndex());
            last = @min(last, node_log.lastIndex());
        }
        for (self.members.items[1..]) |*member| {
            const node = member.node().?;
            var index = lo;
            while (index <= last) : (index += 1) {
                const a = try want.log.term(index);
                const b = try node.log.term(index);
                if (std.meta.eql(a, b)) continue;
                log.err("index {d}: term {?d} on node {d}, {?d} on node" ++
                    " {d}", .{ index, a, first.id, b, member.id });
                return error.LogsDiffer;
            }
        }
    }

    /// One look at every node's raft state. Election safety: a term
    /// has one leader. A node's commit index never goes back within a
    /// boot. A node that is alone has nobody to lose its lead to: it
    /// leads the term it was elected in for as long as it runs on.
    fn look(self: *Cluster) !void {
        for (self.members.items, self.seen.items) |*member, *seen| {
            const node = member.node() orelse continue;
            const commit = node.commit_index.load();
            if (seen.boots == member.boots and commit < seen.commit) {
                log.err("node {d}: commit index went from {d} to {d}", .{
                    member.id, seen.commit, commit,
                });
                return error.CommitWentBack;
            }
            const led = if (seen.boots == member.boots) seen.led else null;
            const term = node.standing.term;
            const leads = node.isLeader();
            seen.* = .{
                .boots = member.boots,
                .commit = commit,
                .led = if (leads) term else led,
            };
            const was = led orelse term;
            const moved = led != null and (!leads or term != was);
            if (moved and !self.mayEndSession(member, member.boots)) {
                log.err("node {d}: led term {d}, now {t} in term {d}", .{
                    member.id, was, node.standing.state, term,
                });
                return error.LoneLeaderMoved;
            }

            if (!leads) continue;
            const entry = try self.leaders.getOrPut(
                self.alloc,
                node.standing.term,
            );
            if (!entry.found_existing) {
                entry.value_ptr.* = member.id;
                self.elections += 1;
                continue;
            }
            if (entry.value_ptr.* == member.id) continue;
            log.err("term {d}: nodes {d} and {d} both led it", .{
                node.standing.term, entry.value_ptr.*, member.id,
            });
            return error.TwoLeadersInOneTerm;
        }
    }

    /// The watcher's fiber: `look` until `stop`.
    fn watch(self: *Cluster, stop: *const bool) void {
        while (!stop.*) {
            self.look() catch |err| {
                if (self.failed == null) self.failed = err;
                return;
            };
            fiber.sleepMs(poll_ms);
        }
    }

    /// For a cluster that never agreed: every parked fiber, the one
    /// that holds a node back among them, then each node's raft state.
    fn dump(self: *Cluster) void {
        var fibers: std.Io.Writer.Allocating = .init(self.alloc);
        defer fibers.deinit();
        if (fiber.dumpFibers(fiber.runtime(), &fibers.writer)) |_| {
            std.debug.print("{s}\n", .{fibers.writer.buffered()});
        } else |_| {}
        for (self.members.items) |*member| {
            const node = member.node() orelse {
                log.err("node {d}: down", .{member.id});
                continue;
            };
            log.err("node {d}: {t} term {d}, log {d}..{d}, commit {d}," ++
                " applied {d}, snapshot {d}, {d} peers, quorum {d}{s}", .{
                member.id,
                node.standing.state,
                node.standing.term,
                node.log.firstIndex(),
                node.log.lastIndex(),
                node.commit_index.load(),
                node.apply_index.load(.acquire),
                node.log.snapshot().index,
                node.peers.count(),
                node.quorumSize(),
                if (member.isolated) ", cut off" else "",
            });
            if (!node.isLeader()) continue;
            for (node.peers.values()) |peer| log.err(
                "  peer {d}: {t}, holds {d}, next {d}",
                .{ peer.id, peer.role, peer.last_index, peer.next_index },
            );
        }
    }
};

/// A client's connection to one node, and what that node was when it
/// opened.
const Session = struct {
    cluster: *Cluster,
    client: pgwire.Client,
    member: *Member,
    db: String,
    boots: u32,
    term: u64,
    /// Whether the node had been found leading in this boot when the
    /// last statement was sent.
    led: bool = false,

    /// Connects to `member`, which may be down or not listening yet,
    /// for a session in `db`, which it may not have.
    fn open(cluster: *Cluster, member: *Member, db: String) !Session {
        const node = member.node() orelse return error.NodeDown;
        const term = node.standing.term;
        const boots = member.boots;
        const addr = try fiber.net.IpAddress.parseIpAndPort(member.sql_addr);
        const client = pgwire.Client.connect(
            cluster.alloc,
            addr,
            db,
        ) catch |err| {
            // A boot refuses until it has applied what its log held.
            const starting = member.served != boots;
            if (err == error.ConnectionRefused and starting) return err;
            // One that is stopping turns a session away at its start,
            // whatever the database: that says nothing of the database.
            if (err == error.StartupRefused and member.stopping(boots))
                return error.NodeDown;

            return cluster.sessionEnded(member, boots, err);
        };
        if (member.boots == boots) member.served = boots;
        return .{
            .cluster = cluster,
            .client = client,
            .member = member,
            .db = db,
            .boots = boots,
            .term = term,
        };
    }

    /// Closes the connection and waits for the node to end its side.
    /// A statement whose client is gone runs on there, and may commit,
    /// until the node finds the socket dead: only then is everything
    /// the session will ever commit in a log.
    fn close(self: *Session) void {
        self.client.close();
        const started = utils.coarseMs();
        while (self.served()) : (fiber.sleepMs(1)) {
            if (utils.coarseMs() - started < session_end_ms) continue;

            log.err("node {d}: session {d} runs on {d} ms after its" ++
                " client closed", .{
                self.member.id, self.client.backend_pid, session_end_ms,
            });
            const cluster = self.cluster;
            if (cluster.failed == null)
                cluster.failed = error.SessionNeverEnded;
            return;
        }
    }

    /// Whether the node still runs its side of the session. A boot
    /// numbers far fewer connections than the half of the number the
    /// client was told can hold.
    fn served(self: *const Session) bool {
        if (self.member.boots != self.boots) return false;
        const inst = self.member.boot orelse return false;
        return inst.sqlsrv.sessionOpen(self.client.backend_pid);
    }

    /// Whether the node is no longer the leader this session opened
    /// on: it may then refuse a statement, or fail one in flight.
    fn moved(self: *const Session) bool {
        const cluster = self.cluster;
        if (!cluster.mayEndSession(self.member, self.boots)) return false;
        const node = self.member.node() orelse return true;
        if (self.member.boots != self.boots) return true;
        if (node.isShuttingDown()) return true;
        return !node.isLeader() or node.standing.term != self.term;
    }

    /// One statement and whatever the node answers. A session that
    /// ends under it is `Cluster.sessionEnded`'s to judge.
    fn send(
        self: *Session,
        arloc: std.mem.Allocator,
        text: String,
    ) !pgwire.client.Reply {
        if (self.leads()) self.member.led = self.boots;
        self.led = self.member.led == self.boots;
        return self.client.query(arloc, text) catch |err|
            return self.cluster.sessionEnded(self.member, self.boots, err);
    }

    /// Whether the node leads, in the boot the session is on.
    fn leads(self: *const Session) bool {
        if (self.member.boots != self.boots) return false;
        const node = self.member.node() orelse return false;
        return node.isLeader();
    }

    /// One statement and its reply. A refusal is the leader having
    /// moved, or it fails the run.
    fn ask(
        self: *Session,
        arloc: std.mem.Allocator,
        text: String,
    ) !pgwire.client.Reply {
        const reply = try self.send(arloc, text);
        const refused = reply.err orelse return reply;
        return self.refusal(refused, text);
    }

    fn refusal(
        self: *const Session,
        refused: pgwire.client.ServerError,
        text: String,
    ) error{ LeaderMoved, DiskFault, DatabaseGone, StatementRefused } {
        if (std.mem.eql(u8, &refused.code, gone_code))
            return error.DatabaseGone;
        // A node answers this for the instant it was asked in, which
        // is over by now. A node that is alone and runs on has cause
        // to only until its boot's election: it listens before that
        // when its log held nothing left to apply.
        const told = std.mem.eql(u8, refused.message, "not the leader");
        const may = self.cluster.mayEndSession(self.member, self.boots);
        if (told and (may or !self.led)) return error.LeaderMoved;
        if (self.moved()) return error.LeaderMoved;
        // A read or a write the disk failed fails its statement, and
        // what the statement had in flight is in doubt.
        if (self.member.faulty) return error.DiskFault;

        log.err("node {d}: {s} {s}: {s}", .{
            self.member.id,
            &refused.code,
            refused.message,
            text[0..@min(text.len, 100)],
        });
        return error.StatementRefused;
    }

    /// A statement that returns no rows, answered with `tag`.
    fn exec(
        self: *Session,
        arloc: std.mem.Allocator,
        text: String,
        tag: String,
    ) !void {
        try expectTag(try self.ask(arloc, text), tag, text);
    }
};

fn expectTag(reply: pgwire.client.Reply, tag: String, text: String) !void {
    if (std.mem.eql(u8, reply.tag, tag)) return;
    log.err("want {s}, answered {s}: {s}", .{
        tag,
        reply.tag,
        text[0..@min(text.len, 100)],
    });
    return error.WrongCommandTag;
}

/// One row's write in a statement; `seq` null is a delete.
const Write = struct { row: u32, seq: ?u64 };

/// What each of a writer's rows holds: its seq, null for no row.
const Rows = [max_rows]?u64;

const Statement = struct { text: String, tag: String };

const Writer = struct {
    id: u32,
    cluster: *Cluster,
    /// The database its rows are in.
    site: *const Site,
    alloc: std.mem.Allocator,
    prng: std.Random.DefaultPrng,
    /// The node its next session tries first.
    at: usize = 0,
    /// Every write of this writer takes the next one, so a row's seq
    /// names the write that made it.
    next_seq: u64 = 1,
    /// What the cluster acknowledged.
    acked: Rows = @splat(null),
    /// The statement or transaction sent and not yet acknowledged.
    /// Left as it is by a session that ended under it.
    pending: std.ArrayList(Write) = .empty,
    /// Every acknowledged write with the number of the step that made
    /// it: the rows after any number of steps, for a node that is
    /// behind.
    journal: std.ArrayList(Entry) = .empty,
    steps: u32 = 0,
    ops: u64 = 0,
    /// Sessions that ended under the writer.
    lost: u64 = 0,
    /// Statements in doubt that turned out applied.
    kept_in_flight: u32 = 0,
    failed: ?anyerror = null,

    /// The rows it started from: none, or what a branch's writer
    /// found. `journal` goes on from them.
    base: Rows = @splat(null),
    /// A branch's writer before its first read. Null once it has
    /// taken the rows it found as its start.
    origin: ?Origin = null,
    /// Its steps when a branch of its database was last sent.
    steps_at_branch: u32 = 0,

    const Entry = struct { write: Write, step: u32 };

    /// The moments of the source's writer a branch may be: after
    /// `lo` to `hi` of its steps, the counts when the branch was sent
    /// and when it was known to be there, or after `hi` and what it
    /// had in flight then.
    const Origin = struct {
        source: *const Writer,
        lo: u32,
        hi: u32,
        in_flight: []Write,

        fn holds(self: Origin, rows: Rows) bool {
            var steps = self.lo;
            while (steps <= self.hi) : (steps += 1) {
                if (std.meta.eql(rows, self.source.rowsAfter(steps)))
                    return true;
            }
            var last = self.source.rowsAfter(self.hi);
            apply(&last, self.in_flight);
            return std.meta.eql(rows, last);
        }
    };

    fn deinit(self: *Writer) void {
        self.pending.deinit(self.alloc);
        self.journal.deinit(self.alloc);
        if (self.origin) |origin| self.alloc.free(origin.in_flight);
    }

    /// The rows after the first `steps` steps.
    fn rowsAfter(self: *const Writer, steps: u32) Rows {
        var rows = self.base;
        self.advance(&rows, 0, steps);
        return rows;
    }

    /// A branch's writer takes `found` as its start. They must be the
    /// source's rows at one moment, or the branch is not a snapshot.
    fn adopt(self: *Writer, found: Rows) !void {
        const origin = self.origin.?;
        if (!origin.holds(found)) {
            const sent = origin.source.rowsAfter(origin.lo);
            const answered = origin.source.rowsAfter(origin.hi);
            for (found, sent, answered, 0..) |got, a, b, row| {
                if (std.meta.eql(got, a) and std.meta.eql(got, b)) continue;
                log.err("writer {d} of {s} row {d}: found {?d}, the" ++
                    " source had {?d} when the branch was sent and" ++
                    " {?d} when it was there", .{
                    self.id, self.site.db, row, got, a, b,
                });
            }
            return error.BranchNotOneMoment;
        }
        self.alloc.free(origin.in_flight);
        self.origin = null;
        self.base = found;
        self.acked = found;
    }

    /// The writer's fiber: sessions of statements until `stop`.
    fn run(self: *Writer, stop: *const bool) void {
        self.sessions(stop) catch |err| {
            self.failed = err;
        };
    }

    /// One session until it ends under the writer, then the next on
    /// the node after: what it had in flight stays pending for it.
    fn sessions(self: *Writer, stop: *const bool) !void {
        const members = self.cluster.members.items;
        // The node it was on a round ago may have been removed.
        self.at %= members.len;
        while (!stop.* and self.site.state != .dropped) {
            self.session(&members[self.at], stop) catch |err| {
                if (self.site.left(err)) return;
                if (!self.cluster.sessionOver(err)) return err;
                self.lost += 1;
                self.at = (self.at + 1) % members.len;
                // Not a spin through nodes that all refuse.
                fiber.sleepMs(poll_ms);
            };
        }
    }

    fn session(self: *Writer, member: *Member, stop: *const bool) !void {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        var at = try Session.open(self.cluster, member, self.site.db);
        defer at.close();
        try self.settle(&at, arena.allocator());
        while (!stop.*) {
            _ = arena.reset(.retain_capacity);
            try self.step(&at, arena.allocator());
            self.ops += 1;
        }
    }

    /// The write a session starts with. Every earlier session of this
    /// writer has ended on its node (`Session.close`), so what it
    /// sent is in a log or nowhere. A node that acknowledges this
    /// write leads a term no earlier than that of any of those, and
    /// has applied its log up to it: every earlier write of this
    /// writer that will ever be committed is applied here.
    fn beat(self: *Writer, at: *Session, arloc: std.mem.Allocator) !void {
        try at.exec(arloc, try std.fmt.allocPrint(
            arloc,
            "UPDATE beat SET n = n + 1 WHERE id = {d}",
            .{self.id},
        ), "UPDATE 1");
    }

    /// What became of the writes a session left in flight, read
    /// behind `beat`: all of them are there or none is, and every row
    /// else is as acknowledged.
    fn settle(self: *Writer, at: *Session, arloc: std.mem.Allocator) !void {
        // A node that is alone answers from all it has acknowledged,
        // from its first session on: it listens only once it has
        // applied what its log held, which a write first would hide.
        if (!self.cluster.alone()) try self.beat(at, arloc);
        const found = try self.readAll(at, arloc);
        if (self.origin != null) return self.adopt(found);

        var with_pending = self.acked;
        apply(&with_pending, self.pending.items);

        const kept = !std.meta.eql(found, self.acked);
        if (kept and !std.meta.eql(found, with_pending)) {
            for (found, self.acked, with_pending, 0..) |got, a, b, row| {
                if (std.meta.eql(got, a) and std.meta.eql(got, b)) continue;
                log.err("writer {d} row {d} on node {d}: found {?d}," ++
                    " acked {?d}, with what was in flight {?d}", .{
                    self.id, row, at.member.id, got, a, b,
                });
            }
            return error.LostOrTornWrites;
        }
        if (kept) {
            self.kept_in_flight += 1;
            return self.acknowledged();
        }
        self.pending.clearRetainingCapacity();
    }

    fn step(self: *Writer, at: *Session, arloc: std.mem.Allocator) !void {
        const rand = self.prng.random();
        switch (rand.uintLessThan(u32, 10)) {
            0...3 => try self.writeOne(at, arloc),
            4...6 => try self.writeBlock(at, arloc),
            7...8 => {
                const rows = self.cluster.shape.rows;
                const row = rand.uintLessThan(u32, rows);
                const found = try self.get(at, arloc, row);
                try expectSeq(self.id, row, self.acked[row], found);
            },
            else => {
                const found = try scan(at, arloc, self.id);
                try expectRows(self.id, "scan", self.acked, found);
                const by_index = try scanIndex(at, arloc, self.id);
                try expectRows(self.id, "index", self.acked, by_index);
            },
        }
    }

    /// The next write of `row`: one time in five the delete of a row
    /// that is there, else the next seq.
    fn draw(self: *Writer, row: u32) Write {
        const rand = self.prng.random();
        if (self.acked[row] != null and rand.uintLessThan(u32, 5) == 0)
            return .{ .row = row, .seq = null };
        const seq = idOf(self.id, 0) + self.next_seq;
        self.next_seq += 1;
        return .{ .row = row, .seq = seq };
    }

    /// The statement that makes `write` of a row that holds what was
    /// acknowledged, and the tag the server answers it with.
    fn statement(
        self: *Writer,
        arloc: std.mem.Allocator,
        write: Write,
    ) !Statement {
        const id = idOf(self.id, write.row);
        const seq = write.seq orelse return .{
            .text = try std.fmt.allocPrint(
                arloc,
                "DELETE FROM kv WHERE id = {d}",
                .{id},
            ),
            .tag = "DELETE 1",
        };
        const body = try hexOf(arloc, id, seq, self.cluster.shape.body_max);
        if (self.acked[write.row] == null) return .{
            .text = try std.fmt.allocPrint(
                arloc,
                "INSERT INTO kv (id, seq, body) VALUES ({d}, {d}, '{s}')",
                .{ id, seq, body },
            ),
            .tag = "INSERT 0 1",
        };
        return .{
            .text = try std.fmt.allocPrint(
                arloc,
                "UPDATE kv SET seq = {d}, body = '{s}' WHERE id = {d}",
                .{ seq, body, id },
            ),
            .tag = "UPDATE 1",
        };
    }

    /// One statement outside a block: it commits by itself.
    fn writeOne(self: *Writer, at: *Session, arloc: std.mem.Allocator) !void {
        const rand = self.prng.random();
        const rows = self.cluster.shape.rows;
        const write = self.draw(rand.uintLessThan(u32, rows));
        const st = try self.statement(arloc, write);
        try self.pending.append(self.alloc, write);
        try at.exec(arloc, st.text, st.tag);
        try self.acknowledged();
    }

    /// BEGIN, one to four writes of distinct rows, a read of one of
    /// them, which must see the block's own write, then COMMIT: all of
    /// it applies or none. One block in eight ends in ROLLBACK.
    fn writeBlock(
        self: *Writer,
        at: *Session,
        arloc: std.mem.Allocator,
    ) !void {
        const rand = self.prng.random();
        const count = 1 + rand.uintLessThan(u32, 4);
        const rows = self.cluster.shape.rows;
        const first = rand.uintLessThan(u32, rows);
        const commit = rand.uintLessThan(u32, 8) != 0;
        const writes = try arloc.alloc(Write, count);
        for (writes, 0..) |*write, nth| {
            const row = (first + @as(u32, @intCast(nth))) % rows;
            write.* = self.draw(row);
        }
        // In flight from here, when it is to commit: a session that
        // ends before the COMMIT keeps none of it.
        if (commit) try self.pending.appendSlice(self.alloc, writes);

        try at.exec(arloc, "BEGIN", "BEGIN");
        for (writes) |write| {
            const st = try self.statement(arloc, write);
            try at.exec(arloc, st.text, st.tag);
        }
        const probe = writes[rand.uintLessThan(u32, count)];
        const in_block = try self.get(at, arloc, probe.row);
        try expectSeq(self.id, probe.row, probe.seq, in_block);
        if (!commit) return at.exec(arloc, "ROLLBACK", "ROLLBACK");
        try at.exec(arloc, "COMMIT", "COMMIT");
        try self.acknowledged();
    }

    /// The cluster answered what was in flight: one more step.
    fn acknowledged(self: *Writer) !void {
        for (self.pending.items) |write| try self.journal.append(
            self.alloc,
            .{ .write = write, .step = self.steps },
        );
        self.steps += 1;
        apply(&self.acked, self.pending.items);
        self.pending.clearRetainingCapacity();
    }

    /// The seq `row` holds, read by its primary key.
    fn get(
        self: *Writer,
        at: *Session,
        arloc: std.mem.Allocator,
        row: u32,
    ) !?u64 {
        const id = idOf(self.id, row);
        const reply = try at.ask(arloc, try std.fmt.allocPrint(
            arloc,
            "SELECT seq, body FROM kv WHERE id = {d}",
            .{id},
        ));
        if (reply.rows.len == 0) return null;
        if (reply.rows.len > 1) return error.RowReadTwice;
        const cols = reply.rows[0];
        if (cols.len != 2) return error.WrongColumnCount;
        return try seqOf(at, arloc, id, cols[0], cols[1]);
    }

    /// What the rows hold, read three ways that must agree: the range
    /// of the primary key, each row by its key, the range of the index.
    fn readAll(self: *Writer, at: *Session, arloc: std.mem.Allocator) !Rows {
        const found = try scan(at, arloc, self.id);
        const rows = self.cluster.shape.rows;
        for (found[0..rows], 0..) |by_scan, nth| {
            const row: u32 = @intCast(nth);
            const by_key = try self.get(at, arloc, row);
            try expectSeq(self.id, row, by_scan, by_key);
        }
        const by_index = try scanIndex(at, arloc, self.id);
        try expectRows(self.id, "index", found, by_index);
        return found;
    }

    /// Once nothing disturbs the cluster: what was in flight is
    /// settled on the leader, where no session may end.
    fn recover(self: *Writer) !void {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const lead = try self.cluster.waitForLeader();
        var at = try openOnLeader(self.cluster, lead, self.site.db);
        defer at.close();
        try self.settle(&at, arena.allocator());
    }

    /// One write on `at`, to a node whose log takes no write. A node
    /// that is alone has no other log to commit it in: the write must
    /// come back failed, as an error or a closed session, and is never
    /// there afterwards. Among several the others may commit it, so
    /// it is in flight until it is acknowledged or settled.
    fn writeWithoutLog(self: *Writer, at: *Session) !void {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const arloc = arena.allocator();
        const alone = self.cluster.members.items.len == 1;
        const write = self.draw(0);
        const st = try self.statement(arloc, write);
        if (!alone) try self.pending.append(self.alloc, write);
        const reply = at.client.query(arloc, st.text) catch return;
        if (reply.err != null) return;
        if (alone) return error.AcknowledgedWithoutLog;

        try self.acknowledged();
    }

    /// The rows after `steps` steps, started from those after `from`
    /// steps: `rows` holds them and is moved on.
    fn advance(self: *const Writer, rows: *Rows, from: u32, steps: u32) void {
        for (self.journal.items) |entry| {
            if (entry.step < from) continue;
            if (entry.step >= steps) break;
            apply(rows, &.{entry.write});
        }
    }

    /// Which number of steps `found` is the rows after, `low` or more:
    /// the fewest, so that a later read is never held to more than the
    /// node had. `steps + 1` stands for every step and what is in
    /// flight. Null when the rows were never these.
    fn stepsOf(self: *const Writer, found: Rows, low: u32) ?u32 {
        var rows = self.rowsAfter(low);
        var steps = low;
        while (true) : (steps += 1) {
            if (std.meta.eql(rows, found)) return steps;
            if (steps >= self.steps) break;
            self.advance(&rows, steps, steps + 1);
        }
        apply(&rows, self.pending.items);
        if (std.meta.eql(rows, found)) return self.steps + 1;
        return null;
    }
};

/// Every row of writer `writer`, by a range of the primary key: one
/// statement, so one moment of the node.
fn scan(at: *Session, arloc: std.mem.Allocator, writer: u32) !Rows {
    const lo = idOf(writer, 0);
    const reply = try at.ask(arloc, try std.fmt.allocPrint(
        arloc,
        "SELECT id, seq, body FROM kv WHERE id >= {d} AND id < {d}",
        .{ lo, lo + span },
    ));
    var found: Rows = @splat(null);
    for (reply.rows) |cols| {
        if (cols.len != 3) return error.WrongColumnCount;
        const id = try intOf(cols[0]);
        const row = try rowOf(at.cluster.shape, writer, id);
        if (found[row] != null) return error.RowReadTwice;
        found[row] = try seqOf(at, arloc, id, cols[1], cols[2]);
    }
    return found;
}

/// The same rows by a range of the index on seq: a writer's seqs are
/// the range its ids are.
fn scanIndex(at: *Session, arloc: std.mem.Allocator, writer: u32) !Rows {
    const lo = idOf(writer, 0);
    const reply = try at.ask(arloc, try std.fmt.allocPrint(
        arloc,
        "SELECT id, seq FROM kv WHERE seq >= {d} AND seq < {d}",
        .{ lo, lo + span },
    ));
    var found: Rows = @splat(null);
    for (reply.rows) |cols| {
        if (cols.len != 2) return error.WrongColumnCount;
        const id = try intOf(cols[0]);
        const row = try rowOf(at.cluster.shape, writer, id);
        if (found[row] != null) return error.RowReadTwice;
        found[row] = try intOf(cols[1]);
    }
    return found;
}

/// Which of the writer's rows `id` is.
fn rowOf(shape: Shape, writer: u32, id: u64) !u32 {
    const lo = idOf(writer, 0);
    if (id < lo or id >= lo + shape.rows) return error.UnknownRow;
    return @intCast(id - lo);
}

/// What each account holds, null for no row: `Shape.accounts` of
/// them.
const Balances = []?i64;

/// The SQLSTATEs the server ends a transaction with for meeting
/// another one: a serialization failure, a deadlock, a key the other
/// inserted first, a snapshot grown too old. Nothing of it applied.
const conflict_codes = [_]String{ "40001", "40P01", "23505", "72000" };

fn conflictOf(code: [5]u8) ?usize {
    for (conflict_codes, 0..) |conflict, nth| {
        if (std.mem.eql(u8, &code, conflict)) return nth;
    }
    return null;
}

/// One statement of a transaction that another may end. The block
/// then takes only its ROLLBACK.
fn askInBlock(
    at: *Session,
    arloc: std.mem.Allocator,
    text: String,
    conflicts: *[conflict_codes.len]u64,
) !pgwire.client.Reply {
    const reply = try at.send(arloc, text);
    const refused = reply.err orelse return reply;
    const conflict = conflictOf(refused.code) orelse
        return at.refusal(refused, text);
    // A leader that moved ends a transaction with 40001 as well: the
    // session is over then, not only the block.
    if (at.moved()) return error.LeaderMoved;

    conflicts[conflict] += 1;
    if (reply.status == .failed_tx)
        try at.exec(arloc, "ROLLBACK", "ROLLBACK");
    return error.Conflict;
}

/// Every account in one transaction, each table by its primary key
/// and by its index on the balance: one snapshot of the node, which
/// may be behind. The two must show the same rows, each with a
/// balance over zero and the memo of that balance, and the bank's
/// total in all.
fn audit(
    at: *Session,
    arloc: std.mem.Allocator,
    conflicts: *[conflict_codes.len]u64,
) !Balances {
    const shape = at.cluster.shape;
    const by_key: Balances = try arloc.alloc(?i64, shape.accounts);
    @memset(by_key, null);
    const by_index: Balances = try arloc.alloc(?i64, shape.accounts);
    @memset(by_index, null);
    const begun = try askInBlock(at, arloc, "BEGIN", conflicts);
    try expectTag(begun, "BEGIN", "BEGIN");
    for (0..bank_tables) |tbl| {
        try readTable(at, arloc, by_key, try std.fmt.allocPrint(
            arloc,
            "SELECT id, balance, memo FROM bank{d}",
            .{tbl},
        ), conflicts);
        // Wide enough for a balance `backOut` wrote, if one leaks.
        try readTable(at, arloc, by_index, try std.fmt.allocPrint(
            arloc,
            "SELECT id, balance FROM bank{d}" ++
                " WHERE balance >= {d} AND balance <= {d}",
            .{ tbl, -2 * poison, shape.bankTotal() },
        ), conflicts);
    }
    const ended = try askInBlock(at, arloc, "COMMIT", conflicts);
    try expectTag(ended, "COMMIT", "COMMIT");

    expectBank(by_key, by_index, shape.bankTotal()) catch |err| {
        log.err("node {d}: accounts by key {any}, by index {any}", .{
            at.member.id, by_key, by_index,
        });
        return err;
    };
    return by_key;
}

fn readTable(
    at: *Session,
    arloc: std.mem.Allocator,
    found: Balances,
    text: String,
    conflicts: *[conflict_codes.len]u64,
) !void {
    const reply = try askInBlock(at, arloc, text, conflicts);
    for (reply.rows) |cols| {
        if (cols.len != 2 and cols.len != 3) return error.WrongColumnCount;
        const id = try intOf(cols[0]);
        if (id >= found.len) return error.UnknownAccount;
        if (found[id] != null) return error.RowReadTwice;
        const has = try balanceOf(cols[1]);
        found[id] = has;
        if (cols.len == 2) continue;
        const memo = try memoOf(at.cluster, arloc, @intCast(id), has);
        if (std.mem.eql(u8, cols[2] orelse "", memo)) continue;
        log.err("node {d}: account {d} holds {d} with the memo of" ++
            " another balance", .{ at.member.id, id, has });
        return error.MemoOfAnotherBalance;
    }
}

fn expectBank(by_key: Balances, by_index: Balances, want: i64) !void {
    if (!sameBalances(by_key, by_index)) return error.BankIndexDiffers;
    var total: i64 = 0;
    for (by_key) |held| {
        const amount = held orelse continue;
        if (amount <= 0) return error.BankBalanceNotPositive;
        total += amount;
    }
    if (total != want) return error.BankTotalWrong;
}

fn sameBalances(a: Balances, b: Balances) bool {
    for (a, b) |a_has, b_has| {
        if (!std.meta.eql(a_has, b_has)) return false;
    }
    return true;
}

/// A bank client. Its transfers read two accounts and write both, in
/// either order, so two tellers meet on the same rows and in opposite
/// orders. One transfer in two locks the rows it reads. The other
/// reads them plainly and has the node do the sum one write in two:
/// there only the node's own check keeps two transfers of an account
/// from losing one. What a lost session left in flight needs no
/// settling: the accounts add up with the transfer or without it.
const Teller = struct {
    id: u32,
    cluster: *Cluster,
    /// The database its accounts are in.
    site: *const Site,
    alloc: std.mem.Allocator,
    prng: std.Random.DefaultPrng,
    at: usize = 0,
    transfers: u64 = 0,
    /// Transfers that found their account empty and backed out.
    short: u64 = 0,
    conflicts: [conflict_codes.len]u64 = @splat(0),
    reads: u64 = 0,
    lost: u64 = 0,
    failed: ?anyerror = null,

    fn run(self: *Teller, stop: *const bool) void {
        self.sessions(stop) catch |err| {
            self.failed = err;
        };
    }

    fn sessions(self: *Teller, stop: *const bool) !void {
        const members = self.cluster.members.items;
        self.at %= members.len;
        while (!stop.* and self.site.state != .dropped) {
            self.session(&members[self.at], stop) catch |err| {
                if (self.site.left(err)) return;
                if (!self.cluster.sessionOver(err)) return err;
                self.lost += 1;
                self.at = (self.at + 1) % members.len;
                fiber.sleepMs(poll_ms);
            };
        }
    }

    fn session(self: *Teller, member: *Member, stop: *const bool) !void {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        var at = try Session.open(self.cluster, member, self.site.db);
        defer at.close();
        while (!stop.*) {
            _ = arena.reset(.retain_capacity);
            const read = self.prng.random().uintLessThan(u32, 4) == 0;
            const step = if (read)
                self.readAll(&at, arena.allocator())
            else
                self.transfer(&at, arena.allocator());
            step catch |err| {
                if (err != error.Conflict) return err;
            };
        }
    }

    fn readAll(self: *Teller, at: *Session, arloc: std.mem.Allocator) !void {
        _ = try audit(at, arloc, &self.conflicts);
        self.reads += 1;
    }

    fn execute(
        self: *Teller,
        at: *Session,
        arloc: std.mem.Allocator,
        text: String,
        tag: String,
    ) !void {
        const reply = try askInBlock(at, arloc, text, &self.conflicts);
        try expectTag(reply, tag, text);
    }

    /// BEGIN, read both accounts, write both, COMMIT. It moves up to
    /// `max_transfer`, or all the account has when that is less, which
    /// deletes its row. From an account with no row it is `backOut`.
    fn transfer(self: *Teller, at: *Session, arloc: std.mem.Allocator) !void {
        const rand = self.prng.random();
        const accounts = self.cluster.shape.accounts;
        const from = rand.uintLessThan(u32, accounts);
        const others = rand.uintLessThan(u32, accounts - 1);
        const to = (from + 1 + others) % accounts;

        const few = self.cluster.shape.few_locks;
        const locks = rand.boolean() and (!few or rand.boolean());
        try self.execute(at, arloc, "BEGIN", "BEGIN");
        var from_has: i64 = undefined;
        var to_has: i64 = undefined;
        if (rand.boolean()) {
            from_has = try self.balance(at, arloc, from, locks);
            to_has = try self.balance(at, arloc, to, locks);
        } else {
            to_has = try self.balance(at, arloc, to, locks);
            from_has = try self.balance(at, arloc, from, locks);
        }

        if (from_has == 0)
            return self.backOut(at, arloc, from, to, to_has, locks);

        const drawn: i64 = 1 + rand.uintLessThan(u32, max_transfer);
        const amount = @min(drawn, from_has);
        const from_now = from_has - amount;
        const to_now = to_has + amount;
        if (rand.boolean()) {
            try self.set(at, arloc, from, from_has, from_now, locks);
            try self.set(at, arloc, to, to_has, to_now, locks);
        } else {
            try self.set(at, arloc, to, to_has, to_now, locks);
            try self.set(at, arloc, from, from_has, from_now, locks);
        }
        try self.execute(at, arloc, "COMMIT", "COMMIT");
        self.transfers += 1;
    }

    /// `from` has nothing, so the transfer does not happen. One time
    /// in two it first writes balances no account may show, so a
    /// ROLLBACK that leaves any of its writes behind, on any node, is
    /// seen by the next read.
    fn backOut(
        self: *Teller,
        at: *Session,
        arloc: std.mem.Allocator,
        from: u32,
        to: u32,
        to_has: i64,
        locks: bool,
    ) !void {
        self.short += 1;
        if (self.prng.random().boolean()) {
            try self.set(at, arloc, from, 0, -poison, locks);
            try self.set(at, arloc, to, to_has, to_has - poison, locks);
        }
        try self.execute(at, arloc, "ROLLBACK", "ROLLBACK");
    }

    /// What account `id` holds: zero when it has no row. With `locks`
    /// the row is locked, which only the leader does, so the balance
    /// is not that of a node behind. Without, a follower answers with
    /// what it has, and refuses the write that follows.
    fn balance(
        self: *Teller,
        at: *Session,
        arloc: std.mem.Allocator,
        id: u32,
        locks: bool,
    ) !i64 {
        const text = try std.fmt.allocPrint(
            arloc,
            "SELECT balance FROM bank{d} WHERE id = {d}{s}",
            .{ id % bank_tables, id, if (locks) " FOR UPDATE" else "" },
        );
        const reply = try askInBlock(at, arloc, text, &self.conflicts);
        if (reply.rows.len == 0) return 0;
        if (reply.rows.len > 1) return error.RowReadTwice;
        const cols = reply.rows[0];
        if (cols.len != 1) return error.WrongColumnCount;
        return balanceOf(cols[0]);
    }

    /// Takes account `id` from `has` to `now`, with the memo of `now`.
    /// A balance of zero is no row, so this inserts or deletes at that
    /// end. Without `locks` an UPDATE has the node do the sum one time
    /// in two: on a balance that is not `has` any more, the memo
    /// would not be that of the balance.
    fn set(
        self: *Teller,
        at: *Session,
        arloc: std.mem.Allocator,
        id: u32,
        has: i64,
        now: i64,
        locks: bool,
    ) !void {
        const tbl = id % bank_tables;
        if (now == 0) return self.execute(at, arloc, try std.fmt.allocPrint(
            arloc,
            "DELETE FROM bank{d} WHERE id = {d}",
            .{ tbl, id },
        ), "DELETE 1");
        const memo = try memoOf(self.cluster, arloc, id, now);
        if (has == 0) return self.execute(at, arloc, try std.fmt.allocPrint(
            arloc,
            "INSERT INTO bank{d} (id, balance, memo)" ++
                " VALUES ({d}, {d}, '{s}')",
            .{ tbl, id, now, memo },
        ), "INSERT 0 1");
        const text = if (locks or self.prng.random().boolean())
            try std.fmt.allocPrint(
                arloc,
                "UPDATE bank{d} SET balance = {d}, memo = '{s}'" ++
                    " WHERE id = {d}",
                .{ tbl, now, memo, id },
            )
        else
            try std.fmt.allocPrint(
                arloc,
                "UPDATE bank{d} SET balance = balance {s} {d}," ++
                    " memo = '{s}' WHERE id = {d}",
                .{
                    tbl,  if (now < has) "-" else "+", @abs(now - has),
                    memo, id,
                },
            );
        try self.execute(at, arloc, text, "UPDATE 1");
    }
};

/// A reader of whichever node takes it, a follower or a deposed
/// leader as readily as the leader. The node may be behind, so what it
/// shows is held to less than a writer's own read: each statement
/// shows one moment of the log, and a connection never one earlier
/// than it showed before.
const Observer = struct {
    id: u32,
    cluster: *Cluster,
    /// The database it reads, and whose writers' rows it knows.
    site: *const Site,
    alloc: std.mem.Allocator,
    prng: std.Random.DefaultPrng,
    reads: u64 = 0,
    /// Reads that showed a node behind the acknowledged rows.
    behind: u64 = 0,
    audits: u64 = 0,
    lost: u64 = 0,
    conflicts: [conflict_codes.len]u64 = @splat(0),
    failed: ?anyerror = null,

    fn run(self: *Observer, stop: *const bool) void {
        self.sessions(stop) catch |err| {
            self.failed = err;
        };
    }

    fn sessions(self: *Observer, stop: *const bool) !void {
        const members = self.cluster.members.items;
        while (!stop.* and self.site.state != .dropped) {
            const nth = self.prng.random().uintLessThan(usize, members.len);
            self.session(&members[nth], stop) catch |err| {
                if (self.site.left(err)) return;
                const over = self.cluster.sessionOver(err);
                if (!over and err != error.Conflict) return err;
                self.lost += 1;
                fiber.sleepMs(poll_ms);
            };
        }
    }

    /// A few reads of one node, then on to another.
    fn session(self: *Observer, member: *Member, stop: *const bool) !void {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        var at = try Session.open(self.cluster, member, self.site.db);
        defer at.close();
        // The steps of each writer this connection has shown.
        const writers: u32 = @intCast(self.site.writers.len);
        const low = try self.alloc.alloc(u32, writers);
        defer self.alloc.free(low);
        @memset(low, 0);
        const rand = self.prng.random();
        var left = 4 + rand.uintLessThan(u32, 40);
        while (!stop.* and left > 0) : (left -= 1) {
            _ = arena.reset(.retain_capacity);
            const arloc = arena.allocator();
            if (rand.uintLessThan(u32, 4) == 0) {
                _ = try audit(&at, arloc, &self.conflicts);
                self.audits += 1;
                continue;
            }
            const nth = rand.uintLessThan(u32, writers);
            const found = if (rand.boolean())
                try scan(&at, arloc, nth)
            else
                try scanIndex(&at, arloc, nth);
            try self.expectMoment(&at, nth, found, &low[nth]);
            // Reads alone never park for long: the writers get a turn.
            fiber.sleepMs(1 + rand.uintLessThan(u64, 10));
        }
    }

    fn expectMoment(
        self: *Observer,
        at: *const Session,
        nth: u32,
        found: Rows,
        low: *u32,
    ) !void {
        const writer = &self.site.writers[nth];
        // A branch's writer has yet to read what its rows start as.
        if (writer.origin != null) return;

        self.reads += 1;
        if (writer.stepsOf(found, low.*)) |steps| {
            if (steps < writer.steps) self.behind += 1;
            // Every step and what is in flight: the next read may
            // find that settled as the step after, or as none.
            low.* = @min(steps, writer.steps);
            return;
        }
        const earlier = writer.stepsOf(found, 0);
        log.err("node {d} ({t}): writer {d}'s rows are {any}; this" ++
            " connection had shown its step {d} of {d}, and these are" ++
            " the rows after step {?d}", .{
            at.member.id,
            if (at.member.node()) |node| node.standing.state else .follower,
            nth,
            found,
            low.*,
            writer.steps,
            earlier,
        });
        const acked = writer.rowsAfter(writer.steps);
        for (found, acked, 0..) |got, want, row| {
            if (std.meta.eql(got, want)) continue;
            log.err("writer {d} row {d}: the node has {?d}, acknowledged" ++
                " is {?d}; in flight {any}", .{
                nth, row, got, want, writer.pending.items,
            });
        }
        if (earlier != null) return error.NodeReadWentBack;
        return error.NodeReadNoMoment;
    }
};

fn balanceOf(text: ?String) !i64 {
    return std.fmt.parseInt(i64, text orelse return error.NullColumn, 10);
}

fn apply(rows: *Rows, writes: []const Write) void {
    for (writes) |write| rows[write.row] = write.seq;
}

fn expectSeq(writer: u32, row: u32, want: ?u64, got: ?u64) !void {
    if (std.meta.eql(want, got)) return;
    log.err("writer {d} row {d}: want seq {?d}, read {?d}", .{
        writer, row, want, got,
    });
    return error.ReadMismatch;
}

fn expectRows(writer: u32, how: String, want: Rows, got: Rows) !void {
    if (std.meta.eql(want, got)) return;
    for (want, got, 0..) |w, g, row| {
        if (std.meta.eql(w, g)) continue;
        log.err("writer {d} row {d} by {s}: want seq {?d}, read {?d}", .{
            writer, row, how, w, g,
        });
    }
    return error.ReadMismatch;
}

fn idOf(writer: u32, row: u32) u64 {
    return @as(u64, writer) * span + row;
}

/// What account `id` carries beside `balance`: bytes that come from
/// the two, so a row put together from two versions does not read as
/// one of them.
fn memoOf(
    cluster: *Cluster,
    arloc: std.mem.Allocator,
    id: u32,
    balance: i64,
) !String {
    return hexOf(arloc, id, @bitCast(balance), cluster.shape.memo_max);
}

/// The hex of 1 to `max` bytes drawn from `id` and `seq`: a row's
/// body, whose length and content come from the two, so a body from
/// another write or a damaged one does not pass for it.
fn hexOf(
    arloc: std.mem.Allocator,
    id: u64,
    seq: u64,
    max: usize,
) !String {
    var prng = std.Random.DefaultPrng.init(seq *% 0x9e3779b97f4a7c15 +% id);
    const rand = prng.random();
    const raw = try arloc.alloc(u8, 1 + rand.uintLessThan(usize, max));
    rand.bytes(raw);
    return std.fmt.allocPrint(arloc, "{x}", .{raw});
}

fn intOf(text: ?String) !u64 {
    return std.fmt.parseInt(u64, text orelse return error.NullColumn, 10);
}

/// The seq a row holds, once its body is what that write put there.
fn seqOf(
    at: *const Session,
    arloc: std.mem.Allocator,
    id: u64,
    seq_text: ?String,
    body: ?String,
) !u64 {
    const seq = try intOf(seq_text);
    const want = try hexOf(arloc, id, seq, at.cluster.shape.body_max);
    const got = body orelse return error.NullColumn;
    if (!std.mem.eql(u8, want, got)) return error.DamagedRow;
    return seq;
}

/// The run's database when it is not the one every node starts with,
/// and its tables, on the leader: the writers' rows with an index
/// that moves with every write, a row of `beat` for each writer and
/// one for the brancher, and the bank.
fn createTables(cluster: *Cluster, lead: *Member) !void {
    var arena = std.heap.ArenaAllocator.init(cluster.alloc);
    defer arena.deinit();
    const arloc = arena.allocator();
    const db = cluster.shape.db;
    if (!std.mem.eql(u8, db, sql.default_database)) {
        var first = try openOnLeader(cluster, lead, sql.default_database);
        defer first.close();
        try first.exec(arloc, try std.fmt.allocPrint(
            arloc,
            "CREATE DATABASE {s}",
            .{db},
        ), "CREATE DATABASE");
    }
    var at = try openOnLeader(cluster, lead, db);
    defer at.close();

    try at.exec(
        arloc,
        "CREATE TABLE kv (id int8 PRIMARY KEY, seq int8, body text)",
        "CREATE TABLE",
    );
    try at.exec(arloc, "CREATE INDEX kv_seq ON kv (seq)", "CREATE INDEX");
    try at.exec(
        arloc,
        "CREATE TABLE beat (id int8 PRIMARY KEY, n int8)",
        "CREATE TABLE",
    );
    // A row for each writer, and one after them for the brancher.
    const beats = cluster.shape.writers + 1;
    for (0..beats) |id| try at.exec(arloc, try std.fmt.allocPrint(
        arloc,
        "INSERT INTO beat (id, n) VALUES ({d}, 0)",
        .{id},
    ), "INSERT 0 1");
    try createBank(&at, arloc);
}

// TODO: CREATE INDEX and DROP INDEX on a bank table while the tellers
// run, each followed by the audit by index. Every index here is made
// before any load, so a backfill and its merge of the rows written
// during the build never meet a transfer.

/// The tellers' tables, each with an index that moves with every
/// transfer, and the accounts that open with money: each with
/// `Shape.opening`, or account 0 with all of it. The memo gives a row
/// bytes, so these tables flush and compact as the writers' does.
fn createBank(at: *Session, arloc: std.mem.Allocator) !void {
    const shape = at.cluster.shape;
    for (0..bank_tables) |tbl| {
        try at.exec(arloc, try std.fmt.allocPrint(
            arloc,
            "CREATE TABLE bank{d}" ++
                " (id int8 PRIMARY KEY, balance int8, memo text)",
            .{tbl},
        ), "CREATE TABLE");
        try at.exec(arloc, try std.fmt.allocPrint(
            arloc,
            "CREATE INDEX bank{d}_balance ON bank{d} (balance)",
            .{ tbl, tbl },
        ), "CREATE INDEX");
    }
    const each = shape.opening orelse
        return insertAccounts(at, arloc, 0, &.{0}, account0_opening);
    for (0..bank_tables) |tbl| {
        var ids: std.ArrayList(u32) = .empty;
        var id: u32 = @intCast(tbl);
        while (id < shape.accounts) : (id += bank_tables)
            try ids.append(arloc, id);
        var rest = ids.items;
        while (rest.len > 0) {
            const batch = rest[0..@min(rest.len, insert_rows)];
            rest = rest[batch.len..];
            try insertAccounts(at, arloc, tbl, batch, each);
        }
    }
}

/// The most accounts one INSERT opens.
const insert_rows = 64;

/// One INSERT of accounts `ids`, all in table `tbl`, each with `each`.
fn insertAccounts(
    at: *Session,
    arloc: std.mem.Allocator,
    tbl: usize,
    ids: []const u32,
    each: i64,
) !void {
    var text: std.ArrayList(u8) = .empty;
    try text.print(
        arloc,
        "INSERT INTO bank{d} (id, balance, memo) VALUES",
        .{tbl},
    );
    for (ids, 0..) |id, nth| try text.print(arloc, "{s} ({d}, {d}, '{s}')", .{
        if (nth == 0) "" else ",",
        id,
        each,
        try memoOf(at.cluster, arloc, id, each),
    });
    const tag = try std.fmt.allocPrint(arloc, "INSERT 0 {d}", .{ids.len});
    try at.exec(arloc, text.items, tag);
}

/// A session on the node that leads. Among several nodes that one
/// listens: it was elected while it ran. A node that is alone leads
/// from its start, before it has applied its log and listens.
fn openOnLeader(
    cluster: *Cluster,
    lead: *Member,
    db: String,
) !Session {
    if (cluster.alone()) return openWhenUp(cluster, lead, db);
    return Session.open(cluster, lead, db);
}

/// The first session a node takes once it listens: a node that just
/// started refuses until it has applied what its log held. That it
/// has by then is the lone node's writers' to check: `Writer.settle`
/// reads there before any write.
fn openWhenUp(
    cluster: *Cluster,
    member: *Member,
    db: String,
) !Session {
    var waited_ms: u64 = 0;
    while (waited_ms < converge_ms) : (waited_ms += poll_ms) {
        return Session.open(cluster, member, db) catch |err| {
            if (err != error.ConnectionRefused) return err;
            fiber.sleepMs(poll_ms);
            continue;
        };
    }
    return error.NodeNeverListened;
}

/// What a round does to the cluster while the clients run.
const Disturbance = enum {
    /// Nothing: the round is the clients alone.
    none,
    /// A node cut from the others, both directions.
    isolate,
    /// A node that the others do not hear, or that does not hear them.
    one_way,
    /// A node without power, started again once the round is over.
    crash,
    /// A node without power that starts again under load.
    crash_restart,
    /// A node that loses power anywhere in the round's disturbed
    /// part, not at its start.
    crash_late,
    /// Two nodes cut from each other, each still reaching the rest.
    bridge,
    /// The cluster cut in two groups.
    split,
    /// A node whose links go down and up again.
    flap,
    /// A node whose connections are reset, again and again.
    reset,
    /// Links that take much longer.
    slow,
    /// A node's WAL on a disk with errors, at the rates it draws.
    wal_errors,
    /// A node's WAL on a disk that fails every op, the node running.
    wal_outage,
    /// A node's WAL on a filesystem that shuts at its next directory
    /// sync.
    wal_shut,
    /// The store every node shares, with errors.
    store_errors,
    /// The store, failing every op.
    store_outage,
    /// S3, answering late.
    store_slow,
    /// S3, its wall clock stepping forward or back.
    store_clock,
    /// A node's WAL and the store on disks that come and go, each
    /// working, with errors or out for a time it draws.
    falter,
    /// The same, until the node loses power.
    falter_cut,
    /// A node whose allocations fail, at the rate it draws.
    mem_errors,
    /// A node whose wall clock steps forward.
    clock_forward,
    /// A node whose wall clock steps back.
    clock_back,
    /// Every node's wall clock steps, each its own way.
    clocks_apart,
};

/// One database and the clients that work in it.
const Site = struct {
    cluster: *Cluster,
    db: String,
    /// `dropping` from when its DROP is sent: its clients may then be
    /// told it is gone, and end there.
    state: enum { live, dropping, dropped } = .live,
    /// Compactions that wrote a table here, over every boot that
    /// ended.
    compactions: u64 = 0,
    writers: []Writer,
    tellers: [num_tellers]Teller,
    observers: [num_observers]Observer,

    /// Site `nth` of the run, where it stays: its clients point at
    /// it. They draw their seeds here, the writers first.
    fn init(self: *Site, cluster: *Cluster, db: String, nth: usize) !void {
        const writers = cluster.shape.writers;
        self.* = .{
            .cluster = cluster,
            .db = db,
            .writers = try cluster.alloc.alloc(Writer, writers),
            .tellers = undefined,
            .observers = undefined,
        };
        for (self.writers, 0..) |*writer, id| writer.* = .{
            .id = @intCast(id),
            .cluster = cluster,
            .site = self,
            .alloc = cluster.alloc,
            .prng = .init(fiber.random().int(u64)),
            .next_seq = nth * seqs_per_site + 1,
        };
        for (&self.tellers, 0..) |*teller, id| teller.* = .{
            .id = @intCast(id),
            .cluster = cluster,
            .site = self,
            .alloc = cluster.alloc,
            .prng = .init(fiber.random().int(u64)),
        };
        for (&self.observers, 0..) |*observer, id| observer.* = .{
            .id = @intCast(id),
            .cluster = cluster,
            .site = self,
            .alloc = cluster.alloc,
            .prng = .init(fiber.random().int(u64)),
        };
    }

    fn deinit(self: *Site) void {
        for (self.writers) |*writer| writer.deinit();
        self.cluster.alloc.free(self.writers);
    }

    /// Whether `err` is what a client gets for its database being
    /// dropped, which it may only once the DROP was sent.
    fn left(self: *const Site, err: anyerror) bool {
        if (self.state == .live) return false;
        return err == error.DatabaseGone or err == error.StartupRefused;
    }

    /// Its clients' fibers, until `stop`.
    fn spawn(
        self: *Site,
        group: *fiber.Group(void),
        stop: *const bool,
    ) !void {
        if (self.state == .dropped) return;

        for (self.writers) |*writer|
            try group.spawn(.{}, Writer.run, .{ writer, stop });
        for (&self.tellers) |*teller|
            try group.spawn(.{}, Teller.run, .{ teller, stop });
        for (&self.observers) |*observer|
            try group.spawn(.{}, Observer.run, .{ observer, stop });
    }

    fn firstFailure(self: *const Site) !void {
        for (self.writers) |writer| if (writer.failed) |err| {
            log.err("{s}: writer {d} failed", .{ self.db, writer.id });
            return err;
        };
        for (self.tellers) |teller| if (teller.failed) |err| {
            log.err("{s}: teller {d} failed", .{ self.db, teller.id });
            return err;
        };
        for (self.observers) |observer| if (observer.failed) |err| {
            log.err("{s}: observer {d} failed", .{ self.db, observer.id });
            return err;
        };
    }

    /// Once nothing disturbs the cluster: what each writer had in
    /// flight is settled on the leader, and a branch's writers take
    /// the rows they find.
    fn recover(self: *Site) !void {
        if (self.state == .dropped) return;

        for (self.writers) |*writer| try writer.recover();
    }

    /// Once the nodes agree: every node shows the acknowledged rows
    /// and the same accounts.
    fn expectOnEveryNode(self: *Site, alloc: std.mem.Allocator) !void {
        if (self.state == .dropped) return;

        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const arloc = arena.allocator();
        var conflicts: [conflict_codes.len]u64 = @splat(0);
        var accounts: ?Balances = null;
        for (self.cluster.members.items) |*member| {
            var at = try openWhenUp(self.cluster, member, self.db);
            defer at.close();
            for (self.writers) |*writer| {
                const found = try writer.readAll(&at, arloc);
                try expectRows(writer.id, "node", writer.acked, found);
            }
            const found = try audit(&at, arloc, &conflicts);
            const want = accounts orelse {
                accounts = found;
                continue;
            };
            if (sameBalances(want, found)) continue;
            log.err("{s} on node {d}: accounts {any}, node 1 has {any}", .{
                self.db, member.id, found, want,
            });
            return error.NodesDiffer;
        }
    }

    /// Before `inst` goes: what it compacted here.
    fn countCompactions(self: *Site, inst: *Instance) void {
        const forest = inst.eng.forest;
        const ns = forest.ground.manifest.lookupNamespace(self.db) orelse
            return;
        self.compactions += forest.compactionsIn(ns);
    }

    /// Compactions here over every boot, those still running included.
    fn compacted(self: *const Site) u64 {
        var count = self.compactions;
        for (self.cluster.members.items) |*member| {
            const inst = member.boot orelse continue;
            const forest = inst.eng.forest;
            const ns = forest.ground.manifest.lookupNamespace(self.db) orelse
                continue;
            count += forest.compactionsIn(ns);
        }
        return count;
    }

    /// Each bank table here has more than one tree on `inst`.
    fn expectSplit(self: *const Site, inst: *Instance) !void {
        const forest = inst.eng.forest;
        const ns = forest.ground.manifest.lookupNamespace(self.db) orelse
            return error.DatabaseGone;
        for (0..bank_tables) |tbl| {
            var name_buf: [16]u8 = undefined;
            const name = try std.fmt.bufPrint(&name_buf, "bank{d}", .{tbl});
            const table_id = forest.ground.manifest.lookupTable(ns, name) orelse
                return error.BankTableGone;
            const trees = forest.getTable(.{
                .namespace = ns,
                .table_id = table_id,
            }) orelse return error.BankTableGone;
            const held = trees.mu.hold(.shared, @src());
            defer held.release();
            const count = trees.list(held).len;
            log.info("{s}: {s} has {d} trees", .{ self.db, name, count });
            if (count < 2) return error.BankNeverSplit;
        }
    }
};

/// Makes the run's branches and drops its first database, each with
/// one statement sent to the leader while the clients of every site
/// run.
const Brancher = struct {
    cluster: *Cluster,
    /// Never grows past its capacity: the clients hold pointers into it.
    sites: *std.ArrayList(Site),
    /// Branches asked for so far, and whether the drop was.
    branches: usize = 0,
    drop: bool = false,
    /// How far into the round the statement is sent.
    wait_ms: u64 = 0,
    /// Sent and not acknowledged: its session ended under it. It
    /// applied whole or not at all, which `resolve` finds out.
    sent: ?Due = null,
    /// The node its next session tries first.
    at: usize = 0,
    failed: ?anyerror = null,

    const Due = enum { branch, drop };

    /// What there is to send. A branch before the drop, so a branch
    /// always has a source, and the drop leaves a database to work in.
    fn due(self: *const Brancher) ?Due {
        const sites = self.sites.items;
        if (sites.len - 1 < self.branches) return .branch;
        if (!self.drop or sites.len == 1) return null;
        return if (sites[0].state == .dropped) null else .drop;
    }

    /// Nothing to send and nothing in doubt.
    fn idle(self: *const Brancher) bool {
        return self.due() == null and self.sent == null;
    }

    /// Before round `round`, which does `what`: what the shape has
    /// for it, and when in the least the round lasts that is sent.
    fn plan(self: *Brancher, round: u32, what: Disturbance) void {
        const shape = self.cluster.shape;
        for (shape.branch_after) |after| {
            if (after == round) self.branches += 1;
        }
        if (shape.drop_first_after == round) self.drop = true;
        if (self.idle()) return;

        // A node that is alone and loses power takes nothing after
        // the round's quiet part: three times in four the statement
        // is sent in it, else it waits for a later round.
        const rand = fiber.random();
        const cut_short = self.cluster.alone() and what == .crash;
        const early = cut_short and rand.uintLessThan(u32, 4) != 0;
        self.wait_ms = rand.uintLessThan(u64, if (early)
            shape.quiet_ms
        else
            shape.quiet_ms + shape.disturbed_ms + shape.healed_ms);
    }

    /// The newest database: the one a branch is made of, and the one
    /// this works in.
    fn source(self: *const Brancher) *Site {
        const sites = self.sites.items;
        return &sites[sites.len - 1];
    }

    /// The brancher's fiber: one statement in the round, sent again
    /// on the next node for as long as a session ends under it.
    fn run(
        self: *Brancher,
        group: *fiber.Group(void),
        stop: *const bool,
    ) void {
        self.sessions(group, stop) catch |err| {
            self.failed = err;
        };
    }

    fn sessions(
        self: *Brancher,
        group: *fiber.Group(void),
        stop: *const bool,
    ) !void {
        fiber.sleepMs(self.wait_ms);
        const members = self.cluster.members.items;
        while (!stop.* and !self.idle()) {
            self.at %= members.len;
            self.session(&members[self.at], group, stop) catch |err| {
                if (!self.cluster.sessionOver(err)) return err;
                self.at = (self.at + 1) % members.len;
                fiber.sleepMs(poll_ms);
                continue;
            };
            return;
        }
    }

    /// One session on `member`, which has to lead: what an earlier one
    /// left in doubt is looked up, and what is due is sent.
    fn session(
        self: *Brancher,
        member: *Member,
        group: *fiber.Group(void),
        stop: *const bool,
    ) !void {
        var arena = std.heap.ArenaAllocator.init(self.cluster.alloc);
        defer arena.deinit();
        const arloc = arena.allocator();
        var at = try Session.open(self.cluster, member, self.source().db);
        defer at.close();
        try self.resolve(&at, arloc);
        const what = self.due() orelse return;
        if (stop.*) return;

        const sites = self.sites.items;
        const from = self.source();
        const text = switch (what) {
            .branch => try std.fmt.allocPrint(
                arloc,
                "CREATE DATABASE {s} TEMPLATE {s}",
                .{ branch_names[sites.len - 1], from.db },
            ),
            .drop => try std.fmt.allocPrint(
                arloc,
                "DROP DATABASE {s}",
                .{sites[0].db},
            ),
        };
        for (from.writers) |*writer| writer.steps_at_branch = writer.steps;
        if (what == .drop) sites[0].state = .dropping;
        self.sent = what;
        _ = try at.ask(arloc, text);
        self.sent = null;
        log.info("{s}", .{text});
        if (what == .drop) {
            sites[0].state = .dropped;
            return;
        }
        const site = try self.open(from);
        // After `stop` the group is being waited for: the new site's
        // clients start with the next round.
        if (!stop.*) try site.spawn(group, stop);
    }

    /// Among several nodes, behind a write `at`'s node acknowledged:
    /// that node leads, and has applied every entry committed before.
    /// A node that is alone has applied its log before it listens,
    /// which a write first would hide (`Writer.settle`). What was
    /// sent and never answered is there whole by now, or never will
    /// be, and is then due again.
    fn resolve(self: *Brancher, at: *Session, arloc: std.mem.Allocator) !void {
        if (!self.cluster.alone()) try at.exec(arloc, try std.fmt.allocPrint(
            arloc,
            "UPDATE beat SET n = n + 1 WHERE id = {d}",
            .{self.cluster.shape.writers},
        ), "UPDATE 1");
        const what = self.sent orelse return;
        const sites = self.sites.items;
        switch (what) {
            .drop => {
                const there = try self.exists(at.member, sites[0].db);
                sites[0].state = if (there) .live else .dropped;
            },
            .branch => {
                const name = branch_names[sites.len - 1];
                if (try self.exists(at.member, name))
                    _ = try self.open(self.source());
            },
        }
        log.info("{t} in doubt: {s}", .{
            what, if (self.due() == what) "not there" else "there",
        });
        self.sent = null;
    }

    /// Whether `member` opens a session in `db`.
    fn exists(self: *Brancher, member: *Member, db: String) !bool {
        var at = Session.open(self.cluster, member, db) catch |err| {
            if (err == error.StartupRefused) return false;
            return err;
        };
        at.close();
        return true;
    }

    /// The site of the branch just made of `from`. Each of its
    /// writers may start from any moment of the source's writer since
    /// the statement was sent.
    fn open(self: *Brancher, from: *const Site) !*Site {
        const nth = self.sites.items.len;
        const site = self.sites.addOneAssumeCapacity();
        site.init(self.cluster, branch_names[nth - 1], nth) catch |err| {
            _ = self.sites.pop();
            return err;
        };
        for (site.writers, from.writers) |*writer, *source_w| {
            writer.origin = .{
                .source = source_w,
                .lo = source_w.steps_at_branch,
                .hi = source_w.steps,
                .in_flight = try self.cluster.alloc.dupe(
                    Write,
                    source_w.pending.items,
                ),
            };
        }
        return site;
    }

    /// Once nothing disturbs the cluster: what is in doubt is looked
    /// up on the leader, before the sites recover.
    fn settle(self: *Brancher) !void {
        if (self.sent == null) return;

        var arena = std.heap.ArenaAllocator.init(self.cluster.alloc);
        defer arena.deinit();
        const lead = try self.cluster.waitForLeader();
        var at = try openOnLeader(self.cluster, lead, self.source().db);
        defer at.close();
        try self.resolve(&at, arena.allocator());
    }
};

/// The run's databases with their clients, and what branches and
/// drops them.
const Clients = struct {
    cluster: *Cluster,
    /// All the room the run needs, taken once: a site never moves.
    sites: std.ArrayList(Site),
    brancher: Brancher,

    fn init(
        self: *Clients,
        alloc: std.mem.Allocator,
        cluster: *Cluster,
    ) !void {
        self.* = .{
            .cluster = cluster,
            .sites = .empty,
            .brancher = .{ .cluster = cluster, .sites = &self.sites },
        };
        const branches = cluster.shape.branch_after.len;
        std.debug.assert(branches <= branch_names.len);
        try self.sites.ensureTotalCapacity(alloc, 1 + branches);
        errdefer self.sites.deinit(alloc);
        const first = self.sites.addOneAssumeCapacity();
        try first.init(cluster, cluster.shape.db, 0);
        cluster.clients = self;
    }

    fn deinit(self: *Clients) void {
        self.cluster.clients = null;
        for (self.sites.items) |*site| site.deinit();
        self.sites.deinit(self.cluster.alloc);
    }

    fn firstFailure(self: *const Clients) !void {
        for (self.sites.items) |*site| try site.firstFailure();
        if (self.brancher.failed) |err| {
            log.err("the brancher failed", .{});
            return err;
        }
    }

    /// Before `inst` goes: what it compacted in each database.
    fn countCompactions(self: *Clients, inst: *Instance) void {
        for (self.sites.items) |*site| site.countCompactions(inst);
    }
};

/// One round: the clients run, `what` happens to node `victim` under
/// them and is over again, they run on, and they stop.
fn runRound(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    clients: *Clients,
    shape: Shape,
    what: Disturbance,
    victim: *Member,
) !void {
    var stop = false;
    // Room for the watcher, the brancher and every site the run may
    // have, one made in this round included.
    var group = try fiber.Group(void).initCapacity(
        alloc,
        clients.sites.capacity * shape.clients() + 2,
    );
    defer group.deinit();
    defer cluster.settle();
    defer group.wait();
    defer stop = true;
    // A client parked on a node that is cut off is answered only once
    // the node hears of its successor.
    defer cluster.mendNet();
    defer cluster.mendMem();

    try group.spawn(.{}, Cluster.watch, .{ cluster, &stop });
    for (clients.sites.items) |*site| try site.spawn(&group, &stop);
    if (!clients.brancher.idle()) try group.spawn(
        .{},
        Brancher.run,
        .{ &clients.brancher, &group, &stop },
    );

    const rand = fiber.random();
    fiber.sleepMs(shape.quiet_ms + rand.uintLessThan(u64, shape.quiet_ms));
    switch (what) {
        .none, .flap, .reset => {},
        .isolate => try cluster.isolate(victim),
        .one_way => try cluster.cutOneWay(victim, rand.boolean()),
        .bridge => try cluster.bridge(victim),
        .split => try cluster.split(victim),
        .slow => try cluster.slow(victim),
        .crash, .crash_restart => try cluster.crash(victim),
        .wal_errors => try cluster.breakWal(victim, drawFaults()),
        .wal_outage => try cluster.breakWal(victim, dead_disk),
        .wal_shut => try cluster.breakWal(victim, .{ .shutdown = 1000 }),
        .store_errors => try cluster.storeErrors(),
        .store_outage => try cluster.storeOutage(),
        .store_slow => cluster.storeSlow(),
        .store_clock => try cluster.stepStoreClock(
            if (rand.boolean()) drawStep() else -drawStep(),
        ),
        .crash_late, .falter, .falter_cut => {},
        .mem_errors => cluster.breakMem(victim),
        .clock_forward => try cluster.stepClock(victim, drawStep()),
        .clock_back => try cluster.stepClock(victim, -drawStep()),
        .clocks_apart => try cluster.spreadClocks(),
    }
    var disturbed_ms = shape.disturbed_ms +
        rand.uintLessThan(u64, shape.disturbed_ms);
    // One S3 outage in three outlasts the client's limit on a silent
    // connection, the first of a run that draws so: a try the nodes
    // made is ended and made again, where a shorter outage is waited
    // out.
    if (what == .store_outage and cluster.s3 != null and
        rand.uintLessThan(u8, 3) == 0 and !cluster.outlasted)
    {
        cluster.outlasted = true;
        disturbed_ms = s3_limit_ms +
            rand.uintLessThan(u64, s3_outage_max_ms - s3_limit_ms);
        log.info("the store is out for {d} ms", .{disturbed_ms});
    }
    switch (what) {
        .falter => try cluster.falter(victim, disturbed_ms),
        .falter_cut => {
            try cluster.falter(victim, disturbed_ms);
            // The cut node runs on for longer than the others ride
            // out an outage of the store they share.
            if (!cluster.own_store) try cluster.mendStore();
            try cluster.crash(victim);
        },
        .crash_late => {
            fiber.sleepMs(rand.uintLessThan(u64, disturbed_ms));
            try cluster.crash(victim);
        },
        .crash_restart => {
            const down_ms = rand.uintLessThan(u64, disturbed_ms);
            fiber.sleepMs(down_ms);
            try cluster.restart(victim);
            fiber.sleepMs(disturbed_ms - down_ms);
        },
        .flap => try cluster.flap(victim, disturbed_ms),
        .reset => cluster.resetLinks(victim, disturbed_ms),
        else => fiber.sleepMs(disturbed_ms),
    }

    switch (what) {
        .none, .crash, .crash_restart, .crash_late => {},
        .isolate,
        .one_way,
        .bridge,
        .split,
        .flap,
        .reset,
        .slow,
        => cluster.mendNet(),
        .wal_errors,
        .wal_outage,
        .wal_shut,
        .store_errors,
        .falter,
        .falter_cut,
        => try cluster.mendDisks(),
        .store_outage => {
            cluster.mendNet();
            try cluster.mendDisks();
        },
        .store_slow => try cluster.mendStore(),
        .mem_errors => cluster.mendMem(),
        // One time in two the clocks stay off for the rounds after,
        // as far as S3 takes requests across them.
        .clock_forward, .clock_back, .clocks_apart, .store_clock => {
            if (rand.boolean())
                try cluster.mendClocks(0)
            else if (cluster.s3 != null)
                try cluster.mendClocks(s3_skew_kept_ms);
        },
    }
    fiber.sleepMs(shape.healed_ms + rand.uintLessThan(u64, shape.healed_ms));
}

/// The leader's WAL stops taking writes. The statement in flight is
/// not acknowledged by a log that never had it, the node stops by
/// itself within twice its log's retry bound, and with the disk
/// working again every node has every acknowledged row.
fn leaderLosesItsLog(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    clients: *Clients,
) !void {
    const lead = try cluster.waitForLeader();
    const site = clients.brancher.source();
    var at = try openOnLeader(cluster, lead, site.db);
    defer at.close();
    const bound_ms = 2 * wal_opts.write_retry_ms;
    const gave_up = cluster.gave_up;
    try cluster.breakWal(lead, .{ .write = 1000 });
    const started = utils.coarseMs();
    try site.writers[0].writeWithoutLog(&at);
    // A node that is alone has no other log to commit the write in:
    // it answers only once its own has given up.
    if (cluster.alone() and !lead.stopping(at.boots)) {
        log.err("node {d}: answered before its log gave up", .{lead.id});
        return error.AnsweredBeforeLogGaveUp;
    }
    // The node is asked itself: `supervise` sees it only at its next
    // look. Among several nodes the others may have answered the
    // write before this one's log gives up.
    while (true) : (fiber.sleepMs(1)) {
        const waited_ms = utils.coarseMs() - started;
        if (waited_ms >= bound_ms) {
            log.err("node {d}: {d} ms on a log that takes no write", .{
                lead.id, waited_ms,
            });
            return error.NodeNeverGaveUp;
        }
        // Started again already: `supervise` found it had given up.
        if (lead.boots != at.boots) break;
        const node = lead.node() orelse break;
        if (node.shutdown.hasFailed()) break;
    }
    // `supervise` counts it while the disk that is its cause is still
    // as it was.
    var waited_ms: u64 = 0;
    while (cluster.gave_up == gave_up) : (waited_ms += poll_ms) {
        if (waited_ms > converge_ms) return error.NodeNeverGaveUp;

        fiber.sleepMs(poll_ms);
    }
    try cluster.mendDisks();
    cluster.settle();
    try check(alloc, cluster, clients);
}

fn checkedRound(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    clients: *Clients,
    shape: Shape,
    what: Disturbance,
    victim: *Member,
) !void {
    try runRound(alloc, cluster, clients, shape, what, victim);
    if (cluster.failed) |err| return err;
    try clients.firstFailure();
    try check(alloc, cluster, clients);
}

/// After a round: every node is up and they agree, what the brancher
/// and the writers had in flight is settled, and every node shows the
/// acknowledged rows and the same accounts, in every database.
fn check(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    clients: *Clients,
) !void {
    for (cluster.members.items) |*member| {
        if (member.down) try cluster.restart(member);
    }
    try clients.brancher.settle();
    for (clients.sites.items) |*site| try site.recover();
    try cluster.converge();
    for (clients.sites.items) |*site| try site.expectOnEveryNode(alloc);
    try cluster.look();
}

test "sim: cluster keeps acknowledged statements across failovers" {
    try onCluster(.{}, disturb);
}

/// `shape` on one node: a power cut takes its store with its log, no
/// other node has what it lost, and a partition means nothing. No
/// round waits for an election, so each is shorter, and no entry is
/// sent to another node, so rows that are left at the shape's sizes
/// are larger. On a disk of its own the node also has more writers
/// and rows, enough at the largest bodies to split their table, and
/// a power cut in nearly every round: there is nothing else for it
/// to ride out. On S3 the rounds are the store's.
fn oneNode(shape: Shape) Shape {
    const cluster: Shape = .{};
    var one = shape;
    one.nodes = 1;
    one.partitions = false;
    one.quiet_ms = 300;
    one.disturbed_ms = 1500;
    one.healed_ms = 500;
    if (one.body_max == cluster.body_max) one.body_max = 450;
    if (one.memo_max == cluster.memo_max) one.memo_max = 200;
    if (shape.store != .dir) return one;

    one.writers = 4;
    one.rows = max_rows;
    one.few_locks = true;
    one.mostly_cuts = true;
    return one;
}

test "sim: sql keeps acknowledged statements across crashes" {
    try onCluster(oneNode(.{}), disturb);
}

// The store is S3, which fails requests, answers late or not at all,
// and whose clock steps against the nodes' as theirs do against it.
test "sim: cluster on S3 keeps acknowledged statements" {
    try onCluster(.{
        .rounds = 8,
        .store = .s3,
        .bad_clocks = true,
    }, disturb);
}

// One node: a power cut takes its log and leaves the store.
test "sim: sql on S3 keeps acknowledged statements" {
    try onCluster(oneNode(.{
        .rounds = 8,
        .store = .s3,
        .bad_clocks = true,
    }), disturb);
}

// Minutes per seed, so opt-in (`--bigtest`): bodies larger than a
// block, enough of them to outgrow a table, a WAL that rotates many
// times, and disks that come and go.
test "BIG: sim: sql keeps acknowledged statements across many crashes" {
    try onCluster(oneNode(.{
        .rounds = 40,
        .body_max = 6000,
        .faltering_disks = true,
    }), disturb);
}

// Opt-in: the node's disks come and go under it in seven rounds of
// eight, and six of those seven end in a power cut.
test "BIG: sim: sql rides through disk errors" {
    try onCluster(oneNode(.{ .faltering_disks = true }), disturb);
}

// A branch is made under load, takes the same load itself, and the
// database it came from is dropped under it.
test "sim: sql branches a database under load" {
    try onCluster(oneNode(.{
        .db = "src",
        .branch_after = &.{1},
        .drop_first_after = 3,
    }), disturb);
}

// Opt-in: a branch and a branch of it, larger bodies so every site
// compacts, and disks that come and go.
test "BIG: sim: sql branches a database under disk errors" {
    try onCluster(oneNode(.{
        .rounds = 10,
        .body_max = 6000,
        .faltering_disks = true,
        .db = "src",
        .branch_after = &.{ 1, 4 },
        .drop_first_after = 7,
        .compacts = true,
    }), disturb);
}

// Opt-in, hours a seed: the test above over 80 rounds, so one run
// passes over a hundred snapshots, restores and orphan scans, with
// the branches and the drop in it.
test "BIG: sim: sql runs long with branches under disk errors" {
    try onCluster(oneNode(.{
        .rounds = 80,
        .body_max = 6000,
        .faltering_disks = true,
        .db = "src",
        .branch_after = &.{ 1, 40 },
        .drop_first_after = 60,
        .compacts = true,
    }), disturb);
}

// Opt-in: bank tables that split while transfers run, so a transfer's
// two rows are in two trees of one table as often as in two tables.
// The live rows of a table alone pass the split size.
test "BIG: sim: sql splits the bank tables under transfers" {
    try onCluster(oneNode(.{
        .rounds = 10,
        .accounts = 2048,
        .opening = 50,
        .memo_max = 3000,
        .faltering_disks = true,
        .splits = true,
    }), disturb);
}

// A branch and a drop on three nodes: the leader the statement was
// sent to may be gone before it answers, and each node applies the
// branch and the drop behind what it had applied.
test "sim: cluster branches a database under failovers" {
    try onCluster(.{
        .rounds = 6,
        .db = "src",
        .branch_after = &.{1},
        .drop_first_after = 4,
    }, disturb);
}

// Minutes per seed, so opt-in (`--bigtest`).
test "BIG: sim: cluster of five keeps acknowledged statements" {
    try onCluster(.{ .nodes = 5, .rounds = 20 }, disturb);
}

test "sim: cluster rides out a bad network" {
    try onCluster(.{ .crashes = false, .bad_network = true }, disturb);
}

test "sim: cluster rides out bad disks" {
    try onCluster(.{ .partitions = false, .bad_disks = true }, disturb);
}

// A node's log and the store all three share come and go, and three
// times in five that node then loses power, which `crashes` does not
// turn off. No node gives up on its log before that: no outage lasts
// as long as the log retries.
test "sim: cluster rides out disks that come and go" {
    try onCluster(.{
        .partitions = false,
        .crashes = false,
        .faltering_disks = true,
    }, disturb);
}

test "sim: cluster rides out allocations that fail" {
    try onCluster(.{
        .partitions = false,
        .crashes = false,
        .bad_memory = true,
    }, disturb);
}

test "sim: cluster rides out clocks that step" {
    try onCluster(.{ .rounds = 8, .bad_clocks = true }, disturb);
}

// Minutes per seed, so opt-in (`--bigtest`).
test "BIG: sim: cluster of five rides out a bad network and bad disks" {
    try onCluster(.{
        .nodes = 5,
        .rounds = 20,
        .bad_network = true,
        .bad_disks = true,
    }, disturb);
}

test "sim: cluster index is written by a leader that cached its table" {
    try onCluster(.{ .rounds = 1 }, indexOutlivesItsLeader);
}

test "sim: cluster leader that is cut off stops leading" {
    try onCluster(.{ .rounds = 1 }, cutOffLeaderStops);
}

test "sim: cluster takes a node after its log was trimmed" {
    try onCluster(.{ .nodes = 4, .late = 1, .rounds = 10 }, joinsLate);
}

test "sim: cluster goes on without the nodes that were removed" {
    try onCluster(.{ .nodes = 6, .late = 1, .rounds = 6 }, removesNodes);
}

test "sim: cluster follower that loses only the leader unseats nobody" {
    try onCluster(.{ .rounds = 2, .tick_ms = 20 }, lonelyFollowerWaits);
}

test "sim: cluster node starts without a removal that never committed" {
    try onCluster(.{ .nodes = 4, .rounds = 2 }, startsWithoutRemoval);
}

test "sim: cluster elects with a node that missed an election" {
    try onCluster(.{ .rounds = 2 }, staleTermVotes);
}

test "sim: cluster counts a vote only where it is due" {
    try onCluster(.{ .rounds = 1 }, countsDueVotes);
}

test "sim: cluster member votes for a candidate it has yet to hear of" {
    try onCluster(.{ .rounds = 1 }, votesUnheardOf);
}

test "sim: cluster never takes back the id of a node it removed" {
    try onCluster(.{ .nodes = 4, .rounds = 2 }, keepsIdRemoved);
}

test "sim: cluster node joins past a seed that never answers" {
    try onCluster(.{ .nodes = 4, .late = 1, .rounds = 1 }, joinsPastSilence);
}

test "sim: cluster node stays when its removal never committed" {
    try onCluster(.{ .nodes = 5, .rounds = 2 }, staysAfterLostRemoval);
}

/// A leader cut from the others gives the lead up by itself, inside
/// two election timeouts and a margin: a client still connected to it
/// is refused there and then, where it would wait for the partition
/// to heal, and the others' leader takes the write.
fn cutOffLeaderStops(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    _: Shape,
) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    try execOnLeader(
        alloc,
        cluster,
        "CREATE TABLE late (id int8 PRIMARY KEY, n int8)",
        "CREATE TABLE",
    );
    try execOnLeader(
        alloc,
        cluster,
        "INSERT INTO late (id, n) VALUES (1, 10)",
        "INSERT 0 1",
    );
    try cluster.converge();

    const first = try cluster.waitForLeader();
    var at = try openWhenUp(cluster, first, cluster.shape.db);
    defer at.close();
    try cluster.isolate(first);
    var waited_ms: u64 = 0;
    while (first.node().?.isLeader()) : (waited_ms += poll_ms) {
        if (waited_ms > 6000) return error.StillLeading;
        fiber.sleepMs(poll_ms);
    }
    const reply = try at.client.query(
        arena.allocator(),
        "INSERT INTO late (id, n) VALUES (3, 30)",
    );
    const refused = reply.err orelse return error.CutOffNodeWrote;
    try testing.expectEqualStrings("not the leader", refused.message);

    try execOnLeader(
        alloc,
        cluster,
        "INSERT INTO late (id, n) VALUES (2, 20)",
        "INSERT 0 1",
    );
    cluster.rejoin(first);
    try cluster.converge();
    for (cluster.members.items) |*member|
        try expectLate(cluster, member, &.{ .{ 1, 10 }, .{ 2, 20 } });
}

/// A node joins a cluster whose log no longer starts at its first
/// entry. What it lacks is not there to send, so it is sent the
/// leader's snapshot, and it is a voter like the rest when the
/// leader is lost after.
fn joinsLate(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    shape: Shape,
) !void {
    try createTables(cluster, try cluster.waitForLeader());
    try cluster.converge();

    var clients: Clients = undefined;
    try clients.init(alloc, cluster);
    defer clients.deinit();

    var rounds: u32 = 0;
    while (true) : (rounds += 1) {
        const lead = try cluster.waitForLeader();
        if (lead.node().?.log.firstIndex() > 1) break;
        if (rounds == shape.rounds) return error.LogNeverTrimmed;

        try checkedRound(alloc, cluster, &clients, shape, .none, lead);
    }

    const reloads = cluster.reloads;
    const joiner = try cluster.add(cluster.dir);
    try cluster.start(joiner);
    try cluster.promote(joiner);
    try cluster.converge();
    try testing.expect(cluster.reloads > reloads);
    try check(alloc, cluster, &clients);
    log.info("node {d} joined after {d} rounds", .{ joiner.id, rounds });

    for (0..2) |_| {
        const lead = try cluster.waitForLeader();
        try checkedRound(alloc, cluster, &clients, shape, .crash, lead);
    }
}

/// One follower and the leader are cut from each other; the third
/// node hears both. The follower asks for votes at every election
/// timeout: the third, which hears the leader, gives none, and the
/// leader leads the same term when the link is back. With ticks this
/// short the follower asks first while its log is still as long as
/// any: an idle leader writes an entry a second (`clockTickLoop`),
/// and a log that misses one gets no vote whoever is heard.
fn lonelyFollowerWaits(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    shape: Shape,
) !void {
    try createTables(cluster, try cluster.waitForLeader());
    try cluster.converge();

    var clients: Clients = undefined;
    try clients.init(alloc, cluster);
    defer clients.deinit();

    const lead = try cluster.waitForLeader();
    const node = lead.node().?;
    const term = node.standing.term;
    const members = cluster.members.items;
    const lonely = if (lead == &members[0]) &members[1] else &members[0];
    log.info("nodes {d} and {d} cut from each other", .{
        lead.id, lonely.id,
    });
    try cluster.net.cut(lead.host, lonely.host);
    try cluster.net.cut(lonely.host, lead.host);

    const cfg = node.config;
    const timeout_ms = cfg.election_timeout_max_ticks * cfg.tick_interval_ms;
    fiber.sleepMs(6 * timeout_ms);
    try testing.expect(node.isLeader());
    try testing.expectEqual(term, node.standing.term);
    try testing.expectEqual(term, lonely.node().?.standing.term);

    cluster.mendNet();
    try cluster.converge();
    try testing.expectEqual(
        term,
        (try cluster.waitForLeader()).node().?.standing.term,
    );
    try checkedRound(
        alloc,
        cluster,
        &clients,
        shape,
        .none,
        try cluster.waitForLeader(),
    );
}

/// A leader that is cut off writes the removal of another node to
/// its log, where it never commits, and is stopped. A start applies
/// the conf entries the log holds up to the commit index and none
/// above, so the node comes back with the other still a peer; the
/// leader chosen meanwhile replaces the entry. The node that was
/// never removed counts in the quorum throughout, as on every other
/// node.
fn startsWithoutRemoval(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    shape: Shape,
) !void {
    try createTables(cluster, try cluster.waitForLeader());
    try cluster.converge();

    var clients: Clients = undefined;
    try clients.init(alloc, cluster);
    defer clients.deinit();

    const first = try cluster.waitForLeader();
    const members = cluster.members.items;
    const spared = if (first == &members[0]) &members[1] else &members[0];
    const peers = first.node().?.peers.count();
    const quorum = first.node().?.quorum_size;

    try cluster.isolate(first);
    var waiter: raft.ProposalWaiter = .{};
    try first.node().?.proposeConfChange(.{
        .change_type = .remove_node,
        .node_id = spared.id,
        .addr = "",
    }, &waiter);
    // Failed as the leader gave up leading: it was in the log.
    try testing.expect(waiter.wait() == .step_down);
    const removal = first.node().?.log.lastIndex();
    cluster.halt(first);

    _ = try cluster.waitForLeader();
    try cluster.start(first);
    // The entry is in the log it started from, above what committed.
    try testing.expect(first.node().?.log.lastIndex() >= removal);
    try testing.expectEqual(peers, first.node().?.peers.count());
    try testing.expectEqual(quorum, first.node().?.quorum_size);

    cluster.rejoin(first);
    try cluster.converge();
    const node = first.node().?;
    try testing.expectEqual(peers, node.peers.count());
    try testing.expect(node.peers.contains(spared.id));
    try testing.expectEqual(quorum, node.quorum_size);
    try testing.expect(!spared.node().?.isShuttingDown());

    try checkedRound(
        alloc,
        cluster,
        &clients,
        shape,
        .crash,
        try cluster.waitForLeader(),
    );
}

/// A pre-vote that `from` grants in `term`, as `node` reads one off
/// the wire.
fn grantPreVote(
    alloc: std.mem.Allocator,
    node: *raft.Node,
    from: u64,
    term: u64,
) !void {
    var writer = try raft.buffers.RequestVoteReplyWriter.init(alloc);
    defer writer.deinit();
    try writer.set(.{
        .term = term,
        .vote_granted = true,
        .from = from,
        .is_prevote = true,
    });
    var buf = try writer.finishWithTail();
    defer buf.deinit();
    try node.handleInbound(buf.bytes.?);
}

/// Two grants that count for nothing, handed to a node as the
/// network would. A pre-vote that reaches a leader: it asked before
/// it won, on a slow link. And one from a learner, which goes on
/// voting until it has applied the entry that made it one: counted,
/// it lets two candidates reach a quorum in one term.
fn countsDueVotes(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    shape: Shape,
) !void {
    try createTables(cluster, try cluster.waitForLeader());
    try cluster.converge();

    var clients: Clients = undefined;
    try clients.init(alloc, cluster);
    defer clients.deinit();

    const first = try cluster.waitForLeader();
    const leads = first.node().?;
    const term = leads.standing.term;
    for (cluster.members.items) |*other| {
        if (other != first) try grantPreVote(alloc, leads, other.id, term);
    }
    try testing.expect(leads.isLeader());
    try testing.expectEqual(term, leads.standing.term);

    // A fourth node, a learner until it is promoted. The members
    // moved when it was added.
    const joiner = try cluster.add(cluster.dir);
    try cluster.start(joiner);
    const members = cluster.members.items;
    const lead = try cluster.waitForLeader();
    const voter = if (lead == &members[0]) &members[1] else &members[0];
    var waited_ms: u64 = 0;
    while (true) : (waited_ms += poll_ms) {
        const peer = voter.node().?.peers.get(joiner.id);
        if (peer != null and peer.?.role == .learner) break;
        if (waited_ms >= converge_ms) return error.NeverALearner;

        fiber.sleepMs(poll_ms);
    }

    // Cut off, the voter asks for pre-votes and gets none: two of
    // the three voters make its quorum, itself and one more.
    try cluster.isolate(voter);
    const asks = voter.node().?;
    const cfg = asks.config;
    fiber.sleepMs(3 * cfg.election_timeout_max_ticks * cfg.tick_interval_ms);
    const asked_in = asks.standing.term;
    try testing.expect(asks.standing.prevoting);
    try grantPreVote(alloc, asks, joiner.id, asked_in);
    try testing.expectEqual(asked_in, asks.standing.term);
    try testing.expect(asks.standing.state == .follower);

    cluster.mendNet();
    try cluster.promote(joiner);
    try cluster.converge();
    try checkedRound(
        alloc,
        cluster,
        &clients,
        shape,
        .crash,
        try cluster.waitForLeader(),
    );
}

/// A vote request from `from` in `term`, with a log as long as
/// `node`'s own, as `node` reads one off the network.
fn askVote(
    alloc: std.mem.Allocator,
    node: *raft.Node,
    from: u64,
    term: u64,
) !void {
    var writer = try raft.buffers.RequestVoteWriter.init(alloc);
    defer writer.deinit();
    try writer.set(.{
        .term = term,
        .candidate_id = from,
        .last_log_index = node.log.lastIndex(),
        .last_log_term = node.log.lastTerm(),
        .is_prevote = false,
    });
    var buf = try writer.finishWithTail();
    defer buf.deinit();
    try node.handleInbound(buf.bytes.?);
}

/// A voter and a learner are each asked for a vote by a node that is
/// in neither's configuration, as a voter is that was added by an
/// entry they have yet to hear is committed. Each gives it: refused,
/// a candidate whose quorum needs one of them is never elected.
fn votesUnheardOf(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    shape: Shape,
) !void {
    try createTables(cluster, try cluster.waitForLeader());
    try cluster.converge();

    var clients: Clients = undefined;
    try clients.init(alloc, cluster);
    defer clients.deinit();

    // The members moved when the learner was added.
    _ = try cluster.add(cluster.dir);
    const members = cluster.members.items;
    const joiner = &members[members.len - 1];
    try cluster.start(joiner);
    var waited_ms: u64 = 0;
    while (true) : (waited_ms += poll_ms) {
        if (joiner.node()) |node| if (node.peers.count() > 0) break;
        if (waited_ms >= converge_ms) return error.NeverAMember;

        fiber.sleepMs(poll_ms);
    }
    const lead = try cluster.waitForLeader();
    const voter = if (lead == &members[0]) &members[1] else &members[0];
    try testing.expect(joiner.node().?.standing.state == .learner);

    const unheard_of: u64 = 99;
    for ([_]*Member{ voter, joiner }) |asked| {
        try cluster.isolate(asked);
        const node = asked.node().?;
        const cfg = node.config;
        // Past hearing the leader, while which nobody gets a vote.
        fiber.sleepMs(
            3 * cfg.election_timeout_max_ticks * cfg.tick_interval_ms,
        );
        const term = node.standing.term + 1;
        try askVote(alloc, node, unheard_of, term);
        try testing.expectEqual(term, node.standing.term);
        try testing.expectEqual(@as(?u64, unheard_of), node.standing.voted_for);

        cluster.mendNet();
        _ = try cluster.waitForLeader();
    }
    // The cluster agrees once it has no learner.
    try cluster.promote(joiner);
    try cluster.converge();
    try checkedRound(
        alloc,
        cluster,
        &clients,
        shape,
        .crash,
        try cluster.waitForLeader(),
    );
}

/// One of three is down through an election of the other two, so
/// its term is behind theirs. Their leader stops and it starts: the
/// one that is left needs its vote, given from the older term.
fn staleTermVotes(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    shape: Shape,
) !void {
    try createTables(cluster, try cluster.waitForLeader());
    try cluster.converge();

    var clients: Clients = undefined;
    try clients.init(alloc, cluster);
    defer clients.deinit();

    const first = try cluster.waitForLeader();
    const members = cluster.members.items;
    const away = if (first == &members[0]) &members[1] else &members[0];
    const term = first.node().?.standing.term;
    cluster.halt(away);
    // The two that are left elect one of them again.
    cluster.halt(first);
    try cluster.start(first);
    const second = try cluster.waitForLeader();
    try testing.expect(second.node().?.standing.term > term);

    cluster.halt(second);
    try cluster.start(away);
    _ = try cluster.waitForLeader();
    try cluster.start(second);
    try cluster.converge();

    try checkedRound(
        alloc,
        cluster,
        &clients,
        shape,
        .crash,
        try cluster.waitForLeader(),
    );
}

/// A voter is removed and stops by itself. Its id is gone for good:
/// no leader adds it again, and started on its old log the node stops
/// once more, by its own log where that has the removal as committed
/// and by the first member it dials where not. A node under a new id
/// takes its place.
fn keepsIdRemoved(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    shape: Shape,
) !void {
    try createTables(cluster, try cluster.waitForLeader());
    try cluster.converge();

    var clients: Clients = undefined;
    try clients.init(alloc, cluster);
    defer clients.deinit();
    try checkedRound(
        alloc,
        cluster,
        &clients,
        shape,
        .none,
        try cluster.waitForLeader(),
    );

    // The leader as often as a follower: it stops on its own entry,
    // which it knows is committed, where a follower is refused.
    if (fiber.random().boolean())
        cluster.putLast(try cluster.waitForLeader());
    try cluster.remove();
    try cluster.stopped();
    try cluster.refusesBack();
    try cluster.startRemoved();
    try cluster.retire();

    const joiner = try cluster.add(cluster.dir);
    try cluster.start(joiner);
    try cluster.promote(joiner);
    try cluster.converge();
    const lead = (try cluster.waitForLeader()).node().?;
    try testing.expectEqual(
        cluster.members.items.len - 1,
        lead.peers.count(),
    );

    try checkedRound(
        alloc,
        cluster,
        &clients,
        shape,
        .crash,
        try cluster.waitForLeader(),
    );
}

/// A node's first seed is a machine that takes its connection and
/// never answers, as one that hangs does. The node gives the seed up
/// when the answer is overdue, and the next seed lets it in: it
/// waited for good before, and never started.
fn joinsPastSilence(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    shape: Shape,
) !void {
    try createTables(cluster, try cluster.waitForLeader());
    try cluster.converge();

    // A listener nobody accepts on: the connect succeeds.
    const silent = std.fmt.comptimePrint("10.0.0.200:{d}", .{raft_port});
    const addr = try fiber.net.IpAddress.parseIpAndPort(silent);
    const was = fiber.setHost(fiber.simnet.hostOf(addr.inner));
    const listener = addr.listen(.{});
    _ = fiber.setHost(was);
    const server = try listener;
    defer server.close();

    const joiner = try cluster.add(cluster.dir);
    cluster.silent_seed = silent;
    const since_ms = utils.coarseMs();
    try cluster.start(joiner);
    cluster.silent_seed = null;
    const took_ms = utils.coarseMs() - since_ms;
    log.info("node {d}: let in after {d} ms", .{ joiner.id, took_ms });
    try testing.expect(took_ms >= 10_000);
    try testing.expect(took_ms < 30_000);

    try cluster.promote(joiner);
    try cluster.converge();
    var clients: Clients = undefined;
    try clients.init(alloc, cluster);
    defer clients.deinit();
    try checkedRound(
        alloc,
        cluster,
        &clients,
        shape,
        .none,
        try cluster.waitForLeader(),
    );
}

/// A node holds the entry that removes it, and so does the leader
/// that wrote it, cut off with it from the three others: they elect
/// their own, and the entry never commits. Started again, the node
/// does not stop on what its log holds above the commit index. The
/// others' leader replaces the entry, and the node is a member as
/// before.
fn staysAfterLostRemoval(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    shape: Shape,
) !void {
    try createTables(cluster, try cluster.waitForLeader());
    try cluster.converge();

    var clients: Clients = undefined;
    try clients.init(alloc, cluster);
    defer clients.deinit();

    const first = try cluster.waitForLeader();
    const members = cluster.members.items;
    const kept = if (first == &members[0]) &members[1] else &members[0];
    const peers = kept.node().?.peers.count();

    for (members) |*other| {
        if (other == first or other == kept) continue;

        for ([_]*Member{ first, kept }) |near| {
            try cluster.net.cut(near.host, other.host);
            try cluster.net.cut(other.host, near.host);
        }
    }
    var waiter: raft.ProposalWaiter = .{};
    try first.node().?.proposeConfChange(.{
        .change_type = .remove_node,
        .node_id = kept.id,
        .addr = "",
    }, &waiter);
    try testing.expect(waiter.wait() == .step_down);
    const removal = first.node().?.log.lastIndex();
    cluster.halt(kept);
    cluster.halt(first);

    _ = try cluster.waitForLeader();
    try cluster.start(kept);
    // The entry reached it: its leader had a whole election timeout
    // to send it before it gave up.
    try testing.expect(kept.node().?.log.lastIndex() >= removal);
    try testing.expect(!kept.node().?.isShuttingDown());
    try cluster.start(first);
    cluster.mendNet();
    try cluster.converge();
    const node = kept.node().?;
    try testing.expect(!node.isShuttingDown());
    try testing.expectEqual(peers, node.peers.count());
    const lead = try cluster.waitForLeader();
    if (lead != kept)
        try testing.expect(lead.node().?.peers.contains(kept.id));

    try checkedRound(
        alloc,
        cluster,
        &clients,
        shape,
        .crash,
        try cluster.waitForLeader(),
    );
}

/// Three nodes are removed, each to stop by itself: a learner, a
/// voter that is up, and a voter that is cut off when it happens and
/// hears of it only when it dials the others once it is back. Nothing
/// either sends meanwhile unseats the leader. The three left then
/// ride out power cuts of their leader with the two that make their
/// quorum.
fn removesNodes(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    shape: Shape,
) !void {
    try createTables(cluster, try cluster.waitForLeader());
    try cluster.converge();

    var clients: Clients = undefined;
    try clients.init(alloc, cluster);
    defer clients.deinit();
    try checkedRound(
        alloc,
        cluster,
        &clients,
        shape,
        .none,
        try cluster.waitForLeader(),
    );

    // A learner never stands, and still has to hear: it dials.
    const joiner = try cluster.add(cluster.dir);
    try cluster.start(joiner);
    var waited_ms: u64 = 0;
    while (true) : (waited_ms += poll_ms) {
        if (joiner.node()) |node| if (node.peers.count() > 0) break;
        if (waited_ms >= converge_ms) return error.NeverAMember;
        fiber.sleepMs(poll_ms);
    }
    try cluster.remove();
    try cluster.retire();

    try removeVoter(cluster, false);
    try checkedRound(
        alloc,
        cluster,
        &clients,
        shape,
        .none,
        try cluster.waitForLeader(),
    );
    try removeVoter(cluster, true);

    var lead = try cluster.waitForLeader();
    try testing.expectEqual(@as(u32, 2), lead.node().?.quorum_size);
    for (0..2) |_| {
        lead = try cluster.waitForLeader();
        try checkedRound(alloc, cluster, &clients, shape, .crash, lead);
    }
}

/// The last node is removed and stops by itself; `cut_off`: while it
/// is cut from the others, which it is until after it was removed.
/// One that did not lead leaves the term as it was: what it asks
/// when it hears no leader moves nobody's term.
fn removeVoter(cluster: *Cluster, cut_off: bool) !void {
    const members = cluster.members.items;
    const leaving = &members[members.len - 1];
    const lead = try cluster.waitForLeader();
    const term = lead.node().?.standing.term;
    const led = lead == leaving;

    if (cut_off) try cluster.isolate(leaving);
    try cluster.remove();
    if (cut_off) cluster.mendNet();
    try cluster.retire();
    if (led or cut_off) return;

    try testing.expectEqual(
        term,
        (try cluster.waitForLeader()).node().?.standing.term,
    );
}

/// One statement on whichever node leads, asked again while a new
/// leader still refuses. Nothing disturbs the cluster meanwhile, so a
/// refusal came before the statement ran.
fn execOnLeader(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    text: String,
    tag: String,
) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var waited_ms: u64 = 0;
    while (waited_ms < converge_ms) : (waited_ms += poll_ms) {
        const lead = try cluster.waitForLeader();
        var at = try openWhenUp(cluster, lead, cluster.shape.db);
        defer at.close();
        at.exec(arena.allocator(), text, tag) catch |err| {
            if (err != error.LeaderMoved) return err;
            fiber.sleepMs(poll_ms);
            continue;
        };
        return;
    }
    return error.NoLeader;
}

/// The rows of `late` on `member` as (id, n), read by key and through
/// the index on `n`.
fn expectLate(
    cluster: *Cluster,
    member: *Member,
    want: []const [2]u64,
) !void {
    var arena = std.heap.ArenaAllocator.init(cluster.alloc);
    defer arena.deinit();
    const arloc = arena.allocator();
    var at = try openWhenUp(cluster, member, cluster.shape.db);
    defer at.close();
    const reads = [_]String{
        "SELECT id, n FROM late",
        "SELECT id, n FROM late WHERE n >= 0 AND n <= 1000",
    };
    for (reads) |text| {
        const reply = try at.ask(arloc, text);
        errdefer log.err("node {d}: {d} rows, {d} wanted: {s}", .{
            member.id, reply.rows.len, want.len, text,
        });
        if (reply.rows.len != want.len) return error.LateRowsDiffer;
        for (want, reply.rows) |row, cols| {
            if (cols.len != 2) return error.WrongColumnCount;
            if (try intOf(cols[0]) != row[0]) return error.LateRowsDiffer;
            if (try intOf(cols[1]) != row[1]) return error.LateRowsDiffer;
        }
    }
}

/// DDL another node ran reaches a table this node has open. Every
/// node reads `late` before its index exists, so each holds the table
/// without it; the leader then makes the index and is lost. The next
/// leader has to write the index too, which shows on the first one:
/// it starts again with nothing held and reads through the index.
fn indexOutlivesItsLeader(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    _: Shape,
) !void {
    const members = cluster.members.items;
    try execOnLeader(
        alloc,
        cluster,
        "CREATE TABLE late (id int8 PRIMARY KEY, n int8)",
        "CREATE TABLE",
    );
    try execOnLeader(
        alloc,
        cluster,
        "INSERT INTO late (id, n) VALUES (1, 10)",
        "INSERT 0 1",
    );
    try cluster.converge();
    for (members) |*member| try expectLate(cluster, member, &.{.{ 1, 10 }});

    const first = try cluster.waitForLeader();
    try execOnLeader(
        alloc,
        cluster,
        "CREATE INDEX late_n ON late (n)",
        "CREATE INDEX",
    );
    try cluster.converge();
    for (members) |*member| try expectLate(cluster, member, &.{.{ 1, 10 }});

    try cluster.crash(first);
    try execOnLeader(
        alloc,
        cluster,
        "INSERT INTO late (id, n) VALUES (2, 20)",
        "INSERT 0 1",
    );
    try execOnLeader(
        alloc,
        cluster,
        "UPDATE late SET n = 11 WHERE id = 1",
        "UPDATE 1",
    );
    try cluster.restart(first);
    try cluster.converge();
    for (members) |*member|
        try expectLate(cluster, member, &.{ .{ 1, 11 }, .{ 2, 20 } });
}

/// A cluster of `shape.nodes` that agrees, handed to `body`, and
/// stopped after it.
fn onCluster(
    shape: Shape,
    comptime body: fn (std.mem.Allocator, *Cluster, Shape) anyerror!void,
) !void {
    const disk = fiber.simDisk() orelse return error.SkipZigTest;
    const net = fiber.simNet() orelse return error.SkipZigTest;
    const clock = fiber.simClock() orelse return error.SkipZigTest;
    const alloc = testing.allocator;

    // Four times what the waits of this shape add up to at their
    // longest, where on S3 the longest disturbance is the outage that
    // outlasts the client's limit. A run past it is stuck and ends
    // with its fibers printed. The runner's `--sim-until` is used
    // when given.
    const run_state = fiber.runtime().simState().?;
    const own_bound = run_state.opts.until_ms == null;
    const disturbed_max_ms = if (shape.store == .s3)
        @max(2 * shape.disturbed_ms, s3_outage_max_ms)
    else
        2 * shape.disturbed_ms;
    const round_max_ms = 2 * (shape.quiet_ms + shape.healed_ms) +
        disturbed_max_ms + 10_000;
    if (own_bound) run_state.opts.until_ms = run_state.elapsedMs() +
        4 * (shape.rounds + 2) * round_max_ms;
    defer if (own_bound) {
        run_state.opts.until_ms = null;
    };

    var tmp = try vfs.TmpDir.init(alloc);
    defer tmp.deinit();
    const store_dir = try std.fmt.allocPrint(alloc, "{s}/store", .{tmp.path});
    defer alloc.free(store_dir);
    try vfs.createDirPath(store_dir);

    // Short pages, so that a listing takes several.
    const s3: ?*sims3.SimS3 = if (shape.store == .s3)
        try sims3.SimS3.start(alloc, .{
            .listen_addr = s3_addr,
            .bucket = s3_bucket,
            .keys = s3_keys,
            .page_keys = 7,
            .slow_ms = s3_slow_ms,
            .seed = fiber.random().int(u64),
        })
    else
        null;
    defer if (s3) |store| store.stop();

    var cluster: Cluster = .{
        .alloc = alloc,
        .disk = disk,
        .net = net,
        .clock = clock,
        .store_dir = store_dir,
        .s3 = s3,
        .own_store = shape.nodes == 1 and shape.store == .dir,
        .dir = tmp.path,
        .shape = shape,
    };
    defer cluster.deinit();
    // A member's address is held across an add.
    try cluster.members.ensureTotalCapacity(alloc, shape.nodes);
    for (0..shape.nodes - shape.late) |_| _ = try cluster.add(tmp.path);

    var stop_supervisor = false;
    var supervisor = try fiber.Group(void).initCapacity(alloc, 1);
    defer supervisor.deinit();
    defer supervisor.wait();
    defer stop_supervisor = true;
    try supervisor.spawn(
        .{},
        Cluster.supervise,
        .{ &cluster, &stop_supervisor },
    );

    // The first node alone, then the others join it, one at a time as
    // an operator adds them, and each is made a voter.
    const members = cluster.members.items;
    try cluster.start(&members[0]);
    _ = try cluster.waitForLeader();
    for (members[1..]) |*member| {
        try cluster.start(member);
        try cluster.promote(member);
    }
    try cluster.converge();
    try body(alloc, &cluster, shape);

    for (cluster.members.items) |*member| cluster.halt(member);
    try testing.expectEqual(@as(u64, 0), cluster.stale_changes);
    if (s3) |store| log.info("the store: {d} objects, {any}", .{
        store.count(), store.statsNow(),
    });
}

/// The clients against a cluster that is disturbed `shape.rounds`
/// times, checked after each.
fn disturb(
    alloc: std.mem.Allocator,
    cluster: *Cluster,
    shape: Shape,
) !void {
    const members = cluster.members.items;
    // The clients take any node from their first statement on, and
    // every node has to know the tables and the bank's money by then.
    try createTables(cluster, try cluster.waitForLeader());
    try cluster.converge();

    var clients: Clients = undefined;
    try clients.init(alloc, cluster);
    defer clients.deinit();

    var kinds: std.ArrayList(Disturbance) = .empty;
    defer kinds.deinit(alloc);
    const quiet: Disturbance =
        if (shape.mostly_cuts and shape.faltering_disks) .falter else .none;
    try kinds.append(alloc, quiet);
    if (shape.mostly_cuts) {
        const cut: Disturbance =
            if (shape.faltering_disks) .falter_cut else .crash_late;
        try kinds.appendNTimes(alloc, cut, 6);
        try kinds.append(alloc, .crash_restart);
    }
    if (shape.partitions)
        try kinds.appendSlice(alloc, &.{ .isolate, .isolate, .one_way });
    if (shape.crashes and !shape.mostly_cuts)
        try kinds.appendSlice(alloc, &.{ .crash, .crash_restart, .crash });
    if (shape.bad_network) try kinds.appendSlice(alloc, &.{
        .bridge, .split, .flap, .reset, .slow, .slow,
    });
    if (shape.bad_disks) try kinds.appendSlice(alloc, &.{
        .wal_errors,   .wal_outage,   .wal_shut,
        .store_errors, .store_outage,
    });
    const falters = shape.faltering_disks and !shape.mostly_cuts;
    if (falters) try kinds.appendSlice(alloc, &.{
        .falter, .falter, .falter_cut, .falter_cut, .falter_cut,
    });
    if (shape.bad_memory)
        try kinds.appendSlice(alloc, &.{ .mem_errors, .mem_errors });
    if (shape.bad_clocks) try kinds.appendSlice(alloc, &.{
        .clock_forward, .clock_back, .clocks_apart,
        .clock_forward, .clock_back, .clocks_apart,
    });
    if (shape.store == .s3) try kinds.appendSlice(alloc, &.{
        .store_errors, .store_errors, .store_outage, .store_slow,
    });
    if (shape.store == .s3 and shape.bad_clocks)
        try kinds.appendSlice(alloc, &.{ .store_clock, .store_clock });

    const rand = fiber.random();
    for (0..shape.rounds) |round| {
        const what = kinds.items[rand.uintLessThan(usize, kinds.items.len)];
        // The leader one time in two: it is the node whose loss the
        // others must make up for.
        const lead = try cluster.waitForLeader();
        const victim = if (rand.boolean())
            lead
        else
            &members[rand.uintLessThan(usize, members.len)];
        log.info("round {d}: {t} node {d}{s}", .{
            round,
            what,
            victim.id,
            if (victim == lead) ", the leader" else "",
        });
        clients.brancher.plan(@intCast(round), what);
        try checkedRound(alloc, cluster, &clients, shape, what, victim);
    }

    // A branch or a drop that every session ended under is sent in a
    // round of the clients alone, where nothing ends one.
    var quiet_rounds: u32 = 0;
    while (!clients.brancher.idle()) : (quiet_rounds += 1) {
        if (quiet_rounds == 3) return error.NeverBranched;

        const lead = try cluster.waitForLeader();
        log.info("a round more, for the brancher", .{});
        clients.brancher.plan(shape.rounds + quiet_rounds, .none);
        try checkedRound(alloc, cluster, &clients, shape, .none, lead);
    }

    // A clean stop loses nothing either.
    try cluster.restartAll();
    try check(alloc, cluster, &clients);
    try leaderLosesItsLog(alloc, cluster, &clients);

    const sites = clients.sites.items;
    for (sites) |*site| {
        const compactions = site.compacted();
        log.info("{s}: {t}, {d} compactions", .{
            site.db, site.state, compactions,
        });
        if (site.state != .live) continue;

        if (shape.compacts) try testing.expect(compactions > 0);
        if (!shape.splits) continue;
        for (members) |*member| try site.expectSplit(member.boot.?);
    }

    var ops: u64 = 0;
    var kept: u32 = 0;
    var lost: u64 = 0;
    // No writer of the first database was shut out for the whole run.
    for (sites[0].writers) |writer| try testing.expect(writer.steps > 0);
    for (sites) |site| for (site.writers) |writer| {
        ops += writer.ops;
        kept += writer.kept_in_flight;
        lost += writer.lost;
    };
    log.info("{d} statements and blocks over {d} rounds and {d} leaders," ++
        " {d} sessions ended under a writer, {d} of them with a" ++
        " statement in flight that was kept; {d} snapshots sent to a" ++
        " node and loaded; {d} times a node gave up", .{
        ops,               shape.rounds,
        cluster.elections, lost,
        kept,              cluster.reloads,
        cluster.gave_up,
    });

    var transfers: u64 = 0;
    var short: u64 = 0;
    var conflicts: [conflict_codes.len]u64 = @splat(0);
    var reads: u64 = 0;
    var behind: u64 = 0;
    var audits: u64 = 0;
    for (sites) |site| {
        for (site.tellers) |teller| {
            transfers += teller.transfers;
            short += teller.short;
            for (&conflicts, teller.conflicts) |*sum, count| sum.* += count;
        }
        for (site.observers) |observer| {
            reads += observer.reads;
            behind += observer.behind;
            audits += observer.audits;
        }
    }
    log.info("bank: {d} transfers, {d} more from an empty account, ended" ++
        " by another transaction: {d} with 40001, {d} with 40P01, {d}" ++
        " with 23505, {d} with 72000; observers: {d} reads, {d} of a" ++
        " node behind, {d} audits", .{
        transfers,    short,        conflicts[0], conflicts[1],
        conflicts[2], conflicts[3], reads,        behind,
        audits,
    });
}
