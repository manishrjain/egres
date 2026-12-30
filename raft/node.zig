// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const fiber = @import("zfiber");
const _diskwal = @import("diskwal.zig");
const zen = @import("buffers_gen");
const utils = @import("utils");
const compression = utils.compression;
const String = utils.String;
const _transport = @import("transport");
const Transport = _transport.Transport;
const _serial = @import("serial");
const Serial = _serial.Serial;
const _metrics = @import("metrics.zig");
const raft_log = std.log.scoped(.raft);

pub const NodeId = _diskwal.NodeId;
pub const State = enum {
    follower,
    candidate,
    leader,
    learner,
};
pub const ConfChange = _diskwal.ConfChange;
pub const ConfChangeType = _diskwal.ConfChangeType;

pub const PeerRole = zen.RoleEnum;

/// Wall seconds from the coarse clock: at most ~1 ms stale, which a
/// second absorbs, and the simulation's virtual clock under a sim. Every
/// clock read the node acts on goes through here.
fn coarseSeconds() u32 {
    return @intCast(@divFloor(utils.coarse_clock.ms(), std.time.ms_per_s));
}

pub const Config = struct {
    id: NodeId,
    cluster_id: u64 = 0,
    listen_addr: String = "",
    tick_interval_ms: u32 = 100,
    heartbeat_ticks: u32 = 2,
    election_timeout_min_ticks: u32 = 10,
    election_timeout_max_ticks: u32 = 20,
    max_entries_per_msg: u32 = 64,
    max_msg_size: u32 = 1_048_576,
    /// Peers within `lockstep_cutoff` of the slowest in-window peer share a
    /// single AppendEntries (built once, fan-out via RefValue). Followers
    /// already at the higher index walk past the duplicate prefix entries
    /// (term-match check) and only WAL-append the new tail. Outliers beyond
    /// this cutoff get their own AE to avoid shipping huge duplicate prefixes.
    lockstep_cutoff: u32 = 32,
    enable_prevote: bool = true,
    /// A leader that a quorum has stopped answering stops leading
    /// (`hearsQuorum`).
    check_quorum: bool = true,
    /// The node starts as a learner: one that joins a cluster through
    /// seeds, until its log names it a voter. It knows no other voter
    /// before its leader reaches it, and as a follower would elect
    /// itself in that time.
    learner: bool = false,

    pub fn validate(self: Config) !void {
        if (self.election_timeout_min_ticks == 0) return error.InvalidConfig;
        if (self.election_timeout_max_ticks < self.election_timeout_min_ticks) return error.InvalidConfig;
        if (self.heartbeat_ticks == 0) return error.InvalidConfig;
        if (self.heartbeat_ticks >= self.election_timeout_min_ticks) return error.InvalidConfig;
    }
};

pub const ConfigError = error{
    InvalidConfig,
};

/// Monotonically-advancing u64 with wait/signal. Used for raft progress
/// markers (applied HLC, commit index, etc.) where many tasks block until
/// the value crosses a target. Re-exported from `fiber.Watermark`.
pub const Watermark = fiber.Watermark;

pub const DiskWAL = @import("diskwal.zig").DiskWAL;
pub const RaftLogError = _diskwal.RaftLogError;

pub const RaftError = error{
    NotLeader,
    InvalidMessage,
    ConfChangeInProgress,
    LastVoter,
    InvalidBytes,
    QueueClosed,
    QueueFull,
    CommitFailed,
    NotCommitted,
    NotReady,
} || RaftLogError || zen.Error;

pub const Peer = struct {
    id: NodeId,
    next_index: u64,
    // Highest log index known to be replicated on this peer (leader view).
    // Raft's `matchIndex[i]` — kept here under the more readable name.
    last_index: u64,
    role: PeerRole,
    addr: String = "",
    /// The tick this peer's last AppendEntries reply arrived on, or
    /// the one this node took the lead on: what the reply reported,
    /// below, counts for an election timeout from then.
    heard_tick: u64 = 0,
    /// The oldest timestamp it still reads at
    /// (`StateMachine.minReadTs`). 0: nothing reported yet.
    min_read_ts: u64 = 0,
    /// The index of the snapshot it has installed: 0 with none
    /// installed, or nothing reported yet.
    snapshot_index: u64 = 0,
    /// Its state machine cannot go on from the snapshot it has.
    needs_snapshot: bool = false,
    /// The tick the snapshot was last sent to it on
    /// (`Node.sendInstallSnapshot`), once a heartbeat at most.
    snapshot_sent_tick: u64 = 0,
};

pub const msg_type_raft = _serial.msg_type_raft;
pub const msg_type_join_request = _serial.msg_type_join_request;

pub const InboundMsg = struct {
    message_type: u16,
    payload: []u8, // owned copy
};

pub const Inbound = String;
pub const Entry = struct {
    term: u64,
    index: u64,
    timestamp: u64 = 0,
};

pub const CommitStatus = enum {
    committed,
    not_leader,
    step_down,
    shutdown,
    pending_conf_change,
    last_voter,
    unknown_node,
    existing_node,
    /// The id was a node's that was removed: it is never used again.
    removed_node,
    invalid_addr,
    invalid_req,
    /// This node's log did not take the entry.
    log_failed,
};

/// What a proposer holds while its proposal is in flight, and where the
/// outcome lands. The node fills `entry` when the proposal is appended
/// (index, term, HLC timestamp), then sets `status` exactly once, at
/// commit or once this node has applied the entry (`after`), or with a
/// failure status when the proposal cannot get there, and notifies. The
/// proposer parks in `wait`, and keeps the struct alive until then.
pub const ProposalWaiter = struct {
    /// When the waiter is finished: at commit (durable on a quorum), or
    /// once this node has applied the entry. The apply fiber finishes an
    /// apply waiter right after the entry, so the proposer parks once
    /// instead of waking at commit and parking again for apply.
    pub const WaitFor = enum { commit, apply };

    wait_for: WaitFor = .commit,
    entry: Entry = .{ .term = 0, .index = 0 },
    status: CommitStatus = .shutdown,
    done: fiber.Notify = .{},

    pub fn wait(self: *ProposalWaiter) CommitStatus {
        self.done.wait();
        if (self.entry.index != 0) {
            const woken_us = utils.timestampNow(.monotonic, .micros);
            _metrics.timeline().record(self.entry.index, .woken, woken_us);
        }
        return self.status;
    }

    /// Node side: the outcome, exactly once.
    fn finish(self: *ProposalWaiter, status: CommitStatus) void {
        self.status = status;
        self.done.notify();
    }
};

/// Proposals waiting for apply, in index order: the main loop pushes
/// each one as its entry is logged, the apply fiber finishes them as
/// the entries apply, and the main loop fails what is left when it
/// stops leading. Each waiter is finished under the lock, by one of
/// the two: it is on its proposer's stack, gone once finished.
/// Unbounded on purpose. The apply fiber drains it only
/// past the commit index, and the main loop advances that after it
/// has pushed, so a bound it waited on wedged the node: 1,024 writes
/// logged behind a slow apply, and nothing committed again.
pub const ApplyWaiters = struct {
    mu: fiber.Mutex(.untracked) = .{},
    list: std.ArrayList(*ProposalWaiter) = .empty,
    /// Finished up to here. The finished prefix is dropped once it is
    /// most of the list, so finishing one moves nothing as a rule.
    head: usize = 0,
    closed: bool = false,

    pub fn deinit(self: *ApplyWaiters, alloc: std.mem.Allocator) void {
        self.list.deinit(alloc);
    }

    /// `error.Closed` once closed: the proposer hears at once.
    pub fn push(
        self: *ApplyWaiters,
        alloc: std.mem.Allocator,
        w: *ProposalWaiter,
    ) error{ Closed, OutOfMemory }!void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        if (self.closed) return error.Closed;
        try self.list.append(alloc, w);
    }

    /// Finish as committed every waiter whose entry is at or below
    /// `applied`, oldest first.
    pub fn finishThrough(self: *ApplyWaiters, applied: u64) void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        while (self.head < self.list.items.len) {
            const w = self.list.items[self.head];
            if (w.entry.index > applied) break;
            self.head += 1;
            w.finish(.committed);
        }
        if (self.head * 2 < self.list.items.len) return;

        const rest = self.list.items[self.head..];
        std.mem.copyForwards(
            *ProposalWaiter,
            self.list.items[0..rest.len],
            rest,
        );
        self.list.items.len = rest.len;
        self.head = 0;
    }

    /// Finish every waiter queued with `status`.
    pub fn failAll(self: *ApplyWaiters, status: CommitStatus) void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        for (self.list.items[self.head..]) |w| w.finish(status);
        self.list.clearRetainingCapacity();
        self.head = 0;
    }

    /// No push lands from now on; what is queued is still failed, by
    /// the drain at shutdown.
    pub fn close(self: *ApplyWaiters) void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        self.closed = true;
    }

    pub fn len(self: *ApplyWaiters) usize {
        self.mu.lock(@src());
        defer self.mu.unlock();
        return self.list.items.len - self.head;
    }
};

/// A worker's id is a u8.
const max_workers = std.math.maxInt(u8) + 1;

/// Where a node stands as of now: its role, the term, and what it has
/// voted and heard in it. Each field is the latest value and nothing
/// older, and a new term begins from the defaults (`Node.stepDown`,
/// `Node.startElection`). Only `term` and `voted_for` outlive a
/// restart (`Node.persistHardState`).
pub const Standing = struct {
    state: State,
    term: u64 = 0,
    /// The node this one voted for in `term`.
    voted_for: ?NodeId = null,
    /// The leader of `term`, once this node has heard it.
    leader_id: ?NodeId = null,
    /// The tick at which the leader in `leader_id` was last heard
    /// (`Node.hearsLeader`).
    leader_heard_tick: u64 = 0,
    /// A pre-vote round is open: `Node.startPreVote` began it, and it
    /// is over once this node stands, leads, steps down or hears a
    /// leader. A grant that arrives after that counts for nothing:
    /// counted, it had a leader stand again against itself, with
    /// its proposers still waiting on entries the next leader cuts.
    prevoting: bool = false,
    /// Ticks since the election timer was started again.
    elapsed_ticks: u32 = 0,
    /// The ticks after which a follower that hears no leader stands:
    /// drawn anew each time the timer starts (`Node.electionTimeout`).
    election_timeout: u32,
};

pub const Node = struct {
    const TimeoutResetReason = enum {
        init,
        grant_vote,
        start_prevote,
        start_election,
        append_entries,
        step_down,
    };

    fn dbg(comptime format: String, args: anytype) void {
        raft_log.debug(format, args);
    }

    /// The replicated state machine interface. The application implements
    /// this (e.g. with forest/applier) and sets node.state_machine.
    pub const StateMachine = struct {
        ctx: *anyopaque,
        /// Apply an entry to the state machine. Returning an error parks the
        /// raft apply loop on this entry: `applyCommits` will sleep briefly
        /// (still polling shutdown) and retry until apply succeeds. The
        /// state machine must NOT loop on transient errors itself — it would
        /// block the raft fiber from observing shutdown.
        applyFn: *const fn (*anyopaque, Entry, String) anyerror!void,
        /// Open the given file ids from the store into the table cache.
        /// Behind the announce prefetch: raft only relays ids, never file
        /// bytes. Single attempt — the caller reports failure (announce
        /// fail-ack).
        ensureFilesFn: ?*const fn (
            *anyopaque,
            []const zen.FileRefStruct,
        ) anyerror!void = null,
        /// Cheap predicate the leader checks in `propose` before
        /// queuing a `.data` proposal — typically "recovery done AND a real
        /// memtable exists". Must be non-blocking. When null, the gate is
        /// treated as always-ready.
        isReadyFn: ?*const fn (*anyopaque) bool = null,
        /// A snapshot entry was just installed on this node, in log order
        /// with the applies around it. The state machine reads what it
        /// needs off the snapshot (its `timestamp` is the read floor).
        snapshotInstallFn: ?*const fn (*anyopaque, *const zen.SnapshotStruct) void = null,
        /// The oldest timestamp this node still reads at, or may yet
        /// begin a read at. Raft carries it to the leader in every
        /// AppendEntries reply, and the leader gives the minimum over
        /// the voters (`Node.peersMinReadTs`) to the state machine to
        /// pick a snapshot's read floor with. 0, or null here: nothing to
        /// report. Called on the raft fiber: must not block.
        minReadTsFn: ?*const fn (*anyopaque) u64 = null,
        /// The state machine cannot go on from the snapshot the log
        /// names: the store no longer holds what it, or an entry
        /// above it, names. The node then asks the leader for its
        /// snapshot in every reply, and does not stand for election.
        /// Null here: never. Called on the raft fiber: must not block.
        needsSnapshotFn: ?*const fn (*anyopaque) bool = null,

        pub fn apply(self: *StateMachine, entry: Entry, data: String) anyerror!void {
            try self.applyFn(self.ctx, entry, data);
        }
        pub fn ensureFiles(
            self: *StateMachine,
            files: []const zen.FileRefStruct,
        ) anyerror!void {
            const f = self.ensureFilesFn orelse return error.NoEnsureFiles;
            try f(self.ctx, files);
        }
        pub fn isReady(self: *StateMachine) bool {
            if (self.isReadyFn) |f| return f(self.ctx);
            return true;
        }
        pub fn snapshotInstall(self: *StateMachine, snap: *const zen.SnapshotStruct) void {
            if (self.snapshotInstallFn) |f| f(self.ctx, snap);
        }
        pub fn minReadTs(self: *StateMachine) u64 {
            if (self.minReadTsFn) |f| return f(self.ctx);
            return 0;
        }
        pub fn needsSnapshot(self: *StateMachine) bool {
            if (self.needsSnapshotFn) |f| return f(self.ctx);
            return false;
        }
    };

    id: NodeId,
    peers: std.AutoArrayHashMapUnmanaged(NodeId, Peer) = .empty,

    standing: Standing,
    log: *DiskWAL,

    /// Commit index. Lockless reads on hot replication paths via `commit_index.load()`;
    /// applyLoop blocks on `commit_index.waitForUntimed(target)`.
    /// Initialized in `init` (the fiber Watermark needs an allocator).
    commit_index: Watermark,
    apply_index: std.atomic.Value(u64),
    /// HLC timestamp of the most-recently applied entry. Progress marker
    /// parallel to `apply_index`. Readers bounded by `read_ts` block until
    /// `applied_ts.load() >= read_ts` via `waitForApplied`.
    /// Initialized in `init` (the fiber Watermark needs an allocator).
    applied_ts: Watermark,
    conf_applied_index: u64,
    pending_conf_change: bool,
    quorum_size: usize,
    /// Stamps the entries this node appends as leader. Raised past the
    /// log's last entry at every election won (`becomeLeader`), so a
    /// leader's timestamps go on from those of the leaders before it.
    hlc: utils.hlc.Clock = .{},

    votes_received: std.AutoHashMap(NodeId, void),
    prevotes_received: std.AutoHashMap(NodeId, void),
    // peers map stores both membership role and replication state.

    tick_count: u64,
    /// Where the apply loop decodes a compressed entry's data
    /// (`compression.maybeUnpack`): one buffer, reused entry after
    /// entry.
    apply_scratch: std.ArrayList(u8) = .empty,
    /// Where `propose` compresses: one buffer for each fiber worker,
    /// by its id, so that proposers on different threads compress at
    /// the same time with no lock, and none allocates once its buffer
    /// has grown to the largest payload it has seen.
    pack_scratch: [max_workers]std.ArrayList(u8) =
        @splat(.empty),
    config: Config,

    allocator: std.mem.Allocator,

    prng: std.Random.DefaultPrng,
    proposal_ch: fiber.Channel(ProposalRequest) = undefined,
    /// Proposals waiting for commit, in index order. `advanceCommitIndex`
    /// finishes them on the main loop, which is also the only appender,
    /// so no lock.
    commit_waiters: std.ArrayList(*ProposalWaiter) = .empty,
    /// Proposals waiting for apply.
    apply_waiters: ApplyWaiters = .{},

    event_notify: fiber.Notify = .{},
    inbound_ch: fiber.Channel(InboundMsg) = undefined,
    /// Two-stage shutdown signal: fire via `shutdown.startShutdown()`
    /// (POSIX signal, fatal path, or the binary). Loops poll it via
    /// `isShuttingDown()`;
    /// fibers that must block until shutdown (the engine's listener
    /// watchers) park on `shutdown.waitForStart(.shutdown, null)`;
    /// `shutdownWatchLoop` reacts by
    /// tearing down everything a raft fiber can park on.
    shutdown: fiber.Shutdown = undefined,

    transport: ?*Transport = null,

    on_conf_applied: ?*const fn (*anyopaque, ConfChange) void = null,
    on_conf_applied_ctx: ?*anyopaque = null,

    state_machine: ?*StateMachine = null,

    /// The log was started over from, or pointed at, a snapshot the
    /// state machine has not loaded (`stopToLoad`): the node is
    /// stopping, and until it has, takes no message and applies
    /// nothing.
    adopted_snapshot: bool = false,
    /// The tick at which a leader whose own removal committed stops
    /// (`leaveSoon`). 0: none.
    leave_tick: u64 = 0,
    /// The ids that were removed, by an entry that is committed or by
    /// the snapshot's word. An id is never used again: no change that
    /// adds one is taken (`confProblem`), and a node that dials in
    /// under one is refused, and stops (`knowsRemoved`). A
    /// connection's fiber reads it too.
    removed: fiber.SafeHashMap(NodeId, void),

    // Announce tracks a fileset that's been announced by the leader, and which
    // nodes have acknowledged it and which have failed — so we know if we have
    // reached quorum or not. Each peer starts at .sent; its batch response
    // flips it to .ok ("I have every announced file") or .fail.
    pending_announce: fiber.SafeHashMap(u64, *Announce),
    /// Announces from the leader, for `announceLoop` to answer.
    announce_ch: fiber.Channel(*zen.AnnounceFilesStruct) = undefined,
    /// Monotonic within a boot, seeded randomly at init (see the seed
    /// derivation there) so ids never repeat across restarts.
    next_announce_id: std.atomic.Value(u64) = std.atomic.Value(u64).init(1),

    pub const Status = enum(u8) {
        sent = 0,
        ok = 1,
        fail = 2,
    };
    const Announce = struct {
        nodes: fiber.SafeHashMap(u64, Status),
    };

    /// Proposal type is the same enum used in the WAL frame's entry_type.
    /// At propose time, callers pass `.data`, `.conf`, `.manifest`, etc. `.any`
    /// is the wildcard filter and never appears as a real proposal.
    pub const ProposalType = zen.EntryTypeEnum;
    const proposal_queue_capacity: usize = 4096;
    /// A leader announces once per flush or compaction, so few are
    /// out at a time; a full queue parks the connection's reader.
    const announce_queue_capacity: usize = 64;
    const announce_loops: usize = 4;
    const ProposalRequest = struct {
        /// The payload as the entry will store it, and the codec it
        /// is in (`compression.maybePack` in `propose`).
        data: []u8,
        codec: compression.Codec = .none,
        proposal_type: ProposalType = .data,
        /// Null: nobody waits (the bootstrap self-add); the entry goes
        /// into the log and that is all.
        waiter: ?*ProposalWaiter,
        /// When it was queued; the timeline gets it once there is an index.
        proposed_us: i64,
    };

    pub fn init(
        allocator: std.mem.Allocator,
        peers: []const Peer,
        log: *DiskWAL,
        config: Config,
    ) !*Node {
        try config.validate();
        // Per boot: the election jitter must differ between nodes and
        // the announce base between boots. Under a sim the draw comes
        // from the run's seed, so a replay elects the same.
        const seed = fiber.random().int(u64);
        var prng = std.Random.DefaultPrng.init(seed);
        // Random per-boot base for announce ids: a restarted announcer must
        // not mint ids colliding with its pre-restart announces still in
        // flight (a follower's slow download finishing after the restart
        // would tally its stale response into the new announce of the same
        // id). Responses are routed by sender_id, so only self-across-
        // restart collisions exist; within a boot fetchAdd keeps ids unique.
        const announce_base = prng.random().int(u64);
        const node = try allocator.create(Node);
        node.* = .{
            .id = config.id,
            .standing = .{
                .state = if (config.learner) .learner else .follower,
                .election_timeout = config.election_timeout_min_ticks,
            },
            .log = log,
            .apply_index = std.atomic.Value(u64).init(0),
            .conf_applied_index = 0,
            .pending_conf_change = false,
            .quorum_size = 1,
            .votes_received = std.AutoHashMap(NodeId, void).init(allocator),
            .prevotes_received = std.AutoHashMap(NodeId, void).init(allocator),
            .tick_count = 0,
            .config = config,
            .allocator = allocator,
            .prng = prng,
            .pending_announce = fiber.SafeHashMap(u64, *Announce)
                .init(allocator),
            .next_announce_id = std.atomic.Value(u64).init(announce_base),
            .removed = fiber.SafeHashMap(NodeId, void).init(allocator),
            .commit_index = Watermark.init(allocator),
            .applied_ts = Watermark.init(allocator),
        };
        node.proposal_ch = fiber.Channel(ProposalRequest).initAlloc(
            allocator,
            proposal_queue_capacity,
        ) catch |err| {
            allocator.destroy(node);
            return err;
        };
        node.inbound_ch = fiber.Channel(InboundMsg).initAlloc(
            allocator,
            1024,
        ) catch |err| {
            node.proposal_ch.deinit();
            allocator.destroy(node);
            return err;
        };
        node.announce_ch = fiber.Channel(*zen.AnnounceFilesStruct).initAlloc(
            allocator,
            announce_queue_capacity,
        ) catch |err| {
            node.inbound_ch.deinit();
            node.proposal_ch.deinit();
            allocator.destroy(node);
            return err;
        };
        node.shutdown = fiber.Shutdown.init(allocator);
        // Every field is set: a failure from here frees the node as
        // `deinit` does, once the log's writer can call it no more.
        errdefer {
            node.log.stopWriter();
            node.deinit();
        }
        node.log.on_written = .{ .ctx = node, .call = onWritten };
        node.log.onFailed(.{ .ctx = node, .call = onLogFailed });
        for (peers) |peer| {
            try node.peers.put(allocator, peer.id, peer);
        }
        node.recomputeQuorum();
        node.resetElectionTimeout(.init);

        // Seed the HLC clock with the current wall-clock second so peek()
        // returns a sensible value even before the first `next()` call.
        node.hlc.seed(.{ .seconds = coarseSeconds(), .logical = 0 });

        // If a snapshot is on disk, resume apply from snapshot.index+1.
        // The storage layer's `recoverFromSnapshot` (in the engine) handles
        // installing the snapshot's manifest + fetching missing SSTs before
        // the apply gate opens. commit_index is safe to seed here too: the
        // snapshot was built strictly from committed entries.
        const snap_idx = node.log.snapshot().index;
        if (snap_idx > 0) {
            node.apply_index.store(snap_idx, .release);
            raft_log.info("node {d}: post-snapshot startup, apply_index={d}", .{ node.id, snap_idx });
        }

        // commit_index = max(snap.index, min(persisted_ci, lastIndex)).
        //
        // - persisted_ci is written periodically by `commitPersistLoop`, so
        //   restart can resume apply without first waiting for a new
        //   current-term commit (Raft's prior-term commitment rule). Safe
        //   per the Leader Completeness Property — committed entries stay
        //   committed across restarts.
        // - Cap by lastIndex: if the WAL was truncated during opening
        //   (e.g. tail discarded by chain check), persisted_ci could
        //   reference entries that no longer exist on disk; never advance
        //   commit_index past what we actually have.
        // - Floor by snap.index: snapshots are built strictly from
        //   committed entries, so commit_index is at least snap.index.
        const persisted_ci = node.log.hardState().commit_index;
        const last_idx = node.log.lastIndex();
        const initial_ci = @max(snap_idx, @min(persisted_ci, last_idx));
        if (initial_ci > 0) {
            node.commit_index.advance(initial_ci);
            if (persisted_ci > snap_idx) {
                raft_log.info("node {d}: restored commit_index={d} (snap={d} persisted={d} last={d})", .{
                    node.id, initial_ci, snap_idx, persisted_ci, last_idx,
                });
            }
        }

        // Restore persisted state from WAL if present. After the commit
        // index: the conf entries up to it are the ones replayed.
        if (node.log.lastIndex() > 0) {
            raft_log.info("node {d}: restoring state from WAL", .{node.id});
            node.restoreState();
            node.restoreConfState();
            // A member the log names is missing (`confFailed`).
            if (node.shutdown.hasFailed()) return error.OutOfMemory;
            raft_log.info("node {d}: state restored, term={d} peers={d} quorum={d}", .{
                node.id, node.standing.term, node.peers.count(), node.quorum_size,
            });
            // Raise the HLC clock past the most recent log entry's timestamp,
            // so a newly-elected leader's future `next()` values are strictly
            // past every previously-committed one.
            const seed_ts = node.log.lastTimestamp();
            if (seed_ts != 0) {
                node.hlc.seed(utils.hlc.HLC.fromU64(seed_ts));
            }
        }

        dbg(
            "init node={d} state={s} term={d} election_timeout={d} quorum={d} seed=0x{x}",
            .{
                node.id,
                @tagName(node.standing.state),
                node.standing.term,
                node.standing.election_timeout,
                node.quorum_size,
                seed,
            },
        );
        return node;
    }

    /// Reject every proposal still queued and fail every waiter parked
    /// on a commit or apply with `.shutdown`. For after the raft loops
    /// have exited: nothing resolves them any more, and the fibers that
    /// own them (SQL statements mid-commit) must run their error paths
    /// while the state they touch is still alive. Idempotent; `deinit`
    /// calls it too.
    pub fn abortPending(self: *Node) void {
        self.proposal_ch.close(.graceful);
        self.rejectQueued(.shutdown);
        self.failAllPendingCallbacks(.shutdown);
    }

    pub fn deinit(self: *Node) void {
        self.apply_scratch.deinit(self.allocator);
        for (&self.pack_scratch) |*scratch| scratch.deinit(self.allocator);

        self.abortPending();
        self.proposal_ch.deinit();
        self.commit_waiters.deinit(self.allocator);
        self.apply_waiters.deinit(self.allocator);
        self.removed.deinit();
        // Fires startShutdown() (idempotent) then joins the signal-watcher
        // fiber (if install() was used) before freeing — nothing stays
        // parked.
        self.shutdown.deinit();

        self.inbound_ch.close(.graceful);
        while (self.inbound_ch.tryReceive()) |msg| {
            self.allocator.free(msg.payload);
        } else |_| {}
        self.inbound_ch.deinit();
        self.announce_ch.close(.graceful);
        while (self.announce_ch.tryReceive()) |ann| {
            ann.destroy(self.allocator);
        } else |_| {}
        self.announce_ch.deinit();
        self.votes_received.deinit();
        self.prevotes_received.deinit();
        for (self.peers.values()) |p| {
            if (p.addr.len > 0) self.allocator.free(p.addr);
        }
        self.peers.deinit(self.allocator);
        // Free the watermark waiter tables. `shutdownWatchLoop` already
        // `close()`d both, so no fiber is still parked on them here.
        self.commit_index.deinit();
        self.applied_ts.deinit();
        // Empty here: announceAndWaitForFileQuorum removes its own entry
        // via defer before returning.
        self.pending_announce.deinit();
        self.allocator.destroy(self);
    }

    /// Create and start the transport. Must be called inside a fiber coroutine.
    pub fn initTransport(self: *Node) !void {
        const tr = try self.allocator.create(Transport);
        tr.* = try Transport.init(self.allocator, .{
            .self_id = self.id,
            .cluster_id = self.config.cluster_id,
            .listen_addr = self.config.listen_addr,
            .ctx = @ptrCast(self),
            .on_message_p0 = &handleP0Message,
            .on_message_p1 = &handleP1Message,
            .is_removed = &knowsRemoved,
            .on_removed = &toldRemoved,
        });
        self.transport = tr;

        // run() starts accept/dial loops. addPeer after run() so dial loops
        // are only spawned once (run() spawns for existing peers, addPeer
        // spawns for new ones).
        try tr.run();

        // Register existing peers so dial loops start.
        var peer_it = self.peers.iterator();
        while (peer_it.next()) |kv| {
            const peer = kv.value_ptr.*;
            if (peer.addr.len > 0) {
                tr.addPeer(peer.id, peer.addr) catch |err| {
                    raft_log.err("failed to add restored peer {d}: {s}", .{ peer.id, @errorName(err) });
                    // A start with a member it never dials is none.
                    if (err == error.OutOfMemory) return err;
                };
            }
        }
    }

    pub fn deinitTransport(self: *Node) void {
        if (self.transport) |tr| {
            // The loop that drained it is gone. A connection's reader
            // parked on it while full never sees its connection close.
            self.inbound_ch.close(.graceful);
            tr.deinit();
            self.allocator.destroy(tr);
            self.transport = null;
        }
    }

    /// For the transport, which refuses a node that was removed.
    fn knowsRemoved(ctx: *anyopaque, id: u64) bool {
        const self: *Node = @ptrCast(@alignCast(ctx));
        return self.removed.contains(id);
    }

    /// For the transport: a member refused this node as removed.
    fn toldRemoved(ctx: *anyopaque) void {
        const self: *Node = @ptrCast(@alignCast(ctx));
        self.leave();
    }

    fn noteRemoved(self: *Node, id: NodeId) void {
        self.removed.put(id, {}) catch |err| self.confFailed(id, err);
    }

    /// The ids a snapshot is to name as removed, the caller's to free.
    fn removedIds(self: *Node) ![]u64 {
        var gone: std.ArrayList(u64) = .empty;
        errdefer gone.deinit(self.allocator);
        var it = self.removed.iterator();
        defer it.deinit();
        while (it.next()) |kv| try gone.append(self.allocator, kv.key_ptr.*);
        return gone.toOwnedSlice(self.allocator);
    }

    // handleP0Message would be called concurrently via multiple Serial listener coroutines.
    fn handleP0Message(ctx: *anyopaque, conn: *Serial, message_type: u16, payload: String) void {
        const self: *Node = @ptrCast(@alignCast(ctx));
        switch (message_type) {
            _serial.msg_type_raft => {
                const owned = self.allocator.dupe(u8, payload) catch return;
                self.inbound_ch.send(.{
                    .message_type = message_type,
                    .payload = owned,
                }) catch {
                    self.allocator.free(owned);
                    return;
                };
                self.event_notify.notify();
            },
            _serial.msg_type_join_request => {
                // Handle join requests in the Serial reader's coroutine directly.
                // This blocks the reader until the join is processed, which is fine —
                // the joiner waits for a response anyway.
                self.handleJoinRequest(conn, payload);
            },
            else => {},
        }
    }

    // -- join request handling (server side) --

    pub const JoinReason = struct {
        pub const ok: u32 = 0;
        pub const not_leader: u32 = 1;
        pub const cluster_mismatch: u32 = 2;
        pub const conf_change_rejected: u32 = 3;
        pub const invalid_addr: u32 = 4;
    };

    fn handleJoinRequest(self: *Node, conn: *Serial, payload: String) void {
        const parsed = zen.parseMessageWithTail(payload) catch return;
        switch (parsed) {
            .JoinRequest => |req| {
                if (req.clusterId() != self.config.cluster_id) {
                    self.sendJoinResponse(conn, false, self.getLeaderId(), JoinReason.cluster_mismatch);
                    return;
                }
                if (!self.isLeader()) {
                    self.sendJoinResponse(conn, false, self.getLeaderId(), JoinReason.not_leader);
                    return;
                }
                const peer_id: NodeId = @intCast(req.nodeId());
                if (peer_id == self.id or self.peers.contains(peer_id)) {
                    dbg("handleJoinRequest: peer {d} already part of the cluster", .{peer_id});
                    self.sendJoinResponse(conn, true, self.id, JoinReason.ok);
                    return;
                }

                var w: ProposalWaiter = .{};
                self.proposeConfChange(.{
                    .change_type = .add_learner,
                    .node_id = @intCast(req.nodeId()),
                    .addr = req.addr(),
                }, &w) catch |err| {
                    raft_log.err("join proposeConfChange failed: {s}", .{@errorName(err)});
                    self.sendJoinResponse(conn, false, self.id, JoinReason.conf_change_rejected);
                    return;
                };
                const status = w.wait();
                const accepted = status == .committed or status == .existing_node;
                self.sendJoinResponse(conn, accepted, self.id, if (accepted) JoinReason.ok else JoinReason.conf_change_rejected);
            },
            else => {},
        }
    }

    fn sendJoinResponse(self: *Node, conn: *Serial, accepted: bool, leader_id: ?NodeId, reason_code: u32) void {
        const leader_addr: String = if (leader_id) |lid| blk: {
            if (lid == self.id) break :blk self.config.listen_addr;
            if (self.peers.get(lid)) |peer| break :blk peer.addr;
            break :blk "";
        } else "";
        var writer = zen.JoinResponseWriter.init(self.allocator) catch return;
        defer writer.deinit();
        writer.set(.{
            .accepted = accepted,
            .leader_id = if (leader_id) |lid| lid else 0,
            .reason_code = reason_code,
            .leader_addr = leader_addr,
        }) catch return;
        var reply_buf = writer.finishWithTail() catch return;
        defer reply_buf.deinit();
        const bytes = reply_buf.bytes orelse return;
        conn.send(_serial.msg_type_join_request, bytes) catch |err| {
            raft_log.err("sendJoinResponse failed: {s}", .{@errorName(err)});
        };
    }

    // --- join handling end

    fn handleP1Message(ctx: *anyopaque, conn: *Serial, message_type: u16, payload: String) void {
        _ = conn; // dispatch only relays ids; responses go via the transport
        const self: *Node = @ptrCast(@alignCast(ctx));
        switch (message_type) {
            _serial.msg_type_announce => {
                const parsed = zen.parseMessageWithTail(payload) catch {
                    raft_log.err("announce: invalid message", .{});
                    return;
                };
                // Opening the files can take seconds of downloads, and
                // this reader carries every other message from the
                // peer: `announceLoop` answers. It outlives `payload`,
                // so it is handed an owned copy.
                const ann = switch (parsed) {
                    .AnnounceFiles => |r| r.toStruct(self.allocator) catch |err| {
                        raft_log.err("announce: toStruct failed: {s}", .{@errorName(err)});
                        return;
                    },
                    else => return,
                };
                // Closed by the stop: nobody is left to answer.
                self.announce_ch.send(ann) catch ann.destroy(self.allocator);
            },
            _serial.msg_type_announce_resp => {
                const parsed = zen.parseMessageWithTail(payload) catch {
                    raft_log.err("announce_resp: invalid message", .{});
                    return;
                };
                switch (parsed) {
                    .AnnounceFilesResp => |resp| self.onAnnounceResp(resp),
                    else => {},
                }
            },
            else => {},
        }
    }

    /// Announce a batch of file ids (already in the store, put by the
    /// caller) to all peers, and wait until a quorum of nodes (self
    /// included) has every one open. A prefetch optimization: followers
    /// open the tables from the store on the announce and batch-ack, so
    /// the manifest entry lands on nodes whose table cache already holds
    /// them and their apply loops never stall. The apply-time open
    /// remains the backstop.
    pub fn announceAndWaitForFileQuorum(
        self: *Node,
        files: []const zen.FileRefStruct,
    ) !void {
        const tr = self.transport orelse return error.NoTransport;

        const announce_id = self.next_announce_id.fetchAdd(1, .monotonic);
        const ann = try self.allocator.create(Announce);
        ann.* = .{
            .nodes = fiber.SafeHashMap(u64, Status).init(self.allocator),
        };
        {
            // This frame's until the table holds it.
            errdefer {
                ann.nodes.deinit();
                self.allocator.destroy(ann);
            }
            var peer_it = self.peers.iterator();
            while (peer_it.next()) |kv| try ann.nodes.put(kv.key_ptr.*, .sent);
            try self.pending_announce.put(announce_id, ann);
        }
        defer if (self.pending_announce.fetchRemove(announce_id)) |kv| {
            kv.value.nodes.deinit();
            self.allocator.destroy(kv.value);
        };

        const payload = try zen.marshalRoot(self.allocator, zen.AnnounceFilesStruct{
            .announce_id = announce_id,
            .sender_id = self.id,
            // marshalTo only reads; the Struct field is mutable because a
            // parsed Struct owns its slice.
            .files = @constCast(files),
        });
        // Wrap once; sendMsg incrRefs per peer enqueued, no per-peer copy.
        const value = utils.RefValue.init(self.allocator, payload) catch |err| {
            self.allocator.free(payload);
            return err;
        };
        defer value.decrRef();
        var peer_it = self.peers.iterator();
        while (peer_it.next()) |kv| {
            tr.sendMsg(kv.key_ptr.*, .p1, _serial.msg_type_announce, value) catch {};
        }

        // Poll the tallies. Enough oks (self included) → quorum holds the
        // files. Enough fails that ok can never reach quorum → error out
        // rather than spin forever (written addition-only: usize).
        while (true) {
            // A leader cut off from the others stays one, so a stop
            // has to end this wait itself.
            if (self.isShuttingDown()) return error.ShuttingDown;
            if (!self.isLeader()) return error.NotLeader;
            if (ann.nodes.countValue(.ok) + 1 >= self.quorum_size) return;
            if (ann.nodes.countValue(.fail) + self.quorum_size > ann.nodes.count() + 1) {
                return error.FileQuorumFailed;
            }
            fiber.sleepMs(10);
        }
    }

    fn onAnnounceResp(self: *Node, resp: zen.AnnounceFilesRespReader) void {
        const ann = self.pending_announce.get(resp.announceId()) orelse return;
        const status: Status = switch (resp.status()) {
            .ok => .ok,
            .fail => .fail,
            else => return,
        };
        if (status == .fail) {
            raft_log.warn("announce {d}: node {d} failed: {s}", .{
                resp.announceId(), resp.nodeId(), resp.failError(),
            });
        }
        ann.nodes.put(resp.nodeId(), status) catch return;
    }

    /// Answers the announces the connections' readers queue, until
    /// the stop closes the queue. Several run, so that one announce
    /// with a long download does not hold up the next.
    pub fn announceLoop(self: *Node) void {
        while (true) {
            const ann = self.announce_ch.receive() catch return;
            defer ann.destroy(self.allocator);
            if (self.isShuttingDown()) continue;

            self.handleFileAnnounce(ann);
        }
    }

    /// Open every announced file (the state machine opens them from
    /// the store into its table cache), then send the announcer one
    /// batch response.
    fn handleFileAnnounce(self: *Node, ann: *zen.AnnounceFilesStruct) void {
        var status: zen.AnnounceStatusEnum = .ok;
        var fail_error: String = "";
        if (self.state_machine) |sm| {
            sm.ensureFiles(ann.files) catch |err| {
                status = .fail;
                fail_error = @errorName(err);
            };
        } else {
            status = .fail;
            fail_error = "NoStateMachine";
        }

        const payload = zen.marshalRoot(self.allocator, zen.AnnounceFilesRespStruct{
            .announce_id = ann.announce_id,
            .node_id = self.id,
            .status = status,
            .fail_error = fail_error,
        }) catch |err| {
            raft_log.err("announce {d}: marshal resp failed: {s}", .{ ann.announce_id, @errorName(err) });
            return;
        };
        const tr = self.transport orelse {
            self.allocator.free(payload);
            return;
        };
        const value = utils.RefValue.init(self.allocator, payload) catch {
            self.allocator.free(payload);
            return;
        };
        defer value.decrRef();
        // Via the transport, not the announce's conn: the conn can be torn
        // down and replaced while we were fetching.
        tr.sendMsg(ann.sender_id, .p1, _serial.msg_type_announce_resp, value) catch |err| {
            raft_log.err("announce {d}: resp send failed: {s}", .{ ann.announce_id, @errorName(err) });
        };
    }

    /// Restore hard state (term, voted_for) from WAL on restart.
    /// commit_index is not persisted — the leader re-sends it via AppendEntries.
    pub fn restoreState(self: *Node) void {
        const hs = self.log.hardState();
        self.standing.term = hs.current_term;
        self.standing.voted_for = if (hs.voted_for == 0) null else hs.voted_for;
        dbg("restoreState node={d} term={d} voted_for={?d}", .{
            self.id, self.standing.term, self.standing.voted_for,
        });
    }

    /// Restore cluster membership from the snapshot's conf_state and
    /// the conf entries up to the commit index. Updates the node's
    /// peers map in place. After this, the caller can iterate
    /// node.peers to hand addresses to the transport.
    ///
    /// An entry above the commit index may yet be replaced by a
    /// leader, and none was applied before the stop: the commit index
    /// is written before a conf entry takes effect
    /// (`applyConfChanges`), so this is the membership the node
    /// stopped with.
    pub fn restoreConfState(self: *Node) void {
        const snap = self.log.snapshot();
        if (snap.conf_state) |cs| {
            for (cs.peers) |p| {
                const role: PeerRole = p.role;
                if (p.id == self.id) {
                    // Restore our own role from conf state.
                    self.standing.state =
                        if (role == .learner) .learner else .follower;
                } else {
                    self.addPeer(p.id, role, p.addr);
                }
            }
            for (cs.removed) |id| self.noteRemoved(id);
        }

        const ci = self.commit_index.load();
        const start = if (snap.index > 0) snap.index + 1 else self.log.firstIndex();
        if (start > ci) {
            self.conf_applied_index = ci;
            self.recomputeQuorum();
            return;
        }
        var lo = start;
        while (lo <= ci) {
            var result = while (true) {
                break self.log.entriesRange(.{ .lo = lo, .hi = ci + 1, .ty = .conf }) catch |err| {
                    utils.logEvery(.err, 5, "restoreConfState: " ++
                        "entriesRange failed: {}, retrying", .{err});
                    fiber.sleepMs(1000);
                    continue;
                };
            };
            defer result.deinit();
            for (result.entries) |entry| {
                lo = entry.index + 1;
                const reader = zen.LogEntryReader.parseRoot(entry.bytes) catch continue;
                const cc_reader = reader.confChange() orelse continue;
                const cc = self.decodeConfChange(cc_reader) catch continue;
                // Its own removal stops the node. Left to the loop
                // (`applyConfChanges`): what starts the node expects
                // one that is not stopping yet.
                if (cc.node_id == self.id and cc.change_type == .remove_node) {
                    self.conf_applied_index = entry.index - 1;
                    self.recomputeQuorum();
                    return;
                }
                self.applyConfChange(cc);
            }
            if (result.eof) break;
        }
        self.conf_applied_index = ci;
        self.recomputeQuorum();
        dbg("restoreConfState node={d} peers={d} quorum={d}", .{
            self.id, self.peers.count(), self.quorum_size,
        });
        var peer_it = self.peers.iterator();
        while (peer_it.next()) |kv| {
            const p = kv.value_ptr.*;
            dbg("  peer id={d} role={s} addr={s} match={d} next={d}", .{
                p.id, @tagName(p.role), p.addr, p.last_index, p.next_index,
            });
        }
    }

    /// Build the current conf state from the peers map (including self).
    /// Caller must deinit the returned ConfState.
    /// Apply a `.snapshot` log entry, at `entry_index`: parse the
    /// marshalled SnapshotStruct, install it via `setSnapshot`, which
    /// keeps the entry as its durable copy, then trim log files below
    /// it. Idempotent — skips if the snapshot index is at or below the
    /// current snapshot, as a restart's replay of the installed one is.
    /// The state machine's data is not touched (the Forest is updated by
    /// the normal `.manifest` applies; this only affects WAL state), but
    /// it is told (`snapshotInstalled`), in log order.
    fn applySnapshotEntry(
        self: *Node,
        payload: String,
        entry_index: u64,
    ) !void {
        const new_snap = try zen.SnapshotReader.parseRoot(payload);
        const cur = self.log.snapshot();
        if (new_snap.index() <= cur.index) return;

        const snap_ptr = try new_snap.toStruct(self.allocator);
        defer {
            snap_ptr.deinit(self.allocator);
            self.allocator.destroy(snap_ptr);
        }
        try self.log.setSnapshot(snap_ptr.*, entry_index);
        self.log.compactUntil(snap_ptr.index) catch |err| {
            raft_log.warn("compactUntil({d}): {s}", .{ snap_ptr.index, @errorName(err) });
        };
        raft_log.info("snapshot installed: index={d} term={d} bytes={d}", .{
            snap_ptr.index, snap_ptr.term, snap_ptr.data.len,
        });
        if (self.state_machine) |sm| sm.snapshotInstall(snap_ptr);
    }

    pub fn confState(self: *Node) !_diskwal.ConfState {
        const gone = try self.removedIds();
        errdefer self.allocator.free(gone);
        const total = self.peers.count() + 1; // +1 for self
        var cs_peers = try self.allocator.alloc(_diskwal.ConfStatePeer, total);
        errdefer self.allocator.free(cs_peers);
        @memset(cs_peers, .{});

        // Add self, with the address the others dial: a node that
        // restores this state has no other record of it.
        cs_peers[0] = .{
            .id = self.id,
            .addr = try self.allocator.dupe(u8, self.config.listen_addr),
            .role = if (self.standing.state != .learner) .voter else .learner,
        };

        var i: usize = 1;
        for (self.peers.values()) |peer| {
            cs_peers[i] = .{
                .id = peer.id,
                .addr = try self.allocator.dupe(u8, peer.addr),
                .role = peer.role,
            };
            i += 1;
        }
        return .{ .peers = cs_peers, .removed = gone };
    }

    /// Parks until the shutdown signal fires — `shutdown.startShutdown()`
    /// from any source (a POSIX signal via `shutdown.install()`, an
    /// internal fatal path, or the binary) — then closes everything a
    /// raft loop can park on
    /// so all of them unwind. Runs as one of the loop-group fibers
    /// (`blockingRunAllLoops`, test cluster harness), so the teardown is
    /// joined with the loops it wakes. `wait()` returns immediately if
    /// shutdown already started, so spawn order doesn't matter.
    pub fn shutdownWatchLoop(self: *Node) void {
        _ = self.shutdown.waitForStart(.shutdown, null);
        self.proposal_ch.close(.graceful);
        self.announce_ch.close(.graceful);
        // Wake mainLoop's blocked wait() so it observes shutdown and returns
        // (Notify has no close — a notify is the shutdown poke).
        self.event_notify.notify();
        // Stop the apply queue before the apply loop: from here a
        // waiter that misses the queue is failed inline with .shutdown
        // (`push` fails once closed), and the ones already queued are
        // still popped, by `applyLoop` failing them on its way out.
        // The order matters: the apply loop drains once, as it exits,
        // so nothing may be queued after that drain. Before this, the
        // queued waiters lived until deinit's failAllPendingCallbacks,
        // which runs after Engine.wait has joined the loop group; a
        // clock tick in flight at SIGTERM sat in that group waiting
        // for its apply, so the join waited on deinit and deinit on
        // the join.
        self.apply_waiters.close();
        // Wake applyLoop + any pending proposeAndWaitForApply / waitForApplied
        // callers with error.Closed.
        self.commit_index.close();
        self.applied_ts.close();
    }

    pub fn isShuttingDown(self: *const Node) bool {
        return self.shutdown.isStopping();
    }

    /// The oldest timestamp a voter other than this node still reads
    /// at, from what each last reported in an AppendEntries reply
    /// (`Peer.min_read_ts`); maxInt when none constrains: this node is
    /// not the leader, has no voting peer, or has heard from none
    /// lately. For the state machine, which asks once per snapshot it
    /// proposes, so it is worked out here and not kept.
    ///
    /// A voter not heard from for an election timeout is left out: it
    /// is down or cut off, and holding the floor for it would stop
    /// garbage collection for the group. A read it still has open is
    /// refused, not misread, once it catches up to a floor above it.
    pub fn peersMinReadTs(self: *const Node) u64 {
        var oldest: u64 = std.math.maxInt(u64);
        if (self.standing.state != .leader) return oldest;

        for (self.peers.values()) |peer| {
            if (peer.role != .voter or peer.min_read_ts == 0) continue;
            if (!self.heardLately(&peer)) continue;
            oldest = @min(oldest, peer.min_read_ts);
        }
        return oldest;
    }

    /// The index of the oldest snapshot a member this leader hears
    /// from would restart from, this node's included: what the shared
    /// store must still hold. 0 while such a member has none, or has
    /// yet to say.
    ///
    /// A member not heard from for an election timeout is left out,
    /// as `peersMinReadTs` leaves it out: it would hold every file
    /// retired since it went. Should the store no longer hold what
    /// its snapshot names when it is back, it asks for the leader's
    /// (`StateMachine.needsSnapshot`).
    pub fn heldSnapshotIndex(self: *Node) u64 {
        var held = self.log.snapshotIndex();
        for (self.peers.values()) |peer| {
            if (!self.heardLately(&peer)) continue;
            held = @min(held, peer.snapshot_index);
        }
        return held;
    }

    fn heardLately(self: *const Node, peer: *const Peer) bool {
        const stale = self.config.election_timeout_max_ticks;
        return self.tick_count - peer.heard_tick <= stale;
    }

    /// Whether a quorum of the voters, this node among them, answered
    /// lately. Twice the election timeout: a new leader's first
    /// message has a round trip to make on a slow link before any
    /// peer can have answered, and the election that made it leader
    /// took as long.
    fn hearsQuorum(self: *const Node) bool {
        const stale = 2 * self.config.election_timeout_max_ticks;
        var heard: usize = 1;
        for (self.peers.values()) |peer| {
            if (peer.role != .voter) continue;
            if (self.tick_count - peer.heard_tick <= stale) heard += 1;
        }
        return heard >= self.quorum_size;
    }

    /// A leader stops leading in its own term, which no message asked
    /// of it: the term and its vote stay, so it cannot vote twice in
    /// a term it led.
    fn abdicate(self: *Node) void {
        self.standing.state = .follower;
        self.standing.leader_id = null;
        self.standing.elapsed_ticks = 0;
        self.resetElectionTimeout(.step_down);
        self.failAllPendingCallbacks(.step_down);
    }

    /// Returns true if a heartbeat is due (leader only).
    pub fn tick(self: *Node) RaftError!bool {
        self.tick_count += 1;
        self.standing.elapsed_ticks += 1;
        if (self.leave_tick != 0 and self.tick_count >= self.leave_tick) {
            self.leave_tick = 0;
            self.leave();
            return false;
        }

        switch (self.standing.state) {
            .leader => {
                // Its state machine lost the snapshot's files with a
                // backlog still to apply: it can answer no statement,
                // so another node leads and sends it the snapshot.
                // The term and its vote stay as they are.
                if (self.needsSnapshot()) {
                    raft_log.warn("node {d}: stops leading term {d} to" ++
                        " take a snapshot", .{ self.id, self.standing.term });
                    self.abdicate();
                    return false;
                }
                // Cut off from a quorum it commits nothing, and the
                // rest elect another: its sessions are told now, not
                // when the partition heals, and what only a leader
                // does stops here.
                if (self.config.check_quorum and !self.hearsQuorum()) {
                    raft_log.warn("node {d}: stops leading term {d}: no" ++
                        " quorum answers", .{ self.id, self.standing.term });
                    self.abdicate();
                    return false;
                }
                const beat_ticks = self.config.heartbeat_ticks;
                if (self.standing.elapsed_ticks >= beat_ticks) {
                    self.standing.elapsed_ticks = 0;
                    return true;
                }
            },
            .follower, .candidate => if (self.standing.elapsed_ticks >= self.standing.election_timeout) {
                // Its log may be the longest, and a leader that cannot
                // apply holds every statement: it votes, and waits
                // for another to lead and send the snapshot.
                if (self.needsSnapshot()) {
                    self.standing.elapsed_ticks = 0;
                    self.resetElectionTimeout(.start_prevote);
                    return false;
                }
                dbg(
                    "election-timeout tick={d} node={d} state={s} term={d} elapsed={d} timeout={d}",
                    .{
                        self.tick_count,
                        self.id,
                        @tagName(self.standing.state),
                        self.standing.term,
                        self.standing.elapsed_ticks,
                        self.standing.election_timeout,
                    },
                );
                if (self.config.enable_prevote) {
                    try self.startPreVote();
                } else {
                    try self.startElection();
                }
            },
            .learner => {},
        }
        return false;
    }

    // handleInbound would be called serially by mainLoop.
    pub fn handleInbound(self: *Node, buf: Inbound) RaftError!void {
        // The log starts over from a snapshot nothing here has loaded.
        if (self.adopted_snapshot) return;

        switch (zen.parseMessageWithTail(buf) catch return RaftError.InvalidMessage) {
            .RequestVote => |rv| try self.handleRequestVote(rv),
            .RequestVoteReply => |rvr| try self.handleRequestVoteReply(rvr),
            .AppendEntries => |ae| try self.handleAppendEntries(ae),
            .AppendEntriesReply => |aer| try self.handleAppendEntriesReply(aer),
            .InstallSnapshot => |is| try self.handleInstallSnapshot(is),
            else => return RaftError.InvalidMessage,
        }
    }

    pub fn startPreVote(self: *Node) RaftError!void {
        if (self.standing.state == .learner) return;
        self.standing.elapsed_ticks = 0;
        self.resetElectionTimeout(.start_prevote);
        dbg(
            "start-prevote tick={d} node={d} term={d} last_idx={d} last_term={d}",
            .{ self.tick_count, self.id, self.standing.term, self.log.lastIndex(), self.log.lastTerm() },
        );

        self.standing.prevoting = true;
        self.prevotes_received.clearRetainingCapacity();
        try self.prevotes_received.put(self.id, {});

        // Single-node cluster: self-vote is already quorum.
        if (self.prevotes_received.count() >= self.quorumSize()) {
            return try self.startElection();
        }

        // A learner has no vote to give (`handleRequestVoteReply`).
        var it = self.peers.iterator();
        while (it.next()) |kv| {
            if (kv.value_ptr.role != .voter) continue;

            try self.sendRequestVote(kv.key_ptr.*, true);
        }
    }

    pub fn startElection(self: *Node) RaftError!void {
        if (self.standing.state == .learner) return;
        // A term of its own: its vote is for itself, and nothing is
        // heard in it yet. Read first: the literal is written in place.
        const term = self.standing.term + 1;
        self.standing = .{
            .state = .candidate,
            .term = term,
            .voted_for = self.id,
            .election_timeout = self.electionTimeout(),
        };
        dbg(
            "start-election tick={d} node={d} term={d} timeout={d}",
            .{ self.tick_count, self.id, self.standing.term, self.standing.election_timeout },
        );

        self.votes_received.clearRetainingCapacity();
        try self.votes_received.put(self.id, {});

        try self.persistHardState();

        // Single-node cluster: self-vote is already quorum.
        if (self.votes_received.count() >= self.quorumSize()) {
            return try self.becomeLeader();
        }

        var it = self.peers.iterator();
        while (it.next()) |kv| {
            if (kv.value_ptr.role != .voter) continue;

            try self.sendRequestVote(kv.key_ptr.*, false);
        }
    }

    pub fn becomeLeader(self: *Node) RaftError!void {
        if (self.standing.state == .learner) return;
        self.standing.state = .leader;
        self.standing.prevoting = false;
        self.standing.leader_id = self.id;
        self.standing.elapsed_ticks = 0;
        // Of the term it last led: that change has applied since, or
        // was cut from the log, and `confProblem` waits out one that
        // is still in it.
        self.pending_conf_change = false;
        // Info, not debug: one line per election, and the e2e scripts
        // and benchmarks/run wait for it as the ready signal.
        raft_log.info(
            "become-leader tick={d} node={d} term={d}",
            .{ self.tick_count, self.id, self.standing.term },
        );

        // Nothing is known of what a peer holds, so the first message
        // to each asks about this log's last entry, and a refusal
        // names where to go back to.
        const next_index = self.log.lastIndex() + 1;
        var it = self.peers.iterator();
        while (it.next()) |kv| {
            kv.value_ptr.next_index = next_index;
            kv.value_ptr.last_index = 0;
            // What it told another leader is forgotten, and it has
            // an election timeout to tell this one.
            kv.value_ptr.heard_tick = self.tick_count;
            kv.value_ptr.min_read_ts = 0;
            kv.value_ptr.snapshot_index = 0;
            kv.value_ptr.needs_snapshot = false;
        }

        // The entries appended while this node followed were stamped by
        // other leaders' clocks: this term's go on from the last.
        self.hlc.seed(utils.hlc.HLC.fromU64(self.log.lastTimestamp()));

        // The term's first entry, queued for the loop to append. On
        // bootstrap it is the self-add conf change, so joiners learn
        // our address from the log; after that an empty entry, as the
        // paper's no-op: a leader commits prior-term entries only
        // behind one of its own, and nothing else is sure to propose.
        // Bootstrap is a log no leader has appended to: empty, or the
        // genesis entries, which are of term 0.
        if (self.log.lastTerm() == 0) {
            raft_log.info("node {d}: bootstrap self-add as voter with addr={s}", .{ self.id, self.config.listen_addr });
            self.proposeConfChange(.{
                .change_type = .add_voter,
                .node_id = self.id,
                .addr = self.config.listen_addr,
            }, null) catch |err| {
                raft_log.err("node {d}: bootstrap self-add failed: {s}", .{ self.id, @errorName(err) });
            };
        } else {
            self.propose(&.{}, .manifest, null) catch |err| {
                raft_log.err("node {d}: term no-op failed: {s}", .{
                    self.id, @errorName(err),
                });
            };
        }

        self.maybeBroadcast(true);
    }

    /// Send AppendEntries only to peers that are behind (need entries or commit update).
    pub fn maybeBroadcast(self: *Node, do_send: bool) void {
        if (!do_send) return;
        if (self.standing.state != .leader) return;
        const tr = self.transport orelse return;
        const cutoff = self.config.lockstep_cutoff;

        // A peer entries cannot bring up is sent the snapshot, and one
        // past this log nothing else.
        const first_index = self.log.firstIndex();
        for (self.peers.values()) |*peer| {
            if (!peer.needs_snapshot and !pastLog(first_index, peer)) continue;
            self.sendInstallSnapshot(peer) catch |err| utils.logEvery(
                .warn,
                5,
                "snapshot for node {d}: {s}",
                .{ peer.id, @errorName(err) },
            );
        }

        // Pass 1: highest next_index across peers — the "leading" position.
        var top: u64 = 0;
        {
            var it = self.peers.iterator();
            while (it.next()) |kv| {
                if (pastLog(first_index, kv.value_ptr)) continue;
                if (kv.value_ptr.*.next_index > top) top = kv.value_ptr.*.next_index;
            }
        }
        if (top == 0) return; // no peer to send entries to
        const window_lo = if (top > cutoff) top - cutoff else 0;

        // Pass 2: min next_index of peers in [window_lo, top]. That cluster
        // shares one AE built at cluster_min — followers ahead walk past
        // duplicate prefix entries (term-match check) and only WAL-append
        // the new tail. Stragglers (below window_lo) get their own AE.
        var cluster_min: u64 = top;
        {
            var it = self.peers.iterator();
            while (it.next()) |kv| {
                const p = kv.value_ptr.*;
                if (pastLog(first_index, &p)) continue;
                if (p.next_index >= window_lo and p.next_index < cluster_min) {
                    cluster_min = p.next_index;
                }
            }
        }

        // Build the cluster AE once. Even single-peer clusters take this
        // path — building once + RefValue overhead is sub-µs, and the
        // common steady-state has all peers in the same cluster.
        const cluster_value = self.buildAppendEntries(cluster_min) catch return;
        defer cluster_value.decrRef();

        // Pass 3: send. In-window peers share the cluster AE; stragglers
        // build & send their own.
        var it = self.peers.iterator();
        while (it.next()) |kv| {
            const p = kv.value_ptr.*;
            if (pastLog(first_index, &p)) continue;
            if (p.next_index >= window_lo) {
                tr.sendMsg(kv.key_ptr.*, .p0, _serial.msg_type_raft, cluster_value) catch {};
            } else {
                self.sendAppendEntries(kv.key_ptr.*) catch {};
            }
        }
    }

    /// Build an AppendEntries starting from `from_index`, wrapped in a
    /// refcounted `RefValue` (caller owns one ref). Used both by the per-peer
    /// send path and the grouped fan-out path in `maybeBroadcast` — the
    /// latter shares the same RefValue across multiple peers.
    fn buildAppendEntries(self: *Node, from_index: u64) RaftError!*utils.RefValue {
        const prev_index = if (from_index == 0) 0 else from_index - 1;
        // A peer whose entries start below this log is sent the
        // snapshot (`pastLog`), never entries after a term made up.
        const prev_term: u64 = if (prev_index == 0)
            0
        else
            (try self.log.term(prev_index)) orelse
                return RaftLogError.Compacted;
        var result = try self.log.entriesRange(.{
            .lo = from_index,
            .hi = from_index + self.config.max_entries_per_msg,
            .max_bytes = 32 * 1024 * 1024, // 32 MiB
        });
        defer result.deinit();
        // The range read begins at the log's first entry when asked
        // for one below it.
        if (result.entries.len > 0 and result.entries[0].index != from_index)
            return RaftLogError.Compacted;

        var buf = std.ArrayList(u8).empty;
        errdefer buf.deinit(self.allocator);

        var ae_writer = try zen.AppendEntriesWriter.initWithBuf(self.allocator, &buf);
        defer ae_writer.deinit();

        var entry_offsets = std.ArrayList(u32).empty;
        defer entry_offsets.deinit(self.allocator);
        try entry_offsets.ensureTotalCapacity(self.allocator, result.entries.len);

        for (result.entries) |entry_ref| {
            const entry_reader = try zen.LogEntryReader.parseRoot(entry_ref.bytes);
            const entry_off = try entry_reader.cloneInto(self.allocator, &buf);
            try entry_offsets.append(self.allocator, entry_off);
        }

        try ae_writer.set(.{
            .term = self.standing.term,
            .leader_id = self.id,
            .prev_log_index = prev_index,
            .prev_log_term = prev_term,
            .entries = entry_offsets.items,
            .leader_commit = self.commit_index.load(),
        });
        _ = try ae_writer.finishWithTail();
        const bytes = try buf.toOwnedSlice(self.allocator);
        return utils.RefValue.init(self.allocator, bytes) catch |err| {
            self.allocator.free(bytes);
            return err;
        };
    }

    /// Whether `peer`'s next entry follows one this log, which begins
    /// at `first_index`, no longer holds: entries cannot bring it up.
    fn pastLog(first_index: u64, peer: *const Peer) bool {
        return first_index > 1 and peer.next_index <= first_index;
    }

    /// Send `peer` this node's snapshot (`InstallSnapshot`), once a
    /// heartbeat at most: it is sent until the peer's reply shows it
    /// has it.
    fn sendInstallSnapshot(self: *Node, peer: *Peer) RaftError!void {
        const since = self.tick_count - peer.snapshot_sent_tick;
        if (peer.snapshot_sent_tick != 0 and
            since < self.config.heartbeat_ticks) return;

        // Under the log's lock: the apply fiber installs the next one
        // when it likes, and frees this one.
        const payload = try self.log.marshalSnapshot(self.allocator);
        defer self.allocator.free(payload);
        const snap = try zen.SnapshotReader.parseRoot(payload);
        const index = snap.index();
        if (index == 0) return;

        // The entry at the index a snapshot covers stays in the log
        // (`DiskWAL.compactUntil`), a base included.
        const slot = (try self.log.slotAt(index)) orelse
            return RaftLogError.Compacted;
        const entry_index = self.log.hardState().snapshot_entry_index;
        const entry_term = (try self.log.term(entry_index)) orelse
            return RaftLogError.Compacted;

        const bytes = try zen.marshalRoot(
            self.allocator,
            zen.InstallSnapshotStruct{
                .term = self.standing.term,
                .leader_id = self.id,
                .base_entry = .{
                    .index = index,
                    .term = snap.term(),
                    .timestamp = slot.timestamp,
                    .data = payload,
                    .entry_type = zen.EntryTypeEnum.snapshot,
                },
                .entry_index = entry_index,
                .entry_term = entry_term,
            },
        );
        utils.logEvery(
            .info,
            5,
            "node {d}: snapshot index={d} to node {d} (next={d})",
            .{ self.id, index, peer.id, peer.next_index },
        );
        peer.snapshot_sent_tick = self.tick_count;
        self.sendEncoded(peer.id, bytes);
    }

    pub fn sendAppendEntries(self: *Node, peer: NodeId) RaftError!void {
        if (self.standing.state != .leader) return;
        const state = self.peers.getPtr(peer) orelse return;
        const tr = self.transport orelse return;
        const value = try self.buildAppendEntries(state.next_index);
        defer value.decrRef();
        tr.sendMsg(peer, .p0, _serial.msg_type_raft, value) catch |err| {
            utils.logEvery(.debug, 5, "sendMsg to {d} failed: {s}", .{
                peer, @errorName(err),
            });
        };
    }

    fn handleRequestVote(self: *Node, rv: zen.RequestVoteReader) RaftError!void {
        const rv_term = rv.term();
        const is_prevote = rv.isPrevote();
        const candidate_id = rv.candidateId();
        const last_log_index = rv.lastLogIndex();
        const last_log_term = rv.lastLogTerm();
        // Whoever asks: a vote goes by the terms and the logs, not by
        // what this node's configuration makes of the candidate or
        // of itself. Either may be a voter by an entry this node has
        // yet to hear is committed, and its vote the one that elects
        // anyone (Raft thesis, section 4.1). A vote counts only with
        // a candidate that has this node as a voter
        // (`handleRequestVoteReply`), and a node that was removed is
        // kept out at the handshake (`knowsRemoved`).

        // A leader is there, by what this node hears: the candidate
        // gets no vote and moves no term (Raft, section 6). It missed
        // some heartbeats or lost its own link to the leader, and
        // with a log as long as any it would win the votes of nodes
        // that follow a working leader, and unseat it.
        if (self.hearsLeader()) {
            dbg(
                "vote-reject tick={d} node={d} candidate={d}" ++
                    " reason=hears_leader",
                .{ self.tick_count, self.id, candidate_id },
            );
            try self.sendRequestVoteReply(candidate_id, .{
                .is_prevote = is_prevote,
            });
            return;
        }

        if (!is_prevote and rv_term > self.standing.term) {
            try self.stepDown(rv_term);
        }

        if (rv_term < self.standing.term) {
            dbg(
                "vote-reject tick={d} node={d} candidate={d} reason=stale_term rv_term={d} cur_term={d}",
                .{ self.tick_count, self.id, candidate_id, rv_term, self.standing.term },
            );
            try self.sendRequestVoteReply(candidate_id, .{
                .is_prevote = is_prevote,
            });
            return;
        }

        const up_to_date = self.isLogUpToDate(last_log_term, last_log_index);
        const can_vote = self.standing.voted_for == null or self.standing.voted_for.? == candidate_id;

        var granted = false;
        if (is_prevote) {
            granted = up_to_date;
        } else if (can_vote and up_to_date) {
            self.standing.voted_for = candidate_id;
            self.standing.elapsed_ticks = 0;
            self.resetElectionTimeout(.grant_vote);
            try self.persistHardState();
            granted = true;
        }
        if (is_prevote) {
            dbg(
                "prevote tick={d} node={d} candidate={d} term={d} granted={} up_to_date={} cand_last=({d},{d}) self_last=({d},{d})",
                .{
                    self.tick_count,
                    self.id,
                    candidate_id,
                    rv_term,
                    granted,
                    up_to_date,
                    last_log_term,
                    last_log_index,
                    self.log.lastTerm(),
                    self.log.lastIndex(),
                },
            );
        } else {
            dbg(
                "vote tick={d} node={d} candidate={d} term={d} granted={} can_vote={} up_to_date={} voted_for={any} cand_last=({d},{d}) self_last=({d},{d})",
                .{
                    self.tick_count,
                    self.id,
                    candidate_id,
                    rv_term,
                    granted,
                    can_vote,
                    up_to_date,
                    self.standing.voted_for,
                    last_log_term,
                    last_log_index,
                    self.log.lastTerm(),
                    self.log.lastIndex(),
                },
            );
        }

        // Given in the term it was asked in. A pre-vote moves no
        // term here, and this node's may be behind the candidate's,
        // one that was down through an election: the candidate
        // counts the answers of its own term only, and with this
        // node's own on it nobody is elected where its vote is the
        // one that is needed.
        try self.sendRequestVoteReply(candidate_id, .{
            .term = if (granted) rv_term else null,
            .vote_granted = granted,
            .is_prevote = is_prevote,
        });
    }

    /// Whether a leader is there as far as this node knows: it leads,
    /// or heard from the leader within the shortest election timeout,
    /// in which no node that hears the leader starts an election. A
    /// leader that the others no longer hear stops leading by itself
    /// (`hearsQuorum`), or steps down at the next leader's entries.
    fn hearsLeader(self: *Node) bool {
        if (self.standing.state == .leader) return true;
        if (self.standing.leader_id == null) return false;

        const heard_for = self.tick_count - self.standing.leader_heard_tick;
        return heard_for < self.config.election_timeout_min_ticks;
    }

    /// Whether this node leads, has committed an entry of its term
    /// and has applied every conf entry up to it: its peers are then
    /// the members by all that is committed. Before that, a member
    /// added by an entry of an earlier term, still to be committed
    /// behind this term's first or still to be read from the log, is
    /// not among them yet.
    fn leadsCommitted(self: *Node) bool {
        if (self.standing.state != .leader) return false;
        if (self.conf_applied_index < self.commit_index.load()) return false;

        const term = self.log.term(self.commit_index.load()) catch
            return false;
        return term == self.standing.term;
    }

    /// A leader's own removal is committed. It leads on for the
    /// shortest election timeout and takes no proposal, then stops
    /// (`tick`): only its heartbeats tell the others that the entry
    /// is committed, and one that never hears so keeps this node in
    /// its quorum, which with two voters it never reaches again.
    fn leaveSoon(self: *Node) void {
        if (self.leave_tick != 0) return;

        const ticks = self.config.election_timeout_min_ticks;
        raft_log.info("node {d}: removed from the cluster; stopping" ++
            " in {d} ticks", .{ self.id, ticks });
        self.leave_tick = self.tick_count + ticks;
    }

    /// This node is no longer in the cluster: the entry that removes
    /// it is committed, as its own log has it or as a member that
    /// refused its connection does (`knowsRemoved`). It stops, and the
    /// process exits: nothing sends it the log from here on, and its
    /// id is never added again. Called from a connection's fiber too.
    fn leave(self: *Node) void {
        if (self.isShuttingDown()) return;

        raft_log.info("node {d}: removed from the cluster; stopping", .{
            self.id,
        });
        self.shutdown.startShutdown();
    }

    fn handleRequestVoteReply(self: *Node, rvr: zen.RequestVoteReplyReader) RaftError!void {
        const is_prevote = rvr.isPrevote();
        const term = rvr.term();
        // A refusal names the refuser's term, a grant the one it was
        // asked in. A pre-vote refused for a term that is behind is
        // asked again in the refuser's: left where it was, the node
        // with the longest log is refused by those ahead of it for
        // ever, and none of them can win either.
        if (term > self.standing.term) {
            try self.stepDown(term);
            return;
        }
        if (term < self.standing.term) return;
        if (!rvr.voteGranted()) return;

        // Of a voter by this node's configuration only. One that
        // was made a learner and has not applied that yet still
        // votes, and counted beside the voters it lets two
        // candidates reach a quorum in one term.
        const from = rvr.from();
        const peer = self.peers.get(from) orelse return;
        if (peer.role != .voter) return;

        if (is_prevote) {
            // Neither stands: it became one since it asked.
            if (self.standing.state == .learner or self.needsSnapshot()) return;
            if (!self.standing.prevoting) return;

            _ = try self.prevotes_received.put(from, {});
            dbg(
                "prevote-reply tick={d} node={d} from={d} term={d} count={d} quorum={d}",
                .{
                    self.tick_count,
                    self.id,
                    from,
                    self.standing.term,
                    self.prevotes_received.count(),
                    self.quorumSize(),
                },
            );
            if (self.prevotes_received.count() >= self.quorumSize()) {
                try self.startElection();
            }
            return;
        }

        if (self.standing.state != .candidate) return;
        _ = try self.votes_received.put(from, {});
        dbg(
            "vote-reply tick={d} node={d} from={d} term={d} count={d} quorum={d}",
            .{
                self.tick_count,
                self.id,
                from,
                self.standing.term,
                self.votes_received.count(),
                self.quorumSize(),
            },
        );
        if (self.votes_received.count() >= self.quorumSize()) {
            try self.becomeLeader();
        }
    }

    /// A message from `leader_id`, the leader of `term`. False: the
    /// term is behind this node's, and the sender is told so. Else
    /// this node follows it, and its election timeout starts over.
    fn followLeader(self: *Node, term: u64, leader_id: NodeId) RaftError!bool {
        if (term > self.standing.term) try self.stepDown(term);
        if (term < self.standing.term) {
            try self.sendAppendEntriesReply(leader_id, .{
                .success = false,
                .last_index = 0,
                .conflict_term = 0,
                .conflict_index = self.log.lastIndex() + 1,
            });
            return false;
        }

        const state = self.standing.state;
        if (state != .follower and state != .learner) {
            self.standing.state = .follower;
        }
        self.standing.leader_id = leader_id;
        self.standing.leader_heard_tick = self.tick_count;
        self.standing.prevoting = false;
        self.standing.elapsed_ticks = 0;
        self.resetElectionTimeout(.append_entries);
        return true;
    }

    /// `entry` out of the message it came in, as a root of its own:
    /// what the log keeps.
    fn ownedEntry(
        self: *Node,
        entry: zen.LogEntryReader,
    ) RaftError!zen.LogEntryBuffer {
        var bytes: std.ArrayList(u8) = .empty;
        errdefer bytes.deinit(self.allocator);
        const offset = try entry.cloneInto(self.allocator, &bytes);
        try zen.addTail(self.allocator, &bytes, zen.LogEntryReader, offset);
        const owned = try bytes.toOwnedSlice(self.allocator);
        errdefer self.allocator.free(owned);
        return zen.LogEntryBuffer.initWithTail(self.allocator, owned, .owned);
    }

    pub fn handleAppendEntries(self: *Node, ae: zen.AppendEntriesReader) RaftError!void {
        const leader_id = ae.leaderId();
        if (!try self.followLeader(ae.term(), leader_id)) return;

        if (ae.prevLogIndex() > 0) {
            const prev_term_opt = try self.log.term(ae.prevLogIndex());
            if (prev_term_opt == null or prev_term_opt.? != ae.prevLogTerm()) {
                try self.sendAppendEntriesReply(leader_id, .{
                    .success = false,
                    .last_index = 0,
                    .conflict_term = prev_term_opt orelse 0,
                    .conflict_index = if (prev_term_opt) |t|
                        self.log.firstIndexOfTerm(t)
                    else
                        self.afterWhatIsHeld(ae.prevLogIndex()),
                });
                return;
            }
        }

        var append_from: ?usize = null;
        const ae_entries_len = ae.entriesLen();
        if (ae_entries_len > 0) {
            var idx: u32 = 0;
            while (idx < ae_entries_len) : (idx += 1) {
                const log_entry = try ae.entriesAt(idx);
                const term_opt = try self.log.term(log_entry.index());
                if (term_opt == null or term_opt.? != log_entry.term()) {
                    append_from = @intCast(idx);
                    break;
                }
            }

            var entries_to_append = std.ArrayList(zen.LogEntryBuffer).empty;
            defer {
                for (entries_to_append.items) |*entry| {
                    entry.deinit();
                }
                entries_to_append.deinit(self.allocator);
            }

            const start_idx: usize = if (append_from) |v| v else ae_entries_len;
            for (start_idx..ae_entries_len) |append_idx| {
                const reader = try ae.entriesAt(@intCast(append_idx));
                var entry = try self.ownedEntry(reader);
                errdefer entry.deinit();
                try entries_to_append.append(self.allocator, entry);
            }
            if (entries_to_append.items.len > 0) {
                dbg("node {d}: appending {d} entries to log", .{ self.id, entries_to_append.items.len });
                try self.log.addEntries(entries_to_append.items);
                // TODO: Follower can be optimized to not run sync, and reply
                // back with synced index. In fact, as synced index advances, it
                // can reply back to leader without a trigger.
                try self.log.sync();
            }
        }

        // What this message showed the log to share with the leader's:
        // up to the last of its entries, or with none the entry before
        // them. The log may go on past that with entries of a deposed
        // leader, this node as likely as another, which the next
        // message replaces: they are not committed by the leader's
        // index, and not reported as held. The index is read off the
        // entry: a leader whose log is cut below its snapshot sends
        // its first entries after an earlier `prev_log_index`.
        const matched = if (ae_entries_len == 0)
            ae.prevLogIndex()
        else
            (try ae.entriesAt(ae_entries_len - 1)).index();
        const new_ci = @min(ae.leaderCommit(), matched);
        if (new_ci > self.commit_index.load()) {
            dbg("node {d}: advancing commit_index {d} -> {d}", .{
                self.id, self.commit_index.load(), new_ci,
            });
            self.commit_index.advance(new_ci);
        }
        try self.sendAppendEntriesReply(leader_id, .{
            .success = true,
            .last_index = matched,
            .conflict_term = 0,
            .conflict_index = 0,
        });
    }

    fn needsSnapshot(self: *Node) bool {
        return if (self.state_machine) |sm| sm.needsSnapshot() else false;
    }

    /// The leader's snapshot, sent because entries cannot bring this
    /// node up. A log that holds the entry the snapshot covers, or a
    /// snapshot of its own at or past it, needs nothing but more
    /// entries, and says so, unless the state machine asked: then the
    /// snapshot is installed by naming the leader's entry for it, once
    /// the log has that, and the log is kept, since entries in it may
    /// be committed on the strength of this node holding them.
    ///
    /// Any other log is behind the snapshot or parted from the
    /// leader's below it. Nothing in it from the snapshot's index on
    /// is committed and everything below is in the snapshot, so it
    /// starts over from the snapshot.
    ///
    /// Installed either way, the snapshot is not what the state
    /// machine holds: the node stops (`stopToLoad`).
    fn handleInstallSnapshot(
        self: *Node,
        is: zen.InstallSnapshotReader,
    ) RaftError!void {
        const leader_id = is.leaderId();
        if (!try self.followLeader(is.term(), leader_id)) return;

        const base = is.baseEntry() orelse return RaftError.InvalidMessage;
        const index = base.index();
        const named = self.log.hardState().snapshot_entry_index;
        const held = self.log.snapshotIndex() >= index or
            try self.holds(index, base.term());
        if (!held) {
            // An entry named as the snapshot is committed, and the
            // leader's snapshot covers every such entry it has.
            if (named >= index) return RaftError.InvalidMessage;

            try self.startOverFrom(base);
            return self.stopToLoad(index);
        }

        const entry_index = is.entryIndex();
        if (self.needsSnapshot() and entry_index > named and
            try self.holds(entry_index, is.entryTerm()))
        {
            try self.installSnapshot(base.data(), entry_index);
            return self.stopToLoad(index);
        }

        try self.sendAppendEntriesReply(leader_id, .{
            .success = true,
            .last_index = index,
            .conflict_term = 0,
            .conflict_index = 0,
        });
    }

    /// Where a leader that asked about `prev_index`, which this log
    /// does not hold, sends from next. Past the end is past the log's
    /// last entry. Below its start is under the snapshot, where every
    /// entry is committed and so the leader's: the entry at the
    /// snapshot's index is kept, and the leader's next message is
    /// checked against that one. Naming the end there would send the
    /// leader back and forth between a tail it does not share and a
    /// start it cannot check.
    fn afterWhatIsHeld(self: *Node, prev_index: u64) u64 {
        const snap_index = self.log.snapshotIndex();
        if (prev_index < snap_index) return snap_index + 1;

        return self.log.lastIndex() + 1;
    }

    /// Whether the log holds the leader's entry at `index`, which has
    /// `term`.
    fn holds(self: *Node, index: u64, term: u64) RaftError!bool {
        const own_term = (try self.log.term(index)) orelse return false;
        return own_term == term;
    }

    /// Replace the log with `base`, a leader's snapshot as a log
    /// entry at the index it covers. Each step is durable before the
    /// next, and an open after any of them finds a log it can start
    /// from: a shorter one, or one that begins at the base
    /// (`DiskWAL.addBase`). Once the base is in, the log is no longer
    /// this run's to go on with, named or not: the caller stops the
    /// node whatever the rest does, and the open names the base and
    /// cuts the log below it.
    fn startOverFrom(self: *Node, base: zen.LogEntryReader) RaftError!void {
        var entry = try self.ownedEntry(base);
        defer entry.deinit();

        try self.log.addBase(entry);
        self.installSnapshot(base.data(), base.index()) catch |err| {
            raft_log.err("node {d}: snapshot index={d} is in the log and" ++
                " not named: {s}", .{ self.id, base.index(), @errorName(err) });
        };
    }

    /// Name the `.snapshot` entry at `entry_index`, which carries
    /// `payload`, as the snapshot, and cut the log below the index it
    /// covers.
    fn installSnapshot(
        self: *Node,
        payload: String,
        entry_index: u64,
    ) RaftError!void {
        const reader = try zen.SnapshotReader.parseRoot(payload);
        const snap = try reader.toStruct(self.allocator);
        defer {
            snap.deinit(self.allocator);
            self.allocator.destroy(snap);
        }
        try self.log.setSnapshot(snap.*, entry_index);
        self.log.compactUntil(snap.index) catch |err| {
            raft_log.warn("compactUntil({d}): {s}", .{
                snap.index, @errorName(err),
            });
        };
    }

    /// The log names a snapshot the state machine has not loaded, and
    /// nothing held in memory, here or above, is as of it: the node
    /// stops the way one whose log failed does, and loads the
    /// snapshot when it is started again.
    fn stopToLoad(self: *Node, index: u64) void {
        raft_log.info(
            "node {d}: snapshot index={d} installed from node {?d}; " ++
                "stopping to load it",
            .{ self.id, index, self.standing.leader_id },
        );
        self.adopted_snapshot = true;
        self.shutdown.fail();
    }

    pub fn handleAppendEntriesReply(self: *Node, aer: zen.AppendEntriesReplyReader) RaftError!void {
        if (self.standing.state != .leader) return;

        const term = aer.term();
        if (term < self.standing.term) return;
        if (term > self.standing.term) {
            try self.stepDown(term);
            return;
        }

        const from = aer.from();
        // The peer's oldest read rides on every reply, accepted or not.
        if (self.peers.getPtr(from)) |state| {
            state.heard_tick = self.tick_count;
            state.min_read_ts = aer.minReadTs();
            state.snapshot_index = aer.snapshotIndex();
            state.needs_snapshot = aer.needsSnapshot();
        }
        if (!aer.success()) {
            if (self.peers.getPtr(from)) |state| {
                const conflict_index = aer.conflictIndex();
                if (conflict_index > 0) {
                    // Never past this log's end, where a peer with a
                    // longer one may point.
                    state.next_index = @min(
                        conflict_index,
                        self.log.lastIndex() + 1,
                    );
                } else if (state.next_index > 1) {
                    state.next_index -= 1;
                }
            }
            return;
        }

        // A reply names what its message covered, and one to an older
        // message may come after one to a newer: what the peer holds
        // never goes back within a term.
        if (self.peers.getPtr(from)) |state| {
            state.last_index = @max(state.last_index, aer.lastIndex());
            state.next_index = state.last_index + 1;
        }
    }

    /// Encode a ConfChange and propose it through the normal proposal queue.
    /// For fire-and-forget (e.g., join requests), use a no-op callback.
    pub fn proposeConfChange(self: *Node, cc: ConfChange, w: ?*ProposalWaiter) RaftError!void {
        var buf = std.ArrayList(u8).empty;
        defer buf.deinit(self.allocator);

        dbg("proposeConfChange: node_id={d} type={s} addr_len={d} addr={s}", .{
            cc.node_id, @tagName(cc.change_type), cc.addr.len, cc.addr,
        });

        var cc_writer = try zen.ConfChangeWriter.initWithBuf(self.allocator, &buf);
        defer cc_writer.deinit();
        try cc_writer.set(.{
            .change_type = cc.change_type,
            .node_id = cc.node_id,
            .addr = cc.addr,
        });
        _ = try cc_writer.finishWithTail();
        try self.propose(buf.items, .conf, w);
    }

    /// Marshal a SnapshotStruct as the proposal payload and propose it
    /// through the raft queue with `entry_type=.snapshot`. Followers receive
    /// the byte-identical proposal via AppendEntries; on apply, every node
    /// (leader included) installs via `Node.applySnapshotEntry`.
    pub fn proposeSnapshot(self: *Node, snap: _diskwal.Snapshot) RaftError!void {
        const buf = try zen.marshalRoot(self.allocator, snap);
        defer self.allocator.free(buf);

        try self.proposeAndWaitForApply(buf, .snapshot);
    }

    /// Propose a data change (normal mutation) through the raft proposal
    /// queue; `w` wakes at commit.
    /// Synchronous propose-and-block-until-applied wrapper. The wait doubles
    /// as a rate-limit: the caller fiber stays parked until commit + apply,
    /// so it can't pile up more than one in-flight proposal. `proposal_type`
    /// becomes the wire-level `entry_type`, which lets the snapshot builder
    /// filter manifest entries via `entriesRange(.ty = .manifest)`.
    ///
    /// Apply-not-just-commit matters for control-plane proposals: e.g. a
    /// memtable flush proposal's apply pops the immutable from the queue,
    /// and the next iteration of the flush loop must observe that. Returning
    /// at commit instead let the loop see the same memtable still queued and
    /// re-flush it, producing two L0 SSTs with identical (primary, ts) data
    /// → MergeIterator yields duplicates → builder rejects → KeyOrderViolation.
    /// User-facing writes go through `Engine.proposeWrites` (waits on
    /// commit) and are unaffected.
    pub fn proposeAndWaitForApply(self: *Node, data: String, proposal_type: ProposalType) RaftError!void {
        std.debug.assert(proposal_type != .any);
        const start_ms = utils.coarseMs();

        var w: ProposalWaiter = .{ .wait_for = .apply };
        try self.propose(data, proposal_type, &w);

        fiber.ctx().record("proposed", .{});
        const status = w.wait();
        fiber.ctx().record("committed and applied", .{});

        const took_ms = utils.coarseMs() - start_ms;
        if (took_ms > 5_000) {
            // The timeline's slot, if the ring still has it, says where
            // the time went; `woken` was recorded by `wait`.
            if (_metrics.timeline().lookup(w.entry.index)) |slot| {
                raft_log.warn("proposeAndWaitForApply: commit+apply slow type={s} ms={d} index={d}: {f}", .{
                    @tagName(proposal_type), took_ms, w.entry.index, slot,
                });
            } else {
                raft_log.warn("proposeAndWaitForApply: commit+apply slow type={s} ms={d} index={d}", .{
                    @tagName(proposal_type), took_ms, w.entry.index,
                });
            }
        }
        if (status != .committed) return error.NotCommitted;
        // Woken after this node applied the entry (and after applied_ts
        // moved past it), so there is no second wait.
        std.debug.assert(self.applied_ts.load() >= w.entry.timestamp);
    }

    /// How a proposal's data is stored in its log entry. Every byte of
    /// a proposal is written to the WAL, on each node, and shipped to
    /// each follower, so a payload that shrinks is cheaper everywhere
    /// at once. The entry's `codec` byte says which form it is in, and
    /// an entry decodes on its own, with no other entry's bytes.
    ///
    /// lz4, not zstd: entries are applied by one fiber, and lz4 decodes
    /// several times faster for somewhat less saved. Below 512 bytes a
    /// proposal is not tried: the durable write of a small entry costs
    /// the same whatever its size. Above, it is kept compressed only
    /// when that saves an eighth.
    const data_pack_rule: compression.PackRule = .{
        .codec = .lz4,
        .min_bytes = 1024,
        .min_saving = 1.0 / 8.0,
    };
    /// Park until the state machine takes rows (`StateMachine.isReady`),
    /// polling for up to a second before `error.NotReady`: long enough
    /// to absorb startup (recovery + the leader's bootstrap
    /// `newMemtable` round-trip), short enough that a client doesn't sit
    /// forever if the SM is genuinely stuck. Every data proposal waits
    /// here; a manifest change that carries rows waits here first too,
    /// before it takes any lock the bootstrap proposal needs.
    pub fn waitReady(self: *Node) RaftError!void {
        const sm = self.state_machine orelse return;
        const deadline = utils.coarseMs() + 1000; // 1s
        while (!sm.isReady()) {
            if (utils.coarseMs() >= deadline) return error.NotReady;
            fiber.sleepMs(10);
        }
    }

    /// Queue a proposal for the main loop; `w` gets the outcome (see
    /// `ProposalWaiter`), or null when nobody wants it.
    pub fn propose(self: *Node, data: String, proposal_type: ProposalType, w: ?*ProposalWaiter) RaftError!void {
        if (self.isShuttingDown()) return error.QueueClosed;

        if (proposal_type == .data) try self.waitReady();

        // Compressed here, in the proposer's fiber, where every kind of
        // proposal passes: the log, the WAL and the followers only ever
        // see the stored form (see `data_pack_rule`).
        // The worker is read here and used at once: nothing from this
        // line to the copy below yields, so the fiber stays on it.
        const scratch = &self.pack_scratch[fiber.currentWorker().id];
        const stored = try compression.maybePack(
            self.allocator,
            data,
            data_pack_rule,
            scratch,
        );
        // The one allocation a proposal costs: its stored bytes, exact
        // size, owned by the request from here on.
        const owned = try self.allocator.dupe(u8, stored.data);
        errdefer self.allocator.free(owned);
        self.proposal_ch.trySend(.{
            .data = owned,
            .codec = stored.codec,
            .proposal_type = proposal_type,
            .waiter = w,
            .proposed_us = nowUs(),
        }) catch |err| switch (err) {
            error.ChannelClosed => return error.QueueClosed,
            error.ChannelFull => return error.QueueFull,
        };
        self.event_notify.notify();
    }

    /// Append `requests` to the leader's log, assigning each a fresh HLC
    /// timestamp under the propose lock so log order equals timestamp
    /// order. A request whose entry the log took has its waiter queued
    /// (`commit_waiters` or `apply_waiters`). Every other one is refused
    /// here and loses its waiter (`reject`): a conf change that cannot
    /// be proposed, and on a failure the ones the log does not hold.
    /// NotLeader is returned before any of that.
    fn appendProposalsToLeaderLog(
        self: *Node,
        requests: []ProposalRequest,
    ) RaftError!void {
        if (self.standing.state != .leader) return RaftError.NotLeader;
        // Removed, and about to stop (`leaveSoon`).
        if (self.leave_tick != 0) return RaftError.NotLeader;
        if (requests.len == 0) return;

        // Sub-phase: propose_build — walk requests, validate + serialize each
        // into a LogEntryBuffer, register the apply callback. Pure CPU work
        // (no I/O); anything > 1 ms/batch points at zbuf encoding cost.
        const t_build = utils.coarseMs();

        var entries = std.ArrayList(zen.LogEntryBuffer).empty;
        defer {
            for (entries.items) |*entry| entry.deinit();
            entries.deinit(self.allocator);
        }
        // A waiter is queued only once the log holds its entry. Queued
        // under an index the log never took, it would be finished as
        // committed by the next entry at that index. On a failure here
        // every request that still has its waiter is refused instead.
        errdefer for (requests) |*req| self.reject(req, .log_failed);
        try entries.ensureTotalCapacity(self.allocator, requests.len);

        var index = self.log.lastIndex() + 1;
        // The index of the batch's conf change: there is at most one.
        var conf_index: ?u64 = null;
        for (requests) |*req| {
            var conf: ?zen.ConfChangeStruct = null;
            defer if (conf) |*cc| cc.deinit(self.allocator);

            const is_conf = req.proposal_type == .conf;
            if (is_conf) {
                if (self.rejectConf(req, conf_index != null)) continue;

                const cc = try zen.ConfChangeReader.parseRoot(req.data);
                conf = try cc.toStructValue(self.allocator);
                conf_index = index;
            }

            // Assign the HLC inside this critical section so log order matches
            // timestamp order — the invariant that makes applied_timestamp a
            // safe bound for consistent follower reads.
            const ts = self.hlc.next().asU64();
            const data = try zen.marshalRoot(self.allocator, zen.LogEntryStruct{
                .index = index,
                .term = self.standing.term,
                .timestamp = ts,
                .data = if (is_conf) &.{} else req.data,
                .entry_type = req.proposal_type,
                .conf_change = conf,
                .codec = @backingInt(req.codec),
            });
            entries.appendAssumeCapacity(zen.LogEntryBuffer.initWithTail(
                self.allocator,
                data,
                .owned,
            ) catch |err| {
                self.allocator.free(data);
                return err;
            });

            const tl = _metrics.timeline();
            tl.record(index, .proposed, req.proposed_us);
            tl.record(index, .buffered, nowUs());
            if (req.waiter) |w| w.entry = .{
                .index = index,
                .term = self.standing.term,
                .timestamp = ts,
            };

            index += 1;
        }

        _metrics.g().observePhase("propose_build", t_build);

        // Sub-phase: propose_persist — DiskWAL.append batches the framed
        // records into one pwrite. The fdatasync is no longer issued here;
        // mainLoop spawns it in a fiber so it can overlap with broadcast.
        // A failed append is settled here, by what the log then holds:
        // nothing past this line returns an error.
        const t_persist = utils.coarseMs();
        self.log.addEntries(entries.items) catch |err| utils.logEvery(
            .err,
            1,
            "node {d}: log append stopped at index {d}: {s}",
            .{ self.id, self.log.lastIndex(), @errorName(err) },
        );
        _metrics.g().observePhase("log_append", t_persist);

        // The log holds the entries through its last index, also when
        // the append failed part way. Queueing a waiter fails only at
        // shutdown; it never waits on the apply, whose progress is
        // this loop's commit.
        const last = self.log.lastIndex();
        for (requests) |*req| {
            const w = req.waiter orelse continue;
            if (w.entry.index > last) {
                self.reject(req, .log_failed);
                continue;
            }
            // The queue owns the waiter from here.
            req.waiter = null;
            const queued = switch (w.wait_for) {
                .commit => self.commit_waiters.append(self.allocator, w),
                .apply => self.apply_waiters.push(self.allocator, w),
            };
            queued catch w.finish(.shutdown);
        }
        if (conf_index) |idx| self.pending_conf_change = idx <= last;
    }

    /// Rejects a conf change that cannot be proposed now, with the
    /// status that says why. `in_batch`: the batch already holds one.
    fn rejectConf(self: *Node, req: *ProposalRequest, in_batch: bool) bool {
        const status = self.confProblem(req.*, in_batch) orelse return false;
        self.reject(req, status);
        return true;
    }

    /// What is wrong with a conf change, null when it can be proposed.
    fn confProblem(
        self: *Node,
        req: ProposalRequest,
        in_batch: bool,
    ) ?CommitStatus {
        if (self.pending_conf_change or in_batch) return .pending_conf_change;
        // This log may hold a conf entry of an earlier term that is
        // not committed. A second change beside it has two in the
        // air, and the majorities before and after two changes need
        // not share a node. Behind a committed entry of this term,
        // with the conf entries below it applied, none is left.
        // Bootstrap's own add is the log's first entry.
        if (self.log.lastTerm() != 0 and !self.leadsCommitted())
            return .pending_conf_change;

        // A conf change is a few dozen bytes, far under what `propose`
        // compresses; one that arrives compressed is not one, and
        // neither is one whose bytes do not parse.
        if (req.codec != .none) return .invalid_req;
        const cc = zen.ConfChangeReader.parseRoot(req.data) catch
            return .invalid_req;

        const ctype = cc.changeType();
        const known = cc.nodeId() == self.id or
            self.peers.contains(cc.nodeId());
        switch (ctype) {
            // The node may add itself (bootstrap). A peer that exists
            // gets a new address through update_addr.
            .add_voter, .add_learner => {
                if (self.removed.contains(cc.nodeId())) return .removed_node;
                if (!addrParses(cc.addr())) return .invalid_addr;
                const is_peer = self.peers.contains(cc.nodeId());
                if (cc.nodeId() != self.id and is_peer) return .existing_node;
            },
            .update_addr => {
                if (!addrParses(cc.addr())) return .invalid_addr;
                if (!known) return .unknown_node;
            },
            .to_voter, .to_learner, .remove_node => {
                if (!known) return .unknown_node;
            },
            // The uninitialized value, or a variant from a later schema.
            .unknown, _ => return .invalid_req,
        }

        const leaves = ctype == .to_learner or ctype == .remove_node;
        if (self.quorum_size <= 1 and leaves) return .last_voter;
        return null;
    }

    fn addrParses(addr: String) bool {
        _ = fiber.net.IpAddress.parseIpAndPort(addr) catch return false;
        return true;
    }

    // processProposalRequests is just checking for proposals in proposal_requests queue, and
    // proposing them. This is only relevant to the leader node. Followers won't have this.
    pub fn processProposalRequests(self: *Node) RaftError!usize {
        if (self.isShuttingDown()) {
            self.rejectQueued(.shutdown);
            return 0;
        }

        var batch = std.ArrayList(ProposalRequest).empty;
        defer batch.deinit(self.allocator);
        defer for (batch.items) |req| self.allocator.free(req.data);

        while (true) {
            var req = self.proposal_ch.tryReceive() catch break;
            // A request off the queue is nobody else's: one the batch
            // has no room for is refused here, and the batch so far
            // goes to the log.
            batch.append(self.allocator, req) catch {
                self.allocator.free(req.data);
                self.reject(&req, .log_failed);
                break;
            };
        }
        // Drain depth — emitted before the early-out so a separate "queue was
        // empty" sample isn't accidentally generated (observeBatchSize skips
        // on count==0 anyway, but the early return below would skip it too).
        _metrics.g().observeBatchSize(batch.items.len);
        if (batch.items.len == 0) return 0;

        // appendProposalsToLeaderLog queues each waiter whose entry the
        // log took, with the assigned HLC timestamp, and finishes every
        // other one itself: rejected conf changes inline, and on an
        // error the ones the log does not hold. NotLeader is returned
        // before any of that.
        self.appendProposalsToLeaderLog(batch.items) catch |err| switch (err) {
            error.NotLeader => {
                for (batch.items) |*req| self.reject(req, .not_leader);
                return batch.items.len;
            },
            else => return err,
        };

        return batch.items.len;
    }

    pub fn blockingRunAllLoops(self: *Node) !void {
        // Every loop self-exits when `isShuttingDown()` flips, so we don't
        // need `cancel()` — `wait()` suffices.
        //
        // Pin the Raft loops to raft-lane workers via high-priority
        // `worker_id` placement — mainLoop (consensus) on worker 0,
        // applyLoop (state-machine apply) on worker 1, tickLoop (election/
        // heartbeat ticks) on worker 2. `worker_id` is lane-relative and
        // wraps, so with the auto lane of 2 the tick shares worker 0 with
        // the main loop; it is light enough not to matter.
        var g = fiber.Group(void).init(self.allocator);
        defer g.deinit();
        // Without all of its loops the node cannot run: it stops, and
        // the loops that did start are joined.
        errdefer {
            self.shutdown.fail();
            g.wait();
        }
        try g.ensureTotalCapacity(6 + announce_loops);

        // Reacts to the shutdown signal (from wherever it fires) by closing
        // everything the loops below can park on, then exits with them.
        // First, so a loop that fails to start ends the ones before it.
        try g.spawn(.{ .lane = .raft }, shutdownWatchLoop, .{self});
        try g.spawn(
            .{ .lane = .raft, .priority = .high, .worker_id = 0, .name = "raft-main" },
            mainLoop,
            .{ self, self.config.tick_interval_ms },
        );
        try g.spawn(
            .{ .lane = .raft, .priority = .high, .worker_id = 1, .name = "raft-apply" },
            applyLoop,
            .{self},
        );
        try g.spawn(
            .{ .lane = .raft, .priority = .high, .worker_id = 2, .name = "raft-tick" },
            tickLoop,
            .{ self, self.config.tick_interval_ms },
        );
        try g.spawn(.{ .lane = .raft, .name = "raft-clock" }, clockTickLoop, .{self});
        try g.spawn(
            .{ .lane = .raft, .name = "raft-commit-persist" },
            commitPersistLoop,
            .{self},
        );
        for (0..announce_loops) |_| try g.spawn(
            .{ .lane = .raft, .name = "file-announce" },
            announceLoop,
            .{self},
        );

        g.wait();
    }

    pub fn applyLoop(self: *Node) void {
        // TODO: Use this loop to replay all the logs from last snapshot.
        // Actually, if we just set the apply index to the last snapshot index, then this would
        // automatically apply all the pending entries anyway. We just need to trigger it.
        while (!self.isShuttingDown()) {
            self.applyCommits();
            // Nothing applies until the node has stopped for the
            // leader's snapshot and started again.
            if (self.needsSnapshot()) {
                _ = self.shutdown.waitForStart(.shutdown, null);
                break;
            }
            const target = self.apply_index.load(.acquire) + 1;
            self.commit_index.waitForUntimed(target) catch |err| {
                // No room to wait in: a loop that left would apply
                // nothing for as long as the node runs.
                if (err == error.OutOfMemory) {
                    fiber.sleepMs(1);
                    continue;
                }
                if (err != error.Closed) {
                    raft_log.err("applyLoop: waitFor commit >= {d}: {s}", .{ target, @errorName(err) });
                }
                break;
            };
        }
        // Nothing applies any more, so every waiter still queued for
        // an apply would park until deinit; fail them here.
        // `shutdownWatchLoop` closed the queue before waking this
        // loop, so no waiter arrives after this drain. deinit's
        // failAllPendingCallbacks stays as the backstop for a node
        // whose loops never ran.
        self.apply_waiters.failAll(.shutdown);
    }

    const max_apply_bytes: u64 = 16 * 1024 * 1024; // 16 MiB per batch

    pub fn applyCommits(self: *Node) void {
        var ai = self.apply_index.load(.acquire);
        const ci = self.commit_index.load();
        if (ai >= ci) {
            return;
        }
        dbg(
            "applyCommits.1 ticks: {d} node {d}: applyCommits commit_index={d} apply_index={d}",
            .{ self.tick_count, self.id, ci, ai },
        );

        while (ai < ci) {
            // The log no longer holds what comes next here.
            if (self.adopted_snapshot) return;

            utils.logEvery(.debug, 1, "applyCommits progress: ai={d} " ++
                "ci={d} remaining={d}", .{ ai, ci, ci - ai });
            const now = nowUs();
            var result = self.log.entriesRange(.{ .lo = ai + 1, .hi = ci + 1, .max_bytes = max_apply_bytes }) catch return;
            _metrics.g().observeStage("entries_range", nowUs() - now);
            defer result.deinit();
            if (result.entries.len == 0) return;

            for (result.entries) |entry| {
                // A range read begins at the log's first entry when
                // asked for one below it; only the next one applies.
                if (entry.index != ai + 1) return;

                const reader = zen.LogEntryReader.parseRoot(entry.bytes) catch continue;

                const ety = reader.entryType();
                // The data as proposed: decoded here, once, for whichever
                // branch below takes it. Failing is retried like a failed
                // apply, so the fiber stays responsive to shutdown.
                const data = while (true) {
                    break compression.maybeUnpack(
                        self.allocator,
                        reader.codec(),
                        reader.data(),
                        &self.apply_scratch,
                    ) catch |err| {
                        utils.logEvery(.err, 5, "entry idx={d}: decode " ++
                            "data: {s}, retrying", .{
                            entry.index, @errorName(err),
                        });
                        if (self.isShuttingDown()) return;
                        fiber.sleepMs(1);
                        continue;
                    };
                };
                if ((ety == .data or ety == .manifest) and data.len > 0) {
                    if (self.state_machine) |s| {
                        // One observation per state-machine apply call —
                        // each carries one Raft entry's worth of work
                        // (e.g. a batched forest.put). Lets us see whether
                        // the apply path is the bottleneck when commit
                        // outpaces apply.
                        const t_apply = utils.coarseMs();
                        // Timeline: queueing behind earlier entries, and the
                        // apply call itself, split.
                        const picked_us = nowUs();
                        _metrics.timeline().record(entry.index, .picked, picked_us);
                        const sm_entry = Entry{
                            .index = entry.index,
                            .term = entry.term,
                            .timestamp = reader.timestamp(),
                        };
                        // Retry on apply failure with a 1 ms backoff so the
                        // raft fiber stays responsive to shutdown. The state
                        // machine must NOT do its own retry loop — it would
                        // wedge shutdown.
                        //
                        // A 1 ms retry would print a thousand lines a
                        // second: both lines are rate-limited, the
                        // expected `RecoveryInProgress` of startup at
                        // debug, a real failure at err.
                        while (true) {
                            s.apply(sm_entry, data) catch |err| {
                                // An allocation can fail anywhere in an apply,
                                // so the state machine may hold part of the
                                // entry, and a second apply on top of that is
                                // not the first one. The node stops as on a log
                                // that failed, and its next start applies the
                                // entry whole.
                                if (err == error.OutOfMemory) {
                                    raft_log.err("node {d}: apply " ++
                                        "idx={d}: out of memory, " ++
                                        "stopping", .{
                                        self.id, entry.index,
                                    });
                                    self.shutdown.fail();
                                    return;
                                }
                                if (err == error.RecoveryInProgress) {
                                    utils.logEvery(.debug, 5, "apply " ++
                                        "idx={d}: recovery in progress, " ++
                                        "retrying", .{entry.index});
                                } else {
                                    utils.logEvery(.err, 5, "apply idx={d}: " ++
                                        "{s}, retrying", .{
                                        entry.index, @errorName(err),
                                    });
                                }
                                if (self.isShuttingDown()) return;
                                // No retry gets past a file that is
                                // gone: the leader's snapshot does.
                                if (self.needsSnapshot()) return;

                                fiber.sleepMs(1);
                                continue;
                            };
                            break;
                        }
                        _metrics.g().observePhase("apply", t_apply);
                        _metrics.g().observeStage(
                            if (ety == .manifest) "apply_manifest" else "apply_data",
                            nowUs() - picked_us,
                        );
                    }
                } else if (ety == .snapshot and data.len > 0) {
                    self.applySnapshotEntry(data, entry.index) catch |err| {
                        raft_log.err("applySnapshotEntry at index={d}: {s}", .{ entry.index, @errorName(err) });
                    };
                }
                ai = entry.index;
                _metrics.timeline().record(ai, .apply, nowUs());
                self.apply_index.store(ai, .release);
                // Advance applied AFTER the state machine has applied the
                // entry (or is a no-op for empty-data ticks). Matches the
                // read contract: "applied.ts >= T implies every entry with
                // timestamp <= T is visible." advance() broadcasts under
                // its own lock, so no reader can be mid-(check, suspend).
                self.applied_ts.advance(reader.timestamp());
                // Apply waiters wake here, after the entry is applied and
                // `applied_ts` has passed it; commit waiters woke in
                // `advanceCommitIndex`, without waiting for apply.
                self.apply_waiters.finishThrough(ai);
            }
        }
        dbg(
            "applyCommits.2 ticks: {d} node {d}: applyCommits ai={d} ci={d}",
            .{ self.tick_count, self.id, ai, ci },
        );
    }

    /// Tick loop: periodically notifies the event notifier to trigger raft processing.
    pub fn tickLoop(self: *Node, tick_interval_ms: u32) void {
        const tick_dur: u64 = tick_interval_ms;
        while (!self.isShuttingDown()) {
            fiber.sleepMs(tick_dur);
            self.event_notify.notify();
        }
    }

    /// Adaptive HLC tick loop. On the leader only: wakes every 400 ms and
    /// checks whether wall-clock seconds have advanced past the last log
    /// entry's HLC second. If yes, proposes an empty-data LogEntry so
    /// `apply_ts` advances on followers even during write-quiet periods.
    /// During active writes, each user mutation naturally advances the
    /// last log entry's second, so no tick fires. Followers are passive —
    /// they receive the leader's empty entries via normal AppendEntries
    /// replication and advance their own `apply_ts` on apply.
    ///
    /// The wait-for-commit doubles as a rate-limit: only one tick can be
    /// in flight at a time, so burst-piling under apply lag is impossible.
    pub fn clockTickLoop(self: *Node) void {
        const poll: u64 = 400;
        while (!self.isShuttingDown()) {
            fiber.sleepMs(poll);
            if (!self.isLeader()) continue;

            const last_ts = utils.hlc.HLC.fromU64(self.log.lastTimestamp());
            const wall_sec: u32 = coarseSeconds();
            if (wall_sec <= last_ts.seconds) continue;

            self.proposeAndWaitForApply(&.{}, .data) catch |err| {
                // The queue closes under a tick during shutdown.
                if (self.isShuttingDown()) continue;
                raft_log.warn("clock tick propose failed: {s}", .{@errorName(err)});
            };
        }
    }

    /// The WAL writer fiber's report after each batch: mark the
    /// timeline and poke mainLoop, whose advance() commits through
    /// `log.syncedIndex()`. The leader appends and broadcasts while the
    /// disk is busy (Raft paper §7 pipelining).
    fn onWritten(ctx: *anyopaque, written: DiskWAL.Written) void {
        const self: *Node = @ptrCast(@alignCast(ctx));
        const tl = _metrics.timeline();
        tl.recordRange(written.first_index, written.last_index, .write_start, written.started_us);
        tl.recordRange(written.first_index, written.last_index, .write_end, written.done_us);
        self.event_notify.notify();
    }

    /// The log gave up on a write, so nothing more can be made
    /// durable: the node stops, and the proposals in flight fail.
    fn onLogFailed(ctx: *anyopaque) void {
        const self: *Node = @ptrCast(@alignCast(ctx));
        self.shutdown.fail();
    }

    /// The timeline's clock: monotonic microseconds, since it only
    /// takes differences.
    fn nowUs() i64 {
        return utils.timestampNow(.monotonic, .micros);
    }

    /// Main processing loop. Blocks on the event notifier, drains inbound messages,
    /// processes proposals, advances state, and broadcasts to peers.
    pub fn mainLoop(self: *Node, tick_interval_ms: u32) void {
        const tick_ms: i64 = @as(i64, tick_interval_ms);
        var last_tick: i64 = utils.coarseMs();

        while (!self.isShuttingDown()) {
            self.event_notify.wait();
            if (self.isShuttingDown()) break;

            // Phase: inbound — drain inbound_ch (handle AE, AER, RV replies).
            // We observe even when the queue was empty: the histogram includes
            // a 0-bucket sample, which is information about how often the loop
            // ran without inbound work to do.
            var t = utils.coarseMs();
            while (self.inbound_ch.tryReceive()) |msg| {
                defer self.allocator.free(msg.payload);
                switch (msg.message_type) {
                    msg_type_raft => {
                        self.handleInbound(msg.payload) catch {};
                    },
                    else => {},
                }
            } else |_| {}
            _metrics.g().observePhase("inbound", t);

            const ci_before = self.commit_index.load();
            const last_before = self.log.lastIndex();

            // Phase: propose — drain proposal queue, build entries, persist,
            // register apply callbacks. Sub-phases ("propose_build" and
            // "propose_persist") are observed inside appendProposalsToLeaderLog.
            t = utils.coarseMs();
            // The proposers were told; the loop goes on, and the next
            // batch tries the log again.
            _ = self.processProposalRequests() catch |err| utils.logEvery(
                .err,
                1,
                "node {d}: proposals not appended: {s}",
                .{ self.id, @errorName(err) },
            );
            _metrics.g().observePhase("propose", t);
            const log_grew = self.log.lastIndex() > last_before;

            // The appends above went to the WAL's write buffer and asked
            // its writer fiber for a round; `onWritten` pokes this loop
            // after each batch, and advance() below commits only through
            // `log.syncedIndex()`. mainLoop never waits on the disk.

            // Phase: advance — advanceCommitIndex + applyConfChanges + notify.
            t = utils.coarseMs();
            self.advance();
            _metrics.g().observePhase("advance", t);

            const ci_advanced = self.commit_index.load() > ci_before;

            var heartbeat_due = false;
            const now = utils.coarseMs();
            if (now - last_tick >= tick_ms) {
                heartbeat_due = self.tick() catch false;
                last_tick = now;
            }

            // Phase: broadcast — for multi-voter clusters, the WAL fsync
            // runs concurrently with these network sends.
            t = utils.coarseMs();
            self.maybeBroadcast(heartbeat_due or ci_advanced or log_grew);
            _metrics.g().observePhase("broadcast", t);
        }
        // Nothing commits any more: close the proposal queue (a late
        // propose fails inline with QueueClosed), reject what it still
        // holds and fail every waiter parked on a commit, here on the
        // fiber that owns `commit_waiters`. Until now they waited for
        // abortPending, which main runs after Engine.wait has joined
        // this loop: a proposer in that group deadlocked the join, as
        // the clock tick did on the apply side.
        self.proposal_ch.close(.graceful);
        self.rejectQueued(.shutdown);
        self.failCommitWaiters(.shutdown);
    }

    pub fn isLeader(self: *const Node) bool {
        return self.standing.state == .leader;
    }

    pub fn getLeaderId(self: *const Node) ?NodeId {
        return self.standing.leader_id;
    }

    pub fn clusterSize(self: *const Node) u32 {
        return @intCast(self.peers.count() + 1);
    }

    /// Block until we're the leader, then propose an empty .manifest
    /// entry and wait for it to apply. It is appended behind the
    /// term's no-op from `becomeLeader`, so by Raft's prior-term
    /// commitment rule every prior entry in the WAL is committed and
    /// applied before it. Callers that need a fully-applied state
    /// machine before they start working — e.g. compactors that
    /// fetchAdd `next_file_id` for new SSTs — call this first to avoid
    /// claiming an id that an unapplied WAL-tail entry already used.
    ///
    /// Empty payload (`data.len == 0`) is recognised by the apply path
    /// as a no-op (no state-machine call), so this barrier doesn't do
    /// any redundant manifest work itself.
    pub fn waitForQuorum(self: *Node) RaftError!void {
        const interval: u64 = 50;
        while (!self.isShuttingDown()) {
            if (self.isLeader()) break;
            fiber.sleepMs(interval);
        }
        if (self.isShuttingDown()) return;
        try self.proposeAndWaitForApply(&.{}, .manifest);
    }

    pub fn persistHardState(self: *Node) RaftError!void {
        // Only the fields the raft mainLoop owns. commit_index is updated
        // by `commitPersistLoop`; raft_id by no one after init. The merge
        // happens atomically inside DiskWAL.setHardState, so concurrent
        // commit_index persists won't be clobbered.
        try self.log.setHardState(.{
            .current_term = self.standing.term,
            .voted_for = self.standing.voted_for orelse 0,
            // raft_id pins the metadata to this node so a misplaced data
            // dir can't be silently picked up by a different node id.
            .raft_id = self.id,
        });
        try self.log.sync();
    }

    /// Periodic background loop. Every 1 s, persists `commit_index` to
    /// HardState if it has advanced by at least `min_advance` entries
    /// since the last persisted value. Lets a clean restart skip the
    /// "wait for first current-term commit" delay before the WAL tail
    /// can replay (Raft's prior-term commitment rule). On crash, the
    /// staleness is bounded by ~1 s of entries; the rest is re-derived.
    pub fn commitPersistLoop(self: *Node) void {
        const interval: u64 = 1000;
        const min_advance: u64 = 100;
        while (!self.isShuttingDown()) {
            if (self.shutdown.waitForStart(.shutdown, interval)) break;

            const ci = self.commit_index.load();
            const persisted = self.log.hardState().commit_index;
            if (ci < persisted + min_advance) continue;
            self.log.setHardState(.{ .commit_index = ci }) catch |err| {
                raft_log.err("commitPersistLoop: setHardState failed: {s}", .{
                    @errorName(err),
                });
                continue;
            };
        }

        // Final persist on the way out: a graceful restart then applies the
        // full committed tail during recovery, BEFORE any listener serves —
        // otherwise a short-lived node (< min_advance entries) restarts at
        // the stale index and clients race the post-election re-commit.
        const ci = self.commit_index.load();
        if (ci > self.log.hardState().commit_index) {
            self.log.setHardState(.{ .commit_index = ci }) catch |err| {
                raft_log.err("commitPersistLoop: final setHardState " ++
                    "failed: {s}", .{@errorName(err)});
            };
        }
    }

    pub fn persistLog(self: *Node, entries: []const zen.LogEntryBuffer) RaftError!void {
        try self.log.addEntries(entries);
        try self.log.sync();
    }

    pub fn isLogUpToDate(self: *const Node, candidate_term: u64, candidate_index: u64) bool {
        const last_term = self.log.lastTerm();
        if (candidate_term > last_term) return true;
        if (candidate_term < last_term) return false;
        return candidate_index >= self.log.lastIndex();
    }

    fn sendEncoded(self: *Node, to: NodeId, payload: []u8) void {
        const tr = self.transport orelse {
            self.allocator.free(payload);
            return;
        };
        const value = utils.RefValue.init(self.allocator, payload) catch {
            self.allocator.free(payload);
            return;
        };
        defer value.decrRef();
        tr.sendMsg(to, .p0, _serial.msg_type_raft, value) catch |err| {
            utils.logEvery(.debug, 5, "sendMsg to {d} failed: {s}", .{
                to, @errorName(err),
            });
        };
    }

    fn decodeConfChange(self: *Node, reader: zen.ConfChangeReader) RaftError!ConfChange {
        _ = self;
        const change_type = reader.changeType();
        if (change_type == .unknown) return RaftError.InvalidMessage;
        return .{
            .change_type = change_type,
            .node_id = reader.nodeId(),
            .addr = reader.addr(),
        };
    }

    fn sendRequestVote(self: *Node, to: NodeId, is_prevote: bool) !void {
        var writer = try zen.RequestVoteWriter.init(self.allocator);
        defer writer.deinit();

        try writer.set(.{
            .term = self.standing.term,
            .candidate_id = self.id,
            .last_log_index = self.log.lastIndex(),
            .last_log_term = self.log.lastTerm(),
            .is_prevote = is_prevote,
        });
        const out = try writer.finishWithTail();
        const bytes = out.bytes orelse return zen.Error.Invalid;
        self.sendEncoded(to, bytes);
    }

    fn sendRequestVoteReply(self: *Node, to: NodeId, reply: struct {
        /// Null: this node's own.
        term: ?u64 = null,
        vote_granted: bool = false,
        is_prevote: bool,
    }) !void {
        var writer = try zen.RequestVoteReplyWriter.init(self.allocator);
        defer writer.deinit();

        try writer.set(.{
            .term = reply.term orelse self.standing.term,
            .vote_granted = reply.vote_granted,
            .from = self.id,
            .is_prevote = reply.is_prevote,
        });
        const buf = try writer.finishWithTail();
        const bytes = buf.bytes orelse return zen.Error.Invalid;
        self.sendEncoded(to, bytes);
    }

    fn sendAppendEntriesReply(self: *Node, to: NodeId, opts: struct {
        success: bool,
        last_index: u64,
        conflict_term: u64,
        conflict_index: u64,
    }) !void {
        var writer = try zen.AppendEntriesReplyWriter.init(self.allocator);
        defer writer.deinit();

        try writer.set(.{
            .term = self.standing.term,
            .success = opts.success,
            .from = self.id,
            .last_index = opts.last_index,
            .conflict_term = opts.conflict_term,
            .conflict_index = opts.conflict_index,
            .min_read_ts = if (self.state_machine) |sm| sm.minReadTs() else 0,
            .snapshot_index = self.log.snapshotIndex(),
            .needs_snapshot = self.needsSnapshot(),
        });
        const buf = try writer.finishWithTail();
        const bytes = buf.bytes orelse return zen.Error.Invalid;
        self.sendEncoded(to, bytes);
    }

    pub fn quorumSize(self: *const Node) usize {
        return self.quorum_size;
    }

    fn advanceCommitIndex(self: *Node) void {
        if (self.standing.state != .leader) return;

        var matches = std.ArrayList(u64).empty;
        defer matches.deinit(self.allocator);

        // Leader always has its own log up to lastIndex.
        // The leader's own vote: what is durable, not what is appended.
        matches.append(self.allocator, self.log.syncedIndex()) catch return;

        for (self.peers.values()) |peer| {
            if (peer.role != .voter) continue;
            matches.append(self.allocator, peer.last_index) catch return;
        }

        if (matches.items.len == 0) return;

        std.mem.sort(u64, matches.items, {}, comptime std.sort.asc(u64));

        const quorum_pos = matches.items.len - self.quorum_size;
        const candidate = matches.items[quorum_pos];
        if (candidate <= self.commit_index.load()) return;

        const term = self.log.term(candidate) catch return orelse return;
        if (term != self.standing.term) return;

        const prev = self.commit_index.load();
        self.commit_index.advance(candidate);
        _metrics.timeline().recordRange(prev + 1, candidate, .commit, nowUs());

        self.processCommitWaiters(candidate);
    }

    /// Fire the commit callbacks of every pending proposal at or below
    /// `ci`, in index order. Main loop only. Everything queued is this
    /// leader's: the leader commits only entries of its own term, and a
    /// step-down fails the queue before the term changes.
    fn processCommitWaiters(self: *Node, ci: u64) void {
        var n: usize = 0;
        for (self.commit_waiters.items) |w| {
            if (w.entry.index > ci) break;
            w.finish(.committed);
            n += 1;
        }
        if (n > 0) self.commit_waiters.replaceRangeAssumeCapacity(0, n, &.{});
    }

    // commit_index advances when leader sees a quorum match.
    // apply_index advances when entries are applied to the state machine (via callbacks).
    // conf_applied_index advances when conf changes are applied to raft membership.
    //
    // `commit_index.advance()` broadcasts internally on a real advance, so
    // applyLoop (state-machine apply) is woken without a separate notify
    // call; proposal commit callbacks fire right there in advanceCommitIndex.
    pub fn advance(self: *Node) void {
        self.advanceCommitIndex();
        self.applyConfChanges();
    }

    fn applyConfChanges(self: *Node) void {
        const ci = self.commit_index.load();
        if (self.conf_applied_index >= ci) return;
        dbg("applyConfChanges node={d} conf_applied={d} ci={d}", .{ self.id, self.conf_applied_index, ci });

        while (self.conf_applied_index < ci) {
            var result = self.log.entriesRange(.{
                .lo = self.conf_applied_index + 1,
                .hi = ci + 1,
                .ty = .conf,
            }) catch return;
            defer result.deinit();

            // A start replays the conf entries up to the commit index
            // it finds written (`restoreConfState`): written first,
            // that is no fewer than were applied. Only when there is
            // a conf entry: the write is a sync, and most commits
            // carry none.
            const written = self.log.hardState().commit_index;
            const entries = result.entries;
            if (entries.len > 0 and written < entries[entries.len - 1].index)
                self.log.setHardState(.{ .commit_index = ci }) catch |err| {
                    utils.logEvery(.err, 5, "node {d}: conf entries wait" ++
                        " for the commit index to be written: {s}", .{
                        self.id, @errorName(err),
                    });
                    return;
                };

            for (entries) |entry| {
                self.conf_applied_index = entry.index;
                const reader = zen.LogEntryReader.parseRoot(entry.bytes) catch continue;
                if (reader.confChange()) |cc_reader| {
                    const cc = self.decodeConfChange(cc_reader) catch continue;
                    self.applyConfChange(cc);
                    self.pending_conf_change = false;
                }
            }

            // All conf entries in the range were returned — we're caught up.
            if (result.eof) {
                self.conf_applied_index = ci;
                return;
            }
        }
    }

    /// `cc` is committed.
    fn applyConfChange(self: *Node, cc: ConfChange) void {
        raft_log.info("node {d}: applyConfChange type={s} target={d} addr={s}", .{
            self.id, @tagName(cc.change_type), cc.node_id, cc.addr,
        });
        const adds = switch (cc.change_type) {
            .add_voter, .add_learner, .to_voter, .to_learner => true,
            else => false,
        };
        // A snapshot's conf state is of a later index than the
        // snapshot: the entries above it may add a node that it
        // already names as removed. Any other entry that adds one is
        // none a leader proposes (`confProblem`).
        if (adds and self.removed.contains(cc.node_id)) return;

        if (cc.node_id == self.id) {
            // Update our own role.
            switch (cc.change_type) {
                .add_voter, .to_voter => {
                    if (self.standing.state == .learner)
                        self.standing.state = .follower;
                },
                .add_learner, .to_learner => self.standing.state = .learner,
                .remove_node => if (self.standing.state == .leader)
                    self.leaveSoon()
                else
                    self.leave(),
                .update_addr => {}, // Our own address — nothing to do locally.
                .unknown, _ => {},
            }
            // This node counts among the voters or not from here on.
            self.recomputeQuorum();
        } else {
            switch (cc.change_type) {
                .add_voter => self.addPeer(cc.node_id, .voter, cc.addr),
                .add_learner => self.addPeer(cc.node_id, .learner, cc.addr),
                .to_voter => self.setPeerRole(cc.node_id, .voter),
                .to_learner => self.setPeerRole(cc.node_id, .learner),
                .remove_node => {
                    self.removePeer(cc.node_id);
                    self.noteRemoved(cc.node_id);
                },
                .update_addr => self.updatePeerAddr(cc.node_id, cc.addr),
                .unknown, _ => {},
            }
        }
        // Manage transport peers directly.
        if (self.transport) |tr| {
            switch (cc.change_type) {
                .add_voter, .add_learner => {
                    if (cc.addr.len > 0 and cc.node_id != self.id) {
                        tr.addPeer(cc.node_id, cc.addr) catch |err| {
                            raft_log.err("addPeer for {d} failed: {}", .{ cc.node_id, err });
                            // A member this node never dials.
                            if (err == error.OutOfMemory)
                                self.confFailed(cc.node_id, err);
                        };
                    }
                },
                .remove_node => {
                    if (cc.node_id != self.id) tr.removePeer(cc.node_id);
                },
                else => {},
            }
        }
        if (self.on_conf_applied) |cb| {
            cb(self.on_conf_applied_ctx.?, cc);
        }
    }

    fn hasPeer(self: *Node, id: NodeId) bool {
        return self.peers.contains(id);
    }

    fn addPeer(self: *Node, id: NodeId, role: PeerRole, addr: String) void {
        if (self.hasPeer(id)) return;
        const owned_addr = self.allocator.dupe(u8, addr) catch |err|
            return self.confFailed(id, err);
        _ = self.peers.put(self.allocator, id, .{
            .id = id,
            .next_index = self.log.lastIndex() + 1,
            .last_index = 0,
            .role = role,
            .addr = owned_addr,
            .heard_tick = self.tick_count,
        }) catch |err| {
            self.allocator.free(owned_addr);
            return self.confFailed(id, err);
        };
        self.recomputeQuorum();
    }

    /// A change to the members that was not made, for memory: the
    /// node counts votes over members the log does not name, so it
    /// stops, and reads them from the log when it is started again.
    fn confFailed(self: *Node, id: NodeId, err: anyerror) void {
        raft_log.err("node {d}: a change to node {d} was not made: " ++
            "{s}, stopping", .{ self.id, id, @errorName(err) });
        self.shutdown.fail();
    }

    fn removePeer(self: *Node, id: NodeId) void {
        if (self.peers.fetchOrderedRemove(id)) |kv| {
            if (kv.value.addr.len > 0) self.allocator.free(kv.value.addr);
        }
        self.recomputeQuorum();
        if (id == self.id) {
            self.standing.state = .learner;
        }
    }

    fn updatePeerAddr(self: *Node, id: NodeId, addr: String) void {
        const peer = self.peers.getPtr(id) orelse return;
        const owned_addr = self.allocator.dupe(u8, addr) catch |err|
            return self.confFailed(id, err);
        if (peer.addr.len > 0) self.allocator.free(peer.addr);
        peer.addr = owned_addr;
        // Update transport connection if running.
        if (self.transport) |tr| {
            tr.addPeer(id, addr) catch |err| {
                raft_log.err("updatePeerAddr: transport addPeer for {d} failed: {s}", .{ id, @errorName(err) });
                // Its connections still go to the old address.
                if (err == error.OutOfMemory) self.confFailed(id, err);
            };
        }
    }

    fn setPeerRole(self: *Node, id: NodeId, role: PeerRole) void {
        if (self.peers.getPtr(id)) |peer| {
            peer.role = role;
            self.recomputeQuorum();
        } else {
            // If it's not a peer, treat as add with desired role.
            self.addPeer(id, role, "");
            return;
        }
        if (id == self.id) {
            if (role == .learner) {
                self.standing.state = .learner;
            } else if (self.standing.state == .learner) {
                self.standing.state = .follower;
            }
        }
    }

    fn recomputeQuorum(self: *Node) void {
        var voters: usize = 0;
        if (self.standing.state != .learner) voters += 1;
        for (self.peers.values()) |peer| {
            if (peer.role == .voter) voters += 1;
        }
        self.quorum_size = (voters / 2) + 1;
        dbg("node={d} quorum_size={d}", .{ self.id, self.quorum_size });
    }

    /// A draw between the shortest election timeout and the longest.
    fn electionTimeout(self: *Node) u32 {
        const draw = self.prng.random().int(u32);
        const min = self.config.election_timeout_min_ticks;
        const max = self.config.election_timeout_max_ticks;
        return min + (draw % ((max - min) + 1));
    }

    fn resetElectionTimeout(self: *Node, reason: TimeoutResetReason) void {
        _ = reason;
        self.standing.election_timeout = self.electionTimeout();
    }

    fn stepDown(self: *Node, new_term: u64) RaftError!void {
        const prev_state = self.standing.state;
        const prev_term = self.standing.term;
        // A term it has no vote in and has heard no leader of.
        self.standing = .{
            .state = if (prev_state == .learner) .learner else .follower,
            .term = new_term,
            .election_timeout = self.electionTimeout(),
        };
        self.failAllPendingCallbacks(.step_down);
        dbg(
            "step-down tick={d} node={d} {s}/term={d} -> {s}/term={d}",
            .{ self.tick_count, self.id, @tagName(prev_state), prev_term, @tagName(self.standing.state), self.standing.term },
        );
        try self.persistHardState();
    }

    /// HLC timestamp of the most-recently applied entry on this node.
    /// Reads bounded by `read_ts` must wait until `appliedTs() >= read_ts`.
    pub fn appliedTs(self: *Node) u64 {
        return self.applied_ts.load();
    }

    /// Block the caller until this node's applied timestamp >= `target_ts`
    /// or the timeout expires. Returns `error.Timeout` if the deadline
    /// passes before catch-up.
    pub fn waitForApplied(self: *Node, target_ts: u64, timeout_ms: u64) !void {
        return self.applied_ts.waitFor(target_ts, timeout_ms);
    }

    fn failAllPendingCallbacks(self: *Node, status: CommitStatus) void {
        self.failCommitWaiters(status);
        self.apply_waiters.failAll(status);
    }

    /// Fail every waiter parked on a commit. Main loop only while it
    /// runs (`commit_waiters` is its); abortPending once it is gone.
    fn failCommitWaiters(self: *Node, status: CommitStatus) void {
        for (self.commit_waiters.items) |w| w.finish(status);
        utils.clearRetainCap(&self.commit_waiters);
    }

    /// Reject every proposal still in the queue: none will reach the
    /// log. Main loop only while it runs; abortPending once it is gone.
    fn rejectQueued(self: *Node, status: CommitStatus) void {
        while (self.proposal_ch.tryReceive()) |received| {
            var req = received;
            self.allocator.free(req.data);
            self.reject(&req, status);
        } else |_| {}
    }

    /// A proposal that never reached the log: no index, this term.
    /// The request loses its waiter, which its proposer may free from
    /// here on, so a request that still has one is not settled yet.
    fn reject(self: *Node, req: *ProposalRequest, status: CommitStatus) void {
        const w = req.waiter orelse return;
        req.waiter = null;
        w.entry = .{ .term = self.standing.term, .index = 0 };
        w.finish(status);
    }

    // TESTING ONLY
    // _propose is and should only being used by tests.
    pub fn _propose(self: *Node, data: String) RaftError!u64 {
        if (self.standing.state != .leader) return RaftError.NotLeader;

        const new_index = self.log.lastIndex() + 1;
        var writer = try zen.LogEntryWriter.init(self.allocator);
        defer writer.deinit();
        try writer.set(.{
            .index = new_index,
            .term = self.standing.term,
            .timestamp = self.hlc.next().asU64(),
            .data = data,
            .entry_type = zen.EntryTypeEnum.data,
            .conf_change = zen.NullOffset,
        });
        var entry = try writer.finishWithTail();
        defer entry.deinit();

        try self.log.addEntries(&[_]zen.LogEntryBuffer{entry});
        try self.log.sync();
        self.advance();
        self.maybeBroadcast(true);
        return new_index;
    }
};
