// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const raft = @import("raft");
const zdb = @import("zdb");
const _governor = @import("governor.zig");
const _manifest_queue = @import("manifest_queue.zig");
const fiber = @import("zfiber");
const galloc = @import("galloc");
const m = @import("metrics");
const flags = @import("flags");
const utils = @import("raft").utils;
const String = utils.String;

/// `--snapshot` — Raft snapshot triggers, polling cadence, and the SST
/// file reclamation that hangs off snapshots. The snapshot loop reads
/// these every iteration so operators can tune at runtime via the live
/// flags channel.
pub const SnapshotCfg = struct {
    min_bytes: u64 = 1 << 30, // 1 GiB
    min_age_seconds: u64 = 10 * 60, // 10 minutes
    poll_interval_seconds: u64 = 60,
    orphan_min_age_seconds: u64 = 30 * 60,
    orphan_scan_interval_seconds: u64 = 30 * 60,
    max_txn_age_seconds: u64 = 60 * 60,

    pub const docs = .{
        .self = "Raft snapshot triggers. The leader cuts a snapshot at the" ++
            " newest entry min_age_seconds old or with min_bytes of log" ++
            " after it, once min_age_seconds have passed since its last" ++
            " snapshot or the log the new one folds in reaches min_bytes.",
        .min_bytes = "Log kept after a snapshot's cut; a snapshot that" ++
            " folds in this much is due before min_age_seconds.",
        .min_age_seconds = "A snapshot is cut at an entry at least this" ++
            " many seconds old, and is due this long after the last.",
        .poll_interval_seconds = "How often the snapshot loop checks the" ++
            " criteria.",
        .orphan_min_age_seconds = "SST files the manifest does not know are" ++
            " removed once the leader has found them so for this long;" ++
            " must exceed one compaction's window from first output" ++
            " write to proposal.",
        .orphan_scan_interval_seconds = "How often the remote store is" ++
            " scanned for orphan SST files.",
        .max_txn_age_seconds = "How long an open transaction on any" ++
            " voting node holds back the read floor, and with it the" ++
            " versions it can see. One open for longer is refused as" ++
            " snapshot too old on its next statement. At most 12 hours.",
    };
};

const zdb_bufs = zdb.buffers;
const _manifest = zdb.manifest;
const _snapshot = zdb.snapshot;
const Forest = zdb.forest.Forest;
const ReadMarks = zdb.forest.ReadMarks;
const Item = zdb.kv.Item;
const Key = zdb.kv.Key;
const Meta = zdb.kv.Meta;
const TreeKey = zdb.kv.TreeKey;
const metrics = zdb.metrics;
const log = std.log.scoped(.engine);
/// A manifest apply past this holds every entry behind it: a warning.
const slow_manifest_apply_us: i64 = 100_000;

/// A front-end's hook into the commit stream. `onData` fires on the apply
/// fiber right after a committed Mutations entry is written to the forest,
/// with the entry's namespace and the rows written — a Mutations entry is
/// single-namespace (apply skips any key disagreeing with it), so `ns`
/// names every item's home. Lets a front-end (SQL) maintain caches (e.g.
/// a per-table max row id) from the commit stream on EVERY node, and a
/// node that becomes leader inherits them without re-scanning. MUST NOT
/// block, propose, or re-enter the engine.
pub const ApplyObserver = struct {
    ctx: *anyopaque,
    onData: *const fn (
        ctx: *anyopaque,
        ns: u64,
        items: []const zdb.kv.Item,
    ) void,
};

pub const StorageImpl = struct {
    forest: *Forest,
    allocator: std.mem.Allocator,
    node: *raft.Node,
    /// For `max_txn_age_seconds`, read when this node reports its
    /// oldest read to the leader (`minReadTs`).
    snapshot_cfg: *flags.Live(SnapshotCfg),
    /// Optional commit-stream hook (see ApplyObserver). Set once at startup
    /// via Engine.setApplyObserver, before the apply loop runs; the loop stops
    /// (eng.wait) before the observer's owner is torn down, so no unregister.
    apply_observer: ?ApplyObserver = null,
    /// Gate the apply path until recovery finishes. Until then trees, route
    /// tables, and SST files referenced by the snapshot may not be in
    /// place, and apply would error-retry-spin. Flipped (along with
    /// `oldest_memtable_index`) by `markRecovered`, which the Engine's
    /// recovery routine calls — even on the no-snapshot fast path so the
    /// gate doesn't wedge the apply loop forever.
    recovery_done: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),
    /// Skip Mutations whose log index is strictly less than this during
    /// recovery replay — the corresponding data is in SSTs that the replay
    /// will install. Set from the recovery snapshot's
    /// `oldest_memtable_index` field (0 if no snapshot, equivalent to "no
    /// skipping"). Read-only after `recovery_done` flips, so no atomic.
    oldest_memtable_index: u64 = 0,
    /// The store no longer holds a file the snapshot on disk names,
    /// or one an entry above it names: the leader deleted it while
    /// this node was down or cut off (`Engine.runSnapshotLoop`).
    /// Nothing applies from then on, and raft asks the leader for
    /// its snapshot, which the node stops to load
    /// (`Node.handleInstallSnapshot`). Never cleared: the next start
    /// begins without it.
    snapshot_lost: std.atomic.Value(bool) = .init(false),
    /// Manifest changes skipped at apply for a tree that was gone.
    /// Each is one that reached the log outside `Engine.mqueue`.
    stale_changes: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),

    pub fn asStateMachine(self: *StorageImpl) raft.Node.StateMachine {
        return .{
            .ctx = @ptrCast(self),
            .applyFn = &applyEntry,
            .ensureFilesFn = &prefetchFiles,
            .isReadyFn = &isReady,
            .snapshotInstallFn = &snapshotInstall,
            .minReadTsFn = &minReadTs,
            .needsSnapshotFn = &needsSnapshot,
        };
    }

    fn needsSnapshot(ctx: *anyopaque) bool {
        const self: *StorageImpl = @ptrCast(@alignCast(ctx));
        return self.snapshot_lost.load(.acquire);
    }

    /// `what` found a file gone from the store.
    fn loseSnapshot(self: *StorageImpl, what: String, index: u64) void {
        if (self.snapshot_lost.swap(true, .acq_rel)) return;

        log.warn("{s} at index={d}: a file it names is gone from the " ++
            "store; waiting for the leader's snapshot", .{ what, index });
    }

    /// Reported to the leader in each append reply: the oldest read
    /// open here, or the applied timestamp when none is.
    fn minReadTs(ctx: *anyopaque) u64 {
        const self: *StorageImpl = @ptrCast(@alignCast(ctx));
        return self.forest.minReadTs(
            self.node.appliedTs(),
            self.snapshot_cfg.cur().max_txn_age_seconds,
            ReadMarks.no_peers,
        );
    }

    /// A snapshot entry applied: its timestamp becomes
    /// `Forest.snapshot_ts`, on every node at this point in the log.
    fn snapshotInstall(ctx: *anyopaque, snap: *const raft.buffers.SnapshotStruct) void {
        const self: *StorageImpl = @ptrCast(@alignCast(ctx));
        const floor = self.forest.setSnapshotTs(snap.timestamp);
        log.info("read floor: snapshot index={d} timestamp={d} floor={d}", .{ snap.index, snap.timestamp, floor });
    }

    /// Cheap check: SM is ready for a data proposal once `recoverFromSnapshot`
    /// has finished AND a real memtable (raft_index != 0) is current. The leader
    /// polls this in `Node.propose`; without the memtable gate, a
    /// write that races startup would land in the placeholder and be dropped
    /// by the first `swapCurrentOut`.
    fn isReady(ctx: *anyopaque) bool {
        const self: *StorageImpl = @ptrCast(@alignCast(ctx));
        return self.recovery_done.load(.acquire) and self.forest.memtables.currentId() != 0;
    }

    fn applyEntry(ctx: *anyopaque, entry: raft.Entry, data: String) anyerror!void {
        // Empty-data entries (clock ticks) have no state machine work — the
        // raft node still advances `apply_ts` after we return, so the tick's
        // timestamp becomes visible to blocked readers.
        if (data.len == 0) return;
        const self: *StorageImpl = @ptrCast(@alignCast(ctx));

        // Recovery barrier: if `runRecovery` is still fetching SSTs and
        // installing the snapshot manifest, applies would fail (missing
        // trees/files). Surface as `error.RecoveryInProgress` so the raft
        // apply loop retries (with shutdown polling) instead of us busy-
        // looping here.
        if (!self.recovery_done.load(.acquire)) return error.RecoveryInProgress;
        // Raft retries, at no cost, until the node stops for the
        // leader's snapshot.
        if (self.snapshot_lost.load(.acquire)) return error.RecoveryInProgress;

        self.applyEntryInner(entry, data) catch |err| {
            // A file is put in the store before the entry that names
            // it is proposed, so one missing at apply was deleted.
            if (err == error.FileNotFound)
                self.loseSnapshot("apply", entry.index);
            return err;
        };
    }

    fn applyEntryInner(self: *StorageImpl, entry: raft.Entry, data: String) !void {
        const parsed = zdb_bufs.parseMessageWithTail(data) catch {
            log.err("on_apply: unknown entry type at index={d}", .{entry.index});
            return;
        };
        switch (parsed) {
            .Mutations => |ms| {
                // Recovery shortcut: mutations below `oldest_memtable_index`
                // are durable in SSTs that the replay will install via
                // upcoming flush proposals. Putting them into the
                // placeholder memtable here would just waste CPU — the
                // placeholder is discarded by the first replayed
                // `newMemtable` anyway.
                if (entry.index < self.oldest_memtable_index) return;

                const ns = ms.namespace();
                const count = ms.kvsLen();

                var items: std.ArrayList(Item) = .empty;
                defer items.deinit(self.allocator);
                try items.ensureTotalCapacity(self.allocator, count);

                for (0..count) |i| {
                    const kv = try ms.kvsAt(@intCast(i));
                    const it = item(
                        entry,
                        ns,
                        i,
                        kv.key(),
                        kv.value(),
                        kv.meta(),
                    );
                    if (it) |row| items.appendAssumeCapacity(row);
                }
                try self.putItems(ns, items.items);
            },
            .ManifestChange => |mc| {
                try self.applyManifestChange(entry, mc);
            },
            else => {
                log.err("on_apply: unhandled message type at index={d}", .{entry.index});
            },
        }
    }

    /// One wire key-value as the item its entry commits, or null for one
    /// that is skipped. Wire keys are marshaled keys (self-describing
    /// ns/tid), with no timestamp: the commit timestamp is the entry's
    /// HLC. Minimum: 12-byte prefix + 1 primary byte. A short key — or a
    /// key whose namespace disagrees with the entry's — means an encoder
    /// bug; skipping keeps apply deterministic across nodes without
    /// wedging the loop on a poison entry.
    fn item(
        entry: raft.Entry,
        ns: u64,
        i: usize,
        wire_key: String,
        value: String,
        meta: u8,
    ) ?Item {
        if (wire_key.len < 13) {
            log.err("on_apply: short wire key at index={d} kv={d} len={d}", .{
                entry.index, i, wire_key.len,
            });
            return null;
        }
        const key = Key.init(wire_key);
        if (key.namespace != ns) {
            log.err("on_apply: key ns={d} != entry ns={d} at index={d} " ++
                "kv={d}", .{ key.namespace, ns, entry.index, i });
            return null;
        }
        return .{
            .key = key,
            .versions = .{ .one = .{
                .ts = entry.timestamp,
                .meta = Meta.fromByte(meta),
                .value = value,
            } },
        };
    }

    /// Committed rows of one namespace into the forest, then to any
    /// front-end cache (SQL's per-table max row id) — on every node, so
    /// a new leader inherits it without a re-scan.
    fn putItems(self: *StorageImpl, ns: u64, items: []const Item) !void {
        try self.forest.put(items);
        if (self.apply_observer) |obs| obs.onData(obs.ctx, ns, items);

        var total_bytes: u64 = 0;
        for (items) |it| total_bytes += it.newest().value.len;
        try metrics.g().bytes_written.incrBy(.{
            .source = "user",
        }, total_bytes);
    }

    /// The rows a DDL's change carries (`ManifestChange.mutations`): a
    /// table's catalog rows, or a dropped table's tombstones. Applied
    /// as a .data entry's are, the recovery shortcut included.
    fn applyRows(
        self: *StorageImpl,
        entry: raft.Entry,
        ms: zdb_bufs.MutationsStruct,
    ) !void {
        if (entry.index < self.oldest_memtable_index) return;
        var items: std.ArrayList(Item) = .empty;
        defer items.deinit(self.allocator);
        try items.ensureTotalCapacity(self.allocator, ms.kvs.len);
        for (ms.kvs, 0..) |kv, i| {
            if (item(entry, ms.namespace, i, kv.key, kv.value, kv.meta)) |it|
                items.appendAssumeCapacity(it);
        }
        try self.putItems(ms.namespace, items.items);
    }

    /// `ts` is the entry's commit timestamp: what a branch takes as its
    /// as-of point.
    fn applyManifestChange(
        self: *StorageImpl,
        entry: raft.Entry,
        mc: zdb_bufs.ManifestChangeReader,
    ) !void {
        const index = entry.index;
        const ts = entry.timestamp;
        const mcs = try mc.toStruct(self.allocator);
        defer {
            mcs.deinit(self.allocator);
            self.allocator.destroy(mcs);
        }

        // The last "enter" without an "exit" names the entry that wedged
        // the apply path; debug only, two lines per manifest change.
        log.debug("applyManifestChange enter idx={d} cmd={t} mt={d} tcs={d}", .{
            index, mcs.cmd, mcs.memtable_id, mcs.sstable_changes.len,
        });
        // The apply fiber applies everything in order: a slow manifest
        // apply holds every data entry behind it, so a slow one is a
        // warning.
        const t0 = utils.timestampNow(.monotonic, .micros);
        defer {
            const took = utils.timestampNow(.monotonic, .micros) - t0;
            log.debug("applyManifestChange exit  idx={d} cmd={t} took={d}us", .{
                index, mcs.cmd, took,
            });
            if (took > slow_manifest_apply_us) {
                log.info(
                    "applyManifestChange slow idx={d} cmd={t} " ++
                        "changes={d} took={d}us",
                    .{ index, mcs.cmd, mcs.sstable_changes.len, took },
                );
            }
        }

        // Its proposer checked this under the change lock and held it
        // until here (`Engine.proposeChange`), so a stale change is one
        // that went around the lock. Skipped whole, as a snapshot draft
        // skips it (`Manifest.apply`): the trees stay the same on both.
        if (self.forest.ground.manifest.isStale(mcs.*)) {
            _ = self.stale_changes.fetchAdd(1, .monotonic);
            log.err(
                "manifest change idx={d} cmd={t} is for a tree that is " ++
                    "gone: skipped",
                .{ index, mcs.cmd },
            );
            return;
        }

        // The rows before the trees and names, so a name never resolves
        // without its rows, though a tree install below may park. A put
        // needs no tree, and the memtable it lands in freezes only at a
        // later entry, so no flush meets the rows before their trees.
        if (mcs.mutations) |ms| try self.applyRows(entry, ms);
        switch (mcs.cmd) {
            .new_memtable => try self.forest.newMemtable(index),
            .flush => try self.forest.applyFlush(index, mcs.sstable_changes, mcs.memtable_id),
            .compaction => {
                // One tree's changes as a rule; a batch of moves lists
                // several trees, each tree's together (`proposeMoves`).
                // A move's table is open already, so no run fails on
                // I/O once an earlier run has changed state.
                var rest = mcs.sstable_changes;
                while (rest.len > 0) {
                    const first = rest[0];
                    var n: usize = 1;

                    while (n < rest.len and
                        rest[n].namespace_id == first.namespace_id and
                        rest[n].tree_id == first.tree_id) n += 1;
                    const run = rest[0..n];
                    rest = rest[n..];

                    const tree = self.forest.getTree(
                        first.namespace_id,
                        first.tree_id,
                    ) orelse continue;
                    defer tree.release();

                    try tree.applyCompaction(index, run);
                    try self.forest.noteCompaction(run);
                }
            },
            .index_backfill => {
                if (mcs.sstable_changes.len > 0) {
                    const sc = mcs.sstable_changes[0];
                    if (self.forest.getTree(sc.namespace_id, sc.tree_id)) |tree| {
                        defer tree.release();
                        try tree.applyBackfill(index, mcs.sstable_changes);
                    }
                }
            },
            .tree_split => try self.forest.applySplit(index, mcs.*),
            .create_ns, .drop_ns, .create_tree, .drop_tree => {
                try self.forest.applyTrees(index, mcs.*);
            },
            .branch_ns => try self.forest.applyNsBranch(
                index,
                ts,
                mcs.*,
            ),
            .branch_table => try self.forest.applyTableBranch(
                index,
                ts,
                mcs.*,
            ),
            else => log.err("unknown ManifestChange cmd={d}", .{@backingInt(mcs.cmd)}),
        }
        // Whatever this change unlisted has no level pointing at it;
        // drop its blocks and its table cache entry now rather than
        // when the file goes.
        try self.forest.evictTables();
    }

    /// StateMachine hook behind the announce prefetch: a peer announced
    /// these files are in the store; open them into the table cache so
    /// the manifest entry that follows applies without waiting on the
    /// store. One batch open, retried until it succeeds — the files that
    /// opened are cache hits on the retry — with error.ShuttingDown the
    /// only exit short of success.
    fn prefetchFiles(
        ctx: *anyopaque,
        files: []const raft.buffers.FileRefStruct,
    ) anyerror!void {
        const self: *StorageImpl = @ptrCast(@alignCast(ctx));
        if (files.len == 0) return;
        const needed = try self.allocator.alloc(zdb.tree.TableNeed, files.len);
        defer self.allocator.free(needed);
        for (needed, files) |*n, f| n.* = .{
            .id = f.id,
            .level = 0,
            .extent = .{
                .offset = f.offset,
                .size = f.size,
                .index_offset = f.index_offset,
            },
        };

        var attempt: u64 = 1;
        while (true) : (attempt += 1) {
            if (self.node.isShuttingDown()) return error.ShuttingDown;
            self.forest.prefetch(needed) catch |err| {
                // The store no longer has one: a compaction went by
                // and the leader deleted it. No retry brings it back,
                // and the announcer hears that this node lacks it.
                if (err == error.FileNotFound) return err;

                utils.logEvery(
                    .warn,
                    5,
                    "prefetch: {d} files attempt={d} failed: {s}; retrying",
                    .{ files.len, attempt, @errorName(err) },
                );
                fiber.sleepMs(300);
                continue;
            };
            return;
        }
    }

    /// Publish the result of recovery to the apply path: install the
    /// snapshot's `oldest_memtable_index` floor and flip the apply-loop
    /// barrier. Must be called exactly once, even on no-snapshot/error
    /// paths, so applies don't stall forever. The release-store pairs
    /// with `applyEntry`'s acquire-load so `oldest_memtable_index` is
    /// visible by the time apply reads it.
    pub fn markRecovered(self: *StorageImpl, oldest_memtable_index: u64) void {
        self.oldest_memtable_index = oldest_memtable_index;
        self.recovery_done.store(true, .release);
    }
};

/// How far a propose blocks: `commit` = replicated to a quorum (durable +
/// ordered); `apply` = also applied to this node's state (locally readable).
pub const Wait = enum { commit, apply };

/// The glue binding `zdb` (the forest) and `raft` (the node) into one
/// replicated storage unit: writes flow through raft and apply into the forest,
/// reads come from the forest, and the background loops keep the LSM healthy via
/// replicated manifest changes. See `root.zig` for the full contract.
pub const Engine = struct {
    allocator: std.mem.Allocator,
    /// One node's parts, owned: `open` opens the raft log, the node over
    /// it and the forest, and `deinit` closes them. The log is on the
    /// heap because the node keeps its address.
    wal: *raft.DiskWAL,
    forest: *Forest,
    node: *raft.Node,
    /// The apply state machine (owned). Loops/handlers gate on
    /// `storage_impl.recovery_done` (and, for data mutations, on the forest
    /// also having a real memtable) so the SM is valid before any proposal.
    storage_impl: StorageImpl,
    /// `Snapshot.readable_index` of the snapshot this boot loaded, 0
    /// with none: what the listeners wait for (`waitForBootCatchUp`).
    /// Written by `start`, before any of them runs.
    readable_index: u64 = 0,
    /// The StateMachine view of `storage_impl`, installed as `node.state_machine`
    /// — must stay at a stable address, hence the heap-allocated Engine.
    sm: raft.Node.StateMachine,
    /// The raft event-loop runtime (owned).
    raft_rt: raft.RaftRuntime,
    snapshot_cfg: *flags.Live(SnapshotCfg),
    runtime_cfg: *flags.Live(fiber.Runtime.Cfg),
    /// Monotonic per-call ID for runCompaction so we can grep its
    /// per-phase log lines (start/build_done/distribute_done/done) out
    /// of a noisy log without picking up unrelated compactions. Wraps
    /// at u64 — we'll never wrap in practice.
    next_compaction_id: std.atomic.Value(u64) = std.atomic.Value(u64).init(1),
    /// Last term in which `catchUp` barriered on a caught-up leader. 0 =
    /// never; a leadership change bumps the term and re-arms the barrier.
    catchup_term: std.atomic.Value(u64) = std.atomic.Value(u64).init(0),

    /// Every manifest change enters the log from here, one at a time,
    /// run by `runManifestQueue`. A change is built from the trees of one
    /// moment and applied at a later one: a flush, a compaction or a
    /// split whose tree a drop removed in between is for nothing, and
    /// a drop that a split got in front of misses a tree. The executor
    /// applies each change before it checks or builds the next, on a
    /// leader that has applied every entry before (`catchUp`), so the
    /// trees a change saw are the trees its apply finds, here and on
    /// every replay of the log. A user's change goes ahead of the
    /// compactors'. A build that takes long, a flush's or a
    /// compaction's tables, runs on the submitter before it queues; a
    /// flush's build routes keys by the trees of its start, so it is
    /// bracketed and no split runs meanwhile (`manifest_queue`).
    mqueue: _manifest_queue.ManifestQueue,

    /// Background fibers: the raft runtime + compaction + snapshot loops, plus
    /// any front-end listeners the binary registers via `spawnListener`.
    /// Spawned by `start()`, joined by `wait()`.
    bg: fiber.Group(void),

    /// What one node needs to come up. What the process shares stays
    /// with the caller: the store, the flags, the block cache.
    pub const OpenOptions = struct {
        wal_dir: String,
        wal: raft.diskwal.OpenOptions = .{},
        raft: raft.Config,
        /// Borrowed, and outlives the engine.
        store: *zdb.vfs.Store,
        /// The database a new WAL's genesis entry creates.
        database: String,
        zdb_cfg: *flags.Live(zdb.config.Config),
        snapshot_cfg: *flags.Live(SnapshotCfg),
        runtime_cfg: *flags.Live(fiber.Runtime.Cfg),
    };

    /// Open one node: the raft log, with its genesis entry when new, the
    /// node over it, the forest, and the wiring between them (the apply
    /// state machine installed on the node, the raft runtime). The one
    /// start sequence there is: the binary and the simulation both call
    /// it. Nothing runs until `start`. Heap-allocated so
    /// `storage_impl`/`sm`/`raft_rt` keep stable addresses.
    pub fn open(allocator: std.mem.Allocator, opts: OpenOptions) !*Engine {
        log.info("opening raft WAL at {s}", .{opts.wal_dir});
        const wal = try allocator.create(raft.DiskWAL);
        errdefer allocator.destroy(wal);

        wal.* = try raft.DiskWAL.openPath(opts.wal_dir, allocator, opts.wal);
        errdefer wal.deinit();

        // Before the node reads the log.
        try seedGenesis(allocator, wal, opts.database);

        const node = try raft.Node.init(allocator, &.{}, wal, opts.raft);
        errdefer node.deinit();
        log.info("raft node initialized id={d}", .{opts.raft.id});

        log.info("opening forest", .{});
        const forest = try Forest.open(allocator, opts.zdb_cfg, opts.store);
        errdefer forest.close();
        log.info("forest opened", .{});

        const self = try allocator.create(Engine);
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .wal = wal,
            .forest = forest,
            .node = node,
            .storage_impl = .{
                .forest = forest,
                .allocator = allocator,
                .node = node,
                .snapshot_cfg = opts.snapshot_cfg,
            },
            .sm = undefined,
            .raft_rt = raft.RaftRuntime.init(allocator, node),
            .snapshot_cfg = opts.snapshot_cfg,
            .runtime_cfg = opts.runtime_cfg,
            .bg = fiber.Group(void).init(allocator),
            .mqueue = _manifest_queue.ManifestQueue.init(allocator),
        };
        self.sm = self.storage_impl.asStateMachine();
        self.node.state_machine = &self.sm;
        return self;
    }

    /// After `stop`, when `start` ran. The forest, the node and the raft
    /// log close here too, in that order. The log's writer is joined
    /// before the node: a write it was in the middle of ends with a
    /// call into the node.
    pub fn deinit(self: *Engine) void {
        self.mqueue.deinit();
        self.bg.deinit();
        self.raft_rt.deinit();

        self.forest.close();
        log.info("deinit: forest done", .{});
        self.wal.stopWriter();
        self.node.deinit();
        log.info("deinit: node done", .{});
        self.wal.deinit();
        self.allocator.destroy(self.wal);
        log.info("deinit: wal done", .{});
        self.allocator.destroy(self);
    }

    /// Before `start`, on a node opened as a learner: brings up the
    /// transport and asks the cluster the `seeds` are in to add this
    /// node. Asked only while no leader's entry is in the log. Once one
    /// is, this node is a member and its leader reaches it, and a
    /// restart must not wait here on a cluster that is down around it.
    pub fn join(self: *Engine, seeds: []const String) !void {
        const node = self.node;
        if (node.transport == null) try node.initTransport();
        if (node.log.lastTerm() != 0) return;

        try raft.joinCluster(node, seeds);
    }

    /// Whether this node holds no state to serve: the store lost what
    /// its snapshot names (`StorageImpl.snapshot_lost`). Its raft loops
    /// run, to take the leader's snapshot, and the node then stops to
    /// be started again; nothing may read from it meanwhile.
    pub fn awaitsSnapshot(self: *const Engine) bool {
        return self.storage_impl.snapshot_lost.load(.acquire);
    }

    /// After the stop: whether the node stopped to load a snapshot
    /// the leader sent it, which the next `open` and `start` on its
    /// log do. Whoever runs the node opens it again at once.
    pub fn stoppedToLoad(self: *const Engine) bool {
        return self.node.adopted_snapshot;
    }

    /// Recover from the snapshot, replay committed entries, then spawn the
    /// engine's background loops (raft runtime + compaction + snapshot) into
    /// `bg`. Non-blocking: the binary registers front-end listeners via
    /// `spawnListener` and blocks on `wait()`. `node.initTransport()` and any
    /// cluster join must run before this. The caller asks `awaitsSnapshot`
    /// before it serves anything.
    pub fn start(self: *Engine) !void {
        // A start that fails leaves no loop running: its caller has
        // only `deinit` left to call.
        errdefer self.stop();
        // Sequenced startup before any loop runs: install the snapshot manifest
        // and synchronously apply every committed WAL entry, so the compaction
        // loop can't propose SST ids that replay is about to install.
        self.recoverFromSnapshot() catch |err| switch (err) {
            error.FileNotFound => self.storage_impl.loseSnapshot(
                "recovery from the snapshot",
                self.node.log.snapshotIndex(),
            ),
            else => return err,
        };
        self.node.applyCommits();

        try self.bg.spawn(.{ .name = "raft" }, runRaft, .{&self.raft_rt});
        try self.bg.spawn(
            .{ .name = "manifest-queue" },
            runManifestQueue,
            .{self},
        );
        try self.bg.spawn(
            .{ .name = "manifest-queue-stop" },
            closeMQueueOnStop,
            .{self},
        );
        try self.bg.spawn(
            .{ .name = "compaction-loop" },
            runCompactionLoop,
            .{self},
        );
        try self.bg.spawn(.{ .name = "snapshot-loop" }, runSnapshotLoop, .{self});
        if (_governor.g() != null) {
            // High priority, so a shrink for a burst does not wait
            // behind a busy worker's queue; high fibers are pinned, to
            // worker 0.
            try self.bg.spawn(
                .{ .priority = .high, .worker_id = 0, .name = "governor" },
                runGovernor,
                .{self},
            );
            try self.bg.spawn(.{ .name = "reclaim" }, runReclaim, .{self});
        }
    }

    /// Has the allocator return memory once resident passes the memory
    /// total (`Governor.excess`). Within the total a freed page stays
    /// with the allocator, which hands it out again without a page
    /// fault. Looks ten times a second: a freed page serves its own
    /// arena alone, so resident passes the total by what the other
    /// arenas allocate between two looks. A load and scan of 2 MiB
    /// rows under a 2 GiB total peaked at 2.9 GiB with a look a second,
    /// 2.1 GiB with ten. On a pool thread: returning pages is an
    /// madvise over each of them, and would hold a worker for all of
    /// it.
    fn runReclaim(self: *Engine) void {
        const gov = _governor.g().?;
        while (!self.node.isShuttingDown()) {
            const excess = gov.excess();
            if (excess > 0) {
                if (fiber.fsops.run(galloc.reclaim, .{excess})) |bytes|
                    gov.reclaimed(excess, bytes)
                else |err|
                    utils.logEvery(.warn, 60, "reclaim: {s}", .{
                        @errorName(err),
                    });
            }
            if (self.node.shutdown.waitForStart(.shutdown, 100)) return;
        }
    }

    /// Sizes the block cache from the rest of the process's memory
    /// (`governor.Governor.tick`), ten times a second: live bytes pass
    /// the total by at most what 100 ms allocates past the margin. The
    /// `--runtime` flags are applied when their version moves, before
    /// the tick, so a live change reaches the tenants' tick that
    /// follows; the governor reads its own.
    fn runGovernor(self: *Engine) void {
        const gov = _governor.g().?;
        var applied: ?u64 = null;
        while (!self.node.isShuttingDown()) {
            const version = self.runtime_cfg.version();
            if (applied != version) {
                fiber.runtime().apply(self.runtime_cfg.cur());
                applied = version;
            }
            gov.tick();
            if (self.node.shutdown.waitForStart(.shutdown, 100)) return;
        }
    }

    /// The raft runtime loop. Runs on the .raft lane directly (no re-spawn).
    fn runRaft(r: *raft.RaftRuntime) void {
        r.run() catch |err| {
            if (err == error.Canceled) return;
            log.err("raft runtime error: {s}", .{@errorName(err)});
            // A node with no raft loops answers nobody: it stops, as
            // on a log that failed, for whoever restarts it.
            r.node.shutdown.fail();
            if (@errorReturnTrace()) |bt| {
                // Zig 0.16 split StackTrace: `@errorReturnTrace` returns
                // `builtin.StackTrace`; `dumpStackTrace` wants `debug.StackTrace`.
                const dbg_trace: std.debug.StackTrace = .{
                    .return_addresses = bt.instruction_addresses[0..bt.index],
                    .skipped = .none,
                };
                std.debug.dumpStackTrace(&dbg_trace);
            }
        };
    }

    /// Closes the manifest queue when shutdown starts, from wherever it
    /// starts: the executor exits and every submitter waiting fails.
    fn closeMQueueOnStop(self: *Engine) void {
        _ = self.node.shutdown.waitForStart(.shutdown, null);
        self.mqueue.close();
    }

    /// The executor: the one fiber that proposes manifest changes, in
    /// the queue's order. See `mqueue`.
    fn runManifestQueue(self: *Engine) void {
        while (self.mqueue.take()) |mreq| {
            _manifest_queue.ManifestQueue.complete(mreq, self.execute(mreq));
        }
    }

    /// One request, on a leader that has applied every entry before
    /// now (`catchUp`). `flush_end` skips the barrier: it must clear
    /// the flag on a node that lost the lead during its flush, or no
    /// split would run until the next flush.
    fn execute(self: *Engine, mreq: *_manifest_queue.Request) !void {
        if (mreq.kind == .flush_end) return self.mqueue.setFlushBuilding(false);

        try self.catchUp();
        switch (mreq.kind) {
            .flush_end => unreachable,
            .flush_begin => self.mqueue.setFlushBuilding(true),
            .change => |mc| try self.proposeChange(mc),
            .compaction => |c| if (c.move)
                try self.proposeMoves(c.changes)
            else
                try self.proposeChange(.{
                    .cmd = .compaction,
                    .sstable_changes = c.changes,
                }),
            .flush => |*f| {
                // A table dropped during the build takes none of the
                // flush. The entry goes out with what is left, even
                // with no table: its apply is what releases the
                // memtables.
                f.kept = self.forest.keepListed(f.changes);
                try self.proposeChange(.{
                    .cmd = .flush,
                    .sstable_changes = f.changes[0..f.kept],
                    .memtable_id = f.memtable_id,
                });
            },
            .drop_tables => |d| {
                var mc = try self.forest.buildTableDrop(
                    self.allocator,
                    d.namespace,
                    d.table_ids,
                );
                defer self.allocator.free(mc.tree_changes);
                defer self.allocator.free(mc.table_changes);
                if (d.kvs.len > 0)
                    mc.mutations = .{ .namespace = d.namespace, .kvs = d.kvs };
                try self.proposeChange(mc);
            },
            .drop_ns => |ns| {
                const mc = try self.forest.buildNsDrop(self.allocator, ns);
                defer self.allocator.free(mc.tree_changes);
                try self.proposeChange(mc);
            },
            .split => |key| try self.executeSplit(key),
        }
    }

    /// A split writes no table, so it is built here, on the trees its
    /// apply will find. The candidate that asked for it may have gone
    /// stale: then there is no split key and nothing is proposed.
    fn executeSplit(self: *Engine, key: TreeKey) !void {
        // `take` leaves a split in the queue while a flush builds.
        std.debug.assert(!self.mqueue.status().flush_building);
        // buildSplit allocates sstable_changes / tree_changes on the
        // arena. No new SST files are produced (split just remaps
        // existing tables between trees), so announceNewFiles is
        // unnecessary here. tree_split routes through
        // applyManifestChange to applySplit on every node.
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        const mc = try self.forest.buildSplit(
            arena.allocator(),
            key.namespace,
            key.tree_id,
        ) orelse {
            log.debug("runSplit tree={d} skipped: no split key", .{
                key.tree_id,
            });
            return;
        };

        // Every moved table is a delete and a create; the create among
        // the tree changes is the new half.
        var n_moved: usize = 0;
        for (mc.sstable_changes) |tc| {
            if (tc.op == .create) n_moved += 1;
        }
        var new_tree_id: u64 = 0;
        for (mc.tree_changes) |tc| {
            if (tc.op == .create) new_tree_id = tc.tree_id;
        }
        log.info("split tree={d}: {d} tables moved to tree={d}", .{
            key.tree_id, n_moved, new_tree_id,
        });

        try self.proposeChange(mc);
    }

    /// Executor only: the one way a change enters the log. Checked
    /// against the trees (`Manifest.isStale`), proposed, and applied
    /// here before the next request runs. `error.StaleChange`, with
    /// nothing proposed, for a change whose tree was dropped since it
    /// was built. A proposal that fails otherwise is not in the log,
    /// or the node is stopping or has stepped down: the next request's
    /// barrier applies what the log kept.
    fn proposeChange(self: *Engine, mc: _manifest.ManifestChange) !void {
        if (self.forest.ground.manifest.isStale(mc)) return error.StaleChange;
        // The whole change: a branch names its source in `branch_from`.
        const payload = try zdb_bufs.marshalRoot(self.allocator, mc);
        defer self.allocator.free(payload);
        try self.node.proposeAndWaitForApply(payload, .manifest);
    }

    /// Executor only. A move is two records and no I/O, and one entry
    /// each, a run of them would hold the queue for its length. So the
    /// moves waiting go out with this one, in one entry, up to
    /// `ManifestQueue.moves_per_entry` of them. One whose tree is gone
    /// fails on its own; the rest share the entry's result.
    fn proposeMoves(
        self: *Engine,
        first: []_manifest.SSTableChange,
    ) !void {
        const stale = self.forest.ground.manifest.isStale(.{
            .cmd = .compaction,
            .sstable_changes = first,
        });
        if (stale) return error.StaleChange;

        var moves: std.ArrayList(*_manifest_queue.Request) = .empty;
        defer moves.deinit(self.allocator);
        try self.mqueue.takeMoves(&moves);
        // Out of the queue, each is completed here, so the room for
        // the whole batch is made before any of them is: a failure
        // then fails every one the same way.
        var all: std.ArrayList(_manifest.SSTableChange) = .empty;
        defer all.deinit(self.allocator);
        var total = first.len;
        for (moves.items) |req| total += req.kind.compaction.changes.len;
        all.ensureTotalCapacity(self.allocator, total) catch |err| {
            completeAll(moves.items, err);
            return err;
        };
        all.appendSliceAssumeCapacity(first);

        var kept: usize = 0;
        for (moves.items) |req| {
            const mc: _manifest.ManifestChange = .{
                .cmd = .compaction,
                .sstable_changes = req.kind.compaction.changes,
            };
            if (self.forest.ground.manifest.isStale(mc)) {
                _manifest_queue.ManifestQueue.complete(req, error.StaleChange);
                continue;
            }
            all.appendSliceAssumeCapacity(mc.sstable_changes);
            moves.items[kept] = req;
            kept += 1;
        }
        const result = self.proposeChange(.{
            .cmd = .compaction,
            .sstable_changes = all.items,
        });
        completeAll(moves.items[0..kept], result);
        return result;
    }

    fn completeAll(
        reqs: []const *_manifest_queue.Request,
        result: anyerror!void,
    ) void {
        for (reqs) |req| _manifest_queue.ManifestQueue.complete(req, result);
    }

    /// Queues one change for the executor and waits for its result.
    fn submit(
        self: *Engine,
        class: _manifest_queue.Class,
        kind: _manifest_queue.Kind,
    ) !void {
        var req: _manifest_queue.Request = .{ .class = class, .kind = kind };
        return self.mqueue.submit(&req);
    }
    /// A front-end accept loop (admin, sql) in the engine's background
    /// group, so it is cancelled and joined with the engine. High
    /// priority, pinned to lane worker 1 (the governor holds 0): an
    /// accepted connection is dealt out ahead of the statements on
    /// that worker, so a busy worker never grows the kernel's queue.
    pub fn spawnListener(
        self: *Engine,
        name: String,
        comptime f: anytype,
        args: anytype,
    ) !void {
        try self.bg.spawn(
            .{ .priority = .high, .worker_id = 1, .name = name },
            f,
            args,
        );
    }

    /// A front end's helper loop in the same group.
    pub fn spawnLoop(
        self: *Engine,
        name: String,
        comptime f: anytype,
        args: anytype,
    ) !void {
        try self.bg.spawn(.{ .name = name }, f, args);
    }

    /// Watcher fiber — one per front-end listener, spawned detached by each
    /// `runListener`. Blocks until the node's shutdown reaches `at` (the
    /// SQL listener stops taking connections at the drain, the admin one
    /// stays up to answer `traces` and `locks` until the stop), then
    /// wakes the listener's parked `accept()` by opening a throwaway connection
    /// to its own address. `accept` has no per-op cancellation in the fiber
    /// runtime, so a sibling fiber has to break it from the outside — and a
    /// real self-connection makes `accept()` return a live stream *cleanly*,
    /// after which the loop sees the stage and exits. We connect
    /// rather than `shutdown()` the listen socket because `shutdown()` wakes
    /// accept but completes it with EINVAL (Linux returns EINVAL for accept on
    /// a shut-down listener) — a noisy `unexpectedErrno` dump in debug builds
    /// plus a spurious "accept failed" on every shutdown.
    pub fn stopListenerOnStart(
        self: *Engine,
        listen_addr: fiber.net.IpAddress,
        at: fiber.Shutdown.Start,
    ) void {
        _ = self.node.shutdown.waitForStart(at, null);
        // Until one connects, or the listener has closed its socket and
        // refuses. One attempt was not enough: under a reconnect storm
        // it failed with an errno xev leaves unnamed, and the accept it
        // did not wake held the shutdown for good.
        while (true) {
            var stream = listen_addr.connect(.{}) catch |err| {
                if (err == error.ConnectionRefused) return;
                utils.logEvery(.warn, 10, "shutdown self-connect failed: " ++
                    "{s}, retrying", .{@errorName(err)});
                fiber.sleepMs(100);
                continue;
            };
            stream.close();
            return;
        }
    }

    /// Block until every background fiber (loops + front-ends) has exited.
    pub fn wait(self: *Engine) void {
        self.bg.wait();
    }

    /// End what `start` began: the loops and the listeners exit, and a
    /// proposal still in flight fails, since nothing is left to resolve
    /// it.
    pub fn stop(self: *Engine) void {
        self.node.shutdown.startShutdown();
        self.wait();
        self.node.abortPending();
    }

    /// Reserve a tree against compaction/split for a long-running
    /// external build (CREATE INDEX's backfill): every level is marked
    /// busy, so the tree offers no job until releaseTree. Keeps the
    /// index tree's bottom level empty while the backfill runs — the
    /// condition its install depends on (Tree.applyBackfill).
    pub fn reserveTree(self: *Engine, key: TreeKey) !void {
        const tree = self.forest.getTree(key.namespace, key.tree_id) orelse
            return error.TreeNotFound;
        defer tree.release();
        try tree.reserveAll();
    }

    pub fn releaseTree(self: *Engine, key: TreeKey) void {
        const tree = self.forest.getTree(key.namespace, key.tree_id) orelse
            return;
        defer tree.release();
        tree.releaseAll() catch |err| {
            log.err("releaseTree tree={d}: {s}", .{
                key.tree_id, @errorName(err),
            });
        };
    }

    pub fn runCompactionLoop(self: *Engine) void {
        // Block until we're leader and have proposed + applied a no-op
        // entry. That commits the prior-term WAL tail (Raft's prior-term
        // commitment rule), so by the time the compactor fibers spawn
        // and start fetchAdd-ing `next_file_id` for new SSTs, every
        // flush/compaction id in the log has already been observed by
        // the apply path. Without this, a compactor could claim an id
        // that an unapplied tail entry already used (PathAlreadyExists
        // when both try to create the same SST file).
        if (!self.behindQuorum("runCompactionLoop")) return;

        const n_compactors = self.forest.live.cur().num_compactors;
        log.info("compaction loops started: num_compactors={d}", .{n_compactors});

        // All compaction loops self-exit via isShuttingDown() — no collective
        // cancel needed; `wait()` is enough. Background fibers don't need
        // `.exclusive` placement: they're allocator-bound and I/O-bound with
        // ample sleep windows, so co-scheduling on shared threads is fine.
        var g = fiber.Group(void).init(self.allocator);
        defer g.deinit();
        // Without every loop nothing is flushed or compacted for as
        // long as the node runs: it stops, and the loops that did
        // start end with it.
        self.spawnCompactionLoops(&g, n_compactors) catch |err| {
            log.err("compaction loops not started: {s}", .{@errorName(err)});
            self.node.shutdown.fail();
        };

        g.wait();
        log.info("compaction loops exiting (shutdown)", .{});
    }

    /// The barrier a background loop starts behind
    /// (`Node.waitForQuorum`), asked again when it fails, on
    /// leadership lost under it or no memory for its proposal: a loop
    /// that returned there would not run again for as long as the
    /// node does. False once the node is stopping.
    fn behindQuorum(self: *Engine, loop: String) bool {
        while (!self.node.isShuttingDown()) {
            self.node.waitForQuorum() catch |err| {
                utils.logEvery(.warn, 5, "{s}: waitForQuorum: {s}", .{
                    loop, @errorName(err),
                });
                fiber.sleepMs(50);
                continue;
            };
            return !self.node.isShuttingDown();
        }
        return false;
    }

    fn spawnCompactionLoops(
        self: *Engine,
        g: *fiber.Group(void),
        n_compactors: usize,
    ) !void {
        try g.ensureTotalCapacity(4 + n_compactors);
        try g.spawn(.{ .name = "memtable-loop" }, runMemtableLoop, .{self});
        try g.spawn(.{ .name = "flush-loop" }, runFlushLoop, .{self});
        // Each levels-loop fiber runs one job at a time, taken from the
        // best tree (`Tree.reserveJob`); with N fibers, N jobs run at
        // once. A tree runs several only on disjoint levels, so an L0
        // merge proceeds while a long rewrite below holds the tree.
        for (0..n_compactors) |_| {
            try g.spawn(.{ .name = "levels-loop" }, runLevelsLoop, .{self});
        }
        try g.spawn(
            .{ .name = "inflight-watchdog" },
            runInFlightWatchdog,
            .{self},
        );
        try g.spawn(.{ .name = "stats-loop" }, runStatsLoop, .{self});
    }

    /// Every 15 s, warns about a manifest change built or waiting for
    /// over 30 s: a stuck compaction, flush, split or new memtable,
    /// wherever the wedge is.
    fn runInFlightWatchdog(self: *Engine) void {
        const poll: u64 = 15000;
        const stuck_threshold_ms: i64 = 30_000;
        while (!self.node.isShuttingDown()) {
            if (self.node.shutdown.waitForStart(.shutdown, poll)) return;
            self.mqueue.warnStuck(stuck_threshold_ms);
        }
    }

    /// Restore the manifest of the snapshot on disk, read from the
    /// store object its `data` names, and bring the in-memory trees
    /// online, opening every SST it lists from the store. No-op when
    /// there is no snapshot on disk.
    ///
    /// The apply loop tolerates a brief window where this hasn't
    /// completed: `applyEntry` errors retry until the manifest is in
    /// place.
    pub fn recoverFromSnapshot(self: *Engine) !void {
        // Always publish a result — even on the no-snapshot fast path or
        // mid-recovery failure — so the apply gate doesn't wedge forever.
        var oldest_idx: u64 = 0;
        defer self.storage_impl.markRecovered(oldest_idx);

        const raft_snap = self.node.log.snapshot();
        if (raft_snap.index == 0 or raft_snap.data.len == 0) return;

        const snap = try (try zdb_bufs.SnapshotObjectReader.parseRoot(
            raft_snap.data,
        )).toStructValue(self.allocator);
        log.info("recovery: restoring manifest from snapshot index={d} " ++
            "object={x:0>16} bytes={d} raw={d}", .{
            raft_snap.index, snap.id, snap.size, snap.raw_size,
        });

        const raw = try _snapshot.read(self.allocator, self.forest.store, snap);
        defer self.allocator.free(raw);

        try self.forest.ground.manifest.restoreFrom(raw);
        oldest_idx = raft_snap.oldest_memtable_index;
        self.readable_index = raft_snap.readable_index;
        _ = self.forest.setSnapshotTs(raft_snap.timestamp);

        try self.forest.openTablesFromManifest();
        log.info("recovery: snapshot manifest installed", .{});
    }

    /// Periodic background loop. Polls per `snapshot_cfg.poll_interval_seconds`
    /// and invokes `maybeProposeSnapshot`, which is a no-op until the WAL
    /// crosses the size or age threshold. Runs concurrently with `applyLoop` —
    /// DiskWAL/Forest are designed for concurrent reads.
    ///
    /// The loop also does file GC, on the leader only, like the proposal:
    /// `waitForQuorum` below holds a node here until it is leader, and
    /// every tick is skipped while it is not. Whenever the installed
    /// snapshot index has advanced since the last tick the leader unlinks
    /// the SSTs queued for deletion at or below it (`Forest.deleteFiles`)
    /// and the manifest object of the snapshot it saw installed before,
    /// and every `orphan_scan_interval_seconds` it rescans the store
    /// for files the manifest does not know (`removeOrphans`), which go
    /// once a scan `orphan_min_age_seconds` back found them too; the
    /// first tick as leader runs a scan.
    ///
    /// Leader-only because the store is shared: one node must own
    /// deletion. A follower's `to_delete` records accumulate until it
    /// becomes leader.
    pub fn runSnapshotLoop(self: *Engine) void {
        // Same barrier as runCompactionLoop — snapshot proposal would
        // race the WAL-tail replay otherwise.
        if (!self.behindQuorum("runSnapshotLoop")) return;

        // The barrier above means replay has reached the commit index, so
        // the manifest now knows every file this node needs.
        // Null: not yet, so the first pass as leader scans.
        var last_scan_ms: ?i64 = null;

        // When this node last proposed a snapshot; null lets its first
        // tick as leader take one.
        var last_snap_ms: ?i64 = null;

        // Sweep only when the snapshot every member heard from has
        // installed moved since the last look
        // (`Node.heldSnapshotIndex`): a retire becomes deletable only
        // by that index passing it, so nothing changes in between.
        // The store is one for all of them, and a member restarts
        // from the snapshot it installed, not from the leader's. One
        // that was away for longer finds files gone, and takes the
        // leader's snapshot (`StorageImpl.snapshot_lost`).
        var swept_upto: u64 = 0;

        // The manifest object of the last snapshot seen installed on
        // every member heard from, 0 for none. Once they all have the
        // next one no restart of theirs reads it, as with the files
        // `deleteFiles` takes; one this loop never saw, from before
        // it led, is the orphan scan's.
        var swept_object: u64 = 0;

        // What the orphan scan found that the manifest does not know,
        // and since when. It is kept while another node leads: what
        // that one wrote is new here, or known once its entries apply.
        var unknowns: zdb.forest.Unknowns = .{};
        defer unknowns.deinit(self.allocator);

        while (!self.node.isShuttingDown()) {
            const cfg = self.snapshot_cfg.cur();
            const poll_ms = cfg.poll_interval_seconds * 1000;
            if (self.node.shutdown.waitForStart(.shutdown, poll_ms)) return;
            if (!self.node.isLeader()) continue;

            const snap = self.node.log.snapshot();
            const snap_index = snap.index;
            const snap_object = snapshotObjectId(snap) catch |err| {
                // Unknown, the installed manifest could be taken for an
                // orphan: no sweep and no snapshot until it parses.
                utils.logEvery(.err, 60, "snapshot index={d}: {s}", .{
                    snap_index, @errorName(err),
                });
                continue;
            };
            const held_index = self.node.heldSnapshotIndex();
            if (held_index > swept_upto) {
                self.forest.deleteFiles(held_index) catch |err| {
                    log.warn("deleteFiles: {s}", .{@errorName(err)});
                };
                swept_upto = held_index;
            }
            // A member still on an older snapshot reads that one's
            // manifest object, and files only that manifest lists,
            // which this node may no longer know of: nothing unknown
            // is removed until it has caught up.
            const all_installed = held_index >= snap_index;
            if (all_installed and swept_object != snap_object) {
                if (swept_object != 0)
                    self.deleteSnapshotObject(swept_object);
                swept_object = snap_object;
            }

            const now_ms = utils.coarseMs();
            const scan_due = if (last_scan_ms) |last|
                now_ms - last >= cfg.orphan_scan_interval_seconds * 1000
            else
                true;
            if (all_installed and scan_due) {
                last_scan_ms = now_ms;
                const min_age_ms = cfg.orphan_min_age_seconds * 1000;
                self.removeOrphans(
                    &unknowns,
                    now_ms,
                    now_ms - @as(i64, @intCast(min_age_ms)),
                    snap_object,
                ) catch |err| {
                    log.warn("removeOrphans: {s}", .{@errorName(err)});
                };
            }

            const since_snap_ms: ?i64 =
                if (last_snap_ms) |last| now_ms - last else null;
            if (self.maybeProposeSnapshot(since_snap_ms)) |proposed| {
                if (proposed) last_snap_ms = now_ms;
            } else |err| {
                log.warn("maybeProposeSnapshot: {s}", .{@errorName(err)});
            }
        }
    }

    /// One pass of the orphan scan: note at `now_ms` what the store
    /// holds that the manifest does not know, and delete what was
    /// first noted at or before `seen_by_ms` and is unknown still.
    ///
    /// Between the two an empty entry is proposed and applied.
    /// Everything committed before it is applied by then, so no file
    /// an entry names is unknown when the deletes run. It does not
    /// commit on a node that was replaced before it proposed, which
    /// then deletes nothing; a node that replaces this one later
    /// writes its files after the names were noted.
    fn removeOrphans(
        self: *Engine,
        unknowns: *zdb.forest.Unknowns,
        now_ms: i64,
        seen_by_ms: i64,
        snap_object: u64,
    ) !void {
        try self.forest.findUnknowns(unknowns, now_ms, snap_object);
        if (!unknowns.anySeenBy(seen_by_ms)) return;

        try self.node.proposeAndWaitForApply(&.{}, .manifest);
        // A snapshot installed meanwhile may be one noted above.
        const installed = try snapshotObjectId(self.node.log.snapshot());
        unknowns.forget(.{ .kind = .snapshot, .id = installed });
        try self.forest.removeOrphans(unknowns, seen_by_ms);
    }

    /// The id of the manifest object `snap` names, 0 when there is no
    /// snapshot yet.
    fn snapshotObjectId(snap: *const raft.Snapshot) !u64 {
        if (snap.data.len == 0) return 0;
        return (try zdb_bufs.SnapshotObjectReader.parseRoot(snap.data)).id();
    }

    /// Unlink a snapshot's manifest object. One that fails stays for
    /// the orphan scan.
    fn deleteSnapshotObject(self: *Engine, id: u64) void {
        const name = _snapshot.objectName(self.allocator, id) catch return;
        defer self.allocator.free(name);
        self.forest.store.delete(name) catch |err| switch (err) {
            error.FileNotFound => {},
            else => log.warn("delete snapshot object {s}: {s}", .{
                name, @errorName(err),
            }),
        };
    }

    /// Leader-only. Pick a target snapshot index from WAL size/age (capped by
    /// the oldest in-memory memtable so replay can reconstruct memtable state),
    /// build the manifest as of it by replaying manifest entries onto a
    /// draft seeded from the previous snapshot's, put it in the store,
    /// then propose a SnapshotStruct naming it through Raft. Every node
    /// (including the leader) installs via `Node.applySnapshotEntry`
    /// when the proposal is committed and applied.
    ///
    /// === Replay-safety invariant ===
    ///
    /// After `setSnapshot(I) + compactUntil(I)`, log entries < I are gone.
    /// For recovery to reconstruct correct state, every committed mutation
    /// must have AT LEAST ONE surviving representation:
    ///    (a) a log entry at index >= I (preserved by `compactUntil`), OR
    ///    (b) an SST referenced either by the snapshot's manifest, or by a
    ///        `flush` proposal whose log index >= I (so replay installs it).
    ///
    /// The cap below — `min(oldest_in_memory - 1, apply_index)` — is the
    /// precise bound that makes (a) || (b) hold for every mutation:
    ///
    ///   - Mutations in still-in-memory memtables (no SST yet):
    ///       Mutations into memtable `Mt` are at log indices > Mt.created_at,
    ///       except a branch's copies (Memtables.fork), rebuilt by
    ///       replaying both the branch and the entries that wrote their
    ///       sources, which may predate `Mt`. `Mt.replay_from` covers
    ///       both: it is `Mt.created_at`, lowered by a fork to the oldest
    ///       memtable the fork read. `oldest_in_memory` is the lowest
    ///       `replay_from` in memory, and capping `I <= oldest_in_memory
    ///       - 1` keeps every index replay needs above I → (a) holds.
    ///
    ///   - Mutations in already-flushed memtables (SST on disk):
    ///       The flush proposal at log index F either survives compaction
    ///       (F >= I) — replay reaches F and installs the SST → (b) — or
    ///       was already folded into the snapshot's manifest by the
    ///       build-replay pass (F < I) → (b) via the manifest itself.
    ///
    /// === Worked example ===
    ///
    ///   100  newMemtable(M_0)        placeholder discarded; current=M_0
    ///   120  newMemtable(M_1)        M_0->immutable; current=M_1
    ///   125  flush(M_0)->SST_a       pops M_0
    ///   131,132   mutations into M_1 (in-memory only, no SST yet)
    ///   140  newMemtable(M_2)        M_1->immutable; current=M_2
    ///   160  flush(M_1)->SST_b       pops M_1; SST_b captures 121..139
    ///
    /// At leader head ~170: oldest = M_2.created_at = 140 → cap = 139.
    /// We propose snap.index = I = 135 (between the two flushes, valid).
    ///
    /// On follower recovery from this snapshot:
    ///   - Its manifest lists SST_a (flush at 125 <= I), not SST_b (160 > I).
    ///   - `compactUntil(135)` drops entries 121..134, including 131, 132.
    ///   - Log preserves entries 136..head (including flush at 160).
    ///   - Replay from 136..139 puts mutations into the id=0 placeholder.
    ///     (At this point, queries would not see them yet.)
    ///   - At 140, `swapCurrentOut` discards the placeholder. The id=0
    ///     branch frees its in-memory contents — fine, because:
    ///   - At 160, `applyFlush` installs SST_b. SST_b on the leader was
    ///     built from M_1's full history (121..139), so it captures the
    ///     "lost" mutations 131, 132 AND 136..139. Queries against those
    ///     keys hit SST_b. No data loss.
    ///
    /// Between replay of 140 (placeholder dropped) and 160 (SST_b
    /// installed), keys mutated at 136..139 are unreachable on the
    /// follower while later ones are there: a state the leader never
    /// had. The snapshot carries the end of the proposer's log
    /// (`readable_index`, at or above 160), and a node that starts
    /// from it takes no reader below that (`waitForBootCatchUp`).
    ///
    /// `since_last_ms`: since this node last proposed one, null if it
    /// never has.
    fn maybeProposeSnapshot(self: *Engine, since_last_ms: ?i64) !bool {
        const oldest = self.forest.memtables.oldestInMemoryLogIndex();
        if (oldest == 0) return false; // no real memtable yet — nothing pinned

        // See the replay-safety invariant above. Two caps, both required:
        //   1. `oldest - 1`: every in-memory memtable's mutation history
        //      stays in the log for replay reconstruction.
        //   2. `apply_index`: never snapshot past entries we haven't applied
        //      to the manifest yet — the draft replay would skip them, and
        //      after restart `apply_index = snap.index` would silently drop
        //      their effects from the state machine.
        const memtable_cap = oldest - 1;
        const apply_cap = self.node.apply_index.load(.acquire);
        // Read after `oldest`: the flush of every memtable older than
        // that one has applied here, so its entry is in this log.
        const readable_index = self.node.log.lastIndex();

        const wal = self.node.log;
        const cfg = self.snapshot_cfg.cur();
        const found = wal.findIndexOlderThan(
            cfg.min_bytes,
            cfg.min_age_seconds,
        ) orelse return false;
        // A member whose log ends below the target is not waited for:
        // the leader sends it the snapshot (`Node.sendInstallSnapshot`).
        const target = @min(@min(found, memtable_cap), apply_cap);

        // Copied: the build below yields, and the snapshot `wal.snapshot()`
        // points at goes with the next one's install.
        const raft_snap = wal.snapshot();
        const prev_index = raft_snap.index;
        const prev_snap: ?zdb_bufs.SnapshotObjectStruct =
            if (raft_snap.data.len > 0)
                try (try zdb_bufs.SnapshotObjectReader.parseRoot(
                    raft_snap.data,
                )).toStructValue(self.allocator)
            else
                null;
        if (target <= prev_index) return false;

        // The target trails the head, so under steady writes it moves on
        // every tick, and each snapshot rewrites the whole manifest: 24 MB
        // with 50,000 databases. One is due only once min_age_seconds have
        // passed since the last, or the log it folds in reaches min_bytes.
        const age_due = if (since_last_ms) |since|
            since >= cfg.min_age_seconds * 1000
        else
            true;
        if (!age_due and
            wal.bytesBetween(prev_index, target) < cfg.min_bytes)
            return false;

        // Asked of the log by index: the range read below returns
        // manifest entries only, and the target is rarely one.
        const target_slot = (try wal.slotAt(target)) orelse {
            log.warn("maybeProposeSnapshot: no slot for index={d}", .{target});
            return false;
        };
        const target_term = target_slot.term;
        // `Snapshot.timestamp`: `Forest.snapshot_ts` once this applies.
        const target_ts = self.forest.minReadTs(
            target_slot.timestamp,
            cfg.max_txn_age_seconds,
            self.node.peersMinReadTs(),
        );

        // Seed draft from previous snapshot's manifest, then replay every
        // manifest-bearing log entry in (prev_index, target]. The
        // draft is on an arena, freed whole: what the replay's drops and
        // deletes let go of stays until then, one snapshot interval of
        // it at most.
        var arloc = std.heap.ArenaAllocator.init(self.allocator);
        defer arloc.deinit();
        var draft = _manifest.Manifest.init(arloc.allocator());
        defer draft.deinitOnArena();

        if (prev_snap) |prev| {
            const prev_raw = try _snapshot.read(
                self.allocator,
                self.forest.store,
                prev,
            );
            defer self.allocator.free(prev_raw);
            try draft.restoreFrom(prev_raw);
        }

        // Only the manifest entries are read: the slot table knows each
        // entry's type, so the data entries between them, the bulk of
        // the log, are never touched.
        var result = try wal.entriesRange(.{
            .lo = prev_index + 1,
            .hi = target + 1,
            .ty = .manifest,
            .max_bytes = std.math.maxInt(u64),
        });
        defer result.deinit();
        if (!result.eof) {
            log.warn("maybeProposeSnapshot: entries truncated by max_bytes — aborting", .{});
            return false;
        }

        var scratch: std.ArrayList(u8) = .empty;
        defer scratch.deinit(self.allocator);
        for (result.entries) |stored| {
            // The scan is every entry since the snapshot, on a worker
            // sessions share.
            try fiber.ctx().meter();
            const reader = raft.buffers.LogEntryReader.parseRoot(stored.bytes) catch |err| {
                log.err("maybeProposeSnapshot: parseRoot at index={d}: {s}", .{
                    stored.index, @errorName(err),
                });
                continue;
            };
            // An entry's data may be stored compressed.
            const payload = try utils.compression.maybeUnpack(
                self.allocator,
                reader.codec(),
                reader.data(),
                &scratch,
            );
            if (payload.len == 0) continue;

            const parsed = zdb_bufs.parseMessageWithTail(payload) catch |err| {
                log.err("maybeProposeSnapshot: parseMessageWithTail at " ++
                    "index={d}: {s}", .{ stored.index, @errorName(err) });
                continue;
            };
            switch (parsed) {
                .ManifestChange => |mc| {
                    const mcs = try mc.toStruct(self.allocator);
                    defer {
                        mcs.deinit(self.allocator);
                        self.allocator.destroy(mcs);
                    }
                    // apply, not commit: the draft must also pick up the
                    // change's name and counter effects. The WAL below the
                    // snapshot is gone after a restart, so a name missing
                    // from the snapshot is lost and its database or table
                    // becomes unreachable even though its rows are there.
                    try draft.apply(stored.index, mcs.*);
                },
                else => continue,
            }
        }

        const raw = try draft.serialize(self.allocator);
        defer self.allocator.free(raw);

        // The manifest goes to the store before the snapshot that names
        // it is proposed, as an SST does before the change that lists
        // it, and the log carries the name.
        var object = try _snapshot.pack(self.allocator, raw);
        defer object.deinit(self.allocator);
        const snap: zdb_bufs.SnapshotObjectStruct = .{
            .id = _snapshot.newId(if (prev_snap) |prev| prev.id else 0),
            .size = object.bytes.items.len,
            .raw_size = raw.len,
            .hash = object.hash,
        };

        const name = try _snapshot.objectName(self.allocator, snap.id);
        defer self.allocator.free(name);
        // Kept when the proposal fails: one that reports a failure can
        // still commit. One no snapshot names is the orphan scan's.
        try self.forest.store.put(name, object.bytes.items);
        try self.forest.store.sync();

        const data = try zdb_bufs.marshalRoot(self.allocator, snap);
        defer self.allocator.free(data);

        // Pick the latest conf state. It doesn't need to be as of the snapshot index.
        var conf_state = try self.node.confState();
        defer conf_state.deinit(self.allocator);

        try self.node.proposeSnapshot(.{
            .index = target,
            .term = target_term,
            .data = data,
            .conf_state = conf_state,
            // Tells recovering nodes to skip mutation replay below this
            // index — those mutations are captured in SSTs the replay
            // will install. See `applyEntryInner` and the worked example
            // above. (= `oldest` from above; recompute in case it changed
            // between the cap calc and now is unnecessary — `oldest` is
            // already pinned by the cap.)
            .oldest_memtable_index = oldest,
            .timestamp = target_ts,
            .readable_index = readable_index,
        });
        log.info("snapshot proposed: index={d} term={d} object={s} " ++
            "bytes={d} raw={d}", .{
            target, target_term, name, snap.size, snap.raw_size,
        });
        return true;
    }

    /// Single-purpose loop: when leader, propose a `newMemtable` whenever
    /// either (a) the placeholder is still current (id == 0) or (b) the
    /// active memtable has hit `table_bytes`. Bootstrap and steady-state
    /// freeze fall out of the same condition, so there's no separate
    /// startup phase.
    fn runMemtableLoop(self: *Engine) void {
        const interval: u64 = 100;
        while (!self.node.isShuttingDown()) {
            const needs = self.node.isLeader() and
                (self.forest.memtables.currentId() == 0 or self.forest.shouldFreeze());
            if (!needs) {
                if (self.node.shutdown.waitForStart(.shutdown, interval))
                    return;
                continue;
            }
            self.proposeNewMemtable() catch |err| {
                log.err("proposeNewMemtable failed: {s}", .{@errorName(err)});
                if (self.node.shutdown.waitForStart(.shutdown, interval))
                    return;
            };
        }
    }

    /// What the flush loop and the compaction loops wait after a failed
    /// job, from the first, doubling per failure in a row, up to the
    /// second. A job that failed on a full disk, a table that cannot
    /// be read or a store that returns errors fails again at once, and
    /// every attempt rebuilds the whole job. Short, since frozen
    /// memtables and a deep L0 brake writes.
    const retry_min_ms: u64 = 250;
    const retry_max_ms: u64 = 3000;

    /// The wait after one more failure; `retry_ms` is the wait the
    /// last one got, 0 after a success.
    fn nextRetryMs(retry_ms: u64) u64 {
        return @min(@max(retry_ms * 2, retry_min_ms), retry_max_ms);
    }

    /// Leader-only. A flush covers every frozen memtable waiting at that
    /// moment (`Forest.buildFlush`), so holding off lets them accumulate:
    /// each tree gets one larger L0 table in place of several small ones.
    /// Flush when `flush_min_memtables` are waiting, or when
    /// `flush_max_age_seconds` have passed since the last flush and at
    /// least one is. The first flush after start never waits.
    fn runFlushLoop(self: *Engine) void {
        // Flushes and their uploads run as foreground: a stalled flush
        // stalls writes.
        fiber.ctx().class = .fg;
        const interval: u64 = 200;
        var retry_ms: u64 = 0;
        var last_flush_ms: ?i64 = null;
        while (!self.node.isShuttingDown()) {
            if (!self.node.isLeader() or !self.flushDue(last_flush_ms)) {
                if (self.node.shutdown.waitForStart(.shutdown, interval))
                    return;
                continue;
            }
            if (self.runFlush()) |_| {
                retry_ms = 0;
            } else |err| {
                // A flush the stop interrupted is redone from the log
                // after the restart; only a live node has failed.
                if (self.node.isShuttingDown()) {
                    log.info("flush dropped at shutdown", .{});
                    return;
                }
                retry_ms = nextRetryMs(retry_ms);
                utils.logEvery(.err, 30, "runFlush failed: {s}; " ++
                    "retrying in {d} ms", .{ @errorName(err), retry_ms });
                if (self.node.shutdown.waitForStart(.shutdown, retry_ms))
                    return;
            }
            last_flush_ms = utils.coarseMs();
        }
    }

    /// Frozen memtables above which writes stall: as many as hold a
    /// quarter of the memory budget, never fewer than one over the
    /// brake's start count. No budget, no stall. `opts` is the
    /// caller's copy of the live options.
    fn memtableStallCount(opts: zdb.config.Config) u32 {
        const gov = _governor.g() orelse return std.math.maxInt(u32);
        const from_budget = gov.total / 4 / opts.table_bytes;
        const floor = opts.memtable_backpressure_start_count + 1;
        return @intCast(@max(from_budget, floor));
    }

    fn flushDue(self: *Engine, last_flush_ms: ?i64) bool {
        const opts = self.forest.live.cur();
        const waiting = self.forest.memtables.immutableCount();
        if (waiting == 0) return false;
        if (waiting >= opts.flush_min_memtables) return true;

        const last = last_flush_ms orelse return true;
        const max_age_ms: i64 = @as(i64, opts.flush_max_age_seconds) * 1000;
        return utils.coarseMs() - last >= max_age_ms;
    }

    // TODO: This work can be done by a follower instead of the leader. Leader
    // should figure out the candidates and hand them over to anyone who's caught up.
    // Given that we're only doing one compaction per tree, no one else is working on
    // that tree, so the follower's results would be valid. The leader would check
    // results before proposing, so we should be fine.
    // For now, leader is the one doing the compaction.
    //
    // Multiple instances of this loop run in parallel — one per
    // `num_compactors`. `Tree.reserveJob` hands each job out once and
    // marks its levels busy, so two fibers never run the same job or
    // overlapping levels of one tree.
    /// Recomputes the stats of the trees an install left stale
    /// (`Forest.refreshStaleStats`), a batch at a time, so neither the
    /// apply path nor a plan pays for the O(tables) pass. Idles when
    /// there is nothing to do.
    fn runStatsLoop(self: *Engine) void {
        const idle_ms: u64 = 100;
        const batch: usize = 64;
        while (!self.node.isShuttingDown()) {
            if (self.forest.refreshStaleStats(batch)) |n| {
                if (n == batch) continue;
            } else |err| {
                utils.logEvery(.warn, 30, "stats refresh failed: {s}", .{
                    @errorName(err),
                });
            }
            if (self.node.shutdown.waitForStart(.shutdown, idle_ms)) return;
        }
    }

    fn runLevelsLoop(self: *Engine) void {
        const interval: u64 = 500;
        var retry_ms: u64 = 0;
        while (!self.node.isShuttingDown()) {
            if (!self.node.isLeader()) {
                if (self.node.shutdown.waitForStart(.shutdown, interval))
                    return;
                continue;
            }
            const job = self.takeJob() orelse {
                if (self.node.shutdown.waitForStart(.shutdown, interval))
                    return;
                continue;
            };
            const kind = @tagName(job.cand.job);
            if (self.runJob(job)) |_| {
                retry_ms = 0;
            } else |err| {
                // A job that outlives the proposal queue is redone
                // after the restart; only a live node has failed.
                if (self.node.isShuttingDown()) {
                    log.info("{s} dropped at shutdown", .{kind});
                    return;
                }
                retry_ms = nextRetryMs(retry_ms);
                utils.logEvery(.err, 30, "{s} of tree {d} failed: {s}; " ++
                    "next job in {d} ms", .{
                    kind, job.key.tree_id, @errorName(err), retry_ms,
                });
                if (self.node.shutdown.waitForStart(.shutdown, retry_ms))
                    return;
            }
        }
    }

    /// One job to its end, where the tree and the job's levels are
    /// released: a wait after a failure holds neither.
    fn runJob(self: *Engine, job: TakenJob) !void {
        defer job.tree.release();
        defer job.tree.releaseJob(job.cand);
        // The job is the tree's database's work, charged to its
        // tenant, by the fibers the build spawns too. The class is
        // the job's: foreground from L0, as the partitions run.
        const ctx = fiber.ctx();
        ctx.tenant = fiber.meter.tenants.get(
            job.key.namespace,
            utils.coarseMs(),
        ) catch &fiber.meter.shared;
        ctx.class = zdb.compaction.classFor(job.cand.level);

        defer {
            ctx.tenant = &fiber.meter.shared;
            ctx.class = .fg;
        }
        // The candidate's job is a split when the tree has outgrown
        // `Config.splitBytes`, its Lmax target plus the levels above
        // it. updateCompactCandidate sets this in the apply path
        // (after every compaction/flush), so the dispatch here
        // always reflects the latest applied state — no separate
        // polling for splits is needed.
        if (job.cand.job == .split) return self.runSplit(job.key);
        return self.runCompaction(job);
    }

    /// A job taken from a tree, held with a reference to the tree until
    /// `Tree.releaseJob` and `release`.
    const TakenJob = struct {
        key: TreeKey,
        tree: *zdb.tree.Tree,
        cand: zdb.compaction.CompactCandidate,
    };

    /// The best tree's job, reserved. Null when no tree wants anything,
    /// or the best one was retired or satisfied between the ranking and
    /// the reservation.
    fn takeJob(self: *Engine) ?TakenJob {
        const key = self.forest.bestTreeToCompact() orelse return null;
        const tree = self.forest.getTree(key.namespace, key.tree_id) orelse
            return null;
        errdefer tree.release();

        const cand = tree.reserveJob() catch |err| {
            log.err("reserveJob tree={d}: {s}", .{
                key.tree_id, @errorName(err),
            });
            tree.release();
            return null;
        } orelse {
            tree.release();
            return null;
        };
        return .{ .key = key, .tree = tree, .cand = cand };
    }

    fn proposeNewMemtable(self: *Engine) !void {
        // memtable_id stays 0 in the proposal: the id is assigned at apply
        // as the entry's own log index, identically on every node.
        try self.submit(.fg, .{
            .change = .{ .cmd = .new_memtable, .memtable_id = 0 },
        });
    }

    fn runFlush(self: *Engine) !void {
        // Listed as building from here: writing the tables is the slow
        // part. The trees are not known until the build returns, so
        // the request names none.
        var req: _manifest_queue.Request = .{
            .class = .fg,
            .kind = .{ .flush = .{} },
        };
        self.mqueue.begin(&req);
        defer self.mqueue.end(&req);

        // The build routes every key by the trees as they are when it
        // starts, and a split applied before the entry would narrow a
        // tree the flush wrote whole: between the brackets the
        // executor leaves splits in the queue.
        try self.submit(.fg, .flush_begin);
        defer self.submit(.fg, .flush_end) catch {};

        const result = try self.forest.buildFlush() orelse return;

        var changes = result.changes;
        defer changes.deinit(self.allocator);

        try self.announceNewFiles(changes.items);

        req.kind.flush.changes = changes.items;
        req.kind.flush.memtable_id = result.newest_memtable_id;
        const proposed = self.mqueue.submit(&req);
        // Whatever became of the proposal, no entry names these.
        try self.forest.removeUnlisted(changes.items[req.kind.flush.kept..]);
        return proposed;
    }

    fn runCompaction(self: *Engine, job: TakenJob) !void {
        // Per-call ID so we can grep all phase-lines for one compaction
        // out of a noisy multi-loop log: every line below carries
        // `cid=<id>`. The `cid_` prefix is unique enough to tail+grep.
        // Assigned before `begin` so a watchdog warning carries it.
        const cid = self.next_compaction_id.fetchAdd(1, .monotonic);

        // Listed as building so `zdb` can show whether a "compactions
        // wanted" entry is starved or waiting on a build that has not
        // proposed yet; the tables go in once built.
        const tree = job.tree;
        var req: _manifest_queue.Request = .{
            .class = .bg,
            .tree = job.key,
            .kind = .{ .compaction = .{
                .move = job.cand.job == .move_down,
                .cid = cid,
                .src_level = job.cand.level,
            } },
        };
        self.mqueue.begin(&req);
        defer self.mqueue.end(&req);

        const src = job.cand.level;
        const t0 = utils.coarseMs();
        log.debug("compact cid={d} start tree={d} L{d}", .{
            cid, job.key.tree_id, src,
        });

        // What this build may discard below: the read floor, the
        // installed snapshot's timestamp. Every node raised it when that
        // snapshot entry applied, before this compaction's entry.
        const snapshot_ts = self.forest.snapshotTs();
        var changes = try tree.buildCompaction(job.cand, snapshot_ts);
        defer changes.deinit(self.allocator);

        if (changes.items.len == 0) {
            // The job went stale between the pick and the build (an
            // install unlisted one of its tables). `releaseJob` refreshes
            // the candidate, so the next pick sees what the tree needs.
            log.debug("compact cid={d} build_done changes=0 (no-op)", .{cid});
            return;
        }
        const t1 = utils.coarseMs();
        log.debug("compact cid={d} build_done changes={d} build_ms={d}", .{
            cid, changes.items.len, t1 - t0,
        });

        // The build, merge and write, of merges only: a move renames one
        // file and would pull its level pair's times toward zero.
        const dest: ?u8 = switch (job.cand.job) {
            .merge_l0 => 0,
            .merge_down => src + 1,
            .move_down, .split => null,
        };
        if (dest) |d| metrics.g().compaction_ms.observe(
            .{ .src = src, .dest = d },
            @intCast(@max(t1 - t0, 0)),
        ) catch {};

        try self.announceNewFiles(changes.items);
        const t2 = utils.coarseMs();
        log.debug("compact cid={d} distribute_done distribute_ms={d}", .{
            cid, t2 - t1,
        });

        req.kind.compaction.changes = changes.items;
        const proposed = self.mqueue.submit(&req);
        proposed catch |err| switch (err) {
            // The tree was dropped during the build, and no entry names
            // the tables written for it. Any other failure may have left
            // the entry in the log: its tables wait for the orphan scan.
            error.StaleChange => {
                try self.forest.removeUnlisted(changes.items);
                log.info("compact cid={d} tree={d} L{d}: tree dropped " ++
                    "during the build, nothing proposed", .{
                    cid, job.key.tree_id, src,
                });
                return;
            },
            else => return err,
        };
        const t3 = utils.coarseMs();
        // TODO: a tally on the Engine, reported every 10 s from the
        // compaction loop: jobs by level transition, bytes in and out,
        // build time summed and the slowest, jobs pending. Then a job
        // over a second keeps an INFO line of its own.
        log.debug(
            "compact cid={d} done tree={d} L{d} changes={d} build_ms={d} " ++
                "distribute_ms={d} propose_ms={d} total_ms={d}",
            .{
                cid,     job.key.tree_id, src,     changes.items.len,
                t1 - t0, t2 - t1,         t3 - t2, t3 - t0,
            },
        );
    }

    fn runSplit(self: *Engine, key: TreeKey) !void {
        // Built and proposed by the executor (`executeSplit`), after
        // any flush that was building when the split was asked for.
        var req: _manifest_queue.Request = .{
            .class = .bg,
            .tree = key,
            .kind = .{ .split = key },
        };
        return self.mqueue.submit(&req);
    }

    /// Announce new SST files, BEFORE their manifest change is proposed:
    /// the builder put each `.create` in the store already; tell every
    /// peer the ids and wait until a quorum has opened them (batch acks),
    /// so the entry usually lands on followers whose table cache already
    /// holds the tables — apply never stalls. The apply-time open remains
    /// the backstop. Pub: SST creators outside the engine (sql index
    /// backfill) call it too.
    pub fn announceNewFiles(
        self: *Engine,
        changes: []const _manifest.SSTableChange,
    ) !void {
        var files: std.ArrayList(raft.buffers.FileRefStruct) = .empty;
        defer files.deinit(self.allocator);
        var needed: std.ArrayList(zdb.tree.TableNeed) = .empty;
        defer needed.deinit(self.allocator);
        for (changes) |c| {
            if (c.op != .create) continue;
            try files.append(self.allocator, .{
                .id = c.sst_id,
                .size = c.size,
                .index_offset = c.index_offset,
                .offset = c.offset,
            });
            try needed.append(self.allocator, .{
                .id = c.sst_id,
                .level = c.level,
                .extent = .{
                    .offset = c.offset,
                    .size = c.size,
                    .index_offset = c.index_offset,
                },
            });
        }
        if (files.items.len == 0) return;
        // This node applies the entry too, and a flush over 40,000
        // tenants' trees opened its 40,000 tables on the apply fiber,
        // 0.6 s every data entry behind it waited. Here they open on
        // a fiber of their own while the followers open theirs, and
        // the proposal waits for the slower side, not for both in
        // turn. A table of a change that never applies is evicted with
        // its file (`Forest.removeUnlisted`, the orphan scan).
        var opens = try fiber.spawn(
            .{ .name = "prefetch" },
            Forest.prefetch,
            .{ self.forest, needed.items },
        );
        // Joined whatever the announce did: `needed` is this frame's.
        const announced = self.node.announceAndWaitForFileQuorum(files.items);
        try opens.join();
        try announced;
    }

    /// Write backpressure: sleep proportional to how many L0 tables the
    /// trees these writes land in currently have, the worst of them, or
    /// to how many frozen memtables wait for a flush, whichever is
    /// further past its start count. Bounds writes from out-running
    /// flush + compaction so L0 doesn't grow into a 10s-of-GiB
    /// monolithic compaction target. The L0 count is per tree, so a
    /// backlog behind one table's tail does not stall writes to
    /// anything else on the node. See `Options.backpressure_step_ms`
    /// for the curve. `kvs` are the batch's marshaled keys.
    pub fn applyWriteBackpressure(self: *Engine, kvs: []const zdb_bufs.KeyValueStruct) void {
        const stall_poll_ms: u64 = 50;
        const opts = self.forest.live.cur();
        // Every key: a batch is in key order, a table's rows before
        // its index entries, so a prefix never reaches the index trees.
        var l0: u32 = 0;
        var keys_buf: [64]String = undefined;
        var rest = kvs;
        while (rest.len > 0) {
            const n = @min(rest.len, keys_buf.len);
            for (rest[0..n], keys_buf[0..n]) |kv, *k| k.* = kv.key;
            const count = self.forest.maxL0TableCountForKeys(keys_buf[0..n]);
            l0 = @max(l0, count);
            rest = rest[n..];
        }

        // Past the stall count a write waits for a flush to land, not
        // for a sleep to pass. The sleep curve below only slows writes,
        // and a sustained writer pushed through it to hundreds of
        // frozen memtables; what they hold, a restart rebuilds before
        // it serves (Engine.start), so the pile is what a replay can
        // be killed on.
        const stall = memtableStallCount(opts);
        var frozen = self.forest.memtables.immutableCount();
        while (frozen > stall and !self.node.isShuttingDown()) {
            utils.logEvery(.warn, 10, "writes stalled: {d} frozen " ++
                "memtables, over {d}", .{ frozen, stall });
            metrics.g().write_backpressure_ms.observe(stall_poll_ms);
            fiber.sleepMs(stall_poll_ms);
            frozen = self.forest.memtables.immutableCount();
        }

        // Memtables waiting for a flush brake every write the same way;
        // one curve, so the larger excess over its start count decides.
        const excess = @max(
            l0 -| opts.l0_backpressure_start_count,
            frozen -| opts.memtable_backpressure_start_count,
        );
        if (excess == 0) return;

        const delay_ms = @min(
            @as(u64, excess) * opts.backpressure_step_ms,
            @as(u64, opts.backpressure_max_ms),
        );
        // The sleep itself is the cost; record it so a slow write path
        // can be told apart from a braked one.
        metrics.g().write_backpressure_ms.observe(delay_ms);
        fiber.sleepMs(delay_ms);
    }

    /// Ensure this node is a leader that has APPLIED every entry committed
    /// before now, erroring NotLeader instead of waiting for leadership.
    ///
    /// NOT a serializer — competing DDLs are serialized by sql.Server's
    /// ddl_mu (held across check → propose → apply). This barrier fixes the
    /// one bug that funnel can't see: a freshly-elected leader reading
    /// STALE applied state. A crashed node restarts with a lagging
    /// persisted commit_index, so recovery applies only a prefix; the tail
    /// re-commits only after election, racing the first DDL's name check
    /// and id allocation. waitForQuorum proposes an empty entry and waits
    /// for its apply — applies are ordered, so every surviving prior-term
    /// entry (necessarily already in this leader's log) applies first.
    /// After that no foreign entry can enter this term's log, so once per
    /// term suffices (cached; concurrent callers may double-barrier,
    /// harmless).
    pub fn catchUp(self: *Engine) !void {
        if (!self.node.isLeader()) return error.NotLeader;
        // Read the term BEFORE the barrier: if leadership changes mid-wait,
        // we cache the old term and the next DDL re-barriers — safe side.
        const term = self.node.standing.term;
        if (self.catchup_term.load(.acquire) == term) return;
        try self.node.waitForQuorum();
        self.catchup_term.store(term, .release);
    }

    /// Block until this node has applied every entry its WAL holds
    /// now, or shutdown starts. Every entry up to the tail was
    /// acknowledged before the restart; the new term's first entry
    /// commits it, or a leader with a longer log truncates it. Until
    /// apply passes it the state machine answers from before the
    /// crash — a committed table "does not exist", a committed row is
    /// absent — so the SQL listener waits here. The tail is read once:
    /// re-read, it would chase a write stream. The target is clamped to
    /// the log's end on every pass, so a truncated tail, which never
    /// applies here, stops being waited for.
    ///
    /// The snapshot this boot loaded sets a second bar
    /// (`Snapshot.readable_index`), which a log that starts at a
    /// leader's snapshot is wholly below: that one is waited for
    /// unclamped, since every entry under it is committed and arrives.
    pub fn waitForBootCatchUp(self: *Engine) void {
        const boot_tail = self.node.log.lastTimestamp();
        while (!self.node.isShuttingDown()) {
            const log_end = self.node.log.lastTimestamp();
            const target = @min(boot_tail, log_end);
            self.node.waitForApplied(target, 1000) catch {
                utils.logEvery(
                    .info,
                    5,
                    "startup: applied ts {d} behind boot tail {d}",
                    .{ self.node.appliedTs(), target },
                );
                continue;
            };
            break;
        }
        while (!self.node.isShuttingDown()) {
            const applied = self.node.apply_index.load(.acquire);
            if (applied >= self.readable_index) return;

            utils.logEvery(
                .info,
                5,
                "startup: applied index {d} behind the snapshot's {d}",
                .{ applied, self.readable_index },
            );
            _ = self.node.shutdown.waitForStart(.shutdown, 20);
        }
    }

    /// Register a front-end's commit-stream hook (see ApplyObserver). Call once
    /// at startup, before eng.start(), so no applied entry is missed.
    pub fn setApplyObserver(self: *Engine, obs: ApplyObserver) void {
        self.storage_impl.apply_observer = obs;
    }

    /// Manifest changes this node skipped at apply for a tree that was
    /// gone. Zero unless one reached the log outside `mqueue`.
    pub fn staleChanges(self: *const Engine) u64 {
        return self.storage_impl.stale_changes.load(.monotonic);
    }

    /// Propose an already-encoded payload through Raft and block for `wait`
    /// (commit = quorum; apply = also applied here). Not for a manifest
    /// change, which enters the log through the manifest queue only.
    pub fn proposeAndWait(self: *Engine, payload: String, proposal_type: raft.Node.ProposalType, wait_for: Wait) !void {
        switch (wait_for) {
            .apply => try self.node.proposeAndWaitForApply(payload, proposal_type),
            .commit => {
                var w: raft.ProposalWaiter = .{};
                try self.node.propose(payload, proposal_type, &w);
                switch (w.wait()) {
                    .committed => {},
                    .not_leader => return error.NotLeader,
                    else => return error.NotCommitted,
                }
            },
        }
    }

    /// Propose a change from a forest `build*` constructor and return
    /// once it is applied here. For a change built on no list of
    /// trees: a create or a branch, and an index backfill, whose one
    /// tree the caller's DDL lock keeps. A drop lists trees, so the
    /// executor builds it: `dropTables`, `dropNamespace`.
    pub fn proposeMC(self: *Engine, mc: _manifest.ManifestChange) !void {
        // Rows would land in the startup placeholder memtable, which the
        // first new memtable drops, so they wait for a real one as a
        // data proposal does: before queueing, since that bootstrap
        // proposal goes through the queue too. A real memtable never
        // goes back.
        if (mc.mutations != null) try self.node.waitReady();
        try self.submit(.fg, .{ .change = mc });
    }

    /// DROP TABLE and DROP INDEX: one change for every tree of
    /// `table_ids`, listed and proposed by the executor, so no split
    /// gives a table a tree the change does not name. `kvs` are the
    /// dropped tables' catalog tombstones, applied with the change.
    pub fn dropTables(
        self: *Engine,
        namespace: u64,
        table_ids: []const u32,
        kvs: []zdb_bufs.KeyValueStruct,
    ) !void {
        // As proposeMC: rows wait for a real memtable first.
        if (kvs.len > 0) try self.node.waitReady();
        try self.submit(.fg, .{ .drop_tables = .{
            .namespace = namespace,
            .table_ids = table_ids,
            .kvs = kvs,
        } });
    }

    /// DROP DATABASE: as `dropTables`, for every tree of `namespace`.
    pub fn dropNamespace(self: *Engine, namespace: u64) !void {
        try self.submit(.fg, .{ .drop_ns = namespace });
    }

    /// Encode key-value writes and propose them as one .data entry — one
    /// raft entry, one commit HLC, atomic across every key/table the keys
    /// touch. Each kv's key is a FULL marshaled zdb key (Key.marshal);
    /// its wire timestamp is ignored and rewritten to the commit HLC at
    /// apply, and its namespace must match `namespace` (the batch
    /// authority apply validates against). Callers pick `wait_for`:
    /// `.apply` when the writes must be locally readable on return
    /// (catalog rows), `.commit` when durable + ordered is enough.
    /// `term`, when given, is the term the writes were made in, from
    /// rows read under that leader's locks: a node that no longer
    /// leads it proposes nothing, `error.LeaderChanged`.
    pub fn proposeWrites(
        self: *Engine,
        namespace: u64,
        kvs: []zdb_bufs.KeyValueStruct,
        term: ?u64,
        wait_for: Wait,
    ) !void {
        // Every data proposal enters here: row commits, catalog rows,
        // index builds, the admin set and set_batch. The brake is applied
        // once, for all of them.
        self.applyWriteBackpressure(kvs);
        // After the two waits a data proposal has, the brake and the
        // boot's first memtable, which `Node.propose` then finds
        // there: an election may come and go while either sleeps.
        try self.node.waitReady();
        if (term) |made_in| {
            const node = self.node;
            if (!node.isLeader() or node.standing.term != made_in)
                return error.LeaderChanged;
        }

        const payload = try encodeMutations(self.allocator, namespace, kvs);
        defer self.allocator.free(payload);
        fiber.ctx().record("mutations encoded, {d} bytes", .{payload.len});
        try self.proposeAndWait(payload, .data, wait_for);
    }

    /// Encode key-value writes as one `Mutations` payload for a .data
    /// proposal. `kvs` is borrowed — marshalRoot copies the bytes out.
    pub fn encodeMutations(allocator: std.mem.Allocator, namespace: u64, kvs: []zdb_bufs.KeyValueStruct) ![]u8 {
        return zdb_bufs.marshalRoot(allocator, zdb_bufs.MutationsStruct{
            .namespace = namespace,
            .kvs = kvs,
        });
    }
};

/// Seed a fresh WAL with the deterministic genesis prefix: entry 1 creates
/// the database `name` at the first user namespace id (ns 16 on every
/// cluster). Every node writes the same bytes — fixed ids, term 0,
/// fixed timestamp — so raft's log matching holds across fresh nodes, and
/// the entry is committed by construction (HardState.commit_index covers
/// it): engine recovery applies it before any election or client traffic.
/// A restarted or joining node with a non-empty WAL skips this.
fn seedGenesis(
    allocator: std.mem.Allocator,
    wal: *raft.DiskWAL,
    name: String,
) !void {
    if (wal.lastIndex() != 0) return;

    // Same trees as forest.buildNsCreate — one per system table,
    // posting indexes as there — and the namespace record with the
    // database name.
    const sys = zdb.manifest.namespace_system_table_ids;
    var tc: [sys.len]zdb.manifest.TreeChange = undefined;
    for (sys, &tc) |table_id, *c|
        c.* = zdb.manifest.createTreeChange(
            zdb.kv.makeTreeId(table_id, 0),
            zdb.manifest.first_namespace,
            "",
            "",
            .posting_index,
        );
    var ns = [_]zdb.manifest.NamespaceRecord{.{
        .id = zdb.manifest.first_namespace,
        .name = name,
    }};
    const mc: _manifest.ManifestChange = .{
        .cmd = .create_ns,
        .tree_changes = &tc,
        .sstable_changes = &.{},
        .namespaces = &ns,
        .memtable_id = 0,
    };
    const payload = try zdb_bufs.marshalRoot(allocator, mc);
    defer allocator.free(payload);

    var buf = std.ArrayList(u8).empty;
    defer buf.deinit(allocator);
    var writer = try raft.buffers.LogEntryWriter.initWithBuf(allocator, &buf);
    defer writer.deinit();
    try writer.set(.{
        .index = 1,
        .term = 0,
        .timestamp = 1, // fixed; real HLC values are far larger
        .data = payload,
        .entry_type = .manifest,
    });
    _ = try writer.finishWithTail();
    const data = try buf.toOwnedSlice(allocator);
    var entry = try raft.buffers.LogEntryBuffer.initWithTail(
        allocator,
        data,
        .owned,
    );
    defer entry.deinit();

    try wal.addEntries(&.{entry});
    try wal.sync();
    try wal.setHardState(.{ .commit_index = 1 });
    log.info("seeded genesis: database '{s}' -> ns={d}", .{
        name, zdb.manifest.first_namespace,
    });
}

// --- background loop shims (spawned by start) -------------------------------
