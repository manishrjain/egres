// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const fiber = @import("zfiber");
const utils = @import("utils");
const String = utils.String;
const _config = @import("config.zig");
const _manifest = @import("manifest.zig");
const _level_handler = @import("level.zig");
const _table = @import("table.zig");
const vfs = @import("vfs");
const _metrics = @import("metrics.zig");
const _forest = @import("forest.zig");
const zroar = @import("zroar");
const _sketch = @import("sketch.zig");
const _buffers = @import("buffers.gen.zig");
const _compaction = @import("compaction.zig");
const flags = @import("flags");

const Table = _table.Table;

const TableIterator = _table.TableIterator;
const Item = _table.table.Item;
const Level = _level_handler.Level;
const Lock = _level_handler.Lock;
const TableEntry = _level_handler.TableEntry;
const _kv = @import("kv.zig");
const Key = _kv.Key;
const KeyRange = _kv.KeyRange;
const MergeIterator = _table.merge_iterator.MergeIterator;
const ConcatIterator = _table.merge_iterator.ConcatIterator;
const Iterator = _table.merge_iterator.Iterator;

const log = std.log.scoped(.zdb_tree);

// Compaction lives in compaction.zig; these keep `_tree.X` and this
// file's own references to the moved declarations resolving.
pub const CompactCandidate = _compaction.CompactCandidate;
pub const split_priority_score = _compaction.split_priority_score;
const MultiGet = @import("read.zig").MultiGet;
const Lookup = @import("read.zig").Lookup;

// ---------------------------------------------------------------------------
// TableCache
// ---------------------------------------------------------------------------

/// One table to load: its id, the level it is wanted at, and the extent
/// the manifest recorded for it, which is all `Table.open` needs.
pub const TableNeed = struct {
    id: u64,
    level: usize,
    extent: Table.Extent,
    table: ?*Table = null,
};

/// TableCache is a Forest-owned registry of the open files the trees
/// read, one counted `vfs.Object` per file id however many tables a
/// flush packed into it, and of the open *Table objects in each, by
/// offset. Tree.open() calls loadTables() instead of opening SST files
/// itself, so a table opened for one tree is reused when the same file
/// is needed by another tree (e.g. shared tables after a split).
pub const TableCache = struct {
    allocator: std.mem.Allocator,
    store: *vfs.Store,
    /// Every open file the cache holds: the cache's ref on its handle
    /// and its tables, so a file is one descriptor and `evict` is one
    /// removal.
    files: std.AutoHashMap(u64, *OpenFile),
    mu: fiber.RWMutex(.tracked),

    const OpenFile = struct {
        obj: *vfs.Object,
        /// By the table's offset in the file.
        tables: std.AutoArrayHashMapUnmanaged(u64, *Table) = .empty,
    };

    pub fn init(
        allocator: std.mem.Allocator,
        store: *vfs.Store,
    ) TableCache {
        return .{
            .allocator = allocator,
            .store = store,
            .files = std.AutoHashMap(u64, *OpenFile).init(allocator),
            .mu = .{},
        };
    }

    pub fn deinit(self: *TableCache) void {
        // Release the cache's ref on each table; the last ref frees it.
        // The tables' blocks stay in the block cache, which its owner
        // frees after the forest: no use dropping them one by one.
        var fit = self.files.iterator();
        while (fit.next()) |kv| {
            const of = kv.value_ptr.*;
            for (of.tables.values()) |tbl| {
                tbl.block_cache = null;
                tbl.decrRef();
            }
            self.dropFile(of);
        }
        self.files.deinit();
        self.mu.deinit();
    }

    /// The file's entry gone, with the cache's ref on its handle.
    fn dropFile(self: *TableCache, of: *OpenFile) void {
        of.obj.decrRef();
        of.tables.deinit(self.allocator);
        self.allocator.destroy(of);
    }

    /// The cached table at `offset` of file `id`, under the lock.
    fn get(self: *TableCache, id: u64, offset: u64) ?*Table {
        const of = self.files.get(id) orelse return null;
        return of.tables.get(offset);
    }

    /// `t` as the table at its offset of file `id`, under the lock: the
    /// file's entry is made from `t`'s handle when the cache has none.
    /// False when that table is already cached, and nothing changes.
    fn put(self: *TableCache, id: u64, t: *Table) !bool {
        const gop = try self.files.getOrPut(id);
        if (!gop.found_existing) {
            const of = self.allocator.create(OpenFile) catch |err| {
                _ = self.files.remove(id);
                return err;
            };
            t.obj.incrRef();
            of.* = .{ .obj = t.obj };
            gop.value_ptr.* = of;
        }
        const of = gop.value_ptr.*;
        const slot = of.tables.getOrPut(
            self.allocator,
            t.extent.offset,
        ) catch |err| {
            if (of.tables.count() == 0) {
                _ = self.files.remove(id);
                self.dropFile(of);
            }
            return err;
        };
        if (slot.found_existing) return false;
        slot.value_ptr.* = t;
        return true;
    }

    /// contains reports whether file `id` is currently open in the cache.
    pub fn contains(self: *TableCache, id: u64) bool {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        return self.files.contains(id);
    }

    /// own hands a *Table to the cache, which takes its own ref, and its
    /// file; the caller keeps its ref and drops it when done with `t`.
    /// Returns false when the table is already cached — the apply
    /// loop's `loadTables` can open the same file between a caller's
    /// `contains` check and this call — in which case the cached one
    /// stays, nothing is taken, and the struct's disposal is the
    /// caller's too (a cache entry is what would otherwise own it).
    pub fn own(self: *TableCache, id: u64, t: *Table) !bool {
        self.mu.lock(@src());
        defer self.mu.unlock();
        if (!try self.put(id, t)) return false;
        t.incrRef();
        return true;
    }

    /// Let go of a table nobody published: the open-time ref was the only
    /// one, so this frees it.
    fn dropUnowned(t: *Table) void {
        std.debug.assert(t.ref.load(.acquire) == 1);
        t.decrRef();
    }

    /// Drop the cache's entry and its own refs on file `id`: every
    /// table in it, and the file. A `Table`, and with the last of them
    /// the file descriptor, and its cached blocks go away when the last
    /// ref goes: a reader or compaction that pinned the table keeps it
    /// usable for the rest of its work and frees it when it releases.
    /// For a file the manifest has just unlisted: no level points at it
    /// any more, so nothing will ask the cache for it again.
    pub fn evict(self: *TableCache, id: u64) void {
        const of = blk: {
            self.mu.lock(@src());
            defer self.mu.unlock();
            const entry = self.files.fetchRemove(id) orelse return;
            break :blk entry.value;
        };
        // Outside the lock: the last ref purges the table's blocks, which
        // takes block cache shard locks.
        for (of.tables.values()) |t| t.decrRef();
        self.dropFile(of);
    }

    /// loadTables serves each TableNeed from cache (read lock) or opens it
    /// concurrently via fibers (write lock per miss). On return, each
    /// need's .table field points to an open *Table in the cache.
    /// The caller is responsible for installing these tables into levels
    /// (e.g. via Level.addEntry) — this keeps loadTables free of any
    /// level-layout assumptions.
    ///
    /// Each table comes with a ref for the caller, taken under the cache
    /// lock at the moment it was found or inserted: release them with
    /// `decrRefs` once the tables are installed (a level takes its
    /// own ref). Without it only the cache's ref would stand between the
    /// lookup and the install, and an `evict` of that id in between — the
    /// orphan scan can name a file whose entry is just being applied, not
    /// listed yet — would free the table under the caller. On error no
    /// ref is left with the caller.
    pub fn loadTables(self: *TableCache, needed: []TableNeed) !void {
        errdefer decrRefs(needed);
        // Phase 1: serve cache hits under read lock; collect pointers for
        // misses.
        var misses: std.ArrayList(*TableNeed) = .empty;
        defer misses.deinit(self.allocator);
        {
            self.mu.lockShared(@src());
            defer self.mu.unlockShared();
            for (needed) |*n| {
                if (self.get(n.id, n.extent.offset)) |t| {
                    t.incrRef(); // the caller's, under the lock
                    n.table = t;
                } else {
                    try misses.append(self.allocator, n);
                }
            }
        }
        if (misses.items.len == 0) return;
        // One miss, the usual case for a tenant's tree, needs no
        // watchdog: a start opening 100,000 files spawned one each.
        if (misses.items.len == 1) return self.openOne(misses.items[0]);

        // Phase 2: open the misses, `open_lanes` at a time. `opened`
        // counts them: the watchdog logs progress from it if the opens
        // hang, and exits the moment the last one lands rather than at
        // its next 500 ms poll. `loadTables` holds the apply fiber
        // until it has, and a flush or compaction apply used to cost a
        // full 500 ms because of it.
        const total = misses.items.len;
        var opens: Opens = .{
            .cache = self,
            .misses = misses.items,
            .opened = fiber.Watermark.init(self.allocator),
        };
        defer opens.opened.deinit();

        var g = try fiber.Group(void).initCapacity(self.allocator, 1);
        defer g.deinit();
        g.spawn(.{}, loadTablesWatchdog, .{ total, &opens.opened }) catch {};
        // An error leaves some opens never started, so the count the
        // watchdog waits for may not come: closing releases it. It is
        // joined before `opens` leaves the stack.
        defer {
            opens.opened.close();
            g.wait();
        }
        try fiber.forEachIndex(
            self.allocator,
            total,
            open_lanes,
            &opens,
            Opens.at,
        );
    }

    /// Tables one `loadTables` opens at once. A fiber per table mapped
    /// a stack per table: a tree with thousands of them spawned
    /// thousands of fibers.
    const open_lanes = 32;

    const Opens = struct {
        cache: *TableCache,
        misses: []const *TableNeed,
        /// How many opens have returned, failed ones included.
        opened: fiber.Watermark,

        fn at(self: *Opens, miss_idx: usize) anyerror!void {
            defer self.opened.add(1);
            try self.cache.openOne(self.misses[miss_idx]);
        }
    };

    /// Release the refs `loadTables` handed out, and forget the pointers.
    pub fn decrRefs(needed: []TableNeed) void {
        for (needed) |*n| {
            if (n.table) |t| t.decrRef();
            n.table = null;
        }
    }

    /// Runs beside the opens: log every 15 s while they
    /// are still short. Woken by `done` as each open lands, so it exits
    /// with the last one and never holds the group's `wait()` open.
    fn loadTablesWatchdog(total: usize, opened: *fiber.Watermark) void {
        const start = utils.coarseMs();
        var last_warn = start;
        while (opened.load() < total) {
            opened.waitFor(total, 500) catch |err| switch (err) {
                error.Timeout => {},
                else => return,
            };
            const now = utils.coarseMs();
            if (now - last_warn >= 15_000) {
                log.warn(
                    "loadTables watchdog: {d}/{d} opens completed after {d}ms",
                    .{ opened.load(), total, now - start },
                );
                last_warn = now;
            }
        }
    }

    fn openOne(self: *TableCache, need: *TableNeed) !void {
        // Phase A: check under write lock (brief — no I/O).
        self.mu.lock(@src());
        if (self.get(need.id, need.extent.offset)) |t| {
            t.incrRef(); // the caller's, under the lock
            self.mu.unlock();
            need.table = t;
            return;
        }
        self.mu.unlock();

        // Phase B: open the file, if the cache has it not yet, and the
        // table in it, WITHOUT holding the lock: both yield the fiber
        // (I/O), and holding the lock here would deadlock cooperative
        // fibers on the same OS thread (EDEADLK). The table takes its
        // own ref on the file.
        const file = try self.openObject(need.id);
        const t = try Table.openTable(self.allocator, file, need.extent);
        t.file_id = need.id;
        t.block_cache = self.store.blockCache();

        // Phase C: re-acquire write lock to insert; handle race with another
        // fiber. The open-time ref becomes the cache's on success; on the
        // two other paths nothing owns `t`, so it is dropped whole.
        self.mu.lock(@src());
        if (self.get(need.id, need.extent.offset)) |existing| {
            // Another fiber opened the same table while we were in phase B.
            existing.incrRef(); // the caller's, under the lock
            self.mu.unlock();
            need.table = existing;
            dropUnowned(t);
            return;
        }
        const placed = self.put(need.id, t) catch |err| {
            self.mu.unlock();
            dropUnowned(t);
            return err;
        };
        std.debug.assert(placed);
        t.incrRef(); // the caller's, under the lock
        self.mu.unlock();
        need.table = t;
    }

    /// File `id` open, with a ref for the caller: the cache's handle
    /// when it has one, else opened here. The cache lists a file only
    /// with a table of it (`put`), so two fibers opening the same
    /// file at once each read the index through their own handle, and
    /// the one whose table is published keeps its handle listed.
    fn openObject(self: *TableCache, id: u64) !*vfs.Object {
        self.mu.lockShared(@src());
        if (self.files.get(id)) |of| {
            of.obj.incrRef();
            self.mu.unlockShared();
            return of.obj;
        }
        self.mu.unlockShared();
        return Table.openObject(self.allocator, self.store, id);
    }
};

/// What a forest's trees share: held by the forest at a fixed address,
/// The trees whose `stats` are behind an install. An install posts its
/// tree under the hold it already has and computes nothing; a
/// background fiber takes the keys through `Forest.refreshStaleStats`,
/// so neither the apply path nor a reader pays for the O(tables) pass.
/// A set: a tree installed twice before its turn is refreshed once.
pub const StaleStats = struct {
    mu: fiber.Mutex(.untracked) = .{},
    keys: std.AutoArrayHashMapUnmanaged(_kv.TreeKey, void) = .empty,
    allocator: std.mem.Allocator,

    pub fn init(allocator: std.mem.Allocator) StaleStats {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *StaleStats) void {
        self.keys.deinit(self.allocator);
    }

    pub fn post(self: *StaleStats, key: _kv.TreeKey) !void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        try self.keys.put(self.allocator, key, {});
    }

    /// Any one posted key, removed; null when none is.
    pub fn take(self: *StaleStats) ?_kv.TreeKey {
        self.mu.lock(@src());
        defer self.mu.unlock();
        const kv = self.keys.pop() orelse return null;
        return kv.key;
    }

    pub fn len(self: *StaleStats) usize {
        self.mu.lock(@src());
        defer self.mu.unlock();
        return self.keys.count();
    }
};

/// which every tree of it points at, and outliving them. A test opens
/// trees on a Ground of its own, without a forest.
pub const Ground = struct {
    allocator: std.mem.Allocator,
    /// The forest's options, read with `cur()` once per job, so an
    /// admin update reaches the next one; the fields in `Config.fixed`
    /// never change. The caller keeps it alive past `deinit`.
    live: *flags.Live(_config.Config),
    manifest: _manifest.Manifest,
    cache: TableCache,
    /// The trees with a compaction job, posted by each tree for the
    /// forest's pick.
    compact_queue: _compaction.CompactQueue,
    /// The trees an install left with stale `stats`.
    stale_stats: StaleStats,
    /// The layer above's statistics over a rows table's rows
    /// (table/stats_builder.zig `Sink`), set once before the first
    /// flush or compaction and read by every emitter after; none by
    /// default.
    stats_sink: ?_table.stats_builder.Sink = null,

    pub fn init(
        allocator: std.mem.Allocator,
        live: *flags.Live(_config.Config),
        store: *vfs.Store,
    ) Ground {
        return .{
            .allocator = allocator,
            .live = live,
            .manifest = _manifest.Manifest.init(allocator),
            .cache = TableCache.init(allocator, store),
            .compact_queue = _compaction.CompactQueue.init(allocator),
            .stale_stats = StaleStats.init(allocator),
        };
    }

    /// Once every tree on it is released.
    pub fn deinit(self: *Ground) void {
        self.compact_queue.deinit();
        self.stale_stats.deinit();
        self.manifest.deinit();
        self.cache.deinit();
    }
};

// ---------------------------------------------------------------------------
// Tree
// ---------------------------------------------------------------------------
//
// The terminology used here is that data starts flowing in Level 0 (top most)
// and goes to lower levels (Level 1, Level 2, onwards).
// Sometimes, people would call Level 3 as an "upper level", but in my
// terminology, it would be a "lower" level.
// I think of this as a pyramid, where flowing happens at top (L0) and then
// settles to lower levels (L1..n). If it helps, we can think of L1..n as
// basement levels, where i is the ith floor below ground. DB Infrastructure
// works way under the API surface, so this is apt.

pub const Tree = struct {
    ground: *Ground,
    namespace: u64,
    tree_id: u64,
    levels: []Level,
    compact_candidate: ?CompactCandidate = null,
    /// What the installed tables add up to (`Stats`): zero until the
    /// first refresh, then what the tables were at the last one. An
    /// install posts the tree (`markStatsStale`) and a background
    /// fiber recomputes (`refreshStats`); read with `getStats`.
    stats: Stats = .{},
    /// Whether this tree posts to `ground.compact_queue` and withdraws
    /// from it: cleared by `leaveQueue` once a drop or split retires it.
    queued: bool = true,
    /// Levels with a job running on them (`reserveJob`): the candidate
    /// never names one, so two jobs of this tree run at once only on
    /// disjoint levels.
    busy_levels: _compaction.LevelSet = _compaction.LevelSet.initEmpty(),
    key_range: KeyRange,
    /// What this tree holds (`buffers.TreeKind`): read off the manifest
    /// record at open, fixed for the tree's life. Picks the SST filter
    /// its tables carry, whether they may move down without a rewrite,
    /// and whether they can hold roaring chains to roll up.
    kind: _manifest.TreeKind,
    /// Holders of this object. One is the `TableTrees` entry that lists it;
    /// `TableTrees.getTree` hands out another per reader, released with
    /// `release` when the reader is done. The last release closes and frees
    /// the tree. This is what lets a split or a drop retire a tree without
    /// waiting: a split never mutates a live tree — it opens fresh objects
    /// for both halves from the manifest and swaps them in — so a reader
    /// that still holds the old one sees its full range and full table
    /// set until it lets go. Flush and compaction do install into a live
    /// tree's levels, under the level locks, with readers pinning the
    /// tables they select there.
    refs: std.atomic.Value(u32) = .init(1),
    /// The one lock over this tree's mutable state: every level's table
    /// list, `compact_candidate` and `busy_levels`. Shared to read — a
    /// point get, a merge open, the split-key and compaction pickers,
    /// stats — and exclusive to install: flush, compaction, backfill,
    /// and the candidate refresh.
    /// Levels have no lock of their own: every `Level` method takes the
    /// token this lock mints (`hold`), so a level cannot be touched without
    /// it, and so do the tree methods that read levels on a caller's behalf
    /// (`computeCompactCandidate`, `totalSize`, `lowestLevelSize`). Never
    /// held across I/O: readers pin the tables they select while they hold
    /// it and read after releasing (`Level.acquireTables`,
    /// `Level.overlappingTables`), so an install only ever waits on a
    /// selection, never on a block read. Not reentrant — nothing that runs
    /// under an exclusive hold may call something that takes it
    /// (`updateCompactCandidate` takes its own, so installs call it after
    /// releasing theirs). Order: `TableTrees.mu`, then this.
    mu: Lock = .{},

    // Compaction, from compaction.zig.
    pub const updateCompactCandidate = _compaction.updateCompactCandidate;
    pub const leaveQueue = _compaction.leaveQueue;
    pub const updateCompactCandidate_ = _compaction.updateCompactCandidate_;
    pub const clearCandidate = _compaction.clearCandidate;
    pub const reserveJob = _compaction.reserveJob;
    pub const releaseJob = _compaction.releaseJob;
    pub const reserveAll = _compaction.reserveAll;
    pub const releaseAll = _compaction.releaseAll;
    pub const Emitter = _compaction.Emitter;
    pub const buildCompaction = _compaction.buildCompaction;
    pub const mergeAndWrite = _compaction.mergeAndWrite;

    /// Whether `key` is this tree's to hold: of its table, and inside
    /// its range (a single tree's range is unbounded).
    pub fn covers(self: *const Tree, key: Key) bool {
        return key.namespace == self.namespace and
            key.table_id == self.tableId() and
            self.key_range.contains(key);
    }

    /// The SQL table this tree is part of, from the tree id.
    pub fn tableId(self: *const Tree) u32 {
        return _kv.treeTableId(self.tree_id);
    }

    /// `key` as a key of this tree: a table bound carries no namespace
    /// or table_id, and gets the tree's before it is used as one.
    pub fn stamp(self: *const Tree, key: Key) Key {
        var out = key;
        out.namespace = self.namespace;
        out.table_id = self.tableId();
        return out;
    }

    pub fn acquire(self: *Tree) void {
        const prev = self.refs.fetchAdd(1, .acquire);
        std.debug.assert(prev > 0);
    }

    /// Drop a ref; the last one closes the tree and frees it (it must
    /// have been created with `ground.allocator`, as `open` does).
    pub fn release(self: *Tree) void {
        const prev = self.refs.fetchSub(1, .release);
        std.debug.assert(prev > 0);
        if (prev == 1) {
            _ = self.refs.load(.acquire);
            const allocator = self.ground.allocator;
            self.close();
            allocator.destroy(self);
        }
    }

    /// open builds a Tree from an existing manifest state, on the heap with
    /// one ref — `release` is its teardown, and a tree lives at one address
    /// for its whole life. Tables are loaded via cache, which opens SST
    /// files concurrently for misses and reuses already-open *Table objects
    /// for cache hits. Runs on the apply loop (or at startup), the only
    /// place the manifest map it reads is ever written.
    ///
    /// No lock here: nobody else can see this tree yet, and the caller may
    /// publish it (`TableTrees.addTree`) before the first lock is taken.
    pub fn open(ground: *Ground, namespace: u64, tree_id: u64) !*Tree {
        const allocator = ground.allocator;
        const manifest = &ground.manifest;
        const opts = ground.live.cur();
        const self = try allocator.create(Tree);
        errdefer allocator.destroy(self);

        const levels = try allocator.alloc(Level, opts.max_levels);
        errdefer allocator.free(levels);
        for (levels, 0..) |*l, i| {
            l.* = Level.init(allocator, @intCast(i), &self.mu);
        }
        errdefer for (levels) |*l| l.deinit();

        var kr: KeyRange = .{};
        var kind: _manifest.TreeKind = .none;
        errdefer {
            kr.left.free(allocator);
            kr.right.free(allocator);
        }

        // The manifest record is read under the manifest lock and copied
        // out — range and table ids — so the loads below, file I/O, run
        // with it released.
        var needed: std.ArrayList(TableNeed) = .empty;
        defer needed.deinit(allocator);
        {
            const held = manifest.mu.hold(.shared, @src());
            defer held.release();
            if (manifest.treeState(held, .{
                .namespace = namespace,
                .tree_id = tree_id,
            })) |tree| {
                kr.left = try tree.left.dupe(allocator);
                kr.right = try tree.right.dupe(allocator);
                kind = tree.kind;
                for (tree.levels.items, 0..) |lm, level_idx| {
                    if (level_idx >= opts.max_levels) continue;
                    var tit = lm.tables.iterator();
                    while (tit.next()) |listed| {
                        try needed.append(allocator, .{
                            .id = listed.key_ptr.*,
                            .level = level_idx,
                            .extent = listed.value_ptr.*,
                        });
                    }
                }
            }
        }
        try ground.cache.loadTables(needed.items);
        defer TableCache.decrRefs(needed.items);

        self.* = .{
            .ground = ground,
            .namespace = namespace,
            .tree_id = tree_id,
            .levels = levels,
            .key_range = kr,
            .kind = kind,
        };
        // Unpublished, so uncontended — but the levels take the token, and
        // the tree is at its final address, so the lock is simply taken.
        {
            const held = self.mu.hold(.exclusive, @src());
            defer held.release();
            for (needed.items) |n| {
                try levels[n.level].addEntry(
                    held,
                    n.id,
                    manifest.raftIndexOf(n.id),
                    n.table.?,
                );
            }
            try self.markStatsStale(held);
        }
        try self.updateCompactCandidate();
        return self;
    }

    /// close tears down all levels, freeing each table's memory without
    /// deleting SST files (which are managed by the manifest). The
    /// internal half of `release`, which is the teardown callers use.
    fn close(self: *Tree) void {
        for (self.levels) |*h| h.deinit();
        self.ground.allocator.free(self.levels);
        self.clearCandidate();
        self.key_range.left.free(self.ground.allocator);
        self.key_range.right.free(self.ground.allocator);
        self.mu.deinit();
    }

    /// get checks each level from L0 upward and returns the newest
    /// version at or below `lookup.read_ts`, tombstone included, or null
    /// if the key is absent. A one-key row MultiGet over this tree alone
    /// (no memtables). The returned item's key and value are duplicated
    /// with self.ground.allocator; the caller must free them.
    pub fn get(self: *Tree, lookup: Lookup) !?Item {
        const keys = [_]String{lookup.key.primary};
        var mg = try MultiGet.init(
            self.ground.allocator,
            lookup.key.tableKey(),
            &keys,
            .{
                .read_ts = lookup.read_ts,
                .include_deleted = true,
            },
        );
        defer mg.deinit();
        try mg.walkTree(self, mg.pending.items, 0);
        const found = mg.item(lookup.key.primary) orelse return null;
        return try found.dupe(self.ground.allocator);
    }

    /// Build a merge iterator over this tree's data overlapping `range`,
    /// plus the caller-supplied `extras` (typically memtable iterators).
    /// The walk loop lives in `Forest.Cursor`, which opens one of these
    /// per tree it visits.
    ///
    /// The caller holds a ref on this tree (`TableTrees.getTree`) and read
    /// `key_range` from this same object. That is enough for the range and
    /// the tables selected here to describe one instant: a split never
    /// mutates a live tree — it installs fresh objects for both halves
    /// and retires this one, which stays whole for whoever still holds it
    /// — so there is no gap in which the range says 1..100 while the
    /// levels hold only 1..50. Flush and compaction do install into the
    /// levels concurrently, under the level locks; the tables selected
    /// are pinned, so what was chosen stays readable.
    ///
    /// NOT positioned: `range` only picks the tables (and pins them —
    /// every iterator wired in holds its own table ref). The selection
    /// runs under one shared hold of `mu` here; the caller seeks with
    /// `merge.seekRange(range.left, range.right)` afterwards, so it can
    /// release the tree first and let the block reads a seek issues run
    /// holding nothing but table refs.
    ///
    /// Sources fed into the merge:
    ///   - `extras` — passed through verbatim (typically memtable iters)
    ///   - L0    — one `TableIterator` per overlapping table (overlapping
    ///             ranges, so each needs its own merge slot)
    ///   - L≥1  — one `ConcatIterator` per level (tables are disjoint so
    ///             they can be walked sequentially)
    ///
    /// The cursor takes ownership of every iterator wired in (extras
    /// included). On success: `cursor.deinit()` releases everything.
    /// On error (before merge is built): we deinit `extras` ourselves
    /// so refs don't leak. All wiring memory (slices, sub-arrays) lives
    /// in the cursor's arena.
    /// `allocator` is the caller's per-call arena. Every allocation made
    /// here — overlapping-table slices, iter slots, the merge's internal
    /// heap, plus the iters' own scratch (key_buf etc.) — comes from it.
    /// The caller keeps the arena alive for the merge's lifetime and frees
    /// it at end-of-scope; `merge.deinit()` only releases table refs.
    /// `min_ts`: a table whose newest version (`TableIndex.max_version`)
    /// is at or below it holds nothing the scan wants and is not opened
    /// (Forest.ScanOptions.min_ts); 0 opens every overlapping table.
    /// `dir` is the way the merge and every source walk the range.
    pub fn openMerge(
        self: *Tree,
        allocator: std.mem.Allocator,
        range: KeyRange,
        min_ts: u64,
        extras: []const Iterator,
        dir: _kv.Direction,
    ) !MergeIterator {
        // Build iters into a list. Until we hand them off to merge,
        // each iter we created here owns a Table/SkipList ref — on
        // failure we must deinit them all to release those refs.
        var iters: std.ArrayList(Iterator) = .empty;
        var transferred = false;
        errdefer {
            if (!transferred) for (iters.items) |*it| it.deinit();
        }

        // On failure, extras still own refs but aren't in iters for
        // errdefer to release. This call consumes them even on error.
        iters.appendSlice(allocator, extras) catch |err| {
            for (extras) |source| {
                var it = source;
                it.deinit();
            }
            return err;
        };

        // The range's bounds are this tree's keys, or open: a table
        // edge (`Key.tableLeft`/`tableRight`) is a key of its table, and
        // the levels and iterators below compare primaries on that
        // basis.
        std.debug.assert(range.left.isInf() or
            (range.left.namespace == self.namespace and
                range.left.table_id == self.tableId()));
        std.debug.assert(range.right.isInf() or
            (range.right.namespace == self.namespace and
                range.right.table_id == self.tableId()));

        const held = self.mu.hold(.shared, @src());
        defer held.release();
        for (self.levels, 0..) |*lv, level_idx| {
            const overlapping = try lv.overlappingTables(
                held,
                allocator,
                range,
            );
            // The iterators take their own table refs; the selection
            // pins are only needed to bridge the gap between the
            // level lock releasing and the iterators existing.
            defer Level.releaseTables(allocator, overlapping);
            if (overlapping.len == 0) continue;

            if (level_idx == 0) {
                for (overlapping) |e| {
                    if (e.table.index.max_version <= min_ts) continue;
                    try iters.append(allocator, .{
                        .table = TableIterator.init(
                            allocator,
                            e.table,
                            .{
                                .namespace = self.namespace,
                                .table_id = self.tableId(),
                            },
                            dir,
                        ),
                    });
                }
            } else {
                var subs: std.ArrayList(TableIterator) = .empty;
                for (overlapping) |e| {
                    if (e.table.index.max_version <= min_ts) continue;
                    const tbl = e.table;
                    const sub = TableIterator.init(
                        allocator,
                        tbl,
                        .{
                            .namespace = self.namespace,
                            .table_id = self.tableId(),
                        },
                        dir,
                    );
                    try subs.append(allocator, sub);
                }
                if (subs.items.len == 0) continue;
                const concat = ConcatIterator.init(subs.items, dir);
                try iters.append(allocator, .{ .concat = concat });
            }
        }

        // merge.deinit now owns iter cleanup.
        const merge = try MergeIterator.init(allocator, iters.items, dir);
        transferred = true;
        return merge;
    }

    /// What a planner reads of a tree without touching a table: the
    /// sums of its tables' `TableStats`, and for a `rows` tree the live
    /// row count, exact as of the newest flush: every table's egid
    /// bitmap OR'd, less every table's tombstoned egids. Exact because
    /// an egid is never reused, so a row deleted is in the second set
    /// and a row rewritten is in the first once. Derived afresh from
    /// the tables installed, never patched; rows still in a memtable
    /// are not in it.
    pub const Stats = struct {
        rows_live: u64 = 0,
        distinct_keys: u64 = 0,
        state_keys: u64 = 0,
        delta_keys: u64 = 0,
        deleted_keys: u64 = 0,
        value_bytes: u64 = 0,
        /// The tables' bytes as stored: the price of reading them all.
        tree_bytes: u64 = 0,
        /// The newest version in any table: how stale the rest is.
        as_of_ts: u64 = 0,
        /// Tables written before `TableStats` existed. Their keys are
        /// missing from the counters; `rows_live` still has their rows,
        /// since the egid bitmap is older, but not their deletes.
        tables_unknown: u32 = 0,
        /// An index tree's distinct keys: its tables' sketches merged,
        /// so a key with versions in several tables counts once. Exact
        /// for a tree of few keys, within 1.6% past a few thousand.
        ndistinct: u64 = 0,
        /// A posting tree's rows, extent and fan-out, summed over its
        /// tables (`buffers.TableStats`). The states folded at L1 and
        /// below carry them; an L0 table's deltas add their net, which
        /// is why the rows are signed.
        posting_card: i64 = 0,
        egid_span: u64 = 0,
        fan_out_hist: [16]u64 = .{0} ** 16,
        /// Tables past `table/stats_builder.zig`'s `min_keys`, whose
        /// histograms and heavy keys `histogram` and `heavyKeys` merge;
        /// the others have none to give.
        tables_with_hist: u32 = 0,

        /// How contiguous a value's rows are in egid order: 1.0 when
        /// every value's rows are adjacent, near 0 when scattered; 0
        /// before any state has been folded.
        pub fn locality(self: Stats) f64 {
            if (self.egid_span == 0 or self.posting_card <= 0) return 0;
            return @as(f64, @floatFromInt(self.posting_card)) /
                @as(f64, @floatFromInt(self.egid_span));
        }

        /// Bytes of a live row, the 8-byte egid key included; 0 before
        /// any state has been counted.
        pub fn bytesPerRow(self: Stats) u32 {
            if (self.state_keys == 0) return 0;
            return @intCast(self.value_bytes / self.state_keys + 8);
        }
    };

    /// An install happened: `stats` are behind until
    /// `Forest.refreshStaleStats` gets to this tree.
    pub fn markStatsStale(self: *Tree, held: Lock.Exclusive) !void {
        self.mu.assertHeld(held);
        try self.ground.stale_stats.post(.{
            .namespace = self.namespace,
            .tree_id = self.tree_id,
        });
    }

    /// Recompute `stats` from the levels as they are now, off the
    /// install path. The tables are pinned under a shared hold and read
    /// with none, so an install waits only for the pinning and a reader
    /// only for the store; an install meanwhile posts the tree again.
    /// O(tables) bitmap unions and no I/O: every figure is in the
    /// tables' resident index.
    pub fn refreshStats(self: *Tree) !void {
        const allocator = self.ground.allocator;
        var pinned: std.ArrayList(*Table) = .empty;
        defer {
            for (pinned.items) |t| t.decrRef();
            pinned.deinit(allocator);
        }
        {
            const held = self.mu.hold(.shared, @src());
            defer held.release();
            for (self.levels) |*lv| {
                for (lv.entries(held)) |e| {
                    try pinned.append(allocator, e.table);
                    e.table.incrRef();
                }
            }
        }

        var stats: Stats = .{};
        var egids = try zroar.Bitmap.init(allocator);
        defer egids.deinit();
        var tombstoned = try zroar.Bitmap.init(allocator);
        defer tombstoned.deinit();
        var hll = _sketch.Hll.init(allocator);
        defer hll.deinit();

        for (pinned.items) |t| {
            stats.tree_bytes += t.fileSize();
            stats.as_of_ts = @max(stats.as_of_ts, t.index.max_version);
            if (t.egid_bm) |*bm| try egids.orInPlace(bm);
            if (t.tombstoned_bm) |*bm| try tombstoned.orInPlace(bm);
            const st = t.index.stats orelse {
                stats.tables_unknown += 1;
                continue;
            };
            stats.distinct_keys += st.distinct_keys;
            stats.state_keys += st.state_keys;
            stats.delta_keys += st.delta_keys;
            stats.deleted_keys += st.deleted_keys;
            stats.value_bytes += st.value_bytes;
            stats.posting_card += st.posting_card;
            stats.egid_span += st.egid_span;
            for (st.fan_out_hist, 0..) |n, i| stats.fan_out_hist[i] += n;
            if (st.key_hist.len > 0) stats.tables_with_hist += 1;
            try hll.mergeBytes(st.key_hll);
        }
        stats.rows_live = egids.andNotCardinality(&tombstoned);
        stats.ndistinct = try hll.estimate();

        const held = self.mu.hold(.exclusive, @src());
        defer held.release();
        self.stats = stats;
    }

    pub const Distribution = enum { key_hist, key_card_hist };

    /// The tree's histogram of keys, or of a posting tree's rows: its
    /// tables' histograms merged (`sketch.mergeHistograms`), computed
    /// when asked rather than cached, since it is a few hundred
    /// boundaries summed and a planner asks per plan, not per row.
    /// Empty when no table is past the gate. The caller frees it with
    /// `sketch.freePoints`.
    pub fn histogram(
        self: *Tree,
        allocator: std.mem.Allocator,
        which: Distribution,
    ) ![]_sketch.Point {
        var hists: std.ArrayList([]const _sketch.Point) = .empty;
        defer hists.deinit(allocator);
        const held = self.mu.hold(.shared, @src());
        defer held.release();
        for (self.levels) |*lv| {
            for (lv.entries(held)) |e| {
                const st = e.table.index.stats orelse continue;
                const h = switch (which) {
                    .key_hist => st.key_hist,
                    .key_card_hist => st.key_card_hist,
                };
                if (h.len > 0) try hists.append(allocator, h);
            }
        }
        return _sketch.mergeHistograms(allocator, hists.items);
    }

    /// A posting tree's heaviest keys with their rows, heaviest first:
    /// its tables' lists merged (`sketch.mergeHeavyKeys`), a key in
    /// several tables summed. The caller frees it with
    /// `sketch.freePoints`.
    pub fn heavyKeys(
        self: *Tree,
        allocator: std.mem.Allocator,
    ) ![]_sketch.Point {
        var lists: std.ArrayList([]const _sketch.Point) = .empty;
        defer lists.deinit(allocator);
        const held = self.mu.hold(.shared, @src());
        defer held.release();
        for (self.levels) |*lv| {
            for (lv.entries(held)) |e| {
                const st = e.table.index.stats orelse continue;
                if (st.heavy_keys.len > 0) {
                    try lists.append(allocator, st.heavy_keys);
                }
            }
        }
        return _sketch.mergeHeavyKeys(
            allocator,
            lists.items,
            _table.stats_builder.max_heavy,
        );
    }

    /// The `column_stats` of every table, one record per column per
    /// table, copied for the caller to merge (zdb cannot: the layer
    /// that wrote them can, sql/stats.zig); each on `allocator`, as is
    /// the slice.
    pub fn columnStats(
        self: *Tree,
        allocator: std.mem.Allocator,
    ) ![]_buffers.ColumnStatsStruct {
        var all: std.ArrayList(_buffers.ColumnStatsStruct) = .empty;
        errdefer {
            for (all.items) |*cs| cs.deinit(allocator);
            all.deinit(allocator);
        }
        const held = self.mu.hold(.shared, @src());
        defer held.release();
        for (self.levels) |*lv| {
            for (lv.entries(held)) |e| {
                const st = e.table.index.stats orelse continue;
                for (st.column_stats) |cs| {
                    try all.append(allocator, try cs.cloneValue(allocator));
                }
            }
        }
        return all.toOwnedSlice(allocator);
    }

    /// A copy of `stats`, under a hold of its own.
    pub fn getStats(self: *Tree) Stats {
        const held = self.mu.hold(.shared, @src());
        defer held.release();
        return self.stats;
    }

    /// One level's table count, under a hold of its own — for stats and
    /// tests, where nothing else is read alongside it.
    pub fn numTablesAt(self: *Tree, level: usize) usize {
        const held = self.mu.hold(.shared, @src());
        defer held.release();
        return self.levels[level].numTables(held);
    }

    pub fn totalSize(self: *Tree, held: Lock.Shared) i64 {
        self.mu.assertHeld(held);
        var total: i64 = 0;
        for (self.levels) |*l| total += l.getTotalSize(held);
        return total;
    }

    pub fn lowestLevelSize(self: *Tree, held: Lock.Shared) struct {
        level: u32,
        size: i64,
    } {
        self.mu.assertHeld(held);
        var idx: usize = self.levels.len;
        while (idx > 0) {
            idx -= 1;
            const sz = self.levels[idx].getTotalSize(held);
            if (sz > 0) return .{ .level = @intCast(idx), .size = sz };
        }
        return .{ .level = 0, .size = 0 };
    }

    /// Minimum number of Lmax tables required before we'll consider a
    /// split. Below this, the keyspace coverage in Lmax is too coarse
    /// for an honest balance — the split would either leave one side
    /// nearly empty or land on a key that puts most of the upper-level
    /// data on one side. Wait for Lmax to fill out via compactions.
    pub const min_lmax_tables_for_split: usize = 10;

    /// Pick a split key that minimizes `|left_bytes − right_bytes|`
    /// across all L≥1 tables, drawn ONLY from the smallest-key
    /// boundaries of Lmax tables. This guarantees no L3 table gets
    /// split in half (which would force an L3→L3 compaction); the
    /// chosen key always cleanly partitions Lmax into "tables[0..i]"
    /// left and "tables[i..]" right.
    ///
    /// Candidates are only valid when Lmax has ≥ `min_lmax_tables_for_split`
    /// tables. Below that, return empty (no split this round; the
    /// caller refreshes the candidate and tries again later).
    ///
    /// Every L>=1 table counts, by its block index (`Table.splitAround`):
    /// a table straddling the candidate puts the blocks below it left
    /// and the rest right, so a few large tables cannot hide most of the
    /// bytes from the score. Null when the tree is not worth splitting:
    /// Lmax too small, or no candidate.
    pub fn findSplitKey(self: *Tree, allocator: std.mem.Allocator) !?Key {
        // No I/O anywhere, so one shared hold covers the whole function;
        // it also keeps the tables alive while their indexes are read.
        const held = self.mu.hold(.shared, @src());
        defer held.release();

        // Candidates: each Lmax table's smallest key but the first, whose
        // smallest is the tree's left bound (nothing would go left).
        const lmax_idx = self.ground.live.cur().max_levels - 1;
        const lmax = self.levels[lmax_idx].entries(held);
        if (lmax.len < min_lmax_tables_for_split) return null;

        var tables: std.ArrayList(*const Table) = .empty;
        defer tables.deinit(allocator);
        for (self.levels[1..]) |*lv| {
            for (lv.entries(held)) |tbe| {
                try tables.append(allocator, tbe.table);
            }
        }

        // The candidate with the smallest |left - right| over every
        // table's bytes.
        var best_key: ?Key = null;
        var best_score: u64 = std.math.maxInt(u64);
        for (lmax[1..]) |cand| {
            const k = cand.table.smallest;
            var sizes: Table.Sizes = .{};
            for (tables.items) |tbl| {
                const s = tbl.splitAround(k);
                sizes.left += s.left;
                sizes.right += s.right;
            }
            const score = if (sizes.left > sizes.right)
                sizes.left - sizes.right
            else
                sizes.right - sizes.left;
            if (score < best_score) {
                best_score = score;
                best_key = k;
            }
        }

        const chosen = best_key orelse return null;
        // Tree bounds name primaries, so every version of the split key
        // goes to the right tree: no primary is split across trees. The
        // table bound it came from carries no namespace or table_id; the
        // tree's go on, since the key becomes a tree bound.
        const key = self.stamp(try chosen.dupe(allocator));
        std.debug.assert(key.primary.len > 0);
        return key;
    }

    /// Fold one primary's roaring version chain into a bitmap by
    /// walking this tree's levels top-down from `from_level`, LAZILY:
    /// stopping at the first terminal without touching anything
    /// beneath it. A one-key posting MultiGet over the tree alone; the
    /// memtables are not read.
    ///
    /// `lookup.read_ts` bounds the walk: only versions at or below it
    /// participate. Returns null when no version exists in
    /// the walked window (the posting has no history here — folding
    /// from empty is the caller's call). The bitmap and the fold
    /// allocate from `allocator`.
    ///
    /// Compaction's read-below is the caller (from_level=dest+1,
    /// ts = oldest buffered ts − 1 so the walk starts strictly beneath
    /// the chain the compaction already buffered). Soundness of
    /// walking sources sequentially rests on
    /// the level-ordering invariant — for any primary, every version
    /// at level i is newer than every version at level j > i
    /// (compaction merges src ∪ overlapping-dest into dest and never
    /// splits a primary's run across output files) — plus the node's
    /// descending maxTs guard for mid-walk shuffles.
    ///
    /// CorruptPosting / NotRoaring mean the chain cannot be folded;
    /// compaction degrades to verbatim emission, reads surface it.
    pub fn rollupBitmap(
        self: *Tree,
        allocator: std.mem.Allocator,
        lookup: Lookup,
        from_level: usize,
    ) !?zroar.Bitmap {
        const keys = [_]String{lookup.key.primary};
        var mg = try MultiGet.init(
            allocator,
            lookup.key.tableKey(),
            &keys,
            .{ .read_ts = lookup.read_ts },
        );
        defer mg.deinit();
        try mg.walkTree(self, mg.pending.items, from_level);
        if (!mg.hasVersions(lookup.key.primary)) return null;
        return try mg.bitmap(allocator, lookup.key.primary);
    }

    /// applyCompaction is Phase B: commits the manifest changes and updates the
    /// in-memory levels by opening tables from the SST directory.
    /// Called after Raft commit on all nodes (leader and followers).
    pub fn applyCompaction(
        self: *Tree,
        index: u64,
        changes: []const _manifest.SSTableChange,
    ) !void {
        if (changes.len == 0) return;

        // Batch-load all CREATE tables via the cache in a single concurrent
        // pass: hits, as a rule, since the announce opened them on every
        // node before the proposal (`Engine.announceNewFiles`). This is
        // the step that can fail (I/O), so it runs before any state
        // changes: a retry of the entry then starts from a clean
        // manifest and clean levels.
        var needed: std.ArrayList(TableNeed) = .empty;
        defer needed.deinit(self.ground.allocator);
        for (changes) |c| {
            if (c.op == .create) {
                try needed.append(self.ground.allocator, .{
                    .id = c.sst_id,
                    .level = c.level,
                    .extent = .{
                        .offset = c.offset,
                        .size = c.size,
                        .index_offset = c.index_offset,
                    },
                });
            }
        }
        try self.ground.cache.loadTables(needed.items);
        defer TableCache.decrRefs(needed.items);

        // Manifest and levels change together, both in memory; the entry
        // itself is already durable in the raft log.
        try self.ground.manifest.commit(index, changes, &.{});

        // Apply level changes in original order: delete old entries, add new.
        // Track total bytes created and the destination level for metrics.
        // One exclusive hold for the whole batch, so no reader sees the
        // source gone before the output is in.
        var need_idx: usize = 0;
        var bytes_out: u64 = 0;
        var dest_level: ?u8 = null;
        {
            const held = self.mu.hold(.exclusive, @src());
            defer held.release();
            for (changes) |c| {
                if (c.op == .delete) { // DELETE
                    self.levels[c.level].deleteEntry(held, c.sst_id);
                } else if (c.op == .create) { // CREATE
                    const n = needed.items[need_idx];
                    need_idx += 1;
                    std.debug.assert(c.sst_id == n.id);
                    // A compaction output is a new file, listed under
                    // the applying entry's index, which is exactly what
                    // the manifest just stored for it. An L0→L0 merge's
                    // output carries its own instead: the newest
                    // input's, so it keeps their place in L0's order.
                    try self.levels[c.level].addEntry(
                        held,
                        n.id,
                        if (c.raft_index != 0) c.raft_index else index,
                        n.table.?,
                    );
                    // A moved file (deleted from another level in this
                    // entry) was written once already: no new bytes.
                    if (!deletedIn(changes, c.sst_id)) {
                        bytes_out += n.table.?.fileSize();
                    }
                    dest_level = @intCast(c.level);
                }
            }
            try self.markStatsStale(held);
        }

        // Metrics: one compaction run, plus bytes written to the dest level.
        if (dest_level) |lvl| {
            try _metrics.g().compactions.incr(.{ .level = lvl });
            try _metrics.g().bytes_written.incrBy(.{
                .source = "compact",
                .level = lvl,
            }, bytes_out);
        }

        try self.updateCompactCandidate();
    }

    /// Whether `changes` unlists `id` somewhere: a create of the same id
    /// in that entry is a trivial move, not a new file.
    pub fn deletedIn(
        changes: []const _manifest.SSTableChange,
        id: u64,
    ) bool {
        for (changes) |c| {
            if (c.op == .delete and c.sst_id == id) return true;
        }
        return false;
    }

    /// Install a CREATE INDEX backfill: bottom-level CREATEs only
    /// (Forest.buildBottomTable). Valid solely while the bottom level
    /// is still EMPTY — the backfill states are older than every
    /// delta, so anything already at the bottom (a compaction that
    /// raced past the engine's tree reservation) would sit ABOVE them
    /// in version order while sharing the level, breaking the sorted
    /// run — and a rolled-up terminal there would already be missing
    /// the backfilled rows. The check reads applied state, so every
    /// node skips (or installs) identically; the DDL session verifies
    /// via Forest.bottomLevelHas after the apply and fails CREATE
    /// INDEX loudly on a skip.
    pub fn applyBackfill(
        self: *Tree,
        index: u64,
        changes: []const _manifest.SSTableChange,
    ) !void {
        if (changes.len == 0) return;
        const bottom: u32 = @intCast(self.ground.live.cur().max_levels - 1);
        for (changes) |c| {
            std.debug.assert(c.op == .create);
            std.debug.assert(c.level == bottom);
        }
        const bottom_tables = blk: {
            const held = self.mu.hold(.shared, @src());
            defer held.release();
            break :blk self.levels[bottom].tableCount(held);
        };
        if (bottom_tables > 0) {
            log.err(
                "backfill install skipped: bottom level not empty tree={d}",
                .{self.tree_id},
            );
            return;
        }
        try self.applyCompaction(index, changes);
    }
};
