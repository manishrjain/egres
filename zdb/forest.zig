// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const log = std.log.scoped(.forest);
const fiber = @import("zfiber");
const utils = @import("utils");
const String = utils.String;
const _config = @import("config.zig");
const _manifest = @import("manifest.zig");
const _snapshot = @import("snapshot.zig");
const _ddl = @import("forest_ddl.zig");
const _read = @import("read.zig");
pub const ReadMarks = @import("read_marks.zig").ReadMarks;
const _dump = @import("dump.zig");
const _buffers = @import("buffers.gen.zig");
const _table = @import("table.zig");
const _cache = @import("cache.zig");
const vfs = @import("vfs");
const _tree = @import("tree.zig");
const _compaction = @import("compaction.zig");
const _skl = @import("skl/skiplist.zig");
const _metrics = @import("metrics.zig");
const zroar = @import("zroar");
const flags = @import("flags");

const Key = @import("kv.zig").Key;
const KeyRange = @import("kv.zig").KeyRange;
const Direction = @import("kv.zig").Direction;
const TreeKey = @import("kv.zig").TreeKey;
const TableKey = @import("kv.zig").TableKey;
const makeTreeId = @import("kv.zig").makeTreeId;
const treeTableId = @import("kv.zig").treeTableId;
const treeSplitId = @import("kv.zig").treeSplitId;
const Tree = _tree.Tree;
const TableCache = _tree.TableCache;
const Ground = _tree.Ground;
const Table = _table.Table;
const Item = _table.table.Item;
const ItemRef = _table.table.ItemRef;
const SkipList = _skl.SkipList;
const _emitter = @import("emitter.zig");
const Emitter = _emitter.Emitter;
const SSTableChanges = std.ArrayList(_manifest.SSTableChange);
const _mitr = _table.merge_iterator;

pub const sstName = _table.table.sstName;

// ---------------------------------------------------------------------------
// TableTrees
// ---------------------------------------------------------------------------

/// TableTrees holds the LSM trees of a single `{namespace, table_id}` table
/// and maps a key to the tree that owns it. A table is one tree until it
/// grows past `Config.splitBytes`, then splits at the primary-key median into
/// more trees; entries are kept sorted by range.left so we can binary-search.
pub const TableTrees = struct {
    pub const Lock = fiber.RWMutex(.tracked);

    allocator: std.mem.Allocator,
    /// Guards `entries`: shared to find a tree or walk the list, exclusive
    /// to add or remove one (`addTree` can reallocate the list under a
    /// walker). A tree found here is handed out with a ref taken while
    /// this is still held — the window in which a split or drop could
    /// otherwise retire it between the find and the take — and the caller
    /// releases the ref when done. Writers never wait for readers: they
    /// swap the list and drop their own ref, and the last holder closes
    /// the tree.
    mu: Lock,
    /// The table's trees, sorted by key_range.left for binary search. A tree's
    /// id and range live on the Tree itself (tree.tree_id / tree.key_range), so
    /// TableTrees owns the *Tree directly — no separate entry record.
    entries: std.ArrayList(*Tree),
    /// The table is dropped (`markDropped`): set as the first of its
    /// trees is removed, since they go one at a time. Never cleared,
    /// as a table id is never used again. Under `mu`.
    dropped: bool = false,
    /// The trees' statistics merged (`buffers.MergedStats`): what a plan
    /// reads of the table. Empty until `Forest.refreshTableStats` has
    /// run once for it, then what the trees' caches were at the last
    /// refresh. On `stats_arena`, replaced whole under `mu`.
    stats: _buffers.MergedStatsStruct = .{},
    stats_arena: std.heap.ArenaAllocator,

    pub fn init(allocator: std.mem.Allocator) TableTrees {
        return .{
            .allocator = allocator,
            .mu = .{},
            .entries = .empty,
            .stats_arena = std.heap.ArenaAllocator.init(allocator),
        };
    }

    pub fn deinit(self: *TableTrees) void {
        self.entries.deinit(self.allocator);
        self.stats_arena.deinit();
        self.mu.deinit();
    }

    /// A copy of `stats` on `arloc`, under a hold of its own, or null
    /// for a table with no trees (dropped, or never created here).
    pub fn getStats(
        self: *TableTrees,
        arloc: std.mem.Allocator,
    ) !?_buffers.MergedStatsStruct {
        const held = self.mu.hold(.shared, @src());
        defer held.release();
        if (self.entries.items.len == 0) return null;
        return try self.stats.cloneValue(arloc);
    }

    /// Replace `stats` with `fresh`, which lives on `arena`; the old
    /// arena goes once no reader can be inside it, which is after the
    /// swap since readers copy under the hold.
    fn setStats(
        self: *TableTrees,
        arena: std.heap.ArenaAllocator,
        fresh: _buffers.MergedStatsStruct,
    ) void {
        const held = self.mu.hold(.exclusive, @src());
        defer held.release();
        const old = self.stats_arena;
        self.stats = fresh;
        self.stats_arena = arena;
        old.deinit();
    }

    fn lessByLeft(_: void, a: *Tree, b: *Tree) bool {
        return a.key_range.left.lt(b.key_range.left);
    }

    /// Add a tree and keep entries sorted by key_range.left. Takes over the
    /// caller's ref on it (the one `Tree.open` starts with).
    pub fn addTree(self: *TableTrees, held: Lock.Exclusive, tree: *Tree) !void {
        self.mu.assertHeld(held);
        try self.entries.append(self.allocator, tree);
        std.mem.sort(*Tree, self.entries.items, {}, lessByLeft);
    }

    /// Remove the tree with `tree_id`, returning it (or null if absent) —
    /// with the list's ref, which the caller releases once outside `mu`.
    pub fn removeTree(
        self: *TableTrees,
        held: Lock.Exclusive,
        tree_id: u64,
    ) ?*Tree {
        self.mu.assertHeld(held);
        var i: usize = self.entries.items.len;
        while (i > 0) {
            i -= 1;
            if (self.entries.items[i].tree_id == tree_id) {
                return self.entries.orderedRemove(i);
            }
        }
        return null;
    }

    /// The tree with `tree_id`, or null. One table's trees (one until it
    /// splits), so effectively O(1).
    pub fn byId(
        self: *const TableTrees,
        held: Lock.Shared,
        tree_id: u64,
    ) ?*Tree {
        self.mu.assertHeld(held);
        for (self.entries.items) |tree| {
            if (tree.tree_id == tree_id) return tree;
        }
        return null;
    }

    /// True iff the table still has trees. A dropped table's TableTrees
    /// stays in the forest's map, empty — table ids are never reused, and a
    /// reader may still hold the pointer — so this, not map presence, is
    /// what "the table exists" means.
    pub fn hasTrees(self: *TableTrees) bool {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        return self.entries.items.len > 0;
    }

    /// The tree owning `key`, with a ref taken for the caller — release it
    /// with `tree.release()` once done reading through the tree. Null if
    /// no tree owns the key. Refused once a drop has begun: a read
    /// takes a missing tree for the end of the rows, and the trees
    /// still listed no longer cover the keys they did.
    pub fn getTreeByKey(self: *TableTrees, key: Key) !?*Tree {
        const held = self.mu.hold(.shared, @src());
        defer held.release();
        if (self.dropped) return error.TableDropped;

        return retain(self.lookup(held, key));
    }

    /// `getTreeByKey` for the keys just below `key`: where a reverse
    /// scan whose window ends at `key` goes on.
    pub fn getTreeBelow(self: *TableTrees, key: Key) !?*Tree {
        const held = self.mu.hold(.shared, @src());
        defer held.release();
        if (self.dropped) return error.TableDropped;

        return retain(self.lookupBelow(held, key));
    }

    /// Whether the table is dropped.
    pub fn isDropped(self: *TableTrees) bool {
        const held = self.mu.hold(.shared, @src());
        defer held.release();
        return self.dropped;
    }

    /// The table is dropped, all of its trees, from the first one
    /// that leaves: called under `held`, the hold that removes a
    /// tree. A node with no lock on the table, which a follower's
    /// apply is, drops it under the statements reading it.
    pub fn markDropped(self: *TableTrees, held: Lock.Exclusive) void {
        self.mu.assertHeld(held);
        self.dropped = true;
    }

    /// `getTree` by tree id.
    pub fn getTreeById(self: *TableTrees, tree_id: u64) ?*Tree {
        const held = self.mu.hold(.shared, @src());
        defer held.release();
        return retain(self.byId(held, tree_id));
    }

    /// The list itself, borrowed for as long as `held` is.
    pub fn list(self: *const TableTrees, held: Lock.Shared) []const *Tree {
        self.mu.assertHeld(held);
        return self.entries.items;
    }

    /// `getTree` for the rightmost tree — where an id-monotonic table's
    /// newest keys land. Null when the table has no trees.
    pub fn getRightmostTree(self: *TableTrees) ?*Tree {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        if (self.entries.items.len == 0) return null;
        return retain(self.entries.items[self.entries.items.len - 1]);
    }

    /// The ref is taken while `mu` is still held: there is no instant at
    /// which a caller has found a tree but doesn't hold it.
    fn retain(found: ?*Tree) ?*Tree {
        const tree = found orelse return null;
        tree.acquire();
        return tree;
    }

    /// Find the tree that owns this key, or null if none.
    pub fn lookup(
        self: *const TableTrees,
        held: Lock.Shared,
        search_key: Key,
    ) ?*Tree {
        return self.treeAt(held, search_key, .forward);
    }

    /// The tree holding the keys just below `search_key`, or null if
    /// none: the last whose left bound is below it.
    pub fn lookupBelow(
        self: *const TableTrees,
        held: Lock.Shared,
        search_key: Key,
    ) ?*Tree {
        return self.treeAt(held, search_key, .reverse);
    }

    /// The tree whose keys sit at `search_key` (forward) or just below
    /// it (reverse): the last tree whose left bound is at or below the
    /// key, or strictly below it. Null when no tree's span reaches
    /// the keys asked for.
    fn treeAt(
        self: *const TableTrees,
        held: Lock.Shared,
        search_key: Key,
        dir: Direction,
    ) ?*Tree {
        self.mu.assertHeld(held);
        if (self.entries.items.len == 1) return self.entries.items[0];
        if (self.entries.items.len == 0) return null;

        var lo: usize = 0;
        var hi: usize = self.entries.items.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            // The first tree's left is unbounded: below every key.
            const left = self.entries.items[mid].key_range.left;
            const below = left.isInf() or switch (dir) {
                .forward => left.le(search_key),
                .reverse => left.lt(search_key),
            };
            if (below) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if (lo == 0) return null;
        const candidate = self.entries.items[lo - 1];
        const right = candidate.key_range.right;
        if (!right.isInf() and right.lt(search_key)) return null;
        return candidate;
    }
};

// ---------------------------------------------------------------------------

pub const Memtables = struct {
    allocator: std.mem.Allocator,
    mu: fiber.RWMutex(.tracked),
    current: *SkipList,
    /// Newest at index 0, oldest last — the order every reader wants
    /// (getIterators hands sources out newest-first as-is), and the
    /// flush path pops the oldest off the END for free.
    immutables: std.ArrayList(*SkipList),

    pub fn init(allocator: std.mem.Allocator, current: *SkipList) Memtables {
        return .{
            .allocator = allocator,
            .mu = .{},
            .current = current,
            .immutables = .empty,
        };
    }

    pub fn deinit(self: *Memtables) void {
        self.current.release();
        for (self.immutables.items) |imm| imm.release();
        self.immutables.deinit(self.allocator);
        self.mu.deinit();
    }

    pub fn putItem(self: *Memtables, item: ItemRef) !void {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        try self.current.putItem(item);
    }

    /// Where a fork writes: the namespace, and the table unless the key
    /// keeps its own (a namespace fork).
    pub const ForkTo = struct { namespace: u64, table_id: ?u32 };

    /// Writes every version in `range`, active or frozen memtable, with
    /// a timestamp at or under `ts`, again rewritten to `to`: the half
    /// of a branch that the manifest's file sharing does not cover
    /// (applyNsBranch, applyTableBranch). The copies land in the active
    /// memtable and flush with it into the target's trees. Runs on the
    /// apply fiber, the only writer, so the walk and the writes never
    /// race; `to` is the newer id, so the writes sort past the range
    /// and the walk never meets them. Returns the keys written.
    pub fn fork(self: *Memtables, range: KeyRange, ts: u64, to: ForkTo) !usize {
        // The entry's commit timestamp: 0 would copy nothing.
        std.debug.assert(ts > 0);
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        const arloc = arena.allocator();

        const srcs = try self.getIterators(arloc, .{}, .{}, .forward);
        var iter = try _mitr.MergeIterator.init(arloc, srcs, .forward);
        defer iter.deinit();
        try iter.seekRange(range.left, range.right);
        var copied: usize = 0;
        while (iter.itemRef()) |item| : (try iter.next()) {
            var copy = item.visibleAt(ts, .all) orelse continue;
            copy.key.namespace = to.namespace;
            if (to.table_id) |tid| copy.key.table_id = tid;
            try self.putItem(&copy);
            copied += 1;
        }
        // The copies may come from any memtable the walk read, so the
        // active memtable now needs every entry those replay from: until
        // it flushes, no snapshot may drop them and recovery may not skip
        // their rows. Without this a restart replays the branch with its
        // sources gone, and the copies are lost.
        if (copied > 0) {
            self.mu.lock(@src());
            defer self.mu.unlock();
            var from = self.current.replay_from;
            for (self.immutables.items) |imm|
                from = @min(from, imm.replay_from);
            self.current.replay_from = from;
        }
        return copied;
    }

    pub fn memoryUsage(self: *Memtables) usize {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        return self.current.memoryUsage();
    }

    /// Which skiplists `getIterators` covers.
    pub const Select = struct {
        /// A txn's private write skiplist. It goes FIRST, as src 0, the
        /// merge's equal-key tie-break, so the txn sees its own writes.
        pending: ?*SkipList = null,
        /// The active memtable, which writes still land in. A read wants
        /// it; a flush must leave it out, so a flush's inputs are the
        /// frozen memtables alone.
        current: bool = true,
        /// Frozen memtables to include: the oldest until their writes
        /// exceed this, and at least one. A read takes them all; a
        /// flush sets its byte budget, and always covers an oldest-first
        /// prefix, since its apply releases the newest flushed memtable
        /// and every older one.
        max_bytes: u64 = std.math.maxInt(u64),
    };

    /// Iterators for a merge: `pending` when given, then the active
    /// memtable when `current`, then the selected immutables newest-first
    /// (their storage order). Each `skl.Iterator.init` acquires the
    /// underlying skiplist — release happens via `deinit` on the returned
    /// iterator (transitively from `MergeIterator.deinit`). Doing the
    /// acquires under our shared lock guarantees that even if a
    /// concurrent flush + `popOldestIfMatches` releases the original ref
    /// a moment later, the skiplist stays alive until the iterator drops
    /// its ref. Caller frees the slice itself.
    pub fn getIterators(
        self: *Memtables,
        allocator: std.mem.Allocator,
        select: Select,
        limit: _skl.Iterator.Limit,
        dir: Direction,
    ) ![]_mitr.Iterator {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();

        // A budget leaves out the newest frozen memtables, so a read that
        // includes `current` would skip writes between them: only a
        // flush budgets, and a flush leaves `current` out.
        std.debug.assert(!select.current or
            select.max_bytes == std.math.maxInt(u64));

        // `immutables` is newest first, so the oldest are at the end:
        // count how many fit the budget from the end, then take that
        // tail as is.
        const all = self.immutables.items;
        var n: usize = 0;
        var bytes: u64 = 0;
        while (n < all.len) {
            bytes += all[all.len - 1 - n].memoryUsage();
            if (n > 0 and bytes > select.max_bytes) break;
            n += 1;
        }
        const imms = all[all.len - n ..];

        var out: std.ArrayList(_mitr.Iterator) = .empty;
        errdefer {
            for (out.items) |*it| it.deinit();
            out.deinit(allocator);
        }
        // Widen before adding: two `u1`s overflow at 2.
        const extra: usize = @as(usize, @intFromBool(select.pending != null)) +
            @intFromBool(select.current);
        try out.ensureTotalCapacityPrecise(allocator, extra + imms.len);
        // Pending versions sit at kv.pending_ts, above any read_ts:
        // their iterator takes every version.
        if (select.pending) |p| out.appendAssumeCapacity(.{
            .skiplist = try _skl.Iterator.init(allocator, p, .{
                .want = limit.want,
            }, dir),
        });
        if (select.current) out.appendAssumeCapacity(.{
            .skiplist = try _skl.Iterator.init(
                allocator,
                self.current,
                limit,
                dir,
            ),
        });
        for (imms) |imm| out.appendAssumeCapacity(.{
            .skiplist = try _skl.Iterator.init(allocator, imm, limit, dir),
        });
        return out.toOwnedSlice(allocator);
    }

    /// id of the current memtable. 0 means the initial placeholder is still
    /// in place — no `newMemtable` has been applied yet, and any writes that
    /// land in `current` will be discarded by the first `swapCurrentOut`.
    pub fn currentId(self: *Memtables) u64 {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        return self.current.raft_index;
    }

    /// Aggregate sizes for the active + immutable memtables, taken under
    /// one lock. Used by the stats dump so we don't have to chain three
    /// separate lookups (each of which would re-acquire the lock).
    pub const Stats = struct {
        active_bytes: usize,
        immutable_bytes: usize,
        immutable_count: usize,
    };

    pub fn stats(self: *Memtables) Stats {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        var imm_bytes: usize = 0;
        for (self.immutables.items) |imm| imm_bytes += imm.memoryUsage();
        return .{
            .active_bytes = self.current.memoryUsage(),
            .immutable_bytes = imm_bytes,
            .immutable_count = self.immutables.items.len,
        };
    }

    /// Freeze the current memtable: move it to immutables, create a new
    /// current. `log_index` is the apply index of the Raft `newMemtable`
    /// entry: it becomes the new memtable's `raft_index`, which is its
    /// identity and pins the snapshot horizon (`snapshot.index <=
    /// oldest.raft_index - 1`). A log index is deterministic on every
    /// node and monotonic by construction, which is what
    /// `popOldestIfMatches`'s `<` / `>` comparisons need.
    ///
    /// Special case: the raft_index=0 placeholder (created by `Forest.open`
    /// before any real `newMemtable` has been applied) is *discarded*, not
    /// frozen — it would otherwise sit in immutables forever, since no
    /// flush ever targets it. A real entry's log index is >= 1, so it
    /// never collides with the placeholder.
    pub fn swapCurrentOut(self: *Memtables, log_index: u64) !void {
        self.mu.lock(@src());
        defer self.mu.unlock();

        // The new one first: a swap that fails leaves `current` as it
        // was, held once.
        const new_mt = try SkipList.init(self.allocator);
        errdefer new_mt.release();
        new_mt.raft_index = log_index;
        new_mt.replay_from = log_index;
        if (self.current.raft_index == 0) {
            self.current.release();
        } else {
            // Newest-first: the just-frozen memtable goes in front.
            try self.immutables.insert(self.allocator, 0, self.current);
        }
        self.current = new_mt;
    }

    /// The lowest log index replay needs to rebuild every in-memory
    /// memtable: the snapshot index stays below it, and recovery skips
    /// rows only below it. Usually the oldest memtable's creation index;
    /// lower while a memtable holds branch copies of older writes (see
    /// SkipList.replay_from). Returns 0 when the only thing around is
    /// the initial placeholder (no real `newMemtable` entry has been
    /// applied yet), which the caller treats as "no snapshot yet."
    pub fn oldestInMemoryLogIndex(self: *Memtables) u64 {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        var from = self.current.replay_from;
        for (self.immutables.items) |imm| from = @min(from, imm.replay_from);
        return from;
    }

    /// Release every immutable whose id is strictly less than
    /// `expected_id`, then pop+release the oldest IFF its id equals
    /// `expected_id`. No-op when the matched memtable isn't found.
    ///
    /// Used by `applyFlush`. `expected_id` is the NEWEST memtable the
    /// flush covered (`buildFlush` merges several), so:
    ///   - oldest.raft_index < expected_id  → covered by the same flush,
    ///     its data is in the SSTs just installed. Also the recovery
    ///     phantom: the flush happened pre-snap on the leader, the SST is
    ///     in snap.data, but we still have the local memtable (its
    ///     `newMemtable` was post-snap and replayed, its `flush` was
    ///     pre-snap and compacted). Release and check the next oldest.
    ///   - oldest.raft_index == expected_id → normal: pop and release.
    ///   - oldest.raft_index > expected_id  → flush's target memtable was popped on
    ///     the leader pre-snap and never re-created here (its `newMemtable`
    ///     proposal was below snap.index). Nothing local to remove; the SST
    ///     install above handles the data side.
    /// Steady-state: FIFO ordering means oldest always equals expected.
    pub fn popOldestIfMatches(self: *Memtables, expected_id: u64) void {
        self.mu.lock(@src());
        defer self.mu.unlock();

        // Newest-first storage: the oldest sits at the END, so both
        // the phantom sweep and the pop are cheap tail removals.
        while (self.immutables.items.len > 0 and
            self.immutables.items[self.immutables.items.len - 1].raft_index <
                expected_id)
        {
            const last = self.immutables.pop().?;
            log.debug(
                "popOldestIfMatches: releasing immutable id={d} below " ++
                    "expected_id={d}",
                .{ last.raft_index, expected_id },
            );
            last.release();
        }

        if (self.immutables.items.len == 0) {
            log.info(
                "popOldestIfMatches: skipping pop, immutables empty " ++
                    "(expected_id={d})",
                .{expected_id},
            );
            return;
        }
        const oldest_id =
            self.immutables.items[self.immutables.items.len - 1].raft_index;
        if (oldest_id != expected_id) {
            log.info(
                "popOldestIfMatches: skipping pop, oldest.raft_index={d} > " ++
                    "expected_id={d} (recovery: pre-snap flush, memtable " ++
                    "not re-created locally)",
                .{ oldest_id, expected_id },
            );
            return;
        }
        const imm = self.immutables.pop().?;
        imm.release();
    }

    /// How many frozen memtables are waiting for a flush.
    pub fn immutableCount(self: *Memtables) usize {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        return self.immutables.items.len;
    }

    /// The oldest immutable memtable, with a ref for the caller (release
    /// when done). The ref is taken under the lock, as `getIterators`
    /// does: the apply loop's `popOldestIfMatches` may drop the list's ref
    /// — the phantom sweep drops exactly the oldest ones — at any moment
    /// after this returns. Null when there is none.
    pub fn peekOldest(self: *Memtables) ?*SkipList {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();

        if (self.immutables.items.len == 0) return null;
        const oldest = self.immutables.items[self.immutables.items.len - 1];
        oldest.acquire();
        return oldest;
    }
};

/// The objects in the store that the manifest does not know, each
/// with the moment the orphan scan first found it
/// (`Forest.findUnknowns`), on the clock of the node that scans.
pub const Unknowns = struct {
    pub const Kind = enum { sst, snapshot };
    pub const Object = struct { kind: Kind, id: u64 };

    first_seen_ms: std.AutoArrayHashMapUnmanaged(Object, i64) = .empty,

    pub fn deinit(self: *Unknowns, alloc: std.mem.Allocator) void {
        self.first_seen_ms.deinit(alloc);
    }

    /// `object`, found at `now_ms`: kept with the moment `earlier`
    /// first found it, or with this one when it had not.
    fn keep(
        self: *Unknowns,
        alloc: std.mem.Allocator,
        earlier: *const Unknowns,
        object: Object,
        now_ms: i64,
    ) !void {
        const seen_ms = earlier.first_seen_ms.get(object) orelse now_ms;
        try self.first_seen_ms.put(alloc, object, seen_ms);
    }

    /// `object` is known by now: the manifest object of a snapshot
    /// installed since the scan found it.
    pub fn forget(self: *Unknowns, object: Object) void {
        _ = self.first_seen_ms.swapRemove(object);
    }

    /// Whether any was first found at or before `at_ms`.
    pub fn anySeenBy(self: *const Unknowns, at_ms: i64) bool {
        for (self.first_seen_ms.values()) |seen_ms| {
            if (seen_ms <= at_ms) return true;
        }
        return false;
    }
};

// ---------------------------------------------------------------------------
// Forest
// ---------------------------------------------------------------------------

pub const Forest = struct {
    allocator: std.mem.Allocator,
    /// The options: the registered `--zdb` flag on a server. Read with
    /// `cur()` once per flush, job or check, so an admin update reaches
    /// the next one; the fields in `Config.fixed` never change. The
    /// caller keeps it alive past `close`.
    live: *flags.Live(_config.Config),
    /// Where every SST lives. The caller keeps it alive past `close`.
    store: *vfs.Store,
    ground: Ground,
    /// One TableTrees per table, keyed by its `{namespace, table_id}` identity.
    /// The TableTreess own the live `*Tree` objects (in their sorted entries);
    /// there is no separate tree map. Look a tree up by id via `getTree`.
    /// The map guards itself, and a TableTrees once inserted is never freed
    /// (a dropped table's stays, empty — see `TableTrees.hasTrees`), so
    /// `getTable` needs no lock and its result never dangles.
    tables: fiber.SafeHashMap(TableKey, *TableTrees),
    memtables: Memtables,
    /// The installed raft snapshot's timestamp, the oldest a reader
    /// may ask for: builds discard shadowed versions below it and the
    /// read entry points refuse a `read_ts` below it. Every node
    /// raises it at the same point in the log, and the leader picks
    /// it at or below every open read (`minReadTs`). 0 until the
    /// first snapshot: nothing is discarded or refused.
    snapshot_ts: std.atomic.Value(u64),
    /// The reads open on this node, by the minute they read at. A
    /// reader calls `begin` and `end` on it directly.
    read_marks: ReadMarks,
    /// Compactions applied in each namespace that wrote a table, since
    /// this forest opened: how a test sees that a database compacted.
    compactions: fiber.SafeHashMap(u64, u64),

    // Read paths, from read.zig.
    pub const get = _read.get;
    pub const getRaw = _read.getRaw;
    pub const getBitmap = _read.getBitmap;
    pub const ScanOptions = _read.ScanOptions;
    pub const Lookup = _read.Lookup;
    pub const scan = _read.scan;
    pub const openCursor = _read.openCursor;
    pub const Cursor = _read.Cursor;
    pub const maxKey = _read.maxKey;
    pub const MultiGet = _read.MultiGet;
    pub const multiGet = _read.multiGet;

    // The stats dump, from dump.zig.
    pub const StatsScope = _dump.StatsScope;
    pub const StatsOpts = _dump.StatsOpts;
    pub const writeStats = _dump.writeStats;
    pub const writeForestStats = _dump.writeForestStats;
    pub const writeTreeStats = _dump.writeTreeStats;
    pub const writeNamespaceStats = _dump.writeNamespaceStats;
    pub const writeBytes = _dump.writeBytes;

    // Building and applying manifest changes, from forest_ddl.zig.
    pub const installTree = _ddl.installTree;
    pub const openTablesFromManifest = _ddl.openTablesFromManifest;
    pub const NsId = _ddl.NsId;
    pub const NsResult = _ddl.NsResult;
    pub const buildNsCreate = _ddl.buildNsCreate;
    pub const applyTrees = _ddl.applyTrees;
    pub const buildNsBranch = _ddl.buildNsBranch;
    pub const applyNsBranch = _ddl.applyNsBranch;
    pub const applyTableBranch = _ddl.applyTableBranch;
    pub const TableSpec = _ddl.TableSpec;
    pub const TableResult = _ddl.TableResult;
    pub const buildTables = _ddl.buildTables;
    pub const buildTableDrop = _ddl.buildTableDrop;
    pub const buildNsDrop = _ddl.buildNsDrop;
    pub const buildSplit = _ddl.buildSplit;
    pub const applySplit = _ddl.applySplit;
    pub const splitTreeForTests = _ddl.splitTreeForTests;

    /// Open a forest with empty in-memory state. Persistent state is restored
    /// later via `installManifest` (called by recovery if a Raft snapshot is
    /// present); fresh starts go straight to `createTree` / Raft replay.
    pub fn open(
        allocator: std.mem.Allocator,
        live: *flags.Live(_config.Config),
        store: *vfs.Store,
    ) !*Forest {
        const self = try allocator.create(Forest);
        errdefer allocator.destroy(self);

        // Initial placeholder memtable. raft_index 0 is the sentinel that
        // marks "no real memtable yet" — the first replayed `newMemtable`
        // swaps it out (Phase 5).
        const mt = try SkipList.init(allocator);
        errdefer mt.release();

        self.* = .{
            .allocator = allocator,
            .live = live,
            .store = store,
            .ground = Ground.init(allocator, live, store),
            .tables = fiber.SafeHashMap(TableKey, *TableTrees).init(allocator),
            .compactions = fiber.SafeHashMap(u64, u64).init(allocator),
            .memtables = Memtables.init(allocator, mt),
            .snapshot_ts = std.atomic.Value(u64).init(0),
            .read_marks = .{},
        };
        return self;
    }

    /// Never lowers it: builds have already discarded below the
    /// current value. Returns the value in force afterward.
    pub fn setSnapshotTs(self: *Forest, ts: u64) u64 {
        const prev = self.snapshot_ts.fetchMax(ts, .acq_rel);
        return @max(prev, ts);
    }

    pub fn snapshotTs(self: *Forest) u64 {
        return self.snapshot_ts.load(.acquire);
    }

    /// The lowest timestamp a read still needs as of `upper_ts`: the
    /// oldest read open on any voter, kept between `snapshot_ts` and
    /// `upper_ts`.
    pub fn minReadTs(
        self: *Forest,
        upper_ts: u64,
        max_age_secs: u64,
        peers_min_ts: u64,
    ) u64 {
        const min_ts = self.read_marks.minReadTs(
            upper_ts,
            max_age_secs,
            peers_min_ts,
        );
        return @min(upper_ts, @max(min_ts, self.snapshotTs()));
    }

    pub fn close(self: *Forest) void {
        self.memtables.deinit();

        // TableTreess own the trees: drop each list's ref (the last one at
        // shutdown, so the tree closes here), then the table.
        for (self.tables.values()) |trees| {
            for (trees.entries.items) |tree| tree.release();
            trees.deinit();
            self.allocator.destroy(trees);
        }
        self.tables.deinit();
        self.compactions.deinit();
        self.ground.deinit();
        self.allocator.destroy(self);
    }

    /// Put a batch of key-value pairs into the current memtable.
    /// Callers can use shouldFreeze() afterward to decide whether to propose
    /// a memtable freeze through Raft.
    pub fn put(self: *Forest, items: []const Item) !void {
        for (items) |*item| {
            try self.memtables.putItem(item);
            // The apply loop puts a 16 MiB batch of entries as one step
            // on its raft-lane worker, and the WAL writer's or a peer's
            // completion on that worker waits for it to end. Between
            // items no lock is held.
            try fiber.ctx().meter();
        }
    }

    /// Create a new memtable, freezing the current one.
    /// Called when the newMemtable entry is committed via Raft.
    /// `log_index` is the apply index of that Raft entry: it pins the
    /// snapshot horizon for the new memtable and IS the new memtable's id,
    /// so every node derives the same id without the leader proposing one,
    /// and ids stay monotonic across freezes.
    pub fn newMemtable(self: *Forest, log_index: u64) !void {
        try self.memtables.swapCurrentOut(log_index);
    }

    /// buildFlush is Phase A of the memtable flush: merges the oldest
    /// frozen memtables up to `job_max_bytes`, routes each key to its
    /// tree, builds one L0 SST per tree, and returns the manifest
    /// changes. The caller proposes these through Raft. Null when
    /// nothing is waiting.
    ///
    /// `memtable_id` names the NEWEST memtable the flush covers. The apply
    /// (`applyFlush` → `popOldestIfMatches`) releases that one and every
    /// older one, which is exactly the set flushed here: memtables freeze
    /// and flush in log order.
    ///
    /// Several memtables in one flush give each tree one larger table in
    /// place of several small ones, and a key written in more than one of
    /// them lands in that table once, with all its versions.
    ///
    /// The build runs on `flush_fibers` fibers, each over its own cut
    /// of the key space (`tableEdges`), since one fiber walking the
    /// merge and encoding every table was the ceiling: about 2K tables
    /// a second, under what 300K tenants wrote.
    pub const FlushResult = struct {
        changes: std.ArrayList(_manifest.SSTableChange),
        newest_memtable_id: u64,
    };

    pub fn buildFlush(self: *Forest) !?FlushResult {
        const opts = self.live.cur();
        // The flush's memtables, oldest first within the byte budget.
        // These iterators are not walked: they hold the refs through
        // the build, and each fiber opens its own over the same lists.
        const srcs = try self.memtables.getIterators(
            self.allocator,
            .{ .current = false, .max_bytes = opts.job_max_bytes },
            .{},
            .forward,
        );
        defer {
            for (srcs) |*it| it.deinit();
            self.allocator.free(srcs);
        }
        if (srcs.len == 0) return null;

        const t0 = utils.coarseMs();
        const newest_id = srcs[0].skiplist.skiplist.raft_index;
        const lists = try self.allocator.alloc(*SkipList, srcs.len);
        defer self.allocator.free(lists);
        for (srcs, lists) |*it, *list| list.* = it.skiplist.skiplist;

        const edges = try self.tableEdges(lists, opts.flush_fibers);
        defer self.allocator.free(edges);

        // One fiber per run between edges, the first from the start and
        // the last to the end, each placed on a worker of its own
        // rather than this worker's ring, so they run at once instead
        // of as they are stolen; each returns its pack's CREATEs.
        const snapshot_ts = self.snapshotTs();
        var group = try fiber.Group(?SSTableChanges).initCapacity(
            self.allocator,
            edges.len + 1,
        );
        defer group.deinit();
        // Joined on every path, since a partition reads this frame.
        defer for (group.wait()) |r_opt| {
            var r = r_opt orelse continue;
            r.deinit(self.allocator);
        };
        var lo = Key.inf;
        for (edges, 0..) |hi, i| {
            try group.spawn(
                .{ .name = "flush", .worker_id = @intCast(i % 256) },
                flushPartition,
                .{ self, lists, lo, hi, snapshot_ts, opts },
            );
            lo = hi;
        }
        try group.spawn(
            .{ .name = "flush", .worker_id = @intCast(edges.len % 256) },
            flushPartition,
            .{ self, lists, lo, Key.inf, snapshot_ts, opts },
        );
        const results = group.wait();

        // The names' durability barrier: every put above is synced.
        try self.store.sync();

        var changes: SSTableChanges = .empty;
        errdefer changes.deinit(self.allocator);
        var failed = false;
        for (results) |r_opt| {
            const r = r_opt orelse {
                failed = true;
                continue;
            };
            try changes.appendSlice(self.allocator, r.items);
        }
        if (failed) return error.FlushFailed;

        if (srcs.len > 1) log.info(
            "buildFlush: {d} memtables up to id={d} into {d} table(s) " ++
                "on {d} fiber(s) in {d} ms",
            .{
                srcs.len,
                newest_id,
                changes.items.len,
                edges.len + 1,
                utils.coarseMs() - t0,
            },
        );
        return .{ .changes = changes, .newest_memtable_id = newest_id };
    }

    /// Where a flush over `lists` is cut for `n` fibers: up to `n - 1`
    /// ascending table edges dividing the written keys about evenly,
    /// sampled from the fullest memtable's towers and each moved to
    /// the left edge of the table it fell in, so a tree's keys are one
    /// fiber's. Fewer when samples share a table.
    fn tableEdges(self: *Forest, lists: []const *SkipList, n: usize) ![]Key {
        var fullest = lists[0];
        for (lists[1..]) |list| {
            if (list.memoryUsage() > fullest.memoryUsage()) fullest = list;
        }
        const sampled = try fullest.splitKeys(self.allocator, n);
        defer self.allocator.free(sampled);

        var edges: std.ArrayList(Key) = .empty;
        errdefer edges.deinit(self.allocator);
        for (sampled) |key| {
            const edge = Key.tableLeft(key.tableKey());
            if (edges.getLastOrNull()) |last| {
                if (last.eq(edge)) continue;
            }
            try edges.append(self.allocator, edge);
        }
        return edges.toOwnedSlice(self.allocator);
    }

    /// One cut of `buildFlush` on its own fiber: `[lo, hi)` of the
    /// memtables merged into one L0 table per tree met, in a pack of
    /// its own. Null when it failed, logged here: a fiber's return
    /// carries no error.
    fn flushPartition(
        self: *Forest,
        lists: []const *SkipList,
        lo: Key,
        hi: Key,
        snapshot_ts: u64,
        opts: _config.Config,
    ) ?SSTableChanges {
        return self.flushPartition_(
            lists,
            lo,
            hi,
            snapshot_ts,
            opts,
        ) catch |err| {
            log.err("buildFlush: a cut failed: {s}", .{@errorName(err)});
            return null;
        };
    }

    fn flushPartition_(
        self: *Forest,
        lists: []const *SkipList,
        lo: Key,
        hi: Key,
        snapshot_ts: u64,
        opts: _config.Config,
    ) !SSTableChanges {
        // One merge over the memtables within `[lo, hi)`: an item is one
        // key with every version of it across all of them, newest
        // first. The merge takes the iterators over once it is made.
        const srcs = try self.allocator.alloc(_mitr.Iterator, lists.len);
        defer self.allocator.free(srcs);
        var made: usize = 0;
        errdefer for (srcs[0..made]) |*it| it.deinit();
        for (lists, srcs) |list, *it| {
            it.* = .{ .skiplist = try _skl.Iterator.init(
                self.allocator,
                list,
                .{},
                .forward,
            ) };
            made += 1;
        }
        var iter = try _mitr.MergeIterator.init(
            self.allocator,
            srcs,
            .forward,
        );
        made = 0;
        defer iter.deinit();
        try iter.seekRange(lo, hi);

        // One pack for the cut, cutting files at the table size, and
        // one Emitter per tree in the order the trees are met. The
        // merge is sorted and a tree covers a contiguous key range of
        // one table, so a tree's keys arrive as one run: the emitter
        // serves until a key falls outside its tree, then its table
        // goes into the pack and the emitter goes, and a tree is never
        // met twice. An item is one key with every version of it,
        // newest first, which is the order the emitter wants. At L0 an
        // emitter writes one table, whatever it weighs, and folds only
        // the roaring delta chains the flushed memtables hold whole. A
        // finished file goes out on a fiber of its own, overlapping
        // the walk after it.
        var pack = try _emitter.PackObject.init(
            &self.ground,
            0,
            opts.table_bytes,
        );
        defer pack.deinit();

        var cur: ?Emitter = null;
        defer if (cur) |*em| {
            em.deinit();
            em.tree.release();
        };

        while (iter.itemRef()) |item| {
            if (cur == null or !cur.?.tree.covers(item.key)) {
                // On a new tree: the one before is done.
                if (cur) |*em| {
                    try em.flush();
                    em.deinit();
                    em.tree.release();
                    cur = null;
                }
                if (self.treeOf(item.key)) |tree| {
                    errdefer tree.release();
                    cur = try Emitter.init(tree, 0, snapshot_ts, &pack);
                }
            }
            // No tree for the key (its namespace is gone): dropped.
            if (cur) |*em| try em.push(item);
            try iter.next();
            // The walk is every frozen memtable, 200 ms and more under
            // four writers, on a worker sessions are dealt to.
            try fiber.ctx().meter();
        }
        if (cur) |*em| {
            try em.flush();
            em.deinit();
            em.tree.release();
            cur = null;
        }
        return pack.finish();
    }

    /// The tree owning `key`, with a ref, or null when no tree does,
    /// a dropped table's included.
    fn treeOf(self: *Forest, key: Key) ?*Tree {
        const trees = self.getTable(key.tableKey()) orelse return null;
        return trees.getTreeByKey(key) catch null;
    }

    /// Build BOTTOM-level SSTs for (`ns`, `table_id`) from
    /// caller-supplied items — sorted ascending, one version per key —
    /// write + sync them, and return the manifest changes to propose
    /// (CREATEs, cmd .index_backfill). CREATE INDEX's online backfill
    /// pours its per-key roaring states through here: those states
    /// are by construction the OLDEST data the tree will ever hold
    /// (every posting delta commits after the backfill snapshot), so
    /// the bottom level is the one placement that keeps the
    /// level-ordering invariant against everything above.
    /// Tree.applyBackfill enforces the matching sorted-run condition
    /// (the bottom level must still be empty at install).
    ///
    /// Output splits at the bottom level's target size, so a huge
    /// backfill lands as several legit tables rather than one giant
    /// one; items are single-version keys, so any split point is
    /// safe, and the files are disjoint + sorted — a valid sorted
    /// run. Writes+syncs run in a fiber group, one per output file,
    /// like buildFlush; files reach followers exactly like
    /// flush/compaction outputs (uploaded to the shared remote store
    /// before propose; apply downloads what's missing). The caller
    /// guarantees the table is un-split —
    /// one tree — which holds for a freshly created index table
    /// under ddl_mu (splits never touch an empty tree). `changes` is
    /// allocated from `allocator` and caller-owned.
    pub fn buildBottomTable(
        self: *Forest,
        allocator: std.mem.Allocator,
        table_key: TableKey,
        items: []const Item,
    ) !std.ArrayList(_manifest.SSTableChange) {
        var changes: std.ArrayList(_manifest.SSTableChange) = .empty;
        errdefer changes.deinit(allocator);
        if (items.len == 0) return changes;

        // One emitter at the bottom level: tables cut at `table_bytes`,
        // a file each, and every item kept, a single state above the
        // horizon.
        const bottom: usize = self.live.cur().max_levels - 1;
        const tree = try self.singleTree(table_key);
        defer tree.release();

        var pack = try _emitter.PackObject.init(&self.ground, bottom, 0);
        defer pack.deinit();
        var em = try Emitter.init(tree, bottom, self.snapshotTs(), &pack);
        defer em.deinit();

        for (items) |*item| try em.push(item);

        try em.flush();
        var created = try pack.finish();
        defer created.deinit(self.allocator);
        try changes.appendSlice(allocator, created.items);

        try self.store.sync();
        return changes;
    }

    /// Whether every CREATE in `changes` is now a table of `table_key`'s
    /// bottom level — CREATE INDEX's post-install verification.
    /// applyBackfill skips, deterministically on every node, when the
    /// bottom level was not empty; a table count cannot tell a skip
    /// from an install (either way the level is non-empty after), so
    /// the proposed sst ids are looked for by name.
    pub fn bottomLevelHas(
        self: *Forest,
        table_key: TableKey,
        changes: []const _manifest.SSTableChange,
    ) !bool {
        // The proposed ids as a set (a few files), built before the
        // tree lock; then one pass over the level counting the ones it
        // holds. Ids are unique on both sides, so a full count means
        // every file is present.
        var wanted = try zroar.Bitmap.init(self.allocator);
        defer wanted.deinit();
        for (changes) |c| _ = try wanted.set(c.sst_id);

        const tree = try self.singleTree(table_key);
        defer tree.release();
        const held = tree.mu.hold(.shared, @src());
        defer held.release();
        var found: usize = 0;
        for (tree.levels[tree.levels.len - 1].entries(held)) |e| {
            if (wanted.contains(e.id)) found += 1;
        }
        return found == changes.len;
    }

    /// The ONE tree of an un-split table — backfill's addressing mode:
    /// a freshly created index table cannot have split (splits never
    /// touch an empty tree, and ddl_mu serializes DDL against drops).
    /// Returned with a ref; the caller releases it.
    fn singleTree(self: *Forest, table_key: TableKey) !*Tree {
        const trees = self.getTable(table_key) orelse
            return error.TreeNotFound;
        const held = trees.mu.hold(.shared, @src());
        defer held.release();
        const listed = trees.list(held);
        std.debug.assert(listed.len == 1);
        return TableTrees.retain(listed[0]).?;
    }

    /// A compaction entry was applied. Counted for its namespace when
    /// it wrote a table: a move lists a file it also unlists.
    pub fn noteCompaction(
        self: *Forest,
        changes: []const _manifest.SSTableChange,
    ) !void {
        for (changes) |c| {
            if (c.op != .create) continue;
            if (Tree.deletedIn(changes, c.sst_id)) continue;
            const so_far = self.compactions.get(c.namespace_id) orelse 0;
            return self.compactions.put(c.namespace_id, so_far + 1);
        }
    }

    /// Compactions of `namespace` that wrote a table since the open.
    pub fn compactionsIn(self: *Forest, namespace: u64) u64 {
        return self.compactions.get(namespace) orelse 0;
    }

    /// Puts first in a built flush the tables of trees that are still
    /// there, in their order, and returns how many: the rest are of
    /// trees dropped while it was built. The engine's executor calls
    /// this and proposes only the first ones, so each tree is there at
    /// the apply. No entry names the rest.
    pub fn keepListed(
        self: *Forest,
        changes: []_manifest.SSTableChange,
    ) usize {
        var kept: usize = 0;
        for (changes, 0..) |c, idx| {
            if (!self.hasTree(c.namespace_id, c.tree_id)) continue;
            std.mem.swap(
                _manifest.SSTableChange,
                &changes[kept],
                &changes[idx],
            );
            kept += 1;
        }
        return kept;
    }

    /// Deletes the files `changes` creates that the manifest does not
    /// know. For a change no log entry names: refused at propose, or
    /// taken out of one. A file the manifest lists or has retired
    /// stays: a move creates its table's own file one level down, and
    /// a restart from before the drop's snapshot opens it again. A
    /// file that does not delete is left to the orphan scan.
    pub fn removeUnlisted(
        self: *Forest,
        changes: []const _manifest.SSTableChange,
    ) !void {
        var removed: usize = 0;
        for (changes) |c| {
            if (c.op != .create) continue;
            if (self.ground.manifest.knowsFile(c.sst_id)) continue;

            const name = try sstName(self.allocator, c.sst_id);
            defer self.allocator.free(name);
            const deleted = self.removeFile(name, c.sst_id) catch |err| {
                log.warn(
                    "removeUnlisted: delete {s}: {s}",
                    .{ name, @errorName(err) },
                );
                continue;
            };
            if (deleted) removed += 1;
        }
        if (removed > 0) log.info(
            "removeUnlisted: deleted {d} SST(s) no entry names",
            .{removed},
        );
    }

    /// applyFlush is Phase B: commits the manifest changes from a memtable
    /// flush and updates in-memory levels. Called on all nodes after Raft
    /// commit. Also removes the flushed memtable from the immutable list.
    pub fn applyFlush(
        self: *Forest,
        index: u64,
        changes: []const _manifest.SSTableChange,
        memtable_id: u64,
    ) !void {
        // Load all new L0 tables through the cache: hits, as a rule,
        // since the announce opened them on every node before the
        // proposal (`Engine.announceNewFiles`). This is the step that
        // can fail (I/O), so it runs before any state changes: a retry
        // of the entry then starts from a clean manifest and clean
        // levels.
        var needed: std.ArrayList(_tree.TableNeed) = .empty;
        defer needed.deinit(self.allocator);
        for (changes) |c| {
            std.debug.assert(c.op == .create); // flush only creates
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
        try self.ground.cache.loadTables(needed.items);
        defer TableCache.decrRefs(needed.items);

        // Manifest and levels change together, both in memory; the entry
        // itself is already durable in the raft log.
        if (changes.len > 0) {
            try self.ground.manifest.commit(index, changes, &.{});
        }

        // Install each loaded table into its tree's level, and the
        // tree's compaction verdict under the same hold: a flush lists
        // one table per tree, so every tree here has a new L0 table.
        // `changes` and `needed` were built in the same order, so they
        // zip. A flush over 40,000 tenants' trees is 40,000 of these on
        // the apply fiber, as one step until the meter: the WAL
        // writer's completion on that worker waited 1.3 s for it. The
        // tables are listed in the manifest already, so an install seen
        // half way is what any reader sees meanwhile.
        var bytes: u64 = 0;
        for (changes, needed.items) |c, n| {
            std.debug.assert(c.sst_id == n.id);
            const tree = self.getTree(
                c.namespace_id,
                c.tree_id,
            ) orelse continue;
            defer tree.release();
            {
                const held = tree.mu.hold(.exclusive, @src());
                defer held.release();
                // A flush output is a new file, so the applying entry's
                // index is exactly what the manifest just stored for it.
                try tree.levels[c.level].addEntry(held, n.id, index, n.table.?);
                try tree.markStatsStale(held);
                try tree.updateCompactCandidate_(held);
            }
            bytes += n.table.?.fileSize();
            try fiber.ctx().meter();
        }
        _metrics.g().flushes.incrBy(@intCast(changes.len));
        try _metrics.g().bytes_written.incrBy(.{ .source = "flush" }, bytes);

        // Remove the flushed memtable from local immutables IF it's there.
        // During recovery replay, the memtable's `newMemtable` proposal may
        // have been below snap.index and compacted; in that case immutables
        // either is empty or contains a *later* memtable. The SST install
        // above handles the data side; nothing local to remove.
        self.memtables.popOldestIfMatches(memtable_id);
    }

    /// Compact finds the tree with the highest compaction score and runs one
    /// compaction on it. Returns true if a compaction was executed, false if
    /// no tree needs compaction.
    /// An identity, not an object: which tree, and what its candidate said.
    /// The tree whose candidate scores highest across the forest, by
    /// key: the proposer resolves it by id (`getTree`) and takes its job
    /// (`Tree.reserveJob`); by then a split or drop may have retired the
    /// object the score came from, or an install changed what it wants,
    /// and the job taken is whatever the tree wants then. A key can also
    /// travel to a peer; a pointer cannot.
    pub fn bestTreeToCompact(self: *Forest) ?TreeKey {
        return self.ground.compact_queue.best();
    }

    /// Check if the current memtable should be frozen.
    /// Largest L0 table count among the trees that own data for this
    /// namespace. Used by the write-path backpressure in the engine so a
    /// hot namespace's bloated L0 throttles only its own writers, not
    /// every namespace on the node. After a tree split, a namespace can
    /// own multiple trees; we take the worst of them. Returns 0 if the
    /// The most L0 tables in any tree these marshaled keys land in: what
    /// a write of them waits on (`Engine.applyWriteBackpressure`). Only
    /// those trees: a backlog in one table's tail tree must not slow
    /// writes to another table, or to the same table's other trees. A
    /// key with no tree (a table not yet created) counts as 0; the
    /// apply will drop it.
    pub fn maxL0TableCountForKeys(self: *Forest, keys: []const String) u32 {
        var max_count: u32 = 0;
        // Consecutive keys of one batch mostly share a tree (rows are
        // keyed by increasing egids); skip the lookup when they do.
        // The table is compared too: a tree's range is unbounded at a
        // table's edge, so it would hold a later table's keys as well.
        var last: ?*Tree = null;
        var last_table: TableKey = undefined;
        defer if (last) |t| t.release();

        for (keys) |raw| {
            const key = Key.init(raw);
            const table_key = key.tableKey();
            if (last) |ltree| {
                if (std.meta.eql(last_table, table_key) and
                    ltree.key_range.contains(key)) continue;
                ltree.release();
                last = null;
            }
            const trees = self.getTable(table_key) orelse continue;
            const tree = (trees.getTreeByKey(key) catch null) orelse
                continue;
            last = tree;
            last_table = table_key;
            const n: u32 = @intCast(tree.numTablesAt(0));
            if (n > max_count) max_count = n;
        }
        return max_count;
    }

    pub fn shouldFreeze(self: *Forest) bool {
        return self.memtables.memoryUsage() >= self.live.cur().table_bytes;
    }

    /// Check if there are frozen memtables waiting to be flushed.
    pub fn hasFrozenMemtables(self: *Forest) bool {
        const oldest = self.memtables.peekOldest() orelse return false;
        oldest.release();
        return true;
    }

    /// Open SSTs from the store into the table cache, ahead of the
    /// manifest entry that lists them (the announce prefetch). Misses
    /// open concurrently; a hit costs nothing, so a retry after a
    /// partial failure only opens what is still missing.
    pub fn prefetch(self: *Forest, needed: []_tree.TableNeed) !void {
        try self.ground.cache.loadTables(needed);
        TableCache.decrRefs(needed);
    }

    /// Let go of every table the manifest unlisted since the last call:
    /// the table cache drops its entry and its ref. Run after each
    /// manifest apply: a compaction's inputs are dead for readers the
    /// moment the apply removes them from the level, so this is usually
    /// the last ref, and the table frees itself, blocks in the block
    /// cache included. A reader or compaction that pinned such a table
    /// before the apply holds its own ref and keeps the open `Table`
    /// until it releases. A flush packs one table per tree into a file,
    /// so a table goes when its own tree merges it away while the file
    /// stays open for the others; the file's handle and the disk chunk
    /// cache's pages go with its last table — not when the table
    /// closes, which a shutdown also does. The files themselves wait
    /// for `deleteFiles`.
    pub fn evictTables(self: *Forest) !void {
        const gone = try self.ground.manifest.takeToEvict();
        defer self.allocator.free(gone);

        for (gone) |e| {
            self.ground.cache.evictTable(e.sst_id, e.offset);
            if (!e.last) continue;

            const name = try sstName(self.allocator, e.sst_id);
            defer self.allocator.free(name);
            self.store.forget(name);
        }
        if (gone.len > 0) log.debug(
            "evictTables: evicted {d} unlisted table(s)",
            .{gone.len},
        );
    }

    /// Unlink the SST files this node no longer needs: every file retired
    /// at a log index at or below `snapshot_index`. A restart restores the
    /// manifest of the durable snapshot at index I and replays the entries
    /// above I, opening every file that manifest lists and every file an
    /// entry above I creates — so a file whose last listing went away at
    /// index K is needed by no future restart once I >= K. Local rule,
    /// local inputs: every node sweeps its own copies off its own snapshot
    /// index.
    pub fn deleteFiles(self: *Forest, snapshot_index: u64) !void {
        const to_delete = try self.ground.manifest.takeToDelete(
            self.allocator,
            snapshot_index,
        );
        defer self.allocator.free(to_delete);
        if (to_delete.len == 0) return;

        for (to_delete) |r| {
            // The table cache let go of the file when the manifest
            // unlisted it (`evictTables`); only the object is left.
            const name = try sstName(self.allocator, r.sst_id);
            defer self.allocator.free(name);
            self.store.delete(name) catch |err| switch (err) {
                // Already gone — removeOrphans took it, or a previous
                // sweep did and the process restarted mid-way.
                error.FileNotFound => {},
                else => {
                    log.warn(
                        "deleteFiles: delete {s}: {s}",
                        .{ name, @errorName(err) },
                    );
                    continue;
                },
            };
        }
        log.info(
            "deleteFiles: deleted {d} SST(s) retired at or below " ++
                "snapshot index {d}",
            .{ to_delete.len, snapshot_index },
        );
    }

    /// List the store and keep in `unknowns` every SST-shaped object the
    /// manifest does not know and every snapshot manifest object
    /// (zdb/snapshot.zig) other than `snapshot_object`, the installed
    /// snapshot's, 0 for none. One found by an earlier pass keeps the
    /// moment it was first found, a new one gets `now_ms`, and one
    /// that is gone or known by now is dropped.
    ///
    /// Unknown is not yet orphan: a table still being written, or
    /// written and not yet proposed, is in no manifest either, and a
    /// snapshot whose proposal is in flight is not the installed one.
    /// `removeOrphans` takes what stayed unknown for long enough.
    ///
    /// An object's age is how long this node has found it, on the
    /// clock the caller reads `now_ms` from. The store's stamp on it
    /// is not read: a store whose clock steps back stamps a table
    /// still being written as an old one, and so does a node's own
    /// disk when its wall clock does. It also saves a stat for each.
    pub fn findUnknowns(
        self: *Forest,
        unknowns: *Unknowns,
        now_ms: i64,
        snapshot_object: u64,
    ) !void {
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        const arloc = arena.allocator();

        var found: Unknowns = .{};
        errdefer found.deinit(self.allocator);

        const entries = try self.store.list(arloc, .names);
        for (entries) |entry| {
            const id = _snapshot.parseName(entry.name) orelse continue;
            if (id == snapshot_object) continue;

            const object: Unknowns.Object = .{ .kind = .snapshot, .id = id };
            try found.keep(self.allocator, unknowns, object, now_ms);
        }
        for (try self.ground.manifest.unknownFiles(arloc, entries)) |id| {
            const object: Unknowns.Object = .{ .kind = .sst, .id = id };
            try found.keep(self.allocator, unknowns, object, now_ms);
        }

        unknowns.deinit(self.allocator);
        unknowns.* = found;
    }

    /// Delete every object in `unknowns` first found at or before
    /// `seen_by_ms` that is unknown still: an SST the manifest does
    /// not list, and every snapshot manifest object left in it.
    ///
    /// The caller has applied every entry committed since
    /// `findUnknowns` filled `unknowns`, and has taken out the object
    /// of a snapshot installed since (`Engine.removeOrphans`), so a
    /// file some entry names is known here. One being written is in no
    /// entry yet: the time from `seen_by_ms` to now has to exceed a
    /// compaction's window from its first output write to its
    /// proposal, and a snapshot's from its object to its proposal.
    ///
    /// It catches three kinds of leftovers: files retired at or below the
    /// snapshot index before a crash (the `to_delete` map is not persisted, so
    /// `deleteFiles` will never hear of them again), partial files from a
    /// crash between writing an SST and proposing its manifest change, and
    /// a snapshot's manifest object that a crash or a lost proposal
    /// left: the leader deletes the one before as the next installs.
    pub fn removeOrphans(
        self: *Forest,
        unknowns: *const Unknowns,
        seen_by_ms: i64,
    ) !void {
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        defer arena.deinit();
        const arloc = arena.allocator();

        var ssts: usize = 0;
        var snapshots: usize = 0;
        var it = unknowns.first_seen_ms.iterator();
        while (it.next()) |kv| {
            if (kv.value_ptr.* > seen_by_ms) continue;

            const id = kv.key_ptr.id;
            switch (kv.key_ptr.kind) {
                .sst => {
                    if (self.ground.manifest.knowsFile(id)) continue;

                    const name = try sstName(arloc, id);
                    const deleted = self.removeFile(name, id) catch |err| {
                        log.warn(
                            "removeOrphans: delete {s}: {s}",
                            .{ name, @errorName(err) },
                        );
                        continue;
                    };
                    if (deleted) ssts += 1;
                },
                .snapshot => {
                    const name = try _snapshot.objectName(arloc, id);
                    self.store.delete(name) catch |err| switch (err) {
                        // Gone since the listing: someone else's delete.
                        error.FileNotFound => continue,
                        else => {
                            log.warn(
                                "removeOrphans: delete {s}: {s}",
                                .{ name, @errorName(err) },
                            );
                            continue;
                        },
                    };
                    snapshots += 1;
                },
            }
        }
        if (ssts + snapshots > 0) log.info(
            "removeOrphans: deleted {d} SST(s) and {d} snapshot " ++
                "object(s) of {d} unknown",
            .{ ssts, snapshots, unknowns.first_seen_ms.count() },
        );
    }

    /// Deletes `id`'s file, `name`, which the manifest does not know.
    /// Its table cache entry goes first: a table pre-opened for a create
    /// that never applied would keep its blocks until the process exits.
    /// False when the file was gone already.
    fn removeFile(self: *Forest, name: String, id: u64) !bool {
        self.ground.cache.evict(id);
        self.store.delete(name) catch |err| switch (err) {
            error.FileNotFound => return false,
            else => return err,
        };
        return true;
    }

    // -----------------------------------------
    // All the funcs using tables
    // -----------------------------------------

    /// True iff the namespace has been created (its default table exists).
    /// Used by the leader to reject mutations destined for unknown
    /// namespaces — those would otherwise pile up in immutable memtables
    /// since `buildFlush` silently drops items whose namespace has no
    /// route.
    pub fn hasNamespace(self: *Forest, namespace_id: u64) bool {
        // A namespace exists iff its default table (table_id 0) has trees —
        // ns_create always installs it, drop_ns removes them.
        return self.hasTable(.{ .namespace = namespace_id, .table_id = 0 });
    }

    /// Recompute the stats of up to `limit` trees an install left
    /// behind (`Tree.markStatsStale`), returning how many, and after
    /// each tree the stats of its table, which are its trees' merged.
    /// The engine's stats loop calls it until it returns 0; a test
    /// calls it before reading figures a flush or compaction changed. A
    /// tree dropped since it was posted is skipped; one whose refresh
    /// fails is posted again.
    pub fn refreshStaleStats(self: *Forest, limit: usize) !usize {
        var done: usize = 0;
        while (done < limit) {
            const key = self.ground.stale_stats.take() orelse break;
            const tree = self.getTree(key.namespace, key.tree_id) orelse
                continue;
            defer tree.release();
            tree.refreshStats() catch |err| {
                try self.ground.stale_stats.post(key);
                return err;
            };
            self.refreshTableStats(.{
                .namespace = tree.namespace,
                .table_id = tree.tableId(),
            }) catch |err| {
                try self.ground.stale_stats.post(key);
                return err;
            };
            done += 1;
            // A tree is a block of work, every SST's record merged, not
            // a unit of one.
            try fiber.ctx().maybeYield();
        }
        return done;
    }

    /// Re-derive a table's statistics from its trees' caches, after one
    /// of them changed: one tree until the table splits, so a copy most
    /// of the time. The trees are read with refs and no table hold, as
    /// `tableTrees` reads them.
    fn refreshTableStats(self: *Forest, table_key: TableKey) !void {
        const table = self.getTable(table_key) orelse return;
        var arena = std.heap.ArenaAllocator.init(self.allocator);
        errdefer arena.deinit();
        const arloc = arena.allocator();

        const trees = try self.tableTrees(arloc, table_key);
        defer for (trees) |tree| tree.release();

        var parts: std.ArrayList(_buffers.MergedStatsStruct) = .empty;
        for (trees) |tree| try parts.append(arloc, try tree.getStats(arloc));
        const merged = try _table.stats.mergeTrees(arloc, parts.items);
        table.setStats(arena, merged);
    }

    /// The table's statistics (`buffers.MergedStats`) as of the last
    /// refresh of any of its trees, on `arloc`; null for a table this
    /// node holds no tree of. Empty, with no `sst` record, until the
    /// first refresh.
    pub fn tableStats(
        self: *Forest,
        arloc: std.mem.Allocator,
        table_key: TableKey,
    ) !?_buffers.MergedStatsStruct {
        const table = self.getTable(table_key) orelse return null;
        return table.getStats(arloc);
    }

    /// Every tree of `table_key` (one until it splits), each with a ref
    /// the caller releases, in a slice on `allocator`: the list is read
    /// under the table's hold and the trees after it, so no tree is
    /// read under the table's lock. Empty for a table this node does
    /// not hold or has dropped.
    fn tableTrees(
        self: *Forest,
        allocator: std.mem.Allocator,
        table_key: TableKey,
    ) ![]*Tree {
        const trees = self.getTable(table_key) orelse return &.{};
        const held = trees.mu.hold(.shared, @src());
        defer held.release();
        const out = try allocator.dupe(*Tree, trees.list(held));
        for (out) |tree| tree.acquire();
        return out;
    }

    /// Register the layer above's statistics sink (table/stats.zig
    /// `Sink`) for every table built from here on. Once, at startup,
    /// before the first flush or compaction; the sink's owner outlives
    /// the forest's jobs, so there is no unregister.
    pub fn setStatsSink(self: *Forest, sink: _table.stats.Sink) void {
        self.ground.stats_sink = sink;
    }

    /// Get a tree by its global identity (namespace + namespace-local
    /// tree_id): find the table (high 32 bits of tree_id), scan its trees.
    /// Returned with a ref for the caller — `tree.release()` when done.
    pub fn getTree(self: *Forest, namespace_id: u64, tree_id: u64) ?*Tree {
        const trees = self.getTable(.{
            .namespace = namespace_id,
            .table_id = treeTableId(tree_id),
        }) orelse return null;
        return trees.getTreeById(tree_id);
    }

    /// True iff the tree is currently listed (idempotency checks).
    pub fn hasTree(self: *Forest, namespace_id: u64, tree_id: u64) bool {
        const trees = self.getTable(.{
            .namespace = namespace_id,
            .table_id = treeTableId(tree_id),
        }) orelse return false;
        const held = trees.mu.hold(.shared, @src());
        defer held.release();
        return trees.byId(held, tree_id) != null;
    }

    /// Derive the next free tree_id for a (namespace, table_id) table:
    /// (table_id << 32) | (max_existing_split_id + 1), or split 0 when the
    /// table has no trees yet. Replaces the old global next_tree_id counter —
    /// the id is a pure function of the table's current trees, so every node
    /// derives the same value and there is nothing to recover on leader change.
    /// Reads the table's list under its own lock. A proposer's derivation
    /// can still race a publish already in flight — they are a raft round
    /// trip apart, which no local lock covers — and the apply-side
    /// `hasTree` check absorbs the duplicate.
    pub fn nextTreeId(self: *Forest, table_key: TableKey) u64 {
        // The table's first tree_id.
        var max_tree_id: u64 = makeTreeId(table_key.table_id, 0);
        if (self.getTable(table_key)) |trees| {
            const held = trees.mu.hold(.shared, @src());
            defer held.release();
            for (trees.list(held)) |e| {
                max_tree_id = @max(max_tree_id, e.tree_id + 1);
            }
        }
        return max_tree_id;
    }

    /// Route to a table's trees by its `{namespace, table_id}` identity.
    /// Returns null if the table was never created. No lock: the map guards
    /// itself and a TableTrees is never freed, so the pointer stays good —
    /// though a dropped table's is empty (`hasTrees`).
    pub fn getTable(self: *Forest, table_key: TableKey) ?*TableTrees {
        return self.tables.get(table_key);
    }

    /// True iff a table exists for (namespace, table_id), i.e. has trees.
    /// Used by catalog bootstrap to make create_tree idempotent across
    /// restarts.
    pub fn hasTable(self: *Forest, table_key: TableKey) bool {
        const trees = self.getTable(table_key) orelse return false;
        return trees.hasTrees();
    }

    pub fn getOrCreateTable(
        self: *Forest,
        table_key: TableKey,
    ) !*TableTrees {
        if (self.tables.get(table_key)) |trees| return trees;

        const fresh = try self.allocator.create(TableTrees);
        errdefer self.allocator.destroy(fresh);
        fresh.* = TableTrees.init(self.allocator);
        const stored = try self.tables.getOrPut(table_key, fresh);
        if (stored != fresh) {
            fresh.deinit();
            self.allocator.destroy(fresh);
        }
        return stored;
    }
};
