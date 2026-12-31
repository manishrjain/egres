// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const log = std.log.scoped(.manifest);
const _zen = @import("buffers.gen.zig");
const Key = @import("kv.zig").Key;
const KeyRange = @import("kv.zig").KeyRange;
const TreeKey = @import("kv.zig").TreeKey;
const TableKey = @import("kv.zig").TableKey;
const treeTableId = @import("kv.zig").treeTableId;
const treeSplitId = @import("kv.zig").treeSplitId;
const makeTreeId = @import("kv.zig").makeTreeId;
const fiber = @import("zfiber");
const utils = @import("utils");
const vfs = @import("vfs");
pub const Extent = @import("table/index.zig").Extent;
const String = utils.String;

/// The manifest lock. Shared for the name lookups on the query path and
/// the copy-out readers, exclusive for the apply path's commits.
pub const Lock = fiber.RWMutex(.tracked);

// -------------------------------------------------------------------------
// Error set
// -------------------------------------------------------------------------

pub const ManifestError = error{
    TreeNotFound,
};

// -------------------------------------------------------------------------
// State types
// -------------------------------------------------------------------------

pub const LevelState = struct {
    /// The files listed at this level, each with the extent of the
    /// table the tree reads in it: a flush packs many trees' tables
    /// into one file, so the extent is the listing's, not the file's.
    tables: std.AutoArrayHashMapUnmanaged(u64, Extent) = .empty,
};

/// What the manifest knows about one SST file, independent of which trees
/// list it.
pub const SstInfo = struct {
    /// Log index of the entry that first listed this id. L0 recency comes
    /// from this, not from the id: ids are random, log indexes are not.
    raft_index: u64,
    /// How many (tree, level) listings name this id. A split hands the
    /// same file to a second tree, and a flush lists one file from
    /// every tree it packed, so one file is listed many times; the
    /// record dies when the last listing goes.
    refs: u32,
    /// The listings per table in the file, by the table's offset:
    /// `refs` summed by table. A table whose count reaches zero leaves
    /// the table cache (`to_evict`) while the file lives on for the
    /// trees still reading theirs, so a packed file does not keep
    /// every table a compaction merged away open until its last tree
    /// compacts too.
    table_refs: std.AutoArrayHashMapUnmanaged(u64, u32) = .empty,
};

pub const TreeState = struct {
    namespace_id: u64 = 0,
    // The SQL table is derived from the tree_id (Key.treeTableId), not
    // stored — the tree_id is the map key alongside namespace_id (Key.TreeKey).
    levels: std.ArrayList(LevelState),
    left: Key = Key.inf,
    right: Key = Key.inf,
    /// See `buffers.TreeKind`. Set at create, inherited by a split's new
    /// tree, kept by the snapshot manifest.
    kind: TreeKind = .none,
};

pub const TreeKind = _zen.TreeKindEnum;

/// table_ids 0–15 are reserved per namespace (0 = raw-KV / default table,
/// 1 = the namespace's SQL catalog, the rest for future system tables); user
/// tables start here. nextTableId floors every namespace's counter at this.
pub const first_table_id: u32 = 16;

/// The namespace's SQL catalog table (schema rows for its tables). Its tree
/// is created with the namespace itself (see forest.buildNsCreate).
pub const catalog_table_id: u32 = 1;

/// The namespace's SQL index catalog (one row per index). Like the catalog,
/// its tree is born with the namespace.
pub const index_catalog_table_id: u32 = 2;

/// Every tree a namespace is born with, by table_id: the default raw-KV
/// table plus the SQL catalogs. forest.buildNsCreate and the genesis
/// seeder both loop over this — extend the list to add a system tree.
pub const namespace_system_table_ids =
    [_]u32{ 0, catalog_table_id, index_catalog_table_id };

/// namespaces 1–15 are reserved for future engine use. User databases start
/// here. nextNamespace floors next_ns_id at this value.
pub const first_namespace: u64 = 16;

/// In-memory manifest state. Durability comes from the Raft log + periodic
/// snapshots — this struct is never persisted to its own file. `serialize`
/// produces the bytes that go into a Raft snapshot's `data` field;
/// `restoreFrom` is the inverse, used by recovery to install the manifest
/// before WAL replay.
///
/// The manifest also owns SST file lifetime: a file lives as long as some
/// tree lists it, and the entry that removes its last listing retires it
/// (see `to_delete`). `Forest.deleteFiles` unlinks a retired file once the
/// node's durable snapshot index has passed that entry's index.
pub const Manifest = struct {
    allocator: std.mem.Allocator,
    trees: std.AutoHashMap(TreeKey, TreeState),
    /// Per-SST records, keyed by sst_id. One entry per file any tree
    /// lists; guarded by `mu` like `trees`.
    ssts: std.AutoHashMap(u64, SstInfo),
    /// Files to delete from disk: every file that left the manifest,
    /// keyed by sst_id → the log index of the entry whose apply removed
    /// its last listing. `takeToDelete` hands them to
    /// `Forest.deleteFiles`, which unlinks each one once the node's
    /// durable snapshot index reaches that entry; until then a restart
    /// may replay an entry that opens the file again.
    ///
    /// Not persisted, and not part of `serialize`/`restoreFrom`: a snapshot
    /// manifest lists only live files, and recovery re-records every
    /// entry above the snapshot index because replay re-applies them.
    /// A record at or below the snapshot index is lost with the map, which
    /// is what `Forest.removeOrphans` cleans up at startup.
    to_delete: std.AutoArrayHashMapUnmanaged(u64, u64) = .empty,
    /// Tables to evict from memory: each whose last listing went since
    /// the last `takeToEvict`, in order. Written at the same point as
    /// `to_delete` (`decrSST`), for a different consumer: the forest
    /// drains it after every apply (`Forest.evictTables`) and drops the
    /// table's cache entry right away, and its blocks go with its last
    /// ref. Memory does not wait for the snapshot; the file does.
    /// Per-process, like `to_delete`; a draft manifest's list dies with
    /// the draft.
    to_evict: std.ArrayList(ToEvict),
    /// Per-namespace manifest state (see `Namespace`), snapshot-persisted and
    /// maintained by the apply paths on every node — so a re-elected leader
    /// never re-issues a table_id, and database-name resolution is native
    /// manifest state. A namespace with no entry allocates from
    /// `first_table_id`.
    namespaces: std.AutoHashMap(u64, Namespace),
    /// Reverse index for name → namespace resolution (per-connection hot
    /// path). Keys borrow the name strings owned by `namespaces`.
    names: std.StringHashMap(u64),
    /// Next-free namespace id (global). Same allocate-on-leader / advance-on-
    /// apply / snapshot-persist discipline as the per-namespace table_id
    /// counter, one level up.
    next_ns_id: u64 = first_namespace,
    mu: Lock = .{},

    pub const Namespace = struct {
        /// Next-free user table_id: the only authoritative source of
        /// table_id allocation — bumped on apply of every create
        /// (advanceTableId), reserved by the leader (nextTableId).
        next_table_id: u32 = first_table_id,
        /// Database name (SQL: CREATE DATABASE), owned by the map. Empty for
        /// unnamed namespaces (legacy admin KV path) — those never resolve
        /// by name.
        name: String = "",
        /// SQL table name → table_id for this namespace's tables. Keys are
        /// allocator-owned dupes. Registered on create_tree apply (the
        /// TreeChange carries the name), unregistered on drop_tree apply;
        /// freed wholesale by deinit.
        tables: std.StringArrayHashMapUnmanaged(u32) = .empty,

        /// Free the owned strings (database name + table-name keys) and the
        /// map. The caller removes `name` from the Manifest.names reverse
        /// index first — its key borrows the string freed here.
        pub fn deinit(self: *Namespace, allocator: std.mem.Allocator) void {
            if (self.name.len > 0) allocator.free(self.name);
            for (self.tables.keys()) |k| allocator.free(k);
            self.tables.deinit(allocator);
        }
    };

    pub fn init(allocator: std.mem.Allocator) Manifest {
        return .{
            .allocator = allocator,
            .trees = std.AutoHashMap(TreeKey, TreeState).init(allocator),
            .ssts = std.AutoHashMap(u64, SstInfo).init(allocator),
            .to_evict = .empty,
            .namespaces = std.AutoHashMap(u64, Namespace).init(allocator),
            .names = std.StringHashMap(u64).init(allocator),
        };
    }

    /// Reserve the next namespace id (leader path). Floors at
    /// `first_namespace`. Like table_ids, a burned id (failed propose) is never
    /// reused.
    pub fn nextNamespace(self: *Manifest) u64 {
        self.mu.lock(@src());
        defer self.mu.unlock();
        if (self.next_ns_id < first_namespace)
            self.next_ns_id = first_namespace;
        const id = self.next_ns_id;
        self.next_ns_id = id + 1;
        return id;
    }

    /// Raise the namespace counter past `namespace` (apply path, all nodes).
    /// Idempotent; never lowers it; floors at first_namespace.
    pub fn advanceNamespace(self: *Manifest, namespace: u64) void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        if (self.next_ns_id < first_namespace)
            self.next_ns_id = first_namespace;
        const next = namespace +| 1;
        if (next > self.next_ns_id) self.next_ns_id = next;
    }

    /// Reserve the next table_id for `namespace` (leader path). Floors at
    /// `first_table_id` for a namespace's first user table. The reserved id is
    /// only a hint until the create_tree commits — a burned id (failed propose)
    /// is never reused because advanceTableId only ever raises the counter.
    pub fn nextTableId(self: *Manifest, namespace: u64) !u32 {
        self.mu.lock(@src());
        defer self.mu.unlock();

        const slot = try self.namespaces.getOrPut(namespace);
        if (!slot.found_existing) slot.value_ptr.* = .{};

        // Hand out the current counter (never below the floor), reserve next.
        const id = @max(slot.value_ptr.next_table_id, first_table_id);
        slot.value_ptr.next_table_id = id + 1;
        return id;
    }

    /// Raise the table's namespace counter past its table_id (apply path,
    /// all nodes). Idempotent; never lowers it (so re-applying or applying
    /// a low system table leaves a higher user counter untouched). Floors
    /// at first_table_id.
    pub fn advanceTableId(
        self: *Manifest,
        table_key: TableKey,
    ) !void {
        self.mu.lock(@src());
        defer self.mu.unlock();

        const slot = try self.namespaces.getOrPut(table_key.namespace);
        if (!slot.found_existing) slot.value_ptr.* = .{};

        // Floor the current counter, then raise it past table_id; never lowers.
        const floor = @max(slot.value_ptr.next_table_id, first_table_id);
        slot.value_ptr.next_table_id = @max(floor, table_key.table_id +| 1);
    }

    /// Record `namespace`'s database name (ns_create apply path, all nodes).
    /// Idempotent for re-applies; an empty name (legacy unnamed namespace)
    /// records nothing. A name held by ANOTHER namespace is a build-side bug
    /// (uniqueness is checked before propose) — logged and skipped, never
    /// clobbered.
    pub fn registerNamespaceName(
        self: *Manifest,
        namespace: u64,
        name: String,
    ) !void {
        if (name.len == 0) return;

        self.mu.lock(@src());
        defer self.mu.unlock();

        if (self.names.get(name)) |owner| {
            if (owner != namespace)
                log.err(
                    "namespace name '{s}' already owned by ns={d}, not " ++
                        "renaming ns={d}",
                    .{ name, owner, namespace },
                );
            return;
        }
        const slot = try self.namespaces.getOrPut(namespace);
        if (!slot.found_existing) slot.value_ptr.* = .{};
        if (slot.value_ptr.name.len > 0) return; // re-apply; name is immutable

        const owned = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(owned);
        try self.names.put(owned, namespace);
        slot.value_ptr.name = owned;
    }

    /// Resolve a database name to its namespace.
    pub fn lookupNamespace(self: *Manifest, name: String) ?u64 {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        return self.names.get(name);
    }

    /// Record a table's name (create_tree apply path, all nodes). Idempotent
    /// for re-applies (same name → same table_id). A name held by a DIFFERENT
    /// table is a build-side bug (uniqueness is checked before propose) —
    /// logged and skipped, never clobbered. Empty name records nothing
    /// (system trees, splits).
    pub fn registerTableName(
        self: *Manifest,
        table_key: TableKey,
        name: String,
    ) !void {
        if (name.len == 0) return;

        self.mu.lock(@src());
        defer self.mu.unlock();

        const slot = try self.namespaces.getOrPut(table_key.namespace);
        if (!slot.found_existing) slot.value_ptr.* = .{};

        if (slot.value_ptr.tables.get(name)) |owner| {
            if (owner != table_key.table_id)
                log.err(
                    "table name '{s}' in ns={d} already owned by " ++
                        "table_id={d}, not renaming table_id={d}",
                    .{
                        name,
                        table_key.namespace,
                        owner,
                        table_key.table_id,
                    },
                );
            return;
        }
        const owned = try self.allocator.dupe(u8, name);
        errdefer self.allocator.free(owned);
        try slot.value_ptr.tables.put(
            self.allocator,
            owned,
            table_key.table_id,
        );
    }

    /// Resolve a table name to its table_id within a namespace (per-query
    /// hot path).
    pub fn lookupTable(
        self: *Manifest,
        namespace: u64,
        name: String,
    ) ?u32 {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        const ns = self.namespaces.getPtr(namespace) orelse return null;
        return ns.tables.get(name);
    }

    /// A table's name back from its id, duped with `alloc` under the
    /// lock: the map's own string goes when the table is dropped. Null
    /// = no such table. Walks the map, as dropTable does: a Table is
    /// loaded once per process, name resolution is the hot path.
    pub fn tableName(
        self: *Manifest,
        alloc: std.mem.Allocator,
        table_key: TableKey,
    ) !?[]u8 {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        const ns = self.namespaces.getPtr(table_key.namespace) orelse
            return null;
        var it = ns.tables.iterator();
        while (it.next()) |kv| {
            if (kv.value_ptr.* != table_key.table_id) continue;
            return try alloc.dupe(u8, kv.key_ptr.*);
        }
        return null;
    }

    /// Forget a table's manifest state — today just its name entry
    /// (drop_tree apply path, all nodes). Safe because table_ids are never
    /// reused; freeing the name is by design (DROP TABLE then CREATE TABLE
    /// of the same name works). Reverse lookup walks the map — drops are
    /// rare, name resolution is the hot path. Idempotent.
    pub fn dropTable(self: *Manifest, table_key: TableKey) void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        const ns = self.namespaces.getPtr(table_key.namespace) orelse return;
        for (ns.tables.keys(), ns.tables.values(), 0..) |owned, id, i| {
            if (id != table_key.table_id) continue;
            ns.tables.swapRemoveAt(i);
            self.allocator.free(owned);
            return;
        }
    }

    /// Forget `namespace`'s state — counter and names (drop_ns apply path).
    /// Safe because namespace ids are never reused: no later create can see
    /// the missing entry as a lowered floor, and freeing the names is by
    /// design (DROP DATABASE then CREATE DATABASE of the same name works).
    pub fn dropNamespace(self: *Manifest, namespace: u64) void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        if (self.namespaces.fetchRemove(namespace)) |kv| {
            if (kv.value.name.len > 0) _ = self.names.remove(kv.value.name);
            var v = kv.value;
            v.deinit(self.allocator);
        }
    }

    /// A tree's key range, duped into `alloc` under the manifest lock
    /// (`inf` set as `Tree.open` sets it: both bounds empty). `commit` on
    /// the apply loop rehashes `trees` and, on a delete or a range update,
    /// frees the very bytes a stored `TreeState` borrows — so a caller off
    /// that loop copies under the lock instead of holding a `TreeState`
    /// across its own work. Null if the tree is not listed.
    /// What the tree holds, null for a tree the manifest does not list.
    pub fn treeKind(self: *Manifest, key: TreeKey) ?TreeKind {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        const tree = self.trees.getPtr(key) orelse return null;
        return tree.kind;
    }

    pub fn treeRange(
        self: *Manifest,
        alloc: std.mem.Allocator,
        key: TreeKey,
    ) !?KeyRange {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        const tree = self.trees.getPtr(key) orelse return null;
        const range = KeyRange{ .left = tree.left, .right = tree.right };
        return try range.dupe(alloc);
    }

    /// Every listed tree's key — one namespace's when `namespace` is
    /// given — copied out under the lock. Caller frees the slice.
    pub fn treeKeys(
        self: *Manifest,
        alloc: std.mem.Allocator,
        namespace: ?u64,
    ) ![]TreeKey {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        var out: std.ArrayList(TreeKey) = .empty;
        errdefer out.deinit(alloc);
        var it = self.trees.keyIterator();
        while (it.next()) |tk| {
            if (namespace) |ns| if (tk.namespace != ns) continue;
            try out.append(alloc, tk.*);
        }
        return out.toOwnedSlice(alloc);
    }

    /// A fresh SST file id, drawn from the worker's PRNG
    /// (`fiber.random`): seeded by the OS in production, and by the run
    /// under a simulation, where two runs of one seed must name their
    /// files alike.
    ///
    /// Ids are unique by probability: with n ids in play the chance that
    /// any two of them collide is about n²/2⁶⁵, which stays negligible
    /// for any number of files a cluster can hold. Zero is skipped — it
    /// is the "no id" sentinel. A draw that hits an id the manifest
    /// already lists is redrawn, which makes a collision with a known id
    /// impossible rather than merely unlikely. Both sets are checked:
    /// `ssts` for a live file, `to_delete` for one whose file may still sit
    /// on disk under that name until the next sweep.
    pub fn newFileId(self: *Manifest) u64 {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();

        while (true) {
            const id = fiber.random().int(u64);

            if (id == 0 or self.ssts.contains(id)) continue;
            if (self.to_delete.contains(id)) continue;
            return id;
        }
    }

    /// Whether the manifest knows `id` at all — listed by some tree, or
    /// retired and awaiting its unlink. `Forest.removeOrphans` asks this of
    /// every SST-shaped name it finds in the store; anything unknown is
    /// not the manifest's file.
    pub fn knowsFile(self: *Manifest, id: u64) bool {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        return self.ssts.contains(id) or self.to_delete.contains(id);
    }

    /// The ids of the SST-named regular files in `entries` that the
    /// manifest does not know: neither listed by a tree nor retired and
    /// awaiting its unlink. Caller frees the slice.
    ///
    /// Takes a `.names` listing, no stat: a store holds hundreds of
    /// thousands of SSTs and nearly all of them are the manifest's, so
    /// the caller stats just the few ids this returns. One shared hold
    /// for the whole pass rather than a lock per name.
    ///
    /// Unknown is not yet orphan: a file some node is still writing, or
    /// has written but not yet proposed, is in no manifest either. The
    /// caller's cutoff (`Forest.removeOrphans`) decides that.
    pub fn unknownFiles(
        self: *Manifest,
        alloc: std.mem.Allocator,
        entries: []const vfs.ObjectInfo,
    ) ![]u64 {
        var out: std.ArrayList(u64) = .empty;
        errdefer out.deinit(alloc);

        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        for (entries) |entry| {
            const id = parseSstName(entry.name) orelse continue;
            if (self.ssts.contains(id) or self.to_delete.contains(id)) continue;
            try out.append(alloc, id);
        }
        return out.toOwnedSlice(alloc);
    }

    /// The file id in an SST filename (`<id:016x>.sst`), or null when the
    /// name is not one — a WAL segment, a lock file, anything else a
    /// directory holds. Those are never the manifest's files.
    fn parseSstName(name: String) ?u64 {
        const ext = ".sst";
        if (name.len != 16 + ext.len) return null;
        if (!std.mem.endsWith(u8, name, ext)) return null;
        return std.fmt.parseInt(u64, name[0..16], 16) catch null;
    }

    /// One retired file: its id and the log index of the entry that removed
    /// its last listing.
    pub const ToDelete = struct { sst_id: u64, index: u64 };

    /// One unlisted table: its file and its offset in it, and whether
    /// it was the file's last listing, so the file's handle and disk
    /// chunks can go with it.
    pub const ToEvict = struct { sst_id: u64, offset: u64, last: bool };

    /// Take every file retired at or below `max_index` out of the `to_delete` map.
    /// Caller owns (and frees) the returned slice; an entry is handed out
    /// exactly once, so the caller is the only one that can unlink it.
    pub fn takeToDelete(
        self: *Manifest,
        alloc: std.mem.Allocator,
        max_index: u64,
    ) ![]ToDelete {
        const held = self.mu.hold(.exclusive, @src());
        defer held.release();

        var out: std.ArrayList(ToDelete) = .empty;
        errdefer out.deinit(alloc);
        var it = self.to_delete.iterator();
        while (it.next()) |kv| {
            if (kv.value_ptr.* > max_index) continue;
            try out.append(alloc, .{
                .sst_id = kv.key_ptr.*,
                .index = kv.value_ptr.*,
            });
        }
        for (out.items) |r| _ = self.to_delete.swapRemove(r.sst_id);
        return out.toOwnedSlice(alloc);
    }

    /// The extent a listed file was created with. Caller holds the lock.
    /// A tree's manifest record, borrowed for as long as `held` is: the
    /// record's key bytes are freed by a delete or range update, so this
    /// exists only under a caller's hold. Null if the tree is not listed.
    pub fn treeState(
        self: *Manifest,
        held: Lock.Shared,
        key: TreeKey,
    ) ?*const TreeState {
        self.mu.assertHeld(held);
        return self.trees.getPtr(key);
    }

    fn freeTree(self: *Manifest, tree_state: *TreeState) void {
        for (tree_state.levels.items) |*lm| lm.tables.deinit(self.allocator);
        tree_state.levels.deinit(self.allocator);
        if (tree_state.left.primary.len > 0)
            self.allocator.free(tree_state.left.primary);
        if (tree_state.right.primary.len > 0)
            self.allocator.free(tree_state.right.primary);
    }

    /// Every file record out, with its per-table counts.
    fn freeSSTs(self: *Manifest) void {
        var it = self.ssts.valueIterator();
        while (it.next()) |info| info.table_refs.deinit(self.allocator);
        self.ssts.clearRetainingCapacity();
    }

    pub fn deinit(self: *Manifest) void {
        var it = self.trees.iterator();
        while (it.next()) |kv| self.freeTree(kv.value_ptr);
        self.trees.deinit();
        self.freeSSTs();
        self.ssts.deinit();
        self.to_delete.deinit(self.allocator);
        self.to_evict.deinit(self.allocator);
        self.names.deinit(); // keys borrow the names owned below
        var nit = self.namespaces.valueIterator();
        while (nit.next()) |n| n.deinit(self.allocator);
        self.namespaces.deinit();
        self.mu.deinit();
    }

    /// For a manifest on an arena its owner frees whole, the snapshot
    /// build's draft: only the lock leaves. Freeing 26,000 tenants'
    /// trees one by one took 24 ms, on a worker sessions share.
    pub fn deinitOnArena(self: *Manifest) void {
        self.mu.deinit();
    }

    /// Applies a single table CREATE or DELETE to the tree's levels, and
    /// maintains the file's `SstInfo`. `index` is the log index of the
    /// entry being applied; a CREATE that does not carry its own
    /// `raft_index` (every live proposal) takes it. Caller holds the
    /// manifest lock exclusively — `held` is the proof.
    pub fn applySSTableChange(
        self: *Manifest,
        held: Lock.Exclusive,
        index: u64,
        tc: SSTableChange,
    ) !void {
        self.mu.assertHeld(held);
        const key = TreeKey{
            .namespace = tc.namespace_id,
            .tree_id = tc.tree_id,
        };
        if (tc.op == .create) {
            const tree = self.trees.getPtr(key) orelse
                return ManifestError.TreeNotFound;
            while (tree.levels.items.len <= @as(usize, tc.level)) {
                try tree.levels.append(self.allocator, .{});
            }
            // Already listed at this level: a re-apply during WAL replay
            // over snapshot-restored state must not bump refs a second time.
            const lm = &tree.levels.items[tc.level];
            if (lm.tables.contains(tc.sst_id)) return;
            try lm.tables.put(self.allocator, tc.sst_id, .{
                .offset = tc.offset,
                .size = tc.size,
                .index_offset = tc.index_offset,
            });
            // A split re-lists a file another tree already holds: that
            // finds the existing record and keeps its original
            // raft_index, so the file's L0 recency never moves.
            const slot = try self.ssts.getOrPut(tc.sst_id);
            if (!slot.found_existing) slot.value_ptr.* = .{
                .raft_index = if (tc.raft_index != 0) tc.raft_index else index,
                .refs = 0,
            };
            // A record with no listing would trip the next delete's
            // assert: a fresh one goes if its first table cannot be put.
            const at = slot.value_ptr.table_refs.getOrPutValue(
                self.allocator,
                tc.offset,
                0,
            ) catch |err| {
                if (!slot.found_existing) _ = self.ssts.remove(tc.sst_id);
                return err;
            };
            at.value_ptr.* += 1;
            slot.value_ptr.refs += 1;
        } else if (tc.op == .delete) {
            const tree = self.trees.getPtr(key) orelse
                return ManifestError.TreeNotFound;
            // The named level first: a trivial move lists the file at
            // two levels of one tree while its entry applies (creates go
            // first), and the delete must drop the source listing, not
            // whichever level a scan meets first. The listing's extent
            // says which table of the file goes: a delete carries none.
            if (tc.level < tree.levels.items.len) {
                const lm = &tree.levels.items[tc.level];
                if (lm.tables.fetchSwapRemove(tc.sst_id)) |listed| {
                    try self.decrSST(index, tc.sst_id, listed.value.offset);
                    return;
                }
            }
            // Scan levels to find and remove the table.
            for (tree.levels.items) |*lm| {
                if (lm.tables.fetchSwapRemove(tc.sst_id)) |listed| {
                    try self.decrSST(index, tc.sst_id, listed.value.offset);
                    break;
                }
            }
        }
    }

    /// Drop one listing of the table at `offset` of `id`: the table is
    /// queued in `to_evict` when that was its last listing, the file
    /// forgotten and queued in `to_delete` when it was the file's.
    /// `index` is the log index of the entry being applied. This is the
    /// single point at which either queue is written: every path that
    /// can remove a listing (SST delete, tree delete) goes through
    /// here, so a file can never leave the manifest without both
    /// records.
    /// Caller holds the manifest lock exclusively.
    fn decrSST(
        self: *Manifest,
        index: u64,
        sst_id: u64,
        offset: u64,
    ) !void {
        // Every listed id has a record; a delete for an unknown id is a
        // bug in the change that carried it, not a case to tolerate.
        const info = self.ssts.getPtr(sst_id).?;
        std.debug.assert(info.refs > 0);
        info.refs -= 1;
        const at = info.table_refs.getPtr(offset).?;
        std.debug.assert(at.* > 0);
        at.* -= 1;
        if (at.* == 0) {
            _ = info.table_refs.swapRemove(offset);
            try self.to_evict.append(self.allocator, .{
                .sst_id = sst_id,
                .offset = offset,
                .last = info.refs == 0,
            });
        }
        if (info.refs != 0) return;

        std.debug.assert(info.table_refs.count() == 0);
        info.table_refs.deinit(self.allocator);
        _ = self.ssts.remove(sst_id);
        // index 0 means "no raft entry behind this apply" (restoreFrom,
        // and the single-node/test paths that pass 0 to `commit`). There
        // is no snapshot index that can ever pass 0, so retiring the file
        // would only pin it in the map forever; leave it to
        // `Forest.removeOrphans`.
        if (index == 0) return;
        try self.to_delete.put(self.allocator, sst_id, index);
    }

    /// Hand over the tables unlisted since the last call, oldest first,
    /// and forget them. Freed by the caller with the manifest's allocator.
    pub fn takeToEvict(self: *Manifest) ![]ToEvict {
        self.mu.lock(@src());
        defer self.mu.unlock();
        return self.to_evict.toOwnedSlice(self.allocator);
    }

    /// The log index of the entry that first listed `sst_id`. Asking for
    /// an id the manifest does not list is a bug, so it panics.
    ///
    /// Only for installing a file that already exists — `Tree.open`
    /// reading a level list, and the split that re-lists the parent's
    /// files under the child. A path installing a NEW file (flush,
    /// compaction, backfill) uses its own applying index instead: that is
    /// what the manifest stored for it a moment earlier.
    pub fn raftIndexOf(self: *Manifest, sst_id: u64) u64 {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        return self.ssts.get(sst_id).?.raft_index;
    }

    /// Applies a tree CREATE, DELETE, or UPDATE.
    /// DELETE automatically removes all tables owned by the tree, retiring
    /// each one whose last listing this delete takes away. UPDATE changes
    /// the tree's key range. `index` is the log index of the applying entry
    /// (only the DELETE arm reads it). Caller holds the manifest lock
    /// exclusively — `held` is the proof.
    pub fn applyTreeChange(
        self: *Manifest,
        held: Lock.Exclusive,
        index: u64,
        tc: TreeChange,
    ) !void {
        self.mu.assertHeld(held);
        const key = TreeKey{
            .namespace = tc.namespace_id,
            .tree_id = tc.tree_id,
        };
        if (tc.op == .create) {
            // Every create names what the tree holds; the filter, move
            // and rollup rules all read it.
            std.debug.assert(tc.kind != .none);
            // A re-apply during WAL replay over snapshot-restored state is a
            // no-op: putting over the existing record would leak its keys.
            if (self.trees.contains(key)) return;
            const left = try Key.initAlloc(self.allocator, tc.left_key);
            errdefer left.free(self.allocator);
            const right = try Key.initAlloc(self.allocator, tc.right_key);
            errdefer right.free(self.allocator);
            try self.trees.put(key, .{
                .namespace_id = tc.namespace_id,
                .levels = std.ArrayList(LevelState).empty,
                .left = left,
                .right = right,
                .kind = tc.kind,
            });
        } else if (tc.op == .delete) {
            if (self.trees.fetchRemove(key)) |kv| {
                var tree = kv.value;
                // The record is already out of the map, so its levels and
                // keys go whether or not a retire below fails to record.
                defer self.freeTree(&tree);
                for (tree.levels.items) |lm| {
                    var tit = lm.tables.iterator();
                    while (tit.next()) |listed| try self.decrSST(
                        index,
                        listed.key_ptr.*,
                        listed.value_ptr.offset,
                    );
                }
            }
        } else if (tc.op == .update) {
            const tree = self.trees.getPtr(key) orelse
                return ManifestError.TreeNotFound;
            // The new keys first: refused, the tree keeps the old ones,
            // which `freeTree` frees once.
            const left = try Key.initAlloc(self.allocator, tc.left_key);
            errdefer left.free(self.allocator);
            const right = try Key.initAlloc(self.allocator, tc.right_key);

            tree.left.free(self.allocator);
            tree.right.free(self.allocator);
            tree.left = left;
            tree.right = right;
        }
    }

    /// Apply a batch of tree + table changes under the mutex. In-memory only:
    /// durability comes from the surrounding Raft log entry, not from any
    /// disk write here. `index` is that entry's log index: a new SST takes
    /// it as its `raft_index`, which is what orders L0. Paths with no raft
    /// entry behind them (single-node `createTree`, tests) pass 0.
    pub fn commit(
        self: *Manifest,
        index: u64,
        table_changes: []const SSTableChange,
        tree_changes: []const TreeChange,
    ) !void {
        if (table_changes.len == 0 and tree_changes.len == 0) return;

        const held = self.mu.hold(.exclusive, @src());
        defer held.release();

        for (tree_changes) |tc| try self.applyTreeChange(held, index, tc);
        try self.applySSTableChanges(held, index, table_changes);
    }

    /// Apply one entry's SST changes: every create, then every delete.
    /// A split lists a moved file twice in one entry, a delete from the
    /// old tree and a create in the new one. Applied in that order the
    /// delete would take the refcount to zero and retire the file, and
    /// the create would re-list it with the retire record still standing:
    /// the next sweep would unlink a listed file. Creates first keep the
    /// record alive (refs 1 -> 2 -> 1), so a file is retired only when an
    /// entry leaves it with no listing at all.
    fn applySSTableChanges(
        self: *Manifest,
        held: Lock.Exclusive,
        index: u64,
        table_changes: []const SSTableChange,
    ) !void {
        for (table_changes) |tc| {
            if (tc.op == .create) try self.applySSTableChange(held, index, tc);
        }
        for (table_changes) |tc| {
            if (tc.op != .create) try self.applySSTableChange(held, index, tc);
        }
    }

    /// Whether `mc` changes a tree that is gone: one its SSTs are for,
    /// unless `mc` creates that tree itself (a split's new half), or
    /// the tree a split narrows. A change is built from the trees of
    /// one moment and applied at a later one. Its proposer asks this
    /// under the engine's change lock and holds the lock until the
    /// apply (`Engine.proposeHeld`), so no drop comes in between. The
    /// apply asks again and skips a stale change whole: `apply` here
    /// for a snapshot draft, the engine on the live path.
    pub fn isStale(self: *Manifest, mc: ManifestChange) bool {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();

        for (mc.tree_changes) |tc| {
            if (tc.op != .update) continue;
            const narrowed: TreeKey = .{
                .namespace = tc.namespace_id,
                .tree_id = tc.tree_id,
            };
            if (!self.trees.contains(narrowed)) return true;
        }
        for (mc.sstable_changes) |sc| {
            const key: TreeKey = .{
                .namespace = sc.namespace_id,
                .tree_id = sc.tree_id,
            };
            if (self.trees.contains(key)) continue;
            if (!creates(mc, key)) return true;
        }
        return false;
    }

    /// Whether `mc` creates the tree `key`.
    fn creates(mc: ManifestChange, key: TreeKey) bool {
        for (mc.tree_changes) |tc| {
            if (tc.op != .create) continue;
            if (tc.namespace_id != key.namespace) continue;
            if (tc.tree_id == key.tree_id) return true;
        }
        return false;
    }

    /// Apply one whole ManifestChange: its structural changes (trees, then
    /// SSTs — trees first, because an SST can only attach to a tree that
    /// exists) plus the name-registry and id-counter effects its `cmd`
    /// implies. This is the single implementation of what a committed DDL
    /// entry does to manifest state: the live apply path
    /// (Forest.applyTrees) and the snapshot draft replay both go through
    /// it, so a name or counter can never be recorded on one path and
    /// missed on the other. A change for a tree that is gone is skipped
    /// whole (`isStale`), as the live path skips it, so a draft ends with
    /// the trees the node has. `index` is the log index of the applying
    /// entry, used as a new SST's `raft_index` exactly as in `commit`.
    ///
    /// Two phases, like `restoreFrom`: the structural changes under one
    /// exclusive hold, then the name and counter helpers, each of which
    /// takes the lock itself. Idempotent — re-applying an entry during WAL
    /// replay over snapshot-restored state changes nothing.
    ///
    /// TODO: We probably should move table names over to the table schema,
    /// and avoid storing them in the MANIFEST.
    pub fn apply(self: *Manifest, index: u64, mc: ManifestChange) !void {
        if (self.isStale(mc)) return;
        if (mc.cmd == .branch_ns) return self.applyNsBranch(mc);
        if (mc.cmd == .branch_table) return self.applyTableBranch(mc);
        {
            const held = self.mu.hold(.exclusive, @src());
            defer held.release();
            for (mc.tree_changes) |tc|
                try self.applyTreeChange(held, index, tc);
            try self.applySSTableChanges(held, index, mc.sstable_changes);
        }

        switch (mc.cmd) {
            .create_ns => for (mc.namespaces) |n| {
                self.advanceNamespace(n.id);
                try self.registerNamespaceName(n.id, n.name);
            },
            .create_tree => try self.createTables(mc.table_changes),
            .drop_tree => for (mc.table_changes) |tc| {
                if (tc.op != .delete) continue;
                self.dropTable(.{
                    .namespace = tc.namespace_id,
                    .table_id = tc.table_id,
                });
            },
            .drop_ns => if (mc.tree_changes.len > 0) {
                // Frees the whole namespace map, table names included, so
                // drop_tree's per-tree walk is not needed here.
                self.dropNamespace(mc.tree_changes[0].namespace_id);
            },
            else => {},
        }
    }

    /// branch_ns: the target namespace (`mc.namespaces[0]`, which
    /// carries its id and name) gets a tree for every tree of
    /// `mc.branch_from` with the same id, range, kind and files. A
    /// file listed again keeps its record and its raft_index, so the
    /// target's L0 reads in the source's order, and its refcount keeps
    /// it on disk until both let go. The source's table names and
    /// table-id counter come along, so the target resolves the same
    /// names and never reuses an id the source minted. Read from this
    /// node's manifest, which every node holds identically at this
    /// index. A target that already has trees was applied before
    /// (replay): nothing changes.
    fn applyNsBranch(self: *Manifest, mc: ManifestChange) !void {
        std.debug.assert(mc.namespaces.len == 1);
        const target = mc.namespaces[0];
        const dst = target.id;
        const src = mc.branch_from;
        {
            const held = self.mu.hold(.exclusive, @src());
            defer held.release();

            // The keys first: `put` below may rehash the map.
            var keys: std.ArrayList(TreeKey) = .empty;
            defer keys.deinit(self.allocator);
            var it = self.trees.keyIterator();
            while (it.next()) |tk| {
                if (tk.namespace == dst) return; // This ns was already applied.
                if (tk.namespace == src) try keys.append(self.allocator, tk.*);
            }
            for (keys.items) |sk| try self.copyTree(sk, .{
                .namespace = dst,
                .tree_id = sk.tree_id,
            });

            // Names and the counter, under the same hold: the register
            // helpers take the lock themselves.
            const dst_slot = try self.namespaces.getOrPut(dst);
            if (!dst_slot.found_existing) dst_slot.value_ptr.* = .{};

            if (self.namespaces.getPtr(src)) |src_ns| {
                dst_slot.value_ptr.next_table_id = src_ns.next_table_id;
                var titr = src_ns.tables.iterator();
                while (titr.next()) |kv| {
                    const owned = try self.allocator.dupe(u8, kv.key_ptr.*);
                    errdefer self.allocator.free(owned);
                    try dst_slot.value_ptr.tables.put(
                        self.allocator,
                        owned,
                        kv.value_ptr.*,
                    );
                }
            }
        }
        self.advanceNamespace(dst);
        try self.registerNamespaceName(dst, target.name);
    }

    /// branch_table: each tree change names a new table (its tree-0
    /// change, for the id) and `from_table_id`, the table whose trees
    /// it lists again, split by split, with the same ranges, kinds and
    /// files, as applyBranch does for a namespace. Then the counters and
    /// the names from the table changes, as a create_tree. A new table
    /// that already has trees was applied before (replay): nothing
    /// changes.
    fn applyTableBranch(self: *Manifest, mc: ManifestChange) !void {
        {
            const held = self.mu.hold(.exclusive, @src());
            defer held.release();
            for (mc.tree_changes) |tc| {
                const ns = tc.namespace_id;
                const dst_tid = treeTableId(tc.tree_id);
                // The keys first: `put` below may rehash the map.
                var keys: std.ArrayList(TreeKey) = .empty;
                defer keys.deinit(self.allocator);
                var it = self.trees.keyIterator();
                while (it.next()) |tk| {
                    if (tk.namespace != ns) continue;
                    if (treeTableId(tk.tree_id) == dst_tid) return;
                    if (treeTableId(tk.tree_id) == tc.from_table_id)
                        try keys.append(self.allocator, tk.*);
                }
                for (keys.items) |sk| try self.copyTree(sk, .{
                    .namespace = ns,
                    .tree_id = makeTreeId(dst_tid, treeSplitId(sk.tree_id)),
                });
            }
        }
        try self.createTables(mc.table_changes);
    }

    /// What a create_tree or branch_table does for each table it makes:
    /// advance the namespace's id counter past it and record its name.
    fn createTables(self: *Manifest, tables: []const TableChange) !void {
        for (tables) |tc| {
            if (tc.op != .create) continue;
            const table_key: TableKey = .{
                .namespace = tc.namespace_id,
                .table_id = tc.table_id,
            };
            try self.advanceTableId(table_key);
            try self.registerTableName(table_key, tc.name);
        }
    }

    /// Lists tree `sk` again as `dk`, a key no tree holds yet: a copy of
    /// its record, every file it lists taking one more ref. Caller
    /// holds the lock exclusively.
    fn copyTree(self: *Manifest, sk: TreeKey, dk: TreeKey) !void {
        var tree: TreeState = .{
            .namespace_id = dk.namespace,
            .levels = .empty,
        };
        errdefer self.freeTree(&tree);
        {
            const s = self.trees.getPtr(sk).?;
            tree.left = try boundIn(s.left, dk).dupe(self.allocator);
            tree.right = try boundIn(s.right, dk).dupe(self.allocator);
            tree.kind = s.kind;
            for (s.levels.items) |lm| {
                var copy = LevelState{
                    .tables = try lm.tables.clone(self.allocator),
                };
                errdefer copy.tables.deinit(self.allocator);
                try tree.levels.append(self.allocator, copy);
            }
        }
        try self.trees.put(dk, tree);
        for (tree.levels.items) |lm| {
            var tit = lm.tables.iterator();
            while (tit.next()) |listed| {
                const info = self.ssts.getPtr(listed.key_ptr.*).?;
                info.refs += 1;
                info.table_refs.getPtr(listed.value_ptr.offset).?.* += 1;
            }
        }
    }

    /// `bound` as a bound of tree `tk`: a key of its namespace and
    /// table, which is what a key is routed by. An unbounded side has
    /// neither.
    fn boundIn(bound: Key, tk: TreeKey) Key {
        if (bound.isInf()) return bound;
        var out = bound;
        out.namespace = tk.namespace;
        out.table_id = treeTableId(tk.tree_id);
        return out;
    }

    /// Count total table entries across all trees and levels.
    pub fn tableCount(self: *Manifest) u32 {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        var count: u32 = 0;
        var it = self.trees.iterator();
        while (it.next()) |kv| {
            for (kv.value_ptr.levels.items) |lm| {
                count += @intCast(lm.tables.count());
            }
        }
        return count;
    }

    /// Serialize the entire Manifest into a self-describing byte blob,
    /// what a snapshot's store object holds (zdb/snapshot.zig). Captures
    /// every tree, every per-level table list, the tree key ranges + namespace
    /// assignments, the per-namespace `next_table_id` high-water-marks, and
    /// each SST's `raft_index` (restore needs it to rebuild L0 order). No
    /// file-id counter is persisted — ids are random. Tree ids are derived
    /// (table_id<<32 | split_id), so there is no tree-id counter either.
    ///
    /// Wire format reuses the existing `ManifestChange` zbuf shape: a list of
    /// `tree_changes` (CREATE per tree), `sstable_changes` (CREATE per SST),
    /// `table_changes` (CREATE per named table) and `namespaces` (one per
    /// namespace, with its name and counter).
    ///
    /// Written record by record into one buffer through the zbuf writers.
    /// Building the changes as structs and marshalling them after took one
    /// call that could not yield: 43 MB for 84,000 tenants, on a worker
    /// sessions share. Here every record is a yield point.
    pub fn serialize(self: *Manifest, allocator: std.mem.Allocator) ![]u8 {
        self.mu.lockShared(@src());
        defer self.mu.unlockShared();
        // The name lookup, key bytes and offset lists; the output is on
        // `allocator`.
        var arena = std.heap.ArenaAllocator.init(allocator);
        defer arena.deinit();
        const a = arena.allocator();

        // Sized up front: growing a buffer of tens of MB copies all of
        // it, in a step that does not yield. Names and split keys are
        // not counted, so it may still grow once.
        const ssts: usize = self.ssts.count();
        const trees: usize = self.trees.count();
        const spaces: usize = self.namespaces.count();
        var tables: usize = 0;
        var nit = self.namespaces.valueIterator();
        while (nit.next()) |n| tables += n.tables.count();
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(allocator);
        try out.ensureTotalCapacity(
            allocator,
            _zen.ManifestChangeWriter.SIZE_BYTES + 4 +
                ssts * (_zen.SSTableChangeWriter.SIZE_BYTES + 4) +
                trees * (_zen.TreeChangeWriter.SIZE_BYTES + 4) +
                tables * (_zen.TableChangeWriter.SIZE_BYTES + 4) +
                spaces * (_zen.NamespaceWriter.SIZE_BYTES + 4),
        );
        // The root first, at offset 0 as a message needs it; every
        // record lands behind it.
        var root = try _zen.ManifestChangeWriter.initWithBuf(allocator, &out);

        var tree_offsets = try std.ArrayList(u32).initCapacity(a, trees);
        var sst_offsets = try std.ArrayList(u32).initCapacity(a, ssts);
        var it = self.trees.iterator();
        while (it.next()) |kv| {
            try fiber.ctx().meter();
            const tk = kv.key_ptr.*;
            const tree = kv.value_ptr;
            var rec = try _zen.TreeChangeWriter.initWithBuf(allocator, &out);
            try rec.set(.{
                .op = .create,
                .namespace_id = tk.namespace,
                .tree_id = tk.tree_id,
                .left_key = try tree.left.marshal(a),
                .right_key = try tree.right.marshal(a),
                .kind = tree.kind,
            });
            try tree_offsets.append(a, (try rec.finish()).offset);
        }
        // The files after every tree, as the struct marshal laid them out:
        // 88 ms for 84,000 tenants, against 110 ms with each tree's files
        // behind it.
        it = self.trees.iterator();
        while (it.next()) |kv| {
            const tk = kv.key_ptr.*;
            const tree = kv.value_ptr;
            for (tree.levels.items, 0..) |lm, level| {
                var tit = lm.tables.iterator();
                while (tit.next()) |listed| {
                    try fiber.ctx().meter();
                    const id = listed.key_ptr.*;
                    const extent = listed.value_ptr.*;
                    const info = self.ssts.get(id).?;
                    var sst = try _zen.SSTableChangeWriter.initWithBuf(
                        allocator,
                        &out,
                    );
                    try sst.set(.{
                        .op = .create,
                        .level = @as(u32, @intCast(level)),
                        .sst_id = id,
                        .tree_id = tk.tree_id,
                        .namespace_id = tk.namespace,
                        .offset = extent.offset,
                        .size = extent.size,
                        .index_offset = extent.index_offset,
                        .raft_index = info.raft_index,
                    });
                    try sst_offsets.append(a, (try sst.finish()).offset);
                }
            }
        }

        // Every named table, then every namespace: the name map is the
        // table's, so a split changes nothing here.
        var table_offsets = try std.ArrayList(u32).initCapacity(a, tables);
        var ns_offsets = try std.ArrayList(u32).initCapacity(a, spaces);
        var cit = self.namespaces.iterator();
        while (cit.next()) |kv| {
            try fiber.ctx().meter();
            var tit = kv.value_ptr.tables.iterator();
            while (tit.next()) |t| {
                var rec = try _zen.TableChangeWriter.initWithBuf(
                    allocator,
                    &out,
                );
                try rec.set(.{
                    .op = .create,
                    .namespace_id = kv.key_ptr.*,
                    .table_id = t.value_ptr.*,
                    .name = t.key_ptr.*,
                });
                try table_offsets.append(a, (try rec.finish()).offset);
            }
            var rec = try _zen.NamespaceWriter.initWithBuf(allocator, &out);
            try rec.set(.{
                .id = kv.key_ptr.*,
                .next_table_id = kv.value_ptr.next_table_id,
                .name = kv.value_ptr.name,
            });
            try ns_offsets.append(a, (try rec.finish()).offset);
        }

        try root.set(.{
            .tree_changes = tree_offsets.items,
            .sstable_changes = sst_offsets.items,
            .table_changes = table_offsets.items,
            .namespaces = ns_offsets.items,
            .next_ns_id = self.next_ns_id,
        });
        _ = try root.finishWithTail();
        return out.toOwnedSlice(allocator);
    }

    /// Replace the receiver's tree contents with the deserialized state from
    /// `bytes` (as produced by `serialize`). Failure mid-decode leaves the
    /// state empty, not partial. Recovery-time, before the apply barrier
    /// lifts: nothing else touches the manifest meanwhile. Two phases —
    /// the map rebuild under an exclusive hold, then the name registry
    /// through the same one-shot calls the apply path uses.
    pub fn restoreFrom(self: *Manifest, bytes: String) !void {
        const reader = try _zen.ManifestChangeReader.parseRoot(bytes);
        {
            const held = self.mu.hold(.exclusive, @src());
            defer held.release();

            // Drop existing trees + namespace state first; restore is a full
            // replace.
            var it = self.trees.iterator();
            while (it.next()) |kv| self.freeTree(kv.value_ptr);
            self.trees.clearRetainingCapacity();
            self.freeSSTs();
            // A snapshot manifest lists only live files, so nothing is
            // retired at restore time. Replay of the entries above the
            // snapshot index re-records every retire above it.
            self.to_delete.clearRetainingCapacity();
            self.names.clearRetainingCapacity(); // keys borrow the names below
            var nit = self.namespaces.valueIterator();
            while (nit.next()) |n| n.deinit(self.allocator);
            self.namespaces.clearRetainingCapacity();

            // A snapshot of 26,000 tenants took 90 ms to restore, on a
            // worker sessions share: each loop here gives way.

            // Each map is sized for its records first. They come in the
            // order the serialized map held them, and a linear-probing
            // map fed keys in its own slot order while it is smaller
            // than the one they came from packs them into long runs:
            // 386,775 trees took up to 76 ms per 256 that way, 0.5 ms
            // pre-sized.
            const tc_len = reader.treeChangesLen();
            const tbl_len = reader.sstableChangesLen();
            const ns_len = reader.namespacesLen();
            try self.trees.ensureTotalCapacity(tc_len);
            try self.ssts.ensureTotalCapacity(tbl_len);
            try self.namespaces.ensureTotalCapacity(ns_len);

            // Order matters: trees must exist before tables can attach to them.
            var i: u32 = 0;
            while (i < tc_len) : (i += 1) {
                try fiber.ctx().meter();
                const tc = try reader.treeChangesAt(i);
                // index 0: a serialized manifest carries only
                // creates, so nothing here reaches `decrSST`.
                try self.applyTreeChange(held, 0, .{
                    .op = tc.op(),
                    .tree_id = tc.treeId(),
                    .namespace_id = tc.namespaceId(),
                    .left_key = @constCast(tc.leftKey()),
                    .right_key = @constCast(tc.rightKey()),
                    // Without this a restored rows tree came back as an
                    // index: fuse filters from then on, no moves.
                    .kind = tc.kind(),
                });
            }

            i = 0;
            while (i < tbl_len) : (i += 1) {
                try fiber.ctx().meter();
                const tc = try reader.sstableChangesAt(i);
                // Every serialized create carries its own raft_index, so
                // the applying-entry index is irrelevant here.
                std.debug.assert(tc.raftIndex() != 0);
                try self.applySSTableChange(held, 0, .{
                    .op = tc.op(),
                    .sst_id = tc.sstId(),
                    .namespace_id = tc.namespaceId(),
                    .tree_id = tc.treeId(),
                    .level = tc.level(),
                    .offset = tc.offset(),
                    .size = tc.size(),
                    .index_offset = tc.indexOffset(),
                    .raft_index = tc.raftIndex(),
                });
            }

            i = 0;
            while (i < ns_len) : (i += 1) {
                try fiber.ctx().meter();
                const c = try reader.namespacesAt(i);
                const slot = try self.namespaces.getOrPut(c.id());
                if (!slot.found_existing) slot.value_ptr.* = .{};
                slot.value_ptr.next_table_id = c.nextTableId();
            }

            self.next_ns_id = @max(reader.nextNsId(), first_namespace);
        }

        // Names: one table record per named table, and each namespace
        // record carries the database name.
        const tbls_len = reader.tableChangesLen();
        var i: u32 = 0;
        while (i < tbls_len) : (i += 1) {
            try fiber.ctx().meter();
            const tc = try reader.tableChangesAt(i);
            try self.registerTableName(.{
                .namespace = tc.namespaceId(),
                .table_id = tc.tableId(),
            }, tc.name());
        }
        const ns_len = reader.namespacesLen();
        i = 0;
        while (i < ns_len) : (i += 1) {
            try fiber.ctx().meter();
            const c = try reader.namespacesAt(i);
            try self.registerNamespaceName(c.id(), c.name());
        }
    }

    /// Deep-copy this manifest into `out`, a fresh `init`, so a snapshot
    /// draft never mutates the live state. The copy's `to_delete` map
    /// starts empty: retires belong to the live manifest that applied
    /// them, and the draft is never the thing that sweeps. `out` must be
    /// at its final address: the restore takes `out.mu`, and a tracked
    /// lock is registered by address on first acquire (see `Track`).
    pub fn cloneInto(self: *Manifest, out: *Manifest) !void {
        const bytes = try self.serialize(out.allocator);
        defer out.allocator.free(bytes);
        try out.restoreFrom(bytes);
    }
};

// -------------------------------------------------------------------------
// Change types — aliases to generated structs
// -------------------------------------------------------------------------

pub const SSTableChange = _zen.SSTableChangeStruct;
pub const TreeChange = _zen.TreeChangeStruct;
pub const TableChange = _zen.TableChangeStruct;
pub const NamespaceRecord = _zen.NamespaceStruct;
pub const ManifestChange = _zen.ManifestChangeStruct;
pub const Command = _zen.CommandEnum;

pub fn createSSTableChange(
    sst_id: u64,
    namespace_id: u64,
    tree_id: u64,
    level: u32,
    extent: Extent,
) SSTableChange {
    return .{
        .op = .create,
        .sst_id = sst_id,
        .namespace_id = namespace_id,
        .tree_id = tree_id,
        .level = level,
        .offset = extent.offset,
        .size = extent.size,
        .index_offset = extent.index_offset,
    };
}

pub fn deleteSSTableChange(
    sst_id: u64,
    namespace_id: u64,
    tree_id: u64,
    level: u32,
) SSTableChange {
    return .{
        .op = .delete,
        .sst_id = sst_id,
        .namespace_id = namespace_id,
        .tree_id = tree_id,
        .level = level,
    };
}

pub fn createTreeChange(
    tree_id: u64,
    namespace_id: u64,
    left_key: String,
    right_key: String,
    kind: TreeKind,
) TreeChange {
    return .{
        .op = .create,
        .tree_id = tree_id,
        .namespace_id = namespace_id,
        .left_key = @constCast(left_key),
        .right_key = @constCast(right_key),
        .kind = kind,
    };
}

/// A table's name record, for a create_tree or branch_table. `name`
/// must outlive the change.
pub fn createTableChange(
    namespace_id: u64,
    table_id: u32,
    name: String,
) TableChange {
    return .{
        .op = .create,
        .namespace_id = namespace_id,
        .table_id = table_id,
        .name = name,
    };
}

/// A table's name record for a drop_tree: the apply forgets the name
/// by id.
pub fn deleteTableChange(namespace_id: u64, table_id: u32) TableChange {
    return .{
        .op = .delete,
        .namespace_id = namespace_id,
        .table_id = table_id,
    };
}

pub fn deleteTreeChange(tree_id: u64, namespace_id: u64) TreeChange {
    return .{ .op = .delete, .tree_id = tree_id, .namespace_id = namespace_id };
}

pub fn updateTreeChange(
    tree_id: u64,
    namespace_id: u64,
    left_key: String,
    right_key: String,
) TreeChange {
    return .{
        .op = .update,
        .tree_id = tree_id,
        .namespace_id = namespace_id,
        .left_key = @constCast(left_key),
        .right_key = @constCast(right_key),
    };
}
