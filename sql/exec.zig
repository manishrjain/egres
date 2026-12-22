// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The statement executor: a pull pipeline of RowNodes exchanging ONE
//! Batch — rows the source copied once, plus a bit set saying which of
//! them survive — and BitmapNodes that turn index reads into egid sets.
//! The source copies; operators after it only clear bits; sinks
//! (Materialize, the wire emitter) are the only ones to touch bytes
//! again. plan.zig builds the trees; dml.zig drives them.

const std = @import("std");
const fiber = @import("zfiber");
const utils = @import("utils");
const zdb = @import("zdb");

const _expr = @import("expr.zig");
const _key = @import("key.zig");
const _aggregate = @import("aggregate.zig");
const _memtable = @import("memtable.zig");
const _pred = @import("pred.zig");
const _table = @import("table.zig");
const _txn = @import("txn.zig");
const String = @import("value.zig").String;

const log = std.log.scoped(.sql);
const Forest = zdb.forest.Forest;
const Item = zdb.kv.Item;
const ItemRef = zdb.kv.ItemRef;
const Key = zdb.kv.Key;
const Value = @import("value.zig").Value;
const KeyRange = zdb.kv.KeyRange;
const Pred = _pred.Pred;
const Scope = _expr.Scope;
const Txn = _txn.Txn;
const zroar = zdb.zroar;

/// Everything a node needs from the statement it runs in.
pub const ExecCtx = struct {
    /// Statement arena: captured rows (Materialize), sorted key lists.
    arloc: std.mem.Allocator,
    /// Per-row scratch for the expressions a predicate evaluates: a
    /// source resets it before every fill, and count(*) before every
    /// row, so it holds one batch's worth at most.
    scratch: std.heap.ArenaAllocator,
    /// read_ts, pending writes, the forest, the locks; its allocator
    /// backs bitmaps and the scan cursor.
    tx: *Txn,
    /// The DML target (`write`, ON CONFLICT): source 0 of the scope.
    /// A source node reads its own table from its slot's source.
    tbl: *const _table.Table,
    /// Take row locks — on the OUTPUT: Materialize gathers every row
    /// and locks them after its drain, so a row a filter discarded is
    /// never locked and sources never lock at all. lockRows may raise
    /// Restart, so nothing reaches the wire before the last lock.
    /// Without this Materialize streams.
    lock: bool,
    /// The statement's sources in slot order, what `row` reads a
    /// slot's table from. `tbl` is slot 0's: the one table the sources
    /// scan, until a join's sources carry their own.
    scope: Scope,
    /// The slots of the row `row` hands out, kept here so the slice it
    /// returns outlives the call, and the items of a row `rowAt` makes
    /// from one.
    slots: [max_width]_expr.Row.Slot = undefined,
    row_items: [max_width]Item = undefined,

    pub fn deinit(self: *ExecCtx) void {
        self.scratch.deinit();
    }

    /// Items per row: one per source of the statement.
    pub fn width(self: *const ExecCtx) u8 {
        return @intCast(self.scope.sources.len);
    }

    /// A batch row's `items` as the row a predicate or target
    /// evaluates against. The slots live on the context, so the row it
    /// hands out is good until the next call.
    pub fn row(self: *ExecCtx, items: []const Item) _expr.Row {
        return _expr.Row.init(
            self.scratch.allocator(),
            self.scope,
            items,
            &self.slots,
        );
    }

    /// `item` alone in `slot` as a row, every other slot absent: what a
    /// source tests its predicate against before placing the item.
    pub fn rowAt(self: *ExecCtx, slot: u8, item: ItemRef) _expr.Row {
        const items = self.row_items[0..self.width()];
        @memset(items, _expr.Row.absent);
        items[slot] = item.*;
        return self.row(items);
    }
};

pub const row_cap = 1024;
/// Slots a row may have: the FROM sources a statement joins. A row's
/// slots are stored inline wherever one is built, so the bound is a
/// buffer size, not a limit a workload meets.
pub const max_width = 16;
pub const byte_cap: usize = 256 << 10;
/// Bit i set = row i of the batch survives. std.StaticBitSet, not
/// zroar: 16 words inline, no allocation — zroar stays for u64 id sets
/// (postings, BitmapNode.egids), where the universe really is u64.
pub const Selection = std.StaticBitSet(row_cap);

/// The rows in flight between operators, `width` items each, one per
/// slot of the statement's scope (`expr.Row.absent` in a slot an outer
/// join left unmatched). `append` places a one-table row: its key
/// copied into `bytes` — capacity-pinned while non-empty, growing only
/// to admit ONE oversized row into an EMPTY batch — and its value per
/// `ValueMode`: copied next to the key, borrowed against a pin the
/// source holds for the batch's lifetime, or dropped. Copied and
/// borrowed bytes alike count against `byte_cap`: a borrow holds its
/// block as a copy would hold the bytes. `appendRefs` places whole
/// rows that live elsewhere (the statement arena), the caller's
/// promise. Sources fill it and set the bits; filters clear bits;
/// consumers walk `selected()` (ascending).
pub const Batch = struct {
    allocator: std.mem.Allocator,
    /// Row i's items at i * width. Reserved to row_cap rows of the
    /// widest `width` a reset has asked for; never past it.
    items: std.ArrayList(Item),
    /// Items per row, set by `reset`: a source's rows are one table's,
    /// a join's as many as it has joined.
    width: u8 = 1,
    sel: Selection = Selection.initEmpty(),
    bytes: std.ArrayList(u8),
    /// How many rows a fill may place. The plan root (Materialize)
    /// sets it before every fill: the cap, or what a LIMIT has left.
    /// `reset` leaves it alone; sources read it through `full`.
    row_limit: usize = row_cap,
    /// Set when `append` turned a row away for lack of bytes: the fill
    /// is over even though rows remain below the limit. Sources stop at
    /// the first refusal and stash that row (rows are sequential, so a
    /// smaller one is never offered in its place). Cleared by `reset`.
    no_space: bool = false,
    /// Value bytes held by borrow, outside `bytes`. Cleared by `reset`.
    borrowed: usize = 0,
    /// Rows a count-only source counted instead of appending (see
    /// plan.Options.count_only). Cleared by `reset`.
    counted: u64 = 0,

    pub fn init(allocator: std.mem.Allocator) !Batch {
        var items: std.ArrayList(Item) = .empty;
        try items.ensureTotalCapacityPrecise(allocator, row_cap);
        errdefer items.deinit(allocator);

        var bytes: std.ArrayList(u8) = .empty;
        try bytes.ensureTotalCapacityPrecise(allocator, byte_cap);
        return .{ .allocator = allocator, .items = items, .bytes = bytes };
    }

    pub fn deinit(self: *Batch) void {
        self.items.deinit(self.allocator);
        self.bytes.deinit(self.allocator);
    }

    /// Empty the batch for rows of `width` items; capacity stays (it
    /// never shrinks) and grows once for the first plan wider than any
    /// before.
    pub fn reset(self: *Batch, width: u8) !void {
        utils.clearRetainCap(&self.items);
        utils.clearRetainCap(&self.bytes);
        self.sel = Selection.initEmpty();
        self.no_space = false;
        self.borrowed = 0;
        self.counted = 0;
        self.width = width;
        try self.items.ensureTotalCapacity(
            self.allocator,
            row_cap * @as(usize, width),
        );
    }

    pub fn numRows(self: *const Batch) usize {
        return self.items.items.len / self.width;
    }

    /// Row `i`'s items, in slot order.
    pub fn row(self: *const Batch, i: usize) []const Item {
        return self.items.items[i * self.width ..][0..self.width];
    }

    /// This fill accepts no more rows: the row limit is reached, or a
    /// row was already refused for lack of bytes (`no_space`).
    pub fn full(self: *const Batch) bool {
        return self.no_space or self.numRows() >= self.row_limit;
    }

    /// What `append` does with a row's value. The key is always copied:
    /// a cursor rebuilds it in its own buffer on every advance.
    pub const ValueMode = enum {
        /// Copy it into `bytes` next to the key.
        copy,
        /// Keep the slice as is: the source holds a pin on the storage
        /// behind it for as long as the batch holds the row.
        borrow,
        /// Drop it — a key-only consumer.
        none,
    };

    /// Place `item` as a row with it in `slot` and every other slot
    /// absent — its key copied, its value per `mode` — and select it.
    /// false = no room — the caller keeps the row for the next fill,
    /// and `full` is true from here on. A row larger than the whole
    /// byte cap is admitted only into an EMPTY batch: `SELECT b FROM
    /// rec` over 15 MiB rows is one row per fill, sent and unpinned
    /// before the next is pinned, and nothing slices into `bytes` then,
    /// so growing it for a copy is safe.
    pub fn append(
        self: *Batch,
        item: ItemRef,
        mode: ValueMode,
        slot: u8,
    ) !bool {
        std.debug.assert(slot < self.width);
        if (self.full()) return false;

        const src = item.newest();
        const copied = item.key.primary.len +
            if (mode == .copy) src.value.len else 0;
        const borrowed = if (mode == .borrow) src.value.len else 0;
        const held = self.bytes.items.len + self.borrowed;
        if (held + copied + borrowed > byte_cap and self.numRows() > 0) {
            self.no_space = true;
            return false;
        }
        if (self.bytes.items.len + copied > self.bytes.capacity) {
            std.debug.assert(self.bytes.items.len == 0);
            try self.bytes.ensureTotalCapacity(self.allocator, copied);
        }

        const kstart = self.bytes.items.len;
        self.bytes.appendSliceAssumeCapacity(item.key.primary);
        const primary = self.bytes.items[kstart..][0..item.key.primary.len];

        var value: String = "";
        switch (mode) {
            .copy => {
                const vstart = self.bytes.items.len;
                self.bytes.appendSliceAssumeCapacity(src.value);
                value = self.bytes.items[vstart..][0..src.value.len];
            },
            .borrow => value = src.value,
            .none => {},
        }
        self.borrowed += borrowed;

        self.sel.set(self.numRows());
        const placed: Item = .{
            .key = .{
                .namespace = item.key.namespace,
                .table_id = item.key.table_id,
                .primary = primary,
            },
            .versions = .{ .one = .{
                .ts = src.ts,
                .meta = src.meta,
                .value = value,
            } },
        };
        for (0..self.width) |s| {
            self.items.appendAssumeCapacity(
                if (s == slot) placed else _expr.Row.absent,
            );
        }
        return true;
    }

    /// Place one row of `width` items that live elsewhere, as
    /// `appendRefs` does, and select it. The caller checks `full`.
    pub fn appendRow(self: *Batch, items: []const Item) void {
        std.debug.assert(!self.full() and items.len == self.width);
        self.sel.set(self.numRows());
        self.items.appendSliceAssumeCapacity(items);
    }

    /// Place rows that live elsewhere — `width` items each, no copy,
    /// `bytes` untouched — and select them. Only the row limit bounds
    /// them. Returns how many items were placed; the caller offers the
    /// rest on the next fill.
    pub fn appendRefs(self: *Batch, rows: []const Item) usize {
        const start = self.numRows();
        const n = @min(rows.len / self.width, self.row_limit -| start);
        self.items.appendSliceAssumeCapacity(rows[0 .. n * self.width]);
        self.sel.setRangeValue(.{ .start = start, .end = start + n }, true);
        return n * self.width;
    }

    /// The selected rows, ascending, each its items in slot order. The
    /// batch must not move or be refilled while an iterator is live.
    pub const Selected = struct {
        batch: *const Batch,
        it: Selection.Iterator(.{}),

        pub fn next(self: *Selected) ?[]const Item {
            const i = self.it.next() orelse return null;
            return self.batch.row(i);
        }
    };

    pub fn selected(self: *const Batch) Selected {
        return .{ .batch = self, .it = self.sel.iterator(.{}) };
    }
};

/// A batch row's items copied onto `arloc`, an absent slot as is.
pub fn dupeRow(arloc: std.mem.Allocator, items: []const Item) ![]const Item {
    const out = try arloc.alloc(Item, items.len);
    for (items, out) |*item, *copy| {
        copy.* = if (_expr.Row.present(item)) try item.dupe(arloc) else item.*;
    }
    return out;
}

/// A point read of an index tree: which tree + the memcomparable key.
/// Unique: the entry's value IS the one row key. Non-unique: the entry
/// is a roaring bitmap — every matching egid.
pub const IndexLookup = struct {
    index_table_id: u32,
    key: String,
    unique: bool,
};

/// A range read of an index tree: every entry whose key is in
/// [lo, hi), the memcomparable bounds the planner built from `col op
/// literal` (plan.rangeLookup).
pub const IndexRange = struct {
    index_table_id: u32,
    lo: String,
    hi: String,
    unique: bool,

    /// Tighten to the overlap with `other`, as KeyRange.intersect does:
    /// the larger low bound and the smaller high bound, by byte order.
    pub fn intersect(self: *IndexRange, other: IndexRange) void {
        if (std.mem.order(u8, other.lo, self.lo) == .gt) self.lo = other.lo;
        if (std.mem.order(u8, other.hi, self.hi) == .lt) self.hi = other.hi;
    }
};

/// Bitmap nodes produce a WHOLE egid set — a bitmap already is the
/// batch, and every variant evaluates to one (an egid list touches no
/// index and and_/or_ combine bitmaps, hence not "IndexNode").
pub const BitmapNode = union(enum) {
    index_lookup: IndexLookup,
    index_range: IndexRange,
    /// Literal egids (`egid = N`; IN lists later), built by the planner
    /// and owned by the plan; eval hands out a clone.
    egids: zroar.Bitmap,
    and_: []BitmapNode,
    or_: []BitmapNode,

    /// Frees this node's own bitmaps, recursively.
    pub fn deinit(self: *BitmapNode) void {
        switch (self.*) {
            .egids => |*bm| bm.deinit(),
            .and_, .or_ => |kids| for (kids) |*kid| kid.deinit(),
            .index_lookup, .index_range => {},
        }
    }

    /// Whether any egid in the result came from an index — a missing
    /// row is then corruption (rows and index entries commit
    /// atomically), not an absent literal id.
    pub fn fromIndex(self: *const BitmapNode) bool {
        return switch (self.*) {
            .index_lookup, .index_range => true,
            .egids => false,
            .and_, .or_ => |kids| for (kids) |*kid| {
                if (kid.fromIndex()) break true;
            } else false,
        };
    }

    /// The egid set this node names, OWNED by the caller (tx.allocator).
    /// Pure reads, recorded on the txn: no locks are taken here — not
    /// even on an absent unique key. A reader that finds no row locks
    /// nothing (Postgres's rule too); a concurrent INSERT of that key
    /// lands, and the reader's own later write of it sees the stale
    /// read and gets a serialization failure to retry.
    /// AND folds in place and stops at the first empty result; OR
    /// evaluates every child and unions them in one pass.
    pub fn eval(self: *const BitmapNode, ctx: *ExecCtx) !zroar.Bitmap {
        // One yield point per node: a node's own work is bounded by one
        // index key, but an OR over a long IN list is many nodes.
        try fiber.ctx().maybeYield();

        const alloc = ctx.tx.allocator;
        switch (self.*) {
            .egids => |*bm| return bm.clone(),
            .index_lookup => |lu| return if (lu.unique)
                uniqueLookup(ctx, lu)
            else
                postingLookup(ctx, lu),
            .index_range => |r| return if (r.unique)
                uniqueRange(ctx, r)
            else
                postingRange(ctx, r),
            .and_ => |kids| {
                std.debug.assert(kids.len > 0);
                var acc = try kids[0].eval(ctx);
                errdefer acc.deinit();

                for (kids[1..]) |*kid| {
                    if (acc.isEmpty()) break;
                    var other = try kid.eval(ctx);
                    defer other.deinit();
                    acc.andInPlace(&other);
                }
                return acc;
            },
            .or_ => |kids| {
                std.debug.assert(kids.len > 0);
                var parts: std.ArrayList(zroar.Bitmap) = .empty;
                defer {
                    for (parts.items) |*p| p.deinit();
                    parts.deinit(alloc);
                }

                try parts.ensureTotalCapacity(alloc, kids.len);
                for (kids) |*kid| parts.appendAssumeCapacity(try kid.eval(ctx));
                // Pointers only once the list is complete — appends
                // may have moved it.
                const ptrs = try alloc.alloc(
                    *const zroar.Bitmap,
                    parts.items.len,
                );
                defer alloc.free(ptrs);
                for (parts.items, ptrs) |*p, *q| q.* = p;
                return zroar.Bitmap.fastOr(alloc, ptrs);
            },
        }
    }

    /// `WHERE <unique col> = v`: the entry under the key names the one
    /// row. Absent → empty. The value is the 8 BE egid bytes INSERT
    /// wrote — anything else is corruption, failed loudly rather than
    /// read as "0 rows".
    fn uniqueLookup(ctx: *ExecCtx, lu: IndexLookup) !zroar.Bitmap {
        var bm = try zroar.Bitmap.init(ctx.tx.allocator);
        errdefer bm.deinit();

        var res = try ctx.tx.multiGet(lu.index_table_id, &.{lu.key});
        defer res.deinit();
        const entry = res.item(lu.key) orelse return bm;

        const egid = _key.decodeEgid(entry.newest().value) orelse
            return error.CorruptIndexEntry;
        _ = try bm.set(egid);
        return bm;
    }

    /// `WHERE <indexed col> = v` through a posting bitmap. Recorded as a
    /// point read of the INDEX key, not a scan: any commit changing
    /// this key's membership writes a posting delta under this exact
    /// key, so one identity hash revalidates the whole result on a
    /// later read_ts bump — phantom-free. The txn's own pending delta
    /// folds in with the rest. A corrupt posting fails the statement
    /// loudly.
    fn postingLookup(ctx: *ExecCtx, lu: IndexLookup) !zroar.Bitmap {
        var res = try ctx.tx.multiGet(lu.index_table_id, &.{lu.key});
        defer res.deinit();
        return res.bitmap(ctx.tx.allocator, lu.key);
    }

    /// `WHERE <unique col> op v`: every entry between the bounds, each
    /// naming one row; the cursor merges this txn's pending entries in,
    /// since a unique index's are row-shaped. A range is recorded as a
    /// scan: a key committed into it later is a phantom no point read
    /// would catch on a read_ts bump.
    fn uniqueRange(ctx: *ExecCtx, ir: IndexRange) !zroar.Bitmap {
        const alloc = ctx.tx.allocator;
        var bm = try zroar.Bitmap.init(alloc);
        errdefer bm.deinit();

        ctx.tx.recordScan();
        var cursor = try ctx.tx.forest.openCursor(
            alloc,
            .{ .namespace = ctx.tx.ns, .table_id = ir.index_table_id },
            rangeOf(ctx, ir),
            .{
                .read_ts = ctx.tx.read_ts,
                .pending = try ctx.tx.materializedWrites(),
            },
        );
        defer cursor.deinit();
        while (try cursor.next()) |entry| {
            const egid = _key.decodeEgid(entry.newest().value) orelse
                return error.CorruptIndexEntry;
            _ = try bm.set(egid);
        }
        return bm;
    }

    /// `WHERE <indexed col> op v` through posting bitmaps: one cursor
    /// over the index between the bounds, this txn's pending deltas
    /// merged in, each key's chain folded and unioned. Cheaper than a
    /// table scan while the range is selective, which is the planner's
    /// bet for now.
    fn postingRange(ctx: *ExecCtx, r: IndexRange) !zroar.Bitmap {
        const alloc = ctx.tx.allocator;
        ctx.tx.recordScan();
        var acc = try zroar.Bitmap.init(alloc);
        errdefer acc.deinit();
        var cursor = try ctx.tx.forest.openCursor(
            alloc,
            .{ .namespace = ctx.tx.ns, .table_id = r.index_table_id },
            rangeOf(ctx, r),
            .{
                .read_ts = ctx.tx.read_ts,
                .num_versions = std.math.maxInt(u32),
                .pending = try ctx.tx.materializedWrites(),
            },
        );
        defer cursor.deinit();
        while (try cursor.next()) |entry| {
            // A unit per key: a key is one fold.
            try fiber.ctx().meter();
            var part = try cursor.bitmap(alloc, entry);
            defer part.deinit();
            try acc.orInPlace(&part);
        }
        return acc;
    }

    pub fn rangeOf(ctx: *ExecCtx, r: IndexRange) KeyRange {
        return .{
            .left = .{
                .namespace = ctx.tx.ns,
                .table_id = r.index_table_id,
                .primary = r.lo,
            },
            .right = .{
                .namespace = ctx.tx.ns,
                .table_id = r.index_table_id,
                .primary = r.hi,
            },
        };
    }
};

/// One operator. `next` either fills `b` (sources) or narrows `b.sel`
/// (filters). Its bool says whether THIS batch is valid: true = selected
/// rows (or a count) are in `b`, a partial batch only when the source
/// ran dry; false = `b` is empty, the node is exhausted, and every later
/// call is false too. A false never carries rows, so a caller may stop
/// on it without looking at `b`. ONE Batch per pipeline, owned by the
/// plan root and passed down. `deinit` frees this node's own resources
/// only — the plan deinits every node.
pub const RowNode = union(enum) {
    seq_scan: SeqScan,
    mem_scan: MemScan,
    fetch: Fetch,
    index_join: IndexJoin,
    filter: Filter,
    sort: Sort,
    aggregate: Aggregate,
    materialize: Materialize,

    // Explicit error set: Filter and Materialize recurse into RowNode.next,
    // which an inferred set cannot express (dependency loop).
    pub fn next(self: *RowNode, ctx: *ExecCtx, b: *Batch) anyerror!bool {
        return switch (self.*) {
            .seq_scan => |*n| n.next(ctx, b),
            .mem_scan => |*n| n.next(ctx, b),
            .fetch => |*n| n.next(ctx, b),
            .index_join => |*n| n.next(ctx, b),
            .filter => |*n| n.next(ctx, b),
            .sort => |*n| n.next(ctx, b),
            .aggregate => |*n| n.next(ctx, b),
            .materialize => |*n| n.next(ctx, b),
        };
    }

    /// Frees what the subtree holds — cursors, bitmaps, held rows —
    /// children included: a node owns its child, the plan owns the
    /// root. Node memory itself belongs to the statement arena.
    pub fn deinit(self: *RowNode) void {
        switch (self.*) {
            .seq_scan => |*n| n.deinit(),
            .mem_scan => {},
            .fetch => |*n| n.deinit(),
            .index_join => |*n| n.deinit(),
            .filter => |*n| n.child.deinit(),
            .sort => |*n| n.deinit(),
            .aggregate => |*n| n.child.deinit(),
            .materialize => |*n| n.child.deinit(),
        }
    }
};

/// Snapshot scan of the whole table at read_ts, own pending writes
/// merged in. Recorded on the txn as a scan (SI: a later read_ts bump
/// cannot revalidate it). The residual predicate runs on the cursor's
/// BORROW, so a non-matching row costs nothing — and a matching row's
/// value is never copied either: the cursor is opened pinning, so the
/// storage behind every value it hands out stays held until the next
/// fill releases it (Cursor.releasePins).
pub const SeqScan = struct {
    /// The table scanned and the slot its rows fill.
    table_id: u32,
    slot: u8 = 0,
    pred: ?*const Pred = null,
    /// false = keys only (a DELETE that never reads the row back).
    keep_value: bool = true,
    /// count(*): count the rows that pass `pred` into `Batch.counted`
    /// and hand nothing over.
    count_only: bool = false,
    cursor: ?Forest.Cursor = null,
    /// A pulled row that did not fit: the borrow stays valid until the
    /// next cursor.next, which happens only after it is appended.
    stash: ?Item = null,
    done: bool = false,

    pub fn next(self: *SeqScan, ctx: *ExecCtx, b: *Batch) !bool {
        // The previous batch is consumed: let its values go.
        if (self.cursor) |*c| try c.releasePins();
        _ = ctx.scratch.reset(.retain_capacity);
        try b.reset(ctx.width());
        if (self.done) return false;
        // One yield point per batch: a scan is as long as the table.
        try fiber.ctx().maybeYield();

        if (self.cursor == null) {
            ctx.tx.recordScan();
            self.cursor = try ctx.tx.forest.openCursor(
                ctx.tx.allocator,
                .{ .namespace = ctx.tx.ns, .table_id = self.table_id },
                .all,
                .{
                    .read_ts = ctx.tx.read_ts,
                    .pending = try ctx.tx.materializedWrites(),
                    .pin_values = self.keep_value,
                },
            );
        }
        const cursor = &self.cursor.?;
        if (self.count_only) {
            // Nothing is handed over: the whole range is counted in one
            // call, and the batch carries only the count.
            const fctx = fiber.ctx();
            while (try cursor.next()) |item| {
                // No batch boundary gives a yield point here, and a
                // count with none is a single step as long as the
                // table: nothing can pause or stop it, and its worker
                // serves nobody else.
                try fctx.meter();
                if (self.pred) |pred| {
                    // The whole range in one fill: no batch bounds the
                    // scratch, so each row starts it empty.
                    _ = ctx.scratch.reset(.retain_capacity);
                    if (!try pred.matches(ctx.rowAt(self.slot, item))) continue;
                }
                b.counted += 1;
            }
            self.done = true;
            return b.counted > 0;
        }
        const mode: Batch.ValueMode = if (self.keep_value) .borrow else .none;
        if (self.stash) |*item| {
            // An empty batch admits any single row.
            const ok = try b.append(item, mode, self.slot);
            std.debug.assert(ok);
            self.stash = null;
        }
        while (!b.full()) {
            const item = (try cursor.next()) orelse {
                self.done = true;
                break;
            };
            if (self.pred) |pred| {
                if (!try pred.matches(ctx.rowAt(self.slot, item))) continue;
            }

            if (!try b.append(item, mode, self.slot)) {
                self.stash = item.*;
                break;
            }
        }
        return b.numRows() > 0;
    }

    pub fn deinit(self: *SeqScan) void {
        if (self.cursor) |*c| c.deinit();
        self.cursor = null;
    }
};

/// The rows of a table held in memory for the statement
/// (memtable.zig), in order, each placed by borrow: they live on the
/// statement arena, which outlives every batch. The residual predicate
/// runs on the row where it lies, as a scan's does.
pub const MemScan = struct {
    mem: *const _memtable.MemTable,
    slot: u8 = 0,
    pred: ?*const Pred = null,
    pos: usize = 0,

    pub fn next(self: *MemScan, ctx: *ExecCtx, b: *Batch) !bool {
        _ = ctx.scratch.reset(.retain_capacity);
        try b.reset(ctx.width());
        // One yield point per batch, as a scan has.
        try fiber.ctx().maybeYield();

        const rows = self.mem.rows.items;
        while (self.pos < rows.len and !b.full()) {
            const item = &rows[self.pos];
            if (self.pred) |pred| {
                if (!try pred.matches(ctx.rowAt(self.slot, item))) {
                    self.pos += 1;
                    continue;
                }
            }
            // No room: the row waits for the next fill.
            if (!try b.append(item, .borrow, self.slot)) break;

            self.pos += 1;
        }
        return b.numRows() > 0;
    }
};

/// The rows of every egid a BitmapNode names, egid-ascending — the
/// same order a table scan yields — read a chunk at a time through
/// Txn.multiGet: up to one batch fill of egids per call, so a run of
/// egids in one block costs one block visit. A chunk's rows are
/// borrows under the batch result's pins, copied into the batch as
/// they fit; a chunk's unconsumed tail stays pinned until the next
/// fill. Takes no locks: row locks are Materialize's, on the output.
///
/// TODO: For select count(*) queries, we don't need to fetch the rows. We can
/// just return based on cardinality of the bitmaps.
/// Where a Fetch's egids come from: a set, evaluated once and read in
/// egid order, or an index walked in key order, for a row order the
/// index already has. Either hands out one egid per `next`.
pub const EgidSource = union(enum) {
    set: Set,
    walk: IndexWalk,

    /// The evaluated set and a bookmark into it (the bitmap is
    /// unbounded and rows go out a batch at a time; zroar has no
    /// seek). The iterator points at `bm`: not movable once open.
    pub const Set = struct {
        node: *BitmapNode,
        bm: ?zroar.Bitmap = null,
        it: ?zroar.Iterator = null,
    };

    fn open(self: *EgidSource, ctx: *ExecCtx) !void {
        switch (self.*) {
            .set => |*s| {
                s.bm = try s.node.eval(ctx);
                s.it = s.bm.?.iterator();
            },
            .walk => |*w| try w.open(ctx),
        }
    }

    fn next(self: *EgidSource, ctx: *ExecCtx) !?u64 {
        return switch (self.*) {
            .set => |*s| s.it.?.next(),
            .walk => |*w| try w.next(ctx),
        };
    }

    /// How many egids to expect, for sizing a chunk: a set's size; a
    /// walk's is unknown, so what the caller asked for this fill.
    fn sizeHint(self: *const EgidSource, row_limit: usize) usize {
        return switch (self.*) {
            .set => |s| @intCast(s.bm.?.getCardinality()),
            .walk => row_limit,
        };
    }

    /// Whether every egid came from an index (a missing row is then
    /// corruption, not a literal that named no row).
    fn fromIndex(self: *const EgidSource) bool {
        return switch (self.*) {
            .set => |s| s.node.fromIndex(),
            .walk => true,
        };
    }

    /// Also frees a set's bitmap tree: the planner built it for this
    /// source.
    fn deinit(self: *EgidSource) void {
        switch (self.*) {
            .set => |*s| {
                if (s.bm) |*bm| bm.deinit();
                s.bm = null;
                s.it = null;
                s.node.deinit();
            },
            .walk => |*w| w.deinit(),
        }
    }
};

/// `SELECT * FROM t WHERE n >= 5 ORDER BY n`: the index on n between
/// the bounds, walked in key order — values ascending, then NULL —
/// or, for `ORDER BY n DESC`, in reverse; each key's egids are handed
/// out ascending either way, so rows with equal n come out by egid.
/// The cursor merges this txn's pending entries in, a posting's delta
/// folded over the committed chain; a key whose rows this txn all
/// removed folds to nothing and is passed over. Recorded as a scan,
/// as any range is.
pub const IndexWalk = struct {
    range: IndexRange,
    dir: zdb.kv.Direction = .forward,
    cursor: ?Forest.Cursor = null,
    /// The key in hand's egids and a bookmark into it. The iterator
    /// points at `egids`: not movable once open.
    egids: ?zroar.Bitmap = null,
    it: ?zroar.Iterator = null,

    fn open(self: *IndexWalk, ctx: *ExecCtx) !void {
        const r = self.range;
        ctx.tx.recordScan();
        self.cursor = try ctx.tx.forest.openCursor(
            ctx.tx.allocator,
            .{ .namespace = ctx.tx.ns, .table_id = r.index_table_id },
            BitmapNode.rangeOf(ctx, r),
            .{
                .read_ts = ctx.tx.read_ts,
                .pending = try ctx.tx.materializedWrites(),
                // A posting is its whole chain; a unique entry one row.
                .num_versions = if (r.unique) 1 else std.math.maxInt(u32),
                .direction = self.dir,
            },
        );
    }

    /// The next egid in the walk's order; null at the end of the range.
    fn next(self: *IndexWalk, ctx: *ExecCtx) !?u64 {
        if (self.range.unique) {
            const entry = (try self.cursor.?.next()) orelse return null;
            return _key.decodeEgid(entry.newest().value) orelse
                return error.CorruptIndexEntry;
        }
        while (true) {
            if (self.it) |*it| if (it.next()) |egid| return egid;
            if (!try self.nextKey(ctx)) return null;
        }
    }

    /// The next key's egids, folded. false = the range is done.
    fn nextKey(self: *IndexWalk, ctx: *ExecCtx) !bool {
        const cursor = &self.cursor.?;
        const entry = (try cursor.next()) orelse return false;
        // A unit per key: a key is one fold.
        try fiber.ctx().meter();

        if (self.egids) |*bm| bm.deinit();
        self.egids = null;
        self.it = null;
        self.egids = try cursor.bitmap(ctx.tx.allocator, entry);
        self.it = self.egids.?.iterator();
        return true;
    }

    fn deinit(self: *IndexWalk) void {
        if (self.egids) |*bm| bm.deinit();
        self.egids = null;
        self.it = null;
        if (self.cursor) |*c| c.deinit();
        self.cursor = null;
    }
};

pub const Fetch = struct {
    /// The table the egids are rows of and the slot its rows fill.
    table_id: u32,
    slot: u8 = 0,
    egids: EgidSource,
    pred: ?*const Pred = null,
    keep_value: bool = true,
    /// The chunk in hand: its keys, the batch result, and the next key
    /// to place. `key_bytes` is the storage, 8 bytes per egid key, and
    /// `keys` the slices over it that multiGet takes. Both are sized
    /// once to the chunk capacity — the source's size hint, capped at
    /// one batch fill — and refilled per chunk. Sized to the source
    /// rather than the cap: a point read pulls one egid, and a
    /// cap-sized pair of buffers was a 24 KiB allocation (poison-filled
    /// in a safe build) per statement.
    keys: std.ArrayList(String) = .empty,
    key_bytes: []u8 = &.{},
    res: ?Forest.MultiGet = null,
    chunk_pos: usize = 0,
    opened: bool = false,
    done: bool = false,

    pub fn next(self: *Fetch, ctx: *ExecCtx, batch: *Batch) !bool {
        _ = ctx.scratch.reset(.retain_capacity);
        try batch.reset(ctx.width());
        if (self.done) return false;
        try fiber.ctx().maybeYield();

        if (!self.opened) {
            try self.egids.open(ctx);
            self.opened = true;
            const cap: usize = @max(1, @min(
                batch.row_limit,
                self.egids.sizeHint(batch.row_limit),
            ));
            self.key_bytes = try ctx.arloc.alloc(u8, cap * 8);
            try self.keys.ensureTotalCapacityPrecise(ctx.arloc, cap);
        }

        while (!batch.full()) {
            if (self.res == null) {
                if (!try self.fetchKeys(ctx, batch.row_limit)) {
                    self.done = true;
                    break;
                }
            }
            if (self.chunk_pos == self.keys.items.len) {
                self.res.?.deinit();
                self.res = null;
                continue;
            }
            const key = self.keys.items[self.chunk_pos];
            const item = self.res.?.item(key) orelse {
                self.missing(key);
                self.chunk_pos += 1;
                continue;
            };
            if (self.pred) |p| {
                if (!try p.matches(ctx.rowAt(self.slot, &item))) {
                    self.chunk_pos += 1;
                    continue;
                }
            }
            // A row that does not fit ends the fill and is offered
            // again by the next one (an empty batch admits any row).
            if (!try batch.append(&item, self.valueMode(), self.slot)) break;
            self.chunk_pos += 1;
        }
        return batch.numRows() > 0;
    }

    /// Pull up to `limit` egids from the source into the chunk buffers
    /// and read them in one batch. false = the source is exhausted.
    fn fetchKeys(self: *Fetch, ctx: *ExecCtx, limit: usize) !bool {
        self.keys.clearRetainingCapacity();
        while (self.keys.items.len < @min(limit, self.keys.capacity)) {
            const egid = (try self.egids.next(ctx)) orelse break;
            const key = self.key_bytes[self.keys.items.len * 8 ..][0..8];
            key.* = _key.encodeEgid(egid);
            self.keys.appendAssumeCapacity(key);
        }
        if (self.keys.items.len == 0) return false;
        self.res = try ctx.tx.multiGet(self.table_id, self.keys.items);
        self.chunk_pos = 0;
        return true;
    }

    /// An absent row is a legit empty result when a literal named it,
    /// but CORRUPTION when an index did (rows and entries commit
    /// atomically) — logged loudly, then still skipped so the
    /// statement answers from the rows that do exist.
    fn missing(self: *const Fetch, key: String) void {
        if (!self.egids.fromIndex()) return;
        log.err(
            "corrupt index entry: an index names egid={d}, " ++
                "no such row in table={d}",
            .{ _key.decodeEgid(key).?, self.table_id },
        );
    }

    /// The batch copies each row once, out of the pinned block or
    /// arena the result borrows it from.
    fn valueMode(self: *const Fetch) Batch.ValueMode {
        return if (self.keep_value) .copy else .none;
    }

    pub fn deinit(self: *Fetch) void {
        if (self.res) |*res| res.deinit();
        self.res = null;
        self.egids.deinit();
    }
};

/// `o JOIN c ON o.cust = c.id` with an index on `c.id`. Per fill of
/// the outer child:
///   - The join cell of every outer row is looked up in the inner
///     index: one multiGet for the distinct keys. A NULL cell names
///     no row.
///   - The egids those keys name are read as inner rows a chunk at a
///     time, one multiGet per chunk.
///   - Each outer row goes out beside every inner row its key named
///     (at most one under a unique key) that passes the rest of the
///     match test. Under LEFT an outer row with no pair goes out
///     once, with the inner slot absent.
/// The output is in outer order, inner egids ascending within a row.
/// One fill's pairs can outnumber a batch, so the join keeps its
/// place: the outer rows and the chunk's inner rows stay pinned until
/// the batch they went out in is consumed, which is the next `next`.
/// Reads are recorded as any multiGet's, the index keys and every row,
/// so a key whose membership changes under a read_ts bump fails
/// revalidation.
pub const IndexJoin = struct {
    outer: *RowNode,
    /// The outer expression whose cell is the inner key: `o.cust`.
    key_expr: *const _expr.Node,
    inner: Inner,
    kind: Kind,
    /// The rest of the match test beside the key equality, checked
    /// per pair; null when the equality was all of it.
    match: ?*const Pred = null,

    outer_batch: ?Batch = null,
    /// The fill's lookups and chunks; reset per fill.
    arena: ?std.heap.ArenaAllocator = null,
    fill: ?Fill = null,
    done: bool = false,

    pub const Kind = enum { inner, left };

    pub const Inner = struct {
        /// The rows tree and the slot its rows fill.
        table_id: u32,
        slot: u8,
        /// The index on the join column, read by the outer cell's key.
        index_table_id: u32,
        unique: bool,
    };

    /// One fill of the outer child, looked up: per selected outer row
    /// the egids its key named, and the chunk of them whose rows are
    /// in hand.
    const Fill = struct {
        /// The selected outer rows, by batch index.
        rows: []const u32,
        /// Per outer row, its key's egids; null for a NULL cell or a
        /// cell with no index encoding, which name no row.
        egids: []const ?*const zroar.Bitmap,
        /// The rows [pos, chunk_to) have their inner rows in `res`;
        /// `pos` is the one being paired, `it` its egids and `matched`
        /// whether any pair of it went out.
        pos: usize = 0,
        chunk_to: usize = 0,
        res: ?Forest.MultiGet = null,
        it: ?zroar.Iterator = null,
        matched: bool = false,
    };

    /// Inner rows read per chunk: a batch's worth, so the pinned rows
    /// stay bounded whatever the fan-out.
    const chunk_egids = row_cap;

    pub fn next(self: *IndexJoin, ctx: *ExecCtx, batch: *Batch) anyerror!bool {
        _ = ctx.scratch.reset(.retain_capacity);
        try batch.reset(ctx.width());
        if (self.done) return false;
        try fiber.ctx().maybeYield();

        while (true) {
            if (self.fill == null) {
                if (!try self.fillOuter(ctx)) {
                    self.done = true;
                    return false;
                }
            }
            const fill = &self.fill.?;
            if (fill.pos == fill.chunk_to) {
                if (fill.chunk_to == fill.rows.len) {
                    self.endFill();
                    continue;
                }
                try self.readChunk(ctx);
            }
            try self.pairChunk(ctx, batch);
            // The batch's rows point into this chunk and this outer
            // fill: neither moves on before the batch is consumed.
            if (batch.numRows() > 0) return true;
        }
    }

    /// The next outer fill, its keys looked up: false when the outer
    /// side is exhausted.
    fn fillOuter(self: *IndexJoin, ctx: *ExecCtx) !bool {
        if (self.outer_batch == null) {
            self.outer_batch = try Batch.init(ctx.tx.allocator);
            self.arena = fiber.ctx().newArena();
        }
        const ob = &self.outer_batch.?;
        if (!try self.outer.next(ctx, ob)) return false;

        _ = self.arena.?.reset(.retain_capacity);
        const arloc = self.arena.?.allocator();
        var rows: std.ArrayList(u32) = .empty;
        var it = ob.sel.iterator(.{});
        while (it.next()) |i| try rows.append(arloc, @intCast(i));

        // Every outer row names its key; the distinct keys are probed
        // once and each row points at its key's bitmap.
        var by_key: std.StringArrayHashMapUnmanaged(zroar.Bitmap) = .empty;
        const row_key = try arloc.alloc(?String, rows.items.len);
        for (rows.items, row_key) |i, *rk| {
            rk.* = try self.keyOf(ctx, ob.row(i));
            if (rk.*) |key| _ = try by_key.getOrPut(arloc, key);
        }

        var res = try ctx.tx.multiGet(self.inner.index_table_id, by_key.keys());
        defer res.deinit();
        for (by_key.keys(), by_key.values()) |key, *bm| {
            bm.* = try self.egidsOf(arloc, &res, key);
        }

        const egids = try arloc.alloc(?*const zroar.Bitmap, rows.items.len);
        for (row_key, egids) |rk, *e| {
            e.* = if (rk) |key| by_key.getPtr(key) else null;
        }
        self.fill = .{ .rows = rows.items, .egids = egids };
        return true;
    }

    /// An outer row's index key, or null when it names no inner row: a
    /// NULL cell, or a value the index cannot encode.
    fn keyOf(self: *IndexJoin, ctx: *ExecCtx, outer: []const Item) !?String {
        const arloc = self.arena.?.allocator();
        const cell = try self.key_expr.cell(ctx.row(outer));
        if (cell == .null_value) return null;

        return _key.encodeIndexKey(arloc, cell, null) catch |err| {
            if (err == error.OutOfMemory) return err;
            return null;
        };
    }

    /// The egids under one index key: the unique entry's one row, or
    /// the posting folded. Absent is empty.
    fn egidsOf(
        self: *IndexJoin,
        arloc: std.mem.Allocator,
        res: *const Forest.MultiGet,
        key: String,
    ) !zroar.Bitmap {
        if (!self.inner.unique) return res.bitmap(arloc, key);

        var bm = try zroar.Bitmap.init(arloc);
        const entry = res.item(key) orelse return bm;
        const egid = _key.decodeEgid(entry.newest().value) orelse
            return error.CorruptIndexEntry;
        _ = try bm.set(egid);
        return bm;
    }

    /// The inner rows of the next chunk of outer rows, in one read:
    /// rows are taken until their egids reach `chunk_egids`, one row
    /// at least.
    fn readChunk(self: *IndexJoin, ctx: *ExecCtx) !void {
        const fill = &self.fill.?;
        if (fill.res) |*res| res.deinit();
        fill.res = null;

        const arloc = self.arena.?.allocator();
        // Rows sharing a key share egids: the union names each once,
        // and its cardinality is the rows the chunk really pins.
        var all = try zroar.Bitmap.init(arloc);
        defer all.deinit();
        const from = fill.chunk_to;
        while (fill.chunk_to < fill.rows.len) : (fill.chunk_to += 1) {
            if (all.getCardinality() >= chunk_egids and
                fill.chunk_to > from) break;
            const bm = fill.egids[fill.chunk_to] orelse continue;
            try all.orInPlace(bm);
        }
        var keys: std.ArrayList(String) = .empty;
        var it = all.iterator();
        while (it.next()) |egid| {
            const key = try arloc.create([8]u8);
            key.* = _key.encodeEgid(egid);
            try keys.append(arloc, key);
        }
        fill.res = try ctx.tx.multiGet(self.inner.table_id, keys.items);
        fill.pos = from;
        fill.it = null;
        fill.matched = false;
    }

    /// Pairs of the chunk's rows into `batch` until it is full or the
    /// chunk is done.
    fn pairChunk(self: *IndexJoin, ctx: *ExecCtx, batch: *Batch) !void {
        const fill = &self.fill.?;
        const ob = &self.outer_batch.?;
        const width = ctx.width();
        var items: [max_width]Item = undefined;
        while (fill.pos < fill.chunk_to) {
            if (batch.full()) return;

            const outer = ob.row(fill.rows[fill.pos]);
            if (fill.it == null) {
                if (fill.egids[fill.pos]) |bm| fill.it = bm.iterator();
            }
            const egid = if (fill.it) |*it| it.next() else null;
            const inner_egid = egid orelse {
                if (self.kind == .left and !fill.matched) {
                    batch.appendRow(outer);
                }
                fill.pos += 1;
                fill.it = null;
                fill.matched = false;
                continue;
            };
            // A pair is a unit of work: a key can name a whole table.
            try fiber.ctx().meter();
            const key = _key.encodeEgid(inner_egid);
            const inner = fill.res.?.item(&key) orelse {
                // An index names a row that does not exist: rows and
                // entries commit atomically, so this is corruption,
                // logged and skipped so the rest still answers.
                log.err(
                    "corrupt index entry: an index names egid={d}, " ++
                        "no such row in table={d}",
                    .{ inner_egid, self.inner.table_id },
                );
                continue;
            };
            @memcpy(items[0..width], outer);
            items[self.inner.slot] = inner;
            if (self.match) |pred| {
                if (!try pred.matches(ctx.row(items[0..width]))) continue;
            }
            fill.matched = true;
            batch.appendRow(items[0..width]);
        }
    }

    fn endFill(self: *IndexJoin) void {
        if (self.fill) |*fill| {
            if (fill.res) |*res| res.deinit();
        }
        self.fill = null;
    }

    pub fn deinit(self: *IndexJoin) void {
        self.endFill();
        if (self.outer_batch) |*ob| ob.deinit();
        self.outer_batch = null;
        if (self.arena) |*arena| arena.deinit();
        self.arena = null;
        self.outer.deinit();
    }
};

/// Narrows a batch to the rows that satisfy `pred` — clears bits, copies
/// nothing. For a predicate that cannot sit on a source (post-join);
/// the planner pushes the residual into the source otherwise.
pub const Filter = struct {
    child: *RowNode,
    pred: *const Pred,

    pub fn next(self: *Filter, ctx: *ExecCtx, batch: *Batch) anyerror!bool {
        // A batch whose every row fails yields nothing — pull the next
        // rather than hand back an empty selection.
        while (try self.child.next(ctx, batch)) {
            // Clearing bit i mid-walk is safe: the iterator has already
            // copied the word it is handing bits out of.
            var it = batch.sel.iterator(.{});
            while (it.next()) |i| {
                if (!try self.pred.matches(ctx.row(batch.row(i)))) {
                    batch.sel.unset(i);
                }
            }
            if (batch.sel.count() > 0) return true;
        }
        return false;
    }
};

/// One ORDER BY key: the expression over the row and its direction.
pub const SortKey = struct {
    node: *const _expr.Node,
    desc: bool,
    nulls_first: bool,
};

/// `SELECT * FROM t ORDER BY n DESC, name`: every row of the child,
/// sorted by the keys, then handed out by reference. The first `next`
/// drains the child, keying each row it holds; equal keys stay in the
/// child's order. LIMIT and OFFSET belong to the Materialize above
/// and so apply to the sorted rows.
///
/// With no `max_rows` every row is held. With one, rows past the first
/// `max_rows` of the order are dropped while draining: memory follows
/// the LIMIT, not the table.
pub const Sort = struct {
    child: *RowNode,
    keys: []const SortKey,
    /// LIMIT plus OFFSET: the rows the Materialize above can use.
    max_rows: ?usize = null,
    /// Holds the rows and their key cells, apart from the statement
    /// arena so that the ones dropped give their memory back. Made by
    /// the first `next`.
    row_arena: ?std.heap.ArenaAllocator = null,
    /// The sorted rows, `width` items each, the child's width.
    sorted: ?[]const Item = null,
    width: u8 = 1,
    pos: usize = 0,

    const Keyed = struct { items: []const Item, cells: []const Value };

    pub fn deinit(self: *Sort) void {
        if (self.row_arena) |*arena| arena.deinit();
        self.child.deinit();
    }

    pub fn next(self: *Sort, ctx: *ExecCtx, batch: *Batch) anyerror!bool {
        if (self.sorted == null) self.sorted = try self.gather(ctx, batch);
        try batch.reset(self.width);
        const n = batch.appendRefs(self.sorted.?[self.pos..]);
        self.pos += n;
        return n > 0;
    }

    /// The child's rows, keyed, sorted and cut to `max_rows`.
    fn gather(self: *Sort, ctx: *ExecCtx, batch: *Batch) anyerror![]const Item {
        const max_rows = self.max_rows orelse std.math.maxInt(usize);
        if (max_rows == 0) return &.{};

        const row_limit = batch.row_limit;
        defer batch.row_limit = row_limit;
        // The child's fills take the whole cap whatever the caller's
        // row_limit, which is put back for the handing out.
        batch.row_limit = row_cap;

        self.row_arena = fiber.ctx().newArena();

        var probe = fiber.ctx().newArena();
        defer probe.deinit();

        const fiber_alloc = fiber.ctx().allocator();
        var keyed: std.ArrayList(Keyed) = .empty;
        defer keyed.deinit(fiber_alloc);

        // The cells of the last row a prune kept: from then on a row is
        // keyed where it lies in the batch and copied only when it
        // comes before them.
        var cutoff: ?[]const Value = null;
        while (try self.child.next(ctx, batch)) {
            var it = batch.selected();
            while (it.next()) |items| {
                if (cutoff) |last| {
                    _ = probe.reset(.retain_capacity);
                    const cells = try self.cellsOf(
                        ctx,
                        probe.allocator(),
                        items,
                    );
                    // A tie loses: this row arrived after the one held.
                    if (orderKeys(self.keys, cells, last) != .lt) continue;
                }

                const arloc = self.row_arena.?.allocator();
                const held = try self.keyedIn(ctx, arloc, items);
                try keyed.append(fiber_alloc, held);

                // At twice the rows wanted, a prune frees as many rows
                // as it moves.
                if (keyed.items.len < max_rows *| 2) continue;
                try self.prune(ctx, &keyed, max_rows);
                cutoff = keyed.items[max_rows - 1].cells;
            }
        }
        std.mem.sort(Keyed, keyed.items, self.keys, lessThan);
        self.width = batch.width;

        // ORDER BY n over a whole table: the sort is one unbounded
        // step, charged here so a stop lands before any row goes out.
        try fiber.ctx().maybeYield();

        const first = keyed.items[0..@min(keyed.items.len, max_rows)];
        const rows = try ctx.arloc.alloc(Item, first.len * self.width);
        for (first, 0..) |k, i| {
            @memcpy(rows[i * self.width ..][0..self.width], k.items);
        }
        return rows;
    }

    /// Sorts the rows held and keeps the first `max_rows`, moved to a
    /// fresh arena so that the rest give their memory back.
    fn prune(
        self: *Sort,
        ctx: *ExecCtx,
        keyed: *std.ArrayList(Keyed),
        max_rows: usize,
    ) !void {
        std.mem.sort(Keyed, keyed.items, self.keys, lessThan);
        keyed.shrinkRetainingCapacity(max_rows);

        var arena = fiber.ctx().newArena();
        errdefer arena.deinit();

        for (keyed.items) |*k|
            k.* = try self.keyedIn(ctx, arena.allocator(), k.items);
        self.row_arena.?.deinit();
        self.row_arena = arena;
    }

    /// A row's `items` copied into `arloc` with its key cells, which
    /// are read off the copy since a cell can point into its row.
    fn keyedIn(
        self: *Sort,
        ctx: *ExecCtx,
        arloc: std.mem.Allocator,
        items: []const Item,
    ) !Keyed {
        const copy = try dupeRow(arloc, items);
        return .{ .items = copy, .cells = try self.cellsOf(ctx, arloc, copy) };
    }

    /// The key cells of a row, computed into `arloc`: they outlive the
    /// batch, so not the context's scratch.
    fn cellsOf(
        self: *Sort,
        ctx: *ExecCtx,
        arloc: std.mem.Allocator,
        items: []const Item,
    ) ![]const Value {
        const cells = try arloc.alloc(Value, self.keys.len);
        var row = ctx.row(items);
        row.scratch = arloc;
        for (self.keys, cells) |key, *cell| cell.* = try key.node.cell(row);
        return cells;
    }

    /// Equal keys are not less, which is what leaves them in the
    /// child's order under the stable std.mem.sort.
    fn lessThan(keys: []const SortKey, a: Keyed, b: Keyed) bool {
        return orderKeys(keys, a.cells, b.cells) == .lt;
    }
};

/// The order of two rows by their key cells: the first key that
/// differs decides, reversed under DESC; a NULL goes before every
/// value under NULLS FIRST and after under NULLS LAST, whatever the
/// direction, and two NULLs tie.
pub fn orderKeys(
    keys: []const SortKey,
    a: []const Value,
    b: []const Value,
) std.math.Order {
    for (keys, a, b) |key, x, y| {
        const ord = orderCell(key, x, y);
        if (ord != .eq) return ord;
    }
    return .eq;
}

fn orderCell(key: SortKey, x: Value, y: Value) std.math.Order {
    const x_null = x == .null_value;
    const y_null = y == .null_value;
    if (x_null and y_null) return .eq;
    if (x_null or y_null) return if (x_null == key.nulls_first) .lt else .gt;
    const ord = _expr.compare(x, y);
    return if (key.desc) ord.invert() else ord;
}

/// Every row of the child folded into one row of aggregates. The
/// child's rows have the FROM's shape and are read under `scope`, in
/// a context and batch of this node's own; the row it hands up is
/// `out`'s, the one source of the context it is given. LIMIT and
/// OFFSET sit above it and so apply to that row, as in Postgres.
pub const Aggregate = struct {
    child: *RowNode,
    scope: Scope,
    accs: []_aggregate.Accum,
    out: *_memtable.MemTable,
    done: bool = false,

    pub fn next(self: *Aggregate, ctx: *ExecCtx, b: *Batch) anyerror!bool {
        _ = ctx.scratch.reset(.retain_capacity);
        try b.reset(ctx.width());
        if (self.done) return false;

        self.done = true;
        var child_ctx = ExecCtx{
            .arloc = ctx.arloc,
            .scratch = .init(ctx.tx.allocator),
            .tx = ctx.tx,
            .tbl = self.scope.sources[0].table,
            .scope = self.scope,
            .lock = false,
        };
        defer child_ctx.deinit();

        var batch = try Batch.init(ctx.tx.allocator);
        defer batch.deinit();

        while (try self.child.next(&child_ctx, &batch)) {
            // count(*) alone leaves its rows in `counted` and hands
            // none over (plan.Options.count_only); every other
            // aggregate reads its argument off each row.
            const n = batch.sel.count() + batch.counted;
            for (self.accs) |*acc| if (acc.arg == null) acc.addRows(n);
            var rows = batch.selected();
            while (rows.next()) |items| {
                const row = child_ctx.row(items);
                for (self.accs) |*acc| {
                    if (acc.arg != null) try acc.add(ctx.arloc, row);
                }
            }
        }

        const cells = try ctx.arloc.alloc(Value, self.accs.len);
        for (self.accs, cells) |*acc, *cell| cell.* = try acc.result(ctx.arloc);
        try self.out.append(cells);

        const placed = try b.append(&self.out.rows.items[0], .borrow, 0);
        std.debug.assert(placed);
        return true;
    }
};

/// The root of every plan. Bounds the result (LIMIT) and, when the
/// statement locks (ctx.lock), gathers and locks every row before the
/// first one goes out: the DML write bodies take that slice through
/// gatherAndLockRows before their first tx.put, and FOR UPDATE's
/// emission drives `next` over it. Without the lock a `next` is one
/// bounded fill of the child, passed straight through — no copy, no
/// gather.
pub const Materialize = struct {
    child: *RowNode,
    /// Rows still to produce; null = unbounded.
    remaining: ?usize = null,
    /// OFFSET: rows still to drop before the first one produced.
    skip: usize = 0,
    /// The gathered rows, `width` items each, the child's width.
    rows: ?[]const Item = null,
    width: u8 = 1,
    pos: usize = 0,

    /// One fill of the child. This root is the one writer of the
    /// batch's row_limit, set before every fill: the cap, or under a
    /// LIMIT what remains plus what OFFSET still drops, so a source
    /// places no more than that. A filter above a source can only
    /// clear bits, so selected ≤ placed ≤ remaining and the count stays
    /// exact either way (the filter merely underfills). Nothing left →
    /// false without touching the child: LIMIT 0 opens no cursor and
    /// records no read. A fill OFFSET emptied is pulled again; one a
    /// count-only scan left empty is the count, and goes up as is.
    fn fill(self: *Materialize, ctx: *ExecCtx, batch: *Batch) anyerror!bool {
        while (true) {
            if (self.remaining) |remaining| {
                if (remaining == 0) {
                    try batch.reset(batch.width);
                    return false;
                }
                batch.row_limit = @min(row_cap, remaining +| self.skip);
            } else {
                batch.row_limit = row_cap;
            }
            if (!try self.child.next(ctx, batch)) return false;

            const placed = batch.sel.count();
            self.dropSkipped(batch);
            const kept = batch.sel.count();
            if (self.remaining) |remaining| self.remaining = remaining - kept;
            if (kept > 0 or placed == 0) return true;
        }
    }

    /// `OFFSET 2`: the first two selected rows, across fills, are
    /// unselected.
    fn dropSkipped(self: *Materialize, batch: *Batch) void {
        var it = batch.sel.iterator(.{});
        while (self.skip > 0) : (self.skip -= 1) {
            const i = it.next() orelse return;
            batch.sel.unset(i);
        }
    }

    /// Every selected row of the child, its `width` items copied into
    /// the statement arena (keys and whatever values the source kept),
    /// in the order the child yielded them — an ORDER BY below
    /// survives. A one-table plan's rows are one item each, which is
    /// how the DML bodies read the slice. With ctx.lock every row is
    /// then locked — the OUTPUT rows, so nothing a filter discarded is
    /// ever locked — in (table, key) order, the order that keeps
    /// concurrent statements from cycling, taken from a separate sorted
    /// key list so the rows keep their order; and this returns only
    /// once EVERY lock is held (lockRows may Restart the statement,
    /// which is safe exactly because nothing was written or sent yet).
    /// `batch` is scratch to drive the child.
    pub fn gatherAndLockRows(
        self: *Materialize,
        ctx: *ExecCtx,
        batch: *Batch,
    ) anyerror![]const Item {
        if (self.rows) |rows| return rows;

        var lrows: std.ArrayList(Item) = .empty;
        while (try self.fill(ctx, batch)) {
            var it = batch.selected();
            while (it.next()) |items| {
                const copy = try dupeRow(ctx.arloc, items);
                try lrows.appendSlice(ctx.arloc, copy);
            }
        }
        self.width = batch.width;
        const rows = try lrows.toOwnedSlice(ctx.arloc);
        if (ctx.lock) try lockInKeyOrder(ctx, rows);
        self.rows = rows;
        return rows;
    }

    /// Lock every item of every row ascending by (table, key), whatever
    /// order `items` is in. Both sources already yield ascending keys,
    /// so the sort is one pass in practice; it makes the lock order
    /// this node's own property rather than the child's. Items carry
    /// their table in the key, so a multi-table output needs nothing
    /// more; an absent slot has no row to lock.
    fn lockInKeyOrder(ctx: *ExecCtx, items: []const Item) !void {
        var keys: std.ArrayList(Key) = .empty;
        for (items) |*item| {
            if (_expr.Row.present(item)) try keys.append(ctx.arloc, item.key);
        }

        // Keys are distinct rows, so stability is moot; the unstable
        // sort has no scratch cache to poison-fill per statement.
        std.mem.sortUnstable(Key, keys.items, {}, lessThanKey);
        const hashes = try ctx.arloc.alloc(u64, keys.items.len);
        for (keys.items, hashes) |key, *h| {
            h.* = ctx.tx.rowHash(key.table_id, key.primary);
        }
        try ctx.tx.lockRows(hashes);
    }

    fn lessThanKey(_: void, a: Key, b: Key) bool {
        if (a.table_id != b.table_id) return a.table_id < b.table_id;
        return std.mem.order(u8, a.primary, b.primary) == .lt;
    }

    /// Streaming: the child's next fill, bounded. Locking: the gathered
    /// rows a batch at a time, by reference — they already live in the
    /// arena, so nothing is copied; the first call does the gather.
    pub fn next(
        self: *Materialize,
        ctx: *ExecCtx,
        batch: *Batch,
    ) anyerror!bool {
        if (!ctx.lock) return self.fill(ctx, batch);

        const rows = try self.gatherAndLockRows(ctx, batch);
        try batch.reset(self.width);

        const n = batch.appendRefs(rows[self.pos..]);
        self.pos += n;
        return n > 0;
    }
};
