// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The planner: a bound FROM tree and a predicate in, a tree of exec
//! nodes out. It decides only which rows are READ — index or scan,
//! which side of a join drives. Every node re-checks the predicate
//! placed on it, so a bitmap only has to be a superset of the rows.

const std = @import("std");
const zdb = @import("zdb");

const _aggregate = @import("aggregate.zig");
const _exec = @import("exec.zig");
const _key = @import("key.zig");
const _parse = @import("parse.zig");
const _pred = @import("pred.zig");
const _table = @import("table.zig");
const _value = @import("value.zig");
const String = _value.String;

const _expr = @import("expr.zig");
const _scope = @import("scope.zig");

const BitmapNode = _exec.BitmapNode;
const IndexJoin = _exec.IndexJoin;
const IndexRange = _exec.IndexRange;
const IndexWalk = _exec.IndexWalk;
const Node = _expr.Node;
const Pred = _pred.Pred;
const RowNode = _exec.RowNode;
const Scope = _scope.Scope;
const zroar = zdb.zroar;

/// Planning allocates; a join the index join cannot run is refused
/// (`UnsupportedJoin`), nothing else fails.
pub const Error = error{ OutOfMemory, UnsupportedJoin };

/// The FROM tree bound to the scope: a source is its slot, a join its
/// sides and its bound ON (null for a cross join). dml.zig builds it.
pub const From = union(enum) {
    source: u8,
    join: Join,

    pub const Join = struct {
        kind: _parse.JoinKind,
        left: *const From,
        right: *const From,
        on: ?*const Pred,
    };

    /// The slots under the tree, bit i for slot i.
    pub fn slots(self: *const From) u16 {
        return switch (self.*) {
            .source => |slot| @as(u16, 1) << @intCast(slot),
            .join => |j| j.left.slots() | j.right.slots(),
        };
    }
};

pub const Options = struct {
    /// The statement's snapshot. An index is read only when it is
    /// complete at this ts (`Index.valid_ts <= read_ts`); otherwise its
    /// backfilled entries would be invisible, so the rows are scanned.
    read_ts: u64,
    /// Copy row values into the batch; false only for a key-only
    /// consumer (unindexed DELETE).
    keep_value: bool = true,
    /// LIMIT: stop after this many rows. Under a locking statement
    /// that is how many rows are gathered and locked.
    limit: ?usize = null,
    /// count(*): a sequential scan counts the rows that pass into
    /// `Batch.counted` instead of appending them.
    count_only: bool = false,
    /// ORDER BY keys, first key first; empty = the source's order. Met
    /// by an index walk when one can (walkFor), else by a Sort node.
    order_by: []const _exec.SortKey = &.{},
    /// OFFSET: rows dropped before the first one produced, after the
    /// ordering.
    offset: usize = 0,
    /// The statement's aggregates, when it has them: an Aggregate node
    /// folds the tree's rows into one, and LIMIT and OFFSET apply to
    /// that one above it.
    aggregate: ?_aggregate.Aggregation = null,
};

pub const Plan = struct {
    /// Always a Materialize over the source tree: it bounds the result
    /// and, for a locking statement (ExecCtx.lock), gathers and locks it.
    root: *RowNode,

    /// Frees the tree's resources; the nodes' memory belongs to the
    /// statement arena.
    pub fn deinit(self: *Plan) void {
        self.root.deinit();
    }
};

/// The plan for `pred` (null: every row) over `from`: the source or
/// join, a Sort unless the rows already come in order, a Materialize
/// on top. Everything lives in `arloc`, the statement arena.
pub fn plan(
    arloc: std.mem.Allocator,
    scope: Scope,
    from: *const From,
    pred: ?*const Pred,
    opts: Options,
) Error!Plan {
    var src: *RowNode = undefined;
    var ordered = false;
    switch (from.*) {
        .source => |slot| {
            const leaf = try sourceNode(arloc, scope.sources[slot], pred, opts);
            src = leaf.node;
            ordered = leaf.ordered;
        },
        .join => |*j| src = try joinNode(arloc, scope, j, pred, opts),
    }
    var child = src;
    if (!ordered and opts.order_by.len > 0) {
        child = try arloc.create(RowNode);
        child.* = .{ .sort = .{
            .child = src,
            .keys = opts.order_by,
            .max_rows = if (opts.limit) |limit| limit +| opts.offset else null,
        } };
    }
    if (opts.aggregate) |agg| {
        const node = try arloc.create(RowNode);
        node.* = .{ .aggregate = .{
            .child = child,
            .scope = scope,
            .accs = agg.accs,
            .out = agg.out,
        } };
        child = node;
    }
    const root = try arloc.create(RowNode);
    root.* = .{ .materialize = .{
        .child = child,
        .remaining = opts.limit,
        .skip = opts.offset,
    } };
    return .{ .root = root };
}

const Leaf = struct {
    node: *RowNode,
    /// The node yields rows in `opts.order_by`'s order already.
    ordered: bool,
};

/// One table's rows under `pred`: a memory table is scanned; a stored
/// one by an index walk when it is the ordering, else a fetch over the
/// bitmap `pred` answers to, else a scan. The node fills `source.slot`.
/// For orders(id PRIMARY KEY, cust indexed, amount):
///   WHERE id > 100 ORDER BY id      walk of orders_pkey from 100, ordered
///   WHERE cust = 7 AND amount > 50  fetch of cust = 7's bitmap, filtered
///   WHERE amount > 50               scan
fn sourceNode(
    arloc: std.mem.Allocator,
    source: _scope.Source,
    pred: ?*const Pred,
    opts: Options,
) Error!Leaf {
    const tbl = source.table;
    const node = try arloc.create(RowNode);
    if (source.mem) |mem| {
        // Held in memory: no index to walk or look up, every row read.
        node.* = .{ .mem_scan = .{
            .mem = mem,
            .slot = source.slot,
            .pred = pred,
        } };
        return .{ .node = node, .ordered = false };
    }
    const walk = try walkFor(arloc, tbl, opts.read_ts, pred, opts.order_by);
    if (walk) |w| {
        node.* = .{ .fetch = .{
            .table_id = tbl.key.table_id,
            .slot = source.slot,
            .egids = .{ .walk = w },
            .pred = pred,
            .keep_value = opts.keep_value,
        } };
        return .{ .node = node, .ordered = true };
    }

    var bitmap: ?BitmapNode = null;
    if (pred) |p| bitmap = try bitmapFor(arloc, tbl, opts.read_ts, p);
    errdefer if (bitmap) |*bm| bm.deinit();

    if (bitmap) |bm| {
        const bnode = try arloc.create(BitmapNode);
        bnode.* = bm;
        node.* = .{ .fetch = .{
            .table_id = tbl.key.table_id,
            .slot = source.slot,
            .egids = .{ .set = .{ .node = bnode } },
            .pred = pred,
            .keep_value = opts.keep_value,
        } };
    } else {
        node.* = .{ .seq_scan = .{
            .table_id = tbl.key.table_id,
            .slot = source.slot,
            .pred = pred,
            .keep_value = opts.keep_value,
            .count_only = opts.count_only,
        } };
    }
    return .{ .node = node, .ordered = false };
}

/// A subtree as a join's outer side: every row, with its value, since
/// the join reads the key cell off it; counting and ordering happen
/// above the join.
fn outerNode(
    arloc: std.mem.Allocator,
    scope: Scope,
    from: *const From,
    pred: ?*const Pred,
    opts: Options,
) Error!*RowNode {
    const leaf_opts = Options{ .read_ts = opts.read_ts };
    return switch (from.*) {
        .source => |slot| (try sourceNode(
            arloc,
            scope.sources[slot],
            pred,
            leaf_opts,
        )).node,
        .join => |*j| try joinNode(arloc, scope, j, pred, leaf_opts),
    };
}

/// `left JOIN right ON ...` as an index join driven by the left: the
/// ON (or, under INNER, the WHERE) must equate something on the left
/// to an indexed column of the right; an inner join swaps its sides
/// when that column is on the left. FULL, a joined right side and a
/// join with no such equality are UnsupportedJoin: the hash and loop
/// joins are not built yet.
fn joinNode(
    arloc: std.mem.Allocator,
    scope: Scope,
    j: *const From.Join,
    where: ?*const Pred,
    opts: Options,
) Error!*RowNode {
    if (j.kind == .full) return error.UnsupportedJoin;

    const kind: IndexJoin.Kind = if (j.kind == .left) .left else .inner;
    const on_terms: []const Pred = if (j.on) |on| on.topLevelAnds() else &.{};
    const where_terms: []const Pred = if (where) |w| w.topLevelAnds() else &.{};
    // Under an inner join a WHERE term is as good as an ON term.
    const key_pools = [_][]const Pred{
        on_terms,
        if (kind == .inner) where_terms else &.{},
    };

    var outer = j.left;
    var inner = j.right;
    var key = keyOf(scope, outer, inner, opts.read_ts, &key_pools);
    if (key == null and kind == .inner) {
        key = keyOf(scope, inner, outer, opts.read_ts, &key_pools);
        if (key != null) std.mem.swap(*const From, &outer, &inner);
    }
    const k = key orelse return error.UnsupportedJoin;
    const inner_slot = inner.source;
    const outer_mask = outer.slots();

    var placed = Placed{};
    try placed.put(arloc, kind, outer_mask, k.term, on_terms, .on);
    try placed.put(arloc, kind, outer_mask, k.term, where_terms, .where);

    const outer_pred = try conj(arloc, placed.outer.items);
    const inner_src = scope.sources[inner_slot];
    const node = try arloc.create(RowNode);
    node.* = .{ .index_join = .{
        .outer = try outerNode(arloc, scope, outer, outer_pred, opts),
        .key_expr = k.outer,
        .inner = .{
            .table_id = inner_src.table.key.table_id,
            .slot = inner_slot,
            .index_table_id = k.idx.index_table_id,
            .unique = k.idx.unique,
        },
        .kind = kind,
        .match = try conj(arloc, placed.match.items),
    } };
    const output_pred = (try conj(arloc, placed.output.items)) orelse
        return node;

    const filter = try arloc.create(RowNode);
    filter.* = .{ .filter = .{ .child = node, .pred = output_pred } };
    return filter;
}

/// The equality a join is driven by: an outer expression against a
/// column of the inner source that has a valid index.
const JoinKey = struct {
    term: *const Pred,
    outer: *const Node,
    idx: *const _table.Index,
};

/// The key `outer`'s rows probe `inner` with: null when `inner` is
/// itself a join, or no term in `pools` is a lookup into it.
fn keyOf(
    scope: Scope,
    outer: *const From,
    inner: *const From,
    read_ts: u64,
    pools: []const []const Pred,
) ?JoinKey {
    const slot = switch (inner.*) {
        .source => |slot| slot,
        .join => return null,
    };
    const probe = Probe{
        .inner = scope.sources[slot],
        .outer_mask = outer.slots(),
        .read_ts = read_ts,
    };
    return probe.first(pools);
}

/// What a join looks up with: the outer rows evaluate an expression,
/// the inner source answers it from an index.
const Probe = struct {
    inner: _scope.Source,
    outer_mask: u16,
    read_ts: u64,

    /// The first `=` in `pools` that is a lookup, either way round.
    fn first(self: Probe, pools: []const []const Pred) ?JoinKey {
        for (pools) |terms| for (terms) |*t| {
            if (t.* != .cmp or t.cmp.op != .eq) continue;
            const lhs = t.cmp.lhs;
            const rhs = t.cmp.rhs;
            if (self.key(t, lhs, rhs) orelse self.key(t, rhs, lhs)) |k|
                return k;
        };
        return null;
    }

    /// `outer = inner` as a lookup: `outer` reads only the outer rows,
    /// `inner` is an indexed column of the inner source of the same
    /// type, so the outer cell's key is the index entry's.
    fn key(
        self: Probe,
        term: *const Pred,
        outer: *const Node,
        inner: *const Node,
    ) ?JoinKey {
        const mask = outer.slots();
        if (mask == 0 or mask & ~self.outer_mask != 0) return null;

        const at = switch (inner.*) {
            .column => |at| at,
            else => return null,
        };
        if (at.slot != self.inner.slot or outer.ty() != at.col.ty) return null;
        const idx = validIndex(self.inner.table, at.col, self.read_ts) orelse
            return null;
        return .{ .term = term, .outer = outer, .idx = idx };
    }
};

/// Where a term beside an index join runs: as a filter under the join
/// on the outer rows, as part of the match test per pair, or as a
/// filter over the join's output. A row failing a filter is dropped; a
/// pair failing the match is no match, and under LEFT the outer row
/// still comes out NULL-extended.
const Placement = enum { outer, match, output };

/// Whether a term came from the ON or the WHERE.
const Origin = enum { on, where };

/// Where a term of a join of `kind` may run, given whether it reads
/// the outer rows alone. For
///
///   o LEFT JOIN c ON o.cust = c.id AND o.total > 100 AND c.vip
///   WHERE o.year = 2026 AND c.region IS NULL
///
/// `o.year = 2026` is .outer: an order failing it is out whether or
/// not it matched. `o.total > 100` is .match: it says which orders
/// get a customer, not which exist, so a failing order still comes
/// out NULL-extended. `c.vip` is .match, as any ON term on the inner
/// side. `c.region IS NULL` is .output: it must see the NULLs of the
/// unmatched orders, which no earlier place has. With `o JOIN c`
/// instead of LEFT, an unmatched order is dropped anyway, so ON and
/// WHERE terms place alike: `o.total > 100` becomes .outer and
/// `c.region IS NULL` becomes .match.
fn placement(kind: IndexJoin.Kind, outer_only: bool, from: Origin) Placement {
    if (!outer_only) {
        return if (kind == .left and from == .where) .output else .match;
    }
    return if (kind == .inner or from == .where) .outer else .match;
}

/// A join's terms other than its key, each in the list of its placement.
const Placed = struct {
    outer: std.ArrayList(Pred) = .empty,
    match: std.ArrayList(Pred) = .empty,
    output: std.ArrayList(Pred) = .empty,

    fn put(
        self: *Placed,
        arloc: std.mem.Allocator,
        kind: IndexJoin.Kind,
        outer_mask: u16,
        key: *const Pred,
        terms: []const Pred,
        from: Origin,
    ) Error!void {
        for (terms) |*t| {
            if (t == key) continue;
            const outer_only = t.slots() & ~outer_mask == 0;
            const list = switch (placement(kind, outer_only, from)) {
                .outer => &self.outer,
                .match => &self.match,
                .output => &self.output,
            };
            try list.append(arloc, t.*);
        }
    }
};

/// `terms` as one predicate: null for none, the one alone, else their
/// AND; the terms are copied onto `arloc`.
fn conj(arloc: std.mem.Allocator, terms: []const Pred) Error!?*const Pred {
    if (terms.len == 0) return null;

    const out = try arloc.create(Pred);
    if (terms.len == 1) {
        out.* = terms[0];
        return out;
    }

    out.* = .{ .and_ = try arloc.dupe(Pred, terms) };
    return out;
}

/// `WHERE n > 5 ORDER BY n` with an index on n: the walk in key order
/// IS the ordering, so no sort. Only for one key, a bare indexed
/// column, with a WHERE that is comparisons on that column (each one
/// narrows the walk) or absent; any other term would read the table
/// through the index to filter, which a bitmap plus a sort beats.
fn walkFor(
    arloc: std.mem.Allocator,
    tbl: *const _table.Table,
    read_ts: u64,
    pred: ?*const Pred,
    order_by: []const _exec.SortKey,
) Error!?IndexWalk {
    if (order_by.len != 1) return null;

    const key = order_by[0];
    // Key order is ASC with NULLs last; reversed, DESC with NULLs
    // first. The two other placements sort.
    if (key.desc != key.nulls_first) return null;
    const dir: zdb.kv.Direction = if (key.desc) .reverse else .forward;

    const col = switch (key.node.*) {
        .column => |at| at.col,
        else => return null,
    };
    const idx = validIndex(tbl, col, read_ts) orelse return null;

    var range = IndexRange{
        .index_table_id = idx.index_table_id,
        .lo = _key.values_from,
        .hi = _key.keys_end,
        .unique = idx.unique,
    };
    const terms: []const Pred = if (pred) |p| p.topLevelAnds() else &.{};
    for (terms) |*term| {
        const cmp = switch (term.*) {
            .cmp => |cmp| cmp,
            else => return null,
        };
        if (cmp.lhs.* != .column or cmp.lhs.column.col != col) return null;
        const val = switch (cmp.rhs.*) {
            .value => |val| val,
            else => return null,
        };
        if (val == .null_value) return null;
        const term_range = (try termRange(arloc, idx, cmp.op, val)) orelse
            return null;
        range.intersect(term_range);
    }
    return .{ .range = range, .dir = dir };
}

/// The egid set the indexes answer `pred` with: a SUPERSET of its rows
/// when only part of `pred` is indexable, null when none is and the rows
/// are found by scanning. A leaf is a bare column against a constant;
/// an AND needs one indexable child, an OR needs every one.
fn bitmapFor(
    arloc: std.mem.Allocator,
    tbl: *const _table.Table,
    read_ts: u64,
    pred: *const Pred,
) Error!?BitmapNode {
    switch (pred.*) {
        .cmp => |cmp| {
            const col = switch (cmp.lhs.*) {
                .column => |at| at.col,
                else => return null,
            };
            const val = switch (cmp.rhs.*) {
                .value => |val| val,
                else => return null,
            };
            // `col IS NOT DISTINCT FROM NULL` is `col IS NULL`; any other
            // comparison against NULL is never true (3VL), and an egid
            // is never NULL.
            if (val == .null_value) {
                if (cmp.op != .same or col.isEgid())
                    return try emptySet(arloc);
                return try nullLookup(arloc, tbl, col, read_ts);
            }
            // The egid is the row key: `egid = N` is the one-id set, and
            // a range of them is the table itself, a scan.
            if (col.isEgid()) return switch (cmp.op) {
                .eq, .same => try oneEgid(arloc, val.uint8),
                else => null,
            };
            const idx = validIndex(tbl, col, read_ts) orelse return null;
            return switch (cmp.op) {
                .eq, .same => try lookup(arloc, idx, val),
                .ne, .differs => null,
                .lt, .le, .gt, .ge => try rangeLookup(arloc, idx, cmp.op, val),
            };
        },
        .is_null => |nt| {
            if (nt.negate) return null;
            const col = switch (nt.node.*) {
                .column => |at| at.col,
                else => return null,
            };
            return try nullLookup(arloc, tbl, col, read_ts);
        },
        // `col IS TRUE` is the entry under true; the negated forms
        // would need the NULL entries too, so they scan.
        .bool_test => |bt| {
            if (bt.negate) return null;
            const col = switch (bt.node.*) {
                .column => |at| at.col,
                else => return null,
            };
            if (bt.is == .unknown)
                return try nullLookup(arloc, tbl, col, read_ts);
            const idx = validIndex(tbl, col, read_ts) orelse return null;
            return try lookup(arloc, idx, .{ .bool_ = bt.is == .true_ });
        },
        .and_ => |kids| return try andOf(arloc, tbl, read_ts, kids),
        .or_ => |kids| return try orOf(arloc, tbl, read_ts, kids),
        // NOT of an index set would need the rows outside it: a scan.
        // LIKE too, until a literal prefix reads the index as a range.
        .not, .like => return null,
        .never => return try emptySet(arloc),
    }
}

/// `col IS NULL` from an index: the posting under the NULL tag key,
/// or under a unique index its key per NULL row, all of them in
/// [values_end, keys_end).
fn nullLookup(
    arloc: std.mem.Allocator,
    tbl: *const _table.Table,
    col: *const _table.Column,
    read_ts: u64,
) Error!?BitmapNode {
    const idx = validIndex(tbl, col, read_ts) orelse return null;
    if (!idx.unique) return try lookup(arloc, idx, .null_value);
    return .{ .index_range = .{
        .index_table_id = idx.index_table_id,
        .lo = _key.values_end,
        .hi = _key.keys_end,
        .unique = true,
    } };
}

/// The index on `col` that is complete at `read_ts`, if any. An index
/// still being built, or built from a snapshot after read_ts, is
/// maintained by DML but must not be read: its backfilled entries sit
/// at ts = valid_ts, invisible to an older snapshot.
fn validIndex(
    tbl: *const _table.Table,
    col: *const _table.Column,
    read_ts: u64,
) ?*const _table.Index {
    for (tbl.indexes) |*idx| {
        if (idx.column == col and idx.valid_ts <= read_ts) return idx;
    }
    return null;
}

/// The entry of `idx` under `val`'s key — null when `val` has no
/// memcomparable encoding (interval): then the rows are found by
/// scanning.
fn lookup(
    arloc: std.mem.Allocator,
    idx: *const _table.Index,
    val: _value.Value,
) Error!?BitmapNode {
    const key = _key.encodeIndexKey(arloc, val, null) catch |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
        return null;
    };
    const node = BitmapNode{ .index_lookup = .{
        .index_table_id = idx.index_table_id,
        .key = key,
        .unique = idx.unique,
    } };
    return node;
}

/// `col op v` on an index, for `< <= > >=`: the entries between two
/// memcomparable bounds, [lo, hi), read into one bitmap. `=` is
/// lookup's, a point read.
fn rangeLookup(
    arloc: std.mem.Allocator,
    idx: *const _table.Index,
    op: _parse.CmpOp,
    val: _value.Value,
) Error!?BitmapNode {
    std.debug.assert(op != .eq and op != .same);
    const range = (try termRange(arloc, idx, op, val)) orelse return null;
    return .{ .index_range = range };
}

/// The index-key bounds [lo, hi) of `col op v`, for `= < <= > >=`;
/// null for `<>` and for a value with no key encoding. Value keys all
/// sort before NULL's tag, so an open side ends at key.values_from or
/// values_end; the key plus a zero byte is the next key up, which makes
/// a bound exclusive on the left or inclusive on the right.
fn termRange(
    arloc: std.mem.Allocator,
    idx: *const _table.Index,
    op: _parse.CmpOp,
    val: _value.Value,
) Error!?IndexRange {
    const key = _key.encodeIndexKey(arloc, val, null) catch |err| {
        if (err == error.OutOfMemory) return error.OutOfMemory;
        return null;
    };
    const after = try std.mem.concat(arloc, u8, &.{ key, &.{0} });
    const lo: String, const hi: String = switch (op) {
        .eq, .same => .{ key, after },
        .lt => .{ _key.values_from, key },
        .le => .{ _key.values_from, after },
        .gt => .{ after, _key.values_end },
        .ge => .{ key, _key.values_end },
        .ne, .differs => return null,
    };
    return .{
        .index_table_id = idx.index_table_id,
        .lo = lo,
        .hi = hi,
        .unique = idx.unique,
    };
}

/// `egid = N`: the one-id set. Literal sets are built here and owned
/// by the plan; Fetch evaluates them by clone.
fn oneEgid(arloc: std.mem.Allocator, egid: u64) Error!BitmapNode {
    var bm = try zroar.Bitmap.init(arloc);
    errdefer bm.deinit();
    _ = try bm.set(egid);
    return .{ .egids = bm };
}

/// No row at all — a comparison against NULL. Reads nothing, records
/// nothing.
fn emptySet(arloc: std.mem.Allocator) Error!BitmapNode {
    return .{ .egids = try zroar.Bitmap.init(arloc) };
}

fn isEmptySet(node: BitmapNode) bool {
    return node == .egids and node.egids.isEmpty();
}

/// AND: the intersection of every indexable child — a superset of the
/// AND's rows when some child is not. One empty child empties it all
/// and is then the whole answer: nothing is read for the others. Two
/// ranges on one index become the one range between them (narrowRange).
fn andOf(
    arloc: std.mem.Allocator,
    tbl: *const _table.Table,
    read_ts: u64,
    kids: []const Pred,
) Error!?BitmapNode {
    var nodes: std.ArrayList(BitmapNode) = .empty;
    errdefer deinitNodes(arloc, &nodes);

    for (kids) |*kid| {
        var node = (try bitmapFor(arloc, tbl, read_ts, kid)) orelse continue;
        errdefer node.deinit();
        if (isEmptySet(node)) {
            deinitNodes(arloc, &nodes);
            return node;
        }
        if (node == .index_range and narrowRange(nodes.items, node.index_range))
            continue;
        try nodes.append(arloc, node);
    }
    if (nodes.items.len == 0) return null;
    return try collapse(arloc, &nodes, .and_);
}

/// `n BETWEEN 2 AND 5` reaches andOf as `n >= 2 AND n <= 5`, two
/// ranges on one index, [2, end) and [start, 5]: one read of [2, 5]
/// answers both. Narrows the range already in `nodes` on the same
/// index to the overlap and reports whether `range` was taken up.
fn narrowRange(nodes: []BitmapNode, range: _exec.IndexRange) bool {
    for (nodes) |*node| {
        if (node.* != .index_range) continue;
        if (node.index_range.index_table_id != range.index_table_id) continue;
        node.index_range.intersect(range);
        return true;
    }
    return false;
}

/// OR: the union of every child — only when each one is indexable,
/// or the rows the rest would add are lost. An empty child adds
/// nothing and is dropped.
fn orOf(
    arloc: std.mem.Allocator,
    tbl: *const _table.Table,
    read_ts: u64,
    kids: []const Pred,
) Error!?BitmapNode {
    var nodes: std.ArrayList(BitmapNode) = .empty;
    errdefer deinitNodes(arloc, &nodes);
    for (kids) |*kid| {
        var node = (try bitmapFor(arloc, tbl, read_ts, kid)) orelse {
            deinitNodes(arloc, &nodes);
            return null;
        };
        errdefer node.deinit();
        if (isEmptySet(node)) {
            node.deinit();
            continue;
        }
        try nodes.append(arloc, node);
    }
    if (nodes.items.len == 0) return try emptySet(arloc);
    return try collapse(arloc, &nodes, .or_);
}

/// One node stands alone; more are joined under `tag`. Consumes the
/// list.
fn collapse(
    arloc: std.mem.Allocator,
    nodes: *std.ArrayList(BitmapNode),
    comptime tag: std.meta.Tag(BitmapNode),
) Error!BitmapNode {
    std.debug.assert(nodes.items.len > 0);
    if (nodes.items.len == 1) {
        const one = nodes.items[0];
        nodes.deinit(arloc);
        return one;
    }
    const kids = try nodes.toOwnedSlice(arloc);
    return @unionInit(BitmapNode, @tagName(tag), kids);
}

fn deinitNodes(
    arloc: std.mem.Allocator,
    nodes: *std.ArrayList(BitmapNode),
) void {
    for (nodes.items) |*node| node.deinit();
    nodes.deinit(arloc);
}
