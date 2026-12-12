// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! A table's statistics (`buffers.SstStats`): what a planner reads of
//! the table without opening a block. `StatsBuilder` gathers one SST's
//! record as the table is built; the builder hands it every key through
//! `add` and the index takes `finish`'s bytes. `mergeSsts` folds the
//! records up a level, SSTs' into a tree's (`Tree.refreshStats`) and
//! `mergeTrees` trees' into a table's (`Forest.refreshTableStats`). One
//! fold for both, so a field is merged here or not at all: counters
//! add, sketches union, bounds take the extremes, histograms and heavy
//! keys merge as the sketches do, column records by id. A merge's
//! result is on the caller's arena: the records read may belong to a
//! table about to be retired. Nothing here is consulted by a flush, a
//! compaction or a read.

const std = @import("std");
const utils = @import("utils");
const String = utils.String;
const zroar = @import("zroar");
const kv = @import("../kv.zig");
const Version = kv.Version;
const _buffers = @import("../buffers.gen.zig");
const _sketch = @import("../sketch.zig");
const _builder = @import("builder.zig");

const ColumnStatsStruct = _buffers.ColumnStatsStruct;
const IndexStatsStruct = _buffers.IndexStatsStruct;
const SstStatsStruct = _buffers.SstStatsStruct;
const MergedStatsStruct = _buffers.MergedStatsStruct;

const log = std.log.scoped(.table_stats);

/// Keys a table needs before the statistics that carry keys are
/// written: below this a 64-boundary histogram is noise and its bytes
/// are not worth the 1% of the table they would be.
pub const min_keys: u32 = 4096;
/// Heavy keys kept per table, and the share of `posting_card` a key
/// needs to be one.
pub const max_heavy = 32;
pub const heavy_share = 256;
/// Common values a column record keeps (`buffers.ColumnStats`), the
/// layer above's Postgres-style most-common-values list, merged to the
/// same cap.
pub const max_common_values = 16;

/// What the layer above makes of a `rows` table's live rows while the
/// table is built: zdb does not know a row's columns, the SQL layer
/// does. A runtime interface, so a test has a counting fake. One
/// state per table built; `finish` or `drop` ends it.
pub const Sink = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        /// A state for a table of this tree, on `alloc` (the builder's,
        /// so the memory is the job's), or null to pass on the tree (one
        /// the layer has no schema for).
        begin: *const fn (
            ptr: *anyopaque,
            alloc: std.mem.Allocator,
            namespace: u64,
            tree_id: u64,
        ) ?*anyopaque,
        /// One live row: its key and the value of its newest version,
        /// borrowed for the call.
        row: *const fn (
            state: *anyopaque,
            primary: String,
            value: String,
        ) anyerror!void,
        /// The state's statistics on `alloc` (the caller's, who frees
        /// them), releasing the state whether or not it succeeded.
        finish: *const fn (
            state: *anyopaque,
            alloc: std.mem.Allocator,
        ) anyerror![]_buffers.ColumnStatsStruct,
        /// Release the state without writing.
        drop: *const fn (state: *anyopaque) void,
    };

    pub fn begin(
        self: Sink,
        alloc: std.mem.Allocator,
        namespace: u64,
        tree_id: u64,
    ) ?*anyopaque {
        return self.vtable.begin(self.ptr, alloc, namespace, tree_id);
    }

    pub fn row(
        self: Sink,
        state: *anyopaque,
        primary: String,
        value: String,
    ) !void {
        return self.vtable.row(state, primary, value);
    }

    pub fn finish(
        self: Sink,
        state: *anyopaque,
        alloc: std.mem.Allocator,
    ) ![]_buffers.ColumnStatsStruct {
        return self.vtable.finish(state, alloc);
    }

    pub fn drop(self: Sink, state: *anyopaque) void {
        self.vtable.drop(state);
    }
};

pub const StatsBuilder = struct {
    alloc: std.mem.Allocator,
    kind: _buffers.TreeKindEnum,
    /// The tree the table is for and the sink its rows go to, from the
    /// builder's config; a builder on its own has no sink.
    namespace: u64,
    tree_id: u64,
    sink: ?Sink,
    /// The sink's state for this table, asked for on the first live
    /// row; `sink_asked` keeps a pass from being asked again.
    sink_state: ?*anyopaque = null,
    sink_asked: bool = false,
    /// The sink's records from `finish`, on `alloc`; the record's
    /// `rows.column_stats` points at them.
    column_stats: []_buffers.ColumnStatsStruct = &.{},
    /// The record as the index stores it: the counters filled as keys
    /// arrive, `rows` or `index` assembled at `finish` from the buffers
    /// below, which it points at and never frees.
    out: _buffers.SstStatsStruct = .{},
    /// A `rows` table's egids whose newest version is a tombstone;
    /// created on the first one.
    tombstoned_bm: ?zroar.Bitmap = null,
    /// An index table's sketch and histogram of its keys. A rows
    /// table's keys are egids, whose spread no plan asks about and
    /// whose count the egid bitmap has exactly, so both stay empty.
    key_hll: _sketch.Hll,
    key_hist: _sketch.Histogram,
    /// An index table's postings: the rows they name, their extent,
    /// how many states have 1 row, 2-3, 4-7, ... A unique index's are
    /// one row each; a posting table also keeps the histogram by rows
    /// and the heaviest keys.
    posting_card: i64 = 0,
    egid_span: u64 = 0,
    fan_out: [16]u32 = .{0} ** 16,
    key_card_hist: _sketch.Histogram,
    heavy: std.ArrayList(_sketch.Point) = .empty,
    /// Where `finish` serializes the sketch; `index.key_hll` points in.
    hll_bytes: std.ArrayList(u8) = .empty,

    pub fn init(
        alloc: std.mem.Allocator,
        cfg: _builder.Config,
    ) StatsBuilder {
        return .{
            .alloc = alloc,
            .kind = cfg.kind,
            .namespace = cfg.namespace,
            .tree_id = cfg.tree_id,
            .sink = cfg.stats_sink,
            .key_hll = _sketch.Hll.init(alloc),
            .key_hist = _sketch.Histogram.init(alloc),
            .key_card_hist = _sketch.Histogram.init(alloc),
        };
    }

    /// Whether the keys are indexed values rather than egids.
    fn isIndex(self: *const StatsBuilder) bool {
        return switch (self.kind) {
            .unique_index, .posting_index => true,
            else => false,
        };
    }

    pub fn deinit(self: *StatsBuilder) void {
        if (self.tombstoned_bm) |*bm| bm.deinit();
        self.key_hll.deinit();
        self.key_hist.deinit();
        self.key_card_hist.deinit();
        for (self.heavy.items) |p| self.alloc.free(p.key);
        self.heavy.deinit(self.alloc);
        self.hll_bytes.deinit(self.alloc);
        self.dropSink();
        self.freeColumnStats();
    }

    /// Back to empty for the next table, keeping capacity.
    pub fn reset(self: *StatsBuilder) void {
        self.out = .{};
        self.posting_card = 0;
        self.egid_span = 0;
        self.fan_out = .{0} ** 16;
        // A bitmap cannot be emptied in place; the next tombstone
        // makes a new one.
        if (self.tombstoned_bm) |*bm| bm.deinit();
        self.tombstoned_bm = null;
        self.key_hll.reset();
        self.key_hist.reset();
        self.key_card_hist.reset();
        for (self.heavy.items) |p| self.alloc.free(p.key);
        utils.clearRetainCap(&self.heavy);
        utils.clearRetainCap(&self.hll_bytes);
        self.dropSink();
        self.freeColumnStats();
    }

    fn freeColumnStats(self: *StatsBuilder) void {
        for (self.column_stats) |*cs| cs.deinit(self.alloc);
        self.alloc.free(self.column_stats);
        self.column_stats = &.{};
    }

    /// Count one key of the table with the versions written for it,
    /// newest first. The key counts by its newest version, what a read
    /// at the table's own time sees of it; a tombstoned row's egid also
    /// goes into the bitmap the tree's live count subtracts; a posting
    /// key's rows are its versions' net (`addPosting`), and a unique
    /// key's state is the one row it names.
    pub fn add(
        self: *StatsBuilder,
        primary: String,
        vers: []const Version,
    ) !void {
        const newest = vers[0];
        self.out.distinct_keys += 1;
        switch (newest.meta.kind) {
            .state => {
                self.out.state_keys += 1;
                self.out.value_bytes += newest.value.len;
                if (self.kind == .rows) self.sinkRow(primary, newest.value);
            },
            .delta => self.out.delta_keys += 1,
            .deleted => {
                self.out.deleted_keys += 1;
                if (self.kind == .rows) {
                    if (self.tombstoned_bm == null) {
                        self.tombstoned_bm = try zroar.Bitmap.init(self.alloc);
                    }
                    const egid = std.mem.readInt(u64, primary[0..8], .big);
                    _ = try self.tombstoned_bm.?.set(egid);
                }
            },
            // The fourth u2 value, which no writer produces: counted as
            // a key and nothing else.
            _ => {},
        }
        if (self.isIndex()) {
            try self.key_hll.add(kv.bloomHash(primary));
            try self.key_hist.add(primary, 1);
            switch (self.kind) {
                .posting_index => if (newest.meta.isRoaring()) {
                    try self.addPosting(primary, vers);
                },
                // One state is one row: cardinality 1, span 1, bucket 0.
                .unique_index => if (newest.meta.isState()) {
                    self.posting_card += 1;
                    self.egid_span += 1;
                    self.fan_out[0] += 1;
                },
                else => {},
            }
        }
    }

    /// A live row to the sink. Every row goes, whatever the table turns
    /// out to weigh: how many keys it ends with is known only at
    /// `finish`, which is where the gate applies to what is written.
    /// A sink that fails costs the table its column statistics, not
    /// the flush or compaction building it: they are a hint.
    fn sinkRow(self: *StatsBuilder, primary: String, value: String) void {
        const sink = self.sink orelse return;
        if (!self.sink_asked) {
            self.sink_asked = true;
            self.sink_state = sink.begin(
                self.alloc,
                self.namespace,
                self.tree_id,
            );
        }
        const state = self.sink_state orelse return;
        sink.row(state, primary, value) catch |err| {
            self.sinkFailed("row", err);
            sink.drop(state);
            self.sink_state = null;
        };
    }

    fn sinkFailed(self: *StatsBuilder, what: String, err: anyerror) void {
        log.warn(
            "stats sink {s} failed for tree {d}/{d}: {t}; " ++
                "the table gets no column stats",
            .{ what, self.namespace, self.tree_id, err },
        );
    }

    /// End the sink's state without writing, for a table abandoned or
    /// reset.
    fn dropSink(self: *StatsBuilder) void {
        if (self.sink_state) |state| self.sink.?.drop(state);
        self.sink_state = null;
        self.sink_asked = false;
    }

    /// The rows a posting's versions in this table cover: the deltas'
    /// net down to the first terminal, plus a state's cardinality,
    /// extent and fan-out bucket when the terminal is one. Over a tree
    /// the tables' totals then add up to the folded rows, whether a
    /// key's chain sits in one table or several. Bytes that do not
    /// decode count nothing: the statistics are a hint; the write gate
    /// (zdb/validate.zig) and the fold answer for the data.
    fn addPosting(
        self: *StatsBuilder,
        primary: String,
        vers: []const Version,
    ) !void {
        var net: i64 = 0;
        var rows: u64 = 0;
        for (vers) |ver| {
            if (!ver.meta.isRoaring()) continue;
            if (ver.meta.isDelta()) {
                const rd = _buffers.RoaringDeltaReader.init(ver.value, 0) catch
                    continue;
                net += @as(i64, rd.addsLen()) - @as(i64, rd.removesLen());
                continue;
            }
            if (ver.meta.isState()) {
                rows = try self.addState(primary, ver.value);
            }
            break;
        }
        self.posting_card += @as(i64, @intCast(rows)) + net;
        const weight: u64 = @intCast(@max(@as(i64, @intCast(rows)) + net, 0));
        try self.key_card_hist.add(primary, weight);
    }

    /// A state's rows into the extent, fan-out and heavy keys; returns
    /// its cardinality, 0 for bytes that do not decode.
    fn addState(self: *StatsBuilder, primary: String, value: String) !u64 {
        // zroar reads its buffer in place when it is 8-byte aligned,
        // as the rollup's output is; a state kept verbatim from a
        // block sits at any offset and is copied.
        var bm = if (@intFromPtr(value.ptr) % 8 == 0)
            zroar.Bitmap.fromBuffer(
                self.alloc,
                @alignCast(value),
                .borrow,
            ) catch return 0
        else
            zroar.Bitmap.fromBufferCopy(self.alloc, value) catch return 0;
        defer bm.deinit();

        const rows = bm.getCardinality();
        if (rows == 0) return 0;

        const lo = bm.minimum() orelse return 0;
        const hi = bm.maximum() orelse return 0;
        self.egid_span += hi - lo + 1;

        const bucket: usize = @min(15, std.math.log2_int(u64, rows));
        self.fan_out[bucket] += 1;
        try self.offerHeavy(primary, rows);
        return rows;
    }

    /// Keep `primary` among the `max_heavy` keys with the most rows so
    /// far, replacing the lightest when full. Which of them are heavy
    /// is decided at `finish`, once the rows are known.
    fn offerHeavy(self: *StatsBuilder, primary: String, rows: u64) !void {
        if (self.heavy.items.len < max_heavy) {
            try self.heavy.append(self.alloc, .{
                .key = try self.alloc.dupe(u8, primary),
                .count = rows,
            });
            return;
        }
        var lightest: usize = 0;
        for (self.heavy.items, 0..) |p, i| {
            if (p.count < self.heavy.items[lightest].count) lightest = i;
        }
        const slot = &self.heavy.items[lightest];
        if (rows <= slot.count) return;
        const key = try self.alloc.dupe(u8, primary);
        self.alloc.free(slot.key);
        slot.* = .{ .key = key, .count = rows };
    }

    /// The record serialized into `index_bytes` as a child of the
    /// index, returning its offset for `TableIndexWriter.setStats`.
    /// `last_key` closes the histograms. An index table writes `index`:
    /// the sketch, the row total, extent and fan-out always, the
    /// histograms and heavy keys past `min_keys`. A rows table writes
    /// `rows`: its tombstoned egids, and past the gate the sink's column
    /// statistics.
    pub fn finish(
        self: *StatsBuilder,
        last_key: String,
        index_bytes: *std.ArrayList(u8),
    ) !u32 {
        const past_gate = self.out.distinct_keys >= min_keys;
        if (self.isIndex()) {
            try self.key_hll.toBytes(&self.hll_bytes);
            var index: _buffers.IndexStatsStruct = .{
                .key_hll = self.hll_bytes.items,
                .ndistinct = try self.key_hll.estimate(),
                .posting_card = self.posting_card,
                .egid_span = self.egid_span,
                .fan_out_hist = &self.fan_out,
            };
            if (past_gate) {
                try self.key_hist.finish(last_key);
                index.key_hist = self.key_hist.points.items;
                if (self.kind == .posting_index) {
                    try self.key_card_hist.finish(last_key);
                    index.key_card_hist = self.key_card_hist.points.items;
                    self.keepHeavy();
                    index.heavy_keys = self.heavy.items;
                }
            }
            self.out.index = index;
        } else {
            var rows: _buffers.RowsStatsStruct = .{};
            if (self.tombstoned_bm) |*bm| {
                try bm.compact();
                rows.tombstoned_egids = bm.toBuffer();
            }
            rows.column_stats = self.finishSink(past_gate);
            self.out.rows = rows;
        }
        return self.out.marshalTo(self.alloc, index_bytes);
    }

    /// The sink's column statistics for the table, empty when there is
    /// no state or the table stays under the gate. `finish` releases the
    /// state either way; only `drop` is ours to call under the gate.
    fn finishSink(
        self: *StatsBuilder,
        past_gate: bool,
    ) []_buffers.ColumnStatsStruct {
        const state = self.sink_state orelse return &.{};
        self.sink_state = null;
        if (!past_gate) {
            self.sink.?.drop(state);
            return &.{};
        }

        self.column_stats = self.sink.?.finish(state, self.alloc) catch |err| {
            self.sinkFailed("finish", err);
            return &.{};
        };
        return self.column_stats;
    }

    /// Drop the candidates that are not heavy: a heavy key holds a
    /// `heavy_share`th of the table's rows.
    fn keepHeavy(self: *StatsBuilder) void {
        const rows: u64 = @intCast(@max(self.posting_card, 0));
        var kept: usize = 0;
        for (self.heavy.items) |p| {
            if (p.count > rows / heavy_share) {
                self.heavy.items[kept] = p;
                kept += 1;
            } else {
                self.alloc.free(p.key);
            }
        }
        self.heavy.items.len = kept;
    }
};

/// `records` as one, on `arloc`. A `rows` record's tombstoned egids
/// are not merged: the live count that reads them is the tree's
/// (`MergedStats.rows_live`), off the bitmaps themselves.
pub fn mergeSsts(
    arloc: std.mem.Allocator,
    records: []const SstStatsStruct,
) !SstStatsStruct {
    var out: SstStatsStruct = .{};
    var index: ?IndexMerge = null;
    // A rows table's record has `rows` even with no column to show, so
    // the merge does too.
    var has_rows = false;
    var columns: std.AutoArrayHashMapUnmanaged(u32, ColumnMerge) = .empty;
    for (records) |rec| {
        out.distinct_keys += rec.distinct_keys;
        out.state_keys += rec.state_keys;
        out.delta_keys += rec.delta_keys;
        out.deleted_keys += rec.deleted_keys;
        out.value_bytes += rec.value_bytes;
        if (rec.index) |ix| {
            if (index == null) index = IndexMerge.init(arloc);
            try index.?.add(ix);
        }
        const rows = rec.rows orelse continue;
        has_rows = true;
        for (rows.column_stats) |cs| {
            const slot = try columns.getOrPut(arloc, cs.column_id);
            if (!slot.found_existing) {
                slot.value_ptr.* = ColumnMerge.init(arloc);
            }
            try slot.value_ptr.add(cs);
        }
    }
    if (index) |*ix| out.index = try ix.finish();
    if (has_rows) {
        const merged = try arloc.alloc(ColumnStatsStruct, columns.count());
        for (merged, columns.keys(), columns.values()) |*m, id, *cm| {
            m.* = try cm.finish(id);
        }
        out.rows = .{ .column_stats = merged };
    }
    return out;
}

/// The trees' aggregates as a table's, on `arloc`: the live rows and
/// bytes add, since the trees partition the table, the newest version
/// wins, and the records merge.
pub fn mergeTrees(
    arloc: std.mem.Allocator,
    trees: []const MergedStatsStruct,
) !MergedStatsStruct {
    var out: MergedStatsStruct = .{};
    var records: std.ArrayList(SstStatsStruct) = .empty;
    for (trees) |tree| {
        out.rows_live += tree.rows_live;
        out.tree_bytes += tree.tree_bytes;
        out.as_of_ts = @max(out.as_of_ts, tree.as_of_ts);
        if (tree.sst) |rec| try records.append(arloc, rec);
    }
    if (records.items.len > 0) {
        out.sst = try mergeSsts(arloc, records.items);
    }
    return out;
}

/// Bytes of a live row, the 8-byte egid key included; 0 before any
/// state has been counted.
pub fn bytesPerRow(rec: SstStatsStruct) u32 {
    if (rec.state_keys == 0) return 0;
    return @intCast(rec.value_bytes / rec.state_keys + 8);
}

/// How contiguous a value's rows are in egid order: 1.0 when every
/// value's rows are adjacent, near 0 when scattered; 0 before any state
/// has been folded.
pub fn locality(ix: IndexStatsStruct) f64 {
    if (ix.egid_span == 0 or ix.posting_card <= 0) return 0;
    return @as(f64, @floatFromInt(ix.posting_card)) /
        @as(f64, @floatFromInt(ix.egid_span));
}

/// An index record summed over the records seen so far: the counts and
/// the sketch add as they go, the point lists wait for the merges at
/// `finish`.
const IndexMerge = struct {
    arloc: std.mem.Allocator,
    hll: _sketch.Hll,
    posting_card: i64 = 0,
    egid_span: u64 = 0,
    fan_out: [16]u32 = .{0} ** 16,
    key_hists: std.ArrayList([]const _sketch.Point) = .empty,
    card_hists: std.ArrayList([]const _sketch.Point) = .empty,
    heavy: std.ArrayList([]const _sketch.Point) = .empty,

    fn init(arloc: std.mem.Allocator) IndexMerge {
        return .{ .arloc = arloc, .hll = _sketch.Hll.init(arloc) };
    }

    fn add(self: *IndexMerge, ix: IndexStatsStruct) !void {
        try self.hll.mergeBytes(ix.key_hll);
        self.posting_card += ix.posting_card;
        self.egid_span += ix.egid_span;
        for (ix.fan_out_hist, 0..) |n, i| {
            if (i < self.fan_out.len) self.fan_out[i] += n;
        }
        if (ix.key_hist.len > 0) {
            try self.key_hists.append(self.arloc, ix.key_hist);
        }
        if (ix.key_card_hist.len > 0) {
            try self.card_hists.append(self.arloc, ix.key_card_hist);
        }
        if (ix.heavy_keys.len > 0) {
            try self.heavy.append(self.arloc, ix.heavy_keys);
        }
    }

    fn finish(self: *IndexMerge) !IndexStatsStruct {
        var hll_bytes: std.ArrayList(u8) = .empty;
        try self.hll.toBytes(&hll_bytes);
        return .{
            .key_hll = hll_bytes.items,
            .ndistinct = try self.hll.estimate(),
            .key_hist = try _sketch.mergeHistograms(
                self.arloc,
                self.key_hists.items,
            ),
            .key_card_hist = try _sketch.mergeHistograms(
                self.arloc,
                self.card_hists.items,
            ),
            .posting_card = self.posting_card,
            .egid_span = self.egid_span,
            .fan_out_hist = try self.arloc.dupe(u32, &self.fan_out),
            .heavy_keys = try _sketch.mergeHeavyKeys(
                self.arloc,
                self.heavy.items,
                max_heavy,
            ),
        };
    }
};

/// One column's record summed over the records seen so far, as
/// `IndexMerge`. A column in some records only is reported over those.
const ColumnMerge = struct {
    arloc: std.mem.Allocator,
    hll: _sketch.Hll,
    rows: u64 = 0,
    null_rows: u64 = 0,
    min: String = &.{},
    max: String = &.{},
    hists: std.ArrayList([]const _sketch.Point) = .empty,
    common: std.ArrayList([]const _sketch.Point) = .empty,

    fn init(arloc: std.mem.Allocator) ColumnMerge {
        return .{ .arloc = arloc, .hll = _sketch.Hll.init(arloc) };
    }

    fn add(self: *ColumnMerge, cs: ColumnStatsStruct) !void {
        self.rows += cs.rows;
        self.null_rows += cs.null_rows;
        try self.hll.mergeBytes(cs.hll);
        // A record of NULLs only has no bounds to offer.
        if (cs.rows > 0) {
            const below = std.mem.order(u8, cs.min, self.min) == .lt;
            if (self.min.len == 0 or below) self.min = cs.min;
            if (std.mem.order(u8, cs.max, self.max) == .gt) self.max = cs.max;
        }
        if (cs.hist.len > 0) try self.hists.append(self.arloc, cs.hist);
        if (cs.common_values.len > 0) {
            try self.common.append(self.arloc, cs.common_values);
        }
    }

    fn finish(self: *ColumnMerge, column_id: u32) !ColumnStatsStruct {
        var hll_bytes: std.ArrayList(u8) = .empty;
        try self.hll.toBytes(&hll_bytes);
        return .{
            .column_id = column_id,
            .rows = self.rows,
            .null_rows = self.null_rows,
            .hll = hll_bytes.items,
            .ndistinct = try self.hll.estimate(),
            .min = try self.arloc.dupe(u8, self.min),
            .max = try self.arloc.dupe(u8, self.max),
            .hist = try _sketch.mergeHistograms(self.arloc, self.hists.items),
            .common_values = try _sketch.mergeHeavyKeys(
                self.arloc,
                self.common.items,
                max_common_values,
            ),
        };
    }
};
