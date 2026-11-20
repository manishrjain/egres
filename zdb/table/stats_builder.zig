// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! A table's statistics as the builder gathers them (`buffers.TableStats`):
//! what a planner reads of the table without opening a block. Nothing
//! here is consulted by a flush, a compaction or a read; the builder
//! hands every key to `add` and the index takes `finish`'s bytes.

const std = @import("std");
const utils = @import("utils");
const String = utils.String;
const zroar = @import("zroar");
const kv = @import("../kv.zig");
const Version = kv.Version;
const _buffers = @import("../buffers.gen.zig");
const _sketch = @import("../sketch.zig");

/// Keys a table needs before the statistics that carry keys are
/// written: below this a 64-boundary histogram is noise and its bytes
/// are not worth the 1% of the table they would be.
pub const min_keys: u32 = 4096;
/// Heavy keys kept per table, and the share of `posting_card` a key
/// needs to be one.
pub const max_heavy = 32;
pub const heavy_share = 256;

pub const StatsBuilder = struct {
    alloc: std.mem.Allocator,
    kind: _buffers.TreeKindEnum,
    /// The record as the index stores it: the counters filled as keys
    /// arrive, the slices pointed at the buffers below at `finish` and
    /// never freed through it.
    out: _buffers.TableStatsStruct = .{},
    /// What `out.fan_out_hist` points at.
    fan_out: [16]u32 = .{0} ** 16,
    /// A `rows` table's egids whose newest version is a tombstone;
    /// created on the first one.
    tombstoned_bm: ?zroar.Bitmap = null,
    /// An index table's sketch and histogram of its keys. A rows
    /// table's keys are egids, whose spread no plan asks about and
    /// whose count the egid bitmap has exactly, so both stay empty.
    key_hll: _sketch.Hll,
    key_hist: _sketch.Histogram,
    /// A posting table's histogram by rows and its heaviest keys.
    key_card_hist: _sketch.Histogram,
    heavy: std.ArrayList(_sketch.Point) = .empty,
    /// Where `finish` serializes the sketch; `out.key_hll` points in.
    hll_bytes: std.ArrayList(u8) = .empty,

    pub fn init(
        alloc: std.mem.Allocator,
        kind: _buffers.TreeKindEnum,
    ) StatsBuilder {
        return .{
            .alloc = alloc,
            .kind = kind,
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
    }

    /// Back to empty for the next table, keeping capacity.
    pub fn reset(self: *StatsBuilder) void {
        self.out = .{};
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
    }

    /// Count one key of the table with the versions written for it,
    /// newest first. The key counts by its newest version, what a read
    /// at the table's own time sees of it; a tombstoned row's egid also
    /// goes into the bitmap the tree's live count subtracts; a posting
    /// key's rows are its versions' net (`addPosting`).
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
            if (self.kind == .posting_index and newest.meta.isRoaring()) {
                try self.addPosting(primary, vers);
            }
        }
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
        self.out.posting_card += @as(i64, @intCast(rows)) + net;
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
        self.out.egid_span += hi - lo + 1;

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
    /// `last_key` closes the histograms. The sketch, the row total,
    /// extent and fan-out are always written; the histograms and heavy
    /// keys past `min_keys`, and only for an index table: a rows
    /// table's keys are egids, whose spread no plan asks about.
    pub fn finish(
        self: *StatsBuilder,
        last_key: String,
        index_bytes: *std.ArrayList(u8),
    ) !u32 {
        if (self.isIndex()) {
            try self.key_hll.toBytes(&self.hll_bytes);
            self.out.key_hll = self.hll_bytes.items;
        }
        if (self.tombstoned_bm) |*bm| {
            try bm.compact();
            self.out.tombstoned_egids = bm.toBuffer();
        }
        self.out.fan_out_hist = &self.fan_out;
        if (self.isIndex() and self.out.distinct_keys >= min_keys) {
            try self.key_hist.finish(last_key);
            self.out.key_hist = self.key_hist.points.items;
            if (self.kind == .posting_index) {
                try self.key_card_hist.finish(last_key);
                self.out.key_card_hist = self.key_card_hist.points.items;
                self.keepHeavy();
                self.out.heavy_keys = self.heavy.items;
            }
        }
        return self.out.marshalTo(self.alloc, index_bytes);
    }

    /// Drop the candidates that are not heavy: a heavy key holds a
    /// `heavy_share`th of the table's rows.
    fn keepHeavy(self: *StatsBuilder) void {
        const rows: u64 = @intCast(@max(self.out.posting_card, 0));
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
