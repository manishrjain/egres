// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! Per-column statistics of a table's rows, for a plan's row estimate
//! on a column without an index. zdb builds the SSTs and hands every
//! live row of a `rows` table to `ColumnSink` (zdb.table.stats_builder.Sink);
//! the sink decodes the columns, and what it gathers rides in the SST's
//! index as zdb's `TableStats.column_stats`. `merge` folds the records
//! of a tree's SSTs into the SQL table's `TableStats`. Compaction keeps
//! them current; there is no ANALYZE.

const std = @import("std");
const utils = @import("utils");
const String = utils.String;
const fiber = @import("zfiber");
const zdb = @import("zdb");
const Forest = zdb.forest.Forest;
const sketch = zdb.sketch;
const _catalog = @import("catalog.zig");
const _key = @import("key.zig");
const _row = @import("row.zig");
const _schema = @import("schema.zig");
const _server = @import("server.zig");
const _table = @import("table.zig");
const _value = @import("value.zig");

const log = std.log.scoped(.sql_stats);

/// Bytes of an encoded cell kept as a bound, a boundary or a common
/// value: a prefix keeps the order, and 32 bytes tell most values
/// apart. The distinct count hashes the whole cell.
pub const cell_cut = 32;
/// Rows sampled per column, every row with the same chance, from
/// which `finish` draws the histogram and the common values. The
/// counts, the bounds and the sketch run over every row.
pub const max_sample = 256;
pub const max_common_values = 16;

/// The sink zdb's builder calls, one for the server. A build asks it
/// for a state per table (`begin`), hands it the rows, and ends it
/// with `finish` or `drop`.
pub const ColumnSink = struct {
    forest: *Forest,
    catalogs: *const _catalog.Layouts,
    /// The server's table cache, asked before the catalog is read; a
    /// test has none and reads the catalog for every table.
    server: ?*_server.Server = null,

    const vtable = zdb.table.stats_builder.Sink.VTable{
        .begin = begin,
        .row = row,
        .finish = finish,
        .drop = drop,
    };

    pub fn sink(self: *ColumnSink) zdb.table.stats_builder.Sink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    /// A state for a user table's tree. The catalogs and the raw table
    /// have no schema; a schema that fails to load costs the table its
    /// column statistics and nothing else.
    fn begin(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        namespace: u64,
        tree_id: u64,
    ) ?*anyopaque {
        const self: *ColumnSink = @ptrCast(@alignCast(ptr));
        const table_id = zdb.kv.treeTableId(tree_id);
        if (table_id <= _catalog.index_table_id) return null;

        const key: zdb.kv.TableKey = .{
            .namespace = namespace,
            .table_id = table_id,
        };
        return State.create(alloc, self, key) catch |err| {
            if (err != error.UndefinedTable) {
                log.warn(
                    "no schema for table {d}/{d}: {t}; no column stats",
                    .{ namespace, table_id, err },
                );
            }
            return null;
        };
    }

    fn row(ptr: *anyopaque, _: String, value: String) anyerror!void {
        const state: *State = @ptrCast(@alignCast(ptr));
        try state.addRow(value);
    }

    fn finish(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
    ) anyerror![]zdb.buffers.ColumnStatsStruct {
        const state: *State = @ptrCast(@alignCast(ptr));
        defer state.destroy();
        return state.finish(alloc);
    }

    fn drop(ptr: *anyopaque) void {
        const state: *State = @ptrCast(@alignCast(ptr));
        state.destroy();
    }
};

/// One table being built: its schema, copied out since the cached
/// Table may be evicted while the build runs, and a `Column` per
/// column live at the schema's current version.
const State = struct {
    alloc: std.mem.Allocator,
    /// The schema copy, the compiled layouts and `cols`.
    arena: std.heap.ArenaAllocator,
    logical: _schema.LogicalSchema,
    /// One layout per row version seen, compiled on first sight.
    layouts: std.ArrayList(Layout) = .empty,
    cols: []Column,
    /// Scratch for one encoded cell.
    cell: std.ArrayList(u8) = .empty,

    const Layout = struct {
        ps: _schema.PhysicalSchema,
        /// Where each of `cols` sits in a row of this version, null
        /// for a column the version predates.
        at: []?_schema.ColumnLayout,
    };

    fn create(
        alloc: std.mem.Allocator,
        sink: *ColumnSink,
        key: zdb.kv.TableKey,
    ) !*State {
        const self = try alloc.create(State);
        errdefer alloc.destroy(self);
        self.* = .{
            .alloc = alloc,
            .arena = std.heap.ArenaAllocator.init(alloc),
            .logical = undefined,
            .cols = &.{},
        };
        errdefer self.arena.deinit();
        try self.loadSchema(sink, key);

        const arloc = self.arena.allocator();
        var cols: std.ArrayList(Column) = .empty;
        for (self.logical.columns) |lc| {
            if (!lc.liveAt(self.logical.current_version)) continue;
            try cols.append(arloc, Column.init(alloc, lc));
        }
        self.cols = cols.items;
        return self;
    }

    /// The schema from the server's cache when the table is in it,
    /// read under the cache's hold and copied out; else from the
    /// catalog, which a table nobody has opened since startup costs
    /// once per build.
    fn loadSchema(self: *State, sink: *ColumnSink, key: zdb.kv.TableKey) !void {
        if (sink.server) |srv| {
            if (srv.cachedDatabase(key.namespace)) |db| {
                if (db.holdTable(key.table_id)) |held| {
                    defer held.release();
                    self.logical = try copySchema(
                        self.arena.allocator(),
                        held.tbl.logical,
                    );
                    return;
                }
            }
        }
        var tbl = try _table.loadTableSchema(
            self.alloc,
            sink.forest,
            sink.catalogs,
            key,
        );
        defer tbl.deinit();
        self.logical = try copySchema(self.arena.allocator(), tbl.logical);
    }

    fn copySchema(
        arloc: std.mem.Allocator,
        src: _schema.LogicalSchema,
    ) !_schema.LogicalSchema {
        const cols = try arloc.dupe(_schema.LogicalColumn, src.columns);
        for (cols) |*lc| lc.name = try arloc.dupe(u8, lc.name);
        return .{ .columns = cols, .current_version = src.current_version };
    }

    fn destroy(self: *State) void {
        for (self.cols) |*col| col.deinit(self.alloc);
        self.cell.deinit(self.alloc);
        self.arena.deinit();
        self.alloc.destroy(self);
    }

    /// One live row into every column's counters. A row stamped with a
    /// version past the schema copied at `begin` has columns this
    /// state does not know, so its layout cannot be trusted: skipped,
    /// a few rows around a DDL.
    fn addRow(self: *State, value: String) !void {
        if (value.len < 2) return;
        const version = std.mem.readInt(u16, value[0..2], .little);
        if (version > self.logical.current_version) return;

        const layout = try self.layoutFor(version);
        for (self.cols, layout.at) |*col, at| {
            const cl = at orelse {
                // The column came after this row was written: NULL.
                col.nulls += 1;
                continue;
            };
            const v = _row.parseCol(&layout.ps, value, cl);
            if (v == .null_value) {
                col.nulls += 1;
                continue;
            }
            col.rows += 1;
            if (!col.encodable) continue;

            utils.clearRetainCap(&self.cell);
            _ = try _key.encodeIndexKey(self.alloc, v, &self.cell);
            try col.addCell(self.alloc, self.cell.items);
        }
    }

    fn layoutFor(self: *State, version: u16) !*const Layout {
        for (self.layouts.items) |*l| {
            if (l.ps.version == version) return l;
        }
        const arloc = self.arena.allocator();
        const ps = try _schema.compile(arloc, self.logical, version);
        const at = try arloc.alloc(?_schema.ColumnLayout, self.cols.len);
        for (self.cols, at) |col, *slot| slot.* = ps.find(col.column_id);

        try self.layouts.append(arloc, .{ .ps = ps, .at = at });
        return &self.layouts.items[self.layouts.items.len - 1];
    }

    /// One record per column on `alloc`: each drawn in an arena, since
    /// a column record allocates piecemeal, then copied out whole.
    fn finish(
        self: *State,
        alloc: std.mem.Allocator,
    ) ![]zdb.buffers.ColumnStatsStruct {
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const arloc = arena.allocator();
        const out = try alloc.alloc(
            zdb.buffers.ColumnStatsStruct,
            self.cols.len,
        );
        errdefer alloc.free(out);
        for (self.cols, out, 0..) |*col, *cstat, done| {
            errdefer for (out[0..done]) |*d| d.deinit(alloc);
            const draft = try col.finish(arloc);
            cstat.* = try draft.cloneValue(alloc);
        }
        return out;
    }
};

/// One column's counters while a table is built.
const Column = struct {
    column_id: u32,
    rows: u64 = 0,
    nulls: u64 = 0,
    hll: sketch.Hll,
    min: std.ArrayList(u8) = .empty,
    max: std.ArrayList(u8) = .empty,
    /// The reservoir: `max_sample` cells, each row having had the same
    /// chance of being one of them.
    sample: std.ArrayList([]u8) = .empty,
    /// False for a type with no memcomparable encoding (interval):
    /// counted, nothing else.
    encodable: bool,

    fn init(alloc: std.mem.Allocator, lc: _schema.LogicalColumn) Column {
        return .{
            .column_id = lc.column_id,
            .hll = sketch.Hll.init(alloc),
            .encodable = lc.ty != .interval,
        };
    }

    fn deinit(self: *Column, alloc: std.mem.Allocator) void {
        self.hll.deinit();
        self.min.deinit(alloc);
        self.max.deinit(alloc);
        for (self.sample.items) |c| alloc.free(c);
        self.sample.deinit(alloc);
    }

    /// One value, encoded; `rows` already counts it.
    fn addCell(self: *Column, alloc: std.mem.Allocator, full: String) !void {
        try self.hll.add(std.hash.Wyhash.hash(0, full));

        const cell = full[0..@min(full.len, cell_cut)];
        if (self.rows == 1 or std.mem.order(u8, cell, self.min.items) == .lt) {
            utils.clearRetainCap(&self.min);
            try self.min.appendSlice(alloc, cell);
        }
        if (self.rows == 1 or std.mem.order(u8, cell, self.max.items) == .gt) {
            utils.clearRetainCap(&self.max);
            try self.max.appendSlice(alloc, cell);
        }
        if (self.sample.items.len < max_sample) {
            try self.sample.append(alloc, try alloc.dupe(u8, cell));
            return;
        }

        // Reservoir sampling: the n-th row replaces one of the kept
        // with probability max_sample / n, which leaves every row seen
        // equally likely to be in the sample.
        const slot = fiber.random().uintLessThan(u64, self.rows);
        if (slot >= max_sample) return;
        const copy = try alloc.dupe(u8, cell);
        alloc.free(self.sample.items[slot]);
        self.sample.items[slot] = copy;
    }

    /// The record, on `a`. The sample sorted gives both the histogram
    /// (zdb's equi-depth sketch over the sample, the counts scaled to
    /// the rows) and the common values (a cell sampled twice or more,
    /// the heaviest `max_common_values`).
    fn finish(
        self: *Column,
        arloc: std.mem.Allocator,
    ) !zdb.buffers.ColumnStatsStruct {
        var out: zdb.buffers.ColumnStatsStruct = .{
            .column_id = self.column_id,
            .rows = self.rows,
            .null_rows = self.nulls,
            .min = self.min.items,
            .max = self.max.items,
        };

        var hll_bytes: std.ArrayList(u8) = .empty;
        defer hll_bytes.deinit(self.hll.alloc);
        try self.hll.toBytes(&hll_bytes);
        out.hll = try arloc.dupe(u8, hll_bytes.items);

        const sorted = self.sample.items;
        std.mem.sort([]u8, sorted, {}, lessBytes);
        const n = sorted.len;
        if (n == 0) return out;

        // Each distinct cell once, weighted by its run, so a boundary
        // is the last of its equal cells and the count at or below it
        // is right. A cell sampled twice or more is common.
        var hist = sketch.Histogram.init(arloc);
        var common: std.ArrayList(sketch.Point) = .empty;
        var i: usize = 0;
        while (i < n) {
            var j = i + 1;
            while (j < n and std.mem.eql(u8, sorted[j], sorted[i])) j += 1;
            try hist.add(sorted[i], j - i);
            if (j - i >= 2) {
                try common.append(arloc, .{
                    .key = sorted[i],
                    .count = self.rows * (j - i) / n,
                });
            }
            i = j;
        }
        try hist.finish(sorted[n - 1]);
        // The sketch counts samples; the record counts rows.
        for (hist.points.items) |*p| p.count = self.rows * p.count / n;
        out.hist = hist.points.items;

        std.mem.sort(sketch.Point, common.items, {}, heavierFirst);
        const kept = @min(common.items.len, max_common_values);
        out.common_values = common.items[0..kept];
        return out;
    }

    fn lessBytes(_: void, x: []u8, y: []u8) bool {
        return std.mem.order(u8, x, y) == .lt;
    }

    fn heavierFirst(
        _: void,
        x: sketch.Point,
        y: sketch.Point,
    ) bool {
        return x.count > y.count;
    }
};

/// A SQL table's statistics for a plan: its columns over every SST of
/// its tree (zdb's `TableStats` is one SST's). Freed as one with
/// `deinit`.
pub const TableStats = struct {
    arena: std.heap.ArenaAllocator,
    /// By column id, in the order the SSTs first showed each column.
    columns: std.AutoArrayHashMapUnmanaged(u32, ColumnStats),

    pub const ColumnStats = struct {
        rows: u64,
        null_rows: u64,
        ndistinct: u64,
        min: String,
        max: String,
        /// Cumulative, closing at `rows`; empty when no table was past
        /// the gate.
        hist: []sketch.Point,
        /// Heaviest first.
        common_values: []sketch.Point,

        /// The share of rows that are NULL, 0 for a column with none.
        pub fn nullFrac(self: ColumnStats) f64 {
            const all = self.rows + self.null_rows;
            if (all == 0) return 0;
            return @as(f64, @floatFromInt(self.null_rows)) /
                @as(f64, @floatFromInt(all));
        }
    };

    pub fn deinit(self: *TableStats) void {
        self.arena.deinit();
    }
};

/// One view over the `column_stats` of a tree's tables
/// (Forest.treeColumnStats), owning its copy of them: counts add,
/// sketches union, bounds take the extremes, histograms and common
/// values merge as zdb's do (sketch.mergeHistograms,
/// sketch.mergeHeavyKeys). A column in some tables only is reported
/// over those.
pub fn merge(
    alloc: std.mem.Allocator,
    cstats: []const zdb.buffers.ColumnStatsStruct,
) !TableStats {
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const arloc = arena.allocator();

    // One column, summed over the tables seen so far: the counts and
    // sketches add as they go, the point lists wait for the merges
    // at the end.
    const Accumulator = struct {
        rows: u64 = 0,
        null_rows: u64 = 0,
        hll: sketch.Hll,
        min: String = &.{},
        max: String = &.{},
        hists: std.ArrayList([]const sketch.Point) = .empty,
        common_lists: std.ArrayList([]const sketch.Point) = .empty,
    };
    var by_column: std.AutoArrayHashMapUnmanaged(u32, Accumulator) = .empty;
    for (cstats) |src| {
        const cstat = try src.cloneValue(arloc);
        const slot = try by_column.getOrPut(arloc, cstat.column_id);
        if (!slot.found_existing) {
            slot.value_ptr.* = .{ .hll = sketch.Hll.init(arloc) };
        }
        const acc = slot.value_ptr;
        acc.rows += cstat.rows;
        acc.null_rows += cstat.null_rows;
        try acc.hll.mergeBytes(cstat.hll);
        if (cstat.rows > 0) {
            if (acc.min.len == 0 or
                std.mem.order(u8, cstat.min, acc.min) == .lt)
            {
                acc.min = cstat.min;
            }
            if (std.mem.order(u8, cstat.max, acc.max) == .gt) {
                acc.max = cstat.max;
            }
        }
        if (cstat.hist.len > 0) try acc.hists.append(arloc, cstat.hist);
        if (cstat.common_values.len > 0) {
            try acc.common_lists.append(arloc, cstat.common_values);
        }
    }

    var columns: std.AutoArrayHashMapUnmanaged(u32, TableStats.ColumnStats) =
        .empty;
    try columns.ensureTotalCapacity(arloc, by_column.count());

    for (by_column.keys(), by_column.values()) |column_id, *acc| {
        columns.putAssumeCapacityNoClobber(column_id, .{
            .rows = acc.rows,
            .null_rows = acc.null_rows,
            .ndistinct = try acc.hll.estimate(),
            .min = acc.min,
            .max = acc.max,
            .hist = try sketch.mergeHistograms(arloc, acc.hists.items),
            .common_values = try sketch.mergeHeavyKeys(
                arloc,
                acc.common_lists.items,
                max_common_values,
            ),
        });
    }
    return .{ .arena = arena, .columns = columns };
}
