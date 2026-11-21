// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! Helpers for tests that drive a Forest directly, without an Engine
//! or Raft. Not a `_test.zig` file, so it holds no tests of its own;
//! test files import it by path.
const std = @import("std");
const zdb = @import("zdb");

const Forest = zdb.forest.Forest;
const Tree = zdb.tree.Tree;
const Table = zdb.table.Table;
const TableBuffer = zdb.table.builder.TableBuffer;
const TableKey = zdb.kv.TableKey;
const KeyRange = zdb.kv.KeyRange;
const _manifest = zdb.manifest;
const _idx = zdb.table.index;
const vfs = zdb.vfs;
const String = @import("utils").String;

/// Create a tree for `table_key` over `range` in one node's manifest
/// and install it, as a proposal's apply would: no Raft entry behind
/// it, so it is listed at index 0. Returns the new tree_id, derived
/// from the table's next free split index.
pub fn createTree(
    f: *Forest,
    table_key: TableKey,
    range: KeyRange,
    kind: _manifest.TreeKind,
) !u64 {
    const tree_id = f.nextTreeId(table_key);

    const left_raw = try range.left.marshal(f.allocator);
    defer f.allocator.free(left_raw);
    const right_raw = try range.right.marshal(f.allocator);
    defer f.allocator.free(right_raw);

    try f.ground.manifest.commit(0, &.{}, &.{
        _manifest.createTreeChange(
            tree_id,
            table_key.namespace,
            left_raw,
            right_raw,
            kind,
        ),
    });
    try f.installTree(table_key.namespace, tree_id);
    return tree_id;
}

/// Builds the tree's next compaction as the engine does: the job is
/// taken (`reserveJob`), built, and released. Empty when the tree
/// wants nothing. The caller installs the changes (`applyCompaction`).
pub fn buildCompaction(
    tree: *Tree,
    snapshot_ts: u64,
) !std.ArrayList(_manifest.SSTableChange) {
    const job = try tree.reserveJob() orelse return .empty;
    defer tree.releaseJob(job);
    return tree.buildCompaction(job, snapshot_ts);
}

/// A Table over a copy of a just-built buffer, memory-backed: no store,
/// no file. file_id stays 0.
pub fn openBuffer(
    alloc: std.mem.Allocator,
    tb: *const TableBuffer,
) !*Table {
    const owned = try alloc.dupe(u8, tb.bytes);
    const handle: vfs.FileHandle = .{
        .file_size = @intCast(owned.len),
        .owned_buf = owned,
        .buf_allocator = alloc,
        .vfs = vfs.g(),
        // Memory-backed: reads never charge the limiter.
        .bw = vfs.g().bw,
    };
    const obj = try vfs.Object.init(alloc, .{ .file = handle });
    return Table.openTable(alloc, obj, tb.extent());
}

/// The extent of SST `name` read from the file itself — a stat and the
/// trailer, [u32 index_len][u64 index_hash] — for tests that put a file
/// in a store without a manifest CREATE in hand.
pub fn probeExtent(
    alloc: std.mem.Allocator,
    store: *vfs.Store,
    name: String,
) !Table.Extent {
    const size = (try store.stat(name)).size;
    if (size < _idx.trailer_len) return error.CorruptTable;
    var obj = try store.open(name, size, .{});
    defer obj.decrRef();
    const trailer_offset = size - _idx.trailer_len;
    const res = try obj.readAligned(
        alloc,
        trailer_offset,
        _idx.trailer_len,
    );
    defer res.free();
    if (res.data.len < _idx.trailer_len) return error.CorruptTable;
    const index_len = _idx.readU32LE(res.data, 0) catch
        return error.CorruptTable;
    if (index_len > trailer_offset) return error.CorruptTable;
    return .{ .size = size, .index_offset = trailer_offset - index_len };
}

/// A `table.stats_builder.Sink` that counts what it is handed. `finish`
/// reports the state's row count as one column's `rows`, so a test
/// reads it back out of `TableStats.column_stats`; `claim` false makes
/// `begin` pass on every tree, as a layer without a schema would.
pub const CountingSink = struct {
    claim: bool = true,
    begins: u32 = 0,
    finishes: u32 = 0,
    drops: u32 = 0,
    /// Rows handed over, across every state.
    rows: u64 = 0,

    const State = struct {
        owner: *CountingSink,
        alloc: std.mem.Allocator,
        rows: u64 = 0,
    };

    const vtable = zdb.table.stats_builder.Sink.VTable{
        .begin = begin,
        .row = row,
        .finish = finish,
        .drop = drop,
    };

    pub fn sink(self: *CountingSink) zdb.table.stats_builder.Sink {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn begin(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
        _: u64,
        _: u64,
    ) ?*anyopaque {
        const self: *CountingSink = @ptrCast(@alignCast(ptr));
        if (!self.claim) return null;
        const state = alloc.create(State) catch return null;
        state.* = .{ .owner = self, .alloc = alloc };
        self.begins += 1;
        return state;
    }

    fn row(ptr: *anyopaque, _: String, _: String) anyerror!void {
        const state: *State = @ptrCast(@alignCast(ptr));
        state.rows += 1;
        state.owner.rows += 1;
    }

    fn finish(
        ptr: *anyopaque,
        alloc: std.mem.Allocator,
    ) anyerror![]zdb.buffers.ColumnStatsStruct {
        const state: *State = @ptrCast(@alignCast(ptr));
        const self = state.owner;
        defer state.alloc.destroy(state);
        self.finishes += 1;
        const columns = try alloc.alloc(zdb.buffers.ColumnStatsStruct, 1);
        columns[0] = .{ .column_id = 0, .rows = state.rows };
        return columns;
    }

    fn drop(ptr: *anyopaque) void {
        const state: *State = @ptrCast(@alignCast(ptr));
        state.owner.drops += 1;
        state.alloc.destroy(state);
    }
};
