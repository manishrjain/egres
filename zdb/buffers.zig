// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const schema = @import("schema");

// Port of badger/fb/flatbuffer.fbs:
// - table BlockOffset { key:[ubyte]; offset:uint; len:uint; }
// - table TableIndex { offsets:[BlockOffset]; bloom_filter:[ubyte];
//   max_version:uint64; ... }
pub const BlockIndex = schema.Table(&.{
    .{ .id = 1, .name = "key", .ty = schema.Bytes },
    .{ .id = 2, .name = "offset", .ty = schema.U32 },
    .{ .id = 3, .name = "len", .ty = schema.U32 },
});

pub const BinaryFuseFilter = schema.Table(&.{
    .{ .id = 1, .name = "seed", .ty = schema.U64 },
    .{ .id = 2, .name = "segment_length", .ty = schema.U32 },
    .{ .id = 3, .name = "segment_length_mask", .ty = schema.U32 },
    .{ .id = 4, .name = "segment_count", .ty = schema.U32 },
    .{ .id = 5, .name = "segment_count_length", .ty = schema.U32 },
    .{ .id = 6, .name = "fingerprints", .ty = schema.Array(schema.U16) },
});

pub const TableIndex = schema.Table(&.{
    // Bumped whenever the per-entry block encoding changes (table/builder.zig
    // is the source of truth for that layout).
    .{ .id = 1, .name = "format_version", .ty = schema.U32 },
    .{ .id = 2, .name = "max_version", .ty = schema.U64 },
    .{ .id = 3, .name = "key_count", .ty = schema.U32 },
    .{ .id = 4, .name = "uncompressed_size", .ty = schema.U32 },
    .{ .id = 5, .name = "compressed_size", .ty = schema.U32 },
    .{ .id = 6, .name = "stale_data_size", .ty = schema.U32 },
    .{ .id = 7, .name = "last_key", .ty = schema.Bytes },
    .{ .id = 8, .name = "blocks", .ty = schema.Array(BlockIndex) },
    .{ .id = 9, .name = "binary_fuse", .ty = BinaryFuseFilter },
    // The filter of an `egid` tree's table: a roaring bitmap
    // (zroar buffer) of every key in the table. Exact, so a miss is
    // certain and a hit is certain. Absent on a `bytes` tree's table,
    // which carries `binary_fuse` instead.
    .{ .id = 10, .name = "egid_bitmap", .ty = schema.Bytes },
    // What the table holds, counted as it was built (`SstStats`).
    // Absent on a table written before the field existed, which a
    // reader treats as unknown.
    .{ .id = 11, .name = "stats", .ty = SstStats },
});

// One SST's statistics, counted as it was built (`table/stats.zig`
// `StatsBuilder`) over its keys by each key's newest version, so a
// tree's totals are sums over its SSTs and a tree's live rows are one
// bitmap difference (`Tree.refreshStats`). `key_count` on the
// TableIndex counts versions; `distinct_keys` counts keys.
pub const SstStats = schema.Table(&.{
    .{ .id = 1, .name = "distinct_keys", .ty = schema.U32 },
    // Keys whose newest version here is a state, a delta, a tombstone.
    .{ .id = 2, .name = "state_keys", .ty = schema.U32 },
    .{ .id = 3, .name = "delta_keys", .ty = schema.U32 },
    .{ .id = 4, .name = "deleted_keys", .ty = schema.U32 },
    // Bytes of the values that are newest states: over `state_keys`,
    // the bytes of a live row.
    .{ .id = 5, .name = "value_bytes", .ty = schema.U64 },
    // What only one kind of table has: a `rows` table writes `rows`, an
    // index table `index`, and each leaves the other absent, so a
    // reader names the kind it assumes.
    .{ .id = 6, .name = "rows", .ty = RowsStats },
    .{ .id = 7, .name = "index", .ty = IndexStats },
});

// A `rows` table's statistics beyond the counts: its keys are egids,
// whose spread no plan asks about, so what it has to say is about its
// rows.
pub const RowsStats = schema.Table(&.{
    // The egids whose newest version here is a tombstone, as a roaring
    // bitmap (zroar buffer); empty when none. With `egid_bitmap` over
    // every table of a tree: live = OR(egid_bitmap) ANDNOT
    // OR(tombstoned_egids), exact, since an egid is never reused.
    .{ .id = 1, .name = "tombstoned_egids", .ty = schema.Bytes },
    // What the layer above made of the live rows
    // (`table/stats.zig`'s `Sink`): one per column live when
    // the table was built, by id so a column added or dropped since
    // merges by id. Written and read by the SQL layer (sql/stats.zig);
    // zdb only carries it. Past the gate only, and empty when no sink
    // claimed the tree.
    .{ .id = 2, .name = "column_stats", .ty = schema.Array(ColumnStats) },
});

// An index table's statistics beyond the counts: its keys are the
// indexed values and its values their postings. A unique index is a
// posting index whose every posting is one row, and is written as one:
// `posting_card` is its keys, every state is in the first fan-out
// bucket, and `key_card_hist` is left out since it would repeat
// `key_hist`.
pub const IndexStats = schema.Table(&.{
    // The sketch of the keys (sketch.Hll), for the tree's distinct
    // count: merged across tables, a key in many of them counts once.
    // Always written.
    .{ .id = 1, .name = "key_hll", .ty = schema.Bytes },
    // The distribution of the keys, written once the table has
    // `table/stats.zig`'s `min_keys`: equi-depth boundaries,
    // each with the keys at or below it (`key_hist`) and, for a posting
    // table, the keys' cardinality at or below it (`key_card_hist`,
    // `posting_card` along the key axis; by key, not by cardinality,
    // which is `fan_out_hist`). The keys are cut to
    // `sketch.Histogram.key_cut` bytes, which keeps their order.
    .{ .id = 2, .name = "key_hist", .ty = schema.Array(KeyCount) },
    .{ .id = 3, .name = "key_card_hist", .ty = schema.Array(KeyCount) },
    // The rows the postings name: the cardinality of every newest state
    // plus the net of every newest delta. Signed, since a table that
    // holds a key's deltas but not its state can net below zero, and
    // a tree's tables must sum to the folded rows. Always written.
    .{ .id = 4, .name = "posting_card", .ty = schema.I64 },
    // Over the states: the sum of `max egid - min egid + 1`, so
    // `posting_card / egid_span` is how contiguous a value's rows are,
    // and how many states have 1 row, 2-3, 4-7, ... (16 buckets by
    // power of two). Always written, as they are a few words.
    .{ .id = 5, .name = "egid_span", .ty = schema.U64 },
    .{ .id = 6, .name = "fan_out_hist", .ty = schema.Array(schema.U32) },
    // The keys with the most rows, up to 32, each over 1/256 of
    // `posting_card`. Past the gate only.
    .{ .id = 7, .name = "heavy_keys", .ty = schema.Array(KeyCount) },
    // `key_hll`'s estimate, so a reader needs no sketch to know the
    // distinct keys. Always written.
    .{ .id = 8, .name = "ndistinct", .ty = schema.U64 },
});

// A tree's statistics, and a table's: its SSTs' records merged
// (`table/stats.zig` `mergeSsts`), with what only a tree knows. Cached
// on the tree by `Tree.refreshStats` and on the table's tree list by
// `Forest.refreshTableStats`, the same shape at both levels since a
// table is its trees merged; what a plan reads of a table or an index.
pub const MergedStats = schema.Table(&.{
    // Live rows: every SST's egid bitmap OR'd, less every SST's
    // tombstoned egids. Exact, since an egid is never reused; rows
    // still in a memtable are not in it.
    .{ .id = 1, .name = "rows_live", .ty = schema.U64 },
    // The SSTs' bytes as stored: the price of reading them all.
    .{ .id = 2, .name = "tree_bytes", .ty = schema.U64 },
    // The newest version in any SST: how stale the rest is.
    .{ .id = 3, .name = "as_of_ts", .ty = schema.U64 },
    // The SSTs' records merged; absent while no SST has one.
    .{ .id = 4, .name = "sst", .ty = SstStats },
});

// A key with a count: a histogram boundary with the total at or below
// it, or a heavy key with its rows. A column's cell is a key too: its
// memcomparable index encoding (sql/key.zig), so it compares with an
// index key as is.
pub const KeyCount = schema.Table(&.{
    .{ .id = 1, .name = "key", .ty = schema.Bytes },
    .{ .id = 2, .name = "count", .ty = schema.U64 },
});

// One column over the live rows of one SST, as the SQL layer's stats
// sink gathered it while the table was built. The shape lives here so
// one generated record serves both layers; zdb never reads it. The
// counts and the sketch run over every row; the histogram and the
// common values are drawn from a sample, their counts scaled to the
// rows.
pub const ColumnStats = schema.Table(&.{
    .{ .id = 1, .name = "column_id", .ty = schema.U32 },
    // Rows with a value, and rows with NULL.
    .{ .id = 2, .name = "rows", .ty = schema.U64 },
    .{ .id = 3, .name = "null_rows", .ty = schema.U64 },
    // The distinct values (sketch.Hll), merged across tables.
    .{ .id = 4, .name = "hll", .ty = schema.Bytes },
    // The smallest and largest cell.
    .{ .id = 5, .name = "min", .ty = schema.Bytes },
    .{ .id = 6, .name = "max", .ty = schema.Bytes },
    // `sketch.Histogram.bins` equi-depth boundaries, cumulative,
    // closing at `rows`; the common values, heaviest first.
    .{ .id = 7, .name = "hist", .ty = schema.Array(KeyCount) },
    .{ .id = 8, .name = "common_values", .ty = schema.Array(KeyCount) },
    // `hll`'s estimate, so a reader needs no sketch for it.
    .{ .id = 9, .name = "ndistinct", .ty = schema.U64 },
});

pub const Op = schema.EnumDef(&.{
    .{ .name = "create", .tag = 0 },
    .{ .name = "delete", .tag = 1 },
    .{ .name = "update", .tag = 2 },
});

// TreeChange is used to create a new tree, delete a tree or update a tree's
// range. `tree_id` is namespace-local and packs (table_id << 32) | split_id, so
// the tree's SQL table is derived from it (Key.treeTableId) and never
// stored separately. `namespace_id` + `tree_id` together are the tree's global
// identity (Key.TreeKey). A tree has no name: a table's is on its
// `TableChange`, a database's on its `Namespace` record.
/// What a tree's primary keys are. The builder picks the SST filter by
/// it: an `egid` tree's keys are 8-byte big-endian row ids, kept exactly
/// in a roaring bitmap; a `bytes` tree's keys go through a hash into a
/// binary fuse filter.
// What a tree holds, fixed at create. The key encoding follows from
// it: rows are keyed by egid, both index kinds by the indexed bytes.
// Only a posting index holds roaring states and deltas. Tag 0, `none`,
// is a change that names no kind: the unset default, which the manifest
// refuses at create, and a branch's carrier, whose trees take the
// source's kinds.
pub const TreeKind = schema.EnumDef(&.{
    .{ .name = "none", .tag = 0 },
    .{ .name = "rows", .tag = 1 },
    .{ .name = "unique_index", .tag = 2 },
    .{ .name = "posting_index", .tag = 3 },
});

pub const TreeChange = schema.Table(&.{
    // 0=CREATE, 1=DELETE, 2=UPDATE
    .{ .id = 1, .name = "op", .ty = Op },
    .{ .id = 2, .name = "namespace_id", .ty = schema.U64 },
    .{ .id = 3, .name = "tree_id", .ty = schema.U64 },
    .{ .id = 4, .name = "left_key", .ty = schema.Bytes },
    .{ .id = 5, .name = "right_key", .ty = schema.Bytes },
    // id 6 was the table's name, now on TableChange.
    // create only: fixed for the tree's life, inherited by a split.
    .{ .id = 7, .name = "kind", .ty = TreeKind },
    // branch_table only: the table whose trees this table lists again.
    .{ .id = 8, .name = "from_table_id", .ty = schema.U32 },
});

// TableChange names a SQL table or index: the entity its trees belong
// to. A create_tree, branch_table or snapshot carries one CREATE per
// table with its name; a drop_tree one DELETE per table, and the apply
// forgets the name by id. The name is the table's, not a tree's, so a
// split leaves it alone.
pub const TableChange = schema.Table(&.{
    .{ .id = 1, .name = "op", .ty = Op }, // 0=CREATE, 1=DELETE
    .{ .id = 2, .name = "namespace_id", .ty = schema.U64 },
    .{ .id = 3, .name = "table_id", .ty = schema.U32 },
    .{ .id = 4, .name = "name", .ty = schema.Bytes },
});

// SSTableChange records one SST file (`sst_id`) entering or leaving a tree at a
// level. `sst_id` is the on-disk SST identifier (Manifest.newFileId), NOT a SQL
// table id — the SQL table is the tree, derivable from tree_id. One tree holds
// many SSTs; one SST can belong to many trees (shared after a split/clone,
// freed when its refcount hits 0). `namespace_id` + `tree_id` locate the owning
// tree — a single flush spans many namespaces, so the namespace can't be
// implied by the batch.
pub const SSTableChange = schema.Table(&.{
    .{ .id = 1, .name = "op", .ty = Op }, // 0=CREATE, 1=DELETE
    .{ .id = 2, .name = "level", .ty = schema.U32 }, // 0 for DELETE
    .{ .id = 3, .name = "sst_id", .ty = schema.U64 }, // on-disk SST id
    .{ .id = 4, .name = "tree_id", .ty = schema.U64 },
    .{ .id = 5, .name = "namespace_id", .ty = schema.U64 },
    // CRC32 of the SST file (CREATE only). Reserved: nothing sets it yet.
    .{ .id = 6, .name = "checksum", .ty = schema.U32 },
    // The table's size and where within it its index starts (CREATE
    // only): with `offset`, opening the table is one read of
    // [index_offset, size) — no stat, no trailer round trip against
    // the remote.
    .{ .id = 7, .name = "size", .ty = schema.U64 },
    .{ .id = 8, .name = "index_offset", .ty = schema.U64 },
    // log index of the entry that first listed this SST; 0 on a live
    // proposal (the apply fills it from its own entry), set in a snapshot
    // so restore recovers L0 order.
    .{ .id = 9, .name = "raft_index", .ty = schema.U64 },
    // The table's first byte in the file. A flush packs many trees'
    // tables into one file, so one `sst_id` is listed by many trees,
    // each at its own offset; a branch or split copies the listing.
    .{ .id = 10, .name = "offset", .ty = schema.U64 },
});

// A namespace: its id, its database name (SQL CREATE DATABASE; empty
// for an unnamed admin namespace) and, in a snapshot, the next-free
// table_id high-water-mark, so a re-elected leader never re-issues an
// id even after a DROP. A create_ns or branch_ns carries the one it
// makes, counter unset; a snapshot carries them all.
pub const Namespace = schema.Table(&.{
    .{ .id = 1, .name = "id", .ty = schema.U64 },
    .{ .id = 2, .name = "next_table_id", .ty = schema.U32 },
    .{ .id = 3, .name = "name", .ty = schema.Bytes },
});

// Which kind of change a ManifestChange carries. `none` (0) is the zero value
// left by the snapshot path (Manifest.serialize sets only the state fields);
// it is never dispatched. DDL commands are verb-first and grouped as
// consecutive create/drop pairs by object.
pub const Command = schema.EnumDef(&.{
    .{ .name = "none", .tag = 0 },
    .{ .name = "new_memtable", .tag = 1 },
    .{ .name = "flush", .tag = 2 },
    .{ .name = "compaction", .tag = 3 },
    .{ .name = "tree_split", .tag = 4 },
    .{ .name = "create_ns", .tag = 5 },
    .{ .name = "drop_ns", .tag = 6 },
    .{ .name = "create_tree", .tag = 7 },
    .{ .name = "drop_tree", .tag = 8 },
    // CREATE INDEX backfill install: CREATEs into the bottom level,
    // valid only while that level is empty (Tree.applyBackfill).
    .{ .name = "index_backfill", .tag = 9 },
    // CREATE DATABASE dst TEMPLATE src: dst gets every tree of
    // `branch_from` listing the same SST files (shared, refcounted) and
    // the versions still in memtables, as of the entry. `tree_changes`
    // holds dst's tree-0 change alone, for its id and name; the rest is
    // derived from the manifest at apply, the same on every node
    // (Manifest.applyBranch).
    .{ .name = "branch_ns", .tag = 10 },
    // CREATE TABLE dst AS TABLE src: one create change per new table
    // (the base table and each of its indexes), carrying its name and
    // `from_table_id`; each lists every tree of its source under its
    // own id, the files shared, and takes the source's versions still
    // in memtables, as of the entry (Manifest.applyTableBranch).
    .{ .name = "branch_table", .tag = 11 },
});

pub const ManifestChange = schema.Table(&.{
    .{ .id = 1, .name = "tree_changes", .ty = schema.Array(TreeChange) },
    .{ .id = 2, .name = "sstable_changes", .ty = schema.Array(SSTableChange) },
    .{ .id = 3, .name = "cmd", .ty = Command },
    // for flush: which memtable was flushed
    .{ .id = 4, .name = "memtable_id", .ty = schema.U64 },
    // create_ns and branch_ns: the one namespace made, with its name;
    // a snapshot: every namespace, with its counter too.
    .{ .id = 5, .name = "namespaces", .ty = schema.Array(Namespace) },
    // snapshot only: global namespace counter
    .{ .id = 6, .name = "next_ns_id", .ty = schema.U64 },
    // branch_ns only: the namespace copied.
    .{ .id = 7, .name = "branch_from", .ty = schema.U64 },
    // create_tree, branch_table, drop_tree: the tables named; a
    // snapshot: every table.
    .{ .id = 8, .name = "table_changes", .ty = schema.Array(TableChange) },
    // The rows a DDL writes with its trees, a table's catalog rows or a
    // dropped table's tombstones: applied before the change's trees and
    // names, in the same entry, so a name never resolves without its
    // rows. Applied as a .data entry's `Mutations` is.
    .{ .id = 9, .name = "mutations", .ty = Mutations },
});

// What a raft snapshot's `data` holds: where its manifest is. The
// manifest is an object in the store, put before the snapshot is
// proposed (zdb/snapshot.zig), so the log carries these bytes and not
// the manifest's tens of MB.
pub const SnapshotObject = schema.Table(&.{
    // The object is named `<id:016x>.snap`.
    .{ .id = 1, .name = "id", .ty = schema.U64 },
    // The object's bytes as put, a page multiple.
    .{ .id = 2, .name = "size", .ty = schema.U64 },
    // The serialized manifest's bytes, its blocks decoded.
    .{ .id = 3, .name = "raw_size", .ty = schema.U64 },
    // xxhash3 of the serialized manifest. Each block's frame checks
    // that block; this checks they are the leader's, in its order.
    .{ .id = 4, .name = "hash", .ty = schema.U64 },
});

/// A single key-value write. `key` is a marshaled zdb key
/// [ns:u64 BE][table_id:u32 BE][primary] — self-describing, so one
/// Mutations entry can span tables. It carries no timestamp: apply
/// stamps every write with the enclosing `LogEntry.timestamp`, the
/// commit HLC shared by the whole batch. `meta` is zdb.Meta packed into
/// a byte (see zdb/kv.zig); 0 is Meta.raw, so a writer that never sets
/// it produces a plain put.
pub const KeyValue = schema.Table(&.{
    .{ .id = 1, .name = "key", .ty = schema.Bytes },
    .{ .id = 2, .name = "value", .ty = schema.Bytes },
    .{ .id = 3, .name = "meta", .ty = schema.U8 },
});

/// The value layout for Meta{ .kind = .delta, .encoding = .roaring }:
/// egids to add to / remove from the posting bitmap, layered on the
/// versions below it (zdb/compaction.zig's VersionTracker owns the fold,
/// zdb/validate.zig the write-side gate).
pub const RoaringDelta = schema.Table(&.{
    .{ .id = 1, .name = "adds", .ty = schema.Array(schema.U64) },
    .{ .id = 2, .name = "removes", .ty = schema.Array(schema.U64) },
});

/// A committed write set proposed through raft as a single .data entry —
/// one entry, one commit HLC, atomic across every key/table it touches.
/// An entry never spans namespaces (a session is bound to one database),
/// so `namespace` sits at the top level as the authority; apply validates
/// each key's own namespace bytes against it.
pub const Mutations = schema.Table(&.{
    .{ .id = 1, .name = "namespace", .ty = schema.U64 },
    .{ .id = 2, .name = "kvs", .ty = schema.Array(KeyValue) },
});

// An SST block, as packed records; table/builder.zig writes them and
// table/table.zig's BlockIterator reads them. On disk a block is its
// envelope, `Block`: the crc (zbuf.hash) over the codec byte and the
// payload as stored, so a reader verifies a block before decoding it,
// then the codec (a `u/compress.zig` Codec tag) the payload is stored
// with. The payload, decoded, is a `BlockPayload`: the entries behind
// their table of end offsets, the last end the region's length. An
// entry: its key as an overlap with the block's base key plus the
// differing tail, its versions' fixed headers, newest first, then the
// versions' bytes, each header's `off` its start among them.
pub const BlockVersion = schema.Packed(&.{
    .{ .id = 1, .name = "ts", .ty = schema.U64 },
    .{ .id = 2, .name = "meta", .ty = schema.U8 },
    .{ .id = 3, .name = "off", .ty = schema.U32 },
});

pub const BlockEntry = schema.Packed(&.{
    .{ .id = 1, .name = "key_overlap", .ty = schema.U16 },
    .{ .id = 2, .name = "key_diff", .ty = schema.Bytes, .len = .u16 },
    .{ .id = 3, .name = "versions", .ty = schema.Array(BlockVersion) },
    .{ .id = 4, .name = "values", .ty = schema.Bytes, .len = .rest },
});

pub const BlockPayload = schema.Packed(&.{
    .{ .id = 1, .name = "entries", .ty = schema.Array(BlockEntry) },
});

pub const Block = schema.Packed(&.{
    .{ .id = 1, .name = "crc", .ty = schema.U64 },
    .{ .id = 2, .name = "codec", .ty = schema.U8 },
    .{ .id = 3, .name = "payload", .ty = schema.Bytes, .len = .rest },
});

// zbuf tail stores table_id as u16, so use a module namespace in high bits and
// OR local ids into low bits.
const ZDB_TABLE_NS: u16 = 0xB600;

fn tableId(comptime local_id: u16) u16 {
    return ZDB_TABLE_NS | local_id;
}

pub const records: []const schema.Named = &.{
    .{ .name = "BlockIndex", .ty = BlockIndex, .id = tableId(1) },
    .{ .name = "TableIndex", .ty = TableIndex, .id = tableId(2) },
    .{ .name = "BinaryFuseFilter", .ty = BinaryFuseFilter, .id = tableId(3) },

    .{ .name = "TreeChange", .ty = TreeChange, .id = tableId(4) },
    .{ .name = "SSTableChange", .ty = SSTableChange, .id = tableId(5) },
    .{ .name = "ManifestChange", .ty = ManifestChange, .id = tableId(6) },
    .{ .name = "KeyValue", .ty = KeyValue, .id = tableId(7) },
    .{ .name = "Mutations", .ty = Mutations, .id = tableId(8) },
    .{ .name = "Namespace", .ty = Namespace, .id = tableId(9) },
    .{ .name = "RoaringDelta", .ty = RoaringDelta, .id = tableId(10) },
    .{ .name = "TableChange", .ty = TableChange, .id = tableId(11) },
    .{ .name = "SnapshotObject", .ty = SnapshotObject, .id = tableId(12) },
    .{ .name = "SstStats", .ty = SstStats, .id = tableId(13) },
    .{ .name = "KeyCount", .ty = KeyCount, .id = tableId(14) },
    .{ .name = "ColumnStats", .ty = ColumnStats, .id = tableId(15) },
    .{ .name = "RowsStats", .ty = RowsStats, .id = tableId(16) },
    .{ .name = "IndexStats", .ty = IndexStats, .id = tableId(17) },
    .{ .name = "MergedStats", .ty = MergedStats, .id = tableId(18) },

    // Packed records: no message id.
    .{ .name = "BlockVersion", .ty = BlockVersion },
    .{ .name = "BlockEntry", .ty = BlockEntry },
    .{ .name = "BlockPayload", .ty = BlockPayload },
    .{ .name = "Block", .ty = Block },
};
