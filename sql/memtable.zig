// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! A table that lives for one statement, held in memory: its schema
//! compiled from a column list and its rows marshaled as a stored row
//! is, so a predicate, a target and every node read it exactly as they
//! read a table in the forest. The planner scans it (exec.MemScan); it
//! has no indexes and no statistics. It is for the rows a statement
//! computes rather than stores: an aggregate's output, VALUES in FROM,
//! the catalog views.

const std = @import("std");
const zdb = @import("zdb");

const _key = @import("key.zig");
const _row = @import("row.zig");
const _schema = @import("schema.zig");
const _scope = @import("scope.zig");
const _table = @import("table.zig");
const _value = @import("value.zig");
const String = _value.String;

const Item = zdb.kv.Item;
const Value = _value.Value;

/// Every memory table's id. Stored tables are minted upward from the
/// catalog's, so none ever reaches it, and a key that carries it can
/// never be mistaken for a stored row's.
pub const table_id: u32 = std.math.maxInt(u32);

pub const ColumnDef = struct { name: String, ty: _value.Type };

pub const MemTable = struct {
    tbl: _table.Table,
    rows: std.ArrayList(Item) = .empty,
    arloc: std.mem.Allocator,

    /// A table of `defs`, empty, on the statement arena.
    pub fn init(
        arloc: std.mem.Allocator,
        ns: u64,
        name: String,
        defs: []const ColumnDef,
    ) !*MemTable {
        const logical = try arloc.alloc(_schema.LogicalColumn, defs.len);
        const columns = try arloc.alloc(_table.Column, defs.len);
        for (defs, logical, columns, 0..) |def, *lc, *col, pos| {
            // Ids ascend with position, so the compiled layout's order
            // is the column list's and `pos` indexes both.
            const id: u32 = @intCast(pos + 1);
            lc.* = .{ .column_id = id, .name = def.name, .ty = def.ty };
            col.* = .{
                .column_id = id,
                .pos = pos,
                .name = def.name,
                .ty = def.ty,
                .pkey_position = null,
            };
        }
        const schema: _schema.LogicalSchema = .{
            .columns = logical,
            .current_version = 1,
        };
        const self = try arloc.create(MemTable);
        self.* = .{
            .arloc = arloc,
            .tbl = .{
                .name = name,
                .key = .{ .namespace = ns, .table_id = table_id },
                .columns = columns,
                .indexes = &[_]_table.Index{},
                .ps = try _schema.compile(arloc, schema, 1),
                .version = 1,
                .logical = schema,
                // Everything is on the statement arena; this one owns
                // nothing and is never freed.
                .arena = std.heap.ArenaAllocator.init(arloc),
            },
        };
        return self;
    }

    /// One row in, `cells` one per column in column order; its egid is
    /// its ordinal from 1. The key and the marshaled bytes live on the
    /// arena, so a node may borrow them for the rest of the statement.
    pub fn append(self: *MemTable, cells: []const Value) !void {
        std.debug.assert(cells.len == self.tbl.columns.len);
        var buf: std.ArrayList(u8) = .empty;
        const value =
            try _row.marshalRow(self.arloc, &self.tbl.ps, cells, &buf);
        const key = try self.arloc.create([8]u8);
        key.* = _key.encodeEgid(self.rows.items.len + 1);
        try self.rows.append(self.arloc, .{
            .key = .{
                .namespace = self.tbl.key.namespace,
                .table_id = table_id,
                .primary = key,
            },
            .versions = .{ .one = .{ .ts = 0, .meta = .{}, .value = value } },
        });
    }

    /// The table as a FROM source filling `slot` under `alias`.
    pub fn source(
        self: *const MemTable,
        alias: String,
        slot: u8,
    ) _scope.Source {
        return .{ .alias = alias, .table = &self.tbl, .slot = slot, .mem = self };
    }
};
