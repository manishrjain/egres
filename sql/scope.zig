// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The FROM list a statement's names resolve against: each source is a
//! table under the name a qualifier matches, with the slot its rows
//! take in a joined row (expr.Row). Every statement today has one
//! source, or none for a SELECT without FROM; `resolve` already answers
//! for many, so the joins' row model lands on it unchanged.

const std = @import("std");
const utils = @import("utils");
const String = utils.String;
const _memtable = @import("memtable.zig");
const _parse = @import("parse.zig");
const _table = @import("table.zig");

const log = std.log.scoped(.sql_scope);

pub const Source = struct {
    /// What a qualifier matches: the alias when the statement wrote one
    /// (`orders o`), else the table's name. Postgres hides the table's
    /// name behind an alias, so this is the one name a source answers.
    alias: String,
    table: *const _table.Table,
    slot: u8,
    /// Set when the table is held in memory for the statement rather
    /// than in the forest: where its rows are, read by a scan and
    /// nothing else, since such a table has no index. The rows may
    /// still be arriving when the source is made.
    mem: ?*const _memtable.MemTable = null,
};

/// Where a column reference landed: the source's slot in a row and the
/// column in its table.
pub const ColumnAt = struct {
    slot: u8,
    col: *const _table.Column,
};

/// A qualifier that names no source is Postgres's "missing FROM-clause
/// entry" (42P01); a bare name in two sources is ambiguous (42702).
pub const Error = error{ UndefinedColumn, AmbiguousColumn, UndefinedTable };

pub const Scope = struct {
    sources: []const Source = &.{},

    /// `ref` as Postgres resolves it: qualified, the column of that
    /// one source; bare, the column of the one source that has it.
    /// `egid` is a column of every source, so it needs a qualifier as
    /// soon as there are two.
    pub fn resolve(self: Scope, ref: _parse.ColumnRef) Error!ColumnAt {
        if (ref.qualifier) |q| {
            const src = self.source(q) orelse return error.UndefinedTable;
            const col = src.table.column(ref.name) orelse
                return error.UndefinedColumn;
            return .{ .slot = src.slot, .col = col };
        }
        var found: ?ColumnAt = null;
        for (self.sources) |src| {
            const col = src.table.column(ref.name) orelse continue;
            if (found != null) return error.AmbiguousColumn;
            found = .{ .slot = src.slot, .col = col };
        }
        return found orelse error.UndefinedColumn;
    }

    /// The source `alias` names, or null.
    pub fn source(self: Scope, alias: String) ?*const Source {
        for (self.sources) |*src| {
            if (std.mem.eql(u8, src.alias, alias)) return src;
        }
        return null;
    }
};
