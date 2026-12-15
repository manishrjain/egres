// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! Aggregates, between the parser and the executor: parse.Aggregate
//! says which function over which expression; `bind` resolves the
//! arguments against the FROM, types the results as Postgres does and
//! makes the one-row memory table the results are written to; `Accum`
//! runs one over the rows. plan.zig places the node (exec.Aggregate)
//! that drives the accumulators and fills the table.

const std = @import("std");
const pgwire = @import("pgwire");

const _expr = @import("expr.zig");
const _memtable = @import("memtable.zig");
const _parse = @import("parse.zig");
const _scope = @import("scope.zig");
const _value = @import("value.zig");

const Node = _expr.Node;
const Numeric = _value.Numeric;
const Scope = _scope.Scope;
const Type = _value.Type;
const Value = _value.Value;

/// What a statement's aggregates come to: an accumulator per output
/// column, and the memory table their one row is written to, which
/// the statement's outputs then read as columns.
pub const Aggregation = struct {
    accs: []Accum,
    out: *_memtable.MemTable,
};

/// The statement's aggregates bound: each argument against `scope`,
/// the FROM; the output table's columns named as the targets are, in
/// the result types. A NULL-only aggregate has no type, and its column
/// is text, what Postgres advertises for an unknown.
pub fn bind(
    arloc: std.mem.Allocator,
    scope: Scope,
    aggs: []const _parse.Aggregate,
    params: pgwire.Params,
) _expr.BindError!Aggregation {
    const accs = try arloc.alloc(Accum, aggs.len);
    const defs = try arloc.alloc(_memtable.ColumnDef, aggs.len);
    for (aggs, accs, defs) |agg, *acc, *def| {
        const arg: ?*const Node = if (agg.arg) |e|
            try _expr.bind(arloc, scope, e, null, params, null)
        else
            null;
        const ty = try resultType(agg.func, if (arg) |a| a.ty() else null);
        acc.* = .{ .func = agg.func, .arg = arg, .ty = ty };
        def.* = .{ .name = agg.name, .ty = ty orelse .text };
    }
    const ns = scope.sources[0].table.key.namespace;
    const out = try _memtable.MemTable.init(arloc, ns, "aggregate", defs);
    return .{ .accs = accs, .out = out };
}

/// What an aggregate yields over an argument of `arg`, Postgres's
/// rules: count is int8; sum widens an integer to int8 and an int8 to
/// numeric and keeps a float's or numeric's type; avg is numeric for
/// an integer or numeric argument and float8 for a float; min and max
/// keep the argument's type. A NULL-only argument yields NULL.
pub fn resultType(func: _parse.AggFunc, arg: ?Type) _expr.BindError!?Type {
    if (func == .count) return .int8;

    const t = arg orelse return null;
    return switch (func) {
        .count => unreachable,
        .min, .max => t,
        .sum => switch (t) {
            .int2, .int4 => .int8,
            .int8, .uint2, .uint4, .uint8, .numeric => .numeric,
            .float4, .float8 => t,
            else => error.NoSuchAggregate,
        },
        .avg => switch (t) {
            .int2, .int4, .int8, .uint2, .uint4, .uint8, .numeric => .numeric,
            .float4, .float8 => .float8,
            else => error.NoSuchAggregate,
        },
    };
}

/// One aggregate over the rows: its argument (null for count(*)),
/// the type it yields, and its running state. sum and avg keep an
/// exact sum of integers and numerics and a float sum of floats, as
/// Postgres does; min and max keep the best cell, copied out of its
/// batch. The result's cell is what the type says: sum of int4 is
/// int8, of int8 numeric; avg of an integer is numeric.
pub const Accum = struct {
    func: _parse.AggFunc,
    arg: ?*const Node,
    /// The result type (resultType); null for a NULL-only argument.
    ty: ?Type,
    /// Cells counted, or summed.
    n: u64 = 0,
    sum: ?_expr.Scalar = null,
    best: ?Value = null,

    /// `n` rows in, for count(*): rows, not cells, so a count-only
    /// scan's tally counts as the rows it never handed over.
    pub fn addRows(self: *Accum, n: u64) void {
        std.debug.assert(self.arg == null);
        self.n += n;
    }

    /// One row in, its argument's cell. A NULL counts for nothing,
    /// as in Postgres.
    pub fn add(self: *Accum, arloc: std.mem.Allocator, row: _expr.Row) !void {
        const v = try self.arg.?.cell(row);
        if (v == .null_value) return;

        switch (self.func) {
            .count => self.n += 1,
            .sum, .avg => {
                // bind admits only a number argument.
                const s = _expr.scalarOf(v).?;
                self.n += 1;
                self.sum = if (self.sum) |acc|
                    try _expr.add(arloc, acc, s)
                else
                    s;
            },
            .min, .max => {
                if (self.best) |b| {
                    const ord = _expr.compare(v, b);
                    const want: std.math.Order =
                        if (self.func == .min) .lt else .gt;
                    if (ord != want) return;
                }
                self.best = try v.dupe(arloc);
            },
        }
    }

    /// The aggregate's cell after the last row. No rows is a count of
    /// 0 and a NULL for the rest.
    pub fn result(self: *const Accum, arloc: std.mem.Allocator) !Value {
        switch (self.func) {
            .count => return .{ .int8 = @intCast(self.n) },
            .min, .max => return self.best orelse .null_value,
            .sum => {
                const s = self.sum orelse return .null_value;
                return self.asResult(arloc, s);
            },
            .avg => {
                const s = self.sum orelse return .null_value;
                const q: _expr.Scalar = switch (s) {
                    .float => |f| .{
                        .float = f / @as(f64, @floatFromInt(self.n)),
                    },
                    .int, .numeric => .{ .numeric = try Numeric.div(
                        _expr.toNumeric(s),
                        Numeric.fromInt(self.n),
                    ) },
                    .text => unreachable,
                };
                return self.asResult(arloc, q);
            },
        }
    }

    /// `s` as a cell of the result type.
    fn asResult(
        self: *const Accum,
        arloc: std.mem.Allocator,
        s: _expr.Scalar,
    ) !Value {
        const col = try _expr.columnOf(arloc, self.ty.?);
        return _expr.coerceScalar(arloc, s, col);
    }
};
