// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! Expressions over stored rows: a SET value, a WHERE operand, a
//! SELECT target. `Node` is the resolved form — parse.Expr with its
//! columns bound to the table, its literals typed, and its operators
//! and calls type-checked — `Node.cell` computes it against one row,
//! and `Node.eval` assigns the result to a column. `bind` is pure and
//! reports an error set; `bindOrReply` adds the client-facing mapping.

const std = @import("std");
const pgwire = @import("pgwire");
const zdb = @import("zdb");

const _funcs = @import("funcs.zig");
const _parse = @import("parse.zig");
const _scope = @import("scope.zig");
const _table = @import("table.zig");
const _value = @import("value.zig");
const String = _value.String;
const _server = @import("server.zig");

const replyErrorCode = _server.replyErrorCode;
const Column = _table.Column;
pub const ColumnAt = _scope.ColumnAt;
pub const Scope = _scope.Scope;
const Table = _table.Table;
const Value = _value.Value;
const Numeric = _value.Numeric;
const Type = _value.Type;
const Op = _parse.Expr.Op;
const Func = _funcs.Func;

/// An expression bound to its table: parse.Expr with its leaves
/// resolved — a literal is a typed cell, a column is the table's —
/// and every operator's result type fixed. A root literal is typed by
/// the column it meets, when there is one (parse.litToValue: `SET a =
/// 1`, `WHERE name = 'x'`); any other literal is the widest cell of
/// its kind (int8 / numeric / text). At eval, leaves lift to a Scalar
/// — integers compute in i128, floats in f64, text is bytes for `||`
/// — and the result is coerced to the target column or widened to a
/// cell of its own type, unless the root is a leaf: then it IS the
/// cell (any type; Scalar never sees a date or a uuid). Children are
/// pointers only because a union cannot hold itself by value.
/// One row an expression is evaluated against: a slot per FROM source
/// (scope.zig), each its table and its stored item, and where a
/// computed value lives. The executor passes its per-row scratch,
/// reset after the row; a SET passes the statement arena, since the
/// value outlives the row. Text a leaf yields borrows the item's value
/// either way. A slot with no item is the side an outer join extended
/// with no match: every column of it reads NULL. A SELECT without
/// FROM evaluates against no slots at all, and no leaf reads them,
/// since a tree bound without a source has no columns.
pub const Row = struct {
    scratch: std.mem.Allocator,
    slots: []const Slot = &.{},

    pub const Slot = struct {
        tbl: *const Table,
        item: ?zdb.kv.ItemRef,
    };

    /// What a batch holds in the slot of an outer join's unmatched
    /// side: an item with no key. No stored row lacks one, every
    /// primary starts with the 8-byte egid, so `present` is one length
    /// test.
    pub const absent: zdb.kv.Item = .{
        .key = .{},
        .versions = .{ .one = .{ .ts = 0, .meta = .raw, .value = "" } },
    };

    pub fn present(item: zdb.kv.ItemRef) bool {
        return item.key.primary.len > 0;
    }

    /// `items`, one per slot in slot order, as the row they make: slot
    /// i's table is the scope's source i. `slots` is the caller's
    /// storage for `items.len` slots, since the row borrows it.
    pub fn init(
        scratch: std.mem.Allocator,
        scope: Scope,
        items: []const zdb.kv.Item,
        slots: []Slot,
    ) Row {
        for (items, slots[0..items.len], 0..) |*item, *slot, i| {
            const src = scope.sources[i];
            std.debug.assert(src.slot == i);
            slot.* = .{
                .tbl = src.table,
                .item = if (present(item)) item else null,
            };
        }
        return .{ .scratch = scratch, .slots = slots[0..items.len] };
    }

    /// The cell `at` names: the egid from the key, any other column
    /// by a null-bit test plus one O(1) read (Table.parseCol).
    pub fn cell(self: Row, at: ColumnAt) Value {
        const slot = self.slots[at.slot];
        const item = slot.item orelse return .null_value;
        return slot.tbl.parseCol(item, at.col);
    }
};

pub const Node = union(enum) {
    value: Value,
    column: ColumnAt,
    /// A `$n` bound before Bind, `SELECT n + $1 FROM t` under a
    /// statement's Describe: the type Parse declared, null when it
    /// declared none (resolved by its context, as a NULL leaf is).
    /// Describe reads only types; Execute binds anew with values.
    param: ?Type,
    binop: BinOp,
    call: CallNode,
    /// A conversion at eval, `(a + 1)::text`: the operand's cell as a
    /// cell of `col`, the cast's type and modifier as a Column (what
    /// value.fitString and fitNumeric read). A cast of a literal never
    /// gets here: bind reads the literal as the type and the node is
    /// its value, so only a NULL and a computed operand are cast at
    /// eval.
    cast: CastNode,

    pub const CastNode = struct {
        node: *const Node,
        col: *const Column,
    };
    pub const BinOp = struct {
        op: Op,
        lhs: *const Node,
        rhs: *const Node,
        /// What the operator yields (resultType), fixed at bind.
        ty: ?Type,
    };
    pub const CallNode = struct {
        func: *const Func,
        args: []const *const Node,
        /// What the call yields (Func.resultType), fixed at bind.
        ty: ?Type,
    };

    /// The slots the expression reads, bit i for slot i: what the
    /// planner places a term by.
    pub fn slots(self: *const Node) u16 {
        return switch (self.*) {
            .value, .param => 0,
            .column => |at| @as(u16, 1) << @intCast(at.slot),
            .binop => |b| b.lhs.slots() | b.rhs.slots(),
            .call => |call| slotsOfAll(call.args),
            .cast => |cast| cast.node.slots(),
        };
    }

    fn slotsOfAll(nodes: []const *const Node) u16 {
        var mask: u16 = 0;
        for (nodes) |n| mask |= n.slots();
        return mask;
    }

    /// The type this node evaluates to, or null for a NULL-only
    /// subtree (which takes the other operand's type, and fits any
    /// column).
    pub fn ty(self: *const Node) ?Type {
        return switch (self.*) {
            .value => |v| v.ty(),
            .column => |at| at.col.ty,
            .param => |t| t,
            .binop => |b| b.ty,
            .call => |call| call.ty,
            .cast => |cast| cast.col.ty,
        };
    }

    /// The column that decides how this node's cell prints and is
    /// described, when one does: a column's, or a cast's target
    /// (`'a'::char(3)` pads to 3). null for a computed cell.
    pub fn formatColumn(self: *const Node) ?*const Column {
        return switch (self.*) {
            .column => |at| at.col,
            .cast => |cast| cast.col,
            else => null,
        };
    }

    /// Whether this tree's result may be assigned to `target`.
    pub fn fits(self: *const Node, target: *const Column) bool {
        const result = self.ty() orelse return true;
        return result.assignableTo(target.ty);
    }

    /// This tree's value for one row as a cell of its own type: a leaf
    /// is the cell itself, whatever its type; a computed result is the
    /// widest cell of its kind (int8, float8, text). Text borrows
    /// `row.item` or lives in `row.scratch`.
    pub fn cell(self: *const Node, row: Row) EvalError!Value {
        switch (self.*) {
            .value => |v| return v,
            .column => |at| return row.cell(at),
            .param => unreachable, // Describe's tree is never evaluated
            .cast => |cast| return castCell(row.scratch, cast, row),
            .binop, .call => {},
        }
        const s = try self.scalar(row) orelse return .null_value;
        return switch (s) {
            .int => .{ .int8 = try intCast(i64, s) },
            .float => |f| .{ .float8 = f },
            .numeric => |d| .{ .numeric = d },
            .text => |t| .{ .text = t },
        };
    }

    /// Evaluate against a row's pre-image, as a cell of `col` — the
    /// column this tree was bound against. A text result borrows
    /// `row.item` (a column, a text literal) or lives in `row.scratch`
    /// (a `||` result), the statement arena for a SET; either outlives
    /// the row's rewrite.
    pub fn eval(
        self: *const Node,
        row: Row,
        col: *const Column,
    ) EvalError!Value {
        std.debug.assert(self.fits(col));
        // A leaf already of the target's type is the cell itself.
        // (A string column of another length is not a leaf of the
        // target's type: its cell must go through the length check.)
        switch (self.*) {
            .value => |v| if (v == .null_value or v.ty() == col.ty) return v,
            .column => |at| if (at.col.ty == col.ty and
                at.col.type_mod == col.type_mod) return row.cell(at),
            .param => unreachable, // Describe's tree is never evaluated
            // A cast's cell is already of its type, which fits the
            // target (bind checked): the same type is the cell itself,
            // a string of another length goes through the length
            // check, a number is widened or narrowed as a computed one.
            .cast => |cast| {
                const v = try castCell(row.scratch, cast, row);
                if (v == .null_value) return v;
                if (v.ty() == col.ty and cast.col.type_mod == col.type_mod)
                    return v;
                return coerceScalar(row.scratch, scalarOf(v).?, col);
            },
            .binop, .call => {},
        }
        const result = try self.scalar(row) orelse return .null_value;
        return coerceScalar(row.scratch, result, col);
    }

    /// This subtree's value for one row, before assignment; null = SQL
    /// NULL.
    fn scalar(self: *const Node, row: Row) EvalError!?Scalar {
        switch (self.*) {
            .value => |v| return scalarOf(v),
            .column => |at| return scalarOf(row.cell(at)),
            .param => unreachable, // Describe's tree is never evaluated
            // Under an operator or a call a cast is to a number or a
            // string (bind), so its cell is a scalar or NULL.
            .cast => |cast| return scalarOf(try castCell(row.scratch, cast, row)),
            .binop => |b| {
                // Both sides first, then the NULL check: PG raises on
                // `NULL + 1/0` too.
                const lhs = try b.lhs.scalar(row);
                const rhs = try b.rhs.scalar(row);
                const l = lhs orelse return null;
                const r = rhs orelse return null;
                return try applyOp(row.scratch, b.op, l, r);
            },
            .call => |call| {
                // Every argument first, as for an operator: PG raises
                // on `COALESCE(NULL, 1/0)` too.
                const vals = try row.scratch.alloc(?Scalar, call.args.len);
                for (call.args, vals) |arg, *val| val.* = try arg.scalar(row);
                switch (call.func.eval) {
                    .strict => |f| {
                        const plain = try row.scratch.alloc(Scalar, vals.len);
                        for (vals, plain) |val, *slot|
                            slot.* = val orelse return null;
                        return try f(row.scratch, plain);
                    },
                    .lax => |f| return try f(row.scratch, vals),
                }
            },
        }
    }
};

pub const BindError = error{
    UndefinedColumn,
    /// An aggregate over a type it has no form for, sum(text).
    NoSuchAggregate,
    AmbiguousColumn,
    UndefinedTable,
    InvalidValue,
    NumericOutOfRange,
    UnsupportedValue,
    TypeMismatch,
    NoSuchOperator,
    CannotCast,
    StringTooLong,
    InvalidUtf8,
    OutOfMemory,
};

/// Bind one node and, recursively, its children, pure: names →
/// columns, literals and `$n` values → typed cells, operators
/// type-checked against their operands. `scope` is what a column name
/// resolves against (scope.zig); empty for a SELECT without FROM,
/// where every column is undefined. `target` is the column being
/// assigned — set at the root, null under an operator. A literal
/// takes its type (as PG resolves an "unknown" literal from where it
/// stands: `'7'` into an int, `'t'` into a bool), and the root's
/// result must fit it.
/// `arloc` (the statement arena) backs the tree. `bindOrReply` adds
/// the wire; pub for the unit tests, which have no connection to
/// reply on.
pub fn bind(
    arloc: std.mem.Allocator,
    scope: Scope,
    expr: _parse.Expr,
    target: ?*const Column,
    params: pgwire.Params,
    excluded: ?[]const Value,
) BindError!*const Node {
    const node = try arloc.create(Node);
    switch (expr) {
        // `SELECT n + $1 FROM t` under a statement's Describe: no
        // value for $1 yet, so the leaf is the type Parse declared.
        .literal => |lit| node.* = if (lit == .param and
            !_parse.paramBound(params, lit.param))
            .{ .param = _parse.paramDeclared(params, lit.param) }
        else
            .{ .value = try literalValue(arloc, lit, target, params) },
        .column => |ref| node.* = .{ .column = try scope.resolve(ref) },
        // EXCLUDED.col in ON CONFLICT DO UPDATE SET: the proposed
        // row's cell, already of its column's type, bound as a
        // constant. A SET with no proposed row (UPDATE) has no
        // EXCLUDED's columns are the INSERT's table's, the scope's
        // one source: an INSERT never has a FROM list to search.
        .excluded => |name| {
            const cells = excluded orelse return error.UndefinedColumn;
            if (scope.sources.len == 0) return error.UndefinedColumn;
            const t = scope.sources[0].table;
            const col = t.column(name) orelse return error.UndefinedColumn;
            node.* = .{ .value = cells[col.pos] };
        },
        // A quoted literal beside a number is that number's type, as
        // Postgres resolves an unknown literal by its partner: `2 *
        // '3'` is 6 and `'nan'::numeric / '0'` is NaN.
        .binop => |b| {
            var lhs = try bind(arloc, scope, b.lhs.*, null, params, excluded);
            var rhs = try bind(arloc, scope, b.rhs.*, null, params, excluded);
            if (b.op != .concat) {
                if (partnerType(b.lhs.*, rhs)) |ty|
                    lhs = try literalAs(arloc, b.lhs.literal, ty);
                if (partnerType(b.rhs.*, lhs)) |ty|
                    rhs = try literalAs(arloc, b.rhs.literal, ty);
            }
            node.* = .{ .binop = .{
                .op = b.op,
                .lhs = lhs,
                .rhs = rhs,
                .ty = try resultType(b.op, lhs.ty(), rhs.ty()),
            } };
        },
        // A quoted literal where the function takes a number reads as
        // one, as Postgres types an unknown by the parameter:
        // `power(2, '3')` is 8.
        .call => |call| {
            const args = try arloc.alloc(*const Node, call.args.len);
            for (call.args, args, 0..) |arg, *slot, pos| {
                slot.* = try bind(arloc, scope, arg, null, params, excluded);
                if (arg == .literal and arg.literal == .str and
                    call.func.wantsNumber(pos))
                    slot.* = try numberLiteral(arloc, arg.literal.str);
            }
            const tys = try arloc.alloc(?Type, args.len);
            for (args, tys) |arg, *t| t.* = arg.ty();
            node.* = .{ .call = .{
                .func = call.func,
                .args = args,
                .ty = try call.func.resultType(tys),
            } };
        },
        .cast => |cast| node.* = try bindCast(
            arloc,
            scope,
            cast,
            params,
            excluded,
        ),
    }
    if (target) |col| {
        if (!node.fits(col)) return error.TypeMismatch;
    }
    return node;
}

/// The type a quoted literal takes from the other operand: the
/// partner's, when the literal is a string and the partner a number;
/// null leaves the literal as it was bound.
fn partnerType(lit: _parse.Expr, partner: *const Node) ?Type {
    if (lit != .literal or lit.literal != .str) return null;

    const ty = partner.ty() orelse return null;
    return if (ty.isNumber()) ty else null;
}

/// A quoted literal read as a cell of `ty`, as it would be for a
/// column of that type: `'3'` as int8 is 3, `'inf'` as numeric is
/// Infinity, `'x'` as any number is InvalidValue.
pub fn literalAs(
    arloc: std.mem.Allocator,
    lit: _parse.Literal,
    ty: Type,
) BindError!*const Node {
    const node = try arloc.create(Node);
    const col = try columnOf(arloc, ty);
    node.* = .{ .value = try literalValue(arloc, lit, col, params_none) };
    return node;
}

const params_none: pgwire.Params = .{};

/// A quoted literal as the number it spells, int8, numeric or float8
/// by its text (numberFromText), with NaN and the infinities as
/// numerics; a word is InvalidValue, Postgres's 22P02.
fn numberLiteral(arloc: std.mem.Allocator, text: String) BindError!*const Node {
    const node = try arloc.create(Node);
    node.* = .{ .value = numberFromText(text) catch blk: {
        const d = Numeric.parse(text) catch return error.InvalidValue;
        break :blk .{ .numeric = d };
    } };
    return node;
}

/// A column of `ty` and nothing else, for reading a literal as the
/// type or casting a cell to it.
pub fn columnOf(arloc: std.mem.Allocator, ty: Type) !*const Column {
    const col = try arloc.create(Column);
    col.* = .{
        .column_id = std.math.maxInt(u32),
        .pos = std.math.maxInt(usize),
        .name = "",
        .ty = ty,
        .pkey_position = null,
    };
    return col;
}

/// `expr::type`. A literal is read as the type, as it is read as the
/// type of a column it meets (`'0x10'::int4` is 16, `'NaN'::float8`
/// a NaN), and the node is the value; a `$n` under Describe is a
/// param leaf of the type. A NULL keeps a cast node so Describe types
/// it. Anything else is converted at eval, so the operand must be
/// something castCell converts: a string to any type (read as its
/// text), a number to a number or a string. Any other pairing is
/// CannotCast, PG's 42846.
fn bindCast(
    arloc: std.mem.Allocator,
    scope: Scope,
    cast: _parse.Expr.Cast,
    params: pgwire.Params,
    excluded: ?[]const Value,
) BindError!Node {
    const col = try arloc.create(Column);
    col.* = .{
        .column_id = std.math.maxInt(u32), // never egid's 0
        .pos = std.math.maxInt(usize),
        .name = "",
        .ty = cast.ty,
        .type_mod = cast.type_mod,
        .pkey_position = null,
    };

    if (cast.expr.* == .literal) {
        const lit = cast.expr.literal;
        if (lit == .param and !_parse.paramBound(params, lit.param))
            return .{ .param = cast.ty };

        // `1.5::int4` is 2: a number with a point is a numeric, and a
        // numeric converts to an integer by rounding, not by being
        // re-read as integer text. Bound as the number it is, then
        // converted as a computed operand would be, here at bind.
        if (lit == .float and cast.ty.isInteger()) {
            const inner = try arloc.create(Node);
            inner.* = .{ .value = try literalValue(arloc, lit, null, params) };
            const none: Row = .{ .scratch = arloc };
            const v = castCell(arloc, .{ .node = inner, .col = col }, none) catch |err|
                return switch (err) {
                    error.OutOfMemory => error.OutOfMemory,
                    error.IntOutOfRange,
                    error.NumericOutOfRange,
                    error.FloatOutOfRange,
                    => error.NumericOutOfRange,
                    else => error.InvalidValue,
                };
            return .{ .value = v };
        }
        const v = try literalValue(arloc, lit, col, params);
        // The value stands for the cast, except a NULL, whose type
        // Describe needs, and a char(n), whose padding the output
        // needs (formatColumn): those keep the node.
        if (v != .null_value and cast.ty != .bpchar) return .{ .value = v };

        const inner = try arloc.create(Node);
        inner.* = .{ .value = v };
        return .{ .cast = .{ .node = inner, .col = col } };
    }
    const inner = try bind(arloc, scope, cast.expr.*, null, params, excluded);
    if (inner.ty()) |from| {
        const ok = from.isString() or
            (from.isNumber() and (cast.ty.isNumber() or cast.ty.isString()));
        if (!ok) return error.CannotCast;
    }
    return .{ .cast = .{ .node = inner, .col = col } };
}

/// A cast's cell: the operand's cell converted to `cast.col`
/// (coerceScalar). NULL stays NULL.
fn castCell(
    arloc: std.mem.Allocator,
    cast: Node.CastNode,
    row: Row,
) EvalError!Value {
    const v = try cast.node.cell(row);
    if (v == .null_value) return v;
    // bind admits only a string or a number operand.
    return coerceScalar(arloc, scalarOf(v).?, cast.col);
}

/// A float or numeric as the nearest integer, half away from zero, as
/// Postgres casts a numeric to an integer; a NaN or infinity has none.
fn roundToInt(s: Scalar) EvalError!i128 {
    switch (s) {
        .numeric => |d| {
            if (d.isSpecial()) return error.IntOutOfRange;

            const whole = d.rescale(0, .round) catch return error.IntOutOfRange;
            return whole.coef;
        },
        .float => |f| {
            if (!std.math.isFinite(f)) return error.IntOutOfRange;

            const r = @round(f);
            const lim: f64 = @floatFromInt(std.math.maxInt(i64)); // 2^63
            if (r < -lim or r >= lim) return error.IntOutOfRange;

            return @intFromFloat(r);
        },
        .int, .text => unreachable,
    }
}

/// A literal as a cell: of `target`'s type when there is one
/// (parse.litToValue), else the widest cell of its own kind — int8,
/// numeric, text. A `$n` under an operator is its declared type when
/// it came in binary; a text one has only its text to go by, and is
/// read the way an unknown-typed literal would be: an integer, else a
/// numeric, else text (`abalance + $1` computes in int8 and is
/// range-checked on assignment). (A non-literal item never parses —
/// parseExpr rejects it.)
fn literalValue(
    arloc: std.mem.Allocator,
    lit: _parse.Literal,
    target: ?*const Column,
    params: pgwire.Params,
) BindError!Value {
    if (target) |col| {
        return _parse.litToValue(
            arloc,
            lit,
            col,
            params,
        ) catch |err| switch (err) {
            error.OutOfMemory => return error.OutOfMemory,
            error.UnsupportedLiteral,
            error.UnsupportedType,
            => return error.UnsupportedValue,
            error.StringTooLong => return error.StringTooLong,
            error.InvalidUtf8 => return error.InvalidUtf8,
            // A number the type cannot hold, `99999999999::int2`: PG's
            // 22003, as for a computed one.
            error.Overflow,
            error.NumericOutOfRange,
            error.IntOutOfRange,
            => return error.NumericOutOfRange,
            else => return error.InvalidValue,
        };
    }
    return switch (lit) {
        .int => |n| .{ .int8 = n },
        .float => |text| try numberFromText(text),
        .str => |s| .{ .text = s },
        .bool_ => |b| .{ .bool_ = b },
        .null_value => .null_value,
        .param => |n| {
            const v = _parse.untypedParam(params, n) catch |err| switch (err) {
                error.UnsupportedType => return error.UnsupportedValue,
                else => return error.InvalidValue,
            };
            return if (v == .text) untypedText(v.text) else v;
        },
        // parseExpr yields neither: a SET value is a constant or a
        // column, never a value function.
        .unsupported, .current_timestamp => unreachable,
    };
}

/// A numeric literal under an operator, from the text the scanner kept:
/// an int8 when it parses as one, else a numeric, as Postgres types an
/// unknown `1.5` (so `0.1 + 0.2` is exactly 0.3). An integer too wide
/// for int8 is a numeric too; one past numeric's 38 digits, `1e308`,
/// is a float8, the only cell that holds it.
fn numberFromText(text: String) BindError!Value {
    if (std.fmt.parseInt(i64, text, 10)) |n| return .{ .int8 = n } else |_| {}
    // 'NaN' and 'inf' read as numeric only where a numeric is asked
    // for; on their own they are words.
    const d = Numeric.parse(text) catch |err| switch (err) {
        error.NumericOutOfRange => {
            const f = std.fmt.parseFloat(f64, text) catch
                return error.InvalidValue;
            return .{ .float8 = f };
        },
        else => return error.InvalidValue,
    };
    if (d.isSpecial()) return error.InvalidValue;

    return .{ .numeric = d };
}

/// A bound value with no type to read it by: a number when it is
/// one, else text.
fn untypedText(text: String) Value {
    return numberFromText(text) catch .{ .text = text };
}

/// The type `lhs op rhs` yields, or NoSuchOperator when the operator
/// has no such operands: `||` takes two texts and yields text;
/// arithmetic takes two numbers and yields float8 if either is a
/// float, numeric if either is one, else int8 (the compute is i128 /
/// f64 / exact regardless, and the width is checked on assignment);
/// `%` has no float form (as in PG). A NULL-only side takes the
/// other's type.
fn resultType(op: Op, lhs: ?Type, rhs: ?Type) BindError!?Type {
    const l = lhs orelse rhs orelse return null;
    const r = rhs orelse l;
    if (op == .concat) {
        if (!l.isString() or !r.isString()) return error.NoSuchOperator;
        return .text;
    }
    if (!l.isNumber() or !r.isNumber()) return error.NoSuchOperator;
    if (l.isFloat() or r.isFloat()) {
        if (op == .mod) return error.NoSuchOperator;
        return .float8;
    }
    // Postgres has no integer `^`: two integers raise as numerics.
    if (l == .numeric or r == .numeric or op == .pow) return .numeric;

    return .int8;
}

/// Bind one SET assignment to its table and target column, replying
/// the client-facing error. null = the SQL error was already sent and
/// the statement is over; only OOM propagates.
pub fn bindOrReply(
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    scope: Scope,
    target: *const Column,
    expr: _parse.Expr,
    params: pgwire.Params,
    excluded: ?[]const Value,
) !?*const Node {
    return bind(arloc, scope, expr, target, params, excluded) catch |err| {
        if (err == error.OutOfMemory) return err;
        try replyBindErr(state, arloc, err, target);
        return null;
    };
}

/// A bind failure on the wire. `target` is the column the expression
/// is assigned to, when there is one: a too-long string names it.
pub fn replyBindErr(
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    err: BindError,
    target: ?*const Column,
) !void {
    const code = pgwire.sqlstate;
    switch (err) {
        error.OutOfMemory => return err,
        error.UndefinedColumn => try replyErrorCode(
            state,
            code.undefined_column,
            "column does not exist",
        ),
        error.AmbiguousColumn => try replyErrorCode(
            state,
            code.ambiguous_column,
            "column reference is ambiguous",
        ),
        error.UndefinedTable => try replyErrorCode(
            state,
            code.undefined_table,
            "missing FROM-clause entry for table",
        ),
        error.NumericOutOfRange => try replyErrorCode(
            state,
            pgwire.sqlstate.numeric_value_out_of_range,
            "numeric field overflow",
        ),
        error.InvalidValue => try replyErrorCode(
            state,
            code.invalid_text_representation,
            "invalid value for column type",
        ),
        error.UnsupportedValue => try replyErrorCode(
            state,
            code.feature_not_supported,
            "unsupported value or column type",
        ),
        error.TypeMismatch => try replyErrorCode(
            state,
            code.datatype_mismatch,
            "expression type does not match column type",
        ),
        error.NoSuchOperator => try replyErrorCode(
            state,
            code.undefined_function,
            "operator does not exist for these operand types",
        ),
        error.NoSuchAggregate => try replyErrorCode(
            state,
            code.undefined_function,
            "aggregate function does not exist for this argument type",
        ),
        error.CannotCast => try replyErrorCode(
            state,
            code.cannot_coerce,
            "cannot cast between these types",
        ),
        error.StringTooLong => if (target) |col|
            try replyStringTooLong(state, arloc, col)
        else
            try replyErrorCode(
                state,
                code.string_data_right_truncation,
                "value too long",
            ),
        error.InvalidUtf8 => try replyInvalidUtf8(state),
    }
}

/// 22001 with Postgres's wording: `value too long for type
/// character(84)` / `character varying(20)`. Shared with dml.zig
/// (INSERT literals, SET results at eval).
pub fn replyStringTooLong(
    state: *pgwire.ConnState,
    a: std.mem.Allocator,
    col: *const Column,
) !void {
    const type_name: String = if (col.ty == .bpchar) "character" else "character varying";
    const msg = try std.fmt.allocPrint(
        a,
        "value too long for type {s}({d})",
        .{ type_name, col.type_mod orelse 1 },
    );
    try replyErrorCode(state, pgwire.sqlstate.string_data_right_truncation, msg);
}

/// 22021, Postgres's wording.
pub fn replyInvalidUtf8(state: *pgwire.ConnState) !void {
    try replyErrorCode(
        state,
        pgwire.sqlstate.character_not_in_repertoire,
        "invalid byte sequence for encoding \"UTF8\"",
    );
}

pub const EvalError = error{
    IntOutOfRange,
    NumericOutOfRange,
    FloatOutOfRange,
    DivisionByZero,
    SubstringLength,
    PowerArgument,
    /// ln or log of zero or a negative, or a log base of one.
    LogArgument,
    /// width_bucket with no buckets, equal bounds, a NaN or an
    /// infinite bound.
    WidthBucketArgument,
    FieldPosition,
    LengthTooLarge,
    StringTooLong,
    InvalidUtf8,
    /// A string cast to a type it does not read as, `'abc'::int4`.
    InvalidValue,
    OutOfMemory,
};

/// What a subtree evaluates to before assignment. Integers of every
/// width compute as i128, floats as f64, numerics exactly.
pub const Scalar = union(enum) {
    int: i128,
    float: f64,
    numeric: Numeric,
    text: String,
};

/// A cell as an operand; null for SQL NULL and for a cell of a kind
/// no operator or function takes (a date, a uuid), which bind keeps
/// away from them.
pub fn scalarOf(v: Value) ?Scalar {
    return switch (v) {
        inline .int2, .int4, .int8, .uint2, .uint4, .uint8 => |n| .{ .int = n },
        inline .float4, .float8 => |f| .{ .float = f },
        .numeric => |d| .{ .numeric = d },
        .text => |s| .{ .text = s },
        else => null,
    };
}

/// Whether `lhs op rhs` has a meaning: two numbers, two strings, or
/// two cells of one type; a NULL-only side compares with anything.
pub fn comparable(lhs: ?Type, rhs: ?Type) bool {
    const l = lhs orelse return true;
    const r = rhs orelse return true;
    if (l.isNumber() and r.isNumber()) return true;
    if (l.isString() and r.isString()) return true;
    return l == r;
}

/// The order of two non-null cells a `comparable` pair yields: numbers
/// numerically across widths and kinds, strings bytewise, any other
/// type by value.orderValues.
pub fn compare(x: Value, y: Value) std.math.Order {
    if (scalarOf(x)) |l| if (scalarOf(y)) |r| return orderScalars(l, r);
    return _value.orderValues(x, y);
}

/// Two scalars of one kind: text bytewise, numbers as floats when
/// either is one, exactly otherwise. A float NaN is the largest number
/// and equal to itself, as in PG (value.orderFloats).
pub fn orderScalars(x: Scalar, y: Scalar) std.math.Order {
    if (x == .text) return std.mem.order(u8, x.text, y.text);
    if (x == .float or y == .float)
        return _value.orderFloats(toFloat(x), toFloat(y));
    if (x == .int and y == .int) return std.math.order(x.int, y.int);
    return Numeric.order(toNumeric(x), toNumeric(y));
}

/// `lhs + rhs` for two numbers: what sum and avg accumulate with.
pub fn add(
    arloc: std.mem.Allocator,
    lhs: Scalar,
    rhs: Scalar,
) EvalError!Scalar {
    return applyOp(arloc, .add, lhs, rhs);
}

fn applyOp(
    arloc: std.mem.Allocator,
    op: Op,
    lhs: Scalar,
    rhs: Scalar,
) EvalError!Scalar {
    if (op == .concat) {
        const joined = try std.mem.concat(arloc, u8, &.{ lhs.text, rhs.text });
        return .{ .text = joined };
    }
    if (lhs == .int and rhs == .int and op != .pow)
        return .{ .int = try intOp(op, lhs.int, rhs.int) };
    if (lhs == .float or rhs == .float)
        return .{ .float = try floatOp(op, toFloat(lhs), toFloat(rhs)) };
    return .{ .numeric = try numericOp(op, toNumeric(lhs), toNumeric(rhs)) };
}

fn toFloat(s: Scalar) f64 {
    return switch (s) {
        .int => |n| @floatFromInt(n),
        .float => |f| f,
        .numeric => |d| d.toFloat(),
        .text => unreachable,
    };
}

/// An integer or numeric operand as a decimal: what the exact
/// operations compute over.
pub fn toNumeric(s: Scalar) Numeric {
    return switch (s) {
        .int => |n| Numeric.fromInt(n),
        .numeric => |d| d,
        .float, .text => unreachable,
    };
}

/// Exact arithmetic (numeric.zig); a result past 38 digits is
/// NumericOutOfRange, as a coefficient the type cannot hold.
fn numericOp(op: Op, x: Numeric, y: Numeric) EvalError!Numeric {
    const r = switch (op) {
        .add => x.add(y),
        .sub => x.sub(y),
        .mul => x.mul(y),
        .div => x.div(y),
        .mod => x.mod(y),
        .pow => x.pow(y),
        .concat => unreachable,
    };
    return r catch |err| switch (err) {
        error.DivisionByZero => error.DivisionByZero,
        error.PowerArgument => error.PowerArgument,
        error.NumericOutOfRange,
        error.InvalidNumeric,
        => error.NumericOutOfRange,
    };
}

/// Checked i128 arithmetic; every overflow is IntOutOfRange (the
/// assignment's range check catches what fits i128 but not the
/// column). `/` truncates toward zero and `%` takes the dividend's
/// sign, as in PG.
fn intOp(op: Op, x: i128, y: i128) EvalError!i128 {
    switch (op) {
        .add => {
            const r = @addWithOverflow(x, y);
            if (r[1] != 0) return error.IntOutOfRange;
            return r[0];
        },
        .sub => {
            const r = @subWithOverflow(x, y);
            if (r[1] != 0) return error.IntOutOfRange;
            return r[0];
        },
        .mul => {
            const r = @mulWithOverflow(x, y);
            if (r[1] != 0) return error.IntOutOfRange;
            return r[0];
        },
        .div, .mod => {
            if (y == 0) return error.DivisionByZero;
            // minInt / -1 overflows and minInt % -1 traps: treat -1
            // as a negation so neither can happen.
            if (y == -1) return if (op == .div) intOp(.sub, 0, x) else 0;
            return if (op == .div) @divTrunc(x, y) else @rem(x, y);
        },
        .pow, .concat => unreachable,
    }
}

/// f64 arithmetic. Finite operands producing an infinity have
/// overflowed (PG: "value out of range: overflow"); division by zero
/// raises as PG's float8div does. `%` never binds for floats.
fn floatOp(op: Op, x: f64, y: f64) EvalError!f64 {
    const r = switch (op) {
        .add => x + y,
        .sub => x - y,
        .mul => x * y,
        .div => if (y == 0) return error.DivisionByZero else x / y,
        .pow => try floatPow(x, y),
        .mod, .concat => unreachable,
    };
    if (std.math.isInf(r) and !std.math.isInf(x) and !std.math.isInf(y))
        return error.FloatOutOfRange;
    return r;
}

/// x to the y in float8, with Postgres's refusals: zero to a negative
/// power, and a negative base to a fractional power, have no real
/// value. Infinities and NaN follow pow's own rules.
pub fn floatPow(x: f64, y: f64) EvalError!f64 {
    if (x == 0 and y < 0) return error.PowerArgument;
    if (x < 0 and std.math.isFinite(y) and @trunc(y) != y)
        return error.PowerArgument;

    const r = std.math.pow(f64, x, y);
    if (std.math.isInf(r) and std.math.isFinite(x) and std.math.isFinite(y))
        return error.FloatOutOfRange;

    return r;
}

/// A scalar as a cell of `target`, for an assignment and for a cast
/// alike; which pairings each may ask for is bind's to decide. Text
/// is read as the type (value.textToColumn, what a literal goes
/// through: `char(n)` stripped, lengths checked). A number becomes
/// text as it prints; an integer with a range check, a float or
/// numeric rounded half away from zero first, as Postgres does; a
/// float widened, or narrowed into a float4 (overflow →
/// FloatOutOfRange); a numeric fitted to its precision and scale.
pub fn coerceScalar(
    arloc: std.mem.Allocator,
    s: Scalar,
    target: *const Column,
) EvalError!Value {
    if (s == .text) {
        return _value.textToColumn(arloc, target, s.text) catch |err|
            switch (err) {
                error.OutOfMemory => error.OutOfMemory,
                error.StringTooLong => error.StringTooLong,
                error.InvalidUtf8 => error.InvalidUtf8,
                error.NumericOutOfRange => error.NumericOutOfRange,
                else => error.InvalidValue,
            };
    }
    if (target.ty.isString()) {
        const text = try _funcs.scalarText(arloc, s);
        return .{ .text = try _value.fitString(text, target) };
    }
    const n: Scalar = if (target.ty.isInteger() and s != .int)
        .{ .int = try roundToInt(s) }
    else
        s;
    switch (target.ty) {
        .int2 => return .{ .int2 = try intCast(i16, n) },
        .int4 => return .{ .int4 = try intCast(i32, n) },
        .int8 => return .{ .int8 = try intCast(i64, n) },
        .uint2 => return .{ .uint2 = try intCast(u16, n) },
        .uint4 => return .{ .uint4 = try intCast(u32, n) },
        .uint8 => return .{ .uint8 = try intCast(u64, n) },
        .float8 => return .{ .float8 = toFloat(n) },
        .float4 => {
            const wide = toFloat(n);
            const narrow: f32 = @floatCast(wide);
            if (std.math.isInf(narrow) and !std.math.isInf(wide))
                return error.FloatOutOfRange;
            return .{ .float4 = narrow };
        },
        .numeric => {
            const d = if (n == .float)
                Numeric.fromFloat(n.float) catch return error.NumericOutOfRange
            else
                toNumeric(n);
            return .{ .numeric = try _value.fitNumeric(d, target) };
        },
        // A number is cast only to a number or a string (bind).
        else => unreachable,
    }
}

fn intCast(comptime T: type, s: Scalar) EvalError!T {
    return std.math.cast(T, s.int) orelse error.IntOutOfRange;
}
