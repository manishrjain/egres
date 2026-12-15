// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! Runtime SQL types and values for the physical row codec.
//!
//! A table's columns are known only at runtime, so — unlike zbuf's
//! comptime schemas — a row carries no per-field tags. The PhysicalSchema
//! (schema.zig) drives encode/decode. `Type` classifies a column as fixed-
//! or variable-width; `Value` is a concrete typed cell, with `null_value`
//! representing SQL NULL in band so a decoded `Row` is self-contained.

const std = @import("std");
const pgwire = @import("pgwire");
const utils = @import("utils");
const date = utils.date;
/// The runtime column (table.zig imports this file too; Zig allows the
/// cycle). valueToText takes it because a char(n) cell is a plain text
/// value and only the column knows to pad it.
const Column = @import("table.zig").Column;
pub const numeric = @import("numeric.zig");
pub const Numeric = numeric.Numeric;

/// A borrowed byte string (names, row bytes, encoded keys); see
/// `utils.String`.
pub const String = utils.String;

/// SQL column types this codec stores. Fixed-width types live in the row's
/// fixed region at constant offsets; varlen types live in the trailing data
/// region, sliced via the row's offset directory.
///
/// Storage is native little-endian (see row.zig). Temporal types use the
/// Postgres integer-datetime widths but the Unix epoch: `date` = int4 days
/// and `timestamp`/`timestamptz` = int8 µs, both since 1970-01-01 UTC;
/// `time` = int8 µs since midnight; `interval` = int8 µs + int4 days +
/// int4 months (16 bytes). Postgres counts from 2000-01-01 in its binary
/// wire format only — that shift belongs to the wire encoder
/// (pgwire.pg_epoch_unix_us), never to storage. `uuid` is 16 opaque
/// bytes — not byte-swapped, since it isn't an integer.
///
/// Postgres has no unsigned integers, so `uint2`/`uint4`/`uint8` are ours,
/// stored as native-LE u16/u32/u64. On the wire each widens to the smallest
/// signed pg type that holds it — uint2→int4, uint4→int8 (both lossless,
/// native integers to the client) — except uint8, which no signed pg type
/// holds, so it is advertised as `numeric` (decimal text). The type NAME is
/// resolved by our DDL binder (libpg_query parses `uint8` as a generic type
/// name); Postgres itself never needs to know it.
pub const Type = enum {
    bool_,
    int2,
    int4,
    int8,
    uint2,
    uint4,
    uint8,
    float4,
    float8,
    date,
    time,
    timestamp,
    timestamptz,
    interval,
    uuid,
    text,
    bytea,
    /// `char(n)`: text stored stripped of trailing spaces, padded back
    /// to n codepoints on output. Cells are `Value.text`; the column's
    /// `type_mod` (n) drives the boundary behavior, never the value tag.
    bpchar,
    /// `varchar(n)`: text with a length check on the way in. Bare
    /// `varchar` is `.text`.
    varchar,
    /// `numeric` / `decimal`: an exact decimal (numeric.zig), the
    /// coefficient and its scale. `numeric(p, s)` packs the precision
    /// and scale into the column's `type_mod` as Postgres does,
    /// `(p << 16) | s`; a bare `numeric` has none and keeps each
    /// value's own scale.
    numeric,

    /// Byte width of a fixed-width type, or null for a varlen type.
    pub inline fn fixedWidth(self: Type) ?u8 {
        return switch (self) {
            .bool_ => 1,
            .int2, .uint2 => 2,
            .int4, .uint4, .float4, .date => 4,
            .int8, .uint8, .float8, .time, .timestamp, .timestamptz => 8,
            .interval, .uuid => 16,
            .numeric => 17,
            .text, .bytea, .bpchar, .varchar => null,
        };
    }

    /// The three string types. Their cells are all `Value.text` and
    /// they assign to and concatenate with each other freely.
    pub inline fn isString(self: Type) bool {
        return self == .text or self == .bpchar or self == .varchar;
    }

    pub inline fn isVarlen(self: Type) bool {
        return self.fixedWidth() == null;
    }

    /// Every integer width, signed or not.
    pub inline fn isInteger(self: Type) bool {
        return switch (self) {
            .int2, .int4, .int8, .uint2, .uint4, .uint8 => true,
            else => false,
        };
    }

    pub inline fn isFloat(self: Type) bool {
        return self == .float4 or self == .float8;
    }

    /// The types arithmetic computes over (expr.zig): the integers,
    /// the floats and numeric.
    pub inline fn isNumber(self: Type) bool {
        return self.isInteger() or self.isFloat() or self == .numeric;
    }

    /// Whether a value of this type may be assigned to a column of
    /// `to` by SET: the same type; any integer into any number (the
    /// width is range-checked on assignment); a float into a float
    /// or a numeric, a numeric into a numeric or a float. A float or
    /// numeric into an integer column is refused (PG would round).
    pub fn assignableTo(self: Type, to: Type) bool {
        if (self == to) return true;
        if (self.isInteger()) return to.isNumber();
        if (self.isFloat() or self == .numeric)
            return to.isFloat() or to == .numeric;
        if (self.isString()) return to.isString();
        return false;
    }

    /// Resolve a DDL type name to a storage Type, or null if unsupported.
    /// libpg_query normalizes pg_catalog spellings to internal names before
    /// we see them (int/integer→int4, bigint→int8, real→float4, boolean→
    /// bool, character varying→varchar, char/character→bpchar), and those
    /// internal names ARE our variant names — so the enum itself is the
    /// lookup table. Two spellings can't come from it: `bool` (the variant
    /// is bool_; `bool` is a Zig primitive) and `varchar`, which is `.text`
    /// here; the DDL parser turns it into `.varchar` when a length is
    /// given (the length lives in the column's `type_mod`).
    pub fn fromName(name: String) ?Type {
        if (std.mem.eql(u8, name, "bool")) return .bool_;
        if (std.mem.eql(u8, name, "varchar")) return .text;
        if (std.mem.eql(u8, name, "decimal")) return .numeric;
        if (std.mem.eql(u8, name, "char") or std.mem.eql(u8, name, "character")) return .bpchar;
        return std.meta.stringToEnum(Type, name);
    }

    /// The largest `char(n)` / `varchar(n)` Postgres accepts.
    pub const max_type_mod: u32 = 10_485_760;
};

/// A Postgres interval: months + days + microseconds kept separate (a
/// calendar month isn't a fixed span of days). Stored as int8 µs + int4
/// days + int4 months — pg's binary field order.
pub const Interval = struct {
    micros: i64 = 0,
    days: i32 = 0,
    months: i32 = 0,
};

/// A concrete cell value, tagged by type, plus `null_value` for SQL NULL.
/// Used both as encode input and decode output. `text`/`bytea` payloads are
/// borrowed slices: on decode they point into the source row buffer
/// (zero-copy), so they stay valid only as long as that buffer does.
pub const Value = union(enum) {
    null_value,
    bool_: bool,
    int2: i16,
    int4: i32,
    int8: i64,
    uint2: u16,
    uint4: u32,
    uint8: u64,
    float4: f32,
    float8: f64,
    date: i32,
    time: i64,
    timestamp: i64,
    timestamptz: i64,
    interval: Interval,
    uuid: [16]u8,
    text: String,
    bytea: String,
    numeric: Numeric,

    /// The cell's type, or null for SQL NULL. Every non-null tag is
    /// named exactly as its Type.
    pub fn ty(self: Value) ?Type {
        return switch (self) {
            .null_value => null,
            inline else => |_, tag| @field(Type, @tagName(tag)),
        };
    }

    /// The cell on `arloc`, outliving the row it came from: text and
    /// bytea borrow the row's bytes, so they are copied; the rest are
    /// values.
    pub fn dupe(self: Value, arloc: std.mem.Allocator) !Value {
        return switch (self) {
            .text => |s| .{ .text = try arloc.dupe(u8, s) },
            .bytea => |s| .{ .bytea = try arloc.dupe(u8, s) },
            else => self,
        };
    }
};

/// A decoded (possibly projected) row: one Value per requested column, in
/// the caller's projection order. Reusable — pass the same Row to repeated
/// `unmarshalRow` calls and its backing store is refilled instead
/// of reallocated per row. A struct (not a bare slice) so row operations
/// (iteration, formatting, re-projection) can hang off it later.
pub const Row = struct {
    /// The cell values, reused across decodes. External code reads via
    /// the accessors below; the codec resizes and fills it.
    values: std.ArrayList(Value) = .empty,

    pub inline fn len(self: Row) usize {
        return self.values.items.len;
    }

    pub inline fn at(self: Row, index: usize) Value {
        return self.values.items[index];
    }

    /// The cells as a slice, in projection order.
    pub inline fn cells(self: Row) []const Value {
        return self.values.items;
    }

    /// Overwrite one cell — an UPDATE's SET on a decoded pre-image.
    /// The next unmarshalRow refills every cell, so the reused list is
    /// free to take it.
    pub inline fn set(self: *Row, index: usize, value: Value) void {
        self.values.items[index] = value;
    }

    /// Free the backing list. Borrowed text/bytea payloads point into the
    /// source row buffer and are not owned, so only the cell array is freed.
    pub fn deinit(self: *Row, alloc: std.mem.Allocator) void {
        self.values.deinit(alloc);
    }
};

// -----------------------------------------------------------------------------
// Text ↔ Value + wire type mapping (INSERT literals, SELECT output).
// -----------------------------------------------------------------------------

/// Parse a SQL literal into a typed cell of column type `ty`. The returned
/// `text` Value BORROWS `text` (the caller keeps it alive until the row
/// is marshaled); a `bytea` in hex form is decoded into `alloc`. NULL is
/// handled by the caller, not here. Numeric/bool/date/timestamp/UUID parse
/// failures surface as errors (the executor maps them to 22P02); types
/// this slice can't parse (time, interval) return
/// `error.UnsupportedType` (→ 0A000).
pub fn textToValue(alloc: std.mem.Allocator, ty: Type, text: String) !Value {
    return switch (ty) {
        .bool_ => .{ .bool_ = try textToBool(text) },
        .int2 => .{ .int2 = try textToInt(i16, text) },
        .int4 => .{ .int4 = try textToInt(i32, text) },
        .int8 => .{ .int8 = try textToInt(i64, text) },
        .uint2 => .{ .uint2 = try textToInt(u16, text) },
        .uint4 => .{ .uint4 = try textToInt(u32, text) },
        .uint8 => .{ .uint8 = try textToInt(u64, text) },
        .float4 => .{ .float4 = try textToFloat(f32, text) },
        .float8 => .{ .float8 = try textToFloat(f64, text) },
        .text, .bpchar, .varchar => .{ .text = text },
        .bytea => .{ .bytea = try byteaFromText(alloc, text) },
        .timestamp => .{ .timestamp = try date.parseTimestamp(text, false) },
        .timestamptz => .{ .timestamptz = try date.parseTimestamp(text, true) },
        .date => .{ .date = try date.parseDate(text) },
        .numeric => .{ .numeric = try Numeric.parse(text) },
        .uuid => .{ .uuid = try textToUuid(text) },
        .time, .interval => error.UnsupportedType,
    };
}

/// An integer as Postgres's input functions read one: decimal, or
/// `0x` / `0o` / `0b` with that radix, a sign, underscores between
/// digits (and one right after the prefix, `0x_FF`), and whitespace
/// around it. Base 0 is std's spelling of the radix prefixes; the
/// underscore after one it does not take, so that form is parsed by
/// its radix from past the underscore.
fn textToInt(comptime T: type, text: String) !T {
    const s = std.mem.trim(u8, text, " \t\n\r");
    const signed = s.len > 0 and (s[0] == '-' or s[0] == '+');
    const body = if (signed) s[1..] else s;
    if (body.len > 3 and body[0] == '0' and body[2] == '_') {
        const base: u8 = switch (body[1]) {
            'x', 'X' => 16,
            'o', 'O' => 8,
            'b', 'B' => 2,
            else => 0,
        };
        if (base != 0) {
            const mag = try std.fmt.parseInt(i128, body[3..], base);
            const v = if (s[0] == '-') -mag else mag;
            return std.math.cast(T, v) orelse error.Overflow;
        }
    }
    return std.fmt.parseInt(T, s, 0);
}

/// A float as Postgres's input functions read one: a decimal or hex
/// number, `Infinity` / `inf` / `NaN` in any case, a sign, whitespace
/// around it; and underscores between digits, which Postgres takes
/// in the other number types only. A number too large for the type,
/// or too small to be anything but zero, is out of range (22003) as
/// in Postgres, where std rounds it to an infinity or to zero.
fn textToFloat(comptime T: type, text: String) !T {
    const s = std.mem.trim(u8, text, " \t\n\r");
    const f = try std.fmt.parseFloat(T, s);
    const signed = s[0] == '-' or s[0] == '+';
    const body = if (signed) s[1..] else s;
    if (std.math.isInf(f) and std.ascii.toLower(body[0]) != 'i')
        return error.Overflow;
    if (f == 0 and !std.ascii.startsWithIgnoreCase(body, "0x")) {
        const mantissa = body[0 .. std.mem.indexOfAny(u8, body, "eE") orelse
            body.len];
        if (std.mem.indexOfAny(u8, mantissa, "123456789") != null)
            return error.Overflow;
    }
    return f;
}

/// A text literal or parameter as a cell of `col`: parsed as its type
/// (textToValue) and fitted to its modifier, a string's length or a
/// numeric's precision and scale.
pub fn textToColumn(
    alloc: std.mem.Allocator,
    col: *const Column,
    text: String,
) !Value {
    if (col.ty.isString()) return .{ .text = try fitString(text, col) };
    const v = try textToValue(alloc, col.ty, text);
    if (v == .numeric) return .{ .numeric = try fitNumeric(v.numeric, col) };
    return v;
}

/// A numeric cell as column `col` stores it: rounded to the column's
/// scale, half away from zero, and within its precision; past that is
/// Postgres's "numeric field overflow" (22003). A column with no
/// modifier keeps the value's own scale.
pub fn fitNumeric(
    d: Numeric,
    col: *const Column,
) error{NumericOutOfRange}!Numeric {
    const mod = col.type_mod orelse return d;
    const precision: u16 = @intCast(mod >> 16);
    const scale: u16 = @intCast(mod & 0xFFFF);
    // NaN fits any column, an infinity none with a declared
    // precision, as in Postgres. A finite value holds at most
    // `max_digits`, so a scale past that fits nothing (rescale), and
    // a precision past that fits every value.
    if (d.isSpecial()) return if (d.isNaN()) d else error.NumericOutOfRange;
    if (scale > numeric.max_digits) return error.NumericOutOfRange;

    const r = d.rescale(@intCast(scale), .round) catch
        return error.NumericOutOfRange;

    if (precision <= numeric.max_digits and
        !r.fitsPrecision(@intCast(precision))) return error.NumericOutOfRange;

    return r;
}

/// A bytea literal: Postgres's hex form, `'\x0001'`, decoded into
/// `alloc`; without the prefix the bytes as they are, the escape form
/// without its escapes.
fn byteaFromText(alloc: std.mem.Allocator, text: String) !String {
    if (!std.mem.startsWith(u8, text, "\\x")) return text;
    const hex = text[2..];
    if (hex.len % 2 != 0) return error.InvalidBytea;
    const out = try alloc.alloc(u8, hex.len / 2);
    _ = std.fmt.hexToBytes(out, hex) catch return error.InvalidBytea;
    return out;
}

fn textToBool(text: String) !bool {
    // Postgres accepts several spellings; cover the common ones.
    if (eqlAny(text, &.{ "t", "true", "1", "yes", "on" })) return true;
    if (eqlAny(text, &.{ "f", "false", "0", "no", "off" })) return false;
    return error.InvalidBool;
}

fn textToUuid(text: String) ![16]u8 {
    var bytes: [16]u8 = undefined;
    var pos: usize = 0;
    const has_braces = text.len > 0 and text[0] == '{';
    if (has_braces) pos += 1;

    for (&bytes, 0..) |*byte, byte_idx| {
        if (text.len - pos < 2) return error.InvalidUuid;

        const high = std.fmt.charToDigit(text[pos], 16) catch
            return error.InvalidUuid;
        const low = std.fmt.charToDigit(text[pos + 1], 16) catch
            return error.InvalidUuid;

        byte.* = (high << 4) | low;
        pos += 2;
        if (byte_idx % 2 == 1 and byte_idx < bytes.len - 1 and
            pos < text.len and text[pos] == '-')
        {
            pos += 1;
        }
    }

    if (has_braces) {
        if (pos >= text.len or text[pos] != '}')
            return error.InvalidUuid;
        pos += 1;
    }

    if (pos != text.len) return error.InvalidUuid;
    return bytes;
}

fn eqlAny(text: String, options: []const String) bool {
    for (options) |o| if (std.ascii.eqlIgnoreCase(text, o)) return true;
    return false;
}

/// Check and normalize a string on its way into `col`, a string column:
/// its type says whether to strip, its `type_mod` is the length n (null
/// = no length check). Every string type must be valid UTF-8, as in
/// Postgres. `bpchar` strips trailing spaces (only U+0020, which is
/// never a continuation byte, so the strip needs no decoding) and, like
/// `varchar`, refuses more than n codepoints. A `bpchar` value whose
/// excess is only spaces is accepted. The result is a subslice of `s`.
pub fn fitString(
    s: String,
    col: *const Column,
) error{ InvalidUtf8, StringTooLong }!String {
    std.debug.assert(col.ty.isString());
    if (!std.unicode.utf8ValidateSlice(s)) return error.InvalidUtf8;

    // varchar maintains its trailing spaces. bpchar drops it.
    const out = if (col.ty == .bpchar) std.mem.trimEnd(u8, s, " ") else s;
    if (col.ty == .text) return out;

    const n = col.type_mod orelse return out;
    if (out.len > n and countCodepoints(out) > n) return error.StringTooLong;
    return out;
}

/// Codepoints in valid UTF-8 (`fitString` validated it).
fn countCodepoints(s: String) usize {
    return std.unicode.utf8CountCodepoints(s) catch unreachable;
}

/// Write a `bpchar` cell the way Postgres sends it: the stored (stripped)
/// text padded with spaces to `n` codepoints.
fn writePadded(w: *std.Io.Writer, s: String, n: u32) !void {
    try w.writeAll(s);
    const have = countCodepoints(s);
    if (have < n) try w.splatByteAll(' ', n - have);
}

/// A float as Postgres prints one: the shortest digits that read back
/// as the same value, written plainly while the decimal exponent is
/// in [-4, 15) for a float8 and [-4, 6) for a float4, and as
/// `d.ddde+XX` outside it; `Infinity`, `-Infinity` and `NaN` spelled
/// out, the forms client libraries parse.
fn writeFloat(w: *std.Io.Writer, x: anytype) !void {
    if (std.math.isNan(x)) return w.writeAll("NaN");
    if (std.math.isInf(x))
        return w.writeAll(if (x < 0) "-Infinity" else "Infinity");

    // std's scientific form is those shortest digits, `-1.5e300`.
    var buf: [40]u8 = undefined;
    const sci = std.fmt.bufPrint(&buf, "{e}", .{x}) catch unreachable;
    const at = std.mem.indexOfScalar(u8, sci, 'e').?;
    const exp = std.fmt.parseInt(i32, sci[at + 1 ..], 10) catch unreachable;
    const neg = sci[0] == '-';
    const mantissa = sci[@intFromBool(neg)..at];
    const lead = mantissa[0..1];
    const rest = if (mantissa.len > 2) mantissa[2..] else "";

    if (neg) try w.writeByte('-');
    const plain_below: i32 = if (@TypeOf(x) == f32) 6 else 15;
    if (exp < -4 or exp >= plain_below) {
        try w.writeAll(lead);
        if (rest.len > 0) try w.print(".{s}", .{rest});
        const sign: u8 = if (exp < 0) '-' else '+';
        return w.print("e{c}{d:0>2}", .{ sign, @abs(exp) });
    }
    if (exp < 0) {
        try w.writeAll("0.");
        try w.splatByteAll('0', @intCast(-exp - 1));
        try w.writeAll(lead);
        return w.writeAll(rest);
    }
    const whole: usize = @intCast(exp);
    try w.writeAll(lead);
    if (rest.len <= whole) {
        try w.writeAll(rest);
        return w.splatByteAll('0', whole - rest.len);
    }
    try w.print("{s}.{s}", .{ rest[0..whole], rest[whole..] });
}

/// Render a non-null cell as its text-format wire representation. `col` is
/// the cell's column when there is one: it decides the rendering where the
/// value alone cannot, since a `char(n)` cell is a plain `.text` stored
/// stripped and comes back padded to the column's length. null (a computed
/// cell such as count(*)) renders the value as is. The caller emits SQL
/// NULL as `proto.DataValue.null_value` and never passes it here.
pub fn valueToText(w: *std.Io.Writer, col: ?*const Column, v: Value) !void {
    if (col) |c| if (c.ty == .bpchar) {
        return writePadded(w, v.text, c.type_mod orelse 1);
    };

    switch (v) {
        .null_value => {}, // caller handles null out-of-band
        .bool_ => |b| try w.writeAll(if (b) "t" else "f"),
        .text => |s| try w.writeAll(s),
        // Postgres's hex form, as bytea_output = 'hex' sends it.
        .bytea => |b| try w.print("\\x{x}", .{b}),
        // `inline` keeps each numeric payload's concrete type for {d}.
        // time/interval text input is unsupported; their output remains
        // raw fields until Postgres text codecs are added.
        inline .int2,
        .int4,
        .int8,
        .uint2,
        .uint4,
        .uint8,
        .time,
        => |x| try w.print("{d}", .{x}),
        inline .float4, .float8 => |f| try writeFloat(w, f),
        .date => |days| try date.formatDate(w, days),
        .timestamp => |us| try date.formatTimestamp(w, us, false),
        .timestamptz => |us| try date.formatTimestamp(w, us, true),
        .interval => |iv| try w.print("{d}mon {d}d {d}us", .{ iv.months, iv.days, iv.micros }),
        .uuid => |u| try w.print("{x}-{x}-{x}-{x}-{x}", .{
            u[0..4],
            u[4..6],
            u[6..8],
            u[8..10],
            u[10..16],
        }),
        .numeric => |d| try d.format(w),
    }
}

/// Render a non-null cell in the binary wire format of the type it is
/// advertised as (pgTypeOid): the integers and floats big-endian, an
/// unsigned widened like its OID, uint8 as a numeric, the time types
/// counted from the 2000 epoch, strings and bytea as their bytes with
/// a `char(n)` padded as in text, and UUID as its 16 raw bytes. A type
/// advertised as text (time, interval) sends its text: that is text's
/// binary format.
pub fn valueToBinary(w: *std.Io.Writer, col: ?*const Column, v: Value) !void {
    switch (v) {
        .null_value => {}, // caller handles null out-of-band
        .bool_ => |b| try w.writeByte(@intFromBool(b)),
        .int2 => |n| try w.writeInt(i16, n, .big),
        .int4 => |n| try w.writeInt(i32, n, .big),
        .int8 => |n| try w.writeInt(i64, n, .big),
        .uint2 => |n| try w.writeInt(i32, n, .big),
        .uint4 => |n| try w.writeInt(i64, n, .big),
        .uint8 => |n| try pgwire.binary.encodeNumeric(w, n, 0),
        .float4 => |f| try w.writeInt(u32, @bitCast(f), .big),
        .float8 => |f| try w.writeInt(u64, @bitCast(f), .big),
        .date => |days| try w.writeInt(
            i32,
            days - pgwire.types.pg_epoch_unix_days,
            .big,
        ),
        .timestamp, .timestamptz => |us| try w.writeInt(
            i64,
            us - pgwire.types.pg_epoch_unix_us,
            .big,
        ),
        .bytea => |b| try w.writeAll(b),
        .numeric => |d| if (d.special()) |s|
            try pgwire.binary.encodeNumericSpecial(w, switch (s) {
                .nan => pgwire.binary.numeric_sign_nan,
                .inf => pgwire.binary.numeric_sign_pinf,
                .neg_inf => pgwire.binary.numeric_sign_ninf,
            })
        else
            try pgwire.binary.encodeNumeric(w, d.coef, d.scale),
        .uuid => |u| try w.writeAll(&u),
        .text, .time, .interval => try valueToText(w, col, v),
    }
}

/// Assign a typed cell to `col`, as Bind does with a binary parameter
/// whose declared type is not the column's: the same type passes (a
/// string through the column's length rule); any integer goes into any
/// number, range-checked (`error.IntOutOfRange`); a float into a float
/// (`error.FloatOutOfRange` when float4 cannot hold it); text is parsed
/// as the column's type, as a text-format parameter is. A float into an
/// integer column, and every other pairing, is `error.TypeMismatch`,
/// as Postgres refuses an assignment it would have to round or cannot
/// make at all. NULL passes.
pub fn valueToColumn(
    alloc: std.mem.Allocator,
    v: Value,
    col: *const Column,
) !Value {
    const from = v.ty() orelse return v;
    if (v == .text) return textToColumn(alloc, col, v.text);
    if (col.ty == .numeric) {
        const d: Numeric = switch (v) {
            .numeric => |d| d,
            inline .int2, .int4, .int8, .uint2, .uint4, .uint8 => |n| Numeric.fromInt(n),
            inline .float4, .float8 => |f| try Numeric.fromFloat(f),
            else => return error.TypeMismatch,
        };
        return .{ .numeric = try fitNumeric(d, col) };
    }
    if (v == .numeric) return switch (col.ty) {
        .float8 => .{ .float8 = v.numeric.toFloat() },
        .float4 => .{ .float4 = @floatCast(v.numeric.toFloat()) },
        else => error.TypeMismatch,
    };
    if (from == col.ty) return v;
    if (from.isInteger()) {
        const n: i128 = switch (v) {
            inline .int2, .int4, .int8, .uint2, .uint4, .uint8 => |x| x,
            else => unreachable,
        };
        return switch (col.ty) {
            .int2 => .{ .int2 = try fitInt(i16, n) },
            .int4 => .{ .int4 = try fitInt(i32, n) },
            .int8 => .{ .int8 = try fitInt(i64, n) },
            .uint2 => .{ .uint2 = try fitInt(u16, n) },
            .uint4 => .{ .uint4 = try fitInt(u32, n) },
            .uint8 => .{ .uint8 = try fitInt(u64, n) },
            .float4 => .{ .float4 = @floatFromInt(n) },
            .float8 => .{ .float8 = @floatFromInt(n) },
            else => error.TypeMismatch,
        };
    }
    if (from.isFloat()) {
        const f: f64 = switch (v) {
            inline .float4, .float8 => |x| x,
            else => unreachable,
        };
        return switch (col.ty) {
            .float8 => .{ .float8 = f },
            .float4 => {
                const narrow: f32 = @floatCast(f);
                if (std.math.isInf(narrow) and !std.math.isInf(f))
                    return error.FloatOutOfRange;
                return .{ .float4 = narrow };
            },
            else => error.TypeMismatch,
        };
    }
    return error.TypeMismatch;
}

fn fitInt(comptime T: type, n: i128) error{IntOutOfRange}!T {
    return std.math.cast(T, n) orelse error.IntOutOfRange;
}

/// Equality of two cells (same type expected — the caller coerces the filter
/// literal to the column's type first). NULL equals only NULL.
/// The order of two non-null cells of one type, as a WHERE comparison
/// sees it: numbers numerically, text and bytea bytewise, false before
/// true, the time types by their instant, an interval by its length
/// with a month as 30 days. Both sides must carry the same tag, which
/// a bound comparison guarantees (the literal was coerced to the
/// column).
pub fn orderValues(x: Value, y: Value) std.math.Order {
    std.debug.assert(std.meta.activeTag(x) == std.meta.activeTag(y));
    return switch (x) {
        .null_value => .eq,
        .bool_ => |b| std.math.order(@intFromBool(b), @intFromBool(y.bool_)),
        .text => std.mem.order(u8, x.text, y.text),
        .bytea => std.mem.order(u8, x.bytea, y.bytea),
        .uuid => std.mem.order(u8, &x.uuid, &y.uuid),
        .interval => std.math.order(intervalMicros(x.interval), intervalMicros(y.interval)),
        .float4 => |f| orderFloats(f, y.float4),
        .float8 => |f| orderFloats(f, y.float8),
        .numeric => |d| Numeric.order(d, y.numeric),
        inline else => |v, tag| std.math.order(v, @field(y, @tagName(tag))),
    };
}

/// Postgres float order: NaN is equal to itself and above every number,
/// as key.zig encodes it; std.math.order traps on a NaN instead.
pub fn orderFloats(a: f64, b: f64) std.math.Order {
    if (std.math.isNan(a)) return if (std.math.isNan(b)) .eq else .gt;
    if (std.math.isNan(b)) return .lt;
    return std.math.order(a, b);
}

/// An interval's length in microseconds for ordering: Postgres's
/// interval_cmp, a month 30 days and a day 24 hours.
fn intervalMicros(i: Interval) i128 {
    const day: i128 = 86_400_000_000;
    return @as(i128, i.micros) + day * i.days + day * 30 * i.months;
}

pub fn valuesEqual(x: Value, y: Value) bool {
    if (std.meta.activeTag(x) != std.meta.activeTag(y)) return false;
    return switch (x) {
        .null_value => true,
        .text => std.mem.eql(u8, x.text, y.text),
        .bytea => std.mem.eql(u8, x.bytea, y.bytea),
        .uuid => std.mem.eql(u8, &x.uuid, &y.uuid),
        .interval => std.meta.eql(x.interval, y.interval),
        .numeric => |d| d.eql(y.numeric),
        inline else => |v, tag| v == @field(y, @tagName(tag)),
    };
}

/// The Postgres OID advertised for a column of this type. Unsigned integers
/// widen to the smallest signed pg type that holds them (uint2→int4,
/// uint4→int8, uint8→numeric); types without a dedicated OID here are sent as
/// text (valueToText renders them).
pub fn pgTypeOid(ty: Type) pgwire.Oid {
    return switch (ty) {
        .bool_ => pgwire.oid.bool_,
        .int2 => pgwire.oid.int2,
        .int4, .uint2 => pgwire.oid.int4,
        .int8, .uint4 => pgwire.oid.int8,
        .uint8 => pgwire.oid.numeric,
        .float4 => pgwire.oid.float4,
        .float8 => pgwire.oid.float8,
        .timestamp => pgwire.oid.timestamp,
        .timestamptz => pgwire.oid.timestamptz,
        .date => pgwire.oid.date,
        .bpchar => pgwire.oid.bpchar,
        .varchar => pgwire.oid.varchar,
        .bytea => pgwire.oid.bytea,
        .numeric => pgwire.oid.numeric,
        .uuid => pgwire.oid.uuid,
        .text, .time, .interval => pgwire.oid.text,
    };
}

/// pgTypeOid's inverse, for the type a client declared in Parse: null
/// for an OID with no cell here (json, an array), as for 0.
pub fn typeFromOid(oid: pgwire.Oid) ?Type {
    return switch (oid) {
        pgwire.oid.bool_ => .bool_,
        pgwire.oid.int2 => .int2,
        pgwire.oid.int4 => .int4,
        pgwire.oid.int8 => .int8,
        pgwire.oid.float4 => .float4,
        pgwire.oid.float8 => .float8,
        pgwire.oid.numeric => .numeric,
        pgwire.oid.timestamp => .timestamp,
        pgwire.oid.timestamptz => .timestamptz,
        pgwire.oid.date => .date,
        pgwire.oid.bpchar => .bpchar,
        pgwire.oid.varchar => .varchar,
        pgwire.oid.bytea => .bytea,
        pgwire.oid.uuid => .uuid,
        pgwire.oid.text => .text,
        else => null,
    };
}

/// The RowDescription type modifier for a column: Postgres reports a
/// `char(n)` / `varchar(n)` length as n plus its 4-byte varlena header
/// (VARHDRSZ), and -1 for every type without a modifier.
pub fn pgTypeModifier(type_mod: ?u32) i32 {
    const n = type_mod orelse return -1;
    return @as(i32, @intCast(n)) + 4;
}

test {
    std.testing.refAllDecls(@This());
}
