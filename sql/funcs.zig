// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The functions an expression may call, one table entry each: the
//! name the parser resolves, the arity it checks, how bind types the
//! call and how eval computes it. A function is added here and
//! nowhere else: parse, bind and eval read the entry.

const std = @import("std");

const pgwire = @import("pgwire");

const _expr = @import("expr.zig");
const _value = @import("value.zig");
const _unicode = @import("unicode.zig");
const String = _value.String;
const Type = _value.Type;
const Scalar = _expr.Scalar;
const Numeric = _value.Numeric;
const EvalError = _expr.EvalError;

pub const StrictEval = *const fn (
    arloc: std.mem.Allocator,
    args: []const Scalar,
) EvalError!?Scalar;

pub const Func = struct {
    name: String,
    /// How many arguments a call takes; `max_args` null is any number
    /// from `min_args` up.
    min_args: u8,
    max_args: ?u8,
    args: Args,
    result: Result,
    eval: Eval,

    pub const Kind = enum { string, number };

    /// What a call's arguments may be. Every function takes what a
    /// Scalar holds, strings and numbers; a NULL-only argument fits
    /// any function.
    pub const Args = union(enum) {
        /// Strings and numbers mixed freely.
        scalar,
        /// All strings or all numbers.
        one_kind,
        /// A kind per position; past the last, it repeats.
        each: []const Kind,
    };

    pub const Result = union(enum) {
        fixed: Type,
        /// The widest type of the arguments' kind, text, float8 or
        /// int8, as an operator yields.
        widest,
        /// numeric when an argument is one, else float8: how Postgres
        /// resolves exp, ln, log, power and sqrt over its two forms.
        numeric_or_float8,
    };

    /// Postgres's strictness: a `strict` function is NULL on any NULL
    /// argument and never sees one; a `lax` one is handed the NULLs.
    pub const Eval = union(enum) {
        strict: StrictEval,
        lax: *const fn (
            arloc: std.mem.Allocator,
            args: []const ?Scalar,
        ) EvalError!?Scalar,
    };

    /// The type a call yields, or NoSuchOperator for arguments the
    /// function has no form for.
    pub fn resultType(
        self: *const Func,
        args: []const ?Type,
    ) error{NoSuchOperator}!?Type {
        var ty: ?Type = null;
        for (args, 0..) |arg, pos| {
            const t = arg orelse continue;
            if (!t.isString() and !t.isNumber()) return error.NoSuchOperator;
            switch (self.args) {
                .scalar => {},
                .one_kind => if (ty) |prev| {
                    if (prev.isString() != t.isString()) {
                        return error.NoSuchOperator;
                    }
                },
                .each => |kinds| {
                    const want = kinds[@min(pos, kinds.len - 1)];
                    if ((want == .string) != t.isString()) {
                        return error.NoSuchOperator;
                    }
                },
            }
            // The widest of the kind: text, or int8 < numeric < float8
            // across the number arguments.
            const wide: Type = if (t.isString())
                .text
            else if (t.isFloat())
                .float8
            else if (t == .numeric)
                .numeric
            else
                .int8;
            const prev = ty orelse {
                ty = wide;
                continue;
            };
            if (prev.isNumber() and numberRank(wide) > numberRank(prev))
                ty = wide;
        }
        return switch (self.result) {
            .fixed => |t| t,
            .widest => ty,
            .numeric_or_float8 => if (ty == .numeric) .numeric else .float8,
        };
    }

    fn numberRank(t: Type) u8 {
        return switch (t) {
            .float8 => 2,
            .numeric => 1,
            else => 0,
        };
    }

    /// Whether the argument at `pos` is a number by the signature
    /// alone: a numbers-only position of `.each`. A `.scalar` or
    /// `.one_kind` function reads a quoted literal as text.
    pub fn wantsNumber(self: *const Func, pos: usize) bool {
        return switch (self.args) {
            .each => |kinds| kinds[@min(pos, kinds.len - 1)] == .number,
            .scalar, .one_kind => false,
        };
    }

    /// Whether a call with `n` arguments has a form.
    pub fn takes(self: *const Func, n: usize) bool {
        const max = self.max_args orelse return n >= self.min_args;
        return n >= self.min_args and n <= max;
    }
};

const text_arg = &[_]Func.Kind{.string};
const text_args = &[_]Func.Kind{ .string, .string };
const text_count = &[_]Func.Kind{ .string, .number };
const text_count_text = &[_]Func.Kind{ .string, .number, .string };
const num_arg = &[_]Func.Kind{.number};
const num_args = &[_]Func.Kind{ .number, .number };

/// `name` for the same function: Postgres's second spelling.
fn alias(name: String, of: Func) Func {
    var func = of;
    func.name = name;
    return func;
}

// ---- NULL handling --------------------------------------------------

/// COALESCE is the first non-NULL argument. The grammar hands it over
/// as its own node, not a FuncCall; the parser maps it here.
pub const coalesce: Func = .{
    .name = "coalesce",
    .min_args = 1,
    .max_args = null,
    .args = .one_kind,
    .result = .widest,
    .eval = .{ .lax = evalCoalesce },
};

fn evalCoalesce(
    _: std.mem.Allocator,
    args: []const ?Scalar,
) EvalError!?Scalar {
    for (args) |arg| {
        if (arg) |s| return s;
    }
    return null;
}

/// NULLIF(a, b) is NULL when the two are equal, else a. Its own
/// grammar node as well.
pub const nullif: Func = .{
    .name = "nullif",
    .min_args = 2,
    .max_args = 2,
    .args = .one_kind,
    .result = .widest,
    .eval = .{ .lax = evalNullif },
};

fn evalNullif(
    _: std.mem.Allocator,
    args: []const ?Scalar,
) EvalError!?Scalar {
    const a = args[0] orelse return null;
    const b = args[1] orelse return a;
    return if (_expr.orderScalars(a, b) == .eq) null else a;
}

/// GREATEST and LEAST skip NULL arguments and are NULL only when every
/// argument is. Their own grammar node as well.
pub const greatest: Func = .{
    .name = "greatest",
    .min_args = 1,
    .max_args = null,
    .args = .one_kind,
    .result = .widest,
    .eval = .{ .lax = evalGreatest },
};
pub const least: Func = .{
    .name = "least",
    .min_args = 1,
    .max_args = null,
    .args = .one_kind,
    .result = .widest,
    .eval = .{ .lax = evalLeast },
};

fn evalGreatest(
    _: std.mem.Allocator,
    args: []const ?Scalar,
) EvalError!?Scalar {
    return extreme(args, .gt);
}

fn evalLeast(
    _: std.mem.Allocator,
    args: []const ?Scalar,
) EvalError!?Scalar {
    return extreme(args, .lt);
}

/// The argument that orders `want` against every other, NULLs skipped.
fn extreme(args: []const ?Scalar, want: std.math.Order) ?Scalar {
    var best: ?Scalar = null;
    for (args) |arg| {
        const s = arg orelse continue;
        const cur = best orelse {
            best = s;
            continue;
        };
        if (_expr.orderScalars(s, cur) == want) best = s;
    }
    return best;
}

// ---- strings --------------------------------------------------------

/// CONCAT skips NULL arguments and renders the rest as text; CONCAT
/// of nothing but NULLs is the empty string.
pub const concat: Func = .{
    .name = "concat",
    .min_args = 1,
    .max_args = null,
    .args = .scalar,
    .result = .{ .fixed = .text },
    .eval = .{ .lax = evalConcat },
};

fn evalConcat(
    arloc: std.mem.Allocator,
    args: []const ?Scalar,
) EvalError!?Scalar {
    var out: std.ArrayList(u8) = .empty;
    for (args) |arg| {
        const s = arg orelse continue;
        try out.appendSlice(arloc, try scalarText(arloc, s));
    }
    return .{ .text = out.items };
}

/// CONCAT_WS(', ', 'a', NULL, 'b') is 'a, b': the non-NULL arguments
/// joined by the separator. A NULL separator gives NULL.
pub const concat_ws: Func = .{
    .name = "concat_ws",
    .min_args = 1,
    .max_args = null,
    .args = .scalar,
    .result = .{ .fixed = .text },
    .eval = .{ .lax = evalConcatWs },
};

fn evalConcatWs(
    arloc: std.mem.Allocator,
    args: []const ?Scalar,
) EvalError!?Scalar {
    const sep = try scalarText(arloc, args[0] orelse return null);
    var out: std.ArrayList(u8) = .empty;
    var first = true;
    for (args[1..]) |arg| {
        const s = arg orelse continue;
        if (!first) try out.appendSlice(arloc, sep);
        first = false;
        try out.appendSlice(arloc, try scalarText(arloc, s));
    }
    return .{ .text = out.items };
}

/// LOWER and UPPER map case as Postgres's built-in collation does
/// (sql/unicode.zig); a libc or ICU collation can differ on a few
/// characters (docs/postgres-compatibility.md).
pub const lower: Func = .{
    .name = "lower",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = text_arg },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = evalLower },
};
pub const upper: Func = .{
    .name = "upper",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = text_arg },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = evalUpper },
};

fn evalLower(
    arloc: std.mem.Allocator,
    args: []const Scalar,
) EvalError!?Scalar {
    return .{ .text = try _unicode.lower(arloc, args[0].text) };
}

fn evalUpper(
    arloc: std.mem.Allocator,
    args: []const Scalar,
) EvalError!?Scalar {
    return .{ .text = try _unicode.upper(arloc, args[0].text) };
}

/// LENGTH counts characters, not bytes.
pub const length: Func = .{
    .name = "length",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = text_arg },
    .result = .{ .fixed = .int8 },
    .eval = .{ .strict = evalLength },
};
pub const char_length = alias("char_length", length);
pub const character_length = alias("character_length", length);

fn evalLength(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    return .{ .int = @intCast(try charCount(args[0].text)) };
}

/// SUBSTRING(s, start [, count]): characters from the 1-based start,
/// count of them or to the end. A start before 1 shortens the count,
/// as in Postgres; a negative count is an error.
pub const substring: Func = .{
    .name = "substring",
    .min_args = 2,
    .max_args = 3,
    .args = .{ .each = &[_]Func.Kind{ .string, .number, .number } },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = evalSubstring },
};
pub const substr = alias("substr", substring);

fn evalSubstring(
    _: std.mem.Allocator,
    args: []const Scalar,
) EvalError!?Scalar {
    const text = args[0].text;
    const len: i128 = @intCast(try charCount(text));
    // 0-based, end exclusive; a start before 1 eats into the count.
    var lo = try intArg(args[1]) - 1;
    var hi = len;
    if (args.len == 3) {
        const count = try intArg(args[2]);
        if (count < 0) return error.SubstringLength;
        hi = @min(hi, lo + count);
    }
    lo = @max(lo, 0);
    if (hi <= lo) return .{ .text = "" };
    return .{ .text = try charSlice(text, @intCast(lo), @intCast(hi)) };
}

/// REPLACE(s, from, to), every occurrence; an empty `from` changes
/// nothing.
pub const replace: Func = .{
    .name = "replace",
    .min_args = 3,
    .max_args = 3,
    .args = .{ .each = text_arg },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = evalReplace },
};

fn evalReplace(
    arloc: std.mem.Allocator,
    args: []const Scalar,
) EvalError!?Scalar {
    const text = args[0].text;
    const from = args[1].text;
    if (from.len == 0) return .{ .text = text };
    const out = std.mem.replaceOwned(u8, arloc, text, from, args[2].text) catch
        return error.OutOfMemory;
    return .{ .text = out };
}

/// TRIM's three forms: BTRIM, LTRIM and RTRIM(s [, chars]) strip the
/// characters of `chars` (a space without it) from both ends, the
/// start or the end. The grammar turns `TRIM(BOTH 'x' FROM s)` into
/// btrim(s, 'x').
pub const btrim: Func = .{
    .name = "btrim",
    .min_args = 1,
    .max_args = 2,
    .args = .{ .each = text_args },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = trimmer(true, true) },
};
pub const ltrim: Func = .{
    .name = "ltrim",
    .min_args = 1,
    .max_args = 2,
    .args = .{ .each = text_args },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = trimmer(true, false) },
};
pub const rtrim: Func = .{
    .name = "rtrim",
    .min_args = 1,
    .max_args = 2,
    .args = .{ .each = text_args },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = trimmer(false, true) },
};

/// The strict eval that trims the given ends: BTRIM, LTRIM and RTRIM
/// differ only in them.
fn trimmer(comptime front: bool, comptime back: bool) StrictEval {
    return struct {
        fn eval(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
            return try trim(args, front, back);
        }
    }.eval;
}

/// `args[0]` without the leading and trailing characters found in
/// `args[1]` (a space without it). Whole characters: a character's
/// bytes match in `chars` only at one of its own characters, since
/// no continuation byte can start one.
fn trim(args: []const Scalar, front: bool, back: bool) EvalError!Scalar {
    const chars = if (args.len > 1) args[1].text else " ";
    var text = args[0].text;
    if (front) while (text.len > 0) {
        const n = std.unicode.utf8ByteSequenceLength(text[0]) catch
            return error.InvalidUtf8;
        if (n > text.len) return error.InvalidUtf8;
        if (std.mem.indexOf(u8, chars, text[0..n]) == null) break;
        text = text[n..];
    };
    if (back) while (text.len > 0) {
        var start = text.len - 1;
        while (start > 0 and text[start] & 0xC0 == 0x80) start -= 1;
        if (std.mem.indexOf(u8, chars, text[start..]) == null) break;
        text = text[0..start];
    };
    return .{ .text = text };
}

/// LEFT(s, n) and RIGHT(s, n): the first or last n characters; a
/// negative n drops that many from the other end instead.
pub const left: Func = .{
    .name = "left",
    .min_args = 2,
    .max_args = 2,
    .args = .{ .each = text_count },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = cutter(.left) },
};
pub const right: Func = .{
    .name = "right",
    .min_args = 2,
    .max_args = 2,
    .args = .{ .each = text_count },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = cutter(.right) },
};

const Side = enum { left, right };

/// The strict eval for LEFT or RIGHT: the kept characters taken from
/// that end.
fn cutter(comptime side: Side) StrictEval {
    return struct {
        fn eval(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
            const text = args[0].text;
            const len = try charCount(text);
            const keep = keepCount(len, try intArg(args[1]));
            if (side == .left) return .{ .text = try charSlice(text, 0, keep) };
            return .{ .text = try charSlice(text, len - keep, len) };
        }
    }.eval;
}

/// How many of `len` characters LEFT or RIGHT keeps: n of them, or
/// all but -n when n is negative.
fn keepCount(len: usize, n: i128) usize {
    const l: i128 = @intCast(len);
    return @intCast(if (n >= 0) @min(n, l) else @max(l + n, 0));
}

/// A scalar as text: an integer in decimal, a float as a float8 cell
/// prints, text as it is.
pub fn scalarText(arloc: std.mem.Allocator, s: Scalar) EvalError!String {
    switch (s) {
        .text => |t| return t,
        .int => |n| return std.fmt.allocPrint(arloc, "{d}", .{n}),
        .float => |f| {
            var aw: std.Io.Writer.Allocating = .init(arloc);
            _value.valueToText(&aw.writer, null, .{ .float8 = f }) catch
                return error.OutOfMemory;
            return aw.written();
        },
        .numeric => |d| {
            var aw: std.Io.Writer.Allocating = .init(arloc);
            d.format(&aw.writer) catch return error.OutOfMemory;
            return aw.written();
        },
    }
}

fn charCount(text: String) EvalError!usize {
    return std.unicode.utf8CountCodepoints(text) catch error.InvalidUtf8;
}

/// The bytes of characters [lo, hi) of `text`: one walk, the end
/// found from the start rather than from the front again.
fn charSlice(text: String, lo: usize, hi: usize) EvalError!String {
    std.debug.assert(lo <= hi);
    const start = try charOffset(text, lo);
    const end = start + try charOffset(text[start..], hi - lo);
    return text[start..end];
}

/// The byte offset where character `n` starts; the end past the last.
fn charOffset(text: String, n: usize) EvalError!usize {
    var off: usize = 0;
    var i: usize = 0;
    while (i < n and off < text.len) : (i += 1) {
        off += std.unicode.utf8ByteSequenceLength(text[off]) catch
            return error.InvalidUtf8;
    }
    return @min(off, text.len);
}

/// MD5(s): the digest of the string's bytes, as 32 lowercase hex
/// digits.
pub const md5: Func = .{
    .name = "md5",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = text_arg },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = evalMd5 },
};

fn evalMd5(arloc: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    const Md5 = std.crypto.hash.Md5;
    var digest: [Md5.digest_length]u8 = undefined;
    Md5.hash(args[0].text, &digest, .{});
    const hex = std.fmt.bytesToHex(digest, .lower);
    return .{ .text = try arloc.dupe(u8, &hex) };
}

/// STRPOS(s, sub): the character `sub` first starts at, from 1; 0 when
/// it does not occur, 1 for an empty `sub`. The grammar turns
/// `POSITION(sub IN s)` into position(s, sub), the same order.
pub const strpos: Func = .{
    .name = "strpos",
    .min_args = 2,
    .max_args = 2,
    .args = .{ .each = text_arg },
    .result = .{ .fixed = .int4 },
    .eval = .{ .strict = evalStrpos },
};
pub const position = alias("position", strpos);

fn evalStrpos(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    const text = args[0].text;
    const at = std.mem.indexOf(u8, text, args[1].text) orelse
        return .{ .int = 0 };
    return .{ .int = @intCast(try charCount(text[0..at]) + 1) };
}

/// REVERSE(s), character by character, so a multibyte one stays whole.
pub const reverse: Func = .{
    .name = "reverse",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = text_arg },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = evalReverse },
};

fn evalReverse(
    arloc: std.mem.Allocator,
    args: []const Scalar,
) EvalError!?Scalar {
    const text = args[0].text;
    const out = try arloc.alloc(u8, text.len);
    var off: usize = 0;
    while (off < text.len) {
        const n = std.unicode.utf8ByteSequenceLength(text[off]) catch
            return error.InvalidUtf8;
        if (off + n > text.len) return error.InvalidUtf8;
        const end = text.len - off;
        @memcpy(out[end - n .. end], text[off .. off + n]);
        off += n;
    }
    return .{ .text = out };
}

/// The largest value Postgres builds: MaxAllocSize less the 4-byte
/// varlena header. REPEAT refuses a longer result, and LPAD and RPAD
/// one whose 4-byte-per-character worst case is longer, before
/// allocating anything.
const max_value_bytes: usize = (1 << 30) - 1 - 4;

/// `dst` filled with `pattern` again and again, cut where `dst` ends:
/// one copy, then each pass copies everything written so far, so n
/// copies take log n memcpys.
fn fillRepeating(dst: []u8, pattern: String) void {
    std.debug.assert(pattern.len > 0);
    var done = @min(pattern.len, dst.len);
    @memcpy(dst[0..done], pattern[0..done]);
    while (done < dst.len) {
        const n = @min(done, dst.len - done);
        @memcpy(dst[done..][0..n], dst[0..n]);
        done += n;
    }
}

/// REPEAT(s, n): s n times; empty for n below 1.
pub const repeat: Func = .{
    .name = "repeat",
    .min_args = 2,
    .max_args = 2,
    .args = .{ .each = text_count },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = evalRepeat },
};

fn evalRepeat(
    arloc: std.mem.Allocator,
    args: []const Scalar,
) EvalError!?Scalar {
    const text = args[0].text;
    const n = try intArg(args[1]);
    // An empty s is empty at any n, so its length divides the limit.
    if (n <= 0 or text.len == 0) return .{ .text = "" };
    if (n > max_value_bytes / text.len) return error.LengthTooLarge;
    const out = try arloc.alloc(u8, text.len * @as(usize, @intCast(n)));
    fillRepeating(out, text);
    return .{ .text = out };
}

/// LPAD and RPAD(s, n [, fill]): s padded to n characters with `fill`
/// (a space without it), repeated and cut to fit, on that side. An s
/// already n long or longer is cut to its first n characters; an empty
/// `fill` leaves a shorter s as it is; n below 1 is empty.
pub const lpad: Func = .{
    .name = "lpad",
    .min_args = 2,
    .max_args = 3,
    .args = .{ .each = text_count_text },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = padder(.left) },
};
pub const rpad: Func = .{
    .name = "rpad",
    .min_args = 2,
    .max_args = 3,
    .args = .{ .each = text_count_text },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = padder(.right) },
};

/// The strict eval for LPAD or RPAD: the padding goes on that side.
fn padder(comptime side: Side) StrictEval {
    return struct {
        fn eval(
            arloc: std.mem.Allocator,
            args: []const Scalar,
        ) EvalError!?Scalar {
            return try pad(arloc, args, side);
        }
    }.eval;
}

fn pad(
    arloc: std.mem.Allocator,
    args: []const Scalar,
    side: Side,
) EvalError!Scalar {
    const text = args[0].text;
    const n = try intArg(args[1]);
    if (n <= 0) return .{ .text = "" };

    const fill = if (args.len > 2) args[2].text else " ";
    const len = try charCount(text);
    // An s long enough is cut and an empty fill pads nothing, both
    // before the size check: Postgres takes a huge n with an empty
    // fill.
    if (n <= len) return .{ .text = try charSlice(text, 0, @intCast(n)) };
    if (fill.len == 0) return .{ .text = text };
    if (n > max_value_bytes / 4) return error.LengthTooLarge;

    // The padding is the fill repeated and cut at a character
    // boundary: whole copies and then its first `missing % fill_chars`
    // characters.
    const missing = @as(usize, @intCast(n)) - len;
    const fill_chars = try charCount(fill);
    const rest = try charSlice(fill, 0, missing % fill_chars);
    const pad_bytes = missing / fill_chars * fill.len + rest.len;
    const out = try arloc.alloc(u8, text.len + pad_bytes);
    const padding = if (side == .left)
        out[0..pad_bytes]
    else
        out[text.len..];
    fillRepeating(padding, fill);
    @memcpy(if (side == .left) out[pad_bytes..] else out[0..text.len], text);
    return .{ .text = out };
}

/// SPLIT_PART(s, delim, n): the n-th field of s split on `delim`, from
/// 1; a negative n counts from the end of the same fields; past the
/// last field is empty.
/// An empty `delim` makes s one field. n of 0 is an error, as in
/// Postgres 14 and on.
pub const split_part: Func = .{
    .name = "split_part",
    .min_args = 3,
    .max_args = 3,
    .args = .{ .each = &[_]Func.Kind{ .string, .string, .number } },
    .result = .{ .fixed = .text },
    .eval = .{ .strict = evalSplitPart },
};

fn evalSplitPart(
    _: std.mem.Allocator,
    args: []const Scalar,
) EvalError!?Scalar {
    const text = args[0].text;
    const delim = args[1].text;
    const n = try intArg(args[2]);
    if (n == 0) return error.FieldPosition;
    if (delim.len == 0) {
        return .{ .text = if (n == 1 or n == -1) text else "" };
    }
    // Fields are found scanning forward, as Postgres does, so a
    // self-overlapping delim ('aa' in 'aaa') splits the same way for a
    // negative n: count the fields, then take that one from the front.
    const count: i128 = @intCast(std.mem.count(u8, text, delim) + 1);
    const nth = if (n > 0) n else count + n + 1;
    if (nth < 1 or nth > count) return .{ .text = "" };
    var fields = std.mem.splitSequence(u8, text, delim);
    for (1..@intCast(nth)) |_| _ = fields.next();
    return .{ .text = fields.next().? };
}

// ---- numbers --------------------------------------------------------

/// ABS and SIGN keep their argument's kind: an integer stays an
/// integer.
pub const abs: Func = .{
    .name = "abs",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = num_arg },
    .result = .widest,
    .eval = .{ .strict = evalAbs },
};

fn evalAbs(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    return switch (args[0]) {
        .int => |n| .{ .int = try negated(n, n < 0) },
        .float => |f| .{ .float = @abs(f) },
        .numeric => |d| .{ .numeric = if (d.coef < 0)
            d.negated() catch return error.NumericOutOfRange
        else
            d },
        .text => unreachable,
    };
}

pub const sign: Func = .{
    .name = "sign",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = num_arg },
    .result = .widest,
    .eval = .{ .strict = evalSign },
};

fn evalSign(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    return switch (args[0]) {
        .int => |n| .{ .int = std.math.sign(n) },
        .float => |f| .{ .float = std.math.sign(f) },
        .numeric => |d| .{ .numeric = if (d.isNaN())
            d
        else
            Numeric.fromInt(std.math.sign(d.coef)) },
        .text => unreachable,
    };
}

/// FLOOR, CEIL, ROUND(x [, places]) and TRUNC(x [, places]) keep
/// their argument's kind. ROUND rounds half away from zero, TRUNC
/// toward zero; negative places round an integer to tens, hundreds.
pub const floor: Func = .{
    .name = "floor",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = num_arg },
    .result = .widest,
    .eval = .{ .strict = rounder(.floor) },
};
pub const ceil: Func = .{
    .name = "ceil",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = num_arg },
    .result = .widest,
    .eval = .{ .strict = rounder(.ceil) },
};
pub const ceiling = alias("ceiling", ceil);
pub const round: Func = .{
    .name = "round",
    .min_args = 1,
    .max_args = 2,
    .args = .{ .each = num_args },
    .result = .widest,
    .eval = .{ .strict = rounder(.round) },
};
pub const trunc: Func = .{
    .name = "trunc",
    .min_args = 1,
    .max_args = 2,
    .args = .{ .each = num_args },
    .result = .widest,
    .eval = .{ .strict = rounder(.trunc) },
};

/// The four whole-number forms, numeric.zig's enum so a numeric rounds
/// through it.
const Rounding = _value.numeric.Rounding;

/// The strict eval that rounds in `mode`: FLOOR, CEIL, ROUND and
/// TRUNC differ only in it.
fn rounder(comptime mode: Rounding) StrictEval {
    return struct {
        fn eval(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
            return try rounded(args, mode);
        }
    }.eval;
}

/// `args[0]` rounded to `args[1]` decimal places (0 without it): a
/// float through its scaled value, an integer only for negative
/// places, to a power of ten.
fn rounded(args: []const Scalar, mode: Rounding) EvalError!Scalar {
    const places = if (args.len > 1) try intArg(args[1]) else 0;
    switch (args[0]) {
        .float => |f| {
            if (places == 0) return .{ .float = roundFloat(f, mode) };
            const unit = std.math.pow(f64, 10, @floatFromInt(places));
            return .{ .float = roundFloat(f * unit, mode) / unit };
        },
        .int => |n| {
            if (places >= 0) return args[0];
            const unit = std.math.powi(i128, 10, @intCast(-places)) catch
                return error.IntOutOfRange;
            const quot = @divTrunc(n, unit);
            const rem = @rem(n, unit);
            const adjust: i128 = switch (mode) {
                .trunc => 0,
                .round => if (2 * @abs(rem) >= @as(u128, @intCast(unit)))
                    std.math.sign(rem)
                else
                    0,
                .floor => if (rem < 0) -1 else 0,
                .ceil => if (rem > 0) 1 else 0,
            };
            const r = @mulWithOverflow(quot + adjust, unit);
            if (r[1] != 0) return error.IntOutOfRange;
            return .{ .int = r[0] };
        },
        .numeric => |d| {
            const p: i32 = std.math.cast(i32, places) orelse
                return error.NumericOutOfRange;
            const r = d.roundTo(p, mode) catch return error.NumericOutOfRange;
            return .{ .numeric = r };
        },
        .text => unreachable,
    }
}

fn roundFloat(f: f64, mode: Rounding) f64 {
    return switch (mode) {
        .round => @round(f),
        .trunc => @trunc(f),
        .floor => @floor(f),
        .ceil => @ceil(f),
    };
}

/// MOD(x, y) takes the dividend's sign, as `%` does.
pub const mod: Func = .{
    .name = "mod",
    .min_args = 2,
    .max_args = 2,
    .args = .{ .each = num_args },
    .result = .widest,
    .eval = .{ .strict = evalMod },
};

fn evalMod(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    if (args[0] == .int and args[1] == .int) {
        if (args[1].int == 0) return error.DivisionByZero;
        return .{ .int = @rem(args[0].int, args[1].int) };
    }
    if (args[0] == .float or args[1] == .float) {
        const y = toFloat(args[1]);
        if (y == 0) return error.DivisionByZero;
        return .{ .float = @rem(toFloat(args[0]), y) };
    }
    const r = _expr.toNumeric(args[0]).mod(_expr.toNumeric(args[1])) catch |err|
        return switch (err) {
            error.DivisionByZero => error.DivisionByZero,
            else => error.NumericOutOfRange,
        };
    return .{ .numeric = r };
}

/// POWER, SQRT, EXP, LN and LOG compute in float8 and, for a numeric
/// argument, convert the result back to a numeric, which agrees with
/// Postgres's exact numeric forms to about 15 digits; a whole power
/// of a numeric is exact (Numeric.pow).
pub const power: Func = .{
    .name = "power",
    .min_args = 2,
    .max_args = 2,
    .args = .{ .each = num_args },
    .result = .numeric_or_float8,
    .eval = .{ .strict = evalPower },
};
pub const pow = alias("pow", power);
pub const sqrt: Func = .{
    .name = "sqrt",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = num_arg },
    .result = .numeric_or_float8,
    .eval = .{ .strict = evalSqrt },
};
pub const exp: Func = .{
    .name = "exp",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = num_arg },
    .result = .numeric_or_float8,
    .eval = .{ .strict = evalExp },
};
pub const ln: Func = .{
    .name = "ln",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = num_arg },
    .result = .numeric_or_float8,
    .eval = .{ .strict = evalLn },
};
/// LOG(x) is base 10; LOG(b, x) is base b.
pub const log: Func = .{
    .name = "log",
    .min_args = 1,
    .max_args = 2,
    .args = .{ .each = num_args },
    .result = .numeric_or_float8,
    .eval = .{ .strict = evalLog },
};
pub const log10: Func = .{
    .name = "log10",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = num_arg },
    .result = .numeric_or_float8,
    .eval = .{ .strict = evalLog },
};

/// The float8 result as the kind the arguments ask for (Result
/// .numeric_or_float8): back to a numeric when one was given.
fn numericOrFloat(args: []const Scalar, r: f64) EvalError!Scalar {
    for (args) |arg| if (arg == .numeric) return .{
        .numeric = Numeric.fromFloat(r) catch return error.NumericOutOfRange,
    };
    return .{ .float = r };
}

fn evalPower(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    if (args[0] == .numeric or args[1] == .numeric) {
        const base = _expr.toNumeric(args[0]);
        const r = base.pow(_expr.toNumeric(args[1])) catch |err|
            return switch (err) {
                error.PowerArgument => error.PowerArgument,
                error.DivisionByZero => error.DivisionByZero,
                else => error.NumericOutOfRange,
            };
        return .{ .numeric = r };
    }
    return .{ .float = try _expr.floatPow(toFloat(args[0]), toFloat(args[1])) };
}

fn evalSqrt(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    const x = toFloat(args[0]);
    if (x < 0) return error.PowerArgument;
    return try numericOrFloat(args, @sqrt(x));
}

fn evalExp(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    const r = @exp(toFloat(args[0]));
    if (std.math.isInf(r) and std.math.isFinite(toFloat(args[0])))
        return error.FloatOutOfRange;

    return try numericOrFloat(args, r);
}

/// The natural log, Postgres's refusals: zero and a negative have
/// none; NaN and an infinity go through as the float does.
fn lnOf(x: f64) EvalError!f64 {
    if (std.math.isNan(x)) return x;
    if (x < 0 or x == 0) return error.LogArgument;

    return @log(x);
}

fn evalLn(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    return try numericOrFloat(args, try lnOf(toFloat(args[0])));
}

fn evalLog(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    if (args.len == 1) {
        const x = toFloat(args[0]);
        _ = try lnOf(x);
        return try numericOrFloat(args, @log10(x));
    }
    const base = try lnOf(toFloat(args[0]));
    const x = try lnOf(toFloat(args[1]));
    // log base 1 divides by zero: no base, as Postgres says.
    if (base == 0) return error.DivisionByZero;

    return try numericOrFloat(args, x / base);
}

/// DIV(y, x): the quotient truncated toward zero, exact, a numeric
/// whatever the arguments, as Postgres has only the numeric form.
pub const div: Func = .{
    .name = "div",
    .min_args = 2,
    .max_args = 2,
    .args = .{ .each = num_args },
    .result = .{ .fixed = .numeric },
    .eval = .{ .strict = evalDiv },
};

fn evalDiv(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    const a = try numericArg(args[0]);
    const b = try numericArg(args[1]);
    const q = a.divTrunc(b) catch |err| return switch (err) {
        error.DivisionByZero => error.DivisionByZero,
        else => error.NumericOutOfRange,
    };
    return .{ .numeric = q };
}

/// SCALE, MIN_SCALE and TRIM_SCALE read a numeric's fractional
/// digits: as stored, as few as the value needs, and the value with
/// only those. NaN and the infinities have no scale (NULL).
pub const scale: Func = .{
    .name = "scale",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = num_arg },
    .result = .{ .fixed = .int4 },
    .eval = .{ .strict = evalScale },
};
pub const min_scale: Func = .{
    .name = "min_scale",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = num_arg },
    .result = .{ .fixed = .int4 },
    .eval = .{ .strict = evalMinScale },
};
pub const trim_scale: Func = .{
    .name = "trim_scale",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = num_arg },
    .result = .{ .fixed = .numeric },
    .eval = .{ .strict = evalTrimScale },
};

/// The argument as a numeric: a numeric as it is, an integer at
/// scale 0, a float through its shortest text.
fn numericArg(s: Scalar) EvalError!Numeric {
    return switch (s) {
        .float => |f| Numeric.fromFloat(f) catch error.NumericOutOfRange,
        else => _expr.toNumeric(s),
    };
}

fn evalScale(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    const d = try numericArg(args[0]);
    if (d.isSpecial()) return null;

    return .{ .int = d.scale };
}

fn evalMinScale(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    const d = try numericArg(args[0]);
    if (d.isSpecial()) return null;

    return .{ .int = d.normalized().scale };
}

fn evalTrimScale(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    return .{ .numeric = (try numericArg(args[0])).normalized() };
}

/// WIDTH_BUCKET(operand, low, high, count): which of `count` equal
/// buckets between the bounds the operand falls in, 1-based; 0 below
/// them and count + 1 past them, the bounds either way round. The
/// bounds must differ and be finite, the count positive, and nothing
/// may be NaN.
pub const width_bucket: Func = .{
    .name = "width_bucket",
    .min_args = 4,
    .max_args = 4,
    .args = .{ .each = num_args },
    .result = .{ .fixed = .int4 },
    .eval = .{ .strict = evalWidthBucket },
};

fn evalWidthBucket(
    _: std.mem.Allocator,
    args: []const Scalar,
) EvalError!?Scalar {
    const x = toFloat(args[0]);
    const low = toFloat(args[1]);
    const high = toFloat(args[2]);
    const count = try intArg(args[3]);
    if (count <= 0 or count > std.math.maxInt(i32) or low == high or
        !std.math.isFinite(low) or !std.math.isFinite(high) or
        std.math.isNan(x))
        return error.WidthBucketArgument;
    // Past the end is count + 1, which must still be an int4.
    const past: i128 = if (count == std.math.maxInt(i32))
        return error.IntOutOfRange
    else
        count + 1;
    const n: f64 = @floatFromInt(count);
    // Bounds either way round: which end is "before" follows them.
    const ascending = low < high;
    if (if (ascending) x < low else x > low) return .{ .int = 0 };
    if (if (ascending) x >= high else x <= high) return .{ .int = past };

    const frac = if (ascending)
        (x - low) / (high - low)
    else
        (low - x) / (low - high);
    // The quotient can round up to 1 for a bound far wider than the
    // operand, which would name a bucket past the last: clamp, as
    // Postgres does.
    const bucket = @as(i128, @intFromFloat(@floor(frac * n))) + 1;
    return .{ .int = @min(bucket, count) };
}

/// FACTORIAL(n) as a numeric; 33! is the largest that fits 38 digits.
pub const factorial: Func = .{
    .name = "factorial",
    .min_args = 1,
    .max_args = 1,
    .args = .{ .each = num_arg },
    .result = .{ .fixed = .numeric },
    .eval = .{ .strict = evalFactorial },
};

fn evalFactorial(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    const n = try intArg(args[0]);
    if (n < 0) return error.NumericOutOfRange;

    var acc: i128 = 1;
    var i: i128 = 2;
    while (i <= n) : (i += 1) {
        const r = @mulWithOverflow(acc, i);
        if (r[1] != 0 or r[0] >= std.math.powi(i128, 10, 38) catch unreachable)
            return error.NumericOutOfRange;

        acc = r[0];
    }
    return .{ .numeric = Numeric.fromInt(acc) };
}

/// GCD and LCM over integers or numerics, Euclid's way; the result
/// is never negative, and gcd(0, 0) is 0.
pub const gcd: Func = .{
    .name = "gcd",
    .min_args = 2,
    .max_args = 2,
    .args = .{ .each = num_args },
    .result = .widest,
    .eval = .{ .strict = evalGcd },
};
pub const lcm: Func = .{
    .name = "lcm",
    .min_args = 2,
    .max_args = 2,
    .args = .{ .each = num_args },
    .result = .widest,
    .eval = .{ .strict = evalLcm },
};

fn gcdOf(a: Numeric, b: Numeric) EvalError!Numeric {
    var x = a;
    var y = b;
    if (x.isSpecial() or y.isSpecial()) return error.NumericOutOfRange;

    while (!y.eql(Numeric.zero)) {
        const r = x.mod(y) catch return error.NumericOutOfRange;
        x = y;
        y = r;
    }
    if (x.coef < 0) return x.negated() catch error.NumericOutOfRange;

    return x;
}

fn evalGcd(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    if (args[0] == .float or args[1] == .float) return error.NumericOutOfRange;

    const g = try gcdOf(try numericArg(args[0]), try numericArg(args[1]));
    if (args[0] == .int and args[1] == .int) return .{ .int = g.coef };

    return .{ .numeric = g };
}

fn evalLcm(_: std.mem.Allocator, args: []const Scalar) EvalError!?Scalar {
    if (args[0] == .float or args[1] == .float) return error.NumericOutOfRange;

    const a = try numericArg(args[0]);
    const b = try numericArg(args[1]);
    const g = try gcdOf(a, b);
    if (g.eql(Numeric.zero)) {
        if (args[0] == .int) return .{ .int = 0 };

        return .{ .numeric = Numeric.zero };
    }
    var l = (a.div(g) catch return error.NumericOutOfRange).mul(b) catch
        return error.NumericOutOfRange;

    if (l.coef < 0) l = l.negated() catch return error.NumericOutOfRange;
    if (args[0] == .int and args[1] == .int)
        return .{ .int = l.normalized().coef };

    return .{ .numeric = l };
}

fn toFloat(s: Scalar) f64 {
    return switch (s) {
        .int => |n| @floatFromInt(n),
        .float => |f| f,
        .numeric => |d| d.toFloat(),
        .text => unreachable,
    };
}

/// A number argument used as a count or a position: an integer as it
/// is, a float truncated.
fn intArg(s: Scalar) EvalError!i128 {
    return switch (s) {
        .int => |n| n,
        .float => |f| if (std.math.isFinite(f) and @abs(f) < 1e38)
            @intFromFloat(@trunc(f))
        else
            error.IntOutOfRange,
        .numeric => |d| if (d.isSpecial())
            error.IntOutOfRange
        else
            (d.rescale(0, .trunc) catch return error.IntOutOfRange).coef,
        .text => unreachable,
    };
}

/// `-n` when `neg`, else `n`; the one i128 with no negation fails.
fn negated(n: i128, neg: bool) EvalError!i128 {
    if (!neg) return n;
    if (n == std.math.minInt(i128)) return error.IntOutOfRange;
    return -n;
}

// ---- session information --------------------------------------------

/// VERSION(): "PostgreSQL" and the release psql shows. Drivers read the
/// version from it the way SQLAlchemy does, matching `PostgreSQL
/// (\d+)\.(\d+)`, so it leads with that and keeps Egres's tag after.
pub const version: Func = .{
    .name = "version",
    .min_args = 0,
    .max_args = 0,
    .args = .scalar,
    .result = .{ .fixed = .text },
    .eval = .{ .strict = evalVersion },
};

const version_text = "PostgreSQL " ++ (pgwire.Config{}).server_version;

fn evalVersion(_: std.mem.Allocator, _: []const Scalar) EvalError!?Scalar {
    return .{ .text = version_text };
}

/// CURRENT_SCHEMA(): every table is in `public`, the schema
/// search_path resolves to.
pub const current_schema: Func = .{
    .name = "current_schema",
    .min_args = 0,
    .max_args = 0,
    .args = .scalar,
    .result = .{ .fixed = .text },
    .eval = .{ .strict = evalCurrentSchema },
};

fn evalCurrentSchema(
    _: std.mem.Allocator,
    _: []const Scalar,
) EvalError!?Scalar {
    return .{ .text = "public" };
}

// ---- lookup ---------------------------------------------------------

const table = [_]*const Func{
    &coalesce,  &nullif,      &greatest,         &least,
    &concat,    &concat_ws,   &lower,            &upper,
    &length,    &char_length, &character_length, &substring,
    &substr,    &replace,     &btrim,            &ltrim,
    &rtrim,     &left,        &right,            &abs,
    &floor,     &ceil,        &ceiling,          &sign,
    &round,     &trunc,       &mod,              &power,
    &pow,       &sqrt,        &exp,              &ln,
    &log,       &log10,       &div,              &scale,
    &min_scale, &trim_scale,  &width_bucket,     &factorial,
    &gcd,       &lcm,         &md5,              &strpos,
    &position,  &reverse,     &repeat,           &lpad,
    &rpad,      &split_part,  &version,          &current_schema,
};

const by_name = std.StaticStringMap(*const Func).initComptime(blk: {
    var kvs: [table.len]struct { String, *const Func } = undefined;
    for (table, &kvs) |func, *kv| kv.* = .{ func.name, func };
    break :blk kvs;
});

/// The function called `name`, lowercased as the grammar leaves an
/// unquoted identifier.
pub fn byName(name: String) ?*const Func {
    return by_name.get(name);
}
