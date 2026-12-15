// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! Unicode case mapping, Postgres's own: third_party/pg_unicode is
//! `src/common/unicode_case.c` from the release libpg_query tracks,
//! so lower(), upper() and ILIKE give what Postgres's built-in
//! collation provider gives, on the same Unicode version. The
//! mappings are the simple one-to-one ones: `ß` has no single-code
//! upper case and stays as it is, as in Postgres 17.

const std = @import("std");
const utils = @import("utils");
const String = utils.String;

const c = @cImport({
    // `__thread` on extern globals does not translate; nothing here
    // reads them.
    @cDefine("__thread", "");
    // pg_wchar.h assumes Postgres's own types are already in scope.
    @cInclude("postgres.h");
    @cInclude("common/unicode_case.h");
});

pub const Error = error{ InvalidUtf8, OutOfMemory };

/// The lower-case form of one codepoint, itself when it has none.
pub fn lowerCodepoint(cp: u21) u21 {
    return @intCast(c.unicode_lowercase_simple(cp));
}

/// The upper-case form of one codepoint, itself when it has none.
pub fn upperCodepoint(cp: u21) u21 {
    return @intCast(c.unicode_uppercase_simple(cp));
}

/// `text` lower-cased into `arloc`. The C side walks the text as
/// valid UTF-8 and would read past a cut-short character, so invalid
/// text is refused first, as the other text functions do.
pub fn lower(arloc: std.mem.Allocator, text: String) Error!String {
    return convert(arloc, text, c.unicode_strlower);
}

/// `text` upper-cased into `arloc`; see `lower`.
pub fn upper(arloc: std.mem.Allocator, text: String) Error!String {
    return convert(arloc, text, c.unicode_strupper);
}

const Convert = fn (
    dst: [*c]u8,
    dstsize: usize,
    src: [*c]const u8,
    srclen: isize,
) callconv(.c) usize;

fn convert(
    arloc: std.mem.Allocator,
    text: String,
    f: *const Convert,
) Error!String {
    if (!std.unicode.utf8ValidateSlice(text)) return error.InvalidUtf8;

    // Sized by a first pass with no destination; the second writes
    // the result and a NUL the buffer leaves room for.
    const n = f(null, 0, text.ptr, @intCast(text.len));
    const buf = try arloc.alloc(u8, n + 1);
    const written = f(buf.ptr, buf.len, text.ptr, @intCast(text.len));
    std.debug.assert(written == n);
    return buf[0..n];
}
