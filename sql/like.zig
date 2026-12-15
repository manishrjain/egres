// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! LIKE and ILIKE: `%` matches any run of characters, `_` one
//! character, and `\` escapes the next, as Postgres's default ESCAPE
//! does. A character is one UTF-8 codepoint, so `_` matches a whole
//! multibyte one. ILIKE compares characters lower-cased as lower()
//! does (sql/unicode.zig), which is how Postgres runs it.

const std = @import("std");
const utils = @import("utils");
const String = utils.String;
const _unicode = @import("unicode.zig");

/// Whether `text` matches `pattern`. Backtracks only at `%`: on a
/// mismatch past one, the match resumes one character further into
/// the text that `%` started matching, so a pattern with many `%`
/// stays linear in the text for each of them.
pub fn matches(text: String, pattern: String, ignore_case: bool) bool {
    var rest = text;
    var pat = pattern;
    // Where the last `%` would resume: the pattern after it, and the
    // text it would skip one more character of.
    var star_pat: ?String = null;
    var star_rest: String = text;
    while (true) {
        if (pat.len > 0 and pat[0] == '%') {
            // Runs of `%` are one `%`.
            while (pat.len > 0 and pat[0] == '%') pat = pat[1..];
            if (pat.len == 0) return true;

            star_pat = pat;
            star_rest = rest;
        }
        if (rest.len > 0 and pat.len > 0) {
            if (step(rest, pat, ignore_case)) |n| {
                rest = rest[n.text_len..];
                pat = pat[n.pattern_len..];
                continue;
            }
        }
        if (rest.len == 0 and pat.len == 0) return true;

        // No `%` to widen: the match fails here.
        const resume_pat = star_pat orelse return false;
        if (star_rest.len == 0) return false;

        star_rest = star_rest[charLen(star_rest)..];
        rest = star_rest;
        pat = resume_pat;
    }
}

/// How many bytes of `text` and `pattern` one pattern element and
/// the text it matches take up, or null when they do not match. `_`
/// takes one character; `\x` and a plain character take that
/// character. Ignoring case compares whole characters lower-cased, so
/// `Ä` meets `ä`; a byte that is not a character compares as itself.
fn step(
    text: String,
    pattern: String,
    ignore_case: bool,
) ?struct { text_len: usize, pattern_len: usize } {
    if (pattern[0] == '_') {
        return .{ .text_len = charLen(text), .pattern_len = 1 };
    }
    // The escape takes the character after it literally.
    const escaped = pattern[0] == '\\' and pattern.len > 1;
    const pat = if (escaped) pattern[1..] else pattern;
    const plen = charLen(pat);
    const tlen = charLen(text);
    const same = if (ignore_case)
        lowered(text[0..tlen]) == lowered(pat[0..plen])
    else
        std.mem.eql(u8, text[0..tlen], pat[0..plen]);
    if (!same) return null;

    return .{ .text_len = tlen, .pattern_len = plen + @intFromBool(escaped) };
}

/// One character lower-cased for comparison. Bytes that do not form a
/// character stand for themselves, above every codepoint so they
/// never meet one.
fn lowered(char: String) u32 {
    const cp = std.unicode.utf8Decode(char) catch
        return 0x200000 + @as(u32, char[0]);
    return _unicode.lowerCodepoint(cp);
}

/// The byte length of the UTF-8 character `text` starts with. A stray
/// continuation byte counts as one, and a character the text cuts
/// short is the bytes that are there: a literal can carry any bytes
/// (`E'\xE6'`), so this never reads past the text.
fn charLen(text: String) usize {
    const n = std.unicode.utf8ByteSequenceLength(text[0]) catch 1;
    return @min(n, text.len);
}
