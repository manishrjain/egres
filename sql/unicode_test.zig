// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const testing = std.testing;
const sql = @import("sql");
const unicode = sql.unicode;

test "sql.unicode: codepoints map by Unicode's simple case mapping" {
    try testing.expectEqual(@as(u21, 'a'), unicode.lowerCodepoint('A'));
    try testing.expectEqual(@as(u21, 'A'), unicode.upperCodepoint('a'));
    try testing.expectEqual(@as(u21, 'ä'), unicode.lowerCodepoint('Ä'));
    try testing.expectEqual(@as(u21, 'Ä'), unicode.upperCodepoint('ä'));
    try testing.expectEqual(@as(u21, 'п'), unicode.lowerCodepoint('П'));
    // No single-codepoint upper case: unchanged, as Postgres 17 has it.
    try testing.expectEqual(@as(u21, 'ß'), unicode.upperCodepoint('ß'));
    // Not a letter: itself.
    try testing.expectEqual(@as(u21, '7'), unicode.lowerCodepoint('7'));
    try testing.expectEqual(@as(u21, '語'), unicode.upperCodepoint('語'));
}

test "sql.unicode: lower and upper map a UTF-8 string" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const arloc = arena.allocator();
    try testing.expectEqualStrings(
        "straße äöü привет",
        try unicode.lower(arloc, "STRAßE ÄÖÜ ПРИВЕТ"),
    );
    try testing.expectEqualStrings(
        "STRAßE ÄÖÜ ПРИВЕТ",
        try unicode.upper(arloc, "straße äöü привет"),
    );
    try testing.expectEqualStrings("", try unicode.lower(arloc, ""));
    // A mapping may change the byte length: U+0130 (2 bytes) lowers
    // to the 1-byte `i`.
    try testing.expectEqualStrings("i", try unicode.lower(arloc, "İ"));
}

test "sql.unicode: invalid UTF-8 is refused, not read past" {
    var arena = std.heap.ArenaAllocator.init(testing.allocator);
    defer arena.deinit();
    const arloc = arena.allocator();
    try testing.expectError(error.InvalidUtf8, unicode.lower(arloc, "a\xE6"));
    try testing.expectError(error.InvalidUtf8, unicode.upper(arloc, "\xFF"));
}
