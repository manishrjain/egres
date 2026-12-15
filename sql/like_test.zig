// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const testing = std.testing;
const sql = @import("sql");
const like = sql.like;

test "sql.like: % and _ match as in Postgres, bytes otherwise" {
    const Case = struct { text: []const u8, pattern: []const u8, hit: bool };
    const cases = [_]Case{
        .{ .text = "abc", .pattern = "abc", .hit = true },
        .{ .text = "abc", .pattern = "ab", .hit = false },
        .{ .text = "ab", .pattern = "abc", .hit = false },
        .{ .text = "", .pattern = "", .hit = true },
        .{ .text = "", .pattern = "%", .hit = true },
        .{ .text = "", .pattern = "_", .hit = false },
        .{ .text = "abc", .pattern = "a%", .hit = true },
        .{ .text = "abc", .pattern = "%c", .hit = true },
        .{ .text = "abc", .pattern = "%b%", .hit = true },
        .{ .text = "abc", .pattern = "%d%", .hit = false },
        .{ .text = "abc", .pattern = "a_c", .hit = true },
        .{ .text = "abc", .pattern = "a__", .hit = true },
        .{ .text = "abc", .pattern = "a_", .hit = false },
        .{ .text = "abc", .pattern = "%%%", .hit = true },
        .{ .text = "abc", .pattern = "a%b%c", .hit = true },
        .{ .text = "aXbXc", .pattern = "a%b%c", .hit = true },
        .{ .text = "abcabc", .pattern = "%abc", .hit = true },
        .{ .text = "abcab", .pattern = "%abc", .hit = false },
        // The first `%` match of "b" is not the one that works.
        .{ .text = "abXbc", .pattern = "a%bc", .hit = true },
        .{ .text = "abXbd", .pattern = "a%bc", .hit = false },
        .{ .text = "customer-12", .pattern = "customer-1%", .hit = true },
        .{ .text = "customer-21", .pattern = "customer-1%", .hit = false },
        // Case matters without ILIKE.
        .{ .text = "Abc", .pattern = "abc", .hit = false },
    };
    for (cases) |case| {
        const hit = like.matches(case.text, case.pattern, false);
        try testing.expectEqual(case.hit, hit);
    }
}

test "sql.like: backslash escapes % and _ and itself" {
    try testing.expect(like.matches("100%", "100\\%", false));
    try testing.expect(!like.matches("1000", "100\\%", false));
    try testing.expect(like.matches("a_c", "a\\_c", false));
    try testing.expect(!like.matches("abc", "a\\_c", false));
    try testing.expect(like.matches("a\\c", "a\\\\c", false));
    try testing.expect(like.matches("a\\", "a\\", false));
}

test "sql.like: ILIKE compares lower-cased characters; _ takes one" {
    try testing.expect(like.matches("CUSTOMER-1", "customer-%", true));
    try testing.expect(like.matches("abc", "A_C", true));
    try testing.expect(like.matches("ÄBC", "äbc", true));
    try testing.expect(like.matches("ärzte", "ÄRZ%", true));
    try testing.expect(like.matches("ПРИВЕТ", "привет", true));
    try testing.expect(like.matches("ÀÉÎ", "àé_", true));
    // Simple mapping: a final sigma lower-cases to itself, a capital
    // sigma to the ordinary one, so they differ, as in Postgres.
    try testing.expect(!like.matches("Σ", "ς", true));
    // The escape takes a whole character, folded like any other.
    try testing.expect(like.matches("Ä", "\\ä", true));
    try testing.expect(!like.matches("ÄBC", "äbc", false));
    try testing.expect(like.matches("äbc", "_bc", false));
    try testing.expect(!like.matches("äbc", "__bc", false));
    try testing.expect(like.matches("日本語", "日_語", false));
    try testing.expect(like.matches("日本語", "%語", false));
}

test "sql.like: a text cut short mid-character never reads past its end" {
    // A lone lead byte claims three bytes; `_` takes what is there.
    try testing.expect(like.matches("a\xE6", "a_", false));
    try testing.expect(!like.matches("a\xE6", "a__", false));
    try testing.expect(like.matches("a\xE6", "%\xE6", false));
    try testing.expect(!like.matches("ab\xE6", "%c", false));
    try testing.expect(like.matches("\xE6", "_", true));
}
