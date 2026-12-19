// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

// The flush build's throughput by fiber count. A Forest with
// EGRES_BENCH_TREES namespaces (10,000 unless set), EGRES_BENCH_ROWS
// rows of 100 bytes of each (25 unless set) in four frozen memtables:
// the agents run's shape, one table of about 10 KiB per written tenant
// per flush. Then `buildFlush` at 1, 2, 4, 8 and 16 fibers over the
// same memtables, never applied, each build's files removed after it.
// Prints tables and bytes per second for each count. `flush_fibers`
// is set from where the curve flattens on the machine the server runs
// on.
//
//   zig build bench -Doptimize=ReleaseFast -- --filter "flush fibers"

const std = @import("std");
const fiber = @import("zfiber");
const utils = @import("utils");
const String = utils.String;
const zdb = @import("zdb");
const flags = @import("flags");
const vfs = zdb.vfs;
const bench = fiber.bench;
const Forest = zdb.forest.Forest;
const Config = zdb.config.Config;

fn envCount(name: String, unset: u64) u64 {
    const env = utils.context.g().env(name) orelse return unset;
    return std.fmt.parseInt(u64, env, 10) catch unset;
}

test "BENCH: flush fibers 1,2,4,8,16" {
    const b = bench.current();
    const alloc = b.alloc;
    var tmp = try vfs.TmpDir.init(alloc);
    defer tmp.deinit();

    const f_live = try flags.Live(Config).create(alloc, .{});
    defer f_live.destroy();
    var store = try vfs.Store.initFile(alloc, tmp.path, vfs.g());
    defer store.deinit();
    const f = try Forest.open(alloc, f_live, &store);
    defer f.close();

    const n_ns = envCount("EGRES_BENCH_TREES", 10_000);
    const n_rows = envCount("EGRES_BENCH_ROWS", 25);
    var name_buf: [24]u8 = undefined;
    var idx: u64 = 1;
    var ns: u64 = 1;
    while (ns <= n_ns) : (ns += 1) {
        const name = try std.fmt.bufPrint(&name_buf, "ns{d}", .{ns});
        const nc = try f.buildNsCreate(alloc, .{ .given = ns }, name);
        defer alloc.free(nc.change.tree_changes);
        defer alloc.free(nc.change.namespaces);
        try f.applyTrees(idx, nc.change);
        idx += 1;
    }

    // Four memtables, `n_rows` rows of 100 bytes of every tree in each,
    // the rows of one memtable distinct from another's.
    var value: [100]u8 = undefined;
    @memset(&value, 'x');
    var key_buf: [24]u8 = undefined;
    var bytes: u64 = 0;
    for (0..4) |m| {
        try f.newMemtable(idx);
        idx += 1;
        ns = 1;
        while (ns <= n_ns) : (ns += 1) {
            for (0..n_rows) |r| {
                const primary = try std.fmt.bufPrint(
                    &key_buf,
                    "r{d}-{d}",
                    .{ m, r },
                );
                try f.put(&.{.{
                    .key = .{
                        .namespace = ns,
                        .table_id = 0,
                        .primary = primary,
                    },
                    .versions = .{ .one = .{
                        .ts = idx,
                        .meta = .{},
                        .value = &value,
                    } },
                }});
                bytes += primary.len + value.len;
            }
        }
    }
    try f.newMemtable(idx);

    b.resetTimer();
    var i: u64 = 0;
    while (i < b.n) : (i += 1) {
        for ([_]u8{ 1, 2, 4, 8, 16 }) |n| {
            var opt: [32]u8 = undefined;
            try f_live.update(
                try std.fmt.bufPrint(&opt, "flush_fibers={d}", .{n}),
            );
            const t0 = utils.timestampNow(.monotonic, .nanos);
            var flush = (try f.buildFlush()) orelse return error.NoFlush;
            defer flush.changes.deinit(alloc);
            const took_ns: u64 = @intCast(
                utils.timestampNow(.monotonic, .nanos) - t0,
            );
            const tables = flush.changes.items.len;
            std.debug.print(
                "flush fibers={d}: {d} tables, {d} MiB in {d} ms: " ++
                    "{d} tables/s, {d} MiB/s\n",
                .{
                    n,
                    tables,
                    bytes >> 20,
                    took_ns / std.time.ns_per_ms,
                    tables * std.time.ns_per_s / @max(1, took_ns),
                    (bytes >> 20) * std.time.ns_per_s / @max(1, took_ns),
                },
            );
            try f.removeUnlisted(flush.changes.items);
        }
    }
}
