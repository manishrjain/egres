// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const fiber = @import("zfiber");
const raft = @import("raft");
const vfs = @import("vfs");

const ApplyWaiters = raft.ApplyWaiters;
const ProposalWaiter = raft.ProposalWaiter;

fn waiter(index: u64) ProposalWaiter {
    return .{ .wait_for = .apply, .entry = .{ .term = 1, .index = index } };
}

// The old queue was a channel of 1,024 whose full send parked the
// main loop; a push well past that must return at once, and the
// waiters must be finished in the order pushed, through the prefix
// drops in between.
test "ApplyWaiters: pushes never park and finish in order" {
    const alloc = std.testing.allocator;
    var q: ApplyWaiters = .{};
    defer q.deinit(alloc);

    const n = 3000;
    const ws = try alloc.alloc(ProposalWaiter, n);
    defer alloc.free(ws);
    for (ws, 1..) |*w, i| w.* = waiter(i);

    // Pushes and applies interleaved, so the finished prefix is
    // dropped while waiters are still queued.
    var pushed: usize = 0;
    var applied: usize = 0;
    while (pushed < n) {
        const batch = @min(n - pushed, 700);
        for (ws[pushed .. pushed + batch]) |*w| try q.push(alloc, w);
        pushed += batch;
        try std.testing.expectEqual(pushed - applied, q.len());

        applied = pushed - 1;
        q.finishThrough(applied);
        try std.testing.expectEqual(@as(usize, 1), q.len());
        for (ws[0..applied]) |w|
            try std.testing.expectEqual(.committed, w.status);
        try std.testing.expectEqual(.shutdown, ws[applied].status);
    }
    q.finishThrough(n);
    try std.testing.expectEqual(.committed, ws[n - 1].status);
    try std.testing.expectEqual(@as(usize, 0), q.len());
}

test "ApplyWaiters: closed refuses a push and still fails what is queued" {
    const alloc = std.testing.allocator;
    var q: ApplyWaiters = .{};
    defer q.deinit(alloc);

    var a = waiter(1);
    var b = waiter(2);
    try q.push(alloc, &a);
    q.close();
    try std.testing.expectError(error.Closed, q.push(alloc, &b));
    q.failAll(.step_down);
    try std.testing.expectEqual(.step_down, a.status);
    try std.testing.expectEqual(@as(usize, 0), q.len());
}

// A step-down fails what the apply has not reached, and only that:
// a waiter is finished once, by whichever comes first.
test "ApplyWaiters: a failed waiter is not finished again by an apply" {
    const alloc = std.testing.allocator;
    var q: ApplyWaiters = .{};
    defer q.deinit(alloc);

    var ws = [_]ProposalWaiter{ waiter(1), waiter(2), waiter(3) };
    for (&ws) |*w| try q.push(alloc, w);
    q.finishThrough(1);
    q.failAll(.step_down);
    q.finishThrough(3);
    try std.testing.expectEqual(.committed, ws[0].status);
    try std.testing.expectEqual(.step_down, ws[1].status);
    try std.testing.expectEqual(.step_down, ws[2].status);
}

fn confStateOnce(alloc: std.mem.Allocator, node: *raft.Node) !void {
    const own = node.allocator;
    node.allocator = alloc;
    defer node.allocator = own;
    var conf = try node.confState();
    conf.deinit(alloc);
}

// Each member's address is a copy of its own: one that has no memory
// must not leave the earlier ones behind.
test "node: confState that fails for memory frees what it copied" {
    const alloc = std.testing.allocator;
    var path_buf: [64]u8 = undefined;
    const wal_dir = try std.fmt.bufPrint(
        &path_buf,
        "/tmp/egres-node-{x:0>16}",
        .{fiber.random().int(u64)},
    );
    try vfs.createDirPath(wal_dir);
    defer vfs.deleteTree(wal_dir) catch {};

    var wal = try raft.DiskWAL.openPath(wal_dir, alloc, .{});
    defer wal.deinit();
    const node = try raft.Node.init(alloc, &.{}, &wal, .{
        .id = 1,
        .listen_addr = "10.0.0.1:7000",
    });
    defer {
        wal.stopWriter();
        node.deinit();
    }
    // The node frees its peers' addresses.
    for ([_]u64{ 2, 3 }) |id| {
        const addr = try std.fmt.allocPrint(alloc, "10.0.0.{d}:7000", .{id});
        errdefer alloc.free(addr);
        try node.peers.put(alloc, id, .{
            .id = id,
            .next_index = 1,
            .last_index = 0,
            .role = .voter,
            .addr = addr,
        });
    }
    try node.removed.put(9, {});

    try std.testing.checkAllAllocationFailures(alloc, confStateOnce, .{node});
}
