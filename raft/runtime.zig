// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const fiber = @import("zfiber");
const utils = @import("utils");
const String = utils.String;
const _node = @import("node.zig");
const zen = @import("buffers_gen");
const log = std.log.scoped(.raft_runtime);

pub const NodeId = _node.NodeId;

pub const msg_type_join_request = _node.msg_type_join_request;

pub const RaftRuntime = struct {
    allocator: std.mem.Allocator,
    node: *_node.Node,

    pub fn init(allocator: std.mem.Allocator, node: *_node.Node) RaftRuntime {
        return .{
            .allocator = allocator,
            .node = node,
        };
    }

    pub fn deinit(self: *RaftRuntime) void {
        self.node.deinitTransport();
    }

    /// Main entry point. Must be called inside a fiber coroutine.
    /// Initializes transport, starts peer connections, and runs concurrent
    /// coroutines for ticking, raft processing, and commit callbacks.
    /// Returns when node.isShuttingDown() or cancelled.
    /// Run the raft tick, main, and apply loops. Transport must already be
    /// initialized via node.initTransport(). Blocks until shutdown.
    pub fn run(self: *RaftRuntime) !void {
        if (self.node.transport == null) try self.node.initTransport();

        try self.node.blockingRunAllLoops();
    }
};

/// Asks the node at `leader_addr` to add `node` to its cluster, on
/// the node's transport, which ends the wait for an answer that does
/// not come (`Transport.ask`). Must be called from a fiber.
pub fn requestJoin(
    node: *_node.Node,
    leader_addr: String,
) !zen.JoinResponseBuffer {
    const allocator = node.allocator;
    const tr = node.transport orelse return error.NoTransport;
    const addr = try fiber.net.IpAddress.parseIpAndPort(leader_addr);

    var writer = try zen.JoinRequestWriter.init(allocator);
    defer writer.deinit();
    try writer.set(.{
        .cluster_id = node.config.cluster_id,
        .node_id = node.id,
        .addr = node.config.listen_addr,
    });
    var req_buf = try writer.finishWithTail();
    defer req_buf.deinit();
    const req_bytes = req_buf.bytes orelse return error.Invalid;

    const reply = try tr.ask(addr, msg_type_join_request, req_bytes);
    return zen.JoinResponseBuffer.initWithTail(allocator, reply, .owned) catch {
        if (reply.len > 0) allocator.free(reply);
        return error.InvalidJoinResponse;
    };
}

/// Try seeds in order, follow NOT_LEADER redirects, retry with backoff.
/// Must be called from a fiber coroutine.
pub fn joinCluster(node: *_node.Node, seeds: []const String) !void {
    const max_attempts: u32 = 30;
    var backoff_ms: u32 = 250;

    var attempt: u32 = 0;
    while (attempt < max_attempts) : (attempt += 1) {
        log.info("joinCluster: attempt {d}/{d}", .{ attempt + 1, max_attempts });
        for (seeds) |seed| {
            const target = seed;
            log.info("joinCluster: trying seed {s}", .{target});
            var resp = requestJoin(node, target) catch |err| {
                log.err("joinCluster: requestJoin to {s} failed: {s}", .{ target, @errorName(err) });
                if (err == error.NodeRemoved) return err;

                continue;
            };
            defer resp.deinit();

            const reader = resp.initReader() catch |err| {
                log.err("joinCluster: initReader failed: {s}", .{@errorName(err)});
                continue;
            };
            if (reader.accepted()) {
                log.info("join accepted by {s}", .{target});
                return;
            }

            const reason = reader.reasonCode();
            log.info("joinCluster: rejected by {s}, reason={d}", .{ target, reason });
            if (reason == _node.Node.JoinReason.not_leader) {
                const leader_addr = reader.leaderAddr();
                if (leader_addr.len > 0) {
                    log.info("joinCluster: redirecting to leader at {s}", .{leader_addr});
                    var resp2 = requestJoin(node, leader_addr) catch |err| {
                        log.err("joinCluster: redirect requestJoin failed: {s}", .{@errorName(err)});
                        if (err == error.NodeRemoved) return err;

                        continue;
                    };
                    defer resp2.deinit();
                    const r2 = resp2.initReader() catch continue;
                    if (r2.accepted()) {
                        log.info("join accepted by leader at {s}", .{leader_addr});
                        return;
                    }
                    log.info("joinCluster: leader redirect also rejected, reason={d}", .{r2.reasonCode()});
                }
            }
        }

        log.info("joinCluster: backing off {d}ms", .{backoff_ms});
        fiber.sleepMs(backoff_ms);
        backoff_ms = @min(backoff_ms * 2, 5_000);
    }
    return error.JoinFailed;
}
