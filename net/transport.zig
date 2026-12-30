// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const fiber = @import("zfiber");
const _serial = @import("serial");
const utils = @import("utils");
const String = utils.String;
const Serial = _serial.Serial;
const Allocator = std.mem.Allocator;
const log = std.log.scoped(.transport);

const handshake_size: usize = 18;

/// Raft's policy for a peer that went silent, on top of the NODELAY
/// `fiber.net` sets on every stream: probes after 5 s idle, one a
/// second, three unanswered end the connection, so about 8 s.
fn configureSocket(conn: fiber.net.Stream) void {
    conn.setKeepAlive(true) catch {};
    conn.setKeepAliveProbes(.{
        .idle_s = 5,
        .interval_s = 1,
        .count = 3,
    }) catch {};
}

/// Transport holds 2 TCP connections per peer (P0 and P1) using simple serial framing.
pub const Transport = struct {
    pub const Priority = enum(u8) { p0 = 0, p1 = 1 };

    pub const Config = struct {
        self_id: u64,
        cluster_id: u64,
        listen_addr: String, // "ip:port"
        ctx: *anyopaque,
        on_message_p0: _serial.Serial.OnMessageFn,
        on_message_p1: _serial.Serial.OnMessageFn,
        /// Whether the node with this id was removed from the cluster,
        /// by what is committed here. Its connections are refused, and
        /// it is told why (`Purpose.removed`). Null: no node ever is.
        is_removed: ?*const fn (ctx: *anyopaque, node_id: u64) bool = null,
        /// A node of the cluster refused this one as removed. Null:
        /// the dial goes on.
        on_removed: ?*const fn (ctx: *anyopaque) void = null,
    };

    const PeerSlot = struct {
        addr: ?String, // "ip:port" string, null for inbound-only peers
        conn: [2]?*Serial, // indexed by @backingInt(Priority)
        /// The dial loops that run for this slot, under `mu`.
        dial_loops: u8 = 0,
        /// Which slot this is among all the transport made
        /// (`slots_made`). A peer that is removed and comes back, by
        /// dialing in or by being added again, has a new slot under
        /// its id: the dial loops of the old one must not count
        /// themselves on it, nor dial for it.
        nth: u64,

        fn deinit(self: *PeerSlot, allocator: Allocator) void {
            for (&self.conn) |*c| {
                if (c.*) |s| {
                    s.deinit();
                    c.* = null;
                }
            }
            if (self.addr) |a| allocator.free(a);
            allocator.destroy(self);
        }
    };

    const Pending = struct {
        conn: fiber.net.Stream,
        /// Null: no limit, a join that waits for its commit.
        since_ms: ?i64,
    };

    allocator: Allocator,
    cfg: Config,
    listen_addr: fiber.net.IpAddress,
    mu: fiber.Mutex(.tracked),
    peers: std.AutoHashMap(u64, *PeerSlot),
    group: fiber.Group(void),
    slots_made: u64 = 0,
    /// The connections that are in no slot, under `mu`, by the order
    /// they were made in: one whose handshake is still to be read,
    /// one a node joins through, and one this node asks to join on
    /// (`ask`). `deinit` ends them from here, and `livenessLoop` the
    /// ones the other side leaves unanswered. A read has no limit of
    /// its own, and a peer that is cut off in the middle never
    /// answers.
    pending: std.AutoArrayHashMapUnmanaged(u64, Pending) = .empty,
    pending_made: u64 = 0,
    listener: ?fiber.net.Server,
    shutting_down: std.atomic.Value(bool) = std.atomic.Value(bool).init(false),

    pub fn init(allocator: Allocator, cfg: Config) !Transport {
        const listen_addr = try fiber.net.IpAddress.parseIpAndPort(cfg.listen_addr);
        const peers = std.AutoHashMap(u64, *PeerSlot).init(allocator);
        log.info("node {d}: initialized, cluster={d}", .{ cfg.self_id, cfg.cluster_id });
        return .{
            .allocator = allocator,
            .cfg = cfg,
            .listen_addr = listen_addr,
            .mu = .{},
            .peers = peers,
            .group = fiber.Group(void).init(allocator),
            .listener = null,
        };
    }

    pub fn deinit(self: *Transport) void {
        log.info("node {d}: Transport shutting down", .{self.cfg.self_id});
        self.shutting_down.store(true, .release);

        // Close all connections so reader/writer loops exit.
        var num_closed: u32 = 0;
        {
            self.mu.lock(@src());
            defer self.mu.unlock();
            var it = self.peers.valueIterator();
            while (it.next()) |slot_ptr| {
                for (&slot_ptr.*.conn) |*c| {
                    if (c.*) |s| {
                        s.closeConn();
                        num_closed += 1;
                    }
                }
            }
        }
        // Their readers wake, close them and leave (`greeted`).
        {
            self.mu.lock(@src());
            defer self.mu.unlock();
            for (self.pending.values()) |held|
                held.conn.shutdown(.both) catch {};
        }
        log.debug("Transport close Conns are done {d}", .{num_closed});

        // Wake the accept loop: it is parked in `accept`, and nothing
        // else unparks it on every platform (macOS refuses `shutdown`
        // on a listening socket), so self-connect as the admin listener
        // does; acceptLoop sees `shutting_down` and drops the connection.
        if (self.listener != null) {
            if (self.listen_addr.connect(.{})) |poke| {
                poke.close();
            } else |err| {
                log.warn("node {d}: shutdown self-connect failed: {s}", .{
                    self.cfg.self_id, @errorName(err),
                });
            }
        }
        log.debug("Transport accept loop woken", .{});
        self.group.wait();
        self.group.deinit();
        // Nothing accepts any more: give the port back.
        if (self.listener) |listener| listener.close();
        log.debug("node {d}: Transport group stopped", .{self.cfg.self_id});

        var it = self.peers.valueIterator();
        while (it.next()) |slot_ptr| {
            slot_ptr.*.deinit(self.allocator);
        }
        self.peers.deinit();
        self.pending.deinit(self.allocator);
        self.mu.deinit();
    }

    /// Add a peer dynamically and start dialing it.
    /// Safe to call while the server is running.
    pub fn addPeer(self: *Transport, id: u64, addr: String) !void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        log.debug("addPeer for {d} {s}\n", .{ id, addr });

        if (self.peers.get(id)) |slot| {
            if (slot.addr) |existing| {
                if (std.mem.eql(u8, existing, addr)) return; // Same address.
                // Address changed — close existing connections so dial loop reconnects.
                log.info("node {d}: addr changed for peer {d} to {s}", .{
                    self.cfg.self_id, id, addr,
                });
                for (&slot.conn) |*c| {
                    if (c.*) |s| {
                        s.closeConn();
                        c.* = null;
                    }
                }
                // The new one first: the slot never names freed bytes.
                const fresh = try self.allocator.dupe(u8, addr);
                self.allocator.free(existing);
                slot.addr = fresh;
                // Dial loops already running — they'll pick up the new address.
                return;
            }
            // First time we have an address — set it and start dial loops.
            log.debug("addPeer got address {s} for peer {d}\n", .{ addr, id });
            slot.addr = try self.allocator.dupe(u8, addr);
            return self.dialPeer(id, slot.nth);
        }

        const owned_addr = try self.allocator.dupe(u8, addr);
        errdefer self.allocator.free(owned_addr);
        const slot = try self.allocator.create(PeerSlot);
        errdefer self.allocator.destroy(slot);
        slot.* = .{
            .addr = owned_addr,
            .conn = .{ null, null },
            .nth = self.slots_made + 1,
        };
        try self.peers.put(id, slot);
        self.slots_made += 1;

        log.info("node {d}: added peer {d} addr={s}", .{ self.cfg.self_id, id, addr });
        return self.dialPeer(id, slot.nth);
    }

    /// Starts the dial loops of peer `id`, one per priority. Without
    /// one the peer is never dialed at that priority, so a loop that
    /// does not start is the caller's to act on.
    fn dialPeer(self: *Transport, id: u64, nth: u64) !void {
        for ([_]Priority{ .p0, .p1 }) |pri| self.group.spawn(
            .{ .lane = .raft },
            dialLoop,
            .{ self, id, nth, pri },
        ) catch |err| {
            log.err("node {d}: no dial loop for peer {d}: {t}", .{
                self.cfg.self_id, id, err,
            });
            return err;
        };
    }

    pub fn removePeer(self: *Transport, id: u64) void {
        self.mu.lock(@src());
        defer self.mu.unlock();

        const removed = self.peers.fetchRemove(id) orelse return;
        const slot = removed.value;
        // A connection is its fiber's, which frees it once its run
        // returns and finds no slot (`removeConn`). Closed here, the
        // run returns; freed here, the fiber would free it again.
        for (&slot.conn) |*c| {
            if (c.*) |s| s.closeConn();
            c.* = null;
        }
        slot.deinit(self.allocator);
        log.info("node {d}: removed peer {d}", .{ self.cfg.self_id, id });
    }

    /// Start the server. Spawns accept and dial coroutines.
    /// Non-blocking — returns immediately. Must be called inside fiber runtime.
    pub fn run(self: *Transport) !void {
        if (self.listener == null) {
            self.listener = self.listen_addr.listen(.{ .reuse_address = true }) catch |err| {
                log.err("node {d}: listen failed on {s}: {}", .{ self.cfg.self_id, self.cfg.listen_addr, err });
                return error.ListenFailed;
            };
        }
        log.info("node {d}: listening on {s}", .{ self.cfg.self_id, self.cfg.listen_addr });

        try self.group.spawn(.{ .lane = .raft }, acceptLoop, .{self});
        try self.group.spawn(.{ .lane = .raft }, livenessLoop, .{self});

        // Spawn one dial coroutine per (peer, priority) pair.
        var it = self.peers.iterator();
        while (it.next()) |kv| {
            try self.dialPeer(kv.key_ptr.*, kv.value_ptr.*.nth);
        }
    }

    /// Set drop_messages on all connections for a specific peer.
    pub fn setDropForPeer(self: *Transport, peer_id: u64, drop: bool) void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        const slot = self.peers.get(peer_id) orelse return;
        for (&slot.conn) |c| {
            if (c) |s| s.drop_messages.store(drop, .release);
        }
    }

    /// Set drop_messages on all connections for all peers.
    pub fn setDropAll(self: *Transport, drop: bool) void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        var it = self.peers.valueIterator();
        while (it.next()) |slot_ptr| {
            for (&slot_ptr.*.conn) |c| {
                if (c) |s| s.drop_messages.store(drop, .release);
            }
        }
    }

    /// Return the actual bound port (useful when listening on port 0).
    pub fn getListenPort(self: *Transport) u16 {
        const listener = self.listener orelse return 0;
        return listener.port();
    }

    /// Queue a refcounted payload for sending to a peer. Non-blocking.
    /// Borrows `value`: `queueMsg` incrRefs on successful enqueue (writer
    /// decrRefs after sending). Caller retains its own ref and is responsible
    /// for decrRef'ing when done. Fan-out is just calling this once per peer.
    pub fn sendMsg(
        self: *Transport,
        peer_id: u64,
        priority: Priority,
        message_type: u16,
        value: *utils.RefValue,
    ) !void {
        // Queued with the lock held: a connection in a slot is alive,
        // and its fiber takes the lock before it frees it.
        self.mu.lock(@src());
        defer self.mu.unlock();
        const slot = self.peers.get(peer_id) orelse
            return error.PeerNotConnected;
        const s = slot.conn[@backingInt(priority)] orelse
            return error.PeerNotConnected;
        s.queueMsg(message_type, value);
    }

    /// One question to the node at `addr`, on a connection made for
    /// it (`Purpose.join`): sends `request` and returns the answer,
    /// the caller's to free. The node has `dead_threshold_ms` for its
    /// handshake and its answer together (`livenessLoop`), and
    /// `deinit` ends the wait: a read has no limit of its own.
    pub fn ask(
        self: *Transport,
        addr: fiber.net.IpAddress,
        message_type: u16,
        request: String,
    ) ![]u8 {
        const conn = try addr.connect(.{});
        defer conn.close();
        configureSocket(conn);

        var serial: ?*Serial = null;
        defer if (serial) |s| s.deinit();

        const nth = try self.hold(conn, utils.coarseMs());
        defer self.release(nth);

        const cfg = self.cfg;
        try sendHandshake(conn, cfg.cluster_id, cfg.self_id, .p0, .join);

        const hs = try recvHandshake(conn);
        if (hs.cluster_id != cfg.cluster_id) return error.ClusterMismatch;
        // The id is one the cluster removed, and never takes back.
        if (hs.purpose == .removed) return error.NodeRemoved;

        const s = try Serial.init(self.allocator, conn);
        serial = s;
        try s.send(message_type, request);
        const reply = try s.recvOne();
        return reply.payload;
    }

    /// Set by `deinit`: the loops leave at their next look.
    fn isShuttingDown(self: *Transport) bool {
        return self.shutting_down.load(.acquire);
    }

    fn acceptLoop(self: *Transport) void {
        log.debug("acceptLoop started", .{});
        defer log.debug("node {d}: accept loop exiting", .{self.cfg.self_id});
        while (true) {
            const conn = self.listener.?.acceptUntil(
                self,
                isShuttingDown,
            ) orelse return;
            // deinit's self-connect (see there): not a peer.
            if (self.shutting_down.load(.acquire)) {
                conn.close();
                return;
            }
            configureSocket(conn);
            self.group.spawn(.{ .lane = .raft }, handleInbound, .{ self, conn }) catch {
                conn.close();
            };
        }
    }

    fn handleInbound(self: *Transport, conn: fiber.net.Stream) void {
        log.debug("handleInbound for Transport", .{});
        defer log.debug("handleInbound DONE", .{});

        const hs = self.greeted(conn) catch |err| {
            // `deinit` ended it.
            if (!self.shutting_down.load(.acquire)) log.warn(
                "node {d}: inbound handshake failed. err: {}",
                .{ self.cfg.self_id, err },
            );
            conn.close();
            return;
        };
        log.debug("node {d}: inbound handshake from node {d} pri={s} purpose={s}", .{
            self.cfg.self_id, hs.node_id, @tagName(hs.priority), @tagName(hs.purpose),
        });

        // Only an answer says so.
        if (hs.purpose == .removed) {
            conn.close();
            return;
        }

        if (hs.cluster_id != self.cfg.cluster_id) {
            log.warn("node {d}: rejected inbound from node {d}: cluster mismatch (got {d}, want {d})", .{
                self.cfg.self_id, hs.node_id, hs.cluster_id, self.cfg.cluster_id,
            });
            conn.close();
            return;
        }

        // No member dials a node that was removed, so it hears of it
        // here, when it dials one: an entry is sent to members only,
        // the one that removes it and its commit often not to it.
        if (self.cfg.is_removed) |is_removed| {
            if (is_removed(self.cfg.ctx, hs.node_id)) {
                utils.logEvery(.info, 10, "node {d}: refused node {d}," ++
                    " which was removed", .{ self.cfg.self_id, hs.node_id });
                sendHandshake(
                    conn,
                    self.cfg.cluster_id,
                    self.cfg.self_id,
                    hs.priority,
                    .removed,
                ) catch {};
                conn.close();
                return;
            }
        }

        sendHandshake(conn, self.cfg.cluster_id, self.cfg.self_id, hs.priority, hs.purpose) catch {
            log.warn("node {d}: failed to send reply handshake to node {d}", .{ self.cfg.self_id, hs.node_id });
            conn.close();
            return;
        };

        const s = Serial.init(self.allocator, conn) catch |err| {
            log.err("node {d}: failed to init Serial: {s}", .{ self.cfg.self_id, @errorName(err) });
            conn.close();
            return;
        };

        if (hs.purpose == .join) {
            // Temporary join connection — handle inline, don't install.
            defer s.deinit();

            const nth = self.hold(conn, null) catch return;
            defer self.release(nth);

            const on_message = self.cfg.on_message_p0;
            log.info("node {d}: join conn from node {d}", .{ self.cfg.self_id, hs.node_id });
            // Read and handle the single join request message.
            const msg = s.recvOne() catch |err| {
                if (!self.shutting_down.load(.acquire)) log.err(
                    "node {d}: join recvOne failed: {s}",
                    .{ self.cfg.self_id, @errorName(err) },
                );
                return;
            };
            defer if (msg.payload.len > 0) self.allocator.free(msg.payload);
            on_message(self.cfg.ctx, s, msg.message_type, msg.payload);
            return;
        }

        // Permanent connection.
        self.getOrCreateSlot(hs.node_id) catch {
            s.deinit();
            return;
        };

        if (!self.installConn(hs.node_id, null, hs.priority, s)) {
            s.deinit();
            return;
        }

        const on_message = if (hs.priority == .p0) self.cfg.on_message_p0 else self.cfg.on_message_p1;
        log.info("node {d}: inbound conn established with node {d} pri={s}", .{
            self.cfg.self_id, hs.node_id, @tagName(hs.priority),
        });
        s.run(self.cfg.ctx, on_message);

        log.info("node {d}: inbound conn disconnected from node {d} pri={s}", .{
            self.cfg.self_id, hs.node_id, @tagName(hs.priority),
        });
        self.removeConn(hs.node_id, hs.priority, s);
    }

    /// Dials `peer_id` for as long as its slot is the `nth`.
    fn dialLoop(
        self: *Transport,
        peer_id: u64,
        nth: u64,
        priority: Priority,
    ) void {
        const pri_idx = @backingInt(priority);

        {
            self.mu.lock(@src());
            defer self.mu.unlock();
            const slot = self.peers.get(peer_id) orelse return;
            if (slot.nth != nth) return;

            slot.dial_loops += 1;
        }
        defer {
            self.mu.lock(@src());
            defer self.mu.unlock();
            if (self.peers.get(peer_id)) |slot| {
                if (slot.nth == nth) slot.dial_loops -= 1;
            }
        }

        log.debug("node {d}: starting dial loop for peer {d} pri={s}", .{
            self.cfg.self_id, peer_id, @tagName(priority),
        });

        var backoff_ms: u64 = 250;
        while (!self.shutting_down.load(.acquire)) {
            const state = blk: {
                self.mu.lock(@src());
                defer self.mu.unlock();
                const slot = self.peers.get(peer_id) orelse return;
                if (slot.nth != nth) return;

                // Parsed with the lock held: the slot's string is
                // freed when the peer is removed or moves.
                const addr = slot.addr orelse return;
                break :blk .{
                    .addr = fiber.net.IpAddress.parseIpAndPort(addr),
                    .connected = slot.conn[pri_idx] != null,
                };
            };
            if (state.connected) {
                fiber.sleepMs(backoff_ms);
                continue;
            }

            const addr = state.addr catch |err| {
                log.err("node {d}: failed to parse addr for peer {d}: {s}", .{
                    self.cfg.self_id, peer_id, @errorName(err),
                });
                fiber.sleepMs(backoff_ms);
                backoff_ms = @min(backoff_ms * 2, 5000);
                continue;
            };
            const conn = addr.connect(.{}) catch {
                fiber.sleepMs(backoff_ms);
                backoff_ms = @min(backoff_ms * 2, 5000);
                continue;
            };
            configureSocket(conn);

            sendHandshake(conn, self.cfg.cluster_id, self.cfg.self_id, priority, .permanent) catch {
                conn.close();
                fiber.sleepMs(backoff_ms);
                backoff_ms = @min(backoff_ms * 2, 5000);
                continue;
            };

            const hs = self.greeted(conn) catch {
                conn.close();
                if (self.shutting_down.load(.acquire)) return;

                fiber.sleepMs(backoff_ms);
                backoff_ms = @min(backoff_ms * 2, 5000);
                continue;
            };

            if (hs.cluster_id != self.cfg.cluster_id) {
                log.warn("node {d}: dial to peer {d}: cluster mismatch (got {d})", .{
                    self.cfg.self_id, peer_id, hs.cluster_id,
                });
                conn.close();
                fiber.sleepMs(backoff_ms);
                backoff_ms = @min(backoff_ms * 2, 5000);
                continue;
            }

            // This node was removed, by what the peer has committed.
            // The node stops: no member sends it anything again.
            if (hs.purpose == .removed) {
                conn.close();
                if (self.cfg.on_removed) |on_removed| {
                    on_removed(self.cfg.ctx);
                    return;
                }
                fiber.sleepMs(backoff_ms);
                backoff_ms = @min(backoff_ms * 2, 5000);
                continue;
            }

            // The address is another node's now: this peer moved, or
            // was removed and its address given away.
            if (hs.node_id != peer_id) {
                utils.logEvery(.warn, 10, "node {d}: dial to peer {d}:" ++
                    " node {d} answers at its address", .{
                    self.cfg.self_id, peer_id, hs.node_id,
                });
                conn.close();
                fiber.sleepMs(backoff_ms);
                backoff_ms = @min(backoff_ms * 2, 5000);
                continue;
            }

            const s = Serial.init(self.allocator, conn) catch {
                conn.close();
                fiber.sleepMs(backoff_ms);
                continue;
            };

            if (!self.installConn(peer_id, nth, priority, s)) {
                s.deinit();
                fiber.sleepMs(backoff_ms);
                continue;
            }

            backoff_ms = 250;
            const on_message = if (priority == .p0) self.cfg.on_message_p0 else self.cfg.on_message_p1;
            log.info("node {d}: outbound conn established with peer {d} pri={s}", .{
                self.cfg.self_id, peer_id, @tagName(priority),
            });

            s.run(self.cfg.ctx, on_message);
            log.info("node {d}: outbound conn disconnected from peer {d} pri={s}", .{
                self.cfg.self_id, peer_id, @tagName(priority),
            });
            self.removeConn(peer_id, priority, s);
        }
    }

    const probe_interval_ms: i64 = 2_000;
    const dead_threshold_ms: i64 = 10_000;

    fn livenessLoop(self: *Transport) void {
        defer log.debug("exiting liveness loop", .{});

        while (!self.shutting_down.load(.acquire)) {
            fiber.sleepMs(1000);
            if (self.shutting_down.load(.acquire)) {
                return;
            }

            {
                self.mu.lock(@src());
                defer self.mu.unlock();

                const now = utils.coarseMs();
                for (self.pending.values()) |held| {
                    const since_ms = held.since_ms orelse continue;
                    if (now - since_ms <= dead_threshold_ms) continue;

                    utils.logEvery(.warn, 10, "node {d}: no answer" ++
                        " in {d}ms; closing", .{
                        self.cfg.self_id, now - since_ms,
                    });
                    held.conn.shutdown(.both) catch {};
                }
                var peer_it = self.peers.iterator();
                while (peer_it.next()) |kv| {
                    const slot = kv.value_ptr.*;
                    // A node whose removal committed after its
                    // connection was taken has no slot of a peer, and
                    // nothing else ends what it dialed: it dials
                    // again, and is refused (`handleInbound`).
                    if (self.cfg.is_removed) |is_removed| {
                        if (is_removed(self.cfg.ctx, kv.key_ptr.*)) {
                            for (&slot.conn) |*c| {
                                if (c.*) |s| s.closeConn();
                                c.* = null;
                            }
                            continue;
                        }
                    }
                    // Check dial loop health. A peer that only dials
                    // in, as one that was removed still does, has no
                    // address to dial.
                    const loops = slot.dial_loops;
                    const want: u8 = if (slot.addr == null) 0 else 2;
                    if (loops != want) log.err(
                        "liveness: peer {d} has {d} dial loops (expected {d})",
                        .{ kv.key_ptr.*, loops, want },
                    );
                    for (&slot.conn) |*c| {
                        const s = c.* orelse continue;
                        const elapsed = now - s.last_recv_ms.load(.acquire);
                        if (elapsed > dead_threshold_ms) {
                            log.info("liveness: closing dead conn (no recv in {d}ms)", .{elapsed});
                            s.closeConn();
                            c.* = null;
                        } else if (elapsed > probe_interval_ms) {
                            s.queueMsg(_serial.msg_type_ping, null);
                        }
                    }
                }
            }
        }
    }

    /// Get or create a PeerSlot for a peer (no address, inbound-only).
    fn getOrCreateSlot(self: *Transport, peer_id: u64) !void {
        self.mu.lock(@src());
        defer self.mu.unlock();

        if (self.peers.contains(peer_id)) return;

        const slot = try self.allocator.create(PeerSlot);
        self.slots_made += 1;
        slot.* = .{
            .addr = null,
            .conn = .{ null, null },
            .nth = self.slots_made,
        };
        try self.peers.put(peer_id, slot);
    }

    /// Makes `s` the connection to `peer_id` at `priority`, unless the
    /// slot has one or the transport is shutting down: the caller then
    /// closes `s`. `deinit` closes the connections it finds in the
    /// slots, and one installed after that would run for ever.
    fn installConn(
        self: *Transport,
        peer_id: u64,
        /// The slot that was dialed for; null for a peer that dialed in.
        nth: ?u64,
        priority: Priority,
        s: *Serial,
    ) bool {
        const pri_idx = @backingInt(priority);

        self.mu.lock(@src());
        defer self.mu.unlock();

        if (self.shutting_down.load(.acquire)) return false;
        // Removed while it was dialed: a connection in no slot is
        // one nothing closes. Removed and back: the address dialed
        // was the old slot's.
        const slot = self.peers.get(peer_id) orelse return false;
        if (nth) |dialed| if (slot.nth != dialed) return false;

        if (slot.conn[pri_idx] != null) {
            log.debug("node {d}: found existing conn for peer {d} pri={d}", .{
                self.cfg.self_id, peer_id, pri_idx,
            });
            return false;
        }
        log.debug("node {d}: installed conn to peer {d} pri={d}", .{
            self.cfg.self_id, peer_id, pri_idx,
        });

        slot.conn[pri_idx] = s;
        return true;
    }

    fn removeConn(self: *Transport, peer_id: u64, priority: Priority, s: *Serial) void {
        const pri_idx = @backingInt(priority);

        self.mu.lock(@src());
        defer self.mu.unlock();

        const slot = self.peers.get(peer_id) orelse {
            s.deinit();
            return;
        };

        if (slot.conn[pri_idx] == s) {
            slot.conn[pri_idx] = null;
        }
        s.deinit();
    }

    /// What a connection is for, in the dialer's handshake. In the
    /// answer, `removed`: the dialer's id is one this node knows was
    /// removed from the cluster, and the connection ends there. An id
    /// is never used again, so that holds for good.
    pub const Purpose = enum(u8) { permanent = 0, join = 1, removed = 2 };

    pub const Handshake = struct {
        cluster_id: u64,
        node_id: u64,
        priority: Priority,
        purpose: Purpose,
    };

    pub fn sendHandshake(conn: fiber.net.Stream, cluster_id: u64, node_id: u64, priority: Priority, purpose: Purpose) !void {
        var buf: [handshake_size]u8 = undefined;
        std.mem.writeInt(u64, buf[0..8], cluster_id, .little);
        std.mem.writeInt(u64, buf[8..16], node_id, .little);
        buf[16] = @backingInt(priority);
        buf[17] = @backingInt(purpose);
        conn.writeAll(&buf) catch return error.HandshakeFailed;
    }

    /// The other side's handshake on `conn`, read where `deinit` and
    /// `livenessLoop` can end the wait. The caller closes `conn`.
    fn greeted(self: *Transport, conn: fiber.net.Stream) !Handshake {
        const nth = try self.hold(conn, utils.coarseMs());
        defer self.release(nth);
        return recvHandshake(conn);
    }

    /// `conn` is among `pending` until `release`, which comes
    /// before the caller closes it.
    fn hold(self: *Transport, conn: fiber.net.Stream, since_ms: ?i64) !u64 {
        self.mu.lock(@src());
        defer self.mu.unlock();
        // `deinit` has been through the ones it found.
        if (self.shutting_down.load(.acquire)) return error.HandshakeFailed;

        self.pending_made += 1;
        try self.pending.put(self.allocator, self.pending_made, .{
            .conn = conn,
            .since_ms = since_ms,
        });
        return self.pending_made;
    }

    fn release(self: *Transport, nth: u64) void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        _ = self.pending.swapRemove(nth);
    }

    pub fn recvHandshake(conn: fiber.net.Stream) !Handshake {
        var buf: [handshake_size]u8 = undefined;
        var off: usize = 0;
        while (off < buf.len) {
            const n = conn.read(buf[off..]) catch return error.HandshakeFailed;
            if (n == 0) return error.HandshakeFailed;
            off += n;
        }
        const priority: Priority = switch (buf[16]) {
            0 => .p0,
            1 => .p1,
            else => return error.InvalidHandshake,
        };
        const purpose: Purpose = switch (buf[17]) {
            0 => .permanent,
            1 => .join,
            2 => .removed,
            else => return error.InvalidHandshake,
        };
        return .{
            .cluster_id = std.mem.readInt(u64, buf[0..8], .little),
            .node_id = std.mem.readInt(u64, buf[8..16], .little),
            .priority = priority,
            .purpose = purpose,
        };
    }
};
