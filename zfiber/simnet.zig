// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The simulation's network: every `net.submit` under a sim lands here
//! instead of the kernel (`Sim.net`). Listeners by port, and each
//! connection as two ends in memory, an end holding the bytes its peer
//! wrote and it has not read yet. The semantics are the ones the code
//! above relies on: a connect to a port nobody listens on is refused, a
//! read parks until bytes arrive or no more can, and a write parks
//! while the peer's unread bytes fill the window. A close ends the
//! peer's reads once it has read what was sent, and fails its writes.
//!
//! Connect, accept, read and write park for a virtual duration drawn
//! from the network's own PRNG, as the disk's ops do: a socket op stays
//! a yield point, and a run of one seed replays the same durations.
//!
//! A machine is its IPv4 address (`Host`): a listener is on the machine
//! its address names, a connect comes from the machine its fiber is on
//! (`Fiber.host`). The link from one machine to another can be cut
//! (`cut`), one direction at a time, as a partition or a machine
//! without power does: what is sent stays in flight, so the far end
//! reads nothing, not even the close, and a connect times out. A
//! connection across it is not ended: `heal` delivers what was in
//! flight, and until then only the code above, with its own timeouts,
//! gives up on it. A link can be slow (`delay`): what is sent arrives
//! that much later, in order. And the connections between two machines
//! can be reset (`reset`), as a middlebox that lost its state does it:
//! both ends fail, what was in flight is lost. Nothing is lost,
//! reordered or delayed beyond that.
//! One worker runs every fiber under a sim, so nothing in here locks.

const std = @import("std");
const xev = @import("xev");
const _dl = @import("deadlines.zig");
const _fb = @import("fiber.zig");
const _net = @import("net.zig");
const _rt = @import("runtime.zig");

const Allocator = std.mem.Allocator;
const Fiber = _fb.Fiber;
const Op = _net.Op;
const Server = _net.Server;
const Stream = _net.Stream;

/// How many unread bytes an end holds before a write to it parks: the
/// socket buffers of one connection.
pub const window: usize = 64 << 10;

/// Where a listen on port 0 starts looking for a port.
const first_port: u16 = 49152;

/// A machine: its IPv4 address as a number, 10.0.0.2 is 0x0a000002.
/// 0 is a fiber that was put on none, a test's own.
pub const Host = u32;

/// The machine `addr` is on. An IPv6 address is folded to a number of
/// its own; no simulation has listened on one yet.
pub fn hostOf(addr: std.Io.net.IpAddress) Host {
    return switch (addr) {
        .ip4 => |ip4| std.mem.readInt(u32, &ip4.bytes, .big),
        .ip6 => |ip6| @truncate(std.hash.Wyhash.hash(0, &ip6.bytes)),
    };
}

/// How long a connect across a cut link waits for the link before it
/// fails with `TimedOut`, and how often it looks. The kernel's SYN
/// retries take minutes; the simulation's are short. A connect with a
/// limit of its own (`Op.Connect.timeout_ms`) waits that long instead.
const connect_timeout_ms: u64 = 1000;
const connect_poll_ms: u64 = 100;

pub const SimNet = struct {
    alloc: Allocator,
    /// The durations. Its own, apart from the scheduler's and the
    /// disk's draws.
    prng: std.Random.DefaultPrng,
    /// Listening sockets by `Server` fd; a free slot is null and reused.
    listeners: std.ArrayList(?*Listener) = .empty,
    /// Connection ends by `Stream` fd; a free slot is null and reused.
    ends: std.ArrayList(?*End) = .empty,
    /// The next port a listen on port 0 tries.
    next_port: u16 = first_port,
    /// The links that are cut, each one direction.
    cuts: std.ArrayList(Cut) = .empty,
    /// The links that are slow, each one direction.
    delays: std.ArrayList(Delay) = .empty,

    /// Nothing sent from `from` arrives at `to`.
    const Cut = struct { from: Host, to: Host };

    /// What `from` sends arrives at `to` `ms` later.
    const Delay = struct { from: Host, to: Host, ms: u64 };

    /// The last `len` bytes of an inbox that are still on a slow
    /// link, until `at_ms` of the run.
    const Due = struct { at_ms: u64, len: usize };

    const Listener = struct {
        host: Host,
        port: u16,
        /// The server ends of connects not accepted yet, oldest first.
        /// They have no fd until the accept.
        pending: std.ArrayList(*End) = .empty,
        /// The fiber parked in `accept`.
        acceptor: ?*Fiber = null,
        /// Closed by its owner: the port is free again. The slot is
        /// held until the fibers parked on it have run (`parked`).
        closed: bool = false,
        parked: u32 = 0,
    };

    const End = struct {
        /// The machine this end is on, and the one its peer is on, kept
        /// here since the peer may be gone.
        host: Host,
        remote: Host,
        /// The other end; null once either end closed.
        peer: ?*End = null,
        /// What the peer wrote and this end has not read yet.
        inbox: std.ArrayList(u8) = .empty,
        /// The tail of `inbox` that has not arrived yet, in the order
        /// it was written: a slow link's bytes (`delay`).
        due: std.ArrayList(Due) = .empty,
        /// The connection was reset (`reset`): reads and writes fail.
        reset: bool = false,
        /// No more bytes will arrive: the peer closed or shut down its
        /// sending side, or this end shut down its receiving side.
        ended: bool = false,
        /// This end shut down its receiving side: what the peer still
        /// writes is taken and dropped.
        recv_shut: bool = false,
        /// This end shut down its sending side: its writes fail.
        send_shut: bool = false,
        /// Closed by its owner. The slot is held until the fibers
        /// parked on it have run (`parked`).
        closed: bool = false,
        /// The fiber parked in a read here, for bytes.
        reader: ?*Fiber = null,
        /// The fiber parked in a write from here, for room at the peer.
        writer: ?*Fiber = null,
        parked: u32 = 0,
    };

    pub fn init(alloc: Allocator, seed: u64) SimNet {
        return .{
            .alloc = alloc,
            .prng = std.Random.DefaultPrng.init(seed ^ 0x5e7),
        };
    }

    pub fn deinit(self: *SimNet) void {
        for (self.listeners.items) |slot| if (slot) |l| {
            for (l.pending.items) |end| self.destroyEnd(end);
            self.destroyListener(l);
        };
        self.listeners.deinit(self.alloc);
        for (self.ends.items) |slot| if (slot) |end| self.destroyEnd(end);
        self.ends.deinit(self.alloc);
        self.cuts.deinit(self.alloc);
        self.delays.deinit(self.alloc);
    }

    // ───────────────────────── links ─────────────────────────

    /// Cuts the link from `from` to `to`: what `from` sends from now
    /// on, and what it sent that `to` has not read yet, stays in
    /// flight. A partition of two machines is a cut each way.
    pub fn cut(self: *SimNet, from: Host, to: Host) !void {
        if (from == to or self.isCut(from, to)) return;
        try self.cuts.append(self.alloc, .{ .from = from, .to = to });
    }

    /// The link from `from` to `to` works again, and what was in
    /// flight on it arrives.
    pub fn heal(self: *SimNet, from: Host, to: Host) void {
        for (self.cuts.items, 0..) |c, i| {
            if (c.from != from or c.to != to) continue;
            _ = self.cuts.swapRemove(i);
            break;
        } else return;

        for (self.ends.items) |slot| {
            const end = slot orelse continue;
            if (end.host == to and end.remote == from) wake(&end.reader);
        }
    }

    /// Every link works again.
    pub fn healAll(self: *SimNet) void {
        while (self.cuts.items.len > 0) {
            const last = self.cuts.items[self.cuts.items.len - 1];
            self.heal(last.from, last.to);
        }
    }

    /// Whether what `from` sends is kept from `to`. A machine always
    /// reaches itself.
    pub fn isCut(self: *const SimNet, from: Host, to: Host) bool {
        if (from == to) return false;
        for (self.cuts.items) |c| {
            if (c.from == from and c.to == to) return true;
        }
        return false;
    }

    /// Whether what the peer of `end` sends arrives at it.
    fn arrives(self: *const SimNet, end: *const End) bool {
        return !self.isCut(end.remote, end.host);
    }

    /// What `from` sends from now on arrives at `to` `ms` later than
    /// it would, in the order it was sent. 0 makes the link as fast as
    /// it was; what is already on its way keeps its time.
    pub fn delay(self: *SimNet, from: Host, to: Host, ms: u64) !void {
        for (self.delays.items, 0..) |*d, i| {
            if (d.from != from or d.to != to) continue;
            if (ms == 0) _ = self.delays.swapRemove(i) else d.ms = ms;
            return;
        }
        if (ms == 0 or from == to) return;

        try self.delays.append(self.alloc, .{
            .from = from,
            .to = to,
            .ms = ms,
        });
    }

    /// Every link is as fast as it was.
    pub fn undelayAll(self: *SimNet) void {
        self.delays.clearRetainingCapacity();
    }

    fn delayOf(self: *const SimNet, from: Host, to: Host) u64 {
        for (self.delays.items) |d| {
            if (d.from == from and d.to == to) return d.ms;
        }
        return 0;
    }

    /// Every connection between `a` and `b` is reset, as when a
    /// middlebox between them drops its state: each end's reads fail
    /// with `ConnectionResetByPeer` and its writes with `BrokenPipe`,
    /// and what either had sent and the other not read is lost. A
    /// connect made after it is a new connection.
    pub fn reset(self: *SimNet, a: Host, b: Host) void {
        for (self.ends.items) |slot| {
            const end = slot orelse continue;
            const between = (end.host == a and end.remote == b) or
                (end.host == b and end.remote == a);
            if (!between or end.closed) continue;
            if (end.peer) |peer| resetEnd(peer);
            resetEnd(end);
            detach(end);
        }
    }

    fn resetEnd(end: *End) void {
        end.reset = true;
        end.ended = true;
        end.inbox.clearRetainingCapacity();
        end.due.clearRetainingCapacity();
        wake(&end.reader);
        wake(&end.writer);
    }

    fn nowMs() u64 {
        return _rt.runtime().simState().?.elapsedMs();
    }

    /// How many bytes of `end`'s inbox have arrived, after moving
    /// what was due by now out of `due`.
    fn arrived(end: *End) usize {
        const now = nowMs();
        var late: usize = 0;
        var came: usize = 0;
        for (end.due.items) |seg| {
            if (late == 0 and seg.at_ms <= now) came += 1 else late += seg.len;
        }
        end.due.replaceRangeAssumeCapacity(0, came, &.{});
        return end.inbox.items.len - late;
    }

    /// Run one op against the network, after its wait. An error carries
    /// the name the real socket gives the same condition, so a caller's
    /// handling of `EOF` or `ConnectionRefused` is the same on both.
    pub fn apply(
        self: *SimNet,
        comptime tag: Op.Tag,
        args: Op.Args(tag),
    ) _net.Result(tag) {
        record(tag, args);
        self.wait(tag);
        switch (tag) {
            .listen => return self.listen(args),
            .connect => return self.connect(args),
            .accept => return self.accept(args),
            .read => return self.read(args),
            .write => return self.write(args),
            .shutdown => return self.shutdown(args),
            .close => self.close(args),
            .close_server => self.closeListener(args),
        }
    }

    /// The op into the run's trace.
    fn record(comptime tag: Op.Tag, args: Op.Args(tag)) void {
        const sim = _rt.runtime().simState().?;
        sim.recordOp("net." ++ @tagName(tag), args);
    }

    /// Park for what `tag` takes on the wire, 0 or 1 virtual ms. 0 ms
    /// still yields, so the fiber gives up the worker as a real
    /// completion would make it. Listen, shutdown and close are calls
    /// the kernel answers at once.
    fn wait(self: *SimNet, comptime tag: Op.Tag) void {
        switch (tag) {
            .connect, .accept, .read, .write => {},
            .listen, .shutdown, .close, .close_server => return,
        }
        const ms = self.prng.random().uintLessThan(u64, 2);
        if (ms == 0) _rt.yield() else _dl.sleepMs(ms);
    }

    // ───────────────────────── listeners ─────────────────────────

    fn listen(self: *SimNet, op: Op.Listen) !Server {
        var addr = op.addr.inner;
        const host = hostOf(addr);
        var port = addr.getPort();
        if (port == 0) {
            port = self.freePort(host);
        } else if (self.listenerOn(host, port) != null) {
            return error.AddressInUse;
        }
        addr.setPort(port);

        const fd = try freeSlot(Listener, self.alloc, &self.listeners);
        const l = try self.alloc.create(Listener);
        l.* = .{ .host = host, .port = port };
        self.listeners.items[fd] = l;
        return .{ .tcp = xev.TCP.initFd(@intCast(fd)), .bound_addr = addr };
    }

    fn accept(self: *SimNet, srv: Server) !Stream {
        const fd: usize = @intCast(srv.tcp.fd);
        const l = self.listenerAt(fd) orelse return error.SocketNotListening;
        l.parked += 1;
        defer {
            l.parked -= 1;
            if (l.closed and l.parked == 0) self.freeListener(fd);
        }
        while (l.pending.items.len == 0) {
            if (l.closed) return error.ConnectionAborted;
            std.debug.assert(l.acceptor == null);
            l.acceptor = _rt.currentFiber();
            _rt.park();
            l.acceptor = null;
        }

        const end_fd = try freeSlot(End, self.alloc, &self.ends);
        self.ends.items[end_fd] = l.pending.orderedRemove(0);
        return streamOf(end_fd);
    }

    /// The port is free at once; a fiber parked in `accept` returns
    /// with an error, and a connect not accepted yet sees its peer gone.
    fn closeListener(self: *SimNet, srv: Server) void {
        const fd: usize = @intCast(srv.tcp.fd);
        const l = self.listenerAt(fd) orelse return;
        l.closed = true;
        for (l.pending.items) |end| {
            detach(end);
            self.destroyEnd(end);
        }
        l.pending.clearRetainingCapacity();
        wake(&l.acceptor);
        if (l.parked == 0) self.freeListener(fd);
    }

    /// The open listener at `fd`.
    fn listenerAt(self: *SimNet, fd: usize) ?*Listener {
        if (fd >= self.listeners.items.len) return null;
        const l = self.listeners.items[fd] orelse return null;
        return if (l.closed) null else l;
    }

    fn listenerOn(self: *SimNet, host: Host, port: u16) ?*Listener {
        for (self.listeners.items) |slot| {
            const l = slot orelse continue;
            if (!l.closed and l.host == host and l.port == port) return l;
        }
        return null;
    }

    fn freePort(self: *SimNet, host: Host) u16 {
        while (true) {
            const port = self.next_port;
            self.next_port = if (port == std.math.maxInt(u16))
                first_port
            else
                port + 1;
            if (self.listenerOn(host, port) == null) return port;
        }
    }

    fn freeListener(self: *SimNet, fd: usize) void {
        self.destroyListener(self.listeners.items[fd].?);
        self.listeners.items[fd] = null;
    }

    fn destroyListener(self: *SimNet, l: *Listener) void {
        l.pending.deinit(self.alloc);
        self.alloc.destroy(l);
    }

    // ───────────────────────── connections ─────────────────────────

    fn connect(self: *SimNet, op: Op.Connect) !Stream {
        const addr = op.addr;
        const from = _rt.currentFiber().host;
        const to = hostOf(addr.inner);
        // The handshake needs both directions, and a cut one hides a
        // refusal as well.
        const limit_ms = op.timeout_ms orelse connect_timeout_ms;
        var waited_ms: u64 = 0;
        while (self.isCut(from, to) or self.isCut(to, from)) {
            if (waited_ms >= limit_ms) {
                if (op.timeout_ms != null) return error.Timeout;
                return error.TimedOut;
            }
            const ms = @min(connect_poll_ms, limit_ms - waited_ms);
            _dl.sleepMs(ms);
            waited_ms += ms;
        }

        const l = self.listenerOn(to, addr.inner.getPort()) orelse
            return error.ConnectionRefused;
        const fd = try freeSlot(End, self.alloc, &self.ends);
        const client = try self.alloc.create(End);
        errdefer self.alloc.destroy(client);
        const server = try self.alloc.create(End);
        errdefer self.alloc.destroy(server);
        client.* = .{ .host = from, .remote = to, .peer = server };
        server.* = .{ .host = to, .remote = from, .peer = client };

        try l.pending.append(self.alloc, server);
        self.ends.items[fd] = client;
        wake(&l.acceptor);
        return streamOf(fd);
    }

    fn read(self: *SimNet, op: Op.Read) !usize {
        const fd: usize = @intCast(op.stream.tcp.fd);
        const end = self.endAt(fd) orelse return error.Unexpected;
        if (op.buf.len == 0) return 0;
        end.parked += 1;
        defer self.unpark(fd, end);

        // Across a cut link neither the bytes nor the peer's close
        // have arrived; its own shutdown of this side needs no link.
        const idle_until = idleUntil(op.idle_ms);
        var ready: usize = 0;
        while (true) {
            if (end.closed) return error.Unexpected;
            if (end.reset) return error.ConnectionResetByPeer;
            if (end.recv_shut) return error.EOF;
            if (self.arrives(end)) {
                ready = arrived(end);
                if (ready > 0) break;
                // On a slow link: nothing wakes a reader for bytes
                // that only time brings. Bytes due past the limit are
                // waited for below, as bytes not sent yet are: the
                // limit ends that wait, or a reset or a close first.
                if (end.due.items.len > 0) {
                    const at_ms = end.due.items[0].at_ms;
                    if (at_ms <= (idle_until orelse at_ms)) {
                        _dl.sleepMs(at_ms -| nowMs());
                        continue;
                    }
                } else if (end.ended) return error.EOF;
            }
            std.debug.assert(end.reader == null);

            const idle = try _net.IdleLimit.arm(op.stream, left(idle_until));
            end.reader = _rt.currentFiber();
            _rt.park();
            end.reader = null;
            if (idle.disarm()) return error.Timeout;
        }

        const n = self.some(@min(op.buf.len, ready));
        @memcpy(op.buf[0..n], end.inbox.items[0..n]);
        end.inbox.replaceRangeAssumeCapacity(0, n, &.{});
        // Room again for a writer the window held.
        if (end.peer) |peer| wake(&peer.writer);
        return n;
    }

    fn write(self: *SimNet, op: Op.Write) !usize {
        const fd: usize = @intCast(op.stream.tcp.fd);
        const end = self.endAt(fd) orelse return error.Unexpected;
        if (op.data.len == 0) return 0;
        end.parked += 1;
        defer self.unpark(fd, end);
        const idle_until = idleUntil(op.idle_ms);
        while (true) {
            if (end.closed) return error.Unexpected;
            if (end.reset or end.send_shut) return error.BrokenPipe;
            const peer = end.peer orelse {
                // The peer's reset has not arrived either: the bytes
                // are taken, and go nowhere.
                if (!self.arrives(end)) return op.data.len;
                return error.BrokenPipe;
            };
            if (peer.recv_shut) return op.data.len;

            const room = window -| peer.inbox.items.len;
            if (room > 0) {
                const n = self.some(@min(op.data.len, room));
                try self.send(end, peer, op.data[0..n]);
                wake(&peer.reader);
                return n;
            }
            std.debug.assert(end.writer == null);
            const idle = try _net.IdleLimit.arm(op.stream, left(idle_until));
            end.writer = _rt.currentFiber();
            _rt.park();
            end.writer = null;
            if (idle.disarm()) return error.Timeout;
        }
    }

    /// When an op that may move nothing for `idle_ms` gives up.
    fn idleUntil(idle_ms: ?u64) ?u64 {
        return nowMs() + (idle_ms orelse return null);
    }

    /// How long from now until `until_ms`; null when there is no limit.
    fn left(until_ms: ?u64) ?u64 {
        return (until_ms orelse return null) -| nowMs();
    }

    /// `IdleLimit` fired for an op parked on `stream`: the connection
    /// is shut down both ways, which wakes that op. Run by the loop,
    /// outside any fiber, so it may not park.
    pub fn endIdle(self: *SimNet, stream: Stream) void {
        self.shutdown(.{ .stream = stream, .how = .both }) catch {};
    }

    /// `data` from `end` into `peer`'s inbox, due later when the link
    /// between them is slow, and never before what was sent ahead
    /// of it.
    fn send(self: *SimNet, end: *End, peer: *End, data: []const u8) !void {
        const ms = self.delayOf(end.host, peer.host);
        const due = &peer.due;
        if (ms > 0 or due.items.len > 0) {
            var at_ms = nowMs() + ms;
            if (due.items.len > 0) {
                const last = &due.items[due.items.len - 1];
                at_ms = @max(at_ms, last.at_ms);
                if (last.at_ms == at_ms) {
                    last.len += data.len;
                    return peer.inbox.appendSlice(self.alloc, data);
                }
            }
            try due.append(self.alloc, .{ .at_ms = at_ms, .len = data.len });
            errdefer _ = due.pop();
            return peer.inbox.appendSlice(self.alloc, data);
        }
        try peer.inbox.appendSlice(self.alloc, data);
    }

    /// How many of the `n` bytes a read or a write could move it does
    /// move: all of them.
    /// TODO: some of the time a part, at least one byte, as TCP may. A
    /// caller that reads a message with one read then fails:
    /// `net_test`'s echo test does.
    fn some(_: *SimNet, n: usize) usize {
        return n;
    }

    fn shutdown(self: *SimNet, op: Op.Shutdown) !void {
        const fd: usize = @intCast(op.stream.tcp.fd);
        const end = self.endAt(fd) orelse return error.SocketUnconnected;
        if (op.how != .recv) {
            end.send_shut = true;
            wake(&end.writer);
            if (end.peer) |peer| {
                peer.ended = true;
                wake(&peer.reader);
            }
        }
        if (op.how != .send) {
            end.recv_shut = true;
            end.ended = true;
            end.inbox.clearRetainingCapacity();
            end.due.clearRetainingCapacity();
            wake(&end.reader);
            // Its bytes go nowhere now, so nothing holds it back.
            if (end.peer) |peer| wake(&peer.writer);
        }
    }

    /// The fd is gone for its owner; the peer reads what was sent and
    /// then the end, and its writes fail. A fiber parked on this end
    /// returns with an error.
    fn close(self: *SimNet, stream: Stream) void {
        const fd: usize = @intCast(stream.tcp.fd);
        const end = self.endAt(fd) orelse return;
        end.closed = true;
        detach(end);
        wake(&end.reader);
        wake(&end.writer);
        if (end.parked == 0) self.freeEnd(fd);
    }

    /// `end` and its peer stop knowing each other: nothing more
    /// arrives at the peer, and a fiber parked on it runs to see that.
    fn detach(end: *End) void {
        const peer = end.peer orelse return;
        end.peer = null;
        peer.peer = null;
        peer.ended = true;
        wake(&peer.reader);
        wake(&peer.writer);
    }

    /// The end at `fd`, unless its owner closed it.
    fn endAt(self: *SimNet, fd: usize) ?*End {
        if (fd >= self.ends.items.len) return null;
        const end = self.ends.items[fd] orelse return null;
        return if (end.closed) null else end;
    }

    /// A fiber that was parked on `end` is through with it; the last
    /// one out of a closed end frees its slot.
    fn unpark(self: *SimNet, fd: usize, end: *End) void {
        end.parked -= 1;
        if (end.closed and end.parked == 0) self.freeEnd(fd);
    }

    fn freeEnd(self: *SimNet, fd: usize) void {
        self.destroyEnd(self.ends.items[fd].?);
        self.ends.items[fd] = null;
    }

    fn destroyEnd(self: *SimNet, end: *End) void {
        end.inbox.deinit(self.alloc);
        end.due.deinit(self.alloc);
        self.alloc.destroy(end);
    }

    fn streamOf(fd: usize) Stream {
        return .{ .tcp = xev.TCP.initFd(@intCast(fd)) };
    }

    /// The index of a null slot in `list`, a new one at its end if all
    /// are taken.
    fn freeSlot(
        comptime T: type,
        alloc: Allocator,
        list: *std.ArrayList(?*T),
    ) Allocator.Error!usize {
        for (list.items, 0..) |slot, i| if (slot == null) return i;
        try list.append(alloc, null);
        return list.items.len - 1;
    }

    /// Wake the fiber `slot` names, once: a fiber is named only while
    /// it is parked here, so no wake is left over for its next park.
    fn wake(slot: *?*Fiber) void {
        const fiber = slot.* orelse return;
        slot.* = null;
        _rt.wake(fiber);
    }
};
