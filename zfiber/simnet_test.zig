// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The simulated network, driven through `fiber.net` as the code above
//! it drives a socket. Only a sim has one, so these skip without it.

const std = @import("std");
const fiber = @import("zfiber");
const utils = @import("utils");

const net = fiber.net;
const String = utils.String;
const testing = std.testing;
const Group = fiber.Group(anyerror!void);

/// A listener on a port of the network's choosing.
fn listenAny() !net.Server {
    _ = fiber.simNet() orelse return error.SkipZigTest;
    return (try net.IpAddress.parseIpAndPort("127.0.0.1:0")).listen(.{});
}

fn addrOf(port: u16) !net.IpAddress {
    var buf: [32]u8 = undefined;
    const text = try std.fmt.bufPrint(&buf, "127.0.0.1:{d}", .{port});
    return net.IpAddress.parseIpAndPort(text);
}

fn dial(port: u16) !net.Stream {
    return (try addrOf(port)).connect(.{});
}

test "simnet: a connect to a port nobody listens on is refused" {
    const srv = try listenAny();
    const port = srv.port();
    srv.close();
    try testing.expectError(error.ConnectionRefused, dial(port));
}

fn helloWorld(srv: net.Server) anyerror!void {
    const s = try srv.accept(.{});
    defer s.close();
    var buf: [5]u8 = undefined;
    try s.readAll(&buf);
    try testing.expectEqualStrings("hello", &buf);
    try s.writeAll("world");
}

test "simnet: bytes go both ways, then the close is the end" {
    const srv = try listenAny();
    defer srv.close();
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, helloWorld, .{srv});

    const c = try dial(srv.port());
    defer c.close();
    try c.writeAll("hello");
    var buf: [5]u8 = undefined;
    try c.readAll(&buf);
    try testing.expectEqualStrings("world", &buf);
    try testing.expectError(error.EOF, c.read(&buf));
    // The peer is gone: a write has nowhere to go.
    try testing.expectError(error.BrokenPipe, c.write("x"));
    for (group.wait()) |r| try r;
}

test "simnet: a peer reads what was sent before a close" {
    const srv = try listenAny();
    defer srv.close();
    const c = try dial(srv.port());
    const s = try srv.accept(.{});
    defer s.close();

    try c.writeAll("last words");
    c.close();
    var buf: [10]u8 = undefined;
    try s.readAll(&buf);
    try testing.expectEqualStrings("last words", &buf);
    try testing.expectError(error.EOF, s.read(&buf));
}

const Sender = struct {
    stream: net.Stream,
    bytes: String,
    done: bool = false,

    fn run(self: *Sender) anyerror!void {
        try self.stream.writeAll(self.bytes);
        self.done = true;
    }
};

test "simnet: a write past the window waits for the reader" {
    const alloc = testing.allocator;
    const srv = try listenAny();
    defer srv.close();
    const c = try dial(srv.port());
    defer c.close();
    const s = try srv.accept(.{});
    defer s.close();

    // More than the window holds, and not a multiple of it: the bytes
    // cross in pieces and must come out in order.
    const len = 4 * fiber.simnet.window + 123;
    const sent = try alloc.alloc(u8, len);
    defer alloc.free(sent);
    for (sent, 0..) |*b, i| b.* = @truncate(i *% 31);

    var sender: Sender = .{ .stream = c, .bytes = sent };
    var group = Group.init(alloc);
    defer group.deinit();
    try group.spawn(.{}, Sender.run, .{&sender});

    // Long enough for every byte, were there no window.
    fiber.sleepMs(1000);
    try testing.expect(!sender.done);

    const got = try alloc.alloc(u8, len);
    defer alloc.free(got);
    try s.readAll(got);
    try testing.expect(std.mem.eql(u8, sent, got));
    for (group.wait()) |r| try r;
    try testing.expect(sender.done);
}

const Reading = struct {
    stream: net.Stream,
    ended: bool = false,

    fn run(self: *Reading) anyerror!void {
        var buf: [8]u8 = undefined;
        try testing.expectError(error.EOF, self.stream.read(&buf));
        self.ended = true;
    }
};

test "simnet: a shutdown ends this end's parked read and the peer's" {
    const srv = try listenAny();
    defer srv.close();
    const c = try dial(srv.port());
    defer c.close();
    const s = try srv.accept(.{});
    defer s.close();

    var reading: Reading = .{ .stream = c };
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, Reading.run, .{&reading});
    fiber.sleepMs(50);
    try testing.expect(!reading.ended);

    try c.shutdown(.both);
    for (group.wait()) |r| try r;
    try testing.expect(reading.ended);
    var buf: [8]u8 = undefined;
    try testing.expectError(error.EOF, s.read(&buf));
    try testing.expectError(error.BrokenPipe, c.write("x"));
}

const Accepting = struct {
    srv: net.Server,
    got: bool = false,

    fn run(self: *Accepting) anyerror!void {
        const s = try self.srv.accept(.{});
        s.close();
        self.got = true;
    }
};

test "simnet: an accept waits for a connect, and a port has one listener" {
    const srv = try listenAny();
    const addr = try addrOf(srv.port());
    try testing.expectError(error.AddressInUse, addr.listen(.{}));

    var accepting: Accepting = .{ .srv = srv };
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, Accepting.run, .{&accepting});
    fiber.sleepMs(50);
    try testing.expect(!accepting.got);

    const c = try dial(srv.port());
    for (group.wait()) |r| try r;
    try testing.expect(accepting.got);
    c.close();

    // Closed, the port is free for the next listener.
    srv.close();
    const again = try addr.listen(.{});
    again.close();
}

fn acceptAborted(srv: net.Server) anyerror!void {
    try testing.expectError(error.ConnectionAborted, srv.accept(.{}));
}

const Flag = std.atomic.Value(bool);

fn isSet(flag: *Flag) bool {
    return flag.load(.acquire);
}

fn setAfter(flag: *Flag, ms: u64) anyerror!void {
    fiber.sleepMs(ms);
    flag.store(true, .release);
}

test "simnet: acceptUntil asks again after a failure, until it is stopped" {
    // A listener that is gone fails every accept at once.
    const srv = try listenAny();
    srv.close();
    var stop: Flag = .init(false);
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, setAfter, .{ &stop, 50 });

    try testing.expect(srv.acceptUntil(&stop, isSet) == null);
    // Asked again until the flag was set, not given up on the first.
    try testing.expect(stop.load(.acquire));
    for (group.wait()) |r| try r;
}

test "simnet: closing a listener ends its parked accept" {
    const srv = try listenAny();
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, acceptAborted, .{srv});
    fiber.sleepMs(50);
    srv.close();
    for (group.wait()) |r| try r;
}

// Two machines of a simulated cluster. A test's own fiber is on
// neither until it says so.
const host_a = "10.0.0.1";
const host_b = "10.0.0.2";

fn hostNamed(ip: String) !fiber.simnet.Host {
    var buf: [32]u8 = undefined;
    const text = try std.fmt.bufPrint(&buf, "{s}:0", .{ip});
    return fiber.simnet.hostOf((try net.IpAddress.parseIpAndPort(text)).inner);
}

fn addrAt(ip: String, port: u16) !net.IpAddress {
    var buf: [32]u8 = undefined;
    const text = try std.fmt.bufPrint(&buf, "{s}:{d}", .{ ip, port });
    return net.IpAddress.parseIpAndPort(text);
}

/// A connection from machine `host_a` to a listener on `host_b`, both
/// ends in this fiber's hands, which goes back to no machine.
const Pair = struct {
    srv: net.Server,
    a: net.Stream,
    b: net.Stream,
    host_a: fiber.simnet.Host,
    host_b: fiber.simnet.Host,

    fn open(port: u16) !Pair {
        const from = try hostNamed(host_a);
        const to = try hostNamed(host_b);
        const srv = try (try addrAt(host_b, port)).listen(.{});
        errdefer srv.close();
        const was = fiber.setHost(from);
        defer _ = fiber.setHost(was);
        const a = try (try addrAt(host_b, port)).connect(.{});
        errdefer a.close();
        const b = try srv.accept(.{});
        return .{ .srv = srv, .a = a, .b = b, .host_a = from, .host_b = to };
    }

    fn close(self: Pair) void {
        self.a.close();
        self.b.close();
        self.srv.close();
    }
};

test "simnet: each machine has its own ports" {
    _ = fiber.simNet() orelse return error.SkipZigTest;
    const on_a = try (try addrAt(host_a, 7000)).listen(.{});
    defer on_a.close();
    const on_b = try (try addrAt(host_b, 7000)).listen(.{});
    defer on_b.close();
    try testing.expectError(
        error.AddressInUse,
        (try addrAt(host_a, 7000)).listen(.{}),
    );
    try testing.expectError(
        error.ConnectionRefused,
        (try addrAt(host_a, 7001)).connect(.{}),
    );
}

const Reader = struct {
    stream: net.Stream,
    buf: [5]u8 = undefined,
    got: bool = false,

    fn run(self: *Reader) anyerror!void {
        try self.stream.readAll(&self.buf);
        self.got = true;
    }
};

test "simnet: a cut link holds what is sent until it heals" {
    const sim = fiber.simNet() orelse return error.SkipZigTest;
    const pair = try Pair.open(7100);
    defer pair.close();
    defer sim.heal(pair.host_a, pair.host_b);

    // One direction: a to b is cut, b to a is not.
    try sim.cut(pair.host_a, pair.host_b);
    try pair.a.writeAll("hello");
    var reader: Reader = .{ .stream = pair.b };
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, Reader.run, .{&reader});
    fiber.sleepMs(5000);
    try testing.expect(!reader.got);

    try pair.b.writeAll("world");
    var buf: [5]u8 = undefined;
    try pair.a.readAll(&buf);
    try testing.expectEqualStrings("world", &buf);

    sim.heal(pair.host_a, pair.host_b);
    for (group.wait()) |r| try r;
    try testing.expectEqualStrings("hello", &reader.buf);
}

test "simnet: a close across a cut link arrives when it heals" {
    const sim = fiber.simNet() orelse return error.SkipZigTest;
    const pair = try Pair.open(7101);
    defer pair.srv.close();
    defer pair.b.close();
    defer sim.heal(pair.host_a, pair.host_b);

    try sim.cut(pair.host_a, pair.host_b);
    pair.a.close();
    var reading: Reading = .{ .stream = pair.b };
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, Reading.run, .{&reading});
    fiber.sleepMs(5000);
    try testing.expect(!reading.ended);
    // The reset is in flight too: the write is taken.
    try pair.b.writeAll("anyone?");

    sim.heal(pair.host_a, pair.host_b);
    for (group.wait()) |r| try r;
    try testing.expect(reading.ended);
    try testing.expectError(error.BrokenPipe, pair.b.write("x"));
}

test "simnet: a connect across a cut link times out, either direction" {
    const sim = fiber.simNet() orelse return error.SkipZigTest;
    const from = try hostNamed(host_a);
    const to = try hostNamed(host_b);
    const addr = try addrAt(host_b, 7102);
    const srv = try addr.listen(.{});
    defer srv.close();
    const was = fiber.setHost(from);
    defer _ = fiber.setHost(was);

    for ([_][2]fiber.simnet.Host{ .{ from, to }, .{ to, from } }) |link| {
        try sim.cut(link[0], link[1]);
        defer sim.heal(link[0], link[1]);
        try testing.expectError(error.TimedOut, addr.connect(.{}));
        // Nobody listens there, and the refusal does not arrive.
        try testing.expectError(
            error.TimedOut,
            (try addrAt(host_b, 7103)).connect(.{}),
        );
    }
    const c = try addr.connect(.{});
    c.close();
    // The machine reaches itself whatever is cut.
    try sim.cut(from, to);
    defer sim.heal(from, to);
    _ = fiber.setHost(to);
    const self_conn = try addr.connect(.{});
    self_conn.close();
}

const Spawned = struct {
    host: fiber.simnet.Host = 0,

    fn run(self: *Spawned) anyerror!void {
        self.host = fiber.currentFiber().host;
    }
};

test "simnet: a slow link delivers later, and in order" {
    const sim = fiber.simNet() orelse return error.SkipZigTest;
    const pair = try Pair.open(7110);
    defer pair.close();
    defer sim.undelayAll();
    const run = fiber.runtime().simState().?;

    // One direction: a to b is slow, b to a is not.
    try sim.delay(pair.host_a, pair.host_b, 300);
    const began = run.elapsedMs();
    try pair.a.writeAll("hello");
    try pair.b.writeAll("world");
    var buf: [5]u8 = undefined;
    try pair.a.readAll(&buf);
    try testing.expectEqualStrings("world", &buf);
    try testing.expect(run.elapsedMs() - began < 100);

    try pair.b.readAll(&buf);
    try testing.expectEqualStrings("hello", &buf);
    try testing.expect(run.elapsedMs() - began >= 300);

    // What is sent once the link is fast again waits its turn. From
    // before the writes: each may take a millisecond of its own.
    const sent = run.elapsedMs();
    try pair.a.writeAll("first");
    try sim.delay(pair.host_a, pair.host_b, 0);
    try pair.a.writeAll("after");
    try pair.b.readAll(&buf);
    try testing.expectEqualStrings("first", &buf);
    try pair.b.readAll(&buf);
    try testing.expectEqualStrings("after", &buf);
    try testing.expect(run.elapsedMs() - sent >= 300);
}

/// A read under an idle limit, on a fiber of its own.
const LimitedRead = struct {
    stream: net.Stream,
    idle_ms: u64,
    result: anyerror!usize = 0,

    fn run(self: *LimitedRead) anyerror!void {
        var buf: [8]u8 = undefined;
        self.result = net.submit(.read, .{
            .stream = self.stream,
            .buf = &buf,
            .idle_ms = self.idle_ms,
        });
    }
};

test "simnet: a read's idle limit ends a connection that is too late" {
    const sim = fiber.simNet() orelse return error.SkipZigTest;
    const run = fiber.runtime().simState().?;
    defer sim.undelayAll();
    defer sim.healAll();
    var buf: [5]u8 = undefined;

    // Bytes 300 ms away arrive within a limit of 500 ms: time alone
    // brings them, so the read sleeps and arms no limit.
    const slow = try Pair.open(7115);
    defer slow.close();
    try sim.delay(slow.host_a, slow.host_b, 300);
    try slow.a.writeAll("hello");
    try testing.expectEqual(5, try net.submit(.read, .{
        .stream = slow.b,
        .buf = &buf,
        .idle_ms = 500,
    }));

    // They do not within 100 ms: the read parks under the limit, and
    // the connection is over for both.
    try slow.a.writeAll("again");
    var began = run.elapsedMs();
    try testing.expectError(error.Timeout, net.submit(.read, .{
        .stream = slow.b,
        .buf = &buf,
        .idle_ms = 100,
    }));
    try testing.expect(run.elapsedMs() - began >= 100);
    try testing.expect(run.elapsedMs() - began < 300);
    try testing.expectError(error.EOF, slow.b.read(&buf));
    try testing.expectError(error.BrokenPipe, slow.b.writeAll("x"));
    try testing.expectError(error.EOF, slow.a.read(&buf));

    // A reset while the bytes are on their way is the reset, at
    // once, and not the limit a second later.
    const late = try Pair.open(7118);
    defer late.close();
    try sim.delay(late.host_a, late.host_b, 5000);
    try late.a.writeAll("hello");
    var reading: LimitedRead = .{ .stream = late.b, .idle_ms = 1000 };
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, LimitedRead.run, .{&reading});
    fiber.sleepMs(100);
    began = run.elapsedMs();
    sim.reset(late.host_a, late.host_b);
    for (group.wait()) |r| try r;
    try testing.expectError(error.ConnectionResetByPeer, reading.result);
    try testing.expect(run.elapsedMs() - began < 100);

    // Across a cut link nothing arrives at all.
    const cut = try Pair.open(7116);
    defer cut.close();
    try sim.cut(cut.host_a, cut.host_b);
    try cut.a.writeAll("hello");
    began = run.elapsedMs();
    try testing.expectError(error.Timeout, net.submit(.read, .{
        .stream = cut.b,
        .buf = &buf,
        .idle_ms = 200,
    }));
    try testing.expect(run.elapsedMs() - began >= 200);
    try testing.expect(run.elapsedMs() - began < 400);
}

test "simnet: a connect with a limit waits that long for a cut link" {
    const sim = fiber.simNet() orelse return error.SkipZigTest;
    const run = fiber.runtime().simState().?;
    const from = try hostNamed(host_a);
    const to = try hostNamed(host_b);
    const addr = try addrAt(host_b, 7117);
    const srv = try addr.listen(.{});
    defer srv.close();
    const was = fiber.setHost(from);
    defer _ = fiber.setHost(was);
    try sim.cut(from, to);
    defer sim.heal(from, to);

    // Shorter and longer than the second a connect without one waits.
    for ([_]u64{ 250, 2500 }) |limit_ms| {
        const began = run.elapsedMs();
        try testing.expectError(
            error.Timeout,
            addr.connect(.{ .timeout_ms = limit_ms }),
        );
        const took_ms = run.elapsedMs() - began;
        try testing.expect(took_ms >= limit_ms);
        try testing.expect(took_ms < limit_ms + 100);
    }
}

const Resetting = struct {
    stream: net.Stream,
    failed: bool = false,

    fn run(self: *Resetting) anyerror!void {
        var buf: [8]u8 = undefined;
        try testing.expectError(
            error.ConnectionResetByPeer,
            self.stream.read(&buf),
        );
        self.failed = true;
    }
};

test "simnet: a reset fails both ends and loses what was in flight" {
    const sim = fiber.simNet() orelse return error.SkipZigTest;
    const pair = try Pair.open(7111);
    defer pair.close();

    try pair.a.writeAll("hello");
    var parked: Resetting = .{ .stream = pair.a };
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, Resetting.run, .{&parked});
    fiber.sleepMs(100);
    try testing.expect(!parked.failed);

    sim.reset(pair.host_b, pair.host_a);
    for (group.wait()) |r| try r;
    try testing.expect(parked.failed);
    var buf: [5]u8 = undefined;
    try testing.expectError(error.ConnectionResetByPeer, pair.b.read(&buf));
    try testing.expectError(error.BrokenPipe, pair.a.write("x"));
    try testing.expectError(error.BrokenPipe, pair.b.write("x"));

    // The machines still reach each other.
    const again = try Pair.open(7112);
    defer again.close();
    try again.a.writeAll("hello");
    try again.b.readAll(&buf);
    try testing.expectEqualStrings("hello", &buf);
}

test "simnet: a spawned fiber is on its spawner's machine" {
    const from = try hostNamed(host_a);
    const was = fiber.setHost(from);
    var spawned: Spawned = .{};
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, Spawned.run, .{&spawned});
    _ = fiber.setHost(was);
    for (group.wait()) |r| try r;
    try testing.expectEqual(from, spawned.host);
    try testing.expectEqual(was, fiber.currentFiber().host);
}
