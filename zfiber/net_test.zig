// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const builtin = @import("builtin");
const fiber = @import("zfiber");
const utils = @import("utils");
const testing = std.testing;

const net = fiber.net;
const Group = fiber.Group(anyerror!void);

const loopback: std.Io.net.IpAddress = .{ .ip4 = std.Io.net.Ip4Address.loopback(0) };

test "net.tcp: raw writeAll/readAll echo" {
    const laddr: fiber.net.IpAddress = .{ .inner = loopback };
    var server = try laddr.listen(.{ .reuse_address = true });
    defer server.close();

    const ServerCtx = struct {
        server: *fiber.net.Server,
        fn run(c: *@This()) void {
            const conn = c.server.accept(.{}) catch return;
            defer conn.close();
            var buf: [5]u8 = undefined;
            conn.readAll(&buf) catch return;
            conn.writeAll(&buf) catch return;
        }
    };
    const ClientCtx = struct {
        addr: fiber.net.IpAddress,
        ok: *bool,
        fn run(c: *@This()) void {
            const conn = c.addr.connect(.{}) catch return;
            defer conn.close();
            conn.writeAll("HELLO") catch return;
            var buf: [5]u8 = undefined;
            conn.readAll(&buf) catch return;
            c.ok.* = std.mem.eql(u8, "HELLO", &buf);
        }
    };

    var ok = false;
    var sctx = ServerCtx{ .server = &server };
    var cctx = ClientCtx{ .addr = .{ .inner = server.bound_addr }, .ok = &ok };
    var sh = try fiber.spawn(.{}, ServerCtx.run, .{&sctx});
    var ch = try fiber.spawn(.{}, ClientCtx.run, .{&cctx});
    ch.join();
    sh.join();

    try std.testing.expect(ok);
}

test "net.tcp: reader/writer std.Io adapter round-trips a length-prefixed frame" {
    const laddr: fiber.net.IpAddress = .{ .inner = loopback };
    var server = try laddr.listen(.{ .reuse_address = true });
    defer server.close();

    const ServerCtx = struct {
        server: *fiber.net.Server,
        got: *[5]u8,
        ok: *bool,
        fn run(c: *@This()) void {
            const conn = c.server.accept(.{}) catch return;
            defer conn.close();
            var rbuf: [64]u8 = undefined;
            var r = conn.reader(&rbuf);
            const ri = &r.interface;
            var hdr: [4]u8 = undefined;
            ri.readSliceAll(&hdr) catch return;
            const len = std.mem.readInt(u32, &hdr, .little);
            if (len != 5) return;
            ri.readSliceAll(c.got) catch return;
            c.ok.* = true;
        }
    };
    const ClientCtx = struct {
        addr: fiber.net.IpAddress,
        fn run(c: *@This()) void {
            const conn = c.addr.connect(.{}) catch return;
            defer conn.close();
            var wbuf: [64]u8 = undefined;
            var wtr = conn.writer(&wbuf);
            const wi = &wtr.interface;
            var hdr: [4]u8 = undefined;
            std.mem.writeInt(u32, &hdr, 5, .little);
            wi.writeAll(&hdr) catch return;
            wi.writeAll("world") catch return;
            wi.flush() catch return;
        }
    };

    var got: [5]u8 = undefined;
    var ok = false;
    var sctx = ServerCtx{ .server = &server, .got = &got, .ok = &ok };
    var cctx = ClientCtx{ .addr = .{ .inner = server.bound_addr } };
    var sh = try fiber.spawn(.{}, ServerCtx.run, .{&sctx});
    var ch = try fiber.spawn(.{}, ClientCtx.run, .{&cctx});
    ch.join();
    sh.join();

    try std.testing.expect(ok);
    try std.testing.expectEqualStrings("world", &got);
}

test "net.tcp: reader adapter takeDelimiterInclusive (internal-buffer fill path)" {
    const laddr: fiber.net.IpAddress = .{ .inner = loopback };
    var server = try laddr.listen(.{ .reuse_address = true });
    defer server.close();

    const ServerCtx = struct {
        server: *fiber.net.Server,
        line1: *[9]u8,
        line2: *[9]u8,
        ok: *bool,
        fn run(c: *@This()) void {
            const conn = c.server.accept(.{}) catch return;
            defer conn.close();
            var rbuf: [64]u8 = undefined;
            var r = conn.reader(&rbuf);
            const ri = &r.interface;
            const l1 = ri.takeDelimiterInclusive('\n') catch return;
            const l2 = ri.takeDelimiterInclusive('\n') catch return;
            if (l1.len != 9 or l2.len != 9) return;
            @memcpy(c.line1, l1);
            @memcpy(c.line2, l2);
            c.ok.* = true;
        }
    };
    const ClientCtx = struct {
        addr: fiber.net.IpAddress,
        fn run(c: *@This()) void {
            const conn = c.addr.connect(.{}) catch return;
            defer conn.close();
            conn.writeAll("line one\nline two\n") catch return;
        }
    };

    var line1: [9]u8 = undefined;
    var line2: [9]u8 = undefined;
    var ok = false;
    var sctx = ServerCtx{ .server = &server, .line1 = &line1, .line2 = &line2, .ok = &ok };
    var cctx = ClientCtx{ .addr = .{ .inner = server.bound_addr } };
    var sh = try fiber.spawn(.{}, ServerCtx.run, .{&sctx});
    var ch = try fiber.spawn(.{}, ClientCtx.run, .{&cctx});
    ch.join();
    sh.join();

    try std.testing.expect(ok);
    try std.testing.expectEqualStrings("line one\n", &line1);
    try std.testing.expectEqualStrings("line two\n", &line2);
}

test "net.IpAddress: parseIpAndPort" {
    const a = try fiber.net.IpAddress.parseIpAndPort("127.0.0.1:5432");
    try std.testing.expectEqual(@as(u16, 5432), a.inner.ip4.port);
    try std.testing.expectEqualSlices(u8, &.{ 127, 0, 0, 1 }, &a.inner.ip4.bytes);
}

test "net.tcp: echo server with multiple concurrent clients" {
    const N = 8;
    const laddr: fiber.net.IpAddress = .{ .inner = loopback };
    var server = try laddr.listen(.{ .reuse_address = true, .backlog = 64 });
    defer server.close();

    const EchoCtx = struct { stream: fiber.net.Stream };
    var echo_ctxs: [N]EchoCtx = undefined;

    const ClientCtx = struct { addr: fiber.net.IpAddress, id: u8, ok: *u32 };
    var oks: [N]u32 = @splat(0);
    var client_ctxs: [N]ClientCtx = undefined;

    const Echo = struct {
        fn run(c: *EchoCtx) void {
            var buf: [16]u8 = undefined;
            const n = c.stream.read(&buf) catch return;
            c.stream.writeAll(buf[0..n]) catch return;
            c.stream.close();
        }
    };
    const Client = struct {
        fn run(c: *ClientCtx) void {
            const stream = c.addr.connect(.{}) catch return;
            defer stream.close();
            var sent: [16]u8 = @splat(0);
            const msg = std.fmt.bufPrint(&sent, "hello-{d:0>3}", .{c.id}) catch unreachable;
            stream.writeAll(msg) catch return;
            var recv: [16]u8 = undefined;
            const n = stream.read(&recv) catch return;
            if (n == msg.len and std.mem.eql(u8, msg, recv[0..n])) c.ok.* = 1;
        }
    };

    var echo_group: fiber.Group(void) = .init(std.testing.allocator);
    defer echo_group.deinit();
    try echo_group.ensureTotalCapacity(N);

    const AcceptorCtx = struct {
        server: *fiber.net.Server,
        target: usize,
        echo_ctxs: []EchoCtx,
        echo_group: *fiber.Group(void),
        fn run(c: *@This()) void {
            for (0..c.target) |i| {
                c.echo_ctxs[i].stream = c.server.accept(.{}) catch unreachable;
                c.echo_group.spawn(.{}, Echo.run, .{&c.echo_ctxs[i]}) catch unreachable;
            }
        }
    };
    var acceptor_ctx: AcceptorCtx = .{
        .server = &server,
        .target = N,
        .echo_ctxs = &echo_ctxs,
        .echo_group = &echo_group,
    };

    var clients: fiber.Group(void) = .init(std.testing.allocator);
    defer clients.deinit();
    try clients.ensureTotalCapacity(N);

    var acceptor_handle = try fiber.spawn(.{}, AcceptorCtx.run, .{&acceptor_ctx});
    for (&client_ctxs, &oks, 0..) |*c, *ok, i| {
        c.* = .{ .addr = .{ .inner = server.bound_addr }, .id = @intCast(i), .ok = ok };
        try clients.spawn(.{}, Client.run, .{c});
    }
    clients.wait();
    acceptor_handle.join();
    echo_group.wait();

    for (oks) |ok| try std.testing.expectEqual(@as(u32, 1), ok);
}

test "net.tcp: large payload echo (256 KiB)" {
    const N = 256 * 1024;
    const laddr: fiber.net.IpAddress = .{ .inner = loopback };
    var server = try laddr.listen(.{ .reuse_address = true });
    defer server.close();

    const ServerCtx = struct {
        server: *fiber.net.Server,
        buf: []u8,
        fn run(c: *@This()) void {
            const conn = c.server.accept(.{}) catch return;
            defer conn.close();
            conn.readAll(c.buf) catch return;
            conn.writeAll(c.buf) catch return;
        }
    };
    const ClientCtx = struct {
        addr: fiber.net.IpAddress,
        send: []const u8,
        recv: []u8,
        ok: *bool,
        fn run(c: *@This()) void {
            const conn = c.addr.connect(.{}) catch return;
            defer conn.close();
            // writeAll and readAll run concurrently with the server's, so the
            // socket buffers never deadlock on a payload larger than one.
            conn.writeAll(c.send) catch return;
            conn.readAll(c.recv) catch return;
            c.ok.* = std.mem.eql(u8, c.send, c.recv);
        }
    };

    const send = try std.testing.allocator.alloc(u8, N);
    defer std.testing.allocator.free(send);
    for (send, 0..) |*b, i| b.* = @truncate(i *% 2654435761);
    const srv_buf = try std.testing.allocator.alloc(u8, N);
    defer std.testing.allocator.free(srv_buf);
    const recv = try std.testing.allocator.alloc(u8, N);
    defer std.testing.allocator.free(recv);

    var ok = false;
    var sctx = ServerCtx{ .server = &server, .buf = srv_buf };
    var cctx = ClientCtx{ .addr = .{ .inner = server.bound_addr }, .send = send, .recv = recv, .ok = &ok };
    var sh = try fiber.spawn(.{}, ServerCtx.run, .{&sctx});
    var ch = try fiber.spawn(.{}, ClientCtx.run, .{&cctx});
    ch.join();
    sh.join();
    try std.testing.expect(ok);
}

test "net.tcp: reader/writer adapter streams several frames over one connection" {
    const laddr: fiber.net.IpAddress = .{ .inner = loopback };
    var server = try laddr.listen(.{ .reuse_address = true });
    defer server.close();

    const ServerCtx = struct {
        server: *fiber.net.Server,
        count: *u32,
        fn run(c: *@This()) void {
            const conn = c.server.accept(.{}) catch return;
            defer conn.close();
            var rbuf: [256]u8 = undefined;
            var r = conn.reader(&rbuf);
            const ri = &r.interface;
            var i: u32 = 0;
            while (i < 5) : (i += 1) {
                var hdr: [4]u8 = undefined;
                ri.readSliceAll(&hdr) catch return;
                const len = std.mem.readInt(u32, &hdr, .little);
                if (len > 64) return;
                var payload: [64]u8 = undefined;
                ri.readSliceAll(payload[0..len]) catch return;
                var expect: [64]u8 = undefined;
                const e = std.fmt.bufPrint(&expect, "frame-{d}", .{i}) catch return;
                if (!std.mem.eql(u8, e, payload[0..len])) return;
            }
            c.count.* = i;
        }
    };
    const ClientCtx = struct {
        addr: fiber.net.IpAddress,
        fn run(c: *@This()) void {
            const conn = c.addr.connect(.{}) catch return;
            defer conn.close();
            var wbuf: [256]u8 = undefined;
            var w = conn.writer(&wbuf);
            const wi = &w.interface;
            var i: u32 = 0;
            while (i < 5) : (i += 1) {
                var payload: [64]u8 = undefined;
                const p = std.fmt.bufPrint(&payload, "frame-{d}", .{i}) catch return;
                var hdr: [4]u8 = undefined;
                std.mem.writeInt(u32, &hdr, @intCast(p.len), .little);
                wi.writeAll(&hdr) catch return;
                wi.writeAll(p) catch return;
            }
            wi.flush() catch return;
        }
    };

    var count: u32 = 0;
    var sctx = ServerCtx{ .server = &server, .count = &count };
    var cctx = ClientCtx{ .addr = .{ .inner = server.bound_addr } };
    var sh = try fiber.spawn(.{}, ServerCtx.run, .{&sctx});
    var ch = try fiber.spawn(.{}, ClientCtx.run, .{&cctx});
    ch.join();
    sh.join();
    try std.testing.expectEqual(@as(u32, 5), count);
}

test "net.tcp: shutdown(send) makes the peer observe end-of-stream" {
    const laddr: fiber.net.IpAddress = .{ .inner = loopback };
    var server = try laddr.listen(.{ .reuse_address = true });
    defer server.close();

    const ServerCtx = struct {
        server: *fiber.net.Server,
        fn run(c: *@This()) void {
            const conn = c.server.accept(.{}) catch return;
            defer conn.close();
            conn.writeAll("bye") catch return;
            conn.shutdown(.send) catch return;
            // Keep the connection open (we can still receive) until the client
            // is done, so it observes a clean FIN rather than a reset.
            var b: [1]u8 = undefined;
            _ = conn.read(&b) catch {};
        }
    };
    const ClientCtx = struct {
        addr: fiber.net.IpAddress,
        data_ok: *bool,
        got_eof: *bool,
        fn run(c: *@This()) void {
            const conn = c.addr.connect(.{}) catch return;
            defer conn.close();
            var buf: [3]u8 = undefined;
            conn.readAll(&buf) catch return;
            c.data_ok.* = std.mem.eql(u8, "bye", &buf);
            var one: [1]u8 = undefined;
            const r = conn.read(&one);
            c.got_eof.* = if (r) |n| (n == 0) else |e| (e == error.EOF);
        }
    };

    var data_ok = false;
    var got_eof = false;
    var sctx = ServerCtx{ .server = &server };
    var cctx = ClientCtx{ .addr = .{ .inner = server.bound_addr }, .data_ok = &data_ok, .got_eof = &got_eof };
    var sh = try fiber.spawn(.{}, ServerCtx.run, .{&sctx});
    var ch = try fiber.spawn(.{}, ClientCtx.run, .{&cctx});
    ch.join();
    sh.join();
    try std.testing.expect(data_ok);
    try std.testing.expect(got_eof);
}

test "net.tcp: connect to an unused port fails" {
    // Claim a free ephemeral port, then close it; a connect there should be
    // refused (no listener).
    const laddr: fiber.net.IpAddress = .{ .inner = loopback };
    var server = try laddr.listen(.{ .reuse_address = true });
    const dead: fiber.net.IpAddress = .{ .inner = server.bound_addr };
    server.close();

    const Ctx = struct {
        addr: fiber.net.IpAddress,
        connected: *bool,
        fn run(c: *@This()) void {
            if (c.addr.connect(.{})) |s| {
                c.connected.* = true;
                s.close();
            } else |_| {}
        }
    };
    var connected = false;
    var ctx = Ctx{ .addr = dead, .connected = &connected };
    var h = try fiber.spawn(.{}, Ctx.run, .{&ctx});
    h.join();
    try std.testing.expect(!connected);
}

test "net: parseEndpoint splits scheme/host/port" {
    // Scheme decides TLS and the default port.
    const b2 = try fiber.net.parseEndpoint("https://s3.us-east-005.backblazeb2.com");
    try testing.expectEqualStrings("s3.us-east-005.backblazeb2.com", b2.host);
    try testing.expectEqual(@as(u16, 443), b2.port);
    try testing.expect(b2.tls);

    const seaweed = try fiber.net.parseEndpoint("http://127.0.0.1:8333");
    try testing.expectEqualStrings("127.0.0.1", seaweed.host);
    try testing.expectEqual(@as(u16, 8333), seaweed.port);
    try testing.expect(!seaweed.tls);

    // Explicit port on https; bracketed IPv6 with and without port.
    const alt = try fiber.net.parseEndpoint("https://minio.internal:9000");
    try testing.expectEqual(@as(u16, 9000), alt.port);
    const v6 = try fiber.net.parseEndpoint("http://[::1]:8333");
    try testing.expectEqualStrings("::1", v6.host);
    try testing.expectEqual(@as(u16, 8333), v6.port);
    const v6d = try fiber.net.parseEndpoint("http://[fe80::1]");
    try testing.expectEqualStrings("fe80::1", v6d.host);
    try testing.expectEqual(@as(u16, 80), v6d.port);

    // The scheme is required (it carries the TLS decision); garbage rejects.
    try testing.expectError(error.BadEndpoint, fiber.net.parseEndpoint("127.0.0.1:8333"));
    try testing.expectError(error.BadEndpoint, fiber.net.parseEndpoint("https://"));
    try testing.expectError(error.BadEndpoint, fiber.net.parseEndpoint("http://host:notaport"));
    try testing.expectError(error.BadEndpoint, fiber.net.parseEndpoint("http://[::1"));
}

fn nowMs() i64 {
    return utils.timestampNow(.monotonic, .millis);
}

fn listenLoopback() !net.Server {
    const laddr: net.IpAddress = .{ .inner = loopback };
    return laddr.listen(.{ .reuse_address = true });
}

fn dialServer(server: *const net.Server) !net.Stream {
    const addr: net.IpAddress = .{ .inner = server.bound_addr };
    return addr.connect(.{});
}

/// Takes a connection, sends nothing, and reads until it ends.
fn silentPeer(server: *net.Server, saw_end: *bool) anyerror!void {
    const conn = try server.accept(.{});
    defer conn.close();
    var buf: [64]u8 = undefined;
    while (true) {
        const n = conn.read(&buf) catch break;
        if (n == 0) break;
    }
    saw_end.* = true;
}

test "net.tcp: a read past its idle limit fails and ends the connection" {
    var server = try listenLoopback();
    defer server.close();
    var saw_end = false;
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, silentPeer, .{ &server, &saw_end });

    const conn = try dialServer(&server);
    defer conn.close();
    var buf: [64]u8 = undefined;
    var reader = conn.reader(&buf);
    reader.idle_ms = 100;
    const start_ms = nowMs();
    try testing.expectError(error.ReadFailed, reader.interface.takeByte());
    const took_ms = nowMs() - start_ms;
    try testing.expect(reader.timed_out);
    try testing.expect(took_ms >= 95);
    try testing.expect(took_ms < 5000);

    // The socket was shut down, not closed: the peer reads the end
    // while the client still holds the connection.
    for (group.wait()) |r| try r;
    try testing.expect(saw_end);
}

test "net.tcp: a TLS handshake nothing answers fails at its limit" {
    // The handshake draws from the OS's randomness, not the run's:
    // real sockets only.
    if (fiber.simNet() != null) return error.SkipZigTest;

    var server = try listenLoopback();
    defer server.close();
    var saw_end = false;
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, silentPeer, .{ &server, &saw_end });

    var ca_bundle: std.crypto.Certificate.Bundle = .empty;
    defer ca_bundle.deinit(testing.allocator);
    var ca_lock: std.Io.RwLock = .init;
    const start_ms = nowMs();
    try testing.expectError(error.Timeout, net.Conn.connect(
        testing.allocator,
        .{ .inner = server.bound_addr },
        .{
            .tls = .{
                .host = "silent.test",
                .ca_bundle = &ca_bundle,
                .ca_lock = &ca_lock,
            },
            .idle_ms = 100,
        },
    ));
    const took_ms = nowMs() - start_ms;
    try testing.expect(took_ms >= 95);
    try testing.expect(took_ms < 5000);

    // The peer got the hello and then the end: nothing is left open.
    for (group.wait()) |r| try r;
    try testing.expect(saw_end);
}

/// Sends `count` bytes, one every `every_ms`.
fn slowPeer(server: *net.Server, count: usize, every_ms: u64) anyerror!void {
    const conn = try server.accept(.{});
    defer conn.close();
    for (0..count) |_| {
        fiber.sleepMs(every_ms);
        try conn.writeAll("z");
    }
}

test "net.tcp: a peer slower in all than the idle limit is read to the end" {
    var server = try listenLoopback();
    defer server.close();
    var group = Group.init(testing.allocator);
    defer group.deinit();
    // 600 ms of bytes under a limit of 400 ms: the limit is on one
    // read, not on the connection.
    try group.spawn(.{}, slowPeer, .{ &server, 30, 20 });

    const conn = try dialServer(&server);
    defer conn.close();
    var buf: [64]u8 = undefined;
    var reader = conn.reader(&buf);
    reader.idle_ms = 400;
    for (0..30) |_| {
        try testing.expectEqual('z', try reader.interface.takeByte());
    }
    try testing.expect(!reader.timed_out);
    try testing.expectError(
        error.EndOfStream,
        reader.interface.takeByte(),
    );
    try testing.expect(!reader.timed_out);
    for (group.wait()) |r| try r;
}

test "net.tcp: a read without a limit waits for a late byte" {
    var server = try listenLoopback();
    defer server.close();
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, slowPeer, .{ &server, 1, 300 });

    const conn = try dialServer(&server);
    defer conn.close();
    var buf: [64]u8 = undefined;
    var reader = conn.reader(&buf);
    try testing.expectEqual('z', try reader.interface.takeByte());
    for (group.wait()) |r| try r;
}

/// Takes a connection and reads nothing from it until `done`.
fn deafPeer(server: *net.Server, done: *bool) anyerror!void {
    const conn = try server.accept(.{});
    defer conn.close();
    while (!done.*) fiber.sleepMs(10);
}

test "net.tcp: a write past its idle limit fails once nothing takes it" {
    var server = try listenLoopback();
    defer server.close();
    var done = false;
    var group = Group.init(testing.allocator);
    defer group.deinit();
    try group.spawn(.{}, deafPeer, .{ &server, &done });
    defer done = true;

    const conn = try dialServer(&server);
    defer conn.close();
    var buf: [64]u8 = undefined;
    var writer = conn.writer(&buf);
    writer.idle_ms = 100;
    // The kernel takes megabytes on loopback before a write waits, the
    // simulated network 64 KiB. However large its buffers are set,
    // they are full well within the half minute.
    const chunk = try testing.allocator.alloc(u8, 256 << 10);
    defer testing.allocator.free(chunk);
    @memset(chunk, 'w');
    const start_ms = nowMs();
    const failed = while (nowMs() - start_ms < 30_000) {
        writer.interface.writeAll(chunk) catch break true;
    } else false;
    done = true;
    try testing.expect(failed);
    try testing.expect(writer.timed_out);
    for (group.wait()) |r| try r;
}

/// Dials `server`, which takes no connection, until its queue is
/// full and a dial runs into its limit. How long that one took.
fn dialUntilTimeout(
    server: *net.Server,
    held: *std.ArrayList(net.Stream),
) !i64 {
    const addr: net.IpAddress = .{ .inner = server.bound_addr };
    for (0..8) |_| {
        const start_ms = nowMs();
        const conn = addr.connect(.{ .timeout_ms = 200 }) catch |err| {
            try testing.expectEqual(error.Timeout, err);
            return nowMs() - start_ms;
        };
        try held.append(testing.allocator, conn);
    }
    return error.TestExpectedError;
}

test "net.tcp: a connect nothing answers fails at its limit" {
    // Linux drops the SYN of a connect once the listener's queue is
    // full, and ends a dial whose socket is shut down. The simulated
    // network's own test cuts the link.
    if (fiber.simNet() != null) return error.SkipZigTest;
    if (builtin.os.tag != .linux) return error.SkipZigTest;

    const laddr: net.IpAddress = .{ .inner = loopback };
    var server = try laddr.listen(.{ .reuse_address = true, .backlog = 1 });
    defer server.close();
    var held: std.ArrayList(net.Stream) = .empty;
    defer {
        for (held.items) |conn| conn.close();
        held.deinit(testing.allocator);
    }
    const took_ms = try dialUntilTimeout(&server, &held);
    try testing.expect(took_ms >= 195);
    try testing.expect(took_ms < 5000);
}
