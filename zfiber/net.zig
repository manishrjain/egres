// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! TCP networking that cooperatively parks the calling fiber on libxev
//! completions. The public surface mirrors `zio.net` so the rest of the
//! codebase migrates by swapping `zio.net` → `fiber.net`:
//!
//!   - `IpAddress.parseIpAndPort` / `.listen(opts)` / `.connect(opts)`
//!   - `Server.accept(opts)` / `.shutdown` / `.close`
//!   - `Stream.read` / `.readAll` / `.write` / `.writeAll` / `.shutdown`
//!     / `.close`, plus the buffered `reader(buf)` / `writer(buf)`
//!     adapters that expose a `std.Io.Reader` / `std.Io.Writer`
//!     (`interface`) — this is what the pgwire and zdb protocol stacks
//!     are written against.
//!
//! Every socket operation is one `Op` handed to `submit`, as file
//! operations are in `fs.zig`: one function sees them all, and under a
//! sim it hands every op to `simnet.zig` instead of the kernel.
//!
//! Unlike zio, the read/write methods take no timeout argument. A
//! connection that must not wait for ever on a silent peer is given a
//! limit on how long one op may move nothing (`IdleLimit`), which ends
//! the connection: `Conn.Options.idle_ms`, or `idle_ms` on a `Reader`
//! and a `Writer`.
//! The Reader/Writer adapters do single-buffer socket reads/writes rather
//! than vectored I/O (libxev's TCP watcher takes one buffer per op); the
//! `std.Io.Writer` buffer coalesces small writes so framed sends still go
//! out in one syscall on flush.

const std = @import("std");
const builtin = @import("builtin");
const posix = std.posix;
const xev = @import("xev");
const _fb = @import("fiber.zig");
const _rt = @import("runtime.zig");
const _fsops = @import("fsops.zig");
const _dl = @import("deadlines.zig");
const logEvery = @import("utils").logEvery;
const _context = @import("utils").context;
const String = @import("utils").String;

const net_log = std.log.scoped(.net);

const Fiber = _fb.Fiber;
const Sionet = std.Io.net;

/// Put a socket fd into non-blocking mode. `std.Io.net`'s listen socket is
/// blocking, but libxev drives readiness-based backends (epoll/kqueue/iocp)
/// which require non-blocking fds — `xev.TCP.init` sets this itself, so we
/// must match for the std.Io-created listen fd. io_uring tolerates blocking
/// fds, so it's a harmless no-op effect there (still issued, so this path is
/// exercised on the io_uring build).
fn setNonBlocking(fd: Sionet.Socket.Handle) !void {
    if (builtin.os.tag == .windows) {
        const ws2 = std.os.windows.ws2_32;
        var mode: c_ulong = 1;
        if (ws2.ioctlsocket(fd, ws2.FIONBIO, &mode) != 0) return error.SetNonBlockingFailed;
        return;
    }
    // `std.posix.fcntl` is stripped in this build; use the system fcntl +
    // `posix.errno` (correct here because system fcntl returns -1 on error,
    // unlike raw `std.os.linux.*`).
    const cur = posix.system.fcntl(fd, posix.F.GETFL, @as(u32, 0));
    switch (posix.errno(cur)) {
        .SUCCESS => {},
        else => return error.SetNonBlockingFailed,
    }
    var o: posix.O = @bitCast(@as(u32, @intCast(cur)));
    o.NONBLOCK = true;
    switch (posix.errno(posix.system.fcntl(fd, posix.F.SETFL, @as(u32, @bitCast(o))))) {
        .SUCCESS => {},
        else => return error.SetNonBlockingFailed,
    }
}

/// Direction passed to `shutdown`.
pub const ShutdownHow = std.Io.net.ShutdownHow;

// Socket close/shutdown go through `std.Io.net` (portable — e.g. closesocket
// on Windows) on the pool's blocking io. A minimal `Stream` carries just the
// handle; `address` is never read by close/shutdown.
fn socketClose(fd: Sionet.Socket.Handle) void {
    var s: Sionet.Stream = .{ .socket = .{ .handle = fd, .address = undefined } };
    s.close(_fsops.io());
}

fn socketShutdown(fd: Sionet.Socket.Handle, how: ShutdownHow) !void {
    var s: Sionet.Stream = .{ .socket = .{ .handle = fd, .address = undefined } };
    return s.shutdown(_fsops.io(), how);
}

// ───────────────────────── Op / submit ─────────────────────────

/// Every socket operation there is, with its arguments; `submit` runs
/// it.
pub const Op = union(enum) {
    listen: Listen,
    connect: Connect,
    accept: Server,
    read: Read,
    write: Write,
    shutdown: Shutdown,
    close: Stream,
    close_server: Server,

    pub const Tag = std.meta.Tag(Op);

    /// The payload of one `Op`: what `submit(tag, ...)` takes.
    pub fn Args(comptime tag: Tag) type {
        return @FieldType(Op, @tagName(tag));
    }

    pub const Listen = struct {
        addr: IpAddress,
        options: IpAddress.ListenOptions,
    };
    pub const Connect = struct {
        addr: IpAddress,
        /// `IpAddress.ConnectOptions.timeout_ms`.
        timeout_ms: ?u64 = null,
    };
    /// `idle_ms` is how long the op may move no byte before its
    /// stream is ended under it (`IdleLimit`); null is no limit. The
    /// stream has one owner while an op with a limit runs.
    pub const Read = struct {
        stream: Stream,
        buf: []u8,
        idle_ms: ?u64 = null,
    };
    pub const Write = struct {
        stream: Stream,
        data: String,
        idle_ms: ?u64 = null,
    };
    pub const Shutdown = struct { stream: Stream, how: ShutdownHow };
};

/// What `submit(tag, ...)` returns. Any error, as `fs.Result`: the
/// kernel's arrive under std's and libxev's names, the simulated
/// network's under its own.
pub fn Result(comptime tag: Op.Tag) type {
    return switch (tag) {
        .listen => anyerror!Server,
        .connect, .accept => anyerror!Stream,
        .read, .write => anyerror!usize,
        .shutdown => anyerror!void,
        .close, .close_server => void,
    };
}

/// The one door: runs `tag` with `args` and returns its result. Must be
/// called on a fiber: connect, accept, read and write park.
pub fn submit(comptime tag: Op.Tag, args: Op.Args(tag)) Result(tag) {
    if (_rt.simNet()) |net| {
        return net.apply(tag, args);
    }
    switch (tag) {
        .listen => return listenImpl(args),
        .connect => return connectImpl(args),
        .accept => return acceptImpl(args),
        .read => return socketRead(args),
        .write => return socketWrite(args),
        .shutdown => return socketShutdown(args.stream.tcp.fd, args.how),
        .close, .close_server => socketClose(args.tcp.fd),
    }
}

// ───────────────────────── IpAddress ─────────────────────────

/// An endpoint URL split into its parts (see `parseEndpoint`).
pub const Endpoint = struct {
    host: []const u8,
    port: u16,
    tls: bool,
};

/// Parse `http://host[:port]` / `https://host[:port]`. The scheme is
/// required — it carries the TLS decision and the default port (80/443).
/// The host may be a DNS name, an IPv4 literal, or a bracketed IPv6
/// literal (`http://[::1]:8333`). Slices point into `url`.
pub fn parseEndpoint(url: []const u8) error{BadEndpoint}!Endpoint {
    var rest: []const u8 = undefined;
    var tls: bool = undefined;
    if (std.mem.startsWith(u8, url, "http://")) {
        rest = url["http://".len..];
        tls = false;
    } else if (std.mem.startsWith(u8, url, "https://")) {
        rest = url["https://".len..];
        tls = true;
    } else return error.BadEndpoint;

    var host = rest;
    var port: u16 = if (tls) 443 else 80;
    if (rest.len > 0 and rest[0] == '[') {
        const close = std.mem.indexOfScalar(u8, rest, ']') orelse return error.BadEndpoint;
        host = rest[1..close];

        const after = rest[close + 1 ..];
        if (after.len > 0) {
            if (after[0] != ':') return error.BadEndpoint;
            port = std.fmt.parseInt(u16, after[1..], 10) catch return error.BadEndpoint;
        }
    } else if (std.mem.lastIndexOfScalar(u8, rest, ':')) |colon| {
        host = rest[0..colon];
        port = std.fmt.parseInt(u16, rest[colon + 1 ..], 10) catch return error.BadEndpoint;
    }
    if (host.len == 0) return error.BadEndpoint;
    return .{ .host = host, .port = port, .tls = tls };
}

/// Resolve `host` — an IP literal or a DNS name — to a dialable address.
/// Parse-first, so hex-y IPv6 literals are never mistaken for names; DNS
/// otherwise, with the blocking lookup offloaded to the fsops pool — the
/// calling fiber parks, its worker thread keeps running other fibers.
pub fn resolveHost(host: []const u8, port: u16) !IpAddress {
    if (std.Io.net.IpAddress.parse(host, port)) |addr| {
        return .{ .inner = addr };
    } else |_| {}

    return _fsops.run(lookupHost, .{ host, port });
}

/// The blocking half of `resolveHost`: runs on a pool thread.
fn lookupHost(host: []const u8, port: u16) !IpAddress {
    const io = _fsops.io();
    const name = std.Io.net.HostName.init(host) catch return error.BadHostName;
    var results: [16]std.Io.net.HostName.LookupResult = undefined;
    var q = std.Io.Queue(std.Io.net.HostName.LookupResult).init(&results);
    try name.lookup(io, &q, .{ .port = port });
    while (q.getOne(io) catch null) |res| switch (res) {
        .address => |addr| return .{ .inner = addr },
        .canonical_name => {},
    };
    return error.UnknownHostName;
}

// ──────────────────────── Client connection ────────────────────────

/// One client connection: the TCP stream plus its persistent buffered
/// reader/writer — and, under TLS, the session state (handshake done
/// once at connect, reused for the connection's lifetime). Heap-
/// allocated and never moved: the std.Io reader/writer interfaces are
/// address-sensitive. All socket I/O — TLS records included — flows
/// through the fiber Stream (fibers park; worker threads never block).
pub const Conn = struct {
    stream: Stream,
    tls: ?*TlsConn,
    plain_rbuf: [4096]u8,
    plain_wbuf: [4096]u8,
    stream_reader: Stream.Reader,
    stream_writer: Stream.Writer,

    const tls_buf_len = std.crypto.tls.Client.min_buffer_len;

    const TlsConn = struct {
        sock_rbuf: [tls_buf_len]u8,
        sock_wbuf: [tls_buf_len]u8,
        read_buf: [tls_buf_len]u8,
        write_buf: [tls_buf_len]u8,
        // Handshake entropy (240B): a field rather than a fiber-stack
        // local — this struct is heap anyway, and fiber stacks are kept
        // for small scratch only.
        entropy: [std.crypto.tls.Client.Options.entropy_len]u8,
        stream_reader: Stream.Reader,
        stream_writer: Stream.Writer,
        client: std.crypto.tls.Client,
    };

    /// TLS parameters for `connect`. Trust roots are CALLER-owned: the
    /// runtime dials and handshakes, but when to load or refresh a CA
    /// bundle is application policy.
    pub const TlsOptions = struct {
        /// Server name — SNI + certificate verification.
        host: []const u8,
        ca_bundle: *std.crypto.Certificate.Bundle,
        ca_lock: *std.Io.RwLock,
    };

    pub const Options = struct {
        tls: ?TlsOptions = null,
        /// How long the dial, and after it any one read or write, the
        /// handshake's included, may move nothing before the connection
        /// is ended (`IdleLimit`). Null waits for as long as it takes.
        /// The dial is bounded as `ConnectOptions.timeout_ms` says, and
        /// the connection has one owner while an op of it runs.
        idle_ms: ?u64 = null,
    };

    /// Dial `addr` and, when `options.tls` is set, complete the TLS
    /// handshake before returning. `error.Timeout` when the dial or
    /// the handshake ran into `options.idle_ms`.
    pub fn connect(
        a: std.mem.Allocator,
        addr: IpAddress,
        options: Options,
    ) !*Conn {
        const stream = try addr.connect(.{ .timeout_ms = options.idle_ms });
        errdefer stream.close();
        const conn = try a.create(Conn);
        errdefer a.destroy(conn);
        conn.stream = stream;
        conn.tls = null;
        if (options.tls) |opts| {
            const t = try a.create(TlsConn);
            errdefer a.destroy(t);
            t.stream_reader = stream.reader(&t.sock_rbuf);
            t.stream_reader.idle_ms = options.idle_ms;
            t.stream_writer = stream.writer(&t.sock_wbuf);
            t.stream_writer.idle_ms = options.idle_ms;
            const io = _context.g().io;
            io.random(&t.entropy);
            t.client = std.crypto.tls.Client.init(
                &t.stream_reader.interface,
                &t.stream_writer.interface,
                .{
                    .host = .{ .explicit = opts.host },
                    .ca = .{ .bundle = .{
                        .gpa = a,
                        .io = io,
                        .lock = opts.ca_lock,
                        .bundle = opts.ca_bundle,
                    } },
                    .write_buffer = &t.write_buf,
                    .read_buffer = &t.read_buf,
                    .entropy = &t.entropy,
                    .realtime_now = std.Io.Timestamp.now(io, .real),
                },
            ) catch |err| {
                // The limit ended it, as it ends a request later: the
                // caller hears the same of both.
                const timed_out = t.stream_reader.timed_out or
                    t.stream_writer.timed_out;
                if (timed_out) return error.Timeout;

                // A caller's retry loop comes through here each pass.
                logEvery(.warn, 10, "tls handshake with {s} failed: {s}", .{
                    opts.host, @errorName(err),
                });
                return error.TlsHandshakeFailed;
            };
            conn.tls = t;
        } else {
            conn.stream_reader = stream.reader(&conn.plain_rbuf);
            conn.stream_reader.idle_ms = options.idle_ms;
            conn.stream_writer = stream.writer(&conn.plain_wbuf);
            conn.stream_writer.idle_ms = options.idle_ms;
        }
        return conn;
    }

    /// Whether a read or a write ran into `Options.idle_ms`. The
    /// std.Io interfaces say of it only that it failed.
    pub fn timedOut(self: *const Conn) bool {
        if (self.tls) |t|
            return t.stream_reader.timed_out or t.stream_writer.timed_out;
        return self.stream_reader.timed_out or self.stream_writer.timed_out;
    }

    pub fn rd(self: *Conn) *std.Io.Reader {
        return if (self.tls) |t| &t.client.reader else &self.stream_reader.interface;
    }

    pub fn wr(self: *Conn) *std.Io.Writer {
        return if (self.tls) |t| &t.client.writer else &self.stream_writer.interface;
    }

    /// Flush through every layer down to the socket (the TLS writer
    /// drains records into the stream writer, which buffers too).
    pub fn flushAll(self: *Conn) !void {
        try self.wr().flush();
        if (self.tls) |t| try t.stream_writer.interface.flush();
    }

    pub fn deinit(self: *Conn, a: std.mem.Allocator) void {
        self.stream.close();
        if (self.tls) |t| a.destroy(t);
        a.destroy(self);
    }
};

pub const IpAddress = struct {
    inner: std.Io.net.IpAddress,

    pub const ListenOptions = struct {
        reuse_address: bool = false,
        backlog: u31 = 128,
    };
    pub const ConnectOptions = struct {
        /// A dial still under way after this long fails with
        /// `error.Timeout`: at the limit where a shutdown ends a dial
        /// in progress, which Linux does, and elsewhere only once the
        /// kernel has given up on it. Null leaves it to the kernel
        /// alone, a minute or two for an address that never answers.
        timeout_ms: ?u64 = null,
    };
    pub const AcceptOptions = struct {};

    pub fn parseIpAndPort(name: []const u8) !IpAddress {
        return .{ .inner = try std.Io.net.IpAddress.parseLiteral(name) };
    }

    pub fn listen(self: IpAddress, options: ListenOptions) !Server {
        return submit(.listen, .{ .addr = self, .options = options });
    }

    pub fn connect(self: IpAddress, options: ConnectOptions) !Stream {
        return submit(.connect, .{
            .addr = self,
            .timeout_ms = options.timeout_ms,
        });
    }
};

// ───────────────────────── Server ─────────────────────────

pub const Server = struct {
    tcp: xev.TCP,
    bound_addr: std.Io.net.IpAddress,

    pub fn accept(self: Server, options: IpAddress.AcceptOptions) !Stream {
        _ = options;
        return submit(.accept, self);
    }

    /// `accept` until it hands out a stream, or null when it failed
    /// and `stopped(ctx)`. A failed accept ends no listener: out of
    /// descriptors, short of memory or a connection lost before it was
    /// taken all pass, and libxev names them all `Unexpected`. A stop
    /// can fail it the same way, when the self-connect that wakes it
    /// leaves no descriptor for the end accepted, so the stop is asked
    /// after each failure.
    pub fn acceptUntil(
        self: Server,
        ctx: anytype,
        comptime stopped: fn (@TypeOf(ctx)) bool,
    ) ?Stream {
        while (true) {
            const stream = self.accept(.{}) catch |err| {
                if (stopped(ctx)) return null;
                logEvery(.err, 30, "accept on port {d} failed: {s}", .{
                    self.port(), @errorName(err),
                });
                // Add a wait to avoid looping and pegging the CPU if we're out
                // of file descriptors for example.
                _dl.sleepMs(accept_retry_ms);
                continue;
            };
            return stream;
        }
    }

    const accept_retry_ms: u64 = 2;

    pub fn close(self: Server) void {
        submit(.close_server, self);
    }

    /// The actual bound port — useful after listening on port 0.
    pub fn port(self: Server) u16 {
        return self.bound_addr.getPort();
    }
};

// ───────────────────────── Stream ─────────────────────────

pub const Stream = struct {
    tcp: xev.TCP,

    /// Read up to `buf.len` bytes. Returns 0 only for a zero-length
    /// `buf`; end-of-stream surfaces as `error.EOF`.
    pub fn read(self: Stream, buf: []u8) !usize {
        return submit(.read, .{ .stream = self, .buf = buf });
    }

    /// Read exactly `buf.len` bytes. `error.EndOfStream` if the peer
    /// closes before the buffer is filled.
    pub fn readAll(self: Stream, buf: []u8) !void {
        var off: usize = 0;
        while (off < buf.len) {
            off += self.read(buf[off..]) catch |err| switch (err) {
                error.EOF => return error.EndOfStream,
                else => |e| return e,
            };
        }
    }

    pub fn write(self: Stream, buf: String) !usize {
        return submit(.write, .{ .stream = self, .data = buf });
    }

    pub fn writeAll(self: Stream, buf: String) !void {
        var off: usize = 0;
        while (off < buf.len) {
            off += try self.write(buf[off..]);
        }
    }

    pub fn shutdown(self: Stream, how: ShutdownHow) !void {
        return submit(.shutdown, .{ .stream = self, .how = how });
    }

    pub fn close(self: Stream) void {
        submit(.close, self);
    }

    /// Raw socket fd — for `setsockopt` and friends.
    pub fn handle(self: Stream) Sionet.Socket.Handle {
        return self.tcp.fd;
    }

    /// Disable Nagle's algorithm (TCP_NODELAY).
    pub fn setNoDelay(self: Stream, on: bool) !void {
        // A simulated stream has no socket to set options on.
        if (_rt.isSim()) return;
        const TCP = if (builtin.os.tag == .macos) std.c.TCP else std.os.linux.TCP;
        try posix.setsockopt(self.tcp.fd, posix.IPPROTO.TCP, TCP.NODELAY, &std.mem.toBytes(@as(c_int, if (on) 1 else 0)));
    }

    /// Enable / disable SO_KEEPALIVE.
    pub fn setKeepAlive(self: Stream, on: bool) !void {
        if (_rt.isSim()) return;
        try posix.setsockopt(self.tcp.fd, posix.SOL.SOCKET, posix.SO.KEEPALIVE, &std.mem.toBytes(@as(c_int, if (on) 1 else 0)));
    }

    /// When a silent peer is given up on, once keepalive is on: the
    /// first probe after `idle_s` seconds with nothing received, one
    /// every `interval_s` after it, and the connection is ended at
    /// `count` unanswered.
    pub const KeepAliveProbes = struct {
        idle_s: c_int,
        interval_s: c_int,
        count: c_int,
    };

    pub fn setKeepAliveProbes(self: Stream, probes: KeepAliveProbes) !void {
        if (_rt.isSim()) return;
        const os_tag = comptime builtin.os.tag;
        if (os_tag == .windows) return;

        const is_macos = os_tag == .macos;
        const TCP = if (is_macos) std.c.TCP else std.os.linux.TCP;
        const IDLE = if (is_macos) TCP.KEEPALIVE else TCP.KEEPIDLE;
        const proto = posix.IPPROTO.TCP;
        const fd = self.tcp.fd;
        try posix.setsockopt(fd, proto, IDLE, &std.mem.toBytes(probes.idle_s));
        try posix.setsockopt(
            fd,
            proto,
            TCP.KEEPINTVL,
            &std.mem.toBytes(probes.interval_s),
        );
        try posix.setsockopt(
            fd,
            proto,
            TCP.KEEPCNT,
            &std.mem.toBytes(probes.count),
        );
    }

    /// Buffered reader exposing a `std.Io.Reader` via `.interface`.
    pub fn reader(self: Stream, buffer: []u8) Reader {
        return Reader.init(self, buffer);
    }

    /// Buffered writer exposing a `std.Io.Writer` via `.interface`.
    pub fn writer(self: Stream, buffer: []u8) Writer {
        return Writer.init(self, buffer);
    }

    // ── std.Io adapters (mirror zio.net.Stream.Reader/Writer) ──

    pub const Reader = struct {
        stream: Stream,
        /// How long one read may bring nothing before the stream is
        /// ended under it (`IdleLimit`); null is no limit. With a
        /// limit the stream has one owner while a read runs.
        idle_ms: ?u64 = null,
        /// A read ran into `idle_ms`. `ReadFailed` is all the
        /// interface says of it.
        timed_out: bool = false,
        interface: std.Io.Reader,

        pub fn init(stream: Stream, buffer: []u8) Reader {
            return .{
                .stream = stream,
                .interface = .{
                    .vtable = &.{ .stream = streamImpl },
                    .buffer = buffer,
                    .seek = 0,
                    .end = 0,
                },
            };
        }

        // `stream` is the one required Reader vtable method; std's default
        // `readVec`/`discard` route through it. For a large caller buffer the
        // default streams straight into it (no copy); for small reads it fills
        // `interface.buffer` — both end up here as a single `writableSliceGreedy`
        // destination, matching libxev's one-buffer-per-op TCP watcher.
        fn streamImpl(
            io_r: *std.Io.Reader,
            io_w: *std.Io.Writer,
            limit: std.Io.Limit,
        ) std.Io.Reader.StreamError!usize {
            const r: *Reader = @alignCast(@fieldParentPtr("interface", io_r));
            const dest = limit.slice(try io_w.writableSliceGreedy(1));
            const n = submit(.read, .{
                .stream = r.stream,
                .buf = dest,
                .idle_ms = r.idle_ms,
            }) catch |err| switch (err) {
                error.EOF => return error.EndOfStream,
                error.Timeout => {
                    r.timed_out = true;
                    return error.ReadFailed;
                },
                else => return error.ReadFailed,
            };
            io_w.advance(n);
            return n;
        }
    };

    pub const Writer = struct {
        stream: Stream,
        /// As `Reader.idle_ms`, for one write that takes no byte.
        idle_ms: ?u64 = null,
        timed_out: bool = false,
        interface: std.Io.Writer,

        pub fn init(stream: Stream, buffer: []u8) Writer {
            return .{
                .stream = stream,
                .interface = .{
                    .vtable = &.{ .drain = drainImpl },
                    .buffer = buffer,
                },
            };
        }

        fn drainImpl(
            io_w: *std.Io.Writer,
            data: []const []const u8,
            splat: usize,
        ) std.Io.Writer.Error!usize {
            const w: *Writer = @alignCast(@fieldParentPtr("interface", io_w));
            var total: usize = 0;
            // 1. Flush the writer's own buffer (coalesced small writes).
            const buffered = io_w.buffered();
            if (buffered.len > 0) {
                try w.writeAll(buffered);
                total += buffered.len;
            }
            // 2. Then each explicit slice; the last repeated `splat` times.
            if (data.len > 0) {
                for (data[0 .. data.len - 1]) |slice| {
                    if (slice.len == 0) continue;
                    try w.writeAll(slice);
                    total += slice.len;
                }
                const last = data[data.len - 1];
                if (last.len > 0) {
                    var i: usize = 0;
                    while (i < splat) : (i += 1) {
                        try w.writeAll(last);
                        total += last.len;
                    }
                }
            }
            return io_w.consume(total);
        }

        /// All of `buf` to the socket, each write under `idle_ms`.
        fn writeAll(w: *Writer, buf: String) std.Io.Writer.Error!void {
            var off: usize = 0;
            while (off < buf.len) off += submit(.write, .{
                .stream = w.stream,
                .data = buf[off..],
                .idle_ms = w.idle_ms,
            }) catch |err| {
                if (err == error.Timeout) w.timed_out = true;
                return error.WriteFailed;
            };
        }
    };
};

/// The limit on how long one socket op may move nothing, armed on the
/// fiber's own `Timeout` before the op parks. When it fires, on the
/// worker that owns the op and outside any fiber, the socket is shut
/// down both ways: the op then completes with an error through its own
/// completion, which is what wakes the fiber, and it returns
/// `error.Timeout`. No completion in flight is cancelled (deadlines.zig
/// says why not). The connection is over with it: nothing tells how
/// much of a request the peer has.
///
/// The stream has one owner while an op with a limit runs. The limit
/// knows the socket by its fd: were another fiber to close the stream
/// meanwhile, the number could go to a new socket, and the limit would
/// shut that one down.
pub const IdleLimit = struct {
    /// Where the timeout is registered; null without a limit.
    owner: ?*_dl.Deadlines = null,

    /// Before the op on `stream` parks, on the worker it parks on.
    pub fn arm(stream: Stream, idle_ms: ?u64) !IdleLimit {
        const ms = idle_ms orelse return .{};

        const f = _rt.currentFiber();
        f.timeout.reset();
        f.timeout.on_fire = &endIdle;
        f.timeout.on_fire_ctx = f;
        f.timeout.arg = @intCast(stream.tcp.fd);
        const owner = &_rt.currentWorker().deadlines;
        try owner.register(&f.timeout, ms);
        return .{ .owner = owner };
    }

    /// After the op, on its fiber: whether the limit ended it.
    pub fn disarm(self: IdleLimit) bool {
        const owner = self.owner orelse return false;

        const timeout = &_rt.currentFiber().timeout;
        if (timeout.winRace()) {
            owner.cancel(timeout);
            return false;
        }

        // The deadline claimed it, on its worker's thread, and shuts
        // the socket down there. Until it has, the fd must stay this
        // connection's: closed now, the shutdown could land on whoever
        // is given the number next.
        while (!timeout.didFire()) std.atomic.spinLoopHint();
        return true;
    }

    /// `Timeout.on_fire`: `ctx` is the fiber, its socket in
    /// `Timeout.arg`. May not park.
    fn endIdle(ctx: *anyopaque) void {
        const f: *Fiber = @ptrCast(@alignCast(ctx));
        const stream: Stream = .{
            .tcp = xev.TCP.initFd(@intCast(f.timeout.arg)),
        };
        // Neither parks: the simulation's is a change of state, the
        // kernel's a call it answers at once.
        if (_rt.simNet()) |net| {
            net.endIdle(stream);
        } else {
            socketShutdown(stream.tcp.fd, .both) catch {};
        }
        f.timeout._fired.store(true, .release);
    }
};

// ───────────────────────── low-level socket ops ─────────────────────────

fn socketRead(op: Op.Read) !usize {
    const w = _rt.currentWorker();
    const f = w.current_fiber.?;
    var c: xev.Completion = undefined;
    var waiter: ReadWaiter = .{ .fiber = f, .result = 0 };
    const idle = try IdleLimit.arm(op.stream, op.idle_ms);
    op.stream.tcp.read(
        &w.loop,
        &c,
        .{ .slice = op.buf },
        ReadWaiter,
        &waiter,
        readCallback,
    );
    parkAssertDone(&waiter.done);
    if (idle.disarm()) return error.Timeout;

    return waiter.result;
}

fn socketWrite(op: Op.Write) !usize {
    const w = _rt.currentWorker();
    const f = w.current_fiber.?;
    var c: xev.Completion = undefined;
    var waiter: WriteWaiter = .{ .fiber = f, .result = 0 };
    const idle = try IdleLimit.arm(op.stream, op.idle_ms);
    op.stream.tcp.write(
        &w.loop,
        &c,
        .{ .slice = op.data },
        WriteWaiter,
        &waiter,
        writeCallback,
    );
    parkAssertDone(&waiter.done);
    if (idle.disarm()) return error.Timeout;

    return waiter.result;
}

fn listenImpl(op: Op.Listen) !Server {
    // Create + bind + listen via std.Io.net — portable, sets SO_REUSEADDR,
    // and resolves an ephemeral (port 0) bind into `socket.address`. Then
    // drive accept asynchronously through libxev on the resulting fd.
    const srv = try op.addr.inner.listen(_fsops.io(), .{
        .reuse_address = op.options.reuse_address,
        .kernel_backlog = op.options.backlog,
    });
    errdefer socketClose(srv.socket.handle);
    // std.Io.net's listen socket is blocking; xev's readiness backends
    // need it non-blocking. (Accepted sockets are xev's own domain.)
    try setNonBlocking(srv.socket.handle);
    return .{
        .tcp = xev.TCP.initFd(srv.socket.handle),
        .bound_addr = srv.socket.address,
    };
}

fn connectImpl(op: Op.Connect) !Stream {
    var tcp = try xev.TCP.init(op.addr.inner);
    errdefer socketClose(tcp.fd);

    const w = _rt.currentWorker();
    const f = w.current_fiber.?;
    var c: xev.Completion = undefined;
    var waiter: ConnectWaiter = .{ .fiber = f, .result = {} };
    // `ConnectOptions.timeout_ms` says where this ends the dial.
    const limit = try IdleLimit.arm(.{ .tcp = tcp }, op.timeout_ms);
    tcp.connect(
        &w.loop,
        &c,
        op.addr.inner,
        ConnectWaiter,
        &waiter,
        connectCallback,
    );

    parkAssertDone(&waiter.done);
    if (limit.disarm()) return error.Timeout;

    try waiter.result;
    const stream: Stream = .{ .tcp = tcp };
    // NODELAY is a universal low-latency default — apply it to every
    // connected stream at creation so callers don't have to.
    stream.setNoDelay(true) catch {};
    return stream;
}

fn acceptImpl(srv: Server) !Stream {
    const w = _rt.currentWorker();
    const f = w.current_fiber.?;
    var c: xev.Completion = undefined;
    var waiter: AcceptWaiter = .{ .fiber = f, .result = undefined };
    srv.tcp.accept(&w.loop, &c, AcceptWaiter, &waiter, acceptCallback);

    parkAssertDone(&waiter.done);

    const tcp = try waiter.result;
    const stream: Stream = .{ .tcp = tcp };
    stream.setNoDelay(true) catch {}; // low-latency default (see connect)
    return stream;
}

/// Park until the op's completion callback has fired (`done`).
fn parkAssertDone(done: *std.atomic.Value(bool)) void {
    _rt.park();
    // Invariant: resume ONLY when the io_uring completion fired and set `done`.
    // A resume with `!done` is a spurious wake — fail loud at the source rather
    // than silently re-parking.
    if (!done.load(.acquire)) {
        @panic("net: fiber woken before its I/O completed — spurious wake");
    }
}

const ReadWaiter = struct {
    fiber: *Fiber,
    result: xev.ReadError!usize,
    done: std.atomic.Value(bool) = .init(false),
};

fn readCallback(
    ud: ?*ReadWaiter,
    _: *xev.Loop,
    _: *xev.Completion,
    _: xev.TCP,
    _: xev.ReadBuffer,
    r: xev.ReadError!usize,
) xev.CallbackAction {
    const w = ud.?;
    w.result = r;
    w.done.store(true, .release);
    _rt.wake(w.fiber);
    return .disarm;
}

const WriteWaiter = struct {
    fiber: *Fiber,
    result: xev.WriteError!usize,
    done: std.atomic.Value(bool) = .init(false),
};

fn writeCallback(
    ud: ?*WriteWaiter,
    _: *xev.Loop,
    _: *xev.Completion,
    _: xev.TCP,
    _: xev.WriteBuffer,
    r: xev.WriteError!usize,
) xev.CallbackAction {
    const w = ud.?;
    w.result = r;
    w.done.store(true, .release);
    _rt.wake(w.fiber);
    return .disarm;
}

const ConnectWaiter = struct {
    fiber: *Fiber,
    result: xev.ConnectError!void,
    done: std.atomic.Value(bool) = .init(false),
};

fn connectCallback(
    ud: ?*ConnectWaiter,
    _: *xev.Loop,
    _: *xev.Completion,
    _: xev.TCP,
    r: xev.ConnectError!void,
) xev.CallbackAction {
    const w = ud.?;
    w.result = r;
    w.done.store(true, .release);
    _rt.wake(w.fiber);
    return .disarm;
}

const AcceptWaiter = struct {
    fiber: *Fiber,
    result: xev.AcceptError!xev.TCP,
    done: std.atomic.Value(bool) = .init(false),
};

fn acceptCallback(
    ud: ?*AcceptWaiter,
    _: *xev.Loop,
    _: *xev.Completion,
    r: xev.AcceptError!xev.TCP,
) xev.CallbackAction {
    const w = ud.?;
    w.result = r;
    w.done.store(true, .release);
    _rt.wake(w.fiber);
    return .disarm;
}
