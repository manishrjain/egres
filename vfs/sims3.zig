// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! An S3 store for the simulation and the unit tests: a server that
//! speaks the part of S3 the client in s3.zig uses, so that the client
//! runs as it is, signing, pooling, retrying and parsing included,
//! against a store whose failures the test decides. Objects are kept
//! in memory. Nothing in the server binary reaches this file.
//!
//! It serves path-style PUT, GET (whole or one `Range`), HEAD and
//! DELETE of an object, and ListObjectsV2 of the bucket with `prefix`
//! and `continuation-token`. As S3 does, it refuses a request whose
//! SigV4 signature it cannot reproduce, whose payload hash is not the
//! body's, or whose date is more than `max_skew_s` from its own clock.
//!
//! Under a sim it listens on a machine of its own (the address it is
//! given names it), and every fiber of it runs there: that machine's
//! wall clock stamps Last-Modified and judges a request's date, and a
//! test steps it like any other (`SimClock.step`). The network between
//! it and a client is the simulation's, cut and slowed there.
//!
//! Faults are rates per thousand requests (`setFaults`), drawn from
//! the store's own PRNG, so a seed replays them. A PUT or a DELETE
//! that is failed was applied one time in two: a request lost on its
//! way in and an answer lost on its way back look the same to the
//! client. An outage (`setOutage`) answers nothing at all.

const std = @import("std");
const fiber = @import("zfiber");
const utils = @import("utils");
const _s3 = @import("s3.zig");
const _sigv4 = @import("sigv4.zig");

const String = utils.String;
const net = fiber.net;
const log = std.log.scoped(.sims3);

/// How far a request's date may be from the store's clock: S3's 15
/// minutes.
pub const max_skew_s: i64 = 15 * std.time.s_per_min;

/// How often a request held by an outage looks whether it is over.
const outage_poll_ms: u64 = 20;

pub const Faults = struct {
    /// The request is answered 500 InternalError.
    internal_error: u16 = 0,
    /// The request is answered 503 SlowDown.
    slow_down: u16 = 0,
    /// The connection is closed with the request read and no answer.
    drop: u16 = 0,
    /// The answer ends partway through its body, and the connection
    /// with it. Only an answer with a body: a GET or a listing.
    cut_body: u16 = 0,
    /// The answer waits `Config.slow_ms` first.
    slow: u16 = 0,
};

pub const Config = struct {
    /// `ip:port`; port 0 takes a free one (`SimS3.port`).
    listen_addr: String,
    bucket: String,
    region: String = "us-east-1",
    /// The keys a request has to be signed with.
    keys: _s3.Keys,
    /// The most keys one ListObjectsV2 page holds.
    page_keys: usize = 1000,
    slow_ms: u64 = 2000,
    /// Seeds the fault draws.
    seed: u64 = 0,
};

/// What the store has seen, for a test to read.
pub const Stats = struct {
    requests: u64 = 0,
    /// Requests a fault failed, slowed or cut.
    faulted: u64 = 0,
    /// Requests held or dropped by an outage.
    unanswered: u64 = 0,
    /// Refused for a date too far from the store's clock.
    skewed: u64 = 0,
    /// Refused for a signature or a payload hash that is not the
    /// request's.
    unsigned: u64 = 0,
};

const Object = struct {
    data: []u8,
    /// On the store's wall clock.
    mtime_s: i64,
};

/// One connection and the fiber that serves it.
const Session = struct {
    stream: net.Stream,
    handle: fiber.JoinHandle(void) = undefined,
    /// The fiber is past its last use of `stream`, which is closed.
    done: bool = false,
    rbuf: [16 << 10]u8 = undefined,
    wbuf: [16 << 10]u8 = undefined,
};

const Method = _s3.S3Store.Method;

const Request = struct {
    method: Method,
    /// As sent: what the signature covers.
    path: String,
    query: String,
    host: String = "",
    amz_date: String = "",
    content_sha: String = "",
    authorization: String = "",
    token: ?String = null,
    range: ?String = null,
    body: String = "",
};

/// An answer that is an error: its status and S3's code for it.
const Refusal = struct { status: u16, code: String };

const ServeError = error{ConnectionOver} || std.mem.Allocator.Error;

pub const SimS3 = struct {
    alloc: std.mem.Allocator,
    cfg: Config,
    server: net.Server,
    /// Where it listens, the port it was given included.
    addr: net.IpAddress,
    /// The machine it is on under a sim.
    host: fiber.simnet.Host,
    acceptor: fiber.JoinHandle(void) = undefined,

    /// Guards what follows: without a sim the fibers are on several
    /// workers.
    mu: fiber.Mutex(.tracked) = .{},
    objects: std.StringArrayHashMapUnmanaged(Object) = .empty,
    sessions: std.ArrayList(*Session) = .empty,
    faults: Faults = .{},
    outage: bool = false,
    stopping: bool = false,
    prng: std.Random.DefaultPrng,
    stats: Stats = .{},

    /// Listens, and serves until `stop`. `cfg`'s strings are borrowed
    /// for as long.
    pub fn start(alloc: std.mem.Allocator, cfg: Config) !*SimS3 {
        const addr = try net.IpAddress.parseIpAndPort(cfg.listen_addr);
        const host = fiber.simnet.hostOf(addr.inner);
        // The listener's fibers, and each connection's, are on the
        // store's machine.
        const was = fiber.setHost(host);
        defer _ = fiber.setHost(was);

        const self = try alloc.create(SimS3);
        errdefer alloc.destroy(self);
        const server = try addr.listen(.{});
        errdefer server.close();
        self.* = .{
            .alloc = alloc,
            .cfg = cfg,
            .server = server,
            .addr = .{ .inner = server.bound_addr },
            .host = host,
            .prng = .init(cfg.seed),
        };
        self.acceptor = try fiber.spawn(
            .{ .name = "sims3" },
            acceptLoop,
            .{self},
        );
        return self;
    }

    /// Ends every connection, in the middle of a request or not, and
    /// frees the objects.
    pub fn stop(self: *SimS3) void {
        const was = fiber.setHost(self.host);
        defer _ = fiber.setHost(was);

        self.mu.lock(@src());
        self.stopping = true;
        self.mu.unlock();
        // Nothing else ends a parked accept on every platform: the
        // loop drops this connection and returns.
        while (true) {
            const poke = self.addr.connect(.{}) catch |err| {
                if (err == error.ConnectionRefused) break;
                fiber.sleepMs(10);
                continue;
            };
            poke.close();
            break;
        }
        self.acceptor.join();
        self.server.close();

        // No session is added from here. A read parked on a client
        // that sends nothing ends with the shutdown.
        self.mu.lock(@src());
        for (self.sessions.items) |session| {
            if (!session.done) session.stream.shutdown(.both) catch {};
        }
        self.mu.unlock();
        for (self.sessions.items) |session| {
            session.handle.join();
            self.alloc.destroy(session);
        }
        self.sessions.deinit(self.alloc);

        for (self.objects.keys(), self.objects.values()) |name, object| {
            self.alloc.free(name);
            self.alloc.free(object.data);
        }
        self.objects.deinit(self.alloc);
        self.mu.deinit();
        self.alloc.destroy(self);
    }

    pub fn port(self: *const SimS3) u16 {
        return self.server.port();
    }

    /// The rates from here on, for every request.
    pub fn setFaults(self: *SimS3, faults: Faults) void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        self.faults = faults;
    }

    /// While `on`, a request is read and never answered, and its
    /// connection ends when the outage does.
    pub fn setOutage(self: *SimS3, on: bool) void {
        self.mu.lock(@src());
        defer self.mu.unlock();
        self.outage = on;
    }

    pub fn statsNow(self: *SimS3) Stats {
        self.mu.lock(@src());
        defer self.mu.unlock();
        return self.stats;
    }

    /// How many objects the store holds.
    pub fn count(self: *SimS3) usize {
        self.mu.lock(@src());
        defer self.mu.unlock();
        return self.objects.count();
    }

    /// Whether the store holds the object under `key`, its whole key
    /// in the bucket, a prefix included.
    pub fn holds(self: *SimS3, key: String) bool {
        self.mu.lock(@src());
        defer self.mu.unlock();
        return self.objects.contains(key);
    }

    // ───────────────────────── connections ─────────────────────────

    fn acceptLoop(self: *SimS3) void {
        while (true) {
            const stream = self.server.accept(.{}) catch {
                if (self.isStopping()) return;
                fiber.sleepMs(1);
                continue;
            };
            if (self.isStopping()) return stream.close();

            self.admit(stream) catch |err| {
                log.warn("connection not served: {t}", .{err});
                stream.close();
            };
        }
    }

    fn isStopping(self: *SimS3) bool {
        self.mu.lock(@src());
        defer self.mu.unlock();
        return self.stopping;
    }

    /// A fiber for `stream`. The sessions that are over are joined
    /// first, so a long run holds only the open ones.
    fn admit(self: *SimS3, stream: net.Stream) !void {
        self.mu.lock(@src());
        defer self.mu.unlock();

        var kept: usize = 0;
        for (self.sessions.items) |session| {
            if (!session.done) {
                self.sessions.items[kept] = session;
                kept += 1;
                continue;
            }
            session.handle.join();
            self.alloc.destroy(session);
        }
        self.sessions.shrinkRetainingCapacity(kept);

        try self.sessions.ensureUnusedCapacity(self.alloc, 1);
        const session = try self.alloc.create(Session);
        errdefer self.alloc.destroy(session);
        session.* = .{ .stream = stream };
        session.handle = try fiber.spawn(
            .{ .name = "sims3-conn" },
            serve,
            .{ self, session },
        );
        self.sessions.appendAssumeCapacity(session);
    }

    /// One connection: requests one after another, as a keep-alive
    /// client sends them, until either side ends it.
    fn serve(self: *SimS3, session: *Session) void {
        var reader = session.stream.reader(&session.rbuf);
        var writer = session.stream.writer(&session.wbuf);
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        while (true) {
            _ = arena.reset(.retain_capacity);
            self.serveOne(
                arena.allocator(),
                &reader.interface,
                &writer.interface,
            ) catch break;
        }

        self.mu.lock(@src());
        defer self.mu.unlock();
        session.stream.close();
        session.done = true;
    }

    /// One request and its answer. An error ends the connection.
    fn serveOne(
        self: *SimS3,
        arloc: std.mem.Allocator,
        reader: *std.Io.Reader,
        writer: *std.Io.Writer,
    ) ServeError!void {
        const req = try readRequest(arloc, reader);
        const fault = self.drawFault(req.method);
        switch (fault) {
            .none => {},
            .outage => {
                while (self.inOutage()) fiber.sleepMs(outage_poll_ms);
                return error.ConnectionOver;
            },
            .slow => fiber.sleepMs(self.cfg.slow_ms),
            .drop, .internal_error, .slow_down, .cut_body => {},
        }

        if (self.refusal(arloc, req)) |refused| {
            if (fault == .drop) return error.ConnectionOver;
            return answerError(writer, req.method, refused);
        }
        switch (fault) {
            .none, .slow, .cut_body, .outage => {},
            .drop, .internal_error, .slow_down => {
                // Lost on its way in, or its answer on its way back.
                const writes = req.method == .PUT or req.method == .DELETE;
                if (writes and self.draw(500)) _ = try self.mutate(req);
                return switch (fault) {
                    .internal_error => answerError(writer, req.method, .{
                        .status = 500,
                        .code = "InternalError",
                    }),
                    .slow_down => answerError(writer, req.method, .{
                        .status = 503,
                        .code = "SlowDown",
                    }),
                    else => error.ConnectionOver,
                };
            },
        }

        if (req.method == .GET or req.method == .HEAD)
            return self.read(arloc, writer, req, fault == .cut_body);

        const status = try self.mutate(req);
        return answer(writer, req.method, .{ .status = status });
    }

    const Fault = enum {
        none,
        outage,
        drop,
        internal_error,
        slow_down,
        cut_body,
        slow,
    };

    /// What happens to the next request, of `method`.
    fn drawFault(self: *SimS3, method: Method) Fault {
        self.mu.lock(@src());
        defer self.mu.unlock();
        self.stats.requests += 1;
        if (self.outage) {
            self.stats.unanswered += 1;
            return .outage;
        }
        const rates = self.faults;
        const rand = self.prng.random();
        const kinds = [_]struct { Fault, u16 }{
            .{ .drop, rates.drop },
            .{ .internal_error, rates.internal_error },
            .{ .slow_down, rates.slow_down },
            .{ .cut_body, if (method == .GET) rates.cut_body else 0 },
            .{ .slow, rates.slow },
        };
        for (kinds) |kind| {
            if (kind[1] == 0) continue;
            if (rand.uintLessThan(u16, 1000) >= kind[1]) continue;
            self.stats.faulted += 1;
            return kind[0];
        }
        return .none;
    }

    /// True `per_thousand` times in a thousand.
    fn draw(self: *SimS3, per_thousand: u16) bool {
        self.mu.lock(@src());
        defer self.mu.unlock();
        return self.prng.random().uintLessThan(u16, 1000) < per_thousand;
    }

    fn inOutage(self: *SimS3) bool {
        self.mu.lock(@src());
        defer self.mu.unlock();
        return self.outage and !self.stopping;
    }

    // ───────────────────────── requests ─────────────────────────

    /// Why S3 would not serve `req`, or null.
    fn refusal(
        self: *SimS3,
        arloc: std.mem.Allocator,
        req: Request,
    ) ?Refusal {
        const refused = self.checkSigned(arloc, req) orelse
            return self.checkBucket(req);
        self.mu.lock(@src());
        defer self.mu.unlock();
        if (std.mem.eql(u8, refused.code, "RequestTimeTooSkewed")) {
            self.stats.skewed += 1;
        } else self.stats.unsigned += 1;
        return refused;
    }

    fn checkSigned(
        self: *SimS3,
        arloc: std.mem.Allocator,
        req: Request,
    ) ?Refusal {
        const denied: Refusal = .{ .status = 403, .code = "AccessDenied" };
        if (req.amz_date.len != 16) return denied;

        var amz: _sigv4.AmzDate = undefined;
        @memcpy(&amz.stamp, req.amz_date);
        const sent_s = epochOf(&amz.stamp) orelse return denied;
        const now_s = utils.timestampNow(.realtime, .secs);
        if (@abs(now_s - sent_s) > max_skew_s) return .{
            .status = 403,
            .code = "RequestTimeTooSkewed",
        };

        const body_sha = _sigv4.hashHex(req.body);
        if (!std.mem.eql(u8, &body_sha, req.content_sha)) return .{
            .status = 400,
            .code = "XAmzContentSHA256Mismatch",
        };

        const keys = self.cfg.keys;
        const want = _sigv4.authorization(
            arloc,
            keys.access,
            keys.secret,
            self.cfg.region,
            @tagName(req.method),
            req.path,
            req.query,
            req.host,
            req.content_sha,
            &amz,
            req.token,
        ) catch return denied;
        if (std.mem.eql(u8, want, req.authorization)) return null;
        return .{ .status = 403, .code = "SignatureDoesNotMatch" };
    }

    fn checkBucket(self: *SimS3, req: Request) ?Refusal {
        if (keyOf(self.cfg.bucket, req.path) != null) return null;
        return .{ .status = 404, .code = "NoSuchBucket" };
    }

    /// A PUT or a DELETE, applied. Returns the status of its answer.
    fn mutate(self: *SimS3, req: Request) std.mem.Allocator.Error!u16 {
        const key = keyOf(self.cfg.bucket, req.path).?;
        const now_s = utils.timestampNow(.realtime, .secs);

        self.mu.lock(@src());
        defer self.mu.unlock();
        if (req.method == .DELETE) {
            const old = self.objects.fetchOrderedRemove(key) orelse return 204;
            self.alloc.free(old.key);
            self.alloc.free(old.value.data);
            return 204;
        }

        const data = try self.alloc.dupe(u8, req.body);
        errdefer self.alloc.free(data);
        if (self.objects.getPtr(key)) |object| {
            self.alloc.free(object.data);
            object.* = .{ .data = data, .mtime_s = now_s };
            return 200;
        }
        const name = try self.alloc.dupe(u8, key);
        errdefer self.alloc.free(name);
        try self.objects.put(self.alloc, name, .{
            .data = data,
            .mtime_s = now_s,
        });
        return 200;
    }

    /// A GET or a HEAD of an object, or the bucket's listing.
    fn read(
        self: *SimS3,
        arloc: std.mem.Allocator,
        writer: *std.Io.Writer,
        req: Request,
        cut: bool,
    ) ServeError!void {
        const key = keyOf(self.cfg.bucket, req.path).?;
        if (key.len == 0) {
            const body = try self.listing(arloc, req.query);
            return answer(writer, req.method, .{ .body = body, .cut = cut });
        }

        const found = try self.copyOf(arloc, key);
        const object = found orelse return answerError(writer, req.method, .{
            .status = 404,
            .code = "NoSuchKey",
        });

        const size = object.data.len;
        const range = req.range orelse return answer(writer, req.method, .{
            .body = object.data,
            .mtime_s = object.mtime_s,
            .cut = cut,
        });
        const span = spanOf(range, size) orelse return answerError(
            writer,
            req.method,
            .{ .status = 416, .code = "InvalidRange" },
        );
        return answer(writer, req.method, .{
            .status = 206,
            .body = object.data[span[0]..span[1]],
            .mtime_s = object.mtime_s,
            .content_range = .{ span[0], span[1], size },
            .cut = cut,
        });
    }

    /// The object under `key`, copied into `arloc`: it may be replaced
    /// while its answer is written.
    fn copyOf(
        self: *SimS3,
        arloc: std.mem.Allocator,
        key: String,
    ) std.mem.Allocator.Error!?Object {
        self.mu.lock(@src());
        defer self.mu.unlock();
        const object = self.objects.get(key) orelse return null;
        return .{
            .data = try arloc.dupe(u8, object.data),
            .mtime_s = object.mtime_s,
        };
    }

    /// One ListObjectsV2 page: the keys under `prefix`, in byte order,
    /// after the one `continuation-token` names, `page_keys` of them
    /// at most.
    fn listing(
        self: *SimS3,
        arloc: std.mem.Allocator,
        query: String,
    ) std.mem.Allocator.Error!String {
        const prefix = try queryValue(arloc, query, "prefix") orelse "";
        const after = try queryValue(arloc, query, "continuation-token");

        const Entry = struct { key: String, size: usize, mtime_s: i64 };
        var entries: std.ArrayList(Entry) = .empty;
        {
            self.mu.lock(@src());
            defer self.mu.unlock();
            var it = self.objects.iterator();
            while (it.next()) |kv| {
                const key = kv.key_ptr.*;
                if (!std.mem.startsWith(u8, key, prefix)) continue;
                if (after) |last| {
                    if (std.mem.order(u8, key, last) != .gt) continue;
                }
                try entries.append(arloc, .{
                    .key = try arloc.dupe(u8, key),
                    .size = kv.value_ptr.data.len,
                    .mtime_s = kv.value_ptr.mtime_s,
                });
            }
        }
        std.mem.sort(Entry, entries.items, {}, struct {
            fn lessThan(_: void, a: Entry, b: Entry) bool {
                return std.mem.order(u8, a.key, b.key) == .lt;
            }
        }.lessThan);

        const page_keys = @min(entries.items.len, self.cfg.page_keys);
        const truncated = page_keys < entries.items.len;
        var out: std.Io.Writer.Allocating = .init(arloc);
        const w = &out.writer;
        const oom = error.OutOfMemory;
        w.print("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n" ++
            "<ListBucketResult><Name>{s}</Name><Prefix>{s}</Prefix>" ++
            "<KeyCount>{d}</KeyCount><IsTruncated>{s}</IsTruncated>", .{
            self.cfg.bucket,
            prefix,
            page_keys,
            if (truncated) "true" else "false",
        }) catch return oom;
        for (entries.items[0..page_keys]) |entry| {
            w.print("<Contents><Key>{s}</Key><LastModified>", .{
                entry.key,
            }) catch return oom;
            writeIsoDate(w, entry.mtime_s) catch return oom;
            w.print("</LastModified><Size>{d}</Size><StorageClass>" ++
                "STANDARD</StorageClass></Contents>", .{
                entry.size,
            }) catch return oom;
        }
        if (truncated) w.print(
            "<NextContinuationToken>{s}</NextContinuationToken>",
            .{entries.items[page_keys - 1].key},
        ) catch return oom;
        w.writeAll("</ListBucketResult>") catch return oom;
        return out.writer.buffered();
    }
};

/// The object key `path` names in `bucket`: empty for the bucket
/// itself, null for another bucket.
fn keyOf(bucket: String, path: String) ?String {
    if (path.len < 1 + bucket.len or path[0] != '/') return null;
    const rest = path[1..];
    if (!std.mem.startsWith(u8, rest, bucket)) return null;
    if (rest.len == bucket.len) return "";
    if (rest[bucket.len] != '/') return null;
    return rest[bucket.len + 1 ..];
}

/// The bytes [lo, hi) of an object of `size` that a `Range` header's
/// `bytes=a-b` asks for, or null when none of them is there.
fn spanOf(range: String, size: usize) ?[2]usize {
    const unit = "bytes=";
    if (!std.mem.startsWith(u8, range, unit)) return null;
    const dash = std.mem.indexOfScalar(u8, range, '-') orelse return null;
    const lo = std.fmt.parseInt(usize, range[unit.len..dash], 10) catch
        return null;
    const last = std.fmt.parseInt(usize, range[dash + 1 ..], 10) catch
        return null;
    if (lo >= size or last < lo) return null;
    return .{ lo, @min(last + 1, size) };
}

/// Unix seconds of an `x-amz-date` stamp, `YYYYMMDDTHHMMSSZ`.
fn epochOf(stamp: *const [16]u8) ?i64 {
    if (stamp[8] != 'T' or stamp[15] != 'Z') return null;
    const year = std.fmt.parseInt(i64, stamp[0..4], 10) catch return null;
    const month = std.fmt.parseInt(i64, stamp[4..6], 10) catch return null;
    const day = std.fmt.parseInt(i64, stamp[6..8], 10) catch return null;
    const hour = std.fmt.parseInt(i64, stamp[9..11], 10) catch return null;
    const min = std.fmt.parseInt(i64, stamp[11..13], 10) catch return null;
    const sec = std.fmt.parseInt(i64, stamp[13..15], 10) catch return null;
    const days = utils.date.daysFromCivil(year, month, day);
    return days * std.time.s_per_day + hour * std.time.s_per_hour +
        min * std.time.s_per_min + sec;
}

/// The value of `name` in a query string, percent-decoded, or null.
fn queryValue(
    arloc: std.mem.Allocator,
    query: String,
    name: String,
) std.mem.Allocator.Error!?String {
    var it = std.mem.splitScalar(u8, query, '&');
    while (it.next()) |pair| {
        const eq = std.mem.indexOfScalar(u8, pair, '=') orelse continue;
        if (!std.mem.eql(u8, pair[0..eq], name)) continue;

        return try unescape(arloc, pair[eq + 1 ..]);
    }
    return null;
}

/// `raw` with each `%XX` as the byte it stands for.
fn unescape(
    arloc: std.mem.Allocator,
    raw: String,
) std.mem.Allocator.Error!String {
    const out = try arloc.alloc(u8, raw.len);
    var len: usize = 0;
    var at: usize = 0;
    while (at < raw.len) : (len += 1) {
        const byte: ?u8 = if (raw[at] == '%' and at + 3 <= raw.len)
            std.fmt.parseInt(u8, raw[at + 1 .. at + 3], 16) catch null
        else
            null;
        out[len] = byte orelse raw[at];
        at += if (byte == null) 1 else 3;
    }
    return out[0..len];
}

/// One request off the connection, its strings in `arloc`. A
/// connection that ended, or bytes that are no request, end it.
fn readRequest(
    arloc: std.mem.Allocator,
    reader: *std.Io.Reader,
) ServeError!Request {
    const over = error.ConnectionOver;
    const first_raw = reader.takeDelimiterInclusive('\n') catch return over;
    const first = std.mem.trimEnd(u8, first_raw, "\r\n");
    var words = std.mem.splitScalar(u8, first, ' ');
    const method = std.meta.stringToEnum(Method, words.first()) orelse
        return over;
    const target = words.next() orelse return over;
    const mark = std.mem.indexOfScalar(u8, target, '?');
    var req: Request = .{
        .method = method,
        .path = try arloc.dupe(u8, target[0 .. mark orelse target.len]),
        .query = if (mark) |at|
            try arloc.dupe(u8, target[at + 1 ..])
        else
            "",
    };

    var body_len: usize = 0;
    while (true) {
        const raw = reader.takeDelimiterInclusive('\n') catch return over;
        const line = std.mem.trimEnd(u8, raw, "\r\n");
        if (line.len == 0) break;

        const colon = std.mem.indexOfScalar(u8, line, ':') orelse continue;
        const name = line[0..colon];
        const value = try arloc.dupe(
            u8,
            std.mem.trim(u8, line[colon + 1 ..], " "),
        );
        const eql = std.ascii.eqlIgnoreCase;
        if (eql(name, "host")) req.host = value;
        if (eql(name, "x-amz-date")) req.amz_date = value;
        if (eql(name, "x-amz-content-sha256")) req.content_sha = value;
        if (eql(name, "authorization")) req.authorization = value;
        if (eql(name, "x-amz-security-token")) req.token = value;
        if (eql(name, "range")) req.range = value;
        if (eql(name, "content-length"))
            body_len = std.fmt.parseInt(usize, value, 10) catch return over;
    }
    if (body_len == 0) return req;

    const body = try arloc.alloc(u8, body_len);
    reader.readSliceAll(body) catch return over;
    req.body = body;
    return req;
}

const Answer = struct {
    status: u16 = 200,
    body: String = "",
    /// Sent as Last-Modified when not null.
    mtime_s: ?i64 = null,
    /// The first byte, the one past the last, and the object's size.
    content_range: ?[3]usize = null,
    /// End the connection halfway through the body.
    cut: bool = false,
};

/// Writes `what` whole, or half of its body before the connection
/// ends. A HEAD's answer has the headers of the GET's and no body.
fn answer(
    writer: *std.Io.Writer,
    method: Method,
    what: Answer,
) ServeError!void {
    const over = error.ConnectionOver;
    const reason: String = switch (what.status) {
        200 => "OK",
        204 => "No Content",
        206 => "Partial Content",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        416 => "Range Not Satisfiable",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        else => "Unknown",
    };
    writer.print("HTTP/1.1 {d} {s}\r\nContent-Length: {d}\r\n", .{
        what.status, reason, what.body.len,
    }) catch return over;
    if (what.mtime_s) |mtime_s| {
        writer.writeAll("Last-Modified: ") catch return over;
        writeHttpDate(writer, mtime_s) catch return over;
        writer.writeAll("\r\n") catch return over;
    }
    if (what.content_range) |range| writer.print(
        "Content-Range: bytes {d}-{d}/{d}\r\n",
        .{ range[0], range[1] - 1, range[2] },
    ) catch return over;
    writer.writeAll("\r\n") catch return over;

    const body = if (method == .HEAD) "" else what.body;
    const cut = what.cut and body.len > 1;
    writer.writeAll(if (cut) body[0 .. body.len / 2] else body) catch
        return over;
    writer.flush() catch return over;
    if (cut) return over;
}

fn answerError(
    writer: *std.Io.Writer,
    method: Method,
    refused: Refusal,
) ServeError!void {
    var buf: [256]u8 = undefined;
    const body = std.fmt.bufPrint(
        &buf,
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n" ++
            "<Error><Code>{s}</Code><Message>sims3</Message></Error>",
        .{refused.code},
    ) catch unreachable;
    return answer(writer, method, .{ .status = refused.status, .body = body });
}

const Clock = struct { days: i64, hour: u64, min: u64, sec: u64 };

fn clockOf(secs: i64) Clock {
    const of_day: u64 = @intCast(@mod(secs, std.time.s_per_day));
    return .{
        .days = @divFloor(secs, std.time.s_per_day),
        .hour = of_day / std.time.s_per_hour,
        .min = (of_day / std.time.s_per_min) % 60,
        .sec = of_day % 60,
    };
}

/// RFC 1123, the form of Last-Modified: `Wed, 21 Oct 2015 07:28:00
/// GMT`.
fn writeHttpDate(w: *std.Io.Writer, secs: i64) !void {
    // 1970-01-01 was a Thursday.
    const weekdays = [_]String{
        "Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed",
    };
    const months = [_]String{
        "Jan", "Feb", "Mar", "Apr", "May", "Jun",
        "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    };
    const at = clockOf(secs);
    const civil = utils.date.civilFromDays(at.days);
    try w.print("{s}, {d:0>2} {s} {d:0>4} {d:0>2}:{d:0>2}:{d:0>2} GMT", .{
        weekdays[@intCast(@mod(at.days, 7))],
        @as(u64, @intCast(civil.day)),
        months[@intCast(civil.month - 1)],
        @as(u64, @intCast(civil.year)),
        at.hour,
        at.min,
        at.sec,
    });
}

/// ISO 8601, the form of a listing's LastModified.
fn writeIsoDate(w: *std.Io.Writer, secs: i64) !void {
    const at = clockOf(secs);
    const civil = utils.date.civilFromDays(at.days);
    try w.print("{d:0>4}-{d:0>2}-{d:0>2}T{d:0>2}:{d:0>2}:{d:0>2}.000Z", .{
        @as(u64, @intCast(civil.year)),
        @as(u64, @intCast(civil.month)),
        @as(u64, @intCast(civil.day)),
        at.hour,
        at.min,
        at.sec,
    });
}
