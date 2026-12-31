// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The S3 client against the store of sims3.zig: every request here
//! is the client's own, signed and sent over a connection. On real
//! sockets without a sim, on the simulated network with one; the
//! tests that step a clock need the sim's.

const std = @import("std");
const fiber = @import("zfiber");
const utils = @import("utils");
const vfs = @import("vfs");

const s3 = vfs.s3;
const sims3 = vfs.sims3;
const String = utils.String;
const testing = std.testing;

const keys: s3.Keys = .{ .access = "AKIASIMS3", .secret = "not-a-secret" };
const hour_ms: i64 = 60 * 60 * 1000;
const client_limit_ms: u64 = s3.idle_limit_ms;

/// A store and a client of it. Under a sim the store is on the machine
/// `ip` names and the client on the test's own.
const Bed = struct {
    store: *sims3.SimS3,
    client: s3.S3Store,
    endpoint: []u8,

    const Options = struct {
        ip: String = "10.0.7.1",
        prefix: String = "",
        page_keys: usize = 1000,
        slow_ms: u64 = 300,
        client_keys: s3.Keys = keys,
    };

    fn init(self: *Bed, opts: Options) !void {
        const alloc = testing.allocator;
        var addr_buf: [32]u8 = undefined;
        const listen_addr = if (fiber.simNet() != null)
            try std.fmt.bufPrint(&addr_buf, "{s}:9000", .{opts.ip})
        else
            "127.0.0.1:0";
        self.store = try sims3.SimS3.start(alloc, .{
            .listen_addr = listen_addr,
            .bucket = "depot",
            .keys = keys,
            .page_keys = opts.page_keys,
            .slow_ms = opts.slow_ms,
            .seed = 7,
        });
        errdefer self.store.stop();

        const colon = std.mem.lastIndexOfScalar(u8, listen_addr, ':').?;
        self.endpoint = try std.fmt.allocPrint(alloc, "http://{s}:{d}", .{
            listen_addr[0..colon], self.store.port(),
        });
        errdefer alloc.free(self.endpoint);
        self.client = try s3.S3Store.init(alloc, .{
            .endpoint = self.endpoint,
            .bucket = "depot",
            .prefix = opts.prefix,
            .max_inflight = 4,
            .keys = opts.client_keys,
        });
    }

    fn deinit(self: *Bed) void {
        self.client.deinit();
        testing.allocator.free(self.endpoint);
        self.store.stop();
    }
};

/// Byte `at` of the test objects: a read of the wrong place shows.
fn patternAt(at: usize) u8 {
    return @truncate(at *% 2654435761 >> 7);
}

fn pattern(alloc: std.mem.Allocator, len: usize) ![]u8 {
    const data = try alloc.alloc(u8, len);
    for (data, 0..) |*byte, at| byte.* = patternAt(at);
    return data;
}

test "sims3: put, stat, read and delete go through the client" {
    const alloc = testing.allocator;
    var bed: Bed = undefined;
    try bed.init(.{});
    defer bed.deinit();
    const client = &bed.client;

    try testing.expect(!try client.exists("a.sst"));
    try testing.expectError(error.FileNotFound, client.stat("a.sst"));

    const data = try pattern(alloc, 10_000);
    defer alloc.free(data);
    const before_s = utils.timestampNow(.realtime, .secs);
    try client.put("a.sst", data);
    try testing.expect(try client.exists("a.sst"));
    try testing.expect(bed.store.holds("a.sst"));

    const st = try client.stat("a.sst");
    try testing.expectEqual(@as(u64, 10_000), st.size);
    try testing.expect(st.mtime_s >= before_s);
    try testing.expect(st.mtime_s <= before_s + 5);

    // The head, a span inside, the tail, all of it.
    const spans = [_][2]usize{
        .{ 0, 100 }, .{ 4321, 1234 }, .{ 9_990, 10 }, .{ 0, 10_000 },
    };
    for (spans) |span| {
        const got = try alloc.alloc(u8, span[1]);
        defer alloc.free(got);
        try client.read("a.sst", st.size, span[0], got);
        try testing.expectEqualSlices(
            u8,
            data[span[0] .. span[0] + span[1]],
            got,
        );
    }

    // A second put replaces the object.
    try client.put("a.sst", "short");
    try testing.expectEqual(@as(u64, 5), try client.head("a.sst"));

    try client.delete("a.sst");
    try testing.expect(!try client.exists("a.sst"));
    // Deleting what is not there is no error.
    try client.delete("a.sst");
    try testing.expectEqual(@as(usize, 0), bed.store.count());
}

test "sims3: a batch of reads is sliced out of its ranges" {
    const alloc = testing.allocator;
    var bed: Bed = undefined;
    try bed.init(.{});
    defer bed.deinit();
    const client = &bed.client;

    // Past two of the spans an uncached batch is fetched in.
    const size = (9 << 20) + 777;
    const data = try pattern(alloc, size);
    defer alloc.free(data);
    try client.put("big.sst", data);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var reqs = [_]vfs.FileHandle.ReadRequest{
        .{ .offset = 0, .len = 4096 },
        // Across the first span's end.
        .{ .offset = (4 << 20) - 100, .len = 300 },
        .{ .offset = (8 << 20) + 5, .len = 70_000 },
        // The object's last bytes.
        .{ .offset = size - 777, .len = 777 },
        .{ .offset = 123_456, .len = 1 },
    };
    try client.batchRead("big.sst", size, &arena, &reqs);
    for (reqs) |req| try testing.expectEqualSlices(
        u8,
        data[req.offset .. req.offset + req.len],
        req.data,
    );
}

test "sims3: a listing follows its pages and keeps to its prefix" {
    const alloc = testing.allocator;
    var bed: Bed = undefined;
    try bed.init(.{ .prefix = "db", .page_keys = 3 });
    defer bed.deinit();
    const client = &bed.client;

    // Another client's objects, under a prefix that starts the same.
    var other = try s3.S3Store.init(alloc, .{
        .endpoint = bed.endpoint,
        .bucket = "depot",
        .prefix = "db2",
        .keys = keys,
    });
    defer other.deinit();
    try other.put("0000000000000001.sst", "theirs");

    var name_buf: [32]u8 = undefined;
    for (0..8) |nth| {
        const name = try std.fmt.bufPrint(&name_buf, "{x:0>16}.sst", .{
            // Not in the order they list in.
            (nth * 5) % 8,
        });
        try client.put(name, name[0 .. nth + 1]);
    }
    try testing.expect(bed.store.holds("db/0000000000000003.sst"));
    try testing.expect(bed.store.holds("db2/0000000000000001.sst"));

    const before = bed.store.statsNow().requests;
    const infos = try client.list(alloc, .stat);
    defer vfs.freeObjectInfos(alloc, infos);
    // Eight keys, three a page.
    try testing.expectEqual(before + 3, bed.store.statsNow().requests);
    try testing.expectEqual(@as(usize, 8), infos.len);
    for (infos, 0..) |info, nth| {
        const name = try std.fmt.bufPrint(&name_buf, "{x:0>16}.sst", .{nth});
        try testing.expectEqualStrings(name, info.name);
        const written = (nth * 5) % 8;
        try testing.expectEqual(@as(u64, written + 1), info.stat.?.size);
        const st = try client.stat(name);
        try testing.expectEqual(st.mtime_s, info.stat.?.mtime_s);
    }
}

test "sims3: a request signed with another secret is refused" {
    var bed: Bed = undefined;
    try bed.init(.{
        .client_keys = .{ .access = keys.access, .secret = "another" },
    });
    defer bed.deinit();

    try testing.expectError(error.S3Error, bed.client.put("a.sst", "x"));
    try testing.expectError(error.S3Error, bed.client.exists("a.sst"));
    const stats = bed.store.statsNow();
    // Refused once each: a 403 is not tried again.
    try testing.expectEqual(@as(u64, 2), stats.requests);
    try testing.expectEqual(@as(u64, 2), stats.unsigned);
    try testing.expectEqual(@as(usize, 0), bed.store.count());
}

test "sims3: a 500 and a 503 are tried three times, then reported" {
    var bed: Bed = undefined;
    try bed.init(.{});
    defer bed.deinit();
    const client = &bed.client;
    try client.put("a.sst", "kept");

    for ([_]sims3.Faults{
        .{ .internal_error = 1000 },
        .{ .slow_down = 1000 },
    }) |faults| {
        const before = bed.store.statsNow();
        bed.store.setFaults(faults);
        try testing.expectError(error.S3Error, client.stat("a.sst"));
        const after = bed.store.statsNow();
        try testing.expectEqual(before.requests + 3, after.requests);
        try testing.expectEqual(before.faulted + 3, after.faulted);

        bed.store.setFaults(.{});
        try testing.expectEqual(@as(u64, 4), try client.head("a.sst"));
    }
}

test "sims3: a connection that ends without an answer is dialed again" {
    // Seconds of waits between tries: the sim's clock only.
    _ = fiber.simNet() orelse return error.SkipZigTest;
    const alloc = testing.allocator;
    var bed: Bed = undefined;
    try bed.init(.{});
    defer bed.deinit();
    const client = &bed.client;
    const data = try pattern(alloc, 50_000);
    defer alloc.free(data);
    try client.put("a.sst", data);

    const got = try alloc.alloc(u8, data.len);
    defer alloc.free(got);
    for ([_]sims3.Faults{ .{ .drop = 1000 }, .{ .cut_body = 1000 } }) |faults| {
        const before = bed.store.statsNow().requests;
        bed.store.setFaults(faults);
        try testing.expectError(
            error.BadResponse,
            client.read("a.sst", data.len, 0, got),
        );
        try testing.expectEqual(before + 3, bed.store.statsNow().requests);

        // One try in three fails: the client gets through by itself
        // nearly every time.
        bed.store.setFaults(.{
            .drop = faults.drop / 3,
            .cut_body = faults.cut_body / 3,
        });
        for (0..20) |_| {
            @memset(got, 0);
            client.read("a.sst", data.len, 0, got) catch |err| {
                try testing.expectEqual(error.BadResponse, err);
                continue;
            };
            try testing.expectEqualSlices(u8, data, got);
        }
        bed.store.setFaults(.{});
    }
    @memset(got, 0);
    try client.read("a.sst", data.len, 0, got);
    try testing.expectEqualSlices(u8, data, got);
}

test "sims3: a put that failed is there or is not" {
    // Every put waits out its retries: the sim's clock only.
    _ = fiber.simNet() orelse return error.SkipZigTest;
    var bed: Bed = undefined;
    try bed.init(.{});
    defer bed.deinit();
    const client = &bed.client;

    // No try is answered, and each was applied one time in two.
    bed.store.setFaults(.{ .drop = 1000 });
    var name_buf: [32]u8 = undefined;
    for (0..64) |nth| {
        const name = try std.fmt.bufPrint(&name_buf, "{x:0>16}.sst", .{nth});
        try testing.expectError(error.BadResponse, client.put(name, name));
    }
    bed.store.setFaults(.{});
    // One put in eight was lost on all three tries.
    const held = bed.store.count();
    try testing.expect(held > 32);
    try testing.expect(held < 64);

    // What is there is whole, though no put of it was acknowledged.
    var read: usize = 0;
    for (0..64) |nth| {
        const name = try std.fmt.bufPrint(&name_buf, "{x:0>16}.sst", .{nth});
        if (!try client.exists(name)) continue;
        var got: [20]u8 = undefined;
        try client.read(name, got.len, 0, &got);
        try testing.expectEqualStrings(name, &got);
        read += 1;
    }
    try testing.expectEqual(held, read);
}

test "sims3: a slow answer is waited for" {
    var bed: Bed = undefined;
    try bed.init(.{ .slow_ms = 300 });
    defer bed.deinit();
    try bed.client.put("a.sst", "x");

    bed.store.setFaults(.{ .slow = 1000 });
    const started = utils.timestampNow(.monotonic, .millis);
    try testing.expect(try bed.client.exists("a.sst"));
    const took = utils.timestampNow(.monotonic, .millis) - started;
    try testing.expect(took >= 300);
}

test "sims3: an answer just inside the client's limit is waited for" {
    // 19 s for one answer: the sim's clock only.
    _ = fiber.simNet() orelse return error.SkipZigTest;
    var bed: Bed = undefined;
    try bed.init(.{ .slow_ms = client_limit_ms - 1000 });
    defer bed.deinit();
    try bed.client.put("a.sst", "x");

    bed.store.setFaults(.{ .slow = 1000 });
    const before = bed.store.statsNow().requests;
    const started = utils.timestampNow(.monotonic, .millis);
    try testing.expect(try bed.client.exists("a.sst"));
    const took = utils.timestampNow(.monotonic, .millis) - started;
    try testing.expect(took >= client_limit_ms - 1000);
    try testing.expect(took < client_limit_ms);
    try testing.expectEqual(before + 1, bed.store.statsNow().requests);
}

const Putter = struct {
    client: *s3.S3Store,
    done: bool = false,
    failed: ?anyerror = null,

    fn run(self: *Putter) void {
        self.client.put("late.sst", "after the outage") catch |err| {
            self.failed = err;
        };
        self.done = true;
    }
};

test "sims3: a request an outage holds fails at the client's limit" {
    // A minute of waits, and a flag another fiber sets: the sim's
    // clock and its one worker only.
    _ = fiber.simNet() orelse return error.SkipZigTest;
    var bed: Bed = undefined;
    try bed.init(.{});
    defer bed.deinit();

    bed.store.setOutage(true);
    var putter: Putter = .{ .client = &bed.client };
    var group = fiber.Group(void).init(testing.allocator);
    defer group.deinit();
    const started = utils.timestampNow(.monotonic, .millis);
    try group.spawn(.{}, Putter.run, .{&putter});

    // One try is given up on, not yet all three.
    fiber.sleepMs(client_limit_ms + client_limit_ms / 2);
    try testing.expect(!putter.done);
    try testing.expectEqual(@as(u64, 2), bed.store.statsNow().unanswered);

    group.wait();
    const took = utils.timestampNow(.monotonic, .millis) - started;
    try testing.expectEqual(@as(?anyerror, error.Timeout), putter.failed);
    try testing.expect(took >= 3 * client_limit_ms);
    try testing.expect(took < 4 * client_limit_ms);
    try testing.expectEqual(@as(u64, 3), bed.store.statsNow().unanswered);
    try testing.expect(!bed.store.holds("late.sst"));

    // Each of the client's four slots is free again: as many requests
    // at once are all given up on together, none behind another.
    var putters: [4]Putter = @splat(.{ .client = &bed.client });
    var all = fiber.Group(void).init(testing.allocator);
    defer all.deinit();
    const again = utils.timestampNow(.monotonic, .millis);
    for (&putters) |*each| try all.spawn(.{}, Putter.run, .{each});
    all.wait();
    for (putters) |each| {
        try testing.expectEqual(@as(?anyerror, error.Timeout), each.failed);
    }
    const all_took = utils.timestampNow(.monotonic, .millis) - again;
    try testing.expect(all_took < 4 * client_limit_ms);

    // The store works again, and so does the next request.
    bed.store.setOutage(false);
    try bed.client.put("late.sst", "after the outage");
    try testing.expect(bed.store.holds("late.sst"));
    try testing.expectEqual(@as(u64, 15), bed.store.statsNow().unanswered);
}

test "sims3: a date over 15 minutes off the store's clock is refused" {
    const clock = fiber.simClock() orelse return error.SkipZigTest;
    const client_host: u32 = 0x0a000702;
    const was = fiber.setHost(client_host);
    defer _ = fiber.setHost(was);
    var bed: Bed = undefined;
    try bed.init(.{ .ip = "10.0.7.3" });
    defer bed.deinit();
    const client = &bed.client;
    try client.put("a.sst", "x");

    // The client's clock an hour ahead, then an hour behind, and right
    // again between: the date it signs with is its clock's at once,
    // also when that went back.
    for ([_]i64{ hour_ms, -hour_ms }) |off_ms| {
        try clock.step(client_host, off_ms);
        defer clock.step(client_host, -clock.offsetMs(client_host)) catch {};
        const before = bed.store.statsNow();
        try testing.expectError(error.S3Error, client.put("b.sst", "y"));
        const after = bed.store.statsNow();
        // Told once: a date that is off stays off on a retry.
        try testing.expectEqual(before.requests + 1, after.requests);
        try testing.expectEqual(before.skewed + 1, after.skewed);

        try clock.step(client_host, -off_ms);
        try client.put("a.sst", "x");
    }
    try testing.expect(!bed.store.holds("b.sst"));

    // Under the bound the request goes through, and the object is
    // stamped by the store's clock, not the client's.
    try clock.step(bed.store.host, 10 * std.time.ms_per_min);
    defer clock.step(bed.store.host, -clock.offsetMs(bed.store.host)) catch {};
    const client_s = utils.timestampNow(.realtime, .secs);
    try client.put("c.sst", "z");
    const st = try client.stat("c.sst");
    try testing.expect(st.mtime_s >= client_s + 10 * std.time.s_per_min);
    try testing.expect(st.mtime_s <= client_s + 10 * std.time.s_per_min + 5);

    // The store's clock an hour off: every client is refused.
    try clock.step(bed.store.host, hour_ms);
    try testing.expectError(error.S3Error, client.stat("c.sst"));
}
