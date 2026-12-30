// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The sketches a table's statistics are made of (`buffers.SstStats`):
//! a HyperLogLog of an index table's keys, for a tree's distinct count,
//! and an equi-depth histogram of keys built in one pass, by key or by
//! rows. The table builder fills them; a tree merges its tables'
//! (`Tree.refreshStats`, `Tree.histogram`).

const std = @import("std");
const utils = @import("utils");
const String = utils.String;
const _buffers = @import("buffers.gen.zig");

/// A HyperLogLog over key hashes: 4,096 registers, 1.6% error, 4 KiB
/// dense. Sparse until it would outgrow that: the distinct 32-bit hash
/// prefixes seen, sorted, which is exact at that size and four bytes a
/// key, so a small table's sketch weighs what the table does. A
/// register and its run of zeros come from the same 32 bits in either
/// form, so a sparse sketch merges into a dense one without loss.
pub const Hll = struct {
    pub const precision = 12;
    pub const registers = 1 << precision;
    /// Sparse entries at which the sketch goes dense: what the dense
    /// form costs in bytes.
    pub const max_sparse = registers / 4;
    /// The bits of a prefix below the register index: the run of
    /// zeros is counted among them, so a register holds at most
    /// `rho_bits + 1`.
    const rho_bits = 32 - precision;

    alloc: std.mem.Allocator,
    form: union(enum) {
        sparse: std.ArrayList(u32),
        dense: []u8,
    },

    /// The first byte of the serialized form.
    const tag_sparse: u8 = 0;
    const tag_dense: u8 = 1;

    pub fn init(alloc: std.mem.Allocator) Hll {
        return .{ .alloc = alloc, .form = .{ .sparse = .empty } };
    }

    pub fn deinit(self: *Hll) void {
        switch (self.form) {
            .sparse => |*list| list.deinit(self.alloc),
            .dense => |d| self.alloc.free(d),
        }
    }

    /// Back to empty, keeping the sparse list's capacity.
    pub fn reset(self: *Hll) void {
        switch (self.form) {
            .sparse => |*list| utils.clearRetainCap(list),
            .dense => |d| {
                self.alloc.free(d);
                self.form = .{ .sparse = .empty };
            },
        }
    }

    pub fn add(self: *Hll, hash: u64) !void {
        const prefix: u32 = @truncate(hash >> 32);
        switch (self.form) {
            .sparse => |*list| {
                try list.append(self.alloc, prefix);
                if (list.items.len >= max_sparse) try self.settle();
            },
            .dense => |d| addDense(d, prefix),
        }
    }

    /// Sort and dedupe the sparse list, and go dense when it stays
    /// over three quarters of the limit: the next few keys would only
    /// have it settled again.
    fn settle(self: *Hll) !void {
        const list = &self.form.sparse;
        std.mem.sort(u32, list.items, {}, std.sort.asc(u32));
        var n: usize = 0;
        for (list.items) |v| {
            if (n == 0 or list.items[n - 1] != v) {
                list.items[n] = v;
                n += 1;
            }
        }
        list.items.len = n;
        if (n >= max_sparse * 3 / 4) try self.toDense();
    }

    fn toDense(self: *Hll) !void {
        const d = try self.alloc.alloc(u8, registers);
        utils.fill(d, 0);
        for (self.form.sparse.items) |p| addDense(d, p);
        self.form.sparse.deinit(self.alloc);
        self.form = .{ .dense = d };
    }

    fn readPrefix(bytes: String) u32 {
        return std.mem.readInt(u32, bytes[0..4], .little);
    }

    fn addDense(d: []u8, prefix: u32) void {
        const idx: usize = prefix >> rho_bits;
        const rest: u32 = prefix << precision;
        const rho: u8 = if (rest == 0) rho_bits + 1 else @clz(rest) + 1;
        if (rho > d[idx]) d[idx] = rho;
    }

    /// Fold a serialized sketch (`toBytes`) in, without copying it.
    /// Bytes this build cannot read are an error, not a guess.
    pub fn mergeBytes(self: *Hll, bytes: String) !void {
        if (bytes.len == 0) return;
        switch (bytes[0]) {
            tag_sparse => {
                const body = bytes[1..];
                if (body.len % 4 != 0) return error.CorruptSketch;
                switch (self.form) {
                    .sparse => |*list| {
                        var i: usize = 0;
                        while (i < body.len) : (i += 4) {
                            try list.append(self.alloc, readPrefix(body[i..]));
                        }
                        if (list.items.len >= max_sparse) try self.settle();
                    },
                    .dense => |d| {
                        var i: usize = 0;
                        while (i < body.len) : (i += 4) {
                            addDense(d, readPrefix(body[i..]));
                        }
                    },
                }
            },
            tag_dense => {
                const body = bytes[1..];
                if (body.len != registers) return error.CorruptSketch;
                if (self.form == .sparse) try self.toDense();
                for (self.form.dense, body) |*a, b| a.* = @max(a.*, b);
            },
            else => return error.CorruptSketch,
        }
    }

    /// The distinct count: exact while sparse, within 1.6% dense.
    /// Settles the sparse list, so it takes the sketch mutable.
    pub fn estimate(self: *Hll) !u64 {
        if (self.form == .sparse) try self.settle();
        return switch (self.form) {
            .sparse => |list| list.items.len,
            .dense => |d| estimateDense(d),
        };
    }

    /// Flajolet's estimate with the small-range correction (linear
    /// counting while registers are empty) and the large-range one
    /// for 32-bit prefixes.
    fn estimateDense(d: []const u8) u64 {
        var inv_sum: f64 = 0;
        var zeros: usize = 0;
        for (d) |r| {
            const pow: u64 = @as(u64, 1) << @intCast(r);
            inv_sum += 1.0 / @as(f64, @floatFromInt(pow));
            if (r == 0) zeros += 1;
        }
        const m: f64 = @floatFromInt(registers);
        const alpha = 0.7213 / (1.0 + 1.079 / m);
        var e = alpha * m * m / inv_sum;
        if (e <= 2.5 * m and zeros > 0) {
            e = m * @log(m / @as(f64, @floatFromInt(zeros)));
        }
        const two32: f64 = 4294967296.0;
        if (e > two32 / 30.0) e = -two32 * @log(1.0 - e / two32);
        return @intFromFloat(@round(e));
    }

    /// The sketch as `key_hll` stores it: a form byte, then the sorted
    /// prefixes as u32 little-endian or the registers.
    pub fn toBytes(self: *Hll, out: *std.ArrayList(u8)) !void {
        if (self.form == .sparse) try self.settle();
        switch (self.form) {
            .sparse => |list| {
                const n = 1 + 4 * list.items.len;
                try out.ensureUnusedCapacity(self.alloc, n);
                out.appendAssumeCapacity(tag_sparse);
                for (list.items) |p| {
                    var buf: [4]u8 = undefined;
                    std.mem.writeInt(u32, &buf, p, .little);
                    out.appendSliceAssumeCapacity(&buf);
                }
            },
            .dense => |d| {
                try out.ensureUnusedCapacity(self.alloc, 1 + d.len);
                out.appendAssumeCapacity(tag_dense);
                out.appendSliceAssumeCapacity(d);
            },
        }
    }
};

/// A boundary of a histogram with the total at or below it, or a heavy
/// key with its rows: the wire record, used in memory as well.
pub const Point = _buffers.KeyCountStruct;

pub fn freePoints(alloc: std.mem.Allocator, points: []Point) void {
    for (points) |p| alloc.free(p.key);
    alloc.free(points);
}

/// An equi-depth histogram over keys arriving in order, each with a
/// weight: 1 for a histogram of keys, a posting's rows for one of
/// rows. The total is unknown until the end, so the pass keeps a
/// sample of candidate boundaries, every `stride`th key with the
/// running total at it; when the sample is full every other candidate
/// is dropped and the stride doubles, so it holds at most `max_points`
/// and `finish` picks `bins` of them, the candidate nearest each
/// multiple of total/bins. A boundary carries the exact total at or
/// below it, so a reader interpolates inside a bucket and a tree merges
/// its tables' histograms by summing their totals (`mergeHistograms`).
pub const Histogram = struct {
    pub const bins = 64;
    pub const max_points = 4 * bins;
    /// A boundary is the key cut to this; a prefix keeps the order.
    pub const key_cut = 32;

    alloc: std.mem.Allocator,
    points: std.ArrayList(Point) = .empty,
    stride: u32 = 1,
    /// Keys since the last candidate.
    since: u32 = 0,
    total: u64 = 0,

    pub fn init(alloc: std.mem.Allocator) Histogram {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *Histogram) void {
        for (self.points.items) |p| self.alloc.free(p.key);
        self.points.deinit(self.alloc);
    }

    pub fn reset(self: *Histogram) void {
        for (self.points.items) |p| self.alloc.free(p.key);
        utils.clearRetainCap(&self.points);
        self.stride = 1;
        self.since = 0;
        self.total = 0;
    }

    pub fn add(self: *Histogram, key: String, weight: u64) !void {
        self.total += weight;
        self.since += 1;
        if (self.since < self.stride) return;

        self.since = 0;
        const cut = key[0..@min(key.len, key_cut)];
        try self.points.append(self.alloc, .{
            .key = try self.alloc.dupe(u8, cut),
            .count = self.total,
        });
        if (self.points.items.len > max_points) self.thin();
    }

    /// Drop every other candidate and double the stride. The newest
    /// candidate must stay, so the next one is due a whole new stride
    /// after it: `n` is `max_points + 1`, odd, so the even positions
    /// include it.
    fn thin(self: *Histogram) void {
        comptime std.debug.assert(max_points % 2 == 0);
        const items = self.points.items;
        std.debug.assert(items.len == max_points + 1);
        var kept: usize = 0;
        for (items, 0..) |p, i| {
            if (i % 2 == 0) {
                items[kept] = p;
                kept += 1;
            } else {
                self.alloc.free(p.key);
            }
        }
        self.points.items.len = kept;
        self.stride *= 2;
    }

    /// Where bucket `k` of `bins` ends: the total at the k-th cut.
    /// Multiplied before divided, so the last cut is the total itself.
    pub fn target(total: u64, k: u64) u64 {
        return total * k / bins;
    }

    /// Reduce the candidates to the boundaries: the first candidate at
    /// or past each multiple of total/bins, and `last_key` with the
    /// total, so the last boundary closes the histogram. Reads
    /// `points` after.
    pub fn finish(self: *Histogram, last_key: String) !void {
        const items = self.points.items;
        var kept: usize = 0;
        var next: usize = 0;
        var k: u64 = 1;
        while (k <= bins and next < items.len) : (k += 1) {
            const cut_at = target(self.total, k);
            // A boundary past several targets stands for all of them.
            if (kept > 0 and items[kept - 1].count >= cut_at) continue;
            while (next < items.len and items[next].count < cut_at) {
                self.alloc.free(items[next].key);
                next += 1;
            }
            if (next == items.len) break;
            items[kept] = items[next];
            kept += 1;
            next += 1;
        }
        while (next < items.len) : (next += 1) self.alloc.free(items[next].key);
        self.points.items.len = kept;

        if (kept > 0 and items[kept - 1].count == self.total) return;
        const cut = last_key[0..@min(last_key.len, key_cut)];
        try self.points.append(self.alloc, .{
            .key = try self.alloc.dupe(u8, cut),
            .count = self.total,
        });
    }
};

/// A key's place on a number line, for interpolating inside a bucket:
/// the eight bytes from `from` on, big-endian, which order as the key
/// does among keys alike up to there. The caller passes the prefix the
/// bucket's boundaries share, as Postgres's convert_to_scalar strips
/// it: keys of one type share their tag and high bytes, and read from
/// the start a bucket of small integers would be one number.
fn keyNum(key: String, from: usize) u64 {
    const rest = if (from < key.len) key[from..] else "";
    const n = @min(rest.len, 8);
    var buf: [8]u8 = @splat(0);
    @memcpy(buf[0..n], rest[0..n]);
    return std.mem.readInt(u64, &buf, .big);
}

/// The total at or below `key` in one histogram, interpolating
/// linearly inside the bucket `key` falls in. The first bucket starts
/// at `floor`, the smallest key there is when the caller knows it, else
/// empty for zero: keys of one type share their leading bytes, so from
/// zero a key just above the smallest would read as most of the bucket.
pub fn countBelow(hist: []const Point, key: String, floor: String) u64 {
    if (hist.len == 0) return 0;
    // First boundary at or past the key.
    const lo = utils.search(Point, hist, key, struct {
        fn atOrPast(k: String, p: Point) bool {
            return std.mem.order(u8, p.key, k) != .lt;
        }
    }.atOrPast);
    if (lo == hist.len) return hist[hist.len - 1].count;

    const upper = hist[lo];
    if (std.mem.eql(u8, upper.key, key)) return upper.count;

    const lower_count: u64 = if (lo == 0) 0 else hist[lo - 1].count;
    const lower_key = if (lo == 0) floor else hist[lo - 1].key;
    const shared = std.mem.indexOfDiff(u8, lower_key, upper.key) orelse
        lower_key.len;
    const lower_num = keyNum(lower_key, shared);
    const upper_num = keyNum(upper.key, shared);
    if (upper_num <= lower_num) return lower_count;

    const frac = @as(f64, @floatFromInt(keyNum(key, shared) -| lower_num)) /
        @as(f64, @floatFromInt(upper_num - lower_num));
    const span: f64 = @floatFromInt(upper.count - lower_count);
    return lower_count + @as(u64, @intFromFloat(span * @min(frac, 1.0)));
}

/// One histogram over several, each a run of boundaries ending at its
/// own total: the total at or below a key is the sum over the inputs
/// (`countBelow`), the candidates are every input's boundaries, and
/// `bins` of them are kept as `Histogram.finish` keeps them. The
/// caller frees the result with `freePoints`.
pub fn mergeHistograms(
    alloc: std.mem.Allocator,
    hists: []const []const Point,
) ![]Point {
    var cands: std.ArrayList(String) = .empty;
    defer cands.deinit(alloc);
    var total: u64 = 0;
    for (hists) |h| {
        if (h.len == 0) continue;
        total += h[h.len - 1].count;
        for (h) |p| try cands.append(alloc, p.key);
    }
    std.mem.sort(String, cands.items, {}, struct {
        fn lt(_: void, a: String, b: String) bool {
            return std.mem.order(u8, a, b) == .lt;
        }
    }.lt);

    var out: std.ArrayList(Point) = .empty;
    errdefer {
        for (out.items) |p| alloc.free(p.key);
        out.deinit(alloc);
    }

    var k: u64 = 1;
    var last_count: ?u64 = null;
    for (cands.items, 0..) |key, i| {
        if (i > 0 and std.mem.eql(u8, cands.items[i - 1], key)) continue;

        var below: u64 = 0;
        for (hists) |h| below += countBelow(h, key, "");
        var cut_at = Histogram.target(total, k);
        if (below < cut_at and i + 1 < cands.items.len) continue;

        // A key past several cuts stands for all of them.
        while (k <= Histogram.bins and below >= cut_at) {
            k += 1;
            cut_at = Histogram.target(total, k);
        }
        if (last_count != null and last_count.? == below) continue;

        last_count = below;
        try out.ensureUnusedCapacity(alloc, 1);
        out.appendAssumeCapacity(.{
            .key = try alloc.dupe(u8, key),
            .count = below,
        });
    }
    return out.toOwnedSlice(alloc);
}

/// The heaviest keys over several lists: a key in more than one has
/// its counts added, and the `keep` largest are returned, heaviest
/// first. The caller frees the result with `freePoints`.
pub fn mergeHeavyKeys(
    alloc: std.mem.Allocator,
    lists: []const []const Point,
    keep: usize,
) ![]Point {
    var all: std.ArrayList(Point) = .empty;
    defer all.deinit(alloc);
    for (lists) |l| try all.appendSlice(alloc, l);
    std.mem.sort(Point, all.items, {}, struct {
        fn lt(_: void, a: Point, b: Point) bool {
            return std.mem.order(u8, a.key, b.key) == .lt;
        }
    }.lt);
    // Sum runs of one key in place.
    var n: usize = 0;
    for (all.items) |p| {
        if (n > 0 and std.mem.eql(u8, all.items[n - 1].key, p.key)) {
            all.items[n - 1].count += p.count;
        } else {
            all.items[n] = p;
            n += 1;
        }
    }
    all.items.len = n;
    std.mem.sort(Point, all.items, {}, struct {
        fn heavier(_: void, a: Point, b: Point) bool {
            return a.count > b.count;
        }
    }.heavier);

    const out = try alloc.alloc(Point, @min(keep, n));
    var filled: usize = 0;
    errdefer freePoints(alloc, out[0..filled]);
    for (out, all.items[0..out.len]) |*o, p| {
        o.* = .{ .key = try alloc.dupe(u8, p.key), .count = p.count };
        filled += 1;
    }
    return out;
}
