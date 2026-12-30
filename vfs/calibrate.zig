// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! Disk calibration at startup: the data directory's read and write
//! bandwidth, measured with several requests in flight over a few
//! alternating write and read samples, the best of each kept, which
//! `bwConfigFrom` turns into the bandwidth limiter's settings. Works
//! on a scratch file under the data dir, removed afterwards. Runs
//! before the limiter is configured, so nothing here is throttled.

const std = @import("std");
const fiber = @import("zfiber");
const utils = @import("utils");
const String = utils.String;
const _vfs = @import("vfs.zig");
const _bandwidth = @import("bandwidth.zig");
const _lookahead = @import("lookahead.zig");

const log = std.log.scoped(.calibrate);

pub const Profile = struct {
    read_bps: u64,
    write_bps: u64,
    /// Random one-page reads per second; 0 when the probe did not
    /// sample them.
    read_iops: u64 = 0,
};

/// Under the data dir; removed when calibration ends.
const scratch_dir = "calibrate";
/// Requests in flight per direction: one synchronous request at a
/// time measures a fraction of what the device does with a queue,
/// and the limiter regulates the sum of many fibers' I/O.
const depth = 8;
const request_size: u64 = 1 << 20;
/// The iops sample's request: one page, the point read's size, so the
/// count is operations the device completes and not bytes it moves.
const iops_request_size: u64 = _vfs.page_size;
/// Rounds of one write sample then one read sample, 250 ms each; the
/// best of each direction is the device's capacity. One sample can
/// land in a drive's housekeeping stall (seconds on a DRAM-less SSD)
/// and read it as the bandwidth; alternating the directions keeps a
/// stall from covering every sample of one of them, and the writes
/// from running back to back, which is what provokes the stall.
const rounds = 5;
/// Writes below this fraction of the reads on one device are read as
/// a stall that outlasted the probe, and said so.
const stall_ratio = 10;

/// The `--io` flag: what the disk bandwidth limiter is configured from. By
/// default the data directory is probed at startup (vfs/calibrate.zig)
/// for its read and write bandwidth; the two numbers are the fallback,
/// and the setting when the probe is off.
pub const Cfg = struct {
    auto_calibrate: bool = true,
    bandwidth_bytes: u64 = 1 << 30,
    write_cost: u8 = 2,
    iops: u64 = 0,
    write_depth: u16 = 8,

    pub const docs = .{
        .self = "Disk bandwidth for the I/O limiter: one budget in device " ++
            "time, refilled at the read bandwidth, where a write costs " ++
            "write_cost reads of the same size and an operation costs " ++
            "at least the bandwidth over the iops.",
        .auto_calibrate = "Probe the data directory at startup and take " ++
            "the numbers from the device. A failed probe falls back to " ++
            "bandwidth_bytes, write_cost and iops.",
        .bandwidth_bytes = "Read bandwidth per second the budget refills " ++
            "at, when not calibrated.",
        .write_cost = "How many reads of the same size a write costs, " ++
            "when not calibrated. 1 to 32.",
        .iops = "Random 4 KiB reads per second the device serves, when " ++
            "not calibrated. 0 charges an operation its pages alone.",
        .write_depth = "Direct writes in flight on a device at once, in " ++
            "1 MiB pieces: the most a read queues behind. At least 1.",
    };
};

/// A device given its own VFS by `deviceVfs`.
pub const Device = struct {
    /// `st_dev` of its directories.
    dev: u64,
    /// The first of its directories, for the dump.
    path: String,
    vfs: *const _vfs.VFS,
    /// What the limiter was configured with: probed or pinned.
    cfg: _bandwidth.Config,
};

/// The devices in `deviceVfs` order; startup-only mutation.
var g_devices: std.ArrayList(Device) = .empty;

pub fn devices() []const Device {
    return g_devices.items;
}

/// Validate `--io` and give the global VFS its pinned budget: what
/// files on no `deviceVfs` device charge.
pub fn initGlobal(io_cfg: Cfg) !void {
    if (io_cfg.write_cost < 1 or io_cfg.write_cost > 32) {
        log.err("--io write_cost must be between [1, 32]", .{});
        return error.InvalidFlag;
    }
    if (io_cfg.write_depth < 1) {
        log.err("--io write_depth must be at least 1", .{});
        return error.InvalidFlag;
    }
    _vfs.VFS.initGlobal(pinnedConfig(io_cfg));
}

/// The VFS to open `dir`'s files through: one per device, so
/// directories on one disk share one budget and disks never throttle
/// each other. The first directory on a device probes it (with
/// auto_calibrate; a failed probe, or auto_calibrate=false, pins the
/// flag's numbers) and makes its VFS; later ones get the same. Startup
/// only, before any file on the device is opened: the device list is
/// read without a lock.
pub fn deviceVfs(
    allocator: std.mem.Allocator,
    io_cfg: Cfg,
    dir: String,
) !*const _vfs.VFS {
    try _vfs.createDirPath(dir);
    const dev = try _vfs.deviceOfPath(dir);
    for (g_devices.items) |d| {
        if (d.dev != dev) continue;
        log.info("{s} shares its device with {s}", .{ dir, d.path });
        return d.vfs;
    }

    const cfg = deviceConfig(allocator, io_cfg, pinnedConfig(io_cfg), dir);
    const bw = try allocator.create(_bandwidth.Limiter);
    bw.* = _bandwidth.Limiter.init(cfg);
    const v = try allocator.create(_vfs.VFS);
    v.* = _vfs.VFS.new(bw);
    try g_devices.append(allocator, .{
        .dev = dev,
        .path = dir,
        .vfs = v,
        .cfg = cfg,
    });

    return v;
}

/// The `--io` numbers as a limiter config.
fn pinnedConfig(io_cfg: Cfg) _bandwidth.Config {
    return .{
        .bytes_per_sec = io_cfg.bandwidth_bytes,
        .write_cost = io_cfg.write_cost,
        .read_ops_per_sec = io_cfg.iops,
        .write_depth = io_cfg.write_depth,
    };
}

/// The limiter config for the device holding `dir`: probed, or pinned.
fn deviceConfig(
    allocator: std.mem.Allocator,
    io_cfg: Cfg,
    pinned: _bandwidth.Config,
    dir: String,
) _bandwidth.Config {
    if (!io_cfg.auto_calibrate) return pinned;
    const p = runCalibration(allocator, dir) catch |err| {
        log.warn("disk calibration of {s} failed: {s}; using --io " ++
            "bandwidth_bytes={d}MiB write_cost={d} iops={d}", .{
            dir,                          @errorName(err),
            io_cfg.bandwidth_bytes >> 20, io_cfg.write_cost,
            io_cfg.iops,
        });
        return pinned;
    };
    // The probe sizes the budget; the depth is the flag's either way.
    var cfg = bwConfigFrom(p);
    cfg.write_depth = io_cfg.write_depth;
    log.info("disk calibrated: {s}: read {d} MiB/s, write {d} MiB/s, " ++
        "{d} iops; setting bandwidth_bytes={d}MiB write_cost={d} " ++
        "iops={d}", .{
        dir,                  p.read_bps >> 20,        p.write_bps >> 20,
        p.read_iops,          cfg.bytes_per_sec >> 20, cfg.write_cost,
        cfg.read_ops_per_sec,
    });
    return cfg;
}

/// Probe `data_dir`'s device. The probe file is written and read
/// O_DIRECT so the numbers are the device's, not the page cache's. On
/// tmpfs, which has no O_DIRECT, memory is the device, and its
/// bandwidth is the right one for the limiter.
pub fn runCalibration(a: std.mem.Allocator, data_dir: String) !Profile {
    const depot = try std.fmt.allocPrint(a, "{s}/{s}", .{
        data_dir, scratch_dir,
    });
    defer a.free(depot);

    try _vfs.createDirPath(depot);
    defer _vfs.deleteTree(depot) catch {};

    const path = try std.fmt.allocPrint(a, "{s}/{s}", .{
        depot, _lookahead.probe_object,
    });
    defer a.free(path);
    try fillProbeFile(a, path);

    var read_bps: u64 = 0;
    var write_bps: u64 = 0;
    var read_iops: u64 = 0;
    for (0..rounds) |_| {
        write_bps = @max(
            write_bps,
            try throughput(a, path, .write, request_size),
        );
        read_bps = @max(
            read_bps,
            try throughput(a, path, .read, request_size),
        );
        const small = try throughput(a, path, .read, iops_request_size);
        read_iops = @max(read_iops, small / iops_request_size);
    }
    if (read_bps == 0 or write_bps == 0) return error.CalibrationFailed;
    if (write_bps * stall_ratio < read_bps) {
        log.warn("{s}: writes at {d} MiB/s against reads at {d} MiB/s " ++
            "look like a drive stall; --io pins the numbers", .{
            data_dir, write_bps >> 20, read_bps >> 20,
        });
    }
    return .{
        .read_bps = read_bps,
        .write_bps = write_bps,
        .read_iops = read_iops,
    };
}

/// The limiter that fits `p`: one budget in device time, refilled at
/// the read bandwidth, where a write page costs as many read pages as
/// the device takes longer to write it than to read it, to the nearest
/// whole page, and an operation at least the pages the device moves
/// in the time one takes (`Limiter.pages_per_op`). Reads and writes share
/// the device, so the budget is shared; the ratios are the exchange
/// rates.
pub fn bwConfigFrom(p: Profile) _bandwidth.Config {
    const write_bps = @max(p.write_bps, 1);
    const ratio = (p.read_bps + write_bps / 2) / write_bps;
    const cost = std.math.clamp(ratio, 1, 255);
    return .{
        .bytes_per_sec = p.read_bps,
        .write_cost = @intCast(cost),
        .read_ops_per_sec = p.read_iops,
    };
}

/// The probe file: `probe_max` bytes, written O_DIRECT and synced, so
/// the reads that follow hit the device and not the page cache.
fn fillProbeFile(a: std.mem.Allocator, path: String) !void {
    const size: usize = @intCast(_lookahead.probe_max);
    const data = try a.alignedAlloc(u8, _vfs.page_alignment, size);
    defer a.free(data);
    @memset(data, 0x5A);
    const create: _vfs.FileOptions = .{
        .mode = .direct,
        .flags = .{ .truncate = true },
    };
    try _vfs.writeAndSync(path, data, create);
}

/// Bytes per second over 250ms with `depth` fibers, one per
/// worker, each issuing `size`-byte O_DIRECT requests at random
/// offsets of the probe file, back to back. One sample of `rounds`.
/// The file is opened once here: reads and writes are positional,
/// so every worker shares the descriptor.
fn throughput(
    a: std.mem.Allocator,
    path: String,
    kind: _vfs.IOKind,
    size: u64,
) !u64 {
    const file = try _vfs.openDirect(path, .{
        .mode = .direct,
        .flags = .{ .writable = kind == .write },
    });
    defer fiber.fs.submit(.close, file);

    var stop = std.atomic.Value(bool).init(false);
    var group = fiber.Group(anyerror!u64).init(a);
    defer group.deinit();
    // A worker that could not start leaves the ones before it running,
    // on `file` and `stop`: they are stopped and joined on every path.
    defer {
        stop.store(true, .release);
        _ = group.wait();
    }
    const t0 = utils.timestampNow(.monotonic, .nanos);
    for (0..depth) |i| {
        try group.spawn(.{ .worker_id = @intCast(i) }, worker, .{
            a, file, kind, size, &stop,
        });
    }
    fiber.sleepMs(250);
    stop.store(true, .release);

    var total: u64 = 0;
    for (group.wait()) |r| total += try r;

    const t1 = utils.timestampNow(.monotonic, .nanos);
    const elapsed_ns: u64 = @intCast(@max(t1 - t0, 1));
    const moved: u128 = @as(u128, total) * std.time.ns_per_s;
    const bps: u64 = @intCast(moved / elapsed_ns);
    log.debug("{s} at depth {d}: {d} MiB in {d} ms = {d} MiB/s", .{
        @tagName(kind),                  depth,     total >> 20,
        elapsed_ns / std.time.ns_per_ms, bps >> 20,
    });
    return bps;
}

/// One fiber's share of `throughput`: `size`-byte requests until
/// `stop`, the bytes moved returned.
fn worker(
    a: std.mem.Allocator,
    file: fiber.File,
    kind: _vfs.IOKind,
    size_in: u64,
    stop: *std.atomic.Value(bool),
) anyerror!u64 {
    const size: usize = @intCast(size_in);
    const buf = try a.alignedAlloc(u8, _vfs.page_alignment, size);
    defer a.free(buf);
    @memset(buf, 0xA5);

    const pages = (_lookahead.probe_max - size_in) / _vfs.page_size;

    var bytes: u64 = 0;
    while (!stop.load(.acquire)) {
        // A fresh handle per draw: it is the worker's, and this fiber
        // parks on every read below.
        const off = fiber.random().uintAtMost(u64, pages) *
            _vfs.page_size;
        var done: usize = 0;
        while (done < size) {
            const n = switch (kind) {
                .read => try fiber.fs.submit(.read, .{
                    .file = file,
                    .buf = buf[done..],
                    .offset = off + done,
                }),
                .write => try fiber.fs.submit(.write, .{
                    .file = file,
                    .data = buf[done..],
                    .offset = off + done,
                }),
            };
            if (n == 0) return error.ShortIo;
            done += n;
        }
        bytes += size;
    }
    return bytes;
}
