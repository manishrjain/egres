// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const builtin = @import("builtin");
const posix = std.posix;
const fiber = @import("zfiber");
const fs = fiber.fs;
const utils = @import("utils");
const String = utils.String;
const cache = @import("cache");
pub const bandwidth = @import("bandwidth.zig");
pub const store = @import("store.zig");
pub const Store = store.Store;
pub const ChunkCache = @import("chunkcache.zig").ChunkCache;
pub const Chunk = @import("chunkcache.zig").Chunk;
/// Decoded blocks of a store's objects, kept in memory by their
/// readers: the key and what a value holds are the reader's. A key
/// names an object of one store, so a cache serves one `Store`.
pub const BlockCache =
    cache.ShardedCache(u128, *utils.RefValue, .cost_and_overhead);
pub const Object = store.Object;
pub const sigv4 = @import("sigv4.zig");
pub const s3 = @import("s3.zig");
/// An S3 store for tests and the simulation; no server code names it.
pub const sims3 = @import("sims3.zig");
pub const lookahead = @import("lookahead.zig");
pub const calibrate = @import("calibrate.zig");

pub const Flags = struct {
    /// Open for reading and writing instead of read-only.
    writable: bool = false,
    /// Truncate an existing file instead of failing with O_EXCL.
    truncate: bool = false,
    /// Open with O_DSYNC so every `write()` returns only after the data
    /// (and any metadata required to read it back) is durable. Removes the
    /// need for an explicit `fdatasync` after each write — useful for small
    /// metadata files where the cost of a separate fsync syscall dominates
    /// the actual I/O. POSIX-portable; on macOS the kernel treats DSYNC
    /// like full SYNC, which is still correct (data is durable).
    dsync: bool = false,
    /// Reads land at random offsets: the kernel reads nothing ahead of
    /// them (POSIX_FADV_RANDOM on Linux, F_RDAHEAD off on macOS). For
    /// SST files read through the page cache, which readahead would
    /// fill with blocks no one asked for.
    random: bool = false,
};

pub const FileOptions = struct {
    mode: Mode = .default,
    flags: Flags = .{},
};

pub const page_size: usize = 4096;
pub const page_alignment = std.mem.Alignment.fromByteUnits(page_size);

pub const Mode = enum {
    default, // default via filesystem
    direct, // O_DIRECT, aligned reads/writes
    memory, // read entire file into owned buffer
};

/// The class of a read or write: which of the tenant's two buckets
/// pays, foreground's filled first. The current fiber's context
/// carries it (`fiber.ctx().class`), so nothing passes it down.
pub const IoClass = fiber.IoClass;

pub const IOKind = enum(u1) {
    read,
    write,
};

pub const ReadResult = struct {
    buf: ?[]align(page_size) u8,
    data: String,
    /// File offset of `data[0]`.
    offset: u64,
    allocator: std.mem.Allocator,

    pub fn free(self: ReadResult) void {
        if (self.buf) |b| self.allocator.free(b);
    }
};

pub const FileHandle = struct {
    file: ?fiber.File = null,
    file_size: u64,
    owned_buf: ?[]u8 = null, // memory mode: entire file read into this buffer
    buf_allocator: ?std.mem.Allocator = null, // for freeing owned_buf on close
    vfs: *const VFS,
    /// The limiter of the VFS this file was opened through, charged
    /// for every read and write through the handle.
    bw: *bandwidth.Limiter,
    /// fd was actually opened O_DIRECT (Linux + mode==.direct, no tmpfs
    /// fallback) → writes must be page-aligned, so `write` bounce-buffers
    /// unaligned data. False for default/mmap/memory handles.
    direct: bool = false,

    pub fn readAligned(
        self: FileHandle,
        allocator: std.mem.Allocator,
        offset: u64,
        len: usize,
    ) !ReadResult {
        // In-memory: slice from owned buffer (no allocation, no bandwidth).
        if (self.owned_buf) |buf| {
            return .{
                .buf = null,
                .data = buf[offset .. offset + len],
                .offset = offset,
                .allocator = allocator,
            };
        }

        // Round offset down to page boundary.
        const aligned_offset = offset & ~@as(u64, page_size - 1);
        const prefix: usize = @intCast(offset - aligned_offset);

        // Round total size up to page boundary.
        const aligned_size = std.mem.alignForward(usize, prefix + len, page_size);

        // Allocate page-aligned buffer for O_DIRECT compatibility.
        const buf = try allocator.alignedAlloc(u8, page_alignment, aligned_size);
        errdefer allocator.free(buf);

        const file = self.file.?;
        self.bw.grant(aligned_size, 1, .read);
        var total_read: usize = 0;
        while (total_read < aligned_size) {
            const rest = buf[total_read..];
            const n = try fs.submit(.read, .{
                .file = file,
                .buf = rest,
                .offset = aligned_offset + total_read,
            });
            total_read += n;
            // A short read is the end of the file: one more at that
            // offset is an EOF error, not zero bytes.
            if (n < rest.len) break;
        }

        // It's possible that buf was set up for a bigger read, but the file ended before that.
        // In that case, the end offset could be total_read.
        const end = @min(prefix + len, total_read);
        return .{
            .buf = buf,
            .data = buf[prefix..end],
            .offset = offset,
            .allocator = allocator,
        };
    }

    pub const ReadRequest = struct {
        offset: u64,
        len: usize,
        data: String = "", // filled by batchRead
        ctx: ?*anyopaque = null, // opaque pointer for caller use
        /// The file to read; `FileHandle.batchRead` fills it in,
        /// `VFS.batchRead` callers set it per request.
        file: fiber.File = undefined,
    };

    /// `VFS.batchRead` over this one file: every request reads it.
    pub fn batchRead(
        self: FileHandle,
        arena: *std.heap.ArenaAllocator,
        requests: []ReadRequest,
    ) !void {
        for (requests) |*req| req.file = self.file.?;
        return self.vfs.batchRead(self.bw, arena, requests);
    }

    pub fn write(
        self: FileHandle,
        data: String,
        offset: u64,
    ) !void {
        const file = self.file.?;

        // O_DIRECT requires the buffer ADDRESS, LENGTH, and file OFFSET to all
        // be page-aligned. Every direct-mode writer is in-tree and hands us an
        // aligned buffer at the source (the SST builder page-aligns + pads its
        // output; the snapshot-install path copies network data into an aligned
        // buffer first), so we assert the contract here rather than bounce-
        // buffer on every write — a violation fails loudly in debug instead of
        // opaquely with EINVAL.
        if (self.direct) {
            std.debug.assert(@intFromPtr(data.ptr) % page_size == 0);
            std.debug.assert(data.len % page_size == 0);
            std.debug.assert(offset % page_size == 0);
        }

        if (data.len == 0) return;
        // A direct write is a table or a snapshot, megabytes at once:
        // it goes in `write_chunk` pieces, one `write_depth` slot
        // each, so the device queue holds a bounded run of them and a
        // read waits behind a piece. Each piece is granted on its own,
        // before its slot: the meter then paces the pieces instead of
        // releasing the table in a burst, and a fiber parked on the
        // meter holds no slot. A buffered write, the WAL's, goes whole
        // and takes no slot.
        const piece_len = if (self.direct) bandwidth.write_chunk else data.len;
        var written: usize = 0;
        while (written < data.len) {
            const rest = data[written..];
            const piece = rest[0..@min(rest.len, piece_len)];
            self.bw.grant(piece.len, 1, .write);
            if (self.direct) self.bw.writes.enter();
            defer if (self.direct) self.bw.writes.leave();
            const n = try fs.submit(.write, .{
                .file = file,
                .data = piece,
                .offset = offset + written,
            });
            if (n == 0) return error.WriteFailed;
            written += n;
        }
        // Every chunk was written in full above; a mismatch here would
        // be a bug, surfaced as `error.ShortWrite` so the file is not
        // installed in the manifest as if it were complete.
        if (written != data.len) return error.ShortWrite;
    }

    /// fsync. After a failure the bytes written since the last sync
    /// may never reach the device, and a second sync can report success
    /// without them: the caller writes them again or gives the file up.
    pub fn sync(self: FileHandle) !void {
        const file = self.file orelse return;
        try fs.submit(.sync, .{ .file = file, .data_only = false });
    }

    /// fdatasync, errors propagated: the data and the metadata needed
    /// to read it back are durable on return. The WAL's durability point
    /// (raft/diskwal.zig); a failure here must reach the caller.
    pub fn syncData(self: FileHandle) !void {
        const file = self.file orelse return;
        try fs.submit(.sync, .{ .file = file, .data_only = true });
    }

    pub fn truncate(self: FileHandle, size: u64) !void {
        try fs.submit(.set_size, .{ .file = self.file.?, .length = size });
    }

    pub fn close(self: FileHandle) void {
        if (self.owned_buf) |b| {
            if (self.buf_allocator) |a| a.free(b);
            return; // memory-backed: no file to release
        }
        if (self.file) |file| fs.submit(.close, file);
    }
};

var g_limiter: bandwidth.Limiter = undefined;
var g_vfs: VFS = undefined;
var g_initialized = false;

/// Returns the global VFS instance. Lazily initialized with a generous-but-
/// finite default (1 TiB/s) — high enough to be effectively unthrottled
/// for any realistic disk workload. Call `VFS.initGlobal()` to override.
pub fn g() *VFS {
    if (!g_initialized) {
        g_limiter = bandwidth.Limiter.init(.{ .bytes_per_sec = 1024 * 1024 * 1024 * 1024 });
        g_vfs = .{ .bw = &g_limiter };
        g_initialized = true;
    }
    return &g_vfs;
}

/// A VFS is a device's view of the disk: every file opened through it
/// charges `bw`, the device's budget in device time, whatever the file
/// holds (SSTs, the WAL, the chunk cache). Each owner opens through
/// the VFS of its directory's device (`calibrate.deviceVfs`); `g()` is
/// the global one, for tests and files on no calibrated device.
pub const VFS = struct {
    bw: *bandwidth.Limiter,

    pub const Config = bandwidth.Config;

    /// Batch reads, across any files, into io_uring submissions of at
    /// most `max_batch_size` requests each. Allocates page-aligned
    /// buffers from the arena for O_DIRECT compatibility and fills each
    /// request's .data with the read result. Arena owns all internal
    /// buffers — no manual cleanup needed.
    // Max requests per io_uring submission. Must stay under the default
    // SQ depth (256) to avoid a race where flushing the SQ mid-add
    // triggers completions that prematurely signal the group.
    // Must stay under io_uring SQ depth (default 256). getSqe retries once
    // on SubmissionQueueFull, but if all SQEs are still in-flight, the retry
    // also fails. Keep a margin below 256 for other concurrent I/O.
    const max_batch_size: usize = 200;

    /// `bw` is the limiter of the device the requests' files are on:
    /// one batch, one device (a WAL's segments share its directory).
    pub fn batchRead(
        self: *const VFS,
        bw: *bandwidth.Limiter,
        arena: *std.heap.ArenaAllocator,
        requests: []FileHandle.ReadRequest,
    ) !void {
        if (requests.len == 0) return;

        // Process in chunks to stay within io_uring SQ depth.
        var offset: usize = 0;
        while (offset < requests.len) {
            const end = @min(offset + max_batch_size, requests.len);
            try self.batchReadChunk(bw, arena, requests[offset..end]);
            offset = end;
        }
    }

    fn batchReadChunk(
        self: *const VFS,
        bw: *bandwidth.Limiter,
        arena: *std.heap.ArenaAllocator,
        requests: []FileHandle.ReadRequest,
    ) !void {
        _ = self;
        const alloc = arena.allocator();

        // Bandwidth: acquire the chunk's bytes and operations before
        // submitting; each request is one operation on the device.
        {
            var total: usize = 0;
            for (requests) |r| total += r.len;
            bw.grant(total, requests.len, .read);
        }

        // One BatchOp + page-aligned buffer per request, heap-allocated from
        // the arena (fiber stacks are small). `read_batch` submits them all
        // in a single libxev submission, whatever files they name, and
        // parks once until every read completes.
        const ops = try alloc.alloc(fs.BatchOp, requests.len);
        const bufs = try alloc.alloc([]u8, requests.len);

        for (requests, 0..) |*req, i| {
            // Page-aligned offset and size for O_DIRECT compatibility.
            const aligned_offset = req.offset & ~@as(u64, page_size - 1);
            const prefix: usize = @intCast(req.offset - aligned_offset);
            const aligned_size =
                std.mem.alignForward(usize, prefix + req.len, page_size);

            bufs[i] = try alloc.alignedAlloc(u8, page_alignment, aligned_size);
            ops[i] = .{
                .file = req.file,
                .buf = bufs[i],
                .offset = aligned_offset,
            };
        }

        try fs.submit(.read_batch, .{ .alloc = alloc, .ops = ops });

        // Fill request .data fields from the aligned read buffers.
        for (requests, 0..) |*req, i| {
            _ = try ops[i].result;
            const prefix: usize = @intCast(req.offset & (page_size - 1));
            req.data = bufs[i][prefix .. prefix + req.len];
        }
    }

    /// Initialize the global VFS instance at `config`'s budget.
    pub fn initGlobal(config: Config) void {
        g_limiter = bandwidth.Limiter.init(config);
        g_vfs = .{ .bw = &g_limiter };
        g_initialized = true;
    }

    /// Create a VFS with a caller-owned limiter.
    pub fn new(limiter: *bandwidth.Limiter) VFS {
        return .{ .bw = limiter };
    }

    pub fn openFile(self: *const VFS, allocator: std.mem.Allocator, path: String, opts: FileOptions) !FileHandle {
        switch (opts.mode) {
            .default, .direct => {
                const file = try openDirect(path, opts);
                errdefer fs.submit(.close, file);

                return .{
                    .file = file,
                    .file_size = (try fs.submit(.stat, file)).size,
                    .vfs = self,
                    .bw = self.bw,
                    .direct = builtin.os.tag == .linux and opts.mode == .direct,
                };
            },
            .memory => {
                // Read once into a buffer through a plain fd, closed after:
                // the handle owns the bytes, not a file.
                const file = try openDirect(path, .{});
                defer fs.submit(.close, file);

                const file_size = (try fs.submit(.stat, file)).size;
                const buf = try allocator.alloc(u8, @intCast(file_size));
                errdefer allocator.free(buf);
                var off: usize = 0;
                while (off < buf.len) {
                    const n = try fs.submit(.read, .{
                        .file = file,
                        .buf = buf[off..],
                        .offset = off,
                    });
                    if (n == 0) return error.UnexpectedEof;
                    off += n;
                }
                return .{
                    .file_size = file_size,
                    .owned_buf = buf,
                    .buf_allocator = allocator,
                    .vfs = self,
                    .bw = self.bw, // never charged: no I/O after this
                };
            },
        }
    }

    pub fn createFile(self: *const VFS, path: String, opts: FileOptions) !FileHandle {
        if (opts.mode == .memory) return error.InvalidMode;

        var open_flags: posix.O = .{ .ACCMODE = .RDWR, .CREAT = true };
        if (opts.flags.truncate) {
            open_flags.TRUNC = true;
        } else {
            open_flags.EXCL = true;
        }
        if (builtin.os.tag == .linux and opts.mode == .direct) open_flags.DIRECT = true;
        if (opts.flags.dsync) open_flags.DSYNC = true;

        const file = fs.submit(.open, .{
            .path = path,
            .flags = open_flags,
            .mode = 0o644,
        }) catch |err| switch (err) {
            // tmpfs doesn't support O_DIRECT — fall back to plain open.
            error.BadPathName => return self.createFile(path, .{ .flags = opts.flags }),
            else => return err,
        };
        if (opts.mode == .direct) fs.submit(.no_cache, file);

        return .{
            .file = file,
            .file_size = 0,
            .vfs = self,
            .bw = self.bw,
            .direct = builtin.os.tag == .linux and opts.mode == .direct,
        };
    }
};

/// The device (`st_dev`) holding the directory `path`: what tells
/// directories on one disk from those on different ones.
pub fn deviceOfPath(path: String) !u64 {
    const file = try openDirect(path, .{});
    defer fs.submit(.close, file);
    return fs.submit(.device, file);
}

/// Create `path`, write `data` through the accounted FileHandle path,
/// fsync, and close — the durable whole-file write behind SST flushes
/// and dir-store puts. Callers whose buffers are page-aligned pass
/// `.direct` (the SST builders pad + align their output); arbitrary
/// heap buffers must use `.default` — direct-mode writes assert
/// alignment rather than bounce.
pub fn writeAndSync(
    path: String,
    data: String,
    opts: FileOptions,
) !void {
    const wh = try g().createFile(path, opts);
    defer wh.close();
    try wh.write(data, 0);
    try wh.sync();
}

// ═══════════════════════════════════════════════════════════════════════
// Module-level metadata ops
// ═══════════════════════════════════════════════════════════════════════
//
// These are control-plane operations: they don't go through bandwidth
// accounting or O_DIRECT semantics. Production code, tests, and tools all
// route through these so the project's "always use vfs" rule applies to
// the whole filesystem surface, not just data-plane I/O. Each one is a
// `fiber.fs` op underneath: fiber.fs is the one layer that reaches the
// kernel, and the one the simulation's disk replaces.

pub fn access(path: String) !void {
    try fs.submit(.access, path);
}

/// Recursive mkdir -p.
pub fn createDirPath(path: String) !void {
    try fs.submit(.create_dir_path, path);
}

/// A test's own directory: made and removed through the VFS and named
/// from `fiber.random()`, so under a sim the name replays with the seed
/// and the real disk is not touched. It sits in the build's cache
/// directory, relative to where the tests run, as `std.testing.tmpDir`
/// does: a real filesystem, where `/tmp` is often memory.
pub const TmpDir = struct {
    alloc: std.mem.Allocator,
    path: []u8,

    pub fn init(alloc: std.mem.Allocator) !TmpDir {
        const path = try std.fmt.allocPrint(
            alloc,
            ".zig-cache/tmp/{x:0>16}",
            .{fiber.random().int(u64)},
        );
        errdefer alloc.free(path);
        try createDirPath(path);
        return .{ .alloc = alloc, .path = path };
    }

    pub fn deinit(self: *TmpDir) void {
        deleteTree(self.path) catch {};
        self.alloc.free(self.path);
    }
};

/// Recursive delete.
pub fn deleteTree(path: String) !void {
    try fs.submit(.delete_tree, path);
}

pub fn renameFile(old_path: String, new_path: String) !void {
    try fs.submit(.rename, .{ .old_path = old_path, .new_path = new_path });
}

pub fn deleteFile(path: String) !void {
    try fs.submit(.delete_file, path);
}

/// Set a file's modification time, whole seconds since the Unix epoch.
/// For a test that ages a file without waiting: the orphan scans judge
/// by mtime.
pub fn setMtime(path: String, mtime_s: i64) !void {
    try fs.submit(.set_mtime, .{ .path = path, .mtime_s = mtime_s });
}

/// Directory fsync: the names made, renamed and deleted in `path`
/// are durable on return. On an error they may not be, and a caller
/// that goes on would lose a file to a power cut.
pub fn syncDir(path: String) !void {
    const file = try fs.submit(.open, .{
        .path = path,
        .flags = .{ .ACCMODE = .RDONLY, .DIRECTORY = true },
        .mode = 0,
    });
    defer fs.submit(.close, file);
    try fs.submit(.sync, .{ .file = file, .data_only = false });
}

/// Filesystem magic numbers (statfs `f_type`) that decide how a file is
/// best laid out; see raft/diskwal.zig `Prezero`.
pub const fs_magic = struct {
    pub const ext4: i64 = 0xef53;
    pub const xfs: i64 = 0x58465342;
    pub const zfs: i64 = 0x2fc12fc1;
    pub const btrfs: i64 = 0x9123683e;
    pub const tmpfs: i64 = 0x01021994;
};

/// The filesystem magic of `path` (statfs `f_type`), or null when it
/// cannot be read; the numbers above are what it is compared with.
pub fn fsMagic(path: String) ?i64 {
    return fs.submit(.fs_magic, path);
}

// ═══════════════════════════════════════════════════════════════════════
// High-level file-content helpers (one-shot create/read)
// ═══════════════════════════════════════════════════════════════════════
//
// These are convenience wrappers for test setup / small-file scenarios.
// For SST-style I/O, use `VFS.openFile` / `VFS.createFile` + `FileHandle`.

/// Create (truncating if it exists), write `data` in one shot, and fsync:
/// whole-file writers want the bytes durable, not dirty page cache — the
/// file store renames these into place as upload targets, and a rename
/// must never expose a name whose data could still be lost.
pub fn writeFile(path: String, data: String) !void {
    const file = try fs.submit(.open, .{
        .path = path,
        .flags = .{ .ACCMODE = .RDWR, .CREAT = true, .TRUNC = true },
        .mode = 0o644,
    });
    defer fs.submit(.close, file);
    var off: u64 = 0;
    while (off < data.len) {
        off += try fs.submit(.write, .{
            .file = file,
            .data = data[off..],
            .offset = off,
        });
    }
    try fs.submit(.sync, .{ .file = file, .data_only = false });
}

/// Open and read the whole file. Caller owns the returned buffer.
pub fn readFile(path: String, allocator: std.mem.Allocator) ![]u8 {
    const file = try openDirect(path, .{});
    defer fs.submit(.close, file);
    const info = try fs.submit(.stat, file);
    const buf = try allocator.alloc(u8, @intCast(info.size));
    errdefer allocator.free(buf);
    var off: u64 = 0;
    while (off < buf.len) {
        const n = try fs.submit(.read, .{
            .file = file,
            .buf = buf[off..],
            .offset = off,
        });
        if (n == 0) break;
        off += n;
    }
    return buf;
}

/// Stat a path for its size in bytes.
pub fn fileSize(path: String) !u64 {
    return (try fileStat(path)).size;
}

/// A file's size and its modification time in whole seconds since the
/// UTC epoch on the realtime clock.
pub const FileStat = struct { size: u64, mtime_s: i64 };

/// Stat one path. For a caller that needs a few files out of a large
/// directory: `listFiles(.stat)` stats every entry, this one only what is
/// asked.
pub fn fileStat(path: String) !FileStat {
    const file = try openDirect(path, .{});
    defer fs.submit(.close, file);
    const st = try fs.submit(.stat, file);
    return .{ .size = st.size, .mtime_s = st.mtime_s };
}

// ═══════════════════════════════════════════════════════════════════════
// Directory listing
// ═══════════════════════════════════════════════════════════════════════

/// One regular file in a listed directory or one object in a store: its
/// name (owned) and, when the listing was asked for it, its stat. The dir
/// backend's listing and an S3 `ListObjectsV2` result are one type.
pub const ObjectInfo = struct {
    name: String,
    /// Size and mtime. Null when the listing was taken with `.names`, so a
    /// caller that needs them cannot read a zero by mistake.
    stat: ?FileStat,
};

/// How much `listFiles` reports per entry. `names` is one readdir;
/// `stat` adds an open + stat + close per file, which over a data dir of
/// hundreds of thousands of SSTs is the whole cost of the listing.
pub const ListDetail = enum { names, stat };

/// Free a slice returned by `listFiles`, names included.
pub fn freeObjectInfos(alloc: std.mem.Allocator, infos: []const ObjectInfo) void {
    for (infos) |i| alloc.free(i.name);
    alloc.free(infos);
}

/// Every regular file directly in `dir`. Anything that is not a regular
/// file, a subdirectory or a symlink, is skipped. The one way to list a
/// directory above zfiber: `fiber.fs`'s `list` is the readdir
/// underneath, and only this function calls it. Caller releases the
/// result with `freeObjectInfos`.
///
/// With `.stat`, an entry that vanishes between the listing and its stat
/// is dropped, not an error: a concurrent writer is allowed.
pub fn listFiles(alloc: std.mem.Allocator, dir: String, detail: ListDetail) ![]ObjectInfo {
    const entries = try fs.submit(.list, .{ .alloc = alloc, .path = dir });
    defer fs.freeEntries(alloc, entries);

    var out: std.ArrayList(ObjectInfo) = .empty;
    errdefer {
        for (out.items) |info| alloc.free(info.name);
        out.deinit(alloc);
    }

    for (entries) |entry| {
        if (entry.kind != .file) continue;

        var stat: ?FileStat = null;
        if (detail == .stat) {
            const path = try std.fmt.allocPrint(alloc, "{s}/{s}", .{ dir, entry.name });
            defer alloc.free(path);
            stat = fileStat(path) catch continue;
        }

        const name = try alloc.dupe(u8, entry.name);
        errdefer alloc.free(name);
        try out.append(alloc, .{ .name = name, .stat = stat });
    }
    return out.toOwnedSlice(alloc);
}

/// Open a file according to `opts`. Honors `mode = .direct` (O_DIRECT,
/// Linux only) and `flags.{ writable, dsync }`. Falls back to a plain
/// open without O_DIRECT if the filesystem rejects it (e.g. tmpfs returns
/// EINVAL → BadPathName); the fallback keeps O_DSYNC because every fs we
/// care about supports it.
///
/// Takes `FileOptions` rather than expanding into one parameter per flag
/// so this function's signature stays stable as new flags are added.
/// Pub for the file store's calibration probe reads, which need O_DIRECT
/// without a FileHandle's bandwidth accounting.
pub fn openDirect(path: String, opts: FileOptions) !fiber.File {
    const direct_io = opts.mode == .direct;
    const accmode: posix.ACCMODE = if (opts.flags.writable) .RDWR else .RDONLY;
    var flags: posix.O = .{ .ACCMODE = accmode };
    if (builtin.os.tag == .linux and direct_io) flags.DIRECT = true;
    if (opts.flags.dsync) flags.DSYNC = true;

    const file = fs.submit(.open, .{
        .path = path,
        .flags = flags,
        .mode = 0,
    }) catch |err| switch (err) {
        error.BadPathName => {
            var fb: posix.O = .{ .ACCMODE = accmode };
            if (opts.flags.dsync) fb.DSYNC = true;
            return fs.submit(.open, .{ .path = path, .flags = fb, .mode = 0 });
        },
        else => return err,
    };

    if (direct_io) fs.submit(.no_cache, file);
    if (opts.flags.random and !direct_io) fs.submit(.advise_random, file);

    return file;
}
