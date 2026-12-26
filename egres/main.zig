// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const builtin = @import("builtin");
const raft = @import("raft");
const zdb = @import("zdb");
const fiber = @import("zfiber");
const pgwire = @import("pgwire");
const engine = @import("engine");
const sql = @import("sql");
const flags = @import("flags");
const utils = @import("utils");
const String = utils.String;
// The build-selected allocator backend (see `-Dallocator` in
// build.zig): jemalloc or mimalloc behind one adapter API, exactly one
// linked per binary. `galloc.kind` names it at comptime.
const galloc = @import("galloc");

pub const std_options = std.Options{
    // Debug lines (raft prints three per apply batch) are compiled out
    // of release builds: std.log filters at comptime.
    .log_level = if (builtin.mode == .debug) .debug else .info,
    // `2026-10-22T14:05:31.123456Z INFO  raft: ...`; see u/log.zig.
    .logFn = utils.log.logFn,
    // A release build says what it died of too: std turns this on by
    // itself only where safety checks are compiled in.
    .enable_segfault_handler = true,
};

/// The log's ring is written out before the panic message, so the
/// lines that led to it are in the file.
pub const panic = std.debug.FullPanic(panicFlushed);

fn panicFlushed(msg: []const u8, first_trace_addr: ?usize) noreturn {
    utils.log.flush();
    std.debug.defaultPanic(msg, first_trace_addr);
}

/// What std's crash handler calls on a fault: the log's ring first, as
/// for a panic, then a fiber's stack overflow named as one.
pub const debug = struct {
    pub fn handleSegfault(
        addr: ?usize,
        name: String,
        ctx: ?std.debug.CpuContextPtr,
    ) noreturn {
        utils.log.flush();
        fiber.handleSegfault(addr, name, ctx);
    }
};

/// A usage error's exit, after the log's ring is written out.
fn exit(code: u8) noreturn {
    utils.log.stop();
    std.process.exit(code);
}

/// `--listen` — where the server binds. Actual addresses are
/// `<host>:<port+offset>` for both raft and client. `offset` makes it
/// trivial to bring up N servers on one host without spelling out
/// per-node port assignments.
const ListenCfg = struct {
    host: String = "127.0.0.1",
    raft_port: u16 = 4210,
    client_port: u16 = 5210,
    sql_port: u16 = 3210,
    offset: u16 = 0,
    sql_backlog: u31 = 4096,

    pub const docs = .{
        .self = "Where the server listens. raft, admin (client), and SQL" ++
            " ports each get +offset.",
        .host = "Hostname/IP to bind the raft, admin, and SQL listeners on.",
        .sql_backlog = "Connections the kernel keeps for the SQL listener" ++
            " between the client's handshake and the server's accept." ++
            " When the queue is full the kernel drops the SYN, and that" ++
            " client waits 1 s to retry. The kernel caps the value at" ++
            " net.core.somaxconn.",
        .raft_port = "Base port for raft peer connections. Actual port =" ++
            " raft_port + offset.",
        .client_port = "Base port for the admin protocol. Actual port =" ++
            " client_port + offset.",
        .sql_port = "Base port for the SQL listener (pgwire protocol)." ++
            " Actual port = sql_port + offset.",
        .offset = "Added to every port. Convenient when running several" ++
            " servers on one host: offset=1 moves every port up by one.",
    };
};

/// `--shutdown` — the drain between the first signal and the stop (see
/// fiber.Shutdown and appMain).
const ShutdownCfg = struct {
    grace_ms: u32 = 10_000,

    pub const docs = .{
        .self = "How a SIGINT/SIGTERM ends the process: a drain, then" ++
            " the stop. A second signal stops at once.",
        .grace_ms = "Milliseconds the drain waits for the statements in" ++
            " flight to finish before the loops stop and the rest are" ++
            " failed.",
    };
};

/// `--raft` — Raft node identity and cluster wiring. `id` is required (must
/// be > 0). `seeds` is comma-separated; if empty, the node bootstraps as a
/// single-node cluster.
const RaftCfg = struct {
    id: u64 = 1,
    cluster_id: u64 = 1,
    seeds: String = "",
    tick_ms: u32 = 20,

    pub const docs = .{
        .self = "Raft identity and cluster wiring.",
        .id = "Raft node ID, above 0. A single node is 1.",
        .cluster_id = "Cluster ID for handshake gating.",
        .seeds = "Comma-separated raft addresses of existing peers. Empty =" ++
            " bootstrap as a single-node cluster.",
        .tick_ms = "Raft tick interval in milliseconds.",
    };
};

/// `--disk-cache` — the local-disk chunk cache for an s3 remote.
const DiskCacheCfg = struct {
    path: String = "",
    capacity_bytes: u64 = 0,
    chunk_bytes: u64 = 0,

    pub const docs = .{
        .self = "Pages of SSTs fetched from an s3 remote, kept on local" ++
            " disk.",
        .path = "The slot file. Empty = no disk cache.",
        .capacity_bytes = "What the slot file holds at most.",
        .chunk_bytes = "Chunk size: what a miss fetches from the remote" ++
            " and the unit of eviction, a power of two from 8KiB to" ++
            " 8MiB, fixed when the slot file is created. 0 = 128KiB.",
    };
};

/// `--store` — the object store that holds every SST: a compaction or
/// flush puts its output there before proposing the manifest change,
/// and every node reads SSTs from it. Required. A cluster's nodes must
/// share one (an s3 bucket, or a dir on a shared mount); a plain local
/// dir serves a single node. The dir is write-once blobs only — never
/// the WAL dir. Exactly one of `dir_path` and `s3_endpoint` is set.
const StoreCfg = struct {
    dir_path: String = "egres-data/store",
    s3_endpoint: String = "",
    s3_bucket: String = "",
    s3_prefix: String = "",
    s3_region: String = "",

    pub const docs = .{
        .self = "Object store holding every SST: dir_path, or the" ++
            " s3_* fields, which win when s3_endpoint is set.",
        .dir_path = "Directory the SSTs live in: local, or a shared mount" ++
            " such as NFS for a cluster. Under the working directory" ++
            " unless set.",
        .s3_endpoint = "S3-compatible endpoint URL: http://host[:port]" ++
            " or https://host[:port]. The scheme decides TLS; the host" ++
            " may be a DNS name or IP literal. E.g." ++
            " https://s3.us-west-2.amazonaws.com or" ++
            " http://127.0.0.1:8333. Creds via AWS_ACCESS_KEY_ID /" ++
            " AWS_SECRET_ACCESS_KEY, plus AWS_SESSION_TOKEN for" ++
            " temporary ones.",
        .s3_bucket = "Bucket name. Required with s3_endpoint.",
        .s3_prefix = "Optional key prefix inside the bucket (unreserved URI" ++
            " characters only).",
        .s3_region = "SigV4 signing region. Empty = taken from the" ++
            " endpoint host (s3.<region>.<domain>, else us-east-1)." ++
            " Set it for a host that carries none, such as R2 or a" ++
            " VPC endpoint.",
    };
};

fn parseSeedList(text: String, allocator: std.mem.Allocator) ![]const String {
    var list = std.ArrayList(String).empty;
    errdefer list.deinit(allocator);
    var it = std.mem.splitScalar(u8, text, ',');
    while (it.next()) |s| {
        if (s.len > 0) try list.append(allocator, s);
    }
    return list.toOwnedSlice(allocator);
}

/// Dump `--help` from the flag registry. flags.zig renders one line per
/// field with default + docstring, plus a header per registered module.
fn usage(alloc: std.mem.Allocator) void {
    var help: std.ArrayList(u8) = .empty;
    defer help.deinit(alloc);
    flags.g().writeHelpAll(&help) catch {};
    const io = utils.context.g().io;
    const stderr = std.Io.File.stderr();
    stderr.writeStreamingAll(io, help.items) catch {};
    stderr.writeStreamingAll(io, "\n" ++ probe_help ++ "\n") catch {};
}

const probe_help =
    \\Modes:
    \\  --help   this text
    \\  --probe  run the probes and exit: the disk calibration of every
    \\           data directory, and the store's ideal readahead (the
    \\           read size past which a request costs its transfer rather
    \\           than its round trip, for sizing a cache's chunks). The
    \\           numbers go to stdout; takes the same --store/--wal flags.
;

const log = std.log.scoped(.egres);

/// The default database, present from a node's very first boot — created by
/// the WAL's genesis entry (see `engine.Engine.open`), never at runtime.
/// The SQL layer owns the name (sessions with no database fall back to it).
const default_database = sql.default_database;

fn deinitWithLog(comptime msg: String, ptr: anytype) void {
    ptr.deinit();
    log.info("deinit: " ++ msg ++ " done", .{});
}

/// Bundle passed to appMain — the parsed-flags snapshots plus derived
/// fields. `raft_addr` / `client_addr` are computed from
/// `host:port+offset` once at startup and own their backing buffers.
/// `seeds` is the comma-split version of `raft.seeds`.
const Args = struct {
    listen: ListenCfg,
    raft: RaftCfg,
    shutdown: ShutdownCfg,
    data: zdb.config.Config,
    raft_addr: String,
    client_addr: String,
    seeds: []const String,
    wal_dir: String,
};

pub fn main(init: std.process.Init) !void {
    // The process allocator, counted (`mem`, the cache governor).
    utils.context.initGlobalWithAllocator(init, galloc.allocator());
    const allocator = utils.context.g().gpa;

    // The log's writer thread, up before any worker logs and down
    // after the last line below.
    try utils.log.start(allocator);
    defer utils.log.stop();
    defer log.info("shutdown complete", .{});

    // Fail fast if the gpa above ever stops routing to the build-selected
    // allocator: the embedded allocator policy, memory accounting, and
    // reclamation model all assume it.
    try galloc.verifyInUse(allocator);
    log.info("{s} in use: OK", .{galloc.kind});
    const argv = try utils.context.g().argv();
    raiseOpenFiles();

    // The in-tree fiber runtime. One worker per core; worker id 0 is the
    // dedicated `.raft` lane so raft loops get priority isolation, the rest
    // form the `.default` lane (client / compaction / snapshot work).
    // `run()` blocks this thread (worker 0) until `fiber.stop()`, which
    // `bootstrapAndStop` calls when bootstrap returns (i.e. on shutdown).
    var fiber_rt: fiber.Runtime = undefined;
    // num_workers/raft_workers omitted → auto: workers = CPU core count,
    // raft_workers = 2 at 8 or more (see fiber.runtime.raftWorkerCount). The
    // coarse clock reads time via `context.g().io`, already initialized above.
    try fiber_rt.init(allocator, .{});
    defer fiber_rt.deinit();
    log.info("runtime initialized: {d} workers", .{fiber_rt.workers.len});

    try fiber.spawnDetached(.{ .name = "bootstrap" }, bootstrapAndStop, .{ allocator, argv });
    fiber_rt.run();
    if (failed.load(.acquire)) return error.Failed;
}

/// Raises the open-file limit to the hard one. A shell hands out a
/// soft limit of 1,024 or so, and every tree keeps its table files
/// open, so a few hundred databases use that up.
fn raiseOpenFiles() void {
    var limit = std.posix.getrlimit(.NOFILE) catch |err| {
        log.warn("open-file limit: not read: {s}", .{@errorName(err)});
        return;
    };
    const was = limit.cur;
    // macOS refuses a soft limit above OPEN_MAX, whatever the hard one.
    const most = if (comptime builtin.os.tag.isDarwin())
        @min(limit.max, std.c.OPEN_MAX)
    else
        limit.max;
    if (most > was) {
        limit.cur = most;
        std.posix.setrlimit(.NOFILE, limit) catch |err| {
            log.warn("open-file limit: left at {d}: {s}", .{
                was, @errorName(err),
            });
            return;
        };
    }
    log.info("open-file limit: {d}, was {d}", .{ limit.cur, was });
}

/// Spawned on the default lane to drive process bootstrap. Stops the
/// runtime (unblocks `fiber_rt.run()` in `main`) whenever bootstrap
/// returns — normal shutdown or an early error.
fn bootstrapAndStop(allocator: std.mem.Allocator, argv: []const String) void {
    defer fiber.stop();
    bootstrap(allocator, argv) catch |err| {
        log.err("bootstrap failed: {s}", .{@errorName(err)});
        failed.store(true, .release);
    };
}

/// Bootstrap returned an error, a node that stopped on a failure
/// included: `main` exits non-zero.
var failed = std.atomic.Value(bool).init(false);

/// Scheduler knobs for A/B runs; the defaults are the measured-best
/// settings. See zfiber.Runtime.steal_lone / prepark_poll_us.
/// `--wal` — where the raft WAL lives and how its log files are laid
/// out. The WAL (with the raft snapshot and hard state) is the one thing
/// Egres keeps on local disk; SSTs live in `--store`. The layout
/// defaults suit a local SSD on any filesystem: `prezero=auto`
/// zero-fills log files on ext4 and xfs and skips it on ZFS, btrfs and
/// tmpfs.
const WalCfg = struct {
    dir: String = "egres-data/wal",
    log_file_bytes: u64 = 256 << 20,
    prezero: raft.diskwal.Prezero = .auto,
    max_spare_log_files: usize = 64,
    write_retry_ms: u64 = 10_000,

    pub const docs = .{
        .self = "Raft WAL location and log files (see raft/diskwal.zig" ++
            " OpenOptions).",
        .dir = "Directory holding the raft WAL. Under the working" ++
            " directory unless set.",
        .log_file_bytes = "Log file size; a record that would cross it" ++
            " rotates to a pre-created log file.",
        .prezero = "Zero-fill a log file when it is created so appends never" ++
            " grow the file: true for ext4/xfs, false for ZFS/btrfs/tmpfs," ++
            " auto decides by statfs.",
        .max_spare_log_files = "The most log files kept for reuse after a" ++
            " snapshot drops them. Fewer are kept when fewer were needed" ++
            " since the last snapshot, none on an idle node. 0 = never" ++
            " reuse. Only with prezero.",
        .write_retry_ms = "How long a failing log write is retried." ++
            " Past it the node stops and the process exits non-zero.",
    };
};

fn bootstrap(allocator: std.mem.Allocator, argv: []const String) !void {
    flags.initGlobal(allocator);
    defer flags.deinitGlobal();
    const live_listen = try flags.g().register("listen", ListenCfg);
    const live_raft = try flags.g().register("raft", RaftCfg);
    const live_shutdown = try flags.g().register("shutdown", ShutdownCfg);
    const live_zdb = try flags.g().register("zdb", zdb.config.Config);
    const live_store = try flags.g().register("store", StoreCfg);
    const live_memory = try flags.g().register(
        "memory",
        engine.governor.Cfg,
    );
    const live_disk_cache = try flags.g().register(
        "disk-cache",
        DiskCacheCfg,
    );
    const live_snapshot = try flags.g().register("snapshot", engine.SnapshotCfg);
    const live_runtime = try flags.g().register(
        "runtime",
        fiber.Runtime.Cfg,
    );
    const live_wal = try flags.g().register("wal", WalCfg);
    const live_io = try flags.g().register("io", zdb.vfs.calibrate.Cfg);

    // --help and --probe are modes, not settings: --help is terminal,
    // handled after registration so writeHelpAll has every module's
    // fields; --probe is taken off argv before the groups parse it.
    var probe = false;
    var settings: std.ArrayList(String) = .empty;
    defer settings.deinit(allocator);
    for (argv[1..]) |a| {
        if (std.mem.eql(u8, a, "--help") or std.mem.eql(u8, a, "-h")) {
            usage(allocator);
            return;
        }
        if (std.mem.eql(u8, a, "--probe")) {
            probe = true;
            continue;
        }
        try settings.append(allocator, a);
    }

    var leftover: std.ArrayList(String) = .empty;
    defer leftover.deinit(allocator);
    flags.g().parseArgv(settings.items, &leftover) catch |err| {
        log.err("flag parse failed: {s}", .{@errorName(err)});
        usage(allocator);
        exit(1);
    };
    if (leftover.items.len != 0) {
        log.err(
            "unexpected positional '{s}' — config goes through" ++
                " --listen/--raft/--zdb flags",
            .{leftover.items[0]},
        );
        usage(allocator);
        exit(1);
    }

    const listen = live_listen.cur();
    const raft_cfg = live_raft.cur();
    const shutdown_cfg = live_shutdown.cur();
    const zdb_cfg = live_zdb.cur();
    const store_cfg = live_store.cur();
    const memory_cfg = live_memory.cur();
    const disk_cache_cfg = live_disk_cache.cur();
    const wal_cfg = live_wal.cur();
    const io_cfg = live_io.cur();
    // The runtime is already up (main): its flags go on it directly,
    // before any listener spawns a connection fiber. The governor
    // re-applies them every tick.
    fiber.runtime().apply(live_runtime.cur());
    if (raft_cfg.id == 0 or wal_cfg.dir.len == 0) {
        log.err("--raft requires id (>0); --wal requires dir", .{});
        usage(allocator);
        exit(1);
    }
    if (!(memory_cfg.query_ratio > 0 and memory_cfg.query_ratio <= 1)) {
        log.err("--memory query_ratio must be in (0, 1]", .{});
        usage(allocator);
        exit(1);
    }
    // An endpoint selects S3; dir_path has a default, so it cannot.
    const store_dir = store_cfg.s3_endpoint.len == 0;
    if (store_dir and store_cfg.dir_path.len == 0) {
        log.err("--store needs dir_path or s3_endpoint", .{});
        exit(1);
    }
    if (!store_dir and store_cfg.s3_bucket.len == 0) {
        log.err("--store s3_endpoint requires s3_bucket", .{});
        exit(1);
    }
    if (store_dir and std.mem.eql(u8, store_cfg.dir_path, wal_cfg.dir)) {
        log.err("--store dir_path and --wal dir must differ", .{});
        exit(1);
    }

    // Resolve listen addresses from host + base port + offset.
    const raft_addr = try std.fmt.allocPrint(allocator, "{s}:{d}", .{ listen.host, listen.raft_port + listen.offset });
    defer allocator.free(raft_addr);
    const client_addr = try std.fmt.allocPrint(allocator, "{s}:{d}", .{ listen.host, listen.client_port + listen.offset });
    defer allocator.free(client_addr);
    // SQL (pgwire protocol) listen address.
    const sql_addr = try std.fmt.allocPrint(allocator, "{s}:{d}", .{ listen.host, listen.sql_port + listen.offset });
    defer allocator.free(sql_addr);

    const wal_dir = wal_cfg.dir;

    const seeds = try parseSeedList(raft_cfg.seeds, allocator);
    defer allocator.free(seeds);
    // This release runs a single node: no joining, and no membership
    // changes over the admin socket (AdminServer.handleConf).
    if (seeds.len > 0) {
        log.err("--raft seeds: joining a cluster is not available in" ++
            " this release; start without seeds", .{});
        return error.ClusteringDisabled;
    }
    const args: Args = .{
        .listen = listen,
        .raft = raft_cfg,
        .shutdown = shutdown_cfg,
        .data = zdb_cfg,
        .raft_addr = raft_addr,
        .client_addr = client_addr,
        .seeds = seeds,
        .wal_dir = wal_dir,
    };

    // The I/O limiters: one per device egres writes, each from its
    // disk's measured profile unless a flag pins it, held by the VFS
    // the files on that device open through. The probes run before
    // anything else touches the devices. An s3 remote has no SST
    // device; its chunk cache's is probed instead.
    const calibrate = zdb.vfs.calibrate;
    try calibrate.initGlobal(io_cfg);
    const wal_vfs = try calibrate.deviceVfs(allocator, io_cfg, wal_dir);
    const data_vfs = if (store_dir)
        try calibrate.deviceVfs(allocator, io_cfg, store_cfg.dir_path)
    else
        null;
    const cache_vfs = if (disk_cache_cfg.path.len == 0)
        null
    else
        try calibrate.deviceVfs(
            allocator,
            io_cfg,
            std.fs.path.dirname(disk_cache_cfg.path) orelse ".",
        );
    // The meter is for the store: the tenants split the device their
    // data is on, the store's or the chunk cache's under s3, and only
    // that device charges them. A WAL disk of its own is not metered.
    const tenant_vfs = data_vfs orelse cache_vfs orelse wal_vfs;
    tenant_vfs.bw.metered = true;
    fiber.meter.capacity.io_pages_per_s = tenant_vfs.bw.pages_per_sec;

    log.info(
        "starting egres id={d} cluster={d} raft={s} admin={s} sql={s} " ++
            "wal={s} tick={d}ms seeds={d}",
        .{
            raft_cfg.id,      raft_cfg.cluster_id, raft_addr,
            client_addr,      sql_addr,            wal_dir,
            raft_cfg.tick_ms, seeds.len,
        },
    );

    // The remote store every SST lives in.
    var store: zdb.vfs.Store = if (store_dir)
        try zdb.vfs.Store.initFile(
            allocator,
            store_cfg.dir_path,
            data_vfs.?,
        )
    else
        try zdb.vfs.Store.initS3(allocator, .{
            .endpoint = store_cfg.s3_endpoint,
            .bucket = store_cfg.s3_bucket,
            .prefix = store_cfg.s3_prefix,
            .region = store_cfg.s3_region,
            .cache = .{
                .path = disk_cache_cfg.path,
                .capacity_bytes = disk_cache_cfg.capacity_bytes,
                .chunk_bytes = disk_cache_cfg.chunk_bytes,
                .vfs = cache_vfs,
            },
        });
    defer store.deinit();
    if (store_dir) {
        log.info("store: dir {s}", .{store_cfg.dir_path});
    } else {
        log.info("store: s3 {s}/{s}/{s}", .{
            store_cfg.s3_endpoint, store_cfg.s3_bucket,
            store_cfg.s3_prefix,
        });
    }
    // `--probe`: the probes' numbers instead of the server. The disks
    // were probed by deviceVfs above; the store's readahead runs here.
    // Returning is the shutdown path, so the store above is closed on
    // the way out.
    if (probe) {
        var out: std.ArrayList(u8) = .empty;
        defer out.deinit(allocator);
        for (calibrate.devices()) |d| {
            try out.print(allocator, "disk {s}: bandwidth_bytes={d}MiB " ++
                "write_cost={d}\n", .{
                d.path, d.cfg.bytes_per_sec >> 20, d.cfg.write_cost,
            });
        }
        const la = try store.calibrateLookahead(zdb_cfg.block_bytes);
        try out.print(allocator, "store lookahead: {d} bytes ({d} KiB)\n", .{
            la, la >> 10,
        });
        const io = utils.context.g().io;
        try std.Io.File.stdout().writeStreamingAll(io, out.items);
        return;
    }
    // Initialize global metrics before anything that might increment them.
    // zdb owns storage-layer metrics; raft owns its own propose-phase
    // histograms — they live in separate Metrics structs but both surface
    // through /stats once the server's handleStats walks both globals.
    try zdb.metrics.initGlobal(allocator);
    defer zdb.metrics.deinitGlobal();
    try raft.metrics.initGlobal(allocator);
    defer raft.metrics.deinitGlobal();

    // The SST block cache, created before the engine opens its forest
    // so it outlives every open table. With blocks cached decompressed
    // here, tables open O_DIRECT: the page cache would otherwise hold
    // the same data twice.
    const mem = utils.host.memory();
    const total = engine.governor.resolveTotal(memory_cfg.total_bytes);
    // Starts at the cap the governor's first tick would set.
    const start_cap = engine.governor.startCap(total);
    var block_cache = try zdb.cache.ShardedCache(u128).init(
        allocator,
        @intCast(start_cap),
        16,
    );
    defer block_cache.deinit();
    store.setReadMode(.direct);
    store.setBlockCache(&block_cache);
    engine.governor.init(total, &block_cache, live_memory);
    log.info(
        "block cache governed under total {d} MiB resident (host " ++
            "memory {d} MiB via {s}); sst reads direct",
        .{ total >> 20, mem.bytes >> 20, mem.source },
    );

    zdb_cfg.validate() catch |err| {
        log.err("--zdb: invalid storage options: {s}", .{@errorName(err)});
        exit(1);
    };

    const node_opts: engine.Engine.OpenOptions = .{
        .wal_dir = wal_dir,
        .wal = .{
            .vfs = wal_vfs,
            .log_file_size = wal_cfg.log_file_bytes,
            .prezero = wal_cfg.prezero,
            .max_spare_log_files = wal_cfg.max_spare_log_files,
            .write_retry_ms = wal_cfg.write_retry_ms,
        },
        .raft = .{
            .id = raft_cfg.id,
            .cluster_id = raft_cfg.cluster_id,
            .listen_addr = raft_addr,
            .tick_interval_ms = raft_cfg.tick_ms,
            .learner = seeds.len > 0,
        },
        .store = &store,
        .database = default_database,
        .zdb_cfg = live_zdb,
        .snapshot_cfg = live_snapshot,
        .runtime_cfg = live_runtime,
    };
    // A snapshot is loaded by a start, and only there. A node that
    // takes the leader's, because its log fell behind what the leader
    // still has or the store lost its files, stops and is opened
    // again here, in the same process, on what its log names now.
    while (true) {
        const ended = try runNode(
            allocator,
            node_opts,
            &args,
            sql_addr,
            listen.sql_backlog,
        );
        switch (ended) {
            .stopped => return,
            .failed => return error.NodeFailed,
            .to_load => log.info(
                "opening the node again to load the leader's snapshot",
                .{},
            ),
        }
    }
}

const Ended = enum { stopped, failed, to_load };

/// One run of the node, from its log as it is to its stop: the
/// engine and the front-ends over it are opened, run and closed.
fn runNode(
    allocator: std.mem.Allocator,
    opts: engine.Engine.OpenOptions,
    args: *const Args,
    sql_addr: String,
    sql_backlog: u31,
) !Ended {
    // The replicated storage engine, one node of it: opens the raft WAL
    // (a new one gets its genesis entry, the default database), the
    // raft node and the forest, and wires the apply state machine and
    // the raft runtime between them.
    const eng = try engine.Engine.open(allocator, opts);
    defer deinitWithLog("engine", eng);

    // The admin protocol front-end over the engine.
    var admin_srv = try engine.AdminServer.init(eng, args.client_addr);
    defer deinitWithLog("admin_srv", &admin_srv);

    // The SQL front-end (pgwire protocol) over the same engine. Database
    // and table names live in the zdb manifest, so there is no separate SQL
    // store — DDL resolves names via the forest and proposes manifest
    // changes (see sql/server.zig).
    // Before the engine starts: it gives the engine the hook that feeds
    // the commit stream to its per-table state.
    const sql_srv = try sql.Server.create(eng, sql_addr, sql_backlog);
    defer deinitWithLog("sql_srv", sql_srv);

    log.info("all components initialized", .{});

    var handle = try fiber.spawn(
        .{ .name = "app-main" },
        appMain,
        .{ eng, &admin_srv, sql_srv, args },
    );
    handle.join();

    log.info("shutting down...", .{});
    // Read before the deferred teardown frees the node.
    if (eng.stoppedToLoad()) return .to_load;
    if (eng.node.shutdown.hasFailed()) return .failed;

    return .stopped;
}

/// Drives the node lifecycle: bring up transport, (optionally) join the
/// cluster, then hand off to the engine (recovery + loops) and register the
/// admin front-end, finally blocking until a shutdown signal.
fn appMain(
    eng: *engine.Engine,
    admin_srv: *engine.AdminServer,
    sql_srv: *sql.Server,
    args: *const Args,
) void {
    log.debug("inside appMain", .{});
    const node = eng.node;

    // Transport must be up before the cluster join (seeded nodes) and before
    // recovery fetches missing SSTs from the leader.
    node.initTransport() catch |err| {
        log.err("failed to init transport: {s}", .{@errorName(err)});
        return;
    };

    // Seeded nodes join before any loop runs, so they receive their
    // add_learner entry instead of bootstrapping as a single-node cluster.
    if (args.seeds.len > 0) {
        log.info("appMain: joining cluster via seeds", .{});
        eng.join(args.seeds) catch |err| {
            // Its id is one the cluster removed, and never takes
            // again: there is nothing for this node to wait for.
            if (err == error.NodeRemoved) {
                log.info("this node was removed from the cluster", .{});
                return;
            }
            // Started all the same, a node with no log elects
            // itself, a second cluster under the same id.
            log.err("cluster join failed: {s}", .{@errorName(err)});
            node.shutdown.fail();
            return;
        };
    }

    // The engine owns recovery + applyCommits + the raft/compaction/snapshot
    // loops; register the admin front-end into its loop group.
    eng.start() catch |err| {
        log.err("engine.start failed: {s}", .{@errorName(err)});
        return;
    };
    eng.spawnListener(
        "admin-listener",
        engine.AdminServer.runListener,
        .{admin_srv},
    ) catch |err| {
        log.err("appMain: spawn admin server failed: {s}", .{@errorName(err)});
        eng.stop();
        return;
    };
    // A node waiting for the leader's snapshot has nothing to answer
    // from; it stops once the snapshot is in, and is started again.
    if (!eng.awaitsSnapshot()) sql_srv.start() catch |err| {
        log.err("appMain: sql server start failed: {s}", .{@errorName(err)});
        eng.stop();
        return;
    };

    node.shutdown.install() catch |err| {
        log.err("appMain: installing signal handlers failed: {s}", .{@errorName(err)});
        eng.stop();
        return;
    };
    log.info("appMain: waiting for SIGINT/SIGTERM to shutdown", .{});
    // Blocks until SIGINT/SIGTERM starts the drain, or an internal fatal
    // path starts the stop outright. In the drain the SQL listener has
    // stopped accepting and no statement starts (Ctx.attach refuses),
    // while the loops keep running so the statements in flight commit.
    _ = node.shutdown.waitForStart(.drain, null);
    // A signal starts the drain; anything else, the stop outright:
    // the node failed, was removed from the cluster, or has a
    // snapshot to load.
    if (node.isShuttingDown())
        log.info("the node stopped itself", .{})
    else
        log.info(
            "received shutdown signal: draining {d} statements in flight",
            .{node.shutdown.activeCtxs()},
        );
    if (!node.shutdown.waitForActiveCtxs(args.shutdown.grace_ms)) {
        if (node.isShuttingDown())
            log.info("second signal: stopping now", .{})
        else
            log.warn("grace over: {d} statements still in flight", .{
                node.shutdown.activeCtxs(),
            });
    }

    // The stop: the node reacts on its own (`shutdownWatchLoop` closes
    // everything raft fibers park on) and the statements the grace cut
    // off fail at their next yield point (Ctx.maybeYield), so `stop`
    // only starts it, waits for the fibers to drain and fails the
    // proposals still in flight. Every statement the grace cut off then
    // runs its error path and exits while the databases it holds
    // pointers into exist. The deinits in main run after this returns.
    log.info("shutting down...", .{});
    const stops = stops_done.load(.acquire);
    fiber.spawnDetached(
        .{},
        shutdownWatchdog,
        .{ eng.allocator, stops },
    ) catch {};
    eng.stop();
    _ = stops_done.fetchAdd(1, .release);
    if (!node.shutdown.waitForActiveCtxs(args.shutdown.grace_ms))
        log.warn("{d} statements still in flight at exit", .{
            node.shutdown.activeCtxs(),
        });

    // main frees the servers next, under no session: each one is
    // ended here. One that outlasts the grace is stuck where the stop
    // does not reach it, on a store that never answers, and the
    // process ends with it rather than wait on it or free under it.
    const sql_ended = sql_srv.endSessions(args.shutdown.grace_ms);
    const admin_ended = admin_srv.endSessions(args.shutdown.grace_ms);
    if (sql_ended and admin_ended) return;

    log.warn("{d} sessions still open at exit: no teardown", .{
        sql_srv.openSessions() + admin_srv.openSessions(),
    });
    // Flushed, not stopped: the fibers left running still log.
    utils.log.flush();
    std.process.exit(if (node.shutdown.hasFailed()) 1 else 0);
}

/// The stops whose engine fibers have all exited: one for each run of
/// the node. `shutdownWatchdog` reads it.
var stops_done = std.atomic.Value(u64).init(0);

/// The loops and listeners exit within a second of the stop. When they
/// have not after ten, the parked fibers go to the log with their
/// traces: the admin listener, the usual way to that dump, is gone by
/// then, and a stop that hangs is otherwise opaque.
fn shutdownWatchdog(allocator: std.mem.Allocator, stops: u64) void {
    fiber.sleepMs(10_000);
    if (stops_done.load(.acquire) > stops) return;

    var aw: std.Io.Writer.Allocating = .init(allocator);
    defer aw.deinit();
    fiber.dumpFibers(fiber.runtime(), &aw.writer) catch |err| {
        log.err("shutdown stalled; fiber dump failed: {s}", .{
            @errorName(err),
        });
        return;
    };
    log.err("shutdown stalled for 10 s; parked fibers:\n{s}", .{
        aw.writer.buffered(),
    });
}
