// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const builtin = @import("builtin");
const fiber = @import("zfiber");
const galloc = @import("galloc");
const GuardAllocator = utils.GuardAllocator;
const context = utils.context;

// 0.16 helpers: std.Thread.Mutex / ResetEvent / time.nanoTimestamp are gone.
// These wrap std.Io.Mutex / Event / Timestamp using the process-wide `io`.
// Critical sections in this file are short / CPU-only, so the wrappers are
// safe to call from both fibers and the watchdog std.Thread.
inline fn ioOf() std.Io {
    return context.g().io;
}
inline fn nowNs() i128 {
    return std.Io.Timestamp.now(ioOf(), .real).nanoseconds;
}
fn mlock(m: *std.Io.Mutex) void {
    m.lockUncancelable(ioOf());
}
fn munlock(m: *std.Io.Mutex) void {
    m.unlock(ioOf());
}
fn timeoutNs(ns: u64) std.Io.Timeout {
    return .{ .duration = .{ .raw = std.Io.Duration.fromNanoseconds(@intCast(ns)), .clock = .awake } };
}

// Tty / Color were reorganized in 0.16 (→ std.Io.Terminal,
// detect() now takes io + env-var bools). Tests don't need color output to
// pass; stub the whole thing as no-op so the runner compiles. If we want
// color back later, swap the stub for a real Terminal-backed type.
const Tty = struct {
    pub const Color = enum {
        reset,
        dim,
        red,
        green,
        yellow,
        bright_red,
        bright_green,
        bright_yellow,
    };
    pub fn setColor(_: Tty, _: *std.Io.Writer, _: Color) !void {}
    pub fn detect() Tty {
        return .{};
    }
};
// Reach into the zfiber module rather than @import("bench.zig") so the
// runner and any test importing fiber.bench end up sharing the same
// module tree (avoids "file exists in two modules" errors).
const utils = @import("utils");
const bench = fiber.bench;
const String = utils.String;

// ════════════════════════════════════════════════════════════════════════
// Why we have our own test + bench runner
// ════════════════════════════════════════════════════════════════════════
//
// Zig ships a default test runner. `zig build test` invokes the test
// binary with `--listen=-`; the runner emits a structured event stream
// over stdout, and the build runner reads it into a summary tree. Fine
// for a small project. As egres grew we ran into limits — none fatal in
// isolation, but cumulative:
//
//   1. Test names hidden. Names exist in the IPC stream but the build
//      runner captures them into `+- run test 8 passed 7s`. To see
//      *which* test took 7s you had to run the cached binary directly
//      or maintain a parallel `test-trace` step with `stdio = .inherit`.
//
//   2. No concurrent execution. `zig test` runs tests serially. With
//      ~180 tests, a Debug suite was ~60s of mostly-sequential I/O.
//
//   3. Per-file `addTest()` plumbing. build.zig had ~250 lines of
//      stanzas — one `addTest()` per test file with module imports,
//      compression sources, dependency wiring. Adding a test file meant
//      editing build.zig.
//
//   4. No first-class benchmark support. We had four standalone
//      executables (bench-crc, bench-zio, bench-queue, bench-diskwal)
//      each with its own `pub fn main`, hand-tuned iteration counts,
//      and ad-hoc output format.
//
//   5. Test output interleaving. Once we did get concurrent execution,
//      `info(forest): foo` from one test would land between status
//      lines of another. No way to attribute log output to its test.
//
// What owning the runner gets us
// ────────────────────────────────────────────────────────────────────
//
//   • Visible names + timings on every line — no IPC dance:
//       [142/178]  zdb.cache_test    Cache basic put/get round-trip ... OK (5ms)
//
//   • Concurrent execution via fibers gated by a semaphore (default
//     max(2, cpu_count/2)). On a 32-core box the suite drops from ~60s
//     serial to ~8s with default parallelism.
//
//   • Auto-discovery. build.zig walks the source tree for `*_test.zig`
//     and `*_bench.zig` and feeds the union into a single test artifact.
//     New test files are picked up without touching build.zig.
//
//   • Per-fiber log capture. `std.log` calls are routed to a per-task
//     buffer (looked up via `fiber.currentFiberOrNull`) and printed
//     indented under each test's status line — concurrent output stops
//     interleaving.
//
//   • Color. OK green, FAIL red, SKIP yellow, dim prefix/timing/log
//     lines. Auto TTY detection respects `NO_COLOR` and `CLICOLOR_FORCE`.
//
//   • Stack trace on FAIL. Error return trace dumps right under the
//     FAIL line, so you see exactly which `try std.testing.expect…`
//     blew up.
//
//   • Auto-retry of failures. Tests that fail under heavy parallelism
//     but pass on serial retry are tagged `flaky` and don't break CI.
//     Tests that fail twice stay failed.
//
//   • Prefix-gated test classes. `BIG: ` for slow tests, `BENCH: ` for
//     benchmarks. `zig build test` runs the regular set; `zig build
//     bench` runs only benches in ReleaseFast mode.
//
//   • Go-style benchmark framework. `BENCH:` tests get a `*Bench`
//     handle: `b.n` (auto-tuned to ~200ms target), `b.alloc` (no
//     leak-tracking overhead), `b.resetTimer()` for setup/measure
//     boundary, `b.addBytes(n)` for throughput tracking. Output reports
//     ns/op, MiB/s, iter count, total bytes, sample duration in
//     fixed-width columns.
//
//   • Runtime flags: `--filter`, `--parallel`, `--bigtest`,
//     `--only-bench`, `--help`. No rebuild to re-target a subset.
//
//   • One binary, one entry point: `zig build test` and `zig build
//     bench`. The fan-out of `test-zdb`, `test-raft`, `test-zbuf`,
//     `bench-crc`, `bench-zio`, etc. is gone.
//
// What we gave up
// ────────────────────────────────────────────────────────────────────
//
//   • IPC build-cache integration. The build runner can't show `cached`
//     for our test step because we don't speak its event protocol. The
//     test binary still benefits from compile cache (incremental); only
//     the *run* always re-executes. Acceptable — the run is fast.
//
//   • `std.debug.print` capture. Zig 0.15's stdlib has no hook for it
//     (writes to a global stderr writer via `std.Progress`). Tests that
//     want attributed output should use `std.log.scoped(...).info(...)`
//     instead. Three test-side `std.debug.print` calls were converted.
//
// Other notes
// ────────────────────────────────────────────────────────────────────
//
// Tests run in `builtin.test_functions` order. Empirical: explicit
// duration-sorted (longest-first) ordering clustered heavy tests at the
// start and made wall time *worse*. Trust the natural order.
//
// CLI flags (forwarded via `zig build test -- ...`):
//   --filter <substr>   Run only tests whose name contains <substr>.
//   --exclude <substr>  Skip tests whose name contains <substr> (composes with --filter).
//   --bigtest           Include `BIG: ...` prefixed tests.
//   --only-bench        Run only `BENCH: ...` tests (used by `zig build bench`).
//   --parallel <N>      Concurrent test fibers. 0 (default) = max(2, cpu_count/2).
//   --workers           Print the runtime's per-worker CPU / wake-path dump after the summary.

/// Override the Io instance that `std.debug` (including `defaultPanic`)
/// uses. The default — `Io.Threaded.global_single_threaded` — is
/// explicitly documented as "does not support concurrency". When
/// multiple fiber-worker threads panic concurrently, they all hit
/// that single-threaded Io and race on its internal state, ending
/// up with corrupted writer pointers (page-aligned `0x...0000`
/// junk) and SEGV inside `Io.Writer.write` deep in the panic-print
/// path. We point it at `std.testing.io_instance` (a real multi-
/// threaded `Io.Threaded.init`) so concurrent panics print safely.
pub const std_options_debug_threaded_io: ?*std.Io.Threaded = &std.testing.io_instance;

/// Custom panic handler. Default `defaultPanic` walks the stack via
/// `Dwarf.SelfUnwinder`, which has thread-safety bugs we hit under
/// heavy parallel test load. This minimal hook writes msg +
/// first_trace_addr (the panic call-site) directly to stderr via
/// raw `write` syscall, then aborts. Resolve the address with:
///   addr2line -fipCe <binary> <addr>
fn minimalPanic(msg: String, first_trace_addr: ?usize) noreturn {
    const marker = "[MINIMAL_PANIC_FIRED]\n";
    _ = rawWrite(marker);
    // 4 KiB so a long DOUBLE_PUSH ring dump (~800-1200 bytes) fits.
    // Without this, `rawStderrPrint`'s `bufPrint` returns an empty
    // slice on overflow and we see only "[MINIMAL_PANIC_FIRED]" with
    // no body.
    var buf: [4096]u8 = undefined;
    const tid = std.Thread.getCurrentId();
    const trace_addr = first_trace_addr orelse 0;
    rawStderrPrint(&buf, "\nthread {d} panic: {s}\n  first_trace_addr: 0x{x}\n", .{ tid, msg, trace_addr });
    std.process.abort();
}
pub const panic = std.debug.FullPanic(minimalPanic);

/// A test that runs a fiber off its stack is told so.
pub const debug = struct {
    pub const handleSegfault = fiber.handleSegfault;
};

pub const std_options: std.Options = .{
    .logFn = capturingLogFn,

    // ON. This was OFF for a long time because Zig's `Dwarf.SelfUnwinder` used
    // to race under our multi-worker runtime — concurrent `captureCurrentStack-
    // Trace` calls (one per `std.testing.allocator` alloc) SEGV'd in
    // `nextInner` on shared, unlocked FDE/CIE caches. Zig 0.16.0 fixed it:
    // `SelfInfo` now holds an `Io.RwLock` (serializes module load/lookup) and
    // `SelfUnwinder.nextInner` takes a caller-owned `*const CacheEntry` plus
    // per-call unwinder state, so concurrent walks share nothing mutable.
    // Verified: 18 full-suite runs at parallel=16, zero crashes; and the
    // per-alloc unwind cost is lost in the noise (wall time is dominated by a
    // few heavy disk/compute tests, not allocation count). Keeping it on so
    // `std.testing.allocator` records "allocated at:" traces for leaks — real
    // leak-debugging value at no measurable cost. (`runFiberOne` independently
    // prints raw `@errorReturnTrace()` addresses on FAIL; resolve offline with
    // `addr2line`.) If a `SelfUnwinder` race ever resurfaces, flip back to false.
    .allow_stack_tracing = true,
    // A crash says what it was in a ReleaseFast run too, where std
    // leaves the handler off.
    .enable_segfault_handler = true,
};

const default_parallel: u6 = 0;

fn resolveParallel(p: u6) u6 {
    if (p != 0) return p;
    // Half the cores by default — leaves CPU headroom for tests that fork
    // their own threads/fibers (e.g., bandwidth tests, ShardedCache concurrent
    // test) and reduces the timing-sensitive flake rate. Floor of 2 so single-
    // and dual-core boxes still get some parallelism.
    const n = std.Thread.getCpuCount() catch return 2;
    return @intCast(@max(2, @min(n / 2, 64)));
}

const Args = struct {
    filter: ?String = null,
    exclude: ?String = null,
    run_big: bool = false,
    only_bench: bool = false,
    /// `HANG:`-prefixed tests are watchdog smoke tests that intentionally
    /// never finish. Excluded by default — pass `--run-hang` to include
    /// them, e.g. to verify dump cadence and the `--wd-kill-s` exit.
    run_hang: bool = false,
    parallel: u6 = default_parallel,
    /// `--sim-seed`: the deterministic simulation (`fiber.InitOptions.sim`):
    /// one worker, seeded pick, virtual time, offload ops inline. The
    /// summary prints the dispatch trace hash; two runs of one seed over
    /// tests without real I/O print the same one (scripts/sim_check.sh).
    sim_seed: ?u64 = null,
    sim_sched: fiber.sim.Sched = .random,
    /// `--sim-faults`: every disk fault kind at this rate per thousand.
    sim_faults: u16 = 0,
    /// `--sim-until`: virtual ms the run may take before it ends as
    /// stuck, with every parked fiber printed.
    sim_until_ms: ?u64 = null,
    /// Watchdog tunables. `wd_stuck_tick_s` is one knob serving two
    /// purposes — dump threshold AND tick interval — so cadence is
    /// always one-dump-per-window. `wd_kill_s = 0` disables the kill.
    wd_stuck_tick_s: u64 = 20,
    wd_kill_s: u64 = 300,
    /// Page-isolate the fiber runtime allocator with a `GuardAllocator` so a
    /// use-after-free / overflow into runtime memory faults AT the write (the
    /// work-stealing wild-write hunt). Slow; off by default.
    guard: bool = false,
    /// Print `fiber.dumpWorkerCpu` (per-worker CPU time, ring capacities,
    /// wake-path counters) after the summary — the same dump the server's
    /// admin `workers` command writes. Off by default; it is noise unless
    /// the scheduler itself is what's being looked at.
    workers: bool = false,
};

const Counters = struct {
    passed: std.atomic.Value(u32) = .{ .raw = 0 },
    failed: std.atomic.Value(u32) = .{ .raw = 0 },
    skipped: std.atomic.Value(u32) = .{ .raw = 0 },
};

// ---------------------------------------------------------------------------
// Per-fiber std.log capture (Option A).
//
// std.options.logFn intercepts every `std.log.info(...)` etc. call. We look
// up the running fiber and write into a buffer registered under that
// fiber. The runner then prints the captured lines indented under each
// test's status. logs from contexts without a registered buffer (runtime
// internals, runner setup) fall through to the default stderr writer.
// ---------------------------------------------------------------------------

const FiberLog = struct {
    bytes: std.ArrayList(u8) = .empty,
    overflowed: bool = false,

    const max_size: usize = 1 * 1024 * 1024; // 1 MiB cap per test
};

// Map keyed on the current `*Fiber` pointer (cast to usize for AutoHashMap).
// Multi-threaded: fiber workers live on separate OS threads and call into
// logFn from any of them. A std.Io.Mutex (not a fiber.Mutex) because logFn
// must work in any context, including when the scheduler is mid-handoff.
var log_map_mu: std.Io.Mutex = .init;
var log_map: ?std.AutoHashMap(usize, *FiberLog) = null;

/// Set in `main()` before the runtime starts; read from `runFiberOne`/
/// `runFiberBench` after each test completion to bump the no-progress timer.
/// A global is simpler than threading a pointer through the driver and its
/// `FiberCtx`; null until set so a unit-test runner without a
/// watchdog (none today, but easy to imagine) is a no-op call.
var thread_watchdog: ?*ThreadWatchdog = null;

/// `--verbose` flag: print "STARTING <name>" before each test runs.
/// Off by default; flip on to diagnose wedges so the log shows which
/// fiber entered the test body but never finished.
var verbose_start: bool = false;

/// Identity used to key per-fiber log buffers. Every test runs as a
/// `fiber.Fiber`; its pointer (cast to usize) doubles as a unique key.
fn currentLogKey() ?usize {
    if (fiber.currentFiberOrNull()) |f| return @intFromPtr(f);
    return null;
}

fn registerFiberLog(log: *FiberLog) void {
    const key = currentLogKey() orelse return;
    mlock(&log_map_mu);
    defer munlock(&log_map_mu);
    if (log_map) |*m| m.put(key, log) catch {};
}

fn unregisterFiberLog() void {
    const key = currentLogKey() orelse return;
    mlock(&log_map_mu);
    defer munlock(&log_map_mu);
    if (log_map) |*m| _ = m.remove(key);
}

fn lookupFiberLog() ?*FiberLog {
    const key = currentLogKey() orelse return null;
    mlock(&log_map_mu);
    defer munlock(&log_map_mu);
    if (log_map) |*m| return m.get(key);
    return null;
}

fn capturingLogFn(
    comptime message_level: std.log.Level,
    comptime scope: @EnumLiteral(),
    comptime format: String,
    args: anytype,
) void {
    const log = lookupFiberLog() orelse {
        std.log.defaultLog(message_level, scope, format, args);
        return;
    };
    if (log.bytes.items.len > FiberLog.max_size) {
        log.overflowed = true;
        return;
    }
    const level_txt = comptime message_level.asText();
    const prefix2 = if (scope == .default) ": " else "(" ++ @tagName(scope) ++ "): ";
    log.bytes.print(std.heap.page_allocator, level_txt ++ prefix2 ++ format ++ "\n", args) catch {};
}

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

const help_text =
    \\Usage: zig build test [-- <runner-flags>]
    \\
    \\Runs every discovered test (`*_test.zig`, `test.zig`, plus a few extras)
    \\in one binary, on the in-tree fiber runtime so test bodies can use fiber
    \\APIs without setting up their own runtime. Tests run concurrently as fibers.
    \\
    \\std.log output is captured per-test and printed indented under each
    \\test's status line. std.debug.print is NOT captured (no stdlib hook in
    \\Zig 0.15) — use std.log for attributed output.
    \\
    \\Flags (forward via `zig build test -- ...`):
    \\  --filter <substr>   Run only tests whose name contains <substr>.
    \\  --exclude <substr>  Skip tests whose name contains <substr> (composes with --filter).
    \\  --bigtest           Include `BIG: …` prefixed tests (slow, opt-in).
    \\  --only-bench        Run only `BENCH: …` tests (used by `zig build bench`).
    \\  --run-hang          Include `HANG: …` tests — never finish; exist to
    \\                      exercise the process-level watchdog. Default run
    \\                      gets killed at --wd-kill-s.
    \\  --parallel <N>      Concurrent test fibers. 0 (default) = max(2, cpu_count/2).
    \\  --sim-seed <N>      Deterministic simulation: one worker, seeded pick,
    \\                      virtual time. Prints the dispatch trace hash.
    \\  --sim-sched <S>     The sim's pick: random, priority_random,
    \\                      priority_fifo.
    \\  --sim-faults <N>    Every simulated disk fault at N per thousand
    \\                      ops; the unit suite expects 0.
    \\  --sim-until <MS>    End the run as stuck, exit code 3, once it has
    \\                      taken MS virtual ms. Prints every parked fiber.
    \\  --verbose           Print "STARTING <name>" before each test (debug wedges).
    \\  --workers           Print the per-worker CPU / wake-path dump after the summary.
    \\  --wd-stuck-tick-s <N> Watchdog: dump threshold AND tick interval, seconds (default 20).
    \\  --wd-kill-s <N>     Abort process after N seconds of no progress (default 300; 0 disables).
    \\  --help, -h          Show this help and exit.
    \\
    \\Examples:
    \\  zig build test                          # default suite (skips BIG:/BENCH:)
    \\  zig build test -- --bigtest             # include the slow tests
    \\  zig build test -- --filter "forest:"    # only forest tests
    \\  zig build test -- --exclude pgwire      # skip every pgwire test
    \\  zig build bench                         # run benchmarks (always ReleaseFast)
    \\
;

fn parseArgs(alloc: std.mem.Allocator) !Args {
    var args: Args = .{};
    const argv = try context.g().argv();
    _ = alloc;
    var i: usize = 1;
    while (i < argv.len) : (i += 1) {
        const a = argv[i];
        if (std.mem.eql(u8, a, "--help") or std.mem.eql(u8, a, "-h")) {
            std.debug.print("{s}", .{help_text});
            std.process.exit(0);
        } else if (std.mem.eql(u8, a, "--filter") and i + 1 < argv.len) {
            args.filter = argv[i + 1];
            i += 1;
        } else if (std.mem.eql(u8, a, "--exclude") and i + 1 < argv.len) {
            args.exclude = argv[i + 1];
            i += 1;
        } else if (std.mem.eql(u8, a, "--bigtest")) {
            args.run_big = true;
        } else if (std.mem.eql(u8, a, "--only-bench")) {
            args.only_bench = true;
        } else if (std.mem.eql(u8, a, "--run-hang")) {
            args.run_hang = true;
        } else if (std.mem.eql(u8, a, "--parallel") and i + 1 < argv.len) {
            args.parallel = try std.fmt.parseInt(u6, argv[i + 1], 10);
            i += 1;
        } else if (std.mem.eql(u8, a, "--sim-seed") and i + 1 < argv.len) {
            args.sim_seed = try std.fmt.parseInt(u64, argv[i + 1], 10);
            i += 1;
        } else if (std.mem.eql(u8, a, "--sim-sched") and i + 1 < argv.len) {
            const Sched = fiber.sim.Sched;
            args.sim_sched = std.meta.stringToEnum(Sched, argv[i + 1]) orelse {
                std.debug.print(
                    "--sim-sched: random, priority_random, priority_fifo\n",
                    .{},
                );
                std.process.exit(2);
            };
            i += 1;
        } else if (std.mem.eql(u8, a, "--sim-faults") and i + 1 < argv.len) {
            args.sim_faults = try std.fmt.parseInt(u16, argv[i + 1], 10);
            i += 1;
        } else if (std.mem.eql(u8, a, "--sim-until") and i + 1 < argv.len) {
            args.sim_until_ms = try std.fmt.parseInt(u64, argv[i + 1], 10);
            i += 1;
        } else if (std.mem.eql(u8, a, "--guard")) {
            args.guard = true;
        } else if (std.mem.eql(u8, a, "--workers")) {
            args.workers = true;
        } else if (std.mem.eql(u8, a, "--verbose")) {
            verbose_start = true;
        } else if (std.mem.eql(u8, a, "--wd-stuck-tick-s") and i + 1 < argv.len) {
            args.wd_stuck_tick_s = try std.fmt.parseInt(u64, argv[i + 1], 10);
            i += 1;
        } else if (std.mem.eql(u8, a, "--wd-kill-s") and i + 1 < argv.len) {
            args.wd_kill_s = try std.fmt.parseInt(u64, argv[i + 1], 10);
            i += 1;
        } else {
            std.debug.print("test_runner: unknown arg: {s}\n\n{s}", .{ a, help_text });
            std.process.exit(2);
        }
    }
    return args;
}

// ---------------------------------------------------------------------------
// Test execution
// ---------------------------------------------------------------------------

// Fixed column widths. Test names overflowing these will push the line
// right but won't bloat the column for everyone else.
const prefix_width: usize = 10; // "[NNN/NNN] " up to 999 tests
const module_width: usize = 28; // longest module today: "engine.admin_test" (17)
const bench_name_width: usize = 50; // longest BENCH name today: ~45 chars
const bench_nsop_width: usize = 12; // right-aligned ns/op column
const bench_tput_width: usize = 12; // right-aligned throughput column
const bench_iters_width: usize = 8; // right-aligned iters column
const bench_total_width: usize = 10; // right-aligned total-bytes column
const bench_dur_width: usize = 9; // right-aligned sample-duration column

/// Bookkeeping for the watchdog dump. `list` holds tests that have
/// passed the watermark wait and entered the test body — i.e.
/// "actually running" fibers, never queued ones. `queued` and
/// `total`/`completed` give the dump enough context to say "of N
/// kept, K completed, R running, Q still queued".
///
/// Guarded by a `std.Io.Mutex` for cross-fiber writes; the std.Thread
/// watchdog grabs it via `mlock` (an `lockUncancelable`-on-fiber-or-
/// thread shim) — critical sections here are pure CPU (no yields), so
/// it's safe to take the io-mutex from a thread.
const RunningSet = struct {
    mu: std.Io.Mutex = .init,
    list: std.ArrayList(Entry) = .empty,
    /// Spawned-but-not-yet-past-the-watermark-wait count. Incremented
    /// before `watermark.waitForUntimed` and decremented immediately
    /// after, so at any instant: `queued + list.len + completed ≈ total`.
    queued: std.atomic.Value(u32) = .init(0),
    /// Completed-test counter pointer (shared with FiberCtx.seq) and
    /// the total test count for the current round. Null while no round
    /// is active. Used only by the watchdog for the dump header — not
    /// load-bearing for correctness.
    completed: ?*std.atomic.Value(u32) = null,
    total: u32 = 0,

    const Entry = struct {
        name: String,
        start_ns: i128,
    };

    fn add(self: *RunningSet, name: String) void {
        mlock(&self.mu);
        defer munlock(&self.mu);
        self.list.append(std.heap.page_allocator, .{
            .name = name,
            .start_ns = nowNs(),
        }) catch {};
    }

    fn remove(self: *RunningSet, name: String) void {
        mlock(&self.mu);
        defer munlock(&self.mu);
        for (self.list.items, 0..) |t, i| {
            if (t.name.ptr == name.ptr and t.name.len == name.len) {
                _ = self.list.orderedRemove(i);
                return;
            }
        }
    }

    fn deinit(self: *RunningSet) void {
        self.list.deinit(std.heap.page_allocator);
    }
};

/// One write of `bytes` to stderr (fd 2) through libc, bypassing
/// std.Io so it works when the fiber runtime is wedged. Bytes written,
/// or null on error / nothing written ("stop trying").
fn rawWrite(bytes: String) ?usize {
    const rc = std.c.write(2, bytes.ptr, bytes.len);
    if (rc <= 0) return null;
    return @intCast(rc);
}

/// Format into `buf` and write to stderr (fd 2) via `rawWrite` —
/// bypasses std.Io entirely. Used by the watchdog
/// so its dumps land even when the runtime itself is wedged (the previous
/// File.stderr().writer path would have blocked on the runtime's io).
/// Truncates silently if the formatted string exceeds the buffer
/// or the syscall returns an error.
fn rawStderrWriteAll(bytes: String) void {
    var written: usize = 0;
    while (written < bytes.len) {
        written += rawWrite(bytes[written..]) orelse return;
    }
}

fn rawStderrPrint(buf: []u8, comptime fmt: String, args: anytype) void {
    const formatted = std.fmt.bufPrint(buf, fmt, args) catch buf[0..0];
    rawStderrWriteAll(formatted);
}

/// std.Thread-based watchdog. Runs OUTSIDE the fiber runtime, so it stays
/// alive — and capable of dumping diagnostics — even when the runtime is
/// mid-deinit (which is where a 64-hour wedge was observed). Operation:
///
///   • `touch()` is called from each test completion. It just stores a
///     monotonic-clock timestamp atomically; safe to call from any
///     thread/fiber/anywhere.
///   • The thread wakes every `stuck_tick_s` seconds via `wake.timedWait`
///     — the same value is also the "test has been stuck this long" dump
///     threshold, so the dump cadence is exactly one-per-window.
///   • Fires a dump when EITHER:
///       (a) no test has completed in `stuck_tick_s` seconds, OR
///       (b) some specific running test has been live > `stuck_tick_s`.
///     The dump names the stuck tests (with elapsed-ms) and includes
///     a TrackedMutex snapshot. Keeps watching so a growing wedge gets
///     fresh dumps each tick.
///   • If `kill_after_s > 0` and no progress for that long, the watchdog
///     dumps a final diagnostic and aborts the process. 0 disables the
///     kill (debug-without-time-bomb mode).
///
/// Owns its own RunningSet so the watchdog and test runner share one
/// source of truth on what's currently executing.
///
/// Lifecycle: `init` → `start` → `touch` ... `touch` → `stop`. `stop`
/// flips the wake event and joins; without that the join would block
/// for up to `stuck_tick_s` waiting for the next tick.
const ThreadWatchdog = struct {
    last_progress_ns: std.atomic.Value(i64),
    /// Set by `stop()`. The loop uses `wake.timedWait(stuck_tick_s)`
    /// instead of raw `std.Thread.sleep` so `stop()` can interrupt the
    /// sleep immediately — without this, shutdown would pay up to
    /// `stuck_tick_s` seconds of latency waiting for the next tick.
    wake: std.Io.Event = .unset,
    thread: ?std.Thread = null,
    /// One knob for two purposes: how long a test has to be stuck before
    /// we dump, AND how often we re-check. Holding them equal keeps the
    /// dump cadence clean and removes a footgun (tick > stuck would silently
    /// delay the first dump).
    stuck_tick_s: u64,
    /// Hard timeout: after this many seconds of no progress, dump and
    /// abort the process. 0 disables the kill — useful when attaching a
    /// debugger to a wedged binary.
    kill_after_s: u64,
    running: RunningSet = .{},

    fn init(stuck_tick_s: u64, kill_after_s: u64) ThreadWatchdog {
        return .{
            .last_progress_ns = .init(@intCast(nowNs())),
            .stuck_tick_s = stuck_tick_s,
            .kill_after_s = kill_after_s,
        };
    }

    fn deinit(self: *ThreadWatchdog) void {
        self.running.deinit();
    }

    fn start(self: *ThreadWatchdog) !void {
        self.thread = try std.Thread.spawn(.{}, threadWatchdogLoop, .{self});
    }

    fn touch(self: *ThreadWatchdog) void {
        self.last_progress_ns.store(@intCast(nowNs()), .release);
    }

    fn stop(self: *ThreadWatchdog) void {
        self.wake.set(ioOf());
        if (self.thread) |t| {
            t.join();
            self.thread = null;
        }
    }
};

/// Top-level (non-method) entry point so `std.Thread.spawn` doesn't trip
/// the Zig backend bug "genSetReg called with a value larger than dst_reg"
/// when it monomorphizes a method through `spawn(.{}, fn_ptr, ...)`.
fn threadWatchdogLoop(self: *ThreadWatchdog) void {
    // Write diagnostics straight to stderr (bypassing the fiber-aware
    // print_mu and io_writer). The runtime may be wedged; the print
    // mutex itself may be the deadlocked lock. Using stderr directly
    // keeps the watchdog independent of any runtime state.
    // Wake every 1s regardless of the stuck threshold so the first dump
    // lands within ~1s of the threshold (instead of up to 2× threshold).
    // The threshold below still controls WHEN we declare "stuck"; tick
    // only controls how often we check.
    const tick_ns: u64 = std.time.ns_per_s;
    const threshold_ns: i128 = @as(i128, self.stuck_tick_s) * std.time.ns_per_s;
    // Initialize to 0 (not minInt). `now_s` is wall-clock seconds since
    // epoch (≈ 1.7e9 in 2026), and (now_s - minInt(i64)) would overflow.
    // Starting from 0 means the first eligible dump fires immediately
    // once `stuck_global` is true — which is exactly what we want.
    var last_dumped_at_s: i64 = 0;
    while (true) {
        // timedWait returns error.Timeout on normal tick, void on stop()
        // having called .set(). Either way fall through to the wake check;
        // we exit only when .set() was called.
        self.wake.waitTimeout(ioOf(), timeoutNs(tick_ns)) catch {};
        if (self.wake.isSet()) return;

        const now_i128 = nowNs();
        const now_i64: i64 = @intCast(now_i128);
        const last = self.last_progress_ns.load(.acquire);
        const elapsed_s: i64 = @divTrunc(now_i64 - last, std.time.ns_per_s);
        const stuck_global = elapsed_s >= @as(i64, @intCast(self.stuck_tick_s));

        // Snapshot stuck tests under the lock; release before printing so
        // we never hold it across I/O.
        var stuck: std.ArrayList(RunningSet.Entry) = .empty;
        defer stuck.deinit(std.heap.page_allocator);
        {
            mlock(&self.running.mu);
            defer munlock(&self.running.mu);
            for (self.running.list.items) |t| {
                if (now_i128 - t.start_ns >= threshold_ns) {
                    stuck.append(std.heap.page_allocator, t) catch {};
                }
            }
        }

        if (!stuck_global and stuck.items.len == 0) continue;

        // Throttle dump cadence to once per stuck_tick_s window so
        // tick-every-1s doesn't spam stderr every second once stuck.
        const now_s: i64 = @divTrunc(now_i64, std.time.ns_per_s);
        if (now_s - last_dumped_at_s < @as(i64, @intCast(self.stuck_tick_s))) continue;
        last_dumped_at_s = now_s;

        // Snapshot counters AFTER releasing the list lock. "running" is
        // the post-watermark fiber count; "queued" is spawned-but-still-
        // waiting on its watermark target; "completed" is tests already
        // reported. These three plus the always-zero "not yet spawned"
        // should sum to total.
        const queued = self.running.queued.load(.acquire);
        const completed: u32 = if (self.running.completed) |c| c.load(.acquire) else 0;
        const running_now: u32 = blk: {
            mlock(&self.running.mu);
            defer munlock(&self.running.mu);
            break :blk @intCast(self.running.list.items.len);
        };
        const total = self.running.total;

        // Raw stderr via std.posix.write(2, …). The previous version
        // used `File.stderr().writer(ioOf(), &buf)` which goes through
        // the fiber-backed io; if the runtime itself is wedged (the very case we
        // need to diagnose) that writer's flush blocks and the dump
        // never reaches the user. POSIX write bypasses io entirely.
        var line_buf: [1024]u8 = undefined;
        rawStderrPrint(&line_buf, "\n=== ThreadWatchdog: no progress for {d}s (threshold={d}s) ===\n", .{ elapsed_s, self.stuck_tick_s });
        rawStderrPrint(&line_buf, "  round: total={d} completed={d} running={d} queued={d}\n", .{ total, completed, running_now, queued });
        for (stuck.items) |t| {
            // Divide-then-cast so fractional seconds survive: 21500ms → 21.5s.
            const ms = @divTrunc(now_i128 - t.start_ns, std.time.ns_per_ms);
            const secs = @as(f64, @floatFromInt(ms)) / 1000.0;
            rawStderrPrint(&line_buf, "  RUNNING {d:.1}s: {s}\n", .{ secs, t.name });
        }
        // Fiber runtime state: memory-buffer-then-raw-write so the dump
        // bypasses runtime-backed I/O even when wedged. Safe from the
        // watchdog thread — `fiber.Runtime` is the process singleton (live
        // from main() entry) and stats()/dumpFibers() lock internally.
        var dump_writer: std.Io.Writer.Allocating = .init(std.heap.page_allocator);
        defer dump_writer.deinit();
        const frt = fiber.runtime();
        const fs = frt.stats();
        rawStderrPrint(&line_buf, "fiber.Runtime: total={d} new={d} ready={d} waiting={d} finished={d}\n", .{ fs.total, fs.new, fs.ready, fs.waiting, fs.finished });
        dump_writer.clearRetainingCapacity();
        fiber.dumpFibers(frt, &dump_writer.writer) catch {};
        rawStderrWriteAll(dump_writer.written());

        // TrackedMutex dump (same buffered-then-raw-write pattern).
        rawStderrPrint(&line_buf, "TrackedMutex state:\n", .{});
        dump_writer.clearRetainingCapacity();
        fiber.dumpLocks(&dump_writer.writer) catch {};
        rawStderrWriteAll(dump_writer.written());
        rawStderrPrint(&line_buf, "\n", .{});

        // Hard timeout: dump and abort the process. The dump above is
        // already printed, so the user sees the final state before we
        // kill. `kill_after_s == 0` disables (debug mode).
        if (self.kill_after_s > 0 and elapsed_s >= @as(i64, @intCast(self.kill_after_s))) {
            rawStderrPrint(&line_buf, "=== ThreadWatchdog: KILL after {d}s of no progress (limit={d}s) ===\n", .{ elapsed_s, self.kill_after_s });
            std.process.exit(124); // 124 mirrors `timeout(1)` exit code
        }
    }
}

fn writeColored(
    out: *std.Io.Writer,
    tty: Tty,
    color: Tty.Color,
    comptime fmt: String,
    args: anytype,
) void {
    tty.setColor(out, color) catch {};
    out.print(fmt, args) catch {};
    tty.setColor(out, .reset) catch {};
}

/// Format a byte count using the largest binary-prefix unit that keeps
/// the leading number under 1024. Returns a slice of `buf`. Pass
/// `per_s = true` to append "/s" (used for throughput); `false` for a
/// raw byte total.
fn formatBinaryBytes(buf: []u8, bytes: f64, per_s: bool) String {
    const units = [_]String{ "B", "KiB", "MiB", "GiB", "TiB", "PiB" };
    var v = bytes;
    var idx: usize = 0;
    while (v >= 1024.0 and idx + 1 < units.len) : (idx += 1) v /= 1024.0;
    const suffix: String = if (per_s) "/s" else "";
    return std.fmt.bufPrint(buf, "{d:.1} {s}{s}", .{ v, units[idx], suffix }) catch "??";
}

/// Format a count with a decimal SI suffix (K=1e3, M=1e6, G=1e9, T=1e12).
/// Used for iteration counts in benchmark output.
fn formatCount(buf: []u8, n: u64) String {
    if (n < 1000) return std.fmt.bufPrint(buf, "{d}", .{n}) catch "??";
    const suffixes = [_]u8{ 'K', 'M', 'G', 'T' };
    var v = @as(f64, @floatFromInt(n)) / 1000.0;
    var idx: usize = 0;
    while (v >= 1000.0 and idx + 1 < suffixes.len) : (idx += 1) v /= 1000.0;
    return std.fmt.bufPrint(buf, "{d:.1}{c}", .{ v, suffixes[idx] }) catch "??";
}

/// Format a duration (in nanoseconds) using the largest unit that keeps
/// the leading number under 1000. Returns a slice of `buf`. Uses ASCII
/// "us" rather than UTF-8 "µs" so byte-width padding aligns visually in
/// monospace output (µ is 2 bytes but renders as 1 column).
fn formatDuration(buf: []u8, ns: f64) String {
    const units = [_]String{ "ns", "us", "ms", "s " };
    var v = ns;
    var idx: usize = 0;
    while (v >= 1000.0 and idx + 1 < units.len) : (idx += 1) v /= 1000.0;
    return std.fmt.bufPrint(buf, "{d:.1} {s}", .{ v, units[idx] }) catch "??";
}

// Zig formats test names as `<module_path>.test.<user-supplied name>`. The
// `.test.` infix is how the compiler distinguishes test decls from regular
// fns/consts; it's just noise to a reader. Display as `<module_path>  <name>`
// with the module padded to a shared width so test names line up vertically.
fn splitModuleName(name: String) struct { module: String, test_name: String } {
    if (std.mem.indexOf(u8, name, ".test.")) |p| {
        return .{ .module = name[0..p], .test_name = name[p + ".test.".len ..] };
    }
    return .{ .module = "", .test_name = name };
}

fn writeDisplayName(out: *std.Io.Writer, tty: Tty, name: String) void {
    const split = splitModuleName(name);
    if (split.module.len == 0) {
        out.writeAll(split.test_name) catch {};
        return;
    }
    // Module path in dim so the test name reads first.
    writeColored(out, tty, .dim, "{s}", .{split.module});
    const pad = if (module_width > split.module.len) module_width - split.module.len else 1;
    for (0..pad) |_| out.writeByte(' ') catch {};
    out.writeAll(split.test_name) catch {};
}

// ── Test execution: every test runs as a fiber on the fiber.Runtime ──
//
// All tests run as fibers on the one in-tree `fiber.Runtime` (see `main`).
// `fiberDriver` dispatches test bodies with bounded concurrency; the
// parallel round and the serial retry round don't overlap, so the output
// writer / counters have a single owner at a time. Tests use
// `fiber.runtime()` to reach the shared runtime + `Group.wait()` /
// `JoinHandle.join()` for sub-fiber sync.

const FiberCtx = struct {
    // Counters target for the current round. Parallel round writes to
    // `counters`; serial retry round swaps in `retry_counters`.
    counters: *Counters,
    retry_counters: *Counters,
    // Filled by the parallel round. The serial round drains it.
    failures: *std.ArrayList(std.builtin.TestFn),
    failures_mu: fiber.Mutex(.untracked) = .{},
    // true while the serial retry round is active.
    is_retry: bool = false,
    print_mu: fiber.Mutex(.untracked) = .{},
    seq: std.atomic.Value(u32) = .{ .raw = 0 },
    total: u32 = 0,
    out: *std.Io.Writer,
    tty: Tty,
    args: Args,
    /// Watchdog's shared running-set so fiber tests show up in the
    /// `RUNNING ...s: <name>` lines of stuck-state dumps.
    running: *RunningSet,
};

fn fiberDriver(fctx: *FiberCtx) void {
    // This runs as the bootstrap fiber. egres2's runtime has no live-fiber
    // counting — it runs until `stop()` — so stop it once the driver has
    // run every fiber test (any return path), which lets `fiber_rt.run()`
    // return on the main thread.
    defer fiber.stop();

    var kept: std.ArrayList(std.builtin.TestFn) = .empty;
    defer kept.deinit(std.heap.page_allocator);

    for (builtin.test_functions) |t| {
        if (std.mem.startsWith(u8, t.name, ".test_root.")) continue;
        const user_name = if (std.mem.indexOf(u8, t.name, ".test.")) |p|
            t.name[p + ".test.".len ..]
        else
            t.name;
        const is_big = std.mem.startsWith(u8, user_name, "BIG: ");
        const is_bench = std.mem.startsWith(u8, user_name, "BENCH: ");
        const is_hang = std.mem.startsWith(u8, user_name, "HANG: ");
        if (fctx.args.filter) |f| if (std.mem.indexOf(u8, t.name, f) == null) continue;
        if (fctx.args.exclude) |x| if (std.mem.indexOf(u8, t.name, x) != null) continue;
        // `--only-bench` (used by `zig build bench`) runs ONLY benchmarks;
        // otherwise benchmarks are skipped (they're opt-in via the bench step).
        if (fctx.args.only_bench) {
            if (!is_bench) continue;
        } else {
            if (is_bench) continue;
        }
        if (is_big and !fctx.args.run_big) continue;
        if (is_hang and !fctx.args.run_hang) continue;
        kept.append(std.heap.page_allocator, t) catch unreachable;
    }

    fctx.total = @intCast(kept.items.len);
    if (kept.items.len == 0) return;

    // ── Parallel round ────────────────────────────────────────────
    // Worker-pool over a channel: spawn `parallel` worker fibers,
    // each loops `ch.receive()` → run → repeat until the channel
    // closes. Avoids the old "spawn N concurrent fibers" pattern
    // where every test's body races simultaneously — that pegged
    // timer + dispatch latency past tight test budgets (Deadlines,
    // io.sleep, coarse_clock all started flaking under it).
    // Bounded concurrency means at most `parallel` tests are mid-
    // execution at any moment, matching how the user-facing
    // `--parallel` knob is meant to behave.
    {
        // Benchmarks must run one at a time — concurrent benches contend for
        // CPU/cache and skew the ns/op timing — so force a single worker in
        // `--only-bench` mode regardless of `--parallel`.
        const num_workers: usize = if (fctx.args.only_bench) 1 else @max(1, fctx.args.parallel);
        var ch: fiber.Channel(std.builtin.TestFn) = fiber.Channel(std.builtin.TestFn).initAlloc(std.heap.page_allocator, num_workers) catch unreachable;
        defer ch.deinit();

        var g: fiber.Group(void) = .init(std.heap.page_allocator);
        defer g.deinit();
        g.ensureTotalCapacity(num_workers) catch unreachable;
        for (0..num_workers) |_| g.spawn(.{}, fiberTestWorker, .{ &ch, fctx }) catch unreachable;

        // Producer side: feed every test in. `send` blocks when the
        // channel buffer fills (capacity == num_workers), giving us
        // natural backpressure — no point queueing more than the
        // workers can grab.
        for (kept.items) |t| ch.send(t) catch break;
        ch.close(.graceful);

        g.wait();
    }

    // ── Serial retry round ────────────────────────────────────────
    // Mirrors fiberDriver's retry path: re-run any parallel-round
    // failures one at a time, writing into retry_counters so flaky
    // tests (failed parallel, passed serial) don't count as failures
    // in the final summary.
    if (fctx.failures.items.len == 0) return;

    fctx.print_mu.lock(@src());
    fctx.out.writeAll("\n") catch {};
    writeColored(fctx.out, fctx.tty, .bright_yellow, "Retrying {d} failed fiber test(s) serially...\n", .{fctx.failures.items.len});
    fctx.out.flush() catch {};
    fctx.print_mu.unlock();

    fctx.is_retry = true;
    fctx.total = @intCast(fctx.failures.items.len);
    fctx.seq.store(0, .seq_cst);

    for (fctx.failures.items) |t| {
        var h = fiber.spawn(.{}, runFiberOne, .{ t, fctx }) catch unreachable;
        h.join();
    }
}

/// True for `BENCH:`-prefixed tests (after stripping Zig's `<mod>.test.` infix).
fn isBench(name: String) bool {
    const user_name = if (std.mem.indexOf(u8, name, ".test.")) |p|
        name[p + ".test.".len ..]
    else
        name;
    return std.mem.startsWith(u8, user_name, "BENCH: ");
}

fn fiberTestWorker(ch: *fiber.Channel(std.builtin.TestFn), fctx: *FiberCtx) void {
    while (true) {
        const t = ch.receive() catch |err| switch (err) {
            error.ChannelClosed => return,
        };
        if (isBench(t.name)) runFiberBench(t, fctx) else runFiberOne(t, fctx);
    }
}

fn runFiberOne(t: std.builtin.TestFn, fctx: *FiberCtx) void {
    fctx.running.add(t.name);
    defer {
        fctx.running.remove(t.name);
        if (thread_watchdog) |w| w.touch();
    }

    // Optional STARTING log (--verbose) — useful for diagnosing wedges so the
    // run shows which test entered its body but never finished.
    if (verbose_start) {
        fctx.print_mu.lock(@src());
        fctx.out.print("  >> STARTING {s}\n", .{t.name}) catch {};
        fctx.out.flush() catch {};
        fctx.print_mu.unlock();
    }

    // Per-test log capture: any `std.log.*` emitted by this test
    // body goes into `fiber_log.bytes` via `capturingLogFn`. We
    // print captured lines indented under the status line below so
    // the test's status appears first, then its logs — instead of
    // logs racing out before the status line.
    var fiber_log: FiberLog = .{};
    defer fiber_log.bytes.deinit(std.heap.page_allocator);
    registerFiberLog(&fiber_log);
    defer unregisterFiberLog();

    // Capture the error-return-trace addresses IMMEDIATELY in the catch arm,
    // before any yield: the trace is thread-local and would go stale if this
    // fiber resumed on another worker. These are raw return addresses, cheaply
    // recorded by the compiler (no Dwarf unwind, independent of
    // `allow_stack_tracing`); printed raw on FAIL for offline `addr2line`.
    var trace_buf: [16]usize = undefined;
    var trace_len: usize = 0;
    const t0 = nowNs();
    const result: ?anyerror = if (t.func()) |_| null else |e| blk: {
        if (e != error.SkipZigTest) {
            if (@errorReturnTrace()) |trace| {
                const n = @min(trace.index, trace.instruction_addresses.len);
                trace_len = @min(n, trace_buf.len);
                @memcpy(trace_buf[0..trace_len], trace.instruction_addresses[0..trace_len]);
            }
        }
        break :blk e;
    };
    const elapsed_ms = @divTrunc(nowNs() - t0, std.time.ns_per_ms);
    // A tracked lock this test freed or copied would crash a later
    // test's teardown; panic here instead, with this test on the stack.
    fiber.checkLockRegistryForTests();

    const target_counters = if (fctx.is_retry) fctx.retry_counters else fctx.counters;
    const seq = fctx.seq.fetchAdd(1, .seq_cst) + 1;

    fctx.print_mu.lock(@src());
    defer fctx.print_mu.unlock();

    var prefix_buf: [32]u8 = undefined;
    const prefix_str = std.fmt.bufPrint(&prefix_buf, "[{d}/{d}]", .{ seq, fctx.total }) catch unreachable;
    writeColored(fctx.out, fctx.tty, .dim, "{s}", .{prefix_str});
    const prefix_pad = if (prefix_width > prefix_str.len) prefix_width - prefix_str.len else 1;
    for (0..prefix_pad) |_| fctx.out.writeByte(' ') catch {};

    writeDisplayName(fctx.out, fctx.tty, t.name);
    fctx.out.print(" ... ", .{}) catch {};

    if (result) |err| switch (err) {
        error.SkipZigTest => {
            _ = target_counters.skipped.fetchAdd(1, .seq_cst);
            writeColored(fctx.out, fctx.tty, .bright_yellow, "SKIP\n", .{});
        },
        else => {
            _ = target_counters.failed.fetchAdd(1, .seq_cst);
            writeColored(fctx.out, fctx.tty, .bright_red, "FAIL: {s}", .{@errorName(err)});
            writeColored(fctx.out, fctx.tty, .dim, " ({d}ms)\n", .{elapsed_ms});
            // Parallel-round failures get queued for the serial
            // retry; failures during retry are final.
            if (!fctx.is_retry) {
                fctx.failures_mu.lock(@src());
                defer fctx.failures_mu.unlock();
                fctx.failures.append(std.heap.page_allocator, t) catch {};
            }
            // Failure location: raw error-return-trace addresses (the `try`
            // chain). Resolve offline: addr2line -fipe <test-binary> <addr>...
            if (trace_len > 0) {
                writeColored(fctx.out, fctx.tty, .dim, "  | error return trace (addr2line -fipe <test-binary>):\n", .{});
                for (trace_buf[0..trace_len]) |addr| {
                    writeColored(fctx.out, fctx.tty, .dim, "  |   0x{x}\n", .{addr});
                }
            }
        },
    } else {
        _ = target_counters.passed.fetchAdd(1, .seq_cst);
        writeColored(fctx.out, fctx.tty, .bright_green, "OK", .{});
        writeColored(fctx.out, fctx.tty, .dim, " ({d}ms)\n", .{elapsed_ms});
    }

    // Captured log lines indented under the status line.
    if (fiber_log.bytes.items.len > 0) {
        var lines = std.mem.splitScalar(u8, fiber_log.bytes.items, '\n');
        while (lines.next()) |line| {
            if (line.len == 0) continue;
            writeColored(fctx.out, fctx.tty, .dim, "  | {s}\n", .{line});
        }
    }
    if (fiber_log.overflowed) {
        writeColored(fctx.out, fctx.tty, .dim, "  | (output truncated at {d} bytes)\n", .{FiberLog.max_size});
    }
    fctx.out.flush() catch {};
}

// Runs a single `BENCH:` test on the fiber runtime (serially — see fiberDriver).
// Auto-tunes the iteration count to a ~200ms sample, then prints ns/op (+ MiB/s
// & totals when the bench called `b.addBytes`). The `bench.Bench` framework is
// runtime-agnostic (utils), so only the harness plumbing differs from runFiberOne.
fn runFiberBench(t: std.builtin.TestFn, fctx: *FiberCtx) void {
    fctx.running.add(t.name);
    defer {
        fctx.running.remove(t.name);
        if (thread_watchdog) |w| w.touch();
    }

    var fiber_log: FiberLog = .{};
    defer fiber_log.bytes.deinit(std.heap.page_allocator);
    registerFiberLog(&fiber_log);
    defer unregisterFiberLog();

    var b: bench.Bench = .{};
    bench.register(&b);
    defer bench.unregister();

    // Auto-tune: grow `b.n` until a sample exceeds the target duration. The
    // user-controlled timer (`b.resetTimer`/`stopTimer`/`startTimer`) decides
    // what counts; setup outside those calls isn't measured.
    const target_ns: i128 = 200 * std.time.ns_per_ms;
    const max_n: u64 = 100_000_000_000;
    const max_growth: u64 = 100;

    var sample_ns: i128 = 0;
    var err: ?anyerror = null;
    while (true) {
        // Reset per-sample timer/byte state before each run.
        b.elapsed_ns = 0;
        b.start_ns = nowNs();
        b.timer_running = true;
        b.total_bytes = 0;
        if (t.func()) |_| {} else |e| {
            err = e;
            break;
        }
        sample_ns = b.elapsed();
        if (sample_ns >= target_ns) break;
        if (b.n >= max_n) break;
        const ns_u: u64 = @intCast(@max(1, sample_ns));
        const target_u: u64 = @intCast(target_ns);
        // Extrapolate n toward the target; cap the growth factor so a sub-µs
        // first sample doesn't request 1e12 iters.
        var next_n = (b.n * target_u) / ns_u + 1;
        if (next_n > b.n * max_growth) next_n = b.n * max_growth;
        if (next_n > max_n) next_n = max_n;
        if (next_n <= b.n) next_n = b.n + 1;
        b.n = next_n;
    }

    const seq = fctx.seq.fetchAdd(1, .seq_cst) + 1;

    fctx.print_mu.lock(@src());
    defer fctx.print_mu.unlock();

    var prefix_buf: [32]u8 = undefined;
    const prefix_str = std.fmt.bufPrint(&prefix_buf, "[{d}/{d}]", .{ seq, fctx.total }) catch unreachable;
    writeColored(fctx.out, fctx.tty, .dim, "{s}", .{prefix_str});
    const prefix_pad = if (prefix_width > prefix_str.len) prefix_width - prefix_str.len else 1;
    for (0..prefix_pad) |_| fctx.out.writeByte(' ') catch {};

    // Module column (dim) + test name padded to a fixed width so the metric
    // columns line up across all benches.
    const split = splitModuleName(t.name);
    writeColored(fctx.out, fctx.tty, .dim, "{s}", .{split.module});
    const mod_pad = if (module_width > split.module.len) module_width - split.module.len else 1;
    for (0..mod_pad) |_| fctx.out.writeByte(' ') catch {};
    fctx.out.writeAll(split.test_name) catch {};
    const name_pad = if (bench_name_width > split.test_name.len) bench_name_width - split.test_name.len else 1;
    for (0..name_pad) |_| fctx.out.writeByte(' ') catch {};

    if (err) |e| switch (e) {
        error.SkipZigTest => {
            _ = fctx.counters.skipped.fetchAdd(1, .seq_cst);
            writeColored(fctx.out, fctx.tty, .bright_yellow, "SKIP\n", .{});
        },
        else => {
            _ = fctx.counters.failed.fetchAdd(1, .seq_cst);
            writeColored(fctx.out, fctx.tty, .bright_red, "FAIL: {s}\n", .{@errorName(e)});
        },
    } else {
        _ = fctx.counters.passed.fetchAdd(1, .seq_cst);
        const ns_per_op: f64 = @as(f64, @floatFromInt(sample_ns)) / @as(f64, @floatFromInt(b.n));
        // ns/op auto-scales (ns/µs/ms/s) so a 9 ns hash and a 4 ms WAL append
        // are both readable in the same column.
        var ns_buf: [32]u8 = undefined;
        const ns_str = formatDuration(&ns_buf, ns_per_op);
        const ns_pad = if (bench_nsop_width > ns_str.len) bench_nsop_width - ns_str.len else 0;
        for (0..ns_pad) |_| fctx.out.writeByte(' ') catch {};
        writeColored(fctx.out, fctx.tty, .bright_green, "{s}/op", .{ns_str});

        if (b.total_bytes > 0) {
            const total_bytes: f64 = @floatFromInt(b.total_bytes);
            const seconds: f64 = @as(f64, @floatFromInt(sample_ns)) / 1e9;
            const bytes_per_s: f64 = total_bytes / seconds;
            var tput_buf: [32]u8 = undefined;
            const tput = formatBinaryBytes(&tput_buf, bytes_per_s, true);
            fctx.out.writeAll("  ") catch {};
            const tput_pad = if (bench_tput_width > tput.len) bench_tput_width - tput.len else 0;
            for (0..tput_pad) |_| fctx.out.writeByte(' ') catch {};
            writeColored(fctx.out, fctx.tty, .bright_green, "{s}", .{tput});
        }

        var count_buf: [16]u8 = undefined;
        const iters = formatCount(&count_buf, b.n);
        fctx.out.writeAll("  ") catch {};
        const iters_pad = if (bench_iters_width > iters.len) bench_iters_width - iters.len else 0;
        for (0..iters_pad) |_| fctx.out.writeByte(' ') catch {};
        writeColored(fctx.out, fctx.tty, .dim, "{s} iters", .{iters});

        if (b.total_bytes > 0) {
            var total_buf: [32]u8 = undefined;
            const total = formatBinaryBytes(&total_buf, @floatFromInt(b.total_bytes), false);
            fctx.out.writeAll("  ") catch {};
            const total_pad = if (bench_total_width > total.len) bench_total_width - total.len else 0;
            for (0..total_pad) |_| fctx.out.writeByte(' ') catch {};
            writeColored(fctx.out, fctx.tty, .dim, "{s} total", .{total});
        }

        // Wall-clock of the final sample — an auto-tune sanity check (≈ the
        // 200ms target unless a single iter overshot).
        var dur_buf: [32]u8 = undefined;
        const dur_str = formatDuration(&dur_buf, @as(f64, @floatFromInt(sample_ns)));
        fctx.out.writeAll("  ") catch {};
        const dur_pad = if (bench_dur_width > dur_str.len) bench_dur_width - dur_str.len else 0;
        for (0..dur_pad) |_| fctx.out.writeByte(' ') catch {};
        writeColored(fctx.out, fctx.tty, .dim, "in {s}\n", .{dur_str});
    }

    if (fiber_log.bytes.items.len > 0) {
        var lines = std.mem.splitScalar(u8, fiber_log.bytes.items, '\n');
        while (lines.next()) |line| {
            if (line.len == 0) continue;
            writeColored(fctx.out, fctx.tty, .dim, "  | {s}\n", .{line});
        }
    }
    fctx.out.flush() catch {};
}

pub fn main(init: std.process.Init) !void {
    // A bench runs on the server's allocator: Zig's process allocator
    // maps and unmaps every large buffer, so a flush or a compaction
    // bench on it would measure the kernel. Read off argv here, since
    // the context comes before the flags are parsed.
    var only_bench = false;
    var it = init.minimal.args.iterate();
    while (it.next()) |a| {
        if (std.mem.eql(u8, a, "--only-bench")) only_bench = true;
    }
    if (only_bench) {
        context.initGlobalWithAllocator(init, galloc.allocator());
    } else {
        context.initGlobal(init);
    }
    var arena: std.heap.ArenaAllocator = .init(std.heap.page_allocator);
    defer arena.deinit();
    const alloc = arena.allocator();

    // std.testing's allocator and io are `undefined` until the runner
    // sets them: the stock runner does it per test, this one shares one
    // of each across the whole run.
    std.testing.allocator_instance = .init(std.heap.page_allocator, .{});
    std.testing.io_instance = .init(std.heap.page_allocator, .{
        .argv0 = .init(init.minimal.args),
        .environ = init.minimal.environ,
    });
    defer std.testing.io_instance.deinit();

    var args = try parseArgs(alloc);
    args.parallel = resolveParallel(args.parallel);
    // Under a seed the test workers are fibers of the simulated
    // runtime, in every pick its scheduler makes: their count must
    // come from nothing but the seed, or a box with other cores
    // replays another schedule. One is enough: two sim tests in a
    // process would share the simulated network.
    if (args.sim_seed != null) args.parallel = 1;

    var stderr_buf: [4096]u8 = undefined;
    var stderr_w = std.Io.File.stderr().writer(ioOf(), &stderr_buf);
    const out = &stderr_w.interface;
    const tty = Tty.detect();

    log_map = std.AutoHashMap(usize, *FiberLog).init(std.heap.page_allocator);
    defer if (log_map) |*m| m.deinit();

    bench.initRegistry(std.heap.page_allocator);
    defer bench.deinitRegistry();

    // std.Thread watchdog: runs outside the fiber runtime so it stays alive
    // (and dumping) even when the runtime itself is mid-deinit. Defaults
    // are aggressive (20s dump-and-tick, 300s kill) — most tests finish
    // in <1s so a 20s gap already means something's stuck. Override per
    // run with --wd-stuck-tick-s / --wd-kill-s.
    var twatch = ThreadWatchdog.init(args.wd_stuck_tick_s, args.wd_kill_s);
    defer twatch.deinit();
    thread_watchdog = &twatch;
    try twatch.start();
    defer {
        twatch.stop();
        thread_watchdog = null;
    }

    // One in-tree fiber runtime; every test runs as a fiber on it.
    // Worker count == all cores so a single test's child fibers (e.g.
    // the io.sleep test's 100 sleepers) spread out; the `--parallel`
    // knob bounds how many test *bodies* dispatch at once (see
    // fiberDriver), not the worker pool.
    // The sim runs on one worker; the runtime makes it so.
    const fiber_workers: usize =
        std.Thread.getCpuCount() catch @as(usize, args.parallel);
    if (args.sim_seed) |seed| std.debug.print(
        "[sim] seed={d} sched={s} faults={d}: one worker, virtual time\n",
        .{ seed, @tagName(args.sim_sched), args.sim_faults },
    );

    // `--guard`: page-isolate the runtime allocator so a dangling/overflow write
    // into runtime memory SIGSEGVs at the offending instruction. `guard` must
    // outlive `fiber_rt` (its deinit frees through this allocator).
    var guard: GuardAllocator = .init();
    defer guard.deinit();
    // The runtime's allocator is every tenant's: a bench runs it on
    // the server's, as the context above.
    const rt_alloc = if (args.guard)
        guard.allocator()
    else if (args.only_bench)
        galloc.allocator()
    else
        std.heap.page_allocator;
    if (args.guard) std.debug.print(
        "[guard] fiber runtime allocator is page-isolated; UAF/overflow into runtime memory -> SIGSEGV at the write\n",
        .{},
    );
    var fiber_rt: fiber.Runtime = undefined;
    // Not pinned: the test box runs other pinned processes too, and a
    // timing test must not be hostage to whoever shares its core.
    try fiber_rt.init(rt_alloc, .{
        .num_workers = fiber_workers,
        .raft_workers = 0,
        .pin_workers = false,
        .sim = if (args.sim_seed) |seed| .{
            .seed = seed,
            .sched = args.sim_sched,
            .disk_faults = fiber.simdisk.Faults.all(args.sim_faults),
            .until_ms = args.sim_until_ms,
        } else null,
    });
    defer fiber_rt.deinit();

    var counters: Counters = .{};
    var retry_counters: Counters = .{};
    const t0_all = nowNs();

    {
        var fiber_failures: std.ArrayList(std.builtin.TestFn) = .empty;
        defer fiber_failures.deinit(std.heap.page_allocator);

        var fctx: FiberCtx = .{
            .counters = &counters,
            .retry_counters = &retry_counters,
            .failures = &fiber_failures,
            .out = out,
            .tty = tty,
            .args = args,
            .running = &twatch.running,
        };

        _ = try fiber.spawn(.{}, fiberDriver, .{&fctx});
        fiber_rt.run();
    }

    // The simulation's fingerprint. A deadlock or a stuck run is a
    // failed run even when every test that got to run passed.
    if (fiber_rt.simState()) |sim| {
        out.print(
            "sim: seed={d} sched={s} dispatches={d} trace={x:0>16}" ++
                " virtual_ms={d} outcome={s}\n",
            .{
                sim.opts.seed,                 @tagName(sim.opts.sched),
                sim.dispatches,                sim.traceHash(),
                sim.now() - sim.opts.epoch_ms, @tagName(sim.outcome),
            },
        ) catch {};
        if (sim.outcome != .stopped) {
            out.flush() catch {};
            var dump: std.Io.Writer.Allocating = .init(alloc);
            defer dump.deinit();
            fiber.dumpFibers(&fiber_rt, &dump.writer) catch {};
            std.debug.print("sim: {s}; parked fibers:\n{s}", .{
                @tagName(sim.outcome), dump.written(),
            });
            std.process.exit(3);
        }
    }

    const total_ms = @divTrunc(nowNs() - t0_all, std.time.ns_per_ms);
    const main_passed = counters.passed.load(.seq_cst);
    const main_failed = counters.failed.load(.seq_cst);
    const main_skipped = counters.skipped.load(.seq_cst);
    const retry_passed = retry_counters.passed.load(.seq_cst);
    const retry_failed = retry_counters.failed.load(.seq_cst);

    // Effective totals across rounds. Benchmarks run through the same
    // `counters` (so they're already in main_*). Retry: if a test failed
    // parallel but passed serial, count it as passed and tag it flaky.
    const had_retry = retry_passed + retry_failed > 0;
    const eff_passed = main_passed + retry_passed;
    const eff_failed = if (had_retry) retry_failed else main_failed;
    const eff_skipped = main_skipped;
    const flaky = retry_passed;

    out.writeAll("\n") catch {};
    writeColored(out, tty, .bright_green, "{d} passed", .{eff_passed});
    out.writeAll(", ") catch {};
    if (eff_failed > 0) {
        writeColored(out, tty, .bright_red, "{d} failed", .{eff_failed});
    } else {
        out.print("{d} failed", .{eff_failed}) catch {};
    }
    out.writeAll(", ") catch {};
    if (eff_skipped > 0) {
        writeColored(out, tty, .bright_yellow, "{d} skipped", .{eff_skipped});
    } else {
        out.print("{d} skipped", .{eff_skipped}) catch {};
    }
    if (flaky > 0) {
        out.writeAll(" (") catch {};
        writeColored(out, tty, .bright_yellow, "{d} flaky", .{flaky});
        out.writeAll(")") catch {};
    }
    const total_s = @as(f64, @floatFromInt(total_ms)) / 1000.0;
    writeColored(out, tty, .dim, " in {d:.1}s (parallel={d})\n", .{ total_s, args.parallel });
    if (args.workers) fiber.dumpWorkerCpu(out) catch {};

    // Tracked-lock leak check. In this binary every `.tracked` lock is
    // transient and must `deinit()` (which unregisters it). By here every test
    // fiber has finished and run its defers, so a non-zero count means some
    // tracked lock was acquired but never deinit'd — a real bug that would
    // dangle the lock registry. We count rather than walk: a leaked lock's
    // node memory may already be freed.
    const leaked_locks = fiber.trackedLockCount();
    if (leaked_locks > 0) {
        writeColored(out, tty, .bright_red, "\n{d} tracked lock(s) never deinit'd", .{leaked_locks});
        out.writeAll(" — missing `mu.deinit()`; would dangle the lock registry\n") catch {};
    }

    // Testing-allocator leak check. One global `allocator_instance` serves
    // every test, so this can only run once, here, after all test fibers
    // (and their defers) are done — anything still allocated was leaked by
    // some test. Attribution comes from the per-leak "allocated at:" trace
    // (recorded because `allow_stack_tracing` is on above), which
    // deinit prints via log.err straight to stderr — flush `out`
    // first so traces don't interleave with the buffered summary.
    out.flush() catch {};
    const leaked_allocs = std.testing.allocator_instance.deinit();
    if (leaked_allocs > 0) {
        writeColored(out, tty, .bright_red, "\n{d} allocation(s) leaked", .{
            leaked_allocs,
        });
        out.writeAll(" from std.testing.allocator — " ++
            "see \"allocated at:\" traces above\n") catch {};
    }
    out.flush() catch {};

    if (eff_failed > 0 or leaked_locks > 0 or leaked_allocs > 0)
        std.process.exit(1);
}
