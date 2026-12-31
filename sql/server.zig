// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The SQL front-end: a pgwire listener over the engine. Owns the
//! accept loop, the per-database txn machinery (lock table + commit
//! oracle + table cache), and the per-connection Handler — session
//! state, statement dispatch, the DML restart driver, and transaction
//! lifetime. The statements themselves live in siblings: ddl.zig
//! (catalog/manifest choreography), dml.zig (INSERT/SELECT/DELETE/
//! UPDATE), plan.zig (index vs. scan) and exec.zig (the row
//! pipeline). Mirrors AdminServer's accept loop, and shuts down with
//! the engine via `node.isShuttingDown()`.

const std = @import("std");
const engine = @import("engine");
const fiber = @import("zfiber");
const utils = @import("utils");
const pgwire = @import("pgwire");
const zdb = @import("zdb");
const zen = zdb.buffers;

const _catalog = @import("catalog.zig");
const _stats = @import("stats.zig");
const _parse = @import("parse.zig");
const _ddl = @import("ddl.zig");
const _index_ddl = @import("index_ddl.zig");
const _dml = @import("dml.zig");
const _exec = @import("exec.zig");
const _row = @import("row.zig");
const _key = @import("key.zig");
const _schema = @import("schema.zig");
const _table = @import("table.zig");
const _txn = @import("txn.zig");
const _database = @import("database.zig");
const _value = @import("value.zig");
const Oracle = @import("oracle.zig").Oracle;

const log = std.log.scoped(.sql);

const String = _value.String;

/// The default database, present from a node's very first boot — created
/// by the WAL's genesis entry (see `engine.Engine.open`), never at runtime.
/// Sessions that name no database land here. psql names one always,
/// the user's name unless told another.
pub const default_database = "egres";

pub const Database = _database.Database;

pub const Server = struct {
    engine: *engine.Engine,
    listen_addr: fiber.net.IpAddress,
    /// The kernel's accept queue (`--listen sql_backlog`).
    backlog: u31,
    /// Connections accepted so far; deals each new connection's fiber to
    /// the next lane worker (see runListener). Only the accept loop
    /// touches it.
    conn_seq: u64 = 0,
    /// The open sessions' sockets by connection number. A session's
    /// fiber is detached and reads the server until it returns, so
    /// `deinit` ends them first: added by the accept loop before the
    /// fiber exists, removed by the fiber as the last thing it does
    /// with the server.
    sessions: fiber.SafeHashMap(u64, fiber.net.Stream),
    /// The compiled layouts of the system catalogs' rows, the same in
    /// every database (see catalog.Layouts).
    catalogs: _catalog.Layouts,
    /// Serializes DDL: the leader-side name-uniqueness checks in
    /// buildNsCreate/buildCreateTable are only sound if one DDL
    /// runs at a time.
    ddl_mu: fiber.Mutex(.tracked) = .{},
    /// Per-database txn state (see Database), keyed by namespace id.
    /// Heap entries so held pointers stay valid across map growth, and a
    /// Database is NEVER deleted once created (DROP DATABASE teardown is
    /// deferred work) — so a pointer fetched under `databases_mu` stays
    /// valid after the lock drops. Created by the first SQL txn touching
    /// the database — see `database` for why creation must precede the
    /// txn's read_ts.
    databases_mu: fiber.Mutex(.tracked) = .{},
    databases: std.AutoArrayHashMapUnmanaged(u64, *Database) = .empty,
    /// The commit oracle of every database (see oracle.zig for why
    /// there is one). Each Database holds its address.
    oracle: Oracle,
    next_txn_id: std.atomic.Value(u64) = .init(1),
    /// The per-column statistics zdb's builder hands a table's rows to
    /// (stats.ColumnSink), registered on the forest at `create`.
    column_sink: _stats.ColumnSink,

    /// Before `eng.start`: this hands the engine the commit-stream
    /// hook, and no applied entry may be missed. The hook holds the
    /// server's address, so the server is on the heap.
    pub fn create(eng: *engine.Engine, addr: String, backlog: u31) !*Server {
        const alloc = eng.allocator;
        const self = try alloc.create(Server);
        errdefer alloc.destroy(self);

        const listen_addr = try fiber.net.IpAddress.parseIpAndPort(addr);
        var catalogs = try _catalog.Layouts.init(alloc);
        errdefer catalogs.deinit(alloc);
        const oracle = try Oracle.init(alloc, Oracle.default_max_keys);
        self.* = .{
            .engine = eng,
            .listen_addr = listen_addr,
            .backlog = backlog,
            .sessions = .init(alloc),
            .catalogs = catalogs,
            .oracle = oracle,
            .column_sink = .{
                .forest = eng.forest,
                .catalogs = &self.catalogs,
                .server = self,
            },
        };
        eng.setApplyObserver(.{ .ctx = self, .onData = onDataApplied });
        eng.forest.setStatsSink(self.column_sink.sink());
        return self;
    }

    /// The listener, the oracle rotation and the lock sweep, in the
    /// engine's loop group, so they end with its loops. After
    /// `eng.start`.
    pub fn start(self: *Server) !void {
        try self.engine.spawnListener("sql-listener", runListener, .{self});
        try self.engine.spawnLoop("oracle-rotation", runOracleRotation, .{self});
        try self.engine.spawnLoop("lock-sweep", runLockSweep, .{self});
    }

    /// After `eng.stop`: the apply loop calls the hook until then, and
    /// the listener, which is the one that adds sessions, has
    /// returned.
    pub fn deinit(self: *Server) void {
        const alloc = self.engine.allocator;
        _ = self.endSessions(std.math.maxInt(u64));
        self.sessions.deinit();
        self.catalogs.deinit(alloc);
        for (self.databases.values()) |d| {
            d.deinit();
            alloc.destroy(d);
        }
        self.databases.deinit(alloc);
        self.oracle.deinit();
        self.ddl_mu.deinit();
        self.databases_mu.deinit();
        alloc.destroy(self);
    }

    /// Every session's socket is shut, and its fiber waited for, up
    /// to `wait_ms`: whether all have left. One parked in a read sees
    /// its socket end; one in a statement was stopped by `eng.stop`,
    /// and fails its reply. A server that is freed while the process
    /// goes on, as a simulated node is, must not leave a fiber reading
    /// it, and `deinit` waits them all out; a process on its way out
    /// asks first, with a bound, and exits over a session that is
    /// stuck on a store that never answers.
    pub fn endSessions(self: *Server, wait_ms: u64) bool {
        {
            var it = self.sessions.iterator();
            defer it.deinit();
            while (it.next()) |entry|
                entry.value_ptr.shutdown(.both) catch {};
        }
        var waited_ms: u64 = 0;
        while (self.openSessions() > 0) : (waited_ms += 10) {
            if (waited_ms >= wait_ms) return false;
            fiber.sleepMs(10);
        }
        return true;
    }

    pub fn openSessions(self: *Server) usize {
        return self.sessions.count();
    }

    /// Whether the session of connection `conn` is still here: until
    /// its fiber returns, which is after the statement it was in. A
    /// client whose socket died first learns nothing of that
    /// statement, which may yet commit.
    pub fn sessionOpen(self: *Server, conn: u64) bool {
        return self.sessions.contains(conn);
    }

    /// The Database for `ns`, created on first use and never deleted
    /// after — callers may hold the pointer without `databases_mu`. A
    /// txn must resolve this BEFORE reading its read_ts: once the
    /// Database exists, every later-applying commit of its namespace
    /// is recorded in the oracle (the apply observer only records for
    /// existing Databases), so no commit a live txn could conflict
    /// with is ever missed.
    pub fn database(self: *Server, ns: u64) !*Database {
        self.databases_mu.lock(@src());
        defer self.databases_mu.unlock();
        const gop = try self.databases.getOrPut(self.engine.allocator, ns);
        if (!gop.found_existing) {
            const d = self.engine.allocator.create(Database) catch |err| {
                _ = self.databases.swapRemove(ns);
                return err;
            };
            d.* = Database.init(self.engine.allocator, ns, &self.oracle);
            gop.value_ptr.* = d;
        }
        return gop.value_ptr.*;
    }

    /// The Database for `ns` if a txn has made it, else null, without
    /// making one: a background reader (the stats sink) must not start
    /// a namespace's commits being recorded in the oracle.
    pub fn cachedDatabase(self: *Server, ns: u64) ?*Database {
        self.databases_mu.lock(@src());
        defer self.databases_mu.unlock();
        return self.databases.get(ns);
    }

    /// Age the conflict oracle (see Oracle.rotate) on a fixed cadence:
    /// an entry then lives one to two periods at most, which bounds
    /// how long a txn can run before horizon conservatism may force a
    /// bump or abort. Runs until shutdown; `waitForStart` doubles as
    /// the sleep.
    fn runOracleRotation(self: *Server) void {
        const period_ms: u64 = 10 * 60 * 1000;

        while (!self.engine.node.isShuttingDown()) {
            const shutdown = &self.engine.node.shutdown;
            if (shutdown.waitForStart(.shutdown, period_ms)) return;
            self.oracle.rotate(period_ms - 1000);
        }
    }

    /// Sweep every database's row-lock map (SemaphoreMap.sweep) on a
    /// fixed cadence, so one that locked many rows and went quiet gives
    /// the memory back within two to three periods. One fiber for all
    /// databases: a tick is a lock take and a few compares per
    /// database, a few milliseconds for 100,000 of them, where a timer
    /// per database would be 100,000 parked fibers. Runs until
    /// shutdown; `waitForStart` doubles as the sleep.
    fn runLockSweep(self: *Server) void {
        const period_ms: u64 = 30 * 1000;

        while (!self.engine.node.isShuttingDown()) {
            const shutdown = &self.engine.node.shutdown;
            if (shutdown.waitForStart(.shutdown, period_ms)) return;
            self.sweepLocks();
        }
    }

    /// The databases are gathered under `databases_mu` and swept
    /// without it: a Database is never deleted (see `database`), and a
    /// walk over all of them must not keep new ones from being made,
    /// nor run on one worker without a yield.
    fn sweepLocks(self: *Server) void {
        const alloc = self.engine.allocator;
        var dbs: std.ArrayList(*Database) = .empty;
        defer dbs.deinit(alloc);
        {
            self.databases_mu.lock(@src());
            defer self.databases_mu.unlock();
            dbs.appendSlice(alloc, self.databases.values()) catch return;
        }
        for (dbs.items) |db| {
            fiber.ctx().meter() catch return;
            db.row_locks.sweep();
        }
    }

    /// Apply-fiber callback (every node): hand the committed entry to its
    /// database, which advances egid counters and records the oracle (see
    /// Database.applyCommitted). `databases_mu` is held only for the map
    /// probe — a Database is never deleted once created, so the pointer
    /// stays valid after the drop and applyCommitted runs under
    /// per-database locks only. No Database = no SQL txn state for this
    /// namespace (raw KV traffic) — nothing to maintain.
    fn onDataApplied(ctx: *anyopaque, ns: u64, items: []const zdb.kv.Item) void {
        const self: *Server = @ptrCast(@alignCast(ctx));
        self.databases_mu.lock(@src());
        const db = self.databases.get(ns);
        self.databases_mu.unlock();
        if (db) |d| d.applyCommitted(items);
    }

    /// Load `table_id`'s schema onto the heap — the part of a cache miss
    /// that needs no lock. DDL holds the table lock exclusively
    /// and DML holds it shared before it gets here, so the catalog rows
    /// cannot change under the read, and a park on it stalls no other
    /// statement's lookup and not the apply fiber. `next_egid` stays 0
    /// until publishTable seeds it. The Table has one ref, the
    /// caller's.
    fn loadTable(self: *Server, db: *Database, table_id: u32) !*_table.Table {
        const key: zdb.kv.TableKey = .{
            .namespace = db.ns,
            .table_id = table_id,
        };
        // A table whose name is already gone is mid-drop: the same
        // answer as one with no catalog rows.
        const manifest = &self.engine.forest.ground.manifest;
        const name = (try manifest.tableName(self.engine.allocator, key)) orelse
            return error.UndefinedTable;
        defer self.engine.allocator.free(name);
        var loaded = try _table.loadTableSchema(
            self.engine.allocator,
            self.engine.forest,
            &self.catalogs,
            key,
            name,
        );
        errdefer loaded.deinit();
        const t = try self.engine.allocator.create(_table.Table);
        t.* = loaded;
        return t;
    }

    /// The cached Table for `table_id`, with a ref taken for the
    /// caller (`Table.release`). The caller already holds the
    /// Database: the per-statement path (Handler.openTable) resolves
    /// it once per session instead of under `databases_mu` every
    /// statement. A hit costs a shared hold; a miss (first touch of
    /// a table) loads the schema with no lock held, then seeds and
    /// publishes under
    /// the exclusive hold — unless another session published first,
    /// in which case ours is the wasted copy (once per table per
    /// process at most), or a schema changed under the load, in which
    /// case it loads again.
    pub fn openTableIn(
        self: *Server,
        db: *Database,
        table_id: u32,
    ) !*_table.Table {
        while (true) {
            if (db.cachedTable(table_id)) |t| return t;
            const seen_changes = db.schemaChanges();
            const fresh = try self.loadTable(db, table_id);
            const stored = db.openAndCacheTable(
                self.engine.forest,
                table_id,
                fresh,
                seen_changes,
            ) catch |err| {
                fresh.release();
                return err;
            };
            if (stored != fresh) fresh.release();
            return stored orelse continue;
        }
    }

    /// Evict `table_id`'s cached Table (see Database.forgetTable).
    pub fn forgetTable(self: *Server, table_key: zdb.kv.TableKey) !void {
        (try self.database(table_key.namespace))
            .forgetTable(table_key.table_id);
    }

    /// Reserve the next egid for a table (leader path). runDml already
    /// ran the catch-up barrier (ddlReady), so `next_egid` reflects
    /// the applied committed tail (onDataApplied only advances it) — the
    /// id handed out is past every committed row.
    pub fn allocEgid(self: *Server, table_key: zdb.kv.TableKey) !u64 {
        return self.allocEgidIn(
            try self.database(table_key.namespace),
            table_key.table_id,
        );
    }

    /// `allocEgid` with the Database in hand (see openTableIn). A hit
    /// costs a shared hold, a ref taken and dropped, and one fetchAdd.
    pub fn allocEgidIn(self: *Server, db: *Database, table_id: u32) !u64 {
        const t = try self.openTableIn(db, table_id);
        defer t.release();
        const egid = t.next_egid.fetchAdd(1, .monotonic);
        // egids start at 1 (updateEgidAndPut seeds the counter); 0 is
        // never a row.
        std.debug.assert(egid >= 1);
        return egid;
    }

    fn runListener(self: *Server) void {
        defer log.info("sql listener exiting (shutdown)", .{});
        // No SQL before apply has passed the WAL tail from boot: a
        // statement answered earlier comes from the pre-crash state, and
        // a refused connection is what clients already retry on.
        self.engine.waitForBootCatchUp();
        if (self.engine.node.isShuttingDown()) return;
        const listener = self.listen_addr.listen(.{
            .reuse_address = true,
            .backlog = self.backlog,
        }) catch |err| {
            log.err("listen failed: {s}", .{@errorName(err)});
            return;
        };
        defer listener.close();
        // Break the blocking `accept()` at the drain (see AdminServer): a
        // watcher fiber self-connects to our address when the drain
        // starts. No connection is taken from then on.
        // Without it nothing would wake the accept below, and a
        // shutdown would wait on this loop for good: the node stops
        // now instead.
        fiber.spawnDetached(
            .{ .name = "sql-listener-stop" },
            engine.Engine.stopListenerOnStart,
            .{ self.engine, self.listen_addr, .drain },
        ) catch |err| {
            log.err("sql listener not started: {s}", .{@errorName(err)});
            self.engine.node.shutdown.fail();
            return;
        };

        log.info("sql listener started on port {d} (pgwire)", .{listener.port()});
        const shutdown: *const fiber.Shutdown = &self.engine.node.shutdown;
        while (!shutdown.isDraining()) {
            const stream = listener.acceptUntil(
                shutdown,
                fiber.Shutdown.isDraining,
            ) orelse return;
            // Shutdown watcher's self-connection: drop it and exit.
            if (shutdown.isDraining()) {
                stream.close();
                return;
            }
            // Round-robin over the lane's workers. A connection's fiber
            // stays where it is placed (its I/O completes on that
            // worker's ring), so the spread at accept IS the steady-state
            // spread; the scheduler's local push would pile every
            // connection onto this worker and leave stealing to sort it
            // out one fiber at a time.
            self.conn_seq +%= 1;
            const id = self.conn_seq;
            self.sessions.put(id, stream) catch {
                stream.close();
                continue;
            };
            fiber.spawnDetached(
                .{ .worker_id = @truncate(id), .name = "sql-conn" },
                handleConn,
                .{ self, id, stream },
            ) catch {
                _ = self.sessions.remove(id);
                stream.close();
                continue;
            };
        }
    }
};

fn handleConn(self: *Server, id: u64, stream: fiber.net.Stream) void {
    var s = stream;
    defer s.close();
    // After the handler is done with the server, which `deinit` frees
    // once no session is left, and before the socket's number can be
    // another connection's.
    defer _ = self.sessions.remove(id);

    var handler = Handler{
        .srv = self,
        .alloc = self.engine.allocator,
        .conn = id,
    };
    // LIFO: deinit (roll back any open txn — locks released, pending
    // writes dropped) runs BEFORE the socket closes above. Covers clean
    // Terminate and every error exit from serve.
    defer handler.deinit();
    handler.serve(&s) catch |err| switch (err) {
        // A client that went away: psql and pgbench end this way.
        error.ReadFailed, error.WriteFailed, error.EndOfStream => {
            log.debug("conn closed: {s}", .{@errorName(err)});
        },
        else => log.warn("conn serve error: {s}", .{@errorName(err)}),
    };
}

/// Statements are counted in flight from `Ctx.attach` to `detach`; the
/// drain in egres main waits for the count to reach zero. An idle
/// connection, parked reading the socket, is not in flight: it holds
/// nothing the teardown frees and exits with the process. It is told
/// nothing either, since the fiber runtime has no read timeout to wake
/// it, so its client learns of the shutdown from the closed socket.
const admin_shutdown_msg =
    "terminating connection: server is shutting down";

/// The session's last message: a FATAL ErrorResponse the way Postgres
/// ends a session on shutdown, after which `serve` returns and the
/// socket closes. The loop sends it where a statement would have gone
/// next, so a client waiting on a reply gets this instead of EOF.
fn replyShutdown(state: *pgwire.ConnState) !void {
    try state.sendError(.{
        .severity = pgwire.severity_fatal,
        .code = pgwire.sqlstate.admin_shutdown,
        .message = admin_shutdown_msg,
    });
}

/// A parsed statement kept for the session (Handler.parsed): the
/// arena owns the libpg_query tree, the Stmt borrowing from it, and
/// the SQL text that keys the entry.
const ParsedStmt = struct {
    arena: std.heap.ArenaAllocator,
    stmt: _parse.Stmt,
};

/// How many parsed statements a session keeps before the cache is
/// emptied and refilled. pgbench has five; a driver's statement cache
/// is typically this size or smaller.
const max_parsed = 256;

/// One connection: the pgwire event loop (`serve`) and the four
/// handlers it dispatches to. Parses via
/// libpg_query and dispatches the statements this slice supports;
/// everything else is a clean error. The extended protocol's
/// Execute runs the same statements (runStatement) with three
/// differences, all read off `mode`: no RowDescription (Describe
/// sent it), no ReadyForQuery (Sync's), and an error drops the rest
/// of the batch (ext_failed).
pub const Handler = struct {
    pub const Mode = enum { simple, extended };

    srv: *Server,
    /// The connection's number, its key in `Server.sessions`.
    conn: u64,
    /// Which protocol the statement in flight came in on. Set by the
    /// two entry points (onQuery, onExecute) before runStatement.
    mode: Mode = .simple,
    /// The portal of the statement in flight: Bind's values, which
    /// every `$n` resolves from (parse.litToValue), its result formats
    /// (dml.applyFormats) and Execute's row limit. The empty portal
    /// for a simple query.
    portal: pgwire.Portal = .{},
    /// Parsed statements by SQL text, for the extended protocol: a
    /// prepared statement is parsed once per session, and the
    /// unnamed statement re-sent with the same text hits the same
    /// entry. Entries live until the session ends or the cache
    /// overflows (max_parsed). The simple path keeps its per-query
    /// arena and never looks here.
    parsed: std.StringHashMapUnmanaged(*ParsedStmt) = .empty,
    /// What `parsed` and the row batch are made on: the engine's until
    /// startup resolves the session's database, then that tenant's,
    /// so both count against the tenant's pool.
    alloc: std.mem.Allocator,
    /// The session's namespace, resolved once from the startup packet's
    /// database (Postgres resolves at connect too); a name that is no
    /// database is refused there. Re-validated per statement: the
    /// database can be dropped mid-session, every query then fails
    /// with 3D000, and a dead id must not reach the manifest
    /// (nextTableId's getOrPut would resurrect its counter entry).
    namespace: u64 = 0,
    /// The session's Database, resolved once: Server.database never
    /// frees one, so the pointer is good for the session and every
    /// statement skips the `databases_mu` lookup (three per statement
    /// otherwise — and each was a contended hand-off under load).
    db: ?*Database = null,
    /// The live transaction, `t.implicit` telling which kind: an open
    /// interactive block (BEGIN..COMMIT/ROLLBACK, implicit=false, lives
    /// across statements) or the auto-commit txn of the DML statement
    /// currently executing (implicit=true, ended by runDml). Never both
    /// — a block's statements run in the block's txn. Owned HERE, not in
    /// the statement handler, so a statement restart (read_ts bump) can
    /// re-run the handler without destroying the txn — its locks and
    /// bumped read_ts must survive the retry. Heap — it outlives
    /// individual statements.
    txn: ?*_txn.Txn = null,
    /// The executor's row batch — one per connection, created on the
    /// first DML and reused by every statement after (a portal will
    /// keep it across Execute messages). See `batch`.
    exec_batch: ?_exec.Batch = null,
    /// The Tables the statement in flight opened (`openTable`), each
    /// by a ref that `releaseTables` drops when the statement is
    /// answered: a schema change applied under the statement evicts
    /// the cached Table, and the statement goes on reading the one it
    /// holds.
    open_tables: std.ArrayList(*_table.Table) = .empty,

    /// Session teardown: roll back any open transaction. Wired as a
    /// defer in handleConn, so it runs on every exit from serve.
    pub fn deinit(self: *Handler) void {
        if (self.txn) |t| {
            self.destroyTxn(t);
            self.txn = null;
        }
        self.releaseTables();
        self.open_tables.deinit(self.alloc);
        if (self.exec_batch) |*b| b.deinit();
        self.clearParsed();
        self.parsed.deinit(self.alloc);
    }

    fn clearParsed(self: *Handler) void {
        var it = self.parsed.valueIterator();
        while (it.next()) |entry| {
            entry.*.arena.deinit();
            self.alloc.destroy(entry.*);
        }
        self.parsed.clearRetainingCapacity();
    }

    /// The parsed form of `sql`, from the session's cache or parsed
    /// into it. null = a syntax error (not cached: the client is told
    /// and does not re-send it). A full cache is emptied first.
    fn cachedStatement(self: *Handler, sql: String) !?_parse.Stmt {
        if (self.parsed.get(sql)) |entry| return entry.stmt;
        if (self.parsed.count() >= max_parsed) self.clearParsed();

        const entry = try self.alloc.create(ParsedStmt);
        errdefer self.alloc.destroy(entry);

        entry.arena = std.heap.ArenaAllocator.init(self.alloc);
        errdefer entry.arena.deinit();

        const arloc = entry.arena.allocator();
        entry.stmt = _parse.statement(arloc, sql) catch |err| switch (err) {
            error.OutOfMemory => return err,
            error.SyntaxError => return null,
        };
        try self.parsed.put(self.alloc, try arloc.dupe(u8, sql), entry);
        return entry.stmt;
    }

    /// The connection's event loop, from the startup handshake to
    /// Terminate or a dead socket. A simple query gets its
    /// ReadyForQuery here; an extended batch gets it from the state
    /// machine at Sync (see pgwire.driver).
    fn serve(self: *Handler, stream: *fiber.net.Stream) !void {
        // The client is told the connection's number, the low half
        // of it: enough to tell this server's open sessions apart.
        const session = try pgwire.Session.open(
            self.srv.engine.allocator,
            stream,
            .{ .conn = .{ .backend_pid = @truncate(self.conn) } },
        );
        defer session.close();
        while (!session.closed()) {
            const state = &session.state;
            // A draining server takes no further message: the session
            // ends here with the FATAL, at a message boundary, so the
            // reply to the last statement went out whole. Ctx.attach
            // refuses a statement that slipped past this check, and
            // once the drain's grace is over maybeYield stops one still
            // running; both come back as error.Shutdown and end the
            // session the same way.
            if (self.srv.engine.node.shutdown.isDraining())
                return replyShutdown(state);

            const ev = try session.nextEvent();
            // The frame and the reply scratch are the tenant's memory:
            // given back once the statement is answered, not held
            // while the session idles.
            defer state.releaseBuffers();
            self.dispatch(state, ev) catch |err| switch (err) {
                error.Shutdown => return replyShutdown(state),
                else => return err,
            };
            if (pgwire.Session.flushAfter(ev)) try session.flush();
        }
    }

    fn dispatch(
        self: *Handler,
        state: *pgwire.ConnState,
        ev: pgwire.Event,
    ) !void {
        // The three events that are statements run under the fiber's
        // context: everything below records into it through
        // fiber.ctx(), finish keeps the trace if it was slow, and start
        // counts it in flight for the drain. Describe is one because
        // the first Describe of a statement is where it gets parsed.
        // The other events are bookkeeping between statements.
        switch (ev) {
            .startup_complete => |params| try self.onStartup(state, params),
            .query => |sql| {
                if (!try self.startCtx(state, sql, .simple))
                    return state.endCommand();
                defer fiber.ctx().finish();

                try self.onQuery(state, sql);
                try state.endCommand();
            },
            .execute => |ctx| {
                if (!try self.startCtx(state, ctx.sql, .extended))
                    return;
                defer fiber.ctx().finish();

                try self.onExecute(state, ctx);
            },
            .describe => |ctx| {
                if (!try self.startCtx(state, ctx.sql, .extended))
                    return;
                defer fiber.ctx().finish();

                try self.onDescribe(state, ctx);
            },
            .sync, .flush, .terminate => {},
        }
    }

    /// DEALLOCATE ALL, which psycopg sends after any DROP to flush its
    /// prepared statements, or DEALLOCATE name. Postgres's tag for both
    /// is DEALLOCATE; an unknown name is 26000.
    fn deallocate(
        self: *Handler,
        state: *pgwire.ConnState,
        name: ?String,
    ) !void {
        _ = self;
        if (name) |n| if (!state.hasStatement(n)) {
            return replyErrorCode(
                state,
                pgwire.sqlstate.invalid_sql_statement_name,
                "prepared statement does not exist",
            );
        };
        state.deallocate(name);
        try state.sendCommandComplete("DEALLOCATE");
    }

    /// The session's row batch, made on first use.
    pub fn batch(self: *Handler) !*_exec.Batch {
        if (self.exec_batch == null) {
            self.exec_batch = try _exec.Batch.init(self.alloc);
        }
        return &self.exec_batch.?;
    }

    pub fn destroyTxn(self: *Handler, t: *_txn.Txn) void {
        t.deinit();
        self.srv.engine.allocator.destroy(t);
    }

    /// Starts the statement's context, or answers the tenant's memory
    /// refusal, out of memory, and skips the statement: false. In the
    /// extended protocol the rest of the batch is skipped to the Sync.
    fn startCtx(
        self: *Handler,
        state: *pgwire.ConnState,
        sql: String,
        mode: Mode,
    ) !bool {
        const in_txn = self.txn != null;
        fiber.ctx().start(sql, in_txn) catch |err| switch (err) {
            error.MemShare => {
                try replyMemShare(state);
                if (mode == .extended) state.ext_failed = true;
                return false;
            },
            else => return err,
        };
        return true;
    }

    /// Resolves the session's database and ends the startup. A name
    /// that is no database is refused as Postgres refuses it: FATAL
    /// 3D000 after AuthenticationOk, and the connection closes.
    pub fn onStartup(
        self: *Handler,
        state: *pgwire.ConnState,
        params: pgwire.proto.StartupParams,
    ) !void {
        const requested = params.database orelse "";
        const name = if (requested.len > 0) requested else default_database;
        const manifest = &self.srv.engine.forest.ground.manifest;
        self.namespace = manifest.lookupNamespace(name) orelse {
            const msg = try std.fmt.allocPrint(
                self.alloc,
                "database \"{s}\" does not exist",
                .{name},
            );
            defer self.alloc.free(msg);
            return state.refuseStartup(
                pgwire.sqlstate.invalid_catalog_name,
                msg,
            );
        };
        // The database is the tenant: every statement on this fiber is
        // charged to it from here.
        fiber.ctx().tenant = try fiber.meter.tenants.get(
            self.namespace,
            utils.coarseMs(),
        );
        try state.acceptStartup();
        // What the connection reads and keeps from here, frames,
        // prepared statements and their parsed forms, is the
        // tenant's memory.
        self.alloc = fiber.allocator(.tenant);
        state.useSessionAllocator(self.alloc);
    }

    /// The session's namespace if it still exists, else a SQL error and null.
    pub fn sessionNamespace(self: *Handler, state: *pgwire.ConnState) !?u64 {
        if (self.namespace != 0 and self.srv.engine.forest.hasNamespace(self.namespace))
            return self.namespace;
        try replyErrorCode(state, pgwire.sqlstate.invalid_catalog_name, "database does not exist");
        return null;
    }

    /// Barrier for leader-side work: this node must be a CAUGHT-UP
    /// leader (see Engine.catchUp), else it replies and returns false.
    /// DDL's name-uniqueness checks are only sound on one, and DML's
    /// egid counters and oracle cover the prior-term WAL tail only once
    /// it is applied. DDL callers hold ddl_mu across it; the barrier
    /// itself takes no lock.
    pub fn ddlReady(self: *Handler, state: *pgwire.ConnState) !bool {
        self.srv.engine.catchUp() catch |err| {
            switch (err) {
                error.NotLeader => try replyError(state, "not the leader"),
                else => {
                    log.err("ddl catch-up barrier: {s}", .{@errorName(err)});
                    try replyError(state, "raft catch-up failed");
                },
            }
            return false;
        };
        return true;
    }

    /// The settings SHOW answers, by their Postgres names (matched
    /// without case, as the GUC lookup does): the connection's own
    /// ParameterStatus values, and the transaction settings, which
    /// are fixed — every txn runs at snapshot isolation, which is
    /// what Postgres calls REPEATABLE READ. A driver reads
    /// `transaction_isolation` to learn the level BEGIN gave it. The
    /// result's name is the canonical spelling, which names the
    /// output column.
    const Setting = struct { name: String, value: String };
    fn setting(state: *pgwire.ConnState, name: String) ?Setting {
        const snapshot = "repeatable read";
        const cfg = state.cfg;
        const fixed = [_]Setting{
            .{ .name = "transaction_isolation", .value = snapshot },
            .{ .name = "default_transaction_isolation", .value = snapshot },
            .{ .name = "transaction_read_only", .value = "off" },
            .{ .name = "default_transaction_read_only", .value = "off" },
            .{ .name = "server_version", .value = cfg.server_version },
            .{ .name = "egres_version", .value = cfg.egres_version },
            .{ .name = "server_encoding", .value = cfg.server_encoding },
            .{ .name = "client_encoding", .value = cfg.client_encoding },
            .{ .name = "DateStyle", .value = cfg.date_style },
            .{ .name = "TimeZone", .value = cfg.timezone },
            .{ .name = "IntervalStyle", .value = cfg.interval_style },
            .{ .name = "integer_datetimes", .value = "on" },
            .{ .name = "standard_conforming_strings", .value = "on" },
            .{ .name = "is_superuser", .value = "off" },
            .{
                .name = "session_authorization",
                .value = cfg.session_authorization,
            },
            .{ .name = "application_name", .value = "" },
            .{ .name = "search_path", .value = "\"$user\", public" },
            .{ .name = "max_identifier_length", .value = "63" },
        };
        for (fixed) |candidate| {
            if (std.ascii.eqlIgnoreCase(candidate.name, name))
                return candidate;
        }
        return null;
    }

    /// SHOW: one row of one text column named after the parameter,
    /// the RowDescription on the simple path (Describe's on the
    /// extended one), then "SHOW". An unknown parameter is 42704,
    /// as in Postgres.
    fn showVar(
        self: *Handler,
        state: *pgwire.ConnState,
        show: _parse.Show,
    ) !void {
        const found = setting(state, show.name) orelse
            return replyUnknownSetting(state, show.name);
        if (self.mode == .simple) try describeShow(state, show);
        var dw = try state.beginDataRow(1);
        try (try dw.beginColumn()).writeAll(found.value);
        dw.endColumn();
        try dw.finish();
        try state.sendCommandComplete("SHOW");
    }

    fn describeShow(state: *pgwire.ConnState, show: _parse.Show) !void {
        const found = setting(state, show.name) orelse
            return replyUnknownSetting(state, show.name);
        try state.sendRowDescription(&.{.{ .name = found.name }});
    }

    fn replyUnknownSetting(state: *pgwire.ConnState, name: String) !void {
        var buf: [128]u8 = undefined;
        const msg = std.fmt.bufPrint(
            &buf,
            "unrecognized configuration parameter \"{s}\"",
            .{name},
        ) catch "unrecognized configuration parameter";
        return replyErrorCode(state, pgwire.sqlstate.undefined_object, msg);
    }

    /// A statement (or Describe) ended: any error inside an open block
    /// aborts the txn — locks release NOW (a deadlock victim must not
    /// keep its cycle alive until the client's ROLLBACK), and the
    /// session enters E state until COMMIT/ROLLBACK ends the block.
    /// Wired as a defer by every entry point.
    fn failBlockOnError(self: *Handler, state: *pgwire.ConnState) void {
        const t = self.txn orelse return;
        // Blocks only: an implicit txn can linger here solely when a
        // reply failed mid-statement (dying connection) — session
        // teardown destroys it.
        if (state.error_sent and !t.implicit and !t.failed) {
            t.failed = true;
            t.doomed = unrecoverable(state.error_code);
            // The locks go now unless a savepoint may revive the txn:
            // a waiter behind them (a deadlock's other party among
            // them) must not sit until the client's ROLLBACK.
            if (t.doomed or t.savepoints.items.len == 0) t.releaseLocks();
            state.tx_status = .failed_tx;
        }
    }

    /// Whether an error's SQLSTATE class leaves the block beyond a
    /// savepoint's reach (Txn.doomed): transaction rollback (40, a
    /// lock error or a term change), snapshot too old (72), a resource
    /// refusal (53, a statement stopped mid-way), an internal error
    /// (XX). A client mistake — a constraint, a type, a name — is not.
    fn unrecoverable(code: [5]u8) bool {
        const class = code[0..2];
        inline for (.{ "40", "72", "53", "XX" }) |bad| {
            if (std.mem.eql(u8, class, bad)) return true;
        }
        return false;
    }

    /// Whether a statement is taken in a failed block: the ones that
    /// end it, and ROLLBACK TO, which rewinds it.
    fn allowedWhenFailed(stmt: _parse.Stmt) bool {
        return switch (stmt) {
            .commit_txn, .rollback_txn, .rollback_to => true,
            else => false,
        };
    }

    /// Whether `sql` is nothing but whitespace and semicolons — an
    /// empty query, answered with EmptyQueryResponse on both paths.
    fn isEmptyQuery(sql: String) bool {
        return std.mem.trim(u8, sql, " \t\r\n;").len == 0;
    }

    fn replySyntaxError(state: *pgwire.ConnState) !void {
        try state.sendError(.{
            .code = pgwire.sqlstate.syntax_error,
            .message = "syntax error",
        });
    }

    /// The simple query protocol: one statement per message, parsed
    /// into a per-query arena and run. The driver sends ReadyForQuery
    /// after.
    pub fn onQuery(self: *Handler, state: *pgwire.ConnState, sql_text: String) !void {
        self.mode = .simple;
        self.portal = .{};
        defer self.releaseTables();
        state.error_sent = false;
        defer self.failBlockOnError(state);

        if (isEmptyQuery(sql_text)) return state.sendEmptyQueryResponse();

        // Parse into an arena: the Stmt borrows its strings from the
        // libpg_query tree, and the arena reclaims all of it — tree and
        // borrowed statement alike — when this scope ends.
        var arena = fiber.ctx().newArena();
        defer arena.deinit();
        const stmt = _parse.statement(arena.allocator(), sql_text) catch
            return replySyntaxError(state);
        fiber.ctx().record("parsed", .{});
        try self.runStatement(state, stmt);
    }

    /// The extended protocol's Execute: the portal's statement, parsed
    /// once per session (cachedStatement), run with its Bind values as
    /// `params` and its row limit as `max_rows`. Sync sends
    /// ReadyForQuery; an error here drops every message before it
    /// (ext_failed). Binary result columns are refused up front.
    pub fn onExecute(
        self: *Handler,
        state: *pgwire.ConnState,
        ctx: pgwire.ExecuteCtx,
    ) !void {
        self.mode = .extended;
        self.portal = ctx.portal;
        defer self.portal = .{};
        defer self.releaseTables();

        state.error_sent = false;
        defer self.failBlockOnError(state);
        defer if (state.error_sent) {
            state.ext_failed = true;
        };

        if (isEmptyQuery(ctx.sql)) return state.sendEmptyQueryResponse();

        const stmt = (try self.cachedStatement(ctx.sql)) orelse
            return replySyntaxError(state);
        fiber.ctx().record("bound {d} params", .{ctx.portal.params.values.len});
        // A rejected statement counts no `$n`, so checking its Bind
        // values would answer 08P01 in place of the reason it was
        // rejected.
        switch (stmt) {
            .invalid, .unsupported => return self.runStatement(state, stmt),
            else => {},
        }
        const needed = stmt.paramCount();
        if (needed != ctx.portal.params.values.len) {
            var buf: [128]u8 = undefined;
            const msg = std.fmt.bufPrint(
                &buf,
                "bind message supplies {d} parameters, " ++
                    "but prepared statement requires {d}",
                .{ ctx.portal.params.values.len, needed },
            ) catch unreachable;
            return replyErrorCode(
                state,
                pgwire.sqlstate.protocol_violation,
                msg,
            );
        }
        try self.runStatement(state, stmt);
    }

    /// The extended protocol's Describe: a SELECT's RowDescription, NoData
    /// for everything else. The state machine already sent
    /// ParameterDescription for the statement kind (echoing the client's
    /// OIDs; inferring them is future work). Like Execute, an error drops
    /// the batch and fails an open block.
    pub fn onDescribe(
        self: *Handler,
        state: *pgwire.ConnState,
        ctx: pgwire.DescribeCtx,
    ) !void {
        // A portal's Describe carries its Bind values: a `$n` in a
        // SELECT target or a RETURNING list binds as Execute will bind
        // it. A statement's Describe has none yet, only the types
        // Parse declared: `SELECT n + $1 FROM t` describes by those.
        self.portal = ctx.portal;
        defer self.portal = .{};
        defer self.releaseTables();
        state.error_sent = false;
        defer self.failBlockOnError(state);
        defer if (state.error_sent) {
            state.ext_failed = true;
        };

        if (isEmptyQuery(ctx.sql)) return state.sendNoData();
        const stmt = (try self.cachedStatement(ctx.sql)) orelse
            return replySyntaxError(state);
        if (self.txn) |t| if (t.failed and !allowedWhenFailed(stmt))
            return replyFailedBlock(state);
        switch (stmt) {
            .select => |sel| try _dml.describeRows(
                self,
                state,
                &sel.from,
                sel.projection,
            ),
            // DML sends rows only with RETURNING.
            // RETURNING binds under the statement's alias, as it runs.
            .insert => |ins| if (ins.returning) |p|
                try _dml.describeRows(
                    self,
                    state,
                    &.{ .source = .{ .table = ins.table, .alias = ins.alias } },
                    p,
                )
            else
                try state.sendNoData(),
            .update => |up| if (up.returning) |p|
                try _dml.describeRows(
                    self,
                    state,
                    &.{ .source = .{ .table = up.table, .alias = up.alias } },
                    p,
                )
            else
                try state.sendNoData(),
            .delete => |del| if (del.returning) |p|
                try _dml.describeRows(
                    self,
                    state,
                    &.{ .source = .{ .table = del.table, .alias = del.alias } },
                    p,
                )
            else
                try state.sendNoData(),
            .select_row => |sr| try _dml.describeSelectRow(self, state, sr),
            .show_var => |show| try describeShow(state, show),
            .explain => try _dml.describeExplain(state),
            else => try state.sendNoData(),
        }
    }

    /// Run one parsed statement: the block-state checks, then the
    /// dispatch. Shared by both protocols; `mode` and `params` are
    /// already set for it.
    fn runStatement(
        self: *Handler,
        state: *pgwire.ConnState,
        stmt: _parse.Stmt,
    ) !void {
        if (self.txn) |t| {
            // A failed block accepts only COMMIT/ROLLBACK (both roll
            // back) and ROLLBACK TO until the client ends or rewinds it.
            if (t.failed and !allowedWhenFailed(stmt))
                return replyFailedBlock(state);
            // Leadership moved since BEGIN: nothing this txn read or
            // buffered can be trusted — abort eagerly (the defer above
            // flips the failed state).
            if (!t.failed and self.srv.engine.node.standing.term != t.term)
                return replyErrorCode(state, pgwire.sqlstate.serialization_failure, "leader changed, transaction aborted");
            // DDL mixes manifest state with the data plane; keep it out
            // of transaction blocks.
            switch (stmt) {
                .create_database,
                .drop_database,
                .create_table,
                .create_table_as,
                .drop_table,
                .create_index,
                .drop_index,
                => return replyErrorCode(state, pgwire.sqlstate.active_sql_transaction, "DDL inside a transaction block is not supported"),
                else => {},
            }
        }

        switch (stmt) {
            .create_database => |cd| try _ddl.createDatabase(self, state, cd),
            .drop_database => |dd| try _ddl.dropDatabase(self, state, dd),
            .create_table => |ct| try _ddl.createTable(self, state, ct),
            .create_table_as => |cta| try _ddl.createTableAs(self, state, cta),
            .drop_table => |dt| try _ddl.dropTable(self, state, dt),
            .create_index => |ci| try _index_ddl.createIndex(self, state, ci),
            .drop_index => |di| try _index_ddl.dropIndex(self, state, di),
            .insert, .select, .delete, .update, .explain => {
                try self.runDml(state, stmt);
            },
            .select_row => |sr| try _dml.selectRow(self, state, sr),
            .begin_txn => try self.beginTxn(state),
            .commit_txn => try self.endTxn(state, true),
            .rollback_txn => try self.endTxn(state, false),
            .savepoint => |name| try self.savepointStmt(state, name),
            .release_savepoint => |name| try self.releaseStmt(state, name),
            .rollback_to => |name| try self.rollbackToStmt(state, name),
            .set_var => try state.sendCommandComplete("SET"),
            .reset_var => try state.sendCommandComplete("RESET"),
            .deallocate => |name| try self.deallocate(state, name),
            .show_var => |show| try self.showVar(state, show),
            .invalid => |msg| try replyErrorCode(state, pgwire.sqlstate.feature_not_supported, msg),
            .unsupported => try replyErrorCode(
                state,
                pgwire.sqlstate.feature_not_supported,
                "unsupported statement",
            ),
        }
    }

    /// Run one DML statement, transparently re-executing it when a row
    /// lock's read_ts bump invalidates its in-flight snapshot
    /// (error.Restart): the txn keeps its locks and bumped read_ts, its
    /// statement-scoped read tracking rewinds, and the handler re-runs
    /// against the new snapshot. The client never sees a restart. The
    /// implicit txn (if this statement created one) ends here, after
    /// the handler committed it — which keeps its locks held until the
    /// commit has applied.
    fn runDml(self: *Handler, state: *pgwire.ConnState, stmt: _parse.Stmt) !void {
        // A write can only commit on a caught-up leader — reject it up
        // front rather than scanning, locking, and failing at propose,
        // and wait out the prior-term WAL tail first: until it is
        // applied, next_egid and the oracle miss rows committed before
        // a crash, and a txn that began in the election window carries
        // the new term without having waited in newTxn. Reads run on
        // any node (newTxn sets read_ts best-effort), but FOR UPDATE
        // takes row locks and bumps against the oracle — leader-local
        // state — so it is gated like a write. Re-routing to the leader
        // is future work.
        switch (stmt) {
            .insert, .delete, .update => if (!try self.ddlReady(state))
                return,
            .select => |sel| if (sel.for_update and
                !try self.ddlReady(state)) return,
            else => {},
        }
        // Each restart re-raises the floor to a fresh, strictly higher
        // commit — progress, not a loop — but a pathological rate of
        // conflicting commits could starve us; cap and surface it.
        const max_restarts = 8;
        if (self.txn) |t| try t.beginStatement();
        var attempts: u32 = 0;
        while (true) {
            const result = switch (stmt) {
                .insert => |ins| _dml.insert(self, state, ins),
                .select => |sel| _dml.select(self, state, sel),
                .delete => |del| _dml.delete(self, state, del),
                .update => |up| _dml.update(self, state, up),
                .explain => |ex| _dml.explain(self, state, ex),
                else => unreachable,
            };
            result catch |err| {
                if (err == error.ReadBelowMinRead) {
                    self.endImplicit();
                    return replySnapshotTooOld(state);
                }
                // A yield point in a write body stopped the statement
                // for its memory; the scans answer their own.
                if (err == error.MemLimit) {
                    self.endImplicit();
                    return replyMemLimit(state);
                }
                if (err != error.Restart) {
                    self.endImplicit();
                    return err;
                }
                // Restart statement
                attempts += 1;
                const t = self.txn orelse
                    unreachable; // Restart comes from a lock, locks from a txn
                if (attempts <= max_restarts) {
                    t.restartStatement();
                    continue;
                }
                try replyErrorCode(
                    state,
                    pgwire.sqlstate.serialization_failure,
                    "too many statement restarts, retry the transaction",
                );
            };
            break;
        }
        self.endImplicit();
    }

    /// The Database for `ns`: the cached one when it is the session's,
    /// else resolved (and cached) through Server.database.
    pub fn sessionDb(self: *Handler, ns: u64) !*Database {
        if (self.db) |d| {
            if (d.ns == ns) return d;
        }
        const d = try self.srv.database(ns);
        self.db = d;
        return d;
    }

    /// The cached Table for `table_key`, through the session's
    /// Database — the per-statement schema lookup. Held until the
    /// statement is answered (`open_tables`), so no caller releases
    /// it.
    pub fn openTable(
        self: *Handler,
        table_key: zdb.kv.TableKey,
    ) !*_table.Table {
        const tbl = try self.srv.openTableIn(
            try self.sessionDb(table_key.namespace),
            table_key.table_id,
        );
        self.open_tables.append(self.alloc, tbl) catch |err| {
            tbl.release();
            return err;
        };
        return tbl;
    }

    /// The statement in flight is answered: its Tables go.
    fn releaseTables(self: *Handler) void {
        for (self.open_tables.items) |tbl| tbl.release();
        self.open_tables.clearRetainingCapacity();
    }

    /// Reserve the next egid for a table (see Server.allocEgid).
    pub fn allocEgid(self: *Handler, table_key: zdb.kv.TableKey) !u64 {
        return self.srv.allocEgidIn(
            try self.sessionDb(table_key.namespace),
            table_key.table_id,
        );
    }

    pub fn newTxn(self: *Handler, ns: u64) !*_txn.Txn {
        const eng = self.srv.engine;
        // The term is read before anything that can park — the barrier,
        // and sessionDb, which builds the Database on first use — so an
        // election during BEGIN leaves the txn in the old term, where
        // the term check aborts it, rather than in the new one with a
        // snapshot that predates the recovered WAL tail.
        const term = eng.node.standing.term;
        // Best-effort catch-up: a leader waits out its committed tail
        // (once per term) so read_ts covers it; a non-leader keeps what
        // it has rather than erroring here. Not a guarantee: a BEGIN
        // between the term bump and become-leader skips it yet carries
        // the new term, which is why leader-side work gates on
        // ddlReady instead.
        eng.catchUp() catch {};
        // Database first, read_ts second: a commit applying between
        // the two is recorded in the oracle, as the database now
        // exists, so a conflict newer than our snapshot can never go
        // unrecorded.
        const db = try self.sessionDb(ns);
        const t = try eng.allocator.create(_txn.Txn);
        errdefer eng.allocator.destroy(t);
        // Counted on the session's tenant, not a statement: a block's
        // held rows, bitmaps and cursors outlive the statement's ctx.
        t.* = _txn.Txn.init(
            fiber.allocator(.tenant),
            self.srv.next_txn_id.fetchAdd(1, .monotonic),
            eng.node.appliedTs(),
            term,
            db,
            eng.forest,
        );
        t.start_us = utils.timestampNow(.realtime, .micros);
        return t;
    }

    /// The transaction a DML statement runs in: the open interactive
    /// block, or a fresh implicit txn (implicit=true) the statement itself
    /// commits.
    pub fn statementTxn(self: *Handler, ns: u64) !*_txn.Txn {
        // The open block's txn — or, on a restart re-entry, the
        // statement's own implicit txn (locks + bumped read_ts intact).
        if (self.txn) |t| return t;

        const t = try self.newTxn(ns);
        t.implicit = true;
        self.txn = t;
        return t;
    }

    /// A DML statement's txn and the table it resolved to.
    pub const DmlTxn = struct {
        tx: *_txn.Txn,
        table_key: zdb.kv.TableKey,
    };

    /// Resolve `table` and take its shared lock in the statement's txn
    /// (the global lock order is table → row). Null means the
    /// statement is answered: no such table, a lock error, or a
    /// dropped database. DDL holds the lock exclusively, so the name
    /// is resolved again once the lock is held: if it no longer names
    /// the locked table, a DROP TABLE landed during the wait and the
    /// answer is 42P01, recreated since or not. The hold left on the
    /// dropped id is inert: ids are never reused. The `dropped` check
    /// comes after the take (see Database.dropped) and before the
    /// second lookup, so a dropped database answers 3D000.
    pub fn dmlTxn(
        self: *Handler,
        state: *pgwire.ConnState,
        ns: u64,
        table: String,
    ) !?DmlTxn {
        const manifest = &self.srv.engine.forest.ground.manifest;
        if (manifest.lookupTable(ns, table)) |table_id| {
            const tx = try self.statementTxn(ns);
            tx.lockTable(table_id, .shared) catch |err| {
                try replyLockErr(state, err);
                return null;
            };
            const db = try self.sessionDb(ns);
            if (db.dropped.load(.acquire)) {
                try replyErrorCode(
                    state,
                    pgwire.sqlstate.invalid_catalog_name,
                    "database does not exist",
                );
                return null;
            }
            // A second check after acquiring the lock on table to ensure we
            // still have this table.
            if (manifest.lookupTable(ns, table) == table_id) return .{
                .tx = tx,
                .table_key = .{ .namespace = ns, .table_id = table_id },
            };
        }
        try replyErrorCode(
            state,
            pgwire.sqlstate.undefined_table,
            "table does not exist",
        );
        return null;
    }

    /// End the statement's implicit txn, if that is what's live. The
    /// `implicit` guard is load-bearing: runDml calls this after every
    /// DML statement, including ones inside an open block — whose txn
    /// must survive until COMMIT/ROLLBACK.
    pub fn endImplicit(self: *Handler) void {
        if (self.txn) |t| {
            if (!t.implicit) return;
            self.destroyTxn(t);
            self.txn = null;
        }
    }

    fn beginTxn(self: *Handler, state: *pgwire.ConnState) !void {
        if (self.txn != null) {
            // Postgres warns and no-ops.
            log.debug("BEGIN inside a transaction block — no-op", .{});
            return state.sendCommandComplete("BEGIN");
        }
        const ns = try self.sessionNamespace(state) orelse return;
        const t = try self.newTxn(ns);
        self.txn = t;
        state.tx_status = .in_tx;
        try state.sendCommandComplete("BEGIN");
    }

    /// SAVEPOINT: a point the block can come back to. Outside a block
    /// it is an error (25P01), as in Postgres.
    fn savepointStmt(self: *Handler, state: *pgwire.ConnState, name: String) !void {
        const t = self.txn orelse return replyNoBlock(state, "SAVEPOINT");
        try t.savepoint(name);
        try state.sendCommandComplete("SAVEPOINT");
    }

    fn releaseStmt(self: *Handler, state: *pgwire.ConnState, name: String) !void {
        const t = self.txn orelse
            return replyNoBlock(state, "RELEASE SAVEPOINT");
        if (!t.releaseSavepoint(name)) return replyNoSavepoint(state, name);
        try state.sendCommandComplete("RELEASE");
    }

    /// ROLLBACK TO: the writes since the savepoint are gone and a failed
    /// block is live again, unless the failure doomed it (Txn.doomed):
    /// then 40001, the client retries the transaction.
    fn rollbackToStmt(self: *Handler, state: *pgwire.ConnState, name: String) !void {
        const t = self.txn orelse
            return replyNoBlock(state, "ROLLBACK TO SAVEPOINT");
        if (t.doomed) return replyErrorCode(
            state,
            pgwire.sqlstate.serialization_failure,
            "the transaction was aborted by an earlier error and cannot " ++
                "roll back to a savepoint, retry it",
        );
        if (!try t.rollbackToSavepoint(name))
            return replyNoSavepoint(state, name);
        state.tx_status = .in_tx;
        try state.sendCommandComplete("ROLLBACK");
    }

    /// COMMIT (commit=true) or ROLLBACK ends the block either way:
    /// COMMIT of a failed txn rolls back and says so (tag ROLLBACK,
    /// Postgres behavior); outside a block both warn and no-op.
    fn endTxn(self: *Handler, state: *pgwire.ConnState, commit: bool) !void {
        const t = self.txn orelse {
            log.debug("{s} outside a transaction block — no-op", .{
                if (commit) "COMMIT" else "ROLLBACK",
            });
            return state.sendCommandComplete(if (commit) "COMMIT" else "ROLLBACK");
        };
        defer {
            self.destroyTxn(t);
            self.txn = null;
            state.tx_status = .idle;
        }
        if (commit and !t.failed) {
            var arena = fiber.ctx().newArena();
            defer arena.deinit();
            if (!try self.commitOrReply(state, arena.allocator(), t, "commit", "txn")) return;
            return state.sendCommandComplete("COMMIT");
        }
        try state.sendCommandComplete("ROLLBACK");
    }

    /// Commit an implicit txn: propose the pending write set as ONE
    /// .data entry and wait for local apply, so the statement's effects
    /// are readable the moment the client sees CommandComplete. Empty
    /// write set → nothing to propose. `error.LeaderChanged` if the term
    /// moved since begin: another leader may have committed writes our
    /// locked reads never saw, so the write set must not be proposed.
    pub fn commitTxn(self: *Handler, a: std.mem.Allocator, tx: *_txn.Txn) !void {
        const kvs = try tx.wireKvs(a);
        if (kvs.len == 0) return;
        fiber.ctx().record("{d} kvs on the wire", .{kvs.len});
        const node = self.srv.engine.node;
        if (!node.isLeader() or node.standing.term != tx.term)
            return error.LeaderChanged;
        try self.srv.engine.proposeWrites(tx.ns, kvs, .apply);
    }

    /// Commit + shared reply mapping for DML: leader change → 40001
    /// (retry); anything else logs and reports a generic failure.
    /// Returns true when committed — the caller sends CommandComplete.
    pub fn commitOrReply(
        self: *Handler,
        state: *pgwire.ConnState,
        a: std.mem.Allocator,
        tx: *_txn.Txn,
        comptime verb: String,
        table_name: String,
    ) !bool {
        self.commitTxn(a, tx) catch |err| switch (err) {
            error.LeaderChanged => {
                try replyErrorCode(state, pgwire.sqlstate.serialization_failure, "leader changed, transaction aborted");
                return false;
            },
            else => {
                log.err(
                    verb ++ " '{s}' (txn={d}): propose: {s}",
                    .{ table_name, tx.id, @errorName(err) },
                );
                try replyError(state, verb ++ " failed");
                return false;
            },
        };
        return true;
    }
};

/// 25P01: a savepoint statement outside a transaction block.
fn replyNoBlock(state: *pgwire.ConnState, comptime verb: String) !void {
    return replyErrorCode(
        state,
        pgwire.sqlstate.no_active_sql_transaction,
        verb ++ " can only be used in transaction blocks",
    );
}

/// 3B001: no savepoint of that name is in effect.
fn replyNoSavepoint(state: *pgwire.ConnState, name: String) !void {
    var arena = fiber.ctx().newArena();
    defer arena.deinit();
    const msg = try std.fmt.allocPrint(
        arena.allocator(),
        "savepoint \"{s}\" does not exist",
        .{name},
    );
    return replyErrorCode(
        state,
        pgwire.sqlstate.invalid_savepoint_specification,
        msg,
    );
}

/// 25P02: the block is aborted and only COMMIT/ROLLBACK is taken.
fn replyFailedBlock(state: *pgwire.ConnState) !void {
    return replyErrorCode(
        state,
        pgwire.sqlstate.in_failed_sql_transaction,
        "current transaction is aborted, commands ignored until end of " ++
            "transaction block",
    );
}

/// Map a lock failure onto the wire. Deadlock: this statement's wait
/// would have closed a cycle — it is the victim; 40P01, the client
/// retries. Upgrade: SQL never upgrades shared→exclusive by
/// construction (DDL is rejected inside txn blocks), so this is an
/// internal bug surfaced loudly rather than a hang.
pub fn replyLockErr(state: *pgwire.ConnState, err: anyerror) !void {
    return switch (err) {
        error.Deadlock => replyErrorCode(
            state,
            pgwire.sqlstate.deadlock_detected,
            "deadlock detected — retry the transaction",
        ),
        error.Conflict => replyErrorCode(
            state,
            pgwire.sqlstate.serialization_failure,
            "could not serialize access due to concurrent update",
        ),
        error.Upgrade => {
            log.err("shared->exclusive lock upgrade attempted", .{});
            return replyError(state, "internal error: lock upgrade");
        },
        // error.Restart propagates here: the statement driver retries.
        else => err,
    };
}

/// One resolved SET assignment: the cell's decode-order index + its typed
pub fn replyError(state: *pgwire.ConnState, msg: String) !void {
    try state.sendError(.{
        .code = pgwire.sqlstate.internal_error,
        .message = msg,
    });
}

pub fn replyErrorCode(state: *pgwire.ConnState, code: [5]u8, msg: String) !void {
    try state.sendError(.{ .code = code, .message = msg });
}

/// A table or an index was dropped under a statement reading it. On
/// the node that runs the drop the table's lock keeps the two apart;
/// a follower applies the drop with no such lock. The statement has
/// no answer as of its snapshot any more, and asked again it finds
/// the table gone.
pub fn replyDropped(state: *pgwire.ConnState) !void {
    return replyErrorCode(
        state,
        pgwire.sqlstate.serialization_failure,
        "a table was dropped while the statement read it, retry",
    );
}

/// Answer a table whose schema could not be loaded for `what`, the
/// statement. Its catalog dropped under the read, as a follower
/// applies a DROP DATABASE, is the statement's to ask again and no
/// failure of the server.
pub fn replySchemaErr(
    state: *pgwire.ConnState,
    what: String,
    table: String,
    err: anyerror,
) !void {
    if (err == error.TableDropped) return replyDropped(state);

    log.err("{s} '{s}': load schema: {s}", .{ what, table, @errorName(err) });
    return replyError(state, "failed to load table schema");
}

/// Answer a read of storage that failed, with the code Postgres has
/// for it. Bytes that were read and are wrong are data_corrupted.
/// Any other error is the store not giving the bytes, io_error: the
/// set is open, and a real disk's errors come under names no list
/// here would hold.
pub fn replyStorageErr(
    state: *pgwire.ConnState,
    err: anyerror,
    msg: String,
) !void {
    if (err == error.TableDropped) return replyDropped(state);

    const code = switch (err) {
        error.CorruptTable,
        error.ChecksumMismatch,
        error.CorruptPosting,
        error.CorruptIndexEntry,
        => pgwire.sqlstate.data_corrupted,
        error.OutOfMemory => pgwire.sqlstate.out_of_memory,
        else => pgwire.sqlstate.io_error,
    };
    return replyErrorCode(state, code, msg);
}

/// The tenant waited its bound for memory and is still past its soft limit
/// (`Tenant.payForMem`): the statement did not start.
fn replyMemShare(state: *pgwire.ConnState) !void {
    return replyErrorCode(
        state,
        pgwire.sqlstate.out_of_memory,
        "out of memory: the database is past its memory limit",
    );
}

/// The statement holds more than the per-statement cap
/// (`--memory query_bytes`) or, with the statement pool full, more
/// than its database's share of it: a yield point stopped it.
pub fn replyMemLimit(state: *pgwire.ConnState) !void {
    return replyErrorCode(
        state,
        pgwire.sqlstate.out_of_memory,
        "out of memory: the statement is over its memory limit",
    );
}

/// A read was refused as below the read floor
/// (`error.ReadBelowMinRead`): the txn was open longer than the forest
/// holds the floor for, or on a node whose floor is another node's to
/// set. The versions it would read may be gone, so it cannot go on; a
/// new txn reads at a current timestamp.
pub fn replySnapshotTooOld(state: *pgwire.ConnState) !void {
    return replyErrorCode(
        state,
        pgwire.sqlstate.snapshot_too_old,
        "snapshot too old: the transaction's snapshot is below the " ++
            "read floor, retry it",
    );
}
