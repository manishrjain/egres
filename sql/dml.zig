// Copyright 2026 Manish R Jain
// SPDX-License-Identifier: Apache-2.0

//! The four DML statement bodies — INSERT, SELECT, DELETE, UPDATE.
//! Each resolves its table and WHERE, plans the read (plan.zig) and
//! runs it (exec.zig) for the rows it acts on, maintains every index
//! (one path for unique entries and postings — see the index
//! maintenance section), and buffers the result into the statement's
//! txn. The restart loop that re-runs these on a read_ts bump lives
//! in server.runDml.
//!
//! Free functions over `*Handler` — see the note in ddl.zig.

const std = @import("std");
const fiber = @import("zfiber");
const utils = @import("utils");
const engine = @import("engine");
const pgwire = @import("pgwire");
const zdb = @import("zdb");

const _exec = @import("exec.zig");
const _explain = @import("explain.zig");
const _expr = @import("expr.zig");
const _parse = @import("parse.zig");
const _key = @import("key.zig");
const _plan = @import("plan.zig");
const _pred = @import("pred.zig");
const _row = @import("row.zig");
const _schema = @import("schema.zig");
const _aggregate = @import("aggregate.zig");
const _scope = @import("scope.zig");
const _stats = @import("stats.zig");
const _table = @import("table.zig");
const _txn = @import("txn.zig");
const _value = @import("value.zig");
const _server = @import("server.zig");

const ExecCtx = _exec.ExecCtx;
const Handler = _server.Handler;
const PostingOp = _txn.Txn.PostingOp;
const Pred = _pred.Pred;
const Node = _expr.Node;
const Scope = _scope.Scope;
const String = _value.String;
const litToValue = _parse.litToValue;
const log = std.log.scoped(.sql);
const replyError = _server.replyError;
const replyErrorCode = _server.replyErrorCode;
const replyStorageErr = _server.replyStorageErr;
const replyLockErr = _server.replyLockErr;

pub fn insert(self: *Handler, state: *pgwire.ConnState, ins: _parse.Insert) !void {
    const ns = try self.sessionNamespace(state) orelse return;

    var arena = fiber.ctx().newArena();
    defer arena.deinit();
    const arloc = arena.allocator();

    const dml = (try self.dmlTxn(state, ns, ins.table)) orelse return;
    const tx = dml.tx;
    const table_key = dml.table_key;

    // Open AFTER the table lock: a statement that parked behind
    // DDL holding the table lock exclusively (CREATE/DROP INDEX)
    // must see the reloaded schema, not a stale cached Table.
    const tbl = self.openTable(table_key) catch |err| {
        log.err("insert into '{s}': load schema: {s}", .{ ins.table, @errorName(err) });
        return replyError(state, "failed to load table schema");
    };
    if (!try bumpToIndexes(state, arloc, tx, tbl)) return;
    const sources = oneSource(ins.alias orelse ins.table, tbl);
    const scope = Scope{ .sources = &sources };
    fiber.ctx().record("txn begun, table open", .{});

    // RETURNING id, name: bound before any row is parsed or locked, so
    // an unknown column is 42703 with nothing written.
    var ret: ?Outputs = null;
    if (ins.returning) |projection| {
        ret = (try projectionOrReply(
            self,
            state,
            arloc,
            scope,
            projection,
        )) orelse return;
    }

    // INSERT INTO t (a, b): the column each VALUES position writes
    // (its cell is Column.pos). INSERT INTO t without a list is the
    // live columns in order. The egid is never a target: the server
    // allocates it (write), by design.
    const target_cols: []const _table.Column = blk: {
        const cols = ins.columns orelse break :blk tbl.columns;

        const list = try arloc.alloc(_table.Column, cols.len);
        for (cols, list) |name, *target| {
            const col = tbl.column(name) orelse
                return replyErrorCode(state, pgwire.sqlstate.undefined_column, "column does not exist");
            if (col.isEgid())
                return replyErrorCode(state, pgwire.sqlstate.feature_not_supported, "inserting an explicit egid is not supported yet");
            target.* = col.*;
        }
        break :blk list;
    };

    // Every row coerced into the cells of one Change, before any lock
    // or write: a Restart re-runs the whole statement, and a query
    // over the target table reads it as it was.
    const changes = if (ins.query) |*query|
        (try queryChanges(self, state, arloc, query, tbl, target_cols)) orelse
            return
    else
        try arloc.alloc(Change, ins.rows.len);
    for (ins.rows, changes[0..ins.rows.len]) |row_lits, *change| {
        try fiber.ctx().meter();

        if (row_lits.len != target_cols.len)
            return replyErrorCode(state, pgwire.sqlstate.syntax_error, "INSERT has the wrong number of values");

        const cells = try arloc.alloc(_value.Value, tbl.columns.len);
        @memset(cells, .null_value);
        for (row_lits, target_cols) |lit, col| {
            cells[col.pos] = (try coerceLiteral(
                state,
                arloc,
                lit,
                col,
                tx.start_us,
                self.portal.params,
            )) orelse return;
        }
        // NOT NULL is checked on the proposed row, before ON CONFLICT
        // may drop it: INSERT INTO t VALUES (1, NULL) ON CONFLICT DO
        // NOTHING is 23502 even when id 1 exists, as in Postgres.
        for (tbl.columns) |*col| {
            if (cells[col.pos] == .null_value and col.not_null)
                return replyNullViolation(state, arloc, ins.table, col);
        }
        change.* = .{ .post = cells };
    }
    fiber.ctx().record("{d} rows parsed", .{changes.len});

    // INSERT INTO t VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET n = 7:
    // the stored row with id 1 is gathered and locked here, before any
    // index key — the writer lock order (rows, then keys) — and the
    // action rewrites the change that proposed id 1.
    var ctx = ExecCtx{
        .arloc = arloc,
        .scratch = .init(tx.allocator),
        .tx = tx,
        .tbl = scope.sources[0].table,
        .scope = scope,
        .lock = true,
    };
    defer ctx.deinit();
    var uniques: []Unique = &.{};
    if (ins.on_conflict) |oc| {
        uniques = (try uniqueIndexes(state, arloc, tbl, oc)) orelse return;
        const ok = try resolveConflicts(
            self,
            state,
            &ctx,
            oc,
            uniques,
            changes,
        );
        if (!ok) return;
    }

    // The whole VALUES list commits atomically as one .data entry; an
    // implicit txn waits for apply so an immediate SELECT on this
    // session sees the rows.
    const affected = (try write(
        self,
        state,
        &ctx,
        changes,
        uniques,
        ret != null,
    )) orelse return;
    var suspended = false;
    if (ret) |proj| {
        suspended = (try sendReturning(
            self,
            state,
            scope,
            tx,
            proj,
            changes,
        )) orelse return;
    }

    if (tx.implicit) {
        if (!try self.commitOrReply(state, arloc, tx, "insert", ins.table)) return;
    }

    if (suspended) return state.sendPortalSuspended();
    // Postgres counts the updated rows in the tag too.
    const tag = try std.fmt.allocPrint(arloc, "INSERT 0 {d}", .{affected});
    try state.sendCommandComplete(tag);
}

/// INSERT ... SELECT: the query bound and planned as `select` is
/// (bindQuery), in the target table's namespace and under the
/// statement's transaction (dmlTxn hands every table the session's),
/// each output row coerced into the target columns as a VALUES row's
/// literals are and checked for NOT NULL. Every row is gathered before
/// the first write, so a query over the target table sees it as it
/// was, and the gathered rows live on the statement arena until then.
/// Null = the error was sent.
fn queryChanges(
    self: *Handler,
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    sel: *const _parse.Select,
    tbl: *const _table.Table,
    target_cols: []const _table.Column,
) !?[]Change {
    var query = (try bindQuery(
        self,
        state,
        arloc,
        tbl.key.namespace,
        sel,
    )) orelse return null;
    defer query.deinit();

    const proj = query.proj;
    if (proj.outs.len != target_cols.len) {
        const msg = if (proj.outs.len > target_cols.len)
            "INSERT has more expressions than target columns"
        else
            "INSERT has more target columns than expressions";
        try replyErrorCode(state, pgwire.sqlstate.syntax_error, msg);
        return null;
    }

    var ctx = query.execCtx(arloc, sel.for_update);
    defer ctx.deinit();

    const batch = try self.batch();
    var changes: std.ArrayList(Change) = .empty;
    while (true) {
        const valid = query.plan.root.next(&ctx, batch) catch |err| {
            const name = query.from.sources[0].table.name;
            try replyRunErr(state, "insert from", name, err);
            return null;
        };
        if (!valid) break;

        var it = batch.selected();
        while (it.next()) |items| {
            try fiber.ctx().meter();

            const row = ctx.row(items);
            const cells = try arloc.alloc(_value.Value, tbl.columns.len);
            @memset(cells, .null_value);

            for (proj.outs, target_cols) |node, col| {
                const v = node.cell(row) catch |err| {
                    try replyEmitErr(state, err);
                    return null;
                };
                // A text cell borrows the batch, which the next fill
                // reuses; the change outlives it.
                const fitted = _value.valueToColumn(
                    arloc,
                    v,
                    &col,
                ) catch |err| {
                    if (err == error.OutOfMemory) return err;

                    try replyCoerceErr(state, arloc, &col, err);
                    return null;
                };
                cells[col.pos] = try fitted.dupe(arloc);
            }
            for (tbl.columns) |*col| {
                if (cells[col.pos] == .null_value and col.not_null) {
                    try replyNullViolation(state, arloc, tbl.name, col);
                    return null;
                }
            }
            try changes.append(arloc, .{ .post = cells });
        }
    }
    return changes.items;
}

/// EXPLAIN SELECT: the SELECT bound and planned as `select` plans it,
/// then printed (explain.zig) instead of run, one text row per line
/// under a QUERY PLAN column, as Postgres answers. The table is
/// opened under the statement's txn like any read, so the schema and
/// the index validity the plan reads are the ones a run would see.
pub fn explain(self: *Handler, state: *pgwire.ConnState, ex: _parse.Explain) !void {
    const sel = ex.select;
    const ns = try self.sessionNamespace(state) orelse return;

    var arena = fiber.ctx().newArena();
    defer arena.deinit();
    const arloc = arena.allocator();

    var query = (try bindQuery(self, state, arloc, ns, &sel)) orelse return;
    defer query.deinit();

    // Each FROM source's statistics, by slot; null for a table without
    // any.
    const from = query.from;
    const stats = try arloc.alloc(?_stats.TableStats, from.sources.len);
    for (from.sources, stats) |src, *st| {
        // A memory table has none: its rows are counted in the plan.
        st.* = if (src.mem != null)
            null
        else
            try _stats.tableStats(arloc, query.tx.forest, src.table.key);
    }
    const lines = try _explain.render(arloc, query.out, &query.plan, stats);

    if (self.mode == .simple) try describeExplain(state);
    for (lines) |line| {
        var dw = try state.beginDataRow(1);
        try (try dw.beginColumn()).writeAll(line);
        dw.endColumn();
        try dw.finish();
    }
    try state.sendCommandComplete("EXPLAIN");
}

/// EXPLAIN's one column, as Postgres names it.
pub fn describeExplain(state: *pgwire.ConnState) !void {
    try state.sendRowDescription(&.{.{ .name = "QUERY PLAN" }});
}

pub fn select(self: *Handler, state: *pgwire.ConnState, sel: _parse.Select) !void {
    const ns = try self.sessionNamespace(state) orelse return;

    var arena = fiber.ctx().newArena();
    defer arena.deinit();
    const arloc = arena.allocator();

    var query = (try bindQuery(self, state, arloc, ns, &sel)) orelse return;
    defer query.deinit();

    const scope = query.out;
    const proj = query.proj;
    // Branch-only diagnostic for the soak panic: the field names as
    // bound, checked again right before the row description goes out.
    const diag = FieldDiag.capture(proj.fields);
    var emitter = RowEmitter{
        .state = state,
        .scope = scope,
        .proj = proj,
        .scratch = .init(query.tx.allocator),
        .limit = self.portal.max_rows,
    };
    defer emitter.scratch.deinit();

    // One loop for every kind of plan. Plain SELECT streams each fill
    // to the wire; under FOR UPDATE the root's first `next` gathers
    // every match (values included) and locks every one — none
    // committed above read_ts (that lockRows would have bumped →
    // restarted), so the rows it then serves are the newest versions,
    // frozen by our locks. An aggregated SELECT's one row arrives
    // from its Aggregate node like any other.
    var ctx = query.execCtx(arloc, sel.for_update);
    defer ctx.deinit();
    const batch = try self.batch();
    // The row description goes out after the first fill — after
    // whatever the root had to do to produce it. For a locking plan
    // that is the whole gather and every lock, so nothing reaches the
    // wire before the last lock and a Restart re-runs a statement
    // that has sent nothing. An empty result still gets its description.
    // On the extended path it is Describe's to send (describeRows),
    // never Execute's.
    // Execute's row limit: the rows that fit go out, and a row left
    // over suspends the portal instead of completing it, as Postgres
    // does (the client resumes there; here the next Execute on the
    // portal is refused, pgwire.ConnState). A result that fits
    // completes normally — a driver that asks for one row of a
    // statement it expects no rows from gets its CommandComplete.
    var first = true;
    var suspended = false;
    outer: while (true) {
        // An executor error is a read failure — replied; an emit
        // error is a wire error — surfaced to the serve loop.
        const valid = query.plan.root.next(&ctx, batch) catch |err|
            return replyRunErr(
                state,
                "select from",
                query.from.sources[0].table.name,
                err,
            );
        if (first) {
            if (self.mode == .simple) {
                diag.check(proj.fields);
                try state.sendRowDescription(proj.fields);
            }
            first = false;
        }
        // An invalid batch is an empty one (RowNode.next): nothing to
        // count or emit, and the plan is exhausted.
        if (!valid) break;
        var it = batch.selected();
        while (it.next()) |row| {
            if (emitter.full()) {
                suspended = true;
                break :outer;
            }
            // A target that fails to compute ends the result with the
            // error, as in Postgres; a wire error goes to the serve loop.
            emitter.emit(row) catch |err| return replyEmitErr(state, err);
        }
    }
    if (suspended) return state.sendPortalSuspended();
    try state.sendCommandComplete(try std.fmt.allocPrint(arloc, "SELECT {d}", .{emitter.count}));
}

pub fn delete(self: *Handler, state: *pgwire.ConnState, del: _parse.Delete) !void {
    const ns = try self.sessionNamespace(state) orelse return;
    var arena = fiber.ctx().newArena();
    defer arena.deinit();
    const arloc = arena.allocator();

    const dml = (try self.dmlTxn(state, ns, del.table)) orelse return;
    const tx = dml.tx;
    const table_key = dml.table_key;

    // Open AFTER the table lock — see insert's comment.
    const tbl = self.openTable(table_key) catch |err| {
        logDeleteErr(del.table, "load schema", err);
        return replyError(state, "failed to load table schema");
    };
    if (!try bumpToIndexes(state, arloc, tx, tbl)) return;
    const sources = oneSource(del.alias orelse del.table, tbl);
    const scope = Scope{ .sources = &sources };

    // RETURNING *: the rows as they were, bound before any lock.
    var ret: ?Outputs = null;
    if (del.returning) |projection| {
        ret = (try projectionOrReply(
            self,
            state,
            arloc,
            scope,
            projection,
        )) orelse return;
    }

    // Plan the WHERE: an egid or indexed term drives point reads,
    // anything else scans; no WHERE → tombstone every live row.
    // Materialize gathers the matches and locks every one; then they
    // are tombstoned from the gathered rows.
    const own: _plan.From = .{ .source = 0 };
    var plan = (try planFor(self, state, arloc, scope, &own, del.where, .{
        .read_ts = tx.read_ts,
        // Indexed tables keep the old bytes so every index entry —
        // a unique key's tombstone, a posting's remove — can be
        // derived from the row being tombstoned.
        .keep_value = tbl.indexes.len > 0,
    })) orelse return;
    defer plan.deinit();

    var ctx = ExecCtx{
        .arloc = arloc,
        .scratch = .init(tx.allocator),
        .tx = tx,
        .tbl = scope.sources[0].table,
        .scope = scope,
        .lock = true,
    };
    defer ctx.deinit();
    const batch = try self.batch();
    const mat = &plan.root.materialize;
    const rows = mat.gatherAndLockRows(&ctx, batch) catch |err|
        return replyRunErr(state, "delete from", del.table, err);

    // Each gathered row is a Change with no post: every index entry
    // removed, the row tombstoned. Past gatherAndLockRows' locks no
    // candidate committed above read_ts — the gathered rows are the
    // newest versions, frozen by our locks, so no re-read.
    const changes = try arloc.alloc(Change, rows.len);
    for (rows, changes) |item, *change| change.* = .{ .pre = item };
    const n = (try write(
        self,
        state,
        &ctx,
        changes,
        &.{},
        ret != null,
    )) orelse return;
    var suspended = false;
    if (ret) |proj| {
        suspended = (try sendReturning(
            self,
            state,
            scope,
            tx,
            proj,
            changes,
        )) orelse return;
    }
    if (n > 0 and tx.implicit) {
        if (!try self.commitOrReply(state, arloc, tx, "delete", del.table)) return;
    }
    if (suspended) return state.sendPortalSuspended();
    const tag = try std.fmt.allocPrint(arloc, "DELETE {d}", .{n});
    try state.sendCommandComplete(tag);
}

pub fn update(self: *Handler, state: *pgwire.ConnState, up: _parse.Update) !void {
    const ns = try self.sessionNamespace(state) orelse return;
    var arena = fiber.ctx().newArena();
    defer arena.deinit();
    const arloc = arena.allocator();

    const dml = (try self.dmlTxn(state, ns, up.table)) orelse return;
    const tx = dml.tx;
    const table_key = dml.table_key;

    // Open AFTER the table lock — see insert's comment.
    const tbl = self.openTable(table_key) catch |err| {
        log.err("update '{s}': load schema: {s}", .{ up.table, @errorName(err) });
        return replyError(state, "failed to load table schema");
    };
    if (!try bumpToIndexes(state, arloc, tx, tbl)) return;
    const sources = oneSource(up.alias orelse up.table, tbl);
    const scope = Scope{ .sources = &sources };

    // RETURNING id, n: the rows as rewritten, bound before any lock.
    var ret: ?Outputs = null;
    if (up.returning) |projection| {
        ret = (try projectionOrReply(
            self,
            state,
            arloc,
            scope,
            projection,
        )) orelse return;
    }

    // UPDATE t SET a = expr, ...: bound once, before any lock.
    const sets = (try bindSets(self, state, arloc, scope, up.sets, null)) orelse
        return;

    // Plan the WHERE: an egid or indexed term drives point reads,
    // anything else scans; no WHERE → rewrite every live row.
    // Materialize gathers each match's PRE-image and locks every
    // one; the rewrite happens post-lock.
    const own: _plan.From = .{ .source = 0 };
    var plan = (try planFor(self, state, arloc, scope, &own, up.where, .{
        .read_ts = tx.read_ts,
    })) orelse return;
    defer plan.deinit();

    var ctx = ExecCtx{
        .arloc = arloc,
        .scratch = .init(tx.allocator),
        .tx = tx,
        .tbl = scope.sources[0].table,
        .scope = scope,
        .lock = true,
    };
    defer ctx.deinit();
    const batch = try self.batch();
    const mat = &plan.root.materialize;
    const rows = mat.gatherAndLockRows(&ctx, batch) catch |err|
        return replyRunErr(state, "update", up.table, err);

    // SET, per gathered row. Past gatherAndLockRows' locks no candidate
    // committed above read_ts — the pre-images are the newest versions,
    // frozen by our locks. Each is a Change with its post evaluated
    // from it; an eval error ends the statement before any key is
    // locked.
    const changes = try arloc.alloc(Change, rows.len);
    var row: _value.Row = .{};
    for (rows, changes) |*item, *change| {
        try fiber.ctx().meter();

        const post = (try evalSets(
            state,
            arloc,
            tbl,
            item,
            sets,
            &row,
        )) orelse return;
        change.* = .{ .pre = item.*, .post = post };
    }
    const n = (try write(
        self,
        state,
        &ctx,
        changes,
        &.{},
        ret != null,
    )) orelse return;
    var suspended = false;
    if (ret) |proj| {
        suspended = (try sendReturning(
            self,
            state,
            scope,
            tx,
            proj,
            changes,
        )) orelse return;
    }

    if (tx.implicit) {
        if (!try self.commitOrReply(state, arloc, tx, "update", up.table)) return;
    }
    if (suspended) return state.sendPortalSuspended();
    try state.sendCommandComplete(try std.fmt.allocPrint(arloc, "UPDATE {d}", .{n}));
}

/// One row a DML statement changes: `pre`, the stored row it
/// replaces, locked by the gather that found it; `post`, the cells it
/// leaves, by Column.pos. INSERT has a post, DELETE a pre, UPDATE
/// both; neither is a proposed row ON CONFLICT dropped, which `write`
/// skips. `egid` is the row's id, set by `write`. `returned` is the row
/// RETURNING projects, kept by `write` when asked: the row put, or a
/// delete's pre.
const Change = struct {
    pre: ?zdb.kv.Item = null,
    post: ?[]const _value.Value = null,
    egid: u64 = 0,
    returned: ?zdb.kv.Item = null,
};

/// Write a decided list of changes, every pre locked already — the
/// writer lock order is rows, then keys. The index entries are each
/// change's pre keys diffed against its post keys, per index: a key
/// only in the pre is removed, only in the post added, in both left
/// alone — so an insert adds every key, a delete removes every key,
/// and an update moves the keys its SET changed. Each row gets its egid
/// first (a fresh one without a pre), since a key may carry it. Then
/// the unique keys are locked, each row is put — the post marshalled,
/// or a tombstone — and the index entries are written. Nothing is
/// buffered before the last lock: a Restart re-runs the statement,
/// and the egids it took are left as a gap, as a rollback leaves them.
/// `uniques` are the indexes an ON CONFLICT resolved against, for the
/// probe; empty otherwise. `returning` keeps each written row in its
/// change's `returned`. Returns the rows written; null = replied.
fn write(
    self: *Handler,
    state: *pgwire.ConnState,
    ctx: *const ExecCtx,
    changes: []Change,
    uniques: []const Unique,
    returning: bool,
) !?usize {
    const arloc = ctx.arloc;
    const tbl = ctx.tbl;
    const table_key = tbl.key;
    const tx = ctx.tx;

    var keys: std.ArrayList(IndexKey) = .empty;
    for (changes, 0..) |*change, ri| {
        try fiber.ctx().meter();

        if (change.pre) |item| {
            change.egid = _key.decodeEgid(item.key.primary).?;
        } else if (change.post != null) {
            change.egid = self.allocEgid(table_key) catch |err| {
                log.err("write '{s}': alloc egid: {s}", .{
                    tbl.name, @errorName(err),
                });
                try replyStorageErr(state, err, "row id allocation failed");
                return null;
            };
        }
        for (tbl.indexes) |*idx| {
            // A building index gets no entries from DML: nothing reads
            // it yet, and its build merges in every row written
            // meanwhile (index_ddl.zig).
            if (idx.isBuilding()) continue;
            const old: []const String = if (change.pre) |*item|
                try idx.keys(
                    arloc,
                    tbl.parseCol(item, idx.column),
                    change.egid,
                )
            else
                &.{};
            const new: []const String = if (change.post) |cells|
                try idx.keys(arloc, cells[idx.column.pos], change.egid)
            else
                &.{};
            // INSERT INTO t (k) VALUES (<70000 chars>) on an indexed k:
            // refused here, where it is the client's error, not at the
            // flush that could never write it.
            for (new) |key| if (key.len > zdb.kv.Key.max_primary_len) {
                try replyIndexKeyTooLong(state, arloc, idx, tbl.name);
                return null;
            };
            for (old) |key| if (!containsKey(new, key))
                try keys.append(arloc, .{
                    .idx = idx,
                    .key = key,
                    .row = ri,
                    .op = .remove,
                });
            for (new) |key| if (!containsKey(old, key))
                try keys.append(arloc, .{
                    .idx = idx,
                    .key = key,
                    .row = ri,
                    .op = .add,
                });
        }
    }
    if (!try sortAndLockIndexKeys(state, tx, keys.items)) return null;
    fiber.ctx().record("{d} index keys locked", .{keys.items.len});

    // Every lock is held: no Restart past here (puts don't bump).
    var buf: std.ArrayList(u8) = .empty; // marshalRow resets it
    var count: usize = 0;
    for (changes) |*change| {
        if (change.pre == null and change.post == null) continue;
        count += 1;
        const ekey = _key.encodeEgid(change.egid);
        if (change.post) |cells| {
            const bytes = try _row.marshalRow(arloc, &tbl.ps, cells, &buf);
            try tx.put(table_key.table_id, &ekey, bytes, .{});
            // INSERT ... RETURNING reads the row as put: the bytes
            // copied out of the reused buffer, under the put's key.
            if (returning) change.returned = .{
                .key = .{
                    .namespace = table_key.namespace,
                    .table_id = table_key.table_id,
                    .primary = try arloc.dupe(u8, &ekey),
                },
                .versions = .{ .one = .{
                    .ts = tx.read_ts,
                    .meta = .{},
                    .value = try arloc.dupe(u8, bytes),
                } },
            };
        } else {
            const meta: zdb.kv.Meta = .{ .kind = .deleted };
            try tx.put(table_key.table_id, &ekey, "", meta);
            // DELETE ... RETURNING gives the row as it was.
            if (returning) change.returned = change.pre;
        }
    }
    fiber.ctx().record("{d} rows buffered", .{count});
    if (!try applyIndexKeys(state, tx, keys.items, changes, uniques))
        return null;
    return count;
}

/// A unique index ON CONFLICT resolves against, with the change that
/// proposes each of its keys. For
///   INSERT INTO t VALUES (1, 5), (2, 6) ON CONFLICT (id) DO NOTHING
/// the pkey index with {1 → change 0, 2 → change 1}: a stored row with
/// id 1 finds its proposer in one lookup, and a key proposed twice is
/// noticed.
const Unique = struct {
    idx: *const _table.Index,
    change_by_key: std.StringHashMapUnmanaged(usize) = .empty,
};

/// The indexes an ON CONFLICT collides on. ON CONFLICT (id) is the
/// unique indexes on id; a bare ON CONFLICT DO NOTHING every unique
/// index. null = replied: ON CONFLICT (nosuch) is 42703, ON CONFLICT
/// (n) with no unique index on n is 42P10 (Postgres's wording).
fn uniqueIndexes(
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    tbl: *const _table.Table,
    oc: _parse.OnConflict,
) !?[]Unique {
    var col: ?*const _table.Column = null;
    if (oc.column) |name| {
        col = tbl.column(name) orelse {
            try replyUndefinedColumn(state);
            return null;
        };
    }
    const idxs = try tbl.uniqueIndexes(arloc, col);
    if (col != null and idxs.len == 0) {
        try replyErrorCode(
            state,
            pgwire.sqlstate.invalid_column_reference,
            "there is no unique or exclusion constraint matching the " ++
                "ON CONFLICT specification",
        );
        return null;
    }
    const uniques = try arloc.alloc(Unique, idxs.len);
    for (idxs, uniques) |idx, *unique| unique.* = .{ .idx = idx };
    return uniques;
}

/// Rewrite the changes under ON CONFLICT. For
///   INSERT INTO t VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET n = 7
/// with (1, 10) stored: the stored row becomes the change's pre,
/// gathered and locked like an UPDATE's match (the gather is
/// pending-aware, so a row this transaction inserted earlier collides
/// too), and the action sets its post to (1, 7). false = replied.
fn resolveConflicts(
    self: *Handler,
    state: *pgwire.ConnState,
    ctx: *ExecCtx,
    oc: _parse.OnConflict,
    uniques: []Unique,
    changes: []Change,
) !bool {
    const arloc = ctx.arloc;
    const tbl = ctx.tbl;
    // The INSERT's scope: its table under its alias, slot 0.
    const scope = ctx.scope;

    // The keys the proposed rows would add: for VALUES (1, 5), (2, 6)
    // ON CONFLICT (id) the predicate id = 1 OR id = 2, each key noted
    // under its change.
    const pred = collisionPred(arloc, uniques, changes, oc.action) catch |err|
        switch (err) {
            error.OutOfMemory => return err,
            error.RowTwice => return replyRowTwice(state),
        } orelse return true;

    // DO UPDATE SET n = 7 WHERE t.n < 10: the WHERE, bound once, before
    // any lock.
    var where: ?*const Pred = null;
    if (oc.action == .update) if (oc.action.update.where) |cond| {
        where = (try _pred.bindOrReply(
            state,
            arloc,
            scope,
            cond,
            self.portal.params,
        )) orelse return false;
    };

    // The stored rows that hold one of those keys, read from the
    // unique indexes and locked.
    var plan = try _plan.plan(arloc, scope, &.{ .source = 0 }, pred, .{
        .read_ts = ctx.tx.read_ts,
    });
    defer plan.deinit();

    const batch = try self.batch();
    const gather = &plan.root.materialize;
    const hits = gather.gatherAndLockRows(ctx, batch) catch |err| {
        try replyRunErr(state, "insert", tbl.name, err);
        return false;
    };
    fiber.ctx().record("{d} colliding rows locked", .{hits.len});

    // Each stored row is the pre of the change that proposed its key:
    // stored (1, 10) → the change proposing id 1. Under ON CONFLICT
    // (id) a key has one stored row and one proposer (collisionPred),
    // so a DO UPDATE change gets one pre; under a bare ON CONFLICT a
    // change may collide on several indexes, and DO NOTHING drops it.
    for (hits) |*item| for (uniques) |unique| {
        const cell = tbl.parseCol(item, unique.idx.column);
        const egid = _key.decodeEgid(item.key.primary).?;
        for (try unique.idx.keys(arloc, cell, egid)) |key| {
            const ci = unique.change_by_key.get(key) orelse continue;
            changes[ci].pre = item.*;
        }
    };

    // The action, per collided change. DO NOTHING drops it; DO UPDATE
    // SET n = 7 WHERE t.n < 10 drops it when the stored row fails the
    // WHERE. Else the change updates the stored row: SET bound per
    // change, since EXCLUDED is that change's proposed row ((1, 5) for
    // VALUES (1, 5)), and evaluated against the stored row.
    var row: _value.Row = .{};
    for (changes) |*change| {
        const item = change.pre orelse continue;
        const keep = switch (oc.action) {
            .nothing => false,
            .update => if (where) |cond|
                cond.matches(ctx.rowAt(0, &item)) catch |err| {
                    if (err == error.OutOfMemory) return err;
                    try replyExprErr(state, err);
                    return false;
                }
            else
                true,
        };
        if (!keep) {
            change.* = .{};
            continue;
        }
        const up = oc.action.update;
        const sets = (try bindSets(
            self,
            state,
            arloc,
            scope,
            up.sets,
            change.post,
        )) orelse return false;
        change.post = (try evalSets(
            state,
            arloc,
            tbl,
            &item,
            sets,
            &row,
        )) orelse return false;
    }
    return true;
}

/// One `col = cell` leaf per (change, unique index) with a non-NULL
/// cell — NULL never collides (NULLS DISTINCT) — ORed into one
/// predicate, and each key noted under its change in the index's map;
/// null when no change has a key to collide on. For
///   INSERT INTO t VALUES (1, 5), (1, 6) ON CONFLICT (id) ...
/// id 1 is change 0's: DO NOTHING drops change 1 (Postgres skips the
/// second of a pair), DO UPDATE is RowTwice (21000).
fn collisionPred(
    arloc: std.mem.Allocator,
    uniques: []Unique,
    changes: []Change,
    action: _parse.OnConflict.Action,
) error{ OutOfMemory, RowTwice }!?*const Pred {
    var leaves: std.ArrayList(Pred) = .empty;
    for (changes, 0..) |*change, ci| for (uniques) |*unique| {
        const cells = change.post orelse continue;
        const cell = cells[unique.idx.column.pos];
        // Conflict detection runs before write() allocates egids.
        // Non-NULL values produce probe keys; NULLs cannot conflict.
        for (try unique.idx.keys(arloc, cell, null)) |key| {
            const slot = try unique.change_by_key.getOrPut(arloc, key);
            if (slot.found_existing) switch (action) {
                .nothing => {
                    change.* = .{};
                    continue;
                },
                .update => return error.RowTwice,
            };
            slot.value_ptr.* = ci;
            try leaves.append(
                arloc,
                try _pred.colCmp(arloc, unique.idx.column, .eq, cell),
            );
        }
    };
    if (leaves.items.len == 0) return null;

    const root = try arloc.create(Pred);
    root.* = if (leaves.items.len == 1)
        leaves.items[0]
    else
        .{ .or_ = leaves.items };
    return root;
}

/// 54000, Postgres's code for its own index row limit: an index key
/// longer than an SST entry holds (Key.max_primary_len).
pub fn replyIndexKeyTooLong(
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    idx: *const _table.Index,
    table_name: String,
) !void {
    const msg = try std.fmt.allocPrint(
        arloc,
        "index key exceeds the maximum of {d} bytes for index \"{s}\"",
        .{ zdb.kv.Key.max_primary_len, try idx.nameFor(arloc, table_name) },
    );
    try replyErrorCode(state, pgwire.sqlstate.program_limit_exceeded, msg);
}

/// 21000: INSERT INTO t VALUES (1, 5), (1, 6) ON CONFLICT (id) DO
/// UPDATE ... would update the row with id 1 twice.
fn replyRowTwice(state: *pgwire.ConnState) !bool {
    try replyErrorCode(
        state,
        pgwire.sqlstate.cardinality_violation,
        "ON CONFLICT DO UPDATE command cannot affect row a second time",
    );
    return false;
}

/// One SET clause, bound: the expression and its target column. Parse
/// rejects duplicate SET columns.
const Set = struct {
    node: *const Node,
    col: *const _table.Column,
};

/// Bind a SET list against `tbl`. `excluded` is the proposed row,
/// every column in Column.pos order, that EXCLUDED.col reads in
///   INSERT INTO t (id, n) VALUES (1, 5)
///     ON CONFLICT (id) DO UPDATE SET n = t.n + EXCLUDED.n
/// (EXCLUDED.n is 5, a constant once bound); null for an UPDATE,
/// which has no proposed row. null = replied.
fn bindSets(
    self: *Handler,
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    scope: Scope,
    clauses: []const _parse.SetClause,
    excluded: ?[]const _value.Value,
) !?[]Set {
    const tbl = scope.sources[0].table;
    const sets = try arloc.alloc(Set, clauses.len);
    for (clauses, sets) |clause, *set| {
        const col = tbl.column(clause.column) orelse {
            try replyUndefinedColumn(state);
            return null;
        };
        if (col.isEgid()) {
            try replyErrorCode(
                state,
                pgwire.sqlstate.feature_not_supported,
                "egid cannot be updated",
            );
            return null;
        }
        const node = (try _expr.bindOrReply(
            state,
            arloc,
            scope,
            col,
            clause.value,
            self.portal.params,
            excluded,
        )) orelse return null;
        set.* = .{ .node = node, .col = col };
    }
    return sets;
}

/// The post of one row under `sets`: the pre-image `item` decoded,
/// each SET evaluated against the pre-image (so `SET a = b, b = a`
/// swaps) and laid over its cell; NULL into a NOT NULL column is
/// 23502. `row` is the decode scratch, reused across a statement's
/// rows; the cells are copied out of it and borrow the item's value,
/// which the arena keeps alive. null = replied.
fn evalSets(
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    tbl: *const _table.Table,
    item: zdb.kv.ItemRef,
    sets: []const Set,
    row: *_value.Row,
) !?[]const _value.Value {
    try _row.unmarshalRow(arloc, &tbl.ps, item.newest().value, &.{}, row);
    // The SET values outlive the row, so they compute into the arena.
    const slots = [_]_expr.Row.Slot{.{ .tbl = tbl, .item = item }};
    const pre: _expr.Row = .{ .scratch = arloc, .slots = &slots };
    for (sets) |set| {
        const col = set.col;
        const val = set.node.eval(pre, col) catch |err| {
            try replyEvalErr(state, arloc, err, col);
            return null;
        };
        if (val == .null_value and col.not_null) {
            try replyNullViolation(state, arloc, tbl.name, col);
            return null;
        }
        row.set(col.pos, val);
    }
    return try arloc.dupe(_value.Value, row.cells());
}

/// Describe of a prepared `SELECT id, n FROM t` or `INSERT ... RETURNING
/// id`, before any Execute: the RowDescription its Execute would send,
/// each field in the format the portal asked for. The Table comes from
/// the database's cache under the cache's shared lock: forgetTable
/// destroys an entry only under the exclusive one, so the Table lives
/// for as long as the hold, and no table lock or txn is needed — which
/// matters, since every prepared SELECT sends a Describe. The names
/// are copied out before the hold ends and the reply goes out after
/// it: nothing may write to the socket under the cache lock. A miss
/// (the first touch of the table in this process) loads the schema the
/// way a statement does, under the table lock (describeRowsLoad).
pub fn describeRows(
    self: *Handler,
    state: *pgwire.ConnState,
    from: *const _parse.From,
    projection: _parse.Projection,
) !void {
    const eng = self.srv.engine;
    const ns = try self.sessionNamespace(state) orelse return;

    var arena = fiber.ctx().newArena();
    defer arena.deinit();
    const arloc = arena.allocator();

    // A join's tables are opened under their locks, as a run opens
    // them; the cache hold below is for the one-table statement.
    const src = from.sole() orelse
        return describeRowsLoad(self, state, arloc, ns, from, projection);
    const manifest = &eng.forest.ground.manifest;
    const table_id = manifest.lookupTable(ns, src.table) orelse
        return replyErrorCode(
            state,
            pgwire.sqlstate.undefined_table,
            "table does not exist",
        );

    const db = try self.sessionDb(ns);
    const hold = db.holdTable(table_id) orelse
        return describeRowsLoad(self, state, arloc, ns, from, projection);

    const resolved = blk: {
        // state.send* can block below. Release the table hold here itself.
        defer hold.release();
        const sources = oneSource(src.name(), hold.tbl);
        const scope = Scope{ .sources = &sources };
        const r = projectionOf(arloc, scope, projection, self.portal.params);
        if (r) |proj| {
            for (proj.fields) |*fd| fd.name = try arloc.dupe(u8, fd.name);
        } else |_| {}
        break :blk r;
    };

    const proj = resolved catch |err| {
        if (err == error.OutOfMemory) return err;
        return _expr.replyBindErr(state, arloc, err, null);
    };
    if (!try applyFormats(state, proj.fields, self.portal.result_wirefmts))
        return;
    try state.sendRowDescription(proj.fields);
}

/// describeRows for a table not in the cache: load it the way a
/// statement does, under the table lock, in the block's txn or an
/// implicit one that ends here.
fn describeRowsLoad(
    self: *Handler,
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    ns: u64,
    from: *const _parse.From,
    projection: _parse.Projection,
) !void {
    defer self.endImplicit();
    const bound = (try fromOrReply(self, state, arloc, ns, from)) orelse return;
    const proj = (try projectionOrReply(
        self,
        state,
        arloc,
        bound.scope,
        projection,
    )) orelse return;
    try state.sendRowDescription(proj.fields);
}

/// SELECT expressions with no FROM: the one row, computed from the
/// statement and its `$n` values; no table, transaction or lock. The
/// targets bind against no table (expr.bind), so a column is
/// undefined and a bare literal is the widest cell of its kind, as a
/// SELECT's targets are typed. Describe sends the fields on the
/// extended path, as for select.
pub fn selectRow(
    self: *Handler,
    state: *pgwire.ConnState,
    sr: _parse.SelectRow,
) !void {
    var arena = fiber.ctx().newArena();
    defer arena.deinit();
    const arloc = arena.allocator();
    const proj = try projectionOrReply(
        self,
        state,
        arloc,
        .{},
        .{ .targets = sr.targets },
    ) orelse return;
    if (self.mode == .simple) try state.sendRowDescription(proj.fields);
    const counts = (try countsOrReply(self, state, arloc, .{
        .limit = sr.limit,
        .offset = null,
    })) orelse return;
    const emit = (counts.limit orelse 1) > 0;
    if (emit) {
        // Every cell first, then the frame: a target that fails to
        // compute (1/0) ends the result with the error and no row.
        const row: _expr.Row = .{ .scratch = arloc };
        const cells = try arloc.alloc(_value.Value, proj.outs.len);
        for (proj.outs, cells) |node, *cell| {
            cell.* = node.cell(row) catch |err| {
                try replyEmitErr(state, err);
                return;
            };
        }
        var dw = try state.beginDataRow(@intCast(cells.len));
        for (cells, proj.outs, proj.fields) |v, node, fd|
            try writeCell(&dw, fd.wirefmt, node.formatColumn(), v);
        try dw.finish();
    }
    try state.sendCommandComplete(if (emit) "SELECT 1" else "SELECT 0");
}

/// Describe of a SELECT without FROM: its fields, in the portal's
/// formats.
pub fn describeSelectRow(
    self: *Handler,
    state: *pgwire.ConnState,
    sr: _parse.SelectRow,
) !void {
    var arena = fiber.ctx().newArena();
    defer arena.deinit();
    const proj = try projectionOrReply(
        self,
        state,
        arena.allocator(),
        .{},
        .{ .targets = sr.targets },
    ) orelse return;
    try state.sendRowDescription(proj.fields);
}

/// What a statement that returns rows sends, SELECT's targets or a
/// RETURNING list, resolved against its table: the expressions and
/// their wire descriptions, one per target. An aggregated SELECT's
/// expressions are the columns of its aggregates' output table.
const Outputs = struct {
    /// The output expressions; egid is a column like any other.
    outs: []const *const Node,
    fields: []pgwire.FieldDescription,
    /// The rows the expressions read: the FROM, or under aggregates
    /// the one-source scope over their output table.
    out: Scope,
    /// The aggregates, when the statement has them, for the planner
    /// to place (aggregate.zig).
    aggregation: ?_aggregate.Aggregation = null,
};

/// Bind a projection, SELECT's or RETURNING's: `*` is the user
/// columns; a target is an expression over the row (expr.bind), typed
/// by what it computes. `tbl` is null for a SELECT without FROM,
/// whose targets are expressions only (the parser refuses `*`). Pure:
/// the expression binder's errors. The field names borrow the Table
/// or the statement.
fn projectionOf(
    arloc: std.mem.Allocator,
    scope: Scope,
    projection: _parse.Projection,
    params: pgwire.Params,
) _expr.BindError!Outputs {
    var outs: std.ArrayList(*const Node) = .empty;
    var names: std.ArrayList(String) = .empty;
    switch (projection) {
        // `*`: every source's columns, in FROM order.
        .star => for (scope.sources) |src| for (src.table.columns) |*c| {
            const node = try arloc.create(Node);
            node.* = .{ .column = .{ .slot = src.slot, .col = c } };
            try outs.append(arloc, node);
            try names.append(arloc, c.name);
        },
        .targets => |targets| for (targets) |t| {
            try outs.append(
                arloc,
                try _expr.bind(arloc, scope, t.expr, null, params, null),
            );
            try names.append(arloc, t.name);
        },
        // Aggregates: the outputs are the columns of the table their
        // one row is written to (aggregate.bind).
        .aggregates => |aggs| {
            const agg = try _aggregate.bind(arloc, scope, aggs, params);
            const sources = try arloc.alloc(_scope.Source, 1);
            sources[0] = agg.out.source("aggregate", 0);
            for (agg.out.tbl.columns) |*c| {
                const node = try arloc.create(Node);
                node.* = .{ .column = .{ .slot = 0, .col = c } };
                try outs.append(arloc, node);
                try names.append(arloc, c.name);
            }
            return .{
                .outs = outs.items,
                .fields = try fieldsOf(arloc, outs.items, names.items),
                .out = .{ .sources = sources },
                .aggregation = agg,
            };
        },
    }

    return .{
        .outs = outs.items,
        .fields = try fieldsOf(arloc, outs.items, names.items),
        .out = scope,
    };
}

/// Branch-only diagnostic for the soak panic: a copy of each field's
/// name, length and address at bind time, compared with the fields the
/// row description is about to send. A difference, or a name with a
/// NUL at bind time, is logged with the statement and panics.
const FieldDiag = struct {
    const max_fields = 8;
    const max_len = 64;

    fields_ptr: usize,
    fields_len: usize,
    lens: [max_fields]usize = .{0} ** max_fields,
    ptrs: [max_fields]usize = .{0} ** max_fields,
    bytes: [max_fields][max_len]u8 = .{.{0} ** max_len} ** max_fields,

    fn capture(fields: []const pgwire.FieldDescription) FieldDiag {
        var d: FieldDiag = .{
            .fields_ptr = @intFromPtr(fields.ptr),
            .fields_len = fields.len,
        };
        for (fields, 0..) |f, i| {
            if (i >= max_fields) break;
            if (f.name.len > 4096 or
                std.mem.indexOfScalar(u8, f.name, 0) != null)
            {
                log.err(
                    "select: field {d} of {d} is bad at bind: len={d} " ++
                        "ptr=0x{x} statement '{s}'",
                    .{
                        i,                fields.len,
                        f.name.len,       @intFromPtr(f.name.ptr),
                        fiber.ctx().name,
                    },
                );
                @panic("bad field name at bind");
            }
            d.lens[i] = f.name.len;
            d.ptrs[i] = @intFromPtr(f.name.ptr);
            const n = @min(f.name.len, max_len);
            @memcpy(d.bytes[i][0..n], f.name[0..n]);
        }
        return d;
    }

    fn check(d: *const FieldDiag, fields: []const pgwire.FieldDescription) void {
        var bad = fields.len != d.fields_len or
            @intFromPtr(fields.ptr) != d.fields_ptr;
        if (!bad) for (fields, 0..) |f, i| {
            if (i >= max_fields) break;
            const n = @min(d.lens[i], max_len);
            if (f.name.len != d.lens[i] or
                @intFromPtr(f.name.ptr) != d.ptrs[i] or
                !std.mem.eql(u8, f.name[0..n], d.bytes[i][0..n]))
            {
                bad = true;
                break;
            }
        };
        if (!bad) return;

        log.err(
            "select: row description changed since bind: statement '{s}' " ++
                "fields.ptr 0x{x} -> 0x{x}, fields.len {d} -> {d}",
            .{
                fiber.ctx().name,        d.fields_ptr,
                @intFromPtr(fields.ptr), d.fields_len,
                fields.len,
            },
        );
        for (fields, 0..) |f, i| {
            if (i >= max_fields) break;
            const was = d.bytes[i][0..@min(d.lens[i], max_len)];
            const now_len = @min(f.name.len, max_len);
            log.err(
                "  field {d}: bound len={d} ptr=0x{x} '{s}'; now len={d} " ++
                    "ptr=0x{x} bytes={x}",
                .{
                    i,                  d.lens[i],
                    d.ptrs[i],          was,
                    f.name.len,         @intFromPtr(f.name.ptr),
                    f.name[0..now_len],
                },
            );
        }
        @panic("row description changed since bind");
    }
};

/// The wire description of each output, under its name.
fn fieldsOf(
    arloc: std.mem.Allocator,
    outs: []const *const Node,
    names: []const String,
) ![]pgwire.FieldDescription {
    const fields = try arloc.alloc(pgwire.FieldDescription, outs.len);
    for (outs, names, fields) |node, name, *fd| {
        // A NULL-only target has no type; text is what Postgres
        // advertises for an unknown.
        const col = node.formatColumn();
        fd.* = .{
            .name = name,
            .type_oid = _value.pgTypeOid(node.ty() orelse .text),
            .type_modifier = _value.pgTypeModifier(
                if (col) |c| c.type_mod else null,
            ),
            .wirefmt = .text,
        };
    }
    return fields;
}

/// projectionOf over the statement in flight, with the reply and the
/// portal's result formats applied: null = the error was sent.
/// `select`'s RowEmitter takes the expressions.
fn projectionOrReply(
    self: *Handler,
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    scope: Scope,
    projection: _parse.Projection,
) !?Outputs {
    const params = self.portal.params;
    const proj = projectionOf(arloc, scope, projection, params) catch |err| {
        if (err == error.OutOfMemory) return err;
        try _expr.replyBindErr(state, arloc, err, null);
        return null;
    };
    if (!try applyFormats(state, proj.fields, self.portal.result_wirefmts))
        return null;
    return proj;
}

/// Bind's result formats onto the fields, as the protocol reads them:
/// none is all text, one applies to every column, else one per
/// column, and any other count is 08P01. false = replied.
fn applyFormats(
    state: *pgwire.ConnState,
    fields: []pgwire.FieldDescription,
    wirefmts: []const pgwire.WireFormat,
) !bool {
    if (wirefmts.len == 0) return true;
    if (wirefmts.len == 1) {
        for (fields) |*fd| fd.wirefmt = wirefmts[0];
        return true;
    }
    if (wirefmts.len != fields.len) {
        var buf: [128]u8 = undefined;
        try replyErrorCode(
            state,
            pgwire.sqlstate.protocol_violation,
            std.fmt.bufPrint(
                &buf,
                "bind message has {d} result formats but query has {d} columns",
                .{ wirefmts.len, fields.len },
            ) catch unreachable,
        );
        return false;
    }
    for (fields, wirefmts) |*fd, wirefmt| fd.wirefmt = wirefmt;
    return true;
}

fn replyUndefinedColumn(state: *pgwire.ConnState) !void {
    try replyErrorCode(
        state,
        pgwire.sqlstate.undefined_column,
        "column does not exist",
    );
}

/// INSERT INTO t VALUES (1, 'a') RETURNING id, name: the row
/// description (Describe's on the extended path), then each written
/// change's `returned` through the projection, as SELECT sends its rows.
/// Returns whether Execute's row limit suspended the portal; null =
/// replied.
fn sendReturning(
    self: *Handler,
    state: *pgwire.ConnState,
    scope: Scope,
    tx: *_txn.Txn,
    proj: Outputs,
    changes: []const Change,
) !?bool {
    if (self.mode == .simple) try state.sendRowDescription(proj.fields);
    var emitter = RowEmitter{
        .state = state,
        .scope = scope,
        .proj = proj,
        .scratch = .init(tx.allocator),
        .limit = self.portal.max_rows,
    };
    defer emitter.scratch.deinit();

    for (changes) |change| {
        const item = change.returned orelse continue;
        if (emitter.full()) return true;
        emitter.emit((&item)[0..1]) catch |err| {
            try replyEmitErr(state, err);
            return null;
        };
    }
    return false;
}

/// LIMIT and OFFSET as row counts; null when one was refused and the
/// error sent.
const Counts = struct { limit: ?usize, offset: usize };

/// The statement's LIMIT and OFFSET evaluated: each an expression
/// over literals and `$n` bound against no row and read as an int8,
/// as Postgres types them, so `LIMIT $1` takes a parameter and
/// `LIMIT 1 + 1` an expression. A NULL is no LIMIT and no OFFSET, as
/// LIMIT ALL is; a negative count is refused with Postgres's code.
fn countsOrReply(
    self: *Handler,
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    clauses: struct { limit: ?_parse.Expr, offset: ?_parse.Expr },
) !?Counts {
    const limit = (try countOrReply(
        self,
        state,
        arloc,
        clauses.limit,
        .limit,
    )) orelse return null;
    const offset = (try countOrReply(
        self,
        state,
        arloc,
        clauses.offset,
        .offset,
    )) orelse return null;
    return .{ .limit = limit, .offset = offset orelse 0 };
}

const Clause = enum { limit, offset };

/// A row count, or no count: an absent clause, LIMIT ALL or a NULL.
const Count = ?usize;
const no_count: Count = null;

/// One clause's count; null when refused and replied.
fn countOrReply(
    self: *Handler,
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    expr: ?_parse.Expr,
    clause: Clause,
) !?Count {
    const e = expr orelse return no_count;
    // Bound as a SELECT's target is, then cast to the int8 the clause
    // is typed as: a `$n` arrives as text and reads as one, a float
    // literal rounds, as Postgres does.
    const col = try arloc.create(_table.Column);
    col.* = .{
        .column_id = std.math.maxInt(u32),
        .pos = std.math.maxInt(usize),
        .name = @tagName(clause),
        .ty = .int8,
        .pkey_position = null,
    };
    const params = self.portal.params;
    const bound = _expr.bind(arloc, .{}, e, null, params, null) catch |err| {
        if (err == error.OutOfMemory) return err;
        try _expr.replyBindErr(state, arloc, err, null);
        return null;
    };

    const cast: _expr.Node = .{ .cast = .{ .node = bound, .col = col } };
    const v = cast.cell(.{ .scratch = arloc }) catch |err| {
        try replyEmitErr(state, err);
        return null;
    };

    if (v == .null_value) return no_count;
    const n = v.int8;
    if (n < 0) {
        const code = pgwire.sqlstate;
        try replyErrorCode(state, switch (clause) {
            .limit => code.invalid_row_count_in_limit_clause,
            .offset => code.invalid_row_count_in_result_offset_clause,
        }, switch (clause) {
            .limit => "LIMIT must not be negative",
            .offset => "OFFSET must not be negative",
        });
        return null;
    }
    return @as(Count, @intCast(n));
}

/// An emit failure: a target that could not compute is replied (the
/// result ends with the error, as in Postgres); a wire error goes to
/// the serve loop.
fn replyEmitErr(state: *pgwire.ConnState, err: anyerror) !void {
    return switch (err) {
        error.IntOutOfRange,
        error.NumericOutOfRange,
        error.FloatOutOfRange,
        error.DivisionByZero,
        error.SubstringLength,
        error.PowerArgument,
        error.LogArgument,
        error.WidthBucketArgument,
        error.FieldPosition,
        error.LengthTooLarge,
        error.InvalidUtf8,
        error.InvalidValue,
        => replyExprErr(state, @errorCast(err)),
        else => err,
    };
}

/// Turns each row into a projected DataRow on the wire — plain
/// SELECT's sink per batch, and driven over a FOR UPDATE capture
/// post-lock. Columns format straight into the frame (pgwire
/// DataRowWriter), which the connection's buffered writer batches to
/// the socket.
pub const RowEmitter = struct {
    state: *pgwire.ConnState,
    /// The sources whose items a row holds, slot by slot.
    scope: Scope,
    /// The projection, each output with the format it goes out in;
    /// egid is a column too (table.egid_column).
    proj: Outputs,
    /// What a computed target needs for one row; reset per row.
    scratch: std.heap.ArenaAllocator,
    count: u64 = 0,
    /// Execute's row limit; 0 = none.
    limit: u32 = 0,

    /// Whether the limit's rows are all out.
    pub fn full(self: *const RowEmitter) bool {
        return self.limit != 0 and self.count >= self.limit;
    }

    /// Project and send one row. A bare column is decoded on its own
    /// (O(1), Table.read, no full-row decode) and printed with its
    /// column's padding; any other target is computed into `scratch`.
    /// Each cell goes out in its field's format, text or binary.
    pub fn emit(self: *RowEmitter, items: []const zdb.kv.Item) !void {
        _ = self.scratch.reset(.retain_capacity);
        var slots: [_exec.max_width]_expr.Row.Slot = undefined;
        const row = _expr.Row.init(
            self.scratch.allocator(),
            self.scope,
            items,
            &slots,
        );
        var dw = try self.state.beginDataRow(@intCast(self.proj.outs.len));
        for (self.proj.outs, self.proj.fields) |node, fd| {
            const v = try node.cell(row);
            try writeCell(&dw, fd.wirefmt, node.formatColumn(), v);
        }
        try dw.finish();
        self.count += 1;
    }
};

/// One DataRow column: NULL out of band, else the cell in the field's
/// format, 0 text or 1 binary (applyFormats admits no other code).
fn writeCell(
    dw: *pgwire.proto.DataRowWriter,
    wirefmt: pgwire.WireFormat,
    col: ?*const _table.Column,
    v: _value.Value,
) !void {
    if (v == .null_value) return dw.writeNull();
    const w = try dw.beginColumn();
    if (wirefmt == .binary) {
        try _value.valueToBinary(w, col, v);
    } else {
        try _value.valueToText(w, col, v);
    }
    dw.endColumn();
}

/// Advance a writer's read_ts to every built unique index's
/// `valid_ts`, so its uniqueness probes see everything the build
/// wrote. Called right after openTable, before any planning or row
/// work, so a Restart discards nothing. A no-op for an implicit txn
/// (its read_ts is the applied ts at newTxn) and for any txn that
/// began after the build. Readers never bump: the planner scans
/// instead of using an index newer than the snapshot. Returns false
/// when an error was replied (Conflict → 40001); a Restart propagates
/// to the statement driver.
fn bumpToIndexes(
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    tx: *_txn.Txn,
    tbl: *const _table.Table,
) !bool {
    for (try tbl.uniqueIndexes(arloc, null)) |idx| {
        tx.bumpTo(idx.valid_ts) catch |err| {
            try replyLockErr(state, err);
            return false;
        };
    }
    return true;
}

/// Bind the WHERE (null: every row) and plan it. null = bind already
/// sent the error reply (the pred.bindOrReply convention).
/// A SELECT bound and planned, ready to run: the part select, EXPLAIN
/// and any statement that runs a query share before each does its
/// own thing with the rows.
const Query = struct {
    tx: *_txn.Txn,
    /// The FROM, which the plan's sources and WHERE read.
    from: Scope,
    /// The rows the plan hands up, which the outputs read: the FROM, or
    /// under aggregates the one-source scope over their output table.
    out: Scope,
    proj: Outputs,
    counts: Counts,
    plan: _plan.Plan,

    fn deinit(self: *Query) void {
        self.plan.deinit();
    }

    /// What a run of the plan needs; `lock` under FOR UPDATE.
    fn execCtx(
        self: *const Query,
        arloc: std.mem.Allocator,
        lock: bool,
    ) ExecCtx {
        return .{
            .arloc = arloc,
            .scratch = .init(self.tx.allocator),
            .tx = self.tx,
            .tbl = self.out.sources[0].table,
            .scope = self.out,
            .lock = lock,
        };
    }
};

/// The statement's FROM, targets, ORDER BY, LIMIT and OFFSET bound and
/// its plan built, in that order so the first error is the one
/// Postgres would give. Null = the error was sent.
fn bindQuery(
    self: *Handler,
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    ns: u64,
    sel: *const _parse.Select,
) !?Query {
    const bound = (try fromOrReply(self, state, arloc, ns, &sel.from)) orelse
        return null;

    const from = bound.scope;
    const proj = (try projectionOrReply(
        self,
        state,
        arloc,
        from,
        sel.projection,
    )) orelse return null;
    const keys = (try sortKeysOrReply(
        state,
        arloc,
        from,
        sel.order_by,
        self.portal.params,
    )) orelse return null;
    const counts = (try countsOrReply(self, state, arloc, .{
        .limit = sel.limit,
        .offset = sel.offset,
    })) orelse return null;
    // count(*) alone counts without reading (plan.Options.count_only).
    const count_only = sel.projection.countOnly();
    const plan = (try planFor(
        self,
        state,
        arloc,
        from,
        bound.from,
        sel.where,
        .{
            .read_ts = bound.tx.read_ts,
            .keep_value = !count_only,
            .limit = counts.limit,
            .count_only = count_only,
            .order_by = keys,
            .offset = counts.offset,
            .aggregate = proj.aggregation,
        },
    )) orelse return null;
    return .{
        .tx = bound.tx,
        .from = from,
        .out = proj.out,
        .proj = proj,
        .counts = counts,
        .plan = plan,
    };
}

fn planFor(
    self: *Handler,
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    scope: Scope,
    from: *const _plan.From,
    where: ?_parse.Where,
    opts: _plan.Options,
) !?_plan.Plan {
    var pred: ?*const Pred = null;
    if (where) |tree| {
        pred = (try _pred.bindOrReply(
            state,
            arloc,
            scope,
            tree,
            self.portal.params,
        )) orelse return null;
    }
    return _plan.plan(arloc, scope, from, pred, opts) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        error.UnsupportedJoin => {
            try replyErrorCode(
                state,
                pgwire.sqlstate.feature_not_supported,
                "FULL joins and joins without an equality on an indexed " ++
                    "column are not supported yet",
            );
            return null;
        },
    };
}

/// A statement's one source as its scope's array, slot 0 under the
/// name a qualifier matches; the caller holds the array.
fn oneSource(alias: String, table: *const _table.Table) [1]_scope.Source {
    return .{.{ .alias = alias, .table = table, .slot = 0 }};
}

/// A SELECT's FROM resolved: every table under its alias, a slot each
/// in FROM order, locked shared and opened as a DML target is
/// (dmlTxn), and the join tree bound to them (plan.From). Null = the
/// statement is answered: a table missing, a name used twice (42712),
/// a join shape nothing runs yet (0A000), or a bind error in an ON.
const BoundFrom = struct {
    scope: Scope,
    from: *const _plan.From,
    tx: *_txn.Txn,
};

fn fromOrReply(
    self: *Handler,
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    ns: u64,
    from: *const _parse.From,
) !?BoundFrom {
    var parsed: std.ArrayList(_parse.Source) = .empty;
    try from.sources(arloc, &parsed);
    if (parsed.items.len > _exec.max_width) {
        try replyErrorCode(
            state,
            pgwire.sqlstate.feature_not_supported,
            "too many tables in FROM",
        );
        return null;
    }
    const sources = try arloc.alloc(_scope.Source, parsed.items.len);
    var tx: ?*_txn.Txn = null;
    for (parsed.items, sources, 0..) |src, *out, slot| {
        const alias = src.name();
        for (sources[0..slot]) |prev| {
            if (!std.mem.eql(u8, prev.alias, alias)) continue;
            try replyErrorCode(
                state,
                pgwire.sqlstate.duplicate_alias,
                try std.fmt.allocPrint(
                    arloc,
                    "table name \"{s}\" specified more than once",
                    .{alias},
                ),
            );
            return null;
        }
        const dml = (try self.dmlTxn(state, ns, src.table)) orelse return null;
        tx = dml.tx;
        // Open AFTER the table lock — see insert's comment.
        const tbl = self.openTable(dml.table_key) catch |err| {
            log.err("select from '{s}': load schema: {s}", .{
                src.table,
                @errorName(err),
            });
            try replyError(state, "failed to load table schema");
            return null;
        };
        out.* = .{ .alias = alias, .table = tbl, .slot = @intCast(slot) };
    }
    const scope = Scope{ .sources = sources };
    const tree = (try bindFrom(self, state, arloc, scope, from)) orelse
        return null;
    return .{
        .scope = scope,
        .from = tree,
        .tx = tx.?,
    };
}

/// `from` with each source as its slot and each ON bound to the scope.
/// USING and NATURAL are refused for now: Postgres merges their
/// columns in `*`, which the projection does not do yet.
fn bindFrom(
    self: *Handler,
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    scope: Scope,
    from: *const _parse.From,
) !?*const _plan.From {
    const out = try arloc.create(_plan.From);
    switch (from.*) {
        .source => |src| out.* = .{ .source = scope.source(src.name()).?.slot },
        .join => |j| {
            const left = (try bindFrom(
                self,
                state,
                arloc,
                scope,
                j.left,
            )) orelse return null;
            const right = (try bindFrom(
                self,
                state,
                arloc,
                scope,
                j.right,
            )) orelse return null;
            var on: ?*const Pred = null;
            switch (j.cond) {
                .none => {},
                .on => |where| on = (try _pred.bindOrReply(
                    state,
                    arloc,
                    scope,
                    where,
                    self.portal.params,
                )) orelse return null,
                .using, .natural => {
                    try replyErrorCode(
                        state,
                        pgwire.sqlstate.feature_not_supported,
                        "USING and NATURAL joins are not supported yet",
                    );
                    return null;
                },
            }
            out.* = .{ .join = .{
                .kind = j.kind,
                .left = left,
                .right = right,
                .on = on,
            } };
        },
    }
    return out;
}

/// `SELECT * FROM t ORDER BY n DESC, name`: each key bound over the row
/// as a target is (expr.bind, no column), with its direction. null =
/// the error was sent.
fn sortKeysOrReply(
    state: *pgwire.ConnState,
    arloc: std.mem.Allocator,
    scope: Scope,
    order_by: []const _parse.OrderBy,
    params: pgwire.Params,
) !?[]const _exec.SortKey {
    const keys = try arloc.alloc(_exec.SortKey, order_by.len);
    for (order_by, keys) |ob, *key| {
        const node = _expr.bind(
            arloc,
            scope,
            ob.expr,
            null,
            params,
            null,
        ) catch |err| {
            if (err == error.OutOfMemory) return err;
            try _expr.replyBindErr(state, arloc, err, null);
            return null;
        };
        key.* = .{
            .node = node,
            .desc = ob.desc,
            .nulls_first = ob.nulls_first,
        };
    }
    return keys;
}

/// litToValue plus INSERT's client-facing error mapping, and the one
/// non-constant literal: CURRENT_TIMESTAMP is the transaction's start
/// (`now_us`, Unix µs), typed by the column it lands in — a timestamp
/// column, else 42804. A `$n` is the bound value (`params`). null =
/// the error reply was already sent (the pred.bindOrReply convention).
fn coerceLiteral(
    state: *pgwire.ConnState,
    a: std.mem.Allocator,
    lit: _parse.Literal,
    col: _table.Column,
    now_us: i64,
    params: pgwire.Params,
) !?_value.Value {
    if (lit == .current_timestamp) {
        return switch (col.ty) {
            .timestamp => .{ .timestamp = now_us },
            .timestamptz => .{ .timestamptz = now_us },
            else => {
                try replyErrorCode(
                    state,
                    pgwire.sqlstate.datatype_mismatch,
                    "CURRENT_TIMESTAMP needs a timestamp column",
                );
                return null;
            },
        };
    }
    return litToValue(a, lit, &col, params) catch |err| {
        if (err == error.OutOfMemory) return err;

        try replyCoerceErr(state, a, &col, err);
        return null;
    };
}

/// A value that would not go into `col`, on the wire: a VALUES
/// literal (coerceLiteral) or a query's cell (queryChanges).
fn replyCoerceErr(
    state: *pgwire.ConnState,
    a: std.mem.Allocator,
    col: *const _table.Column,
    err: anyerror,
) !void {
    switch (err) {
        error.UnsupportedLiteral, error.UnsupportedType => {
            try replyErrorCode(
                state,
                pgwire.sqlstate.feature_not_supported,
                "unsupported value or column type",
            );
        },
        error.StringTooLong => try replyStringTooLong(state, a, col),
        error.InvalidUtf8 => try replyInvalidUtf8(state),
        error.TypeMismatch => try replyErrorCode(
            state,
            pgwire.sqlstate.datatype_mismatch,
            "value type does not match column type",
        ),
        // A number the column cannot hold: parsed from text (Overflow)
        // or cast from a wider binary parameter.
        error.Overflow,
        error.IntOutOfRange,
        error.FloatOutOfRange,
        error.NumericOutOfRange,
        => {
            try replyErrorCode(
                state,
                pgwire.sqlstate.numeric_value_out_of_range,
                "value is out of range for column type",
            );
        },
        else => {
            try replyErrorCode(
                state,
                pgwire.sqlstate.invalid_text_representation,
                "invalid value for column type",
            );
        },
    }
}

const replyStringTooLong = _expr.replyStringTooLong;
const replyInvalidUtf8 = _expr.replyInvalidUtf8;

/// Map an eval failure (expr.eval: arithmetic on one row's SET
/// values, or a string landing in a `char(n)` / `varchar(n)` column)
/// onto the wire. `target` is the column being assigned.
fn replyEvalErr(
    state: *pgwire.ConnState,
    a: std.mem.Allocator,
    err: _expr.EvalError,
    col: *const _table.Column,
) !void {
    return switch (err) {
        error.OutOfMemory => err,
        error.StringTooLong => replyStringTooLong(state, a, col),
        else => replyExprErr(state, err),
    };
}

/// An expression's own failure, no column involved: arithmetic, a
/// function's argument, bytes that are not UTF-8.
fn replyExprErr(state: *pgwire.ConnState, err: _expr.EvalError) !void {
    return switch (err) {
        error.OutOfMemory, error.StringTooLong => unreachable,
        error.InvalidUtf8 => replyInvalidUtf8(state),
        error.IntOutOfRange => replyErrorCode(
            state,
            pgwire.sqlstate.numeric_value_out_of_range,
            "integer out of range",
        ),
        error.NumericOutOfRange => replyErrorCode(
            state,
            pgwire.sqlstate.numeric_value_out_of_range,
            "numeric field overflow",
        ),
        error.FloatOutOfRange => replyErrorCode(
            state,
            pgwire.sqlstate.numeric_value_out_of_range,
            "value out of range: overflow",
        ),
        error.DivisionByZero => replyErrorCode(
            state,
            pgwire.sqlstate.division_by_zero,
            "division by zero",
        ),
        error.InvalidValue => replyErrorCode(
            state,
            pgwire.sqlstate.invalid_text_representation,
            "invalid input syntax for the cast's type",
        ),
        error.SubstringLength => replyErrorCode(
            state,
            pgwire.sqlstate.substring_error,
            "negative substring length not allowed",
        ),
        error.PowerArgument => replyErrorCode(
            state,
            pgwire.sqlstate.invalid_argument_for_power_function,
            "invalid argument for power function",
        ),
        error.LogArgument => replyErrorCode(
            state,
            pgwire.sqlstate.invalid_argument_for_log,
            "cannot take logarithm of zero or a negative number",
        ),
        error.WidthBucketArgument => replyErrorCode(
            state,
            pgwire.sqlstate.invalid_argument_for_width_bucket,
            "invalid argument for width_bucket function",
        ),
        error.FieldPosition => replyErrorCode(
            state,
            pgwire.sqlstate.invalid_parameter_value,
            "field position must not be zero",
        ),
        error.LengthTooLarge => replyErrorCode(
            state,
            pgwire.sqlstate.program_limit_exceeded,
            "requested length too large",
        ),
    };
}

// --- index maintenance, shared by INSERT, DELETE and UPDATE -----------
//
// A statement collects every index mutation it will make — over all
// its rows and all of `tbl.indexes` — BEFORE any index-key lock, then
// locks the unique keys in sorted order, then writes. A lock may
// Restart the statement, so nothing is buffered until every lock is
// held; and a statement never reads its own writes: every read it
// makes (the row gather, the unique probes) precedes its first write.
// What a probe sees is the committed state at read_ts plus the pending
// writes of this transaction's EARLIER statements, which it must:
// `DELETE pk 5; INSERT 5` finds the pending tombstone, `INSERT 5;
// INSERT 5` the pending put. Lock order for every writer: rows first
// (Materialize), then index keys (IndexKey.lessThan).

/// One index mutation: the entry `key` of `idx` for the statement's
/// row at `row`, added or removed. Sorted by (index table, key) — the
/// lock order — the entries for one unique key sit together, which is
/// how applyIndexKeys decides what the whole statement does to it.
const IndexKey = struct {
    idx: *const _table.Index,
    key: String,
    row: usize,
    op: PostingOp,

    fn lessThan(_: void, x: IndexKey, y: IndexKey) bool {
        const xt = x.idx.index_table_id;
        const yt = y.idx.index_table_id;
        if (xt != yt) return xt < yt;
        return std.mem.lessThan(u8, x.key, y.key);
    }

    fn sameKey(x: IndexKey, y: IndexKey) bool {
        return x.idx == y.idx and std.mem.eql(u8, x.key, y.key);
    }
};

/// Whether `key` is one of `keys` — the diff of a row's old keys
/// against its new ones. A scan: the slices hold 0 or 1 keys today; a
/// sorted merge once an index kind emits hundreds.
fn containsKey(keys: []const String, key: String) bool {
    for (keys) |k| if (std.mem.eql(u8, k, key)) return true;
    return false;
}

/// Sort the statement's index mutations into lock order and lock every
/// unique key, all before any write (lockRows may Restart). Non-unique
/// entries are sorted with the rest but never locked: posting deltas
/// commute. Nor is a unique index's NULL key: it carries its row's
/// egid, so no other row can take it. false = an error was replied.
fn sortAndLockIndexKeys(
    state: *pgwire.ConnState,
    tx: *_txn.Txn,
    keys: []IndexKey,
) !bool {
    // Grouping needs adjacency only, and a group's outcome does not
    // depend on the order within it (two adds is an error, one add
    // has one egid), so the unstable sort — no per-call scratch cache
    // to poison-fill — is fine here.
    std.mem.sortUnstable(IndexKey, keys, {}, IndexKey.lessThan);

    var hashes: std.ArrayList(u64) = .empty;
    defer hashes.deinit(tx.allocator);
    for (keys) |ik| {
        if (!ik.idx.unique or _key.isNullKey(ik.key)) continue;
        const h = tx.rowHash(ik.idx.index_table_id, ik.key);
        try hashes.append(tx.allocator, h);
    }
    tx.lockRows(hashes.items) catch |err| {
        try replyLockErr(state, err);
        return false;
    };
    return true;
}

/// Write the statement's index mutations (sorted, every lock held).
/// A non-unique entry is a posting delta, written as it is. A unique
/// key gets ONE write, decided from its group of equal entries, i.e.
/// from what the whole statement does to it: more than one add is two
/// rows given the same value → 23505; no add is a tombstone; one add
/// with no remove probes the index, found → 23505, else puts — but a
/// NULL key, its row's alone, is put unprobed; one add
/// with a remove is a move between two of this statement's rows — the
/// put alone, no probe, since the committed occupant is the row moving
/// away, its pre-image locked and newest. The probed puts are written
/// after the probe, which reads the pending skiplist and must not
/// find this statement's own entry there; the probes go out in one
/// batch per index table. `changes[ik.row].egid` is each entry's row
/// id; `uniques` goes to the probe. false = replied.
fn applyIndexKeys(
    state: *pgwire.ConnState,
    tx: *_txn.Txn,
    keys: []const IndexKey,
    changes: []const Change,
    uniques: []const Unique,
) !bool {
    for (keys) |ik| {
        if (ik.idx.unique) {
            continue;
        }
        const table_id = ik.idx.index_table_id;
        try tx.putPosting(table_id, ik.key, changes[ik.row].egid, ik.op);
    }

    // The lone puts, in key order, so one index table's probes are
    // one run.
    var probes: std.ArrayList(IndexKey) = .empty;
    defer probes.deinit(tx.allocator);
    var i: usize = 0;
    while (i < keys.len) {
        const first = keys[i];
        const end = groupEnd(keys, i);
        defer i = end;
        if (!first.idx.unique) continue;
        const table_id = first.idx.index_table_id;
        const group = groupOps(keys[i..end], changes);
        if (group.adds >= 2) return replyUniqueViolation(state);
        if (group.adds == 0) {
            try tx.put(table_id, first.key, "", .{ .kind = .deleted });
            continue;
        }
        if (group.removes == 0 and !_key.isNullKey(first.key)) {
            try probes.append(tx.allocator, first);
            continue;
        }
        const ekey = _key.encodeEgid(group.egid);
        try tx.put(table_id, first.key, &ekey, .{});
    }

    if (!try probeUnique(state, tx, probes.items, changes, uniques))
        return false;
    fiber.ctx().record("{d} unique keys probed", .{probes.items.len});
    for (probes.items) |ik| {
        const ekey = _key.encodeEgid(changes[ik.row].egid);
        try tx.put(ik.idx.index_table_id, ik.key, &ekey, .{});
    }
    return true;
}

/// Where the run of entries sharing keys[i]'s index and key ends.
fn groupEnd(keys: []const IndexKey, i: usize) usize {
    var end = i + 1;
    while (end < keys.len and keys[end].sameKey(keys[i])) end += 1;
    return end;
}

/// What one unique key's group does: how many rows add it, how many
/// remove it, and the egid of the (last) adding row.
fn groupOps(
    group: []const IndexKey,
    changes: []const Change,
) struct { adds: usize, removes: usize, egid: u64 } {
    var adds: usize = 0;
    var removes: usize = 0;
    var egid: u64 = 0;
    for (group) |ik| switch (ik.op) {
        .add => {
            adds += 1;
            egid = changes[ik.row].egid;
        },
        .remove => removes += 1,
    };
    return .{ .adds = adds, .removes = removes, .egid = egid };
}

/// Whether every probed unique key is free: one batch read per index
/// table over `probes`, entries in sorted order. Post-lock, read_ts
/// covers each key's newest commit, so a live entry means the value
/// exists: 23505 — unless the key is a new row's under an index ON
/// CONFLICT resolved against (`uniques`): INSERT INTO t VALUES (1, 5)
/// ON CONFLICT (id) DO NOTHING found no id 1 at the gather and another
/// transaction committed one before the key lock; nothing is written
/// yet, and the statement restarts to gather it. Only a unique index table may
/// be read this way: a non-unique one's pending posting ops sit in
/// `writes` keyed with timestamp = egid. false = replied (23505, or an
/// internal read failure).
fn probeUnique(
    state: *pgwire.ConnState,
    tx: *_txn.Txn,
    probes: []const IndexKey,
    changes: []const Change,
    uniques: []const Unique,
) !bool {
    var names: std.ArrayList(String) = .empty;
    defer names.deinit(tx.allocator);
    var i: usize = 0;
    while (i < probes.len) {
        // One index read per group: a yield point each.
        try fiber.ctx().maybeYield();

        const index_table_id = probes[i].idx.index_table_id;
        utils.clearRetainCap(&names);

        const start = i;
        while (i < probes.len and
            probes[i].idx.index_table_id == index_table_id) : (i += 1)
        {
            try names.append(tx.allocator, probes[i].key);
        }
        var res = tx.multiGet(index_table_id, names.items) catch |err| {
            log.err("unique probe index={d}: {s}", .{
                index_table_id,
                @errorName(err),
            });
            try replyStorageErr(state, err, "unique index probe failed");
            return false;
        };
        defer res.deinit();

        for (probes[start..i], names.items) |ik, key| {
            if (res.item(key) == null) continue;
            if (changes[ik.row].pre == null and isUnique(uniques, ik.idx))
                return error.Restart;
            return replyUniqueViolation(state);
        }
    }
    return true;
}

/// Whether `idx` is one the ON CONFLICT resolved against.
fn isUnique(uniques: []const Unique, idx: *const _table.Index) bool {
    for (uniques) |unique| if (unique.idx == idx) return true;
    return false;
}

/// Reply 23505; false, for the `!bool` helpers' "replied" convention.
fn replyUniqueViolation(state: *pgwire.ConnState) !bool {
    try replyErrorCode(
        state,
        pgwire.sqlstate.unique_violation,
        "duplicate key value violates unique constraint",
    );
    return false;
}

/// NULL into a NOT NULL column (the PRIMARY KEY included), by INSERT
/// or UPDATE: 23502, in Postgres's wording. A unique index keys each
/// NULL row apart (NULLS DISTINCT); only the constraint refuses it.
fn replyNullViolation(
    state: *pgwire.ConnState,
    a: std.mem.Allocator,
    table_name: String,
    col: *const _table.Column,
) !void {
    return replyErrorCode(
        state,
        pgwire.sqlstate.not_null_violation,
        try std.fmt.allocPrint(
            a,
            "null value in column \"{s}\" of relation \"{s}\" " ++
                "violates not-null constraint",
            .{ col.name, table_name },
        ),
    );
}

fn logDeleteErr(table_name: String, what: String, err: anyerror) void {
    log.err(
        "delete from '{s}': {s}: {s}",
        .{ table_name, what, @errorName(err) },
    );
}

/// Map an executor failure (root.next / gatherAndLockRows) onto the wire:
/// row-lock errors (a locking plan locks the matches) ride
/// replyLockErr — Restart propagates to the statement driver — and
/// anything else is a read of storage that failed (`replyStorageErr`).
fn replyRunErr(
    state: *pgwire.ConnState,
    comptime verb: String,
    table_name: String,
    err: anyerror,
) !void {
    return switch (err) {
        error.Restart,
        error.Conflict,
        error.Deadlock,
        error.Upgrade,
        => replyLockErr(state, err),
        // A yield point stopped the scan: the serve loop ends the
        // session with the FATAL, so no reply here.
        error.Shutdown => err,
        error.MemLimit => _server.replyMemLimit(state),
        error.ReadBelowMinRead => _server.replySnapshotTooOld(state),
        // The WHERE computed something it could not: PG's reply.
        error.IntOutOfRange,
        error.NumericOutOfRange,
        error.FloatOutOfRange,
        error.DivisionByZero,
        error.SubstringLength,
        error.PowerArgument,
        error.LogArgument,
        error.WidthBucketArgument,
        error.FieldPosition,
        error.LengthTooLarge,
        error.InvalidUtf8,
        error.InvalidValue,
        => replyExprErr(state, @errorCast(err)),
        else => {
            log.err(
                verb ++ " '{s}': scan: {s}",
                .{ table_name, @errorName(err) },
            );
            return replyStorageErr(state, err, "scan failed");
        },
    };
}
