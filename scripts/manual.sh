#!/usr/bin/env bash
# Copyright 2026 Manish R Jain
# SPDX-License-Identifier: Apache-2.0
#
# A server to poke at by hand, with tables big enough that the plan
# matters: customers, products, orders and order_items, about 31M
# rows at the default sizes (scripts/manual_rows.py has the schema).
#
#   scripts/manual.sh start [--fresh]   build ReleaseSafe, start, leave running
#   scripts/manual.sh load              create the tables and fill them
#   scripts/manual.sh psql [args]       a psql on the server
#   scripts/manual.sh examples          join queries worth trying
#   scripts/manual.sh stop
#
# The server runs on ports 3210/4210/5210 + OFFSET (100 unless set),
# so it lives beside an e2e run, with its data, log and pid under DATA
# (/data/egres-manual unless set), which only `start --fresh` wipes.
# The load's sizes: CUSTOMERS, PRODUCTS, ORDERS, ITEMS (twice ORDERS
# unless set), each table filled by STREAMS (8) parallel psql streams.
# NOBUILD=1 starts the binary as built.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

DATA="${DATA:-/data/egres-manual}"
OFFSET="${OFFSET:-100}"
PORT=$((3210 + OFFSET))
CONN="host=127.0.0.1 port=$PORT dbname=egres sslmode=disable"
LOG=$DATA/server.log
PIDFILE=$DATA/egres.pid
STREAMS="${STREAMS:-8}"
CUSTOMERS="${CUSTOMERS:-1000000}"
PRODUCTS="${PRODUCTS:-200000}"
ORDERS="${ORDERS:-10000000}"
ITEMS="${ITEMS:-$((ORDERS * 2))}"
ROWS=scripts/manual_rows.py

running() {
    [ -f "$PIDFILE" ] && kill -0 "$(cat "$PIDFILE")" 2>/dev/null
}

start() {
    if running; then
        echo "manual: already running, pid $(cat "$PIDFILE"); psql \"$CONN\""
        return
    fi
    if [ "${1:-}" = "--fresh" ]; then
        echo "manual: wiping $DATA"
        rm -rf "$DATA"
    fi
    mkdir -p "$DATA"
    if [ "${NOBUILD:-0}" != 1 ]; then
        echo "manual: zig build -Doptimize=ReleaseSafe"
        zig build -Doptimize=ReleaseSafe
    fi
    ./zig-out/bin/egres --raft="id=1" --listen="offset=$OFFSET" \
        --store="dir_path=$DATA/sst" --wal="dir=$DATA/wal" \
        >>"$LOG" 2>&1 &
    echo $! >"$PIDFILE"
    # Ready = listener up and election won, as the e2e scripts wait.
    # The log is appended across starts, so only lines past this start
    # count.
    local from
    from=$(wc -l <"$LOG")
    for _ in $(seq 1 600); do
        if tail -n +"$((from + 1))" "$LOG" | grep -q "sql listener started" &&
            tail -n +"$((from + 1))" "$LOG" | grep -q "become-leader"; then
            echo "manual: up, pid $(cat "$PIDFILE"), log $LOG"
            echo "manual: psql \"$CONN\""
            return
        fi
        if ! running; then
            echo "manual: the server died; see $LOG"
            exit 1
        fi
        sleep 0.2
    done
    echo "manual: the server never became ready; see $LOG"
    exit 1
}

stop() {
    if ! running; then
        echo "manual: not running"
        rm -f "$PIDFILE"
        return
    fi
    local pid
    pid=$(cat "$PIDFILE")
    kill -TERM "$pid"
    for _ in $(seq 1 300); do
        if ! kill -0 "$pid" 2>/dev/null; then
            rm -f "$PIDFILE"
            echo "manual: stopped"
            return
        fi
        sleep 0.2
    done
    echo "manual: pid $pid still up after 60s"
    exit 1
}

# load_table NAME ROWS: the ids 1..ROWS in STREAMS slices, each a
# generator piped into its own psql, one statement per ROWS_PER_STMT
# rows, autocommitted. A stream's output goes to its log under DATA.
load_table() {
    local name=$1 rows=$2
    local per=$(((rows + STREAMS - 1) / STREAMS))
    local pids=() a b i t0 ms
    t0=$(date +%s%N)
    for ((i = 0; i < STREAMS; i++)); do
        a=$((i * per + 1))
        b=$(((i + 1) * per))
        [ "$b" -gt "$rows" ] && b=$rows
        [ "$a" -gt "$b" ] && break
        python3 "$ROWS" "$name" "$a" "$b" --customers "$CUSTOMERS" \
            --products "$PRODUCTS" --orders "$ORDERS" |
            psql "$CONN" -X -q -v ON_ERROR_STOP=1 -f - \
                >"$DATA/load-$name-$i.log" 2>&1 &
        pids+=($!)
    done
    local failed=0
    for pid in "${pids[@]}"; do
        wait "$pid" || failed=$((failed + 1))
    done
    ms=$((($(date +%s%N) - t0) / 1000000))
    if [ "$failed" != 0 ]; then
        echo "manual: $failed stream(s) of $name failed;" \
            "see $DATA/load-$name-*.log"
        exit 1
    fi
    echo "manual: $name: $rows rows in $((ms / 1000))s," \
        "$((rows * 1000 / (ms + 1))) rows/s"
}

load() {
    if ! running; then
        echo "manual: not running; scripts/manual.sh start first"
        exit 1
    fi
    python3 "$ROWS" --ddl | psql "$CONN" -X -q -v ON_ERROR_STOP=1 -f -
    load_table customers "$CUSTOMERS"
    load_table products "$PRODUCTS"
    load_table orders "$ORDERS"
    load_table order_items "$ITEMS"
    echo "manual: loaded; scripts/manual.sh examples for queries to try"
}

examples() {
    cat <<'EOF'
-- One order and its customer: the index join at its cheapest.
SELECT o.id, o.amount, c.name
FROM orders o JOIN customers c ON o.customer_id = c.id
WHERE o.id = 12345;

-- One customer's orders: the customer drives, orders_customer answers.
SELECT o.id, o.day, o.amount
FROM customers c JOIN orders o ON o.customer_id = c.id
WHERE c.id = 777 ORDER BY o.id;

-- An order's items with their products.
SELECT i.id, p.name, i.qty, i.price
FROM order_items i JOIN products p ON i.product_id = p.id
WHERE i.order_id = 5000;

-- Orders of a day that name no customer: LEFT JOIN, NULL-extended.
SELECT o.id, o.customer_id, c.name
FROM orders o LEFT JOIN customers c ON o.customer_id = c.id
WHERE o.day = 1 AND c.id IS NULL LIMIT 10;

-- A month of orders from one region: the day index drives, the
-- customer lookups follow, and the region is checked per pair.
SELECT count(*)
FROM orders o JOIN customers c ON o.customer_id = c.id
WHERE o.day < 30 AND c.region = 7;

-- What the planner made of it.
EXPLAIN SELECT count(*)
FROM orders o JOIN customers c ON o.customer_id = c.id
WHERE o.day < 30 AND c.region = 7;
EOF
}

case "${1:-}" in
start) start "${2:-}" ;;
stop) stop ;;
load) load ;;
psql) shift; exec psql "$CONN" -X "$@" ;;
examples) examples ;;
*)
    sed -n '5,20p' "$0" | sed 's/^# \{0,1\}//'
    exit 1
    ;;
esac
