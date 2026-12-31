#!/usr/bin/env bash
# The SQL workload under the simulation (sql/cluster_sim_test.zig), one
# run per seed: pgwire clients against real servers on the simulated
# disk and network, crashes, restarts, and the check that no
# acknowledged statement is lost.
# A failing seed replays with the command printed for it; its log is
# kept under the directory named at the end.
#
# Usage: scripts/sim_sql.sh [first_seed] [count] [sched] [filter]
#   filter      a test name filter that matches one of the tests: two
#               in one process would share the simulated network. One
#               that starts with "BIG:" runs a slow test, such as the
#               one with disk errors. "sim: sql keeps", "sim: sql
#               branches" and "sim: sql on S3" are one node. The
#               multi-node ones are
#               "sim: cluster keeps" (crashes and partitions),
#               "sim: cluster on S3" (the store in S3, which fails),
#               "sim: cluster branches" (a database, under failovers),
#               "sim: cluster rides out a bad network",
#               "sim: cluster rides out bad disks",
#               "sim: cluster rides out disks" (that come and go),
#               "sim: cluster rides out allocations" (that fail),
#               "sim: cluster rides out clocks" (that step),
#               "sim: cluster takes" (a node that joins late),
#               "sim: cluster goes on" (nodes that are removed),
#               "sim: cluster never takes" (the id of one removed),
#               "sim: cluster node joins" (past a seed that hangs),
#               "sim: cluster node starts" (without a removal that
#               never committed), "sim: cluster node stays" (its own),
#               "sim: cluster follower that" (cut from the leader only),
#               "sim: cluster elects" (with a node whose term is behind),
#               "sim: cluster counts" (votes that are not due),
#               "sim: cluster member votes" (for a node it has not heard of),
#               "sim: cluster leader that" and "sim: cluster index",
#               and "BIG: sim: cluster of five keeps" and "BIG: sim:
#               cluster of five rides" on five nodes
set -uo pipefail
cd "$(dirname "$0")/.."
first=${1:-1}
count=${2:-20}
sched=${3:-random}
filter=${4:-sim: sql keeps}
logs=$(mktemp -d "${TMPDIR:-/tmp}/sim-sql.XXXXXX")
# Unquoted where it is used: empty, or the flags. A slow test runs
# past the runner's limit on wall time without a test finishing.
big=
limit=600
case "$filter" in BIG:*)
    big="--bigtest --wd-kill-s 0"
    limit=3600
    ;;
esac

failed=0
for ((seed = first; seed < first + count; seed++)); do
    out="$logs/seed-$seed.log"
    timeout $limit zig build test -- --sim-seed "$seed" \
        --sim-sched "$sched" $big --filter "$filter" >"$out" 2>&1
    code=$?
    # The runner runs a failed test once more and exits 0 when that
    # passes. Under a seed the first failure is the finding.
    if [ $code -eq 0 ] && grep -aq ' \.\.\. FAIL: ' "$out"; then
        code=retried
    fi
    summary=$(grep -aE '^sim: ' "$out" | tail -1)
    if [ "$code" = 0 ]; then
        echo "ok   ${summary#sim: }"
        rm -f "$out"
    else
        failed=$((failed + 1))
        echo "FAIL seed=$seed exit=$code ${summary#sim: seed=* }"
        echo "     zig build test -- --sim-seed $seed" \
            "--sim-sched $sched $big --filter \"$filter\""
        grep -aE 'FAIL:|error\(cluster_sim\)|panic' "$out" |
            head -5 |
            cut -c1-200 | sed 's/^/     /'
    fi
done
echo "$failed of $count seeds failed; logs: $logs"
[ $failed -eq 0 ]
