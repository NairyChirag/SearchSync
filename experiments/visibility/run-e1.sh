#!/bin/bash
# run-e1.sh <label> <secs> <pgbench clients> <extra pgbench args...>
export MSYS_NO_PATHCONV=1; HERE=$(cd "$(dirname "$0")"; pwd -W)
L=$1; S=$2; C=$3; shift 3
P="docker exec ssexp-pg psql -qAt -U postgres"
$P -c "select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name='s1'" >/dev/null
$P -c "select pg_create_logical_replication_slot('s1','pgoutput')" >/dev/null
docker cp "$HERE/upd.sql" ssexp-pg:/tmp/upd.sql >/dev/null 2>&1; docker cp "$HERE/del.sql" ssexp-pg:/tmp/del.sql >/dev/null 2>&1
docker run --rm -e SAMPLE -e CONNS --name ssexp-client --network container:ssexp-pg -v "$HERE:/w" -w /w node:24-bookworm-slim node e1.mjs s1 $((S+4)) "$L" & 
sleep 2
docker exec ssexp-pg pgbench -n -U postgres -c $C -j $(( C<8?C:8 )) -T $S -f /tmp/upd.sql@1 -f /tmp/del.sql@1 "$@" postgres 2>&1 | grep -E 'tps|number of transactions actually|latency average' | head -4
wait
