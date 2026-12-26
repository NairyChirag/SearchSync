#!/bin/bash
# primary + standby (standby joins async; tests flip synchronous_standby_names)
export MSYS_NO_PATHCONV=1
docker network create ssexp-net
docker run -d --name ssexp-pg --network ssexp-net --shm-size=512m -e POSTGRES_HOST_AUTH_METHOD=trust postgres:18.7 \
  -c wal_level=logical -c max_connections=300 -c max_wal_senders=10 -c max_replication_slots=10 -c shared_buffers=256MB -c max_wal_size=4GB
until docker exec ssexp-pg psql -h 127.0.0.1 -U postgres -c 'select 1' >/dev/null 2>&1; do sleep 1; done
docker exec ssexp-pg bash -c 'echo "host replication all all trust" >> $PGDATA/pg_hba.conf; psql -U postgres -c "select pg_reload_conf()"'
docker run -d --name ssexp-standby --network ssexp-net --user postgres postgres:18.7 bash -c \
 'pg_basebackup --checkpoint=fast -h ssexp-pg -U postgres -D $PGDATA -X stream -R -d "host=ssexp-pg user=postgres application_name=ssexp_standby" && chmod 700 $PGDATA && exec postgres -c recovery_min_apply_delay=50ms -c max_connections=300 -c hot_standby=on'
sleep 6
docker exec ssexp-pg psql -U postgres -c "select version()" -c "select application_name,state,sync_state from pg_stat_replication"
