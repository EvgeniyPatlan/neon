#!/bin/bash
# Generates pageserver/test_data/pg18_wal_from_neon_fork, used by
# walingest::tests::test_ingest_real_wal_pg18: the initdb tarball, as the
# pageserver would upload it, and the first WAL segment of a v18 server
# (the Neon fork, run without the neon extension) started from it.
#
# Run in the build-tools image with the clone at /neon (pg_install/v18 built)
# and an empty, writable directory at /work; the output is in /work/out.
set -euo pipefail
B=/neon/pg_install/v18/bin
export LD_LIBRARY_PATH=/neon/pg_install/v18/lib
W=/work
rm -rf $W/initdb $W/run $W/out; mkdir -p $W/out
$B/initdb --pgdata $W/initdb --username cloud_admin --encoding utf8 --locale C.UTF-8 \
  --no-instructions --no-sync --locale-provider builtin --no-data-checksums >/dev/null
# tarball of the pristine initdb output, as the pageserver uploads it
(cd $W/initdb && tar --sort=name --owner=0 --group=0 --numeric-owner -cf - .) | zstd -q --long -19 -o $W/out/initdb.tar.zst
cp -a $W/initdb $W/run
cat >> $W/run/postgresql.conf <<CONF
listen_addresses = ''
unix_socket_directories = '$W'
fsync = off
max_prepared_transactions = 5
autovacuum = off
wal_level = replica
CONF
$B/pg_ctl -D $W/run -l $W/out/server.log -w start >/dev/null
P="$B/psql -X -q -v ON_ERROR_STOP=1 -h $W -U cloud_admin -d postgres"
$P <<'SQL'
CREATE TABLE t (id int PRIMARY KEY, v text) WITH (autovacuum_enabled = off);
INSERT INTO t SELECT g, repeat('a', 40) FROM generate_series(1, 3000) g;
COPY t FROM PROGRAM 'seq 3001 4000 | sed "s/$/\tcopied/"';
VACUUM (FREEZE) t;
UPDATE t SET v = 'updated' WHERE id % 10 = 0;
DELETE FROM t WHERE id % 7 = 0;
VACUUM (FREEZE) t;
BEGIN; SELECT * FROM t WHERE id = 1 FOR UPDATE; COMMIT;
BEGIN; SELECT * FROM t WHERE id = 2 FOR SHARE; SAVEPOINT s; UPDATE t SET v = 'multi' WHERE id = 2; COMMIT;
CREATE TABLE dropme (a int); INSERT INTO dropme VALUES (1);
DROP TABLE dropme;
CREATE TABLE dropme2 (a int); INSERT INTO dropme2 VALUES (1);
BEGIN; DROP TABLE dropme2; PREPARE TRANSACTION 'p1'; COMMIT PREPARED 'p1';
CREATE DATABASE db_wal_log STRATEGY wal_log;
CREATE DATABASE db_file_copy STRATEGY file_copy;
CREATE DATABASE db_dropped;
DROP DATABASE db_dropped;
CHECKPOINT;
SQL
$P -At -c "SELECT 'rel ' || pg_relation_filenode('t') || ' ' || (SELECT oid FROM pg_database WHERE datname = 'postgres') || ' ' || pg_relation_size('t') / 8192" > $W/out/expected.txt
$P -At -c "SELECT 'db ' || datname || ' ' || oid FROM pg_database WHERE datname LIKE 'db_%' ORDER BY 1" >> $W/out/expected.txt
$P -At -c "SELECT 'insert_lsn ' || pg_current_wal_insert_lsn()" >> $W/out/expected.txt
$B/pg_ctl -D $W/run -m fast -w stop >/dev/null
$B/pg_controldata $W/run | grep -E 'REDO location|Latest checkpoint location' >> $W/out/expected.txt
$B/pg_controldata $W/initdb | grep -E 'Latest checkpoint location' | sed 's/^/initdb /' >> $W/out/expected.txt
# WAL before the page holding the end of initdb's checkpoint record is never
# read by the test (it starts at the bootstrapped timeline's last record);
# zero it so that the segment compresses well.
ckpt=$($B/pg_controldata $W/initdb | sed -n 's/^Latest checkpoint location: *//p')
off=$(( 0x${ckpt#*/} % (16 * 1024 * 1024) / 8192 ))
seg=$W/run/pg_wal/000000010000000000000001
{ head -c $((off * 8192)) /dev/zero; tail -c +$((off * 8192 + 1)) $seg; } > $W/out/000000010000000000000001
zstd -q --long -19 --rm -o $W/out/000000010000000000000001.zst $W/out/000000010000000000000001
cat $W/out/expected.txt
