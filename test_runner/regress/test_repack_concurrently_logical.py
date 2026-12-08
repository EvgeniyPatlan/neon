"""
REPACK (CONCURRENTLY) on Postgres 19 next to logical replication.

REPACK (CONCURRENTLY) copies the table into a transient one, decodes the changes made meanwhile and
applies them to the copy with TABLE_*_NO_LOGICAL, so that no decoder sees them a second time. A
subscriber must end up with the publisher's rows, and must receive exactly the deletes the users
made, none for the transient table; a slot must decode exactly the users' changes.

This guards that end result. It does not single out neon_rmgr's skip of XLH_DELETE_NO_LOGICAL
deletes: with the skip removed the test still passes, because the transient table's delete carries
no old tuple (it has no replica identity index while the changes are applied, and REPLICA IDENTITY
FULL tables are refused by REPACK CONCURRENTLY), and logical decoding drops such a change for a
relation it cannot map. No input was found that makes the skip observable.
"""

from __future__ import annotations

import re
import threading
from typing import TYPE_CHECKING

from fixtures.log_helper import log
from fixtures.neon_fixtures import logical_replication_sync
from fixtures.pg_version import PgVersion
from fixtures.utils import query_scalar, run_only_on_postgres, wait_until

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnv, VanillaPostgres

ROWS = 300_000
# The changes made while REPACK runs
DELETED = range(1, 1001)
UPDATED = range(2001, 3001)
INSERTED = range(ROWS + 1, ROWS + 1001)

ROWS_DIGEST = (
    "SELECT count(*), md5(string_agg(id || ':' || v || ':' || pad, ',' ORDER BY id)) FROM t"
)


@run_only_on_postgres([PgVersion.V19], "REPACK (CONCURRENTLY) is new in Postgres 19")
def test_repack_concurrently_logical(neon_simple_env: NeonEnv, vanilla_pg: VanillaPostgres):
    env = neon_simple_env
    endpoint = env.endpoints.create_start("main", config_lines=["autovacuum = off"])

    with endpoint.cursor() as cur:
        cur.execute("CREATE TABLE t (id int PRIMARY KEY, v int, pad text)")
        cur.execute(f"INSERT INTO t SELECT g, 0, repeat('p', 80) FROM generate_series(1, {ROWS}) g")
        cur.execute("CREATE PUBLICATION pub FOR TABLE t")
        # Everything a decoder gets from here on, to compare with what the users did
        cur.execute("SELECT pg_create_logical_replication_slot('audit', 'test_decoding')")
        relfilenode_before = query_scalar(cur, "SELECT pg_relation_filenode('t')")

    vanilla_pg.start()
    vanilla_pg.safe_psql("CREATE TABLE t (id int PRIMARY KEY, v int, pad text)")
    vanilla_pg.safe_psql("CREATE TABLE deletes (id int)")
    vanilla_pg.safe_psql(
        """
        CREATE FUNCTION count_delete() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN INSERT INTO public.deletes VALUES (OLD.id); RETURN OLD; END $$;
        CREATE TRIGGER count_delete AFTER DELETE ON t FOR EACH ROW EXECUTE FUNCTION count_delete();
        ALTER TABLE t ENABLE ALWAYS TRIGGER count_delete;
        """
    )
    connstr = endpoint.connstr().replace("'", "''")
    vanilla_pg.safe_psql(f"CREATE SUBSCRIPTION sub CONNECTION '{connstr}' PUBLICATION pub")
    logical_replication_sync(vanilla_pg, endpoint, "sub")
    assert vanilla_pg.safe_psql("SELECT count(*) FROM t")[0][0] == ROWS

    errors: list[Exception] = []

    def repack():
        try:
            endpoint.safe_psql("REPACK (CONCURRENTLY) t")
        except Exception as e:
            errors.append(e)

    repacker = threading.Thread(target=repack)
    repacker.start()

    def repack_phase() -> str | None:
        rows = endpoint.safe_psql("SELECT phase FROM pg_stat_progress_repack", log_query=False)
        return rows[0][0] if rows else None

    # Past its start: REPACK has its slot and the snapshot the copy reads
    def copying():
        assert not errors, errors
        phase = repack_phase()
        assert phase is not None and phase != "initializing", phase

    wait_until(copying, timeout=60, interval=0.05)

    users = endpoint.connect(autocommit=False)
    try:
        ucur = users.cursor()
        ucur.execute(f"DELETE FROM t WHERE id BETWEEN {DELETED[0]} AND {DELETED[-1]}")
        assert ucur.rowcount == len(DELETED)
        ucur.execute(f"UPDATE t SET v = 1 WHERE id BETWEEN {UPDATED[0]} AND {UPDATED[-1]}")
        assert ucur.rowcount == len(UPDATED)
        ucur.execute(
            f"INSERT INTO t SELECT g, 2, 'new' FROM generate_series({INSERTED[0]}, {INSERTED[-1]}) g"
        )
        phase = repack_phase()
        log.info(f"concurrent changes made, REPACK phase {phase}")
        assert phase is not None, "REPACK ended before the concurrent changes were made"

        # REPACK swaps the files under an ACCESS EXCLUSIVE lock, which waits for this transaction:
        # its changes are decoded and applied to the copy before the swap
        def repack_waits_for_us():
            waiting = endpoint.safe_psql(
                "SELECT count(*) FROM pg_locks WHERE relation = 't'::regclass AND NOT granted",
                log_query=False,
            )[0][0]
            assert waiting > 0 or not repacker.is_alive()

        wait_until(repack_waits_for_us, timeout=300, interval=0.1)
        users.commit()
    finally:
        users.close()

    repacker.join(timeout=300)
    assert not repacker.is_alive(), "REPACK did not finish"
    assert not errors, errors

    with endpoint.cursor() as cur:
        assert query_scalar(cur, "SELECT pg_relation_filenode('t')") != relfilenode_before
        cur.execute(ROWS_DIGEST)
        publisher = cur.fetchone()
    expected_count = ROWS - len(DELETED) + len(INSERTED)
    assert publisher is not None and publisher[0] == expected_count, publisher

    # The subscriber has the publisher's rows
    logical_replication_sync(vanilla_pg, endpoint, "sub")
    subscriber = vanilla_pg.safe_psql(ROWS_DIGEST)[0]
    assert subscriber[0] == publisher[0], (
        f"subscriber {subscriber[0]} rows, publisher {publisher[0]}"
    )
    assert subscriber[1] == publisher[1], "the subscriber's rows differ from the publisher's"

    # ... and was sent the users' deletes only, none for the transient table
    deletes = vanilla_pg.safe_psql("SELECT count(*), min(id), max(id) FROM deletes")[0]
    assert deletes == (len(DELETED), DELETED[0], DELETED[-1]), deletes

    # What a decoder sees: the users' changes on public.t, nothing of REPACK's copy
    changes = endpoint.safe_psql(
        "SELECT data FROM pg_logical_slot_get_changes('audit', NULL, NULL, 'skip-empty-xacts', '1')",
        log_query=False,
    )
    counts: dict[str, int] = {}
    for (data,) in changes:
        m = re.match(r"table (\S+): (\w+):", data)
        if m is None:
            assert data.startswith(("BEGIN", "COMMIT")), data
            continue
        key = f"{m.group(1)} {m.group(2)}"
        counts[key] = counts.get(key, 0) + 1
    log.info(f"decoded changes: {counts}")
    assert counts == {
        "public.t DELETE": len(DELETED),
        "public.t UPDATE": len(UPDATED),
        "public.t INSERT": len(INSERTED),
    }, counts

    endpoint.safe_psql("SELECT pg_drop_replication_slot('audit')")
    vanilla_pg.safe_psql("DROP SUBSCRIPTION sub")
