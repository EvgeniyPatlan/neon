from __future__ import annotations

import re
from typing import TYPE_CHECKING

from fixtures.log_helper import log
from fixtures.neon_fixtures import wait_for_last_flush_lsn, wait_replica_caughtup

if TYPE_CHECKING:
    from fixtures.neon_fixtures import Endpoint, NeonEnv

# (index name, CREATE INDEX clause, query that the index answers)
INDEXES = [
    (
        "pts_gist",
        "USING gist (p)",
        "SELECT count(*) FROM pts WHERE p <@ box '((100,100),(900,900))'",
    ),
    (
        "pts_gist_box",
        "USING gist (box(p, p))",
        "SELECT count(*) FROM pts WHERE box(p, p) && box '((100,100),(900,900))'",
    ),
    (
        "pts_spgist",
        "USING spgist (p)",
        "SELECT count(*) FROM pts WHERE p <@ box '((100,100),(900,900))'",
    ),
    ("pts_gin", "USING gin (a)", "SELECT count(*) FROM pts WHERE a @> array[7, 0]"),
    (
        "pts_gin_text",
        "USING gin (to_tsvector('simple', t))",
        "SELECT count(*) FROM pts WHERE to_tsvector('simple', t) @@ 'w42'::tsquery",
    ),
]

# Forces the planner onto the index for the queries above.
INDEX_ONLY = "SET enable_seqscan = off; SET enable_indexscan = on; SET enable_bitmapscan = on; "
SEQ_ONLY = "SET enable_seqscan = on; SET enable_indexscan = off; SET enable_bitmapscan = off; "


class BuildNotices(list[str]):
    def append(self, notice: str) -> None:
        if "building index" in notice:
            super().append(notice)


def counts(endpoint: Endpoint, prefix: str) -> list[int]:
    result = []
    with endpoint.cursor() as cur:
        cur.execute(prefix)
        for _, _, query in INDEXES:
            cur.execute(query)
            row = cur.fetchone()
            assert row is not None
            result.append(int(row[0]))
    return result


def check_readback(endpoint: Endpoint, expected: list[int], where: str):
    # every index exists, is valid, and answers the same as a sequential scan
    rows = endpoint.safe_psql(
        "SELECT c.relname, i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        "WHERE c.relname LIKE 'pts_%' ORDER BY 1"
    )
    assert sorted(r[0] for r in rows) == sorted(n for n, _, _ in INDEXES), where
    assert all(r[1] for r in rows), f"{where}: invalid index {rows}"
    got = counts(endpoint, INDEX_ONLY)
    log.info(f"{where}: index scans {got}, expected {expected}")
    assert got == expected, f"{where}: index scans {got} != sequential scans {expected}"


def test_index_build_readback(neon_simple_env: NeonEnv):
    """
    GiST (sorted and buffered), SP-GiST and GIN (parallel since v18) builds use
    Neon's unlogged-build path. Build them on a primary, then read them back from
    a replica that replayed the build, a fresh compute (empty caches, so every
    page comes from the pageserver), a replica started after the build, and a
    branch.
    """
    env = neon_simple_env
    primary = env.endpoints.create_start(
        "main",
        endpoint_id="primary",
        config_lines=[
            "shared_buffers=8MB",  # evict index pages to the pageserver during the build
            "max_parallel_maintenance_workers=4",
            "max_worker_processes=16",
            "max_parallel_workers=8",
            "min_parallel_table_scan_size=0",
            "maintenance_work_mem=64MB",
            "autovacuum=off",
        ],
    )
    replica_before = env.endpoints.new_replica_start(origin=primary, endpoint_id="replica_before")

    primary.safe_psql_many(
        [
            "CREATE TABLE pts (i int, p point, a int[], t text) WITH (autovacuum_enabled = off)",
            "INSERT INTO pts SELECT g, point(g % 1000, (g * 7) % 1000), "
            "array[g % 13, g % 101, 0], 'w' || (g % 97) || ' w' || (g % 89) "
            "FROM generate_series(1, 100000) g",
        ]
    )
    expected = counts(primary, SEQ_ONLY)
    assert all(c > 0 for c in expected), expected

    conn = primary.connect()
    # keep only index_build()'s notices: neon's smgr floods DEBUG1 with its own,
    # and psycopg2 keeps only the last 50 of them
    conn.notices = BuildNotices()
    cur = conn.cursor()
    # index_build() reports the parallel workers it asks for at DEBUG1
    cur.execute("SET client_min_messages = debug1")
    workers = {}
    for name, clause, _ in INDEXES:
        del conn.notices[:]
        cur.execute(f"CREATE INDEX {name} ON pts {clause}")
        asked = [
            int(m.group(1))
            for n in conn.notices
            if (m := re.search(r"with request for (\d+) parallel workers", n))
        ]
        workers[name] = max(asked, default=0)
        log.info(f"{name}: {[n.strip() for n in conn.notices]}")
    conn.close()
    log.info(f"parallel workers requested per index build: {workers}")
    if int(env.pg_version) >= 18:
        # parallel GIN builds are new in 18
        assert workers["pts_gin"] > 0 and workers["pts_gin_text"] > 0, workers
    check_readback(primary, expected, "primary")

    wait_replica_caughtup(primary, replica_before)
    check_readback(replica_before, expected, "replica started before the build")

    replica_after = env.endpoints.new_replica_start(origin=primary, endpoint_id="replica_after")
    wait_replica_caughtup(primary, replica_after)
    check_readback(replica_after, expected, "replica started after the build")

    lsn = wait_for_last_flush_lsn(env, primary, env.initial_tenant, env.initial_timeline)
    env.create_branch("readback", ancestor_branch_name="main", ancestor_start_lsn=lsn)

    replica_before.stop()
    replica_after.stop()
    primary.stop()

    fresh = env.endpoints.create_start("main", endpoint_id="fresh")
    check_readback(fresh, expected, "fresh compute")
    # write after the build: the indexes must stay usable from the pageserver's pages
    fresh.safe_psql(
        "INSERT INTO pts SELECT g, point(500, 500), array[7, 0], 'w42' FROM generate_series(1, 1000) g"
    )
    expected_after_insert = counts(fresh, SEQ_ONLY)
    assert counts(fresh, INDEX_ONLY) == expected_after_insert
    fresh.stop()

    branch = env.endpoints.create_start("readback", endpoint_id="branch")
    check_readback(branch, expected, "branch")
