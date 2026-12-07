from __future__ import annotations

import re
from typing import TYPE_CHECKING

from fixtures.log_helper import log
from fixtures.neon_fixtures import wait_for_last_flush_lsn, wait_replica_caughtup

if TYPE_CHECKING:
    from fixtures.neon_fixtures import Endpoint, NeonEnv

# (index name, CREATE INDEX clause, query that only this index can answer).
# p and q hold the same points: GiST is built on p, SP-GiST on q, so each
# query has exactly one index it can use.
INDEXES = [
    (
        "pts_gist",
        # point_ops has sortsupport: a sorted build
        "USING gist (p)",
        "SELECT count(*) FROM pts WHERE p <@ box '((100,100),(900,900))'",
    ),
    (
        "pts_gist_box",
        # box_ops has no sortsupport; buffering=on forces the buffered build
        "USING gist (box(p, p)) WITH (buffering = on)",
        "SELECT count(*) FROM pts WHERE box(p, p) && box '((100,100),(900,900))'",
    ),
    (
        "pts_spgist",
        "USING spgist (q)",
        "SELECT count(*) FROM pts WHERE q <@ box '((100,100),(900,900))'",
    ),
    ("pts_gin", "USING gin (a)", "SELECT count(*) FROM pts WHERE a @> array[7, 0]"),
    (
        "pts_gin_text",
        "USING gin (to_tsvector('simple', t))",
        "SELECT count(*) FROM pts WHERE to_tsvector('simple', t) @@ 'w42'::tsquery",
    ),
]

# Forces the planner onto an index for the queries above (EXPLAIN checks which).
INDEX_ONLY = "SET enable_seqscan = off; SET enable_indexscan = on; SET enable_bitmapscan = on; "
SEQ_ONLY = "SET enable_seqscan = on; SET enable_indexscan = off; SET enable_bitmapscan = off; "

# The notices kept from an index build (see BuildNotices).
BUILD_NOTICES = re.compile(
    r"building index|buffered GiST build|begin index sort|of worker \d+|parallel workers"
)


class BuildNotices(list[str]):
    """
    Keeps only the notices that tell how an index was built: neon's smgr floods
    DEBUG1 with its own, and psycopg2 keeps only the last 50 notices.
    """

    def append(self, notice: str) -> None:
        if BUILD_NOTICES.search(notice):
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


def check_plans(endpoint: Endpoint, where: str):
    # each query's plan scans its own index
    with endpoint.cursor() as cur:
        cur.execute(INDEX_ONLY)
        for name, _, query in INDEXES:
            cur.execute(f"EXPLAIN (COSTS OFF) {query}")
            plan = "\n".join(r[0] for r in cur.fetchall())
            assert re.search(rf"\b{name}\b", plan), f"{where}: {name} not used:\n{plan}"


def check_readback(endpoint: Endpoint, expected: list[int], where: str):
    # every index exists, is valid, is the one its query scans, and answers
    # the same as a sequential scan
    rows = endpoint.safe_psql(
        "SELECT c.relname, i.indisvalid FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        "WHERE c.relname LIKE 'pts_%' ORDER BY 1"
    )
    assert sorted(r[0] for r in rows) == sorted(n for n, _, _ in INDEXES), where
    assert all(r[1] for r in rows), f"{where}: invalid index {rows}"
    check_plans(endpoint, where)
    got = counts(endpoint, INDEX_ONLY)
    log.info(f"{where}: index scans {got}, expected {expected}")
    assert got == expected, f"{where}: index scans {got} != sequential scans {expected}"


def build_indexes(primary: Endpoint) -> dict[str, list[str]]:
    """Builds the indexes, returns each build's notices."""
    conn = primary.connect()
    conn.notices = BuildNotices()
    cur = conn.cursor()
    # DEBUG1: index_build()'s parallel request and GiST's buffering switch;
    # trace_sort: LOG lines from each tuplesort, workers' included (a parallel
    # worker's messages reach the client through the leader)
    cur.execute("SET client_min_messages = debug1")
    cur.execute("SET trace_sort = on")
    notices = {}
    for name, clause, _ in INDEXES:
        del conn.notices[:]
        cur.execute(f"CREATE INDEX {name} ON pts {clause}")
        notices[name] = [n.strip() for n in conn.notices]
        log.info(f"{name}: {notices[name]}")
    conn.close()
    return notices


def sort_participants(notices: list[str]) -> set[int]:
    """
    The participants of a parallel build's shared tuplesort, from trace_sort's
    "... of worker N ..." lines. N is a participant number (tuplesort.c,
    worker_get_identifier()), handed out to the leader, which takes part in the
    scan, and to each launched worker. A GIN build that launches no worker backs
    out to a serial build, which uses no shared tuplesort (gininsert.c,
    _gin_begin_parallel()), so two participants mean the leader and at least one
    worker that ran.
    """
    return {int(m.group(1)) for n in notices if (m := re.search(r"of worker (\d+)", n))}


def test_index_build_readback(neon_simple_env: NeonEnv):
    """
    GiST (sorted and buffered builds), SP-GiST and GIN (a parallel build since
    18) indexes go through Neon's unlogged-build path. Build them on a primary,
    show from the build's own messages that each build took the path it is
    meant to (sorted, buffered, parallel with launched workers), then read each
    index back, through a plan that scans it, from a replica that replayed the
    build, a replica started after it, a fresh compute (empty caches, so every
    page comes from the pageserver) and a branch.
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
            "CREATE TABLE pts (i int, p point, q point, a int[], t text) "
            "WITH (autovacuum_enabled = off)",
            "INSERT INTO pts SELECT g, point(g % 1000, (g * 7) % 1000), "
            "point(g % 1000, (g * 7) % 1000), "
            "array[g % 13, g % 101, 0], 'w' || (g % 97) || ' w' || (g % 89) "
            "FROM generate_series(1, 100000) g",
        ]
    )
    expected = counts(primary, SEQ_ONLY)
    assert all(c > 0 for c in expected), expected

    notices = build_indexes(primary)
    assert any("begin index sort" in n for n in notices["pts_gist"]), (
        f"pts_gist: not a sorted build: {notices['pts_gist']}"
    )
    assert any("switched to buffered GiST build" in n for n in notices["pts_gist_box"]), (
        f"pts_gist_box: not a buffered build: {notices['pts_gist_box']}"
    )
    if int(env.pg_version) >= 18:
        # parallel GIN builds are new in 18: workers must have run, not only
        # been asked for
        for name in ("pts_gin", "pts_gin_text"):
            participants = sort_participants(notices[name])
            log.info(
                f"{name}: parallel sort participants (leader + workers): {sorted(participants)}"
            )
            assert len(participants) >= 2, f"{name}: no parallel worker ran: {notices[name]}"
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
        "INSERT INTO pts SELECT g, point(500, 500), point(500, 500), array[7, 0], 'w42' "
        "FROM generate_series(1, 1000) g"
    )
    expected_after_insert = counts(fresh, SEQ_ONLY)
    check_plans(fresh, "fresh compute after insert")
    assert counts(fresh, INDEX_ONLY) == expected_after_insert
    fresh.stop()

    branch = env.endpoints.create_start("readback", endpoint_id="branch")
    check_readback(branch, expected, "branch")
