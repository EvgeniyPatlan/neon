"""
The visibility map on Postgres 18 and 19, as the pageserver, a branch and a read replica give it
back.

On 19 the map bits that VACUUM, pruning on access and COPY FREEZE set travel in
XLOG_HEAP2_PRUNE_VACUUM_SCAN / PRUNE_ON_ACCESS records that carry the map page as block 1, and
walredo replays them (D1-A). On 18 VACUUM writes XLOG_HEAP2_VISIBLE instead. Either way, a map page
rebuilt by the pageserver must equal the one the compute had: the same summary, the same bytes,
no page marked all-visible or all-frozen that is not (pg_check_visible / pg_check_frozen empty),
and bits cleared by an update must stay cleared.
"""

from __future__ import annotations

import io
from typing import TYPE_CHECKING

from fixtures.log_helper import log
from fixtures.neon_fixtures import wait_for_last_flush_lsn, wait_replica_caughtup
from fixtures.pg_version import PgVersion
from fixtures.utils import query_scalar, run_only_on_postgres, wait_until

if TYPE_CHECKING:
    from fixtures.neon_fixtures import Endpoint, NeonEnv

ROWS = 100_000
# A dedicated database: compute_ctl's activity monitor queries 'postgres'
DB = "vmdb"
CONFIG = ["autovacuum = off"]

pg18_19 = run_only_on_postgres([PgVersion.V18, PgVersion.V19], "the 18 and 19 visibility map")


def vm_state(endpoint: Endpoint, table: str = "t") -> tuple[tuple[int, int], bytes]:
    """The map's summary and the bytes of its first page past the page header. Reads only the
    map, not the heap, so that no read prunes a page on access and changes the map."""
    with endpoint.cursor(dbname=DB) as cur:
        cur.execute(f"SELECT all_visible, all_frozen FROM pg_visibility_map_summary('{table}')")
        row = cur.fetchone()
        assert row is not None
        summary = (int(row[0]), int(row[1]))
        cur.execute(f"SELECT substring(get_raw_page('{table}', 'vm', 0) FROM 25)")
        raw = cur.fetchone()
        assert raw is not None
    return summary, bytes(raw[0])


def check_consistent(endpoint: Endpoint, table: str = "t", index_only: bool = True):
    """No page wrongly marked all-visible or all-frozen, and (with an index on id) an index-only
    count equal to a sequential one."""
    with endpoint.cursor(dbname=DB) as cur:
        cur.execute(f"SELECT t_ctid::text FROM pg_check_visible('{table}')")
        bad = cur.fetchall()
        assert bad == [], f"pg_check_visible('{table}'): {bad}"
        cur.execute(f"SELECT t_ctid::text FROM pg_check_frozen('{table}')")
        bad = cur.fetchall()
        assert bad == [], f"pg_check_frozen('{table}'): {bad}"
        mismatched = query_scalar(
            cur,
            f"SELECT count(*) FROM pg_visibility('{table}') WHERE all_visible AND NOT pd_all_visible",
        )
        assert mismatched == 0, f"{mismatched} pages with the map bit set and PD_ALL_VISIBLE clear"
        if not index_only:
            return
        cur.execute("SET enable_indexscan = off; SET enable_indexonlyscan = off")
        cur.execute("SET enable_bitmapscan = off")
        seq = query_scalar(cur, f"SELECT count(*) FROM {table}")
        cur.execute("RESET ALL; SET enable_seqscan = off; SET enable_bitmapscan = off")
        cur.execute(f"EXPLAIN SELECT count(*) FROM {table} WHERE id > 0")
        plan = " ".join(r[0] for r in cur.fetchall())
        assert "Index Only Scan" in plan, plan
        ios = query_scalar(cur, f"SELECT count(*) FROM {table} WHERE id > 0")
        assert ios == seq, f"index-only count {ios}, sequential count {seq}"


def restart(endpoint: Endpoint):
    """Every page from the pageserver"""
    endpoint.safe_psql("CHECKPOINT")
    endpoint.stop()
    endpoint.start()


def prepare(endpoint: Endpoint):
    endpoint.safe_psql(f"CREATE DATABASE {DB}")
    with endpoint.cursor(dbname=DB) as cur:
        cur.execute("CREATE EXTENSION pg_visibility")
        cur.execute("CREATE EXTENSION pageinspect")


def load_and_vacuum(endpoint: Endpoint):
    """Table t, every 10th row deleted, pruned on access (19) and vacuumed with FREEZE"""
    with endpoint.cursor(dbname=DB) as cur:
        cur.execute("CREATE TABLE t (id int, v text)")
        cur.execute(f"INSERT INTO t SELECT g, repeat('x', 20) FROM generate_series(1, {ROWS}) g")
        cur.execute("CREATE INDEX t_id ON t (id)")
    with endpoint.cursor(dbname=DB, autocommit=False) as cur:
        cur.execute("DELETE FROM t WHERE id % 10 = 0")
        deleter = int(query_scalar(cur, "SELECT txid_current()"))
        cur.connection.commit()

    def horizon_passed():
        xmin = int(endpoint.safe_psql_scalar("SELECT pg_snapshot_xmin(pg_current_snapshot())"))
        assert xmin > deleter, f"oldest xmin {xmin}, deleter {deleter}"

    wait_until(horizon_passed)
    with endpoint.cursor(dbname=DB) as cur:
        # On 19, reads of the pages with a prune xid prune them and set their map bits
        for _ in range(2):
            cur.execute("SELECT count(*) FROM t")
        cur.execute("VACUUM (FREEZE) t")


def update_100(endpoint: Endpoint) -> list[int]:
    """Updates 100 rows on all-visible pages; returns their pages"""
    with endpoint.cursor(dbname=DB) as cur:
        cur.execute("SELECT DISTINCT (ctid::text::point)[0]::int FROM t WHERE id % 1000 = 1")
        blocks = sorted(int(r[0]) for r in cur.fetchall())
        cur.execute(
            "SELECT count(*) FROM pg_visibility_map('t') WHERE blkno = ANY(%s) AND all_visible",
            (blocks,),
        )
        visible = cur.fetchone()
        assert visible is not None and visible[0] == len(blocks), (visible, blocks)
        cur.execute("UPDATE t SET v = v || 'u' WHERE id % 1000 = 1")
        assert cur.rowcount == 100
    return blocks


def assert_cleared(endpoint: Endpoint, blocks: list[int]):
    with endpoint.cursor(dbname=DB) as cur:
        cur.execute(
            "SELECT blkno FROM pg_visibility_map('t') WHERE blkno = ANY(%s) AND all_visible",
            (blocks,),
        )
        set_again = cur.fetchall()
        assert set_again == [], f"map bits set on updated pages: {set_again}"


def check_survives(endpoint: Endpoint, expected: tuple[tuple[int, int], bytes], what: str):
    summary, raw = vm_state(endpoint)
    log.info(f"{what}: summary {summary}, expected {expected[0]}")
    assert summary == expected[0], f"{what}: summary {summary}, expected {expected[0]}"
    assert raw == expected[1], f"{what}: the map page differs"
    check_consistent(endpoint)


def update_restart_check(endpoint: Endpoint, what: str):
    """Steps 6 and 7: clear the bits of 100 pages, restart, the bits stay cleared"""
    blocks = update_100(endpoint)
    assert_cleared(endpoint, blocks)
    before = vm_state(endpoint)
    restart(endpoint)
    # The map before any heap read, which on 19 might prune a page and set its bits
    assert_cleared(endpoint, blocks)
    summary, raw = vm_state(endpoint)
    assert summary == before[0], f"{what}: summary {summary} after the update, {before[0]} before"
    assert raw == before[1], f"{what}: the map page differs after the update and restart"
    check_consistent(endpoint)


def start(env: NeonEnv, branch: str = "main") -> Endpoint:
    return env.endpoints.create_start(branch, config_lines=CONFIG)


@pg18_19
def test_vm_after_prune_on_access_restart(neon_simple_env: NeonEnv):
    env = neon_simple_env
    endpoint = start(env)
    prepare(endpoint)
    load_and_vacuum(endpoint)
    expected = vm_state(endpoint)
    assert expected[0][0] > 0, f"no page all-visible after VACUUM: {expected[0]}"

    restart(endpoint)
    check_survives(endpoint, expected, "after the restart")
    update_restart_check(endpoint, "main")


@pg18_19
def test_vm_after_vacuum_branch(neon_simple_env: NeonEnv):
    env = neon_simple_env
    endpoint = start(env)
    prepare(endpoint)
    load_and_vacuum(endpoint)
    expected = vm_state(endpoint)
    assert expected[0][0] > 0, f"no page all-visible after VACUUM: {expected[0]}"

    lsn = wait_for_last_flush_lsn(env, endpoint, env.initial_tenant, env.initial_timeline)
    env.create_branch("after_vacuum", ancestor_branch_name="main", ancestor_start_lsn=lsn)
    branch = start(env, "after_vacuum")
    check_survives(branch, expected, "on the branch")
    update_restart_check(branch, "branch")
    # The parent is untouched by the branch's update
    check_survives(endpoint, expected, "on main, after the branch's update")


@pg18_19
def test_vm_on_replica(neon_simple_env: NeonEnv):
    env = neon_simple_env
    primary = start(env)
    prepare(primary)
    # Started before the VACUUM: the replica replays the records that set the map
    replica = env.endpoints.new_replica_start(origin=primary, endpoint_id="replica")
    load_and_vacuum(primary)
    expected = vm_state(primary)
    assert expected[0][0] > 0, f"no page all-visible after VACUUM: {expected[0]}"

    wait_replica_caughtup(primary, replica)
    check_survives(replica, expected, "on the replica")

    # Bits the primary clears are cleared on the replica too
    blocks = update_100(primary)
    after_update = vm_state(primary)
    wait_replica_caughtup(primary, replica)
    assert_cleared(replica, blocks)
    check_survives(replica, after_update, "on the replica, after the update")


@pg18_19
def test_vm_after_copy_freeze(neon_simple_env: NeonEnv):
    """
    COPY FREEZE into a table made in the same transaction sets the pages all-frozen. On our 19
    the map bits come in an XLOG_HEAP2_PRUNE_VACUUM_SCAN record with the map page as block 1. They
    must survive a restart, a branch made after the COPY, and reach a caught-up replica.
    """
    env = neon_simple_env
    primary = start(env)
    prepare(primary)
    replica = env.endpoints.new_replica_start(origin=primary, endpoint_id="replica")

    with primary.cursor(dbname=DB, autocommit=False) as cur:
        cur.execute("CREATE TABLE t (id int, v text)")
        data = io.StringIO("".join(f"{i}\t{'x' * 20}\n" for i in range(1, ROWS + 1)))
        cur.copy_expert("COPY t FROM STDIN WITH (FREEZE)", data)
        cur.connection.commit()
    expected = vm_state(primary)
    nblocks = int(primary.safe_psql("SELECT pg_relation_size('t') / 8192", dbname=DB)[0][0])
    log.info(f"COPY FREEZE: {nblocks} pages, map {expected[0]}")
    assert expected[0][1] > 0, f"no page all-frozen after COPY FREEZE: {expected[0]}"
    check_consistent(primary, index_only=False)

    # (c) a caught-up replica
    wait_replica_caughtup(primary, replica)
    summary, raw = vm_state(replica)
    assert summary == expected[0], f"replica: summary {summary}, expected {expected[0]}"
    assert raw == expected[1], "replica: the map page differs"
    check_consistent(replica, index_only=False)

    # (b) a branch made after the COPY
    lsn = wait_for_last_flush_lsn(env, primary, env.initial_tenant, env.initial_timeline)
    env.create_branch("after_copy", ancestor_branch_name="main", ancestor_start_lsn=lsn)
    branch = start(env, "after_copy")
    summary, raw = vm_state(branch)
    assert summary == expected[0], f"branch: summary {summary}, expected {expected[0]}"
    assert raw == expected[1], "branch: the map page differs"
    check_consistent(branch, index_only=False)

    # (a) a restart
    replica.stop()
    restart(primary)
    summary, raw = vm_state(primary)
    assert summary == expected[0], f"restart: summary {summary}, expected {expected[0]}"
    assert raw == expected[1], "restart: the map page differs"
    check_consistent(primary, index_only=False)


@pg18_19
def test_update_new_page_prune_mark(neon_simple_env: NeonEnv, pg_version: PgVersion):
    """
    On 19 an update that puts the new tuple on another page marks that page prunable too (heap
    update, and its redo). A new page the pageserver rebuilds from Neon's update record (redone by
    neon_rmgr) must carry the mark; on 18 it carries none.
    """
    env = neon_simple_env
    endpoint = start(env)
    prepare(endpoint)
    with endpoint.cursor(dbname=DB) as cur:
        cur.execute("CREATE TABLE u (id int, v text) WITH (fillfactor = 100)")
        cur.execute("ALTER TABLE u ALTER v SET STORAGE PLAIN")
        # 7 rows of ~1 kB a page: about 900 bytes free on each of the 10 pages
        cur.execute("INSERT INTO u SELECT g, repeat('x', 1000) FROM generate_series(1, 70) g")
        nblocks = int(query_scalar(cur, "SELECT pg_relation_size('u') / 8192"))
        assert nblocks == 10, nblocks
    with endpoint.cursor(dbname=DB, autocommit=False) as cur:
        # A 4 kB row fits on no page: a non-HOT update to a new page
        cur.execute(
            "UPDATE u SET v = repeat('y', 4000) WHERE id = 1 RETURNING (ctid::text::point)[0]::int"
        )
        row = cur.fetchone()
        assert row is not None
        new_block = int(row[0])
        xid = int(query_scalar(cur, "SELECT txid_current()"))
        cur.connection.commit()
    assert new_block == nblocks, f"the new tuple went to page {new_block}, not a new page"

    restart(endpoint)
    with endpoint.cursor(dbname=DB) as cur:
        # get_raw_page reads the page without pruning it
        cur.execute(
            f"SELECT prune_xid::text::bigint FROM page_header(get_raw_page('u', {new_block}))"
        )
        row = cur.fetchone()
        assert row is not None
        prune_xid = int(row[0])
    log.info(f"new page {new_block}: prune_xid {prune_xid}, updating xid {xid}")
    if pg_version >= PgVersion.V19:
        assert prune_xid == xid, f"the rebuilt new page's prune xid is {prune_xid}, not {xid}"
    else:
        assert prune_xid == 0, f"on 18 the new page carries no prune xid, found {prune_xid}"
    check_consistent(endpoint, table="u", index_only=False)
