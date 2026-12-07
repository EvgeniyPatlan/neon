from __future__ import annotations

from typing import TYPE_CHECKING

from fixtures.log_helper import log
from fixtures.neon_fixtures import wait_replica_caughtup

if TYPE_CHECKING:
    from fixtures.neon_fixtures import Endpoint, NeonEnv

ROWS = 200_000


def check(endpoint: Endpoint, expected: int, where: str):
    rows = endpoint.safe_psql("SELECT count(*), sum(v), count(DISTINCT id) FROM lw")
    log.info(f"{where}: {rows[0]}")
    assert rows[0] == (ROWS, expected, ROWS), f"{where}: {rows[0]} != ({ROWS}, {expected}, {ROWS})"


def test_lwlsn_eviction(neon_simple_env: NeonEnv):
    """
    The last-written-LSN cache at its smallest size, with few shared buffers
    and the fixture's 1MB local file cache (if any): dirty pages are evicted all the time, their
    last-written LSNs fall out of the cache into the relation-wide and global
    entries, and every read must still get the newest page version from the
    pageserver. Read back on the primary, a replica and after a restart.
    """
    env = neon_simple_env
    config = [
        "neon.last_written_lsn_cache_size=1024",
        "shared_buffers=1MB",
        "autovacuum=off",
    ]
    primary = env.endpoints.create_start("main", endpoint_id="primary", config_lines=config)
    replica = env.endpoints.new_replica_start(
        origin=primary, endpoint_id="replica", config_lines=config
    )

    primary.safe_psql_many(
        [
            "CREATE TABLE lw (id int, v int, pad text) WITH (fillfactor = 50, autovacuum_enabled = off)",
            f"INSERT INTO lw SELECT g, 0, repeat('x', 100) FROM generate_series(1, {ROWS}) g",
        ]
    )
    expected = 0
    for rnd in range(3):
        # update every row, a slice at a time, so each page is dirtied, evicted and read again
        for lo in range(0, ROWS, 50_000):
            primary.safe_psql(f"UPDATE lw SET v = v + 1 WHERE id > {lo} AND id <= {lo + 50_000}")
        expected += ROWS
        check(primary, expected, f"primary, round {rnd}")
        # extend the relation and truncate it back, so its size moves under the cache too
        primary.safe_psql("INSERT INTO lw SELECT -g, 0, '' FROM generate_series(1, 10000) g")
        primary.safe_psql("DELETE FROM lw WHERE id < 0")
        primary.safe_psql("VACUUM lw")
        check(primary, expected, f"primary after vacuum, round {rnd}")

    wait_replica_caughtup(primary, replica)
    check(replica, expected, "replica")

    replica.stop()
    primary.stop()
    primary.start()
    check(primary, expected, "primary after restart")
