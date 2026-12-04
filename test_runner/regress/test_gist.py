from __future__ import annotations

import threading
import time
from typing import TYPE_CHECKING

import pytest
from fixtures.log_helper import log

if TYPE_CHECKING:
    from fixtures.neon_fixtures import NeonEnv


#
# Test unlogged build for GIST index
#
def test_gist(neon_simple_env: NeonEnv):
    env = neon_simple_env
    endpoint = env.endpoints.create_start("main")
    con = endpoint.connect()
    cur = con.cursor()
    iterations = 100

    for _ in range(iterations):
        cur.execute(
            "CREATE TABLE pvactst (i INT, a INT[], p POINT) with (autovacuum_enabled = off)"
        )
        cur.execute(
            "INSERT INTO pvactst SELECT i, array[1,2,3], point(i, i+1) FROM generate_series(1,1000) i"
        )
        cur.execute("CREATE INDEX gist_pvactst ON pvactst USING gist (p)")
        cur.execute("VACUUM pvactst")
        cur.execute("DROP TABLE pvactst")


#
# GiST, SP-GiST and GIN indexes are built with an "unlogged build": in phase 1,
# the building backend writes the index pages to a local file, without WAL and
# with a zero LSN. Another process that flushes one of those pages, here the
# checkpointer, must write it to the local file too. Since v18, FlushBuffer()
# opens the relation with the buffer's (permanent) persistence instead of an
# unknown one, so neon_writev() has to recognize the relation by its local file,
# or the checkpointer PANICs on the page's zero LSN.
#
@pytest.mark.parametrize(
    "index_def, query",
    [
        ("USING spgist (p)", "p <@ box '((10,10),(20,20))'"),
        # box_ops has no sortsupport, so this is a buffered, not a sorted, build
        ("USING gist (box(p, p))", "box(p, p) && box '((10,10),(20,20))'"),
        ("USING gin (a)", "a @> array[42, 0]"),
    ],
)
def test_unlogged_build_concurrent_checkpoint(neon_simple_env: NeonEnv, index_def: str, query: str):
    env = neon_simple_env
    endpoint = env.endpoints.create_start(
        "main", config_lines=["shared_buffers=256MB", "maintenance_work_mem=64MB"]
    )
    endpoint.safe_psql(
        "CREATE TABLE pts WITH (autovacuum_enabled = off) AS "
        "SELECT point(i % 1000, i / 1000) p, array[i % 100, i % 7] a "
        "FROM generate_series(1, 600000) i"
    )
    expected = endpoint.safe_psql(f"SELECT count(*) FROM pts WHERE {query}")
    assert expected[0][0] > 0

    build_errors: list[BaseException] = []
    done = threading.Event()

    def build():
        try:
            endpoint.safe_psql(f"CREATE INDEX pts_idx ON pts {index_def}")
        except BaseException as e:
            build_errors.append(e)
        finally:
            done.set()

    builder = threading.Thread(target=build)
    builder.start()
    checkpoints = 0
    with endpoint.cursor() as cur:
        while not done.is_set():
            cur.execute("CHECKPOINT")
            checkpoints += 1
            time.sleep(0.02)
    builder.join()
    log.info(f"{checkpoints} checkpoints during the build {index_def}")
    assert not build_errors, build_errors
    assert checkpoints > 1

    def check():
        with endpoint.cursor() as cur:
            cur.execute("SET enable_seqscan = off")
            cur.execute("SET enable_bitmapscan = on")
            cur.execute(f"EXPLAIN SELECT count(*) FROM pts WHERE {query}")
            plan = "\n".join(r[0] for r in cur.fetchall())
            assert "pts_idx" in plan, plan
            cur.execute(f"SELECT count(*) FROM pts WHERE {query}")
            assert cur.fetchall() == expected

    check()
    # Read the index back from the pageserver
    endpoint.stop()
    endpoint.start()
    check()
