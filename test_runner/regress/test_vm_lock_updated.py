from __future__ import annotations

import os
from contextlib import closing
from typing import TYPE_CHECKING

from fixtures.log_helper import log
from fixtures.utils import query_scalar, subprocess_capture

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.neon_fixtures import NeonEnvBuilder, PgBin


def blkno(cur, row_id: int) -> int:
    cur.execute(f"SELECT (ctid::text::point)[0]::int FROM vmtest WHERE id = {row_id}")
    return int(cur.fetchall()[0][0])


def test_vm_lock_updated(neon_env_builder: NeonEnvBuilder, pg_bin: PgBin, test_output_dir: Path):
    """
    Row locks on all-frozen pages, one of them on a row with an update chain:
    FOR KEY SHARE on a row that a concurrent no-key UPDATE is changing locks the
    old version and follows the chain to the new one (XLOG_HEAP2_LOCK_UPDATED);
    FOR UPDATE on a row of an all-frozen page writes XLOG_HEAP_LOCK, which
    clears the page's all-frozen bit. The pageserver replays both records into
    the visibility map (neon_rmgr / walredo). After a restart, every VM page
    comes from the pageserver: pg_visibility must find no page marked
    all-frozen or all-visible that is not, and the locked rows' pages must not
    be marked all-frozen.
    """
    env = neon_env_builder.init_start()
    endpoint = env.endpoints.create_start("main", config_lines=["autovacuum=off"])

    # a dedicated database: compute_ctl's activity monitor queries 'postgres'
    # and could hold back the xmin horizon of VACUUM FREEZE
    endpoint.safe_psql("CREATE DATABASE vmdb")
    conn = endpoint.connect(dbname="vmdb")
    cur = conn.cursor()
    for ext in ("neon_test_utils", "pageinspect", "pg_visibility"):
        cur.execute(f"CREATE EXTENSION {ext}")

    cur.execute("CREATE TABLE vmtest (id int PRIMARY KEY, v int) WITH (autovacuum_enabled = off)")
    cur.execute("INSERT INTO vmtest SELECT g, 0 FROM generate_series(1, 20000) g")
    cur.execute("VACUUM (FREEZE, DISABLE_PAGE_SKIPPING) vmtest")
    nblocks = int(query_scalar(cur, "SELECT pg_relation_size('vmtest') / 8192"))
    frozen = int(query_scalar(cur, "SELECT all_frozen FROM pg_visibility_map_summary('vmtest')"))
    assert frozen == nblocks, f"VACUUM FREEZE froze {frozen} of {nblocks} pages"

    start_lsn = query_scalar(cur, "SELECT pg_current_wal_insert_lsn()")
    chain_blk = blkno(cur, 100)
    lock_blk = blkno(cur, 15000)
    assert chain_blk != lock_blk

    upd = endpoint.connect(dbname="vmdb")
    upd.autocommit = False
    keyshare = endpoint.connect(dbname="vmdb")
    keyshare.autocommit = False
    locker = endpoint.connect(dbname="vmdb")
    locker.autocommit = False
    with closing(upd), closing(keyshare), closing(locker):
        # a no-key update: the new version goes to another page (the old one is full)
        upd.cursor().execute("UPDATE vmtest SET v = 1 WHERE id = 100")
        # compatible with the no-key update: locks the old version and follows
        # the update chain to the new one
        keyshare.cursor().execute("SELECT * FROM vmtest WHERE id = 100 FOR KEY SHARE")
        # a plain row lock on another all-frozen page
        locker.cursor().execute("SELECT * FROM vmtest WHERE id = 15000 FOR UPDATE")
        upd.commit()
        keyshare.commit()
        locker.commit()

    end_lsn = query_scalar(cur, "SELECT pg_current_wal_flush_lsn()")
    # the records written, from the compute's own WAL
    assert endpoint.pgdata_dir
    out, _, _ = subprocess_capture(
        test_output_dir,
        [
            os.path.join(pg_bin.pg_bin_path, "pg_waldump"),
            "-p",
            os.path.join(endpoint.pgdata_dir, "pg_wal"),
            "-s",
            str(start_lsn),
            "-e",
            str(end_lsn),
        ],
    )
    with open(f"{out}.stdout") as f:
        dump = f.read()
    lines = dump.splitlines()
    lock_updated = sum("rmgr: Heap2" in ln and "desc: LOCK_UPDATED" in ln for ln in lines)
    # Neon computes write heap locks as RM_NEON records (neon_xlog.h); flags
    # 0x01 is XLH_LOCK_ALL_FROZEN_CLEARED
    lock_frozen_cleared = sum(
        "desc: LOCK " in ln and "flags: 0x01" in ln and ("rmgr: neon" in ln or "rmgr: Heap " in ln)
        for ln in lines
    )
    log.info(f"LOCK_UPDATED records {lock_updated}, LOCK clearing all-frozen {lock_frozen_cleared}")
    assert lock_updated >= 1, "no XLOG_HEAP2_LOCK_UPDATED record"
    if any("rmgr: custom134" in ln for ln in lines):
        # a pg_waldump that cannot describe RM_NEON records (17 and older):
        # check only that a record of it touches the locked row's page
        assert any("rmgr: custom134" in ln and f"blk {lock_blk}" in ln for ln in lines), (
            f"no neon record on block {lock_blk}"
        )
    else:
        assert lock_frozen_cleared >= 1, "no heap LOCK record clearing an all-frozen bit"

    new_blk = blkno(cur, 100)
    log.info(f"blocks: chain old {chain_blk} new {new_blk}, locked {lock_blk}, of {nblocks}")

    # the VM pages in the compute's cache and as the pageserver reconstructs
    # them agree (past the page header: the LSN and checksum may differ)
    nvm = int(query_scalar(cur, "SELECT pg_relation_size('vmtest', 'vm') / 8192"))
    for vmblk in range(nvm):
        cur.execute(f"SELECT get_raw_page('vmtest', 'vm', {vmblk})")
        in_cache = cur.fetchall()[0][0][24:].hex()
        cur.execute(
            f"SELECT get_raw_page_at_lsn('vmtest', 'vm', {vmblk}, pg_current_wal_insert_lsn(), NULL)"
        )
        at_pageserver = cur.fetchall()[0][0][24:].hex()
        assert in_cache == at_pageserver, f"VM block {vmblk} differs"
    conn.close()

    # restart: the VM now comes from the pageserver
    endpoint.stop()
    endpoint.start()
    with endpoint.cursor(dbname="vmdb") as cur:
        cur.execute("SELECT count(*) FROM pg_check_frozen('vmtest')")
        assert cur.fetchall()[0][0] == 0, "tuples not frozen on pages marked all-frozen"
        cur.execute("SELECT count(*) FROM pg_check_visible('vmtest')")
        assert cur.fetchall()[0][0] == 0, "tuples not visible on pages marked all-visible"
        for blk in {chain_blk, new_blk, lock_blk}:
            cur.execute(f"SELECT all_visible, all_frozen FROM pg_visibility_map('vmtest', {blk})")
            all_visible, all_frozen = cur.fetchall()[0]
            log.info(f"block {blk}: all_visible {all_visible}, all_frozen {all_frozen}")
            assert not all_frozen, f"block {blk} holds a locked row but is marked all-frozen"
        cur.execute("SELECT v FROM vmtest WHERE id = 100")
        assert cur.fetchall()[0][0] == 1
        # freeze again, restart again: the bits come back and stay consistent
        cur.execute("VACUUM (FREEZE, DISABLE_PAGE_SKIPPING) vmtest")
    endpoint.stop()
    endpoint.start()
    with endpoint.cursor(dbname="vmdb") as cur:
        cur.execute("SELECT count(*) FROM pg_check_frozen('vmtest')")
        assert cur.fetchall()[0][0] == 0
        cur.execute("SELECT count(*) FROM pg_check_visible('vmtest')")
        assert cur.fetchall()[0][0] == 0
