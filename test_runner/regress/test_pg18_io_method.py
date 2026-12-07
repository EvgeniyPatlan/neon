"""
Postgres 18 and 19: Neon only works with io_method=sync.

Neon's smgr completes reads synchronously in smgr_startreadv() over the
backend's own pageserver connection, so it can't hand them to IO workers or
io_uring. The neon extension refuses to start with any other io_method, and
compute_ctl always writes io_method=sync into the postgresql.conf it generates
for a v18 or v19 compute, overriding the spec.
"""

from __future__ import annotations

import subprocess
from typing import TYPE_CHECKING

import pytest
from fixtures.neon_fixtures import PgBin, VanillaPostgres
from fixtures.pg_version import PgVersion
from fixtures.utils import run_only_on_postgres

if TYPE_CHECKING:
    from pathlib import Path

    from fixtures.neon_fixtures import NeonEnv
    from fixtures.port_distributor import PortDistributor

pytestmark = run_only_on_postgres(
    [PgVersion.V18, PgVersion.V19], "io_method exists since Postgres 18"
)


def test_io_method_worker_refused(
    test_output_dir: Path,
    port_distributor: PortDistributor,
    pg_distrib_dir: Path,
    pg_version: PgVersion,
):
    """
    A Postgres 18 or 19 server that preloads neon with io_method=worker must not
    start, and must say why.

    This starts postgres directly: an endpoint started through compute_ctl
    can't get io_method=worker, because compute_ctl overrides it (see
    test_endpoint_io_method_forced_sync).
    """
    pg_bin = PgBin(test_output_dir, pg_distrib_dir, pg_version)
    pg = VanillaPostgres(test_output_dir / "pgdata-io-method", pg_bin, port_distributor.get_port())
    pg.configure(["shared_preload_libraries = 'neon'", "io_method = 'worker'"])

    log_path = test_output_dir / "io_method_worker.log"
    with pytest.raises(subprocess.CalledProcessError):
        pg.start(log_path=str(log_path))
    pg.running = False

    log = log_path.read_text()
    assert "FATAL:  neon requires io_method=sync" in log
    assert 'io_method is set to "worker"' in log


def test_endpoint_io_method_forced_sync(neon_simple_env: NeonEnv):
    """
    compute_ctl overrides io_method=worker from the spec with sync, and the
    compute works: data survives a restart, read back through the pageserver.
    """
    env = neon_simple_env
    endpoint = env.endpoints.create_start("main", config_lines=["io_method = 'worker'"])

    assert endpoint.safe_psql("SHOW io_method")[0][0] == "sync"

    endpoint.safe_psql("CREATE TABLE t AS SELECT generate_series(1, 100000) AS x")
    endpoint.safe_psql("CHECKPOINT")
    endpoint.stop()
    endpoint.start()

    assert endpoint.safe_psql("SHOW io_method")[0][0] == "sync"
    assert endpoint.safe_psql("SELECT count(*), sum(x) FROM t")[0] == (100000, 5000050000)
