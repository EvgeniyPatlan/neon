from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from fixtures.neon_fixtures import (
        NeonEnvBuilder,
    )

from fixtures.neon_fixtures import wait_for_last_flush_lsn


def test_pageserver_reldir_v2(
    neon_env_builder: NeonEnvBuilder,
):
    env = neon_env_builder.init_start(
        initial_tenant_conf={
            "rel_size_v2_enabled": "false",
        }
    )

    endpoint = env.endpoints.create_start("main")
    # Create a relation in v1
    endpoint.safe_psql("CREATE TABLE foo1 (id INTEGER PRIMARY KEY, val text)")
    endpoint.safe_psql("CREATE TABLE foo2 (id INTEGER PRIMARY KEY, val text)")

    assert (
        env.pageserver.http_client().timeline_detail(env.initial_tenant, env.initial_timeline)[
            "rel_size_migration"
        ]
        == "legacy"
    )

    # Ensure the pageserver accepts the table creation SQLs before the migration. In theory, we can also do
    # a "wait_flush_lsn" here, but it's easier to just do a restart.
    env.pageserver.restart()

    # Switch to v2
    env.pageserver.http_client().update_tenant_config(
        env.initial_tenant,
        {
            "rel_size_v2_enabled": True,
        },
    )

    assert (
        env.pageserver.http_client().timeline_detail(env.initial_tenant, env.initial_timeline)[
            "rel_size_migration"
        ]
        == "legacy"
    )

    # Check if both relations are still accessible
    endpoint.safe_psql("SELECT * FROM foo1")
    endpoint.safe_psql("SELECT * FROM foo2")

    # Restart the endpoint
    endpoint.stop()
    endpoint.start()

    # Check if both relations are still accessible again after restart
    endpoint.safe_psql("SELECT * FROM foo1")
    endpoint.safe_psql("SELECT * FROM foo2")

    # Create a relation in v2
    endpoint.safe_psql("CREATE TABLE foo3 (id INTEGER PRIMARY KEY, val text)")
    endpoint.safe_psql("CREATE TABLE foo4 (id INTEGER PRIMARY KEY, val text)")
    # Delete a relation in v1
    endpoint.safe_psql("DROP TABLE foo1")
    # wait pageserver to apply the LSN
    wait_for_last_flush_lsn(env, endpoint, env.initial_tenant, env.initial_timeline)

    # Check if both relations are still accessible
    endpoint.safe_psql("SELECT * FROM foo2")
    endpoint.safe_psql("SELECT * FROM foo3")
    endpoint.safe_psql("SELECT * FROM foo4")

    # Restart the endpoint
    endpoint.stop()
    # This will acquire a basebackup, which lists all relations.
    endpoint.start()

    # Check if both relations are still accessible after restart
    endpoint.safe_psql("DROP TABLE IF EXISTS foo1")
    endpoint.safe_psql("SELECT * FROM foo2")
    endpoint.safe_psql("SELECT * FROM foo3")
    endpoint.safe_psql("SELECT * FROM foo4")
    endpoint.safe_psql("DROP TABLE foo3")
    # wait pageserver to apply the LSN
    wait_for_last_flush_lsn(env, endpoint, env.initial_tenant, env.initial_timeline)

    # Restart the endpoint again
    endpoint.stop()
    endpoint.start()

    # Check if relations are still accessible
    endpoint.safe_psql("DROP TABLE IF EXISTS foo1")
    endpoint.safe_psql("SELECT * FROM foo2")
    endpoint.safe_psql("DROP TABLE IF EXISTS foo3")
    endpoint.safe_psql("SELECT * FROM foo4")

    # Set the config to false to emulate the case where the config is not persisted when the tenant gets detached/attached.
    env.pageserver.http_client().update_tenant_config(
        env.initial_tenant,
        {
            "rel_size_v2_enabled": False,
        },
    )

    endpoint.stop()
    endpoint.start()

    # Check if the relation is still accessible
    endpoint.safe_psql("SELECT * FROM foo2")
    endpoint.safe_psql("SELECT * FROM foo4")

    env.pageserver.restart()

    assert (
        env.pageserver.http_client().timeline_detail(env.initial_tenant, env.initial_timeline)[
            "rel_size_migration"
        ]
        == "migrating"
    )

    assert (
        env.pageserver.http_client().timeline_detail(env.initial_tenant, env.initial_timeline)[
            "rel_size_migrated_at"
        ]
        is not None
    )


#
# ALTER DATABASE ... SET TABLESPACE moves a database away and back with the same
# relfilenumbers: the pageserver drops the database directory at the old place and
# creates it, with the same relations, at the new one. With rel_size_v2, the dropped
# database's relations must be marked removed too, or creating them again when the
# database moves back finds them still there: an ingest error once the timeline has
# migrated, a warning and stale entries while migrating.
#
def test_pageserver_reldir_v2_database_moved_back(neon_env_builder: NeonEnvBuilder):
    env = neon_env_builder.init_start(initial_tenant_conf={"rel_size_v2_enabled": "true"})
    # Neon refuses CREATE TABLESPACE outside its regression test mode
    endpoint = env.endpoints.create_start("main", config_lines=["neon.regress_test_mode = true"])
    endpoint.safe_psql_many(
        [
            "SET allow_in_place_tablespaces = on",
            "CREATE TABLESPACE ts LOCATION ''",
            "CREATE DATABASE movedb",
        ]
    )
    endpoint.safe_psql_many(
        [
            "CREATE TABLE t (id int PRIMARY KEY, v text)",
            "INSERT INTO t SELECT g, g::text FROM generate_series(1, 1000) g",
        ],
        dbname="movedb",
    )
    # The first relation creation with rel_size_v2 enabled starts the migration
    wait_for_last_flush_lsn(env, endpoint, env.initial_tenant, env.initial_timeline)
    ps_http = env.pageserver.http_client()
    assert (
        ps_http.timeline_detail(env.initial_tenant, env.initial_timeline)["rel_size_migration"]
        != "legacy"
    )
    for spc in ["ts", "pg_default", "ts", "pg_default"]:
        endpoint.safe_psql(f"ALTER DATABASE movedb SET TABLESPACE {spc}")
    endpoint.safe_psql("INSERT INTO t VALUES (1001, 'x')", dbname="movedb")
    wait_for_last_flush_lsn(env, endpoint, env.initial_tenant, env.initial_timeline)

    # Read everything back from the pageserver
    endpoint.stop()
    endpoint.start()
    assert endpoint.safe_psql("SELECT count(*), sum(id) FROM t", dbname="movedb") == [
        (1001, 501501)
    ]
    assert env.pageserver.log_contains("error writing rel_size_v2 keyspace") is None
    assert env.pageserver.log_contains("error dropping rels of a dropped database") is None
