"""
Cassandra smoke test, driven from Airflow.

Checks: connection, cluster health, schema creation, insert/read, update,
delete, TTL expiry, cleanup. Uses a temporary keyspace only.

Requires on the Airflow workers: cassandra-driver
(installed with apache-airflow-providers-apache-cassandra).

Airflow connection "cassandra_default": Host (comma-separated for several),
Port (9042), Login and Password (if authentication is enabled).
"""
import os
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timedelta

try:  # Airflow 3
    from airflow.sdk import dag, task
    from airflow.sdk import BaseHook
except ImportError:  # Airflow 2.7+
    from airflow.decorators import dag, task
    from airflow.hooks.base import BaseHook

CONN_ID = "cassandra_default"
KEYSPACE = "airflow_smoke_test"
TABLE = f"{KEYSPACE}.checks"
REPLICATION = int(os.getenv("CASSANDRA_RF", "3"))  # must not exceed nodes per DC


@contextmanager
def cassandra_session():
    from cassandra import ConsistencyLevel
    from cassandra.auth import PlainTextAuthProvider
    from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile

    conn = BaseHook.get_connection(CONN_ID)
    auth = PlainTextAuthProvider(conn.login, conn.password) if conn.login else None
    cluster = Cluster(
        contact_points=[h.strip() for h in conn.host.split(",")],
        port=conn.port or 9042,
        auth_provider=auth,
        execution_profiles={
            EXEC_PROFILE_DEFAULT: ExecutionProfile(
                consistency_level=ConsistencyLevel.LOCAL_QUORUM, request_timeout=30
            )
        },
    )
    try:
        yield cluster.connect()
    finally:
        cluster.shutdown()


@dag(
    dag_id="cassandra_smoke_test",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["cassandra", "smoke-test"],
)
def cassandra_smoke_test():

    @task
    def check_cluster():
        with cassandra_session() as s:
            local = s.execute(
                "SELECT cluster_name, release_version, data_center, schema_version FROM system.local"
            ).one()
            peers = list(s.execute("SELECT peer, schema_version FROM system.peers"))
            print(local, f"nodes={len(peers) + 1}")
            down = [h.address for h in s.cluster.metadata.all_hosts() if h.is_up is False]
            assert not down, f"Nodes down: {down}"
            versions = {local.schema_version, *(p.schema_version for p in peers)}
            assert len(versions) == 1, f"Schema disagreement: {versions}"

    @task
    def create_schema():
        with cassandra_session() as s:
            dc = s.execute("SELECT data_center FROM system.local").one().data_center
            s.execute(
                f"CREATE KEYSPACE IF NOT EXISTS {KEYSPACE} WITH replication = "
                f"{{'class': 'NetworkTopologyStrategy', '{dc}': {REPLICATION}}}"
            )
            s.execute(f"CREATE TABLE IF NOT EXISTS {TABLE} (id uuid PRIMARY KEY, value text)")

    @task
    def test_crud():
        key = uuid.uuid4()
        with cassandra_session() as s:
            def read():
                return s.execute(f"SELECT value FROM {TABLE} WHERE id = %s", (key,)).one()

            s.execute(f"INSERT INTO {TABLE} (id, value) VALUES (%s, %s)", (key, "created"))
            assert read().value == "created", "insert/read failed"
            s.execute(f"UPDATE {TABLE} SET value = %s WHERE id = %s", ("updated", key))
            assert read().value == "updated", "update failed"
            s.execute(f"DELETE FROM {TABLE} WHERE id = %s", (key,))
            assert read() is None, "delete failed"

    @task
    def test_ttl():
        key = uuid.uuid4()
        query = f"SELECT id FROM {TABLE} WHERE id = %s"
        with cassandra_session() as s:
            s.execute(f"INSERT INTO {TABLE} (id, value) VALUES (%s, 'temp') USING TTL 5", (key,))
            assert s.execute(query, (key,)).one(), "row missing before expiry"
            time.sleep(8)
            assert s.execute(query, (key,)).one() is None, "TTL did not expire the row"

    @task
    def cleanup():
        with cassandra_session() as s:
            s.execute(f"DROP KEYSPACE IF EXISTS {KEYSPACE}", timeout=60)

    schema = create_schema()
    tests = [test_crud(), test_ttl()]
    check_cluster() >> schema >> tests
    tests >> cleanup().as_teardown()


cassandra_smoke_test()
