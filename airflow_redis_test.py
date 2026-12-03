
"""
Redis Sentinel End-to-End Validation from Airflow.

Workflow:
1. Read redis_data_platform Airflow connection.
2. Discover Sentinel master dynamically.
3. Verify master connectivity.
4. SET a unique test key with a TTL.
5. GET and verify the stored value.
6. DELETE the key and verify it no longer exists.

Airflow connection:
    redis_data_platform

Expected connection:
    Host: redis-sentinel.data-platform.svc.cluster.local
    Port: 26379

Expected Sentinel master:
    mymaster (discovered dynamically by default)
"""

from __future__ import annotations

import hashlib
import logging
from urllib.parse import urlsplit

import pendulum
import redis

from redis.sentinel import Sentinel

from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from airflow.operators.python import get_current_context


DAG_ID = "redis_airflow_end_to_end_validation"
CONNECTION_ID = "redis_data_platform"

DEFAULT_SENTINEL_MASTER = "mymaster"

SOCKET_TIMEOUT = 10
TEST_KEY_TTL = 300


# ---------------------------------------------------------------------
# Connection and Sentinel helpers
# ---------------------------------------------------------------------


def get_redis_configuration():
    conn = BaseHook.get_connection(CONNECTION_ID)

    raw_host = (conn.host or "").strip()

    if not raw_host:
        raise ValueError(
            f"Airflow connection '{CONNECTION_ID}' has no host"
        )

    if "://" in raw_host:
        parsed = urlsplit(raw_host)
        host = parsed.hostname
        port = conn.port or parsed.port or 26379
    else:
        host = raw_host
        port = conn.port or 26379

    extras = conn.extra_dejson or {}

    # Redis master authentication.
    master_auth = {}

    if conn.login:
        master_auth["username"] = conn.login

    if conn.password:
        master_auth["password"] = conn.password

    # Sentinel is unauthenticated in the current deployment.
    # Only configure Sentinel authentication if explicitly
    # supplied through separate Extra JSON credentials.
    sentinel_auth = {}

    if extras.get("sentinel_username"):
        sentinel_auth["username"] = extras["sentinel_username"]

    if extras.get("sentinel_password"):
        sentinel_auth["password"] = extras["sentinel_password"]

    common_options = {
        "decode_responses": True,
        "socket_timeout": int(
            extras.get("socket_timeout", SOCKET_TIMEOUT)
        ),
        "socket_connect_timeout": int(
            extras.get("socket_connect_timeout", SOCKET_TIMEOUT)
        ),
    }

    if extras.get("ssl"):
        common_options["ssl"] = True

    return {
        "host": host,
        "port": int(port),
        "master_name": extras.get(
            "master_name",
            extras.get(
                "sentinel_master_name",
                DEFAULT_SENTINEL_MASTER,
            ),
        ),
        "master_auth": master_auth,
        "sentinel_auth": sentinel_auth,
        "common_options": common_options,
    }



def create_sentinel_client(config):
    sentinel_kwargs = {
        **config["common_options"],
        **config["sentinel_auth"],
    }

    sentinel = Sentinel(
        [
            (
                config["host"],
                config["port"],
            )
        ],
        sentinel_kwargs=sentinel_kwargs,
        **config["common_options"],
    )

    return sentinel



def discover_master_name(sentinel, configured_name):
    """
    Query SENTINEL MASTERS and normalize Redis-py response formats.

    Handles:
      - Dictionary responses
      - Alternating key/value list responses
    """

    master_records = sentinel.sentinels[0].execute_command(
        "SENTINEL",
        "MASTERS",
    )

    if not master_records:
        raise RuntimeError(
            "Sentinel returned no monitored masters"
        )

    discovered_names = []

    for record in master_records:

        if isinstance(record, dict):
            normalized = record

        elif isinstance(record, (list, tuple)):
            if len(record) % 2 != 0:
                raise RuntimeError(
                    f"Unexpected Sentinel master record: {record}"
                )

            normalized = {
                str(record[i]): record[i + 1]
                for i in range(0, len(record), 2)
            }

        else:
            raise RuntimeError(
                f"Unsupported Sentinel response format: "
                f"{type(record).__name__}"
            )

        master_name = normalized.get("name")

        if master_name:
            discovered_names.append(
                str(master_name)
            )

    logging.info(
        "Sentinel monitored masters: %s",
        discovered_names,
    )

    if configured_name:
        if configured_name not in discovered_names:
            raise RuntimeError(
                f"Configured master '{configured_name}' "
                f"was not found. Discovered: {discovered_names}"
            )

        return configured_name

    if len(discovered_names) != 1:
        raise RuntimeError(
            "Cannot select Redis master automatically. "
            f"Discovered masters: {discovered_names}"
        )

    return discovered_names[0]



def get_redis_master_client(sentinel, config, master_name):
    """
    Obtain a Sentinel-aware Redis master client.
    """

    master_options = {
        **config["common_options"],
        **config["master_auth"],
    }

    return sentinel.master_for(
        master_name,
        **master_options,
    )


# ---------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------

@dag(
    dag_id=DAG_ID,
    description="Redis Sentinel SET/GET/DELETE end-to-end validation",
    start_date=pendulum.datetime(2026, 12, 3, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=[
        "data-platform",
        "redis",
        "sentinel",
        "integration-validation",
    ],
)
def redis_airflow_end_to_end_validation():

    # -------------------------------------------------------------
    # Task 1: Sentinel discovery and master connectivity
    # -------------------------------------------------------------

    @task
    def check_redis_sentinel():

        config = get_redis_configuration()

        logging.info(
            "Connecting to Redis Sentinel: %s:%s",
            config["host"],
            config["port"],
        )

        sentinel = create_sentinel_client(config)

        # Confirm Sentinel responds to PING.
        sentinel_ping = sentinel.sentinels[0].ping()

        if not sentinel_ping:
            raise RuntimeError(
                "Redis Sentinel PING failed"
            )

        logging.info("Redis Sentinel PING: PASS")

        # Discover master name dynamically.
        master_name = discover_master_name(
            sentinel,
            config["master_name"],
        )

        logging.info(
            "Discovered Sentinel master name: %s",
            master_name,
        )

        # Discover actual current master address.
        master_address = sentinel.discover_master(
            master_name
        )

        logging.info(
            "Current Redis master: %s:%s",
            master_address[0],
            master_address[1],
        )

        # Connect using Sentinel-aware client.
        master_client = get_redis_master_client(
            sentinel,
            config,
            master_name,
        )

        if not master_client.ping():
            raise RuntimeError(
                "Redis master PING failed"
            )

        logging.info(
            "Redis master PING: PASS"
        )

        # Confirm the connected endpoint reports master role.
        role_response = master_client.execute_command(
            "ROLE"
        )

        logging.info(
            "Redis ROLE response: %s",
            role_response,
        )

        if not role_response:
            raise RuntimeError(
                "Redis ROLE response was empty"
            )

        if role_response[0] != "master":
            raise RuntimeError(
                "Sentinel client did not connect to a master. "
                f"ROLE response: {role_response}"
            )

        return {
            "master_name": master_name,
            "master_host": master_address[0],
            "master_port": master_address[1],
        }

    # -------------------------------------------------------------
    # Task 2: Actual Redis SET / GET / DELETE operations
    # -------------------------------------------------------------

    @task
    def validate_redis_operations(sentinel_info):

        config = get_redis_configuration()

        sentinel = create_sentinel_client(config)

        master_name = sentinel_info["master_name"]

        # Re-discover master at execution time.
        # Do not rely on a previously discovered IP.
        current_master = sentinel.discover_master(
            master_name
        )

        logging.info(
            "Master selected for data operations: %s:%s",
            current_master[0],
            current_master[1],
        )

        redis_client = get_redis_master_client(
            sentinel,
            config,
            master_name,
        )

        context = get_current_context()
        run_id = context["run_id"]

        run_suffix = hashlib.sha256(
            run_id.encode("utf-8")
        ).hexdigest()[:12]

        test_key = (
            f"airflow:integration-validation:{run_suffix}"
        )

        expected_value = (
            f"redis-airflow-e2e-success-{run_suffix}"
        )

        logging.info(
            "Redis test key: %s",
            test_key,
        )

        # ---------------------------------------------------------
        # Operation 1: SET
        # ---------------------------------------------------------

        set_result = redis_client.set(
            test_key,
            expected_value,
            ex=TEST_KEY_TTL,
        )

        if set_result is not True:
            raise RuntimeError(
                f"Redis SET failed for key {test_key}"
            )

        logging.info(
            "Redis SET: PASS (TTL=%s seconds)",
            TEST_KEY_TTL,
        )

        try:
            # -----------------------------------------------------
            # Operation 2: GET
            # -----------------------------------------------------

            actual_value = redis_client.get(test_key)

            logging.info(
                "Redis GET returned: %s",
                actual_value,
            )

            if actual_value != expected_value:
                raise RuntimeError(
                    "Redis GET verification failed. "
                    f"Expected '{expected_value}', "
                    f"received '{actual_value}'"
                )

            logging.info(
                "Redis GET verification: PASS"
            )

            # -----------------------------------------------------
            # Operation 3: DELETE
            # -----------------------------------------------------

            delete_count = redis_client.delete(test_key)

            if delete_count != 1:
                raise RuntimeError(
                    "Redis DELETE failed. "
                    f"Expected 1 deleted key, got {delete_count}"
                )

            logging.info(
                "Redis DELETE: PASS"
            )

            # -----------------------------------------------------
            # Operation 4: Confirm key no longer exists
            # -----------------------------------------------------

            exists_result = redis_client.exists(test_key)

            if exists_result != 0:
                raise RuntimeError(
                    f"Redis key still exists after DELETE: {test_key}"
                )

            logging.info(
                "Redis key removal verification: PASS"
            )

        finally:
            # Best-effort cleanup if a previous operation fails.
            try:
                redis_client.delete(test_key)
            except Exception:
                logging.exception(
                    "Best-effort Redis test-key cleanup failed"
                )

        result = {
            "status": "SUCCESS",
            "sentinel_master": master_name,
            "master_host": current_master[0],
            "master_port": current_master[1],
            "operations": {
                "sentinel_discovery": "PASS",
                "master_ping": "PASS",
                "set": "PASS",
                "get": "PASS",
                "value_verification": "PASS",
                "delete": "PASS",
                "key_absence_verification": "PASS",
            },
            "test_key": test_key,
        }

        logging.info(
            "REDIS END-TO-END VALIDATION RESULT:\n%s",
            result,
        )

        return result

    # -------------------------------------------------------------
    # Task dependencies
    # -------------------------------------------------------------

    sentinel_info = check_redis_sentinel()

    validate_redis_operations(sentinel_info)


redis_airflow_end_to_end_validation()
