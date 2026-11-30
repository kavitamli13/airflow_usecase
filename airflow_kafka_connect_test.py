
"""
Kafka Connect JDBC Sink Integration Test

Flow:
Kafka Topic -> Kafka Connect JDBC Sink -> PostgreSQL

Validates:
1. Kafka Connect REST API
2. JDBC Sink plugin availability
3. Connector creation/update
4. Connector execution
5. Connector task status

Database and credentials are placeholders.
"""

from datetime import datetime, timedelta
import logging
import time
import requests
import os
from airflow import DAG
from airflow.operators.python import PythonOperator


# ============================================================
# CONFIGURATION
# ============================================================

# Kafka Connect REST API
CONNECT_REST_URL = (
    "http://kafka-connect-validation-connect-api."
    "kafka-connect-validation.svc.cluster.local:8083"
)

# Kafka topic
KAFKA_TOPIC = "fraud.transactions.raw"

# Connector
CONNECTOR_NAME = "airflow-postgres-jdbc-sink-test"

CONNECTOR_CLASS = "io.aiven.connect.jdbc.JdbcSinkConnector"

# PostgreSQL configuration
POSTGRES_HOST = os.getenv(
    "MY_POSTGRES_HOST",
    "pg-primary.data-platform.svc.cluster.local",
)

POSTGRES_PORT = int(
    os.getenv("MY_POSTGRES_PORT", "5432")
)

POSTGRES_DATABASE = os.getenv(
    "MY_POSTGRES_DB",
    "data_warehouse",
)

POSTGRES_USER = os.getenv(
    "MY_POSTGRES_USER",
    "postgres",
)

POSTGRES_PASSWORD = os.getenv(
    "MY_POSTGRES_PASSWORD",
    "SuperSecretPassword",
)

# Destination table
POSTGRES_TABLE = "kafka_connect_smoke_test"

# REST API
REQUEST_TIMEOUT = 20
STATUS_CHECK_INTERVAL = 10
MAX_STATUS_ATTEMPTS = 18


def connect_url():
    return CONNECT_REST_URL.rstrip("/")


def rest_auth():
    # Add REST API credentials here if authentication is enabled.
    return None


# ============================================================
# TASK 1 - CHECK KAFKA CONNECT REST API
# ============================================================

def check_connect_api():

    response = requests.get(
        connect_url(),
        auth=rest_auth(),
        timeout=REQUEST_TIMEOUT
    )

    response.raise_for_status()

    logging.info("Kafka Connect REST API is reachable.")
    logging.info("Kafka Connect information: %s", response.json())


# ============================================================
# TASK 2 - CHECK JDBC SINK PLUGIN
# ============================================================

def check_jdbc_plugin():

    response = requests.get(
        f"{connect_url()}/connector-plugins",
        auth=rest_auth(),
        timeout=REQUEST_TIMEOUT
    )

    response.raise_for_status()

    plugins = response.json()

    available_plugins = [
        plugin.get("class") for plugin in plugins
    ]

    logging.info("Available connector plugins: %s", available_plugins)

    if CONNECTOR_CLASS not in available_plugins:
        raise Exception(
            f"JDBC Sink plugin not installed: {CONNECTOR_CLASS}"
        )

    logging.info("JDBC Sink plugin is available.")


# ============================================================
# TASK 3 - CREATE OR UPDATE JDBC SINK CONNECTOR
# ============================================================

def create_jdbc_connector():

    base_url = connect_url()

    connector_url = (
        f"{base_url}/connectors/{CONNECTOR_NAME}"
    )

    jdbc_url = (
        f"jdbc:postgresql://{POSTGRES_HOST}:"
        f"{POSTGRES_PORT}/{POSTGRES_DATABASE}"
    )

    connector_config = {
        "connector.class": CONNECTOR_CLASS,

        "tasks.max": "1",

        "topics": KAFKA_TOPIC,

        "connection.url": jdbc_url,
        "connection.user": POSTGRES_USERNAME,
        "connection.password": POSTGRES_PASSWORD,

        "table.name.format": POSTGRES_TABLE,

        "insert.mode": "insert",
        "pk.mode": "none",

        "auto.create": "true",
        "auto.evolve": "true",

        "value.converter": (
            "org.apache.kafka.connect.json.JsonConverter"
        ),
        "value.converter.schemas.enable": "true"
    }

    logging.info("Checking whether connector already exists.")

    response = requests.get(
        connector_url,
        auth=rest_auth(),
        timeout=REQUEST_TIMEOUT
    )

    if response.status_code == 200:

        logging.info("Connector exists. Updating configuration.")

        response = requests.put(
            f"{connector_url}/config",
            json=connector_config,
            auth=rest_auth(),
            timeout=REQUEST_TIMEOUT
        )

    elif response.status_code == 404:

        logging.info("Creating new JDBC Sink connector.")

        response = requests.post(
            f"{base_url}/connectors",
            json={
                "name": CONNECTOR_NAME,
                "config": connector_config
            },
            auth=rest_auth(),
            timeout=REQUEST_TIMEOUT
        )

    else:
        response.raise_for_status()

    response.raise_for_status()

    logging.info("Connector configuration submitted successfully.")
    logging.info("Response: %s", response.text)


# ============================================================
# TASK 4 - VALIDATE CONNECTOR STATUS
# ============================================================

def validate_connector_status():

    status_url = (
        f"{connect_url()}/connectors/"
        f"{CONNECTOR_NAME}/status"
    )

    for attempt in range(1, MAX_STATUS_ATTEMPTS + 1):

        response = requests.get(
            status_url,
            auth=rest_auth(),
            timeout=REQUEST_TIMEOUT
        )

        response.raise_for_status()

        status = response.json()

        connector_state = (
            status.get("connector", {}).get("state")
        )

        tasks = status.get("tasks", [])

        logging.info(
            "Attempt %s: Connector state=%s, Tasks=%s",
            attempt,
            connector_state,
            tasks
        )

        if connector_state == "FAILED":
            raise Exception(
                f"Connector failed: {status}"
            )

        if any(
            task.get("state") == "FAILED"
            for task in tasks
        ):
            raise Exception(
                f"Connector task failed: {status}"
            )

        if (
            connector_state == "RUNNING"
            and tasks
            and all(
                task.get("state") == "RUNNING"
                for task in tasks
            )
        ):
            logging.info(
                "JDBC Sink connector and all tasks are RUNNING."
            )
            return

        time.sleep(STATUS_CHECK_INTERVAL)

    raise TimeoutError(
        "JDBC Sink connector did not reach RUNNING state."
    )

def restart_connector():

    url = (
        f"{connect_url()}/connectors/"
        f"{CONNECTOR_NAME}/restart"
    )

    response = requests.post(
        url,
        auth=rest_auth(),
        timeout=REQUEST_TIMEOUT
    )

    if response.status_code not in (200, 202, 204):
        response.raise_for_status()

    logging.info("Connector restart requested.")

# ============================================================
# DAG DEFINITION
# ============================================================

default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2)
}


with DAG(
    dag_id="kafka_connect_jdbc_sink_test",

    description=(
        "Test Kafka Connect JDBC Sink integration "
        "with PostgreSQL"
    ),

    default_args=default_args,

    start_date=datetime(2026, 1, 1),

    schedule=None,
    catchup=False,

    tags=[
        "kafka",
        "kafka-connect",
        "postgres",
        "integration-test"
    ]

) as dag:

    api_check = PythonOperator(
        task_id="check_kafka_connect_api",
        python_callable=check_connect_api
    )

    plugin_check = PythonOperator(
        task_id="check_jdbc_sink_plugin",
        python_callable=check_jdbc_plugin
    )

    connector_create = PythonOperator(
        task_id="create_jdbc_sink_connector",
        python_callable=create_jdbc_connector
    )

    connector_status = PythonOperator(
        task_id="validate_connector_status",
        python_callable=validate_connector_status
    )

    connector_restart = PythonOperator(
        task_id="restart_jdbc_sink_connector",
        python_callable=restart_connector
    )

    (
        api_check
        >> plugin_check
        >> connector_create
        >> connector_restart
        >> connector_status
    )
