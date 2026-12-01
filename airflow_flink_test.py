
from datetime import datetime, timedelta

import requests

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator


DAG_ID = "flink_cluster_functionality_validation"

EXPECTED_JOBS = [
    "kafka-users-to-postgres",
    "postgres-users-cdc-to-kafka",
]


def get_flink_session():
    conn = BaseHook.get_connection("flink_default")

    scheme = conn.schema or "http"
    host = conn.host
    port = conn.port or 8081

    base_url = f"{scheme}://{host}:{port}"

    session = requests.Session()

    # Prevent internal Kubernetes traffic from using
    # the corporate HTTP proxy.
    session.trust_env = False

    return session, base_url


def flink_get(endpoint):
    session, base_url = get_flink_session()

    response = session.get(
        f"{base_url}{endpoint}",
        timeout=15
    )

    response.raise_for_status()

    return response.json()


def test_flink_connectivity():
    result = flink_get("/overview")

    print("Flink REST API connectivity successful")
    print("Flink version:", result.get("flink-version"))

    return {
        "status": "PASS",
        "flink_version": result.get("flink-version"),
    }


def test_cluster_overview():
    overview = flink_get("/overview")

    print("Flink Cluster Overview:", overview)

    assert overview.get("flink-version"), \
        "Flink version information missing"

    assert overview.get("taskmanagers", 0) >= 1, \
        "No TaskManagers registered"

    assert overview.get("slots-total", 0) >= 1, \
        "No task slots available"

    assert overview.get("slots-available", 0) >= 1, \
        "No free task slots available"

    return {
        "status": "PASS",
        "version": overview["flink-version"],
        "taskmanagers": overview["taskmanagers"],
        "total_slots": overview["slots-total"],
        "available_slots": overview["slots-available"],
        "running_jobs": overview["jobs-running"],
    }


def test_taskmanager_health():
    result = flink_get("/taskmanagers")

    taskmanagers = result.get("taskmanagers", [])

    print("Registered TaskManagers:", len(taskmanagers))

    assert len(taskmanagers) >= 1, \
        "No TaskManagers registered"

    healthy_count = 0

    for tm in taskmanagers:
        tm_id = tm.get("id")
        slots = tm.get("slotsNumber", 0)
        free_slots = tm.get("freeSlots", 0)

        print(
            f"TaskManager={tm_id}, "
            f"Slots={slots}, "
            f"FreeSlots={free_slots}"
        )

        assert slots > 0, \
            f"TaskManager {tm_id} has no configured slots"

        healthy_count += 1

    return {
        "status": "PASS",
        "registered_taskmanagers": healthy_count,
    }


def test_existing_jobs():
    result = flink_get("/jobs/overview")

    jobs = result.get("jobs", [])

    job_status = {
        job.get("name"): job.get("state")
        for job in jobs
    }

    for expected_job in EXPECTED_JOBS:
        state = job_status.get(expected_job)

        print(f"Job: {expected_job}, State: {state}")

        assert state == "RUNNING", (
            f"Expected job '{expected_job}' to be RUNNING, "
            f"but found: {state}"
        )

    return {
        "status": "PASS",
        "validated_jobs": EXPECTED_JOBS,
    }


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description="Validate Airflow integration with Flink REST API",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["flink", "integration", "validation"],
) as dag:

    connectivity = PythonOperator(
        task_id="test_flink_connectivity",
        python_callable=test_flink_connectivity,
    )

    cluster_overview = PythonOperator(
        task_id="test_cluster_overview",
        python_callable=test_cluster_overview,
    )

    taskmanager_health = PythonOperator(
        task_id="test_taskmanager_health",
        python_callable=test_taskmanager_health,
    )

    existing_jobs = PythonOperator(
        task_id="test_existing_jobs",
        python_callable=test_existing_jobs,
    )

    connectivity >> cluster_overview
    cluster_overview >> taskmanager_health
    taskmanager_health >> existing_jobs
