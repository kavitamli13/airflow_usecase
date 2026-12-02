
"""
SeaTunnel Airflow End-to-End Validation

DAG ID:
    seatunnel_airflow_end_to_end_validation

Workflow:
    1. Check SeaTunnel REST API connectivity
    2. Submit FakeSource -> Console batch job
    3. Monitor job until FINISHED / FAILED / CANCELLED
    4. Validate source and sink record counts

Airflow connection:
    seatunnel_default

SeaTunnel:
    Version 2.3.12
    REST API port 8080
"""

import json
import logging
import time
from datetime import datetime, timezone
from urllib.parse import urlencode, urlparse

import requests

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.models import BaseOperator
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator


# ============================================================
# Configuration
# ============================================================

DAG_ID = "seatunnel_airflow_end_to_end_validation"
CONNECTION_ID = "seatunnel_default"

EXPECTED_RECORDS = 10

POLL_INTERVAL_SECONDS = 5
JOB_TIMEOUT_SECONDS = 300
REQUEST_TIMEOUT_SECONDS = 15

JOB_NAME = "airflow-seatunnel-rest-validation"

logger = logging.getLogger(__name__)


# ============================================================
# SeaTunnel REST API helpers
# ============================================================

def get_seatunnel_base_url():
    """
    Build SeaTunnel REST API URL from Airflow connection.
    """

    connection = BaseHook.get_connection(CONNECTION_ID)

    scheme = connection.schema or "http"
    host = connection.host

    if not host:
        raise AirflowException(
            f"Host is missing in Airflow connection: {CONNECTION_ID}"
        )

    # Support both host-only and URL-style connection values.
    if "://" in host:
        parsed = urlparse(host)
        scheme = parsed.scheme or scheme
        host = parsed.hostname

        port = connection.port or parsed.port
    else:
        port = connection.port

    if not host:
        raise AirflowException("Invalid SeaTunnel connection host")

    base_url = f"{scheme}://{host}"

    if port:
        base_url += f":{port}"

    return base_url.rstrip("/")


def get_seatunnel_session():
    """
    Create HTTP session.

    trust_env=False prevents internal Kubernetes requests
    from going through the corporate proxy.
    """

    session = requests.Session()
    session.trust_env = False

    session.headers.update({
        "Accept": "application/json",
        "Content-Type": "application/json",
    })

    return session


def request_json(session, method, url, **kwargs):
    """
    Execute REST request and validate JSON response.
    """

    response = session.request(
        method,
        url,
        timeout=REQUEST_TIMEOUT_SECONDS,
        **kwargs
    )

    if not response.ok:
        raise AirflowException(
            f"SeaTunnel API returned HTTP {response.status_code}: "
            f"{response.text[:2000]}"
        )

    try:
        return response.json()
    except ValueError:
        raise AirflowException(
            f"SeaTunnel API returned non-JSON response: "
            f"{response.text[:1000]}"
        )


def extract_job_id(response):
    """
    Extract job ID from the submission response.
    """

    if not isinstance(response, dict):
        raise AirflowException(
            f"Unexpected job submission response: {response}"
        )

    job_id = response.get("jobId")

    if not job_id:
        raise AirflowException(
            f"SeaTunnel submission response has no jobId: {response}"
        )

    return str(job_id)


def find_job(jobs, job_id):
    """
    Find a specific job in a SeaTunnel job list.
    """

    if not isinstance(jobs, list):
        return None

    for job in jobs:
        if str(job.get("jobId")) == str(job_id):
            return job

    return None


# ============================================================
# Task 1: Check SeaTunnel connection
# ============================================================

def check_seatunnel_connection(**context):

    base_url = get_seatunnel_base_url()

    logger.info("SeaTunnel REST URL: %s", base_url)

    session = get_seatunnel_session()

    try:
        overview = request_json(
            session,
            "GET",
            f"{base_url}/overview"
        )
    finally:
        session.close()

    version = overview.get("projectVersion")

    if not version:
        raise AirflowException(
            f"SeaTunnel version not found in overview: {overview}"
        )

    logger.info("SeaTunnel version: %s", version)
    logger.info("SeaTunnel overview: %s", json.dumps(overview))

    if str(version) != "2.3.12":
        logger.warning(
            "Expected SeaTunnel 2.3.12 but found %s",
            version
        )

    context["ti"].xcom_push(
        key="seatunnel_base_url",
        value=base_url
    )

    context["ti"].xcom_push(
        key="seatunnel_version",
        value=version
    )

    logger.info("SeaTunnel connection validation successful.")

    return overview


# ============================================================
# Task 2: Submit SeaTunnel job
# ============================================================

def submit_seatunnel_job(**context):

    ti = context["ti"]

    base_url = ti.xcom_pull(
        task_ids="check_seatunnel_connection",
        key="seatunnel_base_url"
    )

    if not base_url:
        raise AirflowException(
            "SeaTunnel base URL was not found in XCom"
        )

    session = get_seatunnel_session()

    job_config = {
        "env": {
            "job.mode": "BATCH"
        },
        "source": [
            {
                "plugin_name": "FakeSource",
                "plugin_output": "fake",
                "row.num": EXPECTED_RECORDS,
                "schema": {
                    "fields": {
                        "id": "int",
                        "name": "string"
                    }
                }
            }
        ],
        "transform": [],
        "sink": [
            {
                "plugin_name": "Console",
                "plugin_input": ["fake"]
            }
        ]
    }

    submit_url = (
        f"{base_url}/submit-job?"
        f"{urlencode({'jobName': JOB_NAME})}"
    )

    logger.info("Submitting SeaTunnel job: %s", JOB_NAME)

    try:
        response = request_json(
            session,
            "POST",
            submit_url,
            json=job_config
        )
    finally:
        session.close()

    logger.info(
        "SeaTunnel submission response: %s",
        json.dumps(response)
    )

    job_id = extract_job_id(response)

    ti.xcom_push(
        key="seatunnel_job_id",
        value=job_id
    )

    logger.info("SeaTunnel job submitted successfully.")
    logger.info("Job ID: %s", job_id)

    return job_id


# ============================================================
# Task 3: Monitor SeaTunnel job
# ============================================================

def monitor_seatunnel_job(**context):

    ti = context["ti"]

    base_url = ti.xcom_pull(
        task_ids="check_seatunnel_connection",
        key="seatunnel_base_url"
    )

    job_id = ti.xcom_pull(
        task_ids="submit_seatunnel_job",
        key="seatunnel_job_id"
    )

    if not base_url or not job_id:
        raise AirflowException(
            "SeaTunnel URL or Job ID missing from XCom"
        )

    session = get_seatunnel_session()

    start_time = time.monotonic()

    logger.info("Monitoring SeaTunnel job: %s", job_id)

    try:
        while True:

            elapsed = time.monotonic() - start_time

            if elapsed > JOB_TIMEOUT_SECONDS:
                raise AirflowException(
                    f"SeaTunnel job {job_id} timed out after "
                    f"{JOB_TIMEOUT_SECONDS} seconds"
                )

            # Check running jobs.
            running_jobs = request_json(
                session,
                "GET",
                f"{base_url}/running-jobs"
            )

            running_job = find_job(running_jobs, job_id)

            if running_job:
                logger.info(
                    "Job %s is RUNNING. Elapsed: %.1f seconds",
                    job_id,
                    elapsed
                )

                time.sleep(POLL_INTERVAL_SECONDS)
                continue

            # Check successfully finished jobs.
            finished_jobs = request_json(
                session,
                "GET",
                f"{base_url}/finished-jobs/FINISHED",
                params={
                    "page": 1,
                    "rows": 100
                }
            )

            finished_job = find_job(finished_jobs, job_id)

            if finished_job:
                logger.info(
                    "Job %s finished successfully.",
                    job_id
                )

                ti.xcom_push(
                    key="seatunnel_job_result",
                    value=finished_job
                )

                return finished_job

            # Check failed jobs.
            failed_jobs = request_json(
                session,
                "GET",
                f"{base_url}/finished-jobs/FAILED",
                params={
                    "page": 1,
                    "rows": 100
                }
            )

            failed_job = find_job(failed_jobs, job_id)

            if failed_job:
                raise AirflowException(
                    f"SeaTunnel job FAILED: "
                    f"{json.dumps(failed_job)}"
                )

            # Check cancelled jobs.
            cancelled_jobs = request_json(
                session,
                "GET",
                f"{base_url}/finished-jobs/CANCELED",
                params={
                    "page": 1,
                    "rows": 100
                }
            )

            cancelled_job = find_job(cancelled_jobs, job_id)

            if cancelled_job:
                raise AirflowException(
                    f"SeaTunnel job was CANCELLED: "
                    f"{json.dumps(cancelled_job)}"
                )

            logger.info(
                "Job %s not yet found in running or finished lists. "
                "Retrying...",
                job_id
            )

            time.sleep(POLL_INTERVAL_SECONDS)

    finally:
        session.close()


# ============================================================
# Task 4: Validate job metrics
# ============================================================

def extract_metric(metrics, metric_name, table_name="fake"):

    value = metrics.get(metric_name)

    if isinstance(value, dict):
        if table_name in value:
            value = value[table_name]
        elif len(value) == 1:
            value = next(iter(value.values()))
        else:
            return None

    if value is None:
        return None

    try:
        return int(float(value))
    except (ValueError, TypeError):
        return None


def validate_seatunnel_metrics(**context):

    ti = context["ti"]

    job_id = ti.xcom_pull(
        task_ids="submit_seatunnel_job",
        key="seatunnel_job_id"
    )

    job_result = ti.xcom_pull(
        task_ids="monitor_seatunnel_job",
        key="seatunnel_job_result"
    )

    if not job_result:
        raise AirflowException(
            "SeaTunnel job result was not found in XCom"
        )

    job_status = job_result.get("jobStatus")

    if job_status != "FINISHED":
        raise AirflowException(
            f"Expected FINISHED status, got {job_status}"
        )

    metrics = job_result.get("metrics", {})

    source_count = extract_metric(
        metrics,
        "TableSourceReceivedCount"
    )

    sink_count = extract_metric(
        metrics,
        "TableSinkWriteCount"
    )

    # Fallback to aggregate metrics if table-level metrics
    # are unavailable.
    if source_count is None:
        source_count = extract_metric(
            metrics,
            "SourceReceivedCount"
        )

    if sink_count is None:
        sink_count = extract_metric(
            metrics,
            "SinkWriteCount"
        )

    logger.info("SeaTunnel Job ID: %s", job_id)
    logger.info("Job Status: %s", job_status)
    logger.info("Source Records: %s", source_count)
    logger.info("Sink Records: %s", sink_count)
    logger.info(
        "Complete job metrics: %s",
        json.dumps(metrics)
    )

    if source_count is None or sink_count is None:
        raise AirflowException(
            "Unable to extract source/sink record counts "
            f"from metrics: {json.dumps(metrics)}"
        )

    if source_count != EXPECTED_RECORDS:
        raise AirflowException(
            f"Source record count mismatch. "
            f"Expected {EXPECTED_RECORDS}, got {source_count}"
        )

    if sink_count != EXPECTED_RECORDS:
        raise AirflowException(
            f"Sink record count mismatch. "
            f"Expected {EXPECTED_RECORDS}, got {sink_count}"
        )

    if source_count != sink_count:
        raise AirflowException(
            "Source and sink record counts do not match"
        )

    logger.info(
        "SUCCESS: SeaTunnel job completed and metrics validated."
    )

    logger.info(
        "Validated %s source records and %s sink records.",
        source_count,
        sink_count
    )

    return {
        "job_id": job_id,
        "job_status": job_status,
        "source_records": source_count,
        "sink_records": sink_count,
        "validation": "SUCCESS"
    }


# ============================================================
# DAG Definition
# ============================================================

default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 0,
}


with DAG(
    dag_id=DAG_ID,
    description="End-to-end Airflow integration validation for SeaTunnel 2.3.12",
    default_args=default_args,
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=[
        "seatunnel",
        "integration-validation",
        "data-platform"
    ],
) as dag:

    check_connection = PythonOperator(
        task_id="check_seatunnel_connection",
        python_callable=check_seatunnel_connection,
    )

    submit_job = PythonOperator(
        task_id="submit_seatunnel_job",
        python_callable=submit_seatunnel_job,
    )

    monitor_job = PythonOperator(
        task_id="monitor_seatunnel_job",
        python_callable=monitor_seatunnel_job,
    )

    validate_metrics = PythonOperator(
        task_id="validate_seatunnel_metrics",
        python_callable=validate_seatunnel_metrics,
    )

    check_connection >> submit_job >> monitor_job >> validate_metrics
