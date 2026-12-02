
from datetime import datetime, timezone
import hashlib
import json
import logging
import re
from urllib.parse import urlsplit

import requests

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator


DAG_ID = "nessie_airflow_end_to_end_validation"
CONNECTION_ID = "nessie_default"

logger = logging.getLogger(__name__)


def get_nessie_client():
    """
    Build the Nessie API v2 URL from the existing Airflow connection.
    Supports either a complete URL in host or host/schema/port fields.
    """
    conn = BaseHook.get_connection(CONNECTION_ID)

    raw_host = (conn.host or "").strip()

    if not raw_host:
        raise ValueError(
            f"Airflow connection {CONNECTION_ID} has no host"
        )

    if "://" in raw_host:
        parsed = urlsplit(raw_host)
        base_url = f"{parsed.scheme}://{parsed.netloc}"
    else:
        scheme = conn.schema if conn.schema in ("http", "https") else "http"
        port = conn.port or 19120
        base_url = f"{scheme}://{raw_host}:{port}"

    session = requests.Session()
    session.trust_env = False

    if conn.login:
        session.auth = (conn.login, conn.password or "")

    session.headers.update({
        "Accept": "application/json",
        "Content-Type": "application/json",
    })

    return session, base_url.rstrip("/") + "/api/v2"


def make_branch_name(run_id):
    """
    Generate a DNS-safe, repeatable branch name for this DAG run.
    """
    suffix = hashlib.sha256(run_id.encode()).hexdigest()[:10]
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%d")

    return f"airflow-validation-{timestamp}-{suffix}"


def check_nessie_connection(**context):
    session, base = get_nessie_client()

    # Confirm API version
    response = session.get(
        f"{base}/config",
        timeout=20,
    )
    response.raise_for_status()

    config = response.json()

    logger.info("Nessie API configuration: %s", json.dumps(config))

    if config.get("actualApiVersion") != 2:
        raise RuntimeError(
            f"Expected Nessie API v2, got {config.get('actualApiVersion')}"
        )

    # Retrieve current main reference
    response = session.get(
        f"{base}/trees/main",
        timeout=20,
    )
    response.raise_for_status()

    main = response.json()["reference"]

    if not main.get("hash"):
        raise RuntimeError("Nessie main reference has no HEAD hash")

    logger.info("Main branch: %s", main["name"])
    logger.info("Main HEAD: %s", main["hash"])

    return {
        "main_hash": main["hash"],
        "main_name": main["name"],
        "api_version": config["actualApiVersion"],
    }


def create_validation_branch(**context):
    session, base = get_nessie_client()

    source = context["ti"].xcom_pull(
        task_ids="check_nessie_connection"
    )

    run_id = context["run_id"]
    branch = make_branch_name(run_id)

    payload = {
        "type": "BRANCH",
        "name": source["main_name"],
        "hash": source["main_hash"],
    }

    response = session.post(
        f"{base}/trees",
        params={
            "name": branch,
            "type": "BRANCH",
        },
        json=payload,
        timeout=20,
    )

    logger.info(
        "Branch creation HTTP %s: %s",
        response.status_code,
        response.text,
    )

    if response.status_code not in (200, 201):
        raise RuntimeError(
            f"Nessie branch creation failed: "
            f"{response.status_code} {response.text}"
        )

    created = response.json()["reference"]

    if created["name"] != branch:
        raise RuntimeError("Created branch name does not match")

    if created["hash"] != source["main_hash"]:
        raise RuntimeError("Created branch does not match main HEAD")

    logger.info("Validation branch created: %s", branch)
    logger.info("Initial branch HEAD: %s", created["hash"])

    return {
        "branch": branch,
        "initial_hash": created["hash"],
        "namespace_elements": [
            "airflow_validation",
            hashlib.sha256(run_id.encode()).hexdigest()[:10],
        ],
    }


def commit_validation_namespace(**context):
    session, base = get_nessie_client()

    branch_info = context["ti"].xcom_pull(
        task_ids="create_validation_branch"
    )

    branch = branch_info["branch"]
    branch_name = branch_info["branch"]
    elements = branch_info["namespace_elements"]

    namespace_content = {
        "type": "NAMESPACE",
        "elements": elements,
        "properties": {
            "created_by": "airflow",
            "validation": "nessie_e2e",
            "dag_id": DAG_ID,
        },
    }

    commit_payload = {
        "commitMeta": {
            "message": "Airflow Nessie end-to-end validation",
            "author": "Airflow Validation",
            "authorTime": datetime.now(timezone.utc).isoformat(),
            "properties": {
                "source": "airflow",
                "test": "nessie_e2e",
            },
        },
        "operations": [
            {
                "type": "PUT",
                "key": {
                    "elements": elements,
                },
                "content": namespace_content,
            }
        ],
    }

    logger.info(
        "Committing namespace: %s",
        json.dumps(namespace_content),
    )

    # Retrieve the latest branch HEAD before committing
    head_response = session.get(
        f"{base}/trees/{branch}",
        timeout=20,
    )
    head_response.raise_for_status()

    current_hash = head_response.json()["reference"]["hash"]

    logger.info("Current branch HEAD before commit: %s", current_hash)

    from urllib.parse import quote

    branch_ref = quote(
        f"{branch_name}@{current_hash}",
        safe="@",
    )

    commit_url = (
        f"{base_url}/trees/{branch_ref}/history/commit"
    )

    commit_response = session.post(
        commit_url,
        json=commit_payload,
        timeout=30,
    )

    print("Commit HTTP status:", commit_response.status_code)
    print("Commit response:", commit_response.text)

    if commit_response.status_code not in (200, 201):
        raise RuntimeError(
            f"Nessie commit failed: "
            f"{commit_response.status_code} - "
            f"{commit_response.text}"
        )

    commit_result = commit_response.json()

    logger.info(
        "Commit HTTP %s: %s",
        response.status_code,
        response.text,
    )

    if response.status_code not in (200, 201):
        raise RuntimeError(
            f"Nessie commit failed: "
            f"{response.status_code} {response.text}"
        )

    result = response.json()

    commit_hash = result.get("hash")

    if not commit_hash:
        raise RuntimeError(
            f"Commit succeeded but response has no hash: {result}"
        )

    logger.info("Nessie commit successful: %s", commit_hash)

    return {
        "branch": branch,
        "commit_hash": commit_hash,
        "namespace_elements": elements,
    }


def verify_validation_namespace(**context):
    session, base = get_nessie_client()

    commit_info = context["ti"].xcom_pull(
        task_ids="commit_validation_namespace"
    )

    branch = commit_info["branch"]
    commit_hash = commit_info["commit_hash"]
    elements = commit_info["namespace_elements"]

    # 1. Verify branch HEAD
    response = session.get(
        f"{base}/trees/{branch}",
        timeout=20,
    )
    response.raise_for_status()

    reference = response.json()["reference"]

    if reference["hash"] != commit_hash:
        raise RuntimeError(
            f"Branch HEAD mismatch. "
            f"Expected {commit_hash}, got {reference['hash']}"
        )

    logger.info("Branch HEAD verification passed")

    # 2. Verify commit history
    response = session.get(
        f"{base}/trees/{branch}/history",
        params={"max-records": 10},
        timeout=20,
    )
    response.raise_for_status()

    history = response.json()
    history_text = json.dumps(history)

    if commit_hash not in history_text:
        raise RuntimeError(
            f"Commit hash {commit_hash} not found in branch history"
        )

    logger.info("Commit history verification passed")

    # 3. Verify namespace entry
    response = session.get(
        f"{base}/trees/{branch}/entries",
        timeout=20,
    )
    response.raise_for_status()

    entries = response.json()
    entries_text = json.dumps(entries)

    expected_key = json.dumps(elements)

    if not all(element in entries_text for element in elements):
        raise RuntimeError(
            f"Namespace elements not found in branch entries: {entries}"
        )

    if "NAMESPACE" not in entries_text:
        raise RuntimeError(
            f"NAMESPACE content type not found in entries: {entries}"
        )

    logger.info("Namespace entry verification passed")
    logger.info("Verified namespace key: %s", expected_key)

    logger.info(
        "NESSIE END-TO-END VALIDATION SUCCESSFUL: "
        "branch=%s commit=%s namespace=%s",
        branch,
        commit_hash,
        elements,
    )

    return {
        "status": "SUCCESS",
        "branch": branch,
        "commit_hash": commit_hash,
        "namespace": elements,
    }


with DAG(
    dag_id=DAG_ID,
    description="End-to-end validation of Nessie API v2 integration",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 0,
    },
    tags=["nessie", "catalog", "integration", "validation"],
) as dag:

    check_connection = PythonOperator(
        task_id="check_nessie_connection",
        python_callable=check_nessie_connection,
    )

    create_branch = PythonOperator(
        task_id="create_validation_branch",
        python_callable=create_validation_branch,
    )

    commit_namespace = PythonOperator(
        task_id="commit_validation_namespace",
        python_callable=commit_validation_namespace,
    )

    verify_namespace = PythonOperator(
        task_id="verify_validation_namespace",
        python_callable=verify_validation_namespace,
    )

    (
        check_connection
        >> create_branch
        >> commit_namespace
        >> verify_namespace
    )
