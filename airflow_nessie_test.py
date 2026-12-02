
"""
Airflow Nessie API v2 End-to-End Validation

Workflow:
1. Check Nessie API v2 and main branch.
2. Create/reuse a unique validation branch.
3. Ensure parent namespace airflow_validation exists.
4. Commit a child namespace under airflow_validation.
5. Verify branch HEAD, namespace entries, and commit history.

Airflow connection:
    nessie_default

Expected connection host:
    http://nessie.data-platform.svc.cluster.local:19120/api/v1

The DAG normalizes the connection URL to use API v2.
"""

from __future__ import annotations

import hashlib
import json
import logging
from datetime import datetime, timezone
from urllib.parse import quote, urlsplit

import pendulum
import requests

from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook


DAG_ID = "nessie_airflow_end_to_end_validation"
CONNECTION_ID = "nessie_default"

PARENT_NAMESPACE = ["airflow_validation"]

REQUEST_TIMEOUT = 30


# ---------------------------------------------------------------------
# Nessie connection and HTTP helpers
# ---------------------------------------------------------------------

def get_nessie_client():
    """
    Build a requests session using the Airflow connection.

    Internal Kubernetes traffic must bypass any configured HTTP proxy.
    """

    conn = BaseHook.get_connection(CONNECTION_ID)

    raw_host = (conn.host or "").strip()

    if not raw_host:
        raise ValueError(
            f"Airflow connection '{CONNECTION_ID}' has no host configured"
        )

    if "://" not in raw_host:
        scheme = conn.schema or "http"
        raw_host = f"{scheme}://{raw_host}"

    parsed = urlsplit(raw_host)

    if not parsed.scheme or not parsed.netloc:
        raise ValueError(
            f"Invalid Nessie connection host: {raw_host}"
        )

    netloc = parsed.netloc

    # Use the Airflow port only when the URL does not already contain one.
    if conn.port and parsed.port is None:
        netloc = f"{netloc}:{conn.port}"

    # Normalize any existing /api/v1 or /api/v2 path.
    base_url = f"{parsed.scheme}://{netloc}/api/v2"

    session = requests.Session()
    session.trust_env = False

    session.headers.update({
        "Accept": "application/json",
        "Content-Type": "application/json",
    })

    if conn.login:
        session.auth = (conn.login, conn.password or "")

    return session, base_url


def check_response(response, operation):
    if not response.ok:
        raise RuntimeError(
            f"{operation} failed: HTTP {response.status_code}: "
            f"{response.text[:4000]}"
        )


def get_branch_reference(session, base_url, branch_name):
    url = f"{base_url}/trees/{quote(branch_name, safe='')}"

    response = session.get(
        url,
        timeout=REQUEST_TIMEOUT,
    )
    check_response(response, f"Get branch '{branch_name}'")

    payload = response.json()
    reference = payload.get("reference", payload)

    if not reference.get("hash"):
        raise RuntimeError(
            f"Nessie did not return a hash for branch {branch_name}: "
            f"{payload}"
        )

    return reference


def get_branch_head(session, base_url, branch_name):
    return get_branch_reference(
        session,
        base_url,
        branch_name,
    )["hash"]


def commit_reference_url(branch_name, expected_hash):
    """
    Nessie API v2 expects the branch reference in name@hash form.

    Do not send expectedHash as a query parameter.
    """

    branch_reference = quote(
        f"{branch_name}@{expected_hash}",
        safe="@",
    )

    return (
        f"/trees/{branch_reference}/history/commit"
    )


def commit_namespace(
    session,
    base_url,
    branch_name,
    elements,
    properties,
    message,
):
    """
    Commit one NAMESPACE object using the current branch HEAD.
    Returns the new branch HEAD hash.
    """

    old_hash = get_branch_head(
        session,
        base_url,
        branch_name,
    )

    namespace_content = {
        "type": "NAMESPACE",
        "elements": elements,
        "properties": properties,
    }

    commit_payload = {
        "commitMeta": {
            "message": message,
            "author": "Airflow Validation",
            "authorTime": datetime.now(
                timezone.utc
            ).isoformat(),
            "properties": {
                "source": "airflow",
                "test": "nessie_e2e",
                "dag_id": DAG_ID,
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

    relative_url = commit_reference_url(
        branch_name,
        old_hash,
    )

    commit_url = f"{base_url}{relative_url}"

    logging.info(
        "Committing Nessie namespace %s on branch %s",
        ".".join(elements),
        branch_name,
    )
    logging.info("Expected branch HEAD: %s", old_hash)

    response = session.post(
        commit_url,
        json=commit_payload,
        timeout=REQUEST_TIMEOUT,
    )

    logging.info(
        "Nessie commit response: HTTP %s - %s",
        response.status_code,
        response.text[:3000],
    )

    if response.status_code not in (200, 201, 204):
        raise RuntimeError(
            f"Nessie commit failed: HTTP {response.status_code}: "
            f"{response.text[:4000]}"
        )

    # The successful commit must advance the branch HEAD.
    new_hash = get_branch_head(
        session,
        base_url,
        branch_name,
    )

    if new_hash == old_hash:
        raise RuntimeError(
            f"Nessie commit returned success but branch HEAD "
            f"did not change. Branch: {branch_name}"
        )

    logging.info(
        "Nessie branch HEAD advanced: %s -> %s",
        old_hash,
        new_hash,
    )

    return new_hash


def namespace_exists_in_entries(payload, expected_elements):
    """
    Inspect a Nessie entries response for an existing namespace.

    Handles common API response representations:
    - name + type
    - key.elements
    - elements
    - content.type
    """

    def walk(value):
        if isinstance(value, dict):
            content = value.get("content") or {}
            key = value.get("key") or {}

            if not isinstance(content, dict):
                content = {}

            if not isinstance(key, dict):
                key = {}

            candidate_elements = (
                key.get("elements")
                or value.get("elements")
            )

            if candidate_elements == expected_elements:
                return True

            if (
                value.get("name") == expected_elements[-1]
                and (
                    value.get("type") == "NAMESPACE"
                    or content.get("type") == "NAMESPACE"
                )
            ):
                return True

            for child in value.values():
                if walk(child):
                    return True

        elif isinstance(value, list):
            for child in value:
                if walk(child):
                    return True

        return False

    return walk(payload)


def get_entries(session, base_url, branch_name, namespace=None):
    url = (
        f"{base_url}/trees/"
        f"{quote(branch_name, safe='')}/entries"
    )

    params = {}
    if namespace:
        params["namespace"] = namespace

    response = session.get(
        url,
        params=params,
        timeout=REQUEST_TIMEOUT,
    )

    check_response(
        response,
        f"List Nessie entries on branch '{branch_name}'",
    )

    return response.json()


# ---------------------------------------------------------------------
# DAG
# ---------------------------------------------------------------------

@dag(
    dag_id=DAG_ID,
    description="End-to-end validation of Nessie API v2 from Airflow",
    start_date=pendulum.datetime(2026, 12, 2, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=[
        "data-platform",
        "nessie",
        "integration-validation",
    ],
)
def nessie_airflow_end_to_end_validation():

    # -------------------------------------------------------------
    # Task 1: Check connection, API v2 and main branch
    # -------------------------------------------------------------

    @task
    def check_nessie_connection():

        session, base_url = get_nessie_client()

        config_url = f"{base_url}/config"

        response = session.get(
            config_url,
            timeout=REQUEST_TIMEOUT,
        )
        check_response(response, "Nessie API configuration")

        config = response.json()

        logging.info(
            "Nessie API configuration:\n%s",
            json.dumps(config, indent=2),
        )

        actual_api_version = config.get("actualApiVersion")

        if str(actual_api_version) != "2":
            raise RuntimeError(
                f"Expected Nessie API v2, got "
                f"{actual_api_version}"
            )

        main_reference = get_branch_reference(
            session,
            base_url,
            "main",
        )

        main_hash = main_reference["hash"]

        logging.info("Nessie API v2 connectivity: PASS")
        logging.info("Main branch HEAD: %s", main_hash)

        return {
            "base_url": base_url,
            "main_hash": main_hash,
        }

    # -------------------------------------------------------------
    # Task 2: Create or reuse unique validation branch
    # -------------------------------------------------------------

    @task
    def create_validation_branch(connection_info):

        session, base_url = get_nessie_client()

        main_hash = connection_info["main_hash"]

        from airflow.operators.python import get_current_context

        context = get_current_context()

        run_id = context["run_id"]
        logical_date = context["logical_date"]

        run_hash = hashlib.sha256(
            run_id.encode("utf-8")
        ).hexdigest()[:10]

        date_part = logical_date.strftime("%Y%m%d")

        branch_name = (
            f"airflow-validation-{date_part}-{run_hash}"
        )

        logging.info(
            "Validation branch: %s",
            branch_name,
        )

        # First check whether this branch already exists.
        branch_url = (
            f"{base_url}/trees/"
            f"{quote(branch_name, safe='')}"
        )

        existing_response = session.get(
            branch_url,
            timeout=REQUEST_TIMEOUT,
        )

        if existing_response.status_code == 200:
            existing_reference = (
                existing_response.json().get(
                    "reference",
                    existing_response.json(),
                )
            )

            logging.info(
                "Validation branch already exists. Reusing it. "
                "Current HEAD: %s",
                existing_reference.get("hash"),
            )

        elif existing_response.status_code == 404:

            create_url = f"{base_url}/trees"

            params = {
                "name": branch_name,
                "type": "BRANCH",
            }

            # Nessie requires an explicit source hash.
            source_reference = {
                "type": "BRANCH",
                "name": "main",
                "hash": main_hash,
            }

            create_response = session.post(
                create_url,
                params=params,
                json=source_reference,
                timeout=REQUEST_TIMEOUT,
            )

            if create_response.status_code not in (200, 201):
                raise RuntimeError(
                    f"Branch creation failed: "
                    f"HTTP {create_response.status_code}: "
                    f"{create_response.text[:4000]}"
                )

            logging.info(
                "Created validation branch: %s",
                branch_name,
            )

        else:
            raise RuntimeError(
                f"Could not check validation branch: "
                f"HTTP {existing_response.status_code}: "
                f"{existing_response.text[:3000]}"
            )

        # Confirm the branch exists and read its actual HEAD.
        branch_reference = get_branch_reference(
            session,
            base_url,
            branch_name,
        )

        logging.info(
            "Branch confirmed: %s, HEAD=%s",
            branch_name,
            branch_reference["hash"],
        )

        return {
            "branch_name": branch_name,
            "branch_hash": branch_reference["hash"],
            "base_url": base_url,
        }

    # -------------------------------------------------------------
    # Task 3: Create parent and child namespaces
    # -------------------------------------------------------------

    @task
    def commit_validation_namespace(branch_info):

        session, base_url = get_nessie_client()

        branch_name = branch_info["branch_name"]

        logging.info(
            "Starting namespace commits on branch: %s",
            branch_name,
        )

        # ---------------------------------------------------------
        # Step A: Check whether parent namespace already exists.
        # This makes retries safer if the parent commit succeeded
        # but the child commit failed.
        # ---------------------------------------------------------

        root_entries = get_entries(
            session,
            base_url,
            branch_name,
        )

        parent_exists = namespace_exists_in_entries(
            root_entries,
            PARENT_NAMESPACE,
        )

        if parent_exists:
            logging.info(
                "Parent namespace already exists: %s",
                ".".join(PARENT_NAMESPACE),
            )

            parent_hash = get_branch_head(
                session,
                base_url,
                branch_name,
            )

        else:
            logging.info(
                "Creating parent namespace: %s",
                ".".join(PARENT_NAMESPACE),
            )

            parent_hash = commit_namespace(
                session=session,
                base_url=base_url,
                branch_name=branch_name,
                elements=PARENT_NAMESPACE,
                properties={
                    "created_by": "airflow",
                    "validation": "nessie_e2e",
                    "dag_id": DAG_ID,
                },
                message=(
                    "Create Airflow Nessie validation parent namespace"
                ),
            )

        logging.info(
            "Parent namespace stage completed. HEAD=%s",
            parent_hash,
        )

        # ---------------------------------------------------------
        # Step B: Create child namespace.
        # Use a stable child name for this DAG run.
        # ---------------------------------------------------------

        from airflow.operators.python import get_current_context

        context = get_current_context()

        run_id = context["run_id"]

        child_suffix = hashlib.sha256(
            run_id.encode("utf-8")
        ).hexdigest()[:10]

        child_elements = [
            "airflow_validation",
            child_suffix,
        ]

        # Check if the child already exists before committing.
        child_entries = get_entries(
            session,
            base_url,
            branch_name,
            namespace="airflow_validation",
        )

        child_exists = namespace_exists_in_entries(
            child_entries,
            child_elements,
        )

        if child_exists:
            logging.info(
                "Child namespace already exists: %s",
                ".".join(child_elements),
            )

            child_hash = get_branch_head(
                session,
                base_url,
                branch_name,
            )

        else:
            logging.info(
                "Creating child namespace: %s",
                ".".join(child_elements),
            )

            child_hash = commit_namespace(
                session=session,
                base_url=base_url,
                branch_name=branch_name,
                elements=child_elements,
                properties={
                    "created_by": "airflow",
                    "validation": "nessie_e2e",
                    "dag_id": DAG_ID,
                    "run_id": run_id,
                },
                message=(
                    "Create Airflow Nessie validation child namespace"
                ),
            )

        logging.info(
            "Child namespace stage completed. HEAD=%s",
            child_hash,
        )

        return {
            "branch_name": branch_name,
            "parent_namespace": ".".join(PARENT_NAMESPACE),
            "child_namespace": ".".join(child_elements),
            "parent_commit_hash": parent_hash,
            "child_commit_hash": child_hash,
            "base_url": base_url,
        }

    # -------------------------------------------------------------
    # Task 4: Verify branch HEAD, namespace entries and history
    # -------------------------------------------------------------

    @task
    def verify_validation_namespace(commit_info):

        session, base_url = get_nessie_client()

        branch_name = commit_info["branch_name"]
        child_namespace = commit_info["child_namespace"]

        child_elements = child_namespace.split(".")

        # 1. Verify branch HEAD.
        reference = get_branch_reference(
            session,
            base_url,
            branch_name,
        )

        current_head = reference["hash"]

        expected_head = commit_info["child_commit_hash"]

        if current_head != expected_head:
            raise RuntimeError(
                "Branch HEAD mismatch. "
                f"Expected {expected_head}, got {current_head}"
            )

        logging.info(
            "Branch HEAD verification: PASS (%s)",
            current_head,
        )

        # 2. Verify parent namespace at root.
        root_entries = get_entries(
            session,
            base_url,
            branch_name,
        )

        if not namespace_exists_in_entries(
            root_entries,
            PARENT_NAMESPACE,
        ):
            raise RuntimeError(
                "Parent namespace not found in Nessie entries: "
                "airflow_validation"
            )

        logging.info("Parent namespace verification: PASS")

        # 3. Verify child namespace under its parent.
        child_entries = get_entries(
            session,
            base_url,
            branch_name,
            namespace="airflow_validation",
        )

        child_entries_text = json.dumps(
            child_entries,
            default=str,
        )

        if (
            child_elements[-1] not in child_entries_text
            or "NAMESPACE" not in child_entries_text.upper()
        ):
            raise RuntimeError(
                "Child namespace was not found in the Nessie "
                f"entries response: {child_namespace}. "
                f"Response: {child_entries_text[:3000]}"
            )

        logging.info(
            "Child namespace verification: PASS (%s)",
            child_namespace,
        )

        # 4. Verify history endpoint is accessible and contains HEAD.
        history_url = (
            f"{base_url}/trees/"
            f"{quote(branch_name, safe='')}/history"
        )

        history_response = session.get(
            history_url,
            params={"maxRecords": 20},
            timeout=REQUEST_TIMEOUT,
        )

        check_response(
            history_response,
            "Read Nessie branch commit history",
        )

        history_text = history_response.text

        if current_head not in history_text:
            raise RuntimeError(
                "Current branch HEAD was not found in the "
                "returned commit history. "
                f"HEAD={current_head}; "
                f"History response={history_text[:3000]}"
            )

        logging.info("Commit history verification: PASS")

        result = {
            "status": "SUCCESS",
            "branch": branch_name,
            "branch_head": current_head,
            "parent_namespace": "airflow_validation",
            "child_namespace": child_namespace,
            "parent_commit_hash": commit_info[
                "parent_commit_hash"
            ],
            "child_commit_hash": commit_info[
                "child_commit_hash"
            ],
        }

        logging.info(
            "NESSIE END-TO-END VALIDATION RESULT:\n%s",
            json.dumps(result, indent=2),
        )

        return result

    # -------------------------------------------------------------
    # Task dependencies
    # -------------------------------------------------------------

    connection_info = check_nessie_connection()

    branch_info = create_validation_branch(
        connection_info
    )

    commit_info = commit_validation_namespace(
        branch_info
    )

    verification = verify_validation_namespace(
        commit_info
    )


nessie_airflow_end_to_end_validation()
