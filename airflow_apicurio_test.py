"""
Apicurio Registry 3.x smoke test (Core REST API v3), driven from Airflow.

Checks: API reachability, schema registration, read back, compatible new
version, rejection of an incompatible version, cleanup.

Airflow connection "apicurio_default" (type HTTP): Schema (http/https), Host,
Port, and Password (bearer token, only if authentication is enabled).

Updated V3
"""
import json
import uuid
from datetime import datetime, timedelta

try:  # Airflow 3
    from airflow.sdk import BaseHook, dag, task
except ImportError:  # Airflow 2.7+
    from airflow.decorators import dag, task
    from airflow.hooks.base import BaseHook

CONN_ID = "apicurio_default"
GROUP = "airflow-smoke-test"


def call(method, path, expected=(200, 204), **kwargs):
    import requests

    conn = BaseHook.get_connection(CONN_ID)
    headers = {"Authorization": f"Bearer {conn.password}"} if conn.password else {}
    host = conn.host if "://" in conn.host else f"{conn.schema or 'http'}://{conn.host}"
    if conn.port:
        host = f"{host.rstrip('/')}:{conn.port}"
    url = f"{host.rstrip('/')}/apis/registry/v3{path}"
    response = requests.request(method, url, headers=headers, timeout=30, **kwargs)
    print(method, url, response.status_code)
    if response.status_code not in expected:
        raise AssertionError(f"Expected {expected}, got {response.status_code}: {response.text[:500]}")
    return response


def avro(fields):
    """Wrap an Avro record definition in the API's content object."""
    schema = {"type": "record", "name": "Price", "namespace": "smoke", "fields": fields}
    return {"content": json.dumps(schema), "contentType": "application/json"}


SYMBOL = {"name": "symbol", "type": "string"}


@dag(
    dag_id="apicurio_smoke_test",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["apicurio", "smoke-test"],
)
def apicurio_smoke_test():

    @task
    def check_api():
        print(call("GET", "/system/info").json())

    @task
    def register_schema() -> str:
        artifact = f"price-{uuid.uuid4().hex[:8]}"  # unique per run
        call("POST", f"/groups/{GROUP}/artifacts", json={
            "artifactId": artifact,
            "artifactType": "AVRO",
            "firstVersion": {"version": "1", "content": avro([SYMBOL])},
        })
        call("POST", f"/groups/{GROUP}/artifacts/{artifact}/rules",
             json={"ruleType": "COMPATIBILITY", "config": "BACKWARD"})
        return artifact

    @task
    def read_schema(artifact: str):
        body = call("GET", f"/groups/{GROUP}/artifacts/{artifact}/versions/1/content").json()
        assert body["fields"] == [SYMBOL], f"Unexpected schema: {body}"

    @task
    def add_compatible_version(artifact: str):
        # A new field with a default is backward compatible
        currency = {"name": "currency", "type": "string", "default": "INR"}
        call("POST", f"/groups/{GROUP}/artifacts/{artifact}/versions",
             json={"version": "2", "content": avro([SYMBOL, currency])})

    @task
    def reject_incompatible_version(artifact: str):
        # A new required field without a default must be refused
        price = {"name": "price", "type": "double"}
        response = call("POST", f"/groups/{GROUP}/artifacts/{artifact}/versions",
                        expected=(400, 409), json={"version": "3", "content": avro([SYMBOL, price])})
        # A 400 can also mean a malformed request, so confirm the rule caused it
        error = response.json()
        assert error.get("name") == "RuleViolationException", f"Rejected for another reason: {error}"

    @task
    def cleanup(artifact):
        if artifact:
            # 405 means artifact deletion is disabled on the server (the 3.x default)
            call("DELETE", f"/groups/{GROUP}/artifacts/{artifact}", expected=(204, 405))

    api = check_api()
    artifact = register_schema()
    api >> artifact

    read = read_schema(artifact)
    good = add_compatible_version(artifact)
    bad = reject_incompatible_version(artifact)
    read >> good >> bad >> cleanup(artifact).as_teardown()


apicurio_smoke_test()
