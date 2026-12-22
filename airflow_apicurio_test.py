"""
Apicurio Registry 3.x smoke test (Core REST API v3), driven from Airflow.

Checks: API reachability, schema registration, read back, compatible new
version, rejection of an incompatible version, cleanup.

Environment variables:
  APICURIO_URL    e.g. http://<service>.<namespace>.svc.cluster.local:8080
  APICURIO_TOKEN  Bearer token, only if authentication is enabled
"""
import json
import os
import uuid
from datetime import datetime, timedelta

try:  # Airflow 3
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2.7+
    from airflow.decorators import dag, task

BASE_URL = os.getenv("APICURIO_URL", "http://apicurio-registry.apicurio.svc.cluster.local:8080")
GROUP = "airflow-smoke-test"


def call(method, path, expected=(200, 204), **kwargs):
    import requests

    try:  # Airflow 3
        from airflow.sdk import BaseHook
    except ImportError:  # Airflow 2
        from airflow.hooks.base import BaseHook

    conn = BaseHook.get_connection("apicurio_default")
    headers = {"Authorization": f"Bearer {conn.password}"} if conn.password else {}
    base = f"{conn.schema or 'http'}://{conn.host}:{conn.port or 8080}"
    url = f"{base}/apis/registry/v3{path}"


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
        call("POST", f"/groups/{GROUP}/artifacts/{artifact}/versions",
             expected=(409,), json={"version": "3", "content": avro([SYMBOL, price])})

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
