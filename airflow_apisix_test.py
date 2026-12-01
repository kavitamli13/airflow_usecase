
from datetime import datetime, timedelta

import requests

from airflow import DAG
from airflow.operators.python import PythonOperator


APISIX_BASE_URL = (
    "http://apisix-gateway.apisix.svc.cluster.local"
)

TIMEOUT = 15


def test_hello_api():
    url = f"{APISIX_BASE_URL}/api/v1/hello"

    response = requests.get(url, timeout=TIMEOUT)

    assert response.status_code == 200, (
        f"Expected 200, received {response.status_code}"
    )

    data = response.json()

    assert data["status"] == "success"
    assert data["message"] == "Hello from APISIX test API"

    print("PASS: APISIX hello API")
    print(data)


def test_data_api():
    url = f"{APISIX_BASE_URL}/api/v1/data"

    response = requests.get(url, timeout=TIMEOUT)

    assert response.status_code == 200

    data = response.json()

    assert data["total"] == 3
    assert len(data["records"]) == 3

    expected_names = {"Kafka", "Trino", "Airflow"}
    actual_names = {
        record["name"] for record in data["records"]
    }

    assert actual_names == expected_names

    print("PASS: APISIX data API")
    print(data)


def test_backend_error():
    url = f"{APISIX_BASE_URL}/api/v1/status/500"

    response = requests.get(url, timeout=TIMEOUT)

    assert response.status_code == 500, (
        f"Expected 500, received {response.status_code}"
    )

    assert response.json()["requested_status"] == 500

    print("PASS: Backend HTTP 500 handling")


def test_not_found():
    url = f"{APISIX_BASE_URL}/api/v1/not-found"

    response = requests.get(url, timeout=TIMEOUT)

    assert response.status_code == 404

    assert response.json()["error"] == "Endpoint not found"

    print("PASS: Backend HTTP 404 handling")


default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


with DAG(
    dag_id="apisix_gateway_functionality_validation",
    default_args=default_args,
    description="Validate Apache APISIX API Gateway functionality",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["apisix", "api-gateway", "integration-validation"],
) as dag:

    hello = PythonOperator(
        task_id="test_hello_api",
        python_callable=test_hello_api,
    )

    data = PythonOperator(
        task_id="test_data_api",
        python_callable=test_data_api,
    )

    backend_error = PythonOperator(
        task_id="test_backend_error",
        python_callable=test_backend_error,
    )

    not_found = PythonOperator(
        task_id="test_not_found",
        python_callable=test_not_found,
    )

    hello >> data >> backend_error >> not_found
