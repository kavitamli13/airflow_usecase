
"""
DAG: airflow_mlflow_integration

Use case:
1. Test MLflow connectivity.
2. Create or retrieve an MLflow experiment.
3. Create an MLflow run.
4. Log model parameters and metrics.
5. Retrieve and verify the logged results.
"""

import json
import logging
import time

import requests

from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from airflow.exceptions import AirflowException
from airflow.utils.dates import days_ago

logger = logging.getLogger(__name__)

CONNECTION_ID = "mlflow_default"
EXPERIMENT_NAME = "airflow-integration-test"


def get_mlflow_session():

    connection = BaseHook.get_connection(CONNECTION_ID)

    scheme = connection.schema or "http"
    host = connection.host
    port = connection.port or 5000

    base_url = f"{scheme}://{host}:{port}"

    session = requests.Session()

    # Avoid unintended environment proxy settings
    session.trust_env = False

    if connection.login:
        session.auth = (
            connection.login,
            connection.password or ""
        )

    session.headers.update({
        "Content-Type": "application/json"
    })

    return session, base_url


@dag(
    dag_id="airflow_mlflow_integration",
    description="Validate MLflow connectivity and experiment tracking",
    schedule=None,
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["integration", "mlflow", "machine-learning"],
)
def mlflow_integration():

    # --------------------------------------------------
    # TASK 1: TEST CONNECTION
    # --------------------------------------------------

    @task
    def test_mlflow_connection():

        session, base_url = get_mlflow_session()

        logger.info("Connecting to MLflow: %s", base_url)

        try:
            response = session.get(
                f"{base_url}/health",
                timeout=15
            )

            response.raise_for_status()

            logger.info(
                "MLflow health response: %s",
                response.text
            )

            return {
                "base_url": base_url,
                "status": "CONNECTED"
            }

        except requests.RequestException as exc:

            raise AirflowException(
                f"MLflow connection failed: {exc}"
            )

    # --------------------------------------------------
    # TASK 2: CREATE EXPERIMENT AND LOG MODEL RESULTS
    # --------------------------------------------------

    @task
    def create_experiment_and_log_results(connection_result):

        session, base_url = get_mlflow_session()

        logger.info("Creating/retrieving MLflow experiment")

        # Get existing experiment
        response = session.get(
            f"{base_url}/api/2.0/mlflow/experiments/get-by-name",
            params={"experiment_name": EXPERIMENT_NAME},
            timeout=15
        )

        if response.status_code == 404:

            # Create experiment if it does not exist
            response = session.post(
                f"{base_url}/api/2.0/mlflow/experiments/create",
                json={"name": EXPERIMENT_NAME},
                timeout=15
            )

            response.raise_for_status()

            experiment_id = response.json()["experiment_id"]

            logger.info(
                "Created experiment ID: %s",
                experiment_id
            )

        else:

            response.raise_for_status()

            experiment_id = (
                response.json()["experiment"]["experiment_id"]
            )

            logger.info(
                "Using existing experiment ID: %s",
                experiment_id
            )

        # Sample ML model parameters and metrics
        parameters = {
            "algorithm": "RandomForest",
            "n_estimators": "100",
            "max_depth": "5",
            "test_dataset": "sample_dataset"
        }

        metrics = {
            "accuracy": 0.92,
            "loss": 0.08,
            "epochs": 10
        }

        # Create MLflow run
        response = session.post(
            f"{base_url}/api/2.0/mlflow/runs/create",
            json={
                "experiment_id": experiment_id,
                "start_time": int(time.time() * 1000),
                "tags": [
                    {
                        "key": "source",
                        "value": "airflow"
                    },
                    {
                        "key": "use_case",
                        "value": "integration_validation"
                    }
                ]
            },
            timeout=15
        )

        response.raise_for_status()

        run_id = response.json()["run"]["info"]["run_id"]

        logger.info("Created MLflow run: %s", run_id)

        # Log parameters
        for key, value in parameters.items():

            response = session.post(
                f"{base_url}/api/2.0/mlflow/runs/log-parameter",
                json={
                    "run_id": run_id,
                    "key": key,
                    "value": value
                },
                timeout=15
            )

            response.raise_for_status()

        # Log metrics
        for key, value in metrics.items():

            response = session.post(
                f"{base_url}/api/2.0/mlflow/runs/log-metric",
                json={
                    "run_id": run_id,
                    "key": key,
                    "value": value,
                    "timestamp": int(time.time() * 1000),
                    "step": 1
                },
                timeout=15
            )

            response.raise_for_status()

        logger.info("Successfully logged parameters and metrics")

        return {
            "experiment_id": experiment_id,
            "run_id": run_id,
            "parameters": parameters,
            "metrics": metrics
        }

    # --------------------------------------------------
    # TASK 3: VERIFY LOGGED RESULTS
    # --------------------------------------------------

    
    # --------------------------------------------------
    # TASK 3: VERIFY LOGGED RESULTS
    # --------------------------------------------------

    @task
    def verify_mlflow_results(experiment_result):

        session, base_url = get_mlflow_session()

        run_id = experiment_result["run_id"]

        response = session.get(
            f"{base_url}/api/2.0/mlflow/runs/get",
            params={"run_id": run_id},
            timeout=15
        )

        response.raise_for_status()

        run = response.json()["run"]

        # MLflow returns params and metrics as lists.
        # Convert them into dictionaries for validation.
        logged_params = {
            item["key"]: item["value"]
            for item in run["data"].get("params", [])
        }

        logged_metrics = {
            item["key"]: item["value"]
            for item in run["data"].get("metrics", [])
        }

        logger.info("Retrieved parameters: %s", logged_params)
        logger.info("Retrieved metrics: %s", logged_metrics)

        # Validate parameters
        for key, expected in experiment_result["parameters"].items():

            actual = logged_params.get(key)

            if actual != expected:
                raise AirflowException(
                    f"Parameter mismatch: {key}. "
                    f"Expected={expected}, Actual={actual}"
                )

        # Validate metrics
        for key, expected in experiment_result["metrics"].items():

            actual = logged_metrics.get(key)

            if actual is None or float(actual) != float(expected):
                raise AirflowException(
                    f"Metric mismatch: {key}. "
                    f"Expected={expected}, Actual={actual}"
                )

        logger.info("All MLflow results verified successfully")

        # Mark run as finished
        response = session.post(
            f"{base_url}/api/2.0/mlflow/runs/update",
            json={
                "run_id": run_id,
                "status": "FINISHED",
                "end_time": int(time.time() * 1000)
            },
            timeout=15
        )

        response.raise_for_status()

        result = {
            "status": "SUCCESS",
            "experiment_id": experiment_result["experiment_id"],
            "run_id": run_id,
            "logged_parameters": logged_params,
            "logged_metrics": logged_metrics
        }

        logger.info(
            "FINAL MLflow VALIDATION RESULT:\n%s",
            json.dumps(result, indent=2)
        )

        return result

    # --------------------------------------------------
    # TASK DEPENDENCIES
    # --------------------------------------------------

    connection = test_mlflow_connection()

    experiment = create_experiment_and_log_results(connection)

    verify_mlflow_results(experiment)


mlflow_integration()
