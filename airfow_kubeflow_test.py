
"""
Kubeflow Customer Churn Prediction Integration DAG

Airflow:
  Namespace: data-platform
  Version: 2.11.0

Kubeflow Pipelines:
  Namespace: test-namespace
  Version: 2.16.0
  API: http://ml-pipeline.test-namespace.svc.cluster.local:8888

Workflow:
  1. Check Kubeflow API
  2. Compile a KFP v2 pipeline
  3. Submit the pipeline
  4. Train a Scikit-learn churn classifier
  5. Evaluate the model
  6. Wait for completion and report metrics
"""

import json
import logging
import os
import tempfile

import requests

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator


KFP_ENDPOINT = (
    "http://ml-pipeline.test-namespace.svc.cluster.local:8888"
)

KFP_EXPERIMENT = "Customer Churn Prediction"

logger = logging.getLogger(__name__)


def run_kubeflow_customer_churn_pipeline(**context):

    # ---------------------------------------------------------
    # 1. Import Kubeflow SDK
    # ---------------------------------------------------------

    try:
        from kfp import Client, compiler, dsl
    except ImportError as exc:
        raise RuntimeError(
            "Kubeflow Pipelines SDK is missing. "
            "Install kfp==2.13.0 in the Airflow worker image."
        ) from exc

    logger.info("Kubeflow endpoint: %s", KFP_ENDPOINT)

    # ---------------------------------------------------------
    # 2. Validate Kubeflow API
    # ---------------------------------------------------------

    session = requests.Session()
    session.trust_env = False

    health_url = f"{KFP_ENDPOINT}/apis/v2beta1/healthz"

    response = session.get(
        health_url,
        timeout=20
    )

    response.raise_for_status()

    health = response.json()

    logger.info(
        "Kubeflow API health: %s",
        json.dumps(health)
    )

    if health.get("tag_name") != "2.16.0":
        logger.warning(
            "Expected KFP 2.16.0; API reports %s",
            health.get("tag_name")
        )

    # ---------------------------------------------------------
    # 3. Define Kubeflow component
    # ---------------------------------------------------------

    @dsl.component(
        base_image="python:3.11-slim",
        packages_to_install=[
            "numpy==2.1.3",
            "scikit-learn==1.5.2",
            "joblib==1.4.2"
        ]
    )
    def train_customer_churn_model() -> str:

        import json
        import logging

        import joblib
        import numpy as np

        from sklearn.ensemble import RandomForestClassifier
        from sklearn.metrics import (
            accuracy_score,
            precision_score,
            recall_score,
            f1_score
        )
        from sklearn.model_selection import train_test_split

        logging.basicConfig(level=logging.INFO)

        logger = logging.getLogger("customer-churn")

        # -----------------------------------------------------
        # Generate synthetic customer dataset
        # -----------------------------------------------------

        logger.info("Generating customer dataset")

        rng = np.random.default_rng(42)

        samples = 1200

        tenure = rng.integers(1, 73, samples)
        monthly_charges = rng.uniform(25, 120, samples)
        support_tickets = rng.integers(0, 9, samples)
        usage = rng.uniform(1, 100, samples)

        contract = rng.choice(
            [1, 12, 24],
            size=samples,
            p=[0.45, 0.35, 0.20]
        )

        X = np.column_stack([
            tenure,
            monthly_charges,
            support_tickets,
            usage,
            contract
        ])

        # Generate a realistic synthetic churn signal.
        risk = (
            (tenure < 12) * 1.1
            + (support_tickets >= 4) * 0.9
            + (monthly_charges > 85) * 0.5
            + (contract == 1) * 0.9
            - (contract == 24) * 0.5
            + rng.normal(0, 0.6, samples)
        )

        y = (risk > 1.8).astype(int)

        logger.info(
            "Dataset generated: %d records",
            samples
        )

        logger.info(
            "Churn distribution: %s",
            np.bincount(y).tolist()
        )

        # -----------------------------------------------------
        # Split training and testing datasets
        # -----------------------------------------------------

        X_train, X_test, y_train, y_test = train_test_split(
            X,
            y,
            test_size=0.20,
            random_state=42,
            stratify=y
        )

        logger.info(
            "Training samples: %d",
            len(X_train)
        )

        logger.info(
            "Testing samples: %d",
            len(X_test)
        )

        # -----------------------------------------------------
        # Train Random Forest classifier
        # -----------------------------------------------------

        logger.info("Starting Random Forest training")

        model = RandomForestClassifier(
            n_estimators=100,
            max_depth=8,
            min_samples_split=5,
            random_state=42,
            n_jobs=1
        )

        model.fit(X_train, y_train)

        logger.info("Model training completed")

        # -----------------------------------------------------
        # Evaluate model
        # -----------------------------------------------------

        predictions = model.predict(X_test)

        metrics = {
            "accuracy": round(
                float(accuracy_score(y_test, predictions)), 4
            ),
            "precision": round(
                float(
                    precision_score(
                        y_test,
                        predictions,
                        zero_division=0
                    )
                ), 4
            ),
            "recall": round(
                float(
                    recall_score(
                        y_test,
                        predictions,
                        zero_division=0
                    )
                ), 4
            ),
            "f1_score": round(
                float(
                    f1_score(
                        y_test,
                        predictions,
                        zero_division=0
                    )
                ), 4
            ),
            "training_samples": int(len(X_train)),
            "testing_samples": int(len(X_test)),
            "total_samples": int(samples)
        }

        logger.info(
            "Model evaluation results: %s",
            json.dumps(metrics)
        )

        # -----------------------------------------------------
        # Save model within the execution container
        # -----------------------------------------------------

        model_path = "/tmp/customer_churn_model.joblib"

        joblib.dump(model, model_path)

        logger.info(
            "Model saved temporarily at %s",
            model_path
        )

        # Return metrics as a KFP pipeline output parameter.
        # This makes them available in the pipeline run output.
        return json.dumps(metrics)

    # ---------------------------------------------------------
    # 4. Define Kubeflow Pipeline
    # ---------------------------------------------------------

    @dsl.pipeline(
        name="customer-churn-prediction",
        description=(
            "Train and evaluate a customer churn "
            "classification model using Scikit-learn"
        )
    )
    def customer_churn_pipeline():

        training_task = train_customer_churn_model()

        training_task.set_display_name(
            "Train and Evaluate Churn Model"
        )

        training_task.set_cpu_request("500m")
        training_task.set_memory_request("1Gi")

        training_task.set_cpu_limit("1")
        training_task.set_memory_limit("2Gi")

    # ---------------------------------------------------------
    # 5. Compile pipeline
    # ---------------------------------------------------------

    with tempfile.TemporaryDirectory() as temp_dir:

        pipeline_file = os.path.join(
            temp_dir,
            "customer_churn_pipeline.yaml"
        )

        compiler.Compiler().compile(
            pipeline_func=customer_churn_pipeline,
            package_path=pipeline_file
        )

        logger.info(
            "Kubeflow pipeline compiled: %s",
            pipeline_file
        )

        # -----------------------------------------------------
        # 6. Connect to Kubeflow and submit pipeline
        # -----------------------------------------------------

        kfp_client = Client(
            host=KFP_ENDPOINT
        )

        airflow_run_id = context["run_id"]

        run_name = (
            "customer-churn-"
            + airflow_run_id.replace(":", "-").replace("/", "-")
        )

        logger.info(
            "Submitting pipeline: %s",
            run_name
        )

        run = kfp_client.create_run_from_pipeline_package(
            pipeline_file=pipeline_file,
            arguments={},
            run_name=run_name,
            experiment_name=KFP_EXPERIMENT
        )

        run_id = run.run_id

        logger.info(
            "Kubeflow pipeline submitted successfully. Run ID: %s",
            run_id
        )

        # -----------------------------------------------------
        # 7. Wait for pipeline execution
        # -----------------------------------------------------

        logger.info(
            "Waiting for Kubeflow pipeline execution..."
        )

        kfp_client.wait_for_run_completion(
            run_id=run_id,
            timeout=7200
        )

        final_run = kfp_client.get_run(run_id)

        final_state = final_run.state

        logger.info(
            "Kubeflow final run state: %s",
            final_state
        )

        logger.info(
            "Kubeflow run ID: %s",
            run_id
        )

        # -----------------------------------------------------
        # 8. Validate final status
        # -----------------------------------------------------

        if final_state != "SUCCEEDED":
            raise RuntimeError(
                "Kubeflow pipeline did not succeed. "
                f"Run ID: {run_id}, State: {final_state}"
            )

        logger.info(
            "Customer Churn Prediction pipeline completed successfully"
        )

        logger.info(
            "Kubeflow run details: %s",
            KFP_ENDPOINT + "/#/runs/details/" + run_id
        )


# =============================================================
# Airflow DAG definition
# =============================================================

default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=2)
}


with DAG(
    dag_id="kubeflow_customer_churn_pipeline",
    description=(
        "Submit and execute a Customer Churn ML pipeline "
        "through Kubeflow Pipelines"
    ),
    default_args=default_args,
    start_date=datetime(2026, 12, 18),
    schedule=None,
    catchup=False,
    tags=[
        "kubeflow",
        "ml",
        "machine-learning",
        "customer-churn"
    ]
) as dag:

    execute_kubeflow_pipeline = PythonOperator(
        task_id="execute_customer_churn_pipeline",
        python_callable=run_kubeflow_customer_churn_pipeline,
        execution_timeout=timedelta(hours=2)
    )
