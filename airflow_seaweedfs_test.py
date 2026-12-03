
from __future__ import annotations

import hashlib
import json
import logging
from datetime import timedelta

import boto3
import pendulum

from botocore.config import Config
from botocore.exceptions import ClientError

from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from airflow.utils.trigger_rule import TriggerRule


DAG_ID = "seaweedfs_airflow_end_to_end_validation"
CONNECTION_ID = "seaweedfs_default"

BUCKET_NAME = "mlpipeline"
OBJECT_PREFIX = "airflow-integration-validation"

AWS_REGION = "us-east-1"
SOCKET_TIMEOUT = 20


def get_s3_client():
    """
    Build an S3 client from the Airflow connection.
    Credentials are never logged.
    """
    conn = BaseHook.get_connection(CONNECTION_ID)
    extras = conn.extra_dejson or {}

    endpoint_url = extras.get("endpoint_url")

    if not endpoint_url:
        scheme = conn.schema or "http"
        host = conn.host or "seaweedfs.kubeflow.svc.cluster.local"
        port = conn.port or 8333
        endpoint_url = f"{scheme}://{host}:{port}"

    if not conn.login or not conn.password:
        raise ValueError(
            f"Airflow connection '{CONNECTION_ID}' must contain "
            "an access key in Login and a secret key in Password"
        )

    region = extras.get("region_name", AWS_REGION)
    signature_version = extras.get("signature_version", "s3v4")
    addressing_style = extras.get("addressing_style", "path")

    s3_config = Config(
        signature_version=signature_version,
        s3={"addressing_style": addressing_style},
        connect_timeout=SOCKET_TIMEOUT,
        read_timeout=SOCKET_TIMEOUT,
        retries={
            "max_attempts": 3,
            "mode": "standard",
        },
    )

    client = boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=conn.login,
        aws_secret_access_key=conn.password,
        region_name=region,
        use_ssl=extras.get("ssl", endpoint_url.startswith("https://")),
        verify=extras.get("verify", True),
        config=s3_config,
    )

    logging.info("SeaweedFS S3 endpoint: %s", endpoint_url)
    logging.info("S3 bucket under test: %s", BUCKET_NAME)

    return client


@dag(
    dag_id=DAG_ID,
    description="End-to-end SeaweedFS S3 integration validation",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-platform",
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
    },
    tags=["integration-validation", "seaweedfs", "s3"],
)
def seaweedfs_airflow_end_to_end_validation():

    @task
    def upload_test_object():
        context = __import__(
            "airflow.operators.python",
            fromlist=["get_current_context"],
        ).get_current_context()

        run_id = context["run_id"]
        run_suffix = hashlib.sha256(
            run_id.encode("utf-8")
        ).hexdigest()[:16]

        object_key = (
            f"{OBJECT_PREFIX}/seaweedfs-e2e-{run_suffix}.json"
        )

        payload = {
            "test": "airflow-seaweedfs-e2e",
            "status": "success",
            "run_id": run_id,
            "validation": "upload-download-checksum-delete",
        }

        body = json.dumps(
            payload,
            sort_keys=True,
            indent=2,
        ).encode("utf-8")

        checksum = hashlib.sha256(body).hexdigest()

        s3 = get_s3_client()

        # Confirm that the existing bucket is accessible.
        s3.head_bucket(Bucket=BUCKET_NAME)

        response = s3.put_object(
            Bucket=BUCKET_NAME,
            Key=object_key,
            Body=body,
            ContentType="application/json",
            Metadata={
                "sha256": checksum,
                "source": "airflow",
            },
        )

        etag = response.get("ETag", "").strip('"')

        logging.info("S3 object uploaded successfully")
        logging.info("Bucket: %s", BUCKET_NAME)
        logging.info("Object key: %s", object_key)
        logging.info("SHA-256: %s", checksum)
        logging.info("ETag: %s", etag)

        return {
            "bucket": BUCKET_NAME,
            "object_key": object_key,
            "checksum": checksum,
            "etag": etag,
        }

    @task
    def download_and_verify_object(upload_result):
        bucket = upload_result["bucket"]
        object_key = upload_result["object_key"]
        expected_checksum = upload_result["checksum"]

        s3 = get_s3_client()

        response = s3.get_object(
            Bucket=bucket,
            Key=object_key,
        )

        downloaded_body = response["Body"].read()
        actual_checksum = hashlib.sha256(
            downloaded_body
        ).hexdigest()

        if actual_checksum != expected_checksum:
            raise AssertionError(
                "SHA-256 checksum mismatch: "
                f"expected={expected_checksum}, "
                f"actual={actual_checksum}"
            )

        downloaded_payload = json.loads(
            downloaded_body.decode("utf-8")
        )

        if downloaded_payload.get("test") != "airflow-seaweedfs-e2e":
            raise AssertionError(
                "Downloaded object content does not match expected payload"
            )

        if downloaded_payload.get("status") != "success":
            raise AssertionError(
                "Downloaded object contains an unexpected status"
            )

        metadata = response.get("Metadata", {})

        if metadata.get("sha256") != expected_checksum:
            raise AssertionError(
                "S3 object metadata checksum does not match"
            )

        logging.info("S3 object downloaded successfully")
        logging.info("Downloaded size: %d bytes", len(downloaded_body))
        logging.info("SHA-256 verification: PASS")
        logging.info("Object content verification: PASS")
        logging.info("Object metadata verification: PASS")

        return {
            "object_key": object_key,
            "downloaded_size": len(downloaded_body),
            "checksum_verified": True,
            "content_verified": True,
        }

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def delete_and_confirm_cleanup(upload_result):
        if not upload_result:
            logging.warning(
                "No upload result found. Nothing to clean up."
            )
            return {
                "cleanup": "skipped",
                "reason": "No object key was produced",
            }

        bucket = upload_result["bucket"]
        object_key = upload_result["object_key"]

        s3 = get_s3_client()

        # Delete the test object.
        s3.delete_object(
            Bucket=bucket,
            Key=object_key,
        )

        logging.info("Delete request completed for %s", object_key)

        # Confirm that the object no longer exists.
        try:
            s3.head_object(
                Bucket=bucket,
                Key=object_key,
            )
        except ClientError as exc:
            error_code = str(
                exc.response.get("Error", {}).get("Code", "")
            )
            status_code = exc.response.get(
                "ResponseMetadata", {}
            ).get("HTTPStatusCode")

            if error_code in ("404", "NoSuchKey", "NotFound") or status_code == 404:
                logging.info(
                    "Object deletion verification: PASS"
                )
                return {
                    "cleanup": "success",
                    "object_deleted": True,
                    "object_key": object_key,
                }

            raise

        raise AssertionError(
            f"Object still exists after deletion: {object_key}"
        )

    upload = upload_test_object()
    verify = download_and_verify_object(upload)
    cleanup = delete_and_confirm_cleanup(upload)

    verify >> cleanup


seaweedfs_airflow_end_to_end_validation()
