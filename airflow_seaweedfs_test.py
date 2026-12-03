
from __future__ import annotations

import hashlib
import logging
import uuid
from datetime import timedelta

import boto3
import pendulum

from botocore.client import Config
from botocore.exceptions import ClientError

from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook


DAG_ID = "seaweedfs_airflow_end_to_end_validation"
CONNECTION_ID = "seaweedfs_default"

TEST_CONTENT = (
    b"Airflow SeaweedFS S3 integration validation\n"
    b"Testing upload, download, checksum and deletion.\n"
)


def get_s3_client():
    conn = BaseHook.get_connection(CONNECTION_ID)

    extras = conn.extra_dejson

    if not conn.login or not conn.password:
        raise ValueError(
            f"Missing S3 access key or secret key in {CONNECTION_ID}"
        )

    endpoint_url = extras.get("endpoint_url")
    if not endpoint_url:
        raise ValueError("Missing endpoint_url in Airflow connection Extra")

    client = boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=conn.login,
        aws_secret_access_key=conn.password,
        region_name=extras.get("region_name", "us-east-1"),
        config=Config(
            signature_version=extras.get(
                "signature_version", "s3v4"
            ),
            s3={
                "addressing_style": extras.get(
                    "addressing_style", "path"
                )
            },
            connect_timeout=10,
            read_timeout=30,
            retries={
                "max_attempts": 3,
                "mode": "standard",
            },
        ),
        use_ssl=extras.get("use_ssl", False),
    )

    return client


@dag(
    dag_id=DAG_ID,
    description="End-to-end Airflow integration validation for SeaweedFS S3",
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Kolkata"),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "data-platform",
        "retries": 0,
    },
    tags=["integration-validation", "seaweedfs", "s3"],
)
def seaweedfs_airflow_validation():

    @task
    def validate_seaweedfs_s3():

        s3 = get_s3_client()

        run_suffix = uuid.uuid4().hex[:12]

        bucket_name = f"airflow-validation-{run_suffix}"
        object_key = f"integration-test/{run_suffix}/validation.txt"

        expected_checksum = hashlib.sha256(
            TEST_CONTENT
        ).hexdigest()

        bucket_created = False
        object_uploaded = False

        logging.info("Starting SeaweedFS S3 validation")
        logging.info("Endpoint: %s", s3.meta.endpoint_url)
        logging.info("Temporary bucket: %s", bucket_name)
        logging.info("Test object: %s", object_key)

        try:
            # 1. Verify authentication and S3 connectivity
            response = s3.list_buckets()

            logging.info(
                "S3 authentication successful. Existing bucket count: %d",
                len(response.get("Buckets", [])),
            )

            # 2. Create a unique temporary bucket
            s3.create_bucket(Bucket=bucket_name)
            bucket_created = True

            logging.info("PASS: Temporary bucket created")

            # 3. Upload test object
            s3.put_object(
                Bucket=bucket_name,
                Key=object_key,
                Body=TEST_CONTENT,
                ContentType="text/plain",
                Metadata={
                    "integration-test": "airflow-seaweedfs",
                    "run-id": run_suffix,
                },
            )

            object_uploaded = True

            logging.info("PASS: Object uploaded")

            # 4. Verify object metadata
            metadata = s3.head_object(
                Bucket=bucket_name,
                Key=object_key,
            )

            if metadata["ContentLength"] != len(TEST_CONTENT):
                raise AssertionError(
                    "Uploaded object size does not match expected size"
                )

            if metadata.get("Metadata", {}).get(
                "integration-test"
            ) != "airflow-seaweedfs":
                raise AssertionError(
                    "Uploaded object metadata does not match"
                )

            logging.info(
                "PASS: Object metadata verified. Size: %d bytes",
                metadata["ContentLength"],
            )

            # 5. Download and verify content
            downloaded = s3.get_object(
                Bucket=bucket_name,
                Key=object_key,
            )

            downloaded_content = downloaded["Body"].read()
            downloaded_checksum = hashlib.sha256(
                downloaded_content
            ).hexdigest()

            if downloaded_content != TEST_CONTENT:
                raise AssertionError(
                    "Downloaded object content does not match uploaded content"
                )

            if downloaded_checksum != expected_checksum:
                raise AssertionError(
                    "SHA-256 checksum verification failed"
                )

            logging.info(
                "PASS: Download and SHA-256 checksum verified: %s",
                downloaded_checksum,
            )

            # 6. Delete object
            s3.delete_object(
                Bucket=bucket_name,
                Key=object_key,
            )

            object_uploaded = False

            # Verify object no longer exists
            try:
                s3.head_object(
                    Bucket=bucket_name,
                    Key=object_key,
                )
                raise AssertionError(
                    "Object still exists after deletion"
                )

            except ClientError as exc:
                status_code = exc.response.get(
                    "ResponseMetadata", {}
                ).get("HTTPStatusCode")

                error_code = exc.response.get(
                    "Error", {}
                ).get("Code")

                if status_code != 404 and error_code not in (
                    "NoSuchKey",
                    "NotFound",
                ):
                    raise

            logging.info("PASS: Object deletion verified")

            # 7. Delete temporary bucket
            s3.delete_bucket(Bucket=bucket_name)
            bucket_created = False

            logging.info("PASS: Temporary bucket deleted")

            logging.info(
                "SEAWEEDFS E2E VALIDATION SUCCESSFUL"
            )

            return {
                "status": "SUCCESS",
                "bucket": bucket_name,
                "object": object_key,
                "sha256": downloaded_checksum,
                "uploaded_bytes": len(TEST_CONTENT),
                "object_deleted": True,
                "bucket_deleted": True,
            }

        finally:
            # Best-effort cleanup if an intermediate step fails
            if bucket_created:
                try:
                    if object_uploaded:
                        s3.delete_object(
                            Bucket=bucket_name,
                            Key=object_key,
                        )

                    s3.delete_bucket(Bucket=bucket_name)

                    logging.info(
                        "Best-effort cleanup completed for %s",
                        bucket_name,
                    )

                except Exception:
                    logging.exception(
                        "Cleanup failed for temporary bucket %s",
                        bucket_name,
                    )

    validate_seaweedfs_s3()


seaweedfs_airflow_validation()
