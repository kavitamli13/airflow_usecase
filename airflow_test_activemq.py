
# activemq_integration_test.py

from datetime import datetime, timezone
import json
import logging
import threading
import uuid

import stomp

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook


class ActiveMQListener(stomp.ConnectionListener):

    def __init__(self, expected_execution_id):
        self.expected_execution_id = expected_execution_id
        self.received_message = None
        self.message_received = threading.Event()

    def on_message(self, frame):
        try:
            message = json.loads(frame.body)

            if message.get("execution_id") == self.expected_execution_id:
                self.received_message = message
                self.message_received.set()

        except Exception:
            logging.getLogger("airflow.task").exception(
                "Failed to process received message"
            )

    def on_error(self, frame):
        logging.getLogger("airflow.task").error(
            "ActiveMQ error: %s", frame.body
        )


def test_activemq_operations():

    logger = logging.getLogger("airflow.task")

    connection = BaseHook.get_connection("activemq_default")

    host = connection.host
    port = connection.port or 61616
    username = connection.login
    password = connection.password

    extra = connection.extra_dejson

    queue = extra.get(
        "queue",
        "/queue/airflow-validation-queue"
    )

    timeout = int(extra.get("timeout", 15))

    logger.info("Connecting to ActiveMQ: %s:%s", host, port)

    conn = stomp.Connection12(
        [(host, port)],
        heartbeats=(10000, 10000)
    )

    execution_id = str(uuid.uuid4())

    listener = ActiveMQListener(execution_id)

    conn.set_listener("airflow-listener", listener)

    try:

        # 1. Establish connection
        conn.connect(
            login=username or "",
            passcode=password or "",
            wait=True
        )

        assert conn.is_connected(), "ActiveMQ connection failed"

        logger.info("STEP 1 PASSED: ActiveMQ connection established")

        # 2. Subscribe to queue
        subscription_id = "airflow-validation"

        conn.subscribe(
            destination=queue,
            id=subscription_id,
            ack="auto"
        )

        logger.info(
            "STEP 2 PASSED: Subscribed to queue %s",
            queue
        )

        # 3. Prepare test message
        payload = {
            "execution_id": execution_id,
            "source": "Apache Airflow",
            "service": "ActiveMQ Artemis",
            "message": "ActiveMQ integration test",
            "timestamp": datetime.now(timezone.utc).isoformat()
        }

        # 4. Publish message
        conn.send(
            destination=queue,
            body=json.dumps(payload),
            content_type="application/json"
        )

        logger.info("STEP 3 PASSED: Test message published")
        logger.info("Published payload: %s", payload)

        # 5. Consume and validate message
        received = listener.message_received.wait(timeout=timeout)

        assert received, (
            f"No matching message received within {timeout} seconds"
        )

        received_payload = listener.received_message

        assert received_payload == payload, (
            f"Message mismatch. Sent: {payload}, "
            f"Received: {received_payload}"
        )

        logger.info("STEP 4 PASSED: Message consumed successfully")
        logger.info("Received payload: %s", received_payload)

        # 6. Validate execution ID
        assert received_payload["execution_id"] == execution_id

        logger.info("STEP 5 PASSED: Message payload validated")

        logger.info("ALL ACTIVEMQ INTEGRATION TESTS PASSED")

    finally:

        if conn.is_connected():

            try:
                conn.unsubscribe(id="airflow-validation")
            except Exception:
                logger.exception("Queue unsubscribe failed")

            conn.disconnect()

            logger.info("ActiveMQ connection closed")


with DAG(
    dag_id="activemq_integration_test",
    description="Functional integration test for ActiveMQ Artemis through Airflow",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["integration", "activemq", "data-platform"],
) as dag:

    activemq_test = PythonOperator(
        task_id="test_activemq_operations",
        python_callable=test_activemq_operations,
        retries=0,
    )
