
# iceberg_functional_integration_test.py

import logging
import hashlib

from datetime import datetime, timezone

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.hooks.base import BaseHook

from trino.dbapi import connect


CONNECTION_ID = "trino_data_platform"
CATALOG = "iceberg"

logger = logging.getLogger(__name__)


# --------------------------------------------------
# COMMON FUNCTIONS
# --------------------------------------------------

def get_trino_connection():

    airflow_conn = BaseHook.get_connection(CONNECTION_ID)
    extra = airflow_conn.extra_dejson or {}

    return connect(
        host=airflow_conn.host,
        port=airflow_conn.port or 8080,
        user=airflow_conn.login or "airflow-test",
        http_scheme=extra.get("http_scheme", "http"),
        request_timeout=60,
    )


def execute_query(sql):

    conn = get_trino_connection()

    try:
        cursor = conn.cursor()

        logger.info("Executing SQL:\n%s", sql)

        cursor.execute(sql)

        columns = (
            [column[0] for column in cursor.description]
            if cursor.description else []
        )

        rows = (
            cursor.fetchall()
            if cursor.description else []
        )

        logger.info("Columns: %s", columns)
        logger.info("Rows returned: %s", len(rows))

        return columns, rows

    finally:
        conn.close()


def get_test_identifiers(context):

    result = context["ti"].xcom_pull(
        task_ids="test_trino_connection"
    )

    if not result:
        raise AirflowException(
            "Could not retrieve Iceberg test identifiers"
        )

    return result


def get_table_reference(result):

    return (
        f'{CATALOG}."{result["schema"]}".'
        f'"{result["table"]}"'
    )


# --------------------------------------------------
# TASK 1: TRINO CONNECTION AND ICEBERG CATALOG TEST
# --------------------------------------------------

def test_trino_connection(**context):

    logger.info("Testing Trino connectivity and Iceberg catalog")

    columns, rows = execute_query(
        "SELECT version() AS trino_version, "
        "current_user AS trino_user"
    )

    if not rows:
        raise AirflowException(
            "Trino connection test returned no results"
        )

    result = dict(zip(columns, rows[0]))

    logger.info("Trino version: %s", result["trino_version"])
    logger.info("Trino user: %s", result["trino_user"])

    # Verify Iceberg catalog availability
    _, catalogs = execute_query("SHOW CATALOGS")

    available_catalogs = [
        row[0] for row in catalogs
    ]

    if CATALOG not in available_catalogs:
        raise AirflowException(
            f"Iceberg catalog not available. "
            f"Available catalogs: {available_catalogs}"
        )

    logger.info("Iceberg catalog is available")

    # Generate unique identifiers for every DAG execution
    run_id = context["run_id"]

    suffix = hashlib.sha1(
        run_id.encode("utf-8")
    ).hexdigest()[:10]

    schema = f"airflow_iceberg_test_{suffix}"
    table = f"employees_{suffix}"

    identifiers = {
        "schema": schema,
        "table": table,
        "trino_version": result["trino_version"],
        "trino_user": result["trino_user"],
    }

    logger.info("Test schema: %s", schema)
    logger.info("Test table: %s", table)

    logger.info(
        "TRINO AND ICEBERG CONNECTION TEST PASSED"
    )

    return identifiers


# --------------------------------------------------
# TASK 2: CREATE ICEBERG SCHEMA
# --------------------------------------------------

def create_iceberg_schema(**context):

    result = get_test_identifiers(context)

    schema = result["schema"]

    execute_query(
        f'CREATE SCHEMA "{CATALOG}"."{schema}"'
    )

    # Verify schema creation
    _, rows = execute_query(
        f'SHOW SCHEMAS FROM "{CATALOG}"'
    )

    schemas = [row[0] for row in rows]

    if schema not in schemas:
        raise AirflowException(
            f"Iceberg schema creation failed: {schema}"
        )

    logger.info(
        "ICEBERG SCHEMA CREATED: %s",
        schema
    )


# --------------------------------------------------
# TASK 3: CREATE ICEBERG TABLE
# --------------------------------------------------

def create_iceberg_table(**context):

    result = get_test_identifiers(context)

    table_ref = get_table_reference(result)

    execute_query(
        f"""
        CREATE TABLE {table_ref} (
            employee_id INTEGER,
            employee_name VARCHAR,
            department VARCHAR,
            salary INTEGER
        )
        WITH (
            format = 'PARQUET'
        )
        """
    )

    # Verify table creation
    _, rows = execute_query(
        f'SHOW TABLES FROM "{CATALOG}"."{result["schema"]}"'
    )

    tables = [row[0] for row in rows]

    if result["table"] not in tables:
        raise AirflowException(
            f"Iceberg table creation failed: {result['table']}"
        )

    # Verify the table structure
    columns, column_rows = execute_query(
        f"DESCRIBE {table_ref}"
    )

    actual_columns = [
        row[0] for row in column_rows
    ]

    expected_columns = [
        "employee_id",
        "employee_name",
        "department",
        "salary",
    ]

    if actual_columns != expected_columns:
        raise AirflowException(
            f"Unexpected table structure: {actual_columns}"
        )

    logger.info(
        "ICEBERG TABLE CREATED AND VERIFIED: %s",
        table_ref
    )


# --------------------------------------------------
# TASK 4: INSERT SAMPLE DATA
# --------------------------------------------------

def insert_iceberg_data(**context):

    result = get_test_identifiers(context)

    table_ref = get_table_reference(result)

    execute_query(
        f"""
        INSERT INTO {table_ref}
        VALUES
            (1, 'Alice', 'Engineering', 120000),
            (2, 'Bob', 'Engineering', 110000),
            (3, 'Charlie', 'Finance', 90000),
            (4, 'David', 'Finance', 85000),
            (5, 'Eva', 'HR', 70000)
        """
    )

    logger.info(
        "Five employee records inserted into Iceberg"
    )

    # Verify inserted records
    _, rows = execute_query(
        f"SELECT COUNT(*) FROM {table_ref}"
    )

    count = int(rows[0][0])

    if count != 5:
        raise AirflowException(
            f"Expected 5 records, received {count}"
        )

    logger.info(
        "ICEBERG INSERT VALIDATION PASSED"
    )


# --------------------------------------------------
# TASK 5: READ AND AGGREGATE DATA
# --------------------------------------------------

def validate_iceberg_data(**context):

    result = get_test_identifiers(context)

    table_ref = get_table_reference(result)

    # SELECT validation
    _, rows = execute_query(
        f"""
        SELECT employee_id, employee_name, department, salary
        FROM {table_ref}
        ORDER BY employee_id
        """
    )

    if len(rows) != 5:
        raise AirflowException(
            f"Expected 5 records, received {len(rows)}"
        )

    logger.info("Employee records: %s", rows)

    # COUNT validation
    _, rows = execute_query(
        f"SELECT COUNT(*) FROM {table_ref}"
    )

    if int(rows[0][0]) != 5:
        raise AirflowException(
            "Iceberg COUNT validation failed"
        )

    # GROUP BY validation
    _, rows = execute_query(
        f"""
        SELECT department, COUNT(*)
        FROM {table_ref}
        GROUP BY department
        """
    )

    actual = {
        str(row[0]): int(row[1])
        for row in rows
    }

    expected = {
        "Engineering": 2,
        "Finance": 2,
        "HR": 1,
    }

    if actual != expected:
        raise AirflowException(
            f"Aggregation mismatch. "
            f"Expected={expected}, Actual={actual}"
        )

    logger.info(
        "ICEBERG READ AND AGGREGATION VALIDATION PASSED"
    )


# --------------------------------------------------
# TASK 6: CAPTURE INITIAL ICEBERG SNAPSHOT
# --------------------------------------------------

def capture_initial_snapshot(**context):

    result = get_test_identifiers(context)

    schema = result["schema"]
    table = result["table"]

    snapshots_table = (
        f'"{CATALOG}"."{schema}"."{table}$snapshots"'
    )

    _, rows = execute_query(
        f"""
        SELECT snapshot_id, committed_at, operation
        FROM {snapshots_table}
        ORDER BY committed_at DESC
        LIMIT 1
        """
    )

    if not rows:
        raise AirflowException(
            "No Iceberg snapshots found after insertion"
        )

    snapshot_id = int(rows[0][0])

    logger.info(
        "Initial snapshot ID: %s",
        snapshot_id
    )

    logger.info(
        "Initial snapshot operation: %s",
        rows[0][2]
    )

    return {
        "initial_snapshot_id": snapshot_id
    }


# --------------------------------------------------
# TASK 7: UPDATE AND DELETE OPERATIONS
# --------------------------------------------------

def modify_iceberg_data(**context):

    result = get_test_identifiers(context)

    table_ref = get_table_reference(result)

    # Update Alice's salary
    execute_query(
        f"""
        UPDATE {table_ref}
        SET salary = 125000
        WHERE employee_id = 1
        """
    )

    logger.info(
        "Updated Alice's salary to 125000"
    )

    # Delete Eva's record
    execute_query(
        f"""
        DELETE FROM {table_ref}
        WHERE employee_id = 5
        """
    )

    logger.info(
        "Deleted employee record with ID 5"
    )

    logger.info(
        "ICEBERG UPDATE AND DELETE OPERATIONS COMPLETED"
    )


# --------------------------------------------------
# TASK 8: VERIFY SNAPSHOTS AND TIME TRAVEL
# --------------------------------------------------

def verify_snapshots_and_time_travel(**context):

    result = get_test_identifiers(context)

    snapshot_result = context["ti"].xcom_pull(
        task_ids="capture_initial_snapshot"
    )

    if not snapshot_result:
        raise AirflowException(
            "Initial snapshot ID not found"
        )

    initial_snapshot_id = int(
        snapshot_result["initial_snapshot_id"]
    )

    table_ref = get_table_reference(result)

    schema = result["schema"]
    table = result["table"]

    # Verify current table state
    _, rows = execute_query(
        f"SELECT COUNT(*) FROM {table_ref}"
    )

    current_count = int(rows[0][0])

    if current_count != 4:
        raise AirflowException(
            f"Expected 4 records after delete, got {current_count}"
        )

    # Verify updated salary
    _, rows = execute_query(
        f"""
        SELECT salary
        FROM {table_ref}
        WHERE employee_id = 1
        """
    )

    if not rows or int(rows[0][0]) != 125000:
        raise AirflowException(
            "Iceberg UPDATE verification failed"
        )

    # Verify deleted record
    _, rows = execute_query(
        f"""
        SELECT COUNT(*)
        FROM {table_ref}
        WHERE employee_id = 5
        """
    )

    if int(rows[0][0]) != 0:
        raise AirflowException(
            "Iceberg DELETE verification failed"
        )

    logger.info(
        "Current table state verified"
    )

    # Inspect snapshot history
    snapshots_table = (
        f'"{CATALOG}"."{schema}"."{table}$snapshots"'
    )

    _, snapshots = execute_query(
        f"""
        SELECT snapshot_id, committed_at, operation
        FROM {snapshots_table}
        ORDER BY committed_at
        """
    )

    logger.info(
        "Iceberg snapshot history: %s",
        snapshots
    )

    if len(snapshots) < 3:
        raise AirflowException(
            f"Expected at least 3 snapshots, "
            f"found {len(snapshots)}"
        )

    logger.info(
        "ICEBERG SNAPSHOT VALIDATION PASSED"
    )

    # Test time travel using the original insert snapshot
    _, historical_rows = execute_query(
        f"""
        SELECT employee_id, employee_name, salary
        FROM {table_ref}
        FOR VERSION AS OF {initial_snapshot_id}
        ORDER BY employee_id
        """
    )

    if len(historical_rows) != 5:
        raise AirflowException(
            f"Time travel expected 5 records, "
            f"received {len(historical_rows)}"
        )

    historical_alice = [
        row for row in historical_rows
        if int(row[0]) == 1
    ]

    if (
        not historical_alice
        or int(historical_alice[0][2]) != 120000
    ):
        raise AirflowException(
            "Historical Alice salary verification failed"
        )

    historical_eva = [
        row for row in historical_rows
        if int(row[0]) == 5
    ]

    if not historical_eva:
        raise AirflowException(
            "Deleted employee was not found in historical snapshot"
        )

    logger.info(
        "Historical snapshot successfully retrieved"
    )

    logger.info(
        "Historical employee records: %s",
        historical_rows
    )

    logger.info(
        "ICEBERG TIME TRAVEL VALIDATION PASSED"
    )

    logger.info(
        "ALL ICEBERG FUNCTIONAL TESTS PASSED"
    )

    return {
        "status": "SUCCESS",
        "initial_snapshot_id": initial_snapshot_id,
        "total_snapshots": len(snapshots),
        "current_record_count": current_count,
        "historical_record_count": len(historical_rows),
        "update_verified": True,
        "delete_verified": True,
        "time_travel_verified": True,
    }


# --------------------------------------------------
# TASK 9: CLEANUP
# --------------------------------------------------

def cleanup_iceberg_test(**context):

    result = context["ti"].xcom_pull(
        task_ids="test_trino_connection"
    )

    if not result:
        logger.warning(
            "No test identifiers available. "
            "Nothing to clean up."
        )
        return

    schema = result["schema"]
    table = result["table"]

    logger.info(
        "Starting Iceberg test cleanup"
    )

    # Drop test table
    execute_query(
        f'DROP TABLE IF EXISTS "{CATALOG}"."{schema}"."{table}"'
    )

    logger.info(
        "Dropped Iceberg table: %s",
        table
    )

    # Drop dedicated test schema
    execute_query(
        f'DROP SCHEMA IF EXISTS "{CATALOG}"."{schema}"'
    )

    logger.info(
        "Dropped Iceberg schema: %s",
        schema
    )

    logger.info(
        "ICEBERG TEST CLEANUP COMPLETED"
    )


# --------------------------------------------------
# DAG DEFINITION
# --------------------------------------------------

default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 0,
}

with DAG(
    dag_id="iceberg_functional_integration_test",

    description=(
        "End-to-end Apache Iceberg integration test "
        "using Trino, JDBC Catalog and HDFS"
    ),

    default_args=default_args,

    start_date=datetime(
        2026, 1, 1, tzinfo=timezone.utc
    ),

    schedule=None,
    catchup=False,
    max_active_runs=1,

    tags=[
        "integration",
        "iceberg",
        "trino",
        "hdfs",
        "data-platform",
    ],

) as dag:

    connection_test = PythonOperator(
        task_id="test_trino_connection",
        python_callable=test_trino_connection,
    )

    schema_test = PythonOperator(
        task_id="create_iceberg_schema",
        python_callable=create_iceberg_schema,
    )

    table_test = PythonOperator(
        task_id="create_iceberg_table",
        python_callable=create_iceberg_table,
    )

    insert_test = PythonOperator(
        task_id="insert_iceberg_data",
        python_callable=insert_iceberg_data,
    )

    read_test = PythonOperator(
        task_id="validate_iceberg_data",
        python_callable=validate_iceberg_data,
    )

    snapshot_test = PythonOperator(
        task_id="capture_initial_snapshot",
        python_callable=capture_initial_snapshot,
    )

    modify_test = PythonOperator(
        task_id="modify_iceberg_data",
        python_callable=modify_iceberg_data,
    )

    verification_test = PythonOperator(
        task_id="verify_snapshots_and_time_travel",
        python_callable=verify_snapshots_and_time_travel,
    )

    cleanup_test = PythonOperator(
        task_id="cleanup_iceberg_test",
        python_callable=cleanup_iceberg_test,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    (
        connection_test
        >> schema_test
        >> table_test
        >> insert_test
        >> read_test
        >> snapshot_test
        >> modify_test
        >> verification_test
        >> cleanup_test
    )
