# hive_integration_test.py

from datetime import datetime, timezone
import logging

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.hooks.base import BaseHook
from pyhive import hive


def test_hive_operations():

    logger = logging.getLogger("airflow.task")

    connection = BaseHook.get_connection("hive_default")
    extra = connection.extra_dejson

    host = connection.host
    port = connection.port or 10000
    username = connection.login or "airflow"
    auth = extra.get("auth_mechanism", "NONE")

    database = "default"

    logger.info("Connecting to HiveServer2: %s:%s", host, port)

    conn = hive.Connection(
        host=host,
        port=port,
        username=username,
        auth=auth,
        database=database,
    )

    cursor = conn.cursor()

    try:
        # 1. Verify connection
        cursor.execute("SELECT 1")
        result = cursor.fetchone()
        assert result[0] == 1
        logger.info("STEP 1 PASSED: Hive connection")
        cursor.execute("""
            CREATE DATABASE IF NOT EXISTS airflow_integration_test
        """)

        cursor.execute("""
            SHOW DATABASES LIKE 'airflow_integration_test'
        """)

        logger.info("Database verification: %s", cursor.fetchall())

        cursor.execute("USE airflow_integration_test")

        # 2. Create test database
        #cursor.execute("DROP TABLE IF EXISTS employees")
        #cursor.execute(f"CREATE DATABASE IF NOT EXISTS {database}")
        #cursor.execute(f"USE {database}")

        #logger.info("STEP 2 PASSED: Test database created")

        # 3. Create test table
        cursor.execute("DROP TABLE IF EXISTS employees")

        cursor.execute("""
            CREATE TABLE employees (
                employee_id INT,
                employee_name STRING,
                department STRING,
                salary INT
            )
            STORED AS TEXTFILE
        """)

        logger.info("STEP 3 PASSED: Employees table created")

        # 4. Insert sample records
        cursor.execute("""
            INSERT INTO TABLE employees VALUES
            (1, 'Alice', 'Engineering', 120000),
            (2, 'Bob', 'Engineering', 110000),
            (3, 'Charlie', 'Finance', 90000),
            (4, 'David', 'Finance', 85000),
            (5, 'Eva', 'HR', 70000)
        """)

        logger.info("STEP 4 PASSED: Five employee records inserted")

        # 5. Validate SELECT
        cursor.execute("""
            SELECT employee_id, employee_name, department, salary
            FROM employees
            ORDER BY employee_id
        """)

        employees = cursor.fetchall()

        assert len(employees) == 5, (
            f"Expected 5 employees, received {len(employees)}"
        )

        logger.info("STEP 5 PASSED: SELECT returned five records")
        logger.info("Employee records: %s", employees)

        # 6. Validate COUNT
        cursor.execute("SELECT COUNT(*) FROM employees")
        count = cursor.fetchone()[0]

        assert int(count) == 5, f"Expected count 5, received {count}"

        logger.info("STEP 6 PASSED: COUNT(*) = %s", count)

        # 7. Validate GROUP BY aggregation
        cursor.execute("""
            SELECT department, COUNT(*)
            FROM employees
            GROUP BY department
        """)

        aggregation = {
            str(row[0]): int(row[1])
            for row in cursor.fetchall()
        }

        expected = {
            "Engineering": 2,
            "Finance": 2,
            "HR": 1,
        }

        assert aggregation == expected, (
            f"Aggregation mismatch. Expected {expected}, got {aggregation}"
        )

        logger.info("STEP 7 PASSED: GROUP BY aggregation verified")
        logger.info("Department aggregation: %s", aggregation)

        logger.info("ALL HIVE INTEGRATION TESTS PASSED")

    finally:
        # Clean up the dedicated test database.
        try:
            cursor.execute(
                f"DROP DATABASE IF EXISTS {database} CASCADE"
            )
            logger.info("Test database cleanup completed")
        except Exception:
            logger.exception("Test database cleanup failed")

        cursor.close()
        conn.close()


with DAG(
    dag_id="hive_integration_test",
    description="Functional integration test for Apache Hive through Airflow",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["integration", "hive", "data-platform"],
) as dag:

    hive_test = PythonOperator(
        task_id="test_hive_operations",
        python_callable=test_hive_operations,
        retries=0,
    )
