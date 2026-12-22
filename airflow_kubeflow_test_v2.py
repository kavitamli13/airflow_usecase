"""
Kubeflow Pipelines smoke test, driven from Airflow.

Checks: API reachability, experiment creation, pipeline compile and submit,
parameter and artifact passing, success reporting, failure reporting, cleanup.

Requires on the Airflow workers: pip install "kfp>=2,<3"

Environment variables:
  KFP_HOST       API URL (default: in-cluster ml-pipeline service)
  KFP_NAMESPACE  Profile namespace (multi-user Kubeflow only)
  KFP_SA_TOKEN   Path to a projected ServiceAccount token (multi-user only)
"""
import os
from datetime import datetime, timedelta

try:  # Airflow 3
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2.7+
    from airflow.decorators import dag, task

KFP_HOST = os.getenv("KFP_HOST", "http://ml-pipeline.kubeflow.svc.cluster.local:8888")
NAMESPACE = os.getenv("KFP_NAMESPACE") or None
TOKEN_PATH = os.getenv("KFP_SA_TOKEN")
EXPERIMENT = "airflow-smoke-test"


def client():
    import kfp

    kwargs = {"host": KFP_HOST}
    if NAMESPACE:
        kwargs["namespace"] = NAMESPACE
    if TOKEN_PATH:
        kwargs["credentials"] = kfp.client.ServiceAccountTokenVolumeCredentials(path=TOKEN_PATH)
    return kfp.Client(**kwargs)


def submit(pipeline_func, name, arguments):
    """Compile a pipeline, submit it, and return the run ID."""
    import tempfile
    from kfp import compiler

    c = client()
    c.create_experiment(EXPERIMENT, namespace=NAMESPACE)
    with tempfile.TemporaryDirectory() as tmp:
        package = os.path.join(tmp, f"{name}.yaml")
        compiler.Compiler().compile(pipeline_func, package)
        run = c.create_run_from_pipeline_package(
            package,
            arguments=arguments,
            run_name=f"{name}-{datetime.now():%Y%m%d-%H%M%S}",
            experiment_name=EXPERIMENT,
            namespace=NAMESPACE,
            enable_caching=False,  # force real pod execution every time
        )
    print(f"Submitted KFP run {run.run_id}")
    return run.run_id


def assert_state(run_id, expected):
    run = client().wait_for_run_completion(run_id, timeout=900, sleep_duration=15)
    if run.state != expected:
        raise AssertionError(f"Run {run_id}: expected {expected}, got {run.state}")
    print(f"Run {run_id} finished as {expected}")


@dag(
    dag_id="kubeflow_smoke_test",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # trigger manually
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["kubeflow", "smoke-test"],
)
def kubeflow_smoke_test():

    @task
    def check_api():
        c = client()
        print(c.list_experiments(page_size=1, namespace=NAMESPACE))

    @task
    def submit_happy_path() -> str:
        from kfp import dsl

        # Plain shell containers: nothing is pip-installed, so no internet is needed
        @dsl.container_component
        def add(a: int, b: int, out: dsl.Output[dsl.Dataset], total: dsl.OutputPath(int)):
            script = 'mkdir -p "$(dirname "$2")" "$(dirname "$3")"; echo $(($0 + $1)) | tee "$2" > "$3"'
            return dsl.ContainerSpec(image="python:3.11", command=["sh", "-c", script],
                                     args=[a, b, out.path, total])

        @dsl.container_component
        def verify(data: dsl.Input[dsl.Dataset], total: int, expected: int):
            script = 'echo "stored=$(cat "$0") total=$1 expected=$2"; test "$(cat "$0")" = "$2" && test "$1" = "$2"'
            return dsl.ContainerSpec(image="python:3.11", command=["sh", "-c", script],
                                     args=[data.path, total, expected])

        @dsl.pipeline(name="smoke-happy-path")
        def pipeline(a: int, b: int, expected: int):
            first = add(a=a, b=b)
            verify(data=first.outputs["out"], total=first.outputs["total"], expected=expected)

        return submit(pipeline, "happy-path", {"a": 2, "b": 3, "expected": 5})

    @task
    def submit_failure_path() -> str:
        from kfp import dsl

        @dsl.container_component
        def fail():
            return dsl.ContainerSpec(image="python:3.11", command=["sh", "-c"],
                                     args=["echo 'Intentional failure for smoke test'; exit 1"])

        @dsl.pipeline(name="smoke-failure-path")
        def pipeline():
            fail()

        return submit(pipeline, "failure-path", {})

    @task(retries=0)
    def expect_success(kfp_run_id: str):
        assert_state(kfp_run_id, "SUCCEEDED")

    @task(retries=0)
    def expect_failure(kfp_run_id: str):
        assert_state(kfp_run_id, "FAILED")

    @task(trigger_rule="all_done")
    def cleanup(run_ids):
        c = client()
        for run_id in run_ids:
            if run_id:
                c.archive_run(run_id)

    api = check_api()
    good = submit_happy_path()
    bad = submit_failure_path()
    api >> [good, bad]

    checks = [expect_success(good), expect_failure(bad)]

    # Teardown: always runs, and does not hide a failed test in the DAG run state.
    checks >> cleanup([good, bad]).as_teardown()


kubeflow_smoke_test()
