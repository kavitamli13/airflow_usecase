
from datetime import datetime, timedelta
import re
import time
import uuid
import requests

from urllib.parse import urlparse

from airflow import DAG
from airflow.hooks.base import BaseHook
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

from kubernetes import client, config
from kubernetes.client.rest import ApiException


DAG_ID = "flink_airflow_end_to_end_validation"

NAMESPACE = "data-platform"

FLINK_CONNECTION = "flink_default"

BUILD_IMAGE = "maven:3.9.9-eclipse-temurin-17"

PROXY = "10.174.113.10"
PROXY_PORT = "8080"

EXPECTED_COUNTS = {
    "apple": 3,
    "banana": 2,
    "orange": 1,
}


# ---------------------------------------------------------
# FLINK CONNECTION AND JOBMANAGER DISCOVERY
# ---------------------------------------------------------

def get_flink_session(base_url=None):

    conn = BaseHook.get_connection(FLINK_CONNECTION)

    scheme = conn.schema or "http"

    service_url = (
        f"{scheme}://{conn.host}:{conn.port or 8081}"
    )

    session = requests.Session()

    # Internal Kubernetes requests must bypass corporate proxy.
    session.trust_env = False

    return session, base_url or service_url


def discover_jobmanager_url(session, service_url):

    response = session.get(
        f"{service_url}/jars",
        timeout=20
    )

    response.raise_for_status()

    data = response.json()

    address = data.get("address")

    if not address:
        raise RuntimeError(
            f"Could not discover JobManager address: {data}"
        )

    parsed = urlparse(address)

    if (
        parsed.scheme not in ("http", "https")
        or not parsed.hostname
        or not parsed.port
    ):
        raise RuntimeError(
            f"Invalid JobManager address returned by Flink: {address}"
        )

    # Verify discovered JobManager is reachable.
    health = session.get(
        f"{address}/overview",
        timeout=20
    )

    health.raise_for_status()

    print("Discovered JobManager:", address)

    return address.rstrip("/")


def get_jobmanager_url(ti):

    address = ti.xcom_pull(
        task_ids="build_and_upload_flink_jar",
        key="flink_rest_url"
    )

    if not address:
        raise RuntimeError(
            "JobManager URL is missing from XCom"
        )

    return address


# ---------------------------------------------------------
# MAVEN BUILD SCRIPT AND FLINK WORDCOUNT APPLICATION
# ---------------------------------------------------------

def get_build_script(rest_url):

    script = r'''
set -e

mkdir -p /workspace/src/main/java/com/example
cd /workspace

cat > pom.xml <<'POM'
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         https://maven.apache.org/xsd/maven-4.0.0.xsd">

    <modelVersion>4.0.0</modelVersion>

    <groupId>com.example</groupId>
    <artifactId>flink-airflow-validation</artifactId>
    <version>1.0</version>

    <properties>
        <maven.compiler.release>17</maven.compiler.release>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <flink.version>2.2.1</flink.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.apache.flink</groupId>
            <artifactId>flink-streaming-java</artifactId>
            <version>${flink.version}</version>
            <scope>provided</scope>
        </dependency>

        <dependency>
            <groupId>org.apache.flink</groupId>
            <artifactId>flink-clients</artifactId>
            <version>${flink.version}</version>
            <scope>provided</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-compiler-plugin</artifactId>
                <version>3.13.0</version>
                <configuration>
                    <release>17</release>
                </configuration>
            </plugin>

            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-jar-plugin</artifactId>
                <version>3.4.2</version>
                <configuration>
                    <archive>
                        <manifest>
                            <mainClass>com.example.WordCountJob</mainClass>
                        </manifest>
                    </archive>
                </configuration>
            </plugin>
        </plugins>
    </build>
</project>
POM

cat > src/main/java/com/example/WordCountJob.java <<'JAVA'
package com.example;

import org.apache.flink.api.common.RuntimeExecutionMode;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class WordCountJob {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env =
            StreamExecutionEnvironment.getExecutionEnvironment();

        env.setRuntimeMode(RuntimeExecutionMode.BATCH);
        env.setParallelism(1);

        DataStream<String> input = env.fromData(
            "apple banana apple",
            "banana orange apple"
        );

        DataStream<Tuple2<String, Integer>> counts =
            input.flatMap(
                new FlatMapFunction<String, Tuple2<String, Integer>>() {

                    @Override
                    public void flatMap(
                        String line,
                        Collector<Tuple2<String, Integer>> output
                    ) {

                        for (String word : line.split("\\s+")) {
                            output.collect(Tuple2.of(word, 1));
                        }
                    }
                }
            )
            .returns(Types.TUPLE(Types.STRING, Types.INT))
            .keyBy(value -> value.f0)
            .sum(1);

        DataStream<Tuple2<String, Integer>> verified =
            counts.map(
                new RichMapFunction<
                    Tuple2<String, Integer>,
                    Tuple2<String, Integer>
                >() {

                    @Override
                    public Tuple2<String, Integer> map(
                        Tuple2<String, Integer> value
                    ) {

                        getRuntimeContext()
                            .getLongCounter("word_" + value.f0)
                            .add(value.f1);

                        System.out.println(
                            "AIRFLOW_FLINK_RESULT "
                            + value.f0 + "=" + value.f1
                        );

                        return value;
                    }
                }
            );

        verified.print();

        env.execute("airflow-wordcount-validation");
    }
}
JAVA

cat > UploadJar.java <<'JAVA'
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class UploadJar {

    public static void main(String[] args) throws Exception {

        String baseUrl = args[0];
        Path jarPath = Path.of(args[1]);

        String boundary = "----AirflowFlink" + UUID.randomUUID();

        byte[] fileBytes = Files.readAllBytes(jarPath);

        ByteArrayOutputStream body = new ByteArrayOutputStream();

        body.write((
            "--" + boundary + "\r\n"
            + "Content-Disposition: form-data; "
            + "name=\"jarfile\"; filename=\""
            + jarPath.getFileName() + "\"\r\n"
            + "Content-Type: application/java-archive\r\n\r\n"
        ).getBytes(StandardCharsets.UTF_8));

        body.write(fileBytes);

        body.write((
            "\r\n--" + boundary + "--\r\n"
        ).getBytes(StandardCharsets.UTF_8));

        HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(30))
            .build();

        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create(baseUrl + "/jars/upload"))
            .timeout(Duration.ofMinutes(2))
            .header(
                "Content-Type",
                "multipart/form-data; boundary=" + boundary
            )
            .POST(
                HttpRequest.BodyPublishers.ofByteArray(body.toByteArray())
            )
            .build();

        HttpResponse<String> response = http.send(
            request,
            HttpResponse.BodyHandlers.ofString()
        );

        if (response.statusCode() < 200
                || response.statusCode() >= 300) {
            throw new RuntimeException(
                "JAR upload failed: "
                + response.statusCode() + " " + response.body()
            );
        }

        Matcher matcher = Pattern.compile(
            "\"filename\"\\s*:\\s*\"([^\"]+)\""
        ).matcher(response.body());

        if (!matcher.find()) {
            throw new RuntimeException(
                "Could not identify uploaded JAR: " + response.body()
            );
        }

        String jarId = Path.of(matcher.group(1))
            .getFileName().toString();

        System.out.println("FLINK_JAR_ID=" + jarId);
    }
}
JAVA

cat > /tmp/settings.xml <<'XML'
<settings>
  <proxies>
    <proxy>
      <id>corporate-proxy</id>
      <active>true</active>
      <protocol>http</protocol>
      <host>10.174.113.10</host>
      <port>8080</port>
      <nonProxyHosts>localhost|127.0.0.1|*.svc|*.cluster.local</nonProxyHosts>
    </proxy>
  </proxies>
</settings>
XML

echo "=== Building Flink application ==="

mvn -B -s /tmp/settings.xml package

echo "=== Compiling JAR uploader ==="

javac UploadJar.java

echo "=== Uploading JAR to Flink ==="

java UploadJar __FLINK_REST_URL__ \
  target/flink-airflow-validation-1.0.jar

echo "=== BUILD AND UPLOAD COMPLETED ==="
'''

    return script.replace(
        "__FLINK_REST_URL__", rest_url
    )


# ---------------------------------------------------------
# TASK 1: BUILD AND UPLOAD FLINK JAR
# ---------------------------------------------------------

def build_and_upload_flink_jar(**context):

    config.load_incluster_config()

    batch_api = client.BatchV1Api()
    core_api = client.CoreV1Api()

    ti = context["ti"]

    job_name = (
        "flink-airflow-build-"
        + uuid.uuid4().hex[:8]
    )

    ti.xcom_push(
        key="build_job_name",
        value=job_name
    )

    # Discover the JobManager through the Flink Service.
    session, service_url = get_flink_session()

    jobmanager_url = discover_jobmanager_url(
        session,
        service_url
    )

    parsed = urlparse(jobmanager_url)
    jobmanager_host = parsed.hostname

    # Persist endpoint for all downstream operations.
    ti.xcom_push(
        key="flink_rest_url",
        value=jobmanager_url
    )

    print("Using JobManager endpoint:", jobmanager_url)

    build_script = get_build_script(jobmanager_url)

    container = client.V1Container(
        name="builder",
        image=BUILD_IMAGE,
        image_pull_policy="IfNotPresent",
        command=["/bin/bash", "-lc", build_script],
        env=[
            client.V1EnvVar(
                name="HTTP_PROXY",
                value=f"http://{PROXY}:{PROXY_PORT}"
            ),
            client.V1EnvVar(
                name="HTTPS_PROXY",
                value=f"http://{PROXY}:{PROXY_PORT}"
            ),
            client.V1EnvVar(
                name="http_proxy",
                value=f"http://{PROXY}:{PROXY_PORT}"
            ),
            client.V1EnvVar(
                name="https_proxy",
                value=f"http://{PROXY}:{PROXY_PORT}"
            ),
            client.V1EnvVar(
                name="NO_PROXY",
                value=(
                    "localhost,127.0.0.1,.svc,.cluster.local,"
                    + jobmanager_host
                )
            ),
            client.V1EnvVar(
                name="no_proxy",
                value=(
                    "localhost,127.0.0.1,.svc,.cluster.local,"
                    + jobmanager_host
                )
            ),
        ],
        resources=client.V1ResourceRequirements(
            requests={
                "cpu": "500m",
                "memory": "1Gi"
            },
            limits={
                "cpu": "1",
                "memory": "2Gi"
            }
        )
    )

    pod_template = client.V1PodTemplateSpec(
        metadata=client.V1ObjectMeta(
            labels={"app": "airflow-flink-build"}
        ),
        spec=client.V1PodSpec(
            restart_policy="Never",
            containers=[container]
        )
    )

    job = client.V1Job(
        metadata=client.V1ObjectMeta(
            name=job_name,
            labels={"app": "airflow-flink-build"}
        ),
        spec=client.V1JobSpec(
            backoff_limit=0,
            active_deadline_seconds=1200,
            ttl_seconds_after_finished=3600,
            template=pod_template
        )
    )

    print(f"Creating Kubernetes build Job: {job_name}")

    batch_api.create_namespaced_job(
        namespace=NAMESPACE,
        body=job
    )

    deadline = time.time() + 1200

    while time.time() < deadline:

        status = batch_api.read_namespaced_job_status(
            name=job_name,
            namespace=NAMESPACE
        ).status

        if status.succeeded:
            break

        if status.failed:
            raise RuntimeError(
                f"Flink build Job failed: {job_name}"
            )

        time.sleep(5)

    else:
        raise TimeoutError("Flink build Job timed out")

    pods = core_api.list_namespaced_pod(
        namespace=NAMESPACE,
        label_selector=f"job-name={job_name}"
    ).items

    if not pods:
        raise RuntimeError(
            f"No build pod found for {job_name}"
        )

    pod_name = pods[0].metadata.name

    logs = core_api.read_namespaced_pod_log(
        name=pod_name,
        namespace=NAMESPACE,
        container="builder"
    )

    print(logs)

    match = re.search(
        r"FLINK_JAR_ID=([A-Za-z0-9_.-]+)",
        logs
    )

    if not match:
        raise RuntimeError(
            "Build completed but Flink JAR ID was not found"
        )

    jar_id = match.group(1)

    ti.xcom_push(
        key="flink_jar_id",
        value=jar_id
    )

    # Verify the JAR is visible on the same JobManager.
    verify = session.get(
        f"{jobmanager_url}/jars",
        timeout=20
    )

    verify.raise_for_status()

    uploaded_files = verify.json().get("files", [])

    if not any(item.get("id") == jar_id for item in uploaded_files):
        raise RuntimeError(
            f"Uploaded JAR {jar_id} is not visible on "
            f"{jobmanager_url}"
        )

    print("JAR verified on JobManager:", jobmanager_url)

    return {
        "status": "PASS",
        "build_job": job_name,
        "jar_id": jar_id,
        "jobmanager_url": jobmanager_url
    }


# ---------------------------------------------------------
# TASK 2: SUBMIT FLINK JOB
# ---------------------------------------------------------

def submit_flink_job(**context):

    ti = context["ti"]

    jar_id = ti.xcom_pull(
        task_ids="build_and_upload_flink_jar",
        key="flink_jar_id"
    )

    if not jar_id:
        raise RuntimeError("Flink JAR ID is missing")

    jobmanager_url = get_jobmanager_url(ti)

    session, base_url = get_flink_session(
        jobmanager_url
    )

    response = session.post(
        f"{base_url}/jars/{jar_id}/run",
        json={
            "entryClass": "com.example.WordCountJob",
            "parallelism": 1
        },
        timeout=30
    )

    response.raise_for_status()

    result = response.json()

    job_id = result.get("jobid") or result.get("jobId")

    if not job_id:
        raise RuntimeError(
            f"Flink did not return a Job ID: {result}"
        )

    ti.xcom_push(
        key="flink_job_id",
        value=job_id
    )

    print("Flink JobManager:", base_url)
    print("Flink job submitted:", job_id)

    return {
        "status": "PASS",
        "job_id": job_id,
        "jar_id": jar_id,
        "jobmanager_url": base_url
    }


# ---------------------------------------------------------
# TASK 3: MONITOR AND VERIFY FLINK JOB
# ---------------------------------------------------------

def monitor_and_verify_flink_job(**context):

    ti = context["ti"]

    job_id = ti.xcom_pull(
        task_ids="submit_flink_job",
        key="flink_job_id"
    )

    if not job_id:
        raise RuntimeError("Flink Job ID is missing")

    jobmanager_url = get_jobmanager_url(ti)

    session, base_url = get_flink_session(
        jobmanager_url
    )

    print("Monitoring through JobManager:", base_url)

    deadline = time.time() + 300

    final_state = None

    while time.time() < deadline:

        response = session.get(
            f"{base_url}/jobs/{job_id}",
            timeout=15
        )

        response.raise_for_status()

        result = response.json()

        final_state = result.get("state")

        print("Flink job state:", final_state)

        if final_state == "FINISHED":
            break

        if final_state in (
            "FAILED",
            "CANCELED",
            "SUSPENDED"
        ):
            raise RuntimeError(
                f"Flink job terminated unexpectedly: {final_state}"
            )

        time.sleep(5)

    else:
        raise TimeoutError(
            f"Flink job did not finish within 300 seconds: {job_id}"
        )

    # Retrieve actual application accumulators.
    response = session.get(
        f"{base_url}/jobs/{job_id}/accumulators",
        timeout=15
    )

    response.raise_for_status()

    accumulator_data = response.json()

    accumulators = {
        item["name"]: item["value"]
        for item in accumulator_data.get(
            "user-task-accumulators", []
        )
    }

    actual_counts = {}

    for word, expected in EXPECTED_COUNTS.items():

        name = f"word_{word}"

        if name not in accumulators:
            raise AssertionError(
                f"Missing Flink accumulator: {name}. "
                f"Available: {accumulators}"
            )

        actual = int(accumulators[name])

        actual_counts[word] = actual

        print(
            f"Word={word}, "
            f"Expected={expected}, "
            f"Actual={actual}"
        )

        assert actual == expected, (
            f"Incorrect count for {word}: "
            f"expected {expected}, got {actual}"
        )

    print("All Flink output validations PASSED")

    return {
        "status": "PASS",
        "job_id": job_id,
        "final_state": final_state,
        "expected_counts": EXPECTED_COUNTS,
        "actual_counts": actual_counts,
        "jobmanager_url": base_url
    }


# ---------------------------------------------------------
# TASK 4: CLEANUP FLINK JAR AND KUBERNETES BUILD JOB
# ---------------------------------------------------------

def cleanup_flink_resources(**context):

    ti = context["ti"]

    jar_id = ti.xcom_pull(
        task_ids="build_and_upload_flink_jar",
        key="flink_jar_id"
    )

    job_name = ti.xcom_pull(
        task_ids="build_and_upload_flink_jar",
        key="build_job_name"
    )

    jobmanager_url = ti.xcom_pull(
        task_ids="build_and_upload_flink_jar",
        key="flink_rest_url"
    )

    if jar_id and jobmanager_url:

        try:
            session, base_url = get_flink_session(
                jobmanager_url
            )

            response = session.delete(
                f"{base_url}/jars/{jar_id}",
                timeout=15
            )

            if response.status_code not in (200, 404):
                print(
                    "JAR cleanup returned:",
                    response.status_code,
                    response.text
                )
            else:
                print(
                    "Uploaded JAR cleanup completed:",
                    jar_id
                )

        except Exception as exc:
            print("JAR cleanup error:", exc)

    elif jar_id:
        print(
            "Cannot safely clean JAR: "
            "JobManager endpoint is missing"
        )

    if job_name:

        try:
            config.load_incluster_config()

            batch_api = client.BatchV1Api()

            batch_api.delete_namespaced_job(
                name=job_name,
                namespace=NAMESPACE,
                propagation_policy="Background"
            )

            print(
                "Build Job cleanup completed:",
                job_name
            )

        except ApiException as exc:
            if exc.status != 404:
                print("Build Job cleanup error:", exc)

    return {"cleanup": "COMPLETED"}


# ---------------------------------------------------------
# DAG CONFIGURATION
# ---------------------------------------------------------

default_args = {
    "owner": "data-platform",
    "depends_on_past": False,
    "retries": 0,
    "execution_timeout": timedelta(minutes=30)
}


with DAG(
    dag_id=DAG_ID,
    default_args=default_args,
    description=(
        "End-to-end Airflow to Flink application "
        "build, submission, execution and output validation"
    ),
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["flink", "airflow", "integration", "end-to-end"]
) as dag:

    build = PythonOperator(
        task_id="build_and_upload_flink_jar",
        python_callable=build_and_upload_flink_jar
    )

    submit = PythonOperator(
        task_id="submit_flink_job",
        python_callable=submit_flink_job
    )

    monitor = PythonOperator(
        task_id="monitor_and_verify_flink_job",
        python_callable=monitor_and_verify_flink_job
    )

    cleanup = PythonOperator(
        task_id="cleanup_flink_resources",
        python_callable=cleanup_flink_resources,
        trigger_rule=TriggerRule.ALL_DONE
    )

    build >> submit >> monitor >> cleanup
