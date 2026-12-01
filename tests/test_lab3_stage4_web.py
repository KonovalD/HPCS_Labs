"""Lab 3, step 4: web Deployment/Service/ConfigMap, password only from the Secret, CRUD via localhost:8080 with X-Pod."""

import json
import uuid
from pathlib import Path
from typing import Any

import pytest

from tests.conftest import ROOT, build_entry, save_json
from tests.lab2_utils import run_docker
from tests.lab3_utils import NAMESPACE, get_kubectl_json, get_pods, run_kubectl, scale_web_deployment, send_http_with_pod

pytestmark = pytest.mark.lab3_stage4

IMAGE = "surgery-queue-web:lab3"
CRUD_REPLICAS = 2


@pytest.fixture(scope="module")
def deployment() -> dict[str, Any]:
    return get_kubectl_json("get", "deployment", "web", "-n", NAMESPACE)


@pytest.fixture(scope="module")
def two_replicas() -> None:
    scale_web_deployment(CRUD_REPLICAS)
    yield
    scale_web_deployment(1)


def get_env_sources(container: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {e["name"]: e.get("valueFrom", {"value": e.get("value")}) for e in container.get("env", [])}


def test_web_spec(deployment: dict[str, Any]) -> None:
    spec = deployment["spec"]
    pod_spec = spec["template"]["spec"]
    container = pod_spec["containers"][0]
    env = get_env_sources(container)
    last_applied = json.loads(deployment["metadata"]["annotations"]["kubectl.kubernetes.io/last-applied-configuration"])
    service = get_kubectl_json("get", "service", "web", "-n", NAMESPACE)
    config = get_kubectl_json("get", "configmap", "web-config", "-n", NAMESPACE)["data"]

    summary = {
        "replicas_in_manifest": "replicas" in last_applied["spec"],
        "service": {"type": service["spec"]["type"], "node_port": service["spec"]["ports"][0]["nodePort"]},
        "configmap": config,
        "password_source": env["POSTGRES_PASSWORD"],
        "pod_name_source": env["POD_NAME"],
        "resources": container["resources"],
        "readiness": container["readinessProbe"],
        "liveness_path": container["livenessProbe"]["httpGet"]["path"],
        "pre_stop": container["lifecycle"]["preStop"],
        "termination_grace_s": pod_spec["terminationGracePeriodSeconds"],
    }
    save_json("lab3/stage4_web_spec.json", summary)
    print(f"\nweb spec: {json.dumps(summary, indent=2, ensure_ascii=False)}")

    assert not summary["replicas_in_manifest"], summary
    assert summary["service"] == {"type": "NodePort", "node_port": 30080}, summary
    assert config["DB_POOL_SIZE"] == "5" and config["POSTGRES_HOST"] == "db", summary
    assert env["POSTGRES_PASSWORD"]["secretKeyRef"] == {"name": "db-credentials", "key": "POSTGRES_PASSWORD"}, summary
    assert env["POD_NAME"]["fieldRef"]["fieldPath"] == "metadata.name", summary
    assert container["resources"]["requests"]["cpu"] == "250m", summary
    assert container["resources"]["limits"] == {"cpu": "500m", "memory": "512Mi"}, summary
    probe = container["readinessProbe"]
    assert probe["httpGet"]["path"] == "/healthz", summary
    assert (probe["timeoutSeconds"], probe["periodSeconds"], probe["failureThreshold"]) == (3, 5, 3), summary
    assert summary["liveness_path"] == "/livez", summary
    assert summary["pre_stop"] == {"sleep": {"seconds": 5}} and summary["termination_grace_s"] == 15, summary


def test_password_not_in_image_configmap_or_repo() -> None:
    password = run_kubectl(
        "get", "secret", "db-credentials", "-n", NAMESPACE, "-o", "jsonpath={.data.POSTGRES_PASSWORD}"
    )
    image_env = json.loads(run_docker("image", "inspect", IMAGE, "--format", "{{json .Config.Env}}"))
    config = get_kubectl_json("get", "configmap", "web-config", "-n", NAMESPACE)["data"]
    gitignore = (ROOT / ".gitignore").read_text(encoding="utf-8").split()
    dockerignore = (ROOT / ".dockerignore").read_text(encoding="utf-8").split()

    assert password, "Secret has no POSTGRES_PASSWORD"
    assert not any(e.startswith("POSTGRES_PASSWORD") for e in image_env), image_env
    assert "POSTGRES_PASSWORD" not in config, config
    assert ".env" in gitignore and ".env" in dockerignore
    assert not any(Path(ROOT, "k8s").rglob("*secret*.yaml")), "a Secret manifest must not be committed"


def test_crud_via_nodeport(two_replicas: None) -> None:
    pods = {p["metadata"]["name"]: p["spec"]["nodeName"] for p in get_pods("web")}
    entry = build_entry(patient_code=f"K8S-{uuid.uuid4().hex[:8]}")
    log: list[dict[str, Any]] = []

    def send(step: str, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        status, data, pod = send_http_with_pod(method, path, body)
        log.append({"step": step, "method": method, "path": path, "status": status, "x_pod": pod})

        return status, data

    status, created = send("create", "POST", "/surgery-queue", entry)
    assert status == 201, created
    path = f"/surgery-queue/{created['id']}"

    status, read = send("read", "GET", path)
    assert status == 200 and read == created

    replaced_body = entry | {"priority": 1, "status": "scheduled"}
    status, replaced = send("replace", "PUT", path, replaced_body)
    assert status == 200 and replaced == replaced_body | {"id": created["id"]}

    status, read_again = send("read_after_replace", "GET", path)
    assert status == 200 and read_again == replaced

    status, _ = send("delete", "DELETE", path)
    assert status == 204

    status, _ = send("read_after_delete", "GET", path)
    assert status == 404

    save_json("lab3/stage4_crud.json", {"pods": pods, "requests": log})
    print(f"\npods: {pods}")
    for row in log:
        print(f"  {row['step']:<20} {row['method']:<6} {row['status']}  X-Pod={row['x_pod']}")

    assert len(pods) == CRUD_REPLICAS
    assert all(row["x_pod"] in pods for row in log), log
