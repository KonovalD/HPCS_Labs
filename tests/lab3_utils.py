"""Shared kubectl helpers for the lab 3 tests (cluster built by k8s/deploy.sh)."""

import http.client
import json
import subprocess
from typing import Any
from urllib.parse import urlsplit

from loadgen.stepped import run_stepped_profile
from tests.conftest import BASE_URL, RESULTS_DIR

NAMESPACE = "surgery-queue"
INFRA_NODE = "k3d-vos-lab3-server-0"
KUBECTL_TIMEOUT_SECONDS = 60
ROLLOUT_TIMEOUT_SECONDS = 180

LAB3_DIR = RESULTS_DIR / "lab3"
SERIES_DIR = LAB3_DIR / "series"
MAX_REPLICAS = 5  # variant 11: R = 3 + (11 mod 3)
SERIES_REPLICAS = (1, 2, 3, MAX_REPLICAS)
# Step 6 connection model and step length; it applies to every lab 3 run.
CONNECTIONS = 8 * MAX_REPLICAS
REQUESTS_PER_CONNECTION = 100
STEP_SECONDS = 30
TRANSIENT_SECONDS = 10


def run_lab3_profile(paths: list[str], generator_limit: float | None, max_steps: int | None = None) -> dict[str, Any]:
    kwargs = {"max_steps": max_steps} if max_steps else {}

    return run_stepped_profile(
        BASE_URL, paths, generator_limit, step_seconds=STEP_SECONDS, transient_seconds=TRANSIENT_SECONDS,
        connections=CONNECTIONS, requests_per_connection=REQUESTS_PER_CONNECTION, **kwargs,
    )


def run_kubectl(*args: str, timeout: float = KUBECTL_TIMEOUT_SECONDS) -> str:
    result = subprocess.run(["kubectl", *args], capture_output=True, text=True, timeout=timeout)
    assert result.returncode == 0, f"kubectl {' '.join(args)} failed (was k8s/deploy.sh run?):\n{result.stderr.strip()}"

    return result.stdout.strip()


def get_kubectl_json(*args: str) -> dict[str, Any]:
    return json.loads(run_kubectl(*args, "-o", "json"))


def check_is_ready(obj: dict[str, Any]) -> bool:
    """Ready condition of a node or a pod."""
    return any(c["type"] == "Ready" and c["status"] == "True" for c in obj["status"].get("conditions", []))


def get_pods(app: str) -> list[dict[str, Any]]:
    """Pods of an app, without ones still terminating (preStop + grace period) after a scale-down."""
    pods = get_kubectl_json("get", "pods", "-n", NAMESPACE, "-l", f"app={app}")["items"]

    return [p for p in pods if "deletionTimestamp" not in p["metadata"]]


def scale_web_deployment(replicas: int) -> None:
    run_kubectl("scale", "deployment/web", "-n", NAMESPACE, f"--replicas={replicas}")
    run_kubectl(
        "rollout", "status", "deployment/web", "-n", NAMESPACE, f"--timeout={ROLLOUT_TIMEOUT_SECONDS}s",
        timeout=ROLLOUT_TIMEOUT_SECONDS + 10,
    )


def send_http_with_pod(method: str, path: str, body: Any = None, timeout: float = 5) -> tuple[int, Any, str | None]:
    """One request on a fresh connection (so kube-proxy picks a pod anew); returns status, JSON body, X-Pod."""
    parsed = urlsplit(BASE_URL)
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port or 80, timeout=timeout)
    try:
        payload = json.dumps(body) if body is not None else None
        headers = {"Content-Type": "application/json"} if payload is not None else {}
        conn.request(method, path, body=payload, headers=headers)
        response = conn.getresponse()
        raw = response.read()

        return response.status, (json.loads(raw) if raw else None), response.getheader("X-Pod")
    finally:
        conn.close()
