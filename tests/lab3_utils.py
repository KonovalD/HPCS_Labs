"""Shared kubectl helpers for the lab 3 tests (cluster built by k8s/deploy.sh)."""

import json
import subprocess
from typing import Any

NAMESPACE = "surgery-queue"
KUBECTL_TIMEOUT_SECONDS = 60


def run_kubectl(*args: str) -> str:
    result = subprocess.run(["kubectl", *args], capture_output=True, text=True, timeout=KUBECTL_TIMEOUT_SECONDS)
    assert result.returncode == 0, f"kubectl {' '.join(args)} failed (was k8s/deploy.sh run?):\n{result.stderr.strip()}"

    return result.stdout.strip()


def get_kubectl_json(*args: str) -> dict[str, Any]:
    return json.loads(run_kubectl(*args, "-o", "json"))


def check_is_ready(obj: dict[str, Any]) -> bool:
    """Ready condition of a node or a pod."""
    return any(c["type"] == "Ready" and c["status"] == "True" for c in obj["status"].get("conditions", []))
