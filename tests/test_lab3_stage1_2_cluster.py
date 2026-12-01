"""Lab 3, steps 1-2: the k3d cluster built by k8s/deploy.sh (run it before this test)."""

import json
from typing import Any

import pytest

from tests.conftest import save_json
from tests.lab3_utils import NAMESPACE, check_is_ready, get_kubectl_json

pytestmark = pytest.mark.lab3_stage1_2

IMAGE = "surgery-queue-web:lab3"
CONTROL_PLANE_LABEL = "node-role.kubernetes.io/control-plane"


def check_has_image(node: dict[str, Any]) -> bool:
    return any(IMAGE in name for image in node["status"].get("images", []) for name in image.get("names", []))


@pytest.fixture(scope="module")
def nodes() -> list[dict[str, Any]]:
    return get_kubectl_json("get", "nodes")["items"]


def test_cluster_topology(nodes: list[dict[str, Any]]) -> None:
    servers = [n for n in nodes if CONTROL_PLANE_LABEL in n["metadata"]["labels"]]
    agents = [n for n in nodes if CONTROL_PLANE_LABEL not in n["metadata"]["labels"]]

    summary = [
        {
            "name": n["metadata"]["name"],
            "ready": check_is_ready(n),
            "role_label": n["metadata"]["labels"].get("role"),
            "taints": n["spec"].get("taints", []),
            "has_web_image": check_has_image(n),
        }
        for n in nodes
    ]
    save_json("lab3/stage1_2_cluster.json", {"nodes": summary})
    print(f"\nnodes: {json.dumps(summary, indent=2)}")

    assert len(servers) == 1 and len(agents) == 2, summary
    assert all(check_is_ready(n) for n in nodes), summary

    server = servers[0]
    assert server["metadata"]["labels"].get("role") == "infra", summary
    assert {"key": CONTROL_PLANE_LABEL, "value": "true", "effect": "NoSchedule"} in server["spec"].get("taints", []), summary

    assert all(check_has_image(n) for n in agents), summary


def test_db_secret_exists() -> None:
    secret = get_kubectl_json("get", "secret", "db-credentials", "-n", NAMESPACE)

    assert {"POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB"} <= set(secret["data"])
