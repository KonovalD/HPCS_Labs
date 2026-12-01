"""Lab 3, step 3: PostgreSQL StatefulSet on the infra node, migration Job, data survives `kubectl delete pod`."""

import json
import time
import uuid
from typing import Any

import pytest

from tests.conftest import save_json
from tests.lab3_utils import NAMESPACE, check_is_ready, get_kubectl_json, run_kubectl

pytestmark = pytest.mark.lab3_stage3

DB_POD = "db-0"
DB_PVC = "pgdata-db-0"
INFRA_NODE = "k3d-vos-lab3-server-0"
EXPECTED_MAX_CONNECTIONS = "100"
POD_RESTART_WAIT_SECONDS = 180


def run_psql(sql: str) -> str:
    # SQL goes in as $0 so it needs no shell quoting; credentials come from the pod's own env.
    return run_kubectl(
        "exec", "-n", NAMESPACE, DB_POD, "-c", "postgres", "--",
        "sh", "-c", 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -tAc "$0"', sql,
    )


def get_db_pod() -> dict[str, Any]:
    return get_kubectl_json("get", "pod", DB_POD, "-n", NAMESPACE)


def get_restarted_db_pod(old_uid: str) -> tuple[dict[str, Any], float]:
    """Waits until the StatefulSet has recreated db-0 (new uid) and it is Ready."""
    started = time.perf_counter()
    while time.perf_counter() - started < POD_RESTART_WAIT_SECONDS:
        try:
            pod = get_db_pod()
        except AssertionError:  # the old pod is gone and the new one is not created yet
            pod = None
        if pod and pod["metadata"]["uid"] != old_uid and check_is_ready(pod):
            return pod, time.perf_counter() - started
        time.sleep(1)

    raise AssertionError(f"{DB_POD} was not Ready again within {POD_RESTART_WAIT_SECONDS} s")


def test_db_placement_and_settings() -> None:
    pod = get_db_pod()
    job = get_kubectl_json("get", "job", "db-migrate", "-n", NAMESPACE)
    pvc = get_kubectl_json("get", "pvc", DB_PVC, "-n", NAMESPACE)
    max_connections = run_psql("SHOW max_connections")
    table = run_psql("SELECT to_regclass('public.surgery_queue')")

    summary = {
        "node": pod["spec"]["nodeName"],
        "ready": check_is_ready(pod),
        "max_connections": max_connections,
        "migration_succeeded": job["status"].get("succeeded", 0),
        "table": table,
        "pvc": {"phase": pvc["status"]["phase"], "storage_class": pvc["spec"]["storageClassName"],
                "volume": pvc["spec"].get("volumeName")},
    }
    save_json("lab3/stage3_db.json", summary)
    print(f"\ndb: {json.dumps(summary, indent=2)}")

    assert summary["ready"] and summary["node"] == INFRA_NODE, summary
    assert max_connections == EXPECTED_MAX_CONNECTIONS, summary
    assert summary["migration_succeeded"] >= 1 and table == "surgery_queue", summary
    assert summary["pvc"]["phase"] == "Bound", summary


def test_data_survives_pod_delete() -> None:
    patient_code = f"lab3-{uuid.uuid4().hex[:12]}"
    entry_id = run_psql(
        "INSERT INTO surgery_queue (patient_code, procedure_type, priority, queued_on, expected_on, status) "
        f"VALUES ('{patient_code}', 'persistence check', 3, CURRENT_DATE, CURRENT_DATE, 'waiting') RETURNING id"
    ).splitlines()[0]
    pod_before = get_db_pod()
    pvc_uid_before = get_kubectl_json("get", "pvc", DB_PVC, "-n", NAMESPACE)["metadata"]["uid"]

    run_kubectl("delete", "pod", DB_POD, "-n", NAMESPACE)
    pod_after, restart_s = get_restarted_db_pod(pod_before["metadata"]["uid"])

    found = run_psql(f"SELECT patient_code FROM surgery_queue WHERE id = {entry_id}")
    pvc_uid_after = get_kubectl_json("get", "pvc", DB_PVC, "-n", NAMESPACE)["metadata"]["uid"]
    run_psql(f"DELETE FROM surgery_queue WHERE id = {entry_id}")

    summary = {
        "entry_id": int(entry_id),
        "patient_code": patient_code,
        "pod_uid_before": pod_before["metadata"]["uid"],
        "pod_uid_after": pod_after["metadata"]["uid"],
        "node_after": pod_after["spec"]["nodeName"],
        "restart_to_ready_s": round(restart_s, 1),
        "pvc_uid_unchanged": pvc_uid_before == pvc_uid_after,
        "row_found_after_restart": found == patient_code,
    }
    save_json("lab3/stage3_persistence.json", summary)
    print(f"\npersistence: {json.dumps(summary, indent=2)}")

    assert summary["pod_uid_before"] != summary["pod_uid_after"], summary
    assert summary["pvc_uid_unchanged"] and summary["row_found_after_restart"], summary
