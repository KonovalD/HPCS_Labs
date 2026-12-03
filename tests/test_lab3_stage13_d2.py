"""Lab 3, step 13, extra requirement Д2: max_connections = 2·pool + 5 = 15, connection shortage on R replicas,
fix by DB_POOL_SIZE = floor((max_connections - 4) / R) = 2 in the ConfigMap.

Order inside the module matters (scan -> before fix -> after fix). The module fixture always restores the
manifests' values (max_connections = 100, DB_POOL_SIZE = 5) at the end. Results: results/lab3/d2/.
"""

import json
import math
import time
from pathlib import Path
from typing import Any

import pytest

from loadgen.generator import build_paths
from loadgen.prometheus_api import PrometheusClient
from loadgen.stepped import get_generator_limit, save_run
from tests.conftest import PROMETHEUS_URL, get_seeded_ids, save_json
from tests.lab2_utils import GENERATOR_LIMIT_FILE
from tests.lab3_utils import (
    LAB3_DIR, MAX_REPLICAS, NAMESPACE, ROLLOUT_TIMEOUT_SECONDS, get_kubectl_json, get_pods, run_kubectl,
    run_lab3_profile, scale_web_deployment,
)

pytestmark = pytest.mark.lab3_stage13

ROOT = Path(__file__).resolve().parent.parent
D2_DIR = LAB3_DIR / "d2"
POOL_SIZE = 5
SHORT_MAX_CONNECTIONS = 2 * POOL_SIZE + 5
RESERVED_CONNECTIONS = 4
FIXED_POOL_SIZE = (SHORT_MAX_CONNECTIONS - RESERVED_CONNECTIONS) // MAX_REPLICAS
SCAN_RATE_PER_REPLICA = 350  # close to X(1) = 400, so every pod's pool is driven to its full size
SCAN_SEGMENTS_SECONDS = (10, 30)
READY_WAIT_SECONDS = 90
DB_LOG_PATTERN = "too many clients"


def run_psql(sql: str) -> str:
    return run_kubectl(
        "exec", "-n", NAMESPACE, "db-0", "-c", "postgres", "--",
        "sh", "-c", 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$0"', sql,
    )


def switch_db_max_connections(value: int) -> None:
    patch = [{"op": "replace", "path": "/spec/template/spec/containers/0/args", "value": ["-c", f"max_connections={value}"]}]
    run_kubectl("patch", "statefulset", "db", "-n", NAMESPACE, "--type=json", "-p", json.dumps(patch))
    run_kubectl("rollout", "status", "statefulset/db", "-n", NAMESPACE, f"--timeout={ROLLOUT_TIMEOUT_SECONDS}s",
                timeout=ROLLOUT_TIMEOUT_SECONDS + 10)


def restart_web() -> None:
    run_kubectl("rollout", "restart", "deployment/web", "-n", NAMESPACE)
    run_kubectl("rollout", "status", "deployment/web", "-n", NAMESPACE, f"--timeout={ROLLOUT_TIMEOUT_SECONDS}s",
                timeout=ROLLOUT_TIMEOUT_SECONDS + 10)


def scale_web_without_wait(replicas: int) -> int:
    """Scales web and waits up to READY_WAIT_SECONDS for `replicas` ready pods; returns how many became ready
    (pods without a DB connection fail /healthz and stay unready, so rollout status could block)."""
    run_kubectl("scale", "deployment/web", "-n", NAMESPACE, f"--replicas={replicas}")
    started = time.perf_counter()
    ready = 0
    while time.perf_counter() - started < READY_WAIT_SECONDS:
        ready = get_kubectl_json("get", "deployment", "web", "-n", NAMESPACE)["status"].get("readyReplicas", 0)
        if ready == replicas:
            break
        time.sleep(2)

    return ready


def get_ready_replicas() -> int:
    return get_kubectl_json("get", "deployment", "web", "-n", NAMESPACE)["status"].get("readyReplicas", 0)


def count_db_log_errors(since_s: float) -> int:
    logs = run_kubectl("logs", "db-0", "-n", NAMESPACE, "-c", "postgres", f"--since={math.ceil(since_s)}s")

    return sum(1 for line in logs.splitlines() if DB_LOG_PATTERN in line)


def get_db_log_samples(since_s: float, limit: int = 3) -> list[str]:
    logs = run_kubectl("logs", "db-0", "-n", NAMESPACE, "-c", "postgres", f"--since={math.ceil(since_s)}s")

    return [line for line in logs.splitlines() if DB_LOG_PATTERN in line][:limit]


def get_max_db_connections(start_unix: float, end_unix: float) -> float | None:
    window = max(int(end_unix - start_unix), 1)
    rows = PrometheusClient(PROMETHEUS_URL).get_instant(
        f'max_over_time(sum(pg_stat_activity_count{{job="postgres"}})[{window}s:5s])', end_unix,
    )

    return float(rows[0]["value"][1]) if rows else None


def build_run_errors(result: dict[str, Any]) -> dict[str, int]:
    return {
        "requests": sum(row["send_rate"] for row in result["seconds"]),
        "ok": sum(row["ok"] for row in result["seconds"]),
        "non_2xx": sum(row["non_2xx"] for row in result["seconds"]),
        "timeouts": sum(row["timeouts"] for row in result["seconds"]),
        "conn_errors": sum(row["conn_errors"] for row in result["seconds"]),
    }


def run_measured(result_runner: Any) -> tuple[dict[str, Any], dict[str, Any]]:
    """Runs a profile and collects generator errors, DB log errors and peak DB connections over it."""
    started = time.time()
    result = result_runner()
    elapsed = time.time() - started + 5
    end = result["summary"]["start_at_unix"] + result["seconds"][-1]["t"] + 1
    time.sleep(10)  # one more scrape of postgres-exporter
    info = {
        "errors": build_run_errors(result),
        "db_log_too_many_clients": count_db_log_errors(elapsed + 10),
        "db_log_samples": get_db_log_samples(elapsed + 10),
        "db_connections_max": get_max_db_connections(result["summary"]["start_at_unix"], end),
        "ready_replicas_after": get_ready_replicas(),
    }

    return result, info


@pytest.fixture(scope="module", autouse=True)
def restore_baseline() -> None:
    yield
    run_kubectl("apply", "-n", NAMESPACE, "-f", str(ROOT / "k8s" / "manifests" / "db" / "statefulset.yaml"))
    run_kubectl("apply", "-n", NAMESPACE, "-f", str(ROOT / "k8s" / "manifests" / "web" / "configmap.yaml"))
    run_kubectl("rollout", "status", "statefulset/db", "-n", NAMESPACE, f"--timeout={ROLLOUT_TIMEOUT_SECONDS}s",
                timeout=ROLLOUT_TIMEOUT_SECONDS + 10)
    restart_web()
    scale_web_deployment(MAX_REPLICAS)


def test_step13_shortage_scan() -> None:
    run_kubectl("delete", "hpa", "web", "-n", NAMESPACE, "--ignore-not-found")
    scale_web_deployment(1)
    switch_db_max_connections(SHORT_MAX_CONNECTIONS)
    restart_web()
    assert run_psql("SHOW max_connections") == str(SHORT_MAX_CONNECTIONS)
    paths = build_paths(get_seeded_ids())

    rows = []
    for replicas in range(1, MAX_REPLICAS + 1):
        ready = scale_web_without_wait(replicas)
        warm_s, load_s = SCAN_SEGMENTS_SECONDS
        segments = [(warm_s, 100), (load_s, SCAN_RATE_PER_REPLICA * replicas)]
        result, info = run_measured(lambda: run_lab3_profile(paths, None, segments=segments))
        load = result["steps"][1]
        rows.append({
            "replicas": replicas,
            "ready_before": ready,
            "target_rate": load["target_rate"],
            "achieved_mean": load["achieved_mean"],
            "p99_ms": load["p99_ms"],
            "non_2xx_share": load["non_2xx_share"],
        } | info)
        print(f"\nN={replicas}: ready={ready} achieved={load['achieved_mean']}/{load['target_rate']} "
              f"errors={info['errors']} db_log={info['db_log_too_many_clients']} db_conns_max={info['db_connections_max']}")

    first_error = next(
        (r["replicas"] for r in rows
         if r["errors"]["non_2xx"] or r["errors"]["conn_errors"] or r["db_log_too_many_clients"] or r["ready_before"] < r["replicas"]),
        None,
    )
    save_json("lab3/d2/scan.json", {"max_connections": SHORT_MAX_CONNECTIONS, "pool_size": POOL_SIZE,
                                    "first_error_replicas": first_error, "rows": rows})

    assert first_error is not None, "no shortage reproduced with max_connections = 15"


def run_series_point(name: str, pool_size: int) -> dict[str, Any]:
    paths = build_paths(get_seeded_ids())
    generator_limit = get_generator_limit(GENERATOR_LIMIT_FILE)
    ready = scale_web_without_wait(MAX_REPLICAS)
    result, info = run_measured(lambda: run_lab3_profile(paths, generator_limit))
    info |= {"ready_before": ready, "pool_size": pool_size, "max_connections": SHORT_MAX_CONNECTIONS,
             "pods": sorted(p["metadata"]["name"] for p in get_pods("web")),
             "X": result["summary"]["throughput"], "spread": result["summary"]["spread"],
             "at_target_rate": result["summary"]["at_target_rate"]}
    result["meta"] = info
    save_run(result, D2_DIR / f"{name}.json")
    print(f"\n{name}: X={info['X']}±{info['spread']} at {info['at_target_rate']}; ready={ready}; errors={info['errors']}; "
          f"db_log={info['db_log_too_many_clients']}; db_conns_max={info['db_connections_max']}")

    return info


def test_step13_before_fix() -> None:
    info = run_series_point("before_fix", POOL_SIZE)

    assert info["errors"]["requests"] > 0


def test_step13_after_fix() -> None:
    patch = json.dumps({"data": {"DB_POOL_SIZE": str(FIXED_POOL_SIZE)}})
    run_kubectl("patch", "configmap", "web-config", "-n", NAMESPACE, "--type=merge", "-p", patch)
    scale_web_deployment(1)
    restart_web()
    info = run_series_point("after_fix", FIXED_POOL_SIZE)

    assert info["db_log_too_many_clients"] == 0, info["db_log_samples"]
