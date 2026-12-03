"""Lab 4, step 2: worker Deployment spec, Prometheus scrapes the worker, 20 tasks on one worker give t_io and t_cpu."""

import json
import time
from collections.abc import Iterator
from typing import Any

import pytest

from app.services.worker.slice_processor import SliceProcessor
from loadgen.prometheus_api import PrometheusClient
from loadgen.task_generator import build_task_summary, run_task_loop, save_task_run
from tests.conftest import BASE_URL, PROMETHEUS_URL, get_seeded_ids, save_json
from tests.lab3_utils import NAMESPACE, get_kubectl_json, get_pods
from tests.lab4_utils import (
    LAB4_DIR, LEASE_SECONDS, POLL_INTERVAL_MS, WORKER_IMAGE, get_metric_samples, get_sample,
    get_worker_metrics_text, scale_worker_deployment, wait_for_idle_queue, wait_for_tasks_finished,
)

pytestmark = pytest.mark.lab4_stage2

SINGLE_WORKER_TASKS = 20
SINGLE_WORKER_RATE = 10
STEPS = ("claim", "fetch", "process", "store")
SCRAPE_WAIT_SECONDS = 60


@pytest.fixture(scope="module")
def one_worker() -> Iterator[list[int]]:
    scale_worker_deployment(1)
    yield get_seeded_ids()


def get_env_sources(container: dict[str, Any]) -> dict[str, Any]:
    return {e["name"]: e.get("valueFrom", {"value": e.get("value")}) for e in container.get("env", [])}


def test_worker_spec() -> None:
    deployment = get_kubectl_json("get", "deployment", "worker", "-n", NAMESPACE)
    pod_spec = deployment["spec"]["template"]["spec"]
    container = pod_spec["containers"][0]
    last_applied = json.loads(deployment["metadata"]["annotations"]["kubectl.kubernetes.io/last-applied-configuration"])
    config = get_kubectl_json("get", "configmap", "worker-config", "-n", NAMESPACE)["data"]
    summary = {
        "replicas_in_manifest": "replicas" in last_applied["spec"],
        "image": container["image"],
        "resources": container["resources"],
        "termination_grace_s": pod_spec["terminationGracePeriodSeconds"],
        "worker_id_source": get_env_sources(container)["WORKER_ID"],
        "ports": container["ports"],
        "configmap": config,
    }
    save_json("lab4/stage2_worker_spec.json", summary)
    print(f"\nworker spec: {json.dumps(summary, indent=2, ensure_ascii=False)}")

    assert not summary["replicas_in_manifest"], summary
    assert summary["image"] == WORKER_IMAGE
    assert summary["resources"] == {"requests": {"cpu": "250m"}, "limits": {"cpu": "500m", "memory": "512Mi"}}
    assert summary["termination_grace_s"] == 30
    assert summary["worker_id_source"] == {"fieldRef": {"apiVersion": "v1", "fieldPath": "metadata.name"}}
    assert float(config["LEASE_SECONDS"]) == LEASE_SECONDS
    assert float(config["POLL_INTERVAL_MS"]) == POLL_INTERVAL_MS
    assert float(config["FAIL_RATE"]) == 0


def test_worker_scraped(one_worker: list[int]) -> None:
    pod = get_pods("worker")[0]["metadata"]["name"]
    client = PrometheusClient(PROMETHEUS_URL)
    started = time.monotonic()
    series: list[dict[str, Any]] = []
    while time.monotonic() - started < SCRAPE_WAIT_SECONDS:
        series = client.get_instant(f'up{{job="worker",pod="{pod}"}}', time.time())
        if series and series[0]["value"][1] == "1":
            break
        time.sleep(2)
    names = {
        s["metric"]["__name__"]
        for s in client.get_instant(f'{{job="worker",pod="{pod}",__name__=~"worker_.*"}}', time.time())
    }
    summary = {"pod": pod, "up": series, "worker_series": sorted(names)}
    save_json("lab4/stage2_worker_scrape.json", summary)
    print(f"\nscrape: {json.dumps(summary, indent=2)}")

    assert series and series[0]["value"][1] == "1", summary
    assert {
        "worker_tasks_total", "worker_claims_total", "worker_task_duration_seconds_bucket", "worker_tasks_in_flight",
    } <= names, names


def test_single_worker_tasks(one_worker: list[int]) -> None:
    wait_for_idle_queue()
    pod = get_pods("worker")[0]["metadata"]["name"]
    before = get_metric_samples(get_worker_metrics_text(pod))

    started = time.monotonic()
    records = run_task_loop(BASE_URL, one_worker, SINGLE_WORKER_RATE, SINGLE_WORKER_TASKS)
    task_summary = build_task_summary(records, SINGLE_WORKER_RATE)
    save_task_run(records, task_summary, LAB4_DIR / "stage2_tasks.json")
    tasks = wait_for_tasks_finished(task_summary["task_ids"])
    wall_s = time.monotonic() - started

    after = get_metric_samples(get_worker_metrics_text(pod))
    step_s = {
        step: (
            get_sample(after, "worker_task_duration_seconds_sum", step=step)
            - get_sample(before, "worker_task_duration_seconds_sum", step=step)
        )
        for step in STEPS
    }
    step_counts = {
        step: (
            get_sample(after, "worker_task_duration_seconds_count", step=step)
            - get_sample(before, "worker_task_duration_seconds_count", step=step)
        )
        for step in STEPS
    }
    done = get_sample(after, "worker_tasks_total", result="done") - get_sample(before, "worker_tasks_total", result="done")
    t_io = (step_s["fetch"] + step_s["store"]) / done
    t_cpu = step_s["process"] / done
    t_poll = POLL_INTERVAL_MS / 1000
    sample = tasks[0]
    local = SliceProcessor().build_slice_result(sample["seed"]).model_dump()
    summary = {
        "worker_pod": pod,
        "tasks": len(tasks),
        "created": task_summary["created"],
        "statuses": sorted({t["status"] for t in tasks}),
        "workers": sorted({t["result"]["worker_id"] for t in tasks if t["result"]}),
        "max_attempts_seen": max(t["attempts"] for t in tasks),
        "done_by_metrics": done,
        "claims_task": get_sample(after, "worker_claims_total", result="task")
        - get_sample(before, "worker_claims_total", result="task"),
        "step_mean_ms": {s: round(step_s[s] / step_counts[s] * 1000, 2) for s in STEPS if step_counts[s]},
        "t_io_ms": round(t_io * 1000, 2),
        "t_cpu_ms": round(t_cpu * 1000, 2),
        "x1_estimate_per_s": round(1 / (t_io + t_cpu + t_poll / 2), 2),
        "wall_s": round(wall_s, 1),
        "sample_task": {"id": sample["id"], "seed": sample["seed"], "result": sample["result"]["result"]},
        "sample_recomputed_locally": local,
    }
    save_json("lab4/stage2_single_worker.json", summary)
    print(f"\nsingle worker: {json.dumps(summary, indent=2, ensure_ascii=False)}")

    assert summary["created"] == SINGLE_WORKER_TASKS
    assert summary["statuses"] == ["done"], summary
    assert summary["workers"] == [pod], summary
    assert summary["max_attempts_seen"] == 1
    assert done == SINGLE_WORKER_TASKS, summary
    assert summary["sample_task"]["result"]["p_lo"] == local["p_lo"]
    assert summary["sample_task"]["result"]["p_hi"] == local["p_hi"]
    assert summary["sample_task"]["result"]["removed"] == local["removed"]
    assert summary["sample_task"]["result"]["mean"] == pytest.approx(local["mean"])
