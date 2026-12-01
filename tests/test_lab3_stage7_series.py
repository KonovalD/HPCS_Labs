"""Lab 3, step 7: one stepped run per replica count N = 1, 2, 3, R (kubectl scale), step 6 connection model.

G comes from lab 2 (same machine, results/lab2/generator_limit.json). Per-pod Prometheus data is pulled right
after each run; results go to results/lab3/series/n<N>.json.
"""

import time

import pytest

from loadgen.analysis import check_generator_limited, get_histogram_quantile
from loadgen.generator import build_paths
from loadgen.k8s_metrics import get_run_pod_series, get_step_pod_metrics
from loadgen.prometheus_api import PrometheusClient
from loadgen.prometheus_metrics import get_bucket_counts
from loadgen.stepped import get_generator_limit, save_run
from tests.conftest import PROMETHEUS_URL, get_seeded_ids
from tests.lab2_utils import GENERATOR_LIMIT_FILE, get_best_step, wait_for_web_targets
from tests.lab3_utils import (
    SERIES_DIR, SERIES_REPLICAS, STEP_SECONDS, TRANSIENT_SECONDS, get_pods, run_lab3_profile, scale_web_deployment,
)

pytestmark = pytest.mark.lab3_stage7

# cAdvisor refreshes CFS counters every 10-15 s; wait so the last step's window is complete in Prometheus.
PROMETHEUS_SETTLE_SECONDS = 20


@pytest.mark.parametrize("replicas", SERIES_REPLICAS)
def test_series_run(replicas: int) -> None:
    if not GENERATOR_LIMIT_FILE.exists():
        pytest.skip("G from lab 2 is missing: results/lab2/generator_limit.json")
    generator_limit = get_generator_limit(GENERATOR_LIMIT_FILE)

    scale_web_deployment(replicas)
    wait_for_web_targets(replicas)
    pods = {p["metadata"]["name"]: p["spec"]["nodeName"] for p in get_pods("web")}
    paths = build_paths(get_seeded_ids())

    result = run_lab3_profile(paths, generator_limit)

    time.sleep(PROMETHEUS_SETTLE_SECONDS)
    client = PrometheusClient(PROMETHEUS_URL)
    start = result["summary"]["start_at_unix"]
    end = start + result["seconds"][-1]["t"] + 1
    result["pod_steps"] = [get_step_pod_metrics(client, start, step, list(pods)) for step in result["steps"]]
    result["pod_series"] = get_run_pod_series(client, start, end, list(pods), STEP_SECONDS - TRANSIENT_SECONDS)
    result["meta"] = {"replicas": replicas, "pods": pods, "generator_limit": generator_limit}
    save_run(result, SERIES_DIR / f"n{replicas}.json")

    best = get_best_step(result)
    pod_step = next(s for s in result["pod_steps"] if s["step"] == best["step"])
    p99_server = get_histogram_quantile(0.99, get_bucket_counts(pod_step))
    unreached = check_generator_limited(result["summary"]["throughput"], result["steps"][-1], generator_limit)

    print(
        f"\nN={replicas} pods={pods}\n  X={result['summary']['throughput']:.1f}±{result['summary']['spread']:.1f} "
        f"at target {best['target_rate']:.0f}; p99 client={best['p99_ms']} ms, p99 server={p99_server['value']}; "
        f"rps by pod={pod_step['rps_by_pod']}; throttling mean={pod_step['throttling_mean']} "
        f"max={pod_step['throttling_max']}; stop={result['summary']['stop_reason']}; unreached={unreached}"
    )

    assert result["steps"], "no complete step"
    assert len(pods) == replicas, pods
