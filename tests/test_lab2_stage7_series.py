"""Lab 2, step 7: one stepped run per instance count (1-4), with server data from Prometheus and docker stats.

Needs G from step 6 (results/lab2/generator_limit.json). Results go to results/lab2/cpus<web cpu limit>/n<N>.json.
Prometheus data is pulled right after each run, so the charts (step 8) do not depend on the Prometheus volume.
"""

import math
import time

import pytest

from loadgen.analysis import check_generator_limited, get_histogram_quantile
from loadgen.docker_stats import DockerStatsSampler
from loadgen.generator import build_paths
from loadgen.prometheus_api import PrometheusClient
from loadgen.prometheus_metrics import get_bucket_counts, get_run_series, get_step_server_metrics
from loadgen.stepped import get_generator_limit, run_stepped_profile, save_run
from tests.conftest import BASE_URL, PROMETHEUS_URL, get_seeded_ids, scale_web
from tests.lab2_utils import (
    COMPOSE_NAME_PREFIX, GENERATOR_LIMIT_FILE, SERIES_INSTANCES, get_best_step, get_dataset_dir,
    get_docker_resources, get_server_step, get_web_cpu_limit, wait_for_web_targets,
)

pytestmark = pytest.mark.lab2_stage7

# Lets the last scrape after the run land before Prometheus is queried (scrape_interval is 5 s).
PROMETHEUS_SETTLE_SECONDS = 10


@pytest.mark.parametrize("instances", SERIES_INSTANCES)
def test_series_run(instances: int) -> None:
    if not GENERATOR_LIMIT_FILE.exists():
        pytest.skip("run `pytest -m lab2_stage6` first: G is missing")
    generator_limit = get_generator_limit(GENERATOR_LIMIT_FILE)

    scale_web(instances)
    paths = build_paths(get_seeded_ids())
    wait_for_web_targets(instances)
    web_cpus = get_web_cpu_limit()

    with DockerStatsSampler(COMPOSE_NAME_PREFIX) as sampler:
        result = run_stepped_profile(BASE_URL, paths, generator_limit=generator_limit)

    time.sleep(PROMETHEUS_SETTLE_SECONDS)
    client = PrometheusClient(PROMETHEUS_URL)
    start = result["summary"]["start_at_unix"]
    end = start + result["seconds"][-1]["t"] + 1
    result["server_steps"] = [get_step_server_metrics(client, start, step) for step in result["steps"]]
    result["prometheus_series"] = get_run_series(client, start, end)
    result["docker_stats"] = sampler.samples
    result["meta"] = {
        "instances": instances,
        "web_cpus": web_cpus,
        "generator_limit": generator_limit,
        "docker": get_docker_resources(),
    }
    save_run(result, get_dataset_dir(web_cpus) / f"n{instances}.json")

    best = get_best_step(result)
    server = get_server_step(result, best["step"])
    p99_server = get_histogram_quantile(0.99, get_bucket_counts(server))
    limited = check_generator_limited(result["summary"]["throughput"], result["steps"][-1], generator_limit)
    p99_text = (
        f"> {p99_server['value'] * 1000:g} ms" if p99_server["beyond_last"]
        else f"{p99_server['value'] * 1000:.1f} ms" if p99_server["value"] is not None else "n/a"
    )

    print(
        f"\nN={instances} cpus={web_cpus:g}: X={result['summary']['throughput']:.1f}±{result['summary']['spread']:.1f} "
        f"at target {best['target_rate']:.0f}; p99 client={best['p99_ms']} ms, p99 server={p99_text}; "
        f"non-2xx={best['non_2xx_share']}; cpu/inst={server['cpu_mean']}; in-flight/inst={server['in_flight_mean']}; "
        f"stop={result['summary']['stop_reason']}; generator-limited={limited}"
    )

    assert result["steps"], "no complete step"

    assert not math.isnan(result["summary"]["throughput"])
