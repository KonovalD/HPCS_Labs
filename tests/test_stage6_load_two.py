"""Stage 6: same series on two web instances + proof that nginx spreads requests over both."""

import re
import uuid
from collections import Counter

import pytest

from tests.conftest import LOAD_RATES, run_compose, save_json, send_http
from tests.load_series import run_load_level

pytestmark = pytest.mark.stage6

PROBE_REQUESTS = 200


def test_requests_distributed(two_instances: list[int]) -> None:
    token = uuid.uuid4().hex
    for i in range(PROBE_REQUESTS):
        status, _ = send_http("GET", f"/surgery-queue/{two_instances[i % len(two_instances)]}?probe={token}")

        assert status == 200

    logs = run_compose("logs", "--no-log-prefix", "lb").stdout
    upstreams = Counter(re.findall(rf"probe={token}.*?upstream=(\S+)", logs))
    save_json("stage6_distribution.json", {"probe_requests": PROBE_REQUESTS, "by_upstream": upstreams})

    print(f"\ndistribution: {dict(upstreams)}")

    assert len(upstreams) == 2, upstreams

    assert min(upstreams.values()) >= 0.3 * PROBE_REQUESTS


@pytest.mark.parametrize("rate", LOAD_RATES)
def test_series_two_instances(two_instances: list[int], rate: int) -> None:
    median = run_load_level(two_instances, 2, rate)
    if rate < max(LOAD_RATES):
        assert median["achieved_rate"] >= 0.95 * rate

        assert median["non_2xx_share"] < 0.01
