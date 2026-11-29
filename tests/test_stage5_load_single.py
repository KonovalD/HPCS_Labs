"""Stage 5: generator self-check on /noop, then 10/100/500 rps on one web instance."""

import pytest

from loadgen.generator import run_open_loop
from loadgen.stats import get_run_summary
from tests.conftest import BASE_URL, LOAD_DURATION_SECONDS, LOAD_RATES, LOAD_WARMUP_SECONDS, save_summary
from tests.load_series import run_load_level

pytestmark = pytest.mark.stage5

NOOP_RATE = max(LOAD_RATES)


def test_generator_limit_on_noop(one_instance: list[int]) -> None:
    records = run_open_loop(BASE_URL, ["/noop"], NOOP_RATE, LOAD_DURATION_SECONDS, LOAD_WARMUP_SECONDS)
    summary = get_run_summary(records, NOOP_RATE, LOAD_WARMUP_SECONDS, LOAD_DURATION_SECONDS)
    save_summary("noop", str(NOOP_RATE), summary)

    print(f"\nnoop: {summary}")

    assert summary["achieved_rate"] >= 0.95 * NOOP_RATE, "generator itself cannot hold the top rate"


@pytest.mark.parametrize("rate", LOAD_RATES)
def test_series_one_instance(one_instance: list[int], rate: int) -> None:
    median = run_load_level(one_instance, 1, rate)
    if rate < max(LOAD_RATES):
        assert median["achieved_rate"] >= 0.95 * rate

        assert median["non_2xx_share"] < 0.01
