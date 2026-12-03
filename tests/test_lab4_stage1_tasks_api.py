"""Lab 4, step 1: tasks / task_results via the migration Job, task endpoints, tasks_queued / tasks_running gauges."""

import json
import time
from collections.abc import Iterator

import pytest

from constants import BIGINT_MAX, TASK_GAUGES_REFRESH_SECONDS, TASK_SEED_MAX
from tests.conftest import get_seeded_ids, save_json, send_http
from tests.lab4_utils import (
    get_metric_samples, get_sample, get_web_metrics_text, run_psql, scale_worker_deployment,
)

pytestmark = pytest.mark.lab4_stage1

GAUGE_TASKS = 5
GAUGE_WAIT_SECONDS = 3 * TASK_GAUGES_REFRESH_SECONDS


@pytest.fixture(scope="module")
def no_workers() -> Iterator[list[int]]:
    """Workers at 0, so created tasks stay queued while the API and the gauges are checked."""
    scale_worker_deployment(0)
    yield get_seeded_ids()
    scale_worker_deployment(1)


def test_migration_schema() -> None:
    columns_sql = (
        "SELECT json_agg(json_build_object('table', table_name, 'column', column_name, 'type', data_type, "
        "'default', column_default, 'nullable', is_nullable) ORDER BY table_name, ordinal_position) "
        "FROM information_schema.columns WHERE table_name IN ('tasks', 'task_results')"
    )
    columns = json.loads(run_psql(columns_sql))
    indexes = run_psql("SELECT indexname || ': ' || indexdef FROM pg_indexes WHERE tablename = 'tasks'").splitlines()
    constraints = run_psql(
        "SELECT conrelid::regclass || ' ' || conname || ': ' || pg_get_constraintdef(oid) FROM pg_constraint "
        "WHERE conrelid IN ('tasks'::regclass, 'task_results'::regclass) ORDER BY 1"
    ).splitlines()
    summary = {"columns": columns, "indexes": indexes, "constraints": constraints}
    save_json("lab4/stage1_schema.json", summary)
    print(f"\nschema: {json.dumps(summary, indent=2, ensure_ascii=False)}")

    by_name = {(c["table"], c["column"]): c for c in columns}
    task_columns = [c["column"] for c in columns if c["table"] == "tasks"]
    result_columns = [c["column"] for c in columns if c["table"] == "task_results"]

    assert task_columns == [
        "id", "record_id", "status", "seed", "attempts", "max_attempts", "token", "lease_until", "worker_id",
        "created_at", "started_at", "finished_at",
    ]
    assert result_columns == ["task_id", "token", "worker_id", "result", "created_at"]
    assert by_name[("tasks", "max_attempts")]["default"] == "3"
    assert by_name[("tasks", "token")]["default"] == "0"
    assert by_name[("task_results", "result")]["type"] == "jsonb"
    assert any("(status, created_at)" in i for i in indexes), indexes
    assert any("FOREIGN KEY (record_id) REFERENCES surgery_queue(id)" in c for c in constraints), constraints
    assert any("task_results_pkey: PRIMARY KEY (task_id)" in c for c in constraints), constraints


def test_tasks_api(no_workers: list[int]) -> None:
    entry_id = no_workers[0]
    created = [send_http("POST", f"/surgery-queue/{entry_id}/tasks") for _ in range(3)]
    missing = send_http("POST", f"/surgery-queue/{BIGINT_MAX}/tasks")
    task = created[0][1]
    got = send_http("GET", f"/tasks/{task['id']}")
    got_missing = send_http("GET", f"/tasks/{BIGINT_MAX}")
    page_first = send_http("GET", "/tasks?status=queued&limit=2&offset=0")
    page_second = send_http("GET", "/tasks?status=queued&limit=2&offset=2")
    bad_status = send_http("GET", "/tasks?status=unknown")
    summary = {
        "post": {"code": created[0][0], "body": task},
        "post_missing_record": {"code": missing[0], "body": missing[1]},
        "get": {"code": got[0], "body": got[1]},
        "get_missing": {"code": got_missing[0], "body": got_missing[1]},
        "list_queued_page_1": {"code": page_first[0], "total": page_first[1]["total"],
                               "ids": [t["id"] for t in page_first[1]["items"]]},
        "list_queued_page_2": {"code": page_second[0], "ids": [t["id"] for t in page_second[1]["items"]]},
        "list_bad_status": {"code": bad_status[0], "body": bad_status[1]},
    }
    save_json("lab4/stage1_api.json", summary)
    # ASCII-escaped: the Windows console (cp1252) can't print the Ukrainian error messages; the JSON file keeps them.
    print(f"\napi: {json.dumps(summary, indent=2, default=str)}")

    assert all(code == 202 for code, _ in created), created
    assert task["record_id"] == entry_id and task["status"] == "queued" and task["result"] is None
    assert task["attempts"] == 0 and task["max_attempts"] == 3 and task["token"] == 0
    assert 1 <= task["seed"] <= TASK_SEED_MAX
    assert len({t["seed"] for _, t in created}) == len(created), "the service must generate the seeds"
    assert missing[0] == 404, missing
    assert got[0] == 200 and got[1] == task, got
    assert got_missing[0] == 404, got_missing
    assert page_first[0] == 200 and page_second[0] == 200
    assert page_first[1]["total"] >= len(created)
    assert all(t["status"] == "queued" for t in page_first[1]["items"] + page_second[1]["items"])
    assert not set(summary["list_queued_page_1"]["ids"]) & set(summary["list_queued_page_2"]["ids"])
    assert bad_status[0] == 400, bad_status


def test_task_gauges(no_workers: list[int]) -> None:
    before = get_sample(get_metric_samples(get_web_metrics_text()), "tasks_queued")
    for entry_id in no_workers[:GAUGE_TASKS]:
        code, body = send_http("POST", f"/surgery-queue/{entry_id}/tasks")

        assert code == 202, body

    queued_count = int(run_psql("SELECT count(*) FROM tasks WHERE status = 'queued'"))
    started = time.monotonic()
    samples = {}
    while time.monotonic() - started < GAUGE_WAIT_SECONDS:
        samples = get_metric_samples(get_web_metrics_text())
        if get_sample(samples, "tasks_queued") >= queued_count:
            break
        time.sleep(0.5)
    waited = time.monotonic() - started
    summary = {
        "tasks_queued_before": before,
        "tasks_queued_after": get_sample(samples, "tasks_queued"),
        "tasks_running_after": get_sample(samples, "tasks_running"),
        "queued_in_db": queued_count,
        "seconds_until_updated": round(waited, 1),
    }
    save_json("lab4/stage1_gauges.json", summary)
    print(f"\ngauges: {summary}")

    assert summary["tasks_queued_after"] == queued_count, summary
    assert ("tasks_running", ()) in samples, "tasks_running must be exported"
