"""Stage 8 (variant 11): the service process runs as an unprivileged user with fixed uid 10001."""

import subprocess

import pytest

from tests.conftest import run_compose, save_json, scale_web

pytestmark = pytest.mark.stage8

EXPECTED_UID = 10001


@pytest.fixture(scope="module")
def web_container() -> str:
    scale_web(1)

    return run_compose("ps", "-q", "web").stdout.split()[0]


def test_id_inside_container(web_container: str) -> None:
    output = run_compose("exec", "-T", "web", "id").stdout.strip()
    proc_status = run_compose("exec", "-T", "web", "cat", "/proc/1/status").stdout
    uid_line = next(line for line in proc_status.splitlines() if line.startswith("Uid:"))
    gid_line = next(line for line in proc_status.splitlines() if line.startswith("Gid:"))
    config_user = subprocess.run(
        ["docker", "inspect", "--format", "{{.Config.User}}", web_container], capture_output=True, text=True, check=True,
    ).stdout.strip()
    save_json("stage8_uid.json", {"id": output, "pid1_uid": uid_line, "pid1_gid": gid_line, "config_user": config_user})

    print(f"\n{output}\n{uid_line}\n{gid_line}\nConfig.User={config_user}")

    assert f"uid={EXPECTED_UID}(app)" in output and f"gid={EXPECTED_UID}(app)" in output

    assert uid_line.split()[1:] == [str(EXPECTED_UID)] * 4

    assert config_user == f"{EXPECTED_UID}:{EXPECTED_UID}"
