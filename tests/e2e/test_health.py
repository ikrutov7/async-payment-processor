import os

import httpx
import pytest

pytestmark = pytest.mark.e2e


def test_running_process_answers_health() -> None:
    if os.environ.get("RUN_E2E") != "1":
        pytest.skip("set RUN_E2E=1 and BASE_URL to call a running API")
    base_url = os.environ["BASE_URL"].rstrip("/")
    live = httpx.get(f"{base_url}/health/live", timeout=5)
    assert live.status_code == 200
    assert live.json() == {"status": "live"}
    ready = httpx.get(f"{base_url}/health/ready", timeout=5)
    assert ready.status_code in {200, 503}
    assert "status" in ready.json()
