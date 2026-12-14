import os
import subprocess
import sys
from pathlib import Path

import pytest
from pydantic import SecretStr
from sqlalchemy import text

from app.core.config import Settings
from app.infrastructure.database.health import SqlAlchemyDatabaseProbe
from app.infrastructure.database.session import create_database_engine, create_session_factory
from app.infrastructure.database.unit_of_work import SqlAlchemyUnitOfWork

pytestmark = pytest.mark.integration


@pytest.fixture
def database_url() -> str:
    if os.environ.get("RUN_INTEGRATION") != "1":
        pytest.skip("set RUN_INTEGRATION=1 to run database tests")
    url = os.environ.get("DATABASE_URL")
    if not url:
        pytest.skip("DATABASE_URL is required")
    return url


@pytest.fixture
def integration_settings(database_url: str) -> Settings:
    return Settings(
        environment="test",
        log_level="ERROR",
        database_url=database_url,
        api_key_pepper=SecretStr("test-pepper"),
        db_connect_timeout_seconds=3,
        _env_file=None,
    )


async def test_probe_and_unit_of_work_round_trip(integration_settings: Settings) -> None:
    engine = create_database_engine(integration_settings)
    factory = create_session_factory(engine)
    try:
        await SqlAlchemyDatabaseProbe(factory).ping()
        async with SqlAlchemyUnitOfWork(factory) as unit_of_work:
            value = await unit_of_work.session.scalar(text("SELECT 1"))
            await unit_of_work.commit()
        assert value == 1
    finally:
        await engine.dispose()


def test_alembic_upgrade_head(database_url: str) -> None:
    alembic = Path(sys.executable).with_name("alembic")
    completed = subprocess.run(
        [str(alembic), "upgrade", "head"],
        check=False,
        capture_output=True,
        text=True,
        env={
            **os.environ,
            "DATABASE_URL": database_url,
            "ENVIRONMENT": "test",
            "API_KEY_PEPPER": "test-pepper",
        },
    )
    assert completed.returncode == 0, completed.stderr
