import subprocess
import sys
from pathlib import Path


def test_alembic_offline_upgrade_has_no_pending_sql() -> None:
    alembic = Path(sys.executable).with_name("alembic")
    completed = subprocess.run(
        [str(alembic), "upgrade", "head", "--sql"],
        check=False,
        capture_output=True,
        text=True,
    )
    assert completed.returncode == 0, completed.stderr
