import ast
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
DOMAIN = ROOT / "app" / "domain"
APPLICATION = ROOT / "app" / "application"
ROUTERS = ROOT / "app" / "api" / "v1" / "routers"

_FRAMEWORKS = (
    "fastapi",
    "starlette",
    "sqlalchemy",
    "faststream",
    "aio_pika",
    "httpx",
    "asyncpg",
    "structlog",
    "app.infrastructure",
    "app.api",
)

_ROUTER_BANS = (
    "sqlalchemy",
    "faststream",
    "aio_pika",
    "asyncpg",
    "app.infrastructure",
)


def _imports(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    found: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            found.add(node.module)
    return found


def _violations(modules: set[str], banned: tuple[str, ...]) -> set[str]:
    bad: set[str] = set()
    for module in modules:
        for prefix in banned:
            if module == prefix or module.startswith(prefix + "."):
                bad.add(module)
    return bad


def _python_files(directory: Path) -> list[Path]:
    return sorted(directory.rglob("*.py"))


def test_domain_has_no_framework_imports() -> None:
    violations: dict[str, set[str]] = {}
    for path in _python_files(DOMAIN):
        bad = _violations(_imports(path), _FRAMEWORKS)
        if bad:
            violations[str(path.relative_to(ROOT))] = bad
    assert violations == {}


def test_application_has_no_framework_or_adapter_imports() -> None:
    banned = tuple(prefix for prefix in _FRAMEWORKS if prefix != "structlog")
    violations: dict[str, set[str]] = {}
    for path in _python_files(APPLICATION):
        bad = _violations(_imports(path), banned)
        if bad:
            violations[str(path.relative_to(ROOT))] = bad
    assert violations == {}


def test_api_process_does_not_import_the_broker() -> None:
    modules = _imports(ROOT / "app" / "main.py")
    banned = (
        "faststream",
        "aio_pika",
        "app.infrastructure.messaging",
        "app.worker",
        "app.relay",
        "app.consumer",
        "app.webhook_worker",
    )
    assert _violations(modules, banned) == set()


def test_routers_do_not_import_infrastructure() -> None:
    violations: dict[str, set[str]] = {}
    for path in _python_files(ROUTERS):
        bad = _violations(_imports(path), _ROUTER_BANS)
        if bad:
            violations[str(path.relative_to(ROOT))] = bad
    assert violations == {}
