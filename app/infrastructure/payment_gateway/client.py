import httpx

from app.core.config import Settings


class GatewayClient:
    """Async HTTP client for the gateway process.

    Charge calls are added with the processor. This type owns the connection
    pool and keeps the bearer token out of ``repr``.
    """

    def __init__(self, *, base_url: str, token: str, timeout_seconds: float) -> None:
        self._base_url = base_url.rstrip("/")
        headers: dict[str, str] = {}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        self._http = httpx.AsyncClient(
            base_url=self._base_url,
            headers=headers,
            timeout=httpx.Timeout(timeout_seconds),
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    def __repr__(self) -> str:
        return f"GatewayClient(base_url={self._base_url!r})"


def create_gateway_client(settings: Settings) -> GatewayClient:
    return GatewayClient(
        base_url=settings.gateway_base_url,
        token=settings.gateway_token.get_secret_value(),
        timeout_seconds=settings.gateway_timeout_seconds,
    )
