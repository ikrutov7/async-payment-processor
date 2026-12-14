"""HTTP client for merchant webhooks.

The socket is opened to an address that already passed the SSRF check.
Redirects are not delegated to the HTTP library: each hop is checked again,
and the hop count is capped.
"""

import asyncio
import ipaddress
import socket
from urllib.parse import urljoin, urlsplit

import httpx

from app.application.interfaces.clock import Clock
from app.application.interfaces.webhook import WebhookCall
from app.infrastructure.webhook.signer import sign_webhook
from app.infrastructure.webhook.ssrf import (
    AddressResolver,
    DnsLookupError,
    PinnedTarget,
    UnsafeWebhookUrl,
    choose_address,
    parse_webhook_url,
    pinned_request,
)

_REDIRECT_STATUSES = frozenset({307, 308})
_MAX_REDIRECTS = 2


class SystemResolver:
    """Resolve a hostname once. The caller connects to the returned address."""

    async def resolve(
        self, host: str, port: int
    ) -> tuple[ipaddress.IPv4Address | ipaddress.IPv6Address, ...]:
        try:
            infos = await asyncio.to_thread(socket.getaddrinfo, host, port, type=socket.SOCK_STREAM)
        except socket.gaierror as exc:
            raise DnsLookupError from exc
        addresses: list[ipaddress.IPv4Address | ipaddress.IPv6Address] = []
        for info in infos:
            raw = str(info[4][0]).split("%", 1)[0]
            address = ipaddress.ip_address(raw)
            if address not in addresses:
                addresses.append(address)
        return tuple(addresses)


class WebhookHttpClient:
    """POST a signed body. Timeouts and DNS failures stay retryable codes."""

    def __init__(
        self,
        http: httpx.AsyncClient,
        resolver: AddressResolver,
        clock: Clock,
        *,
        secret: str,
        max_redirects: int = _MAX_REDIRECTS,
    ) -> None:
        if secret == "":
            raise ValueError("webhook secret must not be empty")
        if max_redirects < 0:
            raise ValueError("max_redirects must be at least 0")
        self._http = http
        self._resolver = resolver
        self._clock = clock
        self._secret = secret
        self._max_redirects = max_redirects

    async def aclose(self) -> None:
        await self._http.aclose()

    async def deliver(self, *, url: str, body: bytes, event_id: str) -> WebhookCall:
        if event_id == "":
            return WebhookCall(error="unsafe_webhook_url")
        timestamp = int(self._clock.now().timestamp())
        headers = {
            "Content-Type": "application/json",
            "User-Agent": "payment-webhook",
            "X-Webhook-Id": event_id,
            "X-Webhook-Timestamp": str(timestamp),
            "X-Webhook-Signature": sign_webhook(
                secret=self._secret,
                timestamp=timestamp,
                webhook_id=event_id,
                body=body,
            ),
        }
        try:
            return await self._send(
                url, body, headers, redirects_left=self._max_redirects, seen=set()
            )
        except UnsafeWebhookUrl:
            return WebhookCall(error="unsafe_webhook_url")
        except DnsLookupError:
            return WebhookCall(error="dns_error")
        except httpx.ConnectTimeout:
            return WebhookCall(error="connect_timeout")
        except httpx.ReadTimeout:
            return WebhookCall(error="read_timeout")
        except httpx.WriteTimeout:
            return WebhookCall(error="read_timeout")
        except httpx.ConnectError:
            return WebhookCall(error="connection_error")
        except httpx.TransportError:
            return WebhookCall(error="connection_error")

    async def _send(
        self,
        url: str,
        body: bytes,
        headers: dict[str, str],
        *,
        redirects_left: int,
        seen: set[str],
    ) -> WebhookCall:
        if url in seen:
            return WebhookCall(error="redirect_limit")
        target = await self._pin(url)
        response = await self._http.post(
            target.url,
            content=body,
            headers={**headers, "Host": target.host_header},
            extensions={"sni_hostname": target.sni_hostname},
            follow_redirects=False,
        )
        if response.status_code not in _REDIRECT_STATUSES:
            return WebhookCall(status_code=response.status_code)
        if redirects_left <= 0:
            return WebhookCall(error="redirect_limit")
        location = response.headers.get("location")
        if location is None or location.strip() == "":
            return WebhookCall(error="redirect_limit")
        nxt = urljoin(url, location.strip())
        if urlsplit(url).scheme == "https" and urlsplit(nxt).scheme != "https":
            raise UnsafeWebhookUrl("unsafe_webhook_url")
        seen.add(url)
        return await self._send(
            nxt,
            body,
            headers,
            redirects_left=redirects_left - 1,
            seen=seen,
        )

    async def _pin(self, url: str) -> PinnedTarget:
        host, port, literal = parse_webhook_url(url)
        if literal is not None:
            return pinned_request(url, literal)
        addresses = await self._resolver.resolve(host, port)
        if not addresses:
            raise DnsLookupError
        return pinned_request(url, choose_address(addresses))
