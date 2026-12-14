"""Reject webhook targets that are not public http(s) hosts.

The check runs on the literal address and on every address DNS returns.
A later connection uses one of those addresses, so a second lookup cannot
swap in a private address.
"""

import ipaddress
from dataclasses import dataclass
from ipaddress import IPv4Address, IPv6Address
from typing import Protocol
from urllib.parse import urlsplit

_BLOCKED_V4 = (
    ipaddress.ip_network("0.0.0.0/8"),
    ipaddress.ip_network("10.0.0.0/8"),
    ipaddress.ip_network("100.64.0.0/10"),
    ipaddress.ip_network("127.0.0.0/8"),
    ipaddress.ip_network("169.254.0.0/16"),
    ipaddress.ip_network("172.16.0.0/12"),
    ipaddress.ip_network("192.0.0.0/24"),
    ipaddress.ip_network("192.0.2.0/24"),
    ipaddress.ip_network("192.88.99.0/24"),
    ipaddress.ip_network("192.168.0.0/16"),
    ipaddress.ip_network("198.18.0.0/15"),
    ipaddress.ip_network("198.51.100.0/24"),
    ipaddress.ip_network("203.0.113.0/24"),
    ipaddress.ip_network("224.0.0.0/4"),
    ipaddress.ip_network("240.0.0.0/4"),
)
_BLOCKED_V6 = (
    ipaddress.ip_network("::/128"),
    ipaddress.ip_network("::1/128"),
    ipaddress.ip_network("fc00::/7"),
    ipaddress.ip_network("fe80::/10"),
    ipaddress.ip_network("ff00::/8"),
    ipaddress.ip_network("2001:db8::/32"),
    ipaddress.ip_network("2002::/16"),
)
_BLOCKED_NAMES = frozenset(
    {"localhost", "localhost.localdomain", "metadata.google.internal", "metadata.internal"}
)
_BLOCKED_SUFFIXES = (".localhost", ".local", ".internal", ".localdomain")
_ALLOWED_SCHEMES = frozenset({"http", "https"})


class UnsafeWebhookUrl(Exception):
    """The URL must not be requested. ``code`` is safe to store."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


class DnsLookupError(Exception):
    """Name resolution failed. The attempt can be retried."""


class AddressResolver(Protocol):
    async def resolve(self, host: str, port: int) -> tuple[IPv4Address | IPv6Address, ...]:
        """Return every address for ``host``. Do not open a connection."""


@dataclass(frozen=True, slots=True)
class PinnedTarget:
    """A public address chosen before the socket is opened."""

    url: str
    host_header: str
    sni_hostname: str


def is_blocked_ip(ip: IPv4Address | IPv6Address) -> bool:
    """True for loopback, private, link-local, multicast, and other special-use ranges."""
    if isinstance(ip, IPv6Address):
        mapped = ip.ipv4_mapped
        if mapped is not None:
            return is_blocked_ip(mapped)
        if any(ip in network for network in _BLOCKED_V6):
            return True
    elif any(ip in network for network in _BLOCKED_V4):
        return True
    return bool(
        ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_private
        or ip.is_reserved
        or ip.is_unspecified
    )


def parse_webhook_url(url: str) -> tuple[str, int, IPv4Address | IPv6Address | None]:
    """Return host, port, and an address when the host is an IP literal.

    A hostname returns no address. The caller resolves it and passes the
    result to ``choose_address``. Blocked names and literals are rejected
    before any DNS lookup.
    """
    host, port = _host_and_port(url)
    literal = _literal_ip(host)
    if literal is not None:
        if is_blocked_ip(literal):
            raise UnsafeWebhookUrl("unsafe_webhook_url")
        return host, port, _connectable(literal)
    if _blocked_name(host):
        raise UnsafeWebhookUrl("unsafe_webhook_url")
    return host, port, None


def choose_address(
    addresses: tuple[IPv4Address | IPv6Address, ...],
) -> IPv4Address | IPv6Address:
    """Pick one public address. Any blocked address rejects the whole set."""
    if not addresses or any(is_blocked_ip(address) for address in addresses):
        raise UnsafeWebhookUrl("unsafe_webhook_url")
    return _connectable(addresses[0])


def pinned_request(url: str, address: IPv4Address | IPv6Address) -> PinnedTarget:
    """Build the request URL for ``address`` while keeping the original host name."""
    if is_blocked_ip(address):
        raise UnsafeWebhookUrl("unsafe_webhook_url")
    host, port = _host_and_port(url)
    parsed = urlsplit(url)
    connectable = _connectable(address)
    rendered = f"[{connectable}]" if isinstance(connectable, IPv6Address) else str(connectable)
    path = parsed.path or "/"
    query = f"?{parsed.query}" if parsed.query else ""
    default_port = 443 if parsed.scheme == "https" else 80
    host_header = host if port == default_port else f"{host}:{port}"
    return PinnedTarget(
        url=f"{parsed.scheme}://{rendered}:{port}{path}{query}",
        host_header=host_header,
        sni_hostname=host.encode("idna").decode("ascii"),
    )


def _host_and_port(url: str) -> tuple[str, int]:
    if not isinstance(url, str) or url == "" or len(url) > 2048:
        raise UnsafeWebhookUrl("unsafe_webhook_url")
    if any(character in url for character in "\r\n\t\\"):
        raise UnsafeWebhookUrl("unsafe_webhook_url")
    try:
        parsed = urlsplit(url)
    except ValueError as exc:
        raise UnsafeWebhookUrl("unsafe_webhook_url") from exc
    if parsed.scheme not in _ALLOWED_SCHEMES:
        raise UnsafeWebhookUrl("unsafe_webhook_url")
    if parsed.username is not None or parsed.password is not None:
        raise UnsafeWebhookUrl("unsafe_webhook_url")
    host = parsed.hostname
    if host is None or host == "":
        raise UnsafeWebhookUrl("unsafe_webhook_url")
    try:
        port = parsed.port
    except ValueError as exc:
        raise UnsafeWebhookUrl("unsafe_webhook_url") from exc
    if port == 0:
        raise UnsafeWebhookUrl("unsafe_webhook_url")
    resolved_port = port if port is not None else (443 if parsed.scheme == "https" else 80)
    return host, resolved_port


def _connectable(ip: IPv4Address | IPv6Address) -> IPv4Address | IPv6Address:
    if isinstance(ip, IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    return ip


def _blocked_name(host: str) -> bool:
    name = host.rstrip(".").lower()
    if name in _BLOCKED_NAMES:
        return True
    return any(name.endswith(suffix) for suffix in _BLOCKED_SUFFIXES)


def _literal_ip(host: str) -> IPv4Address | IPv6Address | None:
    candidate = host[1:-1] if host.startswith("[") and host.endswith("]") else host
    if candidate.isdigit():
        number = int(candidate)
        if number > 0xFFFFFFFF:
            raise UnsafeWebhookUrl("unsafe_webhook_url")
        return IPv4Address(number)
    try:
        return ipaddress.ip_address(candidate)
    except ValueError:
        return None
