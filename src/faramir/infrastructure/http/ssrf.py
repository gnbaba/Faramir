from __future__ import annotations

import ipaddress
import socket
from urllib.parse import urlsplit

from faramir.domain.exceptions import FetchError, PolicyBlockedError
from faramir.domain.models import validate_http_url


def is_unsafe_ip(raw_ip: str) -> bool:
    """Return True if raw_ip (or its IPv4-mapped address) is non-public."""
    clean = raw_ip.split("%", 1)[0]
    ip = ipaddress.ip_address(clean)
    candidates: list[ipaddress.IPv4Address | ipaddress.IPv6Address] = [ip]
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        candidates.append(ip.ipv4_mapped)
    return any(
        addr.is_private
        or addr.is_loopback
        or addr.is_link_local
        or addr.is_multicast
        or addr.is_reserved
        or addr.is_unspecified
        for addr in candidates
    )


def validate_public_http_url(url: str, *, allow_private_hosts: bool = False) -> str:
    """Reject non-HTTP(S), credentialed, or private/loopback/link-local targets."""
    try:
        validate_http_url(url)
    except ValueError as exc:
        raise PolicyBlockedError(url, str(exc)) from exc

    parsed = urlsplit(url)
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"}:
        raise PolicyBlockedError(url, f"Disallowed URL scheme: {scheme or 'unknown'}")
    if parsed.username is not None or parsed.password is not None:
        raise PolicyBlockedError(url, "Embedded URL credentials are not permitted")

    hostname = parsed.hostname
    if not hostname:
        raise PolicyBlockedError(url, "URL is missing a hostname")

    try:
        port = parsed.port if parsed.port is not None else (443 if scheme == "https" else 80)
    except ValueError as exc:
        raise PolicyBlockedError(url, f"Invalid URL port: {exc}") from exc

    if allow_private_hosts:
        return url

    try:
        if is_unsafe_ip(hostname):
            raise PolicyBlockedError(url, f"Blocked private or non-public IP: {hostname}")
        return url
    except ValueError:
        pass

    try:
        infos = socket.getaddrinfo(hostname, port, type=socket.SOCK_STREAM)
    except OSError as exc:
        raise FetchError(
            url, f"DNS resolution failed for {hostname}: {exc}", retryable=True
        ) from exc

    if not infos:
        raise PolicyBlockedError(url, f"Host resolved to no addresses: {hostname}")

    for info in infos:
        sockaddr = info[4]
        resolved_ip = str(sockaddr[0])
        try:
            if is_unsafe_ip(resolved_ip):
                raise PolicyBlockedError(
                    url,
                    f"Blocked private or non-public IP {resolved_ip} for host {hostname}",
                )
        except ValueError as exc:
            raise PolicyBlockedError(url, f"Invalid resolved IP: {resolved_ip}") from exc

    return url
