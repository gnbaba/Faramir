from __future__ import annotations

import ipaddress
import os
import socket
from collections.abc import Callable, Mapping
from urllib.parse import urlsplit

from faramir.domain.exceptions import FetchError, PolicyBlockedError
from faramir.domain.models import validate_http_url

_PRIVATE_HOST_HINT = "set FARAMIR_ALLOW_PRIVATE_HOSTS=1 for local dev"

_DISALLOWED_APPRISE_SCHEMES = frozenset(
    {
        "file",
        "syslog",
        "dbus",
        "glib",
        "gnome",
        "kde",
        "macosx",
        "windows",
    }
)

_HOST_ADDRESSABLE_APPRISE_SCHEMES = frozenset(
    {
        "http",
        "https",
        "json",
        "jsons",
        "xml",
        "xmls",
        "form",
        "forms",
        "post",
        "posts",
        "get",
        "gets",
        "apprise",
        "apprises",
        "gotify",
        "gotifys",
        "mmost",
        "mmosts",
        "rocketchat",
        "rocketchats",
        "ncloud",
        "nclouds",
        "hassio",
        "hassios",
        "matrix",
        "matrixs",
        "zulip",
        "emby",
        "embys",
        "kodi",
        "kodis",
    }
)

_NTFY_APPRISE_SCHEMES = frozenset({"ntfy", "ntfys"})


def allow_private_hosts_from_env(environ: Mapping[str, str] | None = None) -> bool:
    """Return True when FARAMIR_ALLOW_PRIVATE_HOSTS enables local/private targets."""
    env = os.environ if environ is None else environ
    raw = env.get("FARAMIR_ALLOW_PRIVATE_HOSTS", "").strip().lower()
    return raw in {"1", "true", "yes", "on"}


def _is_ip_literal(hostname: str) -> bool:
    clean = hostname.split("%", 1)[0]
    try:
        ipaddress.ip_address(clean)
    except ValueError:
        return False
    return True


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


def validate_public_http_url(
    url: str, *, allow_private_hosts: bool | None = None
) -> str:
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

    effective_allow_private = (
        allow_private_hosts_from_env()
        if allow_private_hosts is None
        else allow_private_hosts
    )
    if effective_allow_private:
        return url

    try:
        if is_unsafe_ip(hostname):
            raise PolicyBlockedError(
                url,
                f"Blocked private or non-public IP: {hostname} ({_PRIVATE_HOST_HINT})",
            )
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
                    f"Blocked private or non-public IP {resolved_ip} for host {hostname} "
                    f"({_PRIVATE_HOST_HINT})",
                )
        except ValueError as exc:
            raise PolicyBlockedError(url, f"Invalid resolved IP: {resolved_ip}") from exc

    return url


def _build_apprise_probe_url(scheme: str, hostname: str, port: int | None) -> str:
    http_scheme = "https" if scheme.endswith("s") else "http"
    host_part = f"[{hostname}]" if ":" in hostname else hostname
    authority = f"{host_part}:{port}" if port is not None else host_part
    return f"{http_scheme}://{authority}"


def validate_apprise_url(
    url: str,
    *,
    allow_private_hosts: bool | None = None,
    url_validator: Callable[[str], str] | None = None,
) -> str:
    """Validate an Apprise target URL against local-scheme and SSRF risks."""
    trimmed = url.strip()
    if not trimmed:
        raise ValueError("Apprise alert URLs must not contain blank entries")

    parsed = urlsplit(trimmed)
    scheme = parsed.scheme.lower()
    if not scheme:
        raise ValueError("Apprise alert URL is missing a scheme")

    redacted = f"{scheme}://[redacted]"
    if scheme in _DISALLOWED_APPRISE_SCHEMES:
        raise PolicyBlockedError(redacted, f"Disallowed local Apprise scheme: {scheme}")

    should_validate_host = False
    if scheme in _HOST_ADDRESSABLE_APPRISE_SCHEMES:
        should_validate_host = True
    elif scheme in _NTFY_APPRISE_SCHEMES:
        ntfy_host = (parsed.hostname or "").strip().lower()
        has_path = bool(parsed.path.strip("/"))
        try:
            has_port = parsed.port is not None
        except ValueError as exc:
            raise PolicyBlockedError(redacted, f"Invalid Apprise URL port: {exc}") from exc
        is_local_or_ip = (
            ntfy_host in {"localhost", "localhost.localdomain"}
            or ntfy_host.endswith(".localhost")
            or (bool(ntfy_host) and _is_ip_literal(ntfy_host))
        )
        should_validate_host = has_path or has_port or is_local_or_ip

    if not should_validate_host:
        return trimmed

    hostname = parsed.hostname
    if not hostname:
        raise PolicyBlockedError(redacted, f"Apprise URL ({scheme}) is missing a hostname")

    try:
        port = parsed.port
    except ValueError as exc:
        raise PolicyBlockedError(redacted, f"Invalid Apprise URL port: {exc}") from exc

    probe_url = _build_apprise_probe_url(scheme, hostname, port)
    try:
        if url_validator is not None:
            url_validator(probe_url)
        else:
            validate_public_http_url(probe_url, allow_private_hosts=allow_private_hosts)
    except PolicyBlockedError as exc:
        raise PolicyBlockedError(redacted, exc.reason, status_code=exc.status_code) from None
    except ValueError as exc:
        raise PolicyBlockedError(
            redacted,
            f"{exc} ({_PRIVATE_HOST_HINT})",
        ) from None

    return trimmed
