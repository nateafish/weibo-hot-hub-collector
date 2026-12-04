from __future__ import annotations

import os
from pathlib import Path
from urllib.parse import urlsplit

import httpx


def backup_proxy() -> str | None:
    value = os.environ.get("WEIBO_CONNECTIVITY_PROXY")
    if not value:
        return None
    try:
        url = urlsplit(value)
        if (url.scheme == "http" and url.hostname == "127.0.0.1" and url.port
                and not url.username and not url.password and not url.path and not url.query and not url.fragment):
            return value
    except ValueError:
        return None
    return None


def record_backup_use(service: str) -> None:
    state = os.environ.get("WEIBO_NETWORK_STATE")
    if state:
        from .windows_collector import log

        try:
            log(Path(state), "connectivity_backup_used", service=service)
        except OSError:
            pass


def github_transport_failed(label: str, output: bytes, timed_out: bool) -> bool:
    if label not in {"git_fetch", "git_push", "github_actions_status"}:
        return False
    message = output.lower()
    if any(part in message for part in (b"error: 401", b"error: 403", b"error: 429",
                                        b"http 401", b"http 403", b"http 429", b"rate limit")):
        return False
    return timed_out or any(part in message for part in (
        b"connection reset", b"connection refused", b"failed to connect", b"could not resolve",
        b"temporary failure in name resolution", b"connection timed out", b"tls handshake", b"ssl_connect",
        b"early eof", b": eof", b"remote end hung up", b"error: 502", b"error: 503", b"error: 504",
    ))


class WeiboClient(httpx.Client):
    def send(self, request: httpx.Request, **kwargs) -> httpx.Response:
        try:
            return super().send(request, **kwargs)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.ProxyError,
                httpx.ReadError, httpx.ReadTimeout, httpx.RemoteProtocolError) as exc:
            proxy = backup_proxy()
            host = (request.url.host or "").lower()
            is_weibo = any(host == domain or host.endswith("." + domain) for domain in ("weibo.com", "weibo.cn"))
            can_retry = request.method in {"GET", "HEAD"} or isinstance(exc, (httpx.ConnectError, httpx.ConnectTimeout))
            if not (proxy and is_weibo and can_retry) or kwargs.get("stream"):
                raise
            with httpx.Client(proxy=proxy, trust_env=False, timeout=self.timeout,
                              follow_redirects=self.follow_redirects, event_hooks=self.event_hooks) as alternate:
                response = alternate.send(request, **kwargs)
            record_backup_use("weibo")
            return response
