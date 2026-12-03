from __future__ import annotations

import ipaddress
import json
import re
import subprocess
import time
from contextlib import closing
from http.client import HTTPConnection
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import websocket


PC_URL = "https://s.weibo.com/top/summary"
MOBILE_URL = "https://m.weibo.cn/"


class ChromeSessionError(RuntimeError):
    pass


def open_chrome(chrome: Path, profile: Path, *, background: bool = False, pc_only: bool = False) -> None:
    profile.mkdir(parents=True, exist_ok=True)
    startup = subprocess.STARTUPINFO()
    if background:
        startup.dwFlags |= subprocess.STARTF_USESHOWWINDOW
        startup.wShowWindow = subprocess.SW_HIDE
    subprocess.Popen(
        [
            str(chrome),
            f"--user-data-dir={profile}",
            "--remote-debugging-address=127.0.0.1",
            "--remote-debugging-port=0",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-sync",
            "--new-window",
            PC_URL,
            *([] if pc_only else [MOBILE_URL]),
        ],
        startupinfo=startup,
        creationflags=subprocess.DETACHED_PROCESS | subprocess.CREATE_NEW_PROCESS_GROUP,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )


def debugger_endpoint(profile: Path) -> str:
    port_text, path = (profile / "DevToolsActivePort").read_text(encoding="ascii").splitlines()[:2]
    port = int(port_text)
    if not (0 < port < 65536 and re.fullmatch(r"/devtools/browser/[0-9a-f-]{36}", path)):
        raise ChromeSessionError("invalid_debugger_marker")

    netstat = subprocess.run(
        ["netstat.exe", "-an"],
        capture_output=True,
        check=True,
        text=True,
        errors="replace",
        timeout=8,
        creationflags=subprocess.CREATE_NO_WINDOW,
    )
    listeners = []
    for line in netstat.stdout.splitlines():
        fields = line.split()
        if len(fields) < 4 or fields[0] != "TCP":
            continue
        address, _, local_port = fields[1].rpartition(":")
        if local_port == port_text and fields[2] in {"0.0.0.0:0", "[::]:0", "*:*"}:
            listeners.append(ipaddress.ip_address(address.strip("[]")))
    if not listeners or any(not address.is_loopback for address in listeners):
        raise ChromeSessionError("debugger_listener_unavailable_or_not_loopback")

    expected = f"ws://127.0.0.1:{port}{path}"
    with closing(HTTPConnection("127.0.0.1", port, timeout=5)) as connection:
        connection.request("GET", "/json/version")
        response = connection.getresponse()
        if response.status != 200 or json.load(response).get("webSocketDebuggerUrl") != expected:
            raise ChromeSessionError("debugger_profile_mismatch")
    return expected


def cookie_header(cookies: list[dict[str, Any]], host: str) -> tuple[str, bool]:
    values: dict[str, str] = {}
    for item in sorted(cookies, key=lambda entry: len(entry.get("path") or ""), reverse=True):
        domain = item["domain"].lower()
        if host == domain.lstrip(".") or (domain.startswith(".") and host.endswith(domain)):
            values.setdefault(item["name"], item["value"])
    return "; ".join(f"{name}={value}" for name, value in values.items()), bool(values.get("SUB"))


def read_cookies(profile: Path, *, pc_only: bool = False, refresh_tabs: bool = False) -> tuple[str, str]:
    try:
        endpoint = debugger_endpoint(profile)
        ws = websocket.create_connection(
            endpoint, timeout=5, suppress_origin=True, http_no_proxy=["127.0.0.1"]
        )
        with closing(ws):
            def request(
                request_id: int, method: str, params: dict | None = None, **routing: str
            ) -> dict:
                ws.send(json.dumps({"id": request_id, "method": method, "params": params or {}, **routing}))
                for _ in range(100):
                    response = json.loads(ws.recv())
                    if response.get("id") == request_id and "result" in response:
                        return response["result"]
                    if response.get("id") == request_id:
                        break
                raise ChromeSessionError("debugger_command_failed")

            targets = request(1, "Target.getTargets")["targetInfos"]
            pc_hosts = {"s.weibo.com", "weibo.com"}
            host_groups = (pc_hosts,) if pc_only else (pc_hosts, {"m.weibo.cn"})
            selected = [
                next((item["targetId"] for item in targets
                      if item["type"] == "page" and urlsplit(item["url"]).hostname in hosts), None)
                for hosts in host_groups
            ]
            selected = [target for target in selected if target]
            if not selected:
                raise ChromeSessionError("weibo_tab_missing")
            session = request(2, "Target.attachToTarget", {"targetId": selected[0], "flatten": True})
            if refresh_tabs:
                request(4, "Page.reload", sessionId=session["sessionId"])
                if len(selected) > 1:
                    second = request(5, "Target.attachToTarget", {"targetId": selected[1], "flatten": True})
                    request(6, "Page.reload", sessionId=second["sessionId"])
                time.sleep(2)
            urls = [PC_URL, "https://s.weibo.com/weibo"]
            if not pc_only:
                urls.extend([MOBILE_URL, "https://m.weibo.cn/api/config"])
            cookies = request(
                3,
                "Network.getCookies",
                {"urls": urls},
                sessionId=session["sessionId"],
            )["cookies"]
    except ChromeSessionError:
        raise
    except (OSError, ValueError, KeyError, IndexError, subprocess.SubprocessError, websocket.WebSocketException):
        raise ChromeSessionError("dedicated_chrome_unavailable") from None

    pc, pc_logged_in = cookie_header(cookies, "s.weibo.com")
    mobile, mobile_logged_in = cookie_header(cookies, "m.weibo.cn")
    if not pc_logged_in:
        raise ChromeSessionError("pc_session_missing")
    if not pc_only and not mobile_logged_in:
        raise ChromeSessionError("mobile_session_missing")
    return pc, mobile


def read_or_launch(
    profile: Path, chrome: Path, *, pc_only: bool = False, refresh_tabs: bool = False
) -> tuple[str, str]:
    try:
        return read_cookies(profile, pc_only=pc_only, refresh_tabs=refresh_tabs)
    except ChromeSessionError as exc:
        if str(exc) not in {"dedicated_chrome_unavailable", "debugger_listener_unavailable_or_not_loopback"}:
            raise
        open_chrome(chrome, profile, background=True, pc_only=pc_only)
        for _ in range(20):
            time.sleep(0.5)
            try:
                return read_cookies(profile, pc_only=pc_only)
            except ChromeSessionError as retry:
                if str(retry) in {"pc_session_missing", "mobile_session_missing"}:
                    raise
        raise
