from __future__ import annotations

import argparse
from pathlib import Path

from .hotlist import fetch_hotlist, hotlist_client
from .storage import atomic_json
from .weibo import LoginRequired, check_mobile_login, mobile_client
from .windows_chrome import ChromeSessionError, read_or_launch
from .windows_collector import log, notify_login, now, read_json, safe_error, stamp


def check(state: Path, chrome: Path, *, force: bool = False) -> int:
    receipt = state / "cookie-health.json"
    today = now().date().isoformat()
    previous = read_json(receipt) if receipt.is_file() else {}
    if not force and previous.get("date") == today and previous.get("status") == "valid":
        return 0
    try:
        pc, mobile = read_or_launch(state / "chrome-profile", chrome)
        with hotlist_client(pc) as client:
            fetch_hotlist(client)
        with mobile_client(mobile) as client:
            if not check_mobile_login(client):
                raise LoginRequired("mobile session expired")
        atomic_json(receipt, {"date": today, "status": "valid", "checked_at": stamp()})
        log(state, "weibo_daily_login_check", pc="valid", mobile="valid")
        return 0
    except (ChromeSessionError, LoginRequired) as exc:
        log(state, "weibo_daily_sign_in", reason=safe_error(exc),
            action="OpenChrome and sign in at s.weibo.com and m.weibo.cn")
        if previous.get("date") != today or previous.get("status") != "sign_in":
            atomic_json(receipt, {"date": today, "status": "sign_in", "checked_at": stamp()})
            notify_login()
        return 2
    except Exception as exc:
        log(state, "weibo_daily_login_check_retained", reason=safe_error(exc))
        return 1


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--chrome", type=Path, required=True)
    parser.add_argument("--force", action="store_true")
    args = parser.parse_args()
    return check(args.state, args.chrome, force=args.force)


if __name__ == "__main__":
    raise SystemExit(main())
