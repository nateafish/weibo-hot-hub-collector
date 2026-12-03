from __future__ import annotations

import argparse
from pathlib import Path

from .storage import atomic_json
from .weibo import LoginRequired
from .windows_chrome import ChromeSessionError, read_or_launch
from .windows_collector import log, notify_login, now, read_json, safe_error, stamp
from .windows_credentials import path_for, refresh


def check(state: Path, chrome: Path, *, force: bool = False, enrichment: bool = False) -> int:
    account = state / "enrichment-session" if enrichment else state
    account.mkdir(exist_ok=True)
    role = "enrichment" if enrichment else "posts"
    receipt = account / "cookie-health.json"
    today = now().date().isoformat()
    previous = read_json(receipt) if receipt.is_file() else {}
    if not force and previous.get("date") == today and previous.get("status") == "valid" and path_for(account).is_file():
        return 0
    try:
        pc, mobile = read_or_launch(account / "chrome-profile", chrome, pc_only=enrichment, refresh_tabs=True)
        verified = refresh(account, pc, "" if enrichment else mobile)
        atomic_json(receipt, {"date": today, "status": "valid", "checked_at": stamp(), **verified})
        log(state, "weibo_daily_login_check", role=role, pc="valid",
            mobile="not_used" if enrichment else "valid", **verified)
        return 0
    except (ChromeSessionError, LoginRequired) as exc:
        action = "OpenAiChrome and sign in at s.weibo.com" if enrichment else "OpenChrome and sign in at s.weibo.com and m.weibo.cn"
        log(state, "weibo_daily_sign_in", role=role, reason=safe_error(exc), action=action)
        if previous.get("date") != today or previous.get("status") != "sign_in":
            atomic_json(receipt, {"date": today, "status": "sign_in", "checked_at": stamp()})
            notify_login(enrichment=enrichment)
        return 2
    except Exception as exc:
        log(state, "weibo_daily_login_check_retained", reason=safe_error(exc))
        return 1


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--chrome", type=Path, required=True)
    parser.add_argument("--force", action="store_true")
    parser.add_argument("--enrichment", action="store_true")
    args = parser.parse_args()
    return check(args.state, args.chrome, force=args.force, enrichment=args.enrichment)


if __name__ == "__main__":
    raise SystemExit(main())
