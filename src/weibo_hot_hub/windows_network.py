from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import tempfile
import time
from pathlib import Path

import yaml

from .storage import atomic_json
from .windows_collector import log, process_lock, read_json


BACKUP_PORT = 17897


def serve(state: Path, engine: Path, profile: Path) -> int:
    with process_lock(state, "connectivity-backup.lock") as locked:
        if not locked:
            return 0
        candidates = read_json(state / "clash-backup-candidates.json")
        approved = set(candidates.get("both", []))
        current = yaml.safe_load(profile.read_text(encoding="utf-8"))
        nodes = [node for node in current.get("proxies", []) if node.get("name") in approved]
        if not nodes:
            log(state, "connectivity_backup_unavailable", reason="verified_nodes_missing")
            return 1
        with socket.socket() as listener:
            try:
                listener.bind(("127.0.0.1", BACKUP_PORT))
            except OSError:
                log(state, "connectivity_backup_unavailable", reason="listener_port_in_use")
                return 1
        source = {
            "allow-lan": False, "bind-address": "127.0.0.1", "mode": "rule", "log-level": "silent",
            "ipv6": False, "tun": {"enable": False}, "proxies": nodes,
            "proxy-groups": [{"name": "Weibo Hong Kong Backup", "type": "fallback",
                              "proxies": [node["name"] for node in nodes],
                              "url": "https://www.gstatic.com/generate_204", "interval": 300, "lazy": False}],
            "listeners": [{"name": "weibo-local", "type": "http", "listen": "127.0.0.1",
                           "port": BACKUP_PORT, "proxy": "Weibo Hong Kong Backup"}],
            "rules": ["MATCH,DIRECT"],
        }
        service_state = state / "clash-backup-proxy.json"
        with tempfile.TemporaryDirectory(prefix="clash-backup-", dir=state) as temporary:
            directory = Path(temporary).resolve()
            if not directory.is_relative_to(state.resolve()):
                raise ValueError("backup configuration path is outside the local state directory")
            config = directory / "config.json"
            config.write_text(json.dumps(source, ensure_ascii=False), encoding="utf-8")
            process = subprocess.Popen(
                [str(engine), "-d", str(directory), "-f", str(config)],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, creationflags=subprocess.CREATE_NO_WINDOW,
            )
            try:
                deadline = time.monotonic() + 10
                while process.poll() is None:
                    try:
                        with socket.create_connection(("127.0.0.1", BACKUP_PORT), timeout=0.3):
                            break
                    except OSError:
                        if time.monotonic() >= deadline:
                            log(state, "connectivity_backup_unavailable", reason="listener_timeout")
                            return 1
                        time.sleep(0.25)
                else:
                    log(state, "connectivity_backup_unavailable", reason="engine_start_failed")
                    return 1
                config.unlink(missing_ok=True)
                atomic_json(service_state, {"url": f"http://127.0.0.1:{BACKUP_PORT}"})
                log(state, "connectivity_backup_started", hong_kong_nodes=len(nodes), port=BACKUP_PORT)
                return process.wait()
            finally:
                service_state.unlink(missing_ok=True)
                if process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--state", type=Path, required=True)
    args = parser.parse_args()
    engine = Path(os.environ["ProgramFiles"]) / "Clash Verge" / "verge-mihomo.exe"
    profile = Path(os.environ["APPDATA"]) / "io.github.clash-verge-rev.clash-verge-rev" / "clash-verge.yaml"
    try:
        return serve(args.state, engine, profile)
    except (OSError, ValueError, yaml.YAMLError) as exc:
        log(args.state, "connectivity_backup_unavailable", reason=type(exc).__name__)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
