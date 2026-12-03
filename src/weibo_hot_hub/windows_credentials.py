from __future__ import annotations

import ctypes
import json
import os
import tempfile
import uuid
from ctypes import wintypes
from pathlib import Path

from .hotlist import fetch_hotlist, hotlist_client
from .weibo import LoginRequired, check_mobile_login, mobile_client, retry_transient
from .windows_collector import log, process_lock, stamp


class DataBlob(ctypes.Structure):
    _fields_ = [("size", wintypes.DWORD), ("data", ctypes.c_void_p)]


def protect(data: bytes, *, decrypt: bool = False) -> bytes:
    crypt = ctypes.WinDLL("crypt32", use_last_error=True)
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    operation = crypt.CryptUnprotectData if decrypt else crypt.CryptProtectData
    operation.argtypes = [
        ctypes.POINTER(DataBlob), ctypes.c_void_p, ctypes.c_void_p, ctypes.c_void_p,
        ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(DataBlob),
    ]
    operation.restype = wintypes.BOOL
    kernel.LocalFree.argtypes = [ctypes.c_void_p]
    kernel.LocalFree.restype = ctypes.c_void_p
    buffer = ctypes.create_string_buffer(data)
    source = DataBlob(len(data), ctypes.addressof(buffer))
    result = DataBlob()
    try:
        if not operation(ctypes.byref(source), None, None, None, None, 1, ctypes.byref(result)):
            raise ctypes.WinError(ctypes.get_last_error())
        try:
            return ctypes.string_at(result.data, result.size)
        finally:
            ctypes.memset(result.data, 0, result.size)
            kernel.LocalFree(result.data)
    finally:
        ctypes.memset(buffer, 0, len(buffer))


def path_for(state: Path) -> Path:
    return state / "weibo-sessions.dpapi"


def load(state: Path) -> dict:
    path = path_for(state)
    return json.loads(protect(path.read_bytes(), decrypt=True)) if path.is_file() else {}


def save(state: Path, record: dict) -> None:
    encrypted = protect(json.dumps(record, ensure_ascii=False).encode())
    with tempfile.NamedTemporaryFile(dir=state, delete=False) as handle:
        path = Path(handle.name)
        handle.write(encrypted)
        handle.flush()
        os.fsync(handle.fileno())
    try:
        os.replace(path, path_for(state))
    finally:
        path.unlink(missing_ok=True)


def validate(pc: str, mobile: str) -> None:
    with hotlist_client(pc) as client:
        retry_transient(lambda: fetch_hotlist(client))
    if mobile:
        with mobile_client(mobile) as client:
            if not retry_transient(lambda: check_mobile_login(client)):
                raise LoginRequired("mobile session expired")


def refresh(state: Path, pc: str, mobile: str) -> dict:
    validate(pc, mobile)
    with process_lock(state, "credentials.lock") as locked:
        if not locked:
            raise RuntimeError("credentials_busy")
        saved = load(state)
        active = saved.get("active")
        same = active is not None and (active["pc"], active["mobile"]) == (pc, mobile)
        generation = active["generation"] if same else uuid.uuid4().hex
        checked_at = stamp()
        save(state, {
            "active": {"pc": pc, "mobile": mobile, "generation": generation, "verified_at": checked_at},
            "previous": saved.get("previous") if same else active,
        })
        return {"generation": generation, "verified_at": checked_at, "updated": not same}


def recover(state: Path) -> tuple[str, str]:
    with process_lock(state, "credentials.lock") as locked:
        if not locked:
            raise RuntimeError("credentials_busy")
        saved = load(state)
        active = saved.get("active")
        if not active:
            raise LoginRequired("mobile and PC session backup missing")
        try:
            validate(active["pc"], active["mobile"])
        except LoginRequired:
            previous = saved.get("previous")
            if not previous:
                raise
            validate(previous["pc"], previous["mobile"])
            active = {**previous, "verified_at": stamp()}
            save(state, {"active": active, "previous": None})
            log(state, "credential_rollback_verified", generation=active["generation"])
        return active["pc"], active["mobile"]
