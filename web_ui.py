"""Local Persian Web UI server for Precision OMS HTTP Scheduler.

Uses Python's standard library ThreadingHTTPServer (zero extra dependencies),
binds strictly to 127.0.0.1, and runs scheduled order bursts in an isolated
subprocess (execution_worker.py) to preserve sub-2ms timing precision.
"""

from __future__ import annotations

import argparse
import base64
import copy
import json
import os
import socket
import subprocess
import sys
import threading
import time
import webbrowser
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from calibrator import (
    analyze_log_file,
    apply_calibrated_target,
    list_log_files,
    resolve_log_dir,
)
from clock_sync import (
    benchmark_host_rtt,
    derive_base_url,
    format_epoch_hms,
    parse_target_time,
    probe_http_server_clock,
    sync_ntp_offset,
)
from config_manager import (
    BROKER_PRESETS,
    DEFAULT_CONFIG_PATH,
    PROJECT_ROOT,
    build_account_execution_config,
    detect_broker_from_url,
    generate_account_id,
    get_selected_accounts,
    is_placeholder_request,
    load_config,
    normalize_account,
    save_config,
    sync_legacy_request_from_accounts,
)
from curl_parser import import_curl_to_config, parse_curl, set_warmup_url
from execution_worker import serialize_calibration
from scheduler import PersistentHTTPClient

UI_DIR = PROJECT_ROOT / "ui"
INDEX_HTML_PATH = UI_DIR / "index.html"
WORKER_SCRIPT = PROJECT_ROOT / "execution_worker.py"
MAX_BODY_BYTES = 2 * 1024 * 1024  # 2 MB safety cap

SENSITIVE_HEADER_TOKENS = ("auth", "cookie", "token", "secret", "key", "session")

_CONFIG_CACHE_LOCK = threading.Lock()
_CONFIG_CACHE_KEY: tuple[Path, int, int] | None = None
_CONFIG_CACHE_VAL: dict[str, Any] | None = None


def _load_config_cached(path: Path = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    """Caches parsed config.json keyed by (path, mtime_ns, size) to avoid disk I/O on UI polling."""
    global _CONFIG_CACHE_KEY, _CONFIG_CACHE_VAL
    try:
        st = path.stat()
        key = (path, st.st_mtime_ns, st.st_size)
    except OSError:
        return load_config(path)

    with _CONFIG_CACHE_LOCK:
        if _CONFIG_CACHE_KEY == key and _CONFIG_CACHE_VAL is not None:
            return _CONFIG_CACHE_VAL

    loaded = load_config(path)
    try:
        st2 = path.stat()
        key2 = (path, st2.st_mtime_ns, st2.st_size)
    except OSError:
        return loaded

    with _CONFIG_CACHE_LOCK:
        _CONFIG_CACHE_KEY = key2
        _CONFIG_CACHE_VAL = loaded
    return loaded


def _inspect_jwt_expiry_headers(
    headers: dict[str, Any] | None,
    target_str: str = "",
    *,
    now_epoch: float | None = None,
    ntp_offset_sec: float = 0.0,
) -> dict[str, Any] | None:
    """Safely inspects JWT Authorization exp claim without exposing token contents."""
    headers = headers or {}
    auth_val = None
    for k, v in headers.items():
        if str(k).lower() == "authorization":
            auth_val = str(v or "").strip()
            break
    if not auth_val:
        return None
    if auth_val.lower().startswith("bearer "):
        token = auth_val[7:].strip()
    else:
        token = auth_val
    parts = token.split(".")
    if len(parts) != 3 or not parts[1]:
        return None

    try:
        padded = parts[1] + ("=" * ((4 - len(parts[1]) % 4) % 4))
        payload = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")).decode("utf-8"))
        if not isinstance(payload, dict) or "exp" not in payload:
            return None
        exp_epoch = float(payload["exp"])
    except Exception:
        return None

    cur_ntp = (now_epoch if now_epoch is not None else time.time()) + ntp_offset_sec
    expires_in_sec = exp_epoch - cur_ntp
    is_expired = expires_in_sec <= 0.0

    expires_before_target = False
    target_str = str(target_str or "").strip()
    if target_str:
        try:
            target_epoch = parse_target_time(
                target_str,
                ntp_offset=ntp_offset_sec,
                reference_epoch=cur_ntp,
            )
            expires_before_target = exp_epoch <= target_epoch
        except Exception:
            pass

    return {
        "exp_epoch": exp_epoch,
        "exp_iso": datetime.fromtimestamp(exp_epoch).strftime("%Y-%m-%d %H:%M:%S"),
        "expires_in_sec": round(expires_in_sec, 1),
        "is_expired": is_expired,
        "expires_before_target": expires_before_target,
    }


def _inspect_jwt_expiry(
    config: dict[str, Any],
    *,
    now_epoch: float | None = None,
    ntp_offset_sec: float = 0.0,
) -> dict[str, Any] | None:
    headers = (config.get("request") or {}).get("headers") or {}
    target_str = str((config.get("timing") or {}).get("target_time") or "").strip()
    return _inspect_jwt_expiry_headers(
        headers,
        target_str=target_str,
        now_epoch=now_epoch,
        ntp_offset_sec=ntp_offset_sec,
    )


def _mask_header_value(name: str, value: str) -> tuple[str, bool]:
    lower = name.lower()
    is_sensitive = any(tok in lower for tok in SENSITIVE_HEADER_TOKENS)
    if not is_sensitive:
        return value, False
    if not value:
        return "", True
    if len(value) <= 10:
        return "••••••••", True
    return f"{value[:6]}••••••{value[-4:]}", True


def _is_placeholder_config(config: dict[str, Any]) -> bool:
    req = config.get("request", {})
    url = str(req.get("order_url", "")).lower()
    headers = req.get("headers", {}) or {}
    if "example-broker.local" in url or not url.startswith(("http://", "https://")):
        return True
    for val in headers.values():
        s = str(val)
        if "YOUR_ACCESS_TOKEN_HERE" in s or "YOUR_SESSION_COOKIE_HERE" in s:
            return True
    return False


def _sanitize_request_for_ui(req: dict[str, Any]) -> dict[str, Any]:
    raw_headers = dict(req.get("headers", {}) or {})
    masked_headers: list[dict[str, Any]] = []
    has_auth = False
    has_cookie = False

    for k, v in raw_headers.items():
        kl = k.lower()
        if kl == "authorization" and str(v).strip() and "YOUR_ACCESS_TOKEN_HERE" not in str(v):
            has_auth = True
        if kl == "cookie" and str(v).strip() and "YOUR_SESSION_COOKIE_HERE" not in str(v):
            has_cookie = True
        masked_val, sensitive = _mask_header_value(k, str(v))
        masked_headers.append(
            {
                "name": k,
                "value": masked_val,
                "sensitive": sensitive,
            }
        )

    return {
        "order_url": str(req.get("order_url", "")),
        "method": str(req.get("method", "POST")),
        "payload": copy.deepcopy(req.get("payload")),
        "headers_count": len(raw_headers),
        "has_authorization": has_auth,
        "has_cookie": has_cookie,
        "masked_headers": masked_headers,
    }


def _sanitize_accounts_for_ui(
    config: dict[str, Any],
    *,
    now_epoch: float | None = None,
    ntp_offset_sec: float = 0.0,
) -> list[dict[str, Any]]:
    target_str = str((config.get("timing") or {}).get("target_time") or "").strip()
    out: list[dict[str, Any]] = []
    for acc in config.get("accounts") or []:
        req = acc.get("request") or {}
        preset = BROKER_PRESETS.get(str(acc.get("broker", "other")), BROKER_PRESETS["other"])
        out.append(
            {
                "id": acc["id"],
                "name": acc["name"],
                "broker": acc["broker"],
                "broker_label": acc.get("broker_label") or preset["label"],
                "broker_color": preset["color"],
                "enabled": bool(acc.get("enabled", True)),
                "is_placeholder": is_placeholder_request(req),
                "jwt_status": _inspect_jwt_expiry_headers(
                    req.get("headers"),
                    target_str=target_str,
                    now_epoch=now_epoch,
                    ntp_offset_sec=ntp_offset_sec,
                ),
                "request": _sanitize_request_for_ui(req),
                "warmup": copy.deepcopy(acc.get("warmup") or {}),
                "timing": copy.deepcopy(acc.get("timing") or {}),
                "burst": copy.deepcopy(acc.get("burst") or {}),
            }
        )
    return out


def _sanitize_config_for_ui(config: dict[str, Any]) -> dict[str, Any]:
    req = config.get("request", {})
    return {
        "request": _sanitize_request_for_ui(req),
        "warmup": copy.deepcopy(config.get("warmup", {})),
        "timing": copy.deepcopy(config.get("timing", {})),
        "burst": copy.deepcopy(config.get("burst", {})),
        "client": copy.deepcopy(config.get("client", {})),
        "calibration": copy.deepcopy(config.get("calibration", {})),
        "logging": copy.deepcopy(config.get("logging", {})),
    }


class ExecutionManager:
    """Manages a single isolated execution worker subprocess and live status state."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._proc: subprocess.Popen[str] | None = None
        self._ntp_cache: dict[str, Any] | None = None
        self._state: dict[str, Any] = self._blank_state()

    @staticmethod
    def _blank_state() -> dict[str, Any]:
        return {
            "state": "idle",  # idle | running | completed | cancelled | error
            "mode": None,  # mock | live
            "stage": "idle",
            "started_at_epoch": None,
            "target_epoch": None,
            "target_time": None,
            "warmup_epoch": None,
            "warmup_time": None,
            "warmup_info": None,
            "mock_open_time": None,
            "ntp_offset_ms": None,
            "backend": None,
            "burst_count": None,
            "accounts_count": 1,
            "account_states": {},
            "http_date_hosts": {},
            "events": [],
            "report": None,
            "calibration": None,
            "account_results": [],
            "error": None,
        }

    def set_ntp_cache(self, data: dict[str, Any]) -> None:
        with self._lock:
            self._ntp_cache = copy.deepcopy(data)

    def get_ntp_cache(self) -> dict[str, Any] | None:
        with self._lock:
            return copy.deepcopy(self._ntp_cache)

    def get_job_snapshot(self) -> dict[str, Any]:
        with self._lock:
            return copy.deepcopy(self._state)

    def is_running(self) -> bool:
        with self._lock:
            return self._proc is not None and self._proc.poll() is None

    def start_job(
        self,
        mode: str,
        *,
        open_in_sec: float = 5.0,
        rate_limit_ms: float = 350.0,
        account_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        prev_proc_to_reap: subprocess.Popen[str] | None = None
        with self._lock:
            if self._proc is not None and self._proc.poll() is None:
                if self._state["state"] == "running":
                    raise RuntimeError(
                        "یک عملیات ارسال هم‌اکنون در حال اجرا است. ابتدا آن را لغو کنید."
                    )
                prev_proc_to_reap = self._proc

        if prev_proc_to_reap is not None:
            try:
                prev_proc_to_reap.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                prev_proc_to_reap.kill()
                prev_proc_to_reap.wait(timeout=1.0)

        with self._lock:
            if self._proc is not None and self._proc.poll() is None:
                raise RuntimeError("یک عملیات ارسال هم‌اکنون در حال اجرا است. ابتدا آن را لغو کنید.")

            cmd = [
                sys.executable,
                "-u",
                str(WORKER_SCRIPT),
                "--mode",
                mode,
                "--config",
                str(DEFAULT_CONFIG_PATH),
            ]
            if account_ids:
                cmd.extend(["--account-ids", ",".join(account_ids)])
            if mode == "mock":
                cmd.extend(
                    [
                        "--open-in-sec",
                        str(open_in_sec),
                        "--rate-limit-ms",
                        str(rate_limit_ms),
                    ]
                )

            creationflags = 0
            if sys.platform == "win32" and hasattr(subprocess, "CREATE_NO_WINDOW"):
                creationflags = subprocess.CREATE_NO_WINDOW

            env = os.environ.copy()
            env["PYTHONUTF8"] = "1"
            env["PYTHONIOENCODING"] = "utf-8"

            proc = subprocess.Popen(
                cmd,
                cwd=str(PROJECT_ROOT),
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,
                env=env,
                creationflags=creationflags,
            )
            self._proc = proc
            self._state = self._blank_state()
            self._state["state"] = "running"
            self._state["mode"] = mode
            self._state["stage"] = "starting"
            self._state["started_at_epoch"] = time.time()
            self._append_event_locked("شروع پروسه ایزوله اجرا...")

            reader = threading.Thread(
                target=self._watch_process,
                args=(proc,),
                daemon=True,
            )
            reader.start()
            return copy.deepcopy(self._state)

    def cancel_job(self) -> dict[str, Any]:
        with self._lock:
            proc = self._proc
            if proc is None or proc.poll() is not None:
                return copy.deepcopy(self._state)
            self._state["state"] = "cancelled"
            self._state["stage"] = "cancelled"
            self._append_event_locked("دستور لغو فوری توسط کاربر ارسال شد.")

        try:
            proc.terminate()
            try:
                proc.wait(timeout=1.5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=1.5)
        except Exception:
            pass

        with self._lock:
            if self._proc is proc:
                self._proc = None
            return copy.deepcopy(self._state)

    def _append_event_locked(self, text: str) -> None:
        stamp = format_epoch_hms(time.time())
        events = self._state["events"]
        events.append({"time": stamp, "text": text})
        if len(events) > 40:
            del events[:-40]

    def _handle_worker_event(self, payload: dict[str, Any]) -> None:
        evt_type = payload.get("type")
        with self._lock:
            if self._state["state"] == "cancelled":
                return

            if evt_type == "status":
                stage = str(payload.get("stage", ""))
                acc_id = payload.get("account_id")
                acc_name = payload.get("account_name")
                prefix = f"[{acc_name}] " if acc_name else ""

                if acc_id:
                    acc_st = self._state["account_states"].setdefault(
                        str(acc_id),
                        {
                            "account_id": str(acc_id),
                            "account_name": acc_name,
                            "broker": payload.get("broker"),
                            "broker_label": payload.get("broker_label"),
                            "stage": stage,
                        },
                    )
                    acc_st["stage"] = stage
                    for ak in (
                        "target_time",
                        "target_epoch",
                        "warmup_status",
                        "warmup_rtt_ms",
                        "http_date_shift_ms",
                        "total_lead_shift_ms",
                        "stopped_early_after_index",
                        "error",
                    ):
                        if ak in payload and payload[ak] is not None:
                            acc_st[ak] = payload[ak]

                # Only advance global stage cleanly (avoid per-account warmup overwriting armed)
                if not acc_id or stage in ("armed", "completed", "warmup_done", "syncing_http_date", "http_date_synced"):
                    self._state["stage"] = stage

                for key in (
                    "target_epoch",
                    "target_time",
                    "warmup_epoch",
                    "warmup_time",
                    "mock_open_time",
                    "ntp_offset_ms",
                    "backend",
                    "burst_count",
                    "accounts_count",
                ):
                    if key in payload and payload[key] is not None:
                        if key in ("target_epoch", "target_time") and acc_id and self._state.get("accounts_count", 1) > 1:
                            # Keep earliest firing time for multi-account countdown
                            if key == "target_epoch" and (
                                self._state["target_epoch"] is None
                                or payload[key] < self._state["target_epoch"]
                            ):
                                self._state["target_epoch"] = payload[key]
                                if payload.get("target_time"):
                                    self._state["target_time"] = payload["target_time"]
                        else:
                            self._state[key] = payload[key]

                if stage == "mock_started":
                    self._append_event_locked(
                        f"سرور آزمایشی آماده شد (باز شدن در {payload.get('mock_open_time')})."
                    )
                elif stage == "syncing_ntp":
                    self._append_event_locked("در حال همگام‌سازی ساعت با سرورهای NTP...")
                elif stage == "synced" and not acc_id:
                    offset = payload.get("ntp_offset_ms", 0.0)
                    cnt = payload.get("accounts_count", 1)
                    self._append_event_locked(
                        f"همگام‌سازی NTP انجام شد ({offset:+.2f} ms) | هدف: {payload.get('target_time')} ({cnt} اکانت)"
                    )
                elif stage == "syncing_http_date":
                    self._append_event_locked(
                        f"{prefix}در حال همگام‌سازی ساعت با هدر Date سرور کارگزاری..."
                    )
                elif stage == "http_date_synced":
                    host = payload.get("host") or payload.get("url") or ""
                    off = payload.get("http_date_offset_ms", 0.0)
                    err = payload.get("http_date_error_ms", 0.0)
                    if host:
                        self._state["http_date_hosts"][host] = {
                            "offset_ms": off,
                            "error_ms": err,
                            "probes_sent": payload.get("probes_sent"),
                        }
                    self._append_event_locked(
                        f"{prefix}همگام‌سازی Date انجام شد ({host}): {off:+.1f} ms (±{err} ms)"
                    )
                elif stage == "http_date_sync_failed":
                    self._append_event_locked(
                        f"{prefix}هشدار همگام‌سازی Date: {payload.get('error') or 'ناموفق'}"
                    )
                elif stage == "waiting_warmup" and not acc_id:
                    self._append_event_locked(
                        f"در انتظار زمان پیش‌گرمایش اتصال ({payload.get('warmup_time')})..."
                    )
                elif stage == "warmup_done":
                    self._state["warmup_info"] = {
                        "url": payload.get("warmup_url"),
                        "method": payload.get("warmup_method"),
                        "status_code": payload.get("warmup_status"),
                        "rtt_ms": payload.get("warmup_rtt_ms"),
                        "warm_keepalive_rtt_ms": payload.get("warm_keepalive_rtt_ms"),
                        "heartbeats_count": payload.get("heartbeats_count"),
                        "connection_closed_warning": payload.get("connection_closed_warning"),
                        "error": payload.get("warmup_error"),
                    }
                    if payload.get("warmup_error"):
                        self._append_event_locked(
                            f"{prefix}پیش‌گرمایش با خطا مواجه شد: {payload.get('warmup_error')}"
                        )
                    else:
                        extra = ""
                        if payload.get("warm_keepalive_rtt_ms") is not None:
                            extra = f" | ضربان گرم: {payload.get('warm_keepalive_rtt_ms')} ms"
                        self._append_event_locked(
                            f"{prefix}اتصال گرم شد: HTTP {payload.get('warmup_status')} در {payload.get('warmup_rtt_ms')} ms{extra}"
                        )
                elif stage == "armed":
                    total_shift = payload.get("total_lead_shift_ms")
                    rtt_shift = payload.get("dynamic_rtt_shift_ms")
                    queue_lead = payload.get("oms_queue_lead_ms")
                    date_shift = payload.get("http_date_shift_ms")
                    stagger = payload.get("stagger_offset_ms")
                    if total_shift is not None:
                        parts: list[str] = []
                        if date_shift is not None:
                            parts.append(f"Date: {-date_shift:+.1f} ms")
                        if rtt_shift is not None:
                            parts.append(f"پینگ/۲: -{rtt_shift} ms")
                        if queue_lead is not None:
                            parts.append(f"صف: -{queue_lead} ms")
                        if stagger is not None:
                            parts.append(f"پلکانی: +{stagger} ms")
                        detail = f" ({' · '.join(parts)})" if parts else ""
                        self._append_event_locked(
                            f"{prefix}جبران: {-total_shift:+.1f} ms{detail} | ارسال: {payload.get('target_time')}"
                        )
                    else:
                        self._append_event_locked(
                            f"{prefix}آماده‌باش ({payload.get('burst_count')} درخواست) تا {payload.get('target_time')}..."
                        )
                elif stage == "completed":
                    stopped_idx = payload.get("stopped_early_after_index")
                    if stopped_idx is not None:
                        self._append_event_locked(
                            f"{prefix}سفارش در درخواست #{stopped_idx} تایید شد."
                        )
                    else:
                        self._append_event_locked(f"{prefix}ارسال سفارش‌ها کامل شد.")

            elif evt_type == "result":
                self._state["report"] = payload.get("report")
                self._state["calibration"] = payload.get("calibration")
                self._state["account_results"] = payload.get("account_results") or []
                self._state["state"] = "completed"
                self._state["stage"] = "completed"

            elif evt_type == "cancelled":
                self._state["state"] = "cancelled"
                self._state["stage"] = "cancelled"
                self._append_event_locked(str(payload.get("message") or "اجرا لغو شد."))

            elif evt_type == "error":
                self._state["state"] = "error"
                self._state["stage"] = "error"
                self._state["error"] = str(payload.get("message") or "خطای نامشخص")
                self._append_event_locked(f"خطا: {self._state['error']}")

    def _watch_process(self, proc: subprocess.Popen[str]) -> None:
        try:
            assert proc.stdout is not None
            for raw_line in proc.stdout:
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    data = json.loads(line)
                    if isinstance(data, dict):
                        self._handle_worker_event(data)
                except json.JSONDecodeError:
                    with self._lock:
                        self._append_event_locked(line)
        finally:
            stderr_text = ""
            try:
                if proc.stderr is not None:
                    stderr_text = proc.stderr.read().strip()
            except Exception:
                pass
            rc = proc.wait()
            with self._lock:
                if self._proc is proc:
                    self._proc = None
                if self._state["state"] == "running":
                    if rc == 0:
                        self._state["state"] = "completed"
                        self._state["stage"] = "completed"
                    else:
                        self._state["state"] = "error"
                        self._state["stage"] = "error"
                        self._state["error"] = (
                            stderr_text or f"پروسه اجرا با کد خطای {rc} متوقف شد."
                        )
                        self._append_event_locked(f"خطا: {self._state['error']}")


MANAGER = ExecutionManager()


def _run_network_benchmark(
    probe_url_override: str | None = None,
    account_id: str | None = None,
    include_http_date: bool = True,
) -> dict[str, Any]:
    config = load_config(DEFAULT_CONFIG_PATH)
    timing_cfg = config["timing"]
    client_cfg = config["client"]
    req_cfg = config["request"]
    warmup_cfg = config["warmup"]

    ntp = sync_ntp_offset(
        servers=timing_cfg.get("ntp_servers", []),
        timeout_sec=float(timing_cfg.get("ntp_timeout_sec", 2.0)),
        samples_per_server=max(1, int(timing_cfg.get("ntp_samples_per_server", 5))),
    )
    ntp_dict = {
        "median_offset_sec": ntp.median_offset_sec,
        "median_offset_ms": round(ntp.median_offset_ms, 3),
        "successful_count": ntp.successful_count,
        "total_count": len(ntp.samples),
        "best_delay_ms": round(ntp.best_delay_ms, 2) if ntp.best_delay_ms is not None else None,
        "outliers_filtered": ntp.outliers_filtered,
        "synced_at_epoch": ntp.synced_at_epoch,
        "synced_at_hms": format_epoch_hms(ntp.synced_at_epoch),
        "samples": [
            {
                "server": s.server,
                "success": s.success,
                "offset_ms": round(s.offset_sec * 1000.0, 3) if s.offset_sec is not None else None,
                "delay_ms": round(s.delay_sec * 1000.0, 2) if s.delay_sec is not None else None,
                "stratum": s.stratum,
                "rejected_outlier": s.rejected_outlier,
                "error": s.error,
            }
            for s in ntp.samples
        ],
    }
    MANAGER.set_ntp_cache(ntp_dict)

    probe_count = int(timing_cfg.get("rtt_probe_count", 5))

    # Determine targets: either a specific account, all unique hosts of enabled accounts, or legacy request
    targets: list[dict[str, Any]] = []
    seen_hosts: set[str] = set()
    accounts = config.get("accounts") or []

    if account_id:
        match = next((a for a in accounts if a.get("id") == account_id), None)
        if match is None:
            raise ValueError("اکانت مورد نظر پیدا نشد.")
        candidates = [match]
    elif accounts:
        enabled = [a for a in accounts if a.get("enabled", True)]
        candidates = enabled if enabled else [accounts[0]]
    else:
        candidates = []

    if probe_url_override and probe_url_override.strip():
        pu = probe_url_override.strip()
        targets.append(
            {
                "label": urlparse(pu).netloc or pu,
                "broker": "custom",
                "url": pu,
                "method": "GET",
                "headers": {},
            }
        )
    elif candidates:
        for acc in candidates:
            o_url = str((acc.get("request") or {}).get("order_url", "")).strip()
            host = urlparse(o_url).netloc.lower()
            if not host or host in seen_hosts:
                continue
            seen_hosts.add(host)
            w_url = str((acc.get("warmup") or {}).get("warmup_url", "")).strip()
            if w_url and urlparse(w_url).netloc.lower() == host:
                t_url, t_method = w_url, "GET"
            else:
                t_url, t_method = derive_base_url(o_url), "HEAD"
            hdrs = {
                k: v
                for k, v in ((acc.get("request") or {}).get("headers") or {}).items()
                if k.lower() not in ("content-type", "content-length")
            }
            targets.append(
                {
                    "label": acc.get("broker_label") or host,
                    "broker": acc.get("broker", "other"),
                    "host": host,
                    "url": t_url,
                    "method": t_method,
                    "headers": hdrs,
                }
            )
    else:
        warmup_url = str(warmup_cfg.get("warmup_url", "")).strip()
        order_url = str(req_cfg.get("order_url", "")).strip()
        t_url = warmup_url or derive_base_url(order_url)
        hdrs = {
            k: v
            for k, v in (req_cfg.get("headers") or {}).items()
            if k.lower() not in ("content-type", "content-length")
        }
        targets.append(
            {
                "label": urlparse(t_url).netloc or t_url,
                "broker": "other",
                "host": urlparse(t_url).netloc.lower(),
                "url": t_url,
                "method": "GET" if warmup_url else "HEAD",
                "headers": hdrs,
            }
        )

    brokers_bench: list[dict[str, Any]] = []
    for tgt in targets:
        target_probe = tgt["url"]
        entry: dict[str, Any] = {
            "label": tgt["label"],
            "broker": tgt["broker"],
            "host": tgt.get("host") or urlparse(target_probe).netloc.lower(),
            "url": target_probe,
            "rtt": None,
            "rtt_error": None,
            "http_date": None,
        }
        if "example-broker.local" in target_probe.lower() or not target_probe.startswith(("http://", "https://")):
            entry["rtt_error"] = "آدرس کارگزاری نمونه است. ابتدا cURL واقعی وارد کنید."
            brokers_bench.append(entry)
            continue
        try:
            with PersistentHTTPClient(
                backend=str(client_cfg.get("backend", "curl_cffi")),
                impersonate=str(client_cfg.get("impersonate", "chrome")),
                timeout_sec=float(client_cfg.get("timeout_sec", 10.0)),
                verify_tls=bool(client_cfg.get("verify_tls", True)),
                trust_env=bool(client_cfg.get("trust_env", False)),
                target_url=target_probe,
            ) as client:
                rtt = benchmark_host_rtt(
                    client.raw_session,
                    target_probe,
                    method=tgt["method"],
                    headers=tgt["headers"],
                    count=probe_count,
                    timeout_sec=float(client_cfg.get("timeout_sec", 10.0)),
                )
                entry["rtt"] = {
                    "backend": client.active_backend,
                    "url": rtt.url,
                    "method": rtt.method,
                    "cold_rtt_ms": round(rtt.cold_rtt_ms, 2) if rtt.cold_rtt_ms is not None else None,
                    "min_ms": round(rtt.min_ms, 2),
                    "avg_ms": round(rtt.avg_ms, 2),
                    "p95_ms": round(rtt.p95_ms, 2),
                    "one_way_ms": round(rtt.avg_ms / 2.0, 2),
                    "status_codes": rtt.status_codes,
                }
                if include_http_date:
                    hd = probe_http_server_clock(
                        client.raw_session,
                        target_probe,
                        method=tgt["method"],
                        headers=tgt["headers"],
                        timeout_sec=min(float(client_cfg.get("timeout_sec", 10.0)), 4.0),
                        ntp_sync=ntp,
                    )
                    entry["http_date"] = {
                        "success": hd.success,
                        "offset_ms": (
                            round(hd.server_vs_ntp_offset_ms, 2)
                            if hd.server_vs_ntp_offset_ms is not None
                            else None
                        ),
                        "error_ms": (
                            round(hd.estimated_error_ms, 1)
                            if hd.estimated_error_ms is not None
                            else None
                        ),
                        "probes_sent": hd.probes_sent,
                        "method_used": hd.method_used,
                        "error": hd.error,
                    }
        except Exception as exc:
            entry["rtt_error"] = str(exc)
        brokers_bench.append(entry)

    first = brokers_bench[0] if brokers_bench else None
    return {
        "ntp": ntp_dict,
        "rtt": first["rtt"] if first else None,
        "rtt_error": first["rtt_error"] if first else None,
        "http_date": first["http_date"] if first else None,
        "brokers": brokers_bench,
    }


def _update_config_from_ui(body: dict[str, Any]) -> dict[str, Any]:
    config = load_config(DEFAULT_CONFIG_PATH)

    if "warmup" in body and isinstance(body["warmup"], dict):
        w = body["warmup"]
        if "warmup_url" in w:
            config["warmup"]["warmup_url"] = str(w["warmup_url"] or "").strip()
        if "warmup_lead_sec" in w:
            lead = float(w["warmup_lead_sec"])
            if lead < 0 or lead > 600:
                raise ValueError("زمان پیش‌گرمایش باید بین 0 تا 600 ثانیه باشد.")
            config["warmup"]["warmup_lead_sec"] = lead

    if "timing" in body and isinstance(body["timing"], dict):
        t = body["timing"]
        if "target_time" in t:
            target_str = str(t["target_time"]).strip()
            parse_target_time(target_str)  # validates format
            config["timing"]["target_time"] = target_str
        if "spin_window_ms" in t:
            spin = float(t["spin_window_ms"])
            if spin < 5 or spin > 1000:
                raise ValueError("بازه spin_window_ms باید بین 5 تا 1000 میلی‌ثانیه باشد.")
            config["timing"]["spin_window_ms"] = spin
        if "rtt_probe_count" in t:
            cnt = int(t["rtt_probe_count"])
            if cnt < 1 or cnt > 20:
                raise ValueError("تعداد تست پینگ باید بین 1 تا 20 باشد.")
            config["timing"]["rtt_probe_count"] = cnt
        if "dynamic_rtt_compensation" in t:
            config["timing"]["dynamic_rtt_compensation"] = bool(t["dynamic_rtt_compensation"])
        if "max_rtt_shift_ms" in t:
            cap = float(t["max_rtt_shift_ms"])
            if cap < 0 or cap > 1000:
                raise ValueError("سقف جبران پینگ باید بین 0 تا 1000 میلی‌ثانیه باشد.")
            config["timing"]["max_rtt_shift_ms"] = cap
        if "oms_queue_lead_ms" in t:
            ql = float(t["oms_queue_lead_ms"])
            if ql < 0 or ql > 5000:
                raise ValueError("جبران صف کارگزاری (oms_queue_lead_ms) باید بین 0 تا 5000 میلی‌ثانیه باشد.")
            config["timing"]["oms_queue_lead_ms"] = ql
        if "http_date_sync" in t:
            config["timing"]["http_date_sync"] = bool(t["http_date_sync"])
        if "http_date_max_offset_ms" in t:
            lim = float(t["http_date_max_offset_ms"])
            if lim < 50 or lim > 10000:
                raise ValueError("سقف مجاز اختلاف HTTP Date باید بین 50 تا 10000 میلی‌ثانیه باشد.")
            config["timing"]["http_date_max_offset_ms"] = lim

    if "burst" in body and isinstance(body["burst"], dict):
        b = body["burst"]
        if "burst_count" in b:
            bc = int(b["burst_count"])
            if bc < 1 or bc > 30:
                raise ValueError("تعداد درخواست (burst_count) باید بین 1 تا 30 باشد.")
            config["burst"]["burst_count"] = bc
        min_gap = float(b.get("min_gap_ms", config["burst"]["min_gap_ms"]))
        max_gap = float(b.get("max_gap_ms", config["burst"]["max_gap_ms"]))
        if min_gap < 0 or max_gap < min_gap:
            raise ValueError("حداکثر فاصله زمانی باید بزرگ‌تر یا مساوی حداقل فاصله باشد.")
        config["burst"]["min_gap_ms"] = min_gap
        config["burst"]["max_gap_ms"] = max_gap
        if "dispatch_mode" in b:
            dm = str(b["dispatch_mode"]).strip().lower()
            if dm not in ("paced", "sequential"):
                raise ValueError("حالت ارسال باید paced یا sequential باشد.")
            config["burst"]["dispatch_mode"] = dm
        if "stop_on_success" in b:
            config["burst"]["stop_on_success"] = bool(b["stop_on_success"])

    if "client" in body and isinstance(body["client"], dict):
        c = body["client"]
        if "backend" in c:
            backend = str(c["backend"]).strip()
            if backend not in ("curl_cffi", "httpx"):
                raise ValueError("کلاینت HTTP باید curl_cffi یا httpx باشد.")
            config["client"]["backend"] = backend
        if "timeout_sec" in c:
            timeout = float(c["timeout_sec"])
            if timeout <= 0 or timeout > 60:
                raise ValueError("timeout_sec باید بین 0.1 تا 60 ثانیه باشد.")
            config["client"]["timeout_sec"] = timeout
        if "force_ipv4" in c:
            config["client"]["force_ipv4"] = bool(c["force_ipv4"])

    if "calibration" in body and isinstance(body["calibration"], dict):
        cal = body["calibration"]
        if "safety_buffer_ms" in cal:
            buf = float(cal["safety_buffer_ms"])
            if buf < -500 or buf > 2000:
                raise ValueError("مقدار safety_buffer_ms نامعتبر است.")
            config["calibration"]["safety_buffer_ms"] = buf

    if "request" in body and isinstance(body["request"], dict):
        r = body["request"]
        if "order_url" in r:
            url = str(r["order_url"]).strip()
            if not url.startswith(("http://", "https://")):
                raise ValueError("آدرس سفارش باید با http:// یا https:// شروع شود.")
            config["request"]["order_url"] = url
        if "method" in r:
            method = str(r["method"]).strip().upper()
            if method not in ("GET", "POST", "PUT", "PATCH", "DELETE"):
                raise ValueError("متد HTTP نامعتبر است.")
            config["request"]["method"] = method
        if "payload" in r:
            config["request"]["payload"] = r["payload"]

    save_config(config, DEFAULT_CONFIG_PATH)
    return config


def _create_account_from_ui(body: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    config = load_config(DEFAULT_CONFIG_PATH)
    raw_curl = str(body.get("raw_curl") or "").strip()
    if not raw_curl:
        raise ValueError("برای افزودن اکانت، ابتدا دستور Copy as cURL سفارش آن اکانت را وارد کنید.")

    parsed = parse_curl(raw_curl)
    detected_broker, detected_label = detect_broker_from_url(parsed.order_url)

    req_broker = str(body.get("broker") or "auto").strip().lower()
    broker = detected_broker if (not req_broker or req_broker == "auto") else req_broker
    preset = BROKER_PRESETS.get(broker, BROKER_PRESETS["other"])

    custom_broker_label = str(body.get("broker_label") or "").strip()
    broker_label = (
        custom_broker_label
        or (detected_label if broker == "other" else str(preset["label"]))
    )

    existing_same = [a for a in (config.get("accounts") or []) if a.get("broker") == broker]
    name = str(body.get("name") or "").strip() or f"{broker_label} - اکانت {len(existing_same) + 1}"

    warmup_url = str(body.get("warmup_url") or "").strip()
    if not warmup_url and preset.get("default_warmup_url"):
        if (
            urlparse(str(preset["default_warmup_url"])).netloc.lower()
            == urlparse(parsed.order_url).netloc.lower()
        ):
            warmup_url = str(preset["default_warmup_url"])

    timing_in = body.get("timing") if isinstance(body.get("timing"), dict) else {}
    burst_in = body.get("burst") if isinstance(body.get("burst"), dict) else {}

    oms_lead = timing_in.get("oms_queue_lead_ms")
    if oms_lead in (None, ""):
        oms_lead = float(preset["default_oms_queue_lead_ms"])
    else:
        oms_lead = float(oms_lead)

    http_date_override = timing_in.get("http_date_sync")
    if http_date_override in (None, "", "inherit"):
        http_date_override = None

    new_acc = normalize_account(
        {
            "id": generate_account_id(),
            "name": name,
            "broker": broker,
            "broker_label": broker_label,
            "enabled": bool(body.get("enabled", True)),
            "request": {
                "order_url": parsed.order_url,
                "method": parsed.method,
                "headers": parsed.headers,
                "payload": body["payload"]
                if "payload" in body and body["payload"] is not None
                else (parsed.payload if parsed.payload is not None else {}),
            },
            "warmup": {"warmup_url": warmup_url},
            "timing": {
                "oms_queue_lead_ms": oms_lead,
                "stagger_offset_ms": float(timing_in.get("stagger_offset_ms") or 0.0),
                "http_date_sync": http_date_override,
                "dynamic_rtt_compensation": timing_in.get("dynamic_rtt_compensation"),
            },
            "burst": {
                "burst_count": burst_in.get("burst_count"),
                "min_gap_ms": burst_in.get("min_gap_ms"),
                "max_gap_ms": burst_in.get("max_gap_ms"),
                "stop_on_success": burst_in.get("stop_on_success"),
            },
        },
        index=len(config.get("accounts") or []) + 1,
    )
    config.setdefault("accounts", []).append(new_acc)
    sync_legacy_request_from_accounts(config)
    save_config(config, DEFAULT_CONFIG_PATH)
    return new_acc, config


def _update_account_from_ui(body: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
    config = load_config(DEFAULT_CONFIG_PATH)
    acc_id = str(body.get("id") or "").strip()
    if not acc_id:
        raise ValueError("شناسه اکانت (id) ارسال نشده است.")
    accounts = config.get("accounts") or []
    idx = next((i for i, a in enumerate(accounts) if a.get("id") == acc_id), None)
    if idx is None:
        raise ValueError("اکانت مورد نظر پیدا نشد.")

    acc = copy.deepcopy(accounts[idx])

    raw_curl = str(body.get("raw_curl") or "").strip()
    token_only = bool(body.get("token_only", False))
    if raw_curl:
        if token_only:
            new_auth = ""
            if raw_curl.lower().startswith("bearer "):
                new_auth = raw_curl
            elif raw_curl.startswith("eyJ") and raw_curl.count(".") == 2 and " " not in raw_curl:
                new_auth = f"Bearer {raw_curl}"
            else:
                parsed = parse_curl(raw_curl)
                # Guard against accidentally pasting another broker's cURL
                existing_broker = str(acc.get("broker") or "").lower()
                detected_b, detected_lbl = detect_broker_from_url(parsed.order_url)
                if (
                    existing_broker in ("mofid", "farabi")
                    and detected_b in ("mofid", "farabi")
                    and existing_broker != detected_b
                ):
                    raise ValueError(
                        f"این cURL مربوط به «{detected_lbl}» است، اما در حال ویرایش اکانت «{acc.get('name')}» هستید!"
                    )
                for hk, hv in (parsed.headers or {}).items():
                    if hk.lower() == "authorization" and str(hv).strip():
                        new_auth = str(hv).strip()
                        break
            if not new_auth:
                raise ValueError(
                    "در متن واردشده توکن (Authorization) پیدا نشد. در تب Network روی Fetch/XHR بزنید و از یک درخواست دیگر Copy as cURL بگیرید."
                )
            hdrs = acc.setdefault("request", {}).setdefault("headers", {})
            for old_k in [k for k in list(hdrs.keys()) if k.lower() == "authorization"]:
                del hdrs[old_k]
            hdrs["Authorization"] = new_auth
        else:
            parsed = parse_curl(raw_curl)
            acc["request"]["order_url"] = parsed.order_url
            acc["request"]["method"] = parsed.method
            acc["request"]["headers"] = parsed.headers
            if "payload" not in body or body["payload"] is None:
                acc["request"]["payload"] = parsed.payload if parsed.payload is not None else {}
            if body.get("broker") in (None, "", "auto"):
                b_id, b_lbl = detect_broker_from_url(parsed.order_url)
                acc["broker"] = b_id
                if not body.get("broker_label"):
                    acc["broker_label"] = b_lbl

    if "name" in body and str(body["name"] or "").strip():
        acc["name"] = str(body["name"]).strip()
    if "broker" in body and str(body["broker"] or "").strip() and str(body["broker"]).strip() != "auto":
        b_id = str(body["broker"]).strip().lower()
        acc["broker"] = b_id
        preset = BROKER_PRESETS.get(b_id, BROKER_PRESETS["other"])
        if not str(body.get("broker_label") or "").strip():
            acc["broker_label"] = str(preset["label"])
    if "broker_label" in body and str(body["broker_label"] or "").strip():
        acc["broker_label"] = str(body["broker_label"]).strip()
    if "enabled" in body:
        acc["enabled"] = bool(body["enabled"])
    if "payload" in body and body["payload"] is not None:
        acc["request"]["payload"] = body["payload"]
    if "warmup_url" in body:
        acc.setdefault("warmup", {})["warmup_url"] = str(body["warmup_url"] or "").strip()

    if "timing" in body and isinstance(body["timing"], dict):
        t = body["timing"]
        acc_t = acc.setdefault("timing", {})
        if "oms_queue_lead_ms" in t:
            val = t["oms_queue_lead_ms"]
            if val in (None, ""):
                acc_t["oms_queue_lead_ms"] = None
            else:
                ql = float(val)
                if ql < 0 or ql > 5000:
                    raise ValueError("جبران صف کارگزاری باید بین 0 تا 5000 میلی‌ثانیه باشد.")
                acc_t["oms_queue_lead_ms"] = ql
        if "stagger_offset_ms" in t:
            st = float(t["stagger_offset_ms"] or 0.0)
            if st < -2000 or st > 5000:
                raise ValueError("تاخیر پلکانی (stagger) باید بین -2000 تا 5000 میلی‌ثانیه باشد.")
            acc_t["stagger_offset_ms"] = st
        if "http_date_sync" in t:
            v = t["http_date_sync"]
            acc_t["http_date_sync"] = None if v in (None, "", "inherit") else bool(v)
        if "dynamic_rtt_compensation" in t:
            v = t["dynamic_rtt_compensation"]
            acc_t["dynamic_rtt_compensation"] = None if v in (None, "", "inherit") else bool(v)

    if "burst" in body and isinstance(body["burst"], dict):
        b = body["burst"]
        acc_b = acc.setdefault("burst", {})
        if "burst_count" in b:
            v = b["burst_count"]
            acc_b["burst_count"] = None if v in (None, "") else max(1, min(30, int(v)))
        if "min_gap_ms" in b:
            v = b["min_gap_ms"]
            acc_b["min_gap_ms"] = None if v in (None, "") else max(0.0, float(v))
        if "max_gap_ms" in b:
            v = b["max_gap_ms"]
            acc_b["max_gap_ms"] = None if v in (None, "") else max(0.0, float(v))
        if "stop_on_success" in b:
            v = b["stop_on_success"]
            acc_b["stop_on_success"] = None if v in (None, "", "inherit") else bool(v)

    norm = normalize_account(acc, index=idx + 1)
    accounts[idx] = norm
    sync_legacy_request_from_accounts(config)
    save_config(config, DEFAULT_CONFIG_PATH)
    return norm, config


def _toggle_accounts_from_ui(body: dict[str, Any]) -> dict[str, Any]:
    config = load_config(DEFAULT_CONFIG_PATH)
    accounts = config.get("accounts") or []
    enabled = bool(body.get("enabled", True))
    if body.get("all"):
        for a in accounts:
            a["enabled"] = enabled
    elif body.get("broker"):
        b = str(body["broker"]).strip().lower()
        for a in accounts:
            if a.get("broker") == b:
                a["enabled"] = enabled
    elif body.get("id"):
        target_id = str(body["id"]).strip()
        match = next((a for a in accounts if a.get("id") == target_id), None)
        if match is None:
            raise ValueError("اکانت مورد نظر پیدا نشد.")
        match["enabled"] = enabled
    else:
        raise ValueError("پارامتر id یا broker یا all ارسال نشده است.")
    sync_legacy_request_from_accounts(config)
    save_config(config, DEFAULT_CONFIG_PATH)
    return config


def _duplicate_account_from_ui(acc_id: str) -> tuple[dict[str, Any], dict[str, Any]]:
    config = load_config(DEFAULT_CONFIG_PATH)
    accounts = config.get("accounts") or []
    orig = next((a for a in accounts if a.get("id") == acc_id), None)
    if orig is None:
        raise ValueError("اکانت مورد نظر پیدا نشد.")
    dup = copy.deepcopy(orig)
    dup["id"] = generate_account_id()
    dup["name"] = f"{orig['name']} (کپی)"
    dup["enabled"] = True
    accounts.append(dup)
    save_config(config, DEFAULT_CONFIG_PATH)
    return dup, config


def _delete_account_from_ui(acc_id: str) -> dict[str, Any]:
    config = load_config(DEFAULT_CONFIG_PATH)
    accounts = config.get("accounts") or []
    new_list = [a for a in accounts if a.get("id") != acc_id]
    if len(new_list) == len(accounts):
        raise ValueError("اکانت مورد نظر پیدا نشد.")
    config["accounts"] = new_list
    if new_list:
        sync_legacy_request_from_accounts(config)
    save_config(config, DEFAULT_CONFIG_PATH)
    return config


class OMSRequestHandler(BaseHTTPRequestHandler):
    server_version = "OMSSchedulerUI/1.0"

    def log_message(self, format: str, *args: Any) -> None:
        # Keep console quiet unless explicitly debugging
        return

    def _send_json(self, status: int, data: dict[str, Any]) -> None:
        raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _send_html(self, path: Path) -> None:
        if not path.exists():
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "UI file not found."})
            return
        raw = path.read_bytes()
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(raw)

    def _read_json_body(self) -> dict[str, Any]:
        length_hdr = self.headers.get("Content-Length", "0").strip()
        try:
            length = int(length_hdr)
        except ValueError as exc:
            raise ValueError("Invalid Content-Length header.") from exc
        if length < 0 or length > MAX_BODY_BYTES:
            raise ValueError("اندازه بدنه درخواست بیش از حد مجاز است.")
        if length == 0:
            return {}
        raw = self.rfile.read(length).decode("utf-8")
        parsed = json.loads(raw)
        if not isinstance(parsed, dict):
            raise ValueError("بدنه JSON باید یک شیء (object) باشد.")
        return parsed

    def _send_static_font(self, filename: str) -> None:
        safe_name = Path(filename).name
        font_path = UI_DIR / "fonts" / safe_name
        if not font_path.exists() or not font_path.is_file():
            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "Font not found."})
            return
        raw = font_path.read_bytes()
        content_type = "font/woff2" if safe_name.endswith(".woff2") else "application/octet-stream"
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "public, max-age=86400")
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        try:
            if path in ("/", "/index.html"):
                self._send_html(INDEX_HTML_PATH)
                return

            if path.startswith("/fonts/"):
                self._send_static_font(path[len("/fonts/"):])
                return

            if path == "/api/state":
                config = _load_config_cached(DEFAULT_CONFIG_PATH)
                ntp_cache = MANAGER.get_ntp_cache()
                offset_sec = float(ntp_cache["median_offset_sec"]) if ntp_cache else 0.0
                now_epoch = time.time()
                sanitized_accounts = _sanitize_accounts_for_ui(
                    config, now_epoch=now_epoch, ntp_offset_sec=offset_sec
                )
                enabled_accounts = [a for a in sanitized_accounts if a["enabled"]]
                is_ph = (
                    all(a["is_placeholder"] for a in sanitized_accounts)
                    if sanitized_accounts
                    else _is_placeholder_config(config)
                )
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "config": _sanitize_config_for_ui(config),
                        "accounts": sanitized_accounts,
                        "enabled_count": len(enabled_accounts),
                        "broker_presets": list(BROKER_PRESETS.values()),
                        "is_placeholder": is_ph,
                        "server_time_epoch": now_epoch,
                        "ntp_offset_sec": offset_sec,
                        "ntp_cache": ntp_cache,
                        "jwt_status": _inspect_jwt_expiry(
                            config, now_epoch=now_epoch, ntp_offset_sec=offset_sec
                        ),
                        "job": MANAGER.get_job_snapshot(),
                    },
                )
                return

            if path == "/api/logs":
                config = load_config(DEFAULT_CONFIG_PATH)
                log_dir = resolve_log_dir(config)
                files = list_log_files(log_dir)
                items = []
                for p in files[:30]:
                    st = p.stat()
                    items.append(
                        {
                            "name": p.name,
                            "size_bytes": st.st_size,
                            "modified_iso": datetime.fromtimestamp(st.st_mtime).strftime(
                                "%Y-%m-%d %H:%M:%S"
                            ),
                        }
                    )
                self._send_json(HTTPStatus.OK, {"ok": True, "logs": items})
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "مسیر پیدا نشد."})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        try:
            body = self._read_json_body()

            if path == "/api/import-curl":
                raw_curl = str(body.get("raw_curl", "")).strip()
                if not raw_curl:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"ok": False, "error": "متن دستور cURL خالی است."},
                    )
                    return

                parsed, config = import_curl_to_config(raw_curl, DEFAULT_CONFIG_PATH)
                if "warmup_url" in body and body["warmup_url"] is not None:
                    warmup_url = str(body["warmup_url"]).strip()
                    if warmup_url:
                        config = set_warmup_url(warmup_url, DEFAULT_CONFIG_PATH)

                has_auth = any(k.lower() == "authorization" for k in parsed.headers)
                has_cookie = any(k.lower() == "cookie" for k in parsed.headers)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "parsed": {
                            "detected_format": parsed.detected_format,
                            "method": parsed.method,
                            "order_url": parsed.order_url,
                            "headers_count": len(parsed.headers),
                            "has_authorization": has_auth,
                            "has_cookie": has_cookie,
                            "payload_type": type(parsed.payload).__name__,
                        },
                        "config": _sanitize_config_for_ui(config),
                        "is_placeholder": _is_placeholder_config(config),
                    },
                )
                return

            if path == "/api/config":
                config = _update_config_from_ui(body)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "config": _sanitize_config_for_ui(config),
                        "is_placeholder": _is_placeholder_config(config),
                    },
                )
                return

            if path == "/api/accounts":
                acc, config = _create_account_from_ui(body)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "account_id": acc["id"],
                        "accounts": _sanitize_accounts_for_ui(config),
                        "config": _sanitize_config_for_ui(config),
                    },
                )
                return

            if path == "/api/accounts/update":
                acc, config = _update_account_from_ui(body)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "account_id": acc["id"],
                        "accounts": _sanitize_accounts_for_ui(config),
                        "config": _sanitize_config_for_ui(config),
                    },
                )
                return

            if path == "/api/accounts/toggle":
                config = _toggle_accounts_from_ui(body)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "accounts": _sanitize_accounts_for_ui(config),
                    },
                )
                return

            if path == "/api/accounts/duplicate":
                acc_id = str(body.get("id") or "").strip()
                if not acc_id:
                    raise ValueError("شناسه اکانت ارسال نشده است.")
                dup, config = _duplicate_account_from_ui(acc_id)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "account_id": dup["id"],
                        "accounts": _sanitize_accounts_for_ui(config),
                    },
                )
                return

            if path == "/api/accounts/delete":
                acc_id = str(body.get("id") or "").strip()
                if not acc_id:
                    raise ValueError("شناسه اکانت ارسال نشده است.")
                config = _delete_account_from_ui(acc_id)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "accounts": _sanitize_accounts_for_ui(config),
                        "config": _sanitize_config_for_ui(config),
                    },
                )
                return

            if path == "/api/benchmark":
                probe_url = body.get("probe_url")
                account_id = body.get("account_id")
                include_http_date = bool(body.get("include_http_date", True))
                result = _run_network_benchmark(
                    str(probe_url) if probe_url is not None else None,
                    account_id=str(account_id) if account_id else None,
                    include_http_date=include_http_date,
                )
                self._send_json(HTTPStatus.OK, {"ok": True, **result})
                return

            if path == "/api/run/mock":
                open_in_sec = float(body.get("open_in_sec", 5.0))
                rate_limit_ms = float(body.get("rate_limit_ms", 350.0))
                open_in_sec = max(2.5, min(30.0, open_in_sec))
                req_ids = body.get("account_ids")
                account_ids = [str(x) for x in req_ids] if isinstance(req_ids, list) else None
                job = MANAGER.start_job(
                    "mock",
                    open_in_sec=open_in_sec,
                    rate_limit_ms=rate_limit_ms,
                    account_ids=account_ids,
                )
                self._send_json(HTTPStatus.OK, {"ok": True, "job": job})
                return

            if path == "/api/run/live":
                config = load_config(DEFAULT_CONFIG_PATH)
                accounts = config.get("accounts") or []
                req_ids = body.get("account_ids")
                account_ids = [str(x) for x in req_ids] if isinstance(req_ids, list) else None
                if accounts:
                    selected = get_selected_accounts(config, account_ids=account_ids)
                    if not selected:
                        self._send_json(
                            HTTPStatus.BAD_REQUEST,
                            {
                                "ok": False,
                                "error": "حداقل یک اکانت را برای ثبت سفارش سرخطی تیک بزنید.",
                            },
                        )
                        return
                    for acc in selected:
                        if is_placeholder_request(acc.get("request")):
                            self._send_json(
                                HTTPStatus.BAD_REQUEST,
                                {
                                    "ok": False,
                                    "error": f"اکانت «{acc.get('name')}» هنوز دستور cURL واقعی ندارد.",
                                },
                            )
                            return
                    job = MANAGER.start_job("live", account_ids=[a["id"] for a in selected])
                else:
                    if _is_placeholder_config(config):
                        self._send_json(
                            HTTPStatus.BAD_REQUEST,
                            {
                                "ok": False,
                                "error": (
                                    "هنوز دستور cURL واقعی کارگزاری وارد نشده است "
                                    "(تنظیمات فعلی مقادیر نمونه هستند)."
                                ),
                            },
                        )
                        return
                    job = MANAGER.start_job("live")
                self._send_json(HTTPStatus.OK, {"ok": True, "job": job})
                return

            if path == "/api/run/cancel":
                job = MANAGER.cancel_job()
                self._send_json(HTTPStatus.OK, {"ok": True, "job": job})
                return

            if path == "/api/calibrate":
                config = load_config(DEFAULT_CONFIG_PATH)
                log_dir = resolve_log_dir(config)
                files = list_log_files(log_dir)
                if not files:
                    self._send_json(
                        HTTPStatus.NOT_FOUND,
                        {"ok": False, "error": "هیچ فایل لاگی در پوشه logs یافت نشد."},
                    )
                    return

                requested_name = str(body.get("log_file") or "").strip()
                if requested_name:
                    target_path = next((p for p in files if p.name == requested_name), None)
                    if target_path is None:
                        self._send_json(
                            HTTPStatus.NOT_FOUND,
                            {"ok": False, "error": f"فایل لاگ '{requested_name}' پیدا نشد."},
                        )
                        return
                else:
                    target_path = files[0]

                nominal_open = str(body.get("nominal_open_time") or "").strip() or None
                te_raw = body.get("too_early_index")
                acc_raw = body.get("accepted_index")
                te_idx = int(te_raw) if te_raw not in (None, "") else None
                acc_idx = int(acc_raw) if acc_raw not in (None, "") else None

                cal = analyze_log_file(
                    target_path,
                    config=config,
                    too_early_index=te_idx,
                    accepted_index=acc_idx,
                    nominal_open_time=nominal_open,
                )
                self._send_json(
                    HTTPStatus.OK,
                    {"ok": True, "calibration": serialize_calibration(cal)},
                )
                return

            if path == "/api/calibrate/apply":
                target_time = str(body.get("target_time") or "").strip()
                if not target_time:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST,
                        {"ok": False, "error": "ساعت هدف پیشنهادی ارسال نشده است."},
                    )
                    return
                parse_target_time(target_time)
                config = apply_calibrated_target(target_time, DEFAULT_CONFIG_PATH)
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "ok": True,
                        "config": _sanitize_config_for_ui(config),
                        "target_time": target_time,
                    },
                )
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"ok": False, "error": "مسیر پیدا نشد."})
        except (ValueError, RuntimeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"ok": False, "error": str(exc)})


def _find_available_port(host: str, preferred_port: int) -> int:
    for port in range(preferred_port, preferred_port + 25):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind((host, port))
                return port
            except OSError:
                continue
    raise OSError(f"No free TCP port found starting from {preferred_port}")


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8")
            except Exception:
                pass

    parser = argparse.ArgumentParser(description="Precision OMS Scheduler Local Web UI")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8765, help="Preferred port (default: 8765)")
    parser.add_argument(
        "--no-browser",
        action="store_true",
        help="Do not automatically open the web browser",
    )
    args = parser.parse_args()

    load_config(DEFAULT_CONFIG_PATH)
    port = _find_available_port(args.host, args.port)
    url = f"http://{args.host}:{port}"

    httpd = ThreadingHTTPServer((args.host, port), OMSRequestHandler)
    httpd.daemon_threads = True

    print(f"============================================================")
    print(f"  Precision OMS Scheduler - Web Dashboard")
    print(f"  URL: {url}")
    print(f"  برای توقف برنامه این پنجره را ببندید یا Ctrl+C بزنید.")
    print(f"============================================================")

    if not args.no_browser:
        threading.Timer(0.6, lambda: webbrowser.open(url)).start()

    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nدر حال بستن سرور...")
    finally:
        MANAGER.cancel_job()
        httpd.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
