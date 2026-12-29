from __future__ import annotations

import copy
import json
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

PROJECT_ROOT = Path(__file__).resolve().parent
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config.json"
EXAMPLE_CONFIG_PATH = PROJECT_ROOT / "config.example.json"

BROKER_PRESETS: dict[str, dict[str, Any]] = {
    "mofid": {
        "id": "mofid",
        "label": "مفید (ایزی‌تریدر)",
        "color": "#3b82f6",
        "host_patterns": ["easytrader.ir", "emofid.com", "mofidonline.com", "mofid.io"],
        "default_oms_queue_lead_ms": 550.0,
        "default_min_gap_ms": 320.0,
        "default_max_gap_ms": 350.0,
        "default_http_date_sync": False,
        "default_warmup_url": "",
    },
    "farabi": {
        "id": "farabi",
        "label": "فارابی (فارابیکسو)",
        "color": "#10b981",
        "host_patterns": ["farabixo.com", "irfarabi.com", "farabi"],
        "default_oms_queue_lead_ms": 100.0,
        "default_min_gap_ms": 320.0,
        "default_max_gap_ms": 350.0,
        "default_http_date_sync": True,
        "default_warmup_url": "https://gateway.farabixo.com/",
    },
    "agah": {
        "id": "agah",
        "label": "آگاه (آسا)",
        "color": "#f59e0b",
        "host_patterns": ["agah.com", "asatrader", "agah"],
        "default_oms_queue_lead_ms": 150.0,
        "default_min_gap_ms": 320.0,
        "default_max_gap_ms": 360.0,
        "default_http_date_sync": True,
        "default_warmup_url": "",
    },
    "exir": {
        "id": "exir",
        "label": "اکسیر / تدبیر",
        "color": "#8b5cf6",
        "host_patterns": ["exir", "tadbirrlc", "irbrokersite", "etadbir"],
        "default_oms_queue_lead_ms": 120.0,
        "default_min_gap_ms": 320.0,
        "default_max_gap_ms": 360.0,
        "default_http_date_sync": True,
        "default_warmup_url": "",
    },
    "charisma": {
        "id": "charisma",
        "label": "کاریزما",
        "color": "#ec4899",
        "host_patterns": ["charisma"],
        "default_oms_queue_lead_ms": 120.0,
        "default_min_gap_ms": 320.0,
        "default_max_gap_ms": 360.0,
        "default_http_date_sync": True,
        "default_warmup_url": "",
    },
    "mobin": {
        "id": "mobin",
        "label": "مبین سرمایه",
        "color": "#06b6d4",
        "host_patterns": ["mobinsb", "mobin"],
        "default_oms_queue_lead_ms": 120.0,
        "default_min_gap_ms": 320.0,
        "default_max_gap_ms": 360.0,
        "default_http_date_sync": True,
        "default_warmup_url": "",
    },
    "other": {
        "id": "other",
        "label": "سایر کارگزاری‌ها",
        "color": "#64748b",
        "host_patterns": [],
        "default_oms_queue_lead_ms": 0.0,
        "default_min_gap_ms": 320.0,
        "default_max_gap_ms": 360.0,
        "default_http_date_sync": True,
        "default_warmup_url": "",
    },
}

DEFAULT_CONFIG: dict[str, Any] = {
    "request": {
        "order_url": "https://api.example-broker.local/v1/orders",
        "method": "POST",
        "headers": {
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Authorization": "Bearer YOUR_ACCESS_TOKEN_HERE",
            "Cookie": "session_id=YOUR_SESSION_COOKIE_HERE",
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0.0.0 Safari/537.36"
            ),
        },
        "payload": {
            "isin": "IRO1FOLD0001",
            "price": 12500,
            "quantity": 1000,
            "side": "buy",
        },
    },
    "warmup": {
        "warmup_url": "https://api.example-broker.local/v1/user/balance",
        "warmup_lead_sec": 15.0,
        "keepalive_interval_sec": 5.0,
        "final_heartbeat_lead_sec": 1.5,
    },
    "timing": {
        "target_time": "08:44:59.950",
        "ntp_servers": [
            "ir.pool.ntp.org",
            "ntp.day.ir",
            "pool.ntp.org",
            "time.google.com",
            "time.cloudflare.com",
        ],
        "ntp_timeout_sec": 2.0,
        "ntp_samples_per_server": 5,
        "spin_window_ms": 120.0,
        "rtt_probe_count": 5,
        "dynamic_rtt_compensation": False,
        "max_rtt_shift_ms": 250.0,
        "oms_queue_lead_ms": 0.0,
        "http_date_sync": False,
        "http_date_max_offset_ms": 1500.0,
    },
    "burst": {
        "burst_count": 4,
        "min_gap_ms": 360.0,
        "max_gap_ms": 420.0,
        "dispatch_mode": "paced",
        "connection_pool_size": 2,
        "stop_on_success": True,
    },
    "client": {
        "backend": "curl_cffi",
        "impersonate": "chrome",
        "timeout_sec": 10.0,
        "verify_tls": True,
        "trust_env": False,
        "force_ipv4": True,
        "tcp_nodelay": True,
        "preconfigure_handle": True,
    },
    "calibration": {
        "too_early_keywords": [
            "خارج از ساعت",
            "outside",
            "pre-open",
            "not open",
            "قبل از شروع",
            "بسته",
            "زمان ارسال",
            "پیش گشایش",
            "مجاز به ارسال",
            "هسته معاملات",
            "محدوده زمانی",
            "وضعیت گروه",
            "اجازه ارسال",
            "20019",
        ],
        "rate_limit_keywords": [
            "rate limit",
            "too many",
            "محدودیت",
            "فاصله زمانی",
            "فاصله کمتر",
            "13021",
            "orderinterval",
        ],
        "safety_buffer_ms": 15.0,
    },
    "logging": {
        "log_dir": "logs",
    },
    "accounts": [],
}


def detect_broker_from_url(url: str) -> tuple[str, str]:
    """Detects broker id and Persian display label from an order/API URL."""
    host = (urlparse(str(url or "")).netloc or str(url or "")).lower()
    for broker_id, preset in BROKER_PRESETS.items():
        if broker_id == "other":
            continue
        for pat in preset["host_patterns"]:
            if pat in host:
                return broker_id, str(preset["label"])
    return "other", host or str(BROKER_PRESETS["other"]["label"])


def is_placeholder_request(req: dict[str, Any] | None) -> bool:
    if not isinstance(req, dict):
        return True
    url = str(req.get("order_url", "")).strip().lower()
    headers = req.get("headers", {}) or {}
    if "example-broker.local" in url or not url.startswith(("http://", "https://")):
        return True
    for val in headers.values():
        s = str(val)
        if "YOUR_ACCESS_TOKEN_HERE" in s or "YOUR_SESSION_COOKIE_HERE" in s:
            return True
    return False


def generate_account_id() -> str:
    return f"acc_{uuid.uuid4().hex[:8]}"


def normalize_account(raw: dict[str, Any], index: int = 1) -> dict[str, Any]:
    req_raw = raw.get("request") if isinstance(raw.get("request"), dict) else {}
    order_url = str(req_raw.get("order_url", "")).strip()
    detected_broker, detected_label = detect_broker_from_url(order_url)

    broker = str(raw.get("broker") or "").strip().lower()
    if not broker or broker == "auto":
        broker = detected_broker
    preset = BROKER_PRESETS.get(broker, BROKER_PRESETS["other"])

    broker_label = str(raw.get("broker_label") or "").strip()
    if not broker_label:
        broker_label = detected_label if broker == "other" and order_url else str(preset["label"])

    acc_id = str(raw.get("id") or "").strip() or generate_account_id()
    name = str(raw.get("name") or "").strip() or f"{broker_label} #{index}"

    warmup_raw = raw.get("warmup") if isinstance(raw.get("warmup"), dict) else {}
    timing_raw = raw.get("timing") if isinstance(raw.get("timing"), dict) else {}
    burst_raw = raw.get("burst") if isinstance(raw.get("burst"), dict) else {}

    def _opt_float(val: Any) -> float | None:
        if val is None or val == "":
            return None
        return float(val)

    def _opt_int(val: Any) -> int | None:
        if val is None or val == "":
            return None
        return int(val)

    def _opt_bool(val: Any) -> bool | None:
        if val is None or val == "":
            return None
        if isinstance(val, bool):
            return val
        s = str(val).strip().lower()
        if s in ("true", "1", "yes", "on"):
            return True
        if s in ("false", "0", "no", "off"):
            return False
        return None

    return {
        "id": acc_id,
        "name": name,
        "broker": broker,
        "broker_label": broker_label,
        "enabled": bool(raw.get("enabled", True)),
        "request": {
            "order_url": order_url,
            "method": str(req_raw.get("method", "POST")).strip().upper() or "POST",
            "headers": copy.deepcopy(req_raw.get("headers") or {}),
            "payload": copy.deepcopy(req_raw.get("payload") if "payload" in req_raw else {}),
        },
        "warmup": {
            "warmup_url": str(warmup_raw.get("warmup_url") or "").strip(),
        },
        "timing": {
            "oms_queue_lead_ms": _opt_float(timing_raw.get("oms_queue_lead_ms")),
            "stagger_offset_ms": float(timing_raw.get("stagger_offset_ms") or 0.0),
            "http_date_sync": _opt_bool(timing_raw.get("http_date_sync")),
            "dynamic_rtt_compensation": _opt_bool(timing_raw.get("dynamic_rtt_compensation")),
        },
        "burst": {
            "burst_count": _opt_int(burst_raw.get("burst_count")),
            "min_gap_ms": _opt_float(burst_raw.get("min_gap_ms")),
            "max_gap_ms": _opt_float(burst_raw.get("max_gap_ms")),
            "stop_on_success": _opt_bool(burst_raw.get("stop_on_success")),
        },
    }


def ensure_accounts_migrated(config: dict[str, Any]) -> bool:
    """Ensures config['accounts'] is normalized and migrates legacy single request if needed.

    Returns True if config was modified.
    """
    changed = False
    raw_accounts = config.get("accounts")
    if not isinstance(raw_accounts, list):
        raw_accounts = []
        config["accounts"] = raw_accounts
        changed = True

    if len(raw_accounts) == 0 and not is_placeholder_request(config.get("request")):
        req = copy.deepcopy(config["request"])
        broker_id, broker_label = detect_broker_from_url(req.get("order_url", ""))
        migrated = normalize_account(
            {
                "id": generate_account_id(),
                "name": f"{broker_label} - اکانت ۱",
                "broker": broker_id,
                "broker_label": broker_label,
                "enabled": True,
                "request": req,
                "warmup": {
                    "warmup_url": str((config.get("warmup") or {}).get("warmup_url") or "").strip(),
                },
                "timing": {
                    "oms_queue_lead_ms": float(
                        (config.get("timing") or {}).get("oms_queue_lead_ms") or 0.0
                    ),
                    "stagger_offset_ms": 0.0,
                    "http_date_sync": None,
                    "dynamic_rtt_compensation": None,
                },
                "burst": {},
            },
            index=1,
        )
        config["accounts"] = [migrated]
        return True

    normalized_list: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    for idx, item in enumerate(raw_accounts, start=1):
        if not isinstance(item, dict):
            changed = True
            continue
        norm = normalize_account(item, index=idx)
        if norm["id"] in seen_ids:
            norm["id"] = generate_account_id()
            changed = True
        seen_ids.add(norm["id"])
        if norm != item:
            changed = True
        normalized_list.append(norm)
    config["accounts"] = normalized_list
    return changed


def sync_legacy_request_from_accounts(config: dict[str, Any]) -> None:
    """Mirrors the primary (first enabled, else first) account into top-level request/warmup."""
    accounts = config.get("accounts") or []
    if not accounts:
        return
    primary = next((a for a in accounts if a.get("enabled")), accounts[0])
    config["request"] = copy.deepcopy(primary["request"])
    acc_warmup = str((primary.get("warmup") or {}).get("warmup_url") or "").strip()
    if acc_warmup:
        config.setdefault("warmup", {})["warmup_url"] = acc_warmup


def build_account_execution_config(
    global_config: dict[str, Any],
    account: dict[str, Any],
) -> dict[str, Any]:
    """Builds a standalone execution config by layering an account's settings over global_config."""
    cfg = copy.deepcopy(global_config)
    cfg.pop("accounts", None)
    cfg["request"] = copy.deepcopy(account["request"])

    acc_warmup = account.get("warmup") or {}
    acc_warmup_url = str(acc_warmup.get("warmup_url") or "").strip()
    if acc_warmup_url:
        cfg["warmup"]["warmup_url"] = acc_warmup_url
    else:
        existing_warmup = str(cfg.get("warmup", {}).get("warmup_url") or "").strip()
        if existing_warmup:
            if (
                urlparse(existing_warmup).netloc.lower()
                != urlparse(str(cfg["request"].get("order_url", ""))).netloc.lower()
            ):
                cfg["warmup"]["warmup_url"] = ""

    acc_timing = account.get("timing") or {}
    if acc_timing.get("oms_queue_lead_ms") is not None:
        cfg["timing"]["oms_queue_lead_ms"] = float(acc_timing["oms_queue_lead_ms"])
    cfg["timing"]["stagger_offset_ms"] = float(acc_timing.get("stagger_offset_ms") or 0.0)
    if acc_timing.get("http_date_sync") is not None:
        cfg["timing"]["http_date_sync"] = bool(acc_timing["http_date_sync"])
    if acc_timing.get("dynamic_rtt_compensation") is not None:
        cfg["timing"]["dynamic_rtt_compensation"] = bool(acc_timing["dynamic_rtt_compensation"])

    acc_burst = account.get("burst") or {}
    if acc_burst.get("burst_count") is not None:
        cfg["burst"]["burst_count"] = int(acc_burst["burst_count"])
    if acc_burst.get("min_gap_ms") is not None:
        cfg["burst"]["min_gap_ms"] = float(acc_burst["min_gap_ms"])
    if acc_burst.get("max_gap_ms") is not None:
        cfg["burst"]["max_gap_ms"] = float(acc_burst["max_gap_ms"])
    if cfg["burst"]["max_gap_ms"] < cfg["burst"]["min_gap_ms"]:
        cfg["burst"]["max_gap_ms"] = cfg["burst"]["min_gap_ms"]
    if acc_burst.get("stop_on_success") is not None:
        cfg["burst"]["stop_on_success"] = bool(acc_burst["stop_on_success"])

    return cfg


def get_selected_accounts(
    config: dict[str, Any],
    account_ids: list[str] | None = None,
) -> list[dict[str, Any]]:
    accounts = config.get("accounts") or []
    if account_ids is not None:
        wanted = set(account_ids)
        return [a for a in accounts if a.get("id") in wanted]
    return [a for a in accounts if a.get("enabled", True)]


def _deep_merge(base: dict[str, Any], override: dict[str, Any]) -> dict[str, Any]:
    merged = copy.deepcopy(base)
    for key, value in override.items():
        if key in merged and isinstance(merged[key], dict) and isinstance(value, dict):
            if key in ("headers", "payload"):
                merged[key] = copy.deepcopy(value)
            else:
                merged[key] = _deep_merge(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged


def load_config(path: Path | str = DEFAULT_CONFIG_PATH) -> dict[str, Any]:
    cfg_path = Path(path)
    if not cfg_path.exists():
        if EXAMPLE_CONFIG_PATH.exists():
            raw = json.loads(EXAMPLE_CONFIG_PATH.read_text(encoding="utf-8"))
            merged = _deep_merge(DEFAULT_CONFIG, raw)
        else:
            merged = copy.deepcopy(DEFAULT_CONFIG)
        ensure_accounts_migrated(merged)
        save_config(merged, cfg_path)
        return merged

    raw = json.loads(cfg_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Invalid configuration format in {cfg_path}")
    merged = _deep_merge(DEFAULT_CONFIG, raw)
    ensure_accounts_migrated(merged)
    return merged


def save_config(config: dict[str, Any], path: Path | str = DEFAULT_CONFIG_PATH) -> Path:
    cfg_path = Path(path)
    cfg_path.parent.mkdir(parents=True, exist_ok=True)
    cfg_path.write_text(
        json.dumps(config, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    return cfg_path
