from __future__ import annotations

import ipaddress
import json
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, nullcontext
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlparse

from rich.console import Console
from rich.table import Table

from calibrator import is_order_accepted
from clock_sync import (
    HTTPServerClockResult,
    HighPriorityExecution,
    HighResolutionTimer,
    NTPSyncResult,
    PauseGC,
    PreventSystemSleep,
    derive_base_url,
    elevate_current_thread_priority,
    format_epoch_hms,
    format_epoch_iso,
    parse_target_time,
    precise_wait_perf,
    precise_wait_until,
    probe_http_server_clock,
    sync_ntp_offset,
)
from config_manager import PROJECT_ROOT, build_account_execution_config

try:
    from curl_cffi import CurlInfo, CurlOpt
    from curl_cffi import requests as curl_requests
    from curl_cffi.requests.utils import set_curl_options as _curl_set_options
except ImportError:
    curl_requests = None
    CurlOpt = None
    CurlInfo = None
    _curl_set_options = None

try:
    import httpx
except ImportError:
    httpx = None

_CURL_TELEMETRY_INFOS: list[Any] = (
    [
        CurlInfo.NAMELOOKUP_TIME_T,
        CurlInfo.CONNECT_TIME_T,
        CurlInfo.APPCONNECT_TIME_T,
        CurlInfo.PRETRANSFER_TIME_T,
        CurlInfo.STARTTRANSFER_TIME_T,
        CurlInfo.TOTAL_TIME_T,
        CurlInfo.NUM_CONNECTS,
        CurlInfo.HTTP_VERSION,
    ]
    if CurlInfo is not None
    else []
)

_HTTP_VERSION_MAP: dict[int, str] = {
    1: "1.0",
    2: "1.1",
    3: "2",
    4: "2",
    5: "2",
    30: "3",
    31: "3",
}


def _is_ipv6_literal(url: str | None) -> bool:
    if not url:
        return False
    host = urlparse(url).hostname
    if not host:
        return False
    try:
        return ipaddress.ip_address(host).version == 6
    except ValueError:
        return False


def _extract_curl_telemetry(info_getter: Callable[[Any], Any]) -> dict[str, Any]:
    if CurlInfo is None:
        return {}
    try:
        dns_us = info_getter(CurlInfo.NAMELOOKUP_TIME_T)
        conn_us = info_getter(CurlInfo.CONNECT_TIME_T)
        app_us = info_getter(CurlInfo.APPCONNECT_TIME_T)
        pre_us = info_getter(CurlInfo.PRETRANSFER_TIME_T)
        ttfb_us = info_getter(CurlInfo.STARTTRANSFER_TIME_T)
        tot_us = info_getter(CurlInfo.TOTAL_TIME_T)
        num_conns = info_getter(CurlInfo.NUM_CONNECTS)
        http_ver = info_getter(CurlInfo.HTTP_VERSION)

        dns_ms = float(dns_us) / 1000.0 if dns_us is not None else None
        connect_ms = float(conn_us) / 1000.0 if conn_us is not None else None
        tls_ms: float | None = None
        if app_us is not None and conn_us is not None:
            tls_ms = max(0.0, (float(app_us) - float(conn_us)) / 1000.0)
        pretransfer_ms = float(pre_us) / 1000.0 if pre_us is not None else None
        ttfb_ms = float(ttfb_us) / 1000.0 if ttfb_us is not None else None
        total_curl_ms = float(tot_us) / 1000.0 if tot_us is not None else None
        http_ver_str = (
            _HTTP_VERSION_MAP.get(int(http_ver), str(http_ver))
            if http_ver is not None and int(http_ver) > 0
            else None
        )
        return {
            "dns_ms": dns_ms,
            "connect_ms": connect_ms,
            "tls_ms": tls_ms,
            "pretransfer_ms": pretransfer_ms,
            "ttfb_ms": ttfb_ms,
            "total_curl_ms": total_curl_ms,
            "num_connects": int(num_conns) if num_conns is not None else None,
            "http_version": http_ver_str,
        }
    except Exception:
        return {}


@dataclass(slots=True)
class HTTPResponseData:
    status_code: int
    body_text: str
    headers: dict[str, str]
    dns_ms: float | None = None
    connect_ms: float | None = None
    tls_ms: float | None = None
    pretransfer_ms: float | None = None
    ttfb_ms: float | None = None
    total_curl_ms: float | None = None
    num_connects: int | None = None
    http_version: str | None = None


@dataclass(slots=True)
class WarmupResult:
    url: str
    method: str
    status_code: int | None
    rtt_ms: float | None
    connection_id: str | None = None
    connection_reused: bool | None = None
    error: str | None = None
    warm_rtt_ms: float | None = None
    connect_ms: float | None = None
    tls_ms: float | None = None
    heartbeats_count: int = 1
    connection_closed_warning: bool = False


@dataclass(slots=True)
class BurstRecord:
    request_index: int
    scheduled_ntp_epoch: float
    scheduled_ntp_time: str
    actual_sent_ntp_epoch: float
    actual_sent_ntp_time: str
    timing_error_ms: float
    rtt_ms: float
    estimated_arrival_ntp_epoch: float
    estimated_arrival_ntp_time: str
    gap_from_prev_ms: float | None
    status_code: int
    response_body: str
    ntp_offset_ms: float
    warmup_status: int | None
    warmup_rtt_ms: float | None
    backend: str
    connection_id: str | None = None
    connection_reused: bool | None = None
    dns_ms: float | None = None
    connect_ms: float | None = None
    tls_ms: float | None = None
    pretransfer_ms: float | None = None
    ttfb_ms: float | None = None
    num_connects: int | None = None
    http_version: str | None = None
    network_rtt_ms: float | None = None
    server_processing_ms: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_index": self.request_index,
            "scheduled_ntp_time": self.scheduled_ntp_time,
            "scheduled_ntp_epoch": round(self.scheduled_ntp_epoch, 6),
            "actual_sent_ntp_time": self.actual_sent_ntp_time,
            "actual_sent_ntp_epoch": round(self.actual_sent_ntp_epoch, 6),
            "timing_error_ms": round(self.timing_error_ms, 4),
            "rtt_ms": round(self.rtt_ms, 4),
            "estimated_arrival_ntp_time": self.estimated_arrival_ntp_time,
            "estimated_arrival_ntp_epoch": round(self.estimated_arrival_ntp_epoch, 6),
            "gap_from_prev_ms": (
                round(self.gap_from_prev_ms, 4) if self.gap_from_prev_ms is not None else None
            ),
            "status_code": self.status_code,
            "response_body": self.response_body,
            "ntp_offset_ms": round(self.ntp_offset_ms, 4),
            "warmup_status": self.warmup_status,
            "warmup_rtt_ms": (
                round(self.warmup_rtt_ms, 4) if self.warmup_rtt_ms is not None else None
            ),
            "backend": self.backend,
            "connection_id": self.connection_id,
            "connection_reused": self.connection_reused,
            "dns_ms": round(self.dns_ms, 4) if self.dns_ms is not None else None,
            "connect_ms": round(self.connect_ms, 4) if self.connect_ms is not None else None,
            "tls_ms": round(self.tls_ms, 4) if self.tls_ms is not None else None,
            "pretransfer_ms": (
                round(self.pretransfer_ms, 4) if self.pretransfer_ms is not None else None
            ),
            "ttfb_ms": round(self.ttfb_ms, 4) if self.ttfb_ms is not None else None,
            "num_connects": self.num_connects,
            "http_version": self.http_version,
            "network_rtt_ms": (
                round(self.network_rtt_ms, 4) if self.network_rtt_ms is not None else None
            ),
            "server_processing_ms": (
                round(self.server_processing_ms, 4)
                if self.server_processing_ms is not None
                else None
            ),
        }


@dataclass(slots=True)
class ExecutionReport:
    backend: str
    target_epoch: float
    target_time_str: str
    ntp_sync: NTPSyncResult | None
    warmup: WarmupResult | None
    records: list[BurstRecord] = field(default_factory=list)
    log_path: Path | None = None
    stopped_early_after_index: int | None = None
    account_id: str | None = None
    account_name: str | None = None
    broker: str | None = None
    broker_label: str | None = None
    http_date_sync: HTTPServerClockResult | None = None
    applied_http_date_shift_ms: float | None = None
    applied_rtt_shift_ms: float | None = None
    oms_queue_lead_ms: float = 0.0
    stagger_offset_ms: float = 0.0
    error: str | None = None


@dataclass(slots=True)
class MultiAccountExecutionReport:
    target_epoch: float
    target_time_str: str
    ntp_sync: NTPSyncResult | None
    reports: list[ExecutionReport] = field(default_factory=list)
    http_date_by_host: dict[str, HTTPServerClockResult] = field(default_factory=dict)


class PersistentHTTPClient:
    """Persistent HTTP session supporting curl_cffi (TLS impersonation) and httpx (HTTP/2)."""

    def __init__(
        self,
        backend: str = "curl_cffi",
        impersonate: str = "chrome",
        timeout_sec: float = 10.0,
        verify_tls: bool = True,
        trust_env: bool = False,
        force_ipv4: bool = True,
        tcp_nodelay: bool = True,
        preconfigure_handle: bool = True,
        target_url: str | None = None,
    ) -> None:
        self.requested_backend = backend.lower().strip()
        self.impersonate = impersonate
        self.timeout_sec = timeout_sec
        self.verify_tls = verify_tls
        self.trust_env = trust_env
        self.force_ipv4 = force_ipv4
        self.tcp_nodelay = tcp_nodelay
        self.preconfigure_handle = preconfigure_handle
        self.target_url = target_url
        self.active_backend = ""
        self._session: Any = None
        self._prepared_state: tuple[Any, Any, Any, Any] | None = None

    def _build_curl_options(self) -> dict[Any, Any]:
        if CurlOpt is None:
            return {}
        opts: dict[Any, Any] = {
            CurlOpt.TCP_KEEPALIVE: 1,
            CurlOpt.TCP_KEEPIDLE: 10,
            CurlOpt.TCP_KEEPINTVL: 5,
            CurlOpt.DNS_CACHE_TIMEOUT: 300,
        }
        if self.tcp_nodelay:
            opts[CurlOpt.TCP_NODELAY] = 1
        if self.force_ipv4 and not _is_ipv6_literal(self.target_url):
            opts[CurlOpt.IPRESOLVE] = 1  # CURL_IPRESOLVE_V4
        return opts

    def _create_curl_session(self) -> Any:
        assert curl_requests is not None
        curl_opts = self._build_curl_options()
        kwargs: dict[str, Any] = {
            "impersonate": self.impersonate,
            "trust_env": self.trust_env,
            "use_thread_local_curl": False,
        }
        if curl_opts:
            kwargs["curl_options"] = curl_opts
        if _CURL_TELEMETRY_INFOS:
            kwargs["curl_infos"] = list(_CURL_TELEMETRY_INFOS)
        try:
            return curl_requests.Session(**kwargs)
        except TypeError:
            return curl_requests.Session(
                impersonate=self.impersonate,
                trust_env=self.trust_env,
            )

    def __enter__(self) -> PersistentHTTPClient:
        if self.requested_backend == "curl_cffi" and curl_requests is not None:
            self._session = self._create_curl_session()
            self.active_backend = "curl_cffi"
        elif httpx is not None:
            self._session = httpx.Client(
                http2=True,
                verify=self.verify_tls,
                timeout=self.timeout_sec,
                trust_env=self.trust_env,
            )
            self.active_backend = "httpx"
        elif curl_requests is not None:
            self._session = self._create_curl_session()
            self.active_backend = "curl_cffi"
        else:
            raise RuntimeError("Neither curl_cffi nor httpx is installed.")
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        self._prepared_state = None
        if self._session is not None:
            try:
                self._session.close()
            finally:
                self._session = None

    @property
    def raw_session(self) -> Any:
        return self._session

    def prepare_request(
        self,
        method: str,
        url: str,
        headers: dict[str, str] | None = None,
        body_bytes: bytes | None = None,
        timeout_sec: float | None = None,
    ) -> bool:
        """Pre-configures libcurl options ahead of trigger time to minimize hot-path overhead."""
        self._prepared_state = None
        if (
            not self.preconfigure_handle
            or self.active_backend != "curl_cffi"
            or self._session is None
            or _curl_set_options is None
        ):
            return False

        timeout = timeout_sec if timeout_sec is not None else self.timeout_sec
        req_headers = headers or {}
        try:
            c = self._session.curl
            req, buffer, header_buffer = _curl_set_options(
                c,
                method=method,
                url=url,
                params_list=[self._session.params, None],
                base_url=self._session.base_url,
                data=body_bytes,
                content=None,
                json=None,
                headers_list=[self._session.headers, req_headers],
                cookies_list=[self._session._cookies, None],
                files=None,
                auth=self._session.auth,
                timeout=timeout,
                allow_redirects=self._session.allow_redirects,
                max_redirects=self._session.max_redirects,
                proxies_list=[self._session.proxies, None],
                proxy=None,
                proxy_auth=self._session.proxy_auth,
                trust_env=self.trust_env,
                verify_list=[self._session.verify, self.verify_tls],
                referer=None,
                accept_encoding="gzip, deflate, br",
                content_callback=None,
                impersonate=self.impersonate,
                ja3=self._session.ja3,
                akamai=self._session.akamai,
                perk=self._session.perk,
                extra_fp=self._session.extra_fp,
                default_headers=self._session.default_headers,
                quote="",
                http_version=self._session.http_version,
                interface=self._session.interface,
                dns=self._session.dns,
                doh_url=self._session.doh_url,
                stream=False,
                max_recv_speed=0,
                multipart=None,
                cert=self._session.cert,
                curl_options=self._session.curl_options,
                stream_writer=None,
            )
            self._prepared_state = (c, req, buffer, header_buffer)
            return True
        except Exception:
            self._prepared_state = None
            try:
                self._session.curl.reset()
            except Exception:
                pass
            return False

    def send_prepared(
        self,
        method: str,
        url: str,
        headers: dict[str, str] | None = None,
        body_bytes: bytes | None = None,
        timeout_sec: float | None = None,
    ) -> HTTPResponseData:
        """Executes a previously prepared libcurl handle, falling back to send() if unavailable."""
        state = self._prepared_state
        self._prepared_state = None
        if state is None or self._session is None:
            return self.send(
                method,
                url,
                headers=headers,
                body_bytes=body_bytes,
                timeout_sec=timeout_sec,
            )

        c, req, buffer, header_buffer = state
        try:
            c.perform()
            telemetry = _extract_curl_telemetry(c.getinfo)
            rsp = self._session._parse_response(c, buffer, header_buffer, "utf-8", False)
            rsp.request = req
            raw_content = rsp.content if rsp.content is not None else b""
            body_text = raw_content.decode("utf-8", errors="replace")
            resp_headers = {str(k).lower(): str(v) for k, v in rsp.headers.items()}
            return HTTPResponseData(
                status_code=int(rsp.status_code),
                body_text=body_text,
                headers=resp_headers,
                **telemetry,
            )
        finally:
            c.reset()

    def send(
        self,
        method: str,
        url: str,
        headers: dict[str, str] | None = None,
        body_bytes: bytes | None = None,
        timeout_sec: float | None = None,
    ) -> HTTPResponseData:
        if self._session is None:
            raise RuntimeError("PersistentHTTPClient must be used inside a context manager.")

        if self._prepared_state is not None:
            c_old = self._prepared_state[0]
            self._prepared_state = None
            try:
                c_old.reset()
            except Exception:
                pass

        timeout = timeout_sec if timeout_sec is not None else self.timeout_sec
        req_headers = headers or {}

        if self.active_backend == "curl_cffi":
            kwargs: dict[str, Any] = {
                "headers": req_headers,
                "timeout": timeout,
                "verify": self.verify_tls,
            }
            if body_bytes is not None:
                kwargs["data"] = body_bytes
            resp = self._session.request(method, url, **kwargs)
            raw_content = resp.content if resp.content is not None else b""
            body_text = raw_content.decode("utf-8", errors="replace")
            resp_headers = {str(k).lower(): str(v) for k, v in resp.headers.items()}
            infos = getattr(resp, "infos", None) or {}
            telemetry = _extract_curl_telemetry(infos.get) if infos else {}
            return HTTPResponseData(
                status_code=int(resp.status_code),
                body_text=body_text,
                headers=resp_headers,
                **telemetry,
            )

        kwargs_hx: dict[str, Any] = {
            "headers": req_headers,
            "timeout": timeout,
        }
        if body_bytes is not None:
            kwargs_hx["content"] = body_bytes
        resp = self._session.request(method, url, **kwargs_hx)
        body_text = resp.content.decode("utf-8", errors="replace")
        resp_headers = {str(k).lower(): str(v) for k, v in resp.headers.items()}
        return HTTPResponseData(
            status_code=int(resp.status_code),
            body_text=body_text,
            headers=resp_headers,
        )


def _prepare_headers_and_body(
    headers: dict[str, str],
    payload: Any,
    method: str,
) -> tuple[dict[str, str], bytes | None]:
    req_headers = dict(headers)
    body_bytes: bytes | None = None

    if method.upper() not in ("GET", "HEAD", "DELETE") and payload is not None:
        if isinstance(payload, (dict, list)):
            body_bytes = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode(
                "utf-8"
            )
            if not any(k.lower() == "content-type" for k in req_headers):
                req_headers["Content-Type"] = "application/json; charset=utf-8"
        elif isinstance(payload, bytes):
            body_bytes = payload
        else:
            body_bytes = str(payload).encode("utf-8")

    return req_headers, body_bytes


def _prepare_warmup_headers(headers: dict[str, str]) -> dict[str, str]:
    return {
        k: v
        for k, v in headers.items()
        if k.lower() not in ("content-type", "content-length")
    }


def _resolve_log_path(log_dir_cfg: str, suffix_tag: str | None = None) -> Path:
    log_dir = Path(log_dir_cfg)
    if not log_dir.is_absolute():
        log_dir = PROJECT_ROOT / log_dir
    log_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    clean_tag = ""
    if suffix_tag:
        safe = "".join(ch if (ch.isalnum() or ch in ("-", "_")) else "_" for ch in suffix_tag)
        safe = safe.strip("_")[:28]
        if safe:
            clean_tag = f"_{safe}"
    candidate = log_dir / f"run_{stamp}{clean_tag}.jsonl"
    suffix = 1
    while candidate.exists():
        candidate = log_dir / f"run_{stamp}{clean_tag}_{suffix}.jsonl"
        suffix += 1
    return candidate


def _write_jsonl_log(records: list[BurstRecord], log_path: Path) -> None:
    lines = [json.dumps(r.to_dict(), ensure_ascii=False) for r in records]
    log_path.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")


def print_execution_summary(report: ExecutionReport, console: Console | None = None) -> None:
    out = console or Console()

    if report.warmup is not None:
        if report.warmup.error:
            out.print(f"[yellow]Warmup warning:[/yellow] {report.warmup.error}")
        else:
            conn_info = (
                f" | conn={report.warmup.connection_id}" if report.warmup.connection_id else ""
            )
            out.print(
                f"[cyan]Warmup:[/cyan] {report.warmup.method} {report.warmup.url} "
                f"-> HTTP {report.warmup.status_code} ({report.warmup.rtt_ms:.2f} ms{conn_info})"
            )

    table = Table(
        title=(
            f"Burst Execution Summary | backend={report.backend} | "
            f"target={report.target_time_str}"
        ),
        show_lines=False,
    )
    table.add_column("#", justify="right", style="cyan")
    table.add_column("Scheduled (NTP)", style="white")
    table.add_column("Sent (NTP)", style="white")
    table.add_column("Err (ms)", justify="right")
    table.add_column("Gap (ms)", justify="right")
    table.add_column("RTT (ms)", justify="right")
    table.add_column("Est. Arrival", style="green")
    table.add_column("HTTP", justify="center")
    table.add_column("Response Preview", max_width=52)

    for rec in report.records:
        err_style = "green" if abs(rec.timing_error_ms) < 2.0 else "yellow"
        http_style = (
            "green"
            if 200 <= rec.status_code < 300
            else ("red" if rec.status_code == 429 or rec.status_code <= 0 else "yellow")
        )
        preview = rec.response_body.replace("\n", " ").strip()
        if len(preview) > 52:
            preview = preview[:49] + "..."

        table.add_row(
            str(rec.request_index),
            format_epoch_hms(rec.scheduled_ntp_epoch),
            format_epoch_hms(rec.actual_sent_ntp_epoch),
            f"[{err_style}]{rec.timing_error_ms:+.3f}[/{err_style}]",
            f"{rec.gap_from_prev_ms:.1f}" if rec.gap_from_prev_ms is not None else "-",
            f"{rec.rtt_ms:.2f}",
            format_epoch_hms(rec.estimated_arrival_ntp_epoch),
            f"[{http_style}]{rec.status_code}[/{http_style}]",
            preview,
        )

    out.print(table)
    if report.log_path is not None:
        out.print(f"[dim]Log saved:[/dim] {report.log_path}")


def _wait_perf_interruptible(
    deadline_perf: float,
    spin_window_ms: float,
    stop_event: threading.Event,
) -> bool:
    """Waits until deadline_perf, returning False early if stop_event is set."""
    spin_window_sec = max(0.005, spin_window_ms / 1000.0)
    while True:
        if stop_event.is_set():
            return False
        remaining = deadline_perf - time.perf_counter()
        if remaining <= spin_window_sec:
            break
        sleep_dur = min(remaining - spin_window_sec, 0.05)
        if sleep_dur > 0.001:
            if stop_event.wait(timeout=sleep_dur):
                return False

    while time.perf_counter() < deadline_perf:
        if stop_event.is_set():
            return False
    return True


class _PacedWorkerSlot:
    """Dedicated pre-warmed worker slot for non-blocking time-paced burst dispatching."""

    def __init__(
        self,
        slot_index: int,
        client: PersistentHTTPClient,
        *,
        method: str,
        order_url: str,
        req_headers: dict[str, str],
        body_bytes: bytes | None,
        config: dict[str, Any],
        stop_on_success: bool,
        stop_event: threading.Event,
        results_lock: threading.Lock,
        results: list[tuple[int, float, BurstRecord]],
        stopped_holder: list[int],
        anchor_ntp_epoch_ref: list[float],
        anchor_perf_ref: list[float],
        ntp_offset_ms: float,
        warmup_result: WarmupResult | None,
        baseline_net_rtt_ref: list[float | None],
        backend_name: str,
    ) -> None:
        self.slot_index = slot_index
        self.client = client
        self.method = method
        self.order_url = order_url
        self.req_headers = req_headers
        self.body_bytes = body_bytes
        self.config = config
        self.stop_on_success = stop_on_success
        self.stop_event = stop_event
        self.results_lock = results_lock
        self.results = results
        self.stopped_holder = stopped_holder
        self.anchor_ntp_epoch_ref = anchor_ntp_epoch_ref
        self.anchor_perf_ref = anchor_perf_ref
        self.ntp_offset_ms = ntp_offset_ms
        self.warmup_result = warmup_result
        self.baseline_net_rtt_ref = baseline_net_rtt_ref
        self.backend_name = backend_name

        self._lock = threading.Lock()
        self._busy = False
        self._shutdown = False
        self._job: tuple[int, float] | None = None
        self._trigger_evt = threading.Event()
        self._idle_evt = threading.Event()
        self._idle_evt.set()
        self._thread = threading.Thread(target=self._run_loop, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def try_dispatch(self, request_index: int, scheduled_perf: float) -> bool:
        with self._lock:
            if self._busy or self._shutdown:
                return False
            self._busy = True
            self._job = (request_index, scheduled_perf)
            self._idle_evt.clear()
            self._trigger_evt.set()
            return True

    def wait_idle(self, timeout: float | None = None) -> bool:
        return self._idle_evt.wait(timeout=timeout)

    def shutdown(self) -> None:
        with self._lock:
            self._shutdown = True
            self._trigger_evt.set()
        self._thread.join(timeout=15.0)

    def _run_loop(self) -> None:
        restore_prio = elevate_current_thread_priority()
        try:
            self._run_loop_inner()
        finally:
            restore_prio()

    def _run_loop_inner(self) -> None:
        self.client.prepare_request(
            self.method,
            self.order_url,
            headers=self.req_headers,
            body_bytes=self.body_bytes,
        )

        while True:
            self._trigger_evt.wait()
            self._trigger_evt.clear()

            with self._lock:
                if self._shutdown and self._job is None:
                    break
                job = self._job
                self._job = None

            if job is None:
                continue

            req_idx, scheduled_perf = job
            try:
                # Final sub-millisecond spin directly on the firing thread eliminates wakeup jitter
                while time.perf_counter() < scheduled_perf:
                    if self.stop_on_success and self.stop_event.is_set():
                        break

                if self.stop_on_success and self.stop_event.is_set():
                    continue

                sent_perf = time.perf_counter()
                dns_ms: float | None = None
                connect_ms: float | None = None
                tls_ms: float | None = None
                pretransfer_ms: float | None = None
                ttfb_ms: float | None = None
                num_connects: int | None = None
                http_version: str | None = None
                try:
                    resp = self.client.send_prepared(
                        self.method,
                        self.order_url,
                        headers=self.req_headers,
                        body_bytes=self.body_bytes,
                    )
                    status_code = resp.status_code
                    body_text = resp.body_text
                    conn_id = resp.headers.get("x-connection-id")
                    reused_hdr = resp.headers.get("x-connection-reused")
                    if reused_hdr is not None:
                        conn_reused = reused_hdr.lower() == "true"
                    elif resp.num_connects is not None:
                        conn_reused = resp.num_connects == 0
                    else:
                        conn_reused = None
                    dns_ms = resp.dns_ms
                    connect_ms = resp.connect_ms
                    tls_ms = resp.tls_ms
                    pretransfer_ms = resp.pretransfer_ms
                    ttfb_ms = resp.ttfb_ms
                    num_connects = resp.num_connects
                    http_version = resp.http_version
                except Exception as exc:
                    status_code = 0
                    body_text = f"REQUEST_ERROR: {exc}"
                    conn_id = None
                    conn_reused = None
                recv_perf = time.perf_counter()

                anchor_ntp_epoch = self.anchor_ntp_epoch_ref[0]
                anchor_perf = self.anchor_perf_ref[0]
                scheduled_ntp_epoch = anchor_ntp_epoch + (scheduled_perf - anchor_perf)
                actual_sent_ntp_epoch = anchor_ntp_epoch + (sent_perf - anchor_perf)
                timing_error_ms = (sent_perf - scheduled_perf) * 1000.0
                rtt_ms = (recv_perf - sent_perf) * 1000.0

                base_net = self.baseline_net_rtt_ref[0]
                net_rtt_ms = min(base_net, rtt_ms) if (base_net is not None and base_net > 0.0) else rtt_ms
                est_arrival_epoch = actual_sent_ntp_epoch + (net_rtt_ms / 2000.0)
                server_proc_ms = max(0.0, (ttfb_ms if ttfb_ms is not None else rtt_ms) - net_rtt_ms)

                record = BurstRecord(
                    request_index=req_idx,
                    scheduled_ntp_epoch=scheduled_ntp_epoch,
                    scheduled_ntp_time=format_epoch_iso(scheduled_ntp_epoch),
                    actual_sent_ntp_epoch=actual_sent_ntp_epoch,
                    actual_sent_ntp_time=format_epoch_iso(actual_sent_ntp_epoch),
                    timing_error_ms=timing_error_ms,
                    rtt_ms=rtt_ms,
                    estimated_arrival_ntp_epoch=est_arrival_epoch,
                    estimated_arrival_ntp_time=format_epoch_iso(est_arrival_epoch),
                    gap_from_prev_ms=None,
                    status_code=status_code,
                    response_body=body_text,
                    ntp_offset_ms=self.ntp_offset_ms,
                    warmup_status=self.warmup_result.status_code if self.warmup_result else None,
                    warmup_rtt_ms=self.warmup_result.rtt_ms if self.warmup_result else None,
                    backend=self.backend_name,
                    connection_id=conn_id,
                    connection_reused=conn_reused,
                    dns_ms=dns_ms,
                    connect_ms=connect_ms,
                    tls_ms=tls_ms,
                    pretransfer_ms=pretransfer_ms,
                    ttfb_ms=ttfb_ms,
                    num_connects=num_connects,
                    http_version=http_version,
                    network_rtt_ms=net_rtt_ms,
                    server_processing_ms=server_proc_ms,
                )

                with self.results_lock:
                    self.results.append((req_idx, sent_perf, record))
                    if self.stop_on_success and not self.stop_event.is_set():
                        if is_order_accepted(status_code, body_text, self.config):
                            self.stopped_holder.append(req_idx)
                            self.stop_event.set()
            finally:
                if not self._shutdown and not (self.stop_on_success and self.stop_event.is_set()):
                    self.client.prepare_request(
                        self.method,
                        self.order_url,
                        headers=self.req_headers,
                        body_bytes=self.body_bytes,
                    )
                with self._lock:
                    self._busy = False
                    self._idle_evt.set()


def execute_scheduled_burst(
    config: dict[str, Any],
    *,
    target_epoch: float | None = None,
    ntp_offset_override: float | None = None,
    ntp_sync_override: NTPSyncResult | None = None,
    skip_ntp_sync: bool = False,
    http_date_clock_override: HTTPServerClockResult | None = None,
    log_path: Path | None = None,
    console: Console | None = None,
    seed: int | None = None,
    on_status: Callable[[dict[str, Any]], None] | None = None,
    manage_process_env: bool = True,
    account_meta: dict[str, Any] | None = None,
) -> ExecutionReport:
    out = console or Console()
    acc_id = str(account_meta.get("id")) if account_meta and account_meta.get("id") else None
    acc_name = str(account_meta.get("name")) if account_meta and account_meta.get("name") else None
    acc_broker = str(account_meta.get("broker")) if account_meta and account_meta.get("broker") else None
    acc_broker_label = (
        str(account_meta.get("broker_label"))
        if account_meta and account_meta.get("broker_label")
        else None
    )

    def _emit(stage: str, **extra: Any) -> None:
        if on_status is not None:
            payload: dict[str, Any] = {"stage": stage, **extra}
            if acc_id is not None:
                payload["account_id"] = acc_id
                payload["account_name"] = acc_name
                payload["broker"] = acc_broker
                payload["broker_label"] = acc_broker_label
            try:
                on_status(payload)
            except Exception:
                pass

    req_cfg = config["request"]
    warmup_cfg = config["warmup"]
    timing_cfg = config["timing"]
    burst_cfg = config["burst"]
    client_cfg = config["client"]
    log_cfg = config["logging"]

    ntp_samples_per_server = max(1, int(timing_cfg.get("ntp_samples_per_server", 5)))
    ntp_sync_result: NTPSyncResult | None = ntp_sync_override
    if ntp_sync_override is not None:
        ntp_offset_sec = ntp_sync_override.median_offset_sec
    elif ntp_offset_override is not None:
        ntp_offset_sec = float(ntp_offset_override)
    elif skip_ntp_sync:
        ntp_offset_sec = 0.0
    else:
        ntp_sync_result = sync_ntp_offset(
            servers=timing_cfg.get("ntp_servers", []),
            timeout_sec=float(timing_cfg.get("ntp_timeout_sec", 2.0)),
            samples_per_server=ntp_samples_per_server,
        )
        ntp_offset_sec = ntp_sync_result.median_offset_sec

    def _current_ntp_epoch() -> float:
        if ntp_sync_result is not None:
            return ntp_sync_result.ntp_now()
        return time.time() + ntp_offset_sec

    def _anchor_ntp_perf() -> tuple[float, float]:
        if ntp_sync_result is not None:
            return ntp_sync_result.anchor()
        return time.time() + ntp_offset_sec, time.perf_counter()

    def _wait_until_ntp_epoch(deadline_epoch: float, spin_ms: float = 30.0) -> None:
        if ntp_sync_result is not None:
            while True:
                rem = deadline_epoch - ntp_sync_result.ntp_now()
                if rem <= 1.0:
                    break
                time.sleep(min(rem - 0.8, 0.5))
            a_ntp, a_perf = ntp_sync_result.anchor()
            precise_wait_perf(a_perf + (deadline_epoch - a_ntp), spin_window_ms=spin_ms)
        else:
            precise_wait_until(deadline_epoch, ntp_offset=ntp_offset_sec, spin_window_ms=spin_ms)

    if target_epoch is None:
        target_epoch = parse_target_time(
            str(timing_cfg["target_time"]),
            ntp_offset=ntp_offset_sec,
            reference_epoch=_current_ntp_epoch(),
        )

    target_time_str = format_epoch_hms(target_epoch)
    original_target_epoch = target_epoch
    original_target_time_str = target_time_str
    spin_window_ms = float(timing_cfg.get("spin_window_ms", 120.0))
    dynamic_rtt_compensation = bool(timing_cfg.get("dynamic_rtt_compensation", False))
    max_rtt_shift_ms = max(0.0, float(timing_cfg.get("max_rtt_shift_ms", 250.0)))
    oms_queue_lead_ms = max(0.0, float(timing_cfg.get("oms_queue_lead_ms", 0.0)))
    stagger_offset_ms = float(timing_cfg.get("stagger_offset_ms", 0.0))
    http_date_sync_enabled = bool(timing_cfg.get("http_date_sync", False))
    http_date_max_offset_ms = max(50.0, float(timing_cfg.get("http_date_max_offset_ms", 1500.0)))
    expected_fire_epoch = original_target_epoch - (oms_queue_lead_ms / 1000.0) + (stagger_offset_ms / 1000.0)
    warmup_lead_sec = max(0.0, float(warmup_cfg.get("warmup_lead_sec", 15.0)))
    keepalive_interval_sec = max(1.0, float(warmup_cfg.get("keepalive_interval_sec", 5.0)))
    final_heartbeat_lead_sec = max(0.8, float(warmup_cfg.get("final_heartbeat_lead_sec", 1.5)))
    burst_count = max(1, int(burst_cfg.get("burst_count", 4)))
    min_gap_ms = float(burst_cfg.get("min_gap_ms", 360.0))
    max_gap_ms = max(min_gap_ms, float(burst_cfg.get("max_gap_ms", 420.0)))
    dispatch_mode = str(burst_cfg.get("dispatch_mode", "paced")).strip().lower()
    if dispatch_mode not in ("paced", "sequential"):
        dispatch_mode = "paced"
    stop_on_success = bool(burst_cfg.get("stop_on_success", True))
    requested_pool = max(1, int(burst_cfg.get("connection_pool_size", 2)))
    pool_size = (
        max(1, min(burst_count, requested_pool, 3))
        if (dispatch_mode == "paced" and burst_count > 1)
        else 1
    )

    order_url = str(req_cfg["order_url"]).strip()
    method = str(req_cfg.get("method", "POST")).strip().upper()
    req_headers, body_bytes = _prepare_headers_and_body(
        dict(req_cfg.get("headers", {})),
        req_cfg.get("payload"),
        method,
    )

    configured_warmup_url = str(warmup_cfg.get("warmup_url", "")).strip()
    order_netloc = urlparse(order_url).netloc.lower()
    if configured_warmup_url and urlparse(configured_warmup_url).netloc.lower() == order_netloc:
        warmup_url = configured_warmup_url
        warmup_method = "GET"
    else:
        if configured_warmup_url:
            out.print(
                f"[yellow]Warmup URL host differs from order host; using {derive_base_url(order_url)} instead.[/yellow]"
            )
        warmup_url = derive_base_url(order_url)
        warmup_method = "HEAD"
    warmup_headers = _prepare_warmup_headers(req_headers)

    rng = random.Random(seed)
    records: list[BurstRecord] = []
    warmup_result: WarmupResult | None = None
    stopped_early_after_index: int | None = None

    _emit(
        "synced",
        ntp_offset_ms=round(ntp_offset_sec * 1000.0, 3),
        ntp_ok=ntp_sync_result.successful_count if ntp_sync_result else 0,
        ntp_best_delay_ms=(
            round(ntp_sync_result.best_delay_ms, 2)
            if (ntp_sync_result and ntp_sync_result.best_delay_ms is not None)
            else None
        ),
        ntp_outliers_filtered=ntp_sync_result.outliers_filtered if ntp_sync_result else 0,
        target_epoch=target_epoch,
        target_time=target_time_str,
        warmup_epoch=target_epoch - warmup_lead_sec,
        warmup_time=format_epoch_hms(target_epoch - warmup_lead_sec),
        burst_count=burst_count,
    )

    proc_env_cm = (
        ExitStack()
    )
    with proc_env_cm as env_stack:
        if manage_process_env:
            env_stack.enter_context(PreventSystemSleep())
            env_stack.enter_context(HighResolutionTimer(1))
            env_stack.enter_context(HighPriorityExecution())
        stack = env_stack
        clients: list[PersistentHTTPClient] = [
            stack.enter_context(
                PersistentHTTPClient(
                    backend=str(client_cfg.get("backend", "curl_cffi")),
                    impersonate=str(client_cfg.get("impersonate", "chrome")),
                    timeout_sec=float(client_cfg.get("timeout_sec", 10.0)),
                    verify_tls=bool(client_cfg.get("verify_tls", True)),
                    trust_env=bool(client_cfg.get("trust_env", False)),
                    force_ipv4=bool(client_cfg.get("force_ipv4", True)),
                    tcp_nodelay=bool(client_cfg.get("tcp_nodelay", True)),
                    preconfigure_handle=bool(client_cfg.get("preconfigure_handle", True)),
                    target_url=order_url,
                )
            )
            for _ in range(pool_size)
        ]
        client = clients[0]
        backend_name = client.active_backend

        warmup_epoch = target_epoch - warmup_lead_sec
        now_ntp = _current_ntp_epoch()
        if warmup_epoch > now_ntp:
            _emit(
                "waiting_warmup",
                warmup_epoch=warmup_epoch,
                warmup_time=format_epoch_hms(warmup_epoch),
                target_epoch=target_epoch,
                target_time=target_time_str,
                backend=backend_name,
            )
            out.print(
                f"[dim]Waiting for pre-warm window at {format_epoch_hms(warmup_epoch)} "
                f"({warmup_epoch - now_ntp:.2f}s)...[/dim]"
            )
            # For waits >25s, re-sync NTP ~8s before warmup to eliminate local clock drift.
            if (
                not skip_ntp_sync
                and ntp_offset_override is None
                and ntp_sync_override is None
                and (warmup_epoch - now_ntp) > 25.0
            ):
                resync_epoch = warmup_epoch - 8.0
                _wait_until_ntp_epoch(resync_epoch, spin_ms=30.0)
                fresh_ntp = sync_ntp_offset(
                    servers=timing_cfg.get("ntp_servers", []),
                    timeout_sec=float(timing_cfg.get("ntp_timeout_sec", 2.0)),
                    samples_per_server=ntp_samples_per_server,
                )
                if fresh_ntp.successful_count > 0:
                    ntp_sync_result = fresh_ntp
                    ntp_offset_sec = fresh_ntp.median_offset_sec
                    out.print(
                        f"[dim]Pre-warmup NTP re-sync: offset={ntp_offset_sec * 1000.0:+.2f} ms "
                        f"({fresh_ntp.successful_count} servers, min delay="
                        f"{fresh_ntp.best_delay_ms:.1f} ms)[/dim]"
                        if fresh_ntp.best_delay_ms is not None
                        else f"[dim]Pre-warmup NTP re-sync: offset={ntp_offset_sec * 1000.0:+.2f} ms "
                        f"({fresh_ntp.successful_count} servers)[/dim]"
                    )
                    _emit(
                        "synced",
                        ntp_offset_ms=round(ntp_offset_sec * 1000.0, 3),
                        ntp_ok=fresh_ntp.successful_count,
                        ntp_best_delay_ms=(
                            round(fresh_ntp.best_delay_ms, 2)
                            if fresh_ntp.best_delay_ms is not None
                            else None
                        ),
                        ntp_outliers_filtered=fresh_ntp.outliers_filtered,
                        target_epoch=target_epoch,
                        target_time=target_time_str,
                        warmup_epoch=warmup_epoch,
                        warmup_time=format_epoch_hms(warmup_epoch),
                        burst_count=burst_count,
                    )
            _wait_until_ntp_epoch(warmup_epoch, spin_ms=30.0)

        def _do_warmup_probe(target_client: PersistentHTTPClient) -> tuple[HTTPResponseData, float]:
            t_start = time.perf_counter()
            resp_w = target_client.send(warmup_method, warmup_url, headers=warmup_headers)
            return resp_w, (time.perf_counter() - t_start) * 1000.0

        heartbeats_sent = 0
        warm_keepalive_rtt_ms: float | None = None
        conn_closed_warn = False

        try:
            warm_resp, warm_rtt_ms = _do_warmup_probe(client)
            heartbeats_sent = 1
            reused_hdr = warm_resp.headers.get("x-connection-reused")
            conn_hdr = warm_resp.headers.get("connection", "").lower()
            if warm_resp.status_code == 404 or "close" in conn_hdr:
                conn_closed_warn = True
                out.print(
                    "[yellow]Warmup warning:[/yellow] server returned "
                    f"HTTP {warm_resp.status_code} (Connection={conn_hdr or 'default'}). "
                    "Consider configuring a valid 200 OK warmup_url for guaranteed keep-alive."
                )
            warmup_result = WarmupResult(
                url=warmup_url,
                method=warmup_method,
                status_code=warm_resp.status_code,
                rtt_ms=warm_rtt_ms,
                connection_id=warm_resp.headers.get("x-connection-id"),
                connection_reused=(
                    (reused_hdr.lower() == "true")
                    if reused_hdr
                    else (warm_resp.num_connects == 0 if warm_resp.num_connects is not None else None)
                ),
                connect_ms=warm_resp.connect_ms,
                tls_ms=warm_resp.tls_ms,
                heartbeats_count=heartbeats_sent,
                connection_closed_warning=conn_closed_warn,
            )
            out.print(
                f"[cyan]Pre-warm completed:[/cyan] {warmup_method} {warmup_url} "
                f"-> HTTP {warm_resp.status_code} in {warm_rtt_ms:.2f} ms"
            )
            # Also pre-warm secondary pool connections so they have hot TCP/TLS sockets ready
            for sec_client in clients[1:]:
                if target_epoch - _current_ntp_epoch() < 0.8:
                    break
                try:
                    _do_warmup_probe(sec_client)
                except Exception:
                    pass
        except Exception as exc:
            warmup_result = WarmupResult(
                url=warmup_url,
                method=warmup_method,
                status_code=None,
                rtt_ms=None,
                error=str(exc),
            )
            out.print(f"[yellow]Pre-warm failed (continuing):[/yellow] {exc}")

        # Optional HTTP Date Edge Sync (syncing directly against the broker's Date header rollover)
        http_date_result: HTTPServerClockResult | None = http_date_clock_override
        if (
            http_date_sync_enabled
            and http_date_result is None
            and warmup_result is not None
            and warmup_result.error is None
            and (expected_fire_epoch - _current_ntp_epoch()) > 2.6
        ):
            _emit("syncing_http_date", url=warmup_url)
            http_date_result = probe_http_server_clock(
                client.raw_session,
                warmup_url,
                method=warmup_method,
                headers=warmup_headers,
                timeout_sec=min(float(client_cfg.get("timeout_sec", 10.0)), 4.0),
                ntp_sync=ntp_sync_result,
                ntp_offset_sec=ntp_offset_sec,
            )
            if http_date_result.success:
                _emit(
                    "http_date_synced",
                    url=warmup_url,
                    http_date_offset_ms=round(http_date_result.server_vs_ntp_offset_ms or 0.0, 2),
                    http_date_error_ms=round(http_date_result.estimated_error_ms or 0.0, 2),
                    probes_sent=http_date_result.probes_sent,
                )
            else:
                _emit(
                    "http_date_sync_failed",
                    url=warmup_url,
                    error=http_date_result.error,
                )

        applied_http_date_shift_ms: float | None = None
        http_date_shift_ms = 0.0
        if (
            http_date_sync_enabled
            and http_date_result is not None
            and http_date_result.success
            and http_date_result.server_vs_ntp_offset_ms is not None
        ):
            raw_shift = float(http_date_result.server_vs_ntp_offset_ms)
            est_err = float(http_date_result.estimated_error_ms or 0.0)
            if abs(raw_shift) <= http_date_max_offset_ms and est_err <= 180.0:
                http_date_shift_ms = raw_shift
                applied_http_date_shift_ms = raw_shift
                expected_fire_epoch = (
                    original_target_epoch
                    - (http_date_shift_ms / 1000.0)
                    - (oms_queue_lead_ms / 1000.0)
                    + (stagger_offset_ms / 1000.0)
                )
                out.print(
                    f"[cyan]HTTP Date Edge Sync:[/cyan] broker offset={raw_shift:+.1f} ms "
                    f"(±{est_err:.1f} ms, {http_date_result.probes_sent} probes)"
                )
            else:
                out.print(
                    f"[yellow]HTTP Date Edge Sync ignored:[/yellow] offset={raw_shift:+.1f} ms, "
                    f"err=±{est_err:.1f} ms (outside safety bounds)"
                )

        # Multi-stage keep-alive heartbeats when warmup_lead_sec > 3.0s
        if warmup_lead_sec > 3.0 and warmup_result is not None and warmup_result.error is None:
            heartbeat_epochs: list[float] = []
            final_hb_epoch = expected_fire_epoch - min(final_heartbeat_lead_sec, warmup_lead_sec - 1.0)
            if final_hb_epoch > _current_ntp_epoch() + 0.5:
                t_cursor = _current_ntp_epoch() + keepalive_interval_sec
                while t_cursor < final_hb_epoch - 1.5:
                    heartbeat_epochs.append(t_cursor)
                    t_cursor += keepalive_interval_sec
                heartbeat_epochs.append(final_hb_epoch)

            for hb_idx, hb_epoch in enumerate(heartbeat_epochs):
                if hb_epoch > _current_ntp_epoch() + 0.05:
                    _wait_until_ntp_epoch(hb_epoch, spin_ms=20.0)
                if expected_fire_epoch - _current_ntp_epoch() < 0.6:
                    break
                try:
                    hb_resp, hb_rtt_ms = _do_warmup_probe(client)
                    heartbeats_sent += 1
                    warm_keepalive_rtt_ms = hb_rtt_ms
                    warmup_result.warm_rtt_ms = warm_keepalive_rtt_ms
                    warmup_result.heartbeats_count = heartbeats_sent
                    if hb_resp.headers.get("x-connection-id"):
                        warmup_result.connection_id = hb_resp.headers.get("x-connection-id")
                    # On the final heartbeat, keep secondary pool sockets warm as well
                    if hb_idx == len(heartbeat_epochs) - 1:
                        for sec_client in clients[1:]:
                            if expected_fire_epoch - _current_ntp_epoch() < 0.5:
                                break
                            try:
                                _do_warmup_probe(sec_client)
                            except Exception:
                                pass
                except Exception:
                    pass

        # Baseline pure network RTT (prefer warm keep-alive heartbeat, else TCP connect_ms)
        baseline_net_rtt_ms: float | None = None
        if warm_keepalive_rtt_ms is not None and warm_keepalive_rtt_ms > 0.0:
            baseline_net_rtt_ms = warm_keepalive_rtt_ms
        elif warmup_result is not None and warmup_result.connect_ms is not None and warmup_result.connect_ms > 0.0:
            baseline_net_rtt_ms = warmup_result.connect_ms

        applied_rtt_shift_ms: float | None = None
        applied_total_shift_ms: float | None = None
        rtt_component_ms = 0.0
        if dynamic_rtt_compensation and baseline_net_rtt_ms is not None and baseline_net_rtt_ms > 0.0:
            rtt_component_ms = min(baseline_net_rtt_ms / 2.0, max_rtt_shift_ms)
        # Positive shift fires EARLIER; negative shift (e.g. stagger or broker behind NTP) fires LATER
        requested_total_shift_ms = (
            http_date_shift_ms + rtt_component_ms + oms_queue_lead_ms - stagger_offset_ms
        )

        if abs(requested_total_shift_ms) > 0.001:
            now_after_warm = _current_ntp_epoch()
            adjusted_epoch = original_target_epoch - (requested_total_shift_ms / 1000.0)
            if adjusted_epoch < now_after_warm + 0.05:
                adjusted_epoch = min(original_target_epoch, now_after_warm + 0.05)
            target_epoch = adjusted_epoch
            target_time_str = format_epoch_hms(target_epoch)
            applied_total_shift_ms = (original_target_epoch - target_epoch) * 1000.0
            if rtt_component_ms > 0.0:
                applied_rtt_shift_ms = rtt_component_ms
            out.print(
                f"[magenta]Lead-Time Shift:[/magenta] {-applied_total_shift_ms:+.2f} ms "
                f"(HTTP Date={-http_date_shift_ms:+.1f} ms, net RTT/2=-{rtt_component_ms:.2f} ms, "
                f"OMS queue=-{oms_queue_lead_ms:.1f} ms, stagger=+{stagger_offset_ms:.1f} ms) "
                f"-> {original_target_time_str} -> {target_time_str}"
            )

        _emit(
            "warmup_done",
            warmup_url=warmup_url,
            warmup_method=warmup_method,
            warmup_status=warmup_result.status_code if warmup_result else None,
            warmup_rtt_ms=(
                round(warmup_result.rtt_ms, 2)
                if (warmup_result and warmup_result.rtt_ms is not None)
                else None
            ),
            warm_keepalive_rtt_ms=(
                round(warmup_result.warm_rtt_ms, 2)
                if (warmup_result and warmup_result.warm_rtt_ms is not None)
                else None
            ),
            heartbeats_count=warmup_result.heartbeats_count if warmup_result else 0,
            connection_closed_warning=(
                warmup_result.connection_closed_warning if warmup_result else False
            ),
            warmup_error=warmup_result.error if warmup_result else None,
        )

        remaining_to_target = target_epoch - _current_ntp_epoch()
        _emit(
            "armed",
            target_epoch=target_epoch,
            target_time=target_time_str,
            desired_arrival_time=original_target_time_str if applied_total_shift_ms is not None else None,
            dynamic_rtt_shift_ms=(
                round(applied_rtt_shift_ms, 2) if applied_rtt_shift_ms is not None else None
            ),
            oms_queue_lead_ms=(
                round(oms_queue_lead_ms, 1) if oms_queue_lead_ms > 0.0 else None
            ),
            stagger_offset_ms=(
                round(stagger_offset_ms, 1) if abs(stagger_offset_ms) > 0.0 else None
            ),
            http_date_shift_ms=(
                round(applied_http_date_shift_ms, 2)
                if applied_http_date_shift_ms is not None
                else None
            ),
            http_date_error_ms=(
                round(http_date_result.estimated_error_ms, 1)
                if (http_date_result and http_date_result.estimated_error_ms is not None)
                else None
            ),
            total_lead_shift_ms=(
                round(applied_total_shift_ms, 2) if applied_total_shift_ms is not None else None
            ),
            baseline_net_rtt_ms=(
                round(baseline_net_rtt_ms, 2) if baseline_net_rtt_ms is not None else None
            ),
            remaining_sec=round(max(0.0, remaining_to_target), 3),
            burst_count=burst_count,
            backend=backend_name,
            dispatch_mode=dispatch_mode,
        )
        out.print(
            f"[bold green]Armed:[/bold green] {burst_count} {dispatch_mode} {method} requests "
            f"starting at {target_time_str} (in {max(0.0, remaining_to_target):.3f}s)"
        )

        ntp_offset_ms = ntp_offset_sec * 1000.0

        if dispatch_mode == "paced" and burst_count > 1:
            stop_event = threading.Event()
            results_lock = threading.Lock()
            paced_results: list[tuple[int, float, BurstRecord]] = []
            stopped_holder: list[int] = []
            anchor_ntp_epoch_ref: list[float] = [0.0]
            anchor_perf_ref: list[float] = [0.0]
            baseline_net_rtt_ref: list[float | None] = [baseline_net_rtt_ms]

            slots = [
                _PacedWorkerSlot(
                    slot_index=s_idx,
                    client=c_inst,
                    method=method,
                    order_url=order_url,
                    req_headers=req_headers,
                    body_bytes=body_bytes,
                    config=config,
                    stop_on_success=stop_on_success,
                    stop_event=stop_event,
                    results_lock=results_lock,
                    results=paced_results,
                    stopped_holder=stopped_holder,
                    anchor_ntp_epoch_ref=anchor_ntp_epoch_ref,
                    anchor_perf_ref=anchor_perf_ref,
                    ntp_offset_ms=ntp_offset_ms,
                    warmup_result=warmup_result,
                    baseline_net_rtt_ref=baseline_net_rtt_ref,
                    backend_name=backend_name,
                )
                for s_idx, c_inst in enumerate(clients)
            ]
            for slot in slots:
                slot.start()

            try:
                while True:
                    rem = target_epoch - _current_ntp_epoch()
                    if rem <= 1.0:
                        break
                    time.sleep(min(rem - 0.8, 0.5))

                anchor_ntp_epoch, anchor_perf = _anchor_ntp_perf()
                anchor_ntp_epoch_ref[0] = anchor_ntp_epoch
                anchor_perf_ref[0] = anchor_perf
                target_perf = anchor_perf + (target_epoch - anchor_ntp_epoch)

                scheduled_perfs: list[float] = [target_perf]
                for _ in range(1, burst_count):
                    gap_ms = rng.uniform(min_gap_ms, max_gap_ms)
                    scheduled_perfs.append(scheduled_perfs[-1] + (gap_ms / 1000.0))

                handover_lead_sec = 0.003  # wake worker 3ms early so worker finishes final spin
                with (PauseGC() if manage_process_env else nullcontext()):
                    for idx, sched_perf in enumerate(scheduled_perfs):
                        if stop_on_success and stop_event.is_set():
                            break
                        handover_perf = sched_perf - handover_lead_sec
                        if time.perf_counter() < handover_perf:
                            if not _wait_perf_interruptible(
                                handover_perf,
                                spin_window_ms=spin_window_ms,
                                stop_event=stop_event,
                            ):
                                break
                        if stop_on_success and stop_event.is_set():
                            break

                        # Prefer lowest-indexed idle slot (Slot #0 reused whenever free)
                        dispatched = False
                        while not dispatched:
                            if stop_on_success and stop_event.is_set():
                                break
                            for slot in slots:
                                if slot.try_dispatch(idx + 1, sched_perf):
                                    dispatched = True
                                    break
                            if not dispatched:
                                time.sleep(0.001)

                    for slot in slots:
                        slot.wait_idle()
            finally:
                for slot in slots:
                    slot.shutdown()

            paced_results.sort(key=lambda item: item[0])
            prev_sent_perf: float | None = None
            for _, s_perf, rec in paced_results:
                if prev_sent_perf is not None:
                    rec.gap_from_prev_ms = (s_perf - prev_sent_perf) * 1000.0
                records.append(rec)
                prev_sent_perf = s_perf

            if stopped_holder:
                stopped_early_after_index = min(stopped_holder)
        else:
            while True:
                rem = target_epoch - _current_ntp_epoch()
                if rem <= 1.0:
                    break
                time.sleep(min(rem - 0.8, 0.5))

            anchor_ntp_epoch, anchor_perf = _anchor_ntp_perf()
            target_perf = anchor_perf + (target_epoch - anchor_ntp_epoch)

            prev_sent_perf = None

            with (PauseGC() if manage_process_env else nullcontext()):
                for idx in range(burst_count):
                    if idx == 0:
                        scheduled_perf = target_perf
                    else:
                        assert prev_sent_perf is not None
                        gap_ms = rng.uniform(min_gap_ms, max_gap_ms)
                        scheduled_perf = prev_sent_perf + (gap_ms / 1000.0)

                    client.prepare_request(
                        method,
                        order_url,
                        headers=req_headers,
                        body_bytes=body_bytes,
                    )

                    if time.perf_counter() < scheduled_perf:
                        precise_wait_perf(scheduled_perf, spin_window_ms=spin_window_ms)

                    sent_perf = time.perf_counter()
                    dns_ms = None
                    connect_ms = None
                    tls_ms = None
                    pretransfer_ms = None
                    ttfb_ms = None
                    num_connects = None
                    http_version = None
                    try:
                        resp = client.send_prepared(
                            method,
                            order_url,
                            headers=req_headers,
                            body_bytes=body_bytes,
                        )
                        status_code = resp.status_code
                        body_text = resp.body_text
                        conn_id = resp.headers.get("x-connection-id")
                        reused_hdr = resp.headers.get("x-connection-reused")
                        if reused_hdr is not None:
                            conn_reused = reused_hdr.lower() == "true"
                        elif resp.num_connects is not None:
                            conn_reused = resp.num_connects == 0
                        else:
                            conn_reused = None
                        dns_ms = resp.dns_ms
                        connect_ms = resp.connect_ms
                        tls_ms = resp.tls_ms
                        pretransfer_ms = resp.pretransfer_ms
                        ttfb_ms = resp.ttfb_ms
                        num_connects = resp.num_connects
                        http_version = resp.http_version
                    except Exception as exc:
                        status_code = 0
                        body_text = f"REQUEST_ERROR: {exc}"
                        conn_id = None
                        conn_reused = None
                    recv_perf = time.perf_counter()

                    scheduled_ntp_epoch = anchor_ntp_epoch + (scheduled_perf - anchor_perf)
                    actual_sent_ntp_epoch = anchor_ntp_epoch + (sent_perf - anchor_perf)
                    timing_error_ms = (sent_perf - scheduled_perf) * 1000.0
                    rtt_ms = (recv_perf - sent_perf) * 1000.0
                    net_rtt_ms = (
                        min(baseline_net_rtt_ms, rtt_ms)
                        if (baseline_net_rtt_ms is not None and baseline_net_rtt_ms > 0.0)
                        else rtt_ms
                    )
                    est_arrival_epoch = actual_sent_ntp_epoch + (net_rtt_ms / 2000.0)
                    server_proc_ms = max(0.0, (ttfb_ms if ttfb_ms is not None else rtt_ms) - net_rtt_ms)
                    gap_from_prev_ms = (
                        (sent_perf - prev_sent_perf) * 1000.0 if prev_sent_perf is not None else None
                    )

                    records.append(
                        BurstRecord(
                            request_index=idx + 1,
                            scheduled_ntp_epoch=scheduled_ntp_epoch,
                            scheduled_ntp_time=format_epoch_iso(scheduled_ntp_epoch),
                            actual_sent_ntp_epoch=actual_sent_ntp_epoch,
                            actual_sent_ntp_time=format_epoch_iso(actual_sent_ntp_epoch),
                            timing_error_ms=timing_error_ms,
                            rtt_ms=rtt_ms,
                            estimated_arrival_ntp_epoch=est_arrival_epoch,
                            estimated_arrival_ntp_time=format_epoch_iso(est_arrival_epoch),
                            gap_from_prev_ms=gap_from_prev_ms,
                            status_code=status_code,
                            response_body=body_text,
                            ntp_offset_ms=ntp_offset_ms,
                            warmup_status=warmup_result.status_code if warmup_result else None,
                            warmup_rtt_ms=warmup_result.rtt_ms if warmup_result else None,
                            backend=backend_name,
                            connection_id=conn_id,
                            connection_reused=conn_reused,
                            dns_ms=dns_ms,
                            connect_ms=connect_ms,
                            tls_ms=tls_ms,
                            pretransfer_ms=pretransfer_ms,
                            ttfb_ms=ttfb_ms,
                            num_connects=num_connects,
                            http_version=http_version,
                            network_rtt_ms=net_rtt_ms,
                            server_processing_ms=server_proc_ms,
                        )
                    )
                    prev_sent_perf = sent_perf

                    if stop_on_success and is_order_accepted(status_code, body_text, config):
                        stopped_early_after_index = idx + 1
                        break

    suffix_tag = f"{acc_broker or 'acc'}_{acc_id[-6:]}" if acc_id else None
    resolved_log_path = log_path or _resolve_log_path(
        str(log_cfg.get("log_dir", "logs")), suffix_tag=suffix_tag
    )
    _write_jsonl_log(records, resolved_log_path)

    report = ExecutionReport(
        backend=backend_name,
        target_epoch=target_epoch,
        target_time_str=target_time_str,
        ntp_sync=ntp_sync_result,
        warmup=warmup_result,
        records=records,
        log_path=resolved_log_path,
        stopped_early_after_index=stopped_early_after_index,
        account_id=acc_id,
        account_name=acc_name,
        broker=acc_broker,
        broker_label=acc_broker_label,
        http_date_sync=http_date_result,
        applied_http_date_shift_ms=applied_http_date_shift_ms,
        applied_rtt_shift_ms=applied_rtt_shift_ms,
        oms_queue_lead_ms=oms_queue_lead_ms,
        stagger_offset_ms=stagger_offset_ms,
    )
    print_execution_summary(report, console=out)
    _emit(
        "completed",
        log_path=str(resolved_log_path),
        record_count=len(records),
        stopped_early_after_index=stopped_early_after_index,
    )
    return report


def execute_multi_account_burst(
    global_config: dict[str, Any],
    accounts: list[dict[str, Any]],
    *,
    target_epoch: float | None = None,
    ntp_offset_override: float | None = None,
    skip_ntp_sync: bool = False,
    console: Console | None = None,
    seed: int | None = None,
    on_status: Callable[[dict[str, Any]], None] | None = None,
) -> MultiAccountExecutionReport:
    """Orchestrates synchronized multi-account / multi-broker burst execution.

    Shares one NTP sync across all accounts, deduplicates HTTP Date Edge Sync per unique
    broker host, warms every account's isolated TLS/HTTP2 pool in parallel, and dispatches
    all checked accounts simultaneously (or with per-account stagger_offset_ms).
    """
    if not accounts:
        raise ValueError("هیچ اکانت فعالی برای ارسال انتخاب نشده است.")

    emit_lock = threading.Lock()

    def _emit_global(stage: str, **extra: Any) -> None:
        if on_status is not None:
            with emit_lock:
                try:
                    on_status({"stage": stage, **extra})
                except Exception:
                    pass

    def _emit_threadsafe(data: dict[str, Any]) -> None:
        if on_status is not None:
            with emit_lock:
                try:
                    on_status(data)
                except Exception:
                    pass

    timing_cfg = global_config["timing"]
    warmup_cfg = global_config["warmup"]
    client_cfg = global_config["client"]

    ntp_samples_per_server = max(1, int(timing_cfg.get("ntp_samples_per_server", 5)))
    ntp_sync_result: NTPSyncResult | None = None
    if ntp_offset_override is not None:
        ntp_offset_sec = float(ntp_offset_override)
    elif skip_ntp_sync:
        ntp_offset_sec = 0.0
    else:
        ntp_sync_result = sync_ntp_offset(
            servers=timing_cfg.get("ntp_servers", []),
            timeout_sec=float(timing_cfg.get("ntp_timeout_sec", 2.0)),
            samples_per_server=ntp_samples_per_server,
        )
        ntp_offset_sec = ntp_sync_result.median_offset_sec

    def _now_ntp() -> float:
        if ntp_sync_result is not None:
            return ntp_sync_result.ntp_now()
        return time.time() + ntp_offset_sec

    if target_epoch is None:
        target_epoch = parse_target_time(
            str(timing_cfg["target_time"]),
            ntp_offset=ntp_offset_sec,
            reference_epoch=_now_ntp(),
        )

    target_time_str = format_epoch_hms(target_epoch)
    warmup_lead_sec = max(0.0, float(warmup_cfg.get("warmup_lead_sec", 15.0)))
    warmup_epoch = target_epoch - warmup_lead_sec

    _emit_global(
        "synced",
        ntp_offset_ms=round(ntp_offset_sec * 1000.0, 3),
        ntp_ok=ntp_sync_result.successful_count if ntp_sync_result else 0,
        target_epoch=target_epoch,
        target_time=target_time_str,
        warmup_epoch=warmup_epoch,
        warmup_time=format_epoch_hms(warmup_epoch),
        accounts_count=len(accounts),
        burst_count=int(global_config.get("burst", {}).get("burst_count", 4)),
    )

    acc_configs: list[tuple[dict[str, Any], dict[str, Any]]] = []
    for acc in accounts:
        cfg = build_account_execution_config(global_config, acc)
        if len(accounts) > 1:
            cfg["timing"]["spin_window_ms"] = min(
                float(cfg["timing"].get("spin_window_ms", 120.0)), 20.0
            )
            if len(accounts) >= 4:
                cfg["burst"]["connection_pool_size"] = min(
                    int(cfg["burst"].get("connection_pool_size", 2)), 2
                )
        acc_configs.append((acc, cfg))

    http_date_by_host: dict[str, HTTPServerClockResult] = {}

    with PreventSystemSleep(), HighResolutionTimer(1), HighPriorityExecution():
        now_ntp = _now_ntp()
        if warmup_epoch > now_ntp + 0.2:
            _emit_global(
                "waiting_warmup",
                warmup_epoch=warmup_epoch,
                warmup_time=format_epoch_hms(warmup_epoch),
                target_epoch=target_epoch,
                target_time=target_time_str,
                accounts_count=len(accounts),
            )
            if not skip_ntp_sync and ntp_offset_override is None and (warmup_epoch - now_ntp) > 25.0:
                resync_epoch = warmup_epoch - 8.0
                while True:
                    rem = resync_epoch - _now_ntp()
                    if rem <= 0.05:
                        break
                    time.sleep(min(rem, 0.5))
                fresh_ntp = sync_ntp_offset(
                    servers=timing_cfg.get("ntp_servers", []),
                    timeout_sec=float(timing_cfg.get("ntp_timeout_sec", 2.0)),
                    samples_per_server=ntp_samples_per_server,
                )
                if fresh_ntp.successful_count > 0:
                    ntp_sync_result = fresh_ntp
                    ntp_offset_sec = fresh_ntp.median_offset_sec
                    _emit_global(
                        "synced",
                        ntp_offset_ms=round(ntp_offset_sec * 1000.0, 3),
                        ntp_ok=fresh_ntp.successful_count,
                        target_epoch=target_epoch,
                        target_time=target_time_str,
                        warmup_epoch=warmup_epoch,
                        warmup_time=format_epoch_hms(warmup_epoch),
                        accounts_count=len(accounts),
                    )
            while True:
                rem = warmup_epoch - _now_ntp()
                if rem <= 0.05:
                    break
                time.sleep(min(rem, 0.5))

        # Deduplicated per-broker-host HTTP Date Edge Sync (runs in parallel across distinct hosts)
        hosts_to_sync: dict[str, tuple[str, str, dict[str, str]]] = {}
        for _, cfg in acc_configs:
            if not bool(cfg["timing"].get("http_date_sync", False)):
                continue
            order_url = str(cfg["request"]["order_url"]).strip()
            host = urlparse(order_url).netloc.lower()
            if not host or host in hosts_to_sync:
                continue
            w_url = str(cfg["warmup"].get("warmup_url", "")).strip()
            if w_url and urlparse(w_url).netloc.lower() == host:
                probe_url, probe_method = w_url, "GET"
            else:
                probe_url, probe_method = derive_base_url(order_url), "HEAD"
            hdrs = _prepare_warmup_headers(dict(cfg["request"].get("headers") or {}))
            hosts_to_sync[host] = (probe_url, probe_method, hdrs)

        if hosts_to_sync and (target_epoch - _now_ntp()) > 2.6:
            _emit_global("syncing_http_date", hosts=list(hosts_to_sync.keys()))

            def _sync_one_host(
                host: str, info: tuple[str, str, dict[str, str]]
            ) -> tuple[str, HTTPServerClockResult]:
                probe_url, probe_method, hdrs = info
                with PersistentHTTPClient(
                    backend=str(client_cfg.get("backend", "curl_cffi")),
                    impersonate=str(client_cfg.get("impersonate", "chrome")),
                    timeout_sec=min(float(client_cfg.get("timeout_sec", 10.0)), 4.0),
                    verify_tls=bool(client_cfg.get("verify_tls", True)),
                    trust_env=bool(client_cfg.get("trust_env", False)),
                    force_ipv4=bool(client_cfg.get("force_ipv4", True)),
                    tcp_nodelay=bool(client_cfg.get("tcp_nodelay", True)),
                    preconfigure_handle=False,
                    target_url=probe_url,
                ) as sync_client:
                    try:
                        sync_client.send(probe_method, probe_url, headers=hdrs, timeout_sec=3.0)
                    except Exception:
                        pass
                    res = probe_http_server_clock(
                        sync_client.raw_session,
                        probe_url,
                        method=probe_method,
                        headers=hdrs,
                        timeout_sec=min(float(client_cfg.get("timeout_sec", 10.0)), 4.0),
                        ntp_sync=ntp_sync_result,
                        ntp_offset_sec=ntp_offset_sec,
                    )
                    return host, res

            with ThreadPoolExecutor(max_workers=len(hosts_to_sync)) as sync_pool:
                futs = [
                    sync_pool.submit(_sync_one_host, h, info)
                    for h, info in hosts_to_sync.items()
                ]
                for fut in futs:
                    try:
                        h, res = fut.result()
                        http_date_by_host[h] = res
                        if res.success:
                            _emit_global(
                                "http_date_synced",
                                host=h,
                                url=res.url,
                                http_date_offset_ms=round(res.server_vs_ntp_offset_ms or 0.0, 2),
                                http_date_error_ms=round(res.estimated_error_ms or 0.0, 2),
                                probes_sent=res.probes_sent,
                            )
                        else:
                            _emit_global("http_date_sync_failed", host=h, error=res.error)
                    except Exception as exc:
                        _emit_global("http_date_sync_failed", error=str(exc))

        reports_by_idx: dict[int, ExecutionReport] = {}

        def _run_one_account(idx: int, acc: dict[str, Any], cfg: dict[str, Any]) -> ExecutionReport:
            host = urlparse(str(cfg["request"]["order_url"])).netloc.lower()
            host_clock = http_date_by_host.get(host)
            acc_seed = (seed + idx) if seed is not None else None
            try:
                return execute_scheduled_burst(
                    cfg,
                    target_epoch=target_epoch,
                    ntp_sync_override=ntp_sync_result,
                    ntp_offset_override=ntp_offset_sec if ntp_sync_result is None else None,
                    skip_ntp_sync=True,
                    http_date_clock_override=host_clock,
                    console=Console(quiet=True),
                    seed=acc_seed,
                    on_status=_emit_threadsafe,
                    manage_process_env=False,
                    account_meta={
                        "id": acc["id"],
                        "name": acc["name"],
                        "broker": acc["broker"],
                        "broker_label": acc["broker_label"],
                    },
                )
            except Exception as exc:
                _emit_threadsafe(
                    {
                        "stage": "account_error",
                        "account_id": acc["id"],
                        "account_name": acc["name"],
                        "broker": acc["broker"],
                        "error": str(exc),
                    }
                )
                return ExecutionReport(
                    backend=str(cfg["client"].get("backend", "curl_cffi")),
                    target_epoch=target_epoch,
                    target_time_str=target_time_str,
                    ntp_sync=ntp_sync_result,
                    warmup=None,
                    records=[],
                    account_id=acc["id"],
                    account_name=acc["name"],
                    broker=acc["broker"],
                    broker_label=acc["broker_label"],
                    http_date_sync=host_clock,
                    error=str(exc),
                )

        with ThreadPoolExecutor(max_workers=len(acc_configs)) as pool:
            fut_map = {
                pool.submit(_run_one_account, i, acc, cfg): i
                for i, (acc, cfg) in enumerate(acc_configs)
            }
            for fut, i in fut_map.items():
                reports_by_idx[i] = fut.result()

    ordered_reports = [reports_by_idx[i] for i in range(len(acc_configs))]
    return MultiAccountExecutionReport(
        target_epoch=target_epoch,
        target_time_str=target_time_str,
        ntp_sync=ntp_sync_result,
        reports=ordered_reports,
        http_date_by_host=http_date_by_host,
    )
