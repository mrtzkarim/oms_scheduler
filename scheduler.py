from __future__ import annotations

import ipaddress
import json
import random
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Callable
from urllib.parse import urlparse

from rich.console import Console
from rich.table import Table

from clock_sync import (
    HighResolutionTimer,
    NTPSyncResult,
    PreventSystemSleep,
    derive_base_url,
    format_epoch_hms,
    format_epoch_iso,
    parse_target_time,
    precise_wait_perf,
    precise_wait_until,
    sync_ntp_offset,
)
from config_manager import PROJECT_ROOT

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


def _resolve_log_path(log_dir_cfg: str) -> Path:
    log_dir = Path(log_dir_cfg)
    if not log_dir.is_absolute():
        log_dir = PROJECT_ROOT / log_dir
    log_dir.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    candidate = log_dir / f"run_{stamp}.jsonl"
    suffix = 1
    while candidate.exists():
        candidate = log_dir / f"run_{stamp}_{suffix}.jsonl"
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


def execute_scheduled_burst(
    config: dict[str, Any],
    *,
    target_epoch: float | None = None,
    ntp_offset_override: float | None = None,
    skip_ntp_sync: bool = False,
    log_path: Path | None = None,
    console: Console | None = None,
    seed: int | None = None,
    on_status: Callable[[dict[str, Any]], None] | None = None,
) -> ExecutionReport:
    out = console or Console()

    def _emit(stage: str, **extra: Any) -> None:
        if on_status is not None:
            try:
                on_status({"stage": stage, **extra})
            except Exception:
                pass
    req_cfg = config["request"]
    warmup_cfg = config["warmup"]
    timing_cfg = config["timing"]
    burst_cfg = config["burst"]
    client_cfg = config["client"]
    log_cfg = config["logging"]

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
    spin_window_ms = float(timing_cfg.get("spin_window_ms", 120.0))
    warmup_lead_sec = max(0.0, float(warmup_cfg.get("warmup_lead_sec", 15.0)))
    keepalive_interval_sec = max(1.0, float(warmup_cfg.get("keepalive_interval_sec", 5.0)))
    final_heartbeat_lead_sec = max(0.8, float(warmup_cfg.get("final_heartbeat_lead_sec", 1.5)))
    burst_count = max(1, int(burst_cfg.get("burst_count", 4)))
    min_gap_ms = float(burst_cfg.get("min_gap_ms", 360.0))
    max_gap_ms = max(min_gap_ms, float(burst_cfg.get("max_gap_ms", 420.0)))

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

    with PreventSystemSleep(), HighResolutionTimer(1):
        with PersistentHTTPClient(
            backend=str(client_cfg.get("backend", "curl_cffi")),
            impersonate=str(client_cfg.get("impersonate", "chrome")),
            timeout_sec=float(client_cfg.get("timeout_sec", 10.0)),
            verify_tls=bool(client_cfg.get("verify_tls", True)),
            trust_env=bool(client_cfg.get("trust_env", False)),
            force_ipv4=bool(client_cfg.get("force_ipv4", True)),
            tcp_nodelay=bool(client_cfg.get("tcp_nodelay", True)),
            preconfigure_handle=bool(client_cfg.get("preconfigure_handle", True)),
            target_url=order_url,
        ) as client:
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
                if not skip_ntp_sync and ntp_offset_override is None and (warmup_epoch - now_ntp) > 25.0:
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

            def _do_warmup_probe() -> tuple[HTTPResponseData, float]:
                t_start = time.perf_counter()
                resp_w = client.send(warmup_method, warmup_url, headers=warmup_headers)
                return resp_w, (time.perf_counter() - t_start) * 1000.0

            heartbeats_sent = 0
            warm_keepalive_rtt_ms: float | None = None
            conn_closed_warn = False

            try:
                warm_resp, warm_rtt_ms = _do_warmup_probe()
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
            except Exception as exc:
                warmup_result = WarmupResult(
                    url=warmup_url,
                    method=warmup_method,
                    status_code=None,
                    rtt_ms=None,
                    error=str(exc),
                )
                out.print(f"[yellow]Pre-warm failed (continuing):[/yellow] {exc}")

            # Multi-stage keep-alive heartbeats when warmup_lead_sec > 3.0s
            # Keeps LB keep-alive, TCP cwnd, and Wi-Fi/LTE radio awake right up to T - 1.5s.
            if warmup_lead_sec > 3.0 and warmup_result is not None and warmup_result.error is None:
                heartbeat_epochs: list[float] = []
                final_hb_epoch = target_epoch - min(final_heartbeat_lead_sec, warmup_lead_sec - 1.0)
                if final_hb_epoch > _current_ntp_epoch() + 0.5:
                    t_cursor = _current_ntp_epoch() + keepalive_interval_sec
                    while t_cursor < final_hb_epoch - 1.5:
                        heartbeat_epochs.append(t_cursor)
                        t_cursor += keepalive_interval_sec
                    heartbeat_epochs.append(final_hb_epoch)

                for hb_epoch in heartbeat_epochs:
                    if hb_epoch > _current_ntp_epoch() + 0.05:
                        _wait_until_ntp_epoch(hb_epoch, spin_ms=20.0)
                    if target_epoch - _current_ntp_epoch() < 0.6:
                        break
                    try:
                        hb_resp, hb_rtt_ms = _do_warmup_probe()
                        heartbeats_sent += 1
                        warm_keepalive_rtt_ms = hb_rtt_ms
                        warmup_result.warm_rtt_ms = warm_keepalive_rtt_ms
                        warmup_result.heartbeats_count = heartbeats_sent
                        if hb_resp.headers.get("x-connection-id"):
                            warmup_result.connection_id = hb_resp.headers.get("x-connection-id")
                    except Exception:
                        pass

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
                remaining_sec=round(max(0.0, remaining_to_target), 3),
                burst_count=burst_count,
                backend=backend_name,
            )
            out.print(
                f"[bold green]Armed:[/bold green] {burst_count} sequential {method} requests "
                f"starting at {target_time_str} (in {max(0.0, remaining_to_target):.3f}s)"
            )

            while True:
                rem = target_epoch - _current_ntp_epoch()
                if rem <= 1.0:
                    break
                time.sleep(min(rem - 0.8, 0.5))

            anchor_ntp_epoch, anchor_perf = _anchor_ntp_perf()
            target_perf = anchor_perf + (target_epoch - anchor_ntp_epoch)

            prev_sent_perf: float | None = None
            ntp_offset_ms = ntp_offset_sec * 1000.0

            for idx in range(burst_count):
                if idx == 0:
                    scheduled_perf = target_perf
                else:
                    assert prev_sent_perf is not None
                    gap_ms = rng.uniform(min_gap_ms, max_gap_ms)
                    scheduled_perf = prev_sent_perf + (gap_ms / 1000.0)

                # Pre-configure libcurl handle BEFORE spinning so trigger executes c.perform() directly
                client.prepare_request(
                    method,
                    order_url,
                    headers=req_headers,
                    body_bytes=body_bytes,
                )

                if time.perf_counter() < scheduled_perf:
                    precise_wait_perf(scheduled_perf, spin_window_ms=spin_window_ms)

                sent_perf = time.perf_counter()
                dns_ms: float | None = None
                connect_ms: float | None = None
                tls_ms: float | None = None
                pretransfer_ms: float | None = None
                ttfb_ms: float | None = None
                num_connects: int | None = None
                http_version: str | None = None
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
                est_arrival_epoch = actual_sent_ntp_epoch + (rtt_ms / 2000.0)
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
                    )
                )
                prev_sent_perf = sent_perf

    resolved_log_path = log_path or _resolve_log_path(str(log_cfg.get("log_dir", "logs")))
    _write_jsonl_log(records, resolved_log_path)

    report = ExecutionReport(
        backend=backend_name,
        target_epoch=target_epoch,
        target_time_str=target_time_str,
        ntp_sync=ntp_sync_result,
        warmup=warmup_result,
        records=records,
        log_path=resolved_log_path,
    )
    print_execution_summary(report, console=out)
    _emit(
        "completed",
        log_path=str(resolved_log_path),
        record_count=len(records),
    )
    return report
