from __future__ import annotations

import ctypes
import gc
import math
import socket
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import Any, Callable
from urllib.parse import urlparse

import ntplib

DEFAULT_NTP_SERVERS: tuple[str, ...] = (
    "pool.ntp.org",
    "time.google.com",
    "time.cloudflare.com",
    "ir.pool.ntp.org",
)


@dataclass(slots=True)
class NTPServerSample:
    server: str
    success: bool
    offset_sec: float | None = None
    delay_sec: float | None = None
    stratum: int | None = None
    error: str | None = None
    samples_taken: int = 1
    rejected_outlier: bool = False
    synced_perf: float | None = None
    synced_wall: float | None = None


@dataclass(slots=True)
class NTPSyncResult:
    median_offset_sec: float
    samples: list[NTPServerSample] = field(default_factory=list)
    successful_count: int = 0
    synced_at_epoch: float = 0.0
    synced_perf: float = 0.0
    synced_ntp_epoch: float = 0.0
    best_delay_ms: float | None = None
    outliers_filtered: int = 0

    @property
    def median_offset_ms(self) -> float:
        return self.median_offset_sec * 1000.0

    def ntp_now(self) -> float:
        if self.synced_perf > 0.0 and self.synced_ntp_epoch > 0.0:
            return self.synced_ntp_epoch + (time.perf_counter() - self.synced_perf)
        return time.time() + self.median_offset_sec

    def anchor(self) -> tuple[float, float]:
        """Returns (anchor_ntp_epoch, anchor_perf) locked to monotonic perf_counter."""
        now_perf = time.perf_counter()
        if self.synced_perf > 0.0 and self.synced_ntp_epoch > 0.0:
            return self.synced_ntp_epoch + (now_perf - self.synced_perf), now_perf
        return time.time() + self.median_offset_sec, now_perf


@dataclass(slots=True)
class HTTPServerClockResult:
    url: str
    success: bool
    server_offset_sec: float | None = None
    server_vs_ntp_offset_sec: float | None = None
    estimated_error_ms: float | None = None
    avg_rtt_ms: float | None = None
    observed_server_sec: int | None = None
    probes_sent: int = 0
    method_used: str = "HEAD"
    error: str | None = None

    @property
    def server_offset_ms(self) -> float | None:
        return self.server_offset_sec * 1000.0 if self.server_offset_sec is not None else None

    @property
    def server_vs_ntp_offset_ms(self) -> float | None:
        if self.server_vs_ntp_offset_sec is not None:
            return self.server_vs_ntp_offset_sec * 1000.0
        return self.server_offset_ms


@dataclass(slots=True)
class RTTBenchmarkResult:
    url: str
    method: str
    cold_rtt_ms: float | None
    samples_ms: list[float]
    min_ms: float
    avg_ms: float
    p95_ms: float
    status_codes: list[int]


class HighResolutionTimer:
    """Temporarily raises Windows OS timer resolution to 1ms with guaranteed cleanup."""

    def __init__(self, period_ms: int = 1) -> None:
        self.period_ms = period_ms
        self._active = False
        self._winmm: Any = None

    def __enter__(self) -> HighResolutionTimer:
        if sys.platform == "win32":
            try:
                self._winmm = ctypes.windll.winmm
                res = self._winmm.timeBeginPeriod(self.period_ms)
                self._active = res == 0
            except OSError:
                self._active = False
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if self._active and self._winmm is not None:
            try:
                self._winmm.timeEndPeriod(self.period_ms)
            finally:
                self._active = False


class PreventSystemSleep:
    """Prevents Windows from entering idle sleep while waiting for a scheduled run."""

    ES_CONTINUOUS = 0x80000000
    ES_SYSTEM_REQUIRED = 0x00000001

    def __init__(self) -> None:
        self._active = False
        self._kernel32: Any = None

    def __enter__(self) -> PreventSystemSleep:
        if sys.platform == "win32":
            try:
                self._kernel32 = ctypes.windll.kernel32
                res = self._kernel32.SetThreadExecutionState(
                    self.ES_CONTINUOUS | self.ES_SYSTEM_REQUIRED
                )
                self._active = res != 0
            except OSError:
                self._active = False
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if self._active and self._kernel32 is not None:
            try:
                self._kernel32.SetThreadExecutionState(self.ES_CONTINUOUS)
            finally:
                self._active = False


def elevate_current_thread_priority() -> Callable[[], None]:
    """Elevates current Windows thread priority to THREAD_PRIORITY_HIGHEST.

    Returns a zero-argument restore callback (safe no-op on non-Windows platforms).
    """
    if sys.platform != "win32":
        return lambda: None

    THREAD_PRIORITY_HIGHEST = 2
    THREAD_PRIORITY_ERROR_RETURN = 0x7FFFFFFF
    try:
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.GetCurrentThread.argtypes = []
        kernel32.GetCurrentThread.restype = ctypes.c_void_p
        kernel32.GetThreadPriority.argtypes = [ctypes.c_void_p]
        kernel32.GetThreadPriority.restype = ctypes.c_int
        kernel32.SetThreadPriority.argtypes = [ctypes.c_void_p, ctypes.c_int]
        kernel32.SetThreadPriority.restype = ctypes.c_int

        thread_handle = kernel32.GetCurrentThread()
        prev_prio = int(kernel32.GetThreadPriority(thread_handle))
        ok = bool(kernel32.SetThreadPriority(thread_handle, THREAD_PRIORITY_HIGHEST))
        if not ok or prev_prio == THREAD_PRIORITY_ERROR_RETURN:
            return lambda: None

        def _restore() -> None:
            try:
                kernel32.SetThreadPriority(kernel32.GetCurrentThread(), prev_prio)
            except OSError:
                pass

        return _restore
    except OSError:
        return lambda: None


class HighPriorityExecution:
    """Temporarily elevates Windows process (HIGH_PRIORITY_CLASS) and thread priority."""

    HIGH_PRIORITY_CLASS = 0x00000080

    def __init__(self) -> None:
        self._kernel32: Any = None
        self._prev_proc_prio: int | None = None
        self._restore_thread: Callable[[], None] = lambda: None

    def __enter__(self) -> HighPriorityExecution:
        if sys.platform == "win32":
            try:
                k32 = ctypes.WinDLL("kernel32", use_last_error=True)
                k32.GetCurrentProcess.argtypes = []
                k32.GetCurrentProcess.restype = ctypes.c_void_p
                k32.GetPriorityClass.argtypes = [ctypes.c_void_p]
                k32.GetPriorityClass.restype = ctypes.c_uint32
                k32.SetPriorityClass.argtypes = [ctypes.c_void_p, ctypes.c_uint32]
                k32.SetPriorityClass.restype = ctypes.c_int
                self._kernel32 = k32

                proc_handle = k32.GetCurrentProcess()
                prev = int(k32.GetPriorityClass(proc_handle))
                if prev != 0 and prev != self.HIGH_PRIORITY_CLASS:
                    if k32.SetPriorityClass(proc_handle, self.HIGH_PRIORITY_CLASS):
                        self._prev_proc_prio = prev
            except OSError:
                self._prev_proc_prio = None
            self._restore_thread = elevate_current_thread_priority()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        try:
            self._restore_thread()
        finally:
            if self._prev_proc_prio is not None and self._kernel32 is not None:
                try:
                    proc_handle = self._kernel32.GetCurrentProcess()
                    self._kernel32.SetPriorityClass(proc_handle, self._prev_proc_prio)
                except OSError:
                    pass
                finally:
                    self._prev_proc_prio = None


class PauseGC:
    """Runs a clean GC cycle once and disables Python GC during the critical firing window."""

    def __init__(self) -> None:
        self._was_enabled = False

    def __enter__(self) -> PauseGC:
        self._was_enabled = gc.isenabled()
        if self._was_enabled:
            gc.collect()
            gc.disable()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if self._was_enabled:
            gc.enable()


def _query_single_ntp(
    server: str,
    timeout_sec: float,
    samples: int = 5,
    sample_gap_sec: float = 0.05,
) -> NTPServerSample:
    client = ntplib.NTPClient()
    attempts = max(1, int(samples))
    best: NTPServerSample | None = None
    last_error: str | None = None
    consecutive_failures = 0

    for i in range(attempts):
        try:
            response = client.request(server, version=3, timeout=timeout_sec)
            perf_now = time.perf_counter()
            wall_now = time.time()
            delay = float(response.delay)
            candidate = NTPServerSample(
                server=server,
                success=True,
                offset_sec=float(response.offset),
                delay_sec=delay,
                stratum=int(response.stratum),
                samples_taken=i + 1,
                synced_perf=perf_now,
                synced_wall=wall_now,
            )
            consecutive_failures = 0
            if best is None or (best.delay_sec is not None and delay < best.delay_sec):
                best = candidate
        except socket.gaierror as exc:
            last_error = str(exc)
            break
        except Exception as exc:
            last_error = str(exc)
            consecutive_failures += 1
            if best is None and consecutive_failures >= 2:
                break

        if i + 1 < attempts and sample_gap_sec > 0.0:
            time.sleep(sample_gap_sec)

    if best is not None:
        best.samples_taken = attempts
        return best

    return NTPServerSample(
        server=server,
        success=False,
        error=last_error or "NTP query failed",
        samples_taken=attempts,
    )


def sync_ntp_offset(
    servers: list[str] | tuple[str, ...] = DEFAULT_NTP_SERVERS,
    timeout_sec: float = 2.0,
    *,
    samples_per_server: int = 5,
) -> NTPSyncResult:
    server_list = list(servers) if servers else list(DEFAULT_NTP_SERVERS)
    samples: list[NTPServerSample] = []

    with ThreadPoolExecutor(max_workers=len(server_list)) as pool:
        future_map = {
            pool.submit(
                _query_single_ntp,
                srv,
                timeout_sec,
                samples_per_server,
            ): srv
            for srv in server_list
        }
        for future in as_completed(future_map):
            samples.append(future.result())

    order_index = {srv: i for i, srv in enumerate(server_list)}
    samples.sort(key=lambda s: order_index.get(s.server, 999))

    valid_samples = [
        s
        for s in samples
        if s.success and s.offset_sec is not None and s.delay_sec is not None
    ]

    outliers_filtered = 0
    best_delay_ms: float | None = None
    inliers: list[NTPServerSample] = []

    if valid_samples:
        d_min = min(float(s.delay_sec) for s in valid_samples if s.delay_sec is not None)
        best_delay_ms = d_min * 1000.0
        delay_limit = max(d_min * 2.5, d_min + 0.15)

        for s in valid_samples:
            if s.delay_sec is not None and s.delay_sec <= delay_limit:
                inliers.append(s)
            else:
                s.rejected_outlier = True
                outliers_filtered += 1

        if not inliers:
            best_single = min(
                valid_samples,
                key=lambda s: s.delay_sec if s.delay_sec is not None else float("inf"),
            )
            best_single.rejected_outlier = False
            inliers = [best_single]
            outliers_filtered = max(0, len(valid_samples) - 1)

        # Secondary offset-consistency check when >= 3 inliers remain
        if len(inliers) >= 3:
            prelim_med = float(
                statistics.median(s.offset_sec for s in inliers if s.offset_sec is not None)
            )
            tight = [
                s
                for s in inliers
                if s.offset_sec is not None and abs(s.offset_sec - prelim_med) <= 0.100
            ]
            if len(tight) >= 2 and len(tight) < len(inliers):
                tight_ids = {id(s) for s in tight}
                for s in inliers:
                    if id(s) not in tight_ids:
                        s.rejected_outlier = True
                        outliers_filtered += 1
                inliers = tight

    now_perf = time.perf_counter()
    now_wall = time.time()

    if inliers:
        valid_offsets = [float(s.offset_sec) for s in inliers if s.offset_sec is not None]
        median_offset = float(statistics.median(valid_offsets))
        projected_epochs = [
            (float(s.synced_wall) + float(s.offset_sec)) + (now_perf - float(s.synced_perf))
            for s in inliers
            if s.synced_wall is not None and s.synced_perf is not None and s.offset_sec is not None
        ]
        synced_ntp_epoch = (
            float(statistics.median(projected_epochs))
            if projected_epochs
            else (now_wall + median_offset)
        )
    else:
        median_offset = 0.0
        synced_ntp_epoch = now_wall

    return NTPSyncResult(
        median_offset_sec=median_offset,
        samples=samples,
        successful_count=len(valid_samples),
        synced_at_epoch=now_wall,
        synced_perf=now_perf,
        synced_ntp_epoch=synced_ntp_epoch,
        best_delay_ms=best_delay_ms,
        outliers_filtered=outliers_filtered,
    )


def probe_http_server_clock(
    session: Any,
    url: str,
    *,
    method: str = "HEAD",
    headers: dict[str, str] | None = None,
    timeout_sec: float = 5.0,
    max_probes: int = 90,
    max_wait_sec: float = 2.4,
    probe_interval_sec: float = 0.030,
    ntp_sync: NTPSyncResult | None = None,
    ntp_offset_sec: float = 0.0,
) -> HTTPServerClockResult:
    """Estimates target HTTP server clock offset vs NTP by detecting a 1-second Date rollover.

    Uses monotonic time.perf_counter() anchored to NTP for immune-to-step timing,
    automatically falls back from HEAD to GET if Date header is missing or 405,
    and tightens probing around the predicted rollover for ~10-20ms precision.
    """
    req_headers = dict(headers or {})
    active_method = method.upper().strip() or "HEAD"
    if ntp_sync is not None:
        anchor_ntp, anchor_perf = ntp_sync.anchor()
        anchor_wall = anchor_ntp - ntp_sync.median_offset_sec
    else:
        anchor_perf = time.perf_counter()
        anchor_wall = time.time()
        anchor_ntp = anchor_wall + ntp_offset_sec

    start_perf = time.perf_counter()
    prev_sec: int | None = None
    prev_mid_ntp: float | None = None
    prev_mid_wall: float | None = None
    probes_sent = 0
    rtts_ms: list[float] = []
    tried_get_fallback = active_method == "GET"

    def _send_probe(probe_method: str) -> tuple[Any, float, float]:
        p0 = time.perf_counter()
        resp = session.request(probe_method, url, headers=req_headers, timeout=timeout_sec)
        p1 = time.perf_counter()
        return resp, p0, p1

    try:
        for _ in range(max(4, max_probes)):
            if probes_sent > 1 and (time.perf_counter() - start_perf) >= max_wait_sec:
                break
            resp, p0, p1 = _send_probe(active_method)
            probes_sent += 1
            rtt_ms = (p1 - p0) * 1000.0
            rtts_ms.append(rtt_ms)

            date_hdr = resp.headers.get("date") or resp.headers.get("Date")
            if (not date_hdr or int(resp.status_code) in (405, 501)) and not tried_get_fallback:
                tried_get_fallback = True
                active_method = "GET"
                resp, p0, p1 = _send_probe(active_method)
                probes_sent += 1
                rtt_ms = (p1 - p0) * 1000.0
                rtts_ms.append(rtt_ms)
                date_hdr = resp.headers.get("date") or resp.headers.get("Date")

            if not date_hdr:
                return HTTPServerClockResult(
                    url=url,
                    success=False,
                    probes_sent=probes_sent,
                    method_used=active_method,
                    error="Server response did not include a Date header.",
                )

            server_sec = int(parsedate_to_datetime(str(date_hdr)).timestamp())
            mid_perf = (p0 + p1) / 2.0
            mid_ntp = anchor_ntp + (mid_perf - anchor_perf)
            mid_wall = anchor_wall + (mid_perf - anchor_perf)

            if prev_sec is not None and server_sec == prev_sec + 1 and prev_mid_ntp is not None and prev_mid_wall is not None:
                edge_ntp = (prev_mid_ntp + mid_ntp) / 2.0
                edge_wall = (prev_mid_wall + mid_wall) / 2.0
                avg_rtt = statistics.fmean(rtts_ms) if rtts_ms else rtt_ms
                bracket_half_ms = ((mid_ntp - prev_mid_ntp) / 2.0) * 1000.0
                edge_uncertainty_ms = bracket_half_ms + (avg_rtt / 2.0)
                offset_vs_ntp = float(server_sec) - edge_ntp
                offset_vs_wall = float(server_sec) - edge_wall
                return HTTPServerClockResult(
                    url=url,
                    success=True,
                    server_offset_sec=offset_vs_wall,
                    server_vs_ntp_offset_sec=offset_vs_ntp,
                    estimated_error_ms=edge_uncertainty_ms,
                    avg_rtt_ms=avg_rtt,
                    observed_server_sec=server_sec,
                    probes_sent=probes_sent,
                    method_used=active_method,
                )

            prev_sec = server_sec
            prev_mid_ntp = mid_ntp
            prev_mid_wall = mid_wall

            # Adaptive interval: tighter polling when RTT is low so rollover bracket stays narrow
            avg_so_far = statistics.fmean(rtts_ms[-4:])
            sleep_sec = probe_interval_sec
            if avg_so_far < 15.0:
                sleep_sec = min(probe_interval_sec, 0.018)
            elif avg_so_far > 80.0:
                sleep_sec = max(probe_interval_sec, 0.045)
            time.sleep(sleep_sec)

        return HTTPServerClockResult(
            url=url,
            success=False,
            probes_sent=probes_sent,
            method_used=active_method,
            avg_rtt_ms=statistics.fmean(rtts_ms) if rtts_ms else None,
            error="Did not observe a clean 1-second Date header rollover within probe budget.",
        )
    except Exception as exc:
        return HTTPServerClockResult(
            url=url,
            success=False,
            probes_sent=probes_sent,
            method_used=active_method,
            error=str(exc),
        )


def precise_wait_perf(deadline: float, spin_window_ms: float = 120.0) -> float:
    """Hybrid sleep + busy-wait targeting an exact time.perf_counter() deadline."""
    spin_window_sec = max(0.005, spin_window_ms / 1000.0)

    while True:
        remaining = deadline - time.perf_counter()
        if remaining <= spin_window_sec:
            break
        sleep_dur = min(remaining - spin_window_sec, 0.5)
        if sleep_dur > 0.001:
            time.sleep(sleep_dur)

    while time.perf_counter() < deadline:
        pass

    return time.perf_counter()


def precise_wait_until(
    target_epoch: float,
    ntp_offset: float = 0.0,
    spin_window_ms: float = 120.0,
) -> float:
    """Hybrid sleep + busy-wait until NTP-adjusted epoch time reaches target_epoch."""
    while True:
        remaining = target_epoch - (time.time() + ntp_offset)
        if remaining <= 1.0:
            break
        time.sleep(min(remaining - 0.8, 0.5))

    anchor_ntp = time.time() + ntp_offset
    anchor_perf = time.perf_counter()
    deadline_perf = anchor_perf + (target_epoch - anchor_ntp)
    woke_perf = precise_wait_perf(deadline_perf, spin_window_ms=spin_window_ms)
    return anchor_ntp + (woke_perf - anchor_perf)


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (pct / 100.0) * (len(ordered) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return ordered[low]
    weight = rank - low
    return ordered[low] * (1.0 - weight) + ordered[high] * weight


def derive_base_url(url: str) -> str:
    parsed = urlparse(url)
    return f"{parsed.scheme}://{parsed.netloc}/"


def benchmark_host_rtt(
    session: Any,
    url: str,
    method: str = "GET",
    headers: dict[str, str] | None = None,
    count: int = 5,
    timeout_sec: float = 10.0,
) -> RTTBenchmarkResult:
    req_headers = dict(headers or {})
    cold_rtt_ms: float | None = None
    samples_ms: list[float] = []
    status_codes: list[int] = []

    t0 = time.perf_counter()
    cold_resp = session.request(method, url, headers=req_headers, timeout=timeout_sec)
    cold_rtt_ms = (time.perf_counter() - t0) * 1000.0
    status_codes.append(int(cold_resp.status_code))

    for _ in range(max(1, count)):
        t_start = time.perf_counter()
        resp = session.request(method, url, headers=req_headers, timeout=timeout_sec)
        elapsed_ms = (time.perf_counter() - t_start) * 1000.0
        samples_ms.append(elapsed_ms)
        status_codes.append(int(resp.status_code))

    return RTTBenchmarkResult(
        url=url,
        method=method,
        cold_rtt_ms=cold_rtt_ms,
        samples_ms=samples_ms,
        min_ms=min(samples_ms),
        avg_ms=statistics.fmean(samples_ms),
        p95_ms=percentile(samples_ms, 95.0),
        status_codes=status_codes,
    )


def parse_target_time(
    target_time_str: str,
    ntp_offset: float = 0.0,
    reference_epoch: float | None = None,
    allow_past_rollover: bool = True,
) -> float:
    text = target_time_str.strip()
    now_ntp = reference_epoch if reference_epoch is not None else (time.time() + ntp_offset)

    if text.startswith("+"):
        return now_ntp + float(text[1:])

    now_dt = datetime.fromtimestamp(now_ntp)
    for fmt in ("%H:%M:%S.%f", "%H:%M:%S"):
        try:
            parsed = datetime.strptime(text, fmt)
            target_dt = now_dt.replace(
                hour=parsed.hour,
                minute=parsed.minute,
                second=parsed.second,
                microsecond=parsed.microsecond,
            )
            if allow_past_rollover and target_dt.timestamp() <= now_ntp:
                target_dt += timedelta(days=1)
            return target_dt.timestamp()
        except ValueError:
            continue

    raise ValueError(
        f"Invalid target_time '{target_time_str}'. Expected HH:MM:SS.mmm, HH:MM:SS, or +seconds."
    )


def format_epoch_hms(epoch: float) -> str:
    dt = datetime.fromtimestamp(epoch)
    return dt.strftime("%H:%M:%S.") + f"{dt.microsecond // 1000:03d}"


def format_epoch_iso(epoch: float) -> str:
    dt = datetime.fromtimestamp(epoch)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.") + f"{dt.microsecond // 1000:03d}"
