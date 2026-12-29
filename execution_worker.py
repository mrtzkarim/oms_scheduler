"""Isolated subprocess worker for live and mock OMS scheduled executions.

Running scheduled bursts in a separate OS process keeps the 120ms busy-wait loop
free from HTTP server / GIL contention and allows immediate cancellation prior to firing.
"""

from __future__ import annotations

import argparse
import copy
import json
import sys
from pathlib import Path
from typing import Any

from rich.console import Console

from calibrator import CalibrationResult, analyze_log_file
from clock_sync import format_epoch_hms, format_epoch_iso
from config_manager import (
    DEFAULT_CONFIG_PATH,
    build_account_execution_config,
    get_selected_accounts,
    load_config,
)
from mock_server import MockOMSServer
from scheduler import (
    ExecutionReport,
    execute_multi_account_burst,
    execute_scheduled_burst,
)


def _emit_event(event: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(event, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def serialize_calibration(result: CalibrationResult) -> dict[str, Any]:
    return {
        "log_file": result.log_path.name,
        "log_path": str(result.log_path),
        "status": result.status,
        "avg_rtt_ms": round(result.avg_rtt_ms, 2),
        "network_rtt_ms": (
            round(result.network_rtt_ms, 2) if result.network_rtt_ms is not None else None
        ),
        "one_way_ms": round(
            (result.network_rtt_ms if result.network_rtt_ms is not None else result.avg_rtt_ms)
            / 2.0,
            2,
        ),
        "safety_buffer_ms": round(result.safety_buffer_ms, 2),
        "window_start": (
            format_epoch_hms(result.window_start_epoch)
            if result.window_start_epoch is not None
            else None
        ),
        "window_end": (
            format_epoch_hms(result.window_end_epoch)
            if result.window_end_epoch is not None
            else None
        ),
        "window_width_ms": (
            round(result.window_width_ms, 2) if result.window_width_ms is not None else None
        ),
        "estimated_open_iso": (
            format_epoch_iso(result.estimated_open_epoch)
            if result.estimated_open_epoch is not None
            else None
        ),
        "estimated_open_hms": (
            format_epoch_hms(result.estimated_open_epoch)
            if result.estimated_open_epoch is not None
            else None
        ),
        "nominal_open_hms": (
            format_epoch_hms(result.nominal_open_epoch)
            if result.nominal_open_epoch is not None
            else None
        ),
        "oms_clock_offset_ms": (
            round(result.oms_clock_offset_ms, 2)
            if result.oms_clock_offset_ms is not None
            else None
        ),
        "recommended_target_ms": result.recommended_target_ms,
        "last_too_early_index": (
            result.last_too_early.request_index if result.last_too_early else None
        ),
        "first_accepted_index": (
            result.first_accepted.request_index if result.first_accepted else None
        ),
        "notes": result.notes,
        "entries": [
            {
                "request_index": e.request_index,
                "scheduled_hms": format_epoch_hms(e.scheduled_ntp_epoch),
                "sent_hms": format_epoch_hms(e.actual_sent_ntp_epoch),
                "estimated_arrival_hms": format_epoch_hms(e.estimated_arrival_ntp_epoch),
                "timing_error_ms": round(e.timing_error_ms, 3),
                "rtt_ms": round(e.rtt_ms, 2),
                "status_code": e.status_code,
                "classification": e.classification,
                "response_body": e.response_body,
            }
            for e in result.entries
        ],
    }


def serialize_report(report: ExecutionReport) -> dict[str, Any]:
    http_date = report.http_date_sync
    return {
        "account_id": report.account_id,
        "account_name": report.account_name,
        "broker": report.broker,
        "broker_label": report.broker_label,
        "backend": report.backend,
        "target_epoch": report.target_epoch,
        "target_time": report.target_time_str,
        "ntp_offset_ms": (
            round(report.ntp_sync.median_offset_ms, 3) if report.ntp_sync else 0.0
        ),
        "http_date_sync": (
            {
                "url": http_date.url,
                "success": http_date.success,
                "offset_ms": (
                    round(http_date.server_vs_ntp_offset_ms, 2)
                    if http_date.server_vs_ntp_offset_ms is not None
                    else None
                ),
                "error_ms": (
                    round(http_date.estimated_error_ms, 1)
                    if http_date.estimated_error_ms is not None
                    else None
                ),
                "probes_sent": http_date.probes_sent,
                "error": http_date.error,
            }
            if http_date is not None
            else None
        ),
        "applied_http_date_shift_ms": (
            round(report.applied_http_date_shift_ms, 2)
            if report.applied_http_date_shift_ms is not None
            else None
        ),
        "applied_rtt_shift_ms": (
            round(report.applied_rtt_shift_ms, 2)
            if report.applied_rtt_shift_ms is not None
            else None
        ),
        "oms_queue_lead_ms": round(report.oms_queue_lead_ms, 1),
        "stagger_offset_ms": round(report.stagger_offset_ms, 1),
        "warmup": (
            {
                "url": report.warmup.url,
                "method": report.warmup.method,
                "status_code": report.warmup.status_code,
                "rtt_ms": (
                    round(report.warmup.rtt_ms, 2)
                    if report.warmup.rtt_ms is not None
                    else None
                ),
                "connection_reused": report.warmup.connection_reused,
                "error": report.warmup.error,
            }
            if report.warmup
            else None
        ),
        "log_file": report.log_path.name if report.log_path else None,
        "log_path": str(report.log_path) if report.log_path else None,
        "stopped_early_after_index": report.stopped_early_after_index,
        "error": report.error,
        "records": [r.to_dict() for r in report.records],
    }


def _build_account_result_item(
    report: ExecutionReport,
    cfg: dict[str, Any],
    *,
    nominal_open_time: str | None = None,
) -> dict[str, Any]:
    cal_dict: dict[str, Any] | None = None
    if report.log_path is not None and report.records:
        try:
            cal = analyze_log_file(
                report.log_path,
                config=cfg,
                nominal_open_time=nominal_open_time,
            )
            cal_dict = serialize_calibration(cal)
        except Exception:
            cal_dict = None
    return {
        "account_id": report.account_id,
        "account_name": report.account_name,
        "broker": report.broker,
        "broker_label": report.broker_label,
        "report": serialize_report(report),
        "calibration": cal_dict,
    }


def _run_mock(
    config: dict[str, Any],
    open_in_sec: float,
    rate_limit_ms: float,
    account_ids: list[str] | None = None,
    server_offset_ms: float = 0.0,
) -> None:
    quiet_console = Console(quiet=True)
    run_cfg = copy.deepcopy(config)
    selected_accounts = get_selected_accounts(run_cfg, account_ids=account_ids)

    with MockOMSServer(
        open_in_sec=open_in_sec,
        rate_limit_ms=rate_limit_ms,
        server_offset_ms=server_offset_ms,
    ) as mock:
        target_epoch = mock.open_epoch - 0.180
        run_cfg["warmup"]["warmup_lead_sec"] = min(3.2 if run_cfg["timing"].get("http_date_sync") else 2.0, max(0.5, open_in_sec - 1.5))
        run_cfg["timing"]["target_time"] = format_epoch_hms(target_epoch)
        run_cfg["timing"]["oms_queue_lead_ms"] = 0.0
        run_cfg["burst"]["stop_on_success"] = False

        _emit_event(
            {
                "type": "status",
                "stage": "mock_started",
                "mock_url": mock.order_url,
                "mock_open_time": format_epoch_hms(mock.open_epoch),
                "target_epoch": target_epoch,
                "target_time": format_epoch_hms(target_epoch),
                "rate_limit_ms": rate_limit_ms,
                "accounts_count": len(selected_accounts) if selected_accounts else 1,
            }
        )

        if selected_accounts:
            mock_accounts: list[dict[str, Any]] = []
            for acc in selected_accounts:
                m_acc = copy.deepcopy(acc)
                m_acc["request"]["order_url"] = mock.order_url
                m_acc["request"]["method"] = "POST"
                m_acc["request"].setdefault("headers", {})["X-Account-Id"] = m_acc["id"]
                m_acc["warmup"]["warmup_url"] = mock.warmup_url
                m_acc["timing"]["oms_queue_lead_ms"] = 0.0
                m_acc["burst"]["stop_on_success"] = False
                mock_accounts.append(m_acc)

            multi = execute_multi_account_burst(
                run_cfg,
                mock_accounts,
                target_epoch=target_epoch,
                ntp_offset_override=0.0,
                skip_ntp_sync=True,
                console=quiet_console,
                on_status=lambda data: _emit_event({"type": "status", **data}),
            )
            account_results = [
                _build_account_result_item(
                    rep,
                    build_account_execution_config(run_cfg, acc),
                    nominal_open_time=format_epoch_hms(mock.open_epoch),
                )
                for rep, acc in zip(multi.reports, mock_accounts)
            ]
            first_item = account_results[0] if account_results else None
            _emit_event(
                {
                    "type": "result",
                    "mode": "mock",
                    "multi_account": len(account_results) > 1,
                    "report": first_item["report"] if first_item else None,
                    "calibration": first_item["calibration"] if first_item else None,
                    "account_results": account_results,
                }
            )
            return

        run_cfg["request"]["order_url"] = mock.order_url
        run_cfg["request"]["method"] = "POST"
        run_cfg["warmup"]["warmup_url"] = mock.warmup_url

        report = execute_scheduled_burst(
            run_cfg,
            target_epoch=target_epoch,
            ntp_offset_override=0.0,
            skip_ntp_sync=True,
            console=quiet_console,
            on_status=lambda data: _emit_event({"type": "status", **data}),
        )

        item = _build_account_result_item(
            report,
            run_cfg,
            nominal_open_time=format_epoch_hms(mock.open_epoch),
        )
        _emit_event(
            {
                "type": "result",
                "mode": "mock",
                "multi_account": False,
                "report": item["report"],
                "calibration": item["calibration"],
                "account_results": [item],
            }
        )


def _run_live(config: dict[str, Any], account_ids: list[str] | None = None) -> None:
    quiet_console = Console(quiet=True)
    selected_accounts = get_selected_accounts(config, account_ids=account_ids)
    _emit_event(
        {
            "type": "status",
            "stage": "syncing_ntp",
            "accounts_count": len(selected_accounts) if selected_accounts else 1,
        }
    )

    if selected_accounts:
        multi = execute_multi_account_burst(
            config,
            selected_accounts,
            console=quiet_console,
            on_status=lambda data: _emit_event({"type": "status", **data}),
        )
        account_results = [
            _build_account_result_item(rep, build_account_execution_config(config, acc))
            for rep, acc in zip(multi.reports, selected_accounts)
        ]
        first_item = account_results[0] if account_results else None
        _emit_event(
            {
                "type": "result",
                "mode": "live",
                "multi_account": len(account_results) > 1,
                "report": first_item["report"] if first_item else None,
                "calibration": first_item["calibration"] if first_item else None,
                "account_results": account_results,
            }
        )
        return

    report = execute_scheduled_burst(
        config,
        console=quiet_console,
        on_status=lambda data: _emit_event({"type": "status", **data}),
    )

    item = _build_account_result_item(report, config)
    _emit_event(
        {
            "type": "result",
            "mode": "live",
            "multi_account": False,
            "report": item["report"],
            "calibration": item["calibration"],
            "account_results": [item],
        }
    )


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8")
            except Exception:
                pass

    parser = argparse.ArgumentParser(description="OMS Scheduler isolated execution worker")
    parser.add_argument("--mode", choices=["mock", "live"], required=True)
    parser.add_argument("--config", default=str(DEFAULT_CONFIG_PATH))
    parser.add_argument("--open-in-sec", type=float, default=5.0)
    parser.add_argument("--rate-limit-ms", type=float, default=350.0)
    parser.add_argument("--server-offset-ms", type=float, default=0.0)
    parser.add_argument("--account-ids", default="", help="Comma-separated account IDs to execute")
    args = parser.parse_args()

    account_ids = (
        [x.strip() for x in args.account_ids.split(",") if x.strip()]
        if args.account_ids.strip()
        else None
    )

    try:
        config = load_config(Path(args.config))
        if args.mode == "mock":
            _run_mock(
                config,
                open_in_sec=args.open_in_sec,
                rate_limit_ms=args.rate_limit_ms,
                account_ids=account_ids,
                server_offset_ms=args.server_offset_ms,
            )
        else:
            _run_live(config, account_ids=account_ids)
        return 0
    except KeyboardInterrupt:
        _emit_event({"type": "cancelled", "message": "اجرا توسط کاربر لغو شد."})
        return 130
    except Exception as exc:
        _emit_event({"type": "error", "message": str(exc)})
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
