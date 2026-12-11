from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Mapping

from .client import OKXAPIError, ReadOnlyOKXClient


RECENT_FILLS_AGE = timedelta(days=3)
RECENT_BILLS_AGE = timedelta(days=7)
RECENT_ORDERS_AGE = timedelta(days=7)
MAX_ROLLING_HISTORY_AGE = timedelta(days=90)
ALGO_ORDER_TYPES = "conditional,oco"
ALGO_HISTORY_STATES = ("effective", "canceled", "order_failed")
ALGO_HISTORY_RETENTION = timedelta(days=90)
ALGO_REQUEST_INTERVAL_SECONDS = 0.11


@dataclass(frozen=True)
class TimeWindow:
    start: datetime
    end: datetime
    timezone: str

    def __post_init__(self) -> None:
        if self.start.tzinfo is None or self.end.tzinfo is None:
            raise ValueError("start 和 end 必须带时区")
        if self.start >= self.end:
            raise ValueError("start 必须早于 end")

    @property
    def start_ms(self) -> int:
        return int(self.start.timestamp() * 1000)

    @property
    def end_ms(self) -> int:
        return int(self.end.timestamp() * 1000)


def _stable_id(row: Mapping[str, Any], cursor_field: str) -> str:
    cursor = str(row.get(cursor_field, ""))
    if cursor:
        return f"{cursor_field}:{cursor}"
    return "fallback:" + "|".join(
        str(row.get(key, "")) for key in ("instId", "tradeId", "ordId", "fillTime", "ts", "subType")
    )


def paginate_backwards(
    client: ReadOnlyOKXClient,
    path: str,
    params: Mapping[str, Any],
    *,
    cursor_field: str,
    authenticated: bool = True,
    max_pages: int = 10_000,
    interval_seconds: float = 0.0,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    if interval_seconds < 0:
        raise ValueError("分页间隔不能为负数")
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    cursor: str | None = None
    pages = 0
    duplicates = 0
    termination_reason = ""

    for page_number in range(1, max_pages + 1):
        page_params = dict(params)
        if cursor:
            page_params["after"] = cursor
        page = client.get(path, page_params, authenticated=authenticated)
        pages = page_number
        if not page:
            termination_reason = "empty_page"
            break

        for row in page:
            row_id = _stable_id(row, cursor_field)
            if row_id in seen:
                duplicates += 1
                continue
            seen.add(row_id)
            rows.append(row)

        next_cursor = str(page[-1].get(cursor_field, ""))
        if not next_cursor:
            raise RuntimeError(f"{path} 最后一条记录缺少分页游标 {cursor_field}")
        if next_cursor == cursor:
            raise RuntimeError(f"{path} 分页游标停滞在 {cursor_field}={cursor}")
        cursor = next_cursor
        if interval_seconds:
            time.sleep(interval_seconds)
    else:
        raise RuntimeError(f"{path} 分页超过安全上限 {max_pages}")

    return rows, {
        "pages": pages,
        "rows_after_dedup": len(rows),
        "duplicates_removed": duplicates,
        "complete": termination_reason == "empty_page",
        "termination_reason": termination_reason,
    }


def fetch_pending_algo_orders(
    client: ReadOnlyOKXClient,
    *,
    inst_type: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Fetch every pending conditional/OCO algo order visible to the account."""
    params: dict[str, Any] = {
        "ordType": ALGO_ORDER_TYPES,
        "limit": 100,
    }
    if inst_type:
        params["instType"] = inst_type
    rows, pagination = paginate_backwards(
        client,
        "/api/v5/trade/orders-algo-pending",
        params,
        cursor_field="algoId",
        interval_seconds=ALGO_REQUEST_INTERVAL_SECONDS,
    )
    missing_algo_id = sum(not str(row.get("algoId", "")).strip() for row in rows)
    quality = {
        "ord_type": ALGO_ORDER_TYPES,
        "inst_type": inst_type,
        "request_interval_seconds": ALGO_REQUEST_INTERVAL_SECONDS,
        "pagination": pagination,
        "rows": len(rows),
        "rows_missing_algo_id": missing_algo_id,
        "complete": pagination.get("complete") is True and missing_algo_id == 0,
    }
    return rows, quality


def _fetch_algo_history_state(
    client: ReadOnlyOKXClient,
    state: str,
    *,
    inst_type: str | None,
    minimum_c_time_ms: int,
    max_pages: int = 10_000,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    cursor: str | None = None
    pages = 0
    duplicates = 0
    missing_c_time = 0
    missing_algo_id = 0
    termination_reason = ""

    for page_number in range(1, max_pages + 1):
        params: dict[str, Any] = {
            "ordType": ALGO_ORDER_TYPES,
            "state": state,
            "limit": 100,
        }
        if inst_type:
            params["instType"] = inst_type
        if cursor:
            params["after"] = cursor
        try:
            page = client.get("/api/v5/trade/orders-algo-history", params)
        finally:
            # The endpoint is limited to 20 requests per two seconds. Sleeping
            # after every attempt also spaces transitions between state streams.
            time.sleep(ALGO_REQUEST_INTERVAL_SECONDS)
        pages = page_number
        if not page:
            termination_reason = "empty_page"
            break

        page_c_times: list[int] = []
        page_has_invalid_c_time = False
        for row in page:
            c_time = str(row.get("cTime", ""))
            if c_time.isdigit():
                page_c_times.append(int(c_time))
            else:
                page_has_invalid_c_time = True
                missing_c_time += 1
            if not str(row.get("algoId", "")).strip():
                missing_algo_id += 1
            row_id = _stable_id(row, "algoId")
            if row_id in seen:
                duplicates += 1
                continue
            seen.add(row_id)
            rows.append(row)

        next_cursor = str(page[-1].get("algoId", ""))
        if not next_cursor:
            raise RuntimeError("/api/v5/trade/orders-algo-history 最后一条记录缺少分页游标 algoId")
        if next_cursor == cursor:
            raise RuntimeError(
                f"/api/v5/trade/orders-algo-history 分页游标停滞在 state={state}, algoId={cursor}"
            )
        cursor = next_cursor

        if (
            page_c_times
            and not page_has_invalid_c_time
            and all(value < minimum_c_time_ms for value in page_c_times)
        ):
            termination_reason = "page_before_c_time_cutoff"
            break
    else:
        raise RuntimeError(
            f"/api/v5/trade/orders-algo-history state={state} 分页超过安全上限 {max_pages}"
        )

    return rows, {
        "pages": pages,
        "rows_after_dedup": len(rows),
        "duplicates_removed": duplicates,
        "rows_missing_c_time": missing_c_time,
        "rows_missing_algo_id": missing_algo_id,
        "minimum_c_time_ms": minimum_c_time_ms,
        "complete": termination_reason == "empty_page",
        "complete_for_window": (
            termination_reason in {"empty_page", "page_before_c_time_cutoff"}
            and missing_c_time == 0
            and missing_algo_id == 0
        ),
        "termination_reason": termination_reason,
    }


def fetch_algo_order_history(
    client: ReadOnlyOKXClient,
    window: TimeWindow,
    *,
    inst_type: str | None = None,
    server_now: datetime | None = None,
    minimum_c_time_ms: int | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """Fetch terminal conditional/OCO algos created in a half-open time window."""
    if minimum_c_time_ms is not None and (
        isinstance(minimum_c_time_ms, bool)
        or not isinstance(minimum_c_time_ms, int)
        or minimum_c_time_ms < 0
    ):
        raise ValueError("minimum_c_time_ms 必须是非负整数")
    as_of = server_now or datetime.now(timezone.utc)
    if as_of.tzinfo is None:
        raise ValueError("server_now 必须带时区")
    effective_start_ms = max(window.start_ms, minimum_c_time_ms or window.start_ms)
    if effective_start_ms >= window.end_ms:
        raise ValueError("minimum_c_time_ms 必须早于窗口结束时间")
    if effective_start_ms < int((as_of - ALGO_HISTORY_RETENTION).timestamp() * 1000):
        raise ValueError("OKX algo 历史接口只承诺最近 3 个月；当前按 90 天上限拒绝更早窗口")

    all_rows: list[tuple[str, dict[str, Any]]] = []
    by_state: dict[str, dict[str, Any]] = {}
    errors: list[dict[str, str]] = []
    for state in ALGO_HISTORY_STATES:
        try:
            state_rows, state_quality = _fetch_algo_history_state(
                client,
                state,
                inst_type=inst_type,
                minimum_c_time_ms=effective_start_ms,
            )
        except OKXAPIError as exc:
            errors.append({"state": state, "code": exc.code})
            continue
        all_rows.extend((state, row) for row in state_rows)
        by_state[state] = state_quality

    deduped: dict[str, dict[str, Any]] = {}
    cross_state_duplicates = 0
    for _, row in all_rows:
        row_id = _stable_id(row, "algoId")
        if row_id in deduped:
            cross_state_duplicates += 1
            continue
        deduped[row_id] = row

    available = list(deduped.values())
    missing_c_time = sum(not str(row.get("cTime", "")).isdigit() for row in available)
    missing_algo_id = sum(not str(row.get("algoId", "")).strip() for row in available)
    exact = [
        row
        for row in available
        if str(row.get("cTime", "")).isdigit()
        and effective_start_ms <= int(row["cTime"]) < window.end_ms
    ]
    exact.sort(key=lambda row: (int(row.get("cTime", 0)), str(row.get("algoId", ""))))
    state_requests_complete = not errors and set(by_state) == set(ALGO_HISTORY_STATES)
    fully_exhausted = state_requests_complete and all(
        item.get("complete") is True for item in by_state.values()
    )
    window_complete = state_requests_complete and all(
        item.get("complete_for_window") is True for item in by_state.values()
    )
    quality = {
        "ord_type": ALGO_ORDER_TYPES,
        "states_requested": list(ALGO_HISTORY_STATES),
        "inst_type": inst_type,
        "window_start_ms": window.start_ms,
        "effective_start_ms": effective_start_ms,
        "window_end_ms": window.end_ms,
        "minimum_c_time_ms": minimum_c_time_ms,
        "filter_semantics": "effective_start_ms <= cTime < window_end_ms",
        "timestamp_basis": "cTime (algo creation time)",
        "retention_note": "OKX orders-algo-history promises the most recent 3 months only",
        "request_interval_seconds": ALGO_REQUEST_INTERVAL_SECONDS,
        "by_state": by_state,
        "errors": errors,
        "rows_examined_after_cross_state_dedup": len(available),
        "rows_in_exact_c_time_window": len(exact),
        "cross_state_duplicates_removed": cross_state_duplicates,
        "rows_missing_c_time": missing_c_time,
        "rows_missing_algo_id": missing_algo_id,
        "api_complete": state_requests_complete,
        "complete": fully_exhausted and missing_c_time == 0 and missing_algo_id == 0,
        "complete_for_window": (window_complete and missing_c_time == 0 and missing_algo_id == 0),
    }
    return exact, quality


def _recent_fills(
    client: ReadOnlyOKXClient,
    *,
    inst_type: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    params: dict[str, Any] = {"limit": 100}
    if inst_type:
        params["instType"] = inst_type
    return paginate_backwards(
        client,
        "/api/v5/trade/fills",
        params,
        cursor_field="billId",
        interval_seconds=0.04,
    )


def _historical_fills(
    client: ReadOnlyOKXClient,
    *,
    inst_types: tuple[str, ...] = ("SWAP",),
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    by_inst_type: dict[str, dict[str, Any]] = {}
    errors: list[dict[str, str]] = []
    for inst_type in inst_types:
        try:
            page_rows, page_quality = paginate_backwards(
                client,
                "/api/v5/trade/fills-history",
                {"instType": inst_type, "limit": 100},
                cursor_field="billId",
                interval_seconds=0.21,
            )
        except OKXAPIError as exc:
            errors.append({"instType": inst_type, "code": exc.code})
            continue
        rows.extend(page_rows)
        by_inst_type[inst_type] = page_quality
    return rows, {
        "by_inst_type": by_inst_type,
        "errors": errors,
        "complete": not errors
        and all(item.get("complete") is True for item in by_inst_type.values()),
    }


def fetch_fills(
    client: ReadOnlyOKXClient,
    window: TimeWindow,
    *,
    server_now: datetime | None = None,
    inst_types: tuple[str, ...] = ("SWAP",),
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    as_of = server_now or datetime.now(timezone.utc)
    recent_cutoff_ms = int((as_of - RECENT_FILLS_AGE).timestamp() * 1000)
    source_rows: list[tuple[str, list[dict[str, Any]]]] = []
    sources: dict[str, Any] = {}
    if window.start_ms < recent_cutoff_ms:
        history_rows, history_quality = _historical_fills(client, inst_types=inst_types)
        source_rows.append(("fills-history", history_rows))
        sources["fills-history"] = history_quality
    if window.end_ms > recent_cutoff_ms:
        recent_rows, recent_quality = _recent_fills(
            client, inst_type=inst_types[0] if len(inst_types) == 1 else None
        )
        source_rows.append(("fills", recent_rows))
        sources["fills"] = recent_quality

    # Historical rows are loaded first and the 3-day endpoint overwrites matching
    # billIds, so the API explicitly recommended for the hot window has priority.
    available_by_id: dict[str, dict[str, Any]] = {}
    source_counts: dict[str, int] = {}
    for source, rows in source_rows:
        source_counts[source] = len(rows)
        for row in rows:
            available_by_id[_stable_id(row, "billId")] = row
    available = list(available_by_id.values())
    exact: list[dict[str, Any]] = []
    missing_fill_time = 0
    missing_bill_id = 0
    for row in available:
        if not str(row.get("billId", "")).strip():
            missing_bill_id += 1
        value = str(row.get("fillTime", ""))
        if not value.isdigit():
            missing_fill_time += 1
            continue
        fill_time = int(value)
        if window.start_ms <= fill_time < window.end_ms:
            exact.append(row)
    exact.sort(key=lambda row: (int(row.get("fillTime", 0)), str(row.get("billId", ""))))
    pagination_complete = bool(sources) and all(
        source.get("complete") is True for source in sources.values()
    )
    quality = {
        "sources": sources,
        "source_rows": source_counts,
        "source_priority": "fills (last 3 days) over fills-history on duplicate billId",
        "rows_after_cross_source_dedup": len(available),
        "rows_in_exact_fill_time_window": len(exact),
        "rows_missing_fill_time": missing_fill_time,
        "rows_missing_bill_id": missing_bill_id,
        "filter_semantics": "start <= fillTime < end",
        "complete": pagination_complete,
        "complete_for_window": (
            pagination_complete and missing_fill_time == 0 and missing_bill_id == 0
        ),
    }
    return exact, quality


def fetch_bills(
    client: ReadOnlyOKXClient,
    window: TimeWindow,
    *,
    server_now: datetime | None = None,
    inst_type: str | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    as_of = server_now or datetime.now(timezone.utc)
    recent_cutoff_ms = int((as_of - RECENT_BILLS_AGE).timestamp() * 1000)
    source_rows: list[tuple[str, list[dict[str, Any]]]] = []
    sources: dict[str, Any] = {}
    if window.start_ms < recent_cutoff_ms:
        archive_end = min(window.end_ms, recent_cutoff_ms)
        rows, page_quality = paginate_backwards(
            client,
            "/api/v5/account/bills-archive",
            {
                "begin": window.start_ms,
                "end": archive_end - 1,
                "limit": 100,
                **({"instType": inst_type} if inst_type else {}),
            },
            cursor_field="billId",
            interval_seconds=0.41,
        )
        source_rows.append(("bills-archive", rows))
        sources["bills-archive"] = page_quality
    if window.end_ms > recent_cutoff_ms:
        rows, page_quality = paginate_backwards(
            client,
            "/api/v5/account/bills",
            {"limit": 100, **({"instType": inst_type} if inst_type else {})},
            cursor_field="billId",
            interval_seconds=0.21,
        )
        source_rows.append(("bills", rows))
        sources["bills"] = page_quality

    available_by_id: dict[str, dict[str, Any]] = {}
    source_counts: dict[str, int] = {}
    for source, rows in source_rows:
        source_counts[source] = len(rows)
        for row in rows:
            available_by_id[_stable_id(row, "billId")] = row
    available = list(available_by_id.values())
    invalid_ts = sum(not str(row.get("ts", "")).isdigit() for row in available)
    missing_bill_id = sum(not str(row.get("billId", "")).strip() for row in available)
    exact = [
        row
        for row in available
        if str(row.get("ts", "")).isdigit() and window.start_ms <= int(row["ts"]) < window.end_ms
    ]
    exact.sort(key=lambda row: (int(row.get("ts", 0)), str(row.get("billId", ""))))
    pagination_complete = bool(sources) and all(
        source.get("complete") is True for source in sources.values()
    )
    quality = {
        "sources": sources,
        "source_rows": source_counts,
        "source_priority": "bills (last 7 days) over bills-archive on duplicate billId",
        "rows_after_cross_source_dedup": len(available),
        "rows_in_exact_ts_window": len(exact),
        "rows_invalid_ts": invalid_ts,
        "rows_missing_bill_id": missing_bill_id,
        "filter_semantics": "start <= ts < end",
        "complete": pagination_complete,
        "complete_for_window": (pagination_complete and invalid_ts == 0 and missing_bill_id == 0),
    }
    return exact, quality


def fetch_orders(
    client: ReadOnlyOKXClient,
    window: TimeWindow,
    *,
    server_now: datetime | None = None,
    inst_type: str,
) -> list[dict[str, Any]]:
    as_of = server_now or datetime.now(timezone.utc)
    recent_cutoff_ms = int((as_of - RECENT_ORDERS_AGE).timestamp() * 1000)
    endpoint_windows: list[tuple[str, int, int, float]] = []
    if window.start_ms < recent_cutoff_ms:
        endpoint_windows.append(
            (
                "/api/v5/trade/orders-history-archive",
                window.start_ms,
                min(window.end_ms, recent_cutoff_ms),
                0.11,
            )
        )
    if window.end_ms > recent_cutoff_ms:
        endpoint_windows.append(
            (
                "/api/v5/trade/orders-history",
                max(window.start_ms, recent_cutoff_ms),
                window.end_ms,
                0.06,
            )
        )

    orders: dict[tuple[str, str], dict[str, Any]] = {}
    for path, start_ms, end_ms, interval_seconds in endpoint_windows:
        rows, quality = paginate_backwards(
            client,
            path,
            {
                "instType": inst_type,
                "begin": start_ms,
                "end": end_ms - 1,
                "limit": 100,
            },
            cursor_field="ordId",
            interval_seconds=interval_seconds,
        )
        if not quality["complete"]:
            raise ValueError(f"Incomplete OKX order scan: {path}")
        for row in rows:
            orders[(str(row["instId"]), str(row["ordId"]))] = row

    rows, quality = paginate_backwards(
        client,
        "/api/v5/trade/orders-pending",
        {"instType": inst_type, "limit": 100},
        cursor_field="ordId",
        interval_seconds=0.06,
    )
    if not quality["complete"]:
        raise ValueError("Incomplete OKX pending order scan")
    for row in rows:
        orders.setdefault((str(row["instId"]), str(row["ordId"])), row)
    return list(orders.values())


def fill_missing_order_details(
    client: ReadOnlyOKXClient,
    fills: list[dict[str, Any]],
    orders: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    existing = {(str(order.get("instId", "")), str(order.get("ordId", ""))) for order in orders}
    wanted = sorted(
        {
            (str(fill.get("instId", "")), str(fill.get("ordId", "")))
            for fill in fills
            if fill.get("instId") and fill.get("ordId")
        }
        - existing
    )
    fetched: list[dict[str, Any]] = []
    errors: list[dict[str, str]] = []
    for inst_id, ord_id in wanted:
        try:
            rows = client.get("/api/v5/trade/order", {"instId": inst_id, "ordId": ord_id})
        except OKXAPIError as exc:
            errors.append({"instId": inst_id, "ordId": ord_id, "code": exc.code})
            continue
        fetched.extend(rows)
        time.sleep(0.04)
    deduped = {(str(row.get("instId", "")), str(row.get("ordId", ""))): row for row in fetched}
    return list(deduped.values()), {
        "missing_order_details_requested": len(wanted),
        "missing_order_details_fetched": len(fetched),
        "errors": errors,
        "complete": not errors,
    }


def fetch_instruments(
    client: ReadOnlyOKXClient, fills: list[dict[str, Any]]
) -> tuple[dict[str, dict[str, Any]], list[dict[str, str]]]:
    keys = sorted(
        {
            (str(row.get("instType", "")), str(row.get("instId", "")))
            for row in fills
            if row.get("instType") and row.get("instId")
        }
    )
    instruments: dict[str, dict[str, Any]] = {}
    errors: list[dict[str, str]] = []
    for inst_type, inst_id in keys:
        try:
            rows = client.get(
                "/api/v5/public/instruments",
                {"instType": inst_type, "instId": inst_id},
                authenticated=False,
            )
        except OKXAPIError as exc:
            errors.append({"instId": inst_id, "code": exc.code})
            continue
        if rows:
            instruments[inst_id] = rows[0]
        time.sleep(0.11)
    return instruments, errors


def collect_account_data(client: ReadOnlyOKXClient) -> dict[str, Any]:
    """Collect a fresh account snapshot and its available trade history in memory."""
    clock_offset_ms = client.sync_clock()
    server_now = datetime.now(timezone.utc) + timedelta(milliseconds=clock_offset_ms)
    # Fetch the usable rolling window for positions opened before the report period.
    window = TimeWindow(server_now - MAX_ROLLING_HISTORY_AGE + timedelta(days=1), server_now, "UTC")
    config_rows = client.get("/api/v5/account/config")
    config = config_rows[0] if config_rows else {}
    permission_set = {part.strip().lower() for part in str(config.get("perm", "")).split(",")}
    if "withdraw" in permission_set:
        raise ValueError("The OKX API key must have withdrawals disabled")

    fills, fills_quality = fetch_fills(client, window, server_now=server_now)
    if not fills_quality["complete_for_window"]:
        raise ValueError("Incomplete OKX fill history")
    bills, bills_quality = fetch_bills(client, window, server_now=server_now, inst_type="SWAP")
    if not bills_quality["complete_for_window"]:
        raise ValueError("Incomplete OKX bill history")

    orders = fetch_orders(client, window, inst_type="SWAP", server_now=server_now)
    algo_history, algo_quality = fetch_algo_order_history(
        client, window, inst_type="SWAP", server_now=server_now
    )
    algo_pending, pending_quality = fetch_pending_algo_orders(client, inst_type="SWAP")
    if not algo_quality["complete_for_window"] or not pending_quality["complete"]:
        raise ValueError("Incomplete OKX algo order scan")
    algo_orders = {str(row["algoId"]): row for row in algo_pending}
    algo_orders.update({str(row["algoId"]): row for row in algo_history})
    order_details, _ = fill_missing_order_details(client, fills, orders)
    instruments, _ = fetch_instruments(client, fills)

    positions = client.get("/api/v5/account/positions", {"instType": "SWAP"})
    positions_as_of = datetime.now(timezone.utc) + timedelta(milliseconds=clock_offset_ms)
    return {
        "window": window,
        "fills": fills,
        "bills": bills,
        "orders": orders + order_details,
        "algo_orders": list(algo_orders.values()),
        "positions": positions,
        "positions_as_of_ms": int(positions_as_of.timestamp() * 1000),
        "instruments": instruments,
    }
