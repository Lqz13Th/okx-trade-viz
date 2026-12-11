"""Assemble one instrument's recorded order plans and actual fills.

FIFO allocation is an accounting reconstruction, not an exchange-provided
parent/exit link. Independent TP and Algo SL orders are associated only when
their exchange IDs link to an allocated exit or exactly one compatible position
was open. An association is not proof of the trader's original intent.
"""

from __future__ import annotations

from collections import defaultdict, deque
from decimal import Decimal, InvalidOperation
from typing import Any

ZERO = Decimal(0)


def _decimal(value: Any) -> Decimal | None:
    if value in (None, ""):
        return None
    try:
        parsed = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    return parsed if parsed.is_finite() else None


def _positive(value: Any) -> Decimal | None:
    parsed = _decimal(value)
    return parsed if parsed is not None and parsed > ZERO else None


def _integer(value: Any) -> int | None:
    try:
        return int(str(value))
    except (TypeError, ValueError):
        return None


def _true(value: Any) -> bool:
    return value is True or str(value).lower() == "true"


def _recorded_bracket(
    payload: dict[str, Any], direction: str, entry_price: Decimal
) -> tuple[float | None, float | None, str, str | None]:
    attached = payload.get("attachAlgoOrds") or []
    if not isinstance(attached, list) or not attached:
        return None, None, "not_recorded", "missing_attached_bracket"
    if len(attached) != 1 or not isinstance(attached[0], dict):
        return None, None, "not_recorded", "ambiguous_attached_bracket"
    row = attached[0]
    target = _positive(row.get("tpTriggerPx")) or _positive(row.get("tpOrdPx"))
    stop = _positive(row.get("slTriggerPx")) or _positive(row.get("slOrdPx"))
    if target is None or stop is None:
        return (
            float(target) if target is not None else None,
            float(stop) if stop is not None else None,
            "recorded_parent_attached_bracket",
            "incomplete_attached_bracket",
        )
    valid = target > entry_price > stop if direction == "long" else target < entry_price < stop
    if not valid:
        return None, None, "not_recorded", "invalid_attached_bracket_geometry"
    return float(target), float(stop), "recorded_parent_attached_bracket", None


def _position_side(value: Any) -> str:
    return str(value or "net").lower()


def _matching_trade(
    trades: list[dict[str, Any]],
    *,
    exit_order_id: str,
    created_ms: int,
    side: str,
    position_side: str,
    size: Decimal | None,
    price: Decimal,
    kind: str,
) -> tuple[dict[str, Any] | None, str]:
    """Link by an allocated exit ID first, otherwise require a unique position.

    A stop's nominal size may remain at the original position size after a
    partial TP. We therefore compare it with the initial size, not remaining
    size. Missing size is allowed but never resolves an overlap by itself.
    """
    direct = [
        trade
        for trade in trades
        if exit_order_id and any(fill["order_id"] == exit_order_id for fill in trade["exit_fills"])
    ]
    if len(direct) == 1:
        return direct[0], "direct_exit_order"
    if len(direct) > 1:
        return None, "ambiguous_direct_exit"

    candidates = []
    for trade in trades:
        if side != ("sell" if trade["side"] == "long" else "buy"):
            continue
        if position_side != trade["position_side"]:
            continue
        if created_ms < trade["entry_ms"]:
            continue
        if trade["status"] == "closed" and created_ms > trade["exit_ms"]:
            continue
        entry = Decimal(str(trade["entry_price"]))
        direction = 1 if trade["side"] == "long" else -1
        if kind == "tp" and (price - entry) * direction <= ZERO:
            continue
        if size is not None and size > Decimal(str(trade["size"])) * Decimal("1.000001"):
            continue
        candidates.append(trade)
    if len(candidates) == 1:
        return candidates[0], "unique_active_position_inferred"
    return None, "ambiguous_active_position" if candidates else "no_compatible_position"


def _independent_plan_events(
    orders: dict[str, dict[str, Any]],
    algos: dict[str, dict[str, Any]],
    trades: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Attach observable TP/SL events; leave competing positions unresolved."""
    issues: list[dict[str, Any]] = []
    candidates: list[tuple[str, str, dict[str, Any], Decimal]] = []
    for order_id, order in orders.items():
        payload = order["payload"]
        if _true(payload.get("reduceOnly")) and _true(payload.get("isTpLimit")):
            price = _positive(payload.get("px"))
            if price is not None:
                candidates.append(("tp", order_id, order, price))
    for algo_id, algo in algos.items():
        payload = algo["payload"]
        for kind, key in (("tp", "tpTriggerPx"), ("sl", "slTriggerPx")):
            price = _positive(payload.get(key))
            if price is not None:
                candidates.append((kind, algo_id, algo, price))

    for kind, event_id, record, price in sorted(
        candidates,
        key=lambda row: (_integer(row[2].get("created_ms")) or 0, row[1], row[0]),
    ):
        payload = record["payload"]
        created_ms = _integer(record.get("created_ms"))
        if created_ms is None:
            issues.append({"kind": "plan_order_missing_creation_time", "event_id": event_id})
            continue
        triggered_order = str(payload.get("ordId") or "") if "algo_id" in record else event_id
        size = _positive(payload.get("sz"))
        trade, association = _matching_trade(
            trades,
            exit_order_id=triggered_order,
            created_ms=created_ms,
            side=str(payload.get("side") or "").lower(),
            position_side=_position_side(payload.get("posSide")),
            size=size,
            price=price,
            kind=kind,
        )
        if trade is None:
            issues.append(
                {
                    "kind": association,
                    "event_id": event_id,
                    "time_ms": created_ms,
                    "plan_kind": kind,
                }
            )
            continue
        event = {
            "kind": kind,
            "id": event_id,
            "source": "algo_order" if "algo_id" in record else "ordinary_order",
            "price": float(price),
            "size": float(size) if size is not None else None,
            "created_ms": created_ms,
            "state": str(record.get("exchange_state") or ""),
            "terminal_ms": _integer(record.get("terminal_ms")),
            "trigger_order_id": triggered_order if "algo_id" in record else None,
            "association": association,
            "timing_note": (
                "Exchange cTime is known; prior in-place edits and the effective "
                "cancellation time are not reconstructed from a terminal snapshot"
            ),
        }
        trade["tp_orders" if kind == "tp" else "sl_orders"].append(event)
    return issues


def _attach_net_r(
    trades: list[dict[str, Any]],
    fills: list[dict[str, Any]],
    bills: list[dict[str, Any]],
    instrument: dict[str, Any] | None,
    asof_ms: int | None = None,
) -> None:
    """Attribute realized net PnL; final R still requires a closed position.

    Bill ``balChg`` already includes the execution PnL and fee. A funding bill
    without an order ID can only be allocated if exactly one position is open
    in this instrument at that instant. Overlaps are deliberately left blank.
    """
    for trade in trades:
        trade["net_r"] = None
        trade["net_r_note"] = "unavailable_or_open"
        trade["realized_net_quote"] = None
        trade["realized_net_note"] = "unavailable"
    if not instrument:
        return
    base, *rest = str(instrument.get("instId") or "").split("-")
    quote = str(instrument.get("settleCcy") or "")
    multiplier = _positive(instrument.get("ctVal"))
    if (
        len(rest) < 2
        or quote not in {"USDT", "USDC"}
        or instrument.get("ctValCcy") != base
        or multiplier is None
    ):
        return

    total_fill_size: dict[str, Decimal] = defaultdict(lambda: ZERO)
    fill_by_bill_id: dict[str, tuple[str, int]] = {}
    for fill in fills:
        order_id = str(fill["payload"].get("ordId") or "")
        size = _positive(fill["payload"].get("fillSz"))
        if order_id and size is not None:
            total_fill_size[order_id] += size
            bill_id = str(fill["payload"].get("billId") or "")
            if bill_id:
                fill_by_bill_id[bill_id] = (order_id, fill["time_ms"])
    order_bills: dict[str, list[tuple[int, int, Decimal]]] = defaultdict(list)
    funding: list[tuple[int, Decimal]] = []
    for bill in bills:
        payload = bill["payload"]
        if str(payload.get("ccy") or "") != quote:
            continue
        change = _decimal(payload.get("balChg"))
        if change is None:
            continue
        order_id = str(payload.get("ordId") or "")
        if order_id:
            matched_fill = fill_by_bill_id.get(str(payload.get("billId") or ""))
            effective_ms = (
                matched_fill[1] if matched_fill and matched_fill[0] == order_id else bill["time_ms"]
            )
            order_bills[order_id].append((effective_ms, bill["time_ms"], change))
        elif str(payload.get("type")) == "8" and str(payload.get("subType")) in {"173", "174"}:
            funding.append((bill["time_ms"], change))

    for trade in trades:
        if trade["sl_price"] is None:
            continue
        closed = trade["status"] == "closed"
        if not closed and asof_ms is None:
            continue
        accounting_end_ms = trade["exit_ms"] + 1 if closed else asof_ms
        entry = Decimal(str(trade["entry_price"]))
        stop = Decimal(str(trade["sl_price"]))
        risk = abs(entry - stop) * Decimal(str(trade["size"])) * multiplier
        if risk <= ZERO:
            continue
        allocated: dict[str, Decimal] = defaultdict(lambda: ZERO)
        for fill in (*trade["entry_fills"], *trade["exit_fills"]):
            allocated[fill["order_id"]] += Decimal(str(fill["size"]))
        attributable_order_bills = {
            order_id: sum(
                (
                    change
                    for time_ms, bill_ms, change in order_bills[order_id]
                    if time_ms < accounting_end_ms and (asof_ms is None or bill_ms < asof_ms)
                ),
                ZERO,
            )
            for order_id in allocated
        }
        if any(
            not any(
                time_ms < accounting_end_ms and (asof_ms is None or bill_ms < asof_ms)
                for time_ms, bill_ms, _ in order_bills[order_id]
            )
            or total_fill_size[order_id] <= ZERO
            or quantity > total_fill_size[order_id] * Decimal("1.000001")
            for order_id, quantity in allocated.items()
        ):
            trade["realized_net_note"] = "missing_or_inconsistent_order_bills"
            if closed:
                trade["net_r_note"] = "missing_or_inconsistent_order_bills"
            continue
        net = sum(
            (
                attributable_order_bills[order_id] * quantity / total_fill_size[order_id]
                for order_id, quantity in allocated.items()
            ),
            ZERO,
        )
        ambiguous_funding = False
        for time_ms, change in funding:
            if not trade["entry_ms"] <= time_ms < accounting_end_ms:
                continue
            active = [
                candidate
                for candidate in trades
                if candidate["entry_ms"] <= time_ms
                and (candidate["status"] != "closed" or time_ms <= candidate["exit_ms"])
            ]
            if len(active) != 1 or active[0] is not trade:
                ambiguous_funding = True
                break
            net += change
        if ambiguous_funding:
            trade["realized_net_note"] = "funding_allocation_ambiguous"
            if closed:
                trade["net_r_note"] = "funding_allocation_ambiguous"
            continue
        trade["initial_risk_quote"] = float(risk)
        trade["realized_net_quote"] = float(net)
        trade["realized_net_note"] = "verified_order_bills_and_uniquely_allocated_funding"
        if closed:
            trade["net_pnl_quote"] = float(net)
            trade["net_r"] = float(net / risk)
            trade["net_r_note"] = trade["realized_net_note"]


def _route(side: str, pos_side: str) -> tuple[str | None, str | None]:
    """Return FIFO queue to close, then FIFO queue to open, if allowed."""
    if pos_side in ("", "net"):
        if side == "buy":
            return "net_short", "net_long"
        if side == "sell":
            return "net_long", "net_short"
    elif pos_side == "long":
        if side == "buy":
            return None, "hedge_long"
        if side == "sell":
            return "hedge_long", None
    elif pos_side == "short":
        if side == "sell":
            return None, "hedge_short"
        if side == "buy":
            return "hedge_short", None
    return None, None


def reconstruct_trades(
    account: dict[str, Any], instrument: str, recent_start_ms: int
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Replay one instrument using the current run's OKX history."""
    start_ms = account["window"].start_ms
    end_ms = account["window"].end_ms
    orders = {
        str(row["ordId"]): {
            "order_id": str(row["ordId"]),
            "created_ms": row.get("cTime"),
            "exchange_state": row.get("state"),
            "terminal_ms": (
                _integer(row.get("uTime"))
                if row.get("state") in {"filled", "canceled", "mmp_canceled"}
                else None
            ),
            "payload": row,
        }
        for row in account["orders"]
        if row.get("instId") == instrument and row.get("ordId")
    }
    algos = {
        str(row["algoId"]): {
            "algo_id": str(row["algoId"]),
            "created_ms": row.get("cTime"),
            "exchange_state": row.get("state"),
            "terminal_ms": (
                _integer(row.get("uTime"))
                if row.get("state") in {"effective", "canceled", "order_failed"}
                else None
            ),
            "payload": row,
        }
        for row in account["algo_orders"]
        if row.get("instId") == instrument and row.get("algoId")
    }
    fills = [
        {"identity": str(row["billId"]), "time_ms": int(row["fillTime"]), "payload": row}
        for row in account["fills"]
        if row.get("instId") == instrument
    ]
    bills = [
        {"time_ms": int(row["ts"]), "payload": row}
        for row in account["bills"]
        if row.get("instId") == instrument
    ]
    instrument_payload = account["instruments"].get(instrument)
    omissions: list[dict[str, Any]] = []
    fill_ids_by_order: dict[str, int] = defaultdict(int)
    for fill in fills:
        fill_ids_by_order[str(fill["payload"].get("ordId") or "")] += 1

    # A lot is an opening slice from one parent order. FIFO exits may consume
    # several lots, and one reversal fill may both close old lots and open new.
    queues: dict[str, deque[dict[str, Any]]] = defaultdict(deque)
    trades_by_order: dict[str, dict[str, Any]] = {}
    for fill in fills:
        payload = fill["payload"]
        order_id = str(payload.get("ordId") or "")
        order = orders.get(order_id)
        time_ms = fill["time_ms"]
        size = _positive(payload.get("fillSz"))
        price = _positive(payload.get("fillPx"))
        side = str(payload.get("side") or "").lower()
        pos_side = str(payload.get("posSide") or "net").lower()
        close_key, open_key = _route(side, pos_side)
        if (
            not order_id
            or size is None
            or price is None
            or (close_key is None and open_key is None)
        ):
            omissions.append(
                {
                    "kind": "invalid_fill",
                    "order_id": order_id,
                    "time_ms": time_ms,
                    "fill_identity": fill["identity"],
                }
            )
            continue
        if order is None:
            omissions.append(
                {
                    "kind": "fill_without_order_metadata",
                    "order_id": order_id,
                    "time_ms": time_ms,
                    "fill_identity": fill["identity"],
                }
            )
            continue

        reduce_only = _true(order["payload"].get("reduceOnly"))
        if reduce_only and open_key is not None and close_key is None:
            omissions.append(
                {
                    "kind": "reduce_only_open_side",
                    "order_id": order_id,
                    "time_ms": time_ms,
                    "fill_identity": fill["identity"],
                }
            )
            continue
        remainder = size
        closed = ZERO
        if close_key is not None:
            queue = queues[close_key]
            while queue and remainder > ZERO:
                lot = queue[0]
                allocated = min(remainder, lot["remaining"])
                lot["remaining"] -= allocated
                remainder -= allocated
                closed += allocated
                trade = lot["trade"]
                trade["exit_fills"].append(
                    {
                        "time_ms": time_ms,
                        "price": float(price),
                        "size": float(allocated),
                        "order_id": order_id,
                    }
                )
                trade["_exit_notional"] += allocated * price
                trade["_exit_size"] += allocated
                trade["_remaining"] -= allocated
                if lot["remaining"] == ZERO:
                    queue.popleft()

        if remainder == ZERO:
            continue
        if reduce_only or open_key is None:
            omissions.append(
                {
                    "kind": "exit_without_open_lot",
                    "order_id": order_id,
                    "time_ms": time_ms,
                    "fill_identity": fill["identity"],
                    "size": float(remainder),
                }
            )
            continue
        # Realized PnL with no closing lot indicates a position from
        # before the available history.
        fill_pnl = _decimal(payload.get("fillPnl")) or ZERO
        if pos_side in ("", "net") and closed == ZERO and fill_pnl != ZERO:
            omissions.append(
                {
                    "kind": "unresolved_position_before_history",
                    "order_id": order_id,
                    "time_ms": time_ms,
                    "fill_identity": fill["identity"],
                    "size": float(remainder),
                }
            )
            continue

        direction = "long" if open_key.endswith("long") else "short"
        trade = trades_by_order.get(order_id)
        if trade is None:
            trade = {
                "order_id": order_id,
                "created_ms": _integer(order["created_ms"]),
                "entry_ms": time_ms,
                "entry_price": None,
                "side": direction,
                "position_side": _position_side(pos_side),
                "size": None,
                "entry_fills": [],
                "tp_price": None,
                "sl_price": None,
                "tp_orders": [],
                "sl_orders": [],
                "exit_fills": [],
                "exit_ms": None,
                "exit_price": None,
                "status": None,
                "plan_provenance": "not_recorded",
                "entry_order_state": str(order["exchange_state"]),
                "_entry_notional": ZERO,
                "_entry_size": ZERO,
                "_exit_notional": ZERO,
                "_exit_size": ZERO,
                "_remaining": ZERO,
            }
            trades_by_order[order_id] = trade
        elif trade["side"] != direction:
            omissions.append(
                {
                    "kind": "parent_order_opposite_open_directions",
                    "order_id": order_id,
                    "time_ms": time_ms,
                    "fill_identity": fill["identity"],
                }
            )
            continue
        trade["entry_fills"].append(
            {
                "time_ms": time_ms,
                "price": float(price),
                "size": float(remainder),
                "order_id": order_id,
            }
        )
        trade["_entry_notional"] += remainder * price
        trade["_entry_size"] += remainder
        trade["_remaining"] += remainder
        queues[open_key].append({"trade": trade, "remaining": remainder})

    trades = list(trades_by_order.values())
    for trade in trades:
        entry_size: Decimal = trade.pop("_entry_size")
        entry_notional: Decimal = trade.pop("_entry_notional")
        exit_size: Decimal = trade.pop("_exit_size")
        exit_notional: Decimal = trade.pop("_exit_notional")
        remaining: Decimal = trade.pop("_remaining")
        entry_price = entry_notional / entry_size
        trade["entry_price"] = float(entry_price)
        trade["size"] = float(entry_size)
        trade["remaining_size"] = float(remaining)
        if trade["created_ms"] is None:
            trade["created_ms"] = trade["entry_ms"]
            omissions.append(
                {
                    "kind": "missing_parent_creation_time",
                    "order_id": trade["order_id"],
                    "time_ms": trade["entry_ms"],
                }
            )
        if exit_size > ZERO:
            trade["exit_ms"] = max(row["time_ms"] for row in trade["exit_fills"])
            trade["exit_price"] = float(exit_notional / exit_size)
        trade["entry_exit_interleaved"] = bool(
            trade["exit_fills"]
            and len(trade["entry_fills"]) > 1
            and min(row["time_ms"] for row in trade["exit_fills"])
            <= max(row["time_ms"] for row in trade["entry_fills"])
        )
        trade["status"] = (
            "closed" if remaining == ZERO else "partially_closed" if exit_size > ZERO else "open"
        )
        tp, sl, provenance, _ = _recorded_bracket(
            orders[trade["order_id"]]["payload"], trade["side"], entry_price
        )
        trade["tp_price"] = tp
        trade["sl_price"] = sl
        trade["plan_provenance"] = provenance

    _independent_plan_events(orders, algos, trades)
    for trade in trades:
        trade["tp_orders"].sort(key=lambda row: (row["created_ms"], row["id"]))
        trade["sl_orders"].sort(key=lambda row: (row["created_ms"], row["id"]))
        if trade["tp_orders"]:
            trade["tp_price"] = trade["tp_orders"][0]["price"]
        if trade["sl_orders"]:
            entry = Decimal(str(trade["entry_price"]))
            side = 1 if trade["side"] == "long" else -1
            initial = next(
                (
                    event
                    for event in trade["sl_orders"]
                    if (Decimal(str(event["price"])) - entry) * side < ZERO
                ),
                None,
            )
            if initial is not None:
                trade["sl_price"] = initial["price"]
        if trade["tp_orders"] or trade["sl_orders"]:
            trade["plan_provenance"] = "associated_independent_orders"
        if trade["tp_price"] is not None and trade["sl_price"] is not None:
            entry = Decimal(str(trade["entry_price"]))
            target = Decimal(str(trade["tp_price"]))
            stop = Decimal(str(trade["sl_price"]))
            risk = abs(entry - stop)
            direction = 1 if trade["side"] == "long" else -1
            trade["target_price_r"] = float((target - entry) * direction / risk) if risk else None
            entry_size = Decimal(str(trade["size"]))
            realized = sum(
                (Decimal(str(fill["price"])) - entry) * direction * Decimal(str(fill["size"]))
                for fill in trade["exit_fills"]
            )
            trade["realized_price_r"] = float(realized / (risk * entry_size)) if risk else None
        else:
            trade["target_price_r"] = None
            trade["realized_price_r"] = None
    _attach_net_r(trades, fills, bills, instrument_payload, end_ms)
    trades.sort(key=lambda row: (row["entry_ms"], row["order_id"]))

    for order_id, order in orders.items():
        created_ms = _integer(order["created_ms"])
        if created_ms is None or not start_ms <= created_ms < end_ms:
            continue
        if _positive(order["payload"].get("accFillSz")) and not fill_ids_by_order[order_id]:
            omissions.append(
                {"kind": "order_missing_fill", "order_id": order_id, "time_ms": created_ms}
            )

    # An orphan exit at the beginning of OKX history can belong to an older
    # trade. Fail on missing evidence in the report window or on a report trade.
    report_ids = {
        trade["order_id"]
        for trade in trades
        if trade["entry_ms"] >= recent_start_ms or (trade["exit_ms"] or 0) >= recent_start_ms
    }
    relevant_omissions = [
        row
        for row in omissions
        if row["time_ms"] >= recent_start_ms or row.get("order_id") in report_ids
    ]
    return trades, relevant_omissions
