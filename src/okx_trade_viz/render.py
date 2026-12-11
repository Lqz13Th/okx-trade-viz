"""Render new trade reports from live OKX data."""

from __future__ import annotations

import argparse
import json
import os
import stat
import time
from decimal import Decimal, InvalidOperation
from datetime import UTC, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from . import chart
from .candles import BAR_MS, bar_floor, fetch_candles
from .client import ReadOnlyOKXClient
from .config import Settings
from .fetch import TimeWindow, collect_account_data, fetch_fills
from .storage import private_directory, write_private_text
from .trades import reconstruct_trades


DEFAULT_REPORT_DIR = Path.home() / ".local" / "share" / "okx-trade-viz" / "reports" / "trade_rr"
DEFAULT_ENV_FILE = Path.home() / ".config" / "okx-trade-viz" / ".env"
TZ = ZoneInfo("Asia/Shanghai")
DAY_MS = 86_400_000
MAX_SNAPSHOT_AGE_MS = 10 * 60_000
POSITION_TOLERANCE = Decimal("0.00000001")
MAX_VIEW_CANDLES = 720
BAR_ORDER = ("5m", "15m", "1H", "4H", "1D")
EXPLICIT_VIEWS = {
    "5m": ("5m-6h", 72),
    "15m": ("15m-24h", 96),
    "1H": ("1h-4d", 96),
    "4H": ("4h-16d", 96),
    "1D": ("1d-30d", 30),
}
STRUCTURE_VIEWS = (
    ("15m-6h", "15m", 24),
    ("15m-12h", "15m", 48),
    ("15m-24h", "15m", 96),
    ("15m-48h", "15m", 192),
    ("1h-48h", "1H", 48),
    ("1h-4d", "1H", 96),
    ("4h-16d", "4H", 96),
    ("4h-28d", "4H", 168),
)


class ViewLengthError(ValueError):
    """The requested bar would need too many complete candles to show through now."""


def _verify_fill_gap(client: ReadOnlyOKXClient, account: dict) -> int:
    """Check for fills between the history cutoff and the positions snapshot."""
    end = account["window"].end
    end_ms = account["window"].end_ms
    asof_ms = account["positions_as_of_ms"]
    if not end_ms <= asof_ms <= end_ms + MAX_SNAPSHOT_AGE_MS:
        raise ValueError("Incompatible live history and position snapshot times")
    fills, quality = fetch_fills(
        client,
        TimeWindow(end, datetime.fromtimestamp((asof_ms + 1) / 1000, UTC), "UTC"),
    )
    if not quality["complete_for_window"]:
        raise ValueError("Could not verify fills through the live position snapshot")
    return len(fills)


def _quantity(value: object) -> Decimal:
    try:
        quantity = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError) as exc:
        raise ValueError(f"Invalid position quantity: {value!r}") from exc
    if not quantity.is_finite():
        raise ValueError("Position quantity must be finite")
    return quantity


def _reconcile_position_snapshot(
    instrument: str, trades: list[dict], positions: list[dict]
) -> dict:
    """Compare account position by side; no per-parent live position is inferred."""
    inferred = {"long": Decimal(0), "short": Decimal(0)}
    for trade in trades:
        remaining = _quantity(trade.get("remaining_size"))
        if remaining < 0 or trade["side"] not in inferred:
            raise ValueError(f"Invalid reconstructed position for {instrument}")
        inferred[trade["side"]] += remaining
    live = {"long": Decimal(0), "short": Decimal(0)}
    for row in positions:
        if row.get("instId") != instrument:
            continue
        amount = _quantity(row.get("pos"))
        side = row.get("posSide") or "net"
        if side == "net":
            live["long" if amount >= 0 else "short"] += abs(amount)
        elif side in live:
            live[side] += abs(amount)
        else:
            raise ValueError(f"Unknown OKX position side for {instrument}: {side!r}")
    for side in ("long", "short"):
        if abs(inferred[side] - live[side]) > POSITION_TOLERANCE:
            raise ValueError(
                f"Position mismatch for {instrument} {side}: "
                f"fills={inferred[side]}, OKX snapshot={live[side]}"
            )
    return {
        "instrument": instrument,
        "long_contracts": str(live["long"]),
        "short_contracts": str(live["short"]),
        "matched": True,
    }


def _same_quote_amount(left: Decimal, right: Decimal) -> bool:
    return abs(left - right) <= max(Decimal("0.0001"), abs(right) * Decimal("0.000001"))


def _set_total_r(instrument: str, trades: list[dict], snapshot: dict | None) -> None:
    for trade in trades:
        trade["total_r"] = trade.get("net_r") if trade["status"] == "closed" else None
        trade["total_r_note"] = (
            "final_verified_net"
            if trade["total_r"] is not None
            else "final_net_unavailable"
            if trade["status"] == "closed"
            else "live_snapshot_unavailable"
        )
        trade["total_r_asof"] = None
        trade["total_pnl_quote"] = (
            trade.get("net_pnl_quote") if trade["status"] == "closed" else None
        )
        trade["unrealized_pnl_quote"] = None

    if snapshot is None:
        return
    active = [trade for trade in trades if _quantity(trade["remaining_size"]) > 0]
    if len(active) != 1:
        for trade in active:
            trade["total_r_note"] = "multiple_open_parents"
        return
    trade = active[0]
    rows = [
        row
        for row in snapshot["positions"]
        if row.get("instId") == instrument and _quantity(row.get("pos")) != 0
    ]
    if len(rows) != 1:
        trade["total_r_note"] = "live_position_not_unique"
        return
    row = rows[0]
    try:
        position = _quantity(row.get("pos"))
        remaining = _quantity(trade["remaining_size"])
        entry = _quantity(trade["entry_price"])
        stop = _quantity(trade["sl_price"])
        initial_size = _quantity(trade["size"])
        risk = _quantity(trade.get("initial_risk_quote"))
        verified_realized = _quantity(trade.get("realized_net_quote"))
        realized = _quantity(row.get("realizedPnl"))
        unrealized = _quantity(row.get("upl"))
        mark = _quantity(row.get("markPx"))
        average = _quantity(row.get("avgPx"))
        gross = _quantity(row.get("pnl"))
        position_created = _quantity(row.get("cTime"))
    except ValueError:
        trade["total_r_note"] = "missing_or_invalid_position_evidence"
        return
    quote = instrument.split("-")[1] if "-" in instrument else ""
    pos_side = row.get("posSide") or "net"
    matching_side = (
        pos_side == "net" and ((position > 0) == (trade["side"] == "long"))
    ) or pos_side == trade["side"]
    if (
        quote not in {"USDT", "USDC"}
        or row.get("ccy") != quote
        or not matching_side
        or abs(abs(position) - remaining) > POSITION_TOLERANCE
        or risk <= 0
        or entry == stop
        or initial_size <= 0
        or not trade.get("entry_fills")
    ):
        trade["total_r_note"] = "position_identity_or_risk_mismatch"
        return
    first_fill_ms = min(int(fill["time_ms"]) for fill in trade["entry_fills"])
    if (
        abs(position_created - first_fill_ms) > 1_000
        or abs(average - entry) > max(Decimal("0.00000001"), abs(entry) * Decimal("0.000001"))
        or not _same_quote_amount(realized, verified_realized)
    ):
        trade["total_r_note"] = "position_lifecycle_or_realized_pnl_mismatch"
        return
    multiplier = risk / (abs(entry - stop) * initial_size)
    direction = Decimal(1) if trade["side"] == "long" else Decimal(-1)
    expected_gross = sum(
        (
            (_quantity(fill["price"]) - entry) * direction * _quantity(fill["size"]) * multiplier
            for fill in trade["exit_fills"]
        ),
        Decimal(0),
    )
    expected_unrealized = (mark - entry) * direction * remaining * multiplier
    if not _same_quote_amount(gross, expected_gross) or not _same_quote_amount(
        unrealized, expected_unrealized
    ):
        trade["total_r_note"] = "position_gross_or_unrealized_pnl_mismatch"
        return
    trade["total_pnl_quote"] = float(realized + unrealized)
    trade["unrealized_pnl_quote"] = float(unrealized)
    trade["total_r"] = float((realized + unrealized) / risk)
    trade["total_r_asof"] = snapshot["positions_as_of"]
    trade["total_r_note"] = "live_position_mark_and_verified_realized_bills"


def _last_fill_ms(trade: dict) -> int:
    return max(int(fill["time_ms"]) for fill in (*trade["entry_fills"], *trade["exit_fills"]))


def _recent_instruments(account: dict, start_ms: int) -> set[str]:
    return {
        str(fill["instId"])
        for fill in account["fills"]
        if int(fill["fillTime"]) >= start_ms
        and (fill.get("instType") == "SWAP" or str(fill["instId"]).endswith("-SWAP"))
    }


def _view_window(
    trade: dict,
    bar: str,
    pre_bars: int,
    asof_ms: int,
    *,
    include_incomplete: bool = False,
) -> tuple[int, int, int, int]:
    bar_ms = BAR_MS[bar]
    entry_ms = int(trade["entry_ms"])
    event_end = (
        int(trade["exit_ms"])
        if trade.get("status") == "closed" and trade.get("exit_ms") is not None
        else asof_ms
    )
    if event_end < entry_ms or event_end > asof_ms:
        raise ValueError("Trade event time is outside the live report window")
    start_ms = bar_floor(bar, entry_ms) - pre_bars * bar_ms
    # A closed position stops its shaded exposure at exit, but market candles
    # continue through the most recent complete bar at the market snapshot.
    current_open_ms = bar_floor(bar, asof_ms)
    fetch_asof_ms = asof_ms if include_incomplete else current_open_ms
    last_open_ms = current_open_ms if include_incomplete else current_open_ms - bar_ms
    count = (last_open_ms - start_ms) // bar_ms + 1
    if count < pre_bars or count > MAX_VIEW_CANDLES:
        raise ViewLengthError(f"{count} complete {bar} candles (maximum {MAX_VIEW_CANDLES})")
    plot_end_ms = asof_ms + max(bar_ms, round((asof_ms - start_ms) * 0.12))
    return start_ms, plot_end_ms, count, fetch_asof_ms


def _latest_market_time(client: ReadOnlyOKXClient, positions_as_of_ms: int) -> int:
    rows = client.get("/api/v5/public/time", authenticated=False)
    if not rows or not str(rows[0].get("ts", "")).isdigit():
        raise ValueError("OKX public time response has no valid ts")
    market_ms = int(rows[0]["ts"])
    if abs(market_ms - positions_as_of_ms) > MAX_SNAPSHOT_AGE_MS:
        raise ValueError("OKX position snapshot is too old for the market snapshot")
    return market_ms


def _explicit_views(bars: list[str]) -> list[tuple[str, str, int]]:
    """Keep each requested native OKX interval, without silently coarsening it."""
    return [(EXPLICIT_VIEWS[bar][0], bar, EXPLICIT_VIEWS[bar][1]) for bar in dict.fromkeys(bars)]


def _stamp(ms: int) -> str:
    return datetime.fromtimestamp(ms / 1000, UTC).astimezone(TZ).strftime("%Y-%m-%d %H:%M:%S %z")


def _private_output_directory(path: Path) -> Path:
    if os.name != "nt" and path.exists() and stat.S_IMODE(path.stat().st_mode) & 0o077:
        raise ValueError(f"Output directory is not private (mode must be 700): {path}")
    return private_directory(path)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="okx-trade-viz",
        description="Read-only OKX trade charts with verified whole-position R",
    )
    parser.add_argument("--days", type=int, default=3)
    parser.add_argument(
        "--env-file",
        type=Path,
        default=DEFAULT_ENV_FILE,
        help=f"chmod 600 OKX credentials (default: {DEFAULT_ENV_FILE})",
    )
    parser.add_argument("--output-dir", type=Path)
    parser.add_argument(
        "--latest", action="store_true", help="Render the most recently filled trade"
    )
    views = parser.add_mutually_exclusive_group()
    views.add_argument(
        "--bars",
        nargs="+",
        choices=BAR_ORDER,
        help="render one image per requested OKX interval; default is eight structure views",
    )
    views.add_argument(
        "--structure",
        action="store_true",
        help="render the default eight pre-entry structure views (15m/1H/4H)",
    )
    parser.add_argument(
        "--instrument",
        action="append",
        metavar="INST_ID",
        help="Only render this recently traded instrument (repeatable)",
    )
    parser.add_argument("--relay", help="Read-only SSH relay for public OKX candles")
    return parser


def main(argv: list[str] | None = None) -> None:
    parser = _parser()
    args = parser.parse_args(argv)
    if not 1 <= args.days <= 89:
        parser.error("--days must be between 1 and 89")
    requested_instruments = {inst.upper() for inst in args.instrument or []}
    client = ReadOnlyOKXClient(Settings.from_env_file(args.env_file))
    for attempt in range(3):
        account = collect_account_data(client)
        if _verify_fill_gap(client, account) == 0:
            break
        if attempt == 2:
            raise ValueError(
                "New OKX fills arrived during collection; rerun to reconcile positions"
            )
        time.sleep(0.5)

    end_ms = account["window"].end_ms
    start_ms = end_ms - args.days * DAY_MS
    instruments = _recent_instruments(account, start_ms)
    if not instruments:
        raise ValueError("No OKX swap fills in the requested window")
    unknown_instruments = requested_instruments - instruments
    if unknown_instruments:
        parser.error("No recent fill activity for: " + ", ".join(sorted(unknown_instruments)))
    instruments = requested_instruments or instruments
    if args.latest:
        latest_fill = max(
            (row for row in account["fills"] if row["instId"] in instruments),
            key=lambda row: (int(row["fillTime"]), int(row["billId"])),
        )
        instruments = {latest_fill["instId"]}

    positions_as_of_ms = account["positions_as_of_ms"]
    positions_as_of = _stamp(positions_as_of_ms)
    snapshot = {"positions": account["positions"], "positions_as_of": positions_as_of}
    prepared = []
    for instrument in sorted(instruments):
        trades, omissions = reconstruct_trades(account, instrument, start_ms)
        if omissions:
            kinds = ", ".join(sorted({row["kind"] for row in omissions}))
            raise ValueError(f"Incomplete live trade reconstruction for {instrument}: {kinds}")
        _reconcile_position_snapshot(instrument, trades, snapshot["positions"])
        _set_total_r(instrument, trades, snapshot)
        prepared.extend((instrument, trade) for trade in trades if _last_fill_ms(trade) >= start_ms)
    if not prepared:
        raise ValueError("No trades reconstructed from recent OKX fills")
    if args.latest:
        prepared = [max(prepared, key=lambda item: _last_fill_ms(item[1]))]

    market_asof_ms = _latest_market_time(client, positions_as_of_ms)
    view_specs = _explicit_views(args.bars) if args.bars else STRUCTURE_VIEWS
    trade_views = []
    candle_counts: dict[tuple[str, str], int] = {}
    for instrument, trade in prepared:
        views = []
        skipped = []
        for view_slug, bar, pre_bars in view_specs:
            try:
                plot_start, plot_end, count, _ = _view_window(
                    trade, bar, pre_bars, market_asof_ms, include_incomplete=True
                )
            except ViewLengthError as exc:
                skipped.append({"name": view_slug, "bar": bar, "reason": str(exc)})
                continue
            views.append((view_slug, bar, pre_bars, plot_start, plot_end, count))
            key = (instrument, bar)
            candle_counts[key] = max(candle_counts.get(key, 0), count)
        if not views:
            raise ValueError(f"No requested candle window fits trade {trade['order_id']}")
        trade_views.append((instrument, trade, views, skipped))

    market_candles = {
        (instrument, bar): fetch_candles(
            instrument, bar, count, market_asof_ms, relay=args.relay, include_incomplete=True
        )
        for (instrument, bar), count in candle_counts.items()
    }
    end_key = datetime.fromtimestamp(end_ms / 1000, UTC).astimezone(TZ).strftime("%Y%m%dT%H%M%S%z")
    output_dir = (
        args.output_dir or DEFAULT_REPORT_DIR / f"recent-{args.days}d-{end_key}"
    ).resolve()
    _private_output_directory(output_dir)
    manifest: dict = {
        "selection": "latest fill" if args.latest else "opening or closing fill in live window",
        "view_selection": "bars" if args.bars else "structure",
        "requested_bars": list(dict.fromkeys(args.bars)) if args.bars else None,
        "requested_instruments": sorted(requested_instruments) if requested_instruments else None,
        "window_start": _stamp(start_ms),
        "account_asof": _stamp(end_ms),
        "market_asof": _stamp(market_asof_ms),
        "account_sources": {
            "mode": "live",
            "positions_as_of": positions_as_of,
            "position_reconciled": True,
        },
        "interpretation": {
            "bands": (
                "Recorded TP/SL price-distance references share time boundaries; opacity "
                "falls with remaining size after each exit and nested targets darken toward entry. "
                "Shading stops at the final exit. An open position's shading extends through the "
                "right margin as a price-range guide, not a verified future holding period. "
                "Bands do not verify that child orders stayed active or unchanged."
            ),
            "markers": "Exit diamonds mark actual TP layers and logical stop exits",
            "guides": "Full-width dashed levels are price references, not live order durations",
            "r": (
                "R labels appear only after an exit fill and use original planned quote risk. "
                "Closed trades show final verified net R. A sole live parent with an exit fill "
                "shows (verified realized net plus OKX snapshot unrealized PnL) / original "
                "risk at positions_as_of. The chart hides R when the evidence is insufficient."
            ),
            "candles": (
                "The current forming OKX candle is included through market_asof. Candle "
                "timestamps are placed at their close time"
            ),
        },
        "trades": [],
    }
    index = [
        "# Latest OKX trade" if args.latest else f"# Recent {args.days}-day trades",
        "",
        f"Account window: {_stamp(start_ms)} to {_stamp(end_ms)} (end exclusive).",
        f"Market candles fetched through {_stamp(market_asof_ms)}.",
        f"OKX positions reconciled at {positions_as_of}.",
        (
            "One position per image. Paired bands show recorded TP/SL price distances; "
            "their shared opacity fades on partial exits and stops after a full exit. "
            "For an open position, bands extend into the right margin as a price guide only. "
            "Diamonds mark actual exits. "
            "Order lifetimes are not verified live state, and later-observed plans "
            "are price references rather than proof of a live order at entry."
        ),
        (
            "After an exit, the chart displays R when OKX evidence supports it. Open-position R "
            "uses the verified position snapshot."
        ),
        "Structure views show four 15m, two 1H and two 4H pre-entry windows.",
        "Charts include the forming candle. OKX 1D closes at Beijing midnight.",
        "",
    ]
    for instrument, trade, views, skipped in trade_views:
        local_entry = datetime.fromtimestamp(trade["entry_ms"] / 1000, UTC).astimezone(TZ)
        slug = f"{local_entry:%Y%m%dT%H%M%S}-{trade['order_id']}"
        trade_dir = output_dir / instrument.lower() / slug
        private_directory(trade_dir)
        item = {
            "instrument": instrument,
            "order_id": trade["order_id"],
            "entry_time": _stamp(trade["entry_ms"]),
            "exit_time": _stamp(trade["exit_ms"]) if trade["exit_ms"] else None,
            "side": trade["side"],
            "status": trade["status"],
            "metric": chart._single_trade_metric(trade),
            "size": trade["size"],
            "remaining_size": trade["remaining_size"],
            "total_r": trade["total_r"],
            "total_r_note": trade["total_r_note"],
            "total_r_asof": trade["total_r_asof"],
            "total_pnl_quote": trade["total_pnl_quote"],
            "realized_net_quote": trade.get("realized_net_quote"),
            "unrealized_pnl_quote": trade["unrealized_pnl_quote"],
            "realized_price_r": trade["realized_price_r"],
            "net_r": trade["net_r"],
            "plan_provenance": trade["plan_provenance"],
            "entry_price": trade["entry_price"],
            "tp_price": trade["tp_price"],
            "recorded_sl_reference": trade["sl_price"],
            "views": [],
            "skipped_views": skipped,
        }
        for view_slug, bar, pre_bars, plot_start, plot_end, count in views:
            candles = market_candles[(instrument, bar)][-count:]
            image_path = trade_dir / f"{view_slug}.png"
            chart.render_chart(
                instrument,
                bar,
                plot_start,
                plot_end,
                candles,
                [trade],
                image_path,
                aspect="1:1",
                candle_anchor="close",
                single_trade=True,
                view_label=f"PRE {view_slug.rsplit('-', 1)[-1].upper()}",
                evidence_end_ms=(
                    int(trade["exit_ms"]) if trade["status"] == "closed" else market_asof_ms
                ),
            )
            image_path.chmod(0o600)
            item["views"].append(
                {
                    "name": view_slug,
                    "bar": bar,
                    "pre_bars": pre_bars,
                    "candle_count": len(candles),
                    "first_candle_open": _stamp(candles[0]["ts"]),
                    "current_candle_open": _stamp(candles[-1]["ts"]),
                    "image": str(image_path),
                }
            )
            print(image_path, flush=True)
        manifest["trades"].append(item)
        index.extend(
            [
                f"## {instrument} | {local_entry:%m-%d %H:%M} | "
                f"{trade['side'].upper()}" + (f" | {item['metric']}" if item["metric"] else ""),
                "",
                f"Order `{trade['order_id']}` | entry `{trade['entry_price']}` | "
                f"recorded TP `{trade['tp_price']}` | SL reference `{trade['sl_price']}`",
                "",
                *(
                    f"![{view['name']}]({Path(view['image']).relative_to(output_dir).as_posix()})"
                    for view in item["views"]
                ),
                *(f"Skipped {view['bar']}: {view['reason']}" for view in item["skipped_views"]),
                "",
            ]
        )
    manifest_path = output_dir / "manifest.json"
    write_private_text(manifest_path, json.dumps(manifest, indent=2) + "\n")
    write_private_text(output_dir / "index.md", "\n".join(index) + "\n")
    print(f"TRADES: {len(manifest['trades'])}")
    print(f"INDEX: {output_dir / 'index.md'}")
    print(f"MANIFEST: {manifest_path}")


if __name__ == "__main__":
    main()
