#!/usr/bin/env python3
"""
Plutus fees index range: index Cardano mainnet blocks in-memory for a UTC time window
and compute total Plutus execution fees from redeemer ex-units.

Data source: UTxO RPC SyncService.DumpHistory (historical block dumps).
Bootstrap: Blockfrost or Koios to resolve start block hash+slot from timestamp.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from fractions import Fraction
from typing import Any

import grpc
import requests

import utxorpc_spec.utxorpc as spec_utxorpc

sys.modules.setdefault("utxorpc", spec_utxorpc)

from utxorpc.v1alpha.cardano import cardano_pb2  # type: ignore
from utxorpc.v1alpha.query import query_pb2, query_pb2_grpc  # type: ignore
from utxorpc.v1alpha.sync import sync_pb2, sync_pb2_grpc  # type: ignore

DEFAULT_UTXORPC_ENDPOINT = "cardano-mainnet.utxorpc-m1.demeter.run:443"
DEFAULT_KOIOS_BOOTSTRAP = "https://api.koios.rest/api/v1"
DEFAULT_BLOCKFROST_BOOTSTRAP = "https://cardano-mainnet.blockfrost.io/api/v0"
# Mainnet Shelley hard fork: absolute slot 4492800 at 2020-07-29 21:44:51 UTC.
# After Shelley, 1 slot = 1 second.
SHELLEY_START_SLOT = 4492800
SHELLEY_START_TIMESTAMP = 1596059091
SHELLEY_START_EPOCH = 208
SLOTS_PER_EPOCH = 432000
MAX_RETRIES = 5
RETRY_BASE_DELAY = 1.5
LOG_BATCH_SIZE = 100
DUMP_BATCH_SIZE = 25

log = logging.getLogger(__name__)


@dataclass
class BlockPoint:
    slot: int
    hash_hex: str
    height: int = 0
    timestamp: int = 0

    def to_ref(self) -> sync_pb2.BlockRef:
        return sync_pb2.BlockRef(
            slot=self.slot,
            hash=bytes.fromhex(self.hash_hex),
            height=self.height,
            timestamp=self.timestamp,
        )


def parse_iso_utc(s: str) -> int:
    try:
        dt = datetime.fromisoformat(s.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    except ValueError as e:
        raise argparse.ArgumentTypeError(f"Invalid ISO-8601 datetime: {s}") from e


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Index Cardano blocks for a time range and compute Plutus execution fees (UTxO RPC)."
    )
    parser.add_argument("--start", type=parse_iso_utc, required=True, metavar="ISO8601")
    parser.add_argument("--end", type=parse_iso_utc, required=True, metavar="ISO8601")
    parser.add_argument(
        "--utxorpc-endpoint",
        default=DEFAULT_UTXORPC_ENDPOINT,
        help=f"UTxO RPC host:port (default: {DEFAULT_UTXORPC_ENDPOINT})",
    )
    parser.add_argument(
        "--api-key",
        default="",
        help="Demeter UTxORPC API key (dmtr-api-key header).",
    )
    parser.add_argument(
        "--start-slot",
        type=int,
        default=0,
        help="Optional explicit start slot for DumpHistory.",
    )
    parser.add_argument(
        "--start-hash",
        default="",
        help="Optional explicit start block hash (hex) for DumpHistory.",
    )
    parser.add_argument(
        "--start-height",
        type=int,
        default=0,
        help="Optional explicit start block height.",
    )
    parser.add_argument(
        "--blockfrost-project-id",
        default="",
        help="Blockfrost project ID for bootstrap (preferred over Koios; avoids 429 rate limits).",
    )
    parser.add_argument(
        "--bootstrap-blockfrost-url",
        default=DEFAULT_BLOCKFROST_BOOTSTRAP,
        help=f"Blockfrost API base for bootstrap (default: {DEFAULT_BLOCKFROST_BOOTSTRAP})",
    )
    parser.add_argument(
        "--bootstrap-koios-url",
        default=DEFAULT_KOIOS_BOOTSTRAP,
        help=f"Koios API for bootstrap when Blockfrost not used (default: {DEFAULT_KOIOS_BOOTSTRAP})",
    )
    parser.add_argument(
        "--no-koios-bootstrap",
        action="store_true",
        help="Disable bootstrap fallback (requires --start-slot and --start-hash).",
    )
    parser.add_argument(
        "--dump-batch-size",
        type=int,
        default=DUMP_BATCH_SIZE,
        help=f"Blocks per DumpHistory request (default: {DUMP_BATCH_SIZE})",
    )
    parser.add_argument("--verbose", action="store_true")
    parser.add_argument("--json-only", action="store_true")
    args = parser.parse_args()

    if args.start >= args.end:
        parser.error("--start must be before --end")
    if not args.api_key:
        parser.error("--api-key is required")
    if (args.start_slot and not args.start_hash) or (args.start_hash and not args.start_slot):
        parser.error("--start-slot and --start-hash must be provided together")
    if args.dump_batch_size < 1 or args.dump_batch_size > 50:
        parser.error("--dump-batch-size must be between 1 and 50 (gRPC 4MB limit)")
    return args


def blockfrost_get(
    base_url: str, path: str, project_id: str
) -> dict[str, Any] | None:
    url = f"{base_url.rstrip('/')}{path}"
    headers = {"project_id": project_id}
    for attempt in range(MAX_RETRIES):
        try:
            r = requests.get(url, headers=headers, timeout=30)
            if r.status_code == 429 or r.status_code >= 500:
                time.sleep(RETRY_BASE_DELAY * (2**attempt))
                continue
            if r.status_code == 404:
                return None
            r.raise_for_status()
            return r.json()
        except requests.RequestException:
            if attempt == MAX_RETRIES - 1:
                raise
            time.sleep(RETRY_BASE_DELAY * (2**attempt))
    return None


def ts_to_slot(unix_ts: int) -> int:
    """Convert a unix timestamp to an approximate Cardano mainnet absolute slot."""
    return SHELLEY_START_SLOT + max(0, unix_ts - SHELLEY_START_TIMESTAMP)


def slot_to_epoch(slot: int) -> int:
    """Convert mainnet absolute slot to Shelley-era epoch number."""
    if slot < SHELLEY_START_SLOT:
        return 0
    return SHELLEY_START_EPOCH + ((slot - SHELLEY_START_SLOT) // SLOTS_PER_EPOCH)


def bootstrap_blockfrost(
    start_ts: int, base_url: str, project_id: str
) -> BlockPoint:
    slot = ts_to_slot(start_ts)
    log.info("Bootstrap: estimated slot %d for timestamp %d", slot, start_ts)
    for offset in range(50):
        try_slot = max(0, slot - offset)
        b = blockfrost_get(
            base_url, f"/blocks/slot/{try_slot}", project_id
        )
        if b is not None:
            bp = BlockPoint(
                slot=int(b.get("slot", try_slot)),
                hash_hex=str(b.get("hash", "")),
                height=int(b.get("height", 0) or 0),
                timestamp=int(b.get("time", 0) or 0),
            )
            log.info(
                "Bootstrap: resolved slot=%d hash=%s height=%d ts=%s",
                bp.slot,
                bp.hash_hex[:16] + "...",
                bp.height,
                datetime.fromtimestamp(bp.timestamp, tz=timezone.utc).isoformat()
                if bp.timestamp
                else "?",
            )
            return bp
    raise SystemExit(
        "Blockfrost bootstrap: no block found for slots near start timestamp."
    )


def koios_get_with_retry(url: str, params: list[tuple[str, str]]) -> list[dict[str, Any]]:
    last_status = None
    for attempt in range(MAX_RETRIES):
        try:
            r = requests.get(url, params=params, timeout=40)
            if r.status_code == 429 or r.status_code >= 500:
                last_status = r.status_code
                time.sleep(RETRY_BASE_DELAY * (2**attempt))
                continue
            r.raise_for_status()
            data = r.json()
            return data if isinstance(data, list) else []
        except requests.RequestException:
            if attempt == MAX_RETRIES - 1:
                break
            time.sleep(RETRY_BASE_DELAY * (2**attempt))
    raise SystemExit(f"Koios bootstrap failed for {url} (status={last_status})")


def bootstrap_start_point(
    start_ts: int,
    explicit: BlockPoint | None,
    blockfrost_project_id: str,
    blockfrost_url: str,
    koios_url: str,
    enable_koios: bool,
) -> BlockPoint:
    if explicit:
        return explicit
    if blockfrost_project_id:
        return bootstrap_blockfrost(start_ts, blockfrost_url, blockfrost_project_id)
    if not enable_koios:
        raise SystemExit(
            "UTxO RPC needs a historical intersection point. Provide --start-slot and --start-hash, "
            "or use --blockfrost-project-id for bootstrap, or allow Koios (remove --no-koios-bootstrap)."
        )

    rows = koios_get_with_retry(
        f"{koios_url.rstrip('/')}/blocks",
        [
            ("block_time", f"gte.{start_ts}"),
            ("order", "block_time.asc"),
            ("limit", "1"),
        ],
    )
    if not rows:
        raise SystemExit("Koios bootstrap returned no block for the requested start timestamp.")
    b = rows[0]
    return BlockPoint(
        slot=int(b.get("abs_slot", 0)),
        hash_hex=str(b.get("hash", "")),
        height=int(b.get("block_height", 0) or 0),
        timestamp=int(b.get("block_time", 0) or 0),
    )


def normalize_block_ts(block_ts: int) -> int:
    if block_ts > 10_000_000_000:
        return block_ts // 1000
    return block_ts


def get_ex_prices(
    q_stub: query_pb2_grpc.QueryServiceStub, metadata: tuple[tuple[str, str], ...]
) -> tuple[Fraction, Fraction]:
    params = q_stub.ReadParams(query_pb2.ReadParamsRequest(), metadata=metadata)
    p = params.values.cardano
    mem = p.prices.memory
    steps = p.prices.steps
    mem_price = Fraction(mem.numerator, mem.denominator) if mem.denominator else Fraction(0, 1)
    step_price = Fraction(steps.numerator, steps.denominator) if steps.denominator else Fraction(0, 1)
    return mem_price, step_price


def redeemer_fee_lovelace(
    redeemer: cardano_pb2.Redeemer, mem_price: Fraction, step_price: Fraction
) -> int:
    ex = redeemer.ex_units
    total = Fraction(ex.memory, 1) * mem_price + Fraction(ex.steps, 1) * step_price
    return int(total)


def tx_redeemers(tx: cardano_pb2.Tx) -> list[cardano_pb2.Redeemer]:
    out: list[cardano_pb2.Redeemer] = []
    for i in tx.inputs:
        if i.HasField("redeemer"):
            out.append(i.redeemer)
    for m in tx.mint:
        if m.HasField("redeemer"):
            out.append(m.redeemer)
    for c in tx.certificates:
        if c.HasField("redeemer"):
            out.append(c.redeemer)
    for w in tx.withdrawals:
        if w.HasField("redeemer"):
            out.append(w.redeemer)

    seen: set[tuple[int, int]] = set()
    uniq: list[cardano_pb2.Redeemer] = []
    for r in out:
        key = (int(r.purpose), int(r.index))
        if key not in seen:
            seen.add(key)
            uniq.append(r)
    return uniq


def ref_to_block_point(ref: sync_pb2.BlockRef) -> BlockPoint:
    return BlockPoint(
        slot=int(ref.slot),
        hash_hex=ref.hash.hex() if ref.hash else "",
        height=int(ref.height) if ref.height else 0,
        timestamp=int(ref.timestamp) if ref.timestamp else 0,
    )


def run_utxorpc(
    endpoint: str,
    api_key: str,
    start_ts: int,
    end_ts: int,
    start_point: BlockPoint,
    verbose: bool,
    dump_batch_size: int,
) -> dict[str, Any]:
    md = (("dmtr-api-key", api_key),)
    channel = grpc.secure_channel(endpoint, grpc.ssl_channel_credentials())
    sync_stub = sync_pb2_grpc.SyncServiceStub(channel)
    query_stub = query_pb2_grpc.QueryServiceStub(channel)

    mem_price, step_price = get_ex_prices(query_stub, md)

    block_count = 0
    tx_count = 0
    tx_with_plutus = 0
    redeemer_count = 0
    plutus_fees = 0
    fee_events: list[dict[str, Any]] = []
    tx_breakdown: list[dict[str, Any]] = []

    current = start_point
    done = False
    effective_batch = dump_batch_size

    try:
        while not done:
            req = sync_pb2.DumpHistoryRequest(
                start_token=current.to_ref(),
                max_items=effective_batch,
            )
            try:
                resp = sync_stub.DumpHistory(req, metadata=md)
            except grpc.RpcError as e:
                if (
                    e.code() == grpc.StatusCode.OUT_OF_RANGE
                    and effective_batch > 1
                ):
                    effective_batch = max(1, effective_batch // 2)
                    log.info(
                        "Response exceeded 4MB, retrying with batch size %d",
                        effective_batch,
                    )
                    continue
                raise
            last_ts: int | None = None
            for any_block in resp.block:
                if any_block.HasField("cardano"):
                    last_ts = normalize_block_ts(int(any_block.cardano.timestamp))
            range_span = end_ts - start_ts
            if range_span > 0 and last_ts is not None:
                progress = min(100.0, max(0.0, (last_ts - start_ts) / range_span * 100.0))
                log.info(
                    "DumpHistory response: %d blocks (batch=%d) %.1f%% complete",
                    len(resp.block),
                    effective_batch,
                    progress,
                )
            else:
                log.info("DumpHistory response: %d blocks (batch=%d)", len(resp.block), effective_batch)
            # Stop if we've gone before our range (DumpHistory returns backward, or range is future)
            if last_ts is not None and last_ts < start_ts:
                log.info("Reached blocks before range start, stopping")
                break
            for any_block in resp.block:
                if not any_block.HasField("cardano"):
                    continue
                block = any_block.cardano
                block_ts = normalize_block_ts(int(block.timestamp))
                if block_ts < start_ts:
                    continue
                if block_ts > end_ts:
                    done = True
                    break

                block_count += 1
                for tx in block.body.tx:
                    tx_count += 1
                    tx_hash_hex = tx.hash.hex() if tx.hash else ""
                    tx_fee_sum = 0
                    tx_redeemer_n = 0

                    for r in tx_redeemers(tx):
                        fee = redeemer_fee_lovelace(r, mem_price, step_price)
                        tx_fee_sum += fee
                        tx_redeemer_n += 1
                        redeemer_count += 1
                        fee_events.append(
                            {
                                "tx_hash": tx_hash_hex,
                                "tx_timestamp": block_ts,
                                "tx_slot": int(block.header.slot),
                                "fee_lovelace": fee,
                            }
                        )
                        if verbose:
                            tx_breakdown.append(
                                {
                                    "tx_hash": tx_hash_hex,
                                    "tx_timestamp": block_ts,
                                    "fee_lovelace": fee,
                                    "purpose": int(r.purpose),
                                    "index": int(r.index),
                                }
                            )

                    if tx_redeemer_n > 0:
                        tx_with_plutus += 1
                        plutus_fees += tx_fee_sum

                if block_count % LOG_BATCH_SIZE == 0:
                    log.info(
                        "blocks=%d slot=%d height=%d ts=%s tx=%d plutus_fees=%d",
                        block_count,
                        block.header.slot,
                        block.header.height,
                        datetime.fromtimestamp(block_ts, tz=timezone.utc).isoformat(),
                        tx_count,
                        plutus_fees,
                    )

            if done or not resp.block:
                break
            # Reached end of chain (partial batch = no more blocks)
            if len(resp.block) < effective_batch:
                break
            if not resp.next_token.hash:
                break
            current = ref_to_block_point(resp.next_token)
    except grpc.RpcError as e:
        raise SystemExit(f"DumpHistory error: {e}") from e
    finally:
        channel.close()

    return {
        "start_utc": datetime.fromtimestamp(start_ts, tz=timezone.utc).isoformat(),
        "end_utc": datetime.fromtimestamp(end_ts, tz=timezone.utc).isoformat(),
        "block_count": block_count,
        "tx_count": tx_count,
        "tx_with_plutus_count": tx_with_plutus,
        "redeemer_count": redeemer_count,
        "plutus_fees_lovelace": plutus_fees,
        "plutus_fees_ada": plutus_fees / 1_000_000,
        "_fee_events": fee_events,
        **({"tx_breakdown": tx_breakdown} if verbose else {}),
    }


def choose_chart_granularity(start_utc: str, end_utc: str) -> str:
    start_dt = datetime.fromisoformat(start_utc)
    end_dt = datetime.fromisoformat(end_utc)
    span_seconds = (end_dt - start_dt).total_seconds()
    return "hour" if span_seconds <= 3 * 24 * 3600 else "day"


def bucket_start(dt: datetime, granularity: str) -> datetime:
    if granularity == "hour":
        return dt.replace(minute=0, second=0, microsecond=0)
    if granularity == "day":
        return dt.replace(hour=0, minute=0, second=0, microsecond=0)
    if granularity == "month":
        return dt.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
    if granularity == "year":
        return dt.replace(month=1, day=1, hour=0, minute=0, second=0, microsecond=0)
    raise ValueError(f"Unsupported granularity: {granularity}")


def next_bucket(dt: datetime, granularity: str) -> datetime:
    if granularity == "hour":
        return datetime.fromtimestamp(int(dt.timestamp()) + 3600, tz=timezone.utc)
    if granularity == "day":
        return datetime.fromtimestamp(int(dt.timestamp()) + 86400, tz=timezone.utc)
    if granularity == "month":
        if dt.month == 12:
            return dt.replace(year=dt.year + 1, month=1, day=1)
        return dt.replace(month=dt.month + 1, day=1)
    if granularity == "year":
        return dt.replace(year=dt.year + 1, month=1, day=1)
    raise ValueError(f"Unsupported granularity: {granularity}")


def bucket_label(dt: datetime, granularity: str) -> str:
    if granularity == "hour":
        return dt.strftime("%Y-%m-%d %H:00")
    if granularity == "day":
        return dt.strftime("%Y-%m-%d")
    if granularity == "month":
        return dt.strftime("%Y-%m")
    if granularity == "year":
        return dt.strftime("%Y")
    raise ValueError(f"Unsupported granularity: {granularity}")


def build_period_totals(fee_events: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    totals: dict[str, dict[str, int]] = {
        "epochly": defaultdict(int),
        "weekly": defaultdict(int),
        "daily": defaultdict(int),
        "monthly": defaultdict(int),
        "yearly": defaultdict(int),
    }
    for event in fee_events:
        ts = event.get("tx_timestamp")
        slot = event.get("tx_slot")
        fee = event.get("fee_lovelace")
        if not isinstance(ts, int) or not isinstance(fee, int):
            continue
        dt = datetime.fromtimestamp(ts, tz=timezone.utc)
        iso_year, iso_week, _ = dt.isocalendar()
        week_label = f"{iso_year}-W{iso_week:02d}"
        totals["weekly"][week_label] += fee
        totals["daily"][bucket_label(bucket_start(dt, "day"), "day")] += fee
        totals["monthly"][bucket_label(bucket_start(dt, "month"), "month")] += fee
        totals["yearly"][bucket_label(bucket_start(dt, "year"), "year")] += fee
        if isinstance(slot, int):
            epoch_no = slot_to_epoch(slot)
            totals["epochly"][f"epoch-{epoch_no}"] += fee

    out: dict[str, list[dict[str, Any]]] = {}
    for key in ("epochly", "yearly", "monthly", "weekly", "daily"):
        rows = []
        for bucket in sorted(totals[key].keys()):
            lovelace = totals[key][bucket]
            rows.append(
                {
                    "bucket": bucket,
                    "plutus_fees_lovelace": lovelace,
                    "plutus_fees_ada": lovelace / 1_000_000,
                }
            )
        out[key] = rows
    return out


def build_period_stats(
    period_totals: dict[str, list[dict[str, Any]]],
) -> dict[str, dict[str, Any]]:
    stats: dict[str, dict[str, Any]] = {}
    for key in ("epochly", "monthly", "weekly", "daily"):
        rows = period_totals.get(key, [])
        if not rows:
            stats[key] = {
                "bucket_count": 0,
                "max": None,
                "min": None,
                "average_plutus_fees_lovelace": 0,
                "average_plutus_fees_ada": 0.0,
            }
            continue
        max_row = max(rows, key=lambda r: int(r.get("plutus_fees_lovelace", 0)))
        min_row = min(rows, key=lambda r: int(r.get("plutus_fees_lovelace", 0)))
        total = sum(int(r.get("plutus_fees_lovelace", 0)) for r in rows)
        avg = total / len(rows)
        stats[key] = {
            "bucket_count": len(rows),
            "max": {
                "bucket": max_row["bucket"],
                "plutus_fees_lovelace": int(max_row["plutus_fees_lovelace"]),
                "plutus_fees_ada": float(max_row["plutus_fees_ada"]),
            },
            "min": {
                "bucket": min_row["bucket"],
                "plutus_fees_lovelace": int(min_row["plutus_fees_lovelace"]),
                "plutus_fees_ada": float(min_row["plutus_fees_ada"]),
            },
            "average_plutus_fees_lovelace": int(avg),
            "average_plutus_fees_ada": avg / 1_000_000,
        }
    return stats


def build_chart_series(
    start_utc: str, end_utc: str, fee_events: list[dict[str, Any]], granularity: str
) -> list[dict[str, Any]]:
    start_dt = bucket_start(datetime.fromisoformat(start_utc), granularity)
    end_dt = datetime.fromisoformat(end_utc)
    by_bucket: dict[str, int] = defaultdict(int)
    for event in fee_events:
        ts = event.get("tx_timestamp")
        fee = event.get("fee_lovelace")
        if isinstance(ts, int) and isinstance(fee, int):
            dt = datetime.fromtimestamp(ts, tz=timezone.utc)
            by_bucket[bucket_label(bucket_start(dt, granularity), granularity)] += fee

    out: list[dict[str, Any]] = []
    cur = start_dt
    while cur <= end_dt:
        key = bucket_label(cur, granularity)
        lovelace = by_bucket.get(key, 0)
        out.append(
            {
                "bucket": key,
                "plutus_fees_lovelace": lovelace,
                "plutus_fees_ada": lovelace / 1_000_000,
            }
        )
        cur = next_bucket(cur, granularity)
    return out


def build_output(result: dict[str, Any]) -> dict[str, Any]:
    fee_events = result.pop("_fee_events", [])
    period_totals = build_period_totals(fee_events)
    result["period_totals"] = period_totals
    result["period_stats"] = build_period_stats(period_totals)
    granularity = choose_chart_granularity(result["start_utc"], result["end_utc"])
    result["chart"] = {
        "granularity": granularity,
        "series": build_chart_series(result["start_utc"], result["end_utc"], fee_events, granularity),
    }
    return result


def render_ascii_chart(series: list[dict[str, Any]], width: int = 40) -> list[str]:
    values = [int(item.get("plutus_fees_lovelace", 0)) for item in series]
    max_v = max(values) if values else 0
    if max_v == 0:
        return [f"{i['bucket']} | 0" for i in series]
    lines = []
    for item in series:
        v = int(item.get("plutus_fees_lovelace", 0))
        lines.append(f"{item['bucket']} | {'#' * int((v / max_v) * width)} {v}")
    return lines


def print_human_summary(out: dict[str, Any]) -> None:
    lovelace = out["plutus_fees_lovelace"]
    ada = lovelace / 1_000_000
    print("--- Summary ---")
    print(
        f"Blocks: {out['block_count']}, Tx scanned: {out['tx_count']}, "
        f"Tx with Plutus: {out['tx_with_plutus_count']}, Redeemers: {out['redeemer_count']}"
    )
    print(f"Plutus fees: {lovelace} lovelace ({ada:,.6f} ADA)")
    print()
    print("--- Period Totals ---")
    for label in ("epochly", "yearly", "monthly", "weekly", "daily"):
        rows = out.get("period_totals", {}).get(label, [])
        if not rows:
            print(f"{label.capitalize()}: none")
            continue
        print(f"{label.capitalize()}:")
        for row in rows:
            print(
                f"  {row['bucket']}: {row['plutus_fees_lovelace']} lovelace "
                f"({row['plutus_fees_ada']:.6f} ADA)"
            )
    print()
    print("--- Period Stats (Max/Min/Average) ---")
    for label in ("epochly", "monthly", "weekly", "daily"):
        s = out.get("period_stats", {}).get(label, {})
        if not s or not s.get("bucket_count"):
            print(f"{label.capitalize()}: none")
            continue
        max_row = s["max"]
        min_row = s["min"]
        print(f"{label.capitalize()}:")
        print(
            f"  Max: {max_row['bucket']} -> {max_row['plutus_fees_lovelace']} lovelace "
            f"({max_row['plutus_fees_ada']:.6f} ADA)"
        )
        print(
            f"  Min: {min_row['bucket']} -> {min_row['plutus_fees_lovelace']} lovelace "
            f"({min_row['plutus_fees_ada']:.6f} ADA)"
        )
        print(
            f"  Avg: {s['average_plutus_fees_lovelace']} lovelace "
            f"({s['average_plutus_fees_ada']:.6f} ADA)"
        )
    chart = out.get("chart", {})
    series = chart.get("series", [])
    if series:
        print()
        print(f"--- Fee Chart ({chart.get('granularity', 'day')}) ---")
        for line in render_ascii_chart(series):
            print(line)


def main() -> None:
    args = parse_args()
    explicit = None
    if args.start_slot and args.start_hash:
        explicit = BlockPoint(
            slot=args.start_slot,
            hash_hex=args.start_hash,
            height=args.start_height,
            timestamp=args.start,
        )
    start_point = bootstrap_start_point(
        start_ts=args.start,
        explicit=explicit,
        blockfrost_project_id=(args.blockfrost_project_id or "").strip(),
        blockfrost_url=args.bootstrap_blockfrost_url,
        koios_url=args.bootstrap_koios_url,
        enable_koios=not args.no_koios_bootstrap,
    )
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    result = run_utxorpc(
        endpoint=args.utxorpc_endpoint,
        api_key=args.api_key,
        start_ts=args.start,
        end_ts=args.end,
        start_point=start_point,
        verbose=args.verbose,
        dump_batch_size=args.dump_batch_size,
    )
    out = build_output(result)
    print(json.dumps(out, indent=2))
    if not args.json_only:
        print()
        print_human_summary(out)


if __name__ == "__main__":
    main()
