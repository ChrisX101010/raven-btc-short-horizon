"""Summarize a recorded interval and optionally export a small review sample."""
import argparse
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from research.data import SECOND
from research.evaluate import parse_utc, save

FEEDS = ("spot_book", "spot_trade", "perp_book", "perp_trade")
GAP_SECONDS = 10


def batches(root, feed, start, end, columns=None):
    files = sorted((root / feed).glob("*/*.parquet"))
    for path in files:
        parquet = pq.ParquetFile(path)
        limits = [parquet.metadata.row_group(i).column(0).statistics
                  for i in range(parquet.metadata.num_row_groups)]
        if limits and all(limit and limit.has_min_max and
                          (limit.max < start or limit.min >= end) for limit in limits):
            continue
        dataset = ds.dataset(path, format="parquet")
        bounds = (ds.field("recv_ns") >= start) & (ds.field("recv_ns") < end)
        for batch in dataset.to_batches(columns=columns, filter=bounds):
            if batch.num_rows:
                yield path, batch


def summarize(root, feed, start, end):
    is_book = feed.endswith("_book")
    columns = ["recv_ns", "exchange_id", "event_ms", "connection_id"]
    columns.extend(["bid", "ask", "bid_qty", "ask_qty"] if is_book
                   else ["trade_price", "trade_qty"])
    rows = duplicate_or_backward = invalid = zero_spread = missing_event = 0
    reconnects = backward_clock = gaps = 0
    gap_total = longest_gap = 0.0
    last_time = first_time = last_id = last_connection = None
    files = set()
    for path, batch in batches(root, feed, start, end, columns):
        files.add(path)
        data = batch.to_pandas()
        rows += len(data)
        missing_event += int(data["event_ms"].isna().sum())
        values = data[columns[4:]].to_numpy()
        if is_book:
            invalid += int((~np.isfinite(values).all(axis=1) | (values <= 0).any(axis=1)
                            | (values[:, 0] > values[:, 1])).sum())
            zero_spread += int((values[:, 0] == values[:, 1]).sum())
        else:
            invalid += int((~np.isfinite(values).all(axis=1) | (values <= 0).any(axis=1)).sum())
        ids = data["exchange_id"].to_numpy()
        times = data["recv_ns"].to_numpy()
        connections = data["connection_id"].to_numpy()
        if first_time is None:
            first_time = int(times[0])
        dt = np.diff(times, prepend=last_time if last_time is not None else start) / SECOND
        backward_clock += int((dt < 0).sum())
        large = dt[dt > GAP_SECONDS]
        gaps += len(large)
        gap_total += float(large.sum())
        longest_gap = max(longest_gap, float(large.max(initial=0)))
        duplicate_or_backward += int((np.diff(ids, prepend=last_id if last_id is not None
                                              else ids[0] - 1) <= 0).sum())
        reconnects += int((connections != np.concatenate(([last_connection or connections[0]],
                                                             connections[:-1]))).sum())
        last_id, last_time, last_connection = int(ids[-1]), int(times[-1]), connections[-1]
    tail = (end - (last_time if last_time is not None else start)) / SECOND
    if tail > GAP_SECONDS:
        gaps += 1
        gap_total += tail
        longest_gap = max(longest_gap, tail)
    duration = (end - start) / SECOND
    return {"rows": rows, "rows_per_second": rows / duration, "files": len(files),
            "file_bytes": sum(path.stat().st_size for path in files),
            "first_receive_ns": first_time, "last_receive_ns": last_time,
            "observed_span_hours": (last_time - first_time) / (3600 * SECOND) if rows else 0,
            "gap_threshold_seconds": GAP_SECONDS, "gaps_including_edges": gaps,
            "gap_total_seconds": gap_total, "longest_gap_seconds": longest_gap,
            "coverage_estimate": max(0, 1 - gap_total / duration) if rows else 0,
            "connection_changes": reconnects, "nonincreasing_exchange_ids": duplicate_or_backward,
            "backward_receive_clock": backward_clock, "invalid_records": invalid,
            "zero_spread_records": zero_spread, "missing_event_timestamp": missing_event}


def export_sample(root, output, start, end):
    for feed in FEEDS:
        records = [batch for _, batch in batches(root, feed, start, end)]
        if not records:
            raise ValueError(f"No records in sample period for {feed}.")
        hour = utc_hour(start)
        folder = output / feed / hour
        folder.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_batches(records), folder / "sample.parquet", compression="zstd")


def utc_hour(start):
    return datetime.fromtimestamp(start // SECOND, timezone.utc).strftime("%Y-%m-%dT%HZ")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--capture", type=Path, default=Path("capture"))
    parser.add_argument("--start", required=True, type=parse_utc)
    parser.add_argument("--end", required=True, type=parse_utc)
    parser.add_argument("--out", type=Path, default=Path("results/quality.json"))
    parser.add_argument("--sample", type=Path)
    args = parser.parse_args()
    if args.end <= args.start:
        parser.error("End must follow start.")
    start, end = args.start * SECOND, args.end * SECOND
    if args.sample:
        if args.end - args.start > 60 or utc_hour(start) != utc_hour(end - 1):
            parser.error("For a small sample, use at most 60 seconds within one UTC hour.")
        export_sample(args.capture, args.sample, start, end)
    else:
        save(args.out, {"start_utc_s": args.start, "end_utc_s": args.end,
                        "feeds": {feed: summarize(args.capture, feed, start, end) for feed in FEEDS}})


if __name__ == "__main__":
    main()
