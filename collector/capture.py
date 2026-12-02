"""Record public BTCUSDT streams, using the local receive clock."""
import argparse
import asyncio
import contextlib
from datetime import datetime, timezone
import fcntl
import json
import logging
import os
from pathlib import Path
import random
import signal
import time
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException

SPOT = "wss://data-stream.binance.vision/ws"
FUTURES = "wss://fstream.binance.com"
FEEDS = {
    "spot_book": f"{SPOT}/btcusdt@bookTicker",
    "spot_trade": f"{SPOT}/btcusdt@aggTrade",
    "perp_book": f"{FUTURES}/public/ws/btcusdt@bookTicker",
    "perp_trade": f"{FUTURES}/market/ws/btcusdt@aggTrade",
}
SCHEMA = pa.schema([
    ("recv_ns", pa.int64()), ("event_ms", pa.int64()), ("transaction_ms", pa.int64()),
    ("exchange_id", pa.int64()), ("connection_id", pa.string()),
    ("bid", pa.float64()), ("ask", pa.float64()),
    ("bid_qty", pa.float64()), ("ask_qty", pa.float64()),
    ("trade_price", pa.float64()), ("trade_qty", pa.float64()),
    ("buyer_is_maker", pa.bool_()),
])


def decode(feed, payload, recv_ns, connection_id):
    message = json.loads(payload)
    if message["s"] != "BTCUSDT":
        raise ValueError("unexpected symbol")
    record = {
        "recv_ns": recv_ns, "event_ms": message.get("E"),
        "transaction_ms": message.get("T"), "connection_id": connection_id,
    }
    if feed.endswith("_book"):
        record.update(exchange_id=message["u"], bid=float(message["b"]),
                      ask=float(message["a"]), bid_qty=float(message["B"]),
                      ask_qty=float(message["A"]))
    else:
        record.update(exchange_id=message["a"], trade_price=float(message["p"]),
                      trade_qty=float(message["q"]), buyer_is_maker=message["m"])
    return record


async def receive(feed, url, queue):
    delay = 1
    while True:
        connection_id = uuid4().hex
        try:
            async with connect(url, open_timeout=12, close_timeout=3,
                               ping_interval=20, ping_timeout=20) as socket:
                logging.info("connected feed=%s connection=%s", feed, connection_id)
                while True:
                    payload = await asyncio.wait_for(socket.recv(), timeout=30)
                    recv_ns = time.time_ns()
                    try:
                        record = decode(feed, payload, recv_ns, connection_id)
                    except (KeyError, ValueError, TypeError):
                        logging.warning("unexpected message feed=%s payload=%.180s", feed, payload)
                        continue
                    await queue.put((feed, record))
                    delay = 1
        except (OSError, TimeoutError, WebSocketException) as error:
            logging.warning("reconnecting feed=%s connection=%s delay=%ss error=%s",
                            feed, connection_id, delay, error)
            await asyncio.sleep(delay + random.random())
            delay = min(delay * 2, 30)


def write_parts(root, batches):
    for (feed, hour), rows in batches.items():
        partition = root / feed / hour
        partition.mkdir(parents=True, exist_ok=True)
        final = partition / f"{rows[0]['recv_ns']}-{uuid4().hex}.parquet"
        partial = final.with_suffix(".partial")
        table = pa.Table.from_pylist(rows, schema=SCHEMA)
        pq.write_table(table, partial, compression="zstd")
        with partial.open("rb") as handle:
            os.fsync(handle.fileno())
        partial.replace(final)
        directory = os.open(partition, os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)


def write_status(root, feeds):
    status = root / "status.json"
    partial = status.with_suffix(".partial")
    partial.write_text(json.dumps({"pid": os.getpid(), "heartbeat_ns": time.time_ns(),
                                   "feeds": feeds}, indent=2) + "\n")
    partial.replace(status)


async def capture(root, stop_after):
    root.mkdir(parents=True, exist_ok=True)
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    if stop_after:
        loop.call_later(stop_after, stop.set)

    with (root / "capture.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        queue = asyncio.Queue(maxsize=60_000)
        feeds = {feed: {"rows": 0, "first_ns": None, "last_ns": None} for feed in FEEDS}
        tasks = [asyncio.create_task(receive(feed, url, queue)) for feed, url in FEEDS.items()]
        write_status(root, feeds)
        try:
            while not stop.is_set() or not queue.empty():
                if stop.is_set():
                    await cancel(tasks)
                deadline = loop.time() + 10
                batches = {}
                for _ in range(20_000):
                    remaining = deadline - loop.time()
                    if remaining <= 0 or (stop.is_set() and queue.empty()):
                        break
                    try:
                        feed, row = await asyncio.wait_for(queue.get(), remaining)
                    except TimeoutError:
                        break
                    hour = datetime.fromtimestamp(row["recv_ns"] // 10**9, timezone.utc)
                    batches.setdefault((feed, hour.strftime("%Y-%m-%dT%HZ")), []).append(row)
                await asyncio.to_thread(write_parts, root, batches)
                for (feed, _), rows in batches.items():
                    summary = feeds[feed]
                    summary["rows"] += len(rows)
                    if summary["first_ns"] is None:
                        summary["first_ns"] = rows[0]["recv_ns"]
                    summary["last_ns"] = rows[-1]["recv_ns"]
                write_status(root, feeds)
                now = time.time_ns()
                silent = [name for name, stats in feeds.items()
                          if stats["last_ns"] is None or now - stats["last_ns"] > 30 * 10**9]
                if silent:
                    logging.warning("no recent persisted rows feed=%s", ",".join(silent))
                for task in tasks:
                    if task.done() and not task.cancelled():
                        task.result()
                if stop.is_set():
                    await cancel(tasks)
        finally:
            await cancel(tasks)


async def cancel(tasks):
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


def status(root):
    try:
        report = json.loads((root / "status.json").read_text())
    except FileNotFoundError:
        print("No capture status recorded.")
        return 1
    now = time.time_ns()
    ready = now - report["heartbeat_ns"] <= 35 * 10**9
    try:
        os.kill(report["pid"], 0)
    except ProcessLookupError:
        ready = False
    for feed, stats in report["feeds"].items():
        last = stats["last_ns"]
        age = (now - last) / 10**9 if last is not None else float("inf")
        first = stats["first_ns"]
        span = (last - first) / (3600 * 10**9) if last is not None else 0
        print(f"{feed:11s} {stats['rows']:12,d} persisted  "
              f"last {age:6.1f}s ago  span {span:7.2f}h")
        ready = ready and stats["rows"] > 0 and 0 <= age <= 30
    print("CAPTURE_READY" if ready else "CAPTURE_WAITING")
    return 0 if ready else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("action", choices=["run", "status"])
    parser.add_argument("--root", type=Path, default=Path("capture"))
    parser.add_argument("--stop-after", type=int, default=0, help="Smoke test duration in seconds")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)sZ %(levelname)s %(message)s")
    logging.Formatter.converter = time.gmtime
    if args.action == "status":
        raise SystemExit(status(args.root))
    with contextlib.suppress(KeyboardInterrupt):
        asyncio.run(capture(args.root, args.stop_after))
