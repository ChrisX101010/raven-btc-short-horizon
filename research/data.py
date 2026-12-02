"""Feature and label construction for the one-second receive-time grid."""
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pandas as pd

SECOND = 10**9
HOUR = 3600 * SECOND
GAP_SECONDS = 3
GRID_CONTEXT = 30 * SECOND
BOOK_COLUMNS = ["recv_ns", "exchange_id", "bid", "ask", "bid_qty", "ask_qty"]
TRADE_COLUMNS = ["recv_ns", "exchange_id", "trade_qty", "buyer_is_maker"]


def load_feed(root: Path, feed: str, columns, start, end):
    import pyarrow.dataset as ds

    # Skip partitions outside the requested interval before constructing the scan.
    files = []
    for hour in range(start // HOUR * HOUR, end, HOUR):
        partition = datetime.fromtimestamp(hour // SECOND, timezone.utc).strftime("%Y-%m-%dT%HZ")
        files.extend(str(path) for path in sorted((root / feed / partition).glob("*.parquet")))
    if not files:
        return pd.DataFrame({
            name: pd.Series(dtype={"recv_ns": "int64", "exchange_id": "int64",
                                   "buyer_is_maker": "bool"}.get(name, "float64"))
            for name in columns
        })
    dataset = ds.dataset(files, format="parquet")
    bounds = (ds.field("recv_ns") >= start) & (ds.field("recv_ns") < end)
    return dataset.to_table(columns=columns, filter=bounds).to_pandas()


def quote_grid(quotes, grid):
    quotes = quotes.sort_values("recv_ns", kind="stable")
    quotes = quotes.drop_duplicates("exchange_id")
    # For a grid instant t, a quote received in (t - 1s, t] first becomes
    # eligible at t. Keep the last quote eligible at every occupied instant.
    quote_tick = (quotes["recv_ns"] + SECOND - 1) // SECOND
    quotes = quotes.set_index(quote_tick)
    quotes = quotes.loc[~quotes.index.duplicated(keep="last")]
    aligned = quotes.reindex(grid, method="ffill")
    quote_age = (grid * SECOND - aligned["recv_ns"]) / SECOND
    valid = ((aligned["bid"] > 0) & (aligned["ask"] > aligned["bid"])
             & (aligned["bid_qty"] > 0) & (aligned["ask_qty"] > 0)
             & np.isfinite(aligned[["bid", "ask", "bid_qty", "ask_qty"]]).all(axis=1)
             & quote_age.between(0, GAP_SECONDS))
    aligned["mid"] = ((aligned["bid"] + aligned["ask"]) / 2).where(valid)
    aligned["age"] = quote_age.where(valid)
    return aligned


def build_features(spot_quotes, perp_quotes, spot_trades, start, end):
    grid = pd.Index(np.arange((start + SECOND - 1) // SECOND,
                              (end + SECOND - 1) // SECOND), name="second")
    spot = quote_grid(spot_quotes, grid)
    perp = quote_grid(perp_quotes, grid)
    frame = pd.DataFrame(index=grid)
    frame["spot_mid"] = spot["mid"]
    frame["spot_age"] = spot["age"]
    frame["spot_spread"] = 1e4 * (spot["ask"] - spot["bid"]) / spot["mid"]
    frame["spot_imbalance"] = ((spot["bid_qty"] - spot["ask_qty"])
                               / (spot["bid_qty"] + spot["ask_qty"]))
    frame["spot_return_5"] = 1e4 * np.log(spot["mid"] / spot["mid"].shift(5))
    trades = spot_trades.sort_values("recv_ns", kind="stable").drop_duplicates("exchange_id")
    signed = trades["trade_qty"].where(~trades["buyer_is_maker"], -trades["trade_qty"])
    signed.index = (trades["recv_ns"] + SECOND - 1) // SECOND
    flow = signed.groupby(level=0).sum().reindex(grid, fill_value=0)
    frame["spot_flow_5"] = flow.rolling(5).sum()
    trade_receipts = trades["recv_ns"].groupby(signed.index.to_numpy()).max()
    last_trade = trade_receipts.reindex(grid, method="ffill")
    frame["spot_flow_5"] = frame["spot_flow_5"].where(
        ((grid * SECOND - last_trade) / SECOND).between(0, 10).rolling(5).sum() == 5
    )
    frame["perp_basis"] = 1e4 * np.log(perp["mid"] / spot["mid"])
    frame["perp_return_5"] = 1e4 * np.log(perp["mid"] / perp["mid"].shift(5))
    frame["perp_return_x_age"] = frame["perp_return_5"] * frame["spot_age"]
    for horizon in (5, 30):
        # A label is invalid if any grid point on its forward path is stale.
        mid = spot["mid"]
        complete = mid.notna().rolling(horizon + 1).sum().shift(-horizon) == horizon + 1
        frame[f"y_{horizon}"] = (1e4 * np.log(mid.shift(-horizon) / mid)).where(complete)
    return frame.replace([np.inf, -np.inf], np.nan)


def load_features(root, start, end):
    if end <= start:
        raise ValueError("End must follow start.")
    tiles = []
    for hour in range(start // HOUR * HOUR, end, HOUR):
        left = max(hour, start)
        right = min(hour + HOUR, end)
        # Keep trailing feature history and 30-second label lookahead at the
        # hour seam, but never read beyond the caller's evaluation boundary.
        lower = max(start, left - GRID_CONTEXT)
        upper = min(end, right + GRID_CONTEXT)
        spot = load_feed(root, "spot_book", BOOK_COLUMNS, lower, upper)
        perp = load_feed(root, "perp_book", BOOK_COLUMNS, lower, upper)
        spot_trades = load_feed(root, "spot_trade", TRADE_COLUMNS, lower, upper)
        frame = build_features(spot, perp, spot_trades, lower, upper)
        target = (frame.index * SECOND >= left) & (frame.index * SECOND < right)
        tiles.append(frame.loc[target])
        del spot, perp, spot_trades
    return pd.concat(tiles)
