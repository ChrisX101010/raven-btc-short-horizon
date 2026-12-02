"""Develop with purged chronological folds, then evaluate a frozen holdout."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.linear_model import Ridge
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from research.data import SECOND, load_features

SPOT = ["spot_age", "spot_spread", "spot_imbalance", "spot_return_5", "spot_flow_5"]
PERP = SPOT + ["perp_basis", "perp_return_5"]
INTERACTION = PERP + ["perp_return_x_age"]
MODELS = {"spot": SPOT, "perp": PERP, "interaction": INTERACTION}
HORIZONS = (5, 30)
ALPHA = 100.0
PURGE_SECONDS = 30


def parse_utc(value):
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() != timezone.utc.utcoffset(stamp) or stamp.microsecond:
        raise argparse.ArgumentTypeError("Use whole-second UTC timestamps, e.g. 2026-12-03T00:00:00Z")
    return int(stamp.timestamp())


def model_digest():
    code = Path(__file__).parent
    return hashlib.sha256(b"".join((code / name).read_bytes()
                                   for name in ("data.py", "evaluate.py"))).hexdigest()


def folds(start, cutoff):
    boundaries = np.linspace(start, cutoff, 5, dtype=np.int64)
    for index in range(1, 4):
        yield int(boundaries[index]), int(boundaries[index + 1])


def metrics(actual, forecast, horizon):
    actual, forecast = np.asarray(actual), np.asarray(forecast)
    if not len(actual):
        return {"n": 0}
    error = actual - forecast
    zero_sse = float(actual @ actual)
    corr = (float(np.corrcoef(actual, forecast)[0, 1])
            if np.std(actual) > 0 and np.std(forecast) > 0 else None)
    threshold = 1.0 if horizon == 5 else 2.0
    directions = {}
    for level in (threshold / 2, threshold, threshold * 2):
        keep = np.abs(actual) > level
        count = int(keep.sum())
        directions[str(level)] = {"n": count, "accuracy": float(np.mean(
            np.sign(actual[keep]) == np.sign(forecast[keep]))) if count else None}
    return {"n": len(actual), "r2_zero": 1 - float(error @ error) / zero_sse if zero_sse else None,
            "ic": corr, "rmse_bp": float(np.sqrt(np.mean(error**2))),
            "zero_rmse_bp": float(np.sqrt(np.mean(actual**2))), "directional": directions}


def score(train, test, split):
    output = []
    for horizon in HORIZONS:
        target = f"y_{horizon}"
        train_rows = train.dropna(subset=INTERACTION + [target])
        test_rows = test.dropna(subset=INTERACTION + [target])
        if len(train_rows) < 100 or test_rows.empty:
            raise ValueError(f"Insufficient valid rows for {split}, horizon={horizon}: "
                             f"train={len(train_rows)}, evaluation={len(test_rows)}")
        dates = pd.to_datetime(test_rows.index, unit="s", utc=True).date
        for name, columns in MODELS.items():
            model = make_pipeline(StandardScaler(), Ridge(alpha=ALPHA))
            model.fit(train_rows[columns], train_rows[target])
            prediction = pd.Series(model.predict(test_rows[columns]), index=test_rows.index)
            entry = {"split": split, "model": name, "horizon_seconds": horizon,
                     "train_rows": len(train_rows), "candidate_test_rows": len(test),
                     **metrics(test_rows[target], prediction, horizon)}
            entry["daily_utc"] = {
                str(day): metrics(group[target], prediction.loc[group.index], horizon)
                for day, group in test_rows.groupby(dates)
            }
            age_groups = test_rows["spot_age"].ge(0.25).map(
                {False: "under_250ms", True: "at_least_250ms"}
            )
            entry["spot_quote_age"] = {
                group_name: metrics(group[target], prediction.loc[group.index], horizon)
                for group_name, group in test_rows.groupby(age_groups)
            }
            output.append(entry)
    return output


def save(path, payload):
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".partial")
    temporary.write_text(json.dumps(payload, indent=2, allow_nan=False) + "\n")
    temporary.replace(path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=["sample", "develop", "freeze", "holdout"])
    parser.add_argument("--capture", type=Path, default=Path("capture"))
    parser.add_argument("--reports", type=Path, default=Path("reports"))
    parser.add_argument("--start", required=True, type=parse_utc)
    parser.add_argument("--end", required=True, type=parse_utc)
    args = parser.parse_args()

    if args.stage == "sample":
        if args.end <= args.start:
            parser.error("End must follow start.")
        frame = load_features(args.capture, args.start * SECOND, args.end * SECOND)
        print(frame.drop(columns="spot_mid").count().to_string())
        return

    cutoff = args.start + (args.end - args.start) * 4 // 5
    if args.end - args.start < 300:
        parser.error("The interval must span at least five minutes.")
    identity = {"start_utc_s": args.start, "cutoff_utc_s": cutoff,
                "end_utc_s": args.end, "research_sha256": model_digest()}
    protocol = args.reports / "protocol.json"
    development = args.reports / "development.json"
    if args.stage == "freeze":
        if json.loads(development.read_text())["protocol"] != identity:
            parser.error("Development must match the protocol being frozen.")
        if protocol.exists():
            parser.error("A protocol is already frozen in this reports directory.")
        save(protocol, identity)
        return

    if args.stage == "develop":
        if protocol.exists():
            parser.error("The model is frozen for this reports directory.")
        frame = load_features(args.capture, args.start * SECOND, cutoff * SECOND)
        runs = []
        for number, (left, right) in enumerate(folds(args.start, cutoff), 1):
            train = frame.loc[frame.index < left - PURGE_SECONDS]
            # Labels on these rows must remain within this validation block.
            test = frame.loc[(frame.index >= left) & (frame.index < right - PURGE_SECONDS)]
            runs.extend(score(train, test, f"walk_forward_{number}"))
        save(development, {"protocol": identity, "results": runs})
        return

    if json.loads(protocol.read_text()) != identity:
        parser.error("Current code and time boundaries must match the frozen protocol.")
    receipt = args.reports / "holdout-started.json"
    try:
        with receipt.open("x") as handle:
            json.dump(identity, handle, indent=2)
    except FileExistsError:
        parser.error("The holdout was already accessed or attempted. Review the receipt.")
    frame = load_features(args.capture, args.start * SECOND, args.end * SECOND)
    train = frame.loc[frame.index < cutoff - PURGE_SECONDS]
    test = frame.loc[frame.index >= cutoff]
    save(args.reports / "holdout.json", {"protocol": identity,
                                       "results": score(train, test, "holdout")})


if __name__ == "__main__":
    main()
