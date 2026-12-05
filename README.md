# Raven BTC Short-Horizon Alpha

Hristos Nenkov · nenkov2004@gmail.com

## Start capture in WSL

Requires Python 3.10 or newer with venv, and permission to access Binance's public feeds. Install the `python3-venv` package in WSL if venv creation fails.

```bash
bash capture.sh start
bash capture.sh status
```

Start waits up to about one minute to observe rows written to Parquet for all four feeds. `CAPTURE_READY` confirms recent persisted rows for all four. Check `capture/collector.log` if a feed is missing. Keep the Windows host awake and WSL running. Avoid starting a second collector if another instance is already recording the required four streams. Capture uses no keys.

To stop and flush the collector, run `kill -TERM "$(cat capture/pid)"` while its PID is still current. Startup can be rerun after a graceful stop. Every file is written under its stream and UTC hour. `recv_ns` marks the time the application receives the message. The spot BBO feed supplies an update ID and omits exchange timestamps, so both exchange-time columns are null for that feed. Retain those nulls. Feed gaps and reconnects must be quantified after capture. The status span alone does not establish continuity.

[Spot stream specification](https://developers.binance.com/en/docs/catalog/core-trading-spot-trading/api/ws-streams/~) · [Futures public streams](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/public) · [Futures market streams](https://developers.binance.com/en/docs/catalog/core-trading-derivatives-trading-usd-s-m-futures/api/ws-streams/market)

## Capture and coverage

The fixed UTC window ran from 2 December 2026 at 21:16 to 5 December at 21:16. The collector persisted 322,992,757 events across the four BTCUSDT spot and USD-M perpetual streams on a Windows host running WSL. Events were written to partitioned Parquet using local receive time. Incremental depth was outside the implemented scope.

All feeds had records spanning the window boundaries. The gap-based estimator reported 62.70%–62.72% coverage, with longest per-feed gaps of 13.23–14.52 hours. The capture therefore falls short of the requested 72 continuous hours. Coverage is an estimate based on intervals greater than ten seconds between messages, including the interval edges. See [quality.json](results/quality.json) for counts, anomalies and reconnects. I did not fill these gaps with historical data.

## Research question and evaluation

Does the recent perpetual return help predict the spot midpoint more when the latest spot quote is older? I compared a spot-only ridge, a ridge with perpetual features, and a ridge with those features plus one quote-age interaction. The target is the 5-second or 30-second log change in the simple spot midpoint, in basis points. Features follow a one-second receive-time grid.

Development used expanding chronological folds with a 30-second purge. Scaling was fit on training data only. The last 20% of the fixed window was held out under the committed protocol. All comparisons at each horizon use the same eligible rows. Overlapping return labels create dependence between rows. Holdout observations fall on one UTC day, so they do not establish day-to-day stability.

| Horizon | Model | n | R² vs zero | IC | RMSE (bp) | Direction accuracy |
|---|---|---:|---:|---:|---:|---:|
| 5 s | Spot | 51,612 | +0.006209 | 0.07945 | 9.0498 | 53.78% |
| 5 s | Spot + perp | 51,612 | +0.006145 | 0.07840 | 9.0501 | 53.72% |
| 5 s | Spot + perp + interaction | 51,612 | +0.006050 | 0.07780 | 9.0505 | 53.76% |
| 30 s | Spot | 51,423 | −0.000070 | 0.01343 | 21.3526 | 51.14% |
| 30 s | Spot + perp | 51,423 | −0.000141 | 0.01352 | 21.3533 | 51.45% |
| 30 s | Spot + perp + interaction | 51,423 | −0.000226 | 0.01212 | 21.3542 | 51.44% |

Direction accuracy is shown for absolute realized moves greater than 1 bp at 5 s (43,571 rows) and 2 bp at 30 s (45,108 rows). Zero-forecast RMSE was 9.0780 bp and 21.3518 bp, respectively. The spot ridge yields a small improvement over zero at 5 s. At 30 s all three models have marginally higher RMSE than zero. Adding the interaction worsens aggregate holdout RMSE at both horizons relative to the corresponding model with the perp main effects. This experiment provides no aggregate holdout evidence for an incremental benefit from the interaction. It does not estimate transaction costs or support a claim about tradable returns.

## Reproduce a pipeline check

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -r requirements-research.txt
.venv/bin/python -m research.evaluate sample --capture sample_data \
  --start 2026-12-02T21:16:00Z --end 2026-12-02T21:17:00Z
```

[sample_data](sample_data) contains one minute of live data for each feed in the original schema. It can reproduce feature construction. Full-window metrics require the source capture. Read [analysis.ipynb](analysis.ipynb) alongside the committed [development](results/development.json) and [holdout](results/holdout.json) reports for fold, day and quote-age breakdowns.

## What I would change

I would log a separate per-feed uptime series and alert on prolonged staleness from a process independent of the collector. A successful start and end check should be complemented by explicit coverage checks before model development.

## What I would do with another week

1. Run capture on an always-on host for another uninterrupted window, with connection and clock diagnostics.
2. Keep the existing model fixed and compare it across several independent UTC days, reporting coverage and performance for each.
3. Revisit the spot-quote-age hypothesis after collecting repeated blocks, and estimate a cost curve only if the incremental signal persists.
