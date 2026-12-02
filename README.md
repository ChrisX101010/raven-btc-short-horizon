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

## Submission status

Live capture and research results are pending. Raw market data and runtime logs are excluded by Git. Before inviting the reviewer, verify that the repository is private and review Appendix D of the original challenge.
