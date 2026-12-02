# Research and submission

Review the candidate hypothesis in `DECISIONS.md` and commit your own version before fitting. The market data is local. Choose explicit UTC start and end times covered by all four feeds, at least 72 hours apart, with time left before 7 December 2026 at 13:00 CET. Once you choose the range, the code derives the chronological 80% cutoff from the two boundaries. Supply the same range for every command. A 72-hour time span and the measured gaps both belong in the report.

```bash
.venv/bin/python -m pip install -r requirements-research.txt
read -r -p 'Capture start in UTC (YYYY-MM-DDTHH:MM:SSZ): ' start
read -r -p 'Capture end in UTC (YYYY-MM-DDTHH:MM:SSZ): ' end
.venv/bin/python -m research.evaluate develop --start "$start" --end "$end" --reports results
```

The development command reads only earlier data and runs three expanding-window folds. The same rows are used for each model in a comparison. The spot trade stream's signed quantity is positive for buyer-initiated trades. An ongoing outage longer than ten seconds invalidates the corresponding flow observations. The ridge baseline uses spot spread, imbalance, receive age, recent return and signed volume. The nested comparisons add perp basis and recent perp return, then add the age interaction. All inputs use only messages received by the grid instant. Stale or invalid spot BBO invalidates labels crossing a gap.

Read development metrics, plan what to report, and decide whether to keep the predeclared ablation before freezing. Run any full data quality checks and inspect held-out observations only after the protocol is frozen. If the protocol was broken, record it in the README.

```bash
.venv/bin/python -m research.evaluate freeze --start "$start" --end "$end" --reports results
git add DECISIONS.md research results/development.json results/protocol.json
git commit -m "Freeze chronological evaluation protocol"
.venv/bin/python -m research.evaluate holdout --start "$start" --end "$end" --reports results
.venv/bin/python -m research.quality --start "$start" --end "$end" --out results/quality.json
```

The holdout command records when evaluation starts and rejects repeat attempts for the same reports directory. If it fails, preserve the receipt and disclose whether market observations were accessed. The quality report estimates coverage using inter-receipt gaps longer than ten seconds and includes boundary gaps. Read it alongside the log and actual elapsed span. The Parquet byte total counts whole overlapping files. Nonincreasing IDs combine duplicates and out-of-order IDs. Connection changes track observed transitions, with elapsed gaps reported separately.

Fill in the notebook's interpretations and the README's results, limitations, changes you would make and ranked next steps. Update `AI_USAGE.md` to reflect the help you used. Export a small four-stream sample from the development interval only if source terms allow sharing it:

```bash
.venv/bin/python -m research.quality --start "$sample_start" --end "$sample_end" --sample sample
```

Choose a sample up to 60 seconds within one UTC hour. To verify feature and label generation using the sample, run `.venv/bin/python -m research.evaluate sample --capture sample --start "$sample_start" --end "$sample_end"`. Put your reviewed CV in the root as `CV.pdf`. Appendix D asks you to omit your photo, date of birth, home address, identification numbers and sensitive personal details.

Use a private GitHub repository with your reviewed commits and no raw capture directory. The brief treats inviting `raven-competition` as submission and acceptance of Appendix D. Read it before sending the invitation. Make the holdout evaluation and accompanying quality report and interpretation the last substantive commit.
