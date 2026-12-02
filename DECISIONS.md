# Decisions

## Candidate research question for review before modelling

Does the perpetual contract's recent midpoint move improve the spot-only ridge baseline more when the spot quote is stale? Perp price discovery may lead spot, and a spot quote that has been unchanged for longer could leave more room for the perp to carry incremental information. A stale quote can also reflect lower activity, so the effect may be absent. Compare a single interaction between trailing perp returns and spot quote age against a ridge with the same main effects. Treat a gain as unsupported if it changes sign across most development folds or fails to concentrate in the quote-age group at or above the predeclared 250 ms threshold. Also check stability by UTC day. Review this question, amend it in your own words and commit it before fitting models.

## Capture

Capture the four required feeds, without incremental depth. Use receive-time for all model inputs. The collector retains exchange-provided times when available and uses nulls for spot bookTicker. Missing Binance timestamps are a feed property and stay missing.

## Evaluation

Report the spot ridge and two nested perp extensions on the same grid points and folds. Standardize using training rows only. Use expanding validation blocks with a 30-second purge at each split. Report UTC daily metrics and counts of threshold-qualified moves. Overlapping labels remain dependent within a fold, so avoid independent-sample significance claims. Lock the capture interval before model development, then freeze the model and protocol before evaluating the final 20% once.
