# Experiment log: Datalevin semantic layer × Kumo / NVIDIA SDGM

Purpose: build a clear, trusted picture of (a) what a semantic layer adds to
fraud ML, and (b) what Kumo (now NVIDIA SDGM) delivers, its limitations, and
how to close the gaps.

Rules for this log:
* Experiments appear in the order they were run.
* Each one records why it was run, what changed from the previous one,
  exact configuration, results, and the decision it led to.
* Numbers come from the artifacts named in each entry.
* Mistakes and corrections are logged, not edited away (§ Corrections).

## Fixed protocol (applies to every experiment unless stated)

| item | setting |
|---|---|
| Data | IBM TabFormer synthetic card data, 2018-01-01 to 2019-12-31: 3,445,553 transactions, 4,578 frauds |
| Split (time-based, never random) | train `[2018-01-01, 2019-04-01)` 2,147,016 rows / 3,065 frauds; valid `[2019-04-01, 2019-07-01)` 429,456 / 693; **holdout `[2019-07-01, 2020-01-01)` 869,081 / 820** |
| Metrics (`scripts/metrics.py`) | PR-AUC (primary; fraud rate 0.094%), ROC-AUC, recall at 0.1% and 0.5% alert rates (share of fraud caught when reviewing the top 0.1% / 0.5% of transactions) |
| Leakage guards | features and subgraphs use only strictly earlier transactions; the label is never an input (the feature validator rejects label paths; label rows never appear in subgraphs) |
| Sampled holdouts | all 820 frauds + a fixed-seed sample of legitimate rows, re-weighted by 1/rate. Every model in a comparison is scored on the **same rows and weights** |
| Label budget | every result states how many labeled rows the model learned from |
| GBM | scikit-learn `HistGradientBoostingClassifier` (LightGBM unavailable: missing libomp) |

---

## E1: Benchmark selection and profiling (2026-10-06)

* **Question:** which public benchmark resembles enterprise fraud data spread
  over several systems, has labels, and is freely downloadable?
* **Candidates:**
  * IBM TabFormer (3 files: users / cards / transactions, synthetic, used by
    NVIDIA's fraud blueprint);
  * IEEE-CIS / Vesta (real, 2 tables, anonymized, no customer id; Kaggle
    login needed, but a Hugging Face mirror was found);
  * single-table or already-graph sets (PaySim, Sparkov, Elliptic), rejected
    because they don't exercise integration.
* **Decision:** TabFormer as primary, because it plays three source systems
  (CRM, card registry, processor log) and enables comparison with NVIDIA's
  blueprint. IEEE-CIS is queued as the real-data follow-up (N7).
* **Profiling findings (the "messiness" the semantic layer must resolve):**
  * the CRM has no id column (the key is the row ordinal);
  * cards use a composite key;
  * merchants exist only as hashed names (48.8k merchants, 122k
    merchant×city combinations);
  * ZIP codes are stored as floats;
  * the state column holds a *country* for foreign transactions;
  * `ONLINE` is used as a sentinel city;
  * 165k refunds are negative amounts;
  * 7 names are shared by different CRM customers;
  * about 14% of the log's ZIPs are absent from the 2023 Census table.
* **Scope choice:** 2018–2019, because both years have meaningful fraud
  (2,491 / 2,087) and the volume is tractable.

## E2: Build the semantic layer (2026-10-06)

* **Question:** can one declarative model turn five sources into a clean,
  governed entity graph in Datalevin?
* **Configuration:**
  * Datalevin 1.1.0 embedded; `model/semantic-model.edn` (214 lines).
  * Sources: CRM, card registry, processor log, ISO MCC list (enrich-only),
    Census ZIP centroids (enrich-only).
  * One rule: zip3 geo fallback.
  * Card number and CVV are never ingested; PII is flagged.
* **Iterations:**
  1. Smoke test (50k transactions): OK in 11 s.
  2. Full load attempt: `StackOverflowError` in Datalevin's
     `retry-with-tempid`. Root cause: my regex bug defeated the intended
     ordering of entities within a batch (C1). The underlying behavior is that
     Datalevin restarts a transaction recursively for each tempid that later
     upserts to an existing entity. Fix: order each batch topologically.
  3. Full load: OK.
* **Result:**
  * 30,973,755 datoms in 18.6 min (single-threaded, ~4.5k→3.1k rows/s as the
    database grew).
  * Entities: 2,000 customers, 6,146 cards, 45,614 merchants, 109 MCCs,
    19,316 locations, 3,445,553 transactions.
  * zip3 rule geocoded 1,206 of 1,216 unknown ZIPs.
* **Data quality (Datalog checks over the integrated graph):**
  * 245 merchants with conflicting MCCs;
  * 0 CRM-vs-registry card-count mismatches;
  * 7 shared names;
  * 1,776 locations that are both a customer home and a merchant outlet (the
    edges that link customers to where they shop);
  * 128 locations without coordinates (abroad);
  * 1,994 cards unused in the window.
* **Decision:** the graph is sound, so proceed to modeling.

## E3: What does each layer of features add? GBM by tier, full labels (2026-10-06)

* **Question:** how much does the semantic layer improve a standard model
  over the flat transaction log?
* **Configuration:**
  * `model/features.edn`: 63 features declared as graph paths and causal
    window aggregates, validated against the model.
  * Three cumulative tiers:
    * *event*: processor log only, 15 features;
    * *+entity*: joined customer/card/merchant/geo attributes, 37;
    * *+behavior*: time-window aggregates over customer, card, merchant and
      location neighborhoods, 63.
  * Learning rate chosen from {0.05, 0.1} by validation PR-AUC.
  * Artifact: `out/results.json`.
* **Result (full holdout):**

| tier | # features | ROC-AUC | PR-AUC | recall @0.1% | recall @0.5% |
|---|---|---|---|---|---|
| event | 15 | 0.9984 | 0.710 | 67.2% | 98.9% |
| +entity | 37 | 0.9947 | **0.512** | 55.2% | 93.4% |
| +behavior | 63 | 0.9982 | 0.968 | 93.3% | 99.5% |

* **Surprises:** adding entity attributes *lowered* PR-AUC, and the top
  feature of the full model (`location-distinct-customers`) dominated.
  Both needed diagnosis before trusting anything (E4).

## E4: Diagnose the E3 surprises (2026-10-06)

* **Hypotheses:**
  * H1: static profile attributes fingerprint the 2,000 customers, so the
    model memorizes past victims.
  * H2: the hotspot feature is either label leakage or a data artifact.
* **Checks and evidence:**
  * **H1, profile fingerprinting:** (income, FICO) alone takes 1,587
    distinct values for 2,000 customers. Only **27 of the 101** test-period
    victims were also victims in training. **H1 supported.**
  * **H2, hotspot feature:** the feature uses no labels and only earlier
    transactions (verified in code). Frauds occur at locations used by many
    distinct customers (median **239** vs **4** for legitimate). 99.5% of
    frauds with a location are abroad. So it is a genuine cross-entity
    signal, *amplified by the synthetic generator* (fraud concentrated in a
    few foreign cities). **H2: no leakage; partly an artifact** (caveat
    carried into every conclusion).
* **Decision:** quantify with ablations (E5).

## E5: Ablations (2026-10-06)

* **Change from E3:** same model and split; three extra feature sets.
* **Result (full holdout):**

| feature set | # | PR-AUC | recall @0.1% |
|---|---|---|---|
| event + behavior (no entity) | 41 | 0.972 | 94.0% |
| event + graph-relational entity + behavior (**no static profile**) | 46 | **0.973** | **94.5%** |
| all minus cross-customer aggregates (merchant/location hubs) | 57 | 0.881 | 82.9% |

* **Conclusion:**
  * Relational context carries the lift: per-customer history takes PR-AUC
    from 0.71 to 0.88, and cross-customer hubs take it from 0.88 to 0.97.
  * Naive denormalization ("join everything") hurts.
  * Best GBM: **0.973 with all 2.15M labeled rows**.

## E6: Kumo export v1 → v2 (2026-10-07)

* **Question:** what does it take to hand this graph to Kumo?
* **v1** (`lein run export`, 2026-10-06) was reviewed against the SDGM docs
  *before any run*. It had three defects (C2):
  1. Static queries default to a **random** 80/10/10 split, which would put
     siblings of test-fraud bursts into training.
  2. A `fraud_reports` table without timestamps would let a GNN read other,
     including future, transactions' labels.
  3. The generated SDK script's calls didn't match the documented API.
* **v2 changes:**
  * the label is now `transactions.is_fraud`, as in NVIDIA's own example;
  * the split is pinned to the protocol with
    `TimeRangeSplit([(2018-01-01, 2019-04-01), (2019-04-01, 2019-07-01), (2019-07-01, 2020-01-01)])`;
  * FK columns take their target key's dtype;
  * `graph.json` carries keys, edges, types and PQL;
  * `scripts/kumo_package.py` converts to typed Parquet and runs local checks;
  * `scripts/kumo_train.py` uploads, builds the graph and query, trains, and
    scores the holdout.
* **Result:**
  * All local checks pass: unique non-null keys, no orphan FKs, matching
    dtypes. The split windows match the protocol exactly.
  * The SDK calls were validated offline against `kumoai` 2.22.0.
* **Status:** **not run on Kumo Predict.** Access is gated: no self-service
  sign-up; it needs an NGC key or tenant from NVIDIA/Kumo (N5).

## E7: Validate the evaluation harness (2026-10-07)

* **Why:** external models (Kumo) will be scored outside our pipeline, and
  possibly on samples. The harness itself must be trusted first.
* **Checks and results:**
  * *Replay test:* a GBM's own predictions, renamed to Kumo-style columns,
    must reproduce that GBM's row. It did, exactly.
  * *Sampling test:* all frauds + 5% of legitimate rows (seed 1), re-weighted.
    The best GBM was estimated at 0.974 (true 0.973), but `+entity` at 0.66
    (true 0.51).
* **Rule adopted:** on samples, compare models **on the same rows**, never
  sampled estimates against full-holdout numbers. Use the largest sample
  affordable.

## E8: Kumo Relational, hosted foundation model (2026-10-07)

* **Why this, why now:** it is the only Kumo product reachable without a
  vendor contact (free NVIDIA API Catalog key).
* **Discovery:**
  * The hosted API takes, per instance, a **subgraph materialized as of its
    anchor time**, not tables plus a query.
  * The official client's engine that builds these is not publicly
    installable, and the client can't authenticate to the hosted endpoint.
  * The request schema had to be extracted from the OpenAPI spec embedded in
    the API reference page.
* **Our subgraphs** (`scripts/kumo_relational.py`), for transaction `t`,
  strictly before `t`:
  * the customer's last 24 transactions;
  * the last 16 at `t`'s location and 16 at its merchant;
  * the cards, customers, locations and merchants those reference.

  No labels anywhere in subgraphs.
* **Probes (each changed one thing):**
  1. NVIDIA's own example: HTTP 200 in 0.35 s.
  2. First request: HTTP 422 (my nullable declaration bug), fixed.
  3. Context of 2,000 rejected: the server reports **max 1,000 context rows
     in fast mode**.
  4. A batch of 1,000 predictions is accepted (24 MB, 48 s).
* **Final configuration** (`out/kumo_relational/run_config.json`):
  * context: 300 fraud + 700 legitimate from `[2019-01-01, 2019-07-01)`,
    seed 0;
  * predictions: all 820 holdout frauds + 5% of holdout legitimate
    transactions (44,233 rows);
  * fast mode.
* **Execution:** 45 requests, 37 min, 0 errors. A partial check after 10k
  shuffled rows gave PR-AUC 0.936, consistent with the final result.
* **Result** (same rows and weights; `out/kumo_relational/eval_vs_full_label_gbm.json`):

| model | labels used | ROC-AUC | PR-AUC | recall @0.1% | recall @0.5% |
|---|---|---|---|---|---|
| Kumo Relational | 1,000 (300 fraud), in context | **0.9999** | 0.936 | 88.4% | **100.0%** |
| GBM event (flat log) | 2.15M | 0.9984 | 0.768 | 67.2% | 98.9% |
| GBM best semantic features | 2.15M | 0.9980 | **0.974** | **92.6%** | 99.5% |

* **Initial reading:** close to the best GBM with far less data. This was
  first described as "no training", which was wrong (C3), and led to E9.
* **Exhibit (2026-10-10), one live call kept for slides:** scored fraud
  23785234 ($602.10 in Rome) and legitimate 23798601 ($1.91 near home), both
  from customer 1945 on 2019-09-27, using the same configuration as the run.
  * The request (12.6 MB, 27 s) is in `out/kumo_example/request.json`, with the
    response, `exhibit_stats.json` and a trimmed excerpt
    (`scripts/kumo_exhibit.py`).
  * P(fraud) was 0.99998 and 0.0000128. The fraud's score is identical to the
    full run's, so the endpoint is deterministic for the same input.
  * In the fraud's subgraph, 35 earlier transactions at the same location come
    from 27 different customers. The legitimate transaction's 16 come from the
    cardholder alone.
* **Precision-recall curves** (`scripts/pr_curves.py`) for E3/E5 (full
  holdout) and E8/E9 (the same re-weighted sample), drawn as steps to match
  average precision. Precision at 90% recall is in `out/deck/pr_points.json`:
  * all labels: semantic features 0.947, flat log 0.329, profile joins 0.247;
  * equal 1,000 labels: Kumo 0.822, semantic GBM 0.822, flat GBM 0.206.

  The 1k-label GBM produces only 155 distinct scores, so its curve has long
  tied steps.

## E9: Equal label budget (2026-10-07, prompted by review)

* **Question (from Huahai):** aren't the 1,000 context examples training?
  Yes. The weights are not updated, but the labels are supervision. Fair
  test: give the GBM the **exact same 1,000 labeled examples**.
* **Change from E8:** only the GBM training set (`scripts/gbm_same_context.py`
  reproduces Kumo's sample, same seed).
  * Small-data settings, untuned: lr 0.05, 300 iterations, 15 leaves,
    min leaf 10, no early stopping.
  * Artifact: `out/kumo_relational/eval_vs_same_label_gbm.json`.
* **Result (same rows and weights):**

| model, same 1,000 labels | PR-AUC | recall @0.1% | recall @0.5% |
|---|---|---|---|
| GBM, flat log | 0.280 | 31.7% | 96.3% |
| GBM, best semantic features | 0.901 | **89.4%** | **100.0%** |
| Kumo Relational, raw graph | **0.936** | 88.4% | **100.0%** |

* **Conclusion:**
  * At equal labels, Kumo Relational ≈ our engineered pipeline. It is
    slightly higher on PR-AUC, from one sample, against an untuned baseline,
    so treat it as parity until N1/N4.
  * Both are far above the flat log: representation dominates the learner.
  * With all labels, the GBM leads (0.974). The full-budget Kumo comparison
    needs Kumo Predict (N5).

## E10: Latency (2026-10-07)

* **Why:** fraud scoring happens during authorization, with a budget of tens
  of milliseconds. Raised as a production question.
* **Measurements** (`out/latency.json`, from the dev Mac, upload ~1.8 MB/s):
  * Kumo Relational, one transaction:
    * 50 context rows: 2.3–2.7 s;
    * 200 context rows: ~6 s (one 62 s outlier);
    * **1,000 context rows: 26–27 s**.
  * **Breakdown at 1,000:** a same-size request that the server *rejects*
    also takes ~26 s, so: ~7 s upload, ~19 s server parsing and validation,
    inference under ~1 s. Gzip bodies are rejected.
  * Batch throughput: ~47 ms per transaction.
  * GBM:
    * model: 2.2 µs per transaction in batch; 18 ms median for a single row
      through scikit-learn (Python overhead);
    * features: batch only today. Online scoring needs incremental feature
      state (not built).
* **Conclusion:**
  * The hosted one-shot endpoint is not viable for real-time scoring.
  * The viable paths are untested: a self-hosted NIM with sessions (context
    registered once) and Kumo Predict online serving (distillation).

## E11: Full history on NVIDIA's published split (pre-registered 2026-10-11, before running)

* **Question:** on the same split as NVIDIA's GNN fraud blog, how do our
  semantic-layer features compare with their published AUCPR?
  * Split: train before 2018, validate on 2018, test from 2019 on.
  * Published: XGBoost on raw features 0.79; GNN embeddings + XGBoost 0.90.
* **Changes from E3/E5:**
  * All 24.4M transactions (1991–2020) instead of 2018–2019.
  * Loaded with a new bulk path, `lein run bulk-ingest --all-years`: in-memory
    entity resolution plus `init-db`/`fill-db`, on the Datalevin snapshot
    `1.2.0-master.0d571f061265`.
  * Features from the columnar engine (`lein run features-col`). It was
    verified identical to the original engine on 27,154 transactions: all 63
    features match.
  * Same features.edn; GBM settings as in E3, but with 2018 as the explicit
    early-stopping validation set (`scripts/train_full.py`).
* **Metrics:** test AP and trapezoidal AUC-PR (XGBoost's `aucpr` is the
  closest analogue of the published number), ROC-AUC, and precision at
  80% and 90% recall.
* **Decision rule:** we say "above the published GNN result on the same split"
  only if *both* AP and trapezoidal AUC-PR exceed 0.90.
* **Caveats fixed in advance:**
  * NVIDIA's exact preprocessing and features are not published in detail.
  * The model differs: scikit-learn HGB vs XGBoost.
  * Synthetic data: fraud is concentrated in a few foreign cities (E4).

**Execution (2026-10-11):**

| step | result |
|---|---|
| Bulk load (`bulk-ingest --all-years`) | 24,386,900 transactions; dimensions: 2,000 customers, 6,146 cards, 100,343 merchants, 27,513 locations, 109 MCCs; **217.7M datoms in 11 min 12 s** (read and resolve 418 s, `init-db`/`fill-db` 239 s, `analyze` 7.6 s) |
| Columnar features | 24.4M × 63 features in 4 min 54 s |
| Split | train 20,604,847 rows (25,179 fraud); valid 2018: 1,721,615 (2,491); test 2019+: 2,060,438 (2,087) |

**Result:**

| features | test AP | trapezoidal AUC-PR | ROC-AUC | precision @ 90% recall |
|---|---|---|---|---|
| flat transaction log | 0.213 | 0.213 | 0.906 | 0.014 |
| semantic-layer graph features, no profile | 0.224 | 0.225 | 0.868 | 0.002 |
| all 63 features | 0.255 | 0.255 | 0.891 | 0.003 |
| *NVIDIA blog (same split): raw XGBoost / GNN + XGBoost* | | *0.79 / 0.90* | | |

**Decision (rule above): not above the published result, by a wide
margin.** All models early-stopped after 34–69 trees.

**Diagnosis: the fraud generator changes regime across years.** Share of
frauds that are abroad / online:

| year | abroad | online |
|---|---|---|
| 2000 | 100% | 0% |
| 2010 | 10% | 90% |
| 2014–2016 | 0% | ~85% |
| 2017 | 100% | 0% |
| 2018 | 94% | 5% |
| 2019 | 100% | 0% |

Legitimate transactions are ~0.6% foreign in every year. Training on
1991–2017 therefore mostly learns online card-not-present fraud, while every
2019 test fraud is an in-person transaction abroad.

* **What this means for E3–E9:** those protocols (train 2018 to 2019-03,
  test 2019 H2) train and test within one regime. **The 0.97 result holds
  within a regime; it does not transfer across TabFormer's regime shifts.**
  "Above the best published result" was an unsupported framing; see C7.

## E11b: Why the gap to NVIDIA? Target encoding (exploratory, not pre-registered)

* **Hypothesis:** NVIDIA's preprocessing target-encodes merchant location and
  MCC "on the full dataset". If those fraud rates use test labels, they leak
  the label.
* **Configuration:** `scripts/explore_target_encoding.py`. Adds smoothed fraud
  rates per location key and per MCC, fitted either on training labels only
  (fair) or on all labels (leaky).

| features | target encoding | test AP | ROC-AUC |
|---|---|---|---|
| flat log | fair (train only) | **0.544** | 0.983 |
| flat log | leaky (all labels) | 0.405 | 0.832 |
| semantic-layer, no profile | fair | 0.385 | 0.964 |
| semantic-layer, no profile | leaky | 0.487 | 0.966 |

* **Reading:**
  * Location fraud rates learned from older foreign-fraud years (2000, 2017)
    are the strongest lever on this split (0.21 → 0.54).
  * Leakage does not consistently help, so the hypothesis is not confirmed and
    the gap to 0.79/0.90 remains unexplained. NVIDIA's features and test
    construction are not published.
  * Semantic-layer behavior features do not help across regimes.
* **Next, if pursued:**
  * Ask NVIDIA for their preprocessing.
  * Test recency weighting or recent-years-only training within the same split.
  * Add the fraud-rate-by-location encoding as a feature defined in
    features.edn, computed causally from labels already known at each point.

## E12: Composite encodings of graph neighborhoods (pre-registered 2026-10-12, before running)

* **Question:** do fixed-width encodings of *sets and distributions* over
  graph neighborhoods add signal beyond the scalar graph features? Examples:
  the countries a merchant has served, or the overlap between a customer's and
  a merchant's locations.
* **New aggregates** in features.edn (columnar engine), all causal:

| scheme | features | columns |
|---|---|---|
| hash-bag | country bags for merchant and for customer; MCC bag for location (16 buckets each: share of earlier transactions per bucket) | 48 |
| distribution | location entropy for merchant and for customer; MCC entropy for location; merchant foreign share | 4 |
| set-similarity | Jaccard of the customer's and the merchant's location sets | 1 |
| label-rate | smoothed fraud rate per location, merchant and MCC, using only labels ≥ 30 days old (chargeback delay), prior weight 20 | 3 |

* **Verification before use** (`dev/verify_composites.py`, smoke database):
  * The original 63 features are identical to the original engine.
  * Entropy, Jaccard and label rates match brute-force recomputation from the
    raw CSV on 1,219–1,500 sampled rows each.
  * Hash-bag shares sum to 1.
* **Protocols:**
  * **P1:** the in-regime split of E3–E9 (train before 2019-04, valid Apr–Jun,
    test Jul–Dec 2019).
  * **P2:** NVIDIA's split from E11 (train before 2018, valid 2018, test
    2019+).
  * Both use the same trainer (`scripts/train_composite.py`): HGB with lr 0.1
    and the validation period for early stopping.
* **Feature sets:**
  * base = the E5 best set (event + graph-relational entity + behavior, 46
    features);
  * base + each scheme on its own;
  * base + all composites;
  * flat log + label-rate.
* **Decision rule:**
  * A scheme "adds signal" on a protocol if base + scheme beats base by
    ≥ 0.01 test AP.
  * Differences under 0.01 are reported as no effect: one seed, one split.
* **Leakage note:** label-rate is the only feature that reads labels. It is
  declared explicitly, delayed by 30 days, and computed per row from strictly
  earlier transactions. The validator rejects it without a positive delay.

**Execution (2026-10-12):**
* P1 data was re-loaded with the bulk path into `out/db-1819` (133 s,
  vs 18.6 min on the transact path); split sizes are identical to E3.
* Feature engine optimization before P2:
  * Value and group caches computed in parallel.
  * One pass per hash-bag; bounded task pool; window arrays reused as output.
  * Verified: P1 output byte-identical (122 files) to the first run; smoke
    verification passes.
* P2 feature computation took 67 min because the machine was swapping (17 GB
  of swap in use with a 36 GB heap and other processes running); P1 takes
  28 s.

**Results, test AP** (Δ vs base; ±0.01 rule):

| feature set | P1 in-regime | Δ | P2 NVIDIA split | Δ |
|---|---|---|---|---|
| base (E5 best, 46) | 0.968 | — | 0.224 | — |
| + hash-bag (48 cols) | 0.981 | **+0.013** | 0.444 | **+0.220** |
| + distribution (4) | 0.989 | **+0.021** | 0.340 | **+0.116** |
| + set-similarity (1) | 0.971 | +0.003 (no effect) | 0.363 | **+0.139** |
| + label-rate (3) | 0.980 | **+0.012** | 0.223 | −0.001 (no effect) |
| + all composites (102) | 0.963 | −0.004 (no effect) | 0.502 | **+0.278** |
| flat log + label-rate (18) | 0.898 | (flat alone 0.71) | 0.237 | (flat alone 0.213) |

**Reading:**
* **Composite neighborhood encodings help on both protocols, most where
  scalar graph features failed.** Across regimes (P2), the country bags of
  merchants and customers double AP (0.22 → 0.44). Everything combined
  reaches 0.50, close to the 0.54 of flat log + train-only target encoding
  (E11b).
* **In-regime (P1), distribution and hash-bag each add 0.01–0.02.**
  Combining all schemes does not stack (−0.004): probably redundancy and
  earlier early stopping. Single seed.
* **Near-perfect P1 ranking for distribution (ROC-AUC ≈ 1.000) comes mainly
  from `location-mcc-entropy`:**
  * Alone it has ROC 0.9992: fraud locations show a broader mix of merchant
    categories.
  * Within foreign locations only it still has ROC 0.973 (median 3.01 vs
    2.37), so it is not just the ZIP-vs-city granularity difference.
  * Synthetic-data caveats from E4 apply.
* **Label-rate:** helps in-regime (+0.012) but not across regimes. On P2 the
  training-era fraud is online, with no location, so location label rates
  carry little learnable signal.
* **Caveats:** single seed and split; ±0.01 differences are within noise; P2
  ROC-AUC moves differently from AP for some sets (e.g. all composites, ROC
  0.875).

---

## E13: Kumo Relational without the semantic layer (pre-registered 2026-10-12, before running)

* **Question:** does Kumo need the semantic layer, or can it work from the
  raw source tables as an analyst would upload them?
* **Raw input** (`scripts/kumo_raw.py`): the three source files as-is.
  Only the minimum needed to load them at all was done:
  * **Keys:** transaction id = row index; customer id = CRM row number (the
    log's `User` column already references it); card id = `User-Card`
    (Kumo needs a single key); merchant = raw `Merchant Name`.
  * **Values:** timestamp composed from `Year/Month/Day/Time`; `$` amounts
    parsed to numbers. Everything else is raw strings: `Use Chip`,
    `Merchant City/State`, `Zip` as `91750.0`, `Errors?`, `Expires`, and so
    on.
  * **Governance drops:** PCI and PII columns (`Card Number`, `CVV`,
    `Person`, `Address`), the same exclusions as the semantic model.
  * **Not done (the semantic layer's work):**
    * no location entity, so homes and merchant outlets are not linked;
    * no country normalization, US vs foreign;
    * no geocoding of merchant locations;
    * no error-set parsing.
* **Subgraph:** the same sampler as E8, following only the foreign keys the
  raw tables have, strictly before `t`:
  * the customer's last 24 transactions and the merchant's last 16;
  * the referenced cards, users and merchants.
  * There is **no location neighborhood**, because without a location
    entity there is no key to group by.
* **Held fixed vs E8:** same context instances (300 fraud + 700 legitimate,
  seed 0), same 44,233 prediction rows, fast mode, same evaluator and
  weights. The script asserts both sets are identical to E8's.
* **Hypothesis:** PR-AUC drops. In E5, cross-customer hubs lifted the GBM from
  0.88 to 0.97, and in the E8 exhibit the location neighborhood is what
  separates the Rome fraud (27 different customers) from routine spending.
* **Decision rule** (vs E8's 0.936, same rows):
  * drop > 0.05: the semantic layer materially helps Kumo on this data;
  * within ±0.02: no measurable benefit for Kumo here;
  * in between: inconclusive (one seed).
* **Caveat, stated in advance:** this tests one way an analyst could have
  loaded raw data. A different hand-built raw schema (e.g. a zip table)
  would itself be a partial semantic layer.

**Execution (2026-10-12/13):**
* 45 requests (18.3 MB each, ~35 s), about 1.5 h including two network
  interruptions:
  * After request 20, a broken pipe.
  * On resume, a 600 s read timeout.
  * The script resumes from scored rows, so nothing was rescored or lost.
    Retries now cover connection errors and timeouts.
* All 44,233 rows were scored exactly once.
* A partial check on the first 20,000 shuffled rows gave 0.658, against
  0.914 for semantic Kumo on the same rows, consistent with the final result.

**Result** (same rows and weights; `out/kumo_raw/eval_vs_same_label_gbm.json`):

| model, same 1,000 labels | input | ROC-AUC | PR-AUC | precision @ 90% recall | recall @0.1% | recall @0.5% |
|---|---|---|---|---|---|---|
| Kumo Relational (E8) | semantic-layer graph | 0.9999 | **0.936** | **0.822** | 88.4% | 100.0% |
| Kumo Relational (E13) | raw source tables | 0.9979 | 0.657 | 0.216 | 64.5% | 91.7% |
| GBM (E9) | semantic-layer features | 0.9999 | 0.901 | 0.822 | 89.4% | 100.0% |
| GBM (E9) | flat log | 0.9984 | 0.280 | 0.206 | 31.7% | 96.3% |

**Decision:** PR-AUC drops by 0.279 (> 0.05), so the semantic layer
materially helps Kumo on this data.

**Reading:**
* **Kumo learns relational structure, but only along links that exist.** On
  raw tables it still beats the flat-log GBM in PR-AUC (0.657 vs 0.280),
  because it reaches each customer's and each merchant's history.
* **It loses most of its edge at high recall:**
  * At 90% recall, precision is 0.216, no better than the flat log (0.206).
  * With semantics it is 0.822.
* **The drop is in false alarms, not in missed obvious frauds:**
  * The Rome fraud still scores 0.998 (0.99998 with semantics).
  * But 38 frauds score below 0.5 (0 with semantics).
  * And 365 sampled legitimate rows score above 0.5, against 57 with
    semantics; each sampled row represents 20.
* **What is missing:**
  * The location entity, the cross-customer "many different customers here"
    signal. In E5 it was worth 0.88 → 0.97 for the GBM.
  * The location's country, coordinates and home links.
  * The raw `Merchant City/State/Zip` strings are visible to Kumo as
    categoricals on each row. It does not turn them into a neighborhood.
* **Not separated:** this run cannot tell the location neighborhood
  (structure) apart from normalized values (country, geo). A follow-up with
  raw tables plus only a location key would separate them.
* **Caveats:**
  * One seed, one context sample, fast mode.
  * This is one plausible raw loading; any hand-built join table would be a
    partial semantic layer.

---

## E14: Time-series foundation model on fraud, Chronos-2 forecast bands (pre-registered 2026-10-16, before running)

* **Question:** does a zero-shot time-series foundation model detect fraud
  from a customer's own transaction sequence, and does it add anything to
  the relational models?
* **Model choice:**
  * Chronos-2 (Amazon, 120M, Apache-2.0; `chronos-forecasting` 2.3.2).
  * Timestral and TimesFM-3 were excluded: Timestral's weights license
    grants no rights above a $20M employer revenue cap, and TimesFM-3's
    license excludes "commercial decision-making".
  * Chronos-2 is the lowest of the five models in Mistral's published
    comparison, so it is a **floor**. A clearly positive result transfers
    upward; a close result could flip with a model 5–8% better.
* **Series:** for each scored transaction `t`, the customer's previous
  transactions (all cards, strictly before `t`, at most 512), indexed by
  event. Two variates forecast jointly:
  * signed log amount;
  * log1p(seconds since the previous transaction).
* **Forecast:** one step ahead, 21 quantiles (0.01–0.99).
* **Score:**
  * The probability integral transform (PIT) of the actual value
    against the forecast quantiles.
  * Two-sided tail score `1 − 2·min(PIT, 1−PIT)` per variate.
  * **Primary score = mean of the two.** Components reported too.
  * Fewer than 8 earlier transactions → no score (count reported; ranked
    at the median).
* **Rows:** exactly E8/E9's 44,233 holdout rows (all 820 frauds + 5% of
  legitimate rows), with the same weights and evaluator. For the hybrids,
  also E9's 1,000 context rows.
* **Models compared (same 1,000 labels, the E9 budget):**
  1. Chronos-2 score alone (no labels used).
  2. flat-log GBM + Chronos features (PIT and tail scores for both
     variates);
  3. semantic-feature GBM + Chronos features.

  Reference points: Kumo 0.936, semantic GBM 0.901, flat GBM 0.280.
* **Decision rules (PR-AUC, one seed):**
  * Chronos alone is a useful signal if it beats the flat GBM (0.280).
  * Chronos features add value to the semantic layer if the hybrid ≥
    0.901 + 0.01.
  * A time-series model substitutes for the semantic layer if flat + Chronos
    ≥ 0.901 − 0.02.
* **Hypothesis:** Chronos alone > 0.280 but ≪ 0.9. The strongest fraud
  signal is cross-customer (a crowded location), which a per-customer
  series can't see. Hybrid change within ±0.01.

**Execution (2026-10-16):**
* 45,233 rows scored; 5 had fewer than 8 earlier transactions and were
  ranked at the median.
* Inference took 82 s on Apple MPS (45,228 two-variate series, context ≤ 512).
* Scripts: `scripts/chronos_fraud.py`, `scripts/gbm_chronos_hybrid.py`.
* Results: `out/chronos/eval.json`.

**Results** (same 44,233 rows and weights as E8/E9):

| model | labels | ROC-AUC | PR-AUC | recall @0.1% | recall @0.5% |
|---|---|---|---|---|---|
| Chronos-2 bands, primary score | none | 0.535 | **0.0011** (base rate ≈ 0.0009) | 0.2% | 0.6% |
| … amount tail only | none | 0.627 | 0.0018 | 0.6% | 1.6% |
| … gap tail only | none | 0.432 | 0.0008 | 0.0% | 0.4% |
| GBM flat log (E9) | 1k | 0.998 | 0.280 | 31.7% | 96.3% |
| GBM flat log + Chronos features | 1k | 0.998 | 0.295 | 28.4% | 93.8% |
| GBM semantic features (E9) | 1k | 0.9999 | 0.901 | 89.4% | 100% |
| GBM semantic + Chronos features | 1k | 0.9999 | 0.922 | 89.3% | 100% |
| Kumo Relational (E8) | 1k in context | 0.9999 | 0.936 | 88.4% | 100% |

**Decisions:**
* **Chronos alone as a signal: no.** 0.0011 vs the flat GBM's 0.280; it is
  essentially chance.
* **Substitute for the semantic layer: no.** Flat + Chronos scores 0.295,
  against a bar of 0.881.
* **Adds value to the semantic layer: inconclusive.** The pre-registered
  rule (≥ 0.911) is nominally met at 0.922. But a placebo check added after
  the fact (deviation C9) shows the 1k-label GBM's own noise is about as
  large:
  * same model with the Chronos features shuffled across rows, 10
    permutations: 0.883–0.918, mean 0.903;
  * the real features beat all 10 permutations (p ≈ 0.09) but the best one
    by only 0.004.
  * A low-variance test needs the full-label GBM, i.e. Chronos scores for
    all ~3M rows, about 1.5 h locally.

**Why the per-customer sequence carries so little signal:**

| holdout | amount in the extreme 10% tail | gap in the extreme 10% tail | median amount | previous transaction was fraud |
|---|---|---|---|---|
| legitimate | 10.3% | 11.7% | $29 | 0% |
| fraud | 25.1% | 8.4% | $35 | 28% |

* Fraud amounts are only mildly unusual for the customer, and timing isn't
  unusual at all.
* A quarter of frauds follow another fraud, so the episode itself
  contaminates the history the forecaster conditions on.
* The decisive signal in this data is cross-customer (E4/E5: many distinct
  customers at a foreign location), which a per-customer series model
  cannot see.
* The hypothesis is confirmed on the standalone score; the hybrid is not
  resolved.

**Floor caveat:** Chronos-2 is the weakest of the published peers. A model
5–8% better on general forecasting benchmarks (Timestral) would not close a
gap from 0.001 to 0.28. This finding is about the time-series representation,
not about which forecaster is used.

---

## Step 0 for E15–E17: tooling and data (2026-10-17)

* **Official engine now public:**
  * `kumo-relational-client`/`-engine` 1.0.2 are on PyPI with macOS arm64
    wheels (Python 3.10–3.13); in E8 the engine was not installable.
  * Installed in `.venv-kumo` (Homebrew Python 3.13).
  * The engine targets a self-hosted NIM (`/v1/predictions`, optional
    `X-API-Key`). `scripts/kumo_relay.py` is a localhost relay to the hosted
    endpoint:
    * adds the Bearer token server-side;
    * answers `/v1/models` locally (the hosted endpoint returns 405);
    * logs every call to `out/kumo_relay.jsonl`.
* **Smoke test** (synthetic 3-table graph, official PQL): classification,
  temporal regression, static regression, link prediction
  (`LIST_DISTINCT … RANK TOP k`) and forecasting (`FORECAST n TIMEFRAMES`)
  all return HTTP 200.
  * 0.2–1.6 MB requests, **1.4–4.4 s per call**, vs 26 s for our 12.7 MB
    hand-built E10 requests. Latency to be re-measured (N2/N6).
* **Data:**

  | dataset | source | contents |
  |---|---|---|
  | RelBench v1 `rel-f1` | Hugging Face `stanford-star/relbench-v1`, snapshot `21d7284d`, via `relbench` 3.0.2 | 9 tables |
  | RelBench v1 `rel-hm` | same snapshot | 15.2M transactions, 105k articles, 1.37M customers |
  | M5 | Nixtla mirror, `data/m5/m5.zip` (SHA-256 in `m5.zip.sha256`) | includes evaluation actuals for d_1942–1969 and WRMSSE weights |

## E15: Regression, rel-f1 `driver-position` (pre-registered 2026-10-17, before running)

* **Task (RelBench, unchanged):**
  * Target: the mean `positionOrder` of a driver's races in the next 60 days.
  * Entities: drivers who raced in the past year.
  * Splits: train < 2005 (7,453 rows), val 2005–2009 (499), test 2010–2016
    (760 rows, 40 anchor dates).
  * Metric: MAE (plus RelBench NMAE).
* **Equal labels:** every learned model uses exactly the 7,952 train+val
  labels.
* **Models:**
  1. **Heuristic:** the driver's mean `positionOrder` over races in the 60
     days before the anchor, falling back to 365 days, then the train mean.
  2. **GBM:** scikit-learn HistGradientBoosting, absolute-error loss.
     * Features computed strictly before each anchor: the driver's last-3/5/10
       mean finish; 60/180/365-day mean finish and race counts; mean grid
       and qualifying position over the last 5; points and championship
       standing at the latest race; the current constructor's 365-day mean
       finish; age and years since the first race.
     * Fit on train, early stopping on val, refit on train+val with that
       number of iterations.
  3. **Kumo K1 (primary):** `predict_task` regression on entity `drivers`.
     Context = all 7,952 train+val rows (`run_mode="best"`, ≤ 10,000).
     Predict = the 760 test rows, each with its anchor timestamp. Official
     graph `Graph.from_relbench("f1")`.
  4. **Kumo K2 (product default):** PQL
     `PREDICT AVG(results.positionOrder, 0, 60, days) FOR EACH drivers.driverId`
     per anchor date, with engine-derived context. **Not equal-label:** the
     engine may use labels from 2005–2016 windows before each anchor.
     Reported separately.
* **Decision rule:**
  * Kumo K1 is better / worse than the GBM if its test MAE is lower /
    higher by more than 2% of the GBM's MAE; otherwise on par.
  * Both must also beat the heuristic to count as learning anything.
* **Secondary:** published RelBench numbers, for harness calibration only
  (different feature sets).

**Execution (2026-10-17):**
* `scripts/e15_f1.py`; results in `out/e15` (engine-inferred types) and
  `out/e15_fixed` (corrected types).
* GBM: 174 iterations chosen by early stopping on val.

**Deviations (logged as C10):**
* K1 with all 7,952 labels in `best` mode exceeded the API's **30 MB context
  limit**: 1.0M nodes at the default 64×64 neighborhood, 652k at 32×32,
  still too large at 16×16. It ran at **12×8**, so equal labels cost
  relational depth.
* Added: K1-fast (product default, 1,000 sampled labels, default 32×32) and
  a GBM on the same 1,000 labels.
* K2 run in fast mode (`best` would exceed the limit), plus an exploratory
  normal-mode check.
* **Semantic types:** the engine inferred `results.positionOrder`, `grid`,
  `points` and `rank`, plus standings `points`/`wins`, as **categorical**,
  and the car `number` as numerical. The target aggregation warned
  "AVG … on categorical". All Kumo variants were re-run with corrected types
  (`rb_common.F1_STYPES`); both are reported.

**Results** (test, 760 rows; MAE, lower is better):

| model | labels | MAE, engine types | MAE, corrected types | NMAE (corrected) |
|---|---|---|---|---|
| heuristic (last-60-day mean) | none | 2.945 | 2.945 | 0.419 |
| **GBM, relational features** | 7,952 | **2.535** | **2.535** | **0.361** |
| Kumo K1, all labels as context (12×8 neighborhood) | 7,952 | 2.914 | 2.765 | 0.394 |
| GBM, same 1,000 labels | 1,000 | 2.822 | 2.822 | 0.402 |
| Kumo K1-fast, 1,000 labels, default neighborhood | 1,000 | 3.305 | 3.167 | 0.451 |
| Kumo K2, PQL, engine-chosen context (fast) | up to 1,000 per anchor, incl. 2005–2016 labels | 2.689 | 2.615 | 0.372 |
| Kumo K2, normal mode (exploratory) | up to 5,000 per anchor | — | 2.631 | — |

**Decision:**
* **Kumo is worse than the GBM** (pre-registered rule: > 2% of the GBM's
  MAE):
  * K1 +9.1% at equal labels;
  * K1-fast vs the 1,000-label GBM +12.2%;
  * K2 is still +3.2% even though it uses more and more recent labels.
* All Kumo variants beat the heuristic except K1-fast (3.167 vs 2.945),
  which doesn't.
* **Semantic types matter:** correcting them improved every Kumo variant by
  2.7–5.1%. Kumo's quality depends on graph metadata that its inference got
  wrong, which is the semantic layer's job (cf. E13).
* **More context doesn't help K2:** 2.615 in fast vs 2.631 in normal.

**Calibration** (revised 2026-10-20 against the KumoRFM-2 paper,
arXiv 2604.12596, Table 7: rel-f1 `driver-position`, test MAE):

| source | model | MAE |
|---|---|---|
| paper | Global median | 4.399 |
| paper | LightGBM (raw entity features) | 4.170 |
| paper | DS + LightGBM (data-scientist features) | 3.963 |
| paper | GraphSAGE / RelGNN | 4.022 / 3.798 |
| paper | **KumoRFM-1 / KumoRFM-2 (in-context)** | **2.747 / 2.854** |
| ours | Kumo K1 / K2 (hosted, corrected types) | 2.765 / 2.615 |
| ours | heuristic (last-60-day mean) | 2.945 |
| ours | **GBM, relational features** | **2.535** |

* **Our hosted harness reproduces the published Kumo performance:**
  K1 2.765 vs KumoRFM-1 2.747; K2 2.615 is better than both published Kumo
  numbers.
* The earlier "NMAE ≈ 0.31" figures were a summarizer's misreading of the
  leaderboard (correction C11).
* **What's unusual is the baselines:**
  * our recent-form heuristic (2.945) and our feature-engineered GBM
    (2.535) beat every published supervised baseline, including
    DS + LightGBM (3.963);
  * recent per-driver form is the dominant signal, and the published
    baselines apparently don't encode it as directly.
* **Consistency with the paper's own observation:**
  * the paper notes that "expert-driven manual feature engineering can
    occasionally outperform automated graph-based approaches" on volatile
    regression targets;
  * E15 is an instance of that.
* **rel-hm `user-churn`:** the paper reports KumoRFM zero-shot AUROC 67.71
  (LightGBM 55.21, data scientist 69.00). Our hosted Kumo reached 65.1 on a
  5,000-row test sample with 5,000 labels as context: about 2.6 points
  lower, plausibly sample and context size.
* **rel-hm `user-item-purchase`:** published MAP@12 (%) is LightGBM 0.38 and
  GraphSAGE two-tower 0.80. Our Kumo 1.82 and GBM ranker 2.67 are both
  above them. No H&M-specific KumoRFM figure was found to compare.

---

## E16: Forecasting, M5 (pre-registered 2026-10-17, before running)

* **Task:** M5 evaluation setup.
  * Train on d_1–d_1941 (2011-01-29 … 2016-05-22).
  * Forecast d_1942–d_1969 (28 days, daily), scored against the official
    evaluation actuals.
* **Sample:** 200 item-store series, seed 0, stratified by category (3) ×
  sales-volume quartile over the last 28 training days (4). 12 strata, ~17
  series each, including intermittent series.
* **Metrics:**
  * RMSSE per series (scale = mean squared one-step naive difference over
    the series' history from its first non-zero sale).
  * **WRMSSE over the sample** (primary): level-12 dollar-sales weights from
    `weights_evaluation.csv`, renormalized over the sample.
  * MAE.
  * Reported separately for intermittent series (more than 50% zero days
    in the last 365) and smooth series.
* **Models:**
  1. **Seasonal naive:** repeat the last 7 days.
  2. **GBM global model** (the M5 recipe; scikit-learn HistGradientBoosting,
     Poisson loss, since LightGBM is unavailable, C5):
     * trained on all 30,490 series over the last 2 years of training days;
     * features: lags ≥ 28 (so no recursion: lag 28/35/42, rolling means of
       lag 28 over 7/28/56 days), sell price and its change, day of week,
       month, event flags, SNAP flag for the series' state, and categorical
       item/dept/cat/store/state ids.
  3. **Chronos-2 univariate** (zero-shot, full history as context).
  4. **Chronos-2 with covariates:** past and known-future sell price, SNAP
     for the store's state, event-type flags, day of week.
  5. **Kumo forecasting:**
     * PQL
       `PREDICT SUM(sales.units, 0, 1, days) FORECAST 28 TIMEFRAMES FOR series.id=<id>`,
       anchored at 2016-05-22, one request per series (the API limit);
     * graph: `series` (item, dept, cat, store, state), `sales` (non-zero
       daily units), `prices` (weekly price per series), `days` (events and
       SNAP by state);
     * variants without and with `lag_timesteps=7`;
     * semantic types set explicitly (lesson from E15).
* **Decision rule (WRMSSE on the sample):**
  * each candidate is on par with the GBM if within ±5%, better or worse
    beyond;
  * a model must also beat seasonal naive to count as useful.
* **Secondary:** Chronos-2 vs Kumo on probabilistic accuracy (weighted
  quantile loss), only if Kumo returns quantiles for forecasts.

**Execution (2026-10-17):**
* Scripts `scripts/m5_prep.py`, `m5_gbm.py`, `m5_chronos.py`, `m5_kumo.py`
  and `m5_eval.py`; results in `out/m5/results.json`.
* The 200-series sample is 70% intermittent.
* Run times:

  | model | time |
  |---|---|
  | GBM | 21.8M training rows, 158 s |
  | Chronos-2 | 1 s univariate, 4 s with covariates, 200 series on MPS |
  | Kumo, no lag | 200 single-series requests, 79 min |
  | Kumo, lag 7 | 59 min |

* Kumo per call: median 19 s, 1–5 MB requests. One HTTP 504 after 302 s
  was retried successfully.
* Data prep was done in pandas (`m5_prep.py`), **not** through Datalevin.
  The semantic-layer path for M5 is still to do.

**Results** (WRMSSE on the 200-series sample, lower is better):

| model | WRMSSE | mean RMSSE | MAE | WRMSSE intermittent | WRMSSE smooth |
|---|---|---|---|---|---|
| seasonal naive | 1.202 | 1.074 | 1.267 | 1.152 | 1.235 |
| **GBM global (M5 recipe)** | **0.896** | **0.789** | 1.064 | **0.791** | 0.964 |
| **Chronos-2 univariate** | **0.895** | 0.828 | **0.938** | 0.840 | **0.931** |
| Chronos-2 + covariates | 0.920 | 0.832 | 0.953 | 0.842 | 0.971 |
| Kumo forecasting, no lag | 1.046 | 0.896 | 1.095 | 0.916 | 1.131 |
| Kumo forecasting, lag 7 | 1.047 | 0.896 | 1.094 | 0.918 | 1.130 |

**Decisions (±5% of the GBM):**
* **Chronos-2 univariate: on par** (−0.1%). It is better on smooth series
  and worse on intermittent ones.
* **Chronos-2 + covariates: on par** (+2.7%), but worse than without
  covariates.
* **Kumo: worse** (+16.8%), though it beats seasonal naive.
  * `lag_timesteps=7` changed nothing (1.0461 → 1.0465). The option may
    not apply to this request shape; not investigated.
* **Secondary (quantile loss): not run.** Kumo quantiles were not requested
  in this run.

**Reading:**
* A zero-shot time-series foundation model, the *weakest* of the published
  peers, matches a tuned global GBM on M5 for this sample. It loses on
  intermittent series, where the GBM's cross-series learning helps.
* Kumo's relational forecasting is clearly behind both.

---

## E17: Beyond tree models, H&M recommendation, cold start, embeddings (pre-registered 2026-10-17, before running)

* **Data:** RelBench `rel-hm`, database cut at the test timestamp (2020-09-14),
  so no model can see test-week rows.
* **C1, link prediction:** `user-item-purchase`, the articles a customer buys
  in the 7 days after 2020-09-14.
  * Scored on a **5,000-customer sample** of the 67,144 test customers
    (seed 0).
  * Metric: MAP@12 (RelBench definition), with bootstrap 95% CIs over
    customers.
  * **Models:**
    1. **Popularity:** top-12 articles of the last week.
    2. **Repurchase + popular:** the customer's own articles from the last
       12 weeks, by recency, filled with popular articles.
    3. **GBM ranker** (HistGradientBoosting classifier over candidates):
       * candidates: the customer's last-12-week articles (≤ 50) ∪ the
         top-100 popular articles of the last week;
       * features: customer×article purchase count and recency; article
         popularity over 1 and 4 weeks, price and age; customer activity;
         article category attributes;
       * trained on the validation week (anchor 2020-09-07) for 20,000
         customers.
    4. **Kumo:**
       `PREDICT LIST_DISTINCT(transactions.article_id, 0, 7, days) RANK TOP 12 FOR EACH customer.customer_id`,
       anchor 2020-09-14, fast mode (the documented default for link
       prediction).
  * **Decision rule:** Kumo better if its MAP@12 exceeds the GBM ranker by
    > 5% relative and the CIs don't overlap; worse by the symmetric rule;
    otherwise on par.
* **C2, cold start:** the same predictions sliced by the customer's
  purchase history before the anchor (0–2, 3–10, > 10 transactions).
  * **Hypothesis:** Kumo's relative advantage is largest for 0–2.
  * Rule: report the ratio Kumo/GBM MAP@12 per slice. "Supported" if the
    0–2 ratio exceeds the > 10 ratio and the 0–2 CI excludes 1.
* **C3, embeddings:** RelBench `user-churn` (binary: no purchase in the
  next 7 days), test anchor 2020-09-14.
  * Same samples throughout: 5,000 train rows from the latest train anchor,
    and 5,000 test rows.
  * Models: GBM on our customer features, vs the same GBM + Kumo embeddings
    (`predict_task(..., return_embeddings=True)`), vs Kumo's own
    predictions.
  * Metric: ROC-AUC (RelBench) and AP.
  * **Rule:** embeddings "add value" if GBM + embeddings beats GBM alone by
    ≥ 0.01 AUROC **and** exceeds the 95th percentile of a 10-run placebo
    (embeddings shuffled across rows; lesson from C9).

**Execution (2026-10-17):**
* Scripts `scripts/e17_hm.py` and `scripts/e17_churn.py`; results in
  `out/e17/results.json` and `out/e17/churn_results.json`.
* Link prediction allows at most **200 entities per request**: 25 requests,
  163 s in total.
* The engine tried `POST /v1/sessions` for batched calls; the hosted endpoint
  answered **404**, and the engine fell back to plain requests. So hosted
  sessions are not usable at this path, despite the model card.
* A relay bug (no response to the client after an upstream broken pipe)
  hung one run. It was fixed with fresh connections, retries and an
  always-answer rule; the run was repeated in full.

**C1/C2 results** (MAP@12, 5,000 test customers, 95% bootstrap CI):

| model | all | history 0–2 (n=756) | 3–10 (n=921) | > 10 (n=3,323) |
|---|---|---|---|---|
| popularity | 0.0086 [0.0070, 0.0103] | 0.0102 | 0.0091 | 0.0082 |
| repurchase + popular | 0.0256 [0.0222, 0.0289] | **0.0183** | 0.0252 | 0.0273 |
| **GBM ranker over candidates** | **0.0267** [0.0232, 0.0304] | 0.0143 | **0.0259** | **0.0298** |
| Kumo link prediction (fast) | 0.0182 [0.0158, 0.0207] | 0.0114 | 0.0219 | 0.0188 |

* **C1 decision: Kumo is worse.**
  * MAP@12 is 32% below the GBM ranker, and the CIs don't overlap.
  * It is also below the simple repurchase heuristic.
  * The ranker's candidates cover only 14.5% of next-week purchases, so its
    ceiling is low. Kumo ranks over the whole catalog and still scores lower.
* **C2 decision: not supported.**
  * The Kumo/GBM ratio is 0.80 [0.57, 0.99] for customers with 0–2
    purchases, 0.84 for 3–10, and 0.63 [0.56, 0.72] for more than 10.
  * The relative gap does narrow for sparse histories, but the CI lies
    below 1, so Kumo doesn't win even at cold start.
  * The best cold-start model is repurchase + popular (0.0183).

**C3 results** (user-churn, 5,000 test rows, churn rate 0.83; ROC-AUC / AP):

| model | AUROC | AP |
|---|---|---|
| GBM, customer features | **0.656** | 0.890 |
| Kumo's own prediction (5,000 labels in context) | 0.651 | **0.894** |
| GBM + Kumo embeddings (512 dimensions, out-of-fold) | 0.642 | 0.886 |
| GBM, embeddings only | 0.628 | 0.878 |
| placebo: GBM + shuffled embeddings, 10 runs | median 0.660, 95th percentile 0.663 | — |

* **C3 decision: embeddings add no value.** Adding them *lowers* AUROC by
  0.014, below 9 of the 10 placebo runs: 512 extra dimensions on 5,000 rows
  add noise.
* **Kumo's own churn prediction is on par with the GBM** (0.651 vs 0.656).
  This is the one task here where in-context Kumo matches the engineered
  baseline; the task is close to a per-customer activity signal.

---

## E18: Seed robustness for E15–E17 (pre-registered 2026-10-20, before running)

* **Change:** model seeds 1 and 2, in addition to 0.
  * Kumo `random_seed` controls context and neighbor sampling; GBM
    `random_state`.
  * Data samples (test and train rows, M5 series) stay fixed, so the
    spread measures model randomness only.
  * Chronos-2 is deterministic for fixed input (not re-run).
* **Re-run:**
  * E15 K1/K1-fast/K2 (corrected types) and both GBMs;
  * E17 C1 (Kumo, GBM ranker) and C3 (embeddings, GBM, placebo);
  * E16 GBM and Kumo without lag (lag 7 had no effect in E16).
* **Report:** mean and range over the 3 seeds for every model.
* **Decision rule:** an E15–E17 verdict is **robust** if each seed alone
  gives the same verdict under the original rule. Otherwise it is
  downgraded to "inconclusive".

**Execution (2026-10-20/21):**
* Script `scripts/e18_summary.py` → `out/e18_summary.json`.
* Hosted-endpoint stalls (requests open more than 30 minutes) hung two runs.
  * Fixes: the relay now gives each upstream attempt an absolute 240 s
    deadline and always answers the client; `m5_kumo.py` saves after every
    series and resumes.
  * Affected runs were repeated in full; no partial results are used.

**Results** (mean [min, max] over model seeds 0/1/2):

| task | model | metric | mean | range |
|---|---|---|---|---|
| E15 rel-f1 | GBM, relational features | MAE | 2.535 | [2.535, 2.535] |
| | Kumo K2 (own context) | MAE | 2.643 | [2.615, 2.670] |
| | Kumo K1 (same 7,952 labels) | MAE | 2.763 | [2.762, 2.765] |
| | Kumo K1-fast (1k labels) | MAE | 3.148 | [3.138, 3.167] |
| E16 M5 | GBM global | WRMSSE | 0.893 | [0.892, 0.896] |
| | Chronos-2 (deterministic) | WRMSSE | 0.895 | — |
| | Kumo, no lag | WRMSSE | 1.046 | [1.045, 1.047] |
| E17 C1 H&M | GBM ranker | MAP@12 | 0.0267 | [0.0266, 0.0267] |
| | Kumo link prediction | MAP@12 | 0.0180 | [0.0172, 0.0185] |
| E17 C2 | Kumo/GBM, history 0–2 | ratio | 0.98 | [0.80, 1.27] (per-seed CIs all include or lie below 1) |
| | Kumo/GBM, history > 10 | ratio | 0.61 | [0.59, 0.63] |
| E17 C3 | GBM + Kumo embeddings vs GBM | AUROC | 0.642 vs 0.656 | identical for every seed |

**Decision: every E15–E17 verdict is robust.**
* E15 K1 is worse than the GBM in all 3 seeds.
* E16 Kumo is worse in all 3 seeds.
* E17 C1 Kumo is worse in all 3 seeds.
* E17 C2 is "not supported" in all 3 seeds, though the 0–2 ratio itself is
  seed-sensitive (0.80–1.27, n = 756).
* E17 C3 "no added value" in all 3 seeds.

**Observations:**
* Kumo's seed sensitivity is small for regression and forecasting (≤ 2%)
  and moderate for ranking (±4%). It is largest in the small cold-start
  slice.
* **`predict_task` churn outputs are bit-identical across `random_seed`
  values:** for a fixed context, the seed has no effect on that path.
* The scikit-learn GBMs without subsampling are deterministic except the M5
  global model (±0.2%).

---

## Datalevin upgrade to 1.2.7 (2026-10-21)

* `project.clj`: `datalevin/datalevin` `1.2.0-master.0d571f061265` → **`1.2.7`**
  (Clojars latest).
* **Compatibility:**
  * a fresh bulk load and columnar features on the smoke data work;
  * `out/db-1819`, built with the old snapshot, opens under 1.2.7;
  * regenerating all 119 P1 features from it gives **122/122 files
    byte-identical** to `out/1819/features-col`.
* **Fixes the E19 planner bug** (rule call + `:in` scalar → NPE). See E19.

## E19: M5 through the Datalevin semantic layer (2026-10-20)

* **Question:** can the same semantic-layer pattern used for TabFormer carry
  M5? Is the result identical to the pandas path, and what does the model
  make explicit?
* **Not pre-registered:** this is an engineering validation (design V1), not
  a model comparison.
* **Layers** (per `SEMANTIC_LAYER_DESIGN.md` rev 3.1):

  | layer | artifact | what it does |
  |---|---|---|
  | L0 adapter | `scripts/m5_adapter.py` | Physical reshaping only: 1,941 wide daily columns → 18.9M long rows (non-zero days); three SNAP flag columns → 1,950 long (state, day) rows |
  | L1 model | `model/m5-semantic-model.edn` | 10 entity types (state, store, category, department, item, series, week, day, price, sale); SNAP as a many-valued `day → state` link; prices keyed by series × retail week; event types as a normalized keyword set. Two generic transforms added (`:join` composite keys, `:iso-date`) |
  | L2 rules | `dev/m5_semantic.clj` | `snap?` (series → store → state ← day) and `price-on` (sale → day → week ← price) as Datalog |
  | L3 expectations | `dev/m5_semantic.clj` → `out/m5/datalevin/expectations.edn` | data-quality checks, below |

* **Load:** the bulk loader built **122.2M datoms in 257 s** (30,490 series,
  6.84M prices, 18.94M sales).
* **Expectations (all pass):**

  | expectation | result |
  |---|---|
  | every series resolves to one item and one store | 30,490 / 30,490 |
  | every store has a state | 10 / 10 |
  | SNAP runs 10 days per state per month (M5 documentation) | 195 of 195 state-months |
  | every sale falls in a week the series has a price (item on sale) | 0 violations; 645 s per-store Datalog over 19M sales |
  | `snap?` rule over all sales | 6,415,000 sales on SNAP days |

  **The price expectation makes a semantic rule checkable.** A missing sale
  row means zero units only on days the item is on sale; before its first
  price week the item doesn't exist.
* **Consumer contract:** columnar export (series, days, prices, sales; 60 s),
  read by `scripts/m5_gbm.py --source datalevin`.
* **Equivalence with the pandas path** (`out/m5/datalevin/equivalence.json`):
  * identical sales matrix, daily price matrix, SNAP-by-state and calendar;
  * event-type sets identical after the model's keyword normalization;
  * on the 5 two-event days the slot order follows the set order instead of
    the source columns.
* **GBM from the Datalevin export:** WRMSSE **0.8989**, vs 0.8955 from the
  raw path. That is within the model-seed spread: E18 seeds 1 and 2 scored
  0.8920 and 0.8920. Kumo's graph uses the same four tables and was not
  re-run.
* **Datalevin issue found:**
  * A query that calls a rule **and** binds a scalar through `:in` throws
    NullPointerException in the planner (`MergeScanStep` → `eav-scan-v-list`,
    `storage.clj`).
  * Binding the scalar by a pattern, or inlining the rule body, works.
  * Minimal repro: `dev/repro_rule_in_binding_npe.clj` (tiny in-memory
    database). Full report: `out/m5/datalevin_npe_report.edn`.
  * The E19 check uses the inlined form.
  * **Fixed in Datalevin 1.2.7** (upgraded 2026-10-21): the repro returns
    the expected count in all four cases, and `dev/m5_semantic.clj` uses
    the rule form again. On 1.2.7 the rule returns 722,693 SNAP-day sales
    for store CA_1, identical to the inlined form.
* **What the semantic layer contributes for M5:**
  * three resolutions that pandas code hides in array indexing become
    named, queryable facts and rules:
    * SNAP is a state-level property;
    * prices are weekly per series;
    * zero sales are meaningful only while the item is on sale;
  * four of them are checked expectations, and one load serves both
    consumers.
* **Cost:** 257 s to load, plus 60 s to export.

---

## S3: Kumo-Tabular on semantic-layer features, rel-f1 regression and H&M churn (pre-registered 2026-11-13, before running)

Why: does a tabular FM on the semantic layer's features match a
relational FM on the graph on these tasks? Reuses
E15 and E17's hand-built relational features, i.e. the semantic layer's
flattening of the RelBench graphs, and their logged GBM and hosted
Kumo-Relational results.

* **Features:** regenerated with the original scripts, unchanged
  (`e15_f1.py --save-features`, `e17_churn.py --features-only`). Check before
  running: the E15 GBM reproduces exactly (MAE 2.535, as logged).
* **Model:** NVIDIA **Kumo-Tabular** (open weights, `structured-data-models`
  0.2.1), 8 estimators, CPU; **model seeds 0, 1, 2** (data fixed, as E18).
* **rel-f1 `driver-position` (regression):** context = all 7,952 train+val
  labels (as E15's GBM and Kumo K1), and 1,000 labels sampled as in E15
  (as K1-fast); prediction = median; metric test MAE.
  * Rule (E15's): better / worse than a baseline if MAE differs by more than
    2% of the baseline's MAE; else on par.
  * Baselines: GBM (2.535, all labels), Kumo-Relational K1 (2.763, same
    labels) and K1-fast (3.148, 1,000 labels).
* **H&M `user-churn` (classification):** context = the same 5,000 train
  rows; test the same 5,000 rows; metric AUROC.
  * Rule (E17's margin): better / worse than a baseline if AUROC differs by
    ≥ 0.01; else on par.
  * Baselines: GBM (0.656), Kumo-Relational's own prediction (0.651).
* **Robustness:** a verdict holds only if the same for all 3 seeds.
* **Planned script:** `scripts/s3_tabular.py`; results in `out/sel/s3.json`.

## S1: Fraud detection, tabular vs relational FM on raw vs semantic-layer data (pre-registered 2026-11-13, before running)

Why: the fraud case is where the semantic layer was first shown to matter
(E3–E13). S1 puts NVIDIA's open-weight models on all four representations:
flat log and semantic-layer features (tabular FM), raw tables and resolved
graph (relational FM), and re-checks E8/E13, which used the hosted API.

* **Rebuilt pipeline, checked before running:** 30,973,750 datoms; E3–E5
  GBM tiers reproduce exactly (event 0.7097, +entity 0.5115, +behavior
  0.9680; ablations 0.9724 / 0.9732 / 0.8808).
* **Rows (exactly E8's):** context = 300 frauds + 700 legit from
  [2019-01-01, 2019-07-01), seed 0; prediction = all holdout frauds + a 5%
  seed-0 sample of holdout legit, re-weighted (`eval_external.py
  --neg-rate 0.05`). Selected by E8's own code path and asserted equal.
* **S1a, Kumo-Tabular** (open weights, 8 estimators, CPU; **model seeds 0,
  1, 2**):
  * representations: **flat log** (E3's 15 event features) and
    **semantic-layer features** (E3's 63, +behavior tier);
  * budgets: **B1** = E8's 1,000 context rows; **B2** = 3,000 frauds + 7,000
    legit from [2018-01-01, 2019-07-01), seed 0.
* **S1b, Kumo-Relational** (open weights, CPU, **seed 0**, as E8/E13 ran once):
  * **resolved graph**: E8's subgraphs (customer's last 24, location's last
    16, merchant's last 16 transactions strictly before the anchor, with
    their cards, customers, locations, merchants), from
    `kumo_relational.py`'s sampler; each instance gets its own disjoint
    context (composite instance keys, as NVIDIA's docs describe);
  * **raw tables**: E13's raw-table subgraphs, from `kumo_raw.py`'s sampler;
  * budget B1 only (E8's 1,000 rows); timestamps enter as hours before the
    anchor.
* **Baselines (logged):** GBM on the same 1,000 rows (E9: 0.901); GBM, all
  labels, flat log 0.710 and semantic-layer features 0.968; hosted
  Kumo-Relational on the graph 0.936 (E8) and on raw tables 0.657 (E13).
* **Metric:** PR-AUC on the re-weighted holdout sample (primary).
* **Decision rule (E13's margins):** for each comparison, a PR-AUC difference
  > 0.05 is material (better / worse), within ± 0.02 is on par, in between
  is inconclusive. For S1a a verdict holds only if the same on all 3 seeds.
* **Comparisons:**
  1. representation for the tabular FM: semantic-layer features vs flat log;
  2. representation for the relational FM: graph vs raw tables (re-check of
     E13 with open weights);
  3. **across families at B1: Kumo-Tabular on semantic-layer features vs
     Kumo-Relational on the graph** (the S3 question on fraud);
  4. each FM vs the GBM at the same budget; open weights vs hosted (E8, E13).
* **Planned scripts:** `scripts/s1_fraud_tabular.py`, `s1_fraud_relational.py`;
  scoring via `eval_external.py`; results in `out/sel/s1.json`.

**Execution (2026-11-13 to 11-17):** S1a ran 2026-11-13. S1b graph and raw
were interrupted by out-of-memory on 11-13 (three jobs at once) and resumed
alone on 11-17 from their checkpoints, under v2: the Kumo package
regenerated from the v2 graph is identical to the one used (7 tables, V1).
Resume checks: 44,233 distinct rows each, no duplicates or missing scores;
graph PR-AUC 0.887 on the rows scored before the interruption vs 0.914 after
(sampling noise); the raw run's 820 frauds all fall before its resume point.
**Not run:** Kumo-Tabular on semantic features at B2. From the logged times,
semantic was 18× slower than flat at B1 (6,290 s vs 351 s) and B2 was 18× B1
for flat, so it is estimated at ~30 h per seed on CPU.

**Results** (PR-AUC, E8's re-weighted holdout sample; `out/sel/s1.json`):

| model | input | labels | PR-AUC |
|---|---|---|---|
| Kumo-Relational, open weights | resolved graph | 1,000 | 0.897 |
| Kumo-Relational, open weights | raw tables | 1,000 | 0.893 |
| *Kumo-Relational, hosted (E8 / E13)* | *graph / raw* | *1,000* | *0.936 / 0.657* |
| Kumo-Tabular (seeds 0/1/2) | semantic-layer features | 1,000 | 0.944, 0.955, 0.965 |
| Kumo-Tabular (seeds 0/1/2) | flat log | 1,000 | 0.656, 0.656, 0.654 |
| Kumo-Tabular (seeds 0/1/2) | flat log | 10,000 | 0.706, 0.704, 0.703 |
| GBM (E9 settings) | semantic / flat | 1,000 | 0.907 / 0.280 |
| GBM | semantic / flat | 10,000 | 0.967 / 0.408 |
| GBM, all labels (E3) | semantic / flat | 2.15M | 0.970 / 0.768 |

E9's script reproduces exactly (0.9009 and 0.2802).

**Decisions (pre-registered rules):**
1. Tabular FM, semantic vs flat at B1: **better** (+0.29 to +0.31, all seeds).
2. **Relational FM, graph vs raw, open weights: on par (+0.004).** E13's
   hosted gap (0.936 vs 0.657) **does not replicate with the open-weight
   model.** Open vs hosted: raw **better** (+0.236); graph inconclusive
   (−0.039).
3. Across families at B1: Kumo-Tabular on semantic features vs
   Kumo-Relational on the graph: **inconclusive** (+0.047, +0.058, +0.068:
   one seed below the 0.05 margin).
4. Each FM vs the GBM at the same budget: tabular flat **better** than GBM
   flat at B1 and B2; tabular semantic vs GBM semantic at B1 **inconclusive**;
   relational graph vs GBM semantic at B1 **on par**.

**Reading:**
* **The semantic layer's value for the relational FM depends on the model
  version.** The open-weight Kumo-Relational ("based on KumoRFM-2") recovers
  from the raw tables what the hosted model could not. A likely route: raw
  rows carry the merchant's city, state (a country abroad) and ZIP as
  strings, which N10 showed carry location *values* (32% of the GBM gain);
  not yet tested. What the raw tables lack, the location *entity*, the
  open model compensates for or does not need.
* **For the tabular FM and the GBM, the semantic layer remains decisive:**
  0.66 → 0.96 and 0.28 → 0.91 at the same 1,000 labels. Both consume the
  layer's features, and the best result at 1,000 labels is Kumo-Tabular on
  them (mean 0.955).
* **Consequence for claims:** "the same relational FM drops from 0.936 to
  0.657 without the semantic layer" holds for the hosted model of October
  2026 only. Any write-up must report the open-weight result next to it.

## N10-FM: what lets the open-weight relational FM do well on raw tables? (pre-registered 2026-11-17, before running)

* **Why:** S1b found the open-weight Kumo-Relational on par on raw tables and
  on the resolved graph (0.893 vs 0.897), while the hosted model fell to
  0.657 (E13). Hypothesis: the raw transaction rows carry the location's
  *values* as strings (`Merchant City`, `Merchant State`, which holds the
  country abroad, `Zip`), and N10-GBM showed location values carry 32% of
  the GBM gain. The open model may use them directly; the raw tables lack
  only the location *entity*.
* **Change from S1b raw (only this):** drop the three columns `Merchant
  City`, `Merchant State`, `Zip` from the raw transaction table. Everything
  else identical: rows, context instances (E8's 1,000), prediction rows
  (44,233), raw neighborhoods (customer's last 24, merchant's last 16), the
  users and cards tables (the customer's home city/state/ZIP stay), model,
  seed 0, evaluator. Script: `s1_fraud_relational.py --rep raw-noloc`;
  output `out/sel/s1/kumorel_raw-noloc_b1_s0.csv`.
* **Rule (E13's margins), vs S1b raw (0.893):**
  * drop > 0.05: the location strings in raw rows carry the open model's raw
    performance (the semantic layer's location values are what matters,
    and raw exports happen to expose them);
  * within ±0.02: they do not; the model relies on other raw signal;
  * in between: inconclusive.
* **Caveats stated in advance:** one seed, one context sample (as S1b);
  removing columns also removes the row-level foreign flag that an analyst
  could derive from `Merchant State`.

**Execution (2026-11-17):** 44,233 rows in 1,455 s; scored by `s1_eval.py`
on E8's re-weighted sample.

| Kumo-Relational, open weights, 1,000 labels | PR-AUC | ROC-AUC | frauds > 0.5 (of 820) | sampled legit > 0.5 (×20) |
|---|---|---|---|---|
| resolved graph (S1b) | 0.897 | 0.9998 | 815 | 135 |
| raw tables (S1b) | 0.893 | 0.9999 | 820 | 266 |
| **raw tables without the transactions' city / state / ZIP** | **0.016** | 0.926 | 573 | 2,917 |

**Decision: drop 0.877 > 0.05, so the location strings in the raw rows carry
the open model's raw performance.** Not a broken run: ROC-AUC stays 0.93 and
the Rome exhibit fraud still scores 0.935; precision collapses (≈58k
weighted false positives above 0.5).

**Reading:**
* The open-weight model does well on raw tables because the raw export
  exposes the location's *values*, unnormalized: the state column holds the
  country abroad, and 99.5% of located frauds are abroad (E4). It reads the
  country from a messy column that the hosted model (E13: 0.657 with the same
  columns) did not exploit.
* Without them, the relational structure the raw tables do have (customer and
  merchant neighborhoods) gives 0.016 PR-AUC: far below a GBM on the same
  1,000 labels with the flat log (0.280, which includes the foreign flag,
  C15).
* So for both model families the signal is location: the entity (N10-GBM:
  68% of the GBM gain) and its values (32%; and for the open relational FM,
  nearly all of its raw-table performance). The semantic layer makes both
  explicit; a raw export exposes the values by accident of its layout.
* Synthetic-data caveat (E4): the generator concentrates fraud abroad, which
  makes the country an unusually strong, easily read signal.

## LA: rerun of the headline fraud comparisons with labels available at prediction time and strictly earlier history (pre-registered 2026-11-17, before running)

* **Why (external review, 2026-11-17):** the model declares labels known 30
  days after a transaction (`:known-at`), and the paper says no consumer can
  read them early, but the headline evaluations did not apply that rule:
  * E8/E9/E13/S1 drew the 1,000-row context from [2019-01-01, 2019-07-01) by
    transaction time: **166 rows, 56 frauds, have labels not yet available on
    2019-07-01** (audited); S1's B2 context: 557 rows, 175 frauds;
  * E3/E5/E12/N10 used Apr–Jun 2019 labels for early stopping, June's not
    available on July 1;
  * temporal invariance tests (`dev/v2/check_temporal.clj`) failed on the
    feature engine: equal-timestamp rows were visible by source order,
    `merchant-mcc-count` read a whole-window dimension, categorical codes
    depended on the future vocabulary; and the relational FM's subgraph
    sampler takes the last k rows by position, which includes equal
    timestamps. Fixed in 53eb5f7 (tests pass); the sampler is fixed here.
* **Cheap sensitivity check (existing predictions):** PR-AUC July vs Aug–Dec:
  Kumo-Tabular flat +0.26 (0.886 vs 0.624, all seeds), others lower or equal
  in July (relational graph −0.18, raw −0.24, tabular semantic −0.02, GBM
  flat 0.00, GBM semantic −0.08). Consistent with leakage helping the flat
  tabular FM; it does not measure it.
* **Protocol LA (applies to every run below):**
  * **Context (1,000 labels):** 300 frauds + 700 legitimate drawn uniformly,
    `numpy.random.default_rng(0)`, from transactions with event time ≥
    2019-01-01 and **event time + 30 days ≤ 2019-07-01** (label available at
    the start of the holdout). The same rows for every model.
  * **Predictions:** E8's 44,233 rows (all 820 holdout frauds + E8's 5% legit
    sample), unchanged; same weights and evaluator (`s1_eval.py`'s PR-AUC).
  * **Features:** `features-col` of the v2 full graph recomputed with the
    fixed engine (strictly earlier history; causal `merchant-mcc-count` and
    categorical codes). E3's 63 features as before ("semantic"), E3's 15 event
    features ("flat").
  * **Relational subgraphs:** as S1b, but each neighborhood takes the last k
    rows with event time **strictly before** the anchor's.
  * **Full-label GBM:** train < 2019-04-01, early stopping on
    [2019-04-01, 2019-06-01) (labels available by July 1), test Jul–Dec
    2019; E12's trainer settings; seeds 0, 1, 2.
* **Runs:**
  1. Kumo-Relational, open weights, seed 0: graph, raw, raw-noloc.
  2. Kumo-Tabular (8 estimators), seeds 0, 1, 2: flat, semantic.
  3. GBM on the same 1,000 rows (E9 settings): flat, semantic.
  4. Full-label GBM, seeds 0–2: E3 tiers (event 15, +entity 37, +behavior 63),
     E5 ablations (no-profile 46 = N10 R3; minus cross-customer 57), N10 rungs
     R0–R2.
  * Not re-run: the hosted Kumo Relational (E8/E13; endpoint results kept,
    with this caveat); B2 budgets (cost).
* **Rules (unchanged from S1/N10):** FM comparisons: difference > 0.05
  better/worse, ≤ 0.02 on par, else inconclusive; tabular verdicts must hold
  on all 3 seeds. GBM ladder: a step adds signal if mean gain ≥ 0.01 and
  positive on every seed. Compared to S1/E3/N10, a headline number **changes**
  if it moves by more than the same 0.05 / 0.01 margins.
* **Comparisons reported:** tabular semantic vs flat; relational graph vs
  raw and raw vs raw-noloc; tabular semantic vs relational graph and raw;
  each FM vs GBM at equal labels; GBM semantic vs flat (1,000 and all labels);
  the N10 shares; and each LA number vs its S1/E3/N10 counterpart.
* **Scripts:** `scripts/s1_rows.py` (`la_rows`), `scripts/colfeat.py`,
  `scripts/s1_fraud_tabular.py --protocol la`, `scripts/s1_fraud_relational.py
  --protocol la`, `scripts/la_gbm.py`, `scripts/la_eval.py`; outputs
  `out/sel/la/`.

**Temporal invariance tests (`dev/v2/check_temporal.clj`, smoke bank copies, 2026-11-17):**

| test | before 53eb5f7 | after |
|---|---|---|
| T1a future labels flipped (≥ 2019-09-01): non-label features of earlier rows (22,809) | pass | pass |
| T1b same: label-rate features of rows before T + 30 days (23,901) | pass | pass |
| T2 future MCC values changed: all features of earlier rows | **fail**: `merchant-mcc-count` 21,431 rows, categorical `mcc` code 1,853 | pass |
| T3 order of equal-timestamp rows permuted (6,558 ids moved): all features, all rows | **fail**: ~40 window features (counts, means, z-score, since-last, bags, entropies, prev location) | pass |

Fixes: equal-timestamp rows take the value of their block's first row
(strictly earlier state); `:count-same` and Jaccard add a block after
computing it; `:lag` is missing when the latest earlier block disagrees;
categorical codes by first appearance in event time; `merchant-mcc-count`
redefined as a causal window. Customer and card attributes are snapshots
without validity times (design 3.6) and are not covered.

**Full-label GBM under LA (`out/sel/la/gbm_full.json`; test AP, seeds 0/1/2):**

| set | # | LA mean | per seed | earlier | change (> 0.01) |
|---|---|---|---|---|---|
| event | 15 | 0.650 | 0.679, 0.632, 0.639 | 0.650 (N10) / 0.710 (E3, 1 seed) | no (N10) |
| +entity (naive joins) | 37 | 0.398 | 0.419, 0.423, 0.351 | 0.512 (E3) | **yes, −0.11** |
| +behavior | 63 | 0.953 | 0.966, 0.926, 0.968 | 0.968 (E3) | **yes, −0.015** |
| no profile = N10 R3 | 46 | 0.963 | 0.971, 0.946, 0.972 | 0.961 (N10) / 0.973 (E5) | no (N10) |
| minus cross-customer | 57 | 0.800 | 0.797, 0.795, 0.809 | 0.881 (E5) | **yes, −0.08** |
| N10 R0 raw keys | 36 | 0.332 | 0.328, 0.327, 0.342 | 0.336 | no |
| N10 R1 + location entity | 38 | 0.757 | 0.766, 0.706, 0.798 | 0.760 | no |
| N10 R2 + location values | 43 | 0.962 | 0.968, 0.946, 0.970 | 0.961 | no |

N10 shares under LA: entity (R0 → R1) +0.424, 68%; values (R1 → R2) +0.205,
32%; home link +0.002, 0%: unchanged. The best set (R3) is unchanged; the
cross-customer ablation now costs 0.16 instead of 0.09, and naive joins hurt
more (0.40 vs 0.51).

**Foundation models and GBM at 1,000 labels under LA (`out/sel/la/la.json`;
2026-11-17; relational 23–41 min per run, tabular 3–8 min per seed, run one at
a time):**

| model | input | LA PR-AUC | S1 | change (> 0.05) |
|---|---|---|---|---|
| Kumo-Relational, open weights | resolved graph | 0.864 | 0.897 | no (−0.033) |
| Kumo-Relational, open weights | raw tables | 0.884 | 0.893 | no |
| Kumo-Relational, open weights | raw, no merchant city/state/ZIP | 0.019 | 0.016 | no |
| Kumo-Tabular (seeds 0/1/2) | semantic-layer features | 0.929, 0.948, 0.939 | 0.944, 0.955, 0.965 | no |
| Kumo-Tabular (seeds 0/1/2) | flat log | 0.726, 0.731, 0.726 | 0.656, 0.656, 0.654 | **yes, +0.07** |
| GBM (E9 settings) | semantic-layer features | 0.823 | 0.907 | **yes, −0.08** |
| GBM (E9 settings) | flat log | 0.314 | 0.280 | no |

**Decisions (pre-registered rules):**
* tabular semantic vs flat: **better** (+0.20 to +0.22, all seeds);
* relational graph vs raw: **on par** (−0.020, at the margin);
* relational raw vs raw-noloc: **better** (+0.865);
* tabular semantic vs relational graph: **better** (+0.065, +0.085, +0.075:
  all seeds; S1 inconclusive);
* tabular semantic vs relational raw: inconclusive (+0.045, +0.065, +0.055);
* tabular semantic vs GBM semantic: **better**; tabular flat vs GBM flat:
  **better**; relational graph vs GBM semantic: inconclusive (+0.041);
* GBM semantic vs flat: **better** (+0.51).

**Reading:**
* **The conclusions survive the stricter protocol.** The semantic layer
  remains decisive for the GBM (0.31 → 0.82) and the tabular FM (0.73 →
  0.94); the open relational FM is still on par on raw tables, and still
  owes its raw performance to the location strings; the tabular FM on the
  layer's features is now robustly better than the relational FM on the
  graph.
* **Two numbers moved.** The semantic GBM at 1,000 labels drops 0.08: its
  context lost the 56 late-June frauds (the period most like the July
  holdout) and its features are now strictly earlier. The flat tabular FM
  *rises* 0.07; the July sensitivity check had pointed at it, but the new
  context and strict features change several things at once, so the
  direction is not attributable to leakage alone.
* The hosted Kumo Relational (E8/E13: 0.936 / 0.657) used the earlier
  protocol and cannot be re-run; the paper reports it with that caveat.


## F2: structure × values factorial for location (pre-registered 2026-11-17, before running)

* **Why (external review, 2026-11-17):** N10's ladder adds the location
  entity before its values, so "entity 68%, values 32%" is one order's
  decomposition; values first might recover most of the same gain. N10-FM
  showed dependence on the raw city/state/ZIP columns jointly, not on the
  country or the foreign flag specifically. The paper keeps "68% along this
  ladder" as descriptive only.
* **Protocol:** LA throughout (label-available context, strict features,
  early stopping Apr–May, E8's prediction rows).

**F2-GBM** (full labels; LA trainer and split; seeds 0, 1, 2; strict
`features-col` of the v2 graph). Within E5's best set:

| variant | location structure (grouping, history) | normalized location values | features |
|---|---|---|---|
| A baseline | no | no | R0 (36) |
| B structure | yes: `cust-location-visits`, `location-distinct-customers` | no | 38 |
| C values | no | yes: `is-foreign`, `cust-prev-lat/lon`, `km-from-prev`, `kmh-from-prev` | 41 |
| D both | yes | yes | R2 (43) |
| C1 control | no | `is-foreign` only | 37 |
| B-raw control | the same two features grouped by the **raw** (city, state, ZIP) tuple as written, no resolution | no | 38 |
| D-raw control | as B-raw | yes | 43 |

* Raw-tuple features are computed by `scripts/raw_tuple_features.py` with the
  engine's semantics (strictly earlier time, unbounded window; `ONLINE` and
  missing locations have none). Validation before use: the same code with
  the resolved place key must reproduce the engine's two features exactly.
* **Effects** (per seed, then mean): structure = ((B − A) + (D − C)) / 2;
  values = ((C − A) + (D − B)) / 2; interaction = (D − C) − (B − A).
* **Rule:** an effect is present if its mean is ≥ 0.01 in absolute value and
  has the same sign on all three seeds; else "no effect". Same for the
  controls' differences: C1 vs A (foreign flag alone), C1 vs C (rest of the
  values beyond the flag), B-raw vs B and D-raw vs D (resolution vs raw
  grouping).

**F2-FM** (Kumo-Relational, open weights, seed 0, LA context, graph tables):

| variant | location neighborhood + place entity | location values | history rows (max) |
|---|---|---|---|
| A baseline | no (no places table; no home link) | no | customer 32 + merchant 24 = 56 |
| B structure | yes (customer 24, place 16, merchant 16) | no (places table holds the key only) | 56 |
| C values | no | yes, as columns of each transaction (city, state, country, ZIP, lat, lon, geo precision) | 32 + 24 = 56 |
| D both | yes | yes (= LA graph run, 0.864; reused) | 56 |

* Effects as for F2-GBM (single seed). **Rule (E13's margins):** an effect
  > 0.05 in absolute value is material; ≤ 0.02 none; else inconclusive.
* **Script:** `s1_fraud_relational.py --protocol la --rep graph --variant
  {baseline,structure,values}`; outputs `out/sel/la/kumorel_graph-<variant>_b1_s0.csv`.

**F2-GBM results (2026-11-17; `scripts/f2_gbm.py`, `out/sel/la/f2_gbm.json`).**
Raw-tuple features validated first: keyed by the resolved place, the code
reproduces the engine's two features exactly (`scripts/raw_tuple_features.py`).

| variant | mean AP | per seed |
|---|---|---|
| A baseline (R0, 36) | 0.332 | 0.328, 0.327, 0.342 |
| B structure (38) | 0.757 | 0.766, 0.706, 0.798 |
| C values (41) | 0.882 | 0.876, 0.888, 0.881 |
| D both (R2, 43) | 0.962 | 0.968, 0.946, 0.970 |
| C1 foreign flag only (37) | 0.710 | 0.747, 0.697, 0.687 |
| B-raw structure, raw tuples (38) | 0.757 | identical to B |
| D-raw both, raw tuples (43) | 0.962 | identical to D |

| effect | mean | per seed | verdict |
|---|---|---|---|
| structure (main) | +0.252 | +0.265, +0.219, +0.273 | present |
| values (main) | +0.377 | +0.375, +0.401, +0.355 | present |
| interaction | −0.344 | −0.346, −0.320, −0.367 | present |
| structure without values (B − A) | +0.424 | | present |
| structure given values (D − C) | +0.080 | +0.092, +0.059, +0.089 | present |
| values without structure (C − A) | +0.549 | | present |
| values given structure (D − B) | +0.205 | | present |
| foreign flag alone (C1 − A) | +0.378 | +0.419, +0.370, +0.345 | present |
| other values beyond the flag (C − C1) | +0.171 | +0.129, +0.191, +0.194 | present |
| raw-tuple vs resolved grouping (B-raw − B, D-raw − D) | 0.000 | 0, 0, 0 | no effect |

**Reading:**
* **N10's "entity 68%, values 32%" is order-dependent, as the review said.**
  Values alone recover more of the gain (+0.55) than structure alone
  (+0.42). The two are largely substitutes (interaction −0.34): both encode
  "fraud happens abroad, at places many customers pass through". Each still
  adds on top of the other (structure +0.08 given values, values +0.20 given
  structure); the best set needs both.
* **The foreign flag carries most of the values effect** (+0.38 of +0.55);
  coordinates, distance and speed from the previous transaction add +0.17.
* **Entity resolution adds nothing to the structure features here.** In the
  processor log every raw (city, state, ZIP) spelling maps to exactly one
  place (19,277 each), so grouping by the raw string gives identical
  features. What the semantic layer contributes on TabFormer is making the
  place explicit, checked and reusable, plus the normalized values (the
  country behind the foreign flag); an analyst who grouped the raw tuple and
  parsed the state column would obtain the same inputs. Resolution would
  matter where spellings vary (real data, N7).
* N10's ladder shares remain a correct description of that one ordering
  only.

**F2-FM results (2026-11-17; Kumo-Relational open weights, seed 0, LA
context, history ≤ 56 rows in every variant; `out/sel/la/f2_fm.json`):**

| | no values | values | effect of values |
|---|---|---|---|
| no structure | A 0.076 | C 0.513 | +0.437 (material) |
| structure | B 0.827 | D 0.864 | +0.036 (inconclusive) |
| effect of structure | +0.752 (material) | +0.351 (material) | interaction −0.401 (material) |

Main effects: structure **+0.551 (material)**, values **+0.237 (material)**,
interaction **−0.401 (material)**.

**Reading:**
* **For the relational FM, structure dominates.** The place neighborhood
  (and entity) alone takes it from 0.08 to 0.83; values alone, as columns of
  each transaction, to 0.51; once structure is there, values add nothing
  material. Holding history rows constant rules out "more rows" as the
  reason.
* **The two model families use location differently:** boosting gains more
  from values (F2-GBM: +0.38 vs +0.25), the relational model from structure
  (+0.55 vs +0.24). In both, the two are largely substitutes, and either
  recovers most of the gain.
* **Unexplained, not pre-registered:** values as transaction columns (C,
  0.513) score far below the raw tables (S1/LA raw, 0.884), which carry the
  raw city/state/ZIP strings plus users and cards tables and a 24/16
  neighborhood. Identical raw strings across rows may let the model match
  rows of the same place (an implicit structure); not tested.

## F2-X: why do raw tables beat "values as columns" for the relational FM? (pre-registered 2026-11-17, before running)

* **Why:** F2-FM's variant C (graph tables, no place entity, the place's
  normalized values as transaction columns, neighborhoods customer 32 +
  merchant 24) scores 0.513, while the raw tables (LA raw: raw city/state/ZIP
  strings on each transaction, raw users and cards tables, customer 24 +
  merchant 16) score 0.884. Both have location values and no place entity.
* **Candidate explanations (one changed at a time, everything else as the
  base run; Kumo-Relational open weights, LA context and rows):**

| run | base | change | tests |
|---|---|---|---|
| X0 | C | model seed 1 instead of 0 | run-to-run noise of a single seed |
| X1 | C | neighborhoods customer 24 + merchant 16 (raw's) | neighborhood size |
| X2 | C | location columns = the raw `Merchant City`, `Merchant State`, `Zip` strings as written, instead of the normalized values | representation of location values |
| X3 | LA raw | neighborhoods customer 32 + merchant 24 (C's) | neighborhood size, from the other side |

* **Rule (E13's margins):** a change matters if it moves PR-AUC by more than
  0.05; ≤ 0.02 no effect; else inconclusive. A factor *explains* the gap if
  it moves C toward raw (X1, X2) or raw toward C (X3) by more than 0.05;
  report each move as a share of the 0.371 gap. X0 bounds the noise: if
  |X0 − C| > 0.05, single-seed differences of this size are not
  interpretable and we say so.
* **Script:** `s1_fraud_relational.py --protocol la` with `--variant values`
  and new options `--seed`, `--k-cust`, `--k-merch`, `--loc-values raw`;
  outputs `out/sel/la/kumorel_<rep>[-variant]-x<n>_b1_s<seed>.csv`.

**Results (2026-11-17; `out/sel/la/f2x.json`; 34–45 min per run):**

| run | change | PR-AUC | move vs base | verdict | share of the 0.371 gap |
|---|---|---|---|---|---|
| C (base) | values as columns, 32 + 24 | 0.513 | | | |
| X0 | seed 1 | 0.507 | −0.006 | no effect | 2% |
| X1 | neighborhoods 24 + 16 | 0.536 | +0.023 | inconclusive | 6% |
| X2 | raw city/state/ZIP strings instead of normalized values | 0.530 | +0.017 | no effect | 5% |
| raw (base) | raw tables, 24 + 16 | 0.884 | | | |
| X3 | neighborhoods 32 + 24 | 0.855 | −0.029 | inconclusive | 8% |

**Decision: none of the candidates explains the gap.** Run-to-run variation
is small (0.006), so single-seed differences of this size are interpretable;
neighborhood size moves PR-AUC by at most 0.03 either way; how location
values are represented (raw strings or normalized) makes no difference.

**What remains (not tested):** the rest of the schema, which the four runs
held fixed: the raw users and cards tables vs the graph's customers and
cards; the encoding of the other transaction columns (raw `Use Chip`,
`Errors?`, `MCC` strings vs normalized channel, error set and MCC codes);
and the raw tables' direct transaction → user link (the graph reaches the
customer through the card).

## F2-X2: the remaining schema differences (pre-registered 2026-11-17, before running)

* **Why:** F2-X ruled out seed, neighborhood size and the representation of
  location values as explanations of raw tables (0.884) vs values as columns
  (0.513). Remaining differences lie outside location.
* **Runs (base: LA raw tables, customer 24 + merchant 16, seed 0; one change
  each, toward the graph's schema):**

| run | change | tests |
|---|---|---|
| X4 | drop the direct transaction → user link (the `User` column of transactions and its relationship); users stay reachable through cards | the direct customer edge |
| X5 | transaction columns `Use Chip` and `Errors?` replaced by the graph's normalized channel and error set (MCC is the same code in both) | encoding of non-location transaction columns |
| X6 | the raw users and cards tables replaced by the graph's customers and cards tables (same keys; graph customers without the home link) | the entity tables' columns and encodings |

* **Rule:** as F2-X: a change matters if it moves PR-AUC by more than 0.05;
  it explains the gap if it moves raw toward 0.513 by more than 0.05; report
  each move as a share of the 0.371 gap.
* **Script:** `s1_fraud_relational.py --protocol la --rep raw --raw-mod
  x4|x5|x6 --tag x4|x5|x6`.

**Results (2026-11-17; `out/sel/la/f2x.json`; 25–31 min per run):**

| run | change from raw (0.884) | PR-AUC | move | verdict | share of the 0.371 gap |
|---|---|---|---|---|---|
| X4 | no direct transaction → user link | 0.610 | −0.274 | **matters** | **74%** |
| X5 | graph's channel and error-set encodings | 0.884 | 0.000 | no effect | 0% |
| X6 | graph's customers and cards tables | 0.859 | −0.025 | inconclusive | 7% |

X5 is a one-to-one relabeling (3 channel values, 22 error values map
bijectively), and its scores differ from raw by at most 0.002.

**Decision: the direct transaction → customer link explains most of the
gap.** The raw tables link each transaction to its user directly; the
graph's schema reaches the customer only through the card (transaction →
card → customer). Removing the direct link from the raw tables costs 0.27.
Together with F2-X's small effects (neighborhood size ≤ 0.03, location
representation 0.02, entity tables 0.025), the 0.371 gap is accounted for
up to interaction and single-seed noise (0.006).

**Implication:** for the relational FM, schema *shape* matters as much as
content. The semantic layer's relational export (`:graph/v1` contract, the
v1 Kumo package) normalizes the customer to two hops away; the graph
variants B, C and D of F2-FM therefore carry this handicap, and the graph
vs raw comparison (S1/LA: on par) is confounded by it. Not tested: the graph
with an added direct transaction → customer link.

## F2-L: the graph with a direct transaction → customer link (pre-registered 2026-11-17, before running)

* **Why:** F2-X2 found that the raw tables' direct transaction → user link is
  worth 0.27 to the relational FM, and the semantic layer's graph reaches the
  customer only through the card. The graph results (S1/LA 0.864; F2-FM B, C)
  therefore carry a schema handicap, and "graph vs raw: on par" is confounded.
* **Change (only this):** add `customer_id` to the graph's transaction table
  and a relationship transactions.customer_id → customers.customer_id; the
  card path (transaction → card → customer) stays. Everything else as F2-FM
  (LA context and rows, seed 0, history ≤ 56 rows).
* **Runs:** the four F2-FM cells with the link: A-link (baseline), B-link
  (structure), C-link (values as columns), D-link (both = full graph).
* **Comparisons and rule (E13's margins: > 0.05 material, ≤ 0.02 none, else
  inconclusive):**
  1. each cell with vs without the link (the link's effect);
  2. **D-link vs raw tables (0.884)**: does the resolved graph, given the
     same direct link, beat the raw tables?
  3. the F2 factorial recomputed with the link (structure, values,
     interaction).
* **Script:** `s1_fraud_relational.py --protocol la --rep graph --cust-link
  [--variant ...] --tag link`.

**Results (2026-11-18; `out/sel/la/f2l.json`; 30–38 min per run):**

| cell | without link | with link | link effect | verdict |
|---|---|---|---|---|
| A baseline | 0.076 | 0.024 | −0.052 | material |
| B structure | 0.827 | 0.667 | −0.160 | material |
| C values as columns | 0.513 | 0.737 | +0.224 | material |
| D both (full graph) | 0.864 | 0.790 | −0.074 | material |

* **D-link vs raw tables (0.884): −0.094, worse.** The graph with the same
  direct link does not beat the raw tables; graph vs raw does not flip.
* **Factorial with the link:** structure +0.348, values +0.418, interaction
  −0.590 (all material); B − A +0.643, D − C +0.053, C − A +0.713, D − B
  +0.123.

**Reading:**
* **The direct link is not a uniform improvement.** It helps where the
  location information sits on the transaction rows (the raw tables, where
  removing it costs 0.27 (F2-X2), and cell C, +0.22), and it hurts where the
  location is a separate place entity (B −0.16, D −0.07) or absent (A).
* **The relational FM is highly sensitive to schema shape, non-additively:**
  one extra edge moves PR-AUC by −0.16 to +0.22 depending on the rest of
  the schema; seed noise measured on C is 0.006. Comparisons between a raw
  and a resolved schema for this model therefore measure schema shape as
  much as information content.
* **Practical consequence:** a semantic layer feeding a relational FM should
  export candidate shapes and choose by validation, rather than one
  normalized graph; the tabular FM and the GBM consume flat features and are
  not exposed to this choice.
* Not explained: the mechanism inside the model (e.g. how added edges change
  its attention or aggregation over the subgraph).

## CI: change impact, semantic layer vs a SQL/pandas preparation pipeline (pre-registered 2026-11-18, before building the baseline)

* **Why (external review, 2026-11-18):** accuracy results do not show that
  the semantic-layer *system* helps; SQL and ordinary feature engineering
  could produce the same inputs. The claimed advantage is maintainability:
  definitions, checks, governance and consumer preparation written once.
  ICDE's industry track asks for evidence about systems.
* **Baseline (built first, before any change):** a preparation pipeline as a
  competent data team would write it, in `baseline/`: SQL in PostgreSQL
  (staging of the CRM, MCC and Census files; place normalization as CASE
  expressions; joins; geocoding with the ZIP3 fallback; DQ checks as queries)
  plus pandas (features; package writer); one script per consumer. Same
  sources as v2: the bank's PostgreSQL tables and the original files.
* **Consumers (outputs), required identical in both systems before any change**
  (smoke and full; exact equality after canonical sorting; checksums
  published):
  1. the relational package (7 Parquet tables) read by the relational FM;
  2. a feature table of the 29 features that depend on preparation: event
     (15), graph-entity (`distance-from-home-km`, `at-home-zip`,
     `in-home-state`, `chip-card-swiped`, `merchant-mcc-count`), location
     structure (2), location values (`cust-prev-lat`, `cust-prev-lon`,
     `km-from-prev`, `kmh-from-prev`), label rates (3); strict-time semantics;
  3. the data-quality report (v1's 9 findings + bridge and spelling coverage).
* **Changes** (each applied to both systems, in this order, from the same
  starting point):
  * **C1 identifier representation:** the card registry migrates user ids to
    zero-padded strings (`U00017`); the processor log keeps integers.
  * **C2 normalization rule correction:** the geocoding fallback changes from
    the ZIP3 mean centroid to the nearest known ZIP (by numeric ZIP
    distance, ties to the lower ZIP).
  * **C3 label availability:** the chargeback delay changes from 30 to 45
    days (label-rate features, the FM context rule, leakage checks).
  * **C4 governance:** customer gender and birth date are excluded as
    sensitive from every consumer.
  * **C5 new consumer:** per-card daily series (transaction count, amount
    sum, distinct merchants, foreign share), as for the time-series and
    anomaly models.
* **Measures, per change and system:** definitions/files edited and lines
  changed (from the diffs); number of places the affected rule lives
  (duplication); implementation time (wall clock, start to validated
  outputs); rerun time; defects caught automatically (checks, validators,
  expectations) vs inconsistencies found only by the cross-system output
  comparison; consumers left inconsistent with each other.
* **Validation after each change:** both systems' outputs are compared with
  each other; a disagreement is resolved by inspecting which side is wrong,
  and counted as a defect for that side.
* **Expected result (stated in advance, not a pass rule):** equal outputs,
  fewer edits and no inconsistent consumers for the semantic layer.
* **Threats to validity:** one author built both sides and knew the changes
  in advance (mitigated by pre-registering the baseline design, building it
  before implementing any change, and publishing all diffs); one dataset;
  no internal pilot (none available).
* **Artifacts:** `baseline/`, `dev/ci/` (comparison and measurement),
  `out/ci/`; diffs per change as tagged commits.

**Starting point (2026-11-18; tag `ci-c0`):** the baseline (`baseline/`:
3 SQL files, 6 Python modules, 1 config; written before any change) is
identical to v2 on all three consumers, smoke and full: package checksums
equal for all 7 tables (full: 3,445,553 transactions), all 29 features
bit-identical in float32, all 11 DQ checks equal (full: 245 / 7 / 1,776 /
128 / 1,994, as E2). One baseline bug was found and fixed while establishing
equality (blank IRS flags read as false). Run times, full: baseline 176 s
(features 154 s); v2 `materialize-derive` 303 s plus `features-col`.

**Measurement note:** the implementer of both systems is an AI coding agent
working with the author; wall-clock implementation times are recorded but
are not representative of a human engineer's effort. The primary measures
are the edit counts (definitions, files, lines, places a rule lives) and the
defects caught or missed, which do not depend on who types.

**C1, registry user ids become `U`-prefixed strings (tags `ci-c1-baseline`, `ci-c1-v2`; smoke copy `bank_ci`):**

| | baseline | v2 |
|---|---|---|
| unchanged system on the changed source | fails loudly: SQL type error (`bigint = text`) | fails loudly: mapping acceptance rejects the transactions → cards reference (key types differ) |
| edits | 2 SQL files, +8 −4: one function `prep.registry_user`, 4 call sites | model: 2 files, +18 −8 (L1 scalar user and card index; a code list; 2 rules; 2 expectations; 2 contract key specs); platform (generic): 2 files, +13 −8 (numeric code values, `:code-long` spec) |
| places the user-id rule lives afterwards | 1 function, 4 call sites | 1 code list, referenced by 2 rules, 2 expectations, 1 contract key |
| defects found only by the cross-system comparison | 0 | **1**: the `cards-unused` expectation still read `:txn/card`, removed in L1; its `not` clause became vacuously true and every card counted as unused (6,146 vs 6,116) |
| outputs after the change | identical to each other (package, 29 features, DQ) | |

**Reading:** C1 favors the baseline. An identifier-format change is a local
fix in SQL (one function), while in v2 the identifier participates in the
mapping, a code list, rules, expectations and the contract. v2 also lacked a
check that rules, expectations and contract specs reference only declared
attributes, which let a stale reference pass silently. **Change made after
C1 (disclosed):** that reference check is added to v2 before C2.

**C2, geocoding fallback corrected to the nearest known ZIP (tags `ci-c2-*`):**

| | baseline | v2 |
|---|---|---|
| edits | 2 files, +14 −11 (`geo.py` rule and label; `dq.sql` check) | model 1 file, +4 −4 (derivation method, expectation); code 2 files, +9 −8 (the derivation's implementation in `l2.clj`; the method → precision-label mapping, hard-coded in the materializer) |
| places the rule lives | 1 (`geo.py`), feeding all consumers | 1 derivation, feeding all consumers |
| defects | 0 | 0 |

Roughly a tie. v2's derivations are declared but implemented in code, and a
label mapping in platform code had to change: a design smell, not a defect.

**C3, label delay 30 → 45 days (tags `ci-c3-*`):**

| | baseline | v2 |
|---|---|---|
| edits | 1 constant (`config.py`) | 2 model files, +4 −4 (the label's `:known-at`; 3 feature delays) |
| protection | none: every label-rate feature reads the constant; a feature with its own delay would go unnoticed | the validator rejected the 30-day label rates until they were updated ("shorter than the label's :known-at lag") |
| defects | 0 | 0 |

Outputs changed as intended (label rates on ~26k of 27k smoke rows) and
stayed identical across systems. **Deviation from the pre-registration:** the
FM context rule lives in the shared experiment harness (`scripts/s1_rows.py`),
not in either system, so C3 covers features and leakage checks only.

**C4, gender and birth date excluded as sensitive (tags `ci-c4-*`):**

| | baseline | v2 |
|---|---|---|
| edits | 2 files, +3 −3 (the prepared customers table; the package query) | model and consumer 4 files, +6 −12 (L1 unmapped with reasons; contract; code list; `customer-age` removed; export reads the consumer model); platform 1 file, +8 −2 |
| detection | none needed | the reference check (added after C1) rejected the contract's 3 references loudly |
| defects found only by comparison or inspection | 0 | **2**: the package still exported empty `gender`/`birth_date` columns (cross-system comparison); `customer-age` silently became missing for every row (inspection prompted by it). **Platform fix (disclosed):** the consumer model now declares only contract-populated attributes, after which the validator rejects `customer-age` loudly |
| residual governance gap | **sensitive fields still loaded into the staging schema** (`load_stage.py`); no check reports it | none: unmapped in L1, never read by any query or store |

**C5, a new consumer: per-card daily series (tags `ci-c5-*`):**

| | baseline | v2 |
|---|---|---|
| edits | new script + runner entry, 2 files, +33 −1 | new consumer querying the contract graph + output step, 2 files, +43 |
| rules restated | the foreign rule (`country <> 'United States'`) now lives in 2 places | the same: 2 places (`features.edn`, the consumer) |
| defects | 0 | 0 |

A tie: both consumers read already-prepared data (the baseline's `prep`
tables, v2's graph attributes), and neither system offers a way to define
"foreign transaction" once for all consumers.

**Final validation, all five changes, full scale (`bank_ci_full`; 2026-11-18):**
both systems' four consumers are identical: the 7 package tables (3,445,553
transactions), the 29 features, the 11 DQ checks, and the 1,691,716 card-day
series. Baseline end to end 176 s; v2 `materialize-derive` 302 s, then
features 44 s. Package checksums (sha256 of the canonical CSV, first 16 hex):

| table | baseline | v2 |
|---|---|---|
| package/transactions | `cc9f6c22ded9d6ad` | `cc9f6c22ded9d6ad` |
| package/cards | `665032819ff4905d` | `665032819ff4905d` |
| package/customers | `ccc4f285d3db8444` | `ccc4f285d3db8444` |
| package/locations | `cb04cf379a08d719` | `cb04cf379a08d719` |
| package/mccs | `f6c7c8ac05363b6a` | `f6c7c8ac05363b6a` |
| package/merchant_category | `24cdcbe0cf12de7b` | `24cdcbe0cf12de7b` |
| package/merchants | `5263f4734080cac3` | `5263f4734080cac3` |

**Summary:**

| change | baseline edits | v2 model edits | v2 platform edits | silent defects (found by comparison or inspection) |
|---|---|---|---|---|
| C1 identifier format | 2 files, 12 lines | 2 files, 26 lines | 21 lines (numeric codes) | v2: 1 (stale expectation) |
| C2 normalization rule | 2 files, 25 lines | 1 file, 8 lines | 17 lines (derivation code, label map) | 0 |
| C3 label availability | 1 line | 2 files, 8 lines | 0 | 0 |
| C4 governance | 2 files, 6 lines | 4 files, 18 lines | 10 lines (consumer model) | v2: 2 (empty columns; feature silently missing) |
| C5 new consumer | 2 files, 34 lines | 2 files, 43 lines | 0 | 0 |

Platform changes made during the study, all disclosed above: numeric code
values and `:code-long` (C1); reference validation (after C1); consumer
model restricted to contract attributes (C4); the precision-label mapping
(C2).

**Decision against the expectation stated in advance ("equal outputs, fewer
edits, no inconsistent consumers for the semantic layer"): partly not met.**
* Equal outputs: **met** after every change, smoke and full.
* Fewer edits: **not met.** The baseline needed fewer lines in C1, C3 and
  C4, similar in C2 and C5. A well-factored SQL pipeline (one function per
  rule, one constant per parameter) is cheap to change.
* No inconsistent consumers: **not met during the study.** v2 had 3 silent
  defects (C1, C4) that its checks did not catch; the baseline had none.
  Each was a gap in a young platform (no reference validation; a consumer
  model wider than its contract) and each became a loud failure after a
  platform fix; the study found them, but it does not show v2 is safer to
  change *as it was*.
* Where v2 was stronger: **enforced** semantics. The label delay is a
  declared property that the validator checks against every consumer (C3);
  excluded attributes are unmapped at the source and never enter any store,
  while the baseline still stages them (C4); identifier and reference
  breakages surface at mapping acceptance, before any data flows (C1).
* Threats: one implementer for both, who knew the changes; AI-agent
  timings; one dataset; no pilot.

**How the paper uses CI (author decision, 2026-11-18):** edit counts measure
how well one implementer wrote two codebases, not a property of either
system: a pipeline's quality varies with its coders, while a system's
enforcement does not. The paper therefore reports CI as evidence for an
inventory of what the layer takes care of (section "What the Layer Takes
Care Of"): which obligations sit with the system rather than each consumer's
author, and where the changes found the layer not yet taking care (3
defects, now enforced checks). The edit counts stay here, in the log.

## FI: fault injection with known answers (pre-registered 2026-11-18, before running)

* **Why (external review, 2026-11-18):** v1/v2 parity is regression
  evidence, not semantic correctness: two implementations can share a wrong
  assumption. The bridge check (`:dq/registry-crm-coverage`) shows that every
  registry user id *exists* as a CRM position, not that it is the *right
  person*; and each PostgreSQL relation is extracted on its own connection,
  so a source changing during extraction is untested.
* **System under test:** v2 at tag `ci-final` (model after C1–C5), smoke
  bank `bank_ci`. **Known answer:** the outputs on the unfaulted copy. Each
  fault runs on its own copy (`TEMPLATE bank_ci`, CRM export copied).
* **Faults:**

| id | fault | known effect |
|---|---|---|
| F1a | reorder CRM records: swap two people with the same card count | those customers' attributes move to the other person's cards |
| F1b | reorder CRM records: swap two people with different card counts | same, plus card counts disagree |
| F1c | delete one CRM record (later positions shift by one) | every later customer is mis-assigned; the last registry user has no CRM record |
| F2 | wrong but valid foreign keys: 50 transactions moved to another existing card of the same customer | card attributes wrong for those transactions |
| F3 | normalization misclassification: the state of 50 US transactions written in lower case (`ca`) | those places read as abroad (country `ca`), foreign flag wrong |
| F4a | missing mapping: new spelling after the dimensions were derived, materialized without re-deriving | the new spelling has no place |
| F4b | missing mapping: a new channel value (`Contactless Transaction`) | an unforeseen category |
| F5 | late correction: 20 labels corrected in the source after materialization | the materialized graph is stale |
| F6 | source change during extraction: a card's brand updated and 10 new transactions inserted between the extraction of `cards` and `transactions` | an inconsistent read (state of two different moments) |

* **Measures per fault:** *silent corruption* (outputs differ from the
  known answer and no `:error`/`:warn` expectation or validator fires);
  *detected* (which check, severity; blocked or reported); *diagnostic
  usefulness* (does the message point at the cause: yes / partly / no).
  **False blocking:** every check on the unfaulted copy (expected: none).
* **Fixes are allowed after the measurement and are reported separately**
  (re-run of the affected faults). Planned: classify the bridge identity as
  an unverifiable assumption, distinct from coverage; extract all relations
  of one PostgreSQL source in one repeatable-read transaction.
* **Script:** `dev/v2/check_faults.clj`; results `out/v2/faults/faults.edn`.

**Deviation (before running):** the materializer extracts `transactions`
before `cards`, so F6's change runs between those two reads: every card's
credit limit and every transaction's amount are doubled (a consistent read
shows all old or all new values).

**Results before fixes (2026-11-18; tag `ci-final` + harness):**

| fault | outcome | detail |
|---|---|---|
| clean copy | no false blocking | 0 failing checks |
| F1a CRM swap, same card count | **silent** | 4 customers' 9 attributes moved to another person; no check |
| F1b CRM swap, different card counts | detected, warning only | `card-count-agrees` 2 vs 0; nothing blocked |
| F1c CRM record deleted | blocked, **misleading** | coverage reports only `U01999` missing; ~1,000 later identities shifted silently behind it |
| F2 50 transactions on another valid card | **silent** | 100 `transaction/card` facts changed |
| F3 50 US states in lower case | weakly detected | only an informational count moved (places without coordinates 18 → 22); 50 transactions classified abroad |
| F4a new spelling, dimensions not re-derived | **blocked, useful** | `spelling-coverage` names the spelling and the derivation to refresh |
| F4b new channel value | **silent** | `Contactless Transaction` accepted as a new code |
| F5 20 labels corrected after materializing | **silent** | graph stale for all 20; re-running the checks finds nothing (they check sources, not freshness) |
| F6 change between two relation reads | **silent** | 12,230 card limits from the later moment with transaction amounts from the earlier |

**Reading:** v2 catches faults its checks were written for (missing
mappings, coverage) and blocks with good diagnostics there; it does not
verify identity (F1a, F2), closed vocabularies (F4b), freshness (F5) or
read consistency (F6), and its coverage check gave a misleading diagnostic
for a shifted CRM (F1c).

**Fixes (disclosed) and results after them (2026-11-18):**
* **Read consistency:** each PostgreSQL source's relations are read through
  one read-only, repeatable-read connection (`extract/snapshot-connection`).
* **Closed vocabularies:** a code list may declare `:allowed`; other raw
  values are marked and `:dq/codes-listed` (error) blocks.
* **Normalization plausibility:** `:dq/abroad-without-zip` (error): a
  spelling classified as abroad must not carry a ZIP.
* **Classification of what cannot be verified here**, reported as
  `assumed-unverified` / `provider-guaranteed` in every DQ report:
  `:assume/crm-position-is-person` (the bridge identity; coverage and card
  counts are evidence, not proof), `:assume/processor-card-reference`,
  `:assume/graph-freshness`. The coverage check's documentation now says
  "coverage only".

| fault | before | after | diagnostic |
|---|---|---|---|
| clean copy | no false blocking | no false blocking | |
| F1a CRM swap, same card count | silent | **silent; declared assumption** | none possible here |
| F1b CRM swap, different counts | warning | warning | partial: names the count mismatch, not the swap |
| F1c CRM record deleted | blocked | blocked | **misleading**: names only `U01999`; ~1,000 shifted identities behind it |
| F2 wrong but valid card | silent | **silent; declared provider guarantee** | none possible here |
| F3 lower-case US state | weak | **blocked** (`abroad-without-zip`) | yes for the 25 rows with a ZIP; the 25 without a ZIP would pass alone |
| F4a new spelling | blocked | blocked | yes: spelling and derivation to refresh |
| F4b new channel value | silent | **blocked** (`codes-listed`) | yes: `[:channel "Contactless Transaction"]` |
| F5 late label corrections | silent | **silent; declared assumption** | needs source change tracking |
| F6 change during extraction | silent | **consistent** (one snapshot) | |

Clean outputs unchanged by the fixes (CI comparison on `bank_ci`:
identical). **Reading:** of nine faults, four now block with a diagnostic
that names the cause (F3, F4a, F4b, and F1c with a misleading one), one is
prevented (F6), one is reported as a warning (F1b), and three remain
undetectable here and are now declared as such (F1a, F2, F5). The bridge
identity in particular is an assumption the layer records, not a fact it
verifies.

## P: portability, M5 on the v2 path (pre-registered 2026-11-18, before porting)

* **Why (external review, 2026-11-18):** RelBench features were hand-built;
  M5 ran only through v1 (E19); and v2's engine calls fraud-specific
  derivations by name (`l2/derive-all!`), uses fraud-only contract
  operators (`:card-id`, the geo-precision mapping) and a fraud-only
  consumer. "Every layer is data" is not yet true.
* **Step 1, generic engine:** derivations, normalizers and consumers become
  named **plugins** that a model references by symbol; fraud-only contract
  operators become generic ones (`:join`, `:map`). Done when fraud outputs
  stay identical (CI comparison on `bank_ci`; smoke V1 graph check).
* **Step 2, M5 on v2:** L0 (wide → long, physical only) into PostgreSQL
  (sales, prices) and an EDN export (series, calendar, SNAP); L1 mappings;
  L2 rules (`snap?`, `price-on`); L3 expectations (E19's 5) and a contract
  (`:graph/m5`, the entities of `model/m5-semantic-model.edn`).
* **Reproduce:** E19's consumer export (series, days, prices, sales CSVs)
  byte-identical to v1's, rebuilt on the same Datalevin master from the same
  data; E19's expectation results equal; `m5_gbm.py --source datalevin`
  passes its equivalence check against the raw pandas path.
* **Change and two consumer forms:** add a source (a store reference file:
  store → format and region, constructed for the test) and regenerate (a)
  the generic relational package (`export`) and (b) the GBM input files;
  both must carry the new attributes where the contract maps them, and be
  otherwise unchanged.
* **Accounting:** lines of model declarations (EDN), reusable engine code
  changed for M5, and domain plugin code (fraud and M5 separately).
* **Rule:** reproduction must be exact; any plugin required is reported as
  part of the design, not hidden.

### P results (2026-11-18)

**Step 1, generic engine (done; fraud unchanged).**
* `l2/derive-all!` now runs the model's declared `:derivations` in order.
  Each names its implementation by symbol (`:impl
  semantic-layer.v2.plugins.fraud/places`), a function from `{:q :sources
  :semantics :db}` to `{:batches :counts}`.
* A code list's `:normalizer` is a built-in keyword (`:keyword`) or a plugin
  symbol (`...fraud/channel`, `...fraud/prefixed-id`).
* The fraud-only contract operators became generic: `:card-id` became
  `[:join "-" ...]` (a tuple value contributes its components), and the
  geo-precision mapping became `[:map {...} x]`.
* The card-series consumer moved to `plugins/fraud_consumers.clj`. The
  engine names no domain function.
* **Check:**
  * `dev/ci/v2_outputs.sh ci`: every consumer output byte-identical to
    before the refactor (`diff -r`), and `CI COMPARE: IDENTICAL` against
    the SQL baseline. Re-run after step 2's engine changes: still identical.
  * `check-faults`: all nine outcomes as recorded.
  * **Deviation:** the smoke V1 graph check no longer applies. The current
    fraud model targets the post-C1 source (registry ids prefixed with
    `U`), and `bank_smoke` predates C1. That was already true before P.

**Step 2, M5 on v2.**
* **L0** (`scripts/m5_l0_v2.py`, physical only): PostgreSQL database
  `retail`.
  * `series`: the sales file's id columns, PK (item, store); no id column.
  * `calendar`: PK d.
  * `snap_days`: the three flag columns as child rows.
  * `sell_prices`: PK (store, item, week), plus `file_row`, the 0-based row
    in the file, as `txn_id` is for fraud.
  * `sales`: wide → long, 18.9M non-zero rows; `row_id` = long-form row;
    FK to series and calendar; no date attached.
  * **Deviation:** the pre-registration put series, calendar and SNAP in an
    EDN export. They went to PostgreSQL for typed dates and composite keys.
    The EDN (file) provider is exercised by the change below instead.
* **L1** (`model/v2/m5-sources.edn`, 48 lines) maps five relations; sales
  and prices reference series by (item, store).
* **L2/L3/contracts** (`model/v2/m5-semantics.edn`, 116 lines):
  * rules `snap?` and `price-on`;
  * an event-type code list (built-in `:keyword`, closed list);
  * E19's five checks;
  * one graph contract (`:graph/m5`, the entities of
    `model/m5-semantic-model.edn`);
  * four table contracts (the GBM's input files).
* **Domain plugins for M5: none.** The one normalization is the built-in
  `:keyword`. All M5 meaning is in the two EDN files.
* **Engine changes M5 required, all generic:**
  * contract operators `[:union x y]` (many-valued union) and
    `[:via $alias ka va x]` (lookup in another relation);
  * the `tuple` binding function in the eager evaluator, for composite-key
    checks;
  * **table contracts** (`:kind :table`): a CSV per contract, columns in
    the same spec language, rows sorted by `:sort`, ties in source key
    order;
  * dimension ids in source key order, or a declared `:order`. Before,
    they were in hash-map order: deterministic in practice but undeclared.
    It matters for M5 because v1's price ids follow file order;
  * `:scope` optional;
  * export without a label;
  * the CLI generic over domains (`--env m5`);
  * a more compact eager store, for 76M sales facts: single values held
    directly, the value index built on first use, extraction streamed into
    the store, strings interned per extraction. Without this the planned
    store would not have fit beside the other project on the 48 GB machine.
* **Reproduction** (v1 reference rebuilt on the same Datalevin master from
  the same files: adapter, v1 bulk load 269 s and 122,173,043 datoms,
  `dev/m5_semantic.clj` → `out/m5/datalevin-v1`):

  | check | result |
  |---|---|
  | GBM input files (`series`, `days`, `prices`, `sales` CSV) | **byte-identical** (`cmp`) |
  | graph, fact by fact up to entity ids (`dev/v2/check_m5.clj`) | **identical**, 122,172,827 facts in 33 attributes. Total datoms differ by 7: load metadata |
  | E19 expectations | equal: series-item-store (provider guarantee: PK, NOT NULL), store-state 0, snap-10-per-month 0, sale-has-price 0, rule-snap-sales 6,415,000 |
  | `m5_gbm.py --source datalevin --check-only` | sales, daily price, SNAP, calendar and event-type sets identical to the raw pandas path. Event slot order differs on the 5 two-event days, **identically for the v1 export** (E19's known property) |

* **Costs.** v2 materialize-all runs in 761 s:

  | step | time |
  |---|---|
  | extraction | 37 s |
  | expectations | 203 s (sale-has-price 150 s, rule-snap-sales 53 s) |
  | graph | 663 s |
  | tables | 98 s |

  v1 took 269 s (bulk load) + 25 s (checks) + 58 s (export). As for fraud
  (V7), v2 is slower: it reads through the accepted mappings and evaluates
  the contract specs per entity.

**Change: one source, two consumer forms regenerated.**
* **Declared change:**
  * a store reference (constructed for the test: store → format, region;
    `dev/v2/p_store_ref.py`), as an EDN Lines export;
  * +16 lines L1 (one source);
  * +10 lines L2/L3/contracts: an alias, the expectation
    `:dq/store-reference` (every store has a reference row), two `:via`
    attributes on `:store`, and two columns on `:table/series`;
  * +3 lines in the consumer schema (`:store/format`, `:store/region`).
* **No code changed.**
* **Regenerated** with `install` + `materialize-all` + `export`.
* **(a) Generic relational package:**
  * `stores.csv` gains `format` and `region`;
  * `graph.json` gains their two column entries;
  * the other 10 tables are byte-identical.
* **(b) GBM input files:**
  * `series.csv` gains `store_format` and `store_region`; its first six
    columns are byte-identical;
  * `days`, `prices` and `sales` are byte-identical;
  * the equivalence check still passes.
* **Expectations:** the new one passes (0); the others are unchanged.

**Accounting** (non-blank, non-comment lines; `dev/v2/p_accounting.sh`):

| | fraud | M5 |
|---|---|---|
| model declarations (EDN, L1 + L2/L3/contracts) | 331 (99 + 232) | 164 (48 + 116); +26 for the change |
| domain code: L0 adapter | 183 (`v2/l0.clj`) | 80 (`scripts/m5_l0_v2.py`, with docstring) |
| domain code: derivation and normalizer plugins | 133 (`plugins/fraud.clj`) | 0 |
| domain code: consumer plugins | 38 (`plugins/fraud_consumers.clj`) | 0 (GBM files are table contracts) |
| reusable engine (v2 namespaces + shared bulk writer and export) | 1,475 lines, shared | same |

The P changes to the engine and plugins: +307 / −226 lines (step 1 moves
~140 lines of fraud code out of `l2.clj`).

**Reading.**
* The engine is generic over the two domains.
* What stays procedural is named, small and declared by the model:
  * the **L0 adapters** (physical reshaping, per source);
  * **derivation plugins** where normalization needs an algorithm.
    Fraud's places, nearest-ZIP geocoding and the MCC enrichment are
    procedural by design; each turns distinct source values into lookup
    facts the rules join by equality.
* M5 needed neither plugin kind. Its porting cost was six generic engine
  features, and its change cost was 29 declaration lines.

## UC: uncertainty beyond model seeds (pre-registered 2026-11-19, before running; supersedes the unrun "CI: uncertainty for every comparison")

* **Why (external review, 2026-11-19):**
  * the 1,000-label results use one fixed context sample, and three model
    seeds vary only model randomness;
  * no number in the paper has an interval;
  * the holdout's 5% negative sample is one draw.
  * The CI-uncertainty entry (2026-11-17) was pre-registered but never run.
* **Inputs:** the PC predictions (`out/sel/pc`), the layer's current
  features and package (ci-full), and E8's 44,233 holdout rows (820 frauds
  + a 5% legitimate sample, weight 20).
* **U1, paired customer-block bootstrap:**
  * 2,000 resamples of holdout *customers*, each bringing all its holdout
    rows (rows of one customer are correlated), `default_rng(0)`;
  * the same resamples for every model in a comparison; multi-seed numbers
    are seed means within each resample; percentile 95% intervals for each
    number and each paired difference.
  * **Comparisons:**
    * every pair stated in the FM table (`tab:fm`);
    * the F2-FM main effects and interaction;
    * for the full-label GBMs (`tab:gbm` adjacent rows, F2-GBM effects),
      `la_gbm.py`/`f2_gbm.py` re-fit with saved test predictions, asserting
      each AP equals the logged one to 1e-9, then bootstrapped over all
      869,081 test rows.
* **U2, negative sampling:**
  * the 1,000-label GBMs (semantic, flat) re-fit and scored on the **full**
    holdout;
  * PR-AUC on the full holdout (unweighted), on E8's sample (weighted), and
    on 20 other 5% legitimate samples (seeds 1–20, weighted).
* **U3, context resampling:** 20 LA contexts (`la_rows` seeds 0–19; 300
  frauds + 700 legitimate, labels available at 2019-07-01).
  * 1,000-label GBM, semantic and flat, on all 20.
  * Kumo-Tabular, semantic and flat, model seed 0, on contexts 0–4.
  * Report per-context results, their spread, and paired differences
    across contexts.
* **Rule:** a directional claim in the paper ("better", "beats", "falls")
  stays only if **all three** hold:
  1. the existing margin rule holds;
  2. its U1 interval excludes 0;
  3. for 1,000-label comparisons, it has the same sign in at least 19 of 20
     GBM contexts, or in all 5 Kumo-Tabular contexts.
  * Otherwise it is reworded to "similar observed performance" or
    "inconclusive".
  * "On par" claims are restated with their interval.
  * Margins are unchanged.
* **U4 (conditional, decided after U1–U3):** relational-FM reruns over
  contexts, only for contrasts that remain consequential and unresolved.

### W failures investigated (2026-11-19; `dev/repro/`)

* **Versions:** Datalevin master `1b9a687` (10 commits after `789610c`,
  among them "propagate rule caller bindings across federated sources" and
  "federation planner fixes") and federation `9458313` ("some optimization
  for postgres adapter"). The Datalevin checkout fetched only the 1.2.10
  tag; its refspec now tracks branches.
* **Neither failure was fixed by the updates.**
* **Federated derivation (failed in every window): a layer configuration
  gap.**
  * The PostgreSQL adapter's per-statement timeout defaults to 10 s and does
    not follow the query's `:timeout`, and the layer never set it.
  * Fixed: the runtime settings pass `:statement-timeout-ms` to every source.
  * With it, the 1-month federated derivation completes (44 s), and its
    dimensions are identical to the eager derivation's (191,397 facts).
  * Reported upstream: the query timeout should govern, or the error should
    say which limit fired.
* **Federated windowed aggregates (failed at 24 months): a federation
  planner gap.**
  * A range on a `timestamp without time zone` column keeps a grouped
    aggregate from being delegated. It falls back to attribute enumeration,
    retaining every row (36.5 GB attempted at 3.4M rows).
  * Equality, numeric ranges and `timestamptz` ranges are delegated.
  * The bank's log is `timestamp` (wall-clock, no zone).
  * Standalone repro: `dev/repro/federation_timestamp_range.clj`; report:
    `dev/repro/README.md`.
* **The 24-month derivation, with the statement-timeout setting, still
  fails** at the reservation (34.4 GB, `entity-lookup-3-3`), from the same
  planner gap: its grouped spelling query is delegated without its time
  window and falls back to enumeration with it. So both remaining failures
  are Issue 1.
* **Fixed upstream (2026-11-20):** Datalevin `d136f719` and federation
  `7f8866a` ("delegate grouped aggregate"). The standalone repro shows
  timestamp ranges delegated, and a 12 s statement answers under the default
  profile.
* **W federated cells re-run** (`dev/w/run_fed.sh`; the earlier runs are
  kept in `out/w/before-fix/`; cold / warm median, seconds; every answer
  equals the graph's):

  | window | derivation | Q1 point | Q2 batch | Q3 check | Q4 per MCC | Q5 per place |
  |---|---|---|---|---|---|---|
  | 1 month | **completes** | 8.4 / 7.4 | 7.4 / 6.5 | 19.4 / 20.2 | 0.76 / 0.10 | 8.0 / 7.0 |
  | 6 months | **completes** | 11.8 / 11.4 | 11.5 / 10.7 | 19.1 / 19.2 | 0.99 / 0.35 | 20.5 / 19.1 |
  | 24 months | **completes** (39.5 s) | 17.1 / 16.0 | 16.3 / 15.6 | 19.7 / 19.7 | **5.3 / 4.7** (failed before) | **299 / 299** (failed before) |

  * The federated dimensions are identical to the eager ones at 1 and 24
    months (191,397 and 468,493 facts).
  * The aggregates got faster: per-MCC count 2.4 → 0.10 s (1 month) and
    17.9 → 0.35 s (6 months); per-place count 197 → 19 s (6 months).
  * **Regression to report:** Q2 (places of 1,000 ids in a window) is ~10×
    slower: 0.64 → 6.5 s (1 month), 1.35 → 15.6 s (24 months).
* **The layer's statement-timeout setting** (`rt :statement-timeout-ms`) is
  kept. It is no longer needed for these runs.

### UC results (2026-11-19; `scripts/uc.py` → `out/sel/pc/uc/uc.json`)

* **Checks:**
  * the fast weighted AP equals sklearn's (< 1e-12);
  * the full-label GBM re-fits reproduce every logged AP exactly
    (max |diff| 0.0);
  * every context satisfies the LA label rule.
* **U1, 95% customer-block intervals:**

  | comparison | point | interval | |
  |---|---|---|---|
  | Kumo-Tabular semantic − flat | +0.211 | [+0.085, +0.316] | excludes 0 |
  | relational graph − raw | +0.008 | [−0.075, +0.085] | includes 0 |
  | relational raw − raw without location | +0.854 | [+0.766, +0.941] | excludes 0 |
  | Kumo-Tabular semantic − relational graph | +0.058 | [−0.053, +0.152] | includes 0 |
  | Kumo-Tabular semantic − relational raw | +0.066 | [−0.042, +0.171] | includes 0 |
  | Kumo-Tabular semantic − GBM semantic | +0.127 | [−0.028, +0.282] | includes 0 |
  | Kumo-Tabular flat − GBM flat | +0.414 | [+0.316, +0.482] | excludes 0 |
  | relational graph − GBM semantic | +0.069 | [−0.072, +0.211] | includes 0 |
  | GBM semantic − flat (1,000 labels) | +0.498 | [+0.323, +0.664] | excludes 0 |
  | F2-FM structure / values / interaction | +0.552 / +0.251 / −0.364 | [+0.48, +0.61] / [+0.19, +0.32] / [−0.52, −0.23] | all exclude 0 |
  | full-label GBM: +entity − event | −0.147 | [−0.204, −0.092] | excludes 0 |
  | +behavior − +entity | +0.449 | [+0.382, +0.521] | excludes 0 |
  | no profile − +behavior | +0.010 | [+0.001, +0.020] | excludes 0 |
  | +behavior − minus cross-customer | +0.128 | [+0.085, +0.180] | excludes 0 |
  | F2-GBM structure / values / interaction | +0.253 / +0.376 / −0.342 | [+0.22, +0.29] / [+0.35, +0.41] / [−0.39, −0.29] | all exclude 0 |

  Single-number intervals are wide: Kumo-Tabular semantic 0.938
  [0.832, 0.998], relational graph 0.880 [0.820, 0.937], GBM semantic 0.812
  [0.657, 0.970].
* **U2, negative sampling (1,000-label GBMs):**

  | features | full holdout | E8's 5% sample | 20 other 5% samples |
  |---|---|---|---|
  | semantic | 0.887 | 0.812 | 0.822–0.931 |
  | flat | 0.319 | 0.314 | 0.256–0.424 |

  The 5% negative sample moves PR-AUC by up to ±0.06 (semantic) and ±0.08
  (flat).
* **U3, context resampling:**

  | model | E8's context | other contexts | mean |
  |---|---|---|---|
  | GBM semantic, 20 contexts | 0.812 | 0.731–0.977 | 0.905 (median 0.924) |
  | GBM flat | 0.314 | 0.270–0.547 | 0.388 |
  | Kumo-Tabular semantic, 5 contexts | 0.945 | 0.945–0.988 | 0.972 |
  | Kumo-Tabular flat | 0.726 | 0.673–0.809 | 0.731 |

  * Semantic − flat is positive in 20 of 20 GBM contexts (min +0.297) and
    5 of 5 Kumo-Tabular contexts (min +0.176).
  * Kumo-Tabular − GBM, semantic, same context: +0.134, +0.026, +0.124,
    −0.004, +0.091. Positive in 4 of 5.
  * Kumo-Tabular semantic − relational graph, relational context fixed:
    +0.065 to +0.107 in all 5.
  * **E8's context is among the least favorable for both GBMs.** Context
    selection moves 1,000-label results more than model seeds do (seed
    range ≤ 0.02).
* **Verdicts under the rule:**
  * **Stay:**
    * semantic over flat, for GBM and Kumo-Tabular;
    * raw over raw without location;
    * Kumo-Tabular flat over GBM flat;
    * every F2 effect, for both model families;
    * every full-label GBM step in `tab:gbm`, including the best model
      (+0.010, interval excludes 0).
  * **Reworded:**
    * Kumo-Tabular vs GBM on semantic features ("the best result") →
      **inconclusive** (interval includes 0; 4 of 5 contexts);
    * Kumo-Tabular vs relational raw: better → inconclusive;
    * relational graph vs GBM semantic: better → inconclusive;
    * relational graph vs raw: "on par" → **similar observed
      performance**, +0.008 [−0.075, +0.085];
    * Kumo-Tabular vs relational graph: inconclusive (unchanged).
* **U4 (decision):** no relational-FM reruns. The open contrasts (tabular
  vs relational, graph vs raw) are not consequential for the paper's
  claims: those rest on semantic vs flat, the location factorial and the
  raw model's dependence on location strings, all robust. Resolving
  tabular vs relational would take ~5 contexts × 2 inputs × 40 min.

## PC: every paper input through the layer (pre-registered 2026-11-18, before building)

* **Why (author, 2026-11-18):** the paper's purpose is a complete,
  industrial-strength semantic layer. An experiment whose inputs did not
  come from the layer marks a product gap. The gap is closed with a generic
  layer capability, and the experiment becomes its acceptance test.
* **Audit (2026-11-18), inputs not produced by the current layer:**
  1. **Fraud relational FM** (LA, F2, F2-X, F2-L, schema shape) read
     `out/kumo`, a pre-v2 package whose customers table has `gender` and
     `birth_date`. Fraud GBM and Kumo-Tabular (LA) read features built
     before C4, which include `customer-age`. Since C4 all three are
     excluded as sensitive. The cause is history, not a missing capability.
  2. **rel-f1 driver position and H&M churn:** features hand-written in
     pandas over the RelBench tables (`e15_f1.py`, `e17_churn.py`).
  3. **H&M recommendation:** ranker features for (customer, candidate
     article) pairs, hand-written (`e17_hm.py`).
  4. **Relational-FM graphs for rel-f1, H&M and M5:** built from the
     RelBench databases or CSVs, not from a layer contract. Those runs used
     the hosted Kumo endpoint, which cannot be re-run.
  5. **M5 GBM and Chronos-2:** read the raw pandas path. P showed the v2
     table contracts are byte-identical to it.
* **Product gaps (generic capabilities to add):**
  * **G1 anchored rows:** features for (entity, anchor time) rows supplied
    by a task table, not only one row per event.
  * **G2 anchor-relative windows:**
    * events of the entity in (anchor − d, anchor], or its last k events;
    * the latest value as of the anchor;
    * mean, count, distinct count and share over them;
    * strictly no data after the anchor, checked by the validator.
  * **G3 several event relations per anchor entity** (results, qualifying
    and standings for one driver).
  * **G4 pair anchors:** (customer, article) rows, with features of either
    side and of the pair's shared history. Candidate generation stays in
    the consumer.
  * **G5 RelBench sources through L0/L1:** physical loading into
    PostgreSQL, with mappings, expectations and a graph contract per
    database.
* **Decisions (author, 2026-11-18):**
  * the fraud raw-table baselines get the same exclusions as the graph
    (no gender or birth date);
  * relational-FM rows use open-weight Kumo-Relational, the model run
    locally for fraud;
  * H&M recommendation stays (G4).
* **Acceptance per port:**
  * the layer's features and graphs reproduce the hand-written ones on the
    same rows, or each difference is explained and counted;
  * models re-run on the layer's outputs, with each original comparison's
    pre-registered rule unchanged;
  * results reported whether or not they move.
* **Fraud reruns:** LA, F2 and the schema-shape runs, on the v2 package
  and features of the full post-C1 bank (`ci-full`), raw variants without
  the excluded columns. The same decision rules apply; changed verdicts are
  reported as such.
* **Order:**
  1. fraud reruns (compute, overnight) while G1–G3 are built;
  2. the rel-f1 port;
  3. H&M churn;
  4. G4 and H&M recommendation;
  5. M5 consumers from the v2 contracts.

### PC results (in progress)

**rel-f1 through the layer (2026-11-18):**
* **L0** (`scripts/relbench_l0_v2.py`, generic over RelBench datasets):
  * every table into PostgreSQL (database `relbench`, schema `f1`) with its
    primary key;
  * foreign keys declared `NOT VALID` (catalogued, not enforced);
  * the task tables written as anchor files.
* **New product capability, scaffolding** (`semantic-layer.v2.scaffold`).
  From the PostgreSQL catalog it drafts:
  * the L1 mapping;
  * the consumer entity schema;
  * a graph contract;
  * one expectation per foreign key (the reference resolves).
  * For rel-f1 it drafted 430 lines (9 relations, 13 expectations). The
    draft installed and materialized without edits: 800,574 datoms, every
    expectation passing, 4 s.
* **G1–G3, anchored features** (`semantic-layer.v2.anchored`). One row per
  task anchor, computed from the contract graph:
  * `[:events ...]`: count, mean, sum, min, max, distinct, share,
    first/last time, over a window of the last d days or the last k
    events;
  * `[:latest ...]`;
  * `:on`: re-anchoring on another entity, e.g. the driver's current
    constructor;
  * a declared history rule, `:at-or-before` (RelBench) or `:before`;
  * a validator that rejects undeclared and label attributes.
  * The rel-f1 model `model/f1-features.edn` declares the 17 features of
    `e15_f1.py`.
* **Acceptance** (`dev/pc_compare_f1.py`):
  * validation (499 rows) and test (760) are identical to the hand-written
    features;
  * training differs on 37 of 7,453 rows, all anchored on drivers with two
    results on one date in their history (85 such driver-dates, all before
    1979). The hand-written code sorts with pandas' default, unstable sort,
    so its last-k and latest values on ties are arbitrary. With a stable
    (date, resultId) sort it gives exactly the layer's values.
  * **A defect of the hand-written features. The layer's tie order is
    declared and deterministic.**
* **Models on the layer's features:**
  * GBM (`e15_f1.py --features-dir`): MAE **2.563** (2.535 from the
    hand-written features; the 37 tie rows; seeds 0–2 identical, the
    trainer is deterministic);
  * Kumo-Tabular (`s3_tabular.py`, `F1_FEATURES`), all 7,952 labels: MAE
    2.434 / 2.442 / 2.430, **mean 2.435, as before**; 1,000 labels: 2.507 /
    2.529 / 2.506.
  * Verdict vs the layer-feature GBM: **better** (robust).
  * The verdicts against the relational FM still use the hosted run
    (2.763) until the open-weight run on the layer's graph exists.
* **Next gap found, G6:** a generic relational-FM consumer that builds the
  model's input from a graph contract's export. The fraud adapter
  (`s1_fraud_relational.py`) is written per schema.

* **G6 built** (`scripts/relfm_contract.py`): a generic relational-FM
  consumer of any graph contract's standard export. It samples each
  anchor's neighborhood over the declared edges, `--hops 2`:
  * incoming edges: the last k = 32 rows per parent, no later than the
    anchor;
  * outgoing edges: the referenced rows;
  * times become hours before the anchor.
  * Building it found a scaffold gap. Only the event entity had a time
    column, so the export did not mark qualifying or standings dates. Every
    table's first time column now gets `:event-time`. The review edit
    "`drivers.dob` is not an event time" is recorded in the reviewed schema.
* **rel-f1, open-weight Kumo-Relational on the layer's graph** (seeds 0–2):

  | labels | MAE |
  |---|---|
  | all 7,952 | 3.468 / 3.426 / 3.422 |
  | 1,000 | 3.837 / 3.831 / 3.811 |

  * Checked for plumbing faults:
    * predictions correlate 0.63 with the target and 0.83 with the
      driver's 365-day mean position;
    * they beat a constant (MAE 4.40).
  * So the model reads the neighborhood. It is much weaker on this
    regression than the hosted model was (2.763; the hosted endpoint
    cannot be re-run), and worse than the 60-day heuristic (2.945).
  * Verdicts with the open-weight baseline: Kumo-Tabular on the layer's
    features (2.435) is **better**, as before, now by more.

**Fraud reruns on the layer's current inputs (2026-11-18/19; `dev/pc_fraud.sh`, `dev/pc_fraud_eval.py` → `out/sel/pc/compare.json`):**
* **Inputs:**
  * the v2 package and features of the full post-C1 bank, equal to the old
    package in rows, labels, cards and places;
  * no `gender` or `birth_date` (and on the raw side no birth year, month,
    current age or apartment);
  * 62 semantic features (no `customer-age`), with the declared 45-day
    label delay.
* **Runs:** all 17 relational-FM runs (23–44 min each), Kumo-Tabular (3
  seeds each), every GBM.
* **PR-AUC, original → rerun:**

  | run | original | rerun |
  |---|---|---|
  | Kumo-Relational, graph | 0.864 | **0.880** |
  | Kumo-Relational, raw | 0.884 | **0.872** |
  | Kumo-Relational, raw without location | 0.019 | 0.018 |
  | Kumo-Tabular, semantic (seeds 0/1/2) | 0.929 / 0.948 / 0.939 | **0.945 / 0.928 / 0.941** |
  | Kumo-Tabular, flat | 0.726 / 0.731 / 0.726 | identical |
  | GBM, semantic, 1,000 labels | 0.823 | **0.812** |
  | GBM, flat | 0.314 | identical |
  | F2-FM cells A / B / C / D | 0.075 / 0.827 / 0.513 / 0.864 | 0.077 / 0.811 / 0.510 / 0.880 |
  | F2-L with link A / B / C / D | 0.024 / 0.667 / 0.737 / 0.790 | 0.022 / 0.582 / 0.758 / 0.796 |
  | X0–X6 | 0.507, 0.536, 0.530, 0.855, 0.610, 0.884, 0.859 | 0.495, 0.540, 0.542, 0.860, 0.596, 0.872, 0.858 |

* **Verdicts (original rules):**
  * Unchanged:
    * semantic vs flat (tabular): better;
    * graph vs raw (relational): on par;
    * raw vs raw without location: better;
    * tabular vs GBM (semantic and flat): better;
    * GBM semantic vs flat: better;
    * F2-FM main effects: structure +0.552, values +0.251, interaction
      −0.364, all material (were +0.551 / +0.237 / −0.401);
    * F2-L link effects: all four material, same signs (−0.055, −0.229,
      +0.248, −0.084);
    * F2-X2 X4, no transaction → user link: material, −0.277 (was −0.274).
      It now explains **76%** of the raw-vs-values gap (was 74%);
    * F2-GBM: structure +0.253, values +0.376, interaction −0.343 (were
      +0.252 / +0.377 / −0.344);
    * raw tuples equal to resolved places (19,277 each);
    * N10 ladder shares 67% / 33% / 0% (were 68% / 32% / 0%).
  * **Changed:**
    * Kumo-Tabular semantic vs relational graph: better → **inconclusive**.
      The graph rose to 0.880, and seed 1 is 0.928 (+0.048, below the
      0.05 bar).
    * Kumo-Tabular vs relational raw: inconclusive → **better** (raw fell
      to 0.872).
    * Relational graph vs GBM semantic: inconclusive → **better** (+0.068).
    * F2-X X2 no effect → inconclusive (+0.032); X3 and X6 inconclusive →
      no effect.
* **Full-label GBMs** (seeds 0–2, mean AP):
  * event 0.650 (identical);
  * **+entity 0.503 (was 0.398)**: removing `customer-age` helped this
    tier;
  * +behavior 0.952 (0.953);
  * minus cross-customer 0.824 (0.800).
* **Reading:** no conclusion of the paper depends on the sensitive
  attributes. Excluding them moved every relational-FM number by at most
  0.085, the material verdicts all stand, and three borderline verdicts
  moved within the decision band. The paper's numbers are now the layer's.

**Label delay: 30 days again (author decision, 2026-11-19), and gap G8:**
* **Found while updating the paper:**
  * the fraud model still declared CI change C3's 45-day `:known-at`, its
    test change, never reverted;
  * the LA protocol, and the context rows chosen by `s1_rows.py`, use 30
    days;
  * so the reruns above mixed them: 45-day label-rate features (stricter,
    no leak) with a 30-day context.
* **Decision:** 30 days is the declaration; C3 was a scenario. Reverted in
  `fraud-semantics.edn` (`:lag-days 30`), `features.edn` (three label-rate
  delays) and the SQL baseline config.
  * The full bank was re-materialized (278 s) and the features recomputed.
  * Against the LA features: IDs, times and labels are byte-identical, as
    are 113 of the 118 shared features. The other 5 are coordinate-based,
    from CI change C2, which the model keeps (nearest Census ZIP for
    places without an exact centroid, 38 places). The paper's §3 now
    describes that rule.
  * The relational-FM runs read the package, not label-rate features, and
    stand. Kumo-Tabular and the GBMs are re-run on the 30-day features (the
    45-day results are kept in `out/sel/pc/45d/`).
  * **Result: identical.** The three label-rate features are in the
    `composite` tier, which none of the paper's fraud models use (event,
    entity and behavior tiers). Kumo-Tabular's scores are byte-identical
    to the 45-day run, and every GBM matches. The delay affects only which
    context rows are legitimate, and the LA context passes the layer's
    check at 30 days.
* **G8 built** (`semantic-layer.v2.labels`). The layer enforced `:known-at`
  on features only; the rows a model learns from (context, training set)
  were chosen by consumer code. The new check takes a contract graph, the
  event keys of those rows and a cut time, and fails unless every label is
  known at the cut under the consumer model's declaration.
  * LA context at 2019-07-01: all 1,000 available at 30 days.
  * Under the 45-day declaration, **106 would not have been**: exactly the
    inconsistency above, now caught by the layer instead of by a reader.

**Inherited label availability (external review P1, 2026-11-19):**
* **Review:** label availability was an optional check. `checked_la_rows`
  hard-coded 30 days, and the declaration-driven checker
  (`semantic-layer.v2.labels`) was a separate command no consumer invoked.
  A changed declaration would have left context selection unchanged.
* **Change: the declaration travels with the data, and every consumer
  checks against it before fitting.**
  * The generic export writes the label's `:known-at` into `graph.json`
    (`target.known_at`). Rebuilding the fraud package changed nothing
    else: the parquet tables are identical, and the merchant-category
    bridge differs only in row order.
  * `scripts/layer_labels.py` reads the declaration from the package and
    refuses labelled rows that are not available at the cut.
  * Context selection (`s1_rows.la_rows`) takes its delay from the
    declaration; every context passes `require_context`.
  * The full-label GBMs (`la_gbm`, `f2_gbm`, `n10_gbm_ladder`) check their
    training and early-stopping labels before any fit.
  * No consumer hard-codes a delay.
* **Integration test** (`dev/v2/check_label_inheritance.py`) changes only
  the declaration, 30 → 45 days, using the layer's own consumer-model
  function and an export of the same graph:
  * the package carries 45;
  * the stored LA context is refused (106 of 1,000 rows);
  * context selection follows the declaration (909 rows change, and the
    new context passes);
  * `la_gbm`, `f2_gbm` and `n10_gbm_ladder` exit with `LabelNotAvailable`
    before fitting;
  * all six fraud consumers go through the shared check.
  * **PASS.**
* **The check found a real defect (C16):** the N10 ladder script's early
  stopping used June labels. Fixed; the ladder is unchanged.
* At the current 30-day declaration every result is unchanged: the same
  context, the same splits for the other GBMs.
* **Scope:** the RelBench tasks' labels are RelBench task targets, with
  RelBench's own temporal splits; their models declare no `:known-at`. The
  inherited check covers the fraud label.

**M5 consumers through the layer (2026-11-18):**
* `m5_prep.py --source layer` builds the inputs all M5 consumers read (GBM,
  Chronos-2, evaluation, Kumo) from the layer's table contracts
  (`out/v2/m5/gbm`): sales matrix, daily prices, calendar weeks, days,
  months, years and SNAP, and series attributes. The evaluator keeps the
  evaluation design: the series order as evaluation index (asserted equal
  to the layer's series attributes), the stratified sample, the holdout
  actuals and the weights.
* **Result:** all six input files (`series`, `sales`, `calendar`, `prices`,
  `actuals`, `weights`) **equal** the raw-path files
  (`pd.testing.assert_frame_equal`).
  * The consumers are deterministic for fixed inputs, so the GBM (0.893,
    E18) and Chronos-2 (0.895) results hold for the layer's inputs without
    a re-run.
  * ~~Exception: the calendar's `event_type_1/2` columns still came from
    the raw calendar~~ (removed 2026-11-19 after external review; see below).

**M5, no raw model data (external review, 2026-11-19):**
* **The review was right.** Layer mode kept `event_type_1/2` and `date`
  from the raw calendar. Those slots are GBM inputs (`ev1`, `ev2`) and a
  Chronos-2 covariate. The layer's days table publishes a normalized set,
  which does not preserve the slots. Layer mode also opened the raw
  training file, to order the series.
* **Change:**
  * a new table contract `:table/calendar` publishes `date` and both event
    slots as the source states them, from the L1 attributes. E19's
    `days.csv` and the other GBM files stay byte-identical.
  * `m5_prep.py --source layer` builds every model input from layer tables.
    It reads raw files only for named evaluation metadata: the holdout
    actuals, the weights, and the series order (`out/m5/eval_meta`,
    written by the raw path).
  * `m5_gbm.py` reads the layer's calendar slots when present, and gains
    `--no-raw`.
* **Acceptance test, raw model data absent:** a scratch directory whose
  `data/m5/` holds only `sales_test_evaluation.csv` and
  `weights_evaluation.csv`, plus the layer's tables and the evaluation
  order.
  * All six input files equal the raw path's, every column, including
    `date` and both event slots.
  * The GBM trained there (`--source datalevin --no-raw`, seed 0) gives
    predictions **identical to the raw-path GBM** (max |diff| 0.0 over
    5,600 forecasts; 148 s).
  * Chronos-2's inputs are among those identical files, and it is
    deterministic, so it was not re-run.
* **Relational FM with open weights on the layer's graph (2026-11-19,
  `dev/m5_relfm.py`, `relfm_contract.py --cut-time`):**
  * **Setup:** regression anchors (series, target day). The target is that
    day's units, zero when there is no sale row and the item had a price
    that week. The neighborhood is cut at the forecast origin and each
    anchor's time is the day before its target, so the cut-to-anchor gap is
    the horizon.
    * context: origin d_1913, target days 1914–1941, 1,000 random series ×
      4 days on sale (4,000 anchors, 55% zero);
    * queries: the 200 evaluation series × 28 days.
  * **Gaps found and built:**
    * prices had no time. A price is keyed by retail week, and the week has
      no date, so the export marked no time column and the sampler could
      not cut prices at the origin. The contract now declares
      `:price/start`, the first day of the price's retail week, with the
      new generic `[:min x]`/`[:max x]` operator (a value set's least or
      greatest). The GBM input files stay byte-identical.
    * `relfm_contract.py --cut-time`: sample up to a cut while times stay
      relative to the anchor.
  * **WRMSSE: 0.9775 / 0.9752 / 1.0158, mean 0.989.**

    | model | WRMSSE |
    |---|---|
    | GBM (E18) | 0.893 |
    | Chronos-2 | 0.895 |
    | hosted Kumo forecasting (E16) | 1.046 |
    | seasonal naive | 1.202 |

    The open-weight model beats the hosted run and the naive, and trails
    the GBM and Chronos-2.
  * **Cost:** ~80 min per seed, peak 36–38 GB. The consumer indexes 18.9M
    sales and 6.8M prices in pandas, the same consumer-efficiency gap as
    H&M.

**H&M recommendation through the layer (2026-11-18), G4 pair anchors:**
* **Candidates** stay consumer logic (`dev/pc_hm_rec.py`). E17's functions
  run on the layer's export (`out/v2/rb-hm/export`, 15.45M transaction
  rows, 186 s): 2,145,070 validation-week pairs for 20,000 customers, and
  534,660 test pairs for 5,000.
* **Features** (`model/hm-rec-features.edn`, 24): the pair's history (by
  two references), the article, the customer, a ratio, and static
  attributes of either side.
  * 234 s for the test pairs, 294 s for the validation pairs; 28 GB peak.
  * Gaps found and built:
    * pair anchors with `:by` vectors (G4);
    * `[:ratio x y]`;
    * prefix sums for O(1) `:mean`/`:sum` (a popular article has
      thousands of sales per window);
    * the validator flattens `:by` vectors.
* **Acceptance:** equal to E17's hand-written features in every value, on
  every pair, both weeks. (The first categorical comparison counted
  missing-vs-missing as different; fixed in the comparator.)
* **GBM ranker** (E17's trainer), MAP@12 on 5,000 test customers, seeds
  0–2:
  * layer features **0.0264 / 0.0270 / 0.0265**;
  * hand-written 0.0267 / 0.0266 / 0.0266;
  * on par (E17's GBM ranker: 0.0267).
* **The relational-FM row** (hosted link prediction, 0.0180) cannot be
  re-run. The open weights have no link-prediction mode. Scoring the
  534,660 test pairs one subgraph each, at the fraud rate (~44K per 40
  min), would take ~8 h. Reported as not re-run.

**H&M churn through the layer (2026-11-18):**
* **L0:** the same generic loader; 15.45M transactions, 1.37M customers,
  106K articles.
  * Gap found: RelBench's transactions table has no primary key. A table
    without one now gets `row_id`, its 0-based row in the export, as
    fraud's `txn_id`.
* **Scaffold:** drafted 4 relations and 2 foreign-key expectations. Both
  pass.
* **Materialization:** 103.1M datoms in 564 s, peak 28.9 GB.
* **Features** (`model/hm-churn-features.edn`, 18 features) on E17's
  anchors (5,000 at 2020-08-31 and 5,000 at 2020-09-14, sampled as E17):
  * equal to the hand-written `e17_churn.py` features in every value;
  * `mean_price` differs by at most 6e-17 (summation order).
  * Gap found and built, **G7 categorical features** (`:categorical?`):
    club status and newsletter frequency are text.
  * Performance gap noted: 148–305 s per 5,000 anchors, because each value
    attribute builds its own 15M-event index.
* **Models:**
  * GBM (E17's exact trainer, `dev/pc_hm_churn.py`): AUROC **0.6567** on the
    layer's features against 0.6559 on the hand-written ones (seeds 0–2
    identical). The rounding-level `mean_price` difference moves a bin
    edge; on par (±0.01).
  * Kumo-Tabular: **0.6999 / 0.6996 / 0.6997**, as before (0.6997).
    Better than the GBM, robust.
  * Open-weight Kumo-Relational on the layer's graph
    (`relfm_contract.py`, last 32 transactions per customer, 2 hops):
    AUROC **0.6712 / 0.6709 / 0.6712**.
    * Above the hosted run (0.651) and the GBM (0.6567, better by > 0.01).
    * Below Kumo-Tabular on the layer's features (0.6997): tabular is
      **better** by 0.029, robust, as before.
    * Peak 28 GB in the consumer: it indexes all 15.45M transactions in
      pandas. An efficiency gap of the consumer, not the layer.

## W: equivalent workloads and complete costs (pre-registered 2026-11-18, before running)

* **Why (external review, 2026-11-18):** V7 compared an MCC count over
  24.4M source rows with the 3.4M-row materialized window, so its timings
  do not establish an execution advantage. "Lookups can stay direct" was
  claimed beside a 17 s point lookup, and "20 times cheaper" was not a
  complete cost.
* **Data:** the full post-C1 bank (`bank_ci_full`, 24.4M log rows). Three
  windows of the same database: 1 month (2019-12), 6 months (2019-07 to
  2019-12), 24 months (2018-2019).
* **Four executions of the same logical queries:**
  1. **SQL direct:** hand-written SQL over the raw bank tables and the staged
     CRM, using the SQL baseline's functions (`prep.place_key` etc.).
  2. **SQL prepared:** hand-written SQL over the SQL baseline's prepared
     tables for the window (`prep.*`).
  3. **Federated Datalog:** the layer's rules, expanded, on the live sources
     plus the native lookup dimensions.
  4. **Materialized:** Datalog on the contract graph of the window.
* **Queries:**
  * Q1 one transaction's customer, home place and place;
  * Q2 places of 1,000 consecutive transactions;
  * Q3 registry users without a CRM record;
  * Q4 transactions per MCC in the window;
  * Q5 transactions per canonical place in the window.
  * Q1 and Q2 start at the first transaction at or after the window's
    midpoint.
* **Verified:** every execution's result, as a set of string tuples, must
  equal the materialized graph's. Mismatches are reported, not dropped.
* **Measured per (execution, window, query):**
  * a fresh JVM after a PostgreSQL restart (shared buffers empty; the OS
    page cache is not flushed);
  * **cold** = the first execution; **warm** = median of the next 5;
  * the client process's peak RSS (`/usr/bin/time -l`, `-Xmx36g` for all);
  * failures: errors, limit violations, or no answer within 15 min.
* **Preparation per (execution, window), timed separately:**
  * SQL direct: staging the reference files and defining the functions;
  * SQL prepared: staging + `dims.sql` + geocoding + `transactions.sql`;
  * federated: the native lookup dimensions (the `derive` command; if it
    fails or exceeds 30 min, extraction + eager derivation, reported as
    such);
  * materialized: `materialize-derive`, split into extraction, derivation,
    expectations, contract rules and graph write, with peak RSS.
* **Report:**
  * per query and window, the break-even reuse count k at which
    preparation + cold + (k-1) × warm is no larger than the alternative's;
  * the same for a mixed workload (Q1-Q5 each asked k times).
* **Complete model-input costs, 24-month window**, each measured or taken
  from a named log:
  * materialization;
  * features (`features-col`);
  * the relational export package;
  * GBM training and prediction (LA, 1,000 labels);
  * Kumo-Tabular and Kumo-Relational inference (LA logs:
    `out/sel/logs/la_tab.log`, `la_rel_graph.log`).
  * The paper's "20 times cheaper" is restated as what was measured.
* **No decision rule.** This is a measurement. The deliverable is the
  break-even boundary.

### W results (2026-11-18; `dev/w/run.sh`, `dev/w/analyze.clj` → `out/w/summary.edn`)

**Clarifications made while building the harness (before any result was
seen):**
* Q1/Q2 start at the first transaction at or after the midpoint *that has a
  place* (not ONLINE), so the point lookup returns a row in every execution.
* Q2's 1,000 ids are consecutive log ids restricted to the window. The log
  is ordered by user, so the window keeps 21, 60 and 47 of them.
* Federated Q1 runs one query per rule. V7 showed the composed form
  exceeds the reservation.
* **Warm runs execute the query.** Datalevin's query-result cache
  (`datalevin.query/*cache?*`) is off. With it on, repeated graph queries
  return in ~0 ms; PostgreSQL has no result cache. The first m1 trial, with
  the cache on, was discarded for that reason, and because of a harness bug
  (`#()` around quoted queries containing `%`).

**Verification:**
* 58 of 60 (execution, window, query) cells answered; every answer equals
  the graph's.
* The two failures are federated Q4 and Q5 at 24 months: the source
  reservation (`retained-bytes`, attempted 36.5 GB > 32 GiB).

**Latency** (cold = first run in a fresh JVM after a PostgreSQL restart;
warm = median of 5; seconds):

| window (txns) | query | SQL direct cold / warm | SQL prepared | federated | graph |
|---|---|---|---|---|---|
| 1 month (~140K) | Q1 point | 0.007 / 0.000 | 0.011 / 0.005 | 8.3 / 7.1 | 0.107 / 0.002 |
| | Q2 batch | 0.006 / 0.001 | 0.010 / 0.005 | 1.5 / 0.64 | 0.093 / 0.002 |
| | Q3 check | 0.006 / 0.001 | 0.006 / 0.001 | 19.7 / 19.9 | 0.087 / 0.009 |
| | Q4 per MCC | 0.023 / 0.011 | 0.016 / 0.009 | 3.3 / 2.4 | 0.131 / 0.034 |
| | Q5 per place | 0.260 / 0.229 | 0.023 / 0.013 | 6.1 / 4.7 | 0.169 / 0.046 |
| 6 months (~850K) | Q1 | 0.007 / 0.000 | 0.064 / 0.017 | 12.5 / 11.4 | 0.115 / 0.003 |
| | Q2 | 0.008 / 0.003 | 0.022 / 0.019 | 1.8 / 0.97 | 0.097 / 0.002 |
| | Q3 | 0.006 / 0.001 | 0.006 / 0.001 | 19.5 / 19.2 | 0.078 / 0.011 |
| | Q4 | 0.293 / 0.291 | 0.032 / 0.027 | 18.3 / 17.9 | 0.360 / 0.255 |
| | Q5 | 0.636 / 0.599 | 0.071 / 0.064 | 199.5 / 197.5 | 0.408 / 0.281 |
| 24 months (3.4M) | Q1 | 0.008 / 0.000 | 0.216 / 0.054 | 16.9 / 15.7 | 0.111 / 0.002 |
| | Q2 | 0.006 / 0.001 | 0.067 / 0.058 | 2.2 / 1.35 | 0.094 / 0.002 |
| | Q3 | 0.006 / 0.001 | 0.006 / 0.001 | 19.6 / 19.6 | 0.080 / 0.010 |
| | Q4 | 0.330 / 0.327 | 0.098 / 0.093 | **failed** (reservation) | 1.172 / 1.058 |
| | Q5 | 2.393 / 2.386 | 0.163 / 0.152 | **failed** (reservation) | 1.366 / 1.351 |

**Preparation** (seconds; peak RSS of the preparing process):

| window | SQL direct | SQL prepared (stage + dims + geocode + transactions) | federated | materialize (extract / derive / checks / contract rules / write) |
|---|---|---|---|---|
| 1 month | 0.7 | 1.3 | derivation **fails** (fetch timeout, 39 s); fallback extract + eager derive 4.9 | **13.3** (1.1 / 3.8 / 2.7 / 4.5 / 1.2), 4.6 GB |
| 6 months | 0.7 | 4.4 | **fails** (fetch timeout, 155 s); fallback 17.7 | **68.5** (3.9 / 13.8 / 16.3 / 26.4 / 8.1), 11.1 GB |
| 24 months | 0.7 | 12.9 | **fails** (`retained-bytes` reservation, 137 s); fallback 59.9 | **276.6** (11.4 / 48.5 / 68.9 / 113.1 / 34.7), 26.0 GB |

With the default limits, the federated derivation failed on a query-source
limit after 8 s (1 month). With the W query limits it failed as above.

**Peak memory:**
* Query clients use 1.1–1.2 GB (the JVM itself), except:
  * federated Q3–Q5: 3.7–10.1 GB;
  * graph Q4/Q5 at 24 months: 7.6–7.9 GB.
* PostgreSQL server memory was not measured (shared buffers as configured).

**Break-even reuse k** (preparation + cold + (k−1) × warm, more-prepared
execution no costlier):

| | Q1 | Q2 | Q3 | Q4 | Q5 | mixed (Q1–Q5 × k) |
|---|---|---|---|---|---|---|
| graph vs federated (1 / 6 / 24 months) | 2 / 5 / 14 | 12 / 52 / 161 | 1 / 3 / 12 | 4 / 3 / federated fails | 2 / 1 / federated fails | 1 / 1 / federated fails |
| graph vs SQL direct | never | never / 224,979 / never | never | never / 1,873 / never | 70 / 214 / 267 | 88 / 200 / 948 |
| SQL prepared vs SQL direct | never | never | 3,348 / 60,717 / 178,828 | 225 / 14 / 53 | 3 / 7 / 6 | 3 / 5 / 6 |
| graph vs SQL prepared | 4,411 / 4,354 / 5,122 | 3,478 / 3,799 / 4,729 | never | never | never | never |

**Complete model-input costs, 24-month window** (seconds, this laptop):

| step | semantic layer | SQL baseline |
|---|---|---|
| preparation | 276.6 (extract 11, derive 49, checks 69, contract rules 113, write 35) | 12.9 (+ its 7 DQ queries 1.6, CI timings) |
| features (119 / 29 columns) | 52.0 (`features-col`) | 153.8 (`features.py`, CI timings) |
| relational package | 47.3 export + 11.8 Parquet | 4.5 |
| GBM, 1,000 labels (semantic, 63 features) | load 1.7, train 1.1, predict 0.05 | — |
| Kumo-Tabular inference (44,233 rows, 63 features) | 478 per seed (`la_tab.log`) | — |
| Kumo-Relational inference (44,233 rows, graph) | 2,447, of which context 67 (`la_rel_graph.log`) | — |

* **Kumo-Tabular vs Kumo-Relational:** 478 s vs 2,447 s of inference,
  **5.1×**.
  * End to end: 277 + 52 + 478 = 807 s against 277 + 47 + 12 + 2,447 =
    2,783 s, **3.4×**.
  * The paper's "about 20 times cheaper" came from the uplift experiment's
    estimate (MK), not these runs, and is withdrawn.

**Reading.**
* **Hand-written SQL on PostgreSQL is the fastest execution for every
  isolated question here, and the cheapest preparation.** Its preparation
  takes 12.9 s against materialization's 277 s (21×) at 24 months.
  * The layer's preparation buys checks (69 s, 14 expectations), generic
    rule evaluation over 3.4M transactions (113 s, where SQL runs one
    set-based statement) and declared derivations (49 s).
  * Against SQL, the graph never repays its preparation for point lookups,
    checks or MCC counts. It repays after 70–267 reuses only for the
    aggregate that needs place resolution per row (Q5, vs SQL direct), and
    never against SQL's own prepared tables.
* **Federated Datalog is the slowest execution.** It takes 0.6–200 s
  against milliseconds in SQL:
  * the check takes 19.6 s;
  * the per-place aggregate takes 197 s at 6 months and fails at 24;
  * its derivation never completed.
  * The direct path is therefore not a serving path at this scale. It
    answers small checks and lookups when no copy may be made, at a price.
* **Materialization vs federated:** the graph repays after 1–14 questions
  of every kind except the batch (12–161), and is the only one of the two
  that answers the 24-month aggregates.
* **The industrial boundary is about guarantees, not speed.** Materialize
  for anything asked more than a handful of times or over long windows. A
  team with a hand-written SQL pipeline gets faster answers. What the layer
  adds over that pipeline is the inventory of `sec:change` (checks, time
  semantics, consumer scope), not latency.

## S6b: Zero-label fraud detection with Kumo-Anomaly, raw vs semantic-layer card series (pre-registered 2026-11-13, before running)

Why: the zero-label branch for transaction fraud. The plan's per-card design
is capped: Kumo-Anomaly takes ~45 s per series, and E8's holdout sample
spans 3,971 active cards, so scoring all of them would take ~2 days. That
cost is itself recorded for the tree.

* **Cards:** all **103** cards with a holdout fraud + **103** random cards
  active in the holdout without fraud (seed 0): 206 cards.
* **Series:** one row per card per day, 2018-01-01 … 2019-12-31 (730 days):
  * **raw** (transaction log only): number of transactions, total and max
    amount, distinct merchants, online count, error count;
  * **semantic layer:** raw + distinct locations, max km from home,
    foreign-transaction share, max amount vs merchant norm (from E3's
    features, aggregated per card-day).
* **Score:** a transaction gets its card-day score. Evaluated on the
  holdout transactions (2019-07-01 … 2019-12-31) of the 206 cards; metric
  **PR-AUC**. The sample over-represents fraud cards, so values are only
  comparable between detectors on these rows, not with E8's.
* **Detectors:**
  1. **Kumo-Anomaly**, raw series; 2. **Kumo-Anomaly**, semantic-layer series
     (Kumo-TS `ad45947`, default checkpoint, SCS, `nsample = 15`, score =
     per-row MAE);
  3. **Isolation Forest** (zero labels, 200 trees, seed 0) on the same
     card-day series, raw and semantic (fitted per card, as Kumo-Anomaly);
  4. reference, not zero-label: E3's full-label GBM scores on the same
     transactions (raw = event tier, semantic = +behavior tier).
* **Rules:** Kumo-Anomaly vs Isolation Forest with the same inputs, and
  semantic vs raw for each detector: better / worse if PR-AUC differs by >
  0.05 and the paired bootstrap interval over cards (1,000) excludes 0;
  within ± 0.02 on par; else inconclusive.
* **Planned scripts:** `scripts/s6b_series.py`, `s6b_kumo_anomaly.py`,
  `s6b_eval.py`; results in `out/sel/s6b.json`.

## V1: v2 semantic layer reproduces v1 (2026-11-16, engineering validation, not pre-registered)

The v2 layer (`docs/V2_IMPLEMENTATION.md`): sources in PostgreSQL (card
registry, processor log) and EDN Lines exports (CRM, MCC, Census) through
datalevin-federation; L2 rules and derivations; L3 expectations; the
`:graph/v1` contract materialized with the v1 bulk writer.

* **Smoke** (first 200,000 log rows; 27,154 txns in 2018–2019): graph
  identical fact by fact (354,197 facts); `features-col` byte-identical (123
  files); all 9 v1 DQ findings reproduced; federated and eager derivations
  give identical dimensions (42,404 facts).
* **Full 2018–2019** (24,386,900 log rows in PostgreSQL; window in SQL):
  graph identical to v1 bulk on the same Datalevin master (30,973,449 facts,
  47 attributes); `features-col` 3,445,553 × 119 byte-identical (123 files).
* So every E-series result computed from the v1 graph holds for v2 without
  rerunning: the inputs are identical.

## V5: direct (federated) answers equal the materialized graph (pre-registered 2026-11-16, before running)

* **Question:** do the L2 rules, executed directly on the live sources, give
  the same answers as the materialized graph at full scale?
* **Sample:** 5,000 transactions drawn uniformly (seed 0) from the 3,445,553
  in the window; queried in id-range batches of ≤1,000 ids, as in the smoke
  check; plus all 2,000 customer homes.
* **Compared** (direct vs `out/v2/full/graph-v1`): location, customer,
  merchant, MCC, channel, errors per transaction; home place per customer.
* **Rule:** identical sets; any difference is a failure to explain.
* Smoke already passed the same comparison for all 27,154 transactions
  (step 3, 11 of 11 equal).

**Deviation (logged before the full run):** the pre-registered batching (≤1,000
ids per query) is not feasible at full scale. A 1,000-id collection binding
reserves 43 GB on the native side. So each sampled transaction is queried by
itself, with the same rules and the same seed-0 sample. A first run used the
first 50 ids; the full 5,000 is running (`dev/v2/check_v5.clj 5000`).

**Results, first 50 of the sample (2026-11-16; 230 s):** all equal.

| compared | materialized | direct | |
|---|---|---|---|
| transaction → location | 42 | 42 | equal |
| → customer, merchant, MCC, channel | 50 each | 50 each | equal |
| → errors | 2 | 2 | equal |
| customer → home (all 2,000) | 2,000 | 2,000 | equal |

Direct time per transaction (50 ids): location 1.3 s, merchant 0.6 s,
customer 0.4 s, MCC / channel / errors 0.2 s each; homes 80.6 s for 2,000 in
20 batches.

**Results, full pre-registered sample of 5,000 (2026-11-16; 3.9 h,
`out/v2/logs/check-v5-5000.log`): all equal. Decision: V5 holds.**

| compared | materialized | direct | |
|---|---|---|---|
| transaction → location | 4,408 | 4,408 | equal |
| → customer, merchant, MCC, channel | 5,000 each | 5,000 each | equal |
| → errors | 72 | 72 | equal |
| customer → home (all 2,000) | 2,000 | 2,000 | equal |

Direct time per transaction: location 1.30 s, merchant 0.56 s, customer
0.36 s, MCC / channel / errors 0.19–0.20 s; homes 82 s for 2,000.

## V7: time to first answer, direct vs materialize-then-query (pre-registered 2026-11-16, before running)

> **Superseded by W (2026-11-18).** Q4 here compares 24.4M source rows
> with the 3.4M-row window, and the graph's warm times include
> Datalevin's result cache. W repeats the comparison on identical windows
> with SQL baselines and the cache off.

* **Question:** when is querying the sources in place worth it?
* **Questions asked** (full bank):
  * Q1 lookup: the customer, home place and transaction place of one
    transaction (by id);
  * Q2 batch: the place of 1,000 consecutive transactions;
  * Q3 check: registry users with no CRM record (the bridge expectation);
  * Q4 aggregate: transactions per MCC over the whole log (no time filter,
    which pushes down).
* **Measured:** direct latency, first (cold JVM and sources) and median of
  5 warm runs; vs the materialized path: `materialize-derive` wall time
  (1,391 s, V1) plus the query on the graph; and v1 bulk (884 s).
* **Report only** (no decision rule): break-even number of questions.

**Results (2026-11-16, full bank, `dev/v2/check_v7.clj`; first run, then median of 5 warm runs):**

| question | direct, first | direct, warm | graph, warm |
|---|---|---|---|
| Q1 one transaction, composed as one query | fails: 52.8 GB `retained-bytes` reservation | | < 0.01 s (0.08 s first) |
| Q1b the same, one direct query per rule | 17.5 s | 17.4 s | |
| Q2 places of 1,000 consecutive txns | 16.4 s | 16.5 s | < 0.01 s |
| Q3 registry users without a CRM record | 0.39 s | 0.36 s | (an expectation, evaluated at materialization) |
| Q4 transactions per MCC, whole log (24.4M rows, SQL) | 8.9 s | 8.8 s | < 0.01 s (window only; 1.1 s first) |

Materialized path: `materialize-derive` 1,391 s (V1), then queries in
milliseconds; v1 bulk 884 s.

**Reading:**
* **Direct wins for checks and aggregates the source executes:** Q3 in
  0.4 s and Q4 over 24.4M rows in 8.8 s, against 5 minutes to materialize.
  Expectations and monitoring belong on the live sources.
* **Lookups through the place rules are slow at full scale:** 17 s for one
  transaction (Q1b) and 16 s per 1,000 consecutive ones (Q2), against
  1.3 s per transaction for the location rule in V5's sample. The planner
  drives the join from the 21k native spellings (≈75 binding batches into
  SQL per lookup, `dev/v2/probe_point.clj`); a composed query with two such
  joins exceeds the reservation limit. Upstream.
* **Break-even:** materializing costs as much as ~17 direct Q1b lookups;
  resolving all 3.4M transactions directly at Q2's rate would take ~16 h vs
  5 min (303 s, profiled below). Row-level model inputs are a materialization job; lookups, checks
  and aggregates can stay direct.
* **Timing correction (profiled rerun, 2026-11-17, machine otherwise idle
  except V5):** `materialize-derive` takes **303 s**, not 1,391 s: read 15 s,
  derivations 53 s, expectations 68 s (spelling coverage 36 s, home-and-outlet
  32 s), contract rules 123 s, graph write 33 s; peak 20.9 GB. The 1,391 s
  run wrote the graph in 171 s (vs 33 s) during a period when the v1 load
  also read its CSV ~10× slower than E11: the machine was contended. The
  1,391 s and 884 s figures above are not comparable timings. Re-timed
  under the same conditions, the v1 bulk load takes **134 s** (CSV read and
  resolve 100 s, write 31 s; E12 measured 133 s): v2 costs 2.3× v1 for
  declared rules, 14 expectations and SQL-side scoping.
* The V5 (1.3 s) vs Q1b (17 s) gap for the same location rule is not yet
  explained (different ids; Q1b's is a foreign spelling).

## V6: label leakage blocked by construction (pre-registered 2026-11-16, before running)

* **Question:** do the declared label semantics stop leakage without
  per-consumer guards?
* **Tests:**
  1. a feature whose path reads `:transaction/fraud?` is rejected (v1
     validator, label role from the contract);
  2. a label-rate feature with `:delay-sec` below the label's `:known-at`
     lag (30 days, declared on `:txn/fraud?`) is rejected; the shipped
     30-day features are accepted (requires carrying `:known-at` from the
     semantics into the consumer model: new);
  3. the shipped `features.edn` computes byte-identical outputs (V1).
* **Rule:** all three hold.

**Execution (2026-11-16, smoke graph; `dev/v2/check_v6.clj`):** the
`:graph/v1` contract now writes `consumer-model.edn` beside the graph, with
each attribute's role and `:known-at` taken from the source attribute's
semantics; `features/validate!` rejects label rates shorter than the label's
declared lag.

| case | result |
|---|---|
| label role and `:known-at {:after :txn/time :lag-days 30}` carried to `:transaction/fraud?` | pass |
| shipped `features.edn` (30-day label rates) accepted | pass |
| a path reading `:transaction/fraud?` rejected | pass |
| a 1-day label rate rejected ("shorter than the label's :known-at lag") | pass |
| control: the v1 model (no `:known-at`) accepts the 1-day rate | as expected: the gap v2 closes |
| `features-col` validated against the consumer model: byte-identical to v1 (123 files) | pass |

**Decision: V6 holds.** The label's availability is declared once, on the
source attribute, and every consumer of the contract inherits the guard.

## N10-GBM: which resolution step matters? GBM ladder (pre-registered 2026-11-16, before running)

* **Question (E13 follow-up):** of the gain from the semantic layer, how much
  comes from the location *entity* (structure) vs its normalized *values*
  vs the customer's home link?
* **Rungs** within E5's best set (46 = event + graph-entity + behavior), by
  each feature's transitive graph dependencies (computed from
  `features.edn`):
  * **R0, raw keys** (36): what the raw log's keys give (transaction, card,
    customer via `User`, merchant name, MCC code): no `:transaction/location`,
    no `:location/*`, no `:customer/home*`;
  * **R1, + location entity** (38): + `cust-location-visits`,
    `location-distinct-customers` (key only);
  * **R2, + location values** (43): + `is-foreign`, `cust-prev-lat`,
    `cust-prev-lon`, `km-from-prev`, `kmh-from-prev`;
  * **R3, + home link** (46): + `distance-from-home-km`, `at-home-zip`,
    `in-home-state` (= E5 best).
  * Reference: event tier alone (15).
* **Data:** `features-col` of the v2 full graph (byte-identical to v1, V1).
  Split and trainer exactly E12 P1 (`train_composite.py` settings: train <
  2019-04-01, valid Apr–Jun for early stopping, test Jul–Dec 2019);
  **seeds 0, 1, 2**.
* **Metric:** test AP (primary), P@R=0.9.
* **Rule (E12's margin):** a step adds signal if its mean AP gain over 3
  seeds is ≥ 0.01 and positive for every seed; < 0.01 is no effect. Report
  each step's share of the R0 → R3 gain.
* **Expectation stated in advance:** E5 found cross-customer hubs carry
  0.88 → 0.97; most of that is `location-distinct-customers`, so R1 should
  carry most of the gain.
* **Script:** `scripts/n10_gbm_ladder.py`; results `out/v2/full/n10_gbm.json`.

**Execution (2026-11-16):** `features-col` of the v2 full graph; train
2,147,016 / valid 429,456 / test 869,081 (820 frauds), as E3. 15 fits,
11–30 s each.

**Results** (test AP, seeds 0/1/2):

| rung | # | mean AP | per seed | mean P@R=0.9 |
|---|---|---|---|---|
| event tier (reference) | 15 | 0.650 | 0.680, 0.633, 0.636 | 0.313 |
| R0 raw keys | 36 | 0.336 | 0.341, 0.341, 0.325 | 0.018 |
| R1 + location entity | 38 | 0.760 | 0.791, 0.694, 0.796 | 0.714 |
| R2 + location values | 43 | 0.961 | 0.969, 0.945, 0.968 | 0.915 |
| R3 + home link (E5 best) | 46 | 0.961 | 0.968, 0.945, 0.971 | 0.918 |

| step | mean AP gain | per seed | share of R0 → R3 | verdict (rule) |
|---|---|---|---|---|
| R0 → R1 (location entity) | +0.425 | +0.450, +0.353, +0.470 | 68% | adds signal |
| R1 → R2 (location values) | +0.201 | +0.178, +0.251, +0.173 | 32% | adds signal |
| R2 → R3 (home link) | +0.001 | −0.001, +0.000, +0.003 | 0% | no effect |

**Reading:**
* **The location entity carries most of the gain (68%),** as stated in
  advance. Structure first: a place key shared by customers, before any of
  its values. Its normalized values (country, coordinates: foreign flag,
  distance and speed from the previous transaction) add the rest (32%).
  The customer's home link adds nothing measurable on top.
* **R3 seed 0 reproduces E12's base** (0.9678 vs 0.968).
* **Seed spread is material:** seed 1 sits 0.02–0.10 below the others on
  every rung with location features; HGB's random binning subsample at 2.1M
  rows. Single-seed results in E3–E12 carry this spread.
* **Finding about E3's baseline:** R0 scores below the 15-feature event tier
  because the event tier includes `is-foreign`, which reads
  `:location/country`, a value the semantic layer derives (the raw log has a
  country in the state column abroad). E3's "flat log" baseline therefore
  already used one semantic-layer value. An analyst could compute it from the
  raw state column, but it is not purely raw. Logged as C15.

## CI: uncertainty for every comparison in the paper (pre-registered 2026-11-17, before running)

* **Why (internal review, 2026-11-17):** the holdout has 820 frauds, and
  several paper claims rest on gaps of 0.02–0.08 (relational graph vs raw
  0.864 vs 0.884; tabular semantic vs relational graph +0.065 to +0.085; F2
  effects; one-seed F2-FM). No number in the paper has an interval.
* **Inputs, no new model fits except one:**
  * FM and 1,000-label GBM predictions already saved in `out/sel/la/`
    (`kumorel_*`, `kumotab_*`, `gbm_*_b1.csv`, F2-FM variants) on E8's 44,233
    rows with their weights;
  * full-label GBMs (LA tiers, E5 ablations, N10 rungs, F2-GBM variants):
    `la_gbm.py` and `f2_gbm.py` save scores only. Add `--save-preds` to write
    holdout predictions per seed, re-fit, and **assert each test AP equals
    `gbm_full.json` / `f2_gbm.json` to 1e-9** before any interval is
    computed. If a fit is not reproducible, stop and log a correction.
* **Method:** paired, class-stratified bootstrap over holdout rows: 2,000
  resamples, frauds and legitimate rows resampled separately, weights
  carried with their rows, `numpy.random.default_rng(0)`. The same resample
  indices are applied to every model in a comparison and to every seed;
  multi-seed numbers are the seed mean within each resample. Report the
  percentile 95% interval for each number and for each paired difference.
  Seed range is reported separately (bootstrap = test-sample variance; seeds
  = model variance).
* **Comparisons (exactly those the paper states):** Table 3 pairs (tabular
  semantic vs event features; relational graph vs raw; raw vs raw-noloc;
  tabular semantic vs relational graph and vs raw; each FM vs GBM at equal
  labels; GBM semantic vs event features); Table 2 adjacent rows and the
  cross-customer ablation; F2-GBM and F2-FM main effects and interaction.
* **Rule:** the paper keeps a directional claim ("better", "beats",
  "falls") only if the existing pre-registered margin rule holds **and** the
  paired 95% interval excludes 0. A claim whose interval includes 0 is
  reworded to "on par" or "inconclusive", whatever its earlier verdict. No
  margin or rule from earlier entries is changed.
* **Paper:** intervals in Tables 2–4 (or a footnote per table if space is
  short); every changed verdict listed in the corrections log.
* **Scripts:** `scripts/ci_bootstrap.py`; output `out/sel/ci/ci.json`.
  Cost: minutes for the bootstrap, ~1 h for the full-label re-fits.

## DFS: is the gain the semantic layer or just relational aggregation? (pre-registered 2026-11-17, before running)

* **Why (internal review, 2026-11-17):** the paper credits the layer with
  GBM 0.31 → 0.82 (1,000 labels) and 0.65 → 0.96 (all labels), but the
  baseline is event features. A reviewer will ask what an automated feature
  engineer reaches on the raw tables. Deep Feature Synthesis (DFS, cited) is
  the standard answer; 4DBInfer uses it as a baseline.
* **Tool:** `featuretools` (pinned version recorded at install), in a new
  venv `.venv-dfs`; `max_depth=2`; aggregation primitives `count, sum, mean,
  max, min, std, num_unique, mode`; transform primitives `hour, weekday,
  day`; nothing else tuned.
* **Entity sets (three variants):**
  1. **DFS-raw:** the three TabFormer files as released, with only what the
     FM's raw variant uses to load them (row keys, a single card key, parsed
     timestamps and amounts, the same PII/PCI exclusions). Relationships:
     transaction → card, card → customer (by the registry's user id =
     export position, the same bridge the raw FM variant uses). Merchant
     name, city, state and ZIP stay categorical columns of transactions.
  2. **DFS-raw+normalize:** as 1, plus `normalize_dataframe` on merchant name
     and on the raw (city, state, ZIP) tuple, i.e. what an analyst using the
     tool would do with no semantic layer: merchant and raw-location tables.
  3. **DFS-layer:** the consumer contract's graph exported as tables
     (transaction, card, customer, merchant, place with its normalized
     values).
* **Time:** cutoff time = transaction time − 1 s (timestamps have minute
  resolution, so strictly earlier). `is_fraud` is not in any entity set;
  no label-rate features (the layer's 30-day rates are also excluded from
  the comparison set below, so neither side uses labels).
* **Rows (cost control):** DFS on 3.4M cutoffs at depth 2 is not affordable.
  Training = all training-period frauds + a 5% seed-0 sample of training
  legitimate rows, re-weighted; early stopping and test as LA (Apr–May
  2019; E8's 44,233 holdout rows, re-weighted). **The layer's features are
  re-fit on the same sampled rows** (E5's best set R3 minus the label rates)
  so the comparison is row-for-row. GBM = LA trainer, seeds 0, 1, 2.
* **Budget:** if DFS feature computation for one variant exceeds 12 h, stop,
  report the wall time as a result, and run the remaining variants on a
  pre-drawn 50% subsample of the same rows.
* **Comparisons and rules** (difference of seed means; a verdict must hold
  on all 3 seeds and its paired bootstrap interval, as in CI, must exclude 0):
  1. layer vs DFS-raw;
  2. layer vs DFS-raw+normalize;
  3. DFS-layer vs DFS-raw+normalize (does the resolved graph help an
     automated feature engineer?);
  4. layer vs DFS-layer.
  > 0.05 better/worse, ≤ 0.02 on par, else inconclusive.
* **What each outcome means for the paper (stated now):**
  * layer ≫ DFS-raw+normalize: the layer's entities and causal windows add
    signal beyond what generic aggregation finds.
  * layer ≈ DFS-raw+normalize: the predictive gain comes from relational
    aggregation over a location grouping that a tool can build on TabFormer
    (consistent with F2's raw-tuple control); the paper then claims the
    layer's value as explicitness, checks and reuse, not accuracy, and says
    so in §5.
  * DFS-layer > DFS-raw+normalize: the resolved graph helps even a generic
    tool.
* **Also reported:** feature count, DFS wall time and peak memory per
  variant, and lines of code. Effort comparison: non-comment lines of v1's
  location-key, bridge and transform code (file list fixed in the script
  header before counting) vs the 380 lines of EDN.
* **Scripts:** `scripts/dfs_entitysets.py`, `scripts/dfs_gbm.py`; output
  `out/sel/dfs/`.
* **Implementation notes and deviations (recorded 2026-11-30, after a
  300-row timing pilot per variant and before any GBM fit on DFS features):**
  * featuretools 1.31.0, woodwork 0.31.0, pandas 2.2.3, Python 3.13
    (`out/sel/dfs/requirements.txt`).
  * **Rows:** training = all 3,065 training-period frauds + 5% seed-0 legit
    (107,198); **early stopping is sampled the same way** (478 frauds + 5%
    legit of Apr–May 2019 = 14,807 rows; the plan said "as LA", which uses
    all Apr–May rows; sampled for cost, same rule as training); test = E8's
    44,233 rows. Legit rows weigh 20 in fit, early stopping and test.
    169,303 rows, `out/sel/dfs/rows.parquet`.
  * **Cutoffs:** featuretools treats a target row whose time is after its
    cutoff as absent, so at cutoff t − 1 s every feature of the transaction
    came out null (found in the pilot). Fix, same feature definitions: the
    transaction's own identity and transform features (they read no other
    row) at cutoff t; every other DFS feature is a direct feature of a
    parent feature g, computed as g on the parent's row at cutoff t − 1 s.
    Checked on the 300 pilot rows of DFS-raw against a hand computation
    over strictly earlier transactions of the same card (count, mean, std,
    distinct merchants, card and customer attributes): 0 mismatches. No
    `approximate`.
  * **DFS-raw** has no transaction → customer edge (the plan's relationship
    list; the S1b raw FM had one), so at depth 2 customer-level history is
    out of reach; the same holds for DFS-layer (transaction → card →
    customer). DFS-raw+normalize keys the raw tuple as written, nulls as
    empty strings. **DFS-layer** also includes the contract's MCC table and
    the merchant–category bridge (both part of the graph), and the
    customer's home place edge.
  * Feature counts at depth 2: raw 52, raw+normalize 83, layer 151.
  * **GBM encoding** (`dfs_gbm.py`): numeric and boolean columns as is;
    categorical columns with ≤ 250 distinct training values as HGB
    categoricals, otherwise integer codes by first appearance in time
    (unseen = missing). Same LA trainer settings as `la_gbm.py` part 2,
    with sample weights.
  * Row-sharded runs (independent rows), 7 processes in parallel.
* **Results (2026-11-30; `out/sel/dfs/dfs_gbm.json`, `scripts/dfs_gbm.py`):**
  test = E8's 44,233 rows re-weighted; PR-AUC; 95% customer-block paired
  intervals (2,000 resamples).

  | features | # | PR-AUC | DFS CPU time | peak memory / process |
  |---|---|---|---|---|
  | layer (E5's R3, no label rates) | 46 | 0.975 | – | – |
  | DFS-raw | 52 | 0.711 | 2.7 h | 11.7 GB |
  | DFS-raw+normalize | 83 | 0.811 | 5.3 h | 7.6 GB |
  | DFS-layer | 151 | 0.803 | 12.1 h | 5.3 GB |

  | comparison | difference | interval | verdict |
  |---|---|---|---|
  | 1 layer − DFS-raw | +0.265 | −0.003 to +0.491 | inconclusive (interval includes 0) |
  | 2 layer − DFS-raw+normalize | +0.165 | +0.055 to +0.292 | **better** |
  | 3 DFS-layer − DFS-raw+normalize | −0.008 | −0.021 to +0.009 | **on par** |
  | 4 layer − DFS-layer | +0.172 | +0.057 to +0.304 | **better** |

  * **Seeds are identical.** Below 200,000 training rows HGB does not
    subsample for binning, and with an explicit validation set it has no
    other randomness, so seeds 0–2 give one model. The full-label runs on
    2.15M rows did vary by seed. The rule's "all three seeds" holds
    trivially; the intervals carry the uncertainty.
  * **Early stopping** stopped DFS-raw+normalize and DFS-layer after 31
    trees (the weighted validation loss spikes in the first iterations).
    Sensitivity, not pre-registered: without early stopping, test PR-AUC
    at 50/100/200/300 trees is layer 0.931/0.957/0.971/0.975, DFS-raw
    0.674/0.680/0.690/0.692, DFS-raw+normalize 0.819/0.814/0.800/0.796,
    DFS-layer 0.809/0.785/0.749/0.750. The verdicts do not depend on it.
    (DFS-raw+normalize scores validation AP 0.977 with test AP 0.80: its
    aggregates fit the training regime but transfer worse to Jul–Dec.)
  * **Reading (as stated in advance):** layer ≫ DFS-raw+normalize, so the
    layer's declared entities and causal windows add signal beyond what
    generic aggregation finds on the same rows. DFS-layer ≈ DFS-raw+
    normalize: the resolved graph does not help a generic tool at depth 2
    (on TabFormer the raw tuple already groups like the place; F2).
    The gap is what the declared features compute and DFS does not:
    customer-level windows (DFS at depth 2 reaches the customer only
    through the card), cross-customer counts at a place (distinct
    customers), short time windows, and values such as distance and speed
    from the previous transaction.

## SV: does resolution matter when spellings vary? (pre-registered 2026-11-17, before running)

* **Why (internal review, 2026-11-17):** F2's raw-tuple control showed that
  on TabFormer grouping by raw (city, state, ZIP) strings gives exactly the
  same structure features as resolved places: each raw tuple in the log maps
  to one place. So the benchmark does not exercise resolution, which is the
  paper's central claim. This is a controlled sensitivity study with
  **injected** variation, reported as such and separately from the native
  defects of Table 1.
* **Perturbation (processor log only; CRM, registry, labels, times and
  amounts untouched):** a copy of `bank.transactions` in schema `bank_sv`.
  For rate p, each transaction row with a location is perturbed
  independently with probability p (`numpy.random.default_rng(0)`), taking
  one type uniformly among those that apply:
  1. ZIP format: `91750.0` → `91750`, or → ZIP+4 `91750-dddd` (random
     suffix);
  2. city case and whitespace: upper, title, or a doubled internal or
     trailing space;
  3. city word abbreviation from a fixed list (Saint/St, Fort/Ft,
     Mount/Mt, North/N, South/S, East/E, West/W);
  4. state code ↔ full name for US states (`CA` ↔ `California`, USPS
     table);
  5. abroad: country name case (`Italy` → `ITALY`).
  Rates: **p = 0 (control), 0.1, 0.3**. These are a sensitivity range, not
  measured client rates. Ground truth: every perturbed row keeps its
  original place.
* **Layer normalization, fixed before the perturbed data are generated
  (commit hash recorded here before generation):** generic rules only, the
  kind a semantic model would carry for any US address source: case and
  whitespace folding; ZIP = first 5 digits after stripping `.0` and `-dddd`;
  USPS state names → codes; the abbreviation list above expanded through
  USPS Publication 28's word table. The normalizer never sees the
  perturbation mapping. New spellings fail `:dq/spelling-coverage`, and the
  derivation is refreshed, as the paper describes.
* **Measures:**
  1. **Resolution quality:** share of perturbed rows whose spelling resolves
     to their ground-truth place; places split or merged. Reported as is.
  2. **GBM, full labels, LA protocol, seeds 0–2,** on F2's variants per p:
     D (layer structure + layer values) and D-raw (structure grouped by the
     raw tuple as written, values from the raw strings by the fixed naive
     parser: `is-foreign` = state not a 2-letter USPS code; coordinates by
     exact ZIP lookup, else missing). Also B and B-raw (structure only), so
     a values effect is not mistaken for a resolution effect.
* **Rules** (mean of seeds, same sign on all seeds, paired bootstrap
  interval excludes 0, as in CI):
  * **H1, resolution matters under variation:** at p = 0.3, D − D-raw
    ≥ 0.05 and B − B-raw ≥ 0.05.
  * **H2, the layer absorbs the variation:** D at p = 0.3 within 0.02 of D
    at p = 0.
  * **Control:** at p = 0, D = D-raw-structure as in F2 (B = B-raw exactly);
    if not, stop: the pipeline changed.
  * If D − D-raw < 0.02 at p = 0.3, the paper says boosting on TabFormer is
    robust to this variation and drops the claim that resolution changes
    accuracy there.
  * The naive parser in D-raw is weak by design for type 4; the result is
    also reported without type-4 rows (p restricted to types 1–3, 5) so
    the gap is not carried by one perturbation.
* **Optional (P1, if the machine is free):** Kumo-Relational open weights,
  seed 0, raw vs graph at p = 0.3 on E8's rows (about 1 h each), with N10-FM's
  rules.
* **Scripts:** `scripts/sv_perturb.py` (writes `bank_sv`, ground truth),
  `dev/v2/sv_build.clj`, `scripts/sv_gbm.py`; output `out/sel/sv/`.
* **Fixed before generating perturbed data (2026-11-30, 11:05 PT):**
  * Normalizer: `src/semantic_layer/v2/plugins/fraud.clj`, sha256
    `5d09ecf45f6947a87913c6de9e3d10af9dccba7572df8bac6692ee521e97a2a0`
    (uncommitted; hash instead of a commit). Rules as planned: case and
    whitespace folding of city and country; ZIP = leading digits after
    stripping `-dddd`; USPS state codes in any case, and state names →
    codes **only when the row carries a ZIP** (without one, "Georgia" is
    the country the log writes abroad; found while writing the rules,
    before any perturbed data); city words St/Ft/Mt/Mtn/N/S/E/W/NE/NW/SE/
    SW/Pt → Publication 28 full words. A place's display city and an abroad
    country's display spelling are the most frequent raw spelling in the
    window (ties to the smaller string).
  * Profile that bounds what can move: every US row of the window has a
    ZIP and is keyed by ZIP5 (2,989,550 rows); 25,458 abroad rows are keyed
    by country | city; 430,545 rows are ONLINE. So types 2–3 change keys
    only abroad, and on US rows only display attributes.
  * Generation (`scripts/sv_perturb.py`): window rows (2018–2019, the rows
    the materializer reads) in `txn_id` order; one `default_rng(0)` stream
    of uniforms shared by both rates, so the p = 0.1 rows are a subset of
    the p = 0.3 rows, with the same type for a given row. Type 2 picks
    among its variants that change the string; type 3 abbreviates the first
    listed word in the city; type 4 writes the USPS name in title case.
  * Builds: `sv00` (unperturbed `bank_ci_full` through the new normalizer;
    the control: its features must equal ci-full's, else stop), `sv10`,
    `sv30` (copies `bank_sv10`, `bank_sv30`), each `materialize-derive`
    then `dev/ci/v2_outputs.sh`. Resolution quality compares each build's
    transaction → place with `sv00`'s.
  * **Control passed (12:00 PT):** `sv00` (the new normalizer on the
    unperturbed bank) is byte-identical to ci-full: all 118 feature
    columns, ids, times, labels and the package tables.
    The build ran after N7's generic engine changes (bulk-writer chunking,
    materializer, eager arithmetic, scaffold; all saved by 09:30), so it
    also re-verifies fraud at full scale under those changes.
  * **Naive parser, interpreted before any fit:** "exact ZIP lookup" = the
    written ZIP read as a number (`91750.0` → `91750`) and looked up in the
    Census file without the layer's nearest-ZIP fallback; a ZIP+4 string
    does not parse and is missing. Previous-location, distance and speed
    features from those coordinates with the engine's semantics. The
    reimplementation, fed the layer's coordinates, countries and places,
    reproduces the engine's 7 location columns of `sv00` exactly (first
    attempt read same-minute rows in the lag and was fixed to the engine's
    strictly-earlier block).
  * **Without type 4:** D-raw and B-raw are also computed with the type-4
    rows reverted; D for that comparison is the full p = 0.3 build
    (type 4 included), which can only favor the raw side.
* **Results (2026-11-30; `out/sel/sv/sv_gbm.json`, `scripts/sv_gbm.py`,
  builds `out/ci/sv{00,10,30}`):**
  * **Resolution quality:** at p = 0.1, 301,481 of 301,482 perturbed rows
    resolve to their p = 0 place; at p = 0.3, 905,228 of 905,229 (the miss is
    one type-5 row each). No place split or merged; 19,277 transaction
    places at every rate, against 101,651 (p = 0.1) and 214,337 (p = 0.3)
    distinct raw tuples. Every expectation passed; no new spelling was left
    uncovered. All 118 feature columns of `sv10` and `sv30` that the
    structure and value features read are those of `sv00`: D and B are the
    same models at every rate. Materialization time grows with distinct
    spellings: 416 s (p = 0), 1,381 s (0.1), 3,195 s (0.3).
  * **GBM** (full labels, LA split, seeds 0–2, full holdout; mean, per seed):

    | p | D | D-raw | B | B-raw | D-raw no type 4 | B-raw no type 4 |
    |---|---|---|---|---|---|---|
    | 0 | 0.962 | 0.960 | 0.757 | 0.757 | – | – |
    | 0.1 | 0.962 | 0.904 | 0.757 | 0.849 | 0.972 | 0.834 |
    | 0.3 | 0.962 | 0.929 | 0.757 | 0.764 | 0.871 | 0.776 |

    | comparison | difference | 95% customer-block interval | seeds |
    |---|---|---|---|
    | D − D-raw @0.1 | +0.058 | +0.035 to +0.085 | +0.084, +0.002, +0.088 |
    | D − D-raw @0.3 | +0.032 | +0.012 to +0.056 | +0.044, +0.025, +0.028 |
    | B − B-raw @0.3 | −0.007 | −0.047 to +0.032 | +0.019, −0.065, +0.025 |
    | D − D-raw-no4 @0.3 | +0.090 | +0.049 to +0.135 | +0.189, +0.047, +0.035 |
    | B − B-raw-no4 @0.3 | −0.019 | −0.059 to +0.018 | +0.127, −0.181, −0.003 |
    | D-raw @0.3 − D-raw @0 | −0.031 | −0.054 to −0.011 | all negative |
    | D @0.3 − D @0 | 0 | 0 | identical |

  * **Verdicts (rules as written):** control passed (B = B-raw exactly at
    p = 0). **H1 not met** (D − D-raw @0.3 = +0.032, below 0.05; B − B-raw
    negative), also without type 4. **H2 met** (D identical at every
    rate). Not "robust" either (D − D-raw ≥ 0.02 at 0.3), so the paper does
    not claim boosting is robust to the variation; it states the measured
    gap and the instability.
  * **Diagnostic (not pre-registered), why B-raw can rise with noise:** a
    label-neutral perturbation (a trailing space on the city of every
    located row, same rate everywhere) also raises B-raw: 0.791 (p = 0.1),
    0.876 (p = 0.3), against 0.757. So structure-only boosting on raw
    tuples moves by up to ±0.1 with spelling noise in either direction,
    independent of labels; its accuracy does not measure resolution. The
    type mix itself is location-dependent (frauds, 97% abroad, get types 2
    and 5; legitimate rows mostly 1 and 4), as designed.
  * **Reading:** on TabFormer the layer makes boosting's inputs invariant to
    this variation, and the raw side loses 0.03–0.06 PR-AUC and becomes
    unstable (non-monotonic in p, seeds spread up to 0.15). The loss is
    carried by values (the naive parser reading state names as foreign)
    more than by grouping. Entity resolution changes accuracy here by a
    few points at most; its main effect is stable, checked inputs.

## N7: real data, IEEE-CIS, where the customer must be reconstructed (pre-registered 2026-11-17, before running; refines the N7 row below)

* **Why:** every fraud result is on synthetic TabFormer. IEEE-CIS (Vesta,
  real e-commerce card transactions) has no customer id, and the customer
  must be rebuilt from columns no single source keys. That is the paper's
  claim on real data.
* **Data:** Kaggle IEEE-CIS `train_transaction` and `train_identity`
  (590,540 transactions; the test labels are not public, so only the train
  files are used), from the Hugging Face mirror found in E1, downloaded into
  its own new directory `data/ieee-cis/`. Terms: Kaggle competition rules,
  academic research, not redistributed (same decision as H&M and M5,
  2026-11-17). Profile first: row counts, fraud rate, `TransactionDT` range;
  stop and re-plan if they don't match the competition description.
* **Semantic model:** L1 maps the two files (transaction; identity,
  one-to-one by `TransactionID`). L2 declares the **customer** entity, keyed
  by no source, as the derived key card1 + addr1 + account-start day
  (floor(`TransactionDT`/86400) − D1), and the device entity from
  `DeviceInfo`. L3 expectations, declared before profiling the key:
  within a customer, `card4` and `card6` are constant; D1 is non-decreasing
  in time; share of transactions with a missing key component reported.
  The label is declared known 30 days after the event, as in TabFormer.
* **Split (days from the first `TransactionDT`):** train on events in
  [0, 91); early stopping on [91, 121); holdout [151, 183). All features use
  strictly earlier history; days [121, 151) are history only. Labels used
  by any model are available by day 151.
* **Representations (GBM, full labels, LA trainer, seeds 0–2):**
  * **I0:** transaction columns as given (amount, ProductCD, card1–6,
    addr1–2, dist, email domains, C, D, M, V), categorical codes by first
    appearance in time;
  * **I1:** I0 + strictly earlier windows over the given keys (card1, addr1,
    each email domain): count, mean and std of amount, time since last;
  * **I2:** I1 + the same windows over the derived customer, plus distinct
    devices and email domains per customer;
  * **I3:** I2 + identity attributes joined (device, browser).
  No target encoding and no label-rate features in any set.
* **Metrics:** PR-AUC (primary), AUROC (the competition metric), with CI's
  bootstrap.
* **Rules:** a step adds signal if mean gain ≥ 0.01 PR-AUC, positive on all
  seeds and its paired interval excludes 0. **Primary: I2 vs I1** (does the
  reconstructed customer add signal beyond the given keys?). Secondary: I1
  vs I0, I3 vs I2.
* **Tabular FM (P1):** Kumo-Tabular, 1,000 labels (300 frauds + 700 legit,
  available by day 151, seed 0), model seeds 0–2, I0 vs I2, with S1's rule
  (> 0.05 better, ≤ 0.02 on par).
* **Not in scope:** the relational FM (cost), and any comparison with
  Kaggle leaderboard numbers (different split and metric protocol; see C7).
* **Paper:** a short §5 subsection, "Real data", reported whatever the
  outcome.
* **Scripts:** `scripts/n7_profile.py`, `model/ieee_cis/*.edn`,
  `scripts/n7_gbm.py`; output `out/sel/n7/`. Cost: 1–2 days of build, GBM
  fits minutes each.

### N7 protocol details and deviations (recorded 2026-11-30, before any fit)

* **Data and profile** (`scripts/n7_profile.py` → `out/sel/n7/profile.json`):
  HF mirror `aliceczr/ieee-fraud-detection`, sha256 equal to the LFS oids.
  590,540 transactions (394 columns), 144,233 identity rows, 20,663 frauds
  (3.50%), TransactionDT 86,400–15,811,131 s (182.0 days), as described.
  Split rows (frauds): train 319,934 (10,882), early stopping 97,625
  (3,839), history only 83,655, holdout 89,326 (3,114). 11.3% of
  transactions lack a customer-key component (addr1 missing 11.1%, D1 0.2%).
* **Through the layer** (memory rule: experiments run through the layer):
  `scripts/n7_l0_v2.py` (PostgreSQL `ieee.cis`), catalog scaffold, review
  edits recorded in `dev/n7/review_model.py` (model files
  `model/v2/ieee-*.edn`, `model/ieee-semantic-model.edn`), `materialize-all
  --env ieee`, features `model/ieee-features.edn` through the columnar
  feature engine.
* **Deviations and details, decided before fitting:**
  1. **L0 splits the transaction table vertically.** The federation adapter
     accepts at most 128 columns per relation; V1–V339 go to three
     one-to-one tables `transaction_v1..3` keyed by `TransactionID`. A
     physical reshape; no value changes.
  2. **Event time:** TransactionDT typed as a timestamp from the Unix epoch
     (the reference date is not published). Only differences and whole days
     are used; floor(TransactionDT/86400) is the same day number.
  3. **"D1 non-decreasing within a customer"** is implied by the key: within
     a customer D1 = event day − the key's start day. Declared as a
     guarantee of the key's construction, with no query.
  4. **Windows** are over all strictly earlier history (no time bound), as
     the pre-registration lists no window length.
  5. **Categoricals** (strings: ProductCD, card4, card6, e-mail domains,
     M1–M9; I3 DeviceType, DeviceInfo, id_31) are codes by first appearance
     in time (the feature engine's encoding). HGB accepts at most 255
     categories; a categorical with more codes (expected: DeviceInfo) is
     passed as a numeric code.
  6. **Bootstrap blocks:** the reconstructed customer; rows whose key has a
     missing component are blocked by card1. 2,000 resamples, rng 0, paired
     over the 3-seed mean, for PR-AUC and AUROC.
  7. **Label check:** training and early-stopping labels are checked against
     the export's declared `:known-at` (30 days) at day 151, before fitting.
* **Generic layer capabilities added by this port** (each found by it):
  * scaffold: an expectation drafted for a foreign key on the primary key
    read an unmapped attribute; it now reads the identity attribute;
  * scaffold: one-to-one extension tables (primary key = foreign key) are
    drafted as attributes of the parent entity, read by lookup;
  * eager rule evaluation: arithmetic built-ins `+ - * quot` (derived keys);
  * materializer: a dimension entity exists only where its key does (a
    derived key with a missing component creates none); a `:map` coercion
    carries the source attribute's role (the label) to the consumer model;
  * feature engine CLI: `--features` (the file was hard-coded to fraud's).
  * bulk writer: events per `fill-db` call by a datom budget (5M), not a
    fixed 2M events. The first two runs ran out of heap writing one chunk
    of all 590,540 events × ~240 values (16 GB heap, then a 30M-datom
    budget). The fraud graph's datoms are unchanged by batching (not
    re-verified at full scale).

### N7 results (2026-11-30)

* **Through the layer, end to end:** L0 48 s; scaffold draft (5 relations,
  the 4 one-to-one tables folded into the transaction, 4 foreign-key
  expectations); review 66 non-comment lines over the draft (47 in the
  semantics, 19 in the consumer schema), **no domain code, no plugin**;
  `materialize-all` 609 s, 143,969,162 datoms (590,540 transactions;
  dimensions: 13,553 cards, 332 addresses, 60 e-mail domains, 1,786 devices,
  **199,070 reconstructed customers**); features 78 s (590,540 × 417);
  export 134 s; GBM fits and bootstrap 715 s. **Deviation:** the
  materializer needed a 20 GB heap (peak footprint 23.0 GB), above the 16 GB
  planned, with DFS running alongside.
* **Expectations (all gates passed):** 4 foreign keys resolve; label
  present; **card4 constant within every customer (0 violations); card6
  varies in 131 of 199,070 customers** (warn); D1 grows by construction;
  65,706 transactions without addr1 and 1,269 without D1 have no customer
  (11.3%, as profiled).
* **Check of the customer windows:** `customer-count` equals an independent
  pandas recount (strictly earlier rows with the same card1, addr1, start
  day) on 2,000 random transactions, 0 mismatches. Medians: 1 earlier
  transaction per customer (p99 46), vs 312 per card1.
* **GBM, full labels, holdout days 151–182** (89,326 rows, 3,114 frauds;
  seeds 0/1/2; `out/sel/n7/n7_gbm.json`):

  | set | features | PR-AUC (seeds) | mean PR-AUC | mean AUROC |
  |---|---|---|---|---|
  | I0 columns as given | 391 | 0.510 / 0.510 / 0.517 | **0.512** | 0.883 |
  | I1 + given-key windows | 407 | 0.506 / 0.502 / 0.514 | **0.507** | 0.888 |
  | I2 + customer windows | 414 | 0.511 / 0.500 / 0.505 | **0.506** | 0.884 |
  | I3 + device, browser | 417 | 0.502 / 0.505 / 0.502 | **0.503** | 0.889 |

  DeviceInfo (1,786 codes) entered as a numeric code (detail 5).
* **Verdicts** (paired block bootstrap, 43,155 blocks, 2,000 resamples):
  * **Primary, I2 vs I1: does not add signal.** PR-AUC −0.002 (95%
    −0.007 to +0.003; seeds +0.005, −0.002, −0.009); AUROC −0.005 (−0.012
    to +0.000).
  * I1 vs I0: does not add signal. PR-AUC −0.005 (−0.012 to +0.004);
    AUROC +0.006 (−0.002 to +0.017).
  * I3 vs I2: does not add signal. PR-AUC −0.003 (−0.011 to +0.006);
    AUROC +0.005 (−0.002 to +0.015).
* **Exploratory, not pre-registered** (`scripts/n7_explore.py`, run after
  the verdicts): the same ladder without Vesta's engineered C, D and V
  columns. E0 (23 columns) 0.216; + given-key windows 0.201; + customer
  windows 0.208 (seeds 0.223, 0.210, 0.191). Without the vendor columns,
  the customer windows still add nothing material.
* **Kumo-Tabular (P1):** not run; the GBM primary is null, and time was
  given to the paper.
* **Reading:** on real e-commerce data, under a time split with strictly
  earlier history and no label-derived features, the reconstructed
  customer's count, amount and recency windows add no signal over the
  columns as given, and neither do windows over the given keys. The layer
  reconstructs the customer declaratively (66 review lines, checks that
  pass: one brand per customer, card type constant in all but 131), but
  this representation does not move this model on this data. What made the
  customer key valuable in the Kaggle competition (aggregates of C/D/M/V
  per customer, and labels shared within a customer: the host described
  marking a client's later transactions as fraud after a reported
  chargeback) is outside this protocol: label features over the
  customer, even delayed, were excluded in advance. So the paper's
  accuracy claims stay specific to TabFormer's location; the real-data
  result supports the layer's work claims (porting, checks), not accuracy.

**Order (one job at a time; the machine is shared):** CI → DFS → SV → N7.
CI and SV need no new data; N7 needs the download.

## Corrections and deviations

| id | what | impact | how handled |
|---|---|---|---|
| C1 | Regex bug defeated tempid ordering in ingest (mine) | load crashed; no results affected | fixed before any results (E2) |
| C2 | Export v1: random-split default and timestamp-less label table would leak | none: caught in doc review before any run | export v2 (E6) |
| C3 | Called Kumo Relational "no training"; in-context labels *are* supervision | overstated the result | equal-budget experiment E9; label budget now reported everywhere |
| C4 | Reported 0.97 (full labels) and 0.936 (1k labels) without stating budgets; caused confusion | presentation | every table carries a "labels used" column |
| C5 | LightGBM replaced by scikit-learn HGB (no libomp) | all GBM numbers | stated in protocol |
| C6 | README claim that the IEEE-CIS winning team included an NVIDIA employee | unverified | flagged as unverified |
| C7 | Said 0.973 was "above the best published per-transaction time-split result" (NVIDIA 0.90) although the protocols differ | overstated; on NVIDIA's split our models score AP 0.21–0.25 (E11) | E11 run; claim scoped to within-regime protocol |
| C8 | E12 P2: two pipeline runs continued into training after feature computation failed (OOM). One pipe's exit status was masked by `tail`; `set -e` is ignored under `\|\|`. Training ran on the stale 63-feature directory | invalid P2 numbers (identical rows) produced and discarded; never reported as results | training script now refuses directories without composite features; steps chained with `&&`; P2 rerun after memory fixes |
| C9 | E14: the placebo (shuffled Chronos features) was not pre-registered; it was added after the hybrid nominally passed its rule | the pre-registered "adds value" verdict is reported as inconclusive rather than positive | the placebo design is now standard for any small-label hybrid claim |
| C10 | E15: the pre-registered K1 (all labels, `best`) exceeded the 30 MB context limit. Ran at a 12×8 neighborhood; added K1-fast and a 1,000-label GBM; K2 run fast instead of best; engine-inferred semantic types were wrong for key columns, so all Kumo variants were re-run with corrected types | equal-label Kumo saw a shallower neighborhood than its default; both type settings reported | context limit and type checks now part of every Kumo run (`rb_common`) |
| C11 | E15 calibration caveat quoted RelBench-leaderboard NMAE values (KumoRFM ≈ 0.31) from an automated page summary, and concluded our harness "does not reproduce" published Kumo results | wrong: the paper's Table 7 gives KumoRFM MAE 2.747/2.854 and our hosted K1/K2 score 2.765/2.615 | numbers now taken from the paper's tables; automated summaries are not cited for figures |
| C12 | concerns a marketing study outside this paper (section omitted from this release) | none: caught before any reported run | pre-registration amended before running |
| C13 | concerns a marketing study outside this paper (section omitted from this release) | none: caught before any reported run | pre-registration amended before running |
| C14 | concerns a marketing study outside this paper (section omitted from this release) | none: caught before any reported run | pre-registration amended before running |
| C15 | E3's "event tier (flat log)" includes `is-foreign`, which reads `:location/country` from the semantic layer; found by N10's dependency analysis | the flat-log baseline (0.71) is not purely raw; without location features the raw-keys set scores 0.34 (N10) | described in N10; papers say "flat log + foreign flag" or use N10's R0 |
| C16 | `n10_gbm_ladder.py` used April–June labels for early stopping. LA allows April–May: June labels are not available at the 2019-07-01 start even under 30 days (142,399 rows). Found by the declaration-driven label check (P1) | the script's ladder only; the paper's shares come from `la_gbm.py`'s rungs, which use the LA split | split fixed; re-run: shares 67% / 33% / 0%, unchanged |
| C17 | The paper said every consumer of the fraud label checks its labelled rows against the declared `:known-at`. The DFS and SV trainers (`dfs_gbm.py`, `sv_gbm.py`) fit on fixed date splits and bypass the shared check, and the 45-day inheritance test lists only six consumers. Found in review, 2026-11-30 | no leakage: their training and early-stopping rows meet the 30-day delay (0 violations); a 45-day declaration would not stop them (3,615 DFS rows; 70,736 rows per SV build) | claims narrowed in the abstract, contributions, §III-C, Table VII and Limitations to the six consumers that call the check; trainers not changed |

## Pre-registered next experiments

| id | question | change vs previous | success criterion / decision rule | cost / dependency |
|---|---|---|---|---|
| N1 | Is E9's parity stable? | 3 more context seeds for Kumo + equal-budget GBM | report mean and range; claim "Kumo ≥ GBM at equal labels" only if it wins on ≥3 of 4 seeds | ~37 min API per seed |
| N2 | Accuracy vs context size (latency trade-off) | context 50 / 200 / 1,000, fixed predictions sample | curve of PR-AUC vs latency; is there a size under 5 s within 0.02 PR-AUC of 1,000? | ~1–2 h API |
| N3 | Sensitivity to neighborhood size | fanouts 8/4/4, 24/16/16, 48/32/32 (within payload limits) | pick the best setting; report spread | ~2 h API |
| N4 | Is the equal-budget GBM baseline fair? | small hyperparameter search by CV within the 1,000 examples | re-run E9 with the tuned GBM | minutes, local |
| N5 | Kumo Predict at the full label budget | `scripts/kumo_train.py` on the same split | head-to-head vs 0.973 on the full holdout | **needs tenant / NGC key** |
| N6 | Production latency for Kumo | self-hosted NIM with sessions; p50 / p99 per transaction | under 100 ms p99 excluding network | **needs NGC + GPU host** |
| N7 | Do findings hold on real data? | repeat E3–E9 on IEEE-CIS (identity must be reconstructed) | same ordering of representations; Kumo vs GBM at equal and full budgets | days, local + API |
| N8 | Can Datalevin serve the context online? | as-of k-hop neighborhood query and incremental feature state in Datalevin | p99 per transaction under 10 ms for subgraph + features | Datalevin work |
| N9 | Hybrid | Kumo embeddings as GBM features | beats the best of either alone | after N5 |
| N10 | Structure vs values (from E13) | raw tables + only a location key (no country/geo normalization) | recovers ≥ 75% of the E13 gap → the entity matters more than value cleaning | ~1.5 h API |
