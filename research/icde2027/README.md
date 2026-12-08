# Study evidence: "The Graph Is Not Given" (ICDE 2027 Industry track submission)

This directory holds the experiment log behind the paper *The Graph Is Not
Given: A Declarative Semantic Layer for Machine Learning on Enterprise Data*
(H. Yang, B. Zhang). The semantic layer's implementation is not released;
it runs on Datalevin and the adapters in this repository.

* [`EXPERIMENTS.md`](EXPERIMENTS.md): every experiment in the paper, in the
  order it was run. Pre-registered studies state their design and decision
  rules in a block written before running, followed by the results and any
  recorded deviation. The **Corrections and deviations** table near the end is
  the corrections log the paper refers to (17 entries).

Evidence codes in the paper's Table VII refer to sections of this log:

| code | section |
|---|---|
| V1, V5, V6, V7 | validation runs (V1: v2 reproduces v1, build of 2026-11-16) |
| T1–T3 | temporal invariance tests (under LA) |
| C1–C5 | CI: change impact, semantic layer vs a SQL/pandas pipeline |
| F1a–F6 | FI: fault injection with known answers |
| P | P: portability, M5 on the v2 path |
| PC | PC: every paper input through the layer |

The studies added for the paper's sections V-E to V-G are **DFS**, **SV** and
**N7**.

This release omits sections on marketing studies that are not part of the
paper; corrections C12–C14, which concern them, are kept with their details
omitted.

## Artifact manifest

| component | version used |
|---|---|
| Datalevin | master `789610c` (model results); release 1.2.7 for the v1 history |
| datalevin/federation | `a49c725` (model results); `d136f719` and `7f8866a` (federated results) |
| Kumo-Relational (NVIDIA, Hugging Face) | revision `2bd603d`, via structured-data-models 0.2.1 (CPU) |
| Kumo-Tabular (NVIDIA, Hugging Face) | revision `3c3e10b` |
| scikit-learn | 1.9.1 (HistGradientBoostingClassifier) |
| featuretools / woodwork (DFS) | 1.31.0 / 0.31.0 |
| PostgreSQL / JDK | 17.12 / 21 |

Data inputs: TabFormer three-file release (Kaggle `ealtman2019/credit-card-transactions`);
`greggles/mcc-codes` `mcc_codes.csv`; U.S. Census Bureau 2023 Gazetteer national ZCTA file
(`INTPTLAT`/`INTPTLONG`, ZCTA internal points); RelBench `rel-f1` and `rel-hm`; M5 via the
Nixtla mirror; IEEE-CIS train files via a Hugging Face mirror. Terms of the Kaggle-derived
files were not verified; none is redistributed here.
