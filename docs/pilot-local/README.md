# Pilot, local run (DESIGN.md §12)

**These numbers come from one laptop, not from AWS.** All seven processes ran natively on loopback (no Docker) on a 4-core / 8-thread Intel i7-8559U MacBook. Binaries were built from `main` at 361351e. The pilot rule picks the same rate as the offline model, so `bench.rate_e1` is set to 0.125 from this run. If the AWS cluster gives a different answer, we rerun the pilot there before tagging `v1.1-frozen`.

## Result: r_E1 = 0.125

| r | 429 rate | model (§12) | difference | goodput (req/s) | TTFT p50 / p95 (ms) |
|---|---|---|---|---|---|
| 0.0625 | 3.7% | 2.3% | +1.4 | 0.31 | 96 / 269 |
| **0.125** | **15.4%** | 14.0% | +1.4 | 0.55 | 105 / 269 |
| 0.25 | 44.9% | 38.9% | +6.0 | 0.71 | 106 / 276 |
| 0.5 | 65.7% | 65.1% | +0.6 | 0.89 | 106 / 286 |
| 1 | 81.7% | 82.3% | −0.6 | 0.95 | 103 / 282 |

Each run counts 350 requests: the 400-request window minus 50 warmup requests. No run had a failed request (5xx or broken stream), and the largest send lag was 92 ms.

- **Rule.** 15.4% is the rate closest to 20%: 4.6 points away. The next closest is 3.7%, 16.3 points away. This matches the model's pick, so §12 asks for no investigation.
- **Largest gap from the model.** At r = 0.25 the run is 6.0 points above the model. Every other rate is within 1.4 points. This is worth a sentence in the report.

## M1 check: passes

M1 (DESIGN.md §15) replays the whole window at r = 0.125, with `random`, seed 42 and a static catalog. It needs a 429 rate within 3 points of the model's 14.0%. The run gives **15.4%**, 1.4 points above the model.

- The schedulers placed the 2 replicas first. The leader's catalog was saved to `m1/static-catalog.json`, and the gateway was restarted with `-static-catalog` pointing at it.
- The gateway log shows one `static_catalog_loaded` and no catalog refresh, so routing never read the live catalog.
- 375 of 400 requests got the same status and the same replica as in the pilot run at 0.125. The total 429 count, 54, is the same.

Files are in `m1/`.

## How it was run

These are the same steps as `one()` in `scripts/run_matrix.sh`, done with native processes:

1. Start a fresh cluster for every rate, with every scheduler `data_dir` wiped.
2. Start s1–s3, node-a, node-b and the gateway with `-policy random -seed 42`.
3. Wait for a leader, then send `POST /v1/desired {"replicas": 2}`.
4. Wait until the catalog lists 2 replicas, then wait another 1.5 s.
5. Replay with `cmd/replay -rate <r>`.

The config is `config/tide.local.yaml` with these changes:
- every address set to `127.0.0.1`;
- `data_dir` moved to a scratch directory;
- `time_scale` left at 1.0.

## Files

- `pilot-random-r2-<r>-none-rep0.csv` and `.csv.meta.json`: the replayer's output, one row per request.
- `runs.csv`: the output of `python3 analysis/summarize.py docs/pilot-local --out <dir>`.
