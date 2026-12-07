# WS3: bench, deploy, observability

Owner: Tian Lu. Experiments: E1, E2 (and the run harness for E3).

## What is here

| Path | What it does |
| --- | --- |
| `internal/obs` | Shared `NewRegistry()` (Prometheus with the Go and process collectors), `NewLogger(w, role, id, level)` (JSON slog with `role` and `id` on every line, UTC RFC 3339 timestamps), `AdminMux` and `Serve`. WS1 has `SPEC-GAP` notes waiting for `obs.NewRegistry`. |
| `internal/replay` | Open-loop replayer: trace loader, SSE reader, runner, per-request CSV, `.meta.json`, run summary, `tide_bench_*` metrics. |
| `internal/replay/fakegw` | WS3's mock gateway: real wire format over fake replicas with a max-active limit and `Kill()`. Use it for smoke tests only, never for numbers. |
| `cmd/replay` | The replayer CLI. Defaults come from the `bench` and `cluster` sections of the config. |
| `cmd/fakegw` | Serves the fake gateway. |
| `scripts/make_window.py` | Cuts the 400-request window from the Azure 2023 conversation trace. |
| `data/window.csv` | The window, made with `--search` and default targets (see below). |
| `scripts/run_matrix.sh` | Runs the pilot, E1 (6 runs), E2 (12) and E3 (9) on the laptop or on AWS. |
| `analysis/summarize.py` | Writes `runs.csv` and `table.md` (median and range over reps, next to the model's prediction). Standard library only. |
| `analysis/figures.py` | Draws every figure from the same per-run metrics. Needs matplotlib. |
| `analysis/predictions.json` | The offline model's numbers from proposal §6, keyed by run labels. |
| `Dockerfile`, `compose.yaml` | One image for every process, and the 7-container laptop stack plus Prometheus. |
| `deploy/prometheus/` | Scrape configs (1 s) for local and AWS. |
| `deploy/aws/terraform/` | VPC, 7 × t3.small at the fixed IPs from `config/tide.aws.yaml`, ECR, IAM, the `/tide` log group, saved Logs Insights queries and the `tide` dashboard. |
| `deploy/aws/tidectl.sh` | Per-host `start/stop/kill/restart/wipe/status/pull` for the role container. Fault scripts can call `tidectl kill`. |
| `deploy/aws/push_image.sh` | Builds an amd64 image and pushes it to ECR. |

## Per-request CSV (replayer output)

One row per request that was sent, in trace order. An empty cell means "not applicable".

| Column | Meaning |
| --- | --- |
| `run_id` | the `-run-id` flag, or the file name |
| `request_id`, `input_tokens`, `output_tokens` | copied from the trace |
| `warmup` | `1` for the first `bench.warmup_requests` requests |
| `scheduled_s` | planned send time, `arrival_s / rate`, in seconds after run start |
| `sent_s` | actual send time, seconds after run start (`sent_s - scheduled_s` is the open-loop slip) |
| `sent_unix_ms` | actual send time on the bench host's wall clock, which the checker and fault scripts share |
| `http_status` | the gateway's status, empty if no response |
| `outcome` | `ok` (200 and `done`), `rejected` (429), `failed` (everything else) |
| `error_code` | an `api.ErrorCode` from the body or `error` event, or one of the replayer's own codes: `gateway_unreachable`, `drain_timeout`, `bad_response` |
| `replica_id` | `X-Tide-Replica`, or `replica_id` from the `done` event |
| `ttft_ms` | send to first `token` event |
| `latency_ms` | send to the final byte |
| `tokens` | number of `token` events received |
| `itl_mean_ms` | mean gap between tokens (needs at least 2 tokens) |

`<out>.meta.json` holds `run_id`, `rate`, `start_unix_ms`, the labels (`experiment, policy, replicas, rate_name, rep, seed, fault, fault_unix_ms`) and a summary.

**Metric definitions** (implemented the same way in Go and in Python):

- **Rejection rate:** 429 responses divided by measured requests.
- **Goodput:** `ok` requests divided by the span from the first to the last scheduled send among measured requests.
- **TTFT percentiles:** successful requests only, linear interpolation (numpy's default).
- **Gap failures:** failed requests with code `upstream_unreachable`, `stream_broken`, `unknown_replica` or `stale_generation`.

## Trace window

Running `python3 scripts/make_window.py --trace AzureLLMInferenceTrace_conv.csv --search --out data/window.csv` picks the window starting at row 1044 of the conversation trace:

- 400 requests over 74.1 s
- mean prompt 1,137 tokens, mean output 278 tokens
- 6.0% of prompts over 4,000 tokens

The proposal's window was 76.5 s, 1,112 and 274. **If the team already has the Nov 16 window file, commit it over this one** so the model and the runs share one input.

## Running

```sh
# laptop, with the real stack (needs cmd/scheduler, cmd/agent, cmd/gateway from WS1/2/4)
docker compose up -d --build
scripts/run_matrix.sh pilot           # then set bench.rate_e1 in the config
scripts/run_matrix.sh all             # 27 runs into results/<date>/
python3 analysis/summarize.py results/<date>
python3 analysis/figures.py results/<date>

# laptop smoke test of WS3 alone (fake gateway)
docker compose --profile fake up -d --build fakegw prometheus
docker compose --profile bench run --rm bench replay -gateway http://fakegw:8080 -rate 1 -out results/fake.csv

# AWS
cd deploy/aws/terraform && terraform apply -var 'operator_cidrs=["<your ip>/32"]'
deploy/aws/push_image.sh --pull
ssh -A ec2-user@<bench ip>             # then copy scripts/ and run TIDE_TARGET=aws scripts/run_matrix.sh all
terraform destroy                      # when done; about $0.15/hour while up
```

## SPEC-GAPs to settle at the sync

I wrote this without design doc v1.1 in the repo, so these are my guesses. Each one is marked `SPEC-GAP` in the code.

1. **CSV columns (§11).** The columns above are my proposal. Replace them if v1.1 lists different ones. `replay.CSVHeader` and `analysis/summarize.py` are the only two places that need changing.
2. **Replayer metric names (§13).** I use `tide_bench_requests_total{outcome,code}`, `tide_bench_inflight_requests`, `tide_bench_ttft_seconds` and `tide_bench_send_lag_seconds`. Check them against the frozen 17.
3. **Warmup.** The first `warmup_requests` (50) are sent and flagged, and the analysis leaves them out by default. The model's predictions may count all 400; if so, pass `--include-warmup` or set the warmup to 0.
4. **Command-line flags for the scheduler, agent and gateway (§4).** `compose.yaml` and `tidectl.sh` assume `-config`, `-id`, `-node`, `-policy` and `-seed`.
5. **Fault-script interface (WS2).** `run_matrix.sh` calls `scripts/fault.sh <leader|agent> <target>` and reads the kill time in unix ms from its last line. If that script is missing, it kills the container itself.
6. **E2 policy.** The proposal doesn't name one. I use `least_inflight`.
7. **Trace rows that can never fit.** `make_window.py` drops prompts where `input + min(output, max_new_tokens) > kv_budget_tokens` (one row in the whole trace).
8. **Recovery time for E3** (the time until the replica is ready again) comes from the checker timeline (WS2). The replay CSV only gives the data-path gap, `fault_to_last_gap_failure_s`.
