# TIDE

A replicated control plane and gateway for simulated LLM inference (CS6650 project).

Three schedulers keep cluster state in Raft, two node agents host replicas, and a gateway routes requests to them. Replicas are simulated GPUs: they batch requests and stream tokens at the speed of a cost model. A replayer sends the Azure LLM Inference 2023 conversation trace at its original arrival times, and every request becomes one row of a CSV.

The design is in [`DESIGN.md`](DESIGN.md) (v1.2). The CSV and the metric definitions are in [`docs/ws3.md`](docs/ws3.md).

**Why we built it.** The hard questions in LLM serving are about the cluster, not the model: which replica gets a request, what happens when every replica is full, and how long a dead node's replicas take to come back. Answering them normally takes a GPU cluster. TIDE simulates only the GPU and keeps everything else real (Raft, HTTP, SSE streams, real trace arrivals, real EC2 machines), so those questions can be measured on a class budget.

## Final submission

Every graded part is indexed in [`submission/README.md`](submission/README.md):

| Part | File |
| --- | --- |
| 1. Code | this repository, its pull requests (#1–#12) and issue #10 |
| 2. Project management | [`submission/2-project-management.md`](submission/2-project-management.md) |
| 3. Experiments report | [`submission/3-experiments-report.pdf`](submission/3-experiments-report.pdf) |
| 4. Community engagement | [`submission/4-community-engagement.md`](submission/4-community-engagement.md) |
| 5. Presentation slides | [`submission/5-presentation-slides.pdf`](submission/5-presentation-slides.pdf) |

Headline results from 27 runs on 7 EC2 instances: `least_inflight` rejects 9.4% of requests against 15.4% for `random`; 4 replicas give 2.02× the goodput of 2 under saturating load; a Raft leader kill fails no requests, while an agent kill leaves a dead replica routable for 5 s.

## Live demo

```sh
scripts/demo.sh --native     # no Docker: go build, then plain processes on localhost
scripts/demo.sh              # the same on Docker Compose
scripts/demo.sh down         # stop the cluster, whichever mode started it
```

It walks through nine steps and waits for Enter between them: Raft elects a leader, the leader places 2 replicas, one request streams through the gateway, trace load starts in the background, the leader is SIGKILLed (a new one takes over in about 1.5 s), agent `node-a` is SIGKILLed (its replica is back on `node-b` in about 7 s, with gap failures in between), the load results, both processes rejoin, and the cluster scales to 4 replicas. It takes about two minutes without pauses; `DEMO_AUTO=1` skips the pauses. `python3 scripts/demo_tool.py status` prints the cluster state at any time.

## Status

| Piece | Owner | State |
| --- | --- | --- |
| `internal/api`, `internal/config` (frozen contract) | all | on `main` |
| `cmd/scheduler`, `cmd/agent`, placement and reconcile | WS1 | on `main` |
| Raft store, checker, fault script | WS2 | on `main` |
| `cmd/gateway`, simulated replica, SSE | WS4 | on `main` |
| Replayer, fake gateway, Docker Compose, Terraform, Prometheus, CloudWatch, analysis | WS3 | on `main` |
| Pilot (M3), `rate_e1 = 0.125` | WS3, WS4 | done, [`docs/pilot-local/`](docs/pilot-local/) |
| E1, E2, E3 (27 runs) | all | done on AWS, [`docs/results-aws-20261212/`](docs/results-aws-20261212/) |

## Layout

```
cmd/replay            replayer CLI: trace -> gateway -> per-request CSV + .meta.json
cmd/fakegw            fake gateway for smoke tests (never for reported numbers)
internal/obs          shared logger, Prometheus registry, /healthz + /metrics, graceful Serve
internal/replay       trace loader, SSE client, runner, CSV writer, summary, tide_bench_* metrics
internal/replay/fakegw
data/window.csv       the 400-request trace window used by every run
scripts/make_window.py  how window.csv was cut from the Azure trace
scripts/run_matrix.sh   runs pilot / E1 / E2 / E3 end to end, locally or on AWS
analysis/             summarize.py (table), figures.py (PNGs), predictions.json (model numbers)
Dockerfile            one image with every binary in /usr/local/bin
compose.yaml          the 7-process cluster + Prometheus on one laptop
deploy/prometheus/    scrape configs (local, AWS)
deploy/aws/           Terraform for 7 x t3.small, tidectl.sh, push_image.sh
```

## Plugging your component in

The bench tooling only talks to your process over HTTP and through command-line flags. If you match the points below, `docker compose up` and `scripts/run_matrix.sh` work without changes to WS3 code.

### Every process (scheduler, agent, gateway)

1. **Binary name.** Put the main package at `cmd/scheduler`, `cmd/agent` or `cmd/gateway`. The Dockerfile runs `go build ./cmd/...`, so the binary appears in the image with that name automatically.
2. **Flags.** Compose and `tidectl.sh` start processes like this:

   ```
   scheduler -config config/tide.local.yaml -id s1
   agent     -config config/tide.local.yaml -node node-a
   gateway   -config config/tide.local.yaml -policy least_inflight -seed 42
   ```

   Listen addresses come from the config file (`cluster.*`), not from flags. The full flag list is in DESIGN.md §4.
3. **Logs and metrics.** Use `internal/obs`:

   ```go
   log := obs.NewLogger(os.Stdout, obs.RoleGateway, cfg.ID, obs.ParseLevel(*level))
   reg := obs.NewRegistry()                 // Go + process collectors already registered
   reg.MustRegister(myCounters...)          // your tide_* series
   mux := http.NewServeMux()
   mux.Handle("GET "+api.PathMetrics, obs.MetricsHandler(reg))
   // ... your routes, plus GET /healthz
   err := obs.Serve(ctx, addr, mux)         // returns after a 2 s graceful shutdown on ctx cancel
   ```

   Prometheus scrapes `/metrics` on the HTTP port of every process once per second (`deploy/prometheus/`). Logs go to stdout as JSON. On AWS the Docker `awslogs` driver ships them to the CloudWatch group `/tide`, with one stream per process ID.
4. **State on disk.** Schedulers get a volume at `/data/raft`. Put the Raft log and snapshots there. The harness wipes it between runs.
5. **Signals.** Handle SIGTERM by shutting down cleanly. Faults use SIGKILL, so don't rely on cleanup code running.

### Scheduler (WS1 / WS2)

`scripts/run_matrix.sh` uses three endpoints, all from `internal/api`:

| Call | What the harness expects |
| --- | --- |
| `GET /v1/state` on every scheduler | `api.StateResponse`. The harness finds the leader with `raft.role == "leader"`. |
| `POST /v1/desired` `{"replicas": N}` on the leader | 2xx once the change has been committed |
| `GET /v1/catalog` on the leader | `api.CatalogResponse`. The run starts once `len(replicas) >= N`. |

### Gateway (WS4)

The replayer is the gateway's only client. For every `POST /v1/generate` it sends `Content-Type: application/json`, `Accept: text/event-stream` and `X-Tide-Request-ID: q0001`, and a body that is an `api.GenerateRequest`.

- **Success:** HTTP 200 with `X-Tide-Replica: <replica_id>`, then SSE frames in the form `event: <name>\ndata: <json>\n\n`. Send one `token` event per token and end with a single `done` event.
- **Failure before the stream starts:** a non-200 status with an `api.ErrorBody` JSON body. 429 counts as **rejected**. Every other status counts as **failed**, recorded with its `code`.
- **Failure mid-stream:** an `error` event with an `api.ErrorBody`. If the connection just drops, the request is recorded as `stream_broken`.

Codes that mean "reached a dead or replaced replica" (`upstream_unreachable`, `stream_broken`, `unknown_replica`, `stale_generation`) are counted as E3 gap failures. Please use them for exactly that.

`internal/replay/fakegw` shows the wire format the replayer expects, and `internal/replay/replay_test.go` has a scripted handler for each case. Running the replayer against your gateway is the quickest contract test.

### Fault script (WS2)

If `scripts/fault.sh` exists and is executable, the harness calls it for E3:

```
scripts/fault.sh leader <scheduler-id>   # e.g. s2, the current leader
scripts/fault.sh agent  node-a
```

The **last line of stdout must be the kill time in unix milliseconds**. The harness stores it as the label `fault_unix_ms`, and the analysis measures the gap from it. The harness also passes `--target` and `--events <run>.events.jsonl`; the checker reads the events file to compute recovery times.

## Running experiments

### Laptop

```sh
docker compose build                         # or set TIDE_TARGET=native to skip Docker entirely
scripts/run_matrix.sh pilot                  # rates 0.0625 / 0.125 / 0.25 / 0.5 / 1 x the trace speed
scripts/run_matrix.sh e1                     # 2 policies x 3 reps, at bench.rate_e1 = 0.125
scripts/run_matrix.sh e2                     # 2 vs 4 replicas at 2x and 8x the E1 rate, 3 reps
scripts/run_matrix.sh e3                     # leader kill, agent kill x policy, 3 reps
scripts/run_matrix.sh all                    # all 27 runs

python3 analysis/predict.py                                  # only if the window, rate_e1 or the model changed

python3 analysis/summarize.py results/<date>                 # runs.csv + table.md vs predictions
pip install -r analysis/requirements.txt
python3 analysis/figures.py results/<date>                   # PNGs in analysis/out/
```

Prometheus is at http://localhost:9090 (Docker only). The run setup follows DESIGN.md §12: every E2 and E3 run and the first E1 run start from a fresh cluster (tear down, wipe the Raft data, wait for a leader, set the replica count, wait for the catalog, idle 10 s); between E1 runs only the gateway restarts with the next policy and seed. Seeds are 43, 44, 45 (`42 + rep`). E3 replays the first 240 s of the schedule, kills at t = 60 s, and writes the checker timeline and `<run>.recovery.json` next to the CSV.

`TIDE_TARGET=native` runs the same matrix as plain processes through `scripts/native.sh` (logs in `.native/logs/`). Useful environment variables: `REPS` (default 3), `FAULT_AT_S` (default 60), `E3_LIMIT_S` (default 240), `LIMIT` (send only the first N requests, for quick checks) and `RESULTS` (output directory).

### Single replay by hand

```sh
go run ./cmd/replay -config config/tide.local.yaml -gateway http://localhost:8080 \
  -rate 0.125 -out results/try.csv -label experiment=e1 -label policy=random
```

It writes `results/try.csv` and `results/try.csv.meta.json` and prints a one-line summary. If you press Ctrl-C, it still writes what it has so far and exits with status 1.

### AWS

```sh
cd deploy/aws/terraform
terraform init
terraform apply -var 'operator_cidrs=["<your ip>/32"]'   # 7 x t3.small, about $0.15/hour
cd ../../.. && deploy/aws/push_image.sh --pull            # build amd64 image, push to ECR, pull on every host
terraform -chdir=deploy/aws/terraform output -raw bench_ssh   # prints: ssh -A ec2-user@<bench ip>
scp -r scripts config data analysis ec2-user@<bench ip>:  # the run harness and what it reads
ssh -A ec2-user@<bench ip>
# on the bench host:
TIDE_TARGET=aws PILOT_RATE=0.125 scripts/run_matrix.sh all  # results land in /opt/tide/results/<date>
# back on your laptop, when finished:
terraform -chdir=deploy/aws/terraform destroy
```

The instance IPs are fixed to match `config/tide.aws.yaml`. `terraform output` prints the Prometheus URL and the CloudWatch dashboard URL. The `/tide` log group has saved Logs Insights queries for leader changes, lost nodes and request errors. On any host, `sudo tidectl status|start|stop|kill|restart|wipe|pull` manages that host's container.

## Try it without the real stack

```sh
go test ./...                                                     # unit tests
docker compose --profile fake up -d --build fakegw prometheus
docker compose --profile bench run --rm bench \
  replay -gateway http://fakegw:8080 -rate 1 -out results/fake.csv
python3 analysis/summarize.py results
```

Or without Docker:

```sh
go run ./cmd/fakegw -addr :8090 -policy random &
go run ./cmd/replay -config config/tide.local.yaml -gateway http://localhost:8090 -rate 1 -out results/fake.csv
```

## Open questions

The `SPEC-GAP` questions from before v1.1 was in the repo (flags, the fault script interface, metric names, CSV columns, warmup, E2's policy) are settled in DESIGN.md v1.2. Open items live at the top of DESIGN.md.
