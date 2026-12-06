# TIDE

A replicated control plane and gateway for simulated LLM inference (CS6650 project).

Three schedulers keep cluster state in Raft, two node agents host replicas, and a gateway routes requests to them. Replicas are simulated GPUs: they batch requests and stream tokens at the speed of a cost model. A replayer sends the Azure LLM Inference 2023 conversation trace at its original arrival times, and every request becomes one row of a CSV.

This README covers the **bench, deploy and analysis tooling (WS3)** and what each workstream has to provide so the experiments can run. Details of the CSV and the metric definitions are in [`docs/ws3.md`](docs/ws3.md).

## Status

| Piece | Owner | State |
| --- | --- | --- |
| `internal/api`, `internal/config` (frozen contract) | all | on `main` |
| `cmd/scheduler`, `cmd/agent` | WS1 | in progress on `ws1/control-logic` |
| Raft store, checker, fault script | WS2 | not started |
| `cmd/gateway`, simulated replica, SSE | WS4 | not started |
| Replayer, fake gateway, Docker Compose, Terraform, Prometheus, CloudWatch, analysis | WS3 | **this branch**, tested against the fake gateway |

Until `cmd/scheduler`, `cmd/agent` and `cmd/gateway` exist, the full stack will not start. You can still run the whole bench pipeline against the fake gateway (see [Try it without the real stack](#try-it-without-the-real-stack)).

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

   Listen addresses come from the config file (`cluster.*`), not from flags. These flag names are a guess (`SPEC-GAP(§4)`). If you choose different ones, change them in `compose.yaml` and in `role_args` in `deploy/aws/tidectl.sh` in the same PR.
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

The **last line of stdout must be the kill time in unix milliseconds**. The harness stores it as the label `fault_unix_ms`, and the analysis measures the gap from it. If the script is absent, the harness SIGKILLs the container itself (`docker compose kill` locally, `tidectl kill` on AWS).

## Running experiments

### Laptop

```sh
docker compose up -d --build                 # s1 s2 s3, agent-a agent-b, gateway, prometheus
scripts/run_matrix.sh pilot                  # rates 0.0625 / 0.125 / 0.25 x the trace speed
# pick the rate where rejections start, then:
PILOT_RATE=0.125 scripts/run_matrix.sh e1    # 2 policies x 3 reps
PILOT_RATE=0.125 scripts/run_matrix.sh e2    # 2 vs 4 replicas at 2x and 8x the pilot rate, 3 reps
PILOT_RATE=0.125 scripts/run_matrix.sh e3    # leader kill, agent kill x policy, 3 reps
PILOT_RATE=0.125 scripts/run_matrix.sh all   # all 27 runs

python3 analysis/summarize.py results/<date>                 # runs.csv + table.md vs predictions
pip install -r analysis/requirements.txt
python3 analysis/figures.py results/<date>                   # PNGs in analysis/out/
```

Prometheus is at http://localhost:9090. Each run starts from a fresh cluster: the harness tears it down, wipes the Raft volumes, waits for a leader, sets the replica count and waits for the catalog before replaying. Useful environment variables: `REPS` (default 3), `FAULT_AT_S` (default 120), `LIMIT` (send only the first N requests, for quick checks) and `RESULTS` (output directory).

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
scp -r scripts ec2-user@<bench ip>:                       # the run harness
ssh -A ec2-user@<bench ip>
# on the bench host:
TIDE_TARGET=aws PILOT_RATE=0.125 scripts/run_matrix.sh all  # results land in /opt/tide/results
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

## Open questions (`SPEC-GAP`)

Design doc v1.1 was not in the repo when this was written, so some interfaces are assumptions. Each one is marked `SPEC-GAP` in the code and listed in [`docs/ws3.md`](docs/ws3.md#spec-gaps-to-settle-at-the-sync). The ones that affect other workstreams:

- process flags (`-config`, `-id`, `-node`, `-policy`, `-seed`)
- the `scripts/fault.sh` interface
- the replayer metric names (`tide_bench_*`)
- the CSV columns
- whether warmup requests count in the predictions
- which routing policy E2 uses (currently `least_inflight`)
