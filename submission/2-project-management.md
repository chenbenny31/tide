# 2. Project management

How TIDE went from a proposal to 27 runs on AWS: how we split the work, who did what, and the problems we hit on the way.

## How we broke the problem down

We wrote the design before the code, and we made one package the seam between people.

1. **Design doc first.** [`DESIGN.md`](../DESIGN.md) holds every interface, the cost model, the experiments and their predicted results. It went through three versions:
   - **v1.0 (proposal, Nov 17):** architecture, experiment plan, and an offline model of the system.
   - **v1.1:** running the offline model on the real trace changed the plan before any code ran. The pilot grid moved down, E1's main metric became the rejection rate, E2 got a second load level, and E3 got its agent-kill-under-both-policies case. The model also predicted that `least_inflight` would keep choosing a dead replica, which E3 later confirmed.
   - **v1.2 (Dec 7):** two branches were built before v1.1 was in the repo. Where their code differed from v1.1 without changing a conclusion, we updated the doc to match the code instead of asking for rewrites.
2. **A frozen contract.** `internal/api` (request, catalog, state and store types) and `internal/config` were written and frozen first. Every workstream codes against them, so four people could build in parallel and merge in two days.
3. **Four workstreams that follow the architecture.** Each one owns a set of packages and can be tested alone: WS1 and WS2 use an in-memory store, WS4 uses a static catalog, and WS3 uses a fake gateway.
4. **Predictions before measurements.** Every experiment has a predicted range written down before the run (`analysis/predict.py`). A measurement outside its range is a question to answer, not a number to report.

## Who worked on what

| Member | Workstream | What they built | PRs |
| --- | --- | --- | --- |
| Siyue | WS1: control logic | `internal/api` and `internal/config` (the frozen contract), `internal/scheduler` (placement, reconcile, failure detector, HTTP API), `internal/agent` (generation-fenced replica registry, heartbeats), `cmd/agent`, CI, DESIGN.md v1.2, model ranges in `analysis/predict.py`, run harness fixes, live demo, AWS runs | #2, #4, #8, #11, #12 |
| Jingyu | WS2: Raft and safety | `internal/state` (replicated state machine), `internal/memstore`, `internal/raftstore` on `hashicorp/raft`, `cmd/checker` (invariant checker, recovery timeline), `scripts/fault.sh` | #5 |
| Tian | WS3: bench and deploy | `cmd/replay` (open-loop trace replayer), fake gateway, trace window, Docker Compose, Terraform and `tidectl` for AWS, Prometheus and CloudWatch, `scripts/run_matrix.sh`, `analysis/summarize.py` and `figures.py` | #3 |
| Jian | WS4: data path | `internal/sim` (continuous-batching replica), `internal/sse`, `internal/gateway` (catalog cache, `random` and `least_inflight`, SSE proxy), `cmd/gateway`, `cmd/scheduler`, the local pilot and M1 check, dry runs that opened issue #10 | #1, #6, #7, #9 |

The full history is in the repository: every change went through a pull request (#1–#12) and one tracked issue (#10).

## Timeline

| Date | Milestone | Evidence |
| --- | --- | --- |
| Nov 2 | Repository created | initial commit |
| Nov 17 | Proposal with the offline model's predictions | DESIGN.md v1.0 |
| Dec 1 | Build starts from the v1.1 spec: frozen contract, scheduler and agent logic | commits on `ws1/control-logic` |
| Dec 6 | Replayer, deploy and analysis tooling | PR #3 |
| Dec 7 | Merge day: data path, control logic, bench, agent binary; DESIGN.md v1.2 | PRs #1–#4 |
| Dec 8 | Raft store and checker, gateway `-seed`, scheduler binary, simulator fix | PRs #5–#8 |
| Dec 9 | Local pilot fixes the load at `rate_e1 = 0.125` | PR #9 |
| Dec 10 | Dry runs show the harness has drifted from the design | issue #10 |
| Dec 12 | Harness matches the design, model ranges, live demo; 27 runs on AWS | PR #11, PR #12 |

## How we worked

- **One branch per workstream, merged by pull request.** Each PR describes what changed and how it was tested, and stays open for review before it is merged.
- **CI on every PR:** `go vet` and `go test -race` for all packages (`.github/workflows/ci.yml`).
- **Disagreements go into an issue.** When dry runs showed that the harness and the design disagreed, the details went into issue #10 and were settled there, not in chat.
- **The design doc records its own changes.** DESIGN.md lists what changed in each version and why, and its open items were closed one by one with the PR that closed them.

## Problems we hit

| Problem | How we found it | Cause | Fix |
| --- | --- | --- | --- |
| Two branches didn't match the v1.1 spec (CSV schema, layout, flags) | Reviewing PRs #1 and #3 | They were built before v1.1 was in the repo | DESIGN.md v1.2 adopted the code wherever no conclusion changed (Dec 7) |
| Gateway would exit at start in Docker and on AWS | Writing DESIGN.md v1.2 | Deploy scripts passed `-seed`, which the gateway didn't have yet | PR #6 |
| Stopping a replica left some sequences running | Tests after the first merge | `Stop` missed sequences that joined during the current iteration | PR #8 |
| The pilot disagreed with the model at r = 0.25 (44.6% against 38.9%) | Comparing the pilot with the model | The gateway (Go) and the model (Python) use different random generators, so one shared seed means nothing. Our first guess, sleep overshoot in the simulator, measured at only +0.8% per step and was wrong | Predictions became median and [min, max] over 20 seeds (PR #11) |
| The run harness had drifted from the design: seeds, E1 cluster reuse, pilot rates, E3 fault time and length | A teammate's dry runs (issue #10) | The harness was written before the design settled | PR #11 |
| A leader kill "recovered" in 0.04 s on a native test run | That number is impossible | The kill script waited for the killed process to vanish, but it lingered as a zombie, so the kill time was stamped 1 s late | Wait on the process state instead (PR #11) |
| On AWS, an agent kill sometimes hit no replica | AWS smoke runs | Replicas were requested before `node-a`'s first heartbeat, so both landed on `node-b` | Wait for both agents before placing replicas (PR #12) |
| On AWS, the harness couldn't label E3 runs | AWS smoke runs | Bench containers ran as root, so their files were read-only to the harness | Run bench containers as `ec2-user` (PR #12) |

The last two only showed up on real machines, which is why we ran short smoke runs on AWS before the formal ones.

## Where it ended

All 27 runs finished on AWS with no invariant violations. The results, the analysis and how they compare with the predictions are in [`3-experiments-report.pdf`](3-experiments-report.pdf). The raw data is in [`docs/results-aws-20261212/`](../docs/results-aws-20261212/), and a full local run is in [`docs/results-local-20261212/`](../docs/results-local-20261212/) as a cross-check.
