# 4. Community engagement

Posted on Piazza under the project folder: https://piazza.com/class/mtjky38bxxi60o/post/1203

The post attaches [`3-experiments-report.pdf`](3-experiments-report.pdf) and compares TIDE with three other final projects. The text below is the post; the three project sections are filled in from their Piazza postings.

---

**TIDE: a Raft-coordinated control plane and gateway for simulated LLM inference**

Experiments report attached. Code: https://github.com/chenbenny31/tide

TIDE is a small LLM inference cluster: three schedulers keep the control state in Raft, two node agents host simulated GPU replicas, and a gateway routes requests and streams tokens back. We replayed the Azure LLM Inference 2023 trace on 7 EC2 instances and ran three experiments:

- **Routing:** `least_inflight` rejects 9.4% of requests against 15.4% for `random`, at the same time to first token.
- **Scaling:** 2 → 4 replicas gives 2.02× goodput when replicas are saturated, 1.48× when offered load caps the gain.
- **Fault tolerance:** a leader kill fails no requests, because Raft is off the data path. An agent kill leaves a dead replica routable for 5 s, and `least_inflight` sends it twice as many new requests as `random`, because a replica whose streams just broke looks idle.

Projects most like ours:

1. **[LLM Request Gateway with Caching and Cost Control](https://piazza.com/class/mtjky38bxxi60o/post/1028)** (Dinesh Bachchani, Kanad Motiwale, Preshit Ravindra Pimple, Saravjit Singh)
   - Similar: Both put a gateway in front of LLM inference to handle bursts and 429s, route each request to a backend (they route between a cheap and a strong model, we route between replicas), and load-test against a mock LLM that behaves like a real provider.
   - Different: Their gateway nodes are stateless and share counters and budgets through Redis. Our control state lives in a 3-node Raft cluster that the request path never touches. They queue bursts and drain them at a safe rate; our replicas have no queue and reject at once, which is why our headline metric is the rejection rate.
   - What we learned: Their "fail open vs fail closed when Redis is down" choice is the same CAP question we faced. We chose to fail closed in the control plane (`no_quorum`) and keep serving from a cached catalog in the data plane. Their queue also shows the other side of our trade-off: fewer rejections in exchange for waiting time.

2. **[TokenGate, a token-aware gateway for LLM backends](https://piazza.com/class/mtjky38bxxi60o/post/1193)** (Nisha Murthy Dinesh, Nikhil Kundalli Harish, Nikhil Shreeshail Hugar)
   - Similar: Both are gateways in front of mock LLM backends that compare load-aware routing with a simple baseline, test whether more capacity gives proportionally more throughput, inject failures, and reject overload with a 429 instead of queueing. Both ran on AWS with Terraform. Our routing results agree: their load-aware routing handled 13–24% more requests than round robin, and our `least_inflight` cut rejections from 15.4% to 9.4% compared with `random`.
   - Different: They scale stateless gateways and share only per-app token budgets through Redis. We scale replicas and keep placement state in a 3-node Raft cluster. Their load is closed-loop (Locust users wait for each reply), while we replay a real trace open-loop, so in our runs overload shows up as rejections rather than latency.
   - What we learned: Their backend-failure experiment is the fix our E3 points to. In our agent-kill runs, `least_inflight` kept sending requests to a dead replica for about 5 s, because its in-flight count dropped to 0. Their health checks, retries and circuit breaker cut failures from 24.1% to 0.8%, which suggests a passive health check at our gateway would remove most of those failures. Their third Redis outage mode, "fail local", is also a useful middle ground between the fail-closed choice we made in the control plane and simply failing open.

3. **[TierLog, a Distributed Log with Tiered Storage](https://piazza.com/class/mtjky38bxxi60o/post/1031)** (Anurag Bheemappa Gnanamurthy, Viraj Sheth, Jiayi Su)
   - Similar: Both use a 3-node Raft controller to elect a leader, and both use a counter that only goes up so an old leader cannot keep acting (their leader epochs, our replica generations). Both measure failover time over repeated leader kills, run a checker that records the timeline and verifies safety (their loss checker, our invariant checker), and run the final experiments on AWS EC2.
   - Different: TierLog replicates the data itself; every acknowledged write waits for the in-sync replicas. TIDE keeps Raft off the data path, so a leader kill failed zero requests in our runs, but we never replicate user data. Their experiments focus on throughput and latency as brokers scale; ours focus on routing and recovery.
   - What we learned: Putting consensus on the write path makes durability strong but ties write latency to replication, while keeping it in a small control plane makes failover nearly invisible to users. Their tests under network partitions also cover a fault we did not test: we only tested crashes.
