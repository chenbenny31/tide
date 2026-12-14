# 4. Community engagement

Posted on Piazza under the project folder: [link to our post — add after posting]

The post attaches [`3-experiments-report.pdf`](3-experiments-report.pdf) and compares TIDE with three other final projects. The text below is the post; the three project sections are filled in from their Piazza postings.

---

**TIDE: a Raft-coordinated control plane and gateway for simulated LLM inference**

Experiments report attached. Code: https://github.com/chenbenny31/tide

TIDE is a small LLM inference cluster: three schedulers keep the control state in Raft, two node agents host simulated GPU replicas, and a gateway routes requests and streams tokens back. We replayed the Azure LLM Inference 2023 trace on 7 EC2 instances and ran three experiments:

- **Routing:** `least_inflight` rejects 9.4% of requests against 15.4% for `random`, at the same time to first token.
- **Scaling:** 2 → 4 replicas gives 2.02× goodput when replicas are saturated, 1.48× when offered load caps the gain.
- **Fault tolerance:** a leader kill fails no requests, because Raft is off the data path. An agent kill leaves a dead replica routable for 5 s, and `least_inflight` sends it twice as many new requests as `random`, because a replica whose streams just broke looks idle.

Projects most like ours:

1. **[Project name](link)**
   - Similar: [e.g. also uses Raft / leader election / a load balancer in front of replicas]
   - Different: [e.g. they replicate the data path itself / use a real workload / measure throughput instead of rejections]
   - What we learned: [one concrete idea from their results or design]

2. **[Project name](link)**
   - Similar:
   - Different:
   - What we learned:

3. **[Project name](link)**
   - Similar:
   - Different:
   - What we learned:
