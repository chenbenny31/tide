Median over reps, [min, max] in brackets. Warmup requests excluded unless noted.
Model predictions are the median [min, max] over model seeds (analysis/predict.py); "in range" means the measured median falls inside.

| experiment | policy | replicas | rate_name | fault | runs | rejection rate | goodput (rps) | TTFT p50 ms | TTFT p95 ms | gap failures | model prediction |
|---|---|---|---|---|---|---|---|---|---|---|---|
| e1 | least_inflight | 2 | 1x | none | 3 | 9.4% [9.1%, 10.0%] | 0.59 [0.58, 0.59] | 102 [101, 103] | 271 [271, 272] | 0 [0, 0] | rejection_rate 8.9 [8.3, 9.1] outside; goodput_rps 0.59 [0.588, 0.594] outside; ttft_p50_ms 100 [98, 101] outside; ttft_p95_ms 267 [266, 272] in range |
| e1 | random | 2 | 1x | none | 3 | 15.4% [15.4%, 16.0%] | 0.55 [0.54, 0.55] | 103 [101, 103] | 271 [268, 278] | 0 [0, 0] | rejection_rate 16.3 [11.7, 18.3] in range; goodput_rps 0.542 [0.529, 0.571] in range; ttft_p50_ms 100 [97, 101] outside; ttft_p95_ms 268 [243, 276] in range |
| e2 | least_inflight | 2 | 2x | none | 3 | 34.9% [34.6%, 35.7%] | 0.84 [0.83, 0.85] | 106 [105, 106] | 275 [264, 278] | 0 [0, 0] | rejection_rate 34.9 [34.0, 36.0] in range; goodput_rps 0.843 [0.829, 0.854] in range |
| e2 | least_inflight | 2 | 8x | none | 3 | 81.4% [80.9%, 81.4%] | 0.96 [0.96, 0.99] | 107 [105, 108] | 190 [190, 191] | 0 [0, 0] | rejection_rate 80.9 [78.9, 82.3] in range; goodput_rps 0.991 [0.917, 1.095] in range |
| e2 | least_inflight | 4 | 2x | none | 3 | 3.7% [3.7%, 4.3%] | 1.25 [1.24, 1.25] | 103 [103, 105] | 269 [254, 269] | 0 [0, 0] | rejection_rate 3.7 [3.4, 4.3] in range; goodput_rps 1.247 [1.239, 1.25] in range |
| e2 | least_inflight | 4 | 8x | none | 3 | 62.6% [61.1%, 62.9%] | 1.94 [1.92, 2.01] | 107 [106, 108] | 224 [200, 278] | 0 [0, 0] | rejection_rate 61.1 [58.9, 64.0] in range; goodput_rps 2.012 [1.864, 2.131] in range |
| e3 | least_inflight | 2 | 1x | agent | 3 | 7.4% [7.4%, 8.2%] | 0.56 [0.55, 0.57] | 98 [97, 100] | 286 [284, 287] | 8 [7, 10] | rejection_rate 8.2 [7.4, 8.2] outside; gap_failures 8 [6, 9] in range |
| e3 | least_inflight | 2 | 1x | leader | 3 | 9.0% [8.2%, 9.0%] | 0.60 [0.60, 0.60] | 99 [99, 100] | 290 [289, 291] | 0 [0, 0] |  |
| e3 | random | 2 | 1x | agent | 3 | 13.1% [12.3%, 14.8%] | 0.54 [0.53, 0.55] | 95 [93, 96] | 286 [277, 292] | 5 [5, 6] | rejection_rate 14.3 [9.8, 16.4] in range; gap_failures 6 [2, 9] in range |

E3 recovery from the checker timeline, seconds from the kill. catalog = the new leader serves the catalog again; gap = the catalog drops the dead replica; replica = a replacement replica is ready.

| fault | policy | runs | catalog recovery s | gap s | replica recovery s | violations | last gap failure s | model prediction |
|---|---|---|---|---|---|---|---|---|
| agent | least_inflight | 3 | n/a | 5.0 [4.9, 5.0] | 7.5 [7.5, 7.5] | 0 | 3.1 [3.1, 5.2] | replica_recovery_s 7.9 [6.3, 9.1] in range |
| leader | least_inflight | 3 | 1.57 [1.40, 1.73] | n/a | n/a | 0 | n/a | catalog_recovery_s=1-2.5 (from Raft timeouts, not modelled) |
| agent | random | 3 | n/a | 4.7 [4.5, 5.1] | 7.2 [7.0, 7.6] | 0 | 3.1 [2.2, 3.2] | replica_recovery_s 7.9 [6.3, 9.1] in range |
