Median over reps, [min, max] in brackets. Warmup requests excluded unless noted.
Model predictions are the median [min, max] over model seeds (analysis/predict.py); "in range" means the measured median falls inside.

| experiment | policy | replicas | rate_name | fault | runs | rejection rate | goodput (rps) | TTFT p50 ms | TTFT p95 ms | gap failures | model prediction |
|---|---|---|---|---|---|---|---|---|---|---|---|
| e1 | least_inflight | 2 | 1x | none | 3 | 9.4% [9.4%, 9.7%] | 0.59 [0.58, 0.59] | 102 [102, 103] | 270 [269, 270] | 0 [0, 0] | rejection_rate 8.9 [8.3, 9.1] outside; goodput_rps 0.59 [0.588, 0.594] outside; ttft_p50_ms 100 [98, 101] outside; ttft_p95_ms 267 [266, 272] in range |
| e1 | random | 2 | 1x | none | 3 | 15.7% [15.4%, 16.3%] | 0.55 [0.54, 0.55] | 101 [101, 102] | 268 [263, 280] | 0 [0, 0] | rejection_rate 16.3 [11.7, 18.3] in range; goodput_rps 0.542 [0.529, 0.571] in range; ttft_p50_ms 100 [97, 101] in range; ttft_p95_ms 268 [243, 276] in range |
| e2 | least_inflight | 2 | 2x | none | 3 | 35.7% [34.6%, 36.3%] | 0.83 [0.82, 0.85] | 105 [105, 106] | 276 [275, 281] | 0 [0, 0] | rejection_rate 34.9 [34.0, 36.0] in range; goodput_rps 0.843 [0.829, 0.854] in range |
| e2 | least_inflight | 2 | 8x | none | 3 | 82.6% [81.1%, 83.1%] | 0.90 [0.87, 0.98] | 107 [106, 109] | 229 [192, 259] | 0 [0, 0] | rejection_rate 80.9 [78.9, 82.3] outside; goodput_rps 0.991 [0.917, 1.095] outside |
| e2 | least_inflight | 4 | 2x | none | 3 | 4.0% [3.7%, 4.3%] | 1.24 [1.24, 1.25] | 102 [102, 103] | 269 [251, 269] | 0 [0, 0] | rejection_rate 3.7 [3.4, 4.3] in range; goodput_rps 1.247 [1.239, 1.25] in range |
| e2 | least_inflight | 4 | 8x | none | 3 | 61.1% [60.6%, 61.4%] | 2.01 [2.00, 2.04] | 106 [104, 107] | 282 [281, 283] | 0 [0, 0] | rejection_rate 61.1 [58.9, 64.0] in range; goodput_rps 2.012 [1.864, 2.131] in range |
| e3 | least_inflight | 2 | 1x | agent | 3 | 8.2% [7.4%, 8.2%] | 0.55 [0.55, 0.56] | 96 [95, 97] | 287 [282, 289] | 9 [8, 10] | rejection_rate 8.2 [7.4, 8.2] in range; gap_failures 8 [6, 9] in range |
| e3 | least_inflight | 2 | 1x | leader | 3 | 9.0% [8.2%, 9.0%] | 0.60 [0.60, 0.60] | 98 [94, 99] | 284 [281, 284] | 0 [0, 0] |  |
| e3 | random | 2 | 1x | agent | 3 | 12.3% [12.3%, 16.4%] | 0.52 [0.50, 0.54] | 96 [91, 97] | 288 [275, 289] | 6 [5, 12] | rejection_rate 14.3 [9.8, 16.4] in range; gap_failures 6 [2, 9] in range |

E3 recovery from the checker timeline, seconds from the kill. catalog = the new leader serves the catalog again; gap = the catalog drops the dead replica; replica = a replacement replica is ready.

| fault | policy | runs | catalog recovery s | gap s | replica recovery s | violations | last gap failure s | model prediction |
|---|---|---|---|---|---|---|---|---|
| agent | least_inflight | 3 | n/a | 6.2 [5.7, 6.2] | 8.7 [8.3, 8.7] | 0 | 5.6 [5.6, 5.6] | replica_recovery_s 7.9 [6.3, 9.1] in range |
| leader | least_inflight | 3 | 1.74 [1.53, 2.53] | n/a | n/a | 0 | n/a | catalog_recovery_s=1-2.5 (from Raft timeouts, not modelled) |
| agent | random | 3 | n/a | 5.9 [5.7, 6.0] | 8.4 [8.2, 8.5] | 0 | 5.6 [3.5, 5.6] | replica_recovery_s 7.9 [6.3, 9.1] in range |
