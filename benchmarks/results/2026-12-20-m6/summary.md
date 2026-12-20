# Benchmark summary: 2026-12-20-m6

Environment: platform=macOS-27.2.1-arm64-arm-64bit; machine=arm64; python=3.9.6; cpu=Apple M5; cores=10; memBytes=17179869184; java=openjdk version "25.0.5.1" 2026-11-17 LTS; tmpFilesystem=/dev/disk3s5   460Gi    86Gi   347Gi    20%    482k  3.6G    0%   /System/Volumes/Data
/dev/disk3s1s1 on / (apfs, sealed, local, read-only, journaled)
/dev/disk3s5 on /System/Volumes/Data (apfs, local, journaled, nobrowse, protect, root data); fsyncPolicy=FileChannel.force(true) after every log append batch and truncation (F_FULLFSYNC on macOS via the JDK)

Medians across trials; latency in ms, nearest rank, committed operations only. 'trials' = OK/total.

| scenario | nodes | clients | workload | node args | trials | committed ops/s (median) | range | p50 | p95 | p99 | unknown | failed | rejected | leader fsyncs/op | mean batch | leader CPU % | acked writes verified | missing |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| failover-3n-c16 | 3 | 16 | write | defaults | 3/3 | 634 | 620–651 | 18.73 | 26.11 | 35.17 | 0 | 0 | 0 | 0.460 | 3.8 | 10 | 59534/62314 | 0 |
| mixed-3n-c16 | 3 | 16 | mixed | defaults | 3/3 | 704 | 685–839 | 22.77 | 30.49 | 34.61 | 0 | 0 | 0 | 0.303 | 3.3 | 33 | 2902/2902 | 0 |
| read-3n-c16 | 3 | 16 | read | defaults | 3/3 | 792 | 686–812 | 19.54 | 29.50 | 35.22 | 0 | 0 | 0 | 0.301 | 3.3 | 33 | 0/0 | 0 |
| write-1n-c1 | 1 | 1 | write | defaults | 3/3 | 272 | 246–280 | 3.95 | 4.86 | 5.23 | 0 | 0 | 0 | 1.000 | 1.0 | 26 | 10264/10264 | 0 |
| write-1n-c16 | 1 | 16 | write | defaults | 3/3 | 2,174 | 2,160–2,306 | 7.48 | 8.36 | 9.71 | 0 | 0 | 0 | 0.125 | 8.0 | 52 | 60000/89111 | 0 |
| write-1n-c64 **(hit a capacity limit: throughput not valid)** | 1 | 64 | write | defaults | 3/3 | 6,968 | 6,925–7,395 | 7.79 | 9.71 | 14.16 | 0 | 0 | 31425 | 0.031 | 32.0 | 88 | 60000/300000 | 0 |
| write-3n-c1-batch1 | 3 | 1 | write | --max-batch 1 | 3/3 | 93 | 92–96 | 11.06 | 12.17 | 13.07 | 0 | 0 | 0 | 1.001 | 1.0 | 25 | 3644/3644 | 0 |
| write-3n-c1 | 3 | 1 | write | defaults | 3/3 | 96 | 93–97 | 10.83 | 12.15 | 13.31 | 0 | 0 | 0 | 1.001 | 1.0 | 25 | 3689/3689 | 0 |
| write-3n-c16-batch1 | 3 | 16 | write | --max-batch 1 | 3/3 | 300 | 235–326 | 54.01 | 68.86 | 77.35 | 0 | 0 | 0 | 1.000 | 1.0 | 31 | 11117/11117 | 0 |
| write-3n-c16 | 3 | 16 | write | defaults | 3/3 | 686 | 625–880 | 23.91 | 29.90 | 33.33 | 0 | 0 | 0 | 0.239 | 4.2 | 37 | 28796/28796 | 0 |
| write-3n-c4-batch1 | 3 | 4 | write | --max-batch 1 | 3/3 | 154 | 154–159 | 25.82 | 34.92 | 39.23 | 0 | 0 | 0 | 1.000 | 1.0 | 26 | 6079/6079 | 0 |
| write-3n-c4 | 3 | 4 | write | defaults | 3/3 | 181 | 180–214 | 21.18 | 32.13 | 36.08 | 0 | 0 | 0 | 0.804 | 1.2 | 27 | 7424/7424 | 0 |
| write-3n-c64-batch1 | 3 | 64 | write | --max-batch 1 | 3/3 | 335 | 328–350 | 184.59 | 249.62 | 329.68 | 0 | 0 | 0 | 1.000 | 1.0 | 32 | 13363/13363 | 0 |
| write-3n-c64 | 3 | 64 | write | defaults | 3/3 | 2,697 | 2,487–2,819 | 22.86 | 33.01 | 42.72 | 0 | 0 | 0 | 0.062 | 16.2 | 43 | 60000/107647 | 0 |

## Failover (failover-3n-c16): 15 leader SIGKILLs over 3 trials

| measure | min | median | max |
|---|---|---|---|
| new leader observed after kill (ms, 5 ms status polling) | 489.8 | 780.9 | 2,069.6 |
| first committed write after kill (ms, client-observed) | 765.7 | 947.0 | 2,100.4 |

Acknowledged writes verified: 59534/62314, missing 0, wrong value 0. Unknown-outcome writes: 0 (later present 0, absent 0). Committed ops/s over the whole fault window (median): 634.
