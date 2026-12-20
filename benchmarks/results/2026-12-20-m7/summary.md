# Benchmark summary: 2026-12-20-m7

Environment: platform=macOS-27.2.1-arm64-arm-64bit; machine=arm64; python=3.9.6; cpu=Apple M5; cores=10; memBytes=17179869184; java=openjdk version "25.0.5.1" 2026-11-17 LTS; tmpFilesystem=/dev/disk3s5   460Gi    87Gi   346Gi    21%    483k  3.6G    0%   /System/Volumes/Data
/dev/disk3s1s1 on / (apfs, sealed, local, read-only, journaled)
/dev/disk3s5 on /System/Volumes/Data (apfs, local, journaled, nobrowse, protect, root data); fsyncPolicy=FileChannel.force(true) after every log append batch, truncation and hard-state change, before replies/votes

Medians across trials; latency in ms, nearest rank, committed operations only. 'trials' = OK/total.

| scenario | nodes | clients | workload | node args | trials | committed ops/s (median) | range | p50 | p95 | p99 | unknown | failed | rejected | leader fsyncs per logged command | mean batch | leader CPU % | acked writes verified | missing |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| mixed-3n-c16-logged | 3 | 16 | mixed | --read-mode log | 3/3 | 641 | 637–809 | 24.92 | 33.34 | 38.47 | 0 | 0 | 0 | 0.313 | 3.2 | 32 | 2753/2753 | 0 |
| mixed-3n-c16 | 3 | 16 | mixed | defaults | 3/3 | 512 | 504–546 | 31.05 | 45.64 | 48.13 | 0 | 0 | 0 | 0.575 | 1.7 | 30 | 2020/2020 | 0 |
| read-3n-c16-logged | 3 | 16 | read | --read-mode log | 3/3 | 600 | 587–644 | 25.08 | 35.24 | 42.06 | 0 | 0 | 0 | 0.323 | 3.1 | 29 | 0/0 | 0 |
| read-3n-c16-readindex | 3 | 16 | read | defaults | 3/3 | 23,597 | 22,079–24,966 | 0.62 | 1.05 | 1.60 | 0 | 0 | 0 | 1.001 | 1.0 | 418 | 0/0 | 0 |
| read-3n-c16 | 3 | 16 | read | defaults | 3/3 | 23,055 | 22,987–24,363 | 0.63 | 1.10 | 1.60 | 0 | 0 | 0 | 1.001 | 1.0 | 412 | 0/0 | 0 |
| read-3n-c64-logged | 3 | 64 | read | --read-mode log | 3/3 | 2,360 | 2,083–2,413 | 26.20 | 36.25 | 44.14 | 0 | 0 | 0 | 0.091 | 11.0 | 42 | 0/0 | 0 |
| read-3n-c64-readindex | 3 | 64 | read | defaults | 3/3 | 48,592 | 48,057–49,324 | 1.17 | 2.28 | 3.94 | 0 | 0 | 0 | 1.001 | 1.0 | 416 | 0/0 | 0 |
