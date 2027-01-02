## design decisions

#### dense vs sparse indexing

...

#### one single index vs index per segment

#### truncate vs rebuilding index on restart

- although truncating is fast since we can just make one syscall, it doesn't handle the case where the write failure happened on the index.
- in this case the index would be longer than the log, and so truncating it would do nothing.
- rebuilding the index handles all cases, and although it costs O(size of last segment), we are scanning that segment anyway for the CRC checks.

### fsync for durable writes

- the standard `fp.Write` will use the `write()` sys call, and the OS caches those changes by default for performance. to protect against data loss, e.g. the system crashing, we call fsync which blocks until that cached data is safely written to permanent storage

## benchmarks

### append baseline: one fsync per record (2026-12-30)

- before group commit: a single writer goroutine, which fsyncs every record separately
- 1 KiB records. each writer waits for its append to return before sending the next, so latency includes queueing behind the other writers
- Apple M5, macOS 27.0.1, Go 1.27.5
- `go test -run '^$' -bench Append -benchtime 1000x -count 5 ./internal/storage`

median of 5 runs, taken separately for each column:

| writers | appends/s | MB/s | p50 (ms) | p99 (ms) |
| ------- | --------- | ---- | -------- | -------- |
| 1       | 293       | 0.30 | 3.07     | 4.19     |
| 8       | 285       | 0.29 | 28.0     | 31.1     |
| 64      | 290       | 0.30 | 221      | 243      |

- throughput stays the same with more writers, since every record needs its own fsync (~3.4 ms per append) and they run one after another
- so latency grows with the number of writers: each append waits for the ones queued before it

### append with group commit (2026-12-30)

- same workload, machine and command as the baseline, also the median of 5 runs for each column:

| writers | appends/s | vs baseline | MB/s | p50 (ms) | p99 (ms) |
| ------- | --------- | ----------- | ---- | -------- | -------- |
| 1       | 286       | 1.0x        | 0.29 | 3.22     | 4.13     |
| 8       | 1074      | 3.8x        | 1.10 | 7.91     | 8.98     |
| 64      | 8408      | 29x         | 8.61 | 7.84     | 8.27     |

- throughput now grows with the number of writers, since they share fsyncs. a single writer has nobody to share with, so it stays the same
- latency barely changes between 8 and 64 writers (p50 at 64 writers went from 221 ms to 7.8 ms). it's about two fsyncs: an append usually arrives while one is running, waits for it, and then goes into the next one
- the speedup is about half the number of writers, probably for the same reason: while one half is being synced, the other half is queueing for the next batch

### load gen test with percentiles

| conns | records/request | msgs/s | MB/s   | p50 (ms) | p99 (ms) | p999 (ms) |
| ----- | --------------- | ------ | ------ | -------- | -------- | --------- |
| 1     | 1               | 285    | 0.29   | 3.16     | 4.42     | 8.04      |
| 8     | 1               | 1215   | 1.24   | 6.43     | 8.75     | 13.19     |
| 64    | 1               | 8968   | 9.18   | 7.03     | 11.96    | 18.09     |
| 64    | 100             | 271470 | 277.99 | 22.32    | 42.14    | 54.07     |

### load gen with -rate

| conns | records/request | target requests/s | msgs/s | MB/s | p50 (ms) | p99 (ms) | p999 (ms) |
| ----- | --------------- | ----------------- | ------ | ---- | -------- | -------- | --------- |
| 64    | 1               | 4500              | 4499   | 4.61 | 4.47     | 10.13    | 13.38     |
| 64    | 1               | 6300              | 6299   | 6.45 | 3.90     | 9.40     | 17.24     |
| 64    | 1               | 8100              | 8099   | 8.29 | 4.06     | 12.03    | 15.87     |
