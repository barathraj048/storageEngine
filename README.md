# storageEngine

## fsync cost

`go run ./cmd/fsyncbench`: 100000 puts of 100-byte values per mode.

linux/amd64, 12 CPUs, go1.26.4. CPU: 12th Gen Intel Core i5-12450H, disk: WSL2 virtual disk (VHDX on the laptop's SSD), file system: ext4.

| mode   | writes/s | total     | fsyncs |
|--------|---------:|----------:|-------:|
| always |      590 | 2m49.578s | 100000 |
| batch  |  1246718 |      80ms |      7 |
| never  |  1686459 |      59ms |      0 |

An fsync costs about 1.7 ms here, so `always` tops out near 590 writes/s. `batch` (sync every 10 ms) is over 2000x faster and still bounds the loss on a crash to the last ~10 ms of writes; `never` is only ~35% faster than `batch`, and can lose everything since the last OS flush.

## Bitcask: startup and memory

`go test -run "^$" -bench Open -benchtime 5x ./bitcask/`: 100,000 keys of 14 bytes with
100-byte values, no hint files. Machine: linux/amd64 (WSL2), 12th Gen Intel Core i5-12450H, go1.26.4.

| What | Measured |
|---|---|
| Open (rebuild the keydir by scanning every segment) | 49 ms |
| Heap held per key by the open DB | 79 B |

At 79 B per key, 10 million keys need about 0.8 GB of RAM for the keydir alone.

Crash harness: `go run ./cmd/crashtest -rounds 50` passes: 50 kill -9 rounds, 7,305 acknowledged writes, all present after every reopen (the seed is printed on every run).
