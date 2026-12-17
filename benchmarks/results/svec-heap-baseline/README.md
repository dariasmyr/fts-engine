# SVEC heap baseline (stage 1)

Source `3d9f2933285bd791920154da3fdf31ce1b2b4a4f`, Apple M5 Pro, darwin/arm64, Go 1.27.1, default GOFLAGS/GOEXPERIMENT except for the explicitly labelled SIMD microbenchmark. Five independent processes per Load fixture; OS caches not flushed. Time is the benchmark timer, RSS is the process high-water mark (`/usr/bin/time -l`); B/op is cumulative allocation, not retained heap.

| Fixture (768 dimensions) | Load median [min–max], ms | Median B/op | Median peak RSS, bytes |
|---|---:|---:|---:|
| sample-25k, 1 segment | 111.9 [111.8–121.4] | 95,014,944 | 100,253,696 |
| sample-255k-without-compaction, 244014 rows / 10 segments | 1132.6 [1128.4–1224.3] | 964,718,120 | 928,448,512 |
| sample-255k, 244014 rows / 1 segment | 1166.5 [1160.5–1260.0] | 982,127,672 | 938,852,352 |

Commands from the repository root at the source revision above (repeat the timed Load command five times per fixture):

```sh
go test -count=1 ./... ./demo/... ./benchmarks/...
go vet ./... ./demo/... ./benchmarks/...
go run ./tools/depcheck
go test -c -o build/load.test ./pkg/semantic/persistence
FTS_PERSISTENCE_BENCH_ROOT="$PWD/demo/data/semantic/$fixture" /usr/bin/time -l build/load.test -test.run='^$' -test.bench='^BenchmarkPersistenceCorpus$/^Load$' -test.benchtime=1x -test.benchmem
# MaxFileBytes=1 GiB, MaxLoadBytes=8 GiB; remaining fields default.
# Repeat DenseDistances with GOEXPERIMENT=simd.
go test -run='^$' -bench='^BenchmarkDenseDistances$/cosine/dimensions=768/(scalar|batch=4)$' -benchtime=250ms -count=5 -benchmem ./pkg/vector/store
go test -run='^$' -bench='^BenchmarkIndexSearchSmallCandidateBudget$' -benchtime=200ms -count=5 -benchmem ./pkg/semantic/index
go test -run='^$' -bench='^BenchmarkBlockedMerge$' -benchtime=100ms -count=5 -benchmem ./pkg/semantic/index
go test -run='^$' -bench='^BenchmarkPolicyPass$/mergeAt=10$' -benchtime=1x -count=5 -benchmem ./pkg/semantic/index
```

Raw results alongside this file. Stale/partial scenarios use small deterministic in-memory fixtures, not a timed rebuild of the 244014-row corpus. No cold-cache, Linux, or mmap results are implied.

## Audit findings to carry forward

- `getSegment` is the appropriate seam; raw and service Load share reconstruction. Preserve the opened descriptor, `size+1` EOF, file-close policy, FileRef comparisons and graph binding. Aggregate load estimates apply before this seam. New fields on public `LoadOptions` preserve keyed literals and zero value but break external positional literals.
- `store.Read` already separates header checks. `frame.Finish()` deliberately resolves size/I/O, header, CRC and payload errors in order. Never use `copyCanonical(row,row)` on a read-only mapping: even a self-copy writes. Stage 3 can lock in heap behavior; cross-loader parity needs stage 4.
- `Dense` is copyable and `Index.Vectors()` exposes it. Distances, batch kernels, `ReadInto`, `Mutable.AppendRow` and `Write` consume slices; retain owner through last read. A weak pointer to a mapped component cannot replace the weak Go-heap identity. Empty heap stores currently have zero identity.
- `pkg/ftse/mmap_unix.go` opens by path and its closer retains the fd. Only the syscall primitive is suitable for sharing; semantic mappings must survive file close and prune. Mutation/truncation of live files is incompatible with verified immutable mappings. Unlink alone is safe but may retain disk blocks. Full integrity reads touch the whole payload.
- Errors after successful SVEC construction include graph read, later segments, restore and operation close. Distinguish construction ownership from reachability after exposure; a callback can retain a rejected snapshot. Never manually unmap on the assumption that rejection proves no aliases.
- Persisted commits acquire the directory lock from the publish callback under the mutation gate. Staging before build must not reverse lock order or reacquire the same file lock. `ErrIndeterminate` may accept the candidate. Review both `writeSegment` and the `io.Discard` identity encoding path before claiming no repeated serialization. Decide the staging/adoption protocol separately before that stage.
