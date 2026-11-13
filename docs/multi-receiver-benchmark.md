# Phase 04: shared upload budget, bounded scheduling and measured benchmarks

> Historical documentation for the multi-room implementation. Use [current group commands](mesh/README.md) for the current build.

Base: `3137cb997d17b6290b4b9523a17f7922417ddd6c` (phase 03 on `origin/main`).
Implementation branch: `feat/global-scheduler-limits`. Module remains
`github.com/schollz/croc/v11`, Go 1.27.3. No dependency, release tag or version change.

## Audit and design

The original `Client.limiter` is a per-client `golang.org/x/time/rate` bucket.
`sendData` reserves bytes after `ReadAt`, then uses native compression, AEAD and
`comm.Comm.Write`. Cloning a sender for each receiver clones that throttle policy;
five children can therefore use five times its rate. Native `requestedChunkQueue`
already generates offsets lazily, joins late stream workers safely, and caps data
connections at eight. A TCP data stream is a worker within one receiver.

Phase 04 reuses those workers, range encoding, ciphertext frames, bundles,
checkpoints, PAKE and final SHA-256 receipts. Each lifecycle parent now owns one
`uploadScheduler`; each admission owns a separate lane that is removed after all
its native workers join. Ordinary one-to-one and legacy `SendMulti` keep the
original limiter and transport behavior. Lifecycle children use the scheduler's
per-lane bucket for `--throttleUpload`, avoiding two sequential throttles for the
same per-receiver policy.

`multi_scheduler.go` implements equal-weight packet round robin. Each ready lane
gets one native chunk of at most 32 KiB per turn. A lane with its in-flight window
full, no demand, a cancelled context or insufficient per-lane tokens is skipped.
When common tokens are insufficient, the next ready lane retains its turn until
its chunk fits. This prevents a stream of tiny frames from spending every new
token and starving a larger chunk. A window limits grants still undergoing I/O;
the scheduler holds no mutex during disk reads, encryption, callbacks or writes.

The common and optional per-lane buckets have a 64 KiB burst. Grants debit native
payload bytes before compression/encryption; native archive overhead counts as
payload. Control/metadata messages, ciphertext overhead, TCP/IP headers and
retransmissions are outside this payload budget. `data_frame_bytes` independently
counts bytes written by the application data framing, including partial writes.
`comm.Write` now preserves its partial byte count on error; its `Send` API and
wire format are unchanged. Unused zero-write grants refund tokens exactly once;
partially written grants remain charged conservatively.

From scheduler start, granted bytes are bounded by `rate * elapsed + 65536`.
Writes can settle later than their grants. A sliding interval of physical writes
can additionally contain the bounded in-flight grants from its start; the CLI
does not promise a cap on TCP/IP traffic. The benchmark checks the whole-session
payload bound, while unit tests exercise the global and hierarchical buckets.
Runtime rate changes are not exposed; rates are immutable for the parent session.

## Resource limits and cancellation

- 1–20 concurrent lifecycle children, including pending authentication; default 5.
  Legacy `SendMulti` retains 2–5. Parent allocation/result/binding channels are
  bounded by the configured child count. There is no unbounded waiting session list.
- Native workers remain at most eight per child. Queued plus granted requests
  cannot exceed eight per lane, even if a caller unexpectedly submits more.
  No file or list of all offsets is buffered in the scheduler.
- `--receiver-inflight` is 1–8 chunks, default 2. Across 20 children, at most 40
  chunks / 1.25 MiB of native payload are granted concurrently with defaults.
  At most 160 requests / 5 MiB of raw worker payload can wait or be granted;
  native compression/ciphertext buffers, metadata and runtime memory are additional.
- Data writes get a 15-second deadline. `MultiConfig.WriteTimeout` accepts
  100ms–1m; it is an API policy, not a new CLI flag. A stalled peer times out
  independently, and phase 03 may recover it within its existing bounded policy.
  Very slow peers that cannot finish a frame within that deadline may fail.
- Authentication defaults to 20s and each child to 10m. Parent duration remains
  at most 30m, with at most 100 allocations and 100 recovery records. Native
  receive-root containment, frame limits and source identity checks remain active.
- Context cancellation removes queued waiters immediately, releases granted
  windows, stops timers, closes connections through native cleanup and joins workers.
  Reconnects acquire a fresh lane; they cannot reset another receiver's keys or quota.

## Relay negotiation and compatibility

Counts 2–5 keep `create2` / `croc-multi-lifecycle-v1`, so their sender-local
scheduler works through a phase 02 relay. Counts 1 and 6–20 explicitly probe
`croc-multi-scaled-v1?` and use `create4`, which acknowledges
`croc-multi-scaled-v1`. A relay without that capability returns an upgrade error
before parent creation. `create` and `create2` retain their original 2–5 bounds.
Receiver joins and child transfer frames remain unchanged. Phase 02 lifecycle
receivers work without resume; enabling recovery still requires phase 03 receivers.

Scaled parents retain 100 total allocations and allow up to 100 from one source
IP, so a 20-client NAT/loopback fixture has room for bounded reconnects. Older
parents retain 20 per source IP. The relay's independent admission and handshake
limits still apply to all connections. Its default is 30 joins/source/minute:
one loopback fixture consumes joins for the parent, receiver joins and both ends
of child connections. An initial 10-receiver experiment hit that existing limit
and failed; its timeout is not reported as a successful measurement.

The measured harness starts a private loopback relay with explicit bounded limits:
256 source joins/minute and 128 pending handshakes total/per source. Relay defaults
are unchanged. Use appropriate admission limits for a controlled NAT deployment;
raising the multi child count alone does not raise those independent limits.

## CLI and metrics

```sh
# Controlled local fixture. Use the relay's reachable address on remote clients.
croc relay --host 127.0.0.1 --ports 9009,9010 --source-join-limit 256 --max-pending-handshakes 128 --max-pending-handshakes-per-source 128
croc --relay 127.0.0.1:9009 send --multi --multi-resume --max-concurrent-receivers 20 --max-upload-rate 8MiB/s --receiver-inflight 2 --multi-until 20 file.zip
croc --relay 127.0.0.1:9009 --out receive-C
```

`--max-concurrent-receivers` aliases existing `--max-receivers`; default remains 5.
`--max-upload-rate` accepts integer B/s, kB/s, MB/s, GB/s (decimal) and KiB/s,
MiB/s, GiB/s (binary), with `0` for unlimited and a maximum 1 TiB/s.
Legacy `k/m/g` spellings use binary units. The new flags require `--multi` and
reject invalid ranges/units before transfer. Existing `--throttleUpload 2m`
remains an optional per-receiver 2 MiB/s cap in multi mode; both policies apply
hierarchically. Ordinary one-to-one retains its original syntax and behavior.

`MultiConfig` adds `MaxUploadRate`, `ReceiverInflight`, `WriteTimeout` and
`OnMetrics`. Aggregate snapshots expose active/authenticating counts, completed
payload/data-frame bytes, recent aggregate B/s, reconnect/failed-attempt counts,
queued/in-flight chunks and bytes, Go heap/runtime bytes and goroutine count.
Existing receiver progress retains recent per-receiver throughput and verification.
No address, invitation, key or receiver ID is a label in aggregate metrics.

Plain stderr emits fixed `multi_metrics key=value` fields at the 250ms manager
tick and admission/settlement, plus a final drained snapshot. TTY uses a compact
summary and preserves all twenty active rows, evicting terminal history first.
`q` means queued chunks, `flight` granted chunks, `go` sender goroutines.

## Measurement method and reproduction

Measured on 2026-11-06: Windows amd64, Intel Core i9-11950H, 16 logical CPUs,
Go 1.27.3, Python 3.14.2.
All endpoints are processes on the same machine, using a private TCP loopback
relay with one data port. Compression is disabled. These are 20 local processes,
not 20 physical hosts. Each case runs once; cache state, storage, background load,
startup and metric sampling affect results. No statistically supported speedup
claim is made from these runs.

Fixtures are deterministic: an 8 or 800 MiB file repeats
`shake_256(b'croc-benchmark-v1').digest(1 << 20)`; `small` contains 128 files of
16 KiB each generated from `croc-bench-small-{index}`. Each destination is fresh
and every output is SHA-256 checked after native completion. JSON stores all
checksums, receiver completion times, build SHA-256 and environment/CLI parameters.

Elapsed time starts at sender process launch and ends when its verified
completion policy exits. Aggregate useful throughput is
`receiver_count * fixture_bytes / elapsed`; it includes startup/hash/verification
time. Mean per-receiver throughput in tables is that aggregate divided by count.
Individual receive-process durations are in JSON and have different start times.

The harness samples sender/relay/receiver process RSS, CPU time and handles every
50ms. Reported RSS peaks are sampled; sum of individual peaks is an upper envelope,
not simultaneous RSS. Sampled CPU seconds can miss the last <50ms of a process.
Windows handles include Go runtime Events/threads; they are not an FD count.
Sender heap/goroutine/queue peaks come from native metric snapshots and may miss
shorter events. Baseline phase 03 and ordinary single-receiver runs have N/A Go
metrics/data-frame counters because they have no phase 04 instrumentation.

```sh
go build -o bin/croc-phase4.exe .
# Build phase03 commit 3137cb99 separately as bin/croc-phase3-baseline.exe.
python -B scripts/multi_benchmark.py --binary bin/croc-phase3-baseline.exe --counts 1,2,5 --sizes 8,small --label phase03-baseline --output docs/benchmarks/phase03-baseline.json
python -B scripts/multi_benchmark.py --binary bin/croc-phase3-baseline.exe --counts 1,2,5 --sizes 800 --label phase03-baseline-large --output docs/benchmarks/phase03-baseline-large.json
python -B scripts/multi_benchmark.py --binary bin/croc-phase4.exe --scheduled --counts 1,2,5,10,20 --sizes 8,small,800 --label phase04-unlimited --output docs/benchmarks/phase04-unlimited.json
python -B scripts/multi_benchmark.py --binary bin/croc-phase4.exe --scheduled --multi-single --counts 1,2,5,10,20 --sizes 8 --rate 8MiB/s --label phase04-8MiBps --output docs/benchmarks/phase04-limited.json
```

Without `--multi-single`, count 1 intentionally uses the native one-to-one
baseline. With it, count 1 exercises the scaled parent and scheduler too.
`--timeout` bounds each case (default 180s). Subprocesses are reaped even on
failure. Fixture sizes are bounded to 800 MiB and counts to 20; the largest case
uses about 16.4 GiB of temporary disk space. Run cases sequentially to reduce
contention. CSV accompanies every JSON report. `--relay HOST:PORT` can select an
explicit controlled external relay; no public relay is selected automatically.
Delay/loss emulation is N/A in these Windows measurements because no network
emulator was available; an externally shaped relay can be supplied with that flag.
Actual TCP/IP bytes/retransmissions and disk-vs-encryption CPU attribution are
N/A; application data-frame bytes and sampled process CPU are recorded separately.

## Measured results

All completed cases below passed every destination SHA-256 check. Raw reports:

- [Phase 03 baseline](benchmarks/phase03-baseline.json) / [CSV](benchmarks/phase03-baseline.csv).
- [Phase 03 800 MiB baseline](benchmarks/phase03-baseline-large.json) / [CSV](benchmarks/phase03-baseline-large.csv).
- [Phase 04 unlimited](benchmarks/phase04-unlimited.json) / [CSV](benchmarks/phase04-unlimited.csv).
- [Phase 04 8 MiB/s](benchmarks/phase04-limited.json) / [CSV](benchmarks/phase04-limited.csv).

Baseline 1/2/5 ran before scheduler changes, using the retained phase 03 binary. Its default relay admission limits were sufficient for those cases. Candidate fixtures use the explicit loopback admission settings above.

### 800 MiB per receiver, unlimited payload rate

Time includes startup and verification. RSS and CPU are sampled sender-process values; CPU seconds may exceed wall seconds across threads.


| Build/mode | Receivers | Wall s | Aggregate MiB/s | Mean/receiver MiB/s | Sender RSS MiB | Sender CPU s | Sampled Go peak |
| --- | --- | --- | --- | --- | --- | --- | --- |
| phase03 native | 1 | 2.900 | 275.85 | 275.85 | 24.80 | 1.766 | N/A |
| phase03 multi | 2 | 5.644 | 283.51 | 141.75 | 26.91 | 4.750 | N/A |
| phase03 multi | 5 | 8.921 | 448.40 | 89.68 | 27.45 | 12.984 | N/A |
| phase04 native | 1 | 3.958 | 202.13 | 202.13 | 25.00 | 1.812 | N/A |
| phase04 multi | 2 | 4.967 | 322.10 | 161.05 | 26.97 | 6.031 | 18 |
| phase04 multi | 5 | 6.207 | 644.42 | 128.88 | 28.25 | 15.234 | 36 |
| phase04 multi | 10 | 14.568 | 549.13 | 54.91 | 30.13 | 29.781 | 66 |
| phase04 multi | 20 | 37.234 | 429.71 | 21.49 | 34.41 | 67.281 | 126 |


### Short fixtures, unlimited payload rate

Small = 128 × 16 KiB (2 MiB/receiver). Native one-to-one is used for count 1.


| Fixture | Receivers | Wall s | Aggregate MiB/s | Sender RSS MiB | Sender CPU s | Sampled Go peak |
| --- | --- | --- | --- | --- | --- | --- |
| 8 MiB | 1 | 0.268 | 29.85 | 23.10 | 0.109 | N/A |
| 8 MiB | 2 | 0.277 | 57.67 | 26.46 | 0.172 | 14 |
| 8 MiB | 5 | 0.364 | 110.02 | 28.05 | 0.328 | 30 |
| 8 MiB | 10 | 0.485 | 164.94 | 28.87 | 0.453 | 59 |
| 8 MiB | 20 | 0.684 | 233.79 | 37.30 | 0.766 | 115 |
| small | 1 | 0.533 | 3.76 | 25.78 | 0.156 | N/A |
| small | 2 | 0.699 | 5.72 | 26.13 | 0.438 | 16 |
| small | 5 | 0.847 | 11.80 | 27.42 | 0.797 | 31 |
| small | 10 | 2.023 | 9.89 | 31.29 | 1.328 | 63 |
| small | 20 | 2.943 | 13.59 | 40.12 | 3.031 | 117 |


### Shared 8 MiB/s budget, 8 MiB/receiver

All five counts use the multi scheduler, including count 1. Each run verified `payload_bytes <= 65536 + (8 << 20) * elapsed_seconds`, bounded queue/window sizes and zero final pending/granted chunks.


| Receivers | Wall s | Aggregate MiB/s | Mean/receiver MiB/s | Receiver duration min–max s | Peak active | Final queue/in-flight |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1.254 | 6.381 | 6.381 | 1.140–1.140 | 1 | 0 / 0 |
| 2 | 2.311 | 6.923 | 3.461 | 2.135–2.195 | 2 | 0 / 0 |
| 5 | 5.286 | 7.567 | 1.513 | 5.154–5.217 | 5 | 0 / 0 |
| 10 | 10.275 | 7.786 | 0.779 | 9.776–10.148 | 10 | 0 / 0 |
| 20 | 20.323 | 7.873 | 0.394 | 19.428–20.066 | 20 | 0 / 0 |


The 20 × 800 MiB run uploaded 16,777,216,000 native payload bytes and 16,799,744,000 application data-frame bytes. Its sampled sender goroutines peaked at 126 and settled to 7; final queued/in-flight bytes and active children were zero. Final heap was 5.87 MiB. Windows handle peaks are in CSV; the separate live-parent outage test checks File/socket handles after cleanup.


Large-file throughput does not grow monotonically with receiver count. Short-file numbers include substantial per-file/startup work; attributing that cost specifically to CPU, disk, relay or encryption requires separate profiling. Aggregate endpoint CPU and sender CPU are in JSON, but these loopback counters alone do not identify one dominant bottleneck. The native one-to-one variation between runs also demonstrates background/cache effects; these samples do not establish a causal speedup from the scheduler.


Payload `8 MiB` SHA-256: `9353ffd5531e81b2a05e292ea9b9b747b484e4c41de95362a6b935151eefb809`.


Payload `800 MiB` SHA-256: `f90cc55d4b4056fcb19eeb33b4b4ce4f92d376389e11d54479d27e9cef572aed`.


Scheduler-only microbenchmark: `4079 ns/op`, `200 B/op`, `4 allocs/op` (266330 iterations, Windows amd64 / i9-11950H). It times permit handoff/release only; disk, encryption, network and checksums are absent. It is not a croc transfer-throughput measurement.


Validation: focused race tests passed for croc/tcp/cli/termui/comm; store/storeclient/storecrypto passed; vet passed. Real outage/restart under the common budget, legacy 2/5/1-receiver CLI E2Es and lifecycle cancellation/late-join E2Es passed. Full-suite Windows failures are listed below.


## Validation

```sh
go test ./... -timeout 3m
go test -race ./src/croc ./src/tcp ./src/cli ./src/termui ./src/comm -run 'TestMulti|TestBundleProgress|TestReconnect|TestRequestedChunkQueueHonorsResumeRanges|TestWriteReportsPartialFrameBytesOnDisconnect' -count=1 -timeout 120s
go test ./src/store ./src/storeclient ./src/storecrypto
go vet ./src/croc ./src/cli ./src/tcp ./src/termui ./src/comm
go test ./src/croc -run '^$' -bench '^BenchmarkMultiScheduler' -benchmem -count=1
go build -race -o bin/croc-phase4-race.exe .
python -B scripts/multi_resume_e2e.py --binary bin/croc-phase4-race.exe --rate 4MiB/s
python -B scripts/multi_e2e.py --binary bin/croc-phase4-race.exe
python -B scripts/multi_lifecycle_e2e.py --binary bin/croc-phase4-race.exe
```

The deterministic dispatcher tests prove equal turns across twenty ready lanes,
bounded backpressure, and progress after a blocked lane recovers. Mixed 1-byte /
32-KiB frames cannot starve the larger quantum. Timed tests enforce a 4 MiB/s
shared bucket across five receivers and a 2 MiB/s global / 256 KiB/s per-receiver
hierarchy. Cancellation tests exhaust a bucket, interrupt its waiter and race
100 acquire/cancel operations, checking empty queues, returned windows and
goroutine cleanup. A partial-write test checks exact application byte accounting.

A native encrypted-data integration test gives one receiver eight completely
stalled `net.Pipe` streams and three receivers draining normally. The three fast
receivers finish with matching SHA-256 while the slow peer holds exactly two
grants and six queued requests. Cancelling it drains every worker and counter.
Real relay tests exercise twenty concurrent allocations, slot reuse, over-capacity
rejection and clear rejection of old relay capability. Full subprocess benchmarks
verify complete 20-client transfers through a real private relay.

The phase 03 outage/restart E2E also runs under a 4 MiB/s common budget and native
2 MiB/s per-receiver policy. B/C alternate outages, C restarts from its encrypted
checkpoint, identities persist, and D remains on attempt 1. The test also checks
duplicate tokens, zero-byte files, 24 small files, empty folders, a 100%-present
receiver and source File/socket handle recovery (9 before, 10 after; allowance 2).
Go cached Event handles are reported separately. Payload SHA-256 remains
`c788c5cecb7945bb055fda77108c62e99a2827dd8806132c4302544e4967f4fa`.

Focused/race, store, vet and real E2E outcomes are recorded with the measured
results above. Full `go test ./...` was executed and retains the Windows baseline
failures from phases 01–03: CLI POSIX permissions / Unix SSH message expectation;
croc symlink privileges; installer `/bin/bash`, permissions and release-artifact
assumptions; utils rename of an open directory. No full-suite success is claimed.

Exact existing failures in this run:

- `src/cli`: `TestBestPublicRelayCacheUsesAddressAndCurrentPoolOrder`
  (Windows 0666 versus POSIX 0600) and `TestFormatUnixSSHCodeMessage`
  (Unix environment syntax expectation).
- `src/croc`: `TestCrocSymlink`, `TestReceiveStdinNamedFileCollision`
  (Windows symlink creation privileges).
- `src/install`: `TestInstallerInstallsVerifiedPair`,
  `TestInstallerDeterminesLatestVersion`, `TestInstallerLatestVersionFailures`
  (missing `/bin/bash`), `TestLinux32BitTargetsRemainInInstallerAndReleaseBuilds`
  (platform/line-ending release-artifact assumptions), and `TestStampVersion`
  (Windows 0666 versus POSIX 0640).
- `src/utils`: `TestUnzipThroughOpenedRootResistsDestinationReplacement`
  (Windows cannot rename the open receive directory).

## Files and remaining scope

New `src/croc/multi_scheduler.go` and tests provide the scheduler, rate parser,
metrics and quantitative fairness/resource coverage. `multi.go` owns its lifecycle,
and `croc.go` integrates permits around existing encrypted data writes. `src/cli`
and `src/termui` expose limits and aggregate metrics. `src/tcp/multi.go` / `tcp.go`
add explicit scaled capability and bounded allocation policy; `src/comm` preserves
partial writes for counters. The benchmark harness, raw CSV/JSON, resume harness
option, README and this report complete the reproducible workflow.

No global scheduler changes store mode, receiver PAKE or checkpoint cryptography.
No multicast, swarm, relay plaintext storage, sender-restart persistence, public
service, web dashboard or adaptive runtime rate controller is introduced.
Future work can profile CPU/disk/relay separately and repeat measurements on real
hosts with controlled network impairment; it should start from these recorded
conditions rather than assume that increasing receiver count increases throughput.
