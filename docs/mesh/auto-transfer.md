# Experimental automatic native/mesh selection

`auto-transfer` selects one engine before sending the requested file, without
separate probe files or trial transfers. It uses the authenticated receiver
count, seed consent, file size and configured sender upload ceiling. Native
means Multi-Receiver over ordinary croc relay rooms, including a one-receiver cohort.
Mesh remains relay-only; neither mode implies a direct UDP/DERP route.
Ordinary `send` and native `--transport auto` keep their own behavior.

## Run

Build `go build -o bin/croc.exe .`. A public stock relay is selected automatically;
no separate relay process is needed. See [stock relay coordination](stock-relay.md)
for the protocol, public-relay limits and validation. An optional self-hosted
stock relay can be started as follows:

```powershell
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
.\bin\croc.exe relay --host 127.0.0.1 --ports 9009,9010
```

Sender with the default public relay (omit private password overrides):

```powershell
Remove-Item Env:CROC_SECRET -ErrorAction SilentlyContinue
.\bin\croc.exe auto-transfer --listen dataset.bin --receivers 5 --max-upload-rate 4MiB/s
```

Each receiver uses an independent process/output directory:

```powershell
$env:CROC_SECRET = 'a1-PASTE_INVITATION_FROM_SENDER'
.\bin\croc.exe auto-transfer --out received-B --seed --max-upload-rate 1MiB/s
```

Omit `--seed` to receive without contributing uploads. Sender waits for exactly
`--receivers` authenticated participants; `--join-timeout` defaults to 2 minutes.
Once that cohort is complete, discovery closes and further joins are rejected;
existing authenticated planning connections stay active through completion.
Use the updated `auto-transfer` build on all endpoints. Ordinary receive and
`mesh-transfer` do not accept a1 invitations.

## Probe-free decision and transfer

- Choose native for fewer than 3 receivers, fewer than 2 consenting seeders, or
  a file below 1 MiB.
- For the remaining cohorts, if an upload cap is set, compute the native
  payload-time lower bound `receivers * file_bytes / cap_bytes_per_second`.
  Choose native if this is below 2 seconds; otherwise choose mesh.
- With no configured cap (`0`), eligible cohorts choose mesh with reason
  `seeded_cohort_no_probe`. Unlimited is an unknown capacity, not a measured
  bandwidth. This is a heuristic, not proof that mesh is the fastest engine.
  Mesh may still get all bytes from sender if peers add no useful availability.
- There is exactly one `RUN`, at round 1, for the requested file. The former
  `--probe-small-bytes` and `--probe-large-bytes` flags are removed. No random
  probe files, paired engine rounds, `probe` or `probe_seconds` events remain.
  New receivers reject old probe plans and extra rounds before starting an engine.
- Both engines start receivers in admission order, waiting only for each
  `STARTED` acknowledgment. No receiver must finish before another starts.
- Mesh receivers get cyclic starts at
  `floor(receiver_index * chunk_count / receiver_count)`. For 64 chunks and four
  receivers, starts are 0/16/32/48. This spreads initial requests without exclusive
  chunk ownership: every receiver can wrap around and fetch any missing chunk.

Status JSON contains the selection reason, optional
`native_payload_lower_bound_seconds`, source payload progress and completion
counters. The lower bound excludes startup, receiver/relay bottlenecks and
verification; it is not a predicted native finish time. No native/mesh ETA is
fabricated without measurements. Selection happens once; there is no engine
switch or re-download during the file.

Round seconds include source startup, receiver admission, verification and file
publication. They exclude the initial cohort wait and later metric settling /
engine cleanup. All mesh traffic still crosses the selected relay and may
increase its total traffic even when sender payload is reduced.

## Source speed selection and fallback

Inside mesh, verified requested-file chunks train a local EWMA response-time
estimate (25% newest sample), including queue depth and failure penalties.
Sender competes with peers; peer identity has no absolute priority. An idle
source can be retried after 2 seconds using another needed chunk, within the
existing request window. These real-file requests are not separate probe files.
See the [shared scheduler policy](chunk-exchange.md#request-scheduler-backpressure-and-lifecycle).

Peer requests that miss `--request-timeout` (default 2s, bounds 100ms..10s) are
canceled, retired and reassigned; the peer enters cooldown. The authenticated
sender remains available for missing chunks or faster completion. These choices
keep the same mesh engine and PAKE/AEAD session boundaries. Integrity or
authentication failure stops the file rather than silently downgrading.

## Bounds, integrity and lifecycle

One regular file up to 2 GiB, at most 20 receivers, one file round. Source
symlinks and reserved private staging names are rejected. Default whole-session
duration is 30 minutes and file-round deadline 5 minutes; `--duration` is bounded
10s..30m and `--round-timeout` 5s..30m. Set compatible limits at all endpoints.
Sender upload defaults to unlimited; consenting receiver upload defaults to
1MiB/s unless configured. These are per-process payload limits, not host QoS.

The a1 rendezvous reuses scaled relay allocation and `meshcontrol.Handshake`:
confirmed PAKE, directional encryption, strict framing and replay sequences.
Allocation/room/key bindings use a separate auto-transfer domain. At most 20
pending handshakes, 100 allocations and bounded 16KiB planning frames are allowed.
The plan binds round, engine, fresh invitation, file size, basename, SHA256 and
chunk start inside the authenticated channel. The relay sees no plaintext plan,
sub-invitation or file. Invitation holders can deny service or lie about their
endpoint; bearer authorization is not per-user identity.

Subprocesses reuse the current executable's native/m4 engines with private
configuration directories and credential environment variables. Readiness logs
are consumed privately; only the a1 invitation is intentionally displayed once.
Do not publish that line. Normal cancellation kills and joins children and
removes owned temporary files. Hard kills are not crash/resume: children can
remain until their bounded deadline and private temp files may need cleanup.
No offline new admission or automatic source restart is provided.

Each receiver checks full expected SHA256 in a private temporary directory. The
destination root is pinned at startup, so directory replacement cannot redirect
publication. Root-scoped staging is rehashed and synced before atomic
`receivefs.PublishNew`; existing targets, including racing targets, are never
replaced. Temporary receiving/staging copies of the actual file are still
required. Auto mode does not persist a resumable controller checkpoint.

## Verify

```powershell
go test -race -timeout 90s ./src/autotransfer ./src/cli ./src/meshexchange -run 'Test(Auto|SchedulerSpeed|SchedulerChunkSpreading|SchedulerSpread|ColdCohort|MeshSpeed|MeshSlowSeeder|LargeSchedulerSlow)' -count=1
go vet ./src/autotransfer ./src/cli ./src/meshexchange
go fix -diff ./...
go build -o bin/croc-auto.exe .
python -B scripts/auto_transfer_e2e.py --binary bin/croc-auto.exe --output auto-no-probe.json
```

The Windows functional harness passes six cases and checks all 18 destination
hashes and authenticated receipts: small cohort, no seed consent, constrained
sender with actual mesh offload, small file, short native payload budget, and
mesh with an unlimited/unknown sender cap. Every case asserts one requested-file
round and zero separate probe events. The constrained 2MiB/four-receiver/128KiB/s
run took 22.37s for the file round, 23.06s from sender launch through receiver
shutdown, with 2,949,120 source payload bytes and 5,734,400 peer payload bytes.
These are single local observations, not a repeated speed benchmark.
Raw results: [no-probe Windows cases](benchmarks/auto-no-probe-windows.json).

Targeted automatic-transfer races and static checks pass locally. The dedicated
Automatic distribution workflow covers Linux, Windows and macOS; inspect its
actual outcome before claiming CI passed.

Earlier measurements used separate probes and belong to previous policies:
[initial Windows](benchmarks/auto-selection-windows.json),
[initial Linux](benchmarks/auto-selection-linux.json),
[initial validation](benchmarks/auto-selection-validation.json),
[no-preload](benchmarks/auto-no-preload-windows.json),
[chunk spreading](benchmarks/auto-chunk-spreading-windows.json) and
[source speed selection](benchmarks/auto-speed-selection-windows.json).
Their former 10% offload / 25% predicted-time selection rule no longer applies.
