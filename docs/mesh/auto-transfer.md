# Experimental automatic native/mesh selection

`auto-transfer` selects a delivery mode before sending the requested file.
It uses the authenticated receiver count, seed consent, file size and configured
sender upload ceiling. Native selection means sender-only delivery over the same
verified chunk transport that mesh uses. Mesh also lets receivers serve chunks.
Both modes use one group room on an upgraded relay.

## Run

This fork defaults its group commands and `relay-check` to
`54.252.249.132:19009`. Use `CROC_RELAY` or `--relay host:port` to select a
different relay. Set `CROC_PASS` separately for a password-protected relay.

Build `go build -o bin/croc.exe .` on the clients and the relay host. Start the
upgraded relay and point every client at the same address. Use the same
`CROC_PASS` in all terminals if you set a relay password.

```powershell
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
.\bin\croc.exe relay --host 0.0.0.0 --ports 9009,9010
```

On the sender, set the address to the upgraded relay:

```powershell
Remove-Item Env:CROC_SECRET -ErrorAction SilentlyContinue
.\bin\croc.exe --relay YOUR_RELAY:9009 auto-transfer --listen dataset.bin --receivers 5 --max-upload-rate 4MiB/s
```

Each receiver uses an independent process/output directory:

```powershell
$env:CROC_SECRET = 'a1-PASTE_INVITATION_FROM_SENDER'
.\bin\croc.exe --relay YOUR_RELAY:9009 auto-transfer --out received-B --seed --max-upload-rate 1MiB/s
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
- Both modes start receivers in admission order, waiting only for each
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

The sender opens one group room. Each receiver joins it over one TCP connection.
The relay assigns routing IDs and forwards bounded frames to a destination ID.
The file engine runs in the same process and borrows this connection for its
authenticated sender and peer streams. The sender authorizes peer routing after
PAKE, and peers still validate signed tickets before exchanging chunks.

The planning stream uses confirmed PAKE, directional encryption, replay
sequences and a separate key domain. Groups admit up to 20 receivers, and
the relay still enforces per-IP and per-room admission limits.
The plan binds round, engine, fresh invitation, file size, basename, SHA256 and
chunk start inside the authenticated channel. The relay sees no plaintext plan,
sub-invitation or file. Invitation holders can deny service or lie about their
endpoint; bearer authorization is not per-user identity.

Only the a1 invitation is displayed. Normal cancellation stops the file engine,
closes the member connection and removes owned temporary files. Auto mode
supports a single file session with a live sender.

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

The functional harness checks six cases, 18 destination hashes and authenticated
receipts. Each case allows one relay admission per sender or receiver, even
when receivers serve chunks to each other. It also checks that sender-only mode
uses zero peer uploads. The stock-relay harness checks the upgrade error and
ordinary transfer compatibility.

[Earlier no-probe Windows measurements](benchmarks/auto-no-probe-windows.json)
used the previous transport.

Earlier measurements used separate probes and belong to previous policies:
[initial Windows](benchmarks/auto-selection-windows.json),
[initial Linux](benchmarks/auto-selection-linux.json),
[initial validation](benchmarks/auto-selection-validation.json),
[no-preload](benchmarks/auto-no-preload-windows.json),
[chunk spreading](benchmarks/auto-chunk-spreading-windows.json) and
[source speed selection](benchmarks/auto-speed-selection-windows.json).
Their former 10% offload / 25% predicted-time selection rule no longer applies.
