# Mesh phase03 implementation and validation report

Base `8ce6059f950d3e54866ecab20688732557a04678`, implementation branch
`feat/mesh-chunk-exchange-scheduler`. Module remains `github.com/schollz/croc/v11`,
Go1.27.3. No dependency, release tag or version change. Phase01/02 core races
passed before changes. See [source audit, protocol and security](chunk-exchange.md).

## Actual CLI

This phase exposes `mesh-transfer`, a separate experimental single-file command.
It does not silently enable peer serving in native `send --mesh`, `mesh-control`
or ordinary file modes. One source authority supports1–5 receivers. Seed is
off by default. The single-file limit is1024 chunks /32MiB; directories, store
mode, persistent mesh resume and direct/NAT transport are not implemented here.

PowerShell, repository root, same private `CROC_PASS` in all terminals:

```powershell
# Terminal1: private upgraded relay.
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
.\bin\croc.exe relay --host 127.0.0.1 --ports 9009,9010 --source-join-limit 256 --max-pending-handshakes 128 --max-pending-handshakes-per-source 128

# Terminal2: A, sender/authority. It displays the new m3 invitation once.
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
.\bin\croc.exe --relay 127.0.0.1:9009 mesh-transfer --listen dataset.bin --max-peers 2 --duration 90s

# Terminal3: B, opt-in seeder. Keep it running after its file completes.
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
$env:CROC_SECRET = 'm3-PASTE_INVITATION_HERE'
.\bin\croc.exe --relay 127.0.0.1:9009 mesh-transfer --out received-B --seed --duration 60s

# Terminal4: C. Start after B says its file is verified/published.
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
$env:CROC_SECRET = 'm3-PASTE_SAME_INVITATION_HERE'
.\bin\croc.exe --relay 127.0.0.1:9009 mesh-transfer --out received-C --duration 40s
```

Completed non-seeders exit; seeded receivers remain until their deadline or
Ctrl+C. `--stop-seed-after 5s` can revoke seed while retaining the download.
Other implemented options: `--inflight`1–4 (default2), `--request-timeout`100ms–10s
(default2s), `--peer-grace`0–10s (default2s), `--duration`1–90s. Endgame is enabled
in the CLI. Existing output files are rejected and never overwritten. An explicit
self-host relay is mandatory; verbose LOGGER/debug, local and IP modes are rejected.
Invitations are environment-only, not positional arguments or persistent config.

## Changed APIs and files

- `src/meshexchange/protocol.go`: strict versioned Have/Bitfield/Request/Data/
  Cancel/NotFound/Ack/Reject/Ping frames and manifest-derived bounds.
- `store.go`: phase01 verified-bit/hash reuse, native receivefs temporary file,
  rehashed seeding reads, full-file verification and no-replace publication.
- `scheduler.go`: bounded `ChunkScheduler`, availability, ownership, rarest/load
  selection, peer preference, timeout/cooldown, rejection/retry and endgame.
- `endpoint.go`: `NewSource`, `NewReceiver`, authenticated manifest bootstrap,
  `meshcontrol.ChunkHandler`, peer workers, metrics, `Done`/`Err`/`Close`.
- `src/meshcontrol/chunks.go`: narrow negotiated handler/transport adapter, `m3`
  invitations, bounded data queues and payload-key transition. Coordinator and
  peer adapters sign capability into grants/tickets, multiplex source data, and
  delegate peer data only after existing PAKE/HELLO confirmation. Control-only
  mode keeps its original frame limit/format. Chunk mode uses counter nonces
  with separately derived payload keys; default control-mode keys are unchanged.
- `src/cli/mesh_transfer{,_test}.go`, command registration and `src/codephrase`
  reserve `m3-` to prevent accidental legacy downgrade. New protocol/security/
  scheduler/store/transfer tests, process harness, README/docs and CI complete it.

The parent/relay, original file transport, upload scheduler and checkpoints were
not rewritten. A sender-side peer snapshot race found during seed revocation was
fixed by copying the peer under its existing authority mutex before delegation.
ACK ordering was also corrected before freeing a request window; transient busy
responses no longer incorrectly erase a peer's availability.

## Reproduce tests

```powershell
go test -race -timeout 5m ./src/mesh ./src/meshcontrol ./src/meshexchange ./src/pakekey
go test -race -timeout 3m ./src/croc ./src/tcp ./src/cli ./src/message ./src/tailcattransport ./src/codephrase -run 'Test(Connection|Multi|Mesh|Relay|Tailcat|Staged|SelfHosted|LocalPinnedTLSBootstrap)'
go test -timeout 5m ./...
go vet ./src/meshexchange ./src/meshcontrol ./src/cli
go fix -diff ./...
go build -o bin/croc-mesh03.exe .
python -B scripts/mesh_exchange_e2e.py --binary bin/croc-mesh03.exe --output mesh-exchange.json
python -B scripts/mesh_control_e2e.py --binary bin/croc-mesh03.exe --output mesh-control-regression.json
python -B scripts/multi_e2e.py --binary bin/croc-mesh03.exe --resume
```

The exchange harness starts a real private relay and separate A/B/C processes.
It sends the same100-chunk binary fixture twice: with B seeding to C, then an
actual independent baseline with B/C seeding disabled. It checks both files,
settled source/peer write metrics, no leftover partial files and redacted receiver
status. All child processes/log files/private temporary directories have bounded
cleanup. No public endpoints, fake connected states or injected counters are used.

Observed on Windows11, Go1.27.3, Python3.14.2:

```text
PASS: A to B, real B to C DATA, 100 verified chunks, assembled SHA256 matches
peer_bytes_received 3276787
sender_bytes_saved 3276787
SHA256 0cfd3a03ef08d7432195f90d3a07db81ab7a219e6de8a346149c4bd44e9c757f
```

File size3,276,787 bytes,100 chunks, short final chunk. A->B verified payload
3,276,787; B->C verified payload3,276,787; C's source payload0. Measured A payload
is3,276,787 with seeding versus6,553,574 in the measured baseline. These are file
payload counts, not total encrypted wire bytes. No general savings/throughput
promise is made. Raw evidence: [process metrics](exchange-e2e-windows.json),
[race-instrumented process metrics](exchange-e2e-race-windows.json), and
[control-only compatibility](exchange-control-regression-windows.json).
The race-instrumented process run also passed: measured B->C payload and sender
savings were3,014,643 bytes each; C received the remaining262,144 bytes from A.
Timing changes the split; both modes verified the same complete SHA256.

Tests cover real binary A->B->C and independent baseline; corrupted DATA rejected
before write; changed local seed bytes refused; slow peer timeout/reassignment;
NOT_FOUND; early leave; DATA duplicate/reorder; zero/short-tail files; incorrect
IDs, offsets, lengths, bitfield bits, unknown fields and oversized frames; request
ownership, eight-attempt budget, controlled endgame/cancel, queue/window bounds;
no destination replacement before/after a publication race; partial cleanup;
seed consent and revocation while the receiver still downloads. Native control
tests cover admission forgery/replay/expiry, cross-swarm/link keys and relay loss.
Counter-mode tests inspect actual wire nonces, rotated directional keys and replay
rejection. Race tests passed after the snapshot fix. The revocation case additionally
passed10 repeated `-race` runs with2 CPUs (20.024s).
Native croc/TCP/CLI/message/Tailcat race regressions, vet and empty
`go fix -diff ./...` passed. Existing process single/1/2/5-receiver resume
transfers and the phase02 three-process control-only E2E passed on the new binary.

Full `go test ./...` executed on Windows. Mesh, meshcontrol and meshexchange
passed; the same platform-specific failures listed in [phase01](phase-01.md)
remain in CLI/croc/install/utils (POSIX/Unix expectations, symlink privilege,
`/bin/bash`, line endings and open-directory replacement). No local full-suite
green claim is made. CI runs the new core races and real exchange/baseline on
Linux/Windows/macOS, before the known phase05 mixed direct-fault fixture. A YAML
change is not evidence of a completed remote run; inspect the pushed commit's CI.

## Migration and remaining work

`mesh-chunks-v1` and `m3-` are explicit additions. Old data-incapable endpoints
fail closed before file chunks; old `m2` control and `m1` multi remain their
existing modes. There is no public relay change or release/tag creation.

This phase does not provide persistent swarm/partial recovery, receiver serving
after process exit, automatic integration into native multi-file transfer, NAT/
WAN measurements, source-independent completion or sophisticated global upload
rate policies. Future work can build on the authenticated chunk transport/store/
ownership contracts; no subsequent phase is automatically implemented.
