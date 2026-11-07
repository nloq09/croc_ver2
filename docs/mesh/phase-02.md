# Mesh phase02: implementation and validation

Base `329fe29413cb09adc780aeea9df206f806a7b47f`; branch
`feat/mesh-peer-discovery-security`, module `github.com/schollz/croc/v11`,
Go1.27.3. No dependency, release tag or manifest/checkpoint version changed.

Audited `go.mod`, README, CLI, `src/croc/{mesh,multi,multi_recovery}`, TCP parent/
room admission, `src/comm`, `src/message`, `src/crypt`, `src/pakekey`, phase01
manifest/chunk/state/provider and previous test reports. Existing multi and
authenticated manifest support were verified; no missing multi implementation
was invented. Phase01 core races passed before changes.

See [control-plane design and security](control-plane.md) for the protocol, threat
model, cryptographic binding, quotas and lifecycle. Phase02's new command is
independent of file transfer: it exercises an actual sender authority and actual
peer sessions while preserving existing `send --mesh` behavior. Proposed flags
`send --max-peers`, receive `--seed` and `--mesh-relay-only` were not added to file
transfers and must not be presented as working syntax.

## Actual CLI (PowerShell, separate terminals)

Set the same private `CROC_PASS` in all terminals; start an upgraded self-host
relay. Values below are placeholders. Keep the relay on a private/test network.

```powershell
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
.\bin\croc.exe relay --host 127.0.0.1 --ports 9009,9010 --source-join-limit 256 --max-pending-handshakes 128 --max-pending-handshakes-per-source 128
```

Authority terminal (hashes the file; sends no file content):

```powershell
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
.\bin\croc.exe --relay 127.0.0.1:9009 mesh-control --listen dataset.bin --max-peers 3 --duration 90s
```

Copy the displayed `m2-...` invitation into three peer terminals. Each uses the
same relay password and invitation. Seed consent is optional; this example also
demonstrates revoking it while keeping membership:

```powershell
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
$env:CROC_SECRET = 'm2-PASTE_INVITATION_HERE'
.\bin\croc.exe --relay 127.0.0.1:9009 mesh-control --seed --stop-seed-after 5s --max-peers 3 --expect-peers 2 --duration 20s
# Other peers: omit --seed and --stop-seed-after.
```

The command requires explicit relay, accepts invitations only from `CROC_SECRET`,
uses a bounded1–90s lifetime (default30s), and reports only peer/link/heartbeat/
metadata counts and seed consent. `--expect-peers` requires actual confirmed
links and authenticated heartbeat/metadata, not just registry membership.
`m1-` file invitations and `m2-` control invitations are not interchangeable.

## Implemented APIs and files

- `src/meshcontrol/session.go`: native framed PAKE/key confirmation, confirmed
  channel ID, directional HKDF/AES-GCM, sequence/size/deadline guards.
- `src/meshcontrol/coordinator.go`: `NewInvitation`, `Listen`, `Coordinator.Peers`
  implementing phase01 `mesh.PeerCoordinator`, `Members`, `RevokePeer`, `Close`;
  single-use signed admission, signed pair tickets, TTL/rate/quota cleanup.
- `src/meshcontrol/peer.go`: `Join`, `Snapshot`, `Identity`, `RevokeSeed`,
  `CanSeedChunk`, `Leave`, `Close`; real pairwise HELLO/metadata/heartbeats.
- Focused core/security/authority tests cover real three/five-peer relay sessions,
  hostile inputs, lifecycle, key isolation and permission gates.
- `src/pakekey/pakekey.go`: adds two domain-separated mesh purposes without
  changing existing purpose strings or PAKE protocol version.
- `src/codephrase` and CLI guards reserve `m2-` for control, rejecting accidental
  legacy file send/receive before relay selection rather than downgrading it.
- `src/mesh/chunks.go`: immutable `VerifiedChunkSet.Identity()` for exact-manifest
  permission binding; existing chunk verification behavior is unchanged.
- `src/cli/mesh_control{,_test}.go` plus command registration, new bounded
  `scripts/mesh_control_e2e.py`, README and CI wiring complete the runnable path.

## Reproducible validation

```powershell
go test -race -timeout 3m ./src/mesh ./src/meshcontrol ./src/pakekey
go test -race -timeout 3m ./src/croc ./src/tcp ./src/cli ./src/message ./src/tailcattransport -run 'Test(Connection|Multi|Mesh|Relay|Tailcat|Staged|SelfHosted|LocalPinnedTLSBootstrap)'
go test -timeout 5m ./...
go vet ./src/meshcontrol ./src/mesh ./src/pakekey ./src/cli
go fix -diff ./...
go build -o bin/croc-mesh02.exe .
python -B scripts/mesh_control_e2e.py --binary bin/croc-mesh02.exe --output mesh-control-results.json
python -B scripts/multi_e2e.py --binary bin/croc-mesh02.exe --resume
python -B scripts/mesh_e2e.py --binary bin/croc-mesh02.exe --fixture bin/transport-fixture.exe --output mesh-regression.json
```

The private TLS transport fixture is built with
`go build -o bin/transport-fixture.exe ./scripts/transport-fixture` for the final
phase01 regression command. Control-plane E2E needs no TLS/direct fixture.

Observed on Windows11, Go1.27.3, Python3.14.2:

```text
PASS: three real CLI peers, three distinct confirmed pair links, authenticated metadata/heartbeat
PASS: wrong invitation rejected; seed revoked with membership retained; zero receiver files
Fixture SHA256 (manifest only, no file transfer): f641918c9e1df502725e2d271fc5af091bca540d58bf4094c424dc222e3cb551
```

Raw process evidence: [three-peer CLI control](control-e2e-windows.json),
[race-instrumented CLI control](control-e2e-race-windows.json), and
[phase01 file/transport regression](control-file-regression-windows.json). The
fixture hash identifies only the authority's source fixture, not file-transfer
proof: phase02 exchanges zero file bytes and creates zero receiver files.

Core tests passed with `-race`: three real peers/three pair links, five concurrent
peers/ten links, signed one-use grant, expiry and pending cleanup, wrong channel,
replayed offer/ciphertext, forged ID/permission/signature, cross-swarm and
cross-link key/ciphertext confusion, direction reflection, wrong secret, version,
oversize headers, blocked/cancelled reads, leave/rejoin, sender revocation,
pair-ticket renewal, membership expiry, seed revoke and relay shutdown.
Relay shutdown cancels only the relay's separate context; participant contexts
remain live, so the test proves network-loss detection rather than cancelling
the receivers along with the relay. Five repeated `-race` runs of this separate
relay-drop test passed in 6.355s.
Five repeated core race runs with `GOMAXPROCS=2` passed (68.286s); no data race
was reported. Existing PAKE purposes and phase01 core/loopback tests also passed.
Relevant native croc/TCP/CLI/message/Tailcat race regressions passed, as did vet
and an empty `go fix -diff ./...`. The existing process harness passed ordinary
single and 1/2/5-receiver resume transfers. Phase01 compressed/raw-existing-block,
hybrid-auto and actual private-fixture Tailcat-direct file E2Es passed; B/C each
verified 68 chunks and full SHA256. Those file hashes are recorded in the linked
JSON and remain the phase01 fixture hashes. Native one-to-one Tailcat bundle
transfer and direct-selection tests passed; those unit adapters are not a WAN
or NAT throughput claim.

`go test ./...` ran on Windows. New meshcontrol/mesh/pakekey packages passed;
the known platform failures from phase01 remain: CLI relay-cache POSIX permission
and Unix SSH command expectations; croc symlink privilege/stdin filename case;
installer `/bin/bash`, release targets/line-ending/stamping expectations; utils
open-directory replacement. Exact names are listed in [phase01](phase-01.md).
No full local Windows green claim is made.

During development, real E2E caught native waiting-room keepalive handling and
verbose logging on the new CLI path. Handshakes now skip only the bounded exact
native marker, and the CLI sets normal logging before network operations while
rejecting verbose overrides. Five-loopback setup also needed an explicitly
larger private-relay source join quota; public defaults were not changed.

CI adds meshcontrol/PAKE races and the three-process control E2E on the existing
Linux/Windows/macOS matrix. The new E2E runs before the existing phase05 mixed
direct-failure fixture, so an unrelated fixture failure cannot hide phase02
evidence. Workflow configuration is not a claim that a remote run passed.

## Migration and next phase boundary

New capability `mesh-control-v1`, native PAKE purposes `mesh-admission-v1` and
`mesh-pair-v1`, and `m2-` invitation namespace fail closed. Old relays without
scaled multi capability are rejected; no public relay capability is assumed.
Native single/multi file protocol, encryption and checkpoints are unchanged.
Stopping the command removes its live control state. No mesh credentials are
persisted and no sender restart recovery is promised.

Next phase can consume the existing trusted manifest, pair tickets, verified
chunk permission gate and coordinator interface. It still needs authenticated
chunk request/serve, per-peer quotas and verified disk reads before seeding.
Discovery, metadata or a seed flag alone must never be treated as file delivery.
No receiver-to-receiver file transfer or subsequent phase is implemented here.
