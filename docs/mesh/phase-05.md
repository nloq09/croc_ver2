# Mesh phase05 implementation and validation

Base commit `761f2f9a3b4ce4b98b7de84665680b7da8e3c641`, branch
`feat/mesh-scaling-production`; module `github.com/schollz/croc/v11`, Go1.27.3.
The phase04 core race baseline passed before edits (meshcontrol13.700s,
meshexchange74.489s). No dependency, release version or tag change is included.

## Audit and implementation

Reviewed actual `go.mod`, README, CLI parsing, native croc file/multi/recovery/
upload code, TCP/Comm/message framing, Tailcat exports, mesh/control/exchange,
receivefs, tests, Dockerfile, entrypoint and existing Compose/CI/harnesses.
Native one-to-one and Multi-Receiver already have independent PAKE clients;
multi has1MiB recovery blocks and a shared round-robin upload governor.
Native hybrid transport already supports real Tailcat direct/pinned TLS DERP,
with protocol/authentication failures excluded from network-only relay recovery.
Mesh04 has authenticated32KiB chunks, persistence/churn and a tested upload
adapter, but only32MiB/10 receivers, a full pair graph and tick-driven requests.
No separate Delta Transfer/adaptive Smart Transfer subsystem was found.

The new opt-in `m4-`/`mesh-chunks-v2` mode raises only the negotiated exchange
limits:2GiB/65,536 chunks,8MiB paged signed manifest,20 receivers and at most
30minutes. Legacy m3 keeps its32MiB/10-peer bounds and original traffic keys.
The existing manifest/chunk format and receivefs/PAKE/AEAD/governor are reused.
Payload keys are capability-domain separated and counter nonces continue the
session sequence. v2 has a hard400,000 packets/direction; m2/m3 remain10,000.
No unauthenticated fallback from m4 to older file modes is introduced.

The CLI selects a bounded degree-four ring, omits non-seeding pairs and sizes
admission burst/rate for20 participants while retaining pending/total quotas.
Large schedulers rotate512 candidates instead of rescanning the entire manifest
for every permit. Active-owner maps bound timeout processing; a remaining count
avoids repeated completion scans. Availability/failure/backoff/circuit/endgame
rules remain in force. A single-slot wake channel starts m4 requests promptly
after incoming data instead of imposing the legacy20ms poll ceiling; full
bitfields coalesce large-swarm HAVE announcements. Source/receiver mutable state
remains independently owned. Per-link workers are configurable1–4, with the
existing shared/per-link payload budgets and bounded queues/transactions.

Observed during implementation: the actual33MiB A/B/C test dropped from19.53s
to3.11s after replacing the tick ceiling in m4. This is a local test observation,
not a WAN throughput promise. Three independent scheduler microbenchmarks per
size are recorded in [raw output](benchmarks/windows-scheduler.txt).

## API/files and actual CLI

- `meshcontrol/chunks.go`, `session.go`, `coordinator.go`, `peer.go`: capability/
  invitation/key-domain/packet budgets, ring/roster/admission bounds, actual
  framed-ciphertext counters and inherited signed authorization/expiry.
- `meshexchange/protocol.go`, `endpoint.go`, `scheduler{,_large}.go`,
  `resilience.go`: negotiated limits, paged bootstrap, bounded scheduler/wake,
  worker configuration, recovered-state counters and redacted resource metrics.
- `croc/mesh_budget.go`: extend the existing native budget adapter to20 links;
  no new bandwidth algorithm or shared mutable file Client.
- `tcp/traffic.go`, `tcp.go`: opt-in accepted-socket byte/connection counters,
  including actual reads/partial writes and close-once accounting. Disabled
  metrics keep the original connection path. CLI exposes `relay --metrics`.
- `cli/mesh_transfer.go`, native CLI/codephrase guards/tests: `--scalable`,
  `--mesh-max-peers` alias, `--seed-concurrency`, `--metrics=false`,
  `--mesh-relay-only` plus contextual duration/capacity help and m4 protection.
- `scripts/mesh_benchmark.py`, `mesh_demo.py`, scaling/fuzz/counter tests,
  `compose.mesh.yml`, isolated netem lab image/Compose, secret-file entrypoint,
  new CI gates and mesh operations/benchmark/release documentation complete it.
  `.gitattributes` preserves LF for the container entrypoint on Windows checkout.

Copyable end-user commands are in [operations](README.md). Existing `send --mesh`
still means the native manifest foundation, not receiver-to-receiver serving.
Mesh peer direct/DERP is explicitly unsupported; `--mesh-relay-only=false`
returns an actionable error. The native Tailcat adapter design and what was
actually tested are distinguished in the operations document.

## Reproduce tests and measurements

```powershell
go test -race -timeout 5m ./src/mesh ./src/meshcontrol ./src/meshexchange ./src/pakekey ./src/tcp
go test -race -timeout 4m ./src/croc ./src/cli ./src/message ./src/tailcattransport ./src/codephrase -run 'Test(Connection|Multi|Mesh|Relay|Tailcat|Staged|SelfHosted|LocalPinnedTLSBootstrap)'
go test -timeout 5m ./...
go vet ./src/mesh ./src/meshcontrol ./src/meshexchange ./src/cli ./src/tcp ./src/croc
go fix -diff ./...
$env:GOMAXPROCS = '2'
go test ./src/meshexchange -run '^$' -fuzz FuzzChunkCodec -fuzztime 10s
go test ./src/mesh -run '^$' -fuzz FuzzManifest -fuzztime 10s
Remove-Item Env:GOMAXPROCS
go build -o bin/croc-mesh05.exe .
go build -o bin/transport-fixture.exe ./scripts/transport-fixture
python -B scripts/mesh_demo.py --binary bin/croc-mesh05.exe --output mesh-demo.json
python -B scripts/mesh_benchmark.py --binary bin/croc-mesh05.exe --fixture bin/transport-fixture.exe --counts 2,5,10,20 --sizes 100000000 --modes single,native_relay,native_direct,mesh_baseline,mesh --repeats 3 --timeout 600 --output benchmark-100MB.json
```

Every successful process sample checks complete file SHA256; archive-adapted
small-file samples additionally check every member. The harness owns a private
relay and separate processes, bounds admission, time, sockets, meter threads,
resources and deterministic cleanup. Native direct samples assert actual
`tailcat-direct` completion routes. Relay TCP counters cover both ports,
including handshakes/ciphertext, and are separate from data-frame/payload counts.
No1GiB test file or invitation/log is committed. See [benchmark methodology and
raw results](benchmark.md) for all sizes/profiles/repetitions and exact hashes.

The recorded benchmark/demo set has109 successful samples:51 at100MB,
30 delay/asymmetry/churn/cold-start/constrained profiles,15 small-file archive
samples,6 constrained100MB,6 at1GB and one A/B/C/D demo. All destination hashes
match. At100MB/20 recipients mesh reduces median source payload77.43% and wall
time from61.358s native relay to34.984s, but relay ingress increases about42%.
At1GB/2 recipients mesh is slower (200.148s versus67.204s) despite25.79% source
payload offload. Three repeats are descriptive, not stable p95/tail estimates.
Another12 actual Linux/Docker netem samples cover configured1%/5% loss and25ms
relay-egress delay, with all hashes matching and kernel drop counters retained.

Local fuzz ran with2 workers:127,260 codec and144,541 manifest executions,
no crash. Core/new TCP counter races passed (meshexchange113.677s), followed by
native/multi/CLI/message/Tailcat/codephrase races (croc16.840s). Additional
capability-key/m4-legacy-route tests passed. Vet and empty go-fix passed.

The existing real-process m3 crash/corrupt-resume, complete source-offline,
insufficient-availability and older-seeder interop cases also pass on the final
candidate: [raw regression](benchmarks/windows-m3-regression.json). The actual
older binary is clean phase04 base `761f2f9a` (the harness retains its historical
`previous_phase03` case label); it is not a mocked compatibility implementation.
The3,276,781-byte fixture SHA256 is
`bda0037425631059228f0808ce9153d55b35fd2d08ba1a7482264ecc749d4fa2`;
819,200 bytes are rehashed/recovered in the recorded resume case. Final vet and
empty `go fix -diff ./...` pass after the metrics lifetime/diagnostic edits.

Full Windows suite was executed; mesh/control/exchange and TCP passed. The
pre-existing platform failures remain as recorded in prior reports:

- CLI: `TestBestPublicRelayCacheUsesAddressAndCurrentPoolOrder`,
  `TestFormatUnixSSHCodeMessage`.
- Croc: `TestCrocSymlink`, `TestReceiveStdinNamedFileCollision` (symlink cases).
- Installer: `TestInstallerInstallsVerifiedPair`,
  `TestInstallerDeterminesLatestVersion`, `TestInstallerLatestVersionFailures`,
  `TestLinux32BitTargetsRemainInInstallerAndReleaseBuilds`, `TestStampVersion`.
- Utils: `TestUnzipThroughOpenedRootResistsDestinationReplacement`.

These include Windows symlink privileges, POSIX `/bin/bash`/line endings and
opened-directory replacement; a local all-green full suite is not claimed.
Docker Desktop Linux later became available. Production Compose build, two-port
health/password checks, `CROC_SECRET_FILE` m4 inference and inline/file conflict
rejection passed. Both actual netem loss profiles passed; see the raw Linux
JSON/CSV, environment and `qdisc.txt` in [benchmark results](benchmark.md).
The first image build exposed a missing Alpine Lightning CSS native module;
`npm ci --libc=musl` selects the matching locked optional module without changing
dependency versions. Raw benchmarks are excluded from the image build context,
also avoiding Docker/OneDrive reparse-file context errors observed locally.
The existing web dependency audit still reports2 moderate and1 high finding;
dependency remediation is outside this mesh change and remains a release review.

Local full Linux `go test -timeout 5m ./...` passes on Alpine3.24.4 with
Go1.27.3, Bash5.3.9, GCC15.2 and Info-ZIP6.0, non-root UID1000,4CPU/6GiB limits.
Core Linux `-race` also passes (meshcontrol13.539s, meshexchange99.123s,
TCP13.564s). [Raw validation](benchmarks/linux-validation.json) retains commands,
tool versions, source archive SHA256 and output. Go source is exact `5280278b`;
the follow-up changes only Docker/context and evidence/docs. Initial attempts
exposed Windows `git archive` CRLF conversion and BusyBox unzip's missing `-Z`;
the final full run uses `git -c core.autocrlf=false archive` and Info-ZIP.
Both environment corrections and the initial failures are recorded explicitly.

For implementation commit `5280278b`, [CI](https://github.com/nloq09/croc_ver2/actions/runs/42360855720),
[Multi transport](https://github.com/nloq09/croc_ver2/actions/runs/42360855721) and
[Mesh scaling gates](https://github.com/nloq09/croc_ver2/actions/runs/42360855677)
did not start any runner because GitHub reported account payments/spending limits.
No successful Actions conclusion is claimed and retrying cannot fix that account
block. Local Linux evidence is distinct from the pending multi-platform CI gate.

## Remaining limits and next work

This is an experimental release candidate, not a production/WAN certification.
Peer traffic is private-relay-only, one file at a time, at most2GiB; many-file
workloads use a labeled deterministic archive adapter. Payload token budgets do
not include JSON/base64/AEAD/IP overhead and are per process, not a host-wide QoS
policy. There is no adaptive download governor, automatic peer NAT traversal,
sender restart, offline admission, or native1MiB/mesh32KiB chunk-ID mixing.
Checkpoint lifetime remains five minutes after creation, so a very long
interrupted transfer needs a fresh directory after expiry. Sparse neighborhoods
can lack a link to the only complete seeder. Source-offline completion is bounded
by existing signed tickets and usable complete availability, never just claims.

Future work can review a separately negotiated native Tailcat pair-stream
adapter, large-file checkpoint lifecycle and native multi-file mesh against
these measured/security contracts. Follow [release gates](release-checklist.md)
before publishing. No next phase, release tag, public service or deployment is
automatically created by this change.
