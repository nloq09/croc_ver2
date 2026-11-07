# Mesh phase04: churn, verified restart and interoperability

Base: `6d02689856ab3a6d6eef0e4365d62788727a9cfe`, branch
`feat/mesh-churn-resume-interop`. Module stays `github.com/schollz/croc/v11`,
Go1.27.3. No dependency, release version or tag change.

## Source audit and choices

Audited actual `go.mod`, README, CLI parser, `src/croc`, `src/tcp`, `src/comm`,
`src/message`, `src/receivefs`, mesh01/02/03 and their tests. Ordinary transfer
still uses native PAKE/AEAD and its original file flow. Native Multi-Receiver
already has independent clients, lifecycle, encrypted recovery checkpoints,
1MiB resume hashes and a shared round-robin upload scheduler. Mesh03 has
sender-authenticated32KiB chunks and live signed pair tickets, but originally
removed partials on close and ended all links when the sender disconnected.

No separate Delta Transfer or adaptive Smart Transfer subsystem was found.
Existing native resume already reuses verified local blocks; its1MiB IDs and
mesh32KiB IDs are not interchangeable. Mesh reuses its existing manifest/hash
verification, native receivefs containment/publication, control PAKE and tickets.
The small `croc.MeshUploadBudget` adapter exposes the existing upload scheduler;
it does not copy a bandwidth algorithm or share mutable croc Clients. There is
no existing download governor to attach, and no new adaptive bandwidth project.

## Implemented CLI

All commands require an upgraded private relay. Use the same `CROC_PASS` in
each terminal and the sender's displayed `m3-...` invitation in `CROC_SECRET`
on each receiver. Invitations are environment-only, never process arguments.

```powershell
# Relay, terminal1.
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
.\bin\croc.exe relay --host 127.0.0.1 --ports 9009,9010 --source-join-limit 256 --max-pending-handshakes 128 --max-pending-handshakes-per-source 128

# A, terminal2. Keep this process alive to permit restart admission.
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
.\bin\croc.exe --relay 127.0.0.1:9009 mesh-transfer --listen dataset.bin --max-peers 5 --max-upload-rate 8MiB/s --duration 90s

# B, terminal3. Seed permission remains explicit.
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
$env:CROC_SECRET = 'm3-PASTE_INVITATION_HERE'
.\bin\croc.exe --relay 127.0.0.1:9009 mesh-transfer --out received-B --seed --continue-peers --duration 75s

# C, terminal4. After Ctrl+C/crash, repeat exactly this command and directory.
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
$env:CROC_SECRET = 'm3-PASTE_SAME_INVITATION_HERE'
.\bin\croc.exe --relay 127.0.0.1:9009 mesh-transfer --out received-C --resume --continue-peers --duration 75s
```

New flags are `--resume`, `--continue-peers`, `--max-upload-rate` (default1MiB/s
aggregate payload), and `--per-link-upload-rate` (default0/unlimited). The global
`--throttleUpload` is also honored as a per-link ceiling; the stricter specified
per-link limit wins. `0` explicitly disables a rate ceiling. Rates share the
native64KiB aggregate burst, round-robin grants and cancellation. This counts
uncompressed file payload, not JSON/base64/AEAD/TCP overhead. Very low rates
relative to a32KiB chunk/request deadline can time out; increase the bounded
`--request-timeout` or use a larger rate. In-flight request and serving queues
remain bounded while a rate permit waits.

`--max-peers` accepts1–10 receivers and must be set consistently on all endpoints
when using more than the default5. Single-file32MiB/1024-chunk limits, request
window1–4, request timeout100ms–10s, duration1–90s and opt-in seeding remain.
Sender options reject receiver-only resume, seed and continue-peers flags.

## Checkpoint and crash safety

`src/meshexchange/checkpoint.go` uses a domain-separated invitation-derived
AES-GCM key and random native AEAD nonces. Bounded16KiB encrypted checkpoints
live in the destination's private `.croc-mesh-resume/` directory. They include
version, swarm, manifest digest, file ID, path mapping, size, chunk policy,
verified bitmap and timestamps. They contain no join token, traffic key or
serialized mutable Client. Checkpoints expire five minutes after creation;
the sender's active session and fresh admission are still mandatory.

Data is synced before atomic checkpoint replacement through existing
`receivefs.WriteFileAtomic`. On restart, the original sender first performs
fresh PAKE, signs a fresh identity/lease and supplies the authenticated manifest.
Only then is local state opened. The store validates identity, policy, bounds,
timestamps and owned stage name, then rehashes every candidate chunk using the
existing `VerifiedChunkSet.Accept`. The checkpoint bitmap alone grants nothing.
Valid bytes are copied to a new exclusive stage, so two attempts never share a
mutable partial file. The new mapping is synced/published before retiring the
old stage. Persisted source/peer keys are never reused; network sessions and
request IDs restart independently. Recovered chunks initialize scheduler state
only through the revalidated verified set and are eligible for HAVE only after
that verification and current seed permission.

Interrupted opt-in stores keep their stage/checkpoint. Normal mode still
cleans partials. Completion rehashes every chunk and whole-file SHA256, syncs,
publishes with native no-replace linking and removes the checkpoint. Restart
after publication reuses a final regular file only if all hashes/EOF match;
a different existing file is never overwritten. File data stays local, with
the same0600 partial permissions. The relay receives only encrypted frames.
The checkpoint authenticates local metadata, not source authority. A changed
swarm/manifest on a partial is rejected; a new output directory starts fresh.

Power loss after checkpoint replacement but before old-stage cleanup can leave
an unreferenced owned partial; it cannot make a chunk verified or overwrite a
destination. Automatic cleanup of arbitrary old user-directory files is not
attempted. Concurrent resume commands in one output directory are unsupported;
exclusive staging and no-replace publication prevent shared-file corruption.

## Churn, availability and permissions

`scheduler.go` expires availability after6s; writers refresh full bitfields at
least every second, including unchanged maps. Departed links immediately retire
their request owners and requeue unverified chunks. Request expiry records
health, uses exponential cooldown with bounded jitter, and opens a3s circuit
after3 consecutive timeouts. Successful transfers reset peer failure history.
Each chunk retains its total8-attempt budget, including endgame. Malformed or
corrupt peers are banned for that receiver session, including same-ID reconnects.
Metrics add stale-availability count, circuit opens, response samples/time and
verified recovered bytes. No peer address/identity is added to status output.

`--continue-peers` separates the failed source channel from membership context.
It grants no new permission and freezes only existing signed pair tickets.
Those pair contexts still expire at the source-signed deadline (default30s,
bounded by membership). No source means no new admission, reconnect authority
or ticket renewal. All participants that should survive source loss must opt
in. If any needed chunk has no fresh, non-banned authorized availability after
a2s discovery/drain interval, C exits with `insufficient availability`; false
availability is still limited by hash checks, request deadlines and retry budgets.

`SESSION_REVOKE` is an authenticated terminal control notice sent before source
membership cancellation. It terminates even continue-peers nodes. Pair revokes
are sent to the other live members. Revocation cannot erase downloaded data or
be instantly delivered through a failed source connection; in that case the
already signed pair TTL bounds exposure. Seed revocation is immediate locally
and does not terminate that node's own download. No out-of-swarm peer can obtain
a ticket or bypass manifest binding. There is no compression in this chunk path.

At most10 live links per endpoint,4 outstanding requests per link,2 serving
workers,4 serving transactions,8 outbound and8 inbound chunk frames per link
are retained. The budget adapter permits up to20 lanes solely to cover overlap
while canceled ticket generations join; each generation releases its own lane
after its writer exits. Cancel, done, expiry and Close join endpoint workers,
native scheduler dispatch and control/network goroutines. Ten repeated real
cancel/join cycles are checked against bounded goroutine growth.

## Files and compatibility

- `meshexchange/checkpoint.go`, `store.go`, `resilience.go`: authenticated local
  persistence, verified recovery, availability checks and no-replace completion.
- `meshexchange/endpoint.go`, `scheduler.go`: bounded recovery initialization,
  source-loss callback, TTL/backoff/circuit/session bans and upload hooks.
- `meshcontrol/peer.go`, `coordinator.go`: separate source lifecycle, explicit
  terminal revoke, signed expiry enforcement and opt-in10-receiver capacity.
- `croc/mesh_budget.go`: narrow native scheduler adapter with aggregate metrics.
- `croc/multi_scheduler.go`: distinguish a successful payload write from a known
  ciphertext byte count, so the adapter spends rate tokens without inventing
  encrypted-frame telemetry. Existing native permit behavior stays the same.
- CLI parser/tests, new checkpoint/resilience/interop/budget tests,
  `scripts/mesh_resilience_e2e.py`, README and multi-transport CI complete it.

Chunk frames and `mesh-chunks-v1`/`m3-` do not change. Persistence is local opt-in;
source-loss continuation is a local policy over existing signed tickets.
The new terminal notice is fail-closed on older nodes (unknown control closes
membership). Actual historical mesh03 seeding is tested against the current
source/receiver. Old nodes still shut down on source loss, so availability may
be insufficient in mixed-version swarms. Control-only `m2` retains its5-peer
limit and ordinary native/m1 file flows retain their existing behavior.
Native multi resume checkpoints remain in their own `.croc-resume/` namespace.

## Reproduce validation

```powershell
go test -race -timeout 5m ./src/mesh ./src/meshcontrol ./src/meshexchange ./src/pakekey
go test -race -timeout 4m ./src/croc ./src/tcp ./src/cli ./src/message ./src/tailcattransport ./src/codephrase -run 'Test(Connection|Multi|Mesh|Relay|Tailcat|Staged|SelfHosted|LocalPinnedTLSBootstrap)'
go test -timeout 5m ./...
go vet ./src/meshexchange ./src/meshcontrol ./src/croc ./src/cli
go fix -diff ./...
go build -o bin/croc-mesh04.exe .
python -B scripts/mesh_resilience_e2e.py --binary bin/croc-mesh04.exe --output mesh-resilience.json
python -B scripts/mesh_resilience_e2e.py --binary bin/croc-mesh04.exe --previous bin/croc-mesh03.exe --interop-only --output mesh-interop.json
python -B scripts/mesh_exchange_e2e.py --binary bin/croc-mesh04.exe --output mesh-exchange.json
python -B scripts/multi_e2e.py --binary bin/croc-mesh04.exe --resume
go build -race -o bin/croc-mesh04-race.exe .
python -B scripts/mesh_resilience_e2e.py --binary bin/croc-mesh04-race.exe --output mesh-resilience-race.json
```

The process harness creates a private relay and separate executable children;
all cases have wall deadlines and deterministic process/log/temp cleanup. Its
100-chunk fixture is3,276,781 bytes, short tail, SHA256
`bda0037425631059228f0808ce9153d55b35fd2d08ba1a7482264ecc749d4fa2`.
It kills C without cleanup, corrupts a previously verified partial chunk,
restarts C with fresh admission, kills B/D around40%/60%, then checks C's full
SHA256 and no remaining referenced partial/checkpoint. Separate real-process
cases kill A with complete authorized availability (C finishes entirely from B)
and with insufficient availability (explicit bounded failure, no publication).
The optional historical case uses an actual phase03 executable, not a mock.

Raw measured results: [Windows processes](resilience-e2e-windows.json) and
[race-instrumented processes](resilience-e2e-race-windows.json). Timings,
departure percentages and recovered byte counts depend on process scheduling;
they are measured, not hardcoded. Tests additionally exercise5/10 receivers,
corrupt/malformed DATA, duplicate requests and responses, reordered frames,
connection/lease timeouts, cancel cleanup, invalid checkpoint/timestamps/path,
whole-file collisions and the shared native upload ceiling.

In the recorded normal Windows run, C recovered819,200 verified bytes; B left
at43 verified chunks and D at62. C reached100 chunks with the exact SHA256 above.
With A killed at9 chunks in the separate complete-availability case, C received
all3,276,781 payload bytes from B. The insufficient case exited explicitly in
about2.49s and never published a destination. The race-instrumented process
suite also passed with the same final SHA256.

Local core `-race` passed (meshexchange75.468s), including the10-cycle real
cancel/worker-join check. Native multi/CLI `-race` also passed after adapting
successful-write accounting. Vet and empty `go fix -diff ./...` passed.
The [phase03 exchange and measured baseline regression](exchange-regression-phase04-windows.json)
passed on the current CLI, with2,555,904 peer payload bytes/source bytes saved
in that measured run. Existing single and1/2/5-receiver native resume process
regressions passed with every file SHA256 checked. Historical mesh03 interop
uses a clean binary whose embedded VCS revision is the exact base commit above;
CI independently builds that commit from `git archive`.

Full Windows `go test ./...` was executed. Mesh/meshcontrol/meshexchange pass;
the pre-existing CLI/croc/install/utils failures remain: relay-cache ordering,
Unix SSH formatting, Windows symlink privilege, stdin-named collision, installer
POSIX shell/line endings and opened-directory replacement. Details are the
same platform limitations recorded in phase01/03. This is not a local full-suite
green claim. CI also runs Linux full unit tests, core races and process E2E on
Linux/Windows/macOS; inspect the final pushed commit's workflow conclusions.

## Limits and next phase

This remains an experimental single-file private-relay mesh. Sender restart,
offline fresh admission/reconnect, persistent receiver identity/token recovery,
multi-file mesh, NAT/WAN benchmarks, adaptive download governor and automatic
mixing with the native1MiB resume schema are not implemented. To continue a
partial, the same live sender must still admit a fresh identity. Existing peer
tickets can finish a source-offline transfer only before their signed expiry
and only with complete availability. Future work may extend these authenticated
contracts; no subsequent phase is automatically implemented.
