# Experimental automatic native/mesh selection

`auto-transfer` selects one engine **before sending the requested file**. It uses
the actual authenticated receiver cohort, seed consent, configured aggregate
sender upload ceiling and bounded real-engine probes. Existing `send`, native
`--transport auto` (Tailcat route choice), m3 and m4 commands keep their behavior.
Here `native` means native Multi-Receiver over the private relay, including a
one-receiver cohort; it does not mean a direct UDP route. Peer mesh is still
relay-only. This command does not add peer direct/DERP transport.

## Run

Build `go build -o bin/croc.exe .`. Start an upgraded private relay with both
ports and enough admissions for the trial and selected sessions:

```powershell
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
.\bin\croc.exe relay --host 127.0.0.1 --ports 9009,9010 --source-join-limit 1024 --max-connections 512 --max-pending-handshakes 128 --max-pending-handshakes-per-source 128
```

Sender, in another terminal:

```powershell
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
Remove-Item Env:CROC_SECRET -ErrorAction SilentlyContinue
.\bin\croc.exe --relay 127.0.0.1:9009 auto-transfer --listen dataset.bin --receivers 5 --max-upload-rate 4MiB/s
```

Each of the five receivers, using an independent process/output directory:

```powershell
$env:CROC_PASS = 'YOUR_PRIVATE_RELAY_PASSWORD'
$env:CROC_SECRET = 'a1-PASTE_INVITATION_FROM_SENDER'
.\bin\croc.exe --relay 127.0.0.1:9009 auto-transfer --out received-B --seed --max-upload-rate 1MiB/s
```

Omit `--seed` to receive without contributing peer uploads, including during
probes. At least two consenting seeders are needed before trying mesh. Sender
waits for exactly `--receivers` authenticated participants (`--join-timeout`
defaults to2minutes); receivers print admission while waiting for the cohort.
Once the cohort is complete, discovery closes and further joins are rejected;
existing authenticated planning connections remain active through completion.
Do not use ordinary receive or `mesh-transfer` with an a1 invitation. Every
endpoint needs this command; the new client reserves a1 from legacy routing.

## Decision and actual probe schedule

- Fewer than3 receivers, fewer than2 consenting seeders, or a file smaller than
  eight times the effective large probe chooses native directly. No file-data
  probes are run in these conservative fast paths.
- Probe ceilings default to256KiB and4MiB. With a configured sender cap, sizes
  shrink so the large native cohort trial needs roughly at most8 payload-seconds.
  If even64KiB/128KiB trials exceed that budget, choose native without probing.
  This bounds planned payload cost, not physical network latency or total CPU.
- Eligible cohorts transfer random, incompressible temporary files at two sizes
  through actual native and m4 engines, with SHA256 verified at every receiver.
  Each trial has a new random invitation, independent PAKE sessions and isolated
  child configuration. No user file bytes are used as probe data.
- Both engines start receivers in admission order, waiting only for each
  `STARTED` acknowledgment before starting the next. No receiver must complete
  the file before another starts. This applies to probes and the requested file.
  Verified chunks can be seeded while downloads overlap. Admission is staggered,
  so this is not a claim of exactly simultaneous process startup.
- Two sizes estimate fixed startup plus incremental transfer cost. Native's
  estimate is also bounded by receiver-count × file-size / sender upload cap;
  mesh uses its observed sender payload copies. A configured cap of0 is unlimited,
  so the measured slopes supply the estimate without inventing a NIC capacity.
- Select mesh only with actual peer DATA, at least10% observed sender payload
  offload and an estimated completion time at least25% below native. Flat,
  inconsistent, nonfinite or inconclusive timing chooses native. These margins
  are policy choices, not statistical confidence or guaranteed speedups.
- Both trials must authenticate and verify successfully. Authentication, engine
  or checksum failures stop the session; they do not trigger a silent downgrade.

`auto_transfer` JSON contains reason enums, probe costs, estimated engine times,
source payload progress and completion counters. Probes are additional traffic
and latency; their cost is separately reported, not hidden from the user. Model
estimates exclude this already-incurred cost and can differ from actual timings.
Small probes do not predict changing network load, CPU, filesystem-cache state,
all large-file behavior, or every topology. Main verification/publication costs
also differ from temporary probe completion. No universal fastest-mode claim is
made. Historical preloaded results are [recorded here](benchmarks/auto-selection-windows.json);
they are not evidence of the current cold-start selection behavior.

Selection optimizes estimated completion and source payload, not relay bills.
All mesh peer traffic still crosses the private relay and can increase its total
traffic. Round seconds include source startup, receiver admission, final verification and
main publication; they exclude later metric settling/engine cleanup and the
initial cohort wait. `probe_seconds` separately includes the paired trial setup
and cleanup. These scopes must not be treated as whole-command wall time.

## Source fallback inside a selected mesh session

The existing m4 scheduler retains the authenticated source channel. Peer requests
that miss the local `--request-timeout` (default2s,100ms..10s) are canceled,
retired and reassigned; the peer enters cooldown. When a usable peer cannot
serve a needed chunk, the receiver requests it from the sender. No native/m4
protocol switch occurs during the file, and PAKE/AEAD keys are never moved to
another mode. Tests stall a real seeder upload, verify timeout/source bytes and
whole-file integrity, and separately cover the large rotating scheduler path.

## Bounds, integrity and lifecycle

One regular file up to2GiB, at most20 receivers, at most four probe rounds and one
file round. Source symlinks and reserved private staging names are rejected.
Default whole-session duration is30minutes, each round5minutes;
`--duration` is bounded10s..30m and `--round-timeout`5s..30m. Set compatible round
limits on sender and receivers for slower transfers. The source cap defaults to
unlimited; receiver seed payload defaults to1MiB/s unless explicitly configured.
These remain per-process payload limits, not host-wide wire QoS.

The a1 rendezvous reuses scaled relay allocation and `meshcontrol.Handshake`:
confirmed PAKE, directional encryption, strict framing and replay sequences.
Allocation/room/key bindings use a separate auto-transfer domain. At most20
pending handshakes,100 allocations and bounded16KiB planning frames are allowed.
Run plans bind sequence, engine, fresh invitation, size, portable basename and
SHA256 inside that authenticated channel. The relay receives no plaintext plan,
sub-invitation or file. Invitation holders can still deny service or lie about
their own endpoint; this is bearer authorization, not a per-user identity system.

Subprocesses reuse the current executable's native/m4 engines, with private fresh
config directories and credential environment variables. Their readiness logs
are consumed privately; only the a1 invitation is deliberately displayed once.
Do not publish that readiness line. Normal cancellation kills and joins child
processes and removes temporary files. Hard process kills are not crash/resume:
children can remain until their bounded round duration, and private temp files
may require cleanup. No offline new admission or automatic source restart exists.

Each receiver verifies the complete expected SHA256 in a private temp directory.
The destination root is pinned when the receiver starts, so directory replacement
cannot redirect publication. The file is copied, rehashed and synced into root-scoped staging,
and published with `receivefs.PublishNew`. Existing targets, including a target
created during transfer, are never replaced. This needs temporary disk space
for an additional copy; it deliberately keeps native and mesh publication under
the same no-replace contract. Auto mode does not currently persist a resumable
checkpoint across controller restarts.

## Verify

```powershell
go test -race -timeout 90s ./src/autotransfer ./src/cli ./src/meshexchange -run 'Test(Auto|MeshSlowSeeder|LargeSchedulerSlow)' -count=1
go vet ./src/autotransfer ./src/cli ./src/meshexchange ./src/codephrase
go fix -diff ./...
go build -o bin/croc-auto.exe .
python -B scripts/auto_transfer_e2e.py --binary bin/croc-auto.exe --output auto-selection.json
```

The process harness starts its own private relay and checks native for a small
cohort, native without seed consent, and paired native/mesh cold-start trials
under a sender bottleneck. That last case may select either engine according to
the measured evidence; a previously preloaded mesh win is not forced.
It checks every destination SHA256 and final authenticated receipt. Each is a
functional case, not a repeated benchmark or stable p95 estimate. The dedicated
Automatic distribution workflow runs these cases and race tests on Linux,
Windows and macOS; inspect actual Actions conclusions before claiming CI passed.

For the initial preloaded implementation (`889ad8a1`), local verification passed
on Windows and Linux: small cohort selects native,
no seed consent selects native, and four consenting receivers with128KiB/s
sender cap select mesh after actual trials. Each platform checks nine requested
file destinations plus all probe destinations. See [Windows cases](benchmarks/auto-selection-windows.json),
[Linux cases](benchmarks/auto-selection-linux.json) and [full-suite/race evidence](benchmarks/auto-selection-validation.json).
Full Linux suite and targeted races pass, including pinned-directory replacement
and symlink-input checks. Windows targeted races and existing native1/2/5-receiver,
13-file resume process regressions pass. This does not change the prior report's
known Windows full-suite platform limitations. Those historical full-suite/race
results precede the no-preload update. The new startup regression prevents any
receiver from completing until all receivers have started, exercising both
engine modes over authenticated sessions. Updated functional results are in
[no-preload Windows cases](benchmarks/auto-no-preload-windows.json).
All three updated Windows cases pass, including final SHA256 checks at all nine
destinations. The constrained case uses 2MiB so a native decision also fits the
test round deadline. This run selected native: its 64s estimate versus mesh's
52s did not meet the unchanged 25% margin. Actual native file-round time was
63.72s, with 17.89s spent on probes beforehand. Targeted automatic-transfer race
tests and `go vet` pass; `go fix -diff ./...` reports no changes.
