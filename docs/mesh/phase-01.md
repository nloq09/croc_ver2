# Mesh phase01 implementation and validation report

> Historical documentation for the multi-room implementation. Use [current group commands](../mesh/README.md) for the current build.

Base commit: `2db89ffadd836df92f88dc5e884fb8cc29723bc5` (`origin/main`, completed
multi phases01–05). Implementation branch: `feat/mesh-foundation-manifest`.
Module `github.com/schollz/croc/v11`, Go1.27.3. No dependency/version/tag change.

## Source audit and decisions

Read the actual `go.mod`, README, CLI send/receive parser, `src/croc/{croc,multi,
multi_recovery,multi_checkpoint,multi_verify,file_manifest,bundle,
tailcat_negotiation}.go`, `src/tcp`, `src/comm`, `src/message`, `src/receivefs` and
their tests. The base has independent multi children, PAKE confirmation,
authenticated resume with 1MiB SHA blocks, requested 32KiB data ranges, final
whole-file SHA receipts, a shared bounded scheduler and Tailcat/croc route
selection. No separate mesh/delta/smart-transfer capability exists in the base.

Implemented the smallest opt-in adapter around those paths: fixed 32KiB mesh
chunks match native frames so a chunk can be verified before `WriteAt`, without
adding a parallel transport or buffering an unverified 1MiB resume block. Mesh
builds/signs its snapshot once; native resume preparation then independently
rehashes against the exact same whole-file hashes. This adds source/final read
passes only for explicit mesh; no performance improvement is claimed.

See [architecture, trust model and bounds](architecture.md) for the complete
format, ordering, provider/coordinator contracts and future seeder boundary.

## Implemented CLI and API

```sh
# Terminal 1: upgraded private relay (same private CROC_PASS on clients).
croc relay --host 0.0.0.0 --ports 9009,9010

# Terminal 2: experimental foundation; implies --multi --multi-resume.
croc --relay YOUR_RELAY:9009 send --mesh --max-receivers 2 --multi-until 2 dataset.bin

# B and C, separate output directories: paste the same m1- invitation.
croc --relay YOUR_RELAY:9009 --out receive-B
croc --relay YOUR_RELAY:9009 --out receive-C
```

This is sender→B/C distribution with authenticated chunks, **not a live peer
mesh**. Source setup must use an explicit self-hosted relay. Explicitly disabling
multi/resume or combining store/local mode fails validation. `--transport auto`
with explicit `--tailcat-region` can reuse the phase05 direct/DERP setup; default
mesh uses croc relay. All upload rates, timeouts and existing resume restrictions
still apply. `MultiConfig{Mesh:true, Resume:true, ...}` is the equivalent Go API.

New endpoint capability: `mesh-v1`. New encrypted control message:
`mesh-manifest-v1`. The normal frame/offset/compression format, relay protocol,
PAKE, checkpoint layout, receipt, default single and non-mesh multi are unchanged.
Old peers receive a clear upgrade reason for explicit mesh; use ordinary multi
to opt out. No insecure automatic downgrade, global key or public service change.

## Reproducible tests

Commands from the repository root; the `.exe` suffix also works on Unix runners:

```sh
python -c "from pathlib import Path; Path('bin').mkdir(exist_ok=True)"
go test -race ./src/mesh
go test -race ./src/croc ./src/cli ./src/message -run 'Test(Mesh|Multi|Tailcat|Staged)'
go test -v ./src/mesh -run TestLoopbackAuthenticatedManifestChunkAssembly -count 1
go build -o bin/croc-mesh.exe .
go build -o bin/transport-fixture.exe ./scripts/transport-fixture
python -B scripts/mesh_e2e.py --binary bin/croc-mesh.exe --fixture bin/transport-fixture.exe --output mesh-results.json
python -B scripts/multi_e2e.py --binary bin/croc-mesh.exe --resume
python -B scripts/multi_resume_e2e.py --binary bin/croc-mesh.exe --rate 4MiB/s
```

The core loopback adapter owns its TCP listener and ephemeral AES key, anchors
the sender signing key independently, and transmits/assembles actual binary
chunks. It is an equivalent authenticated-channel harness; the process E2E
separately exercises the real CLI's pairwise PAKE/AEAD, with two receiver
processes on the same source swarm.
Observed core loopback assembly SHA-256:
`faf6e7a39617304214ec164db30af3ccd05a7a89798b42a5d4f9f6f8d713b2af`.

The CLI harness owns a private relay, random environment-only invitation and
relay password, private temporary directories and deadlines. It verifies:

- Compressed and raw transfers; each B/C receives four files including binary,
  zero-byte, nested short-tail and small file, plus an empty directory.
- The same authenticated 68-chunk manifest, every network chunk checked before
  disk write, all68 chunks rechecked at completion and every full SHA matched.
- B starts with a same-sized file containing one valid 1MiB block and a corrupt
  remainder; native recovery reuses exactly1MiB and final mesh verification still
  checks all chunks. C remains independent.
- Optional private pinned-TLS DERP fixture exercises auto hybrid (which may
  legitimately select croc relay at its deadline), then strict Tailcat
  (`--transport derp`, native meaning) establishes actual direct paths for both
  receivers. Mesh verification remains active on every selected path. The JSON
  records the actual final routes instead of assuming that auto means direct.
- With `--previous`, actual frozen phase05 source→new/default and
  new/default→phase05 transfers retain SHA correctness and do not enable mesh;
  explicit mesh→phase05 fails with a `mesh-v1` upgrade reason and no file payload.

To reproduce historical compatibility, build the actual base (not a new binary
with a disabled feature) from a Git archive of the base commit, then:

```sh
python -B scripts/mesh_e2e.py --binary bin/croc-mesh.exe --previous bin/croc-pre-mesh.exe --fixture bin/transport-fixture.exe --output mesh-compat.json
```

The CI operations job records exact frozen-build commands. Run `go build -race
-o bin/croc-mesh-race.exe .` and substitute that binary to repeat process E2E
with the race detector; it does not change the protocol.

## Observed local results

Host: Windows11 10.0.26200, Go1.27.3, Python3.14.2. Results are test evidence,
not a LAN/WAN throughput benchmark. Raw results: [CLI E2E](e2e-windows.json),
[race-instrumented E2E](e2e-race-windows.json),
[single compatibility and relay restart](compatibility-windows.json).

```text
PASS: compressed, B/C authenticated manifest, 68 verified chunks each, all SHA256 match
PASS: raw-existing-block, B/C authenticated manifest, 68 verified chunks each, all SHA256 match
PASS: hybrid-auto, B/C authenticated manifest, 68 verified chunks each, all SHA256 match
PASS: tailcat-direct, B/C authenticated manifest, 68 verified chunks each, all SHA256 match
PASS: actual pre-mesh receiver rejected with mesh-v1 upgrade error
```

| Fixture | SHA-256 |
| --- | --- |
| `fixtures/payload.bin` (2MiB+13 bytes) | `19755cd47ad014019eef5d5087360d3c7808267b76b65bf1539b6508e64a52de` |
| `fixtures/nested/tail.bin` (32KiB+5 bytes) | `d08d6d4510a2c93917034362d533159902206e795abb0371785073cac367085a` |
| `fixtures/small.bin` | `34a15ec9f7e557637913fdef75e4dca9c204eaf18627b08dc504e411197e75bc` |
| `fixtures/zero.bin` | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |

PASS locally: new core unit/loopback/race tests; serialization/deterministic
digest; wrong signer/signature/metadata; cross-swarm IDs; chunk bounds/hash/short
tail; reject-before-write and failed-store/no-bit semantics; empty sets/files;
path/collision/symlink policy; source modification during hashing; provider
ownership/cancellation; bounded concurrent membership and verified readers;
mesh control JSON size tests; croc authentication ordering/metadata binding;
relay-only builds; relevant `go vet`; empty `go fix -diff ./...`.

Existing real single/1/2/5 receiver and recovery E2Es passed on the new binary.
Recovery retained independent identities through B/C outages and process restart;
D stayed attempt1, SHA matched, file/socket handles were 9→10 (allowance2).
Historical pre-multi `ebcdc31b` old/old, new/old, old/new and new/new single pairs,
old-relay rejection and real five-active-receiver relay stop/restart are exercised
by the existing operations harness with a frozen phase04 compatibility peer.

`go test ./...` was executed on Windows and retains the same known platform
failures: `TestBestPublicRelayCacheUsesAddressAndCurrentPoolOrder`,
`TestFormatUnixSSHCodeMessage`, `TestCrocSymlink`,
`TestReceiveStdinNamedFileCollision`, installer `TestInstallerInstallsVerifiedPair`,
`TestInstallerDeterminesLatestVersion`, `TestInstallerLatestVersionFailures`,
`TestLinux32BitTargetsRemainInInstallerAndReleaseBuilds`, `TestStampVersion`,
and utils `TestUnzipThroughOpenedRootResistsDestinationReplacement`. These involve
POSIX permissions/Unix command strings, symlink privilege, `/bin/bash`,
release-artifact/line-ending expectations and open-directory rename. No local
full-suite green claim or unrelated platform fix is made.

The existing `Multi transport` workflow now adds mesh core/integration races and
real mesh E2E on Linux/Windows/macOS, plus frozen phase05 compatibility on Linux.
Existing CI still runs full Linux Go/browser/build checks. Verify both workflow
results for the pushed commit; YAML itself is not evidence of a green run.
The existing staged direct-selection test now suppresses the separate standby
timer race in its two-message fixture and bounds pipe I/O/cleanup. A slow Windows
race runner had legitimately emitted a third standby message, leaving the old
fixture with no reader for the selection message. Production transport timing
is unchanged. Independent native/Python commands run as separate CI steps so
Windows exit-code handling cannot hide an earlier command failure.
The existing pending/cancel/rejoin integration fixture also gives cold PAKE
handshakes 5s instead of 700ms on shared race runners, retains the deliberate
idle-admission expiry assertion, and fails immediately if its real receiver
ends before payload progress. Production join/recovery policy is unchanged.
Required macOS jobs use the standard `macos-15-intel` image after GitHub reported
ARM64 capacity shortages and cancelled an unallocated `macos-15` job. The test
matrix retains macOS coverage and all assertions; it does not claim final-commit
ARM64 CI coverage. The label is listed in [GitHub's hosted runner reference](https://docs.github.com/en/actions/reference/runners/github-hosted-runners).

## Files, migration and remaining scope

New `src/mesh/{manifest,chunks,state,provider}.go` implement the bounded core;
their tests include a real encrypted loopback assembly adapter. New
`src/croc/mesh.go` binds that core to the existing source preparation, secure
control, metadata validation, data writes and final verification. Small changes
in `croc.go`, `multi.go`, `multi_verify.go`, `tailcat_negotiation.go`, `src/message`
and CLI connect the opt-in capability and size limits. New focused tests, the
bounded CLI harness, raw reports, README and workflow/documentation complete it.

No persisted mesh state or checkpoint format is introduced. Roll back by starting
a new ordinary multi session without `--mesh`; native resume still rehashes
existing data. Do not downgrade endpoints during an active mesh child or expect
parent state to survive source/relay restart. No tag/release is automatically made.

Remaining gates: real separate-host LAN/WAN/NAT and browser/store mesh have not
been implemented/tested. The core peer registry is not live discovery; there is
no receiver seeding, availability exchange, peer data-plane authorization,
rarest-first scheduler or source-independent completion. A separately authorized
phase can use the authenticated snapshot/provider/verified-chunk contracts to
design those features; it must not treat a peer-supplied key or have-map as trust.
