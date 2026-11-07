# Mesh foundation v1

This fork's experimental `--mesh` implements authenticated manifests and locally
verified chunks. It does **not** implement discovery, receiver-to-receiver
transfers, seeding, rarest-first scheduling, multicast or a live mesh network.
Multi-receiver phases01–05 already exist at the audited base
`2db89ffadd836df92f88dc5e884fb8cc29723bc5`; there is no separate delta/smart-transfer
feature in that checkout. Native resume, bundles, selective chunk ranges and
Tailcat transport are existing mechanisms, not a mesh protocol.

Phase02 adds a separate [authenticated control plane](control-plane.md) through
`mesh-control`. It does not change the file-distribution behavior described here.

## Components and trust boundaries

```mermaid
flowchart LR
    A["Sender A: source snapshot + ephemeral Ed25519 signer"]
    Q["Existing multi parent/coordinator + shared upload scheduler"]
    R["Private croc relay: opaque encrypted frames"]
    B["Receiver B: trusted manifest + verified chunks"]
    C["Receiver C: trusted manifest + verified chunks"]
    F["Future discovery/seeder/leecher scheduler — not implemented"]
    A --> Q
    Q -->|"independent child PAKE / encrypted control"| R
    R --> B
    R --> C
    A -->|"existing per-child relay or Tailcat data"| B
    A -->|"existing per-child relay or Tailcat data"| C
    B -. "future seeder contract only" .-> F
    C -. "future leecher contract only" .-> F
```

The active coordinator, admission limits, progress and scheduler remain the
existing multi implementation. `mesh.SwarmState` and its membership/provider
interfaces are local bounded APIs for later discovery; they do not run a server,
register network addresses or automatically wire receiver membership together.
`admitted`, `receiving`, `disconnected` are membership/lifecycle states, not proof
that a remote peer possesses data. There is no unchecked `seeder` status.

## Source snapshot, identity and format

`mesh.Build` streams regular source files using a 32KiB scratch buffer. It rejects
source-leaf symlinks/special files, replacement, size/mtime/mode changes while
hashing, unsafe/noncanonical paths and portable collisions. The source must
remain immutable for the sharing lifetime. Initial and final file-descriptor
stats and path identity are checked; this is not an OS snapshot against a local
attacker who can rewrite files and restore metadata.

Each sharing invocation generates an independent random 256-bit `SwarmID` and
ephemeral Ed25519 key. A v1 manifest contains:

- Version1 and swarm ID; files sorted by canonical relative path and sorted empty
  directories. Native receive path normalization, Unicode/case collision rules,
  device/sensitive path checks and private checkpoint namespace are reused.
- Per file: stable `FileID`, path, exact byte size, fixed chunk size/count,
  ordered SHA-256 chunk hashes and full-file SHA-256. Empty files have zero
  chunks and SHA-256 of the empty byte string. The last chunk has exact remaining
  length; it is never padded or treated as a full-sized chunk.
- A domain-separated SHA-256 digest over deterministic typed JSON with the
  digest field blank. A file ID is domain-separated SHA-256 over swarm ID,
  canonical path, size and whole-file SHA-256. IDs are stable within this share
  and change across new swarms, even for identical source data.

The signed envelope contains the manifest, 32-byte public key and 64-byte Ed25519
signature over a versioned domain plus the manifest digest. Unknown fields,
trailing JSON, invalid hashes, inconsistent counts/IDs/digests and unsupported
versions are rejected. The sender clears its private key after creating the
immutable signed snapshot; children share read-only serialized envelope bytes.

| v1 bound | Limit |
| --- | --- |
| Source/manifest files plus empty directories | 1..1024 entries; at least one file, which may be empty |
| Native-aligned chunk size | 32768 bytes |
| Total chunks across all files | 65536; at most 2GiB of source bytes |
| Canonical UTF-8 path | 1024 bytes |
| Serialized envelope | 8MiB |
| Enclosing mesh control JSON, before base64 allocation on decode | 12MiB |
| Core swarm peer membership | 20 peers |

The generic native control decoder still has its existing 64MiB decompression
ceiling before inspecting message type. Mesh then enforces its smaller JSON and
envelope bounds. Hash tables use bounded memory proportional to chunk count,
never a full-file byte buffer. Default multi/single limits are unchanged.

## Authentication and ordering

`send --mesh` implies explicit multi lifecycle and resume; the self-hosted
`--relay` is still mandatory. The sender advertises `mesh-v1` in the existing PAKE
feature negotiation. New multi receivers advertise support, but mesh is active
only when the sender explicitly opts in. An old receiver is rejected with an
upgrade reason before receiving file data. There is no automatic mesh downgrade.

After native PAKE key confirmation, transport setup and the authenticated recovery
grant/proof, the sender sends `mesh-manifest-v1` through `message.Send` with the
child's encryption key. The receiver accepts it only on a secured, negotiated,
recovery-ready receiving child, once, before normal file metadata. The signing
public key is anchored **by that authenticated sender control channel**. A swarm
ID, invitation string or a self-consistent signature alone is not content trust.

`mesh.Authenticate(envelope, trustedSenderKey)` produces a sealed
`TrustedManifest`; the caller must obtain that key through an authenticated
source. Future seeders must use the already pinned source key/manifest, not
authenticate a received envelope against a key supplied by that same seeder.
There is no independent human/PKI identity for the source: the existing sharing
trust boundary is possession of the invitation and native PAKE authentication.

The receiver cross-checks ordinary file metadata against the authenticated
manifest's exact path set, sizes, full SHA-256 and regular-file policy; empty
directory sets must also agree. The existing resume identity binds its 1MiB
block hashes to the same whole-file hashes. Source preparation rehashes against
the mesh snapshot before opening the parent; per-child native recovery source
verification remains in place. Active receiver state is immutable and published
with an atomic pointer before data is accepted. Replacement/replayed manifests
on a child are fatal.

## Meaning of a verified chunk

Native data frames retain their existing AEAD, compression, file ordering and
offset layout. The adapter derives the mesh file ID from the authenticated path
binding, then checks offset alignment and exact chunk length. After native
decryption/decompression, `VerifiedChunkSet.Accept` validates ID/index/bounds and
SHA-256 **before calling the store**. Only a successful synchronous store write
publishes the verified bit. A malformed hash/length/offset cannot write bytes or
set a bit. Duplicate chunks are rejected; callers cannot invoke an unchecked
`MarkVerified` method. The native recovery range/duplicate checks remain active.

Core verification uses an immutable manifest and a mutex-protected bitset/count;
hashing occurs outside the store lock and writes within a receiver's set are
serialized. This is a correctness-first foundation, not a claimed optimization.
Store implementations must consume buffers synchronously, retain no mutable
alias and honor the supplied context. No goroutines/queues are created by the core.

At completion, **all** destination chunks are rechecked through the existing safe
receive root, including blocks reused by native resume and zero-byte files.
Whole-file SHA-256 and exact EOF must match before the existing authenticated
multi completion receipt. An empty verified chunk set has count0 and no fictional
chunk; `Complete()` means all declared chunks, not proof that an empty file exists.
Final file verification separately checks its actual existence/EOF.

## APIs ready for a later phase

`src/mesh` exports `SwarmID`, `Manifest`, `FileID`, `ChunkID`, `TrustedManifest`,
`VerifiedChunkSet`, `SwarmState`, and interfaces `ChunkStore`, `ManifestProvider`,
`PeerCoordinator`. `SnapshotProvider` serves independent copies of one
authenticated envelope; `SwarmState` provides bounded membership/status snapshots
and slot removal. Neither implementation performs discovery/networking. No
remote have-map is trusted as a locally verified chunk set.

`croc.MultiConfig.Mesh` is the opt-in API and requires lifecycle `Resume=true`.
Ordinary `Options`, `SendMulti` and default `SendMultiSession` remain unchanged.
There is no receiver mesh flag: negotiation selects the matching verifier.

## Threat model and compatibility

| Threat | Control / limit |
| --- | --- |
| Malicious relay alters manifest/chunks | Existing independent PAKE confirmation and encrypted control/data; Ed25519 verifies the channel-anchored source snapshot; SHA-256 rejects invalid chunks before writing. |
| Self-signed fake metadata, cross-swarm content | Explicit source-key anchor, signed swarm/digest, swarm-specific file IDs, metadata cross-check; no trust from share code or swarm ID alone. |
| Replay / duplicate / bad offset / short chunk | Fresh child key on reconnect, one manifest per child, native recovery identity/ranges, exact per-chunk checks and duplicate bitset. |
| Path traversal, aliases, symlink destination | Native `receivefs` validation/rooted operations, canonical manifest paths, reserved checkpoint namespace, source regular-file checks; metadata cannot rename a signed path. |
| CPU/RAM/connection exhaustion | Fixed file/chunk/path/envelope/peer bounds; native multi admission/worker/context/queue/socket limits and scheduler. A supplied `ChunkStore` is trusted local code, not an arbitrary remote implementation. |
| Source changes / disk corruption | Snapshot change detection, native source rehash before grant, per-frame SHA before write, final chunk/full-file/EOF verification. Filesystem snapshotting against privileged local modification is outside scope. |
| Spoofed seeder claims / peer metadata exposure | No seeding/discovery/peer addresses in this phase; membership status is not proof of data possession. |

Default single and multi retain their wire behavior. Old single clients continue
to work; old multi source/receivers work in default mode. Explicit mesh requires
new endpoints; its opaque control messages need no new relay protocol beyond
the existing upgraded multi relay. Browser mesh, store mode, rename/stdout resume,
symlinks, source/relay restart persistence and public relay changes are not added.

Next phase may add authenticated discovery/provider adapters using this source
anchor and verified-chunk API. It must define peer authorization, endpoint
privacy, leases/quotas and a chunk exchange protocol before any receiver is
advertised as a seeder. None of that work is automatically started here.
