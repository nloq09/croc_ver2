# Sender-authorized mesh control plane (phase02)

Current CLI commands use client-owned allocation on ordinary stock croc rooms.
This phase report describes the historical extended-relay backend. See
[current protocol and limits](stock-relay.md).

This is an opt-in, relay-only control plane. It discovers authorized peers and
establishes actual pairwise encrypted sessions for heartbeat and metadata. It
does not send files between receivers. Existing `send --mesh` remains phase01
sender-to-receiver file distribution; it does not silently start this service.

## Source audit and integration boundary

Base `329fe29413cb09adc780aeea9df206f806a7b47f`, implementation branch
`feat/mesh-peer-discovery-security`. The checkout already contains multi phases
01–05, phase01 `mesh.TrustedManifest`/`VerifiedChunkSet`/`PeerCoordinator`, native
bounded `comm` frames, SPAKE2 transcript/key confirmation in `pakekey`, AES-GCM
in `crypt`, and scaled/lifecycle TCP relay parents. It has no authenticated peer
discovery or receiver-to-receiver control session at the base.

New `src/meshcontrol` reuses those primitives and relay room admission. It accepts
an existing trusted phase01 manifest; the CLI constructs one with phase01
`Build`/`Sign`/`Authenticate`. It does not duplicate native file transport,
checkpoint, upload scheduler, NAT traversal or encryption implementations.

```mermaid
flowchart TD
  A[Sender authority: trusted manifest and ephemeral signing key]
  R[Self-host croc relay: opaque two-party rooms]
  B[Peer B: seed consent off by default]
  C[Peer C]
  D[Peer D]
  A <-->|PAKE plus encrypted admission/discovery| R
  R <--> B
  R <--> C
  R <--> D
  B <-.->|separate PAKE session B-C| C
  C <-.->|separate PAKE session C-D| D
  B <-.->|separate PAKE session B-D| D
```

Dashed links are separate relay subrooms, not direct sockets. The relay can
disrupt service and sees TCP source addresses, room occupancy and traffic sizes.
It does not receive invitation secrets, pair bootstrap secrets, peer rosters,
signing keys, manifests or heartbeat plaintext. No peer IP list is distributed.

## Admission and discovery

`m2-` followed by 32 random bytes in lower-case hex is a new control invitation.
It is distinct from native/multi `m1-` codes. A domain-separated SHA256 parent
selector uses the existing `CreateMultiScaled`/`JoinMulti` capability negotiation.
The relay allocates a public random nonce; only endpoints knowing the invitation
derive its domain-separated HKDF admission password. That password is input to
fresh native SPAKE2, never used directly as a traffic key.

After mutual PAKE key confirmation, an encrypted `HELLO` requests membership and
optional seed consent. The sender generates a random 128-bit peer ID and signs
an admission grant with an ephemeral Ed25519 authority key. The grant binds
protocol version, swarm, immutable manifest digest, peer ID, consent, member
expiry, random 256-bit token and the exact confirmed PAKE transcript/channel ID.
The channel ID differs even for two handshakes in the same relay room.

`PEER_ACCEPT` must echo that grant on the same authenticated channel before its
deadline. The bounded pending record is consumed once. Wrong channel, signature,
swarm, permissions, expiry, collision or replay fails without a roster or offer.
An active invitation holder may request a new admission: an invitation is a
bearer authorization to contact the sender, not a long-term individual identity.
The sender's public authority key is anchored in this PAKE-authenticated welcome,
not in a key proposed by another peer. This inherits native invitation-based
sender trust; it does not introduce an external PKI or protect a compromised
invitation/sender. Never reuse/share the invitation beyond its intended group.

Only active members receive encrypted peer snapshots and signed offers. Leaving
or rejoining gets a fresh peer identity; there is no persistent mesh membership
or mesh admission recovery credential in this phase.

## Pairwise session and message binding

For each unordered pair, the authority generates a new random 256-bit session
ID and independent 256-bit bootstrap secret. Only those two control channels
receive that secret. A signed ticket includes version, swarm, both peer IDs and
permissions, both lease expiries, manifest digest, session ID and offer expiry.
An opaque hash of the session ID selects a native two-party relay subroom.

Each peer validates the signature against its sender-anchored key, its own exact
membership, swarm/digest, canonical roles and expiry before opening the room.
An offer is consumed once per peer. Lower peer ID is PAKE initiator. The native
PAKE purpose is `mesh-pair-v1`; its participant identities and key schedule bind
the hash of the complete signed ticket. Fresh SPAKE2 and two-way key confirmation
derive the link key at the endpoints. The authority distributes a bootstrap
secret, not either endpoint's negotiated traffic key.

Standard HKDF derives independent transmit/receive keys from native PAKE output.
Native AES-GCM uses fresh random nonces. Every encrypted packet additionally
binds version, ticket/channel digest and a strictly increasing direction-specific
sequence number. Replay, reflection, wrong link keys, ticket changes and unknown
JSON fields fail closed. A link is counted connected only after authenticated
`HELLO` exchange, not registration. `METADATA` contains the pinned manifest
digest, participant identities, permission, session and expiry; `PING` proves
authenticated liveness. No arbitrary bytes, chunk or file messages are accepted.

Control kinds are `HELLO`, `PEER_OFFER`, `PEER_ACCEPT`, `PEER_REVOKE`,
`PEER_LEAVE`, `PING`, `ERROR`; pair sessions accept only `HELLO`, `METADATA`,
`PING`. An offer acknowledgement does not grant authority; a late acknowledgement
of a retired offer has no effect. This avoids disconnecting a healthy peer during
revocation/renewal races. The native relay's exact one-byte waiting-room keepalive
is skipped only before authentication, within a fixed count/deadline; it never
counts as an authenticated heartbeat.

## Permissions, bounds and cleanup

Seed is consent for a future data plane. It is off by default and is not evidence
that a peer has any file. `Node.CanSeedChunk` requires that consent, live membership
and a phase01 verified chunk from the exact sender-bound swarm/manifest. A have-map,
metadata message or consent alone grants no chunk-serving right. There is no
serving API yet; phase03 must also hash the actual bytes before serving them.

`Node.RevokeSeed` closes its links immediately and disables the permission gate,
then informs the sender. The sender revokes old tickets and can issue new
metadata-only links with seed off. Membership remains active. Enabling seed again
requires a new admission. Sender `Coordinator.RevokePeer` removes one member and
its links; a receiver cannot revoke someone else. Existing file receives are
separate and are not cancelled by these control APIs.

Defaults and hard bounds:

- 1–5 active peers, default5; 1–5 pending handshakes, default5; at most10 pair
  links and four live/pending links per peer. Relay allocation limit is the sum
  of active and pending quotas. Native relay socket/admission limits still apply.
- Coordinator admission rate: one allocation/second with burst10; at most100
  allocations over the parent lifetime. Native scaled parent also caps attempts100.
- Grant acceptance default10s, configurable100ms–30s. Native room dial, PAKE,
  HELLO and grant acceptance each have deadlines; the pending quota remains held
  until activation or failure. Blocked handshakes cannot create unbounded workers.
- Membership default2min, configurable up to5min; pair ticket default30s, at most1min
  and never beyond either membership lease. Expired pair tickets are revoked and
  renewed with fresh sessions while members remain valid. Membership needs a new
  admission after expiry. Heartbeat defaults 1s (200ms–5s), idle deadline 10s
  (maximum 30s). Pair-ticket TTL is at least 1s and at least handshake timeout.
- Strict plaintext control JSON ≤16KiB, ciphertext frame ≤16KiB+32, PAKE frame
  ≤4KiB, at most10,000 packets/direction/session, at most512 consumed offers/node.
  Incoming active control/metadata rates are limited to10 messages/s, burst10.
- Per-member outgoing mailbox is `4*maxPeers+8` entries. Backpressure cancels that
  member; no global lock is held over network I/O. Read/write cancellation closes
  sockets; a3s close timer also bounds writes despite native Comm deadline resets.
  Close joins readers, writers, handshakes and link workers. Source/relay loss
  closes membership and links; it is not automatic membership recovery.

For five loopback participants, parent/control/pair admissions exceed the relay's
default30 joins/IP/minute. The test uses a private relay with
`--source-join-limit 256`, pending-handshake limits128. These are explicit test/
self-host configuration choices, not changes to public relay defaults. Direct
peer paths, LAN/WAN/NAT behavior, persistent coordinator restart, peer file
transfer and rarest-first scheduling remain outside this phase.

CLI default logs contain counts only. `--debug`, verbose `LOGGER`, local and IP
modes are rejected by this command. An authority explicitly displays the invitation
once for the user; do not publish that ready message. Library embedders must set
their native logger to info/warn/error, as the existing logger's initial level is
trace. Normal status must not contain room IDs, tokens, keys or peer addresses.
