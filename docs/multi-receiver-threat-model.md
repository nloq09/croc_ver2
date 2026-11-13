# Multi-receiver threat model (phase05)

> Historical documentation for the multi-room implementation. Use [current group commands](mesh/README.md) for the current build.

Scope: opt-in live multi sessions, their native Tailcat/croc transports and
encrypted recovery. Store and browser transfers retain separate protocols.
This is an implementation review with executable regressions, not a third-party
security certification. The legacy relay itself is not the end-to-end trust anchor.

## Assets and trust boundaries

Protect source/destination file contents, per-child PAKE keys, recovery tokens,
checkpoint write consent, whole-file integrity, receiver isolation, availability
and bounded resource use. Trust local OS/processes and the selected source;
protect output directories and invitation distribution. Do not trust relay
operators, unsolicited network peers, filenames, incoming frames, endpoint
addresses, block-presence claims or unauthenticated route metadata.

An `m1-` invitation contains 32 cryptographically random bytes (256 bits).
It is intentionally shareable with all intended receivers. It grants enrollment
in this group, not authorization for a named human/device. A holder can consume
slots or act as a sharing peer. PAKE protects each independently derived child
code; it does not provide a PKI identity for the person who supplied the invitation.
Do not reuse invitation codes across groups or treat this feature as an ACL.

## Threats, controls and executable evidence

| Threat | Control and evidence |
| --- | --- |
| Guessing codes, join spam, slow handshakes | Random 256-bit invitation, native PAKE confirmation; relay source/room sliding-window admission, pending handshake counts/deadlines, parent/receiver/allocation limits and total live socket cap. `src/tcp` admission/multi/connection-limit tests and wrong-invitation CLI E2E. |
| Cross-session token, token replay, duplicate reconnect | Session-specific encrypted grant, private token verifier, mutual HMAC proof bound to manifest/current PAKE key/client and server nonce; one active lease, TTL and attempt cap. Recovery source rehash prevents changed-file reuse. `multi_resume_test.go` and `multi_resume_e2e.py`. |
| Relay steals file data or injects route migration | Native per-child PAKE, key confirmation, encrypted control/data; Tailcat node keys derived from that child's key with separate HKDF labels and expected-peer allowlist. Hybrid negotiation is capability-gated; preference is encrypted and acted on after recovery proof. `tailcat_negotiation_test.go`, staged transport and hybrid protocol-error tests. |
| DERP impersonation or TLS downgrade | CA hostname/certificate verification or explicit raw-certificate SHA-256 pin. `InsecureForTests` rejected on configuration and offer. Native offer validates the expected sender key and embedded region bounds. Region validation and real pinned-TLS tests. |
| Malformed frames, offers or metadata exhaust memory | Existing handshake/control/data limits, native 4KiB offer cap, 64KiB region parser cap, unknown/trailing JSON rejection; bounded queues, stream count ≤8, receiver count ≤20, allocation/admission caps. `src/comm`, `src/message`, region tests and hostile-peer regressions. |
| Path traversal, collisions, checkpoint overwrite | Existing root-scoped receive filesystem, manifest normalization/collision checks, no multi symlinks, reserved `.croc-resume` including aliases. `src/receivefs`, `multi_resume_test.go`, hostile archive/portable-path tests. |
| Incorrect resume claims, replayed chunks, changed source | Rehash each existing block against authenticated manifest; checkpoint bitmap is a hint, not authority. AES-256-GCM checkpoint with session AAD/random nonce and atomic replacement; final whole-file SHA-256 and authenticated receipt required. Resume E2E includes alternate outages, duplicate-token rejection, process restart and 0/100% destinations. |
| Direct path fails, insecure fallback | `auto` alone allows croc fallback. Reconnect uses fresh child PAKE and authenticated recovery, retains identity and rehashes disk. Protocol/PAKE/recovery/oversized errors remain fatal, not route retries. `derp` refuses downgrade. Five-process mixed E2E closes real Tailcat streams; only A advances attempt, all five SHA match. |
| Cancel/deadline race, socket/file leak | Context cancellation, bounded setup/proof/write/receiver deadlines, worker joins, idempotent tracked connection close; release caps on rejection/room eviction/close. Race tests plus lifecycle/resume E2E check independent slots, control cleanup and handles. |
| Malicious relay drops or delays traffic, restart | Availability cannot be guaranteed against the relay. Parent loss cancels source children; restart rejects stale sessions, no false completion. Actual frozen-client/relay-stop five-client E2E. No claim of durable parent restart recovery. |
| Secret disclosure through telemetry | Multi debug/quiet disabled, progress uses short random receiver IDs and fixed allowlisted route labels, no key/token/endpoint metadata. Secret-file entrypoint exports env rather than argv. Failure tests reject reflection of supplied passwords. Test harness redacts ephemeral invitation/opaque IDs on failure. Operator invitation output and crash dumps must remain private. |

## Residual risks and deployment assumptions

Relay/DERP observers can see IPs, timing, volume and denial-of-service traffic.
Transport encryption cannot hide that metadata or recover a deliberately disabled
control relay. The new connection cap limits accepted sockets per port, not
kernel SYN backlog or upstream network traffic; use OS/firewall/service limits.
Shared NATs need deliberate admission capacity. A compromised endpoint sees its
plaintext files and keys; memory/environment/debugger access is inside the local
OS trust boundary. A malicious authorized sender controls its authenticated
routing offer; deploy endpoint egress policy if destinations must be restricted.

Recovery state lives in sender memory and the receiver's private encrypted
checkpoint; no restart persistence for sender or relay is introduced. Shared
invitation enrollment is not revocable per person; stop the parent and issue a
new invitation to revoke group access. Final source receipts establish verified
bytes, not who was physically operating the receiver.

Real WAN/NAT combinations, IPv6-only networks, certificate rotation under load,
container runtime limits and browser UI interoperability require their own
deployment tests. No multicast, peer-assisted distribution, shared mutable
plaintext buffer pool or unauthenticated direct-TCP shortcut was introduced.
