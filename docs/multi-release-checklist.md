# Fork phase05 release and rollback checklist

> Historical documentation for the multi-room implementation. Use [current group commands](mesh/README.md) for the current build.

This is a fork feature. No tag, public service, binary release or deployment is
created by implementing this phase. Keep normal upstream version provenance and
label fork artifacts/release notes so users can distinguish their capabilities.

## Release gates

- Review changes to `multi-hybrid-v1`, encrypted recovery preference/handshake
  ordering, TLS offer policy, and relay admission/connection cleanup.
- Run `go test ./...` on Linux; run focused multi/Tailcat/staged/connection races
  on Linux, Windows and macOS. Record genuine platform failures separately.
  Run `go fix ./...` and require a clean diff, as the existing CI does.
- Run the five-receiver mixed E2E with pinned private TLS DERP, offline bootstrap,
  actual A data-plane interruption, late join, independent recovery, global rate
  budget and all SHA-256 checks. Retain sanitized JSON reports.
- Run phases01–04 lifecycle/resume/1/2/5 receiver regression scripts, relay-only
  build, stored transfer/security suites and existing browser tests. Browser
  multi is unsupported; never advertise it as tested functionality.
- Run actual frozen `ebcdc31b` old/old and old/new/new/old native single pairs,
  plus old relay clean rejection and five-active-client relay stop/restart.
- Build and start the existing Dockerfile/Compose on a host with a daemon;
  verify authenticated health on every configured port, secret-file reading,
  runtime limits, firewall exposure, graceful termination and secret rotation.
- Repeat large-file benchmarks on intended hosts/network. Record rate settings,
  SHA, CPU, RSS, throughput, completion ratio and fallback cost. Local process
  results do not establish WAN performance or NAT reachability.
- Require CI green for the release commit; inspect `CI` and `Multi transport`
  run results. A workflow committed to Git is not evidence it has executed.
- Recheck dependency/security advisories, certificate renewal/DERP operations,
  private checkpoint permissions, artifact checksum/signature validation and
  operational rollback. Use the existing **Prepare Release** workflow in
  `AGENTS.md`; do not create/move release tags by hand.

## Versioning and migration

Parent multi capabilities and relay messages remain phase04-compatible. The
new peer capability `multi-hybrid-v1` gates deferred transport selection after
recovery proof. Recovery request `Num=1` requests croc relay only under this
capability; legacy request remains zero. No new unauthenticated routing message
is added. The local encrypted checkpoint adds optional `PreferRelay`; older
JSON readers ignore it, and old sessions should still be stopped before downgrade.

Upgrade relay first (phase04 scaled registry or newer), then sender and receivers.
Default multi relay/resume does not require hybrid peers. Explicit hybrid requires
both peers to advertise the new capability and fails with an upgrade error on
old receivers. Native single flags/thresholds, store protocol, browser protocol,
relay password authentication and PAKE confirmation retain existing semantics.
TLS offers disabling certificate verification are now rejected deliberately.

## Rollback

1. Start a new session with `--transport relay`, omitting region JSON. This is
   the quickest way to remove optional Tailcat setup from the data path.
2. If rolling binaries back to phase04 commit `a8969781`, stop active sources,
   coordinate clients/relay, and retain source and destination files. Restart
   with a new invitation; never claim old parent state survives restart.
3. Validate readiness, old/new native single and default multi relay before
   reopening remote access. Reapply original admission/firewall/service settings
   intentionally; phase04 has no new live-connection cap or authenticated
   `relay-check` command.

Next work should address measured deployment gaps (real WAN/IPv6/NAT, runtime
container verification and release matrix). It is a separate phase; this phase
does not implement durable parents, browser multi, swarm or multicast.
