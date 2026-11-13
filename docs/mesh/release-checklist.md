# Experimental mesh release checklist

This is a gate for an eventual trial release, not authorization to publish one.

- Keep one-to-one and current group transfer tests green. Reserve group
  invitations for their commands and reject retired multi-room admissions.
- Require authenticated manifests/tickets, directional fresh payload keys,
  monotonic counter nonces, packet budgets and signed expiry on every peer path.
- Keep sharing limited to verified chunks, payload ceilings explicit, serving/request workers bounded
  and all done/cancel/revoke/restart paths covered by race/integrity tests.
- Run full Linux suite, targeted Linux/Windows/macOS races, vet, go-fix and fuzz;
  disclose remaining local Windows baseline failures and any skipped tools.
- Require real A/B/C/D peer DATA,20-receiver checks, final SHA256, source-offline
  availability errors, corrupt/malformed/duplicate/replay/cross-swarm tests.
- Review3-sample raw benchmark JSON/CSV, exact workload/arrival/rate/network
  profiles, CPU/RAM/handle/goroutine measurements and integrity/error rates.
  Do not describe payload savings as equal wire savings or equal speedup.
- Validate production Compose, secret-file conflict/loading, health checks,
  limits and redacted counters. Keep NET_ADMIN and packet-loss injection solely
  in the isolated lab. Review actual1%/5% netem results before WAN claims.
- Read [operations/threat model](README.md), [benchmark limits](benchmark.md)
  and [migration](phase-05.md). The peer data plane remains relay-only and
  single-file; archive-adapted small-file tests are labeled as such.
- If a release is approved later, use **Prepare Release** as required by
  repository `AGENTS.md`, verify versions/signatures/artifacts, then review the
  draft. Do not manually create/move a tag or imply this commit is a release.
