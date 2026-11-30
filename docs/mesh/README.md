# Multi-receiver distribution

Use [the group CLI examples](../../README.md#gửi-tệp-cho-nhiều-người) to start
one verified file transfer in a relay room. Every receiver has one authenticated
connection to the room owner through the relay. The relay rejects streams
between receivers, including after their admission.

- Standard invitations start with `g1-` and support one file up to 32 MiB,
  2–10 receiver slots, and a deadline up to 90 seconds.
- `--scalable` generates `g2-` invitations for one file up to 2 GiB,
  2–20 receiver slots, and a deadline up to 30 minutes.
- The sender stays online until the deadline or Ctrl+C. A receiver exits
  after successful verification and publication. If the sender disconnects
  during download, the receiver keeps partial data for a later attempt.
- Use the same output directory to resume. Each recovered chunk is checked
  against the authenticated manifest. A new sender session uses a new
  invitation. Use `--resume=false` to disable partial reuse.
- `--max-upload-rate` limits the sender across all active receivers.
  `--per-link-upload-rate` limits each receiver stream. Defaults are
  1 MiB/s total and no per-receiver limit.

Run `croc relay-check` against the selected relay before sharing an
invitation. Both the client and the relay must support distribution rooms.
See [relay setup and operations](../self-hosted-relay.md).

The [phase reports](phase-05.md), [peer chunk protocol](chunk-exchange.md),
and [benchmark history](benchmark.md) describe earlier mesh modes with
receiver seeding and `m2-`, `m3-`, or `m4-` invitations.
