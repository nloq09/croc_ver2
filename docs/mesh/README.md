# Group file transfer

Use [the group CLI examples](../../README.md#gửi-tệp-cho-nhiều-người) to start
one verified file transfer in a relay room. Every receiver has one authenticated
connection to the room owner through the relay. In the default mode, the
relay rejects streams between receivers, including after their admission.

- Standard invitations start with `g1-` and support one file up to 32 MiB,
  2–10 receiver slots, and a deadline up to 90 seconds.
- `--scalable` generates `g2-` invitations for one file up to 2 GiB,
  2–20 receiver slots, and a deadline up to 30 minutes.
- Add `--p2p` on the sender to create an `m3-` invitation, or combine it
  with `--scalable` for `m4-`. These rooms let receivers exchange verified
  chunks over authenticated peer streams carried by the relay. Receivers
  detect the mode from the invitation.
- The sender stays online until the deadline or Ctrl+C. Receivers in a
  sender-only room exit after publication. P2P receivers keep sharing
  verified chunks until their session deadline or disconnect.
- If the sender disconnects during a download, the receiver keeps partial
  data for a later attempt. `--continue-peers` lets P2P receivers keep
  downloading from already authorized peers while their tickets remain valid.
- Use the same output directory to resume. Each recovered chunk is checked
  against the authenticated manifest. A new sender session uses a new
  invitation. Use `--resume=false` to disable partial reuse.
- `--max-upload-rate` limits each uploading endpoint across its active
  streams. `--per-link-upload-rate` limits each stream. The defaults are
  1 MiB/s total and no per-stream limit.

Run `croc relay-check` against the selected relay before sharing an
invitation. Both the client and the relay must support distribution rooms.
See [relay setup and operations](../self-hosted-relay.md).

The [peer chunk protocol](chunk-exchange.md) explains the P2P data path.
The [phase reports](phase-05.md) and [benchmark history](benchmark.md)
record earlier snapshots and experiments.
