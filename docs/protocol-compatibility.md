# Protocol compatibility

Application dependency upgrades and new transports do not inherently require
a new transfer protocol. Peerline currently uses one exact transfer-protocol
version across TCP/BLE, WebSocket tunnels and libp2p; it does not yet negotiate
a range of versions or optional capabilities. The rendezvous descriptor version
and libp2p stream identifiers are separate from this transfer version.

## Why v5 rejects v4 and v3

Protocol v5 introduces single-pass cut-through archive streaming, prefix-verified
resume checkpoints, full-duplex single-stream libp2p transfers (`/peerline/transfer-stream/5`),
and authenticated completion acknowledgements (`SecureFrame::CompleteAck`) across
byte streams, libp2p streams, and WebSocket tunnels:

- `ClientIntro` carries an optional `archive_bytes` alongside `raw_archive_bytes`
  so senders can complete the handshake and transmit the first encrypted file
  chunk immediately from `stat` metadata without pre-compressing multi-gigabyte
  trees to temporary disk storage.
- `ArchiveFrame` moves per-file BLAKE3 digests from `FileStart` to `FileEnd` so
  each source file is read once on the sender while still being verified in
  private staging before persistence on the receiver.
- `ServerIntro` carries `resume_blake3` for the receiver's durable prefix, and
  `SecureFrame::Header` carries `reset_resume` so in-place source edits between
  retries reset cleanly to offset zero instead of failing after transfer completion.
- `SecureFrame::Done` carries the authenticated final `archive_bytes` and
  `archive_blake3` digest.

Older peers cannot parse these v5 handshake or secure frames and must therefore
be rejected explicitly under the current compatibility policy. AirDrop uses its
separate native protocol and is unaffected.

## Rejection behavior

- The intro keeps a stable Postcard enum tag (client `0`, server `1`), followed
  by a `u16` protocol version. Decoders inspect that prefix before interpreting
  the version-specific body. Future intro formats must preserve this prefix.
- A version other than `5`, including v3, v4, or an unknown future version, is
  rejected. The reply uses the existing Error tag (`5`) and string representation
  that older peers already understand. Libp2p receivers also retain the legacy
  `/peerline/transfer/1` request/response listener solely to return this explicit
  version-mismatch error to older libp2p senders.
- An incompatible incoming intro is rejected before authentication, session
  creation, resume-cache cleanup/creation or writing received files. The
  receiver remains available for a compatible connection.
- A sender receiving an incompatible intro or an old peer's Error stops that
  attempt before `ClientFinish` or file-data frames. Explicit incompatibility is
  non-retryable once candidate discovery/port probing has exhausted its options.
- Other candidates are still tried: a pre-authentication error is not proof of
  the intended peer's identity. If no candidate succeeds, a version/authentication
  failure is preserved instead of being overwritten by a later socket error.
- Malformed/truncated prefixes and oversized frames fail decoding rather than
  being interpreted as another version. They may produce a generic framing or
  transport error; there is no reliable version number to report in that case.

The local `UnsupportedIntro` decoding result is excluded from serialization;
this diagnostic path does not alter valid v5 messages or add a new wire tag.
The selected version remains bound into the authenticated handshake transcript.

## Regression coverage

Tests cover v3, v4, invalid zero and future versions (including `u16::MAX`),
changed or malformed intro bodies, stable error tags, early rejection on byte
streams, WebSockets and legacy libp2p request/response streams, preservation of
a usable receiver, no receive-state creation, no sender `ClientFinish` after
rejection, and port/candidate errors arriving in either order. A compatible
later port still succeeds after an incompatible earlier port.
