# Boundless patches

Base: upstream v0.29.0 (`c2921718b76f0ed8c69a895397ed981e4a321f6f`).

## Continue reading informational handshake responses

Upstream v0.30.0 still verifies the first complete client response head and
hands the rest to the upgrade or refusal handler. The Boundless MQTT WebSocket
adapter and product Client need the final response and the bytes following it.
Consume informational heads in the native parse state. A final 101 uses the list checks below. A final refusal still carries the native tail.
EOF, syntax and the existing order of cumulative byte, read count, pacing and
per-head field guards retain their existing behavior. The byte, pacing and
client field guards now identify their actual refusal for those two adapters.

Regression cases in `handshake::client::tests` cover split and coalesced heads,
the final head and tail, cumulative bytes, pacing and header fields.
Upstream submission is pending for review.

## Preserve the received Close; normalize only its automatic reply

Boundless #643: a raw Close carrying forbidden code 1005 was reported as a normal
peer end, with a retained 1002 and reason the peer never sent. The host upgrade,
public receive and selected Terminal path reproduced this on Boundless
`eb87987b84108990b6eacc3c45f7e141009c8ab7`. The MQTT WebSocket byte-stream adapter
also needs the original code when retaining its transport failure.

Upstream `WebSocketContext::do_close` changes Active to ClosedByPeer, replaces
a disallowed received code with 1002 / Protocol violation, queues that frame as
the automatic reply, and returns the replacement as the observed Message::Close.
Its ClosedByUs acknowledgement arm already returns the original input.
Upstream master `2f20dc53e2a8d09bba02970d7ba15c5f33fbc17a` still does this.
No public configuration or callback exposes the original code before replacement;
`CloseCode::is_allowed` is sufficient for the consumer once the input survives.

The patch retains `close` and maps its clone only for `Frame::close`. Only the
returned Active-arm observation changes. The state transition, queued automatic
reply, flushing, duplicate-close handling, acknowledgement, codec errors,
cancellation and other error paths remain upstream's implementation. There is
no new API or error variant. Boundless validates before admitting a public Close
item or proposing a normal end, and its existing bounded reader owns reply flush.

Regression: `tests/close_observation.rs` drives actual raw framing in client and
server roles. It asserts original invalid/valid/empty Close observation, the
automatic 1002 response for invalid codes, unchanged own-Close acknowledgement
without an additional response, and malformed-length/UTF-8 failures.

Validation on macOS arm64 (Darwin 27.2.0), local cargo in this clone:
`cargo test --test close_observation` passes 3 of 3 and `cargo test --lib protocol::`
passes 24. Restoring upstream's `do_close` makes `close_observation` fail (exit 101).
An earlier Windows run through the Boundless test pool,
`rt-shared-B-tungstenite-module-10656-1794050398`, passed the protocol-module
library tests and the close_observation binary. No full suite was run.

Consumer: Boundless `execution::interaction` (SocketResource Close classifier)
and `network::websocket` (MQTT WebSocket byte-stream adapter).

## Surface automatic reply overflow with a finite write cap

Upstream tries to append a queued automatic reply before draining old output.
On capacity refusal it restores the reply in `additional_send`. A client can
report successful flush after draining old bytes only. A server can terminate
after the same drain and tokio-tungstenite treats that termination as flush
success. An admitted reply also needs its real transport result before receive
EOF or server termination can certify it.

With a finite write cap, Ping and peer-first Close use one automatic append at
the existing codec check, with the role's wire mask. A refusal reports
`AutomaticReplyWriteBufferFull` with the configured maximum and any original
received Close before read yields a normal result. An admitted Close keeps its
pending write across receive EOF and reaches transport flush before server
termination. Unlimited sockets retain upstream's automatic retry path.
Application refusal and transport backpressure use the existing signals.

Regression coverage in `tests/automatic_reply_limit.rs` checks both roles,
Pong and Close overflow, the original Close, the separate application refusal,
exact fit, blocked output and transport flush failure.

## Incremental data frames for Program WebSockets

Boundless #1720. Upstream v0.30.0 still reserves the advertised frame length
in FrameCodec and collects fragments in WebSocketContext. Program upgrades in
src/host/http.rs and src/execution/native.rs opt into incremental_data so
src/execution/interaction/websocket.rs can fund assembly and validate UTF-8
outside the shared I/O lock. Other consumers still request whole messages.

In incremental mode check the original header width, role, reserved bits,
fragment ordering and declared frame and cumulative message lengths before
reading payload. Carry the mask offset across bounded slices and WouldBlock.
Return data as Message::Frame. The consumer owns text validation through FIN.
Controls retain their own 125-byte limit even for smaller data budgets.
PayloadTooLong carries the full declaration for Boundless's receive limit.
Invalid length encodings are protocol failures. Upstream close handling,
automatic replies, cancellation, timeout and I/O retry behavior are unchanged.

protocol::frame::incremental_tests covers split masks and pauses, short
read-ahead, large declarations, invalid widths, control interleaving, empty
FIN and cumulative refusal. Boundless exercises both upgrade roles.

## Negotiated RSV1 on incremental data

An incremental consumer can opt into permessage-deflate after negotiation.
The header parser rejects RSV1 on control frames and continuations. Only
the first slice of an initial data frame carries the bit. The consumer
owns decompression and decoded limits. Encoded lengths still pass header
admission. Whole readers and plain incremental readers reject RSV1.
See `rsv1_requires_negotiation_and_an_initial_data_frame`.

## Final HTTP switch

Upstream v0.30.0 compares only the first whole Connection and Upgrade
fields. Boundless Client transport and
network/websocket.rs for MQTT need token membership for Connection and a
single actual switch across Upgrade lines. Keep the same protocol errors
and handshake bounds. final_switch_and_connection_use_all_list_items
checks independent lists after 103, a substring and an extra switch.

With project approval, Boundless carries the Connection and Upgrade fix
for this inherited upstream defect. snapview/tungstenite-rs#575 addressed
Connection and was closed unmerged. Boundless has not filed an upstream
report yet. [TODO: add the upstream report link when filed.]

## Control frames during Close

Upstream v0.30.0 suppresses Pong after sending Close. Boundless's Program
reader in execution/interaction.rs continues reading until peer Close or
cutoff. Answer a crossing Ping there under the existing automatic reply
limits. Keep the application write ban and
the read gate after peer Close. crossing_ping_is_answered_before_peer_close
checks both roles with and without a finite cap.

With project approval, Boundless carries the Pong fix for the inherited
upstream defect tracked in snapview/tungstenite-rs#586.

Adopt upstream 2bff8c9 (snapview/tungstenite-rs#574). Version 0.30.0
classifies registered 1014 as invalid and replies 1002. Preserve the code
and reason for network/websocket.rs and echo them. close_observation
checks both roles and the unchanged handling of forbidden codes.
Neither change alters cancellation, timeout, flush or retry handling.

## Native client selections

The fork supports permessage-deflate on incremental reads. Boundless
host/http.rs negotiates it before entering the codec. The native handshake
in crates/client/src/transport.rs and network/websocket.rs for MQTT offers
no extensions and consumes no negotiation result. Reject extension fields
there. Upstream v0.30.0 skips that check and reads only the first Accept
and subprotocol fields. Reject repeated fields before handing off the
stream (RFC 6455 §§4.1, 11.3.3–4). Preserve missing selection and key
mismatch errors, refusal bodies, timeouts, cancellation and retry behavior.
The raw responses in final_selection_must_be_unambiguous_and_offered cover
a valid selection, conflicting keys, two selections and unsolicited deflate.
