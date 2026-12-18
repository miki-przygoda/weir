//! Transport-agnostic client core: the error type, the `WeirClient` struct, and
//! every method that only needs a blocking `Read + Write`.
//!
//! This lives apart from `unix.rs` for one reason: none of it depends on Unix.
//! While it sat inside the Unix module, `tls.rs` — which uses `TcpStream` and
//! rustls and nothing else — had to be gated `#[cfg(all(unix, feature = "tls"))]`
//! purely because it imports these two types. That made the mTLS client
//! Unix-only by file layout rather than by any real constraint.

use std::io::{self, Read, Write};

use weir_core::{
    Durability, Envelope, HEADER_LEN, Header, MAX_ACK_BATCH_PAYLOAD_LEN,
    MAX_BATCH_RECORDS_HARD_CAP, MAX_PAYLOAD_HARD_CAP, MAX_TRACKED_ACK_PAYLOAD_LEN, MessageType,
    NackReason, RecordCoordinate, decode_ack_batch, encode_batch_body,
};

/// Per-record outcomes for a [`push_batch`](WeirClient::push_batch).
///
/// `accepted[i]` is `true` when record `i` is durable at the requested tier.
///
/// **A cleared bit does not mean the record was never written.** It means *not
/// durable as of this reply* — retry it, and expect it may nonetheless have been
/// committed, because weir is at-least-once. A set bit inherits the crown
/// invariant and is the strong statement; a cleared bit is the weak one.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct BatchOutcome {
    /// One entry per record, in the order they were sent.
    pub accepted: Vec<bool>,
}

impl BatchOutcome {
    /// Whether every record in the batch is durable.
    #[must_use]
    pub fn all_accepted(&self) -> bool {
        self.accepted.iter().all(|&ok| ok)
    }

    /// Indices of the records that are not durable, in order — the set to retry.
    #[must_use]
    pub fn rejected_indices(&self) -> Vec<usize> {
        self.accepted
            .iter()
            .enumerate()
            .filter_map(|(i, &ok)| (!ok).then_some(i))
            .collect()
    }
}

/// The largest payload the *v1 response set* carries: `Ack` and
/// `HealthCheckResponse` are empty, `Nack` is one reason byte, and
/// `VersionMismatch` adds the daemon's wire version — 2 bytes.
///
/// A larger declared length on one of those responses is a desync or a non-weir
/// peer. A future wire version that grew this would arrive with a version bump
/// the client already rejects before reaching here.
const MAX_RESPONSE_PAYLOAD_LEN: usize = 2;

/// The pre-allocation cap for a response, chosen by the type the header
/// declares.
///
/// The cap is per message type rather than one flat number because
/// `AckTracked` — the only response that carries more than two bytes — is only
/// ever sent to a client that asked for it with a `PushTracked`. A client that
/// never sends one keeps the old 2-byte bound on every response it can receive,
/// which is exactly why adding the coordinate did not weaken anybody's
/// allocation guard.
fn max_response_payload_len(message_type: MessageType) -> usize {
    match message_type {
        MessageType::AckTracked => MAX_TRACKED_ACK_PAYLOAD_LEN,
        // The bitmap is bounded by MAX_BATCH_RECORDS_HARD_CAP, chosen so this
        // stays under MAX_TRACKED_ACK_PAYLOAD_LEN — weir's largest response
        // payload does not grow, so no allocation guard anywhere is weakened.
        MessageType::AckBatch => MAX_ACK_BATCH_PAYLOAD_LEN,
        _ => MAX_RESPONSE_PAYLOAD_LEN,
    }
}

/// The transport [`WeirClient`] uses when no type parameter is given.
///
/// Unix keeps the Unix-domain socket it has always defaulted to, so
/// `WeirClient` continues to mean `WeirClient<UnixStream>` there and no
/// existing signature changes. Elsewhere there is no such socket, so the
/// default is the TCP stream the TLS connector wraps.
#[cfg(unix)]
pub type DefaultTransport = std::os::unix::net::UnixStream;
/// The transport [`WeirClient`] uses when no type parameter is given.
#[cfg(not(unix))]
pub type DefaultTransport = std::net::TcpStream;

/// All errors that can be returned by [`WeirClient`] methods.
///
/// `#[non_exhaustive]`: the client error set may grow post-1.0 (it already gained
/// `VersionMismatch` during the 1.0 hardening), so downstream matches must carry
/// a wildcard arm and adding a variant later is not a breaking change.
#[derive(Debug)]
#[non_exhaustive]
pub enum ClientError {
    /// An I/O error on the underlying socket.
    Io(io::Error),
    /// The daemon sent a Nack with a recognised reason.
    Nack(NackReason),
    /// The daemon rejected the frame because its wire version differs from the
    /// client's. Carries the daemon's `WIRE_VERSION` (the second Nack-payload
    /// byte) so the caller can report both sides and decide whether to upgrade
    /// the daemon or downgrade the client.
    VersionMismatch {
        /// The wire-protocol version the daemon speaks.
        daemon_version: u8,
    },
    /// The daemon sent a Nack with an unrecognised reason byte.
    UnknownNack(u8),
    /// The payload exceeds the protocol hard cap in **bytes** and was rejected
    /// locally, before any bytes were sent: a single record over the cap, or a
    /// whole [`push_batch`](WeirClient::push_batch) body over it. A batch with
    /// too many *records* is [`TooManyRecords`][Self::TooManyRecords] instead.
    /// The daemon would always reject a payload this
    /// large (and a large frame can race the daemon's Nack-and-close, surfacing as
    /// a bare broken-pipe), so the client rejects it up front with no round-trip.
    /// A deployment's configured `max_payload_bytes` may be lower than this cap; a
    /// payload over that lower limit is reported by the daemon as
    /// [`ClientError::Nack`]`(`[`NackReason::PayloadTooLarge`]`)`.
    PayloadTooLarge {
        /// The rejected payload's length in bytes.
        len: usize,
        /// The protocol hard cap ([`weir_core::MAX_PAYLOAD_HARD_CAP`]).
        limit: usize,
    },
    /// A [`push_batch`](WeirClient::push_batch) carried more records than the
    /// protocol's batch hard cap and was rejected locally, before any bytes were
    /// sent. The connection stays usable; split the batch and retry.
    TooManyRecords {
        /// The number of records in the rejected batch.
        count: usize,
        /// The batch record hard cap ([`weir_core::MAX_BATCH_RECORDS_HARD_CAP`]).
        limit: usize,
    },
    /// The daemon's response violated the wire protocol.
    Protocol(String),
    /// `push_default` was called but no default durability was set.
    NoDefaultDurability,
    /// `push` was called with an empty payload, rejected locally before any bytes
    /// are sent. An empty payload IS the WAB end-of-records sentinel, so the daemon
    /// Nacks it ([`NackReason::EmptyPayload`]) and closes the connection; rejecting
    /// up front keeps the connection usable, mirroring the local
    /// [`PayloadTooLarge`][Self::PayloadTooLarge] reject.
    EmptyPayload,
}

impl ClientError {
    /// Whether the connection is still usable after this error.
    ///
    /// - **Recoverable (`true`)** — the connection is still usable: the error is a
    ///   *local* or *per-record* rejection that does **not** poison the client.
    ///   Retry a different payload, or continue, on the **same** client.
    /// - **Non-recoverable (`false`)** — the connection is dead or in an
    ///   indeterminate state: the error poisoned the client (set its internal
    ///   `poisoned`/`closed_after_nack` flag). **Drop this client and reconnect**;
    ///   every subsequent call on it will fail fast (see [`WeirClient::is_poisoned`]).
    ///
    /// This is the stable way to branch on whether to reconnect: [`ClientError`] is
    /// `#[non_exhaustive]`, so an exhaustive `match` on its variants will not compile
    /// downstream, and the variant set may grow post-1.0. Calling `is_recoverable`
    /// (or checking [`WeirClient::is_poisoned`] after a failed call) keeps working
    /// across additions.
    ///
    /// The classification is kept in lock-step with the client's poison logic: a
    /// variant is recoverable **iff** producing it does not set the client's
    /// `poisoned` or `closed_after_nack` flag.
    ///
    /// | Variant | Recoverable? | Why |
    /// |---|---|---|
    /// | [`PayloadTooLarge`][Self::PayloadTooLarge] | yes | local pre-send rejection; no bytes sent, connection untouched |
    /// | [`TooManyRecords`][Self::TooManyRecords] | yes | local pre-send rejection; no bytes sent, connection untouched |
    /// | [`EmptyPayload`][Self::EmptyPayload] | yes | local pre-send rejection; no bytes sent, connection untouched |
    /// | [`NoDefaultDurability`][Self::NoDefaultDurability] | yes | local misconfiguration; returned before any I/O |
    /// | [`Nack`][Self::Nack]`(`[`InternalError`][NackReason::InternalError]`)` | yes | transient daemon condition; the daemon keeps the connection open |
    /// | [`Nack`][Self::Nack]`(`any other reason`)` | no | the daemon closes the connection after the Nack |
    /// | [`VersionMismatch`][Self::VersionMismatch] | no | a Nack reason; the daemon closes the connection |
    /// | [`UnknownNack`][Self::UnknownNack] | no | a Nack reason; the daemon closes the connection |
    /// | [`Io`][Self::Io] | no | a socket read/write failure poisons the client |
    /// | [`Protocol`][Self::Protocol] | no | a malformed/aborted response poisons the client (also the "reconnect" guard error) |
    ///
    /// Note: a *server* `Nack(PayloadTooLarge)` (a payload over the daemon's
    /// configured cap) is **not** recoverable — the daemon Nacks then closes the
    /// connection — whereas the *local* [`PayloadTooLarge`][Self::PayloadTooLarge]
    /// error (a payload over the protocol hard cap, rejected before any bytes are
    /// sent) **is**. They are distinct variants despite the shared name.
    ///
    /// New `#[non_exhaustive]` variants default to **non-recoverable** (`false`):
    /// "drop and reconnect" is the safe assumption for an error this build does not
    /// yet understand.
    #[must_use]
    pub fn is_recoverable(&self) -> bool {
        match self {
            // Local, pre-I/O rejections: the connection was never touched.
            Self::PayloadTooLarge { .. }
            | Self::TooManyRecords { .. }
            | Self::NoDefaultDurability
            | Self::EmptyPayload => true,
            // The only Nack the daemon keeps the connection open for (transient);
            // every other Nack reason closes it (see `WeirClient::note_nack`).
            Self::Nack(NackReason::InternalError) => true,
            // Every other Nack reason closes the connection.
            Self::Nack(_) => false,
            // VersionMismatch / UnknownNack are Nack reasons too — the daemon
            // closes the connection after them (they route through `note_nack`).
            Self::VersionMismatch { .. } | Self::UnknownNack(_) => false,
            // A socket failure poisons the client; a protocol violation either
            // poisons it (bad response) or IS the "drop and reconnect" guard error.
            Self::Io(_) | Self::Protocol(_) => false,
            // `#[non_exhaustive]`: a future variant we don't recognise — assume the
            // worst (reconnect) rather than risk reusing a poisoned connection.
            // Unreachable within this crate (all current variants are matched
            // above), but required so the match stays total if a variant is added.
            #[allow(unreachable_patterns)]
            _ => false,
        }
    }
}

impl std::fmt::Display for ClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "socket I/O error: {e}"),
            Self::Nack(r) => write!(f, "server nack: {r:?}"),
            Self::VersionMismatch { daemon_version } => write!(
                f,
                "wire version mismatch: daemon speaks v{daemon_version}, this client speaks v{}",
                weir_core::WIRE_VERSION
            ),
            Self::UnknownNack(b) => write!(f, "server nack with unknown reason {b:#04x}"),
            Self::PayloadTooLarge { len, limit } => write!(
                f,
                "payload too large: {len} bytes exceeds the {limit}-byte protocol hard cap"
            ),
            Self::TooManyRecords { count, limit } => write!(
                f,
                "too many records: {count} exceeds the {limit}-record batch hard cap"
            ),
            Self::Protocol(msg) => write!(f, "protocol error: {msg}"),
            Self::NoDefaultDurability => {
                write!(f, "push_default called but no default durability was set")
            }
            Self::EmptyPayload => write!(
                f,
                "payload is empty; rejected locally (an empty payload is the WAB end-of-records sentinel)"
            ),
        }
    }
}

impl std::error::Error for ClientError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for ClientError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// A synchronous blocking client for one connection to the weir daemon.
///
/// The type parameter `S` is the underlying transport. The default is
/// [`DefaultTransport`] — a Unix domain socket on Unix. When the `tls` feature
/// is enabled, `S` can also be `TlsStream` (TCP + mutual TLS).
///
/// The underlying stream runs in blocking mode. Each method sends one request
/// frame and reads one response frame before returning. Requests are not
/// pipelined; for concurrent producers, create one `WeirClient` per thread.
///
/// Drop the client to close the connection. The daemon treats EOF as a clean
/// disconnect.
pub struct WeirClient<S = DefaultTransport> {
    // pub(crate) so the TLS connector (a sibling module) can reach the
    // underlying TcpStream to apply socket timeouts (F43).
    pub(crate) stream: S,
    pub(crate) default_durability: Option<Durability>,
    /// Set once a response read fails (a timeout mid-frame, a partial/aborted
    /// read, or a protocol violation). The stream is then in an indeterminate
    /// state — leftover bytes from the aborted response could be mis-read as the
    /// NEXT request's reply, acking a record the daemon never confirmed (a false
    /// ack). Once poisoned, every method fails fast; the caller must reconnect
    /// (G04).
    pub(crate) poisoned: bool,
    /// Set once the daemon Nacked a frame for a reason that closes the connection
    /// (every Nack except the transient `InternalError`). The connection is then
    /// cleanly dead — the next call would otherwise just hit a broken pipe — so we
    /// fail fast with a clear "reconnect" error instead (QA#2).
    pub(crate) closed_after_nack: bool,
}

// Manual Debug (not derived): a `#[derive(Debug)]` would require `S: Debug`, which
// excludes `WeirClient<TlsStream>` (rustls's `StreamOwned` is not `Debug`). Print
// the non-secret fields and omit the transport so every client type — Unix and
// TLS — implements `Debug` (C-DEBUG, S40).
impl<S> std::fmt::Debug for WeirClient<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WeirClient")
            .field("default_durability", &self.default_durability)
            .field("poisoned", &self.poisoned)
            .field("closed_after_nack", &self.closed_after_nack)
            .finish_non_exhaustive()
    }
}

// ── Shared methods over any blocking Read+Write transport ──────────────────────

impl<S: Read + Write> WeirClient<S> {
    /// Sets the default durability tier used by [`push_default`][Self::push_default].
    pub fn set_default_durability(&mut self, durability: Durability) {
        self.default_durability = Some(durability);
    }

    /// Pushes `payload` to the daemon with the given `durability` tier.
    ///
    /// Blocks until the daemon replies. On `Ack` the record is durably stored
    /// according to the requested tier. On `Nack` returns the reason as
    /// [`ClientError::Nack`].
    ///
    /// An `Ack` means the record is durably **buffered** at the requested tier —
    /// **not** that it has reached the downstream sink yet (the daemon drains in
    /// batches once a segment seals). See the crate-level "Ack vs. delivery" note.
    ///
    /// The ack is **per record, not a liveness probe for the next one.** If the
    /// daemon dies (or the socket is severed) between two pushes, the *first*
    /// push after the failure can still return `Ok` — its frame was written and
    /// acked, or the breakage isn't observed until the next read/write — and only
    /// the *following* push surfaces the broken pipe. So a single `Ok` does not
    /// guarantee the connection is healthy for subsequent pushes. After any push
    /// error, branch on [`ClientError::is_recoverable`] /
    /// [`is_poisoned`][Self::is_poisoned] to decide whether to keep using this
    /// client or drop and reconnect, rather than assuming a prior `Ok` proved the
    /// connection good.
    #[must_use = "a dropped push result hides whether the record was acked; an \
                  unhandled Nack also closes the connection"]
    pub fn push(
        &mut self,
        payload: impl AsRef<[u8]>,
        durability: Durability,
    ) -> Result<(), ClientError> {
        let resp = self.send_record(MessageType::Push, payload, durability)?;
        match resp.header().message_type() {
            MessageType::Ack => Ok(()),
            // A Nack may carry an empty payload, which `nack_error` reports as a
            // `Protocol` desync; poison in that case (see `surface_nack`).
            MessageType::Nack => Err(self.surface_nack(resp.payload())),
            // Any other frame type is a stream desync: the daemon sent something we
            // never expect here, so leftover/unexpected bytes could be mis-read as a
            // later reply (a false ack). Poison the connection (Protocol → not
            // recoverable, matching `ensure_usable`).
            other => {
                self.poisoned = true;
                Err(ClientError::Protocol(format!(
                    "expected Ack or Nack, got {other:?}"
                )))
            }
        }
    }

    /// Pushes `payload` and returns the [`RecordCoordinate`] the daemon assigned
    /// it — where the record landed in the write-ahead buffer, and the id the
    /// downstream sink will see for it.
    ///
    /// Identical to [`push`][Self::push] in every other respect: same durability
    /// tiers, same local guards, same Nack reasons, same connection effects. It
    /// sends `PushTracked` instead of `Push` and reads back an `AckTracked`.
    ///
    /// # What the coordinate is for
    ///
    /// The [`record_id`][RecordCoordinate::record_id] is byte-identical to the
    /// per-record idempotency key the drain hands the sink (the HTTP sink's
    /// `Idempotency-Key: sha256:<hex>` header, the S3 sink's object name), so a
    /// producer can reconcile what it sent against what the downstream received.
    /// That is the question `push` alone cannot answer.
    ///
    /// # What it is not
    ///
    /// - **Not a delivery receipt.** Like `push`, an ack means the record is
    ///   durably buffered at the requested tier — not that it has reached the
    ///   sink. The coordinate says where it will be read from, not that it has
    ///   been read.
    /// - **Not a gap-free sequence.** The coordinate is a buffer address. Other
    ///   producers' records interleave, so one producer's indices have holes.
    /// - **Not a durability upgrade.** A `Buffered` push gets a coordinate too,
    ///   and can still be lost on power loss; the tier still decides that.
    ///
    /// # Talking to a daemon that predates this
    ///
    /// A daemon built before `PushTracked` existed rejects the frame with
    /// [`NackReason::UnknownMessage`] and closes the connection — the protocol's
    /// existing permanent-error path for version skew. So
    /// `Err(ClientError::Nack(NackReason::UnknownMessage))` from this method
    /// means "this daemon does not support tracked pushes"; fall back to
    /// [`push`][Self::push] on a fresh connection.
    #[must_use = "a dropped push result hides whether the record was acked; an \
                  unhandled Nack also closes the connection"]
    pub fn push_tracked(
        &mut self,
        payload: impl AsRef<[u8]>,
        durability: Durability,
    ) -> Result<RecordCoordinate, ClientError> {
        let resp = self.send_record(MessageType::PushTracked, payload, durability)?;
        match resp.header().message_type() {
            MessageType::AckTracked => {
                RecordCoordinate::decode(resp.payload()).map_err(|e| {
                    // The frame was well-formed and fully consumed, so the stream
                    // is still in sync — but a daemon whose coordinate layout this
                    // build cannot read is a version skew that every subsequent
                    // tracked push would hit again. Poison so the caller
                    // reconnects (and so `is_poisoned` stays the exact complement
                    // of `is_recoverable`, which the crate promises).
                    self.poisoned = true;
                    ClientError::Protocol(format!("malformed record coordinate: {e}"))
                })
            }
            MessageType::Nack => Err(self.surface_nack(resp.payload())),
            // A bare Ack here is NOT success: the daemon accepted the record but
            // did not answer the question that was asked, and reporting Ok would
            // hand the caller a coordinate it never received. Treat it as the
            // protocol violation it is.
            other => {
                self.poisoned = true;
                Err(ClientError::Protocol(format!(
                    "expected AckTracked or Nack, got {other:?}"
                )))
            }
        }
    }

    /// The shared send half of [`push`][Self::push] and
    /// [`push_tracked`][Self::push_tracked]: the local guards, the frame write,
    /// and the response read. Returns the response frame for the caller to
    /// interpret, because that is the only part the two differ on.
    fn send_record(
        &mut self,
        message_type: MessageType,
        payload: impl AsRef<[u8]>,
        durability: Durability,
    ) -> Result<Envelope, ClientError> {
        self.ensure_usable()?;
        let bytes = payload.as_ref();
        // Local guard against an empty payload. An empty payload IS the WAB
        // end-of-records sentinel, so the daemon Nacks it (NackReason::EmptyPayload)
        // and closes the connection — which would poison this client. Reject it up
        // front, before any bytes are sent, so the connection stays usable
        // (recoverable), mirroring the hard-cap guard below.
        if bytes.is_empty() {
            return Err(ClientError::EmptyPayload);
        }
        // Local guard against the protocol hard cap. The daemon always rejects a
        // payload this large, and for a big frame it Nacks then closes the
        // connection before we finish streaming — so the Nack races our write and
        // would surface as a bare broken-pipe. Reject up front, no round-trip, with
        // a clear typed error. (A deployment's configured cap may be lower than the
        // hard cap; a payload over that lower limit still goes to the daemon and is
        // handled by the write-error recovery below.)
        if bytes.len() > MAX_PAYLOAD_HARD_CAP {
            return Err(ClientError::PayloadTooLarge {
                len: bytes.len(),
                limit: MAX_PAYLOAD_HARD_CAP,
            });
        }
        // Two copies: into the Payload here, then into the frame by encode().
        // Encoding straight from `bytes` needs a slice encoder in weir-core.
        let payload = weir_core::Payload::copy_from_slice(bytes);
        let header = Header::new(message_type, durability, 0);
        let frame = Envelope::new(header, payload).encode();

        self.send_frame(&frame)
    }

    /// Writes one frame and reads its reply, with the recovery every caller
    /// needs: a daemon that Nacks and closes mid-write leaves its reason in our
    /// receive buffer, and surfacing that beats a bare broken-pipe.
    fn send_frame(&mut self, frame: &[u8]) -> Result<Envelope, ClientError> {
        if let Err(write_err) = self.stream.write_all(frame) {
            if let Ok(resp) = self.read_response()
                && resp.header().message_type() == MessageType::Nack
            {
                self.closed_after_nack = true;
                return Err(nack_error(resp.payload()));
            }
            self.poisoned = true;
            return Err(write_err.into());
        }

        self.read_response()
    }

    /// Records that a Nack closed the connection (every reason except the
    /// transient `InternalError`, which the daemon keeps open) so the next call
    /// fails fast with a clear reconnect error rather than a broken pipe (QA#2).
    /// Returns the error unchanged for convenient `Err(self.note_nack(e))` use.
    fn note_nack(&mut self, err: ClientError) -> ClientError {
        if !matches!(err, ClientError::Nack(NackReason::InternalError)) {
            self.closed_after_nack = true;
        }
        err
    }

    /// Decodes a Nack frame's payload and records its connection effect.
    ///
    /// `nack_error` maps a well-formed Nack to a `Nack`/`VersionMismatch`/`UnknownNack`
    /// error (routed through [`note_nack`][Self::note_nack] to mark a closing Nack),
    /// but an **empty** Nack payload is a stream desync that it reports as
    /// [`ClientError::Protocol`]. A desync means leftover/unexpected bytes could be
    /// mis-read as a later reply (a false ack), so we poison the connection in that
    /// case — keeping `Protocol` non-recoverable and `is_poisoned()` in agreement.
    fn surface_nack(&mut self, payload: &[u8]) -> ClientError {
        match nack_error(payload) {
            ClientError::Protocol(msg) => {
                self.poisoned = true;
                ClientError::Protocol(msg)
            }
            other => self.note_nack(other),
        }
    }

    /// Pushes at the connection's default durability tier.
    ///
    /// Returns [`ClientError::NoDefaultDurability`] if no default was set via
    /// [`set_default_durability`][Self::set_default_durability] (or via a
    /// `connect_with_default` / `connect_tls` constructor that accepted a
    /// `default_durability`).
    pub fn push_default(&mut self, payload: impl AsRef<[u8]>) -> Result<(), ClientError> {
        let d = self
            .default_durability
            .ok_or(ClientError::NoDefaultDurability)?;
        self.push(payload, d)
    }

    /// [`push_tracked`][Self::push_tracked] at the connection's default
    /// durability tier.
    ///
    /// Returns [`ClientError::NoDefaultDurability`] if no default was set.
    /// Pushes N records in one round trip and reports each one's fate.
    ///
    /// Returns a [`BatchOutcome`] whose `accepted[i]` says whether record `i` is
    /// durable at the requested tier. **A partial result is `Ok`, not `Err`** —
    /// [`ClientError`] describes the *connection*, and after a partial batch the
    /// connection is fine. Inspect the outcome; do not assume success from `Ok`.
    ///
    /// # What a cleared bit means
    ///
    /// Not *"this record was never written"*. It means **not durable as of this
    /// reply — retry it, and expect that it may nonetheless have been written**.
    /// weir is at-least-once, and a record whose ack timed out may still be
    /// committed by the flusher afterwards. A set bit is the strong statement
    /// (it inherits the crown invariant: acked ⇒ durable); a cleared bit is the
    /// weak one. Building exactly-once retry on cleared bits does not work.
    ///
    /// Every *validation* failure — an empty record, one over the cap, a framing
    /// disagreement — rejects the whole frame with a `Nack` and closes the
    /// connection, exactly as a malformed single push does. So a bitmap only
    /// ever reports transient, retryable failures.
    ///
    /// The daemon's payload cap applies to the whole batch body, not to each
    /// record, so a batch of records that each fit can still be too large. This
    /// method refuses a body over the 16 MiB hard cap locally, as a recoverable
    /// [`ClientError::PayloadTooLarge`] that leaves the connection usable. A
    /// daemon whose `max_payload_bytes` is lower answers `Nack(PayloadTooLarge)`
    /// and closes the connection. A batch of more than
    /// [`weir_core::MAX_BATCH_RECORDS_HARD_CAP`] records is refused locally as a
    /// recoverable [`ClientError::TooManyRecords`].
    ///
    /// A daemon predating `PushBatch` answers `Nack(UnknownMessage)` and closes;
    /// that surfaces as a poisoning [`ClientError`], so reconnect and use
    /// [`push`](WeirClient::push).
    #[must_use = "a batch can partially succeed; inspect `accepted` or call \
                  `all_accepted()` — discarding it hides which records need retrying"]
    pub fn push_batch(
        &mut self,
        records: &[impl AsRef<[u8]>],
        durability: Durability,
    ) -> Result<BatchOutcome, ClientError> {
        self.ensure_usable()?;

        // Local guards, before any bytes are sent. Each of these would be a
        // Nack-and-close at the daemon, which would poison this client; refusing
        // here keeps the connection usable, mirroring `send_record`.
        if records.is_empty() {
            return Err(ClientError::EmptyPayload);
        }
        if records.len() > MAX_BATCH_RECORDS_HARD_CAP {
            return Err(ClientError::TooManyRecords {
                count: records.len(),
                limit: MAX_BATCH_RECORDS_HARD_CAP,
            });
        }
        let slices: Vec<&[u8]> = records.iter().map(AsRef::as_ref).collect();
        for s in &slices {
            if s.is_empty() {
                return Err(ClientError::EmptyPayload);
            }
            if s.len() > MAX_PAYLOAD_HARD_CAP {
                return Err(ClientError::PayloadTooLarge {
                    len: s.len(),
                    limit: MAX_PAYLOAD_HARD_CAP,
                });
            }
        }

        let body = encode_batch_body(&slices);
        // The daemon caps the whole frame payload, not just each record, so a
        // batch of records that each fit can still encode to a body over the
        // hard cap. Refuse it here for the same reason as the per-record check.
        if body.len() > MAX_PAYLOAD_HARD_CAP {
            return Err(ClientError::PayloadTooLarge {
                len: body.len(),
                limit: MAX_PAYLOAD_HARD_CAP,
            });
        }
        let header = Header::new(MessageType::PushBatch, durability, 0);
        let frame = Envelope::new(header, body).encode();
        let resp = self.send_frame(&frame)?;

        match resp.header().message_type() {
            MessageType::AckBatch => {
                let accepted = decode_ack_batch(resp.payload(), slices.len()).map_err(|e| {
                    // The frame was well-formed and fully consumed, so the
                    // stream is in sync — but a reply this build cannot read
                    // is a version skew every later batch would hit again.
                    // Poison so the caller reconnects.
                    self.poisoned = true;
                    ClientError::Protocol(format!("malformed AckBatch payload: {e}"))
                })?;
                Ok(BatchOutcome { accepted })
            }
            // A bare Ack means the peer did not understand what was asked. The
            // request determines the response shape, so treating this as success
            // would report N records durable on the strength of a reply that
            // describes one.
            MessageType::Ack => {
                self.poisoned = true;
                Err(ClientError::Protocol(
                    "daemon answered a PushBatch with a bare Ack; the records may be \
                     durable but their individual outcomes are unknown"
                        .to_string(),
                ))
            }
            other => {
                self.poisoned = true;
                Err(ClientError::Protocol(format!(
                    "unexpected response to a PushBatch: {other:?}"
                )))
            }
        }
    }

    /// [`push_tracked`][Self::push_tracked] at the connection's default
    /// durability tier.
    ///
    /// Returns [`ClientError::NoDefaultDurability`] if no default was set.
    pub fn push_tracked_default(
        &mut self,
        payload: impl AsRef<[u8]>,
    ) -> Result<RecordCoordinate, ClientError> {
        let d = self
            .default_durability
            .ok_or(ClientError::NoDefaultDurability)?;
        self.push_tracked(payload, d)
    }

    /// Sends a `HealthCheck` frame and returns `Ok(())` on a valid
    /// `HealthCheckResponse`. Returns an error if the daemon is unreachable
    /// or responds with a Nack.
    pub fn health_check(&mut self) -> Result<(), ClientError> {
        self.ensure_usable()?;
        let header = Header::new(MessageType::HealthCheck, Durability::Durable, 0);
        let frame = Envelope::new(header, vec![]).encode();
        // Poison on a write failure, exactly as `push` does. A bare `?` here
        // left the client in a state the crate documents as impossible: the
        // error is non-recoverable while `is_poisoned()` returns false, and
        // those two are promised to be equivalent (see `is_poisoned`). A partial
        // write of the frame also desyncs the stream, which is precisely what
        // poisoning exists to stop the caller from ignoring.
        if let Err(e) = self.stream.write_all(&frame) {
            self.poisoned = true;
            return Err(e.into());
        }

        let resp = self.read_response()?;
        match resp.header().message_type() {
            MessageType::HealthCheckResponse => Ok(()),
            // An empty Nack payload is a desync `nack_error` reports as `Protocol`;
            // poison in that case (see `surface_nack`).
            MessageType::Nack => Err(self.surface_nack(resp.payload())),
            // Any other frame type is a stream desync: poison the connection so a
            // later call can't mis-read a stale frame as its reply (Protocol → not
            // recoverable, matching `ensure_usable`).
            other => {
                self.poisoned = true;
                Err(ClientError::Protocol(format!(
                    "expected HealthCheckResponse, got {other:?}"
                )))
            }
        }
    }

    /// Whether this client's connection is dead and must be rebuilt.
    ///
    /// Reports the union of the two ways a connection becomes unusable, so it is the
    /// exact complement of [`is_recoverable`][ClientError::is_recoverable] for the
    /// error that caused it:
    ///
    /// - an **indeterminate stream** (the internal `poisoned` flag) — a
    ///   response-read failure/timeout, a protocol violation in the reply, or any
    ///   stream desync (an unexpected daemon message type, an empty-payload Nack);
    ///   leftover/unexpected bytes could be mis-read as a later reply (a false ack);
    /// - a **connection-closing Nack** (the internal `closed_after_nack` flag) —
    ///   every Nack reason except the transient
    ///   [`InternalError`][NackReason::InternalError], after which the daemon closes
    ///   the connection.
    ///
    /// In either state **every** method fails fast (it will not touch the socket
    /// again); the caller must drop this client and open a fresh connection.
    ///
    /// A long-lived producer thread (e.g. one driven from an async runtime) should
    /// check this after a failed call — or, equivalently, branch on
    /// [`ClientError::is_recoverable`] — and rebuild the connection when it reports
    /// poisoned / non-recoverable, rather than retrying on the dead client:
    ///
    /// ```no_run
    /// # use weir_client::{WeirClient, ClientError};
    /// # use weir_core::Durability;
    /// # fn reconnect() -> WeirClient { unreachable!() }
    /// # let mut client = reconnect();
    /// if let Err(e) = client.push(b"record", Durability::Durable) {
    ///     if !e.is_recoverable() || client.is_poisoned() {
    ///         client = reconnect(); // drop the dead client, rebuild
    ///     }
    /// }
    /// ```
    ///
    /// See [`ClientError::is_recoverable`] for the per-error view of the same
    /// distinction (recoverable = connection still usable; non-recoverable = drop
    /// and reconnect). The two are kept equivalent: `is_poisoned()` is true after a
    /// failed call exactly when that call's error is non-recoverable.
    #[must_use]
    pub fn is_poisoned(&self) -> bool {
        self.poisoned || self.closed_after_nack
    }

    /// Returns the poisoned-connection error if a prior response read failed.
    /// Once poisoned the stream may hold leftover bytes from an aborted response
    /// that would be mis-read as this call's reply — a false ack — so we refuse
    /// to use it (G04). The caller must drop the client and reconnect.
    pub(crate) fn ensure_usable(&self) -> Result<(), ClientError> {
        if self.closed_after_nack {
            return Err(ClientError::Protocol(
                "connection closed by the daemon after a Nack; \
                 drop this client and reconnect before sending again"
                    .into(),
            ));
        }
        if self.poisoned {
            return Err(ClientError::Protocol(
                "client connection poisoned by a prior response-read error/timeout; \
                 drop this client and reconnect before sending again"
                    .into(),
            ));
        }
        Ok(())
    }

    fn read_response(&mut self) -> Result<Envelope, ClientError> {
        // Any failure here leaves the stream in an indeterminate state (a timeout
        // mid-frame, a partial/aborted read, or a protocol violation): the unread
        // tail of this response could be mis-read as the NEXT request's reply.
        // Poison the client so every subsequent call fails fast (G04).
        let result = self.read_response_inner();
        if result.is_err() {
            self.poisoned = true;
        }
        result
    }

    fn read_response_inner(&mut self) -> Result<Envelope, ClientError> {
        let mut header_buf = [0u8; HEADER_LEN];
        self.stream.read_exact(&mut header_buf)?;

        let header =
            Header::decode(&header_buf).map_err(|e| ClientError::Protocol(e.to_string()))?;

        let payload_len = header.payload_len() as usize;
        // Cap before allocating. The bound is the RESPONSE bound, not the record
        // one: an `Ack` / `HealthCheckResponse` carries 0 bytes, a `Nack` 1 (2 for
        // `VersionMismatch`), and an `AckTracked` at most one record coordinate —
        // see the producer checklist in docs/wire_protocol.md, which tells every
        // other implementer to "cap the response payload_len at a few bytes".
        //
        // This used to compare against MAX_PAYLOAD_HARD_CAP (16 MiB), the cap on
        // a RECORD being sent the other way. So the reference client violated the
        // checklist it publishes: a desynced or hostile peer could make it
        // allocate 16 MiB and — with the default `read_timeout` of None — block
        // forever waiting for bytes that never come.
        //
        // The bound is taken from the type the header declares, so a client that
        // never asks for a coordinate never accepts a payload larger than the two
        // bytes it always could.
        let cap = max_response_payload_len(header.message_type());
        if payload_len > cap {
            return Err(ClientError::Protocol(format!(
                "response payload_len {payload_len} exceeds the {cap}-byte cap for \
                 {:?}; refusing to allocate",
                header.message_type()
            )));
        }
        let mut payload_buf = vec![0u8; payload_len];
        if payload_len > 0 {
            self.stream.read_exact(&mut payload_buf)?;
        }

        let mut crc_buf = [0u8; 4];
        self.stream.read_exact(&mut crc_buf)?;
        let expected = u32::from_le_bytes(crc_buf);
        let computed = crc32fast::hash(&payload_buf);
        if expected != computed {
            return Err(ClientError::Protocol(format!(
                "response payload CRC mismatch: expected {expected:#010x}, computed {computed:#010x}"
            )));
        }

        Ok(Envelope::new(header, payload_buf))
    }

    /// Crate-internal constructor so `tls.rs` can build the struct without
    /// going through a Unix-socket constructor.
    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    pub(crate) fn from_parts(stream: S, default_durability: Option<Durability>) -> Self {
        Self {
            stream,
            default_durability,
            poisoned: false,
            closed_after_nack: false,
        }
    }
}

pub(crate) fn nack_error(payload: &[u8]) -> ClientError {
    match payload.first().copied() {
        Some(b) => match NackReason::try_from(b) {
            // A VersionMismatch Nack carries the daemon's WIRE_VERSION as a
            // second payload byte (`[0x02, daemon_version]`). Surface it so the
            // caller can report both sides; fall back to the bare reason if the
            // daemon (somehow) omitted it.
            Ok(NackReason::VersionMismatch) => match payload.get(1).copied() {
                Some(daemon_version) => ClientError::VersionMismatch { daemon_version },
                None => ClientError::Nack(NackReason::VersionMismatch),
            },
            Ok(r) => ClientError::Nack(r),
            Err(_) => ClientError::UnknownNack(b),
        },
        None => ClientError::Protocol("Nack frame had empty payload".into()),
    }
}
