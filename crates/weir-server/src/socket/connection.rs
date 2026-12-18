use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    task,
};
use tracing::debug;

use weir_core::{
    DecodeError, Durability, Envelope, HEADER_LEN, Header, MAX_PAYLOAD_HARD_CAP, MessageType,
    NackReason as WireNack, RecordCoordinate, WIRE_VERSION,
};
use weir_sink_sdk::RecordId;

use crate::{
    metrics::{
        Metrics, NackInternalCause, NackInternalLabel, NackLabel, NackReason as MetricNack,
        TierLabel, TierValue,
    },
    models::{AckOutcome, WorkUnit},
    queue::QueueSender,
    wab::segment::identity_at,
};

/// How long `handle_connection` waits for the queue to accept a work unit before
/// giving up and nacking. Prevents a saturated or dead worker pool from holding
/// socket connections open indefinitely.
pub const QUEUE_PUSH_TIMEOUT: Duration = Duration::from_secs(5);

/// How long `handle_connection` waits on the WAB ack oneshot before giving up
/// and nacking. Bounds the blast radius of a wedged flusher (one that hasn't
/// panicked but is stuck on a slow fsync, lock contention, etc.) so it can't
/// hold a connection's semaphore permit forever.
///
/// 30s is well above any healthy fsync (microseconds on SSD, ~100ms on
/// contended rotational disk) but short enough that an operator who hits this
/// timeout investigates rather than ignores. A producer whose record fires
/// the timeout receives Nack(InternalError); the record may still be durably
/// written by the eventual flusher completion — at-least-once semantics.
pub const ACK_TIMEOUT: Duration = Duration::from_secs(30);

/// Upper bound on how much payload buffer is allocated before the client has
/// proved it is actually sending. A frame declaring more than this gets the
/// remainder reserved only once this first slice has arrived.
///
/// 64 KiB is chosen to sit above essentially every real record — so the common
/// case still allocates once, reads once, and never reserves again — while
/// capping what a peer can reserve by lying in the header at a value that stays
/// harmless multiplied by `max_connections`. The 16 MiB hard cap still bounds
/// the payload itself; this bounds the *speculative* part of it.
const PAYLOAD_PREALLOC_CAP: usize = 64 * 1024;

/// Per-connection configuration derived from the server config.
#[derive(Clone)]
pub struct ConnectionConfig {
    /// Cap applied before allocation: `min(config.max_payload_bytes, MAX_PAYLOAD_HARD_CAP)`.
    /// The field already holds the effective minimum so no further clamping is needed here.
    pub max_payload_bytes: usize,
    /// Ceiling on records in one `PushBatch`.
    ///
    /// A safety bound, not a tuning knob: `record_count` is a `u16`, so without
    /// it a ~320 KiB frame could declare 65,535 records, all targeting the one
    /// queue partition its connection is pinned to.
    pub max_batch_records: usize,
    /// Deadline applied to each `read_exact` phase of a frame — the 16-byte
    /// header, the payload, and the 4-byte CRC are each bounded by this value.
    /// It is a whole-phase deadline, not a strict per-byte idle timer: a client
    /// that never sends (slowloris) and a client streaming a large payload
    /// pathologically slowly (e.g. <~`payload_len`/`read_timeout` B/s) are both
    /// cut off, so a connection can't hold a semaphore permit indefinitely. The
    /// `weir_connection_idle_timeout` counter is bumped in either case.
    pub read_timeout: Duration,
    /// Maximum time the handler will wait on the WAB ack oneshot. See
    /// [`ACK_TIMEOUT`] for the production default and rationale; tests
    /// override this to a short value so they don't need to mock the clock.
    pub ack_timeout: Duration,
    /// Target shard for every WorkUnit pushed on this connection. The accept
    /// loops (`socket::serve`, `socket::tcp::run`) take it from their
    /// `ShardRouter` at connection time: in production the (n mod k)-th
    /// ingest-capable shard, so a multi-shard config (shard_count > 1) fans
    /// out work across the per-shard WAB flusher threads that can take it.
    /// With shard_count = 1 every connection gets shard_id = 0.
    pub shard_id: u32,
    /// Soft cap on live WAB bytes; `0` disables the check. See
    /// `Config::wab_max_bytes`.
    pub wab_max_bytes: u64,
    /// Most recent WAB byte count, refreshed every 5 s by the gauge task in
    /// `main`. Read with `Ordering::Relaxed` — a stale read costs at most one
    /// extra accepted record, and the cap is documented as a soft bound.
    pub wab_bytes_now: Arc<AtomicU64>,
    /// Whether the cap is currently rejecting. Shared across connections so all
    /// of them agree, and so the low-water mark is honoured globally rather
    /// than per-connection.
    pub wab_cap_rejecting: Arc<AtomicBool>,
    /// Set by the `wab_dir` integrity thread in `main` once another instance
    /// PROVABLY owns the `wab_dir` (spec §3.1, D4b), just before the process
    /// exits with code 3. Every push after that is Nacked `InternalError`
    /// before it reaches the queue: acking it would write into segments the
    /// other daemon now recovers and deletes. One `Relaxed` load per push; it
    /// never goes back to `false`.
    pub wab_ownership_lost: Arc<AtomicBool>,
}

impl ConnectionConfig {
    /// The per-connection config both accept loops (Unix and TCP) build once,
    /// with the payload and batch caps clamped to their hard caps and
    /// `shard_id` 0, which the loop overrides per connection.
    pub(crate) fn template(
        max_payload_bytes: usize,
        max_batch_records: usize,
        read_timeout_secs: u64,
        wab_max_bytes: u64,
        wab_bytes_now: &Arc<AtomicU64>,
        wab_cap_rejecting: &Arc<AtomicBool>,
        wab_ownership_lost: &Arc<AtomicBool>,
    ) -> Self {
        ConnectionConfig {
            max_payload_bytes: max_payload_bytes.min(weir_core::MAX_PAYLOAD_HARD_CAP),
            max_batch_records: max_batch_records.min(weir_core::MAX_BATCH_RECORDS_HARD_CAP),
            read_timeout: Duration::from_secs(read_timeout_secs),
            ack_timeout: ACK_TIMEOUT,
            shard_id: 0,
            wab_max_bytes,
            wab_bytes_now: Arc::clone(wab_bytes_now),
            wab_cap_rejecting: Arc::clone(wab_cap_rejecting),
            wab_ownership_lost: Arc::clone(wab_ownership_lost),
        }
    }
}

/// Handles one client connection: parses frames in a loop, queues work units,
/// and sends Ack/Nack responses.
///
/// Frame parsing order (DoS hardening — never allocate before validating):
/// 1. Read exactly 16 bytes (header).
/// 2. `Header::decode()` — magic → version → header CRC.
/// 3. `payload_len` cap check before any heap allocation.
/// 4. Allocate and read exactly `payload_len` bytes.
/// 5. Read and validate 4-byte payload CRC32.
/// 6. Construct `WorkUnit`, push to queue via `spawn_blocking`.
/// 7. Await ack, send `Ack` or `Nack(InternalError)` back to client.
///
/// Any validation failure sends the appropriate Nack and closes the connection.
pub async fn handle_connection<S>(
    stream: S,
    queue_tx: QueueSender<WorkUnit>,
    config: ConnectionConfig,
    metrics: Arc<Metrics>,
    mut shutdown_rx: tokio::sync::watch::Receiver<bool>,
) -> io::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    // Wrap the stream in a BufReader so the typical Push frame (header +
    // payload + CRC) — which the client writes in a single write_all and
    // the kernel delivers in one packet — comes off the socket in one
    // read syscall instead of three. Writes still go to the underlying
    // stream via `stream.get_mut()` so ack/nack responses don't sit in
    // a write buffer.
    //
    // 8 KiB default capacity fits the common case (16 B header + payload
    // up to ~8 KiB + 4 B CRC) without bumping per-connection memory much.
    // Larger payloads will issue a follow-up read, same as before.
    let mut stream = tokio::io::BufReader::new(stream);
    loop {
        // ── Shutdown check ──────────────────────────────────────────────────
        // If the daemon is shutting down, exit cleanly between frames so the
        // connection task drops its semaphore permit and the JoinSet drain
        // can complete. Doing the check HERE (not mid-await) means the
        // current frame, if any, has already been acked or nacked.
        if *shutdown_rx.borrow() {
            return Ok(());
        }

        // ── 1. Read header ───────────────────────────────────────────────────
        let mut header_buf = [0u8; HEADER_LEN];
        let read_result = tokio::select! {
            biased;
            res = tokio::time::timeout(config.read_timeout, stream.read_exact(&mut header_buf)) => res,
            // Shutdown fires → exit immediately so an idle connection does
            // not wait out read_timeout. The header has not been consumed
            // yet so there's no in-flight request to ack/nack.
            _ = shutdown_rx.changed() => return Ok(()),
        };
        match read_result {
            Ok(Ok(_)) => {}
            Ok(Err(e))
                if e.kind() == io::ErrorKind::UnexpectedEof
                    || e.kind() == io::ErrorKind::ConnectionReset =>
            {
                return Ok(());
            }
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                // Idle past read_timeout — slowloris guard. Bump the counter,
                // drop the connection (which releases its semaphore permit),
                // do not send a Nack (the client isn't reading anyway).
                metrics.connection_idle_timeout.inc();
                debug!(
                    timeout_secs = config.read_timeout.as_secs(),
                    "connection idle past read_timeout during header read; dropping"
                );
                return Ok(());
            }
        }

        // ── 2. Decode and validate header ────────────────────────────────────
        let header = match Header::decode(&header_buf) {
            Ok(h) => h,
            Err(e) => {
                let (wire, metric, extra) = nack_for_decode_error(&e);
                send_nack(stream.get_mut(), wire, extra, config.read_timeout).await?;
                metrics
                    .records_nack
                    .get_or_create(&NackLabel {
                        tier: TierValue::durable,
                        reason: metric,
                    })
                    .inc();
                return Ok(());
            }
        };

        // ── 3. Cap check before allocation ───────────────────────────────────
        // Effective cap is min(config, hard cap). The hard cap is applied here
        // regardless of ConnectionConfig contents so the check holds even when
        // handle_connection is called directly (e.g. in tests) without run().
        let payload_len = header.payload_len() as usize;
        let cap = config.max_payload_bytes.min(MAX_PAYLOAD_HARD_CAP);
        if payload_len > cap {
            let tv = durability_to_tier(header.durability());
            send_nack(
                stream.get_mut(),
                WireNack::PayloadTooLarge,
                &[],
                config.read_timeout,
            )
            .await?;
            metrics
                .records_nack
                .get_or_create(&NackLabel {
                    tier: tv,
                    reason: MetricNack::payload_too_large,
                })
                .inc();
            return Ok(());
        }
        if payload_len == 0 && is_push(header.message_type()) {
            // An empty Push payload can't be represented in the WAB: a zero
            // length prefix is the end-of-records sentinel, so storing one would
            // truncate the segment (silently dropping records written after it).
            // Reject at ingest rather than let it reach the WAB. This applies
            // ONLY to a push (tracked or not) — a HealthCheck frame
            // legitimately carries a zero-length payload (see
            // docs/wire_protocol.md) and must pass through to the dispatch
            // below.
            let tv = durability_to_tier(header.durability());
            send_nack(
                stream.get_mut(),
                WireNack::EmptyPayload,
                &[],
                config.read_timeout,
            )
            .await?;
            metrics
                .records_nack
                .get_or_create(&NackLabel {
                    tier: tv,
                    reason: MetricNack::empty_payload,
                })
                .inc();
            return Ok(());
        }

        // ── 4. Read payload ──────────────────────────────────────────────────
        // Accumulate into Vec<u8> then freeze to Bytes (O(1) ownership transfer).
        // Raced against shutdown like the header read: a client stalled mid-frame
        // at shutdown must not hold its semaphore permit until read_timeout and
        // eat the drain window. No ack/nack has been sent for this frame, so the
        // client sees the dropped connection as a failed push and retries — no
        // false ack, no data loss (F26).
        // `payload_len` is the CLIENT's number, checked only against the cap
        // above. Allocating it up front reserves that much before a single body
        // byte arrives, so N connections each declaring the maximum reserve
        // N * cap — with the 16 MiB hard cap, bounded only by the connection
        // semaphore, which is not a memory budget anyone chose.
        //
        // So: allocate a bounded first slice, and only reserve the remainder
        // once the client has actually delivered it. A peer that declares 16 MiB
        // and sends nothing now costs PAYLOAD_PREALLOC_CAP, not 16 MiB. A genuine
        // large sender pays one extra reserve and one copy of the first slice,
        // which is why this reserves the exact remainder in a single call rather
        // than growing chunk by chunk (that would memcpy the whole payload
        // O(log n) times).
        //
        // The timeout still wraps the WHOLE read, so the deadline a slow peer
        // faces is unchanged — this bounds memory, not patience.
        let first_len = payload_len.min(PAYLOAD_PREALLOC_CAP);
        let mut payload_buf = vec![0u8; first_len];
        let payload_read = tokio::select! {
            biased;
            res = tokio::time::timeout(config.read_timeout, async {
                stream.read_exact(&mut payload_buf).await?;
                if payload_len > first_len {
                    payload_buf.reserve_exact(payload_len - first_len);
                    payload_buf.resize(payload_len, 0);
                    stream.read_exact(&mut payload_buf[first_len..]).await?;
                }
                Ok::<(), io::Error>(())
            }) => res,
            _ = shutdown_rx.changed() => return Ok(()),
        };
        match payload_read {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                metrics.connection_idle_timeout.inc();
                debug!(
                    payload_len,
                    timeout_secs = config.read_timeout.as_secs(),
                    "connection exceeded read_timeout during payload read; dropping"
                );
                return Ok(());
            }
        }
        // Freeze: O(1) ownership transfer from Vec allocation to Bytes.
        let payload = weir_core::Payload::from(payload_buf);

        // ── 5. Read and validate payload CRC ────────────────────────────────
        let mut crc_buf = [0u8; 4];
        let crc_read = tokio::select! {
            biased;
            res = tokio::time::timeout(config.read_timeout, stream.read_exact(&mut crc_buf)) => res,
            _ = shutdown_rx.changed() => return Ok(()),
        };
        match crc_read {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                metrics.connection_idle_timeout.inc();
                debug!(
                    timeout_secs = config.read_timeout.as_secs(),
                    "connection exceeded read_timeout during CRC read; dropping"
                );
                return Ok(());
            }
        }
        let expected_crc = u32::from_le_bytes(crc_buf);
        let computed_crc = crc32fast::hash(&payload);
        if expected_crc != computed_crc {
            let tv = durability_to_tier(header.durability());
            send_nack(
                stream.get_mut(),
                WireNack::BadPayloadCrc,
                &[],
                config.read_timeout,
            )
            .await?;
            metrics
                .records_nack
                .get_or_create(&NackLabel {
                    tier: tv,
                    reason: MetricNack::bad_payload_crc,
                })
                .inc();
            return Ok(());
        }

        // ── 6 & 7. Dispatch by message type ─────────────────────────────────
        match header.message_type() {
            // PushTracked is a Push that also asks where the record landed. It
            // shares every check, counter and failure mode with Push — only the
            // success reply differs — so it shares the arm rather than growing a
            // parallel path that could drift out of step on the next fix.
            mt @ (MessageType::Push | MessageType::PushTracked) => {
                let tracked = mt == MessageType::PushTracked;
                let tv = durability_to_tier(header.durability());

                // WAB cap. Checked here — after the frame is fully read and CRC
                // verified, before the record counts as accepted. Nacking any
                // earlier would leave unread payload bytes in the stream that the
                // client mis-reads as a later reply, and it poisons its connection
                // on exactly that.
                //
                // Both durability tiers are rejected: Buffered still writes
                // to the WAB, it just acks earlier. The ownership check sits at
                // the same point for the same reasons.
                if let Some(refusal) = admission_refusal(&config) {
                    send_nack(
                        stream.get_mut(),
                        WireNack::InternalError,
                        &[],
                        config.read_timeout,
                    )
                    .await?;
                    if refusal == AdmissionRefusal::WabCap {
                        metrics.wab_cap_rejections.inc();
                    }
                    metrics
                        .records_nack
                        .get_or_create(&NackLabel {
                            tier: tv,
                            reason: MetricNack::internal_error,
                        })
                        .inc();
                    count_internal_nack(&metrics, refusal.cause(), 1);
                    // Keep the connection: unlike the decode-level rejections
                    // above, this is a transient condition the producer is
                    // expected to retry through once the drain catches up.
                    continue;
                }

                metrics
                    .records_accepted
                    .get_or_create(&TierLabel { tier: tv.clone() })
                    .inc();
                handle_push(
                    stream.get_mut(),
                    queue_tx.clone(),
                    header.durability(),
                    payload,
                    tv,
                    config.shard_id,
                    config.ack_timeout,
                    config.read_timeout,
                    &metrics,
                    tracked,
                )
                .await?;
            }
            MessageType::PushBatch => {
                let tv = durability_to_tier(header.durability());

                // Same placement and same reasoning as the single-record arm:
                // after the frame is fully read and CRC-verified, before
                // anything counts as accepted. One check admits the whole
                // batch, which is a widening of the cap's sampling window
                // worth knowing about — see `max_batch_records`.
                if let Some(refusal) = admission_refusal(&config) {
                    send_nack(
                        stream.get_mut(),
                        WireNack::InternalError,
                        &[],
                        config.read_timeout,
                    )
                    .await?;
                    if refusal == AdmissionRefusal::WabCap {
                        metrics.wab_cap_rejections.inc();
                    }
                    // The nack counters are per RECORD (see the `inc_by`
                    // below), so a refused batch counts every record it
                    // carried. The count comes from the bounded decoder, never
                    // the peer-declared header field alone; a body that does
                    // not decode still counts as one refused push.
                    let refused = weir_core::decode_batch_body(
                        payload.as_ref(),
                        config.max_batch_records,
                        config.max_payload_bytes,
                    )
                    .map_or(1, |records| records.len() as u64);
                    metrics
                        .records_nack
                        .get_or_create(&NackLabel {
                            tier: tv,
                            reason: MetricNack::internal_error,
                        })
                        .inc_by(refused);
                    count_internal_nack(&metrics, refusal.cause(), refused);
                    continue;
                }

                // Parse AFTER the payload CRC, which step 5 already verified.
                // That ordering means a *corrupted* count can never be acted
                // on — but it is not the safety argument, because a hostile
                // peer computes a valid CRC over whatever it likes. The caps
                // below are the safety argument, and they are checked before
                // anything is reserved.
                let records = match weir_core::decode_batch_body(
                    payload.as_ref(),
                    config.max_batch_records,
                    config.max_payload_bytes,
                ) {
                    Ok(records) => records,
                    Err(e) => {
                        // A framing or per-record validation failure is a
                        // PERMANENT protocol error, so it rejects the whole
                        // frame and closes the connection — exactly what a
                        // malformed single Push does today. That is what lets
                        // the AckBatch bitmap carry no reason bytes: every bit
                        // it can ever clear is a transient runtime failure.
                        tracing::warn!(error = %e, "rejecting a malformed PushBatch");
                        let reason = match e {
                            weir_core::BatchError::EmptyRecord { .. } => WireNack::EmptyPayload,
                            weir_core::BatchError::TooManyRecords { .. }
                            | weir_core::BatchError::RecordTooLarge { .. } => {
                                WireNack::PayloadTooLarge
                            }
                            _ => WireNack::BadBatchFraming,
                        };
                        send_nack(stream.get_mut(), reason, &[], config.read_timeout).await?;
                        // The metric label must be the reason that went out on the
                        // wire. It used to be `internal_error` unconditionally,
                        // which is the single reason the protocol defines as
                        // TRANSIENT — while every branch above is permanent and
                        // closes the connection two lines down. A client with a
                        // broken batch encoder would have driven the counter
                        // operators read as daemon saturation, and no dashboard
                        // could have told the two apart.
                        metrics
                            .records_nack
                            .get_or_create(&NackLabel {
                                tier: tv,
                                reason: match reason {
                                    WireNack::EmptyPayload => MetricNack::empty_payload,
                                    WireNack::PayloadTooLarge => MetricNack::payload_too_large,
                                    _ => MetricNack::bad_batch_framing,
                                },
                            })
                            .inc();
                        return Ok(());
                    }
                };

                // inc_by, not inc. These are per-RECORD counters; incrementing
                // once per frame would undercount by up to the batch size and
                // silently break every rate panel, the fsync-amortisation panel
                // that divides by this counter, and weir-readiness.sh. Worse,
                // mixing per-batch accepted with per-record ack makes the
                // documented `accepted - ack` in-flight gap go negative.
                metrics
                    .records_accepted
                    .get_or_create(&TierLabel { tier: tv.clone() })
                    .inc_by(records.len() as u64);

                handle_push_batch(
                    stream.get_mut(),
                    queue_tx.clone(),
                    header.durability(),
                    &records,
                    tv,
                    config.shard_id,
                    config.ack_timeout,
                    config.read_timeout,
                    &metrics,
                )
                .await?;
            }
            MessageType::HealthCheck => {
                write_all_timeout(
                    stream.get_mut(),
                    healthcheck_response_frame_bytes(),
                    config.read_timeout,
                )
                .await?;
            }
            _ => {
                // A structurally valid frame carrying a daemon→client message type
                // (Ack / Nack / HealthCheckResponse) — the client sent something it
                // should only ever receive. This is a PERMANENT client protocol
                // error and we close the connection, so the Nack reason must be
                // UnknownMessage (permanent, connection-closing), not InternalError
                // (which the protocol defines as transient + keep-open → "retry on
                // this connection"). Returning InternalError here told a client to
                // retry on a socket we were about to close. This matches the
                // decode-level unknown-message-type path (an unrecognised type byte
                // also maps to UnknownMessage).
                debug!(msg_type = ?header.message_type(), "unexpected message type from client");
                send_nack(
                    stream.get_mut(),
                    WireNack::UnknownMessage,
                    &[],
                    config.read_timeout,
                )
                .await?;
                metrics
                    .records_nack
                    .get_or_create(&NackLabel {
                        tier: TierValue::durable,
                        reason: MetricNack::unknown_message,
                    })
                    .inc();
                return Ok(());
            }
        }
    }
}

/// Whether a message type is one of the two push variants — the frames that
/// carry a record and must therefore obey the empty-payload guard.
fn is_push(mt: MessageType) -> bool {
    matches!(
        mt,
        MessageType::Push | MessageType::PushTracked | MessageType::PushBatch
    )
}

// 8 args — clippy's threshold is 7. Grouping these into a `PushCtx`
// struct is mechanically possible but doesn't improve call-site
// readability: each field is a distinct concept the caller already
// has separately (`queue_tx`, `metrics`, etc. are top-level handles
// in the connection loop; bundling them just adds a constructor
// roundtrip). The fn body uses each argument once.
#[allow(clippy::too_many_arguments)]
async fn handle_push<S>(
    stream: &mut S,
    queue_tx: QueueSender<WorkUnit>,
    durability: Durability,
    payload: weir_core::Payload,
    tv: TierValue,
    shard_id: u32,
    ack_timeout: Duration,
    write_timeout: Duration,
    metrics: &Arc<Metrics>,
    tracked: bool,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
    // The RecordId is derived from the payload, and the payload is about to move
    // into the WorkUnit. `Payload` is a `Bytes`, so keeping it is a refcount
    // bump, not a copy — and hashing it HERE, on the async worker, keeps SHA-256
    // off the WAB flusher thread, which is serialised with the disk.
    let tracked_payload = tracked.then(|| payload.clone());
    let unit = WorkUnit {
        shard_id,
        payload,
        durability,
        wants_coordinate: tracked,
        ack_tx,
        #[cfg(feature = "bench-trace")]
        enqueued_at: std::time::Instant::now(),
    };

    // Partition by shard_id so every record destined for a given shard lands
    // in the same worker's queue, preserving per-shard FIFO across multiple
    // concurrent producers. See worker::spawn_workers for the full chain.
    let partition_key = unit.shard_id as usize;
    // Fast path: try a non-blocking push. crossbeam's MPMC send is lock-free
    // when the partition has capacity (the common case under normal load),
    // so we avoid the spawn_blocking cross-thread hop entirely. Only fall
    // back to the blocking timeout path when the partition is actually full
    // — that preserves the existing backpressure behaviour (short waits
    // tolerated, sustained saturation nacks).
    let push_result: Result<(), ()> = match queue_tx.try_push(partition_key, unit) {
        Ok(()) => Ok(()),
        Err(unit) => task::spawn_blocking(move || {
            queue_tx.push_timeout(partition_key, unit, QUEUE_PUSH_TIMEOUT)
        })
        .await
        .map_err(io::Error::other)?
        .map_err(|_| ()),
    };

    if push_result.is_err() {
        send_nack(stream, WireNack::InternalError, &[], write_timeout).await?;
        metrics
            .records_nack
            .get_or_create(&NackLabel {
                tier: tv,
                reason: MetricNack::internal_error,
            })
            .inc();
        count_internal_nack(metrics, NackInternalCause::queue_full, 1);
        return Ok(());
    }

    match tokio::time::timeout(ack_timeout, ack_rx).await {
        Ok(Ok(outcome)) if outcome.durable => {
            metrics
                .records_ack
                .get_or_create(&TierLabel { tier: tv.clone() })
                .inc();
            let Some(payload) = tracked_payload else {
                return send_ack(stream, write_timeout).await;
            };
            // A tracked push that acked durable but produced no address means
            // the flusher and this handler disagree about what was asked for.
            // Nack rather than answer with a fabricated or empty coordinate: a
            // producer reconciling against a wrong address is worse off than one
            // that knows the push failed.
            let coordinate = outcome
                .coordinate
                .map(|slot| {
                    // The id names the segment INSTANCE (address plus header
                    // `created_at`), exactly as the drain derives it; the
                    // coordinate carries the address alone.
                    let record_id = RecordId::for_record(
                        &identity_at(&slot.segment, slot.created_at),
                        slot.index,
                        &payload,
                    );
                    RecordCoordinate::new(slot.segment, slot.index, *record_id.as_bytes())
                })
                .transpose();
            match coordinate {
                Ok(Some(coordinate)) => send_ack_tracked(stream, &coordinate, write_timeout).await,
                Ok(None) | Err(_) => {
                    tracing::error!(
                        error = ?coordinate.err(),
                        "tracked push acked durable but its record coordinate could not be \
                         built; nacking rather than returning an address the producer \
                         cannot trust"
                    );
                    send_nack(stream, WireNack::InternalError, &[], write_timeout).await?;
                    metrics
                        .records_nack
                        .get_or_create(&NackLabel {
                            tier: tv,
                            reason: MetricNack::internal_error,
                        })
                        .inc();
                    count_internal_nack(metrics, NackInternalCause::coordinate, 1);
                    Ok(())
                }
            }
        }
        Ok(Ok(_)) => {
            // The flusher resolved the ack false: the write or fsync failed.
            send_nack(stream, WireNack::InternalError, &[], write_timeout).await?;
            metrics
                .records_nack
                .get_or_create(&NackLabel {
                    tier: tv,
                    reason: MetricNack::internal_error,
                })
                .inc();
            count_internal_nack(metrics, NackInternalCause::write_failed, 1);
            Ok(())
        }
        Ok(Err(_)) => {
            // The flusher dropped the sender (a panic). Same nack; only the
            // cause label differs.
            send_nack(stream, WireNack::InternalError, &[], write_timeout).await?;
            metrics
                .records_nack
                .get_or_create(&NackLabel {
                    tier: tv,
                    reason: MetricNack::internal_error,
                })
                .inc();
            count_internal_nack(metrics, NackInternalCause::sender_dropped, 1);
            Ok(())
        }
        Err(_elapsed) => {
            // ACK_TIMEOUT exceeded. The flusher is wedged (not panicked —
            // a panic would have dropped the sender, which is the Ok(Err(_))
            // branch above). The record may still get written; producer
            // sees Nack(InternalError) and retries on a fresh connection.
            metrics.ack_timeout.inc();
            send_nack(stream, WireNack::InternalError, &[], write_timeout).await?;
            metrics
                .records_nack
                .get_or_create(&NackLabel {
                    tier: tv,
                    reason: MetricNack::internal_error,
                })
                .inc();
            count_internal_nack(metrics, NackInternalCause::ack_timeout, 1);
            Ok(())
        }
    }
}

/// Enqueues every record of a `PushBatch` and answers once with an `AckBatch`.
///
/// # One deadline for the whole batch
///
/// The single-record path spends up to `QUEUE_PUSH_TIMEOUT` (5 s) enqueueing
/// and then up to `ACK_TIMEOUT` (30 s) waiting. Applied per record that is 35 s
/// × N — nearly ten hours for a 1024-record batch, all of it holding one of the
/// connection semaphore's permits, and none of it racing shutdown. So the batch
/// gets ONE budget: every record is enqueued first, then all the acks are
/// awaited together under a single `ACK_TIMEOUT`. Records unresolved when it
/// expires report as not-durable, which is the honest answer — their outcome is
/// genuinely unknown, and the wire contract already says a clear bit means
/// "retry, and expect it may nonetheless have been written".
///
/// # Why a failed enqueue mid-batch is not all-or-nothing
///
/// Once record *k* is in the queue it cannot be recalled — `QueueSender` has no
/// removal — so it *will* be written and acked. If enqueueing *k+1* then fails,
/// records `0..k` have real outcomes this handler is obliged to report. It stops
/// enqueueing, marks the rest not-durable, and waits for the ones already in
/// flight. Reporting the whole batch as failed would be a lie about records that
/// are about to become durable.
#[allow(clippy::too_many_arguments)]
async fn handle_push_batch<S>(
    stream: &mut S,
    queue_tx: QueueSender<WorkUnit>,
    durability: Durability,
    records: &[&[u8]],
    tv: TierValue,
    shard_id: u32,
    ack_timeout: Duration,
    write_timeout: Duration,
    metrics: &Arc<Metrics>,
) -> io::Result<()>
where
    S: AsyncWrite + Unpin,
{
    let n = records.len();
    let mut receivers: Vec<Option<tokio::sync::oneshot::Receiver<AckOutcome>>> =
        Vec::with_capacity(n);
    let partition_key = shard_id as usize;

    for record in records {
        let (ack_tx, ack_rx) = tokio::sync::oneshot::channel();
        let unit = WorkUnit {
            shard_id,
            payload: weir_core::Payload::from(*record),
            durability,
            wants_coordinate: false,
            ack_tx,
            #[cfg(feature = "bench-trace")]
            enqueued_at: std::time::Instant::now(),
        };

        match queue_tx.try_push(partition_key, unit) {
            Ok(()) => receivers.push(Some(ack_rx)),
            Err(unit) => {
                // The partition is full. Fall back to the blocking path exactly
                // as the single-record handler does, but only for this record —
                // a whole batch must not serialise N blocking waits.
                let tx = queue_tx.clone();
                let pushed = task::spawn_blocking(move || {
                    tx.push_timeout(partition_key, unit, QUEUE_PUSH_TIMEOUT)
                })
                .await
                .map_err(io::Error::other)?;
                if pushed.is_ok() {
                    receivers.push(Some(ack_rx));
                } else {
                    // Stop here: a saturated queue will not drain within this
                    // frame, and every further attempt costs another 5 s.
                    receivers.push(None);
                    break;
                }
            }
        }
    }

    // Records never enqueued are definitively not durable.
    let enqueued = receivers.len();
    let enqueued_ok = receivers.iter().filter(|r| r.is_some()).count() as u64;
    receivers.resize_with(n, || None);

    let deadline = tokio::time::Instant::now() + ack_timeout;
    let mut accepted = vec![false; n];
    let mut acked = 0u64;
    let mut write_failed = 0u64;
    let mut dropped = 0u64;
    let mut timed_out = false;

    for (i, rx) in receivers.into_iter().enumerate() {
        let Some(rx) = rx else { continue };
        match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(outcome)) if outcome.durable => {
                accepted[i] = true;
                acked += 1;
            }
            // The flusher acked false (a write or fsync failure).
            Ok(Ok(_)) => write_failed += 1,
            // The flusher dropped the sender (a panic).
            Ok(Err(_)) => dropped += 1,
            Err(_elapsed) => {
                // The shared budget is spent. Everything still outstanding is
                // unknown, and unknown reports as not-durable.
                timed_out = true;
                break;
            }
        }
    }
    if timed_out {
        metrics.ack_timeout.inc();
    }
    count_internal_nack(
        metrics,
        NackInternalCause::queue_full,
        n as u64 - enqueued_ok,
    );
    count_internal_nack(metrics, NackInternalCause::write_failed, write_failed);
    count_internal_nack(metrics, NackInternalCause::sender_dropped, dropped);
    // Everything enqueued but not resolved before the shared deadline. Each
    // record counted above had a receiver, so this cannot underflow.
    count_internal_nack(
        metrics,
        NackInternalCause::ack_timeout,
        enqueued_ok - acked - write_failed - dropped,
    );

    let nacked = n as u64 - acked;
    if acked > 0 {
        metrics
            .records_ack
            .get_or_create(&TierLabel { tier: tv.clone() })
            .inc_by(acked);
    }
    if nacked > 0 {
        metrics
            .records_nack
            .get_or_create(&NackLabel {
                tier: tv,
                reason: MetricNack::internal_error,
            })
            .inc_by(nacked);
    }
    metrics.batch_records.observe(n as f64);
    if nacked > 0 {
        metrics.batch_partial.inc();
    }
    debug_assert!(enqueued <= n);

    send_ack_batch(stream, &accepted, write_timeout).await
}

/// Why a fully read, CRC-verified push is refused before it counts as
/// accepted. Both go out as `WireNack::InternalError` (no wire change); the
/// distinction only decides which counter moves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AdmissionRefusal {
    /// Another instance provably owns the `wab_dir`; the daemon is exiting.
    OwnershipLost,
    /// Live WAB bytes are over `wab_max_bytes`.
    WabCap,
}

impl AdmissionRefusal {
    /// The `weir_records_nack_internal_total` cause this refusal counts as.
    fn cause(self) -> NackInternalCause {
        match self {
            AdmissionRefusal::OwnershipLost => NackInternalCause::ownership_lost,
            AdmissionRefusal::WabCap => NackInternalCause::wab_cap,
        }
    }
}

/// `weir_records_nack_internal_total{cause}` (spec §5.13): which of the
/// transient causes behind one wire reason (`InternalError`) fired. Wire
/// bytes are unchanged; only this counter tells the causes apart. A count of
/// zero is a no-op, so the batch path can pass every cause unconditionally.
fn count_internal_nack(metrics: &Metrics, cause: NackInternalCause, n: u64) {
    if n > 0 {
        metrics
            .records_nack_internal
            .get_or_create(&NackInternalLabel { cause })
            .inc_by(n);
    }
}

/// The admission check shared by the single-record and batch arms. Ownership
/// loss comes first: it is one `Relaxed` load, and it must win over the cap
/// (whose hysteresis state it must not disturb).
fn admission_refusal(config: &ConnectionConfig) -> Option<AdmissionRefusal> {
    if config.wab_ownership_lost.load(Ordering::Relaxed) {
        return Some(AdmissionRefusal::OwnershipLost);
    }
    over_wab_cap(config).then_some(AdmissionRefusal::WabCap)
}

/// Whether the WAB cap is currently rejecting pushes; see [`crate::wab::cap`].
fn over_wab_cap(config: &ConnectionConfig) -> bool {
    crate::wab::cap::evaluate(
        config.wab_max_bytes,
        config.wab_bytes_now.load(Ordering::Relaxed),
        &config.wab_cap_rejecting,
    )
}

fn durability_to_tier(d: Durability) -> TierValue {
    match d {
        Durability::Durable => TierValue::durable,
        Durability::Buffered => TierValue::buffered,
    }
}

/// Single source of truth mapping a [`DecodeError`] to the three pieces of
/// information every nack site needs: the wire-level [`WireNack`] variant
/// (sent on the socket), the Prometheus-label [`MetricNack`] variant
/// (incremented on `records_nack`), and the extra bytes that accompany the
/// reason byte in the Nack payload.
///
/// Adding a new `DecodeError` variant now requires touching only this one
/// match — the previous design had two parallel tables (`decode_err_to_metric_nack`
/// and `send_decode_nack`) that could drift independently.
fn nack_for_decode_error(e: &DecodeError) -> (WireNack, MetricNack, &'static [u8]) {
    match e {
        DecodeError::BadMagic => (WireNack::BadMagic, MetricNack::bad_magic, &[]),
        // Second byte is the daemon's WIRE_VERSION so the client can render
        // "daemon is on wire protocol v{WIRE_VERSION}; this client is on vN."
        DecodeError::VersionMismatch { .. } => (
            WireNack::VersionMismatch,
            MetricNack::version_mismatch,
            &[WIRE_VERSION],
        ),
        DecodeError::HeaderCrcMismatch { .. } => {
            (WireNack::BadHeaderCrc, MetricNack::bad_header_crc, &[])
        }
        // CRC-valid header but an unrecognised message_type/durability byte: a
        // PERMANENT client protocol error (version skew). Distinct from the
        // transient, keep-open InternalError so the client can tell the two apart
        // (F25). The connection is closed after the Nack (see the decode site).
        DecodeError::UnknownMessageType(_) | DecodeError::UnknownDurability(_) => {
            (WireNack::UnknownMessage, MetricNack::unknown_message, &[])
        }
        // Nonzero reserved flags: a permanent, connection-closing protocol error
        // (the frame set a bit that must be zero in wire v1) — F52.
        DecodeError::ReservedFlagsSet { .. } => (
            WireNack::ReservedFlagsSet,
            MetricNack::reserved_flags_set,
            &[],
        ),
        _ => (WireNack::InternalError, MetricNack::internal_error, &[]),
    }
}

/// Sends a Nack whose payload is `[reason_byte] ++ extra`.
///
/// For `VersionMismatch`, pass `extra = &[WIRE_VERSION]` so the client can
/// produce: "daemon is on wire protocol v{WIRE_VERSION}; this client is on vN."
async fn send_nack<S: AsyncWrite + Unpin>(
    stream: &mut S,
    reason: WireNack,
    extra: &[u8],
    write_timeout: Duration,
) -> io::Result<()> {
    let mut nack_payload = Vec::with_capacity(1 + extra.len());
    nack_payload.push(reason as u8);
    nack_payload.extend_from_slice(extra);

    let header = Header::new(MessageType::Nack, Durability::Durable, 0);
    let frame = Envelope::new(header, nack_payload).encode();
    write_all_timeout(stream, &frame, write_timeout).await
}

/// Writes a complete response frame, bounded by `write_timeout`. A client that
/// stops reading (or reads pathologically slowly) must not pin the connection —
/// and the semaphore permit it holds — indefinitely on a blocked write: with the
/// global connection cap, enough such clients would exhaust every permit. On
/// timeout the write surfaces as a `TimedOut` error, which propagates up and drops
/// the connection (releasing the permit), mirroring the read-side slowloris guard
/// that already bounds reads with the same `read_timeout` (S02).
async fn write_all_timeout<S: AsyncWrite + Unpin>(
    stream: &mut S,
    bytes: &[u8],
    write_timeout: Duration,
) -> io::Result<()> {
    match tokio::time::timeout(write_timeout, stream.write_all(bytes)).await {
        Ok(res) => res,
        Err(_elapsed) => Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "response write exceeded write timeout; dropping connection",
        )),
    }
}

/// The Ack frame's 20 bytes are entirely constant — fixed magic, fixed
/// version, fixed message_type, zero-length payload, header CRC over the
/// same fixed bytes, and empty-payload CRC = 0. Memoised on first call so
/// the steady state writes a borrowed `&'static [u8]` instead of
/// allocating + encoding + CRC-ing identical 20-byte buffers per response.
fn ack_frame_bytes() -> &'static [u8] {
    static ACK_FRAME: std::sync::OnceLock<Vec<u8>> = std::sync::OnceLock::new();
    ACK_FRAME.get_or_init(|| {
        let header = Header::new(MessageType::Ack, Durability::Durable, 0);
        Envelope::new(header, Vec::new()).encode()
    })
}

/// Same memoisation story as [`ack_frame_bytes`] but for the
/// `HealthCheckResponse` frame (different message_type → different header
/// CRC, otherwise identical shape).
fn healthcheck_response_frame_bytes() -> &'static [u8] {
    static HEALTHCHECK_RESPONSE_FRAME: std::sync::OnceLock<Vec<u8>> = std::sync::OnceLock::new();
    HEALTHCHECK_RESPONSE_FRAME.get_or_init(|| {
        let header = Header::new(MessageType::HealthCheckResponse, Durability::Durable, 0);
        Envelope::new(header, Vec::new()).encode()
    })
}

/// Sends the `AckTracked` reply for a tracked push.
///
/// Not memoised, unlike [`ack_frame_bytes`]: every coordinate differs, so there
/// is nothing constant to cache. Only a producer that sent a `PushTracked` ever
/// receives one of these, which is what keeps the 20-byte `Ack` every existing
/// client reads exactly as it was.
async fn send_ack_tracked<S: AsyncWrite + Unpin>(
    stream: &mut S,
    coordinate: &RecordCoordinate,
    write_timeout: Duration,
) -> io::Result<()> {
    let header = Header::new(MessageType::AckTracked, Durability::Durable, 0);
    let frame = Envelope::new(header, coordinate.encode()).encode();
    write_all_timeout(stream, &frame, write_timeout).await
}

async fn send_ack_batch<S: AsyncWrite + Unpin>(
    stream: &mut S,
    accepted: &[bool],
    write_timeout: Duration,
) -> io::Result<()> {
    let header = Header::new(MessageType::AckBatch, Durability::Durable, 0);
    let frame = Envelope::new(header, weir_core::encode_ack_batch(accepted)).encode();
    write_all_timeout(stream, &frame, write_timeout).await
}

async fn send_ack<S: AsyncWrite + Unpin>(
    stream: &mut S,
    write_timeout: Duration,
) -> io::Result<()> {
    write_all_timeout(stream, ack_frame_bytes(), write_timeout).await
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        models::{AckOutcome, WorkUnit},
        queue,
    };
    use tokio::net::UnixStream;
    use weir_core::{
        Durability, Envelope, HEADER_LEN, Header, MAX_PAYLOAD_HARD_CAP, MessageType, NackReason,
        WIRE_VERSION,
    };

    /// Default test config: cap = MAX_PAYLOAD_HARD_CAP, generous read timeout.
    fn test_cfg() -> ConnectionConfig {
        ConnectionConfig {
            max_payload_bytes: MAX_PAYLOAD_HARD_CAP,
            max_batch_records: 1024,
            read_timeout: Duration::from_secs(30),
            ack_timeout: Duration::from_secs(30),
            shard_id: 0,
            // Cap disabled by default, so every pre-existing test still
            // exercises the un-capped ingest path.
            wab_max_bytes: 0,
            wab_bytes_now: Arc::new(AtomicU64::new(0)),
            wab_cap_rejecting: Arc::new(AtomicBool::new(false)),
            wab_ownership_lost: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Watch receiver wired to a sender that's leaked into a static so the
    /// receiver never sees a `changed()` event. Tests that don't exercise
    /// shutdown pass this; the value is permanently `false`.
    fn never_shutdown_rx() -> tokio::sync::watch::Receiver<bool> {
        let (tx, rx) = tokio::sync::watch::channel(false);
        // Leak the sender so the channel can't be closed (a closed sender
        // would cause shutdown_rx.changed() to return Err — also a valid
        // exit signal — which we don't want in tests).
        Box::leak(Box::new(tx));
        rx
    }

    /// Spawns a connection handler with a queue that immediately acks every WorkUnit.
    /// Returns the client-side stream.
    async fn spawn_handler(cfg: ConnectionConfig) -> UnixStream {
        spawn_handler_acking(cfg, Some(true)).await
    }

    /// Spawns a handler whose flusher resolves each work unit's ack oneshot with
    /// `ack` — `Some(true)` = durable, `Some(false)` = write/fsync failed, `None`
    /// = drop the unit (and its sender) without responding, modelling a flusher
    /// panic. Used to exercise the non-durable → Nack(InternalError) paths (S14).
    async fn spawn_handler_acking(cfg: ConnectionConfig, ack: Option<bool>) -> UnixStream {
        let (m, _reg) = crate::metrics::Metrics::new();
        spawn_handler_acking_with(cfg, std::sync::Arc::new(m), ack).await
    }

    /// Auto-acking handler, with the caller keeping a handle on the `Metrics` the
    /// handler bumps. Same shape as [`spawn_handler`] otherwise.
    async fn spawn_handler_with(cfg: ConnectionConfig, metrics: Arc<Metrics>) -> UnixStream {
        spawn_handler_acking_with(cfg, metrics, Some(true)).await
    }

    /// The one place a handler is actually spawned for a test. Takes the
    /// `Arc<Metrics>` explicitly so a test can assert on the very counters the
    /// handler increments (the counter-free variants above build their own and
    /// drop the registry).
    async fn spawn_handler_acking_with(
        cfg: ConnectionConfig,
        metrics: Arc<Metrics>,
        ack: Option<bool>,
    ) -> UnixStream {
        let (client, server) = UnixStream::pair().unwrap();
        let (queue_tx, queue_rx) = queue::new::<WorkUnit>(1);

        // Blocking crossbeam recv must run on an OS thread, not in a tokio task
        // — blocking a tokio worker thread stalls the entire runtime.
        std::thread::spawn(move || {
            let rx = queue_rx.get(0);
            while let Ok(unit) = rx.recv() {
                match ack {
                    Some(b) => {
                        let _ = unit.ack_tx.send(if b {
                            AckOutcome::durable(None)
                        } else {
                            AckOutcome::failed()
                        });
                    }
                    None => drop(unit), // drop the sender without responding
                }
            }
        });

        tokio::spawn(handle_connection(
            server,
            queue_tx,
            cfg,
            metrics,
            never_shutdown_rx(),
        ));
        client
    }

    /// The header `created_at` every slot from [`spawn_handler_with_slot`]
    /// reports: `0x18d2c17997b60400`.
    const SLOT_CREATED_AT: i64 = 1_788_704_730_000_000_000;

    /// Spawns a handler whose flusher acks durable and reports `slot` as the
    /// record's address — the shape of a real `PushTracked` round trip without
    /// standing up a WAB.
    async fn spawn_handler_with_slot(
        cfg: ConnectionConfig,
        slot: Option<(&'static str, u64)>,
    ) -> UnixStream {
        let (client, server) = UnixStream::pair().unwrap();
        let (queue_tx, queue_rx) = queue::new::<WorkUnit>(1);
        let (m, _reg) = crate::metrics::Metrics::new();

        std::thread::spawn(move || {
            let rx = queue_rx.get(0);
            while let Ok(unit) = rx.recv() {
                let coordinate = slot.map(|(segment, index)| {
                    Box::new(crate::models::RecordSlot {
                        segment: segment.to_string(),
                        index,
                        created_at: SLOT_CREATED_AT,
                    })
                });
                let _ = unit.ack_tx.send(AckOutcome::durable(coordinate));
            }
        });

        tokio::spawn(handle_connection(
            server,
            queue_tx,
            cfg,
            Arc::new(m),
            never_shutdown_rx(),
        ));
        client
    }

    /// A `PushTracked` is answered with `AckTracked`, and the coordinate it
    /// carries is exactly the address the flusher reported plus the `RecordId`
    /// derived from it — the same id the drain hands the sink.
    #[tokio::test]
    async fn push_tracked_returns_the_coordinate_the_flusher_reported() {
        let payload = b"hello";
        let mut client =
            spawn_handler_with_slot(test_cfg(), Some(("shard_00/seg_00000001.wab.sealed", 7)))
                .await;
        client
            .write_all(&push_tracked_frame(payload))
            .await
            .unwrap();

        let (msg_type, body) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::AckTracked);

        let coordinate = weir_core::RecordCoordinate::decode(&body).expect("decodes");
        assert_eq!(coordinate.segment(), "shard_00/seg_00000001.wab.sealed");
        assert_eq!(coordinate.index(), 7);
        assert_eq!(
            coordinate.record_id(),
            RecordId::for_record(
                "shard_00/seg_00000001.wab.sealed@18d2c17997b60400",
                7,
                &weir_core::Payload::copy_from_slice(payload),
            )
            .as_bytes(),
            "the coordinate's record_id must be the id the drain would derive: \
             the segment address plus the header's created_at"
        );
    }

    /// The whole compatibility argument in one assertion: an ordinary `Push` on
    /// a daemon that speaks `PushTracked` still receives the byte-for-byte
    /// frozen 20-byte Ack from `docs/conformance/wire_v1_vectors.json`.
    #[tokio::test]
    async fn plain_push_still_gets_the_frozen_twenty_byte_ack() {
        const FROZEN_ACK: &[u8] = &[
            0x57, 0x45, 0x49, 0x52, 0x01, 0x02, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0xc9, 0x47,
            0x4b, 0x3a, 0x00, 0x00, 0x00, 0x00,
        ];
        let mut client =
            spawn_handler_with_slot(test_cfg(), Some(("shard_00/seg_00000001.wab.sealed", 7)))
                .await;
        client.write_all(&push_frame(b"hello")).await.unwrap();

        let mut got = [0u8; 20];
        client.read_exact(&mut got).await.unwrap();
        assert_eq!(
            got.as_slice(),
            FROZEN_ACK,
            "an untracked Push must still receive the frozen 20-byte Ack"
        );
    }

    /// A tracked push whose flusher acks durable but reports no address is a
    /// disagreement inside the daemon. It must Nack — never invent an address,
    /// and never fall back to a bare Ack the client is not framing for.
    #[tokio::test]
    async fn tracked_push_without_a_coordinate_is_nacked_not_faked() {
        let mut client = spawn_handler_with_slot(test_cfg(), None).await;
        client
            .write_all(&push_tracked_frame(b"hello"))
            .await
            .unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::InternalError as u8);
    }

    /// Every pre-existing ingest guard applies to the tracked variant too — it
    /// is a Push that asks a question, not a second ingest path.
    #[tokio::test]
    async fn tracked_push_obeys_the_empty_payload_guard() {
        let mut client = spawn_handler(test_cfg()).await;
        let header = Header::new(MessageType::PushTracked, Durability::Durable, 0);
        client
            .write_all(&Envelope::new(header, Vec::new()).encode())
            .await
            .unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::EmptyPayload as u8);
    }

    /// A client must never be able to *send* a daemon→client type. `AckTracked`
    /// joins `Ack`/`Nack`/`HealthCheckResponse` in that rule.
    #[tokio::test]
    async fn client_sending_ack_tracked_is_rejected_as_unknown_message() {
        let mut client = spawn_handler(test_cfg()).await;
        let header = Header::new(MessageType::AckTracked, Durability::Durable, 0);
        client
            .write_all(&Envelope::new(header, b"x".to_vec()).encode())
            .await
            .unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::UnknownMessage as u8);
    }

    #[tokio::test]
    async fn false_ack_from_flusher_returns_internal_error_nack() {
        let mut client = spawn_handler_acking(test_cfg(), Some(false)).await;
        client.write_all(&push_frame(b"hello")).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(
            payload[0],
            NackReason::InternalError as u8,
            "a non-durable (ack=false) flusher outcome must Nack(InternalError), never Ack"
        );
    }

    #[tokio::test]
    async fn dropped_ack_sender_returns_internal_error_nack() {
        let mut client = spawn_handler_acking(test_cfg(), None).await;
        client.write_all(&push_frame(b"hello")).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(
            payload[0],
            NackReason::InternalError as u8,
            "a dropped ack sender (flusher panic) must Nack(InternalError), never Ack"
        );
    }

    /// Encodes a complete Push frame (header + payload + payload CRC).
    fn push_frame(payload: &[u8]) -> Vec<u8> {
        let header = Header::new(MessageType::Push, Durability::Durable, 0);
        let env = Envelope::new(header, payload.to_vec());
        env.encode()
    }

    /// The same frame with the tracked message type — identical in every other
    /// byte, which is the point.
    fn push_tracked_frame(payload: &[u8]) -> Vec<u8> {
        let header = Header::new(MessageType::PushTracked, Durability::Durable, 0);
        Envelope::new(header, payload.to_vec()).encode()
    }

    /// Builds an encoded Push header that DECLARES `payload_len` bytes without a
    /// matching payload — used to test the read/timeout/shutdown paths where the
    /// daemon waits for an advertised payload that never arrives. Header::new can
    /// no longer desync the declared length (F50), so patch the field + CRC.
    fn header_declaring(payload_len: u32) -> [u8; HEADER_LEN] {
        let mut h = Header::new(MessageType::Push, Durability::Durable, 0).encode();
        h[8..12].copy_from_slice(&payload_len.to_le_bytes());
        let crc = crc32fast::hash(&h[..12]);
        h[12..16].copy_from_slice(&crc.to_le_bytes());
        h
    }

    /// Reads one complete response frame (header + payload + 4-byte payload
    /// CRC) from any async-read stream, returning its MessageType and payload.
    ///
    /// Generic over the transport so the same helper drains the full 20-byte
    /// Ack frame whether the test runs over a `UnixStream` or an in-memory
    /// `tokio::io::duplex` pipe (see
    /// `handle_connection_works_over_non_unix_stream`).
    async fn read_response<R>(stream: &mut R) -> (MessageType, Vec<u8>)
    where
        R: AsyncRead + Unpin,
    {
        let mut header_buf = [0u8; HEADER_LEN];
        stream.read_exact(&mut header_buf).await.unwrap();
        let header = Header::decode(&header_buf).unwrap();
        let mut payload = vec![0u8; header.payload_len() as usize];
        if !payload.is_empty() {
            stream.read_exact(&mut payload).await.unwrap();
        }
        let mut crc_buf = [0u8; 4];
        stream.read_exact(&mut crc_buf).await.unwrap();
        (header.message_type(), payload)
    }

    // ── Frame-level tests ─────────────────────────────────────────────────────

    #[tokio::test]
    async fn valid_push_returns_ack() {
        let mut client = spawn_handler(test_cfg()).await;
        client.write_all(&push_frame(b"hello")).await.unwrap();
        let (msg_type, _) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Ack);
    }

    #[tokio::test]
    async fn bad_magic_returns_nack_bad_magic() {
        let mut client = spawn_handler(test_cfg()).await;
        // Corrupt the magic bytes.
        let mut frame = push_frame(b"data");
        frame[0..4].copy_from_slice(b"XXXX");
        client.write_all(&frame).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::BadMagic as u8);
    }

    #[tokio::test]
    async fn future_version_returns_nack_version_mismatch_with_daemon_version() {
        let mut client = spawn_handler(test_cfg()).await;
        let mut frame = push_frame(b"data");
        frame[4] = WIRE_VERSION + 1; // future version byte
        // Recompute header CRC so it's not rejected as BadHeaderCrc first.
        let crc = crc32fast::hash(&frame[..12]).to_le_bytes();
        frame[12..16].copy_from_slice(&crc);
        client.write_all(&frame).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::VersionMismatch as u8);
        // Second byte MUST be the daemon's WIRE_VERSION so the client can say
        // "daemon is on vN; you are on vM — upgrade the daemon or downgrade the client."
        assert_eq!(
            payload[1], WIRE_VERSION,
            "second byte must be daemon WIRE_VERSION"
        );
    }

    #[tokio::test]
    async fn past_version_returns_nack_version_mismatch() {
        let mut client = spawn_handler(test_cfg()).await;
        let mut frame = push_frame(b"data");
        frame[4] = 0; // version 0 (past)
        let crc = crc32fast::hash(&frame[..12]).to_le_bytes();
        frame[12..16].copy_from_slice(&crc);
        client.write_all(&frame).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(
            payload[0],
            NackReason::VersionMismatch as u8,
            "version 0 must produce VersionMismatch, not a generic bad-header nack"
        );
        assert_eq!(payload[1], WIRE_VERSION);
    }

    #[tokio::test]
    async fn bad_header_crc_returns_nack_before_payload_read() {
        let mut client = spawn_handler(test_cfg()).await;
        let mut frame = push_frame(b"data");
        // Corrupt the header CRC field directly.
        frame[12] ^= 0xff;
        client.write_all(&frame).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::BadHeaderCrc as u8);
    }

    #[tokio::test]
    async fn payload_len_exceeding_config_cap_returns_nack_before_allocation() {
        // Set a tight cap of 16 bytes.
        let cfg = ConnectionConfig {
            max_payload_bytes: 16,
            ..test_cfg()
        };
        let mut client = spawn_handler(cfg).await;

        // Build a frame claiming 17-byte payload (1 over cap).
        let oversized_payload = vec![0u8; 17];
        client
            .write_all(&push_frame(&oversized_payload))
            .await
            .unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::PayloadTooLarge as u8);
    }

    /// `max_payload_bytes` caps the whole frame payload, so a `PushBatch`
    /// body counts as one payload: two 600-byte records, each under a
    /// 1024-byte cap, still make a body over it and are refused before the
    /// body is read. `max_batch_records` and `max_payload_bytes` do not
    /// multiply (docs/operations/configuration.md says so).
    #[tokio::test]
    async fn push_batch_body_over_config_cap_is_refused_even_when_each_record_fits() {
        let cfg = ConnectionConfig {
            max_payload_bytes: 1024,
            ..test_cfg()
        };
        let mut client = spawn_handler(cfg).await;
        let record = vec![0xabu8; 600];
        let body = weir_core::encode_batch_body(&[&record[..], &record[..]]);
        assert!(body.len() > 1024, "the body must exceed the cap");
        let frame = Envelope::new(
            Header::new(MessageType::PushBatch, Durability::Durable, 0),
            body,
        )
        .encode();
        client.write_all(&frame).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::PayloadTooLarge as u8);
    }

    #[tokio::test]
    async fn bad_payload_crc_returns_nack_after_payload_read() {
        let mut client = spawn_handler(test_cfg()).await;
        let mut frame = push_frame(b"data");
        // Corrupt the trailing payload CRC (last 4 bytes).
        let last = frame.len();
        frame[last - 1] ^= 0xff;
        client.write_all(&frame).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::BadPayloadCrc as u8);
    }

    /// The payload read is two-phase above `PAYLOAD_PREALLOC_CAP`: a bounded
    /// first slice, then `reserve_exact` + a second `read_exact` for the
    /// remainder. Splitting a read is exactly where an off-by-one silently
    /// corrupts or truncates a record, and nothing else in this suite sends a
    /// payload big enough to cross the boundary.
    ///
    /// The trailing payload CRC is the oracle: the handler validates it against
    /// the bytes it actually assembled, so an Ack is only reachable if the two
    /// slices were stitched back together exactly. A short, doubled, or
    /// misaligned second read yields Nack(BadPayloadCrc) instead.
    #[tokio::test]
    async fn payload_spanning_the_prealloc_boundary_reassembles_exactly() {
        for len in [
            1usize,
            PAYLOAD_PREALLOC_CAP - 1,     // single read, buffer exactly full
            PAYLOAD_PREALLOC_CAP,         // single read, no remainder — must NOT resize
            PAYLOAD_PREALLOC_CAP + 1,     // smallest remainder: the off-by-one case
            PAYLOAD_PREALLOC_CAP * 2 + 7, // multi-slice with a ragged tail
        ] {
            // Position-dependent bytes: a payload of one repeated value would
            // still CRC correctly if the two slices were swapped or overlapped.
            let payload: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
            let frame = push_frame(&payload);

            let mut client = spawn_handler(test_cfg()).await;
            // `write_all` can exceed the socketpair buffer for the larger sizes
            // here, so it only completes because the handler task spawned above
            // is already draining the other end. That is also what makes this a
            // real test of the split read: the bytes arrive in several chunks
            // rather than one.
            client.write_all(&frame).await.unwrap();

            let (msg_type, _) = read_response(&mut client).await;
            assert_eq!(
                msg_type,
                MessageType::Ack,
                "payload of {len} B must round-trip intact across the \
                 PAYLOAD_PREALLOC_CAP ({PAYLOAD_PREALLOC_CAP}) boundary"
            );
        }
    }

    #[tokio::test]
    async fn unknown_message_type_returns_nack_unknown_message_and_closes() {
        let mut client = spawn_handler(test_cfg()).await;
        let mut frame = push_frame(b"data");
        // Patch the message_type byte to an unrecognised value and recompute the
        // header CRC so the frame passes magic/version/CRC and reaches typed-field
        // parsing — exercising the UnknownMessageType → UnknownMessage path (F25).
        frame[5] = 0xff;
        let crc = crc32fast::hash(&frame[..12]).to_le_bytes();
        frame[12..16].copy_from_slice(&crc);
        client.write_all(&frame).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::UnknownMessage as u8);
        // Permanent protocol error: the daemon closes the connection after the
        // Nack so a client cannot retry the identical (never-valid) frame.
        let mut buf = [0u8; 1];
        assert_eq!(
            client.read(&mut buf).await.unwrap(),
            0,
            "connection must close after an UnknownMessage Nack"
        );
    }

    #[tokio::test]
    async fn client_sent_response_message_type_returns_unknown_message_and_closes() {
        // A client must never SEND a daemon→client message type (Ack / Nack /
        // HealthCheckResponse). Such a frame DECODES fine (the type byte is valid),
        // but is dispatch-rejected. It is a permanent protocol error that closes the
        // connection, so the Nack reason must be UnknownMessage (permanent /
        // connection-closing) — NOT InternalError, which the protocol defines as
        // transient + keep-open ("retry on this connection"). Regression: the
        // dispatch arm previously returned InternalError, telling the client to
        // retry on a socket the daemon was about to close.
        let mut client = spawn_handler(test_cfg()).await;
        let mut frame = push_frame(b"");
        frame[5] = MessageType::Ack as u8; // 0x02 — a daemon→client type
        let crc = crc32fast::hash(&frame[..12]).to_le_bytes();
        frame[12..16].copy_from_slice(&crc);
        client.write_all(&frame).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::UnknownMessage as u8);
        let mut buf = [0u8; 1];
        assert_eq!(
            client.read(&mut buf).await.unwrap(),
            0,
            "connection must close after the UnknownMessage Nack"
        );
    }

    #[tokio::test]
    async fn nonzero_flags_returns_nack_reserved_flags_and_closes() {
        let mut client = spawn_handler(test_cfg()).await;
        let mut frame = push_frame(b"data");
        // Set a bit in the reserved flags byte and recompute the header CRC so the
        // frame is structurally valid up to the flags check — exercising the
        // ReservedFlagsSet path (F52).
        frame[7] = 0x01;
        let crc = crc32fast::hash(&frame[..12]).to_le_bytes();
        frame[12..16].copy_from_slice(&crc);
        client.write_all(&frame).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::ReservedFlagsSet as u8);
        // Permanent protocol error: the daemon closes the connection after the Nack.
        let mut buf = [0u8; 1];
        assert_eq!(
            client.read(&mut buf).await.unwrap(),
            0,
            "connection must close after a ReservedFlagsSet Nack"
        );
    }

    #[tokio::test]
    async fn max_payload_hard_cap_enforced_regardless_of_config() {
        // Config cap higher than MAX_PAYLOAD_HARD_CAP must still be rejected.
        // The effective cap is min(config, MAX_PAYLOAD_HARD_CAP).
        let cfg = ConnectionConfig {
            max_payload_bytes: MAX_PAYLOAD_HARD_CAP + 1,
            ..test_cfg()
        };
        let mut client = spawn_handler(cfg).await;

        // Build a header claiming MAX_PAYLOAD_HARD_CAP + 1 bytes. Header::new can
        // no longer declare a length that disagrees with its payload (F50), so we
        // patch the encoded header's payload_len field + recompute the header CRC
        // to put the oversized declared length on the wire directly.
        let mut frame_header = Header::new(MessageType::Push, Durability::Durable, 0).encode();
        frame_header[8..12].copy_from_slice(&((MAX_PAYLOAD_HARD_CAP + 1) as u32).to_le_bytes());
        let crc = crc32fast::hash(&frame_header[..12]);
        frame_header[12..16].copy_from_slice(&crc.to_le_bytes());
        // Write just the header — server must reject before reading the payload.
        client.write_all(&frame_header).await.unwrap();
        // Dummy payload CRC placeholder (won't be read if cap check works).
        client.write_all(&[0u8; 4]).await.unwrap();

        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::PayloadTooLarge as u8);
    }

    #[tokio::test]
    async fn empty_payload_rejected_at_ingest() {
        // A Push claiming a zero-length payload: the WAB cannot represent it (the
        // length prefix is the end-of-records sentinel), so the server must Nack
        // it at ingest before it reaches the WAB rather than let it truncate a
        // segment.
        let mut client = spawn_handler(test_cfg()).await;
        let header = Header::new(MessageType::Push, Durability::Durable, 0);
        client.write_all(&header.encode()).await.unwrap();
        // Dummy payload CRC — not read; the empty-payload check fires first.
        client.write_all(&[0u8; 4]).await.unwrap();

        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::EmptyPayload as u8);
    }

    #[tokio::test]
    async fn multiple_requests_on_single_connection() {
        let mut client = spawn_handler(test_cfg()).await;
        for _ in 0..5 {
            client.write_all(&push_frame(b"record")).await.unwrap();
            let (msg_type, _) = read_response(&mut client).await;
            assert_eq!(msg_type, MessageType::Ack);
        }
    }

    #[tokio::test]
    async fn clean_disconnect_does_not_panic() {
        let client = spawn_handler(test_cfg()).await;
        // Close without sending anything — handler should exit cleanly.
        drop(client);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    #[tokio::test]
    async fn ack_timeout_nacks_when_flusher_does_not_respond() {
        // Simulates a wedged flusher: the receiver gets the WorkUnit but
        // never fires ack_tx. The handler must give up after ack_timeout
        // and Nack(InternalError), and the ack_timeout counter must
        // increment exactly once.
        let (client, server) = UnixStream::pair().unwrap();
        let (queue_tx, queue_rx) = queue::new::<WorkUnit>(1);
        let cfg = ConnectionConfig {
            ack_timeout: Duration::from_millis(100), // tight bound so the test is fast
            ..test_cfg()
        };
        let (m, _reg) = crate::metrics::Metrics::new();
        let metrics = std::sync::Arc::new(m);
        let metrics_for_check = std::sync::Arc::clone(&metrics);

        // Never-acker: receives the unit and parks the ack_tx forever (a
        // wedged flusher that hasn't panicked). The Vec keeps the ack_tx
        // alive so the handler's await sees a pending oneshot, not a
        // dropped sender.
        std::thread::spawn(move || {
            let rx = queue_rx.get(0);
            let mut parked: Vec<tokio::sync::oneshot::Sender<AckOutcome>> = Vec::new();
            while let Ok(unit) = rx.recv() {
                parked.push(unit.ack_tx);
            }
        });

        tokio::spawn(handle_connection(
            server,
            queue_tx,
            cfg,
            metrics,
            never_shutdown_rx(),
        ));

        let mut client = client;
        let t0 = std::time::Instant::now();
        client.write_all(&push_frame(b"data")).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        let elapsed = t0.elapsed();

        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::InternalError as u8);
        assert!(
            elapsed >= Duration::from_millis(100),
            "nack returned before ack_timeout elapsed: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_millis(500),
            "nack returned too long after ack_timeout: {elapsed:?}"
        );
        assert_eq!(
            metrics_for_check.ack_timeout.get(),
            1,
            "ack_timeout counter must increment exactly once on timeout"
        );
    }

    #[tokio::test]
    async fn queue_saturated_returns_internal_error_nack() {
        // Drop the receiver immediately so push_timeout returns Disconnected at once.
        let (client, server) = UnixStream::pair().unwrap();
        let (queue_tx, queue_rx) = queue::new::<WorkUnit>(1);
        drop(queue_rx); // no receivers → Disconnected on first push
        let cfg = test_cfg();
        let (m, _reg) = crate::metrics::Metrics::new();
        let metrics = std::sync::Arc::new(m);
        tokio::spawn(handle_connection(
            server,
            queue_tx,
            cfg,
            metrics,
            never_shutdown_rx(),
        ));

        let mut client = client;
        client.write_all(&push_frame(b"data")).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(payload[0], NackReason::InternalError as u8);
    }

    // ── wab_dir ownership lost (spec §3.1, D4b) ───────────────────────────────

    /// Once another instance provably owns the `wab_dir`, every new push is
    /// Nacked `InternalError` BEFORE it reaches the queue, for all three push
    /// kinds and both tiers, without touching the WAB-cap counter. The daemon
    /// exits right after; this closes the window in which it would otherwise
    /// keep acking into segments the other daemon now owns.
    #[tokio::test]
    async fn ownership_lost_nacks_before_queue() {
        let (client, server) = UnixStream::pair().unwrap();
        let (queue_tx, queue_rx) = queue::new::<WorkUnit>(1);
        let lost = Arc::new(AtomicBool::new(true));
        let cfg = ConnectionConfig {
            wab_ownership_lost: Arc::clone(&lost),
            // The cap is enabled and NOT exceeded, so only the ownership flag
            // can be what refuses these pushes.
            wab_max_bytes: 1_000,
            wab_bytes_now: Arc::new(AtomicU64::new(0)),
            // Short, so a regression (the push reaching the queue, where
            // nothing acks it) fails in milliseconds instead of hiding behind
            // an ack-timeout Nack 30 s later.
            ack_timeout: Duration::from_millis(200),
            ..test_cfg()
        };
        let metrics = Arc::new(Metrics::new().0);
        tokio::spawn(handle_connection(
            server,
            queue_tx,
            cfg,
            Arc::clone(&metrics),
            never_shutdown_rx(),
        ));
        let mut client = client;
        let rx = queue_rx.get(0);

        let batch = {
            let body = weir_core::encode_batch_body(&[b"b1", b"b2"]);
            Envelope::new(
                Header::new(MessageType::PushBatch, Durability::Durable, 0),
                body,
            )
            .encode()
        };
        let buffered = Envelope::new(
            Header::new(MessageType::Push, Durability::Buffered, 0),
            b"buffered".to_vec(),
        )
        .encode();
        for frame in [
            push_frame(b"durable"),
            push_tracked_frame(b"tracked"),
            batch,
            buffered,
        ] {
            client.write_all(&frame).await.unwrap();
            let (msg_type, payload) = read_response(&mut client).await;
            assert!(
                rx.try_recv().is_err(),
                "nothing may reach the queue once ownership is lost"
            );
            assert_eq!(
                msg_type,
                MessageType::Nack,
                "never an ack once ownership is lost"
            );
            assert_eq!(payload[0], NackReason::InternalError as u8);
        }
        assert_eq!(
            metrics.wab_cap_rejections.get(),
            0,
            "an ownership-lost Nack is not a WAB-cap rejection"
        );
        let nacked = |tier| {
            metrics
                .records_nack
                .get_or_create(&NackLabel {
                    tier,
                    reason: MetricNack::internal_error,
                })
                .get()
        };
        // Per record: the durable and tracked pushes, plus both records of
        // the refused batch.
        assert_eq!(nacked(TierValue::durable), 4);
        assert_eq!(nacked(TierValue::buffered), 1);
        assert_eq!(
            metrics
                .records_accepted
                .get_or_create(&TierLabel {
                    tier: TierValue::durable
                })
                .get(),
            0,
            "a refused push is never counted as accepted"
        );

        // The flag is the only thing that refused them: clear it and the same
        // connection acks (proves the test is not vacuous).
        lost.store(false, Ordering::Relaxed);
        let acker = std::thread::spawn(move || {
            let unit = rx.recv().unwrap();
            let _ = unit.ack_tx.send(AckOutcome::durable(None));
        });
        client.write_all(&push_frame(b"after")).await.unwrap();
        assert_eq!(read_response(&mut client).await.0, MessageType::Ack);
        acker.join().unwrap();
    }

    // ── WAB cap (wab_max_bytes) ───────────────────────────────────────────────

    #[tokio::test]
    async fn push_over_the_wab_cap_nacks_internal_error_and_keeps_the_connection() {
        // The cap Nack must be InternalError specifically: the client's
        // is_recoverable() maps that to `true`, so producers back off instead of
        // tearing down and reconnecting at the worst possible moment.
        let bytes = Arc::new(AtomicU64::new(5_000));
        let rejecting = Arc::new(AtomicBool::new(false));
        let cfg = ConnectionConfig {
            wab_max_bytes: 1_000,
            wab_bytes_now: Arc::clone(&bytes),
            wab_cap_rejecting: Arc::clone(&rejecting),
            ..test_cfg()
        };
        let metrics = Arc::new(Metrics::new().0);
        let mut client = spawn_handler_with(cfg, Arc::clone(&metrics)).await;

        client.write_all(&push_frame(b"hello")).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack);
        assert_eq!(
            payload[0],
            NackReason::InternalError as u8,
            "cap rejection must reuse InternalError so clients stay connected"
        );
        assert_eq!(metrics.wab_cap_rejections.get(), 1);

        // The connection must still be usable — send a second frame and get a
        // reply rather than a closed socket.
        client.write_all(&push_frame(b"again")).await.unwrap();
        let (msg_type2, _) = read_response(&mut client).await;
        assert_eq!(
            msg_type2,
            MessageType::Nack,
            "connection must remain open after a cap Nack"
        );
    }

    /// Spec §7's other half: `weir_wab_cap_rejections` must move for cap
    /// rejections and for **nothing else**. Queue saturation emits the same
    /// `InternalError` byte, so this counter is the only thing separating the
    /// two — anything else bumping it would send an operator diagnosing a Nack
    /// storm to the WAB when the real problem is a stalled worker pool.
    ///
    /// The cap is deliberately ENABLED here, with live bytes well under it: the
    /// push passes the cap check and is then rejected by the queue. With the cap
    /// disabled (`wab_max_bytes: 0`) the assertion would hold vacuously.
    #[tokio::test]
    async fn queue_saturation_does_not_move_the_wab_cap_counter() {
        let (client, server) = UnixStream::pair().unwrap();
        let (queue_tx, queue_rx) = queue::new::<WorkUnit>(1);
        drop(queue_rx); // no receivers → Disconnected on first push
        let cfg = ConnectionConfig {
            wab_max_bytes: 1_000,
            wab_bytes_now: Arc::new(AtomicU64::new(100)),
            wab_cap_rejecting: Arc::new(AtomicBool::new(false)),
            ..test_cfg()
        };
        let (m, _reg) = crate::metrics::Metrics::new();
        let metrics = std::sync::Arc::new(m);
        tokio::spawn(handle_connection(
            server,
            queue_tx,
            cfg,
            Arc::clone(&metrics),
            never_shutdown_rx(),
        ));

        let mut client = client;
        client.write_all(&push_frame(b"data")).await.unwrap();
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Nack, "the queue must reject");
        assert_eq!(payload[0], NackReason::InternalError as u8);
        assert_eq!(
            metrics.wab_cap_rejections.get(),
            0,
            "a queue-saturation Nack must NOT be attributed to the WAB cap — the \
             counter is the only way to tell the two apart on the wire"
        );
    }

    /// Spec §6 step 9: a failed startup scan leaves pushes nacked until a
    /// scan succeeds. The push path must not judge the placeholder flag
    /// against a WAB size nobody has measured: with `wab_bytes_now` still at
    /// its initial 0 the hysteresis would release it on the first push.
    #[tokio::test]
    async fn a_failed_startup_scan_keeps_pushes_nacked_until_a_scan_succeeds() {
        let missing = crate::testutil::scratch_dir("conn_gate_missing").join("no_such_wab_dir");
        let board = crate::status::StatusBoard::for_test();
        let m = Metrics::new().0;
        assert_eq!(
            crate::status::poll::startup_cap_gate(&missing, 1_000, &board, &m),
            None
        );
        let cfg = ConnectionConfig {
            wab_max_bytes: 1_000,
            wab_bytes_now: Arc::clone(&board.wab_bytes_now),
            wab_cap_rejecting: Arc::clone(&board.wab_cap_rejecting),
            ..test_cfg()
        };
        let metrics = Arc::new(Metrics::new().0);
        let mut client = spawn_handler_acking_with(cfg, Arc::clone(&metrics), Some(true)).await;
        client.write_all(&push_frame(b"hello")).await.unwrap();
        assert_eq!(
            read_response(&mut client).await.0,
            MessageType::Nack,
            "no scan has succeeded: the push must nack"
        );
        assert!(
            board.wab_cap_rejecting.load(Ordering::Relaxed),
            "the push must not release the fail-closed flag"
        );
        assert_eq!(metrics.wab_cap_rejections.get(), 1);
    }

    #[tokio::test]
    async fn push_under_the_wab_cap_is_accepted() {
        let bytes = Arc::new(AtomicU64::new(100));
        let rejecting = Arc::new(AtomicBool::new(false));
        let cfg = ConnectionConfig {
            wab_max_bytes: 1_000,
            wab_bytes_now: Arc::clone(&bytes),
            wab_cap_rejecting: Arc::clone(&rejecting),
            ..test_cfg()
        };
        let metrics = Arc::new(Metrics::new().0);
        let mut client = spawn_handler_acking_with(cfg, Arc::clone(&metrics), Some(true)).await;
        client.write_all(&push_frame(b"hello")).await.unwrap();
        let (msg_type, _) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Ack);
        assert_eq!(metrics.wab_cap_rejections.get(), 0);
    }

    #[tokio::test]
    async fn wab_cap_disabled_never_rejects() {
        let bytes = Arc::new(AtomicU64::new(u64::MAX));
        let rejecting = Arc::new(AtomicBool::new(false));
        let cfg = ConnectionConfig {
            wab_max_bytes: 0, // disabled
            wab_bytes_now: Arc::clone(&bytes),
            wab_cap_rejecting: Arc::clone(&rejecting),
            ..test_cfg()
        };
        let metrics = Arc::new(Metrics::new().0);
        let mut client = spawn_handler_acking_with(cfg, Arc::clone(&metrics), Some(true)).await;
        client.write_all(&push_frame(b"hello")).await.unwrap();
        let (msg_type, _) = read_response(&mut client).await;
        assert_eq!(
            msg_type,
            MessageType::Ack,
            "cap 0 must disable the check entirely"
        );
    }

    #[tokio::test]
    async fn wab_cap_hysteresis_holds_until_the_low_water_mark() {
        // Once rejecting, stay rejecting until bytes fall below cap * 0.9 —
        // otherwise ingest flaps on and off at the boundary.
        let bytes = Arc::new(AtomicU64::new(1_500));
        let rejecting = Arc::new(AtomicBool::new(false));
        let cfg = ConnectionConfig {
            wab_max_bytes: 1_000,
            wab_bytes_now: Arc::clone(&bytes),
            wab_cap_rejecting: Arc::clone(&rejecting),
            ..test_cfg()
        };
        let metrics = Arc::new(Metrics::new().0);
        let mut client = spawn_handler_acking_with(cfg, Arc::clone(&metrics), Some(true)).await;

        client.write_all(&push_frame(b"a")).await.unwrap();
        assert_eq!(read_response(&mut client).await.0, MessageType::Nack);

        // Just under the cap but above the low-water mark: still rejecting.
        bytes.store(950, Ordering::Relaxed);
        client.write_all(&push_frame(b"b")).await.unwrap();
        assert_eq!(
            read_response(&mut client).await.0,
            MessageType::Nack,
            "must not resume until below cap * 0.9"
        );

        // Below the low-water mark: accepting again.
        bytes.store(800, Ordering::Relaxed);
        client.write_all(&push_frame(b"c")).await.unwrap();
        assert_eq!(read_response(&mut client).await.0, MessageType::Ack);
    }

    /// The cap must reject every durability tier: Buffered acks earlier than
    /// Durable but still writes to the WAB, so exempting it would leave the hole
    /// open for the tier most likely to be driving the growth.
    #[tokio::test]
    async fn wab_cap_rejects_every_durability_tier() {
        for tier in [Durability::Durable, Durability::Buffered] {
            let cfg = ConnectionConfig {
                wab_max_bytes: 1_000,
                wab_bytes_now: Arc::new(AtomicU64::new(5_000)),
                wab_cap_rejecting: Arc::new(AtomicBool::new(false)),
                ..test_cfg()
            };
            let metrics = Arc::new(Metrics::new().0);
            let mut client = spawn_handler_with(cfg, Arc::clone(&metrics)).await;

            let header = Header::new(MessageType::Push, tier, 0);
            let frame = Envelope::new(header, b"payload".to_vec()).encode();
            client.write_all(&frame).await.unwrap();
            let (msg_type, payload) = read_response(&mut client).await;
            assert_eq!(
                msg_type,
                MessageType::Nack,
                "tier {tier:?} must be rejected"
            );
            assert_eq!(payload[0], NackReason::InternalError as u8);
            assert_eq!(metrics.wab_cap_rejections.get(), 1, "tier {tier:?}");
        }
    }

    // ── Read timeout (slowloris guard) ────────────────────────────────────────

    /// A client that opens a connection and never sends a byte must be
    /// dropped within `read_timeout`. Without this, a slow attacker can hold
    /// a connection semaphore permit forever.
    #[tokio::test]
    async fn read_timeout_drops_idle_connection_before_header() {
        let (client, server) = UnixStream::pair().unwrap();
        let (queue_tx, _queue_rx) = queue::new::<WorkUnit>(1);
        let cfg = ConnectionConfig {
            read_timeout: Duration::from_millis(150),
            ..test_cfg()
        };
        let (m, _reg) = crate::metrics::Metrics::new();
        let metrics = std::sync::Arc::new(m);
        let metrics_for_check = std::sync::Arc::clone(&metrics);

        let start = std::time::Instant::now();
        let handle = tokio::spawn(handle_connection(
            server,
            queue_tx,
            cfg,
            metrics,
            never_shutdown_rx(),
        ));

        // The handler should return Ok within ~150ms+buffer once the
        // read times out. We give it 1s of margin.
        let result = tokio::time::timeout(Duration::from_secs(1), handle).await;
        let elapsed = start.elapsed();
        let _ = client; // keep client end alive; the server times out, not the client

        let handler_result = result.expect("handler did not exit within 1s");
        assert!(
            handler_result.is_ok(),
            "handler join error: {handler_result:?}"
        );
        let connection_result = handler_result.unwrap();
        assert!(
            connection_result.is_ok(),
            "handler returned Err: {connection_result:?}"
        );
        assert!(
            elapsed >= Duration::from_millis(150),
            "handler returned before timeout elapsed: {elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_millis(800),
            "handler took too long after timeout: {elapsed:?}"
        );
        assert_eq!(
            metrics_for_check.connection_idle_timeout.get(),
            1,
            "connection_idle_timeout counter must increment exactly once"
        );
    }

    /// Proves that `handle_connection` works over any `AsyncRead + AsyncWrite +
    /// Unpin + Send` transport, not just `UnixStream`. Uses a
    /// `tokio::io::duplex` in-memory pipe as the transport. A passing test
    /// here confirms the generic refactor doesn't break the happy-path Push→Ack
    /// flow.
    #[tokio::test]
    async fn handle_connection_works_over_non_unix_stream() {
        let (mut client, server) = tokio::io::duplex(64 * 1024);

        let (queue_tx, queue_rx) = queue::new::<WorkUnit>(1);
        let (m, _reg) = crate::metrics::Metrics::new();
        let metrics = std::sync::Arc::new(m);
        let cfg = ConnectionConfig {
            read_timeout: Duration::from_secs(5),
            ack_timeout: Duration::from_millis(500),
            ..test_cfg()
        };

        // Auto-acker: blocking recv must run on an OS thread so it doesn't
        // stall the tokio runtime (same pattern as spawn_handler above).
        std::thread::spawn(move || {
            let rx = queue_rx.get(0);
            while let Ok(unit) = rx.recv() {
                let _ = unit.ack_tx.send(AckOutcome::durable(None));
            }
        });

        let handle = tokio::spawn(handle_connection(
            server,
            queue_tx,
            cfg,
            metrics,
            never_shutdown_rx(),
        ));

        let frame = push_frame(b"hello");
        client.write_all(&frame).await.unwrap();

        // Drain the FULL 20-byte Ack frame (header + empty payload + CRC) via
        // the generic read_response helper — confirms the generic transport
        // refactor handles the complete response, not just the header.
        let (msg_type, payload) = read_response(&mut client).await;
        assert_eq!(msg_type, MessageType::Ack);
        assert!(payload.is_empty(), "Ack frame carries no payload");

        drop(client);
        handle.await.unwrap().unwrap();
    }

    /// A client that sends a valid header then stalls during the payload
    /// read must also be dropped within `read_timeout`. Same threat model as
    /// the header-stall case; tests the second of the three read sites.
    #[tokio::test]
    async fn read_timeout_drops_idle_connection_during_payload() {
        let (mut client, server) = UnixStream::pair().unwrap();
        let (queue_tx, _queue_rx) = queue::new::<WorkUnit>(1);
        let cfg = ConnectionConfig {
            read_timeout: Duration::from_millis(150),
            ..test_cfg()
        };
        let (m, _reg) = crate::metrics::Metrics::new();
        let metrics = std::sync::Arc::new(m);
        let metrics_for_check = std::sync::Arc::clone(&metrics);

        // Send a header advertising a 1024-byte payload, then send NOTHING.
        let header = header_declaring(1024);
        let handle = tokio::spawn(handle_connection(
            server,
            queue_tx,
            cfg,
            metrics,
            never_shutdown_rx(),
        ));
        client.write_all(&header).await.unwrap();

        let result = tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("handler did not exit within 1s")
            .expect("handler task panicked");
        // The handler may return Ok (clean drop after timeout) or Err
        // (UnexpectedEof if the client end is dropped). The timeout path is
        // what we care about, observable via the counter.
        let _ = result;
        assert_eq!(
            metrics_for_check.connection_idle_timeout.get(),
            1,
            "connection_idle_timeout counter must increment on payload-read timeout"
        );
    }

    /// F26: a client stalled mid-payload at shutdown must be released promptly
    /// via the shutdown race, not held until read_timeout. read_timeout is set
    /// to 30 s so the test would hang for that long if the payload read ignored
    /// the shutdown signal.
    #[tokio::test]
    async fn shutdown_releases_connection_stalled_mid_payload() {
        let (mut client, server) = UnixStream::pair().unwrap();
        let (queue_tx, _queue_rx) = queue::new::<WorkUnit>(1);
        let cfg = test_cfg();
        let (m, _reg) = crate::metrics::Metrics::new();
        let metrics = std::sync::Arc::new(m);
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

        // Header advertising a 1 KiB payload, then send nothing → stall mid-frame.
        let header = header_declaring(1024);
        let handle = tokio::spawn(handle_connection(
            server,
            queue_tx,
            cfg,
            metrics,
            shutdown_rx,
        ));
        client.write_all(&header).await.unwrap();
        // Let the handler consume the header and block on the payload read.
        tokio::time::sleep(Duration::from_millis(50)).await;

        shutdown_tx.send(true).unwrap();

        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("handler not released promptly on shutdown mid-payload")
            .expect("handler task panicked")
            .expect("handler returned Err");
    }

    /// F26: same as above but stalled mid-CRC (header + full payload received,
    /// CRC withheld). Guards the second of the two reads the fix touched.
    #[tokio::test]
    async fn shutdown_releases_connection_stalled_mid_crc() {
        let (mut client, server) = UnixStream::pair().unwrap();
        let (queue_tx, _queue_rx) = queue::new::<WorkUnit>(1);
        let cfg = test_cfg();
        let (m, _reg) = crate::metrics::Metrics::new();
        let metrics = std::sync::Arc::new(m);
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);

        // Header + the 5-byte payload, but withhold the 4-byte CRC → stall on CRC.
        let header = header_declaring(5);
        let handle = tokio::spawn(handle_connection(
            server,
            queue_tx,
            cfg,
            metrics,
            shutdown_rx,
        ));
        client.write_all(&header).await.unwrap();
        client.write_all(b"hello").await.unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        shutdown_tx.send(true).unwrap();

        tokio::time::timeout(Duration::from_secs(2), handle)
            .await
            .expect("handler not released promptly on shutdown mid-CRC")
            .expect("handler task panicked")
            .expect("handler returned Err");
    }

    // ── S02: response writes are bounded by a write timeout ─────────────────────

    /// An `AsyncWrite` that never accepts a byte — models a client that has
    /// stopped reading, so the socket send buffer is full and `write_all` would
    /// block forever.
    struct StalledWriter;
    impl AsyncWrite for StalledWriter {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            std::task::Poll::Pending
        }
        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Pending
        }
        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Pending
        }
    }

    #[tokio::test]
    async fn send_ack_is_bounded_by_write_timeout() {
        // A non-reading client must not pin the connection (and its permit) forever
        // on a blocked Ack write; the write is bounded by the write timeout (S02).
        let mut w = StalledWriter;
        let err = send_ack(&mut w, Duration::from_millis(50))
            .await
            .expect_err("a stalled writer must time out, not hang");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn send_nack_is_bounded_by_write_timeout() {
        let mut w = StalledWriter;
        let err = send_nack(
            &mut w,
            WireNack::InternalError,
            &[],
            Duration::from_millis(50),
        )
        .await
        .expect_err("a stalled writer must time out, not hang");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    // ── weir_records_nack_internal_total{cause} (spec §5.13) ─────────────────

    fn internal(m: &Metrics, cause: NackInternalCause) -> u64 {
        m.records_nack_internal
            .get_or_create(&NackInternalLabel { cause })
            .get()
    }

    async fn push_once(cfg: ConnectionConfig, ack: Option<bool>) -> Arc<Metrics> {
        let m = Arc::new(Metrics::new().0);
        let mut c = spawn_handler_acking_with(cfg, Arc::clone(&m), ack).await;
        c.write_all(&push_frame(b"x")).await.unwrap();
        assert_eq!(read_response(&mut c).await.0, MessageType::Nack);
        m
    }

    #[tokio::test]
    async fn flusher_side_nacks_name_their_cause() {
        let m = push_once(test_cfg(), Some(false)).await;
        assert_eq!(internal(&m, NackInternalCause::write_failed), 1);
        let m = push_once(test_cfg(), None).await;
        assert_eq!(internal(&m, NackInternalCause::sender_dropped), 1);
        assert_eq!(internal(&m, NackInternalCause::write_failed), 0);
    }

    #[tokio::test]
    async fn admission_nacks_name_their_cause() {
        let cap = ConnectionConfig {
            wab_max_bytes: 1_000,
            wab_bytes_now: Arc::new(AtomicU64::new(5_000)),
            wab_cap_rejecting: Arc::new(AtomicBool::new(false)),
            ..test_cfg()
        };
        assert_eq!(
            internal(
                &*push_once(cap, Some(true)).await,
                NackInternalCause::wab_cap
            ),
            1
        );
        let lost = ConnectionConfig {
            wab_ownership_lost: Arc::new(AtomicBool::new(true)),
            ..test_cfg()
        };
        assert_eq!(
            internal(
                &*push_once(lost, Some(true)).await,
                NackInternalCause::ownership_lost
            ),
            1
        );
    }

    #[tokio::test]
    async fn queue_and_timeout_nacks_name_their_cause() {
        // Queue: no receivers, so the push fails at once.
        let (client, server) = UnixStream::pair().unwrap();
        let (queue_tx, queue_rx) = queue::new::<WorkUnit>(1);
        drop(queue_rx);
        let m = Arc::new(Metrics::new().0);
        tokio::spawn(handle_connection(
            server,
            queue_tx,
            test_cfg(),
            Arc::clone(&m),
            never_shutdown_rx(),
        ));
        let mut client = client;
        client.write_all(&push_frame(b"q")).await.unwrap();
        read_response(&mut client).await;
        assert_eq!(internal(&m, NackInternalCause::queue_full), 1);

        // Ack timeout: the unit is received and its sender parked.
        let (client, server) = UnixStream::pair().unwrap();
        let (queue_tx, queue_rx) = queue::new::<WorkUnit>(1);
        std::thread::spawn(move || {
            let rx = queue_rx.get(0);
            let mut parked = Vec::new();
            while let Ok(unit) = rx.recv() {
                parked.push(unit.ack_tx);
            }
        });
        let m = Arc::new(Metrics::new().0);
        let cfg = ConnectionConfig {
            ack_timeout: Duration::from_millis(100),
            ..test_cfg()
        };
        tokio::spawn(handle_connection(
            server,
            queue_tx,
            cfg,
            Arc::clone(&m),
            never_shutdown_rx(),
        ));
        let mut client = client;
        client.write_all(&push_frame(b"t")).await.unwrap();
        read_response(&mut client).await;
        assert_eq!(internal(&m, NackInternalCause::ack_timeout), 1);
    }

    /// A tracked push acked durable without an address is nacked (see
    /// `tracked_push_without_a_coordinate_is_nacked_not_faked`); that nack
    /// counts as `coordinate`, the one cause the tests above do not reach.
    #[tokio::test]
    async fn a_coordinate_nack_names_its_cause() {
        let m = Arc::new(Metrics::new().0);
        let mut c = spawn_handler_acking_with(test_cfg(), Arc::clone(&m), Some(true)).await;
        c.write_all(&push_tracked_frame(b"x")).await.unwrap();
        assert_eq!(read_response(&mut c).await.0, MessageType::Nack);
        assert_eq!(internal(&m, NackInternalCause::coordinate), 1);
    }

    /// A batch refused whole at admission counts every record it carried,
    /// not one per frame: `weir_records_nack_total` and
    /// `weir_records_nack_internal_total` are per-record counters, the same
    /// unit the batch success path uses for `records_accepted`.
    #[tokio::test]
    async fn a_batch_refused_at_admission_counts_each_record() {
        let cap = ConnectionConfig {
            wab_max_bytes: 1_000,
            wab_bytes_now: Arc::new(AtomicU64::new(5_000)),
            wab_cap_rejecting: Arc::new(AtomicBool::new(false)),
            ..test_cfg()
        };
        let lost = ConnectionConfig {
            wab_ownership_lost: Arc::new(AtomicBool::new(true)),
            ..test_cfg()
        };
        for (cfg, cause) in [
            (cap, NackInternalCause::wab_cap),
            (lost, NackInternalCause::ownership_lost),
        ] {
            let m = Arc::new(Metrics::new().0);
            let mut c = spawn_handler_acking_with(cfg, Arc::clone(&m), Some(true)).await;
            let frame = Envelope::new(
                Header::new(MessageType::PushBatch, Durability::Durable, 0),
                weir_core::encode_batch_body(&[b"b1", b"b2", b"b3"]),
            )
            .encode();
            c.write_all(&frame).await.unwrap();
            assert_eq!(read_response(&mut c).await.0, MessageType::Nack);
            assert_eq!(internal(&m, cause), 3, "{cause:?}");
            let nacked = m
                .records_nack
                .get_or_create(&NackLabel {
                    tier: durability_to_tier(Durability::Durable),
                    reason: MetricNack::internal_error,
                })
                .get();
            assert_eq!(nacked, 3, "{cause:?}");
        }
    }

    #[tokio::test]
    async fn a_batch_counts_each_failed_record_by_cause() {
        let m = Arc::new(Metrics::new().0);
        let mut c = spawn_handler_acking_with(test_cfg(), Arc::clone(&m), Some(false)).await;
        let frame = Envelope::new(
            Header::new(MessageType::PushBatch, Durability::Durable, 0),
            weir_core::encode_batch_body(&[b"b1", b"b2", b"b3"]),
        )
        .encode();
        c.write_all(&frame).await.unwrap();
        assert_eq!(read_response(&mut c).await.0, MessageType::AckBatch);
        assert_eq!(internal(&m, NackInternalCause::write_failed), 3);
    }
}
