# Accepted security findings

Findings from a security review that were looked at, judged, and deliberately
left as they are. Each entry says what was found, why it stays, and what
would change the answer. A finding listed here is not a known hole: it is a
cost the project chose not to pay, written down so the next review does not
have to rediscover the reasoning.

## Review of 2026-12 (audit pinned at `c957d806`, re-checked at `a2909cd9`)

The other findings this review tagged as security were fixed on the branch
that adds this page, or reclassified as non-security (#11, a performance fix,
and #18, a display-order bug).

### #13: two copies of the peer-credential lookup

**Found.** `weir-server`'s `socket/peer.rs` and `weir-ctl`'s
`admin_client.rs` each carry their own peer-uid lookup: `SO_PEERCRED` on
Linux, `getpeereid` on macOS, `Unsupported` elsewhere. Two copies of
security-relevant code can drift.

**Why it stays.** The two copies are identical today, both fail closed where
there are no peer credentials, and each has its own tests. The only shared
home both crates depend on is `weir-core`, a published crate that deliberately
keeps a minimal dependency set (`crc32fast` and `bytes`) and no `unsafe`.
Moving the lookup there would add `libc` and `unsafe` to it, which costs more
than two tested 30-line copies.

**Revisit if** the lookup changes (a new platform, a new credential source),
or if a shared crate that may hold `unsafe` platform code appears.

### #23: `weir-ctl attest verify` reads a sidecar leniently in one place

**Found.** `read_sidecar` in `weir-ctl/src/attest.rs`, used by `verify`'s
inter-segment link check, turns a sidecar that fails to decode into "no
sidecar" (`.ok()`), while `seal` and `head` decode strictly. `head` also
decodes every sidecar in a shard to keep only the newest.

**Why it stays.** It cannot produce a wrong verdict. A sidecar that fails to
decode is read again, strictly, by `weir_attest::verify_segment` for the same
segment, which returns an error, so the run exits `2` ("could not check")
rather than passing. The link check losing that one sidecar can only miss a
broken link next to a segment that is already failing the run. `head`'s cost
is one decode per sidecar, which is small next to the segment reads a
`verify` does.

**Revisit if** `verify_segment` stops being called on every segment the link
check walks, or `head` becomes slow enough on a large shard to matter.
