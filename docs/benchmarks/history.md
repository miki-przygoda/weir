# Benchmark History

One row appended per CI run on `main`. All numbers at `batch_deadline_ms=1`.
Sync p99 and Buffered p50 are single-thread latency measurements.
Ramp peak = highest throughput level before connection-cap saturation kicks in.

**Read the deltas conservatively.** These are shared 2-vCPU CI runners and the
run-to-run spread is large. Rows for the *same released version* span
1,926–2,783 Sync RPS (1.45×) and 610 µs – 1.2 ms Sync p99 (~2×) across the three
1.3.1 runs; the three 0.3.0 runs span 621–692 RPS with p99 from 1.7 to 3.6 ms. A
difference between adjacent rows smaller than that is the runner, not a
regression or an improvement. Only order-of-magnitude moves are signal here — see
[`environments.md`](environments.md).

**`(!)` marks a run the runner poisoned, not a regression.** Single-thread Sync
p99 above 10 ms is roughly 3× the worst healthy row in this file and ~25× the
median; at one connection and one fsync per record, weir cannot produce it. The
cause is the shared runner being descheduled mid-measurement, and the giveaway
is that the ramp column in those same rows is often the *highest* in the file —
0.6.0, 2.0.0 and 2.0.5 all beat their neighbours there. The rows are kept
because deleting an inconvenient measurement is worse than publishing it with a
marker, but **do not read them as trend**. `deploy/avg_benchmarks.py` now
applies the marker at write time, so this is not a judgement anyone has to
remember to make again.

**The 25–26 Oct 2026 rows (two at 4.0.1, one at 4.1.0) measured tmpfs, not a
disk.** GitHub's `ubuntu-latest` had become `ubuntu-26.04`, which mounts `/tmp` as
tmpfs, and the suite put its WAB there, so `fdatasync` was a no-op: Sync RPS
jumped from ~3,400 to ~19,000–20,600 and Sync p99 fell from ~600 µs to ~65 µs,
with no change to the daemon (on one Linux machine with the WAB on ext4, both
4.0.1 and 4.1.0 issue one `fdatasync` per `Durable` record and take milliseconds
per ack; on tmpfs both drop to the `Buffered` figure). The
`load` job now points `TMPDIR` at the runner's disk and refuses to run on tmpfs.
Compare those rows only with each other.

| Version | Date | Runs | Sync RPS | Sync p99 | Buf p50 | Ramp peak RPS |
|---------|------|------|----------|----------|---------|---------------|
| 0.2.0 | 2026-05-24 | 2 | 623 | 3.2 ms | — | 17,229 |
| 0.3.0 | 2026-05-25 | 5 | 621 | 3.6 ms | 1.2 ms | 17,116 |
| 0.3.0 | 2026-05-25 | 5 | 692 | 1.7 ms | 1.2 ms | 17,316 |
| 0.3.0 | 2026-05-25 | 5 | 650 | 2.0 ms | 1.2 ms | 17,298 |
| 0.5.0 | 2026-06-10 | 5 | 1,933 | 1.5 ms | 74 µs | 47,492 |
| 0.5.0 | 2026-06-10 | 5 | 3,216 | 687 µs | 40 µs | 83,857 |
| 0.6.0 | 2026-06-11 | 5 | 1,027 | 28.2 ms (!) | 51 µs | 64,505 |
| 0.9.0 | 2026-06-14 | 5 | 2,547 | 751 µs | 69 µs | 58,067 |
| 1.0.0 | 2026-06-16 | 5 | 2,570 | 950 µs | 69 µs | 58,984 |
| 1.0.0 | 2026-06-17 | 5 | 2,661 | 604 µs | 67 µs | 58,755 |
| 1.3.0 | 2026-06-22 | 5 | 2,768 | 640 µs | 72 µs | 67,745 |
| 1.3.1 | 2026-06-23 | 5 | 1,926 | 1.2 ms | 64 µs | 67,372 |
| 1.3.1 | 2026-06-25 | 5 | 2,783 | 610 µs | 79 µs | 94,839 |
| 1.3.1 | 2026-06-25 | 5 | 2,308 | 1.1 ms | 74 µs | 99,490 |
| 2.0.0 | 2026-08-31 | 5 | 1,190 | 35.5 ms (!) | 76 µs | 133,368 |
| 2.0.1 | 2026-09-01 | 5 | 3,784 | 613 µs | 67 µs | 91,016 |
| 2.0.3 | 2026-09-02 | 5 | 3,665 | 381 µs | 70 µs | 91,386 |
| 2.0.4 | 2026-09-02 | 5 | 2,849 | 540 µs | 76 µs | 96,887 |
| 2.0.4 | 2026-09-04 | 5 | 2,600 | 693 µs | 80 µs | 96,332 |
| 2.0.5 | 2026-09-05 | 5 | 2,754 | 625 µs | 80 µs | 97,692 |
| 2.0.5 | 2026-09-05 | 5 | 402 | 98.9 ms (!) | 89 µs | 158,193 |
| 2.0.5 | 2026-09-05 | 5 | 2,900 | 549 µs | 74 µs | 93,616 |
| 2.1.0 | 2026-09-07 | 5 | 3,681 | 467 µs | 65 µs | 127,016 |
| 2.1.0 | 2026-09-08 | 5 | 3,652 | 407 µs | 68 µs | 93,634 |
| 2.1.0 | 2026-09-08 | 5 | 2,399 | 933 µs | 73 µs | 96,230 |
| 3.0.0 | 2026-09-10 | 5 | 2,690 | 702 µs | 79 µs | 99,971 |
| 3.0.0 | 2026-09-12 | 5 | 2,046 | 3.8 ms | 78 µs | 123,605 |
| 3.0.0 | 2026-09-12 | 5 | 478 | 48.4 ms (!) | 101 µs | 152,930 |
| 3.0.0 | 2026-09-12 | 5 | 2,125 | 843 µs | 78 µs | 115,819 |
| 3.0.0 | 2026-09-12 | 5 | 1,402 | 9.8 ms | 73 µs | 135,595 |
| 3.0.0 | 2026-09-12 | 5 | 2,859 | 609 µs | 77 µs | 92,278 |
| 3.0.0 | 2026-09-12 | 5 | 2,686 | 752 µs | 77 µs | 92,934 |
| 3.0.0 | 2026-09-13 | 5 | 2,164 | 1.2 ms | 76 µs | 140,119 |
| 3.0.0 | 2026-09-13 | 5 | 743 | 43.1 ms (!) | 73 µs | 148,010 |
| 3.0.0 | 2026-09-13 | 5 | 3,469 | 452 µs | 68 µs | 89,317 |
| 3.0.0 | 2026-09-15 | 5 | 2,539 | 806 µs | 80 µs | 96,119 |
| 3.0.0 | 2026-09-15 | 5 | 3,564 | 370 µs | 67 µs | 86,726 |
| 3.0.0 | 2026-09-15 | 5 | 2,502 | 713 µs | 79 µs | 97,094 |
| 3.0.0 | 2026-09-15 | 5 | 3,667 | 370 µs | 68 µs | 92,771 |
| 3.0.0 | 2026-09-16 | 5 | 2,739 | 776 µs | 78 µs | 93,732 |
| 3.0.0 | 2026-09-16 | 5 | 2,701 | 633 µs | 79 µs | 96,653 |
| 3.0.0 | 2026-09-16 | 5 | 2,625 | 859 µs | 78 µs | 100,196 |
| 3.0.0 | 2026-09-17 | 5 | 2,767 | 734 µs | 47 µs | 142,129 |
| 4.0.0 | 2026-09-17 | 5 | 1,514 | 22.4 ms (!) | 56 µs | 116,289 |
| 4.0.0 | 2026-09-20 | 5 | 2,619 | 719 µs | 78 µs | 98,976 |
| 4.0.0 | 2026-09-23 | 5 | 2,719 | 816 µs | 78 µs | 92,117 |
| 4.0.0 | 2026-09-28 | 5 | 4,008 | 423 µs | 54 µs | 115,464 |
| 4.0.0 | 2026-09-28 | 5 | 4,580 | 318 µs | 67 µs | 88,189 |
| 4.0.1 | 2026-09-28 | 5 | 3,666 | 567 µs | 65 µs | 97,044 |
| 4.0.1 | 2026-09-28 | 5 | 3,356 | 698 µs | 76 µs | 95,203 |
| 4.0.1 | 2026-09-29 | 5 | 3,355 | 578 µs | 78 µs | 94,040 |
| 4.0.1 | 2026-10-25 | 5 | 20,591 | 62 µs | 46 µs | 150,726 |
| 4.0.1 | 2026-10-26 | 5 | 18,682 | 64 µs | 47 µs | 139,928 |
| 4.1.0 | 2026-10-26 | 5 | 18,681 | 73 µs | 51 µs | 145,401 |
| 4.1.0 | 2026-10-30 | 5 | 3,295 | 601 µs | 69 µs | 107,569 |
| 4.1.0 | 2026-10-30 | 5 | 3,403 | 770 µs | 70 µs | 106,916 |
| 4.1.0 | 2026-10-30 | 5 | 1,380 | 2.8 ms | 50 µs | 135,642 |
| 4.1.0 | 2026-11-10 | 5 | 3,069 | 3.0 ms | 50 µs | 118,759 |
| 4.1.0 | 2026-11-14 | 5 | 3,383 | 501 µs | 71 µs | 102,897 |
| 4.2.0 | 2026-11-14 | 5 | 3,448 | 572 µs | 69 µs | 104,959 |
| 4.2.0 | 2026-11-18 | 5 | 3,280 | 1.5 ms | 50 µs | 121,264 |
| 4.2.0 | 2026-11-18 | 5 | 7,026 | 196 µs | 56 µs | 213,200 |
| 4.2.0 | 2026-11-27 | 5 | 3,692 | 562 µs | 50 µs | 136,203 |
| 4.2.0 | 2026-12-11 | 5 | 3,381 | 542 µs | 70 µs | 105,232 |
| 4.2.0 | 2026-12-13 | 5 | 3,295 | 999 µs | 50 µs | 123,174 |
| 4.2.0 | 2026-12-18 | 5 | 2,902 | 1.7 ms | 50 µs | 123,723 |
| 4.2.0 | 2026-12-25 | 5 | 3,540 | 493 µs | 69 µs | 105,429 |
