# WAL-02: insertion and segment handling remain partial

## 2026-12-24 · COPY into tables with an integer primary key

Eligible loads now use the same page images with a single signed integer
primary key. The transaction records undo for every row on a published
page before inserting the first index entry. Rollback checks each stored
row identifier so an existing key survives a later duplicate. This adds
no WAL format. [Failure tests](test-report.md#copy-keys-20261224)

## 2026-12-24 · COPY batches

Eligible `COPY FROM` commands can now place consecutive tuples in a private
page and log its final state in one existing heap image. The same page may
be used again by a shorter row or a later batch. The transaction retains
per-row undo entries. [Recovery and failure tests](test-report.md#copy-pages-20261224)
cover mixed short and long rows, savepoints and a second writer.
PostgreSQL multi-insert WAL records remain outside the local format.

## 2026-12-24 · Optional PGLZ compression

`wal_compression` defaults to `off`. With `pglz` the writer can compress
8 KiB heap before and after images after removing a verified zero gap.
A 32-bit marker (`0xfffffffe`) precedes three 16-bit fields containing
compressed size, gap offset and gap length. The optional relation identity
follows the compressed bytes. Replay requires exactly 8192 bytes after gap
restoration. Older readers cannot replay this marker, even after compression
is disabled for new writes. The PGLZ byte streams were [cross-checked](test-report.md#wal-pglz-20261224)
with PostgreSQL 18.6. The enclosing WAL records remain project-specific.
LZ4, Zstandard and PostgreSQL's full insertion protocol remain open.

## 2026-11-27 · Omitting empty space

On 2026-11-27, heap page images gained a record format that can omit one
verified all-zero region. Replay restores the exact page bytes and accepts
older raw images. At that point PostgreSQL WAL page headers, continuation
records, compression and complete insertion rules were still open.
[Recovery tests](test-report.md#zero-gap-heap-wal-20261127)

## 2026-10-05 audit

### Findings

The local WAL implementation has several working building blocks: records use
CRC32C and 8-byte alignment; `appendBytes()` splits a record across 16 MiB
segment files; flush serializes waiters and fsyncs the segment range covering
the requested LSN; `switchWal()` pads the current segment; archive and
truncation paths retain the live segment and reject unarchived removal.
Checkpoint page-image logging is also present.

This is not PostgreSQL's WAL page/record format. A record crossing a segment
is written as contiguous bytes across files, without PostgreSQL WAL page
headers or continuation records. At the time of this audit, compression was absent and the
page LSN/FPI behavior implemented only part of the
PostgreSQL insertion and concurrent-writer protocol. These are format and
recovery-compatibility gaps, not a newly demonstrated corruption finding in
this audit.

### Evidence and verification

Focused tests passed:

- `wal_basic_test` — record CRC/chain, heap/index records, flush, and two
  `WALManager` instances appending to the same stream.
- `redo_crash_recovery_test` — committed and uncommitted transaction recovery.
- `wal_full_page_write_test` — checkpoint boundary and page image.
- `wal_truncate_test` — archive-gated removal and retained-prefix discovery.
- `wal_timeline_archive_test` — timeline switching, archive workflow, and
  rejected malformed/locked switches.

No code changed in this audit. The full registered suite and PostgreSQL 18.6
runtime differential were not run.

### Status

WAL-02 remains partial. PostgreSQL-compatible WAL page headers and continuation
records, record compression, page LSN/FPI details, segment recycling rules,
and broader concurrent-writer/fault-injection coverage remain open.
