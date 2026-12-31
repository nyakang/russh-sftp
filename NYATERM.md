# NyaTerm fork notes

## Upstream synchronization (2026-11-25)

- Upstream base: `dc679c048fdd527def370fc5269af6f357c685c3` (AspectUnk/russh-sftp, master).
- Previous published head: `e2c3affd010e680556b1d1adc86d58d910075f4b`.
- Preserved remote backup: `backup/nyaterm-20261125-e2c3affd`.

Use upstream SftpString and SftpHandle contracts, enabling raw-string by default. Replace the old raw-path storage patch with compatibility byte-path adapters. Preserve byte-exact paths, POSIX rename, OpenSSH symlink ordering, positional reads, bounded directory enumeration and cancelled-handle ownership. Keep upstream queue-aware response timers and 32-bit atomics alongside prompt transport failure and tracked CLOSE cleanup. Legacy write_bytes retains its non-truncating behavior; upstream write retains create-and-truncate semantics.

Linux x86_64, Rust 1.99.1: 42 library tests passed, including non-UTF-8 adapter payloads, non-truncating byte writes, bounded enumeration, cancellation and queue-timeout tests. All-target check and Clippy passed; no-default-features check and formatting passed. Real SFTP servers and Windows/macOS were not exercised.

This branch carries [NyaTerm](https://github.com/nyakang/nyaterm)'s local changes
to `russh-sftp` on top of an unmodified upstream base.

- Fork: <https://github.com/nyakang/russh-sftp>
- Upstream: <https://github.com/AspectUnk/russh-sftp>
- Base revision: `2ef937985fa965a3e1a8a83828ce7acab30719d6` (upstream `master`, 2026-10-13)
- Branch: `nyaterm`

These changes prevent stalled writes and leaked server handles during uploads,
downloads, remote editing, cancellation and error cleanup, and let a caller
address remote paths that are not valid UTF-8.

## Patches

1. `feat: carry SFTP path fields as raw bytes` — protocol path fields become
   `Vec<u8>` via `serde_bytes`, with `_bytes` counterparts on the client APIs.
   The `String` APIs are unchanged and delegate through UTF-8. Server-side path
   packets are bridged back to the `Handler` string interface with lossy
   conversion. Handle bytes, file contents, and OpenSSH extension payload
   schemas are untouched.
2. `fix: make request and handle lifetimes self-cleaning` — `PendingRequest`
   owns its timeout and removes its own pending-map entry on timeout and on
   drop; a stream failure wakes every pending request through a `fail_pending`
   callback instead of leaving each to time out; a late reply to a timed-out
   request is logged instead of terminating the handler loop; `close` releases
   the handle on every outcome; dropped files close through the tracked
   `close_detached` instead of the untracked `close_nowait`; shutdown is
   idempotent and a stuck write acknowledgement surfaces as `TimedOut`.
3. `feat: expose positional reads, OpenSSH symlink order, and server limits` —
   `File::read_at`, `symlink_openssh` (OpenSSH swaps the symlink argument order
   relative to the draft this crate follows), and `SftpSession::limits` /
   `max_open_handles` / `effective_max_packet_len`.
4. `test: cover request, handle, and limit lifetimes`.

## Not carried here

- The NyaTerm snapshot repoints the `russh` dev-dependency to a sibling
  `vendor/russh` path and keeps a committed `Cargo.lock` (with a `!/Cargo.lock`
  ignore override). Both are vendor-layout concerns: this branch keeps
  upstream's `russh = "0.62.5"` dev-dependency and no lock file. A consumer that
  needs the patched russh should express that with a `[patch]` entry in its own
  workspace.

## Validation

```sh
cargo test --lib          # 16 passed
cargo check --all-targets
```

The 2026-09-22 merge to `c2776c64c2` conflicted in the client request,
file-I/O, runtime, and high-level session layers. The resolution adopts
upstream 3.0's `Request` future, creation-time deadlines, borrowed write
encoding, and pipelined reads/writes. It retains raw-byte path APIs, OpenSSH
symlink ordering, server-limit accessors, POSIX rename, explicit transport
failure wakeups, tracked detached close, release-on-all-outcomes handle
accounting, idempotent shutdown, and `TimedOut` I/O classification.


## Atomic replacement API (UI/UX migration)

Add `SftpSession::posix_rename_bytes`, gated on the advertised OpenSSH extension.
This lets NyaTerm replace a symlink without unlinking the existing path first.
Unsupported servers fail without mutation. Payload tests cover byte paths/order;
an unsupported-session regression checks failure without a protocol request.
Validation: Windows, `cargo test --lib`, `cargo fmt --all -- --check`.

## 2026-10-01 upstream merge

Merged upstream 3.0.1. Conflicts in the client runner, raw session and file
shutdown retain raw-byte paths, POSIX rename, request failure wakeups and tracked
detached close. Incoming packet limits are threaded through the configured
runner; handle accounting releases on every CLOSE outcome. Shutdown marks the
file closed when CLOSE is queued, preventing a duplicate CLOSE during drop.
Windows validation: `cargo test --lib` (18 passed), `cargo check --all-targets`,
`cargo clippy --all-targets -- -D warnings`, and `cargo fmt --all -- --check`
passed. New regressions cover oversized lengths waking requests without waiting
for payloads and cancellation while a CLOSE acknowledgement is pending.

## 2026-10-13 upstream rebase

Upstream `master` is fixed at `2ef937985fa965a3e1a8a83828ce7acab30719d6`.
Previous published NyaTerm head: `aba3096b600dbbecbe7172dd4dec946667346c6b`.
The previous branch is retained locally as `backup/nyaterm-20261013`.

The effective old-base-to-fork tree (including merge-only resolutions) was
reconstructed byte-for-byte as separate concern commits before rebasing.
Old upstream merge history was flattened; no functional net change was discarded
except the explicitly documented upstream replacements below. The concern
commits and subsequent compatibility fixes remain separate.

| Concern | Reconstructed commit on old base |
| --- | --- |
| raw byte paths | `a3dc5f658212b8aef8a2a6dec7acd46ed4184506` |
| request and handle lifetimes | `497dd90dbf8b5cada9e2dbfbc917826889a137af` |
| positional reads and server limits | `e863629fe7fd71267e52094bffef5bbb69c3f5a8` |
| atomic byte-path POSIX rename | `00139316f62fdc3d0300509dd037efbdcd6d1384` |
| fork validation | `930777ed61b6680b34bbae098b5bdda2d0df4a8c` |
| fork documentation | `3ebc67f83c9b039a2375cef04e89758bfba1f731` |

Replay commits before this documentation update:

- `ad57f50c27ace56b99bec2988cebb7f83b53abb9` feat(fork): preserve raw byte paths
- `a7d4278987fe0d0ec7749cddc4fa477ea031b418` feat(fork): preserve request and handle lifetimes
- `86a4482c48c7db8d6a3d2b53a2496772ca7583b5` feat(fork): preserve positional reads and server limits
- `b8b61950d1342d9f11779942f1cd1401cd5d335f` feat(fork): preserve atomic byte-path POSIX rename
- `d3f2b3aaf209b948acdfc96c6717cd7fe877e155` ci(fork): preserve fork validation
- `b54a2c0091eb4ce471356b904a181c7432967093` docs(fork): preserve fork documentation
- `46b9d73ff9e41a44f0b54707f1ee231e6e981417` fix(client): preserve handle release across Rust versions

Preserved byte-path request methods, non-UTF8 path handling, POSIX byte rename,
pending-request cancellation, handle cleanup, positioned reads and server limits.
The Rust 1.99 atomic API deprecation is handled with a checked compare-exchange
loop that retains older compiler support and the reference-count underflow warning.

Windows: 18 library tests passed; all-target check, strict all-target clippy and
`cargo fmt --all -- --check` passed. Request cleanup and handle-release regressions
run in the library suite.


Validation is on Windows; native macOS/Linux checks are delegated to the
branch workflow. Interactive GUI/file-drop and real-server authentication
checks were not performed by this update. Their outcomes must not be inferred
from scripted peers or compile checks.

## Bounded directory enumeration for NyaTerm PR #1251

Adds `SftpSession::read_dir_bytes_limited(path, max_entries, max_name_bytes)`.
It stops issuing READDIR at either budget and reports completeness only after
EOF. It retains at most the requested entries/name bytes plus one incoming
packet bounded by Config. It does not change the existing read_dir APIs.
A directory guard uses the existing tracked CLOSE machinery on cancellation
and errors. An owned OPENDIR response task closes a late handle even when the
caller has already cancelled; its wait remains subject to the request timeout.

Linux validation: `cargo test --lib` (23 passed),
`cargo clippy --all-targets -- -D warnings`, `cargo fmt --all -- --check`.
Regression peers cover entry/byte limits, EOF, cancellation during READDIR,
cancellation before OPENDIR replies, and directory errors. Existing tests
cover pending CLOSE cancellation and handle-count release. No real-server or
macOS/Windows interactive verification is claimed by this patch.

## Incremental directory browsing (2026-12-11)

Add an owned `DirectoryReader` / `open_dir_stream` API without changing complete
or limited listings. A bounded 1..=16 READDIR window overlaps network round trips;
request-order delivery drains all in-flight replies after EOF. Dropped cursors and
late OPENDIR replies close their handles. Callers retain cancellation, deadlines,
and compatibility policy (depth one).

Validation on Linux: `cargo test --lib` (46 passed), `cargo check --all-targets`.
The controlled peer tests cover a full window before any reply, reversed replies,
entries after EOF, raw filenames, incremental delivery, and cancelled handle ownership.

### Synthetic directory latency matrix

`cargo test --lib directory_latency_matrix -- --ignored --nocapture` on Linux,
debug build, 512 entries per NAME, depth 8; injected delay applies independently
to each READDIR reply. No real server or Windows UI is represented.

| Entries | RTT ms | Serial total ms | Pipeline first ms | Pipeline total ms | Serial / pipeline requests |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 0 | 2 | 2 | 2 | 2 / 9 |
| 100 | 50 | 104 | 54 | 106 | 2 / 9 |
| 100 | 100 | 205 | 102 | 204 | 2 / 9 |
| 10000 | 0 | 135 | 53 | 132 | 21 / 28 |
| 10000 | 50 | 1230 | 109 | 346 | 21 / 28 |
| 10000 | 100 | 2340 | 158 | 553 | 21 / 28 |
| 100000 | 0 | 1457 | 52 | 1249 | 197 / 204 |
| 100000 | 50 | 12395 | 103 | 2748 | 197 / 204 |
| 100000 | 100 | 22206 | 161 | 3302 | 197 / 204 |

At most one window of speculative EOF reads is expected. Small-directory total
latency is similar; incremental delivery still removes the wait for EOF.

## Acknowledge uploads without forcing durable flush (2026-12-11)

Add `File::drain_writes` to await all queued WRITE acknowledgements while keeping
the handle open, without issuing `fsync@openssh.com`. NyaTerm issue #1506 exposed
an upload failure path where the implicit fsync in `AsyncWrite::flush` exceeds
the response deadline on slow storage. The application can now acknowledge
writes before restoring attributes and validating its retry checkpoint without
requiring a durable flush for ordinary uploads. Existing `flush`, `sync_all`,
and `shutdown` behavior is unchanged.

The new API retains pending acknowledgements when cancelled, propagates WRITE
status failures and timeouts, and leaves remaining acknowledgements queued after
an error. Callers must retain the original failure: a later successful drain does
not make a timed-out write safe to retry.

Linux validation: `cargo test --lib` (49 passed, 1 ignored synthetic benchmark),
`cargo clippy --all-targets -- -D warnings`, `cargo check --no-default-features`,
and `cargo fmt --all -- --check`. Wire peers cover out-of-order acknowledgements,
cancellation and resumption, use of the still-open handle, no implicit fsync,
unchanged explicit flush behavior, failed writes, and lost acknowledgements.
Windows and real-server storage behavior were not exercised.

## Resolve account names over SFTP (2026-12-31)

For NyaTerm #1739, expose OpenSSH users-groups-by-id version 1 on SftpSession.
Restricted servers can resolve ownership without an SSH command channel.
The client preserves raw names and request order, checks nested lengths and
counts, and skips the request when the server does not advertise support.

Linux validation passed with cargo test --lib (51 passed, 1 ignored),
cargo check --no-default-features, cargo clippy --all-targets -- -D warnings
and cargo fmt --all -- --check. A local OpenSSH sftp-server smoke test
resolved UID and GID 0 over a socket pair.

## Retain bounded SFTP v3 directory listing text (2026-12-31)

For NyaTerm #1739, expose optional longname text on ordinary and streaming
directory entries so older servers can supply display hints. Omit empty values,
values over 1024 bytes, and all values on byte-budgeted directory reads.
Linux validation passed with cargo test --lib (52 passed, 1 ignored),
cargo check --no-default-features, cargo clippy --all-targets -- -D warnings
and cargo fmt --all -- --check.
