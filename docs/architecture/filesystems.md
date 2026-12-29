# Filesystem support and coverage

Use a local filesystem for a live **elmdb** database. Hardwood needs coherent shared mappings,
interprocess locks and reliable synchronization of file writes. Publication also needs same-filesystem
renames and directory synchronization. See the [storage contract](seam.md) and
[Moving data](api-decisions.md#moving-data) for on-disk compatibility.

## Supported operating envelope

Network shares (including NFS and SMB), cloud-synchronized directories and removable media are outside the
tested envelope for a live database. To store a backup elsewhere, publish and verify it on local storage,
transfer the closed artifact, then restore and check it locally before switching the application.

### Read-only mounts

Open an existing database with `read_only: true` in Rust or `readOnly: true` in JavaScript. Hardwood opens the
data and journal without creating writable session files. This permits point reads, queries, statistics and
integrity checks on a read-only mount. A backup or dump still needs a separate writable destination.
Mutations on the handle fail with `READ_ONLY`.

On a live database, a read scope pins one snapshot. Ears uses native cross-process notifications for
writable handles. For read-only handles, `openEngine` uses directory notifications plus a periodic poll.
Catch-up refreshes the snapshot for subsequent reads and leaves active scopes pinned.

### Crash durability and automatic recovery

A successful commit makes changes visible. To wait for durability in JavaScript, pass the transaction's
`receipt.seq ?? receipt.readSeq` to `engine.admin.waitDurable` and check for the `durable` outcome.
Treat `lost` as a recovery event. Ask about the specific sequence because sequence numbers can span
recovery epochs. See [the receipt and durability contract](api-decisions.md).

On reopen, Hardwood recovers the valid journal prefix. Check `engine.admin.openReport.restored` for a
reported recovery. An unreadable header or a journal from a different database can prevent opening.
See [recovery coverage](testing.md#power-loss-read-only-mounts-and-negative-controls).

## Publishing and verifying a copy

Keep the source, staging space and final destination distinct. Give one publisher exclusive use of each
destination. The [publication code](../../crates/elmdb/src/fs_publish.rs) stages output on the destination
filesystem. After a publication error, check the final path before retrying. A directory sync can fail
after a successful rename. On Windows, [directory sync](../../crates/elmdb-storage/src/vfs.rs) tolerates
specific access and unsupported-operation errors, which limits the durability guarantee for directory entries.

### Hardwood backup

`elmdb backup SOURCE TARGET` copies live trees from one snapshot into a new Hardwood database, waits for the
backup commit to become durable and writes the `.elmdb-backup` marker. It starts a fresh change-feed history.
Copy the whole resulting directory when transferring it. The [backup implementation](../../crates/elmdb-hardwood/src/replace.rs)
and [marker lease](../../crates/elmdb-hardwood/src/backup.rs) govern this operation.

- Use an absent or empty target for a new backup. The CLI also permits replacement of a marked backup.
  The Rust API distinguishes `BackupInto::New` and `BackupInto::Backups`. Close readers of the old backup
  before replacement. Avoid the reserved `.elmdb-run-` prefix for target names.
- Opening a backup for writing makes it a database of its own. It is no longer a marked backup then, so
  a later run refuses to replace it.
- Each run creates a private sibling directory named `.elmdb-run-<random>`. Its locked ownership
  record identifies the run and the exact destination name. The copy is staged inside this directory.
- When replacing a backup, elmdb exchanges directories atomically where supported. The fallback moves
  the prior copy aside, then moves the new copy into place. The target can briefly be absent.
- If interrupted, preserve the run directory. A retry for the same destination can recover a displaced,
  marked backup into a missing or empty target before copying again. A populated target alone does not
  prove publication succeeded. Cleanup waits for successful publication and skips runs with active locks
  or ambiguous ownership. Avoid deleting leftover directories based on a name prefix.
- A dump and a load have a run directory of the same kind. If one is killed, its directory stays until the
  next backup, dump or load to the same destination succeeds.
- A backup and a load need file locks at the destination, as every database does. A dump goes on without them.
  If it is killed on such a filesystem, remove its run directory by hand.

### Portable dump and load

`elmdb dump SOURCE FILE` writes version 1 JSON from a pinned snapshot to a file in a run directory beside
the target and syncs it before publication. Choose a new filename. `persist_noclobber` uses a no-overwrite
move or a hard link. If the filesystem supports neither operation, publication fails without copying into
the final name.

`elmdb load FILE TARGET` accepts a version 1 dump, and no other version, and an absent or empty target
directory. The [loader](../../crates/elmdb/src/dump.rs) builds the database in a run directory, restores
primary data and rebuilds derived indexes before moving the finished directory into place. On Windows,
preparation can briefly remove an existing empty target. A nonempty target is refused.

Allow space on the destination volume for the staged database and its indexes. The loader also needs
writable space in the system temporary directory for entities, relations and embeddings used in multiple
passes. These temporary files can grow with the input. Streaming and batched restoration still require
memory for the largest records, batches, schema, counters, cursor metadata and index rebuilds.

Run `elmdb check TARGET` on the backup or loaded database. Compare expected counts and representative
application reads with the source snapshot. An index check alone cannot tell whether a transfer included
every intended record.

## What the tests establish

| Configuration | Evidence | Limit |
|---|---|---|
| Linux glibc and musl, x64 and arm64 | Rust and Node suites on runner or container storage. Linux x64 also runs Ears, concurrency models and heap checks. | Exact filesystem and mount options vary by runner. |
| macOS arm64 and x64 | Rust and Node suites include child-process termination, reopen and publication. Ears runs on arm64. | No general guarantee for every APFS volume or external disk. |
| Windows x64 | Rust, Node and Ears suites include open-backup protection, publication and process cleanup. | Directory flush support varies by filesystem. |
| Linux read-only bind mount | [Mount test](../../crates/elmdb/tests/read_only_mount.rs) verifies unchanged entries, successful read and check, refused mutation and refused writable open. | One Linux mount configuration. |
| Publication and retry | [Publication tests](../../crates/elmdb/src/fs_publish.rs) exercise fallback renames, interrupted runs and complete-file publication. [Backup tests](../../crates/elmdb/tests/backup_fidelity.rs) cover readers in another process. | Injected failures and reconstructed directory states. |
| Linux LazyFS | [Power-loss tests](../../crates/elmdb/tests/power_loss.rs) drop unsynced writes after flush and durability barriers and tear writes to a Hardwood journal segment. | One FUSE fault model. Physical device caches and macOS or Windows power cuts remain untested. |

Process termination tests cover cleanup and recovery under a running OS. They leave kernel caches intact.
See [testing](testing.md) for CI jobs, negative controls and the distinction between simulated and real storage.

## Adding a supported configuration

Record the OS, kernel, filesystem, mount options, architecture, storage and cache assumptions, and elmdb
revision. Exercise concurrent readers and writers, interprocess locking, sync failures, publication
collisions, backup replacement, dump/load round trips and bounded crash/reopen tests. Include disconnect
and failover scenarios where relevant. Record live-database, publication and restore evidence separately.
