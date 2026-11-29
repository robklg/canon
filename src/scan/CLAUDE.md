# scan

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of scan. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Scan indexes the directory tree under a root. It observes the regular files, compares them with
the index, and records each transition: indexed, modified, moved, deleted. Every other command
reads the index. The user relies on the index when deleting files and retiring a root.

Scan realizes the user tasks G1, G2, G5, G6 and K1 of the user story map (`docs/MAP.md`).

Terms used on this page:

- **Target**: a path that the run scans: a root, a directory under a root, or a single regular
  file under a root. A run has one or more targets; with `--all` they are the roots that are not
  suspended.
- **Under the target**: at or below the target's path and not inside a ledger directory
  (`.canon-ledger/`), which holds Canon's receipts and is never indexed.
- **Printed labels**: the summary prints `new` for indexed, `updated` for modified and `missing`
  for deleted.

## Context of use (ISO 9241-11)

- First scan of a directory tree. Its content and condition are unknown, and the storage device
  may be faulty.
- Several roots scanned in succession.
- Unattended use: a network share with terabytes and more than a million files. The scan runs
  for hours.
- Abnormal termination: the computer sleeps, a cable disconnects, or the user stops the process.
  The user returns days later.
- Interactive use: one directory, during other work.
- Repeated scans in one session, after the user deleted or moved files.
- A scan of an archive root, after an apply placed files there.
- The last scan before the user erases the storage device.
- Concurrent use: a second scan or another command runs concurrently.

## Functional requirements

Every requirement in this table has priority Must have.

| Id | Requirement | Derived from |
|---|---|---|
| SCAN-1 | Scan shall accept as target a root, a directory under a root, or a single regular file under a root. | G1, G2 |
| SCAN-2 | Scan shall classify each regular file under the target as exactly one of indexed, modified, moved or unchanged. | G2-SG1 |
| SCAN-3 | Scan shall index regular files only. | G2-SG1 |
| SCAN-4 | Scan shall count symbolic links and special files in the summary. | G2-SG4 |
| SCAN-5 | Scan shall not follow a symbolic link that it finds under the target. | G2-MG2 |
| SCAN-6 | If a fault of one directory entry prevents scan from processing it, then scan shall skip the entry, report its path, count it by reason, and continue, in the walk and in hashing. | G2-2a |
| SCAN-7 | If the walk of a target is incomplete (a directory could not be listed, the mounted device changed during the walk, the storage at the path of the root is not the storage that the root was scanned on, or scan cannot otherwise tell which paths under the target hold a file), then scan shall record no deletion under that target and shall state this in the summary, naming the target. | G2-MG3, G2-2b |
| SCAN-8 | When scan observes a file at a path that has no source, and a source with the same inode number is verified absent from its own path on the storage it was last observed on, and size, modification time and partial hash match, scan shall classify that source as moved. | G2 step 3 |
| SCAN-9 | If a check of SCAN-8 fails, then scan shall classify the file as indexed and shall not change the path of the other source. | G2-3a |
| SCAN-10 | When a complete walk did not find a file at the path of a present source under the target, scan shall record the source as deleted. | G2-SG2 |
| SCAN-11 | When the user names a single file as the target and does not give `--missing`, scan shall record no deletion. | G2-MG3 |
| SCAN-12 | When scan records a deletion, scan shall record a decision, and shall write a receipt for the deletion in the root that contained the deleted source. | G2-SG2 |
| SCAN-13 | When the user runs scan with `--missing` on a path that does not exist, scan shall record every present source at or under that path as deleted, without access to the directory tree. | T4 |
| SCAN-14 | When the user runs scan without `--no-hash`, scan shall hash every present source under the target that has no content hash, and shall report the number of sources that remain unhashed. | G2-SG3 |
| SCAN-15 | When the user runs scan with `--verify`, scan shall hash every file under the target, shall report the path of each file whose content hash changed while its modification time did not, and shall count these files in the summary. If scan finds such a file, then scan shall exit with a non-zero status. | K1 |
| SCAN-16 | If a target is on a suspended root, then scan shall refuse the run, record nothing, and print how to unsuspend the root. | G2-1a |
| SCAN-17 | Scan shall not change the exclusion of a source or of an object. | Exclusion: only `exclude clear` restores |
| SCAN-18 | Scan shall run non-interactively: it shall not prompt. | Context of use: unattended use |
| SCAN-19 | When scan has processed every target, scan shall print one summary with a count for each classification and each skip reason (SCAN-4, SCAN-6, SCAN-22), and shall store the same summary in the decision with the status `completed`. | G2-SG4 |
| SCAN-20 | If an error stops scan after it recorded the decision and before it stored the summary, then scan shall set the decision status to `interrupted` and shall store the error as the summary. | G2-*a |
| SCAN-21 | When the user runs scan with `--candidates`, scan shall list directories under the given path that are under no root and contain no root, so that each such directory that holds files is listed or is under a listed directory, and shall change neither the index nor the file system. | G6 |
| SCAN-22 | If a target cannot be read and `--missing` is not given, then scan shall skip it, report its path, count it in the summary, and leave it out of the scope of the decision. | G2-MG2, K1; actor Storage |
| SCAN-23 | When the user runs scan with `--add` and `--role` on a directory that is under no root and contains no root, scan shall create a root with that role there and scan it. On any other path given with `--add`, scan shall refuse the run. | G1, G5 |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion | Refined by |
|---|---|---|---|---|
| SCAN-Q1 | Functional suitability – Functional correctness | Invariant: the index shall contain only what a scan observed or, with `--missing`, what the user stated. | No source changes its standing in a run unless the run found the file, a complete walk did not find it (SCAN-10), or the user gave `--missing` (SCAN-13). | SCAN-6, SCAN-7, SCAN-10, SCAN-11, SCAN-13 |
| SCAN-Q2 | Reliability – Fault tolerance | Fault isolation: a fault while scan processes one directory entry shall not affect the processing of any other entry. | With n faulty entries in a tree, every other entry that the walk can reach is classified and the skip count is n. | SCAN-6 |
| SCAN-Q3 | Reliability – Recoverability | When scan terminates abnormally, the index shall be consistent and committed work shall be durable. Hashing shall be resumable. | After a kill at any point, the next scan completes without manual repair and hashes no source that already has a content hash. | — |
| SCAN-Q4 | Isolation (ACID). ISO/IEC 25010 has no sub-characteristic for it. | While two or more Canon processes run concurrently, including two scans of one root, each index update shall be atomic and isolated. | The index after two concurrent scans of one root equals, apart from timestamps, the index after the same two scans run one after the other, in one of the two orders. | — |
| SCAN-Q5 | Performance efficiency – Resource utilization | Incremental scan: scan shall compute the content hash of a file only when change detection reports a change, when the source has no content hash, or when `--verify` is given. | A rescan of an unchanged tree computes 0 content hashes. | SCAN-14, SCAN-15 |
| SCAN-Q6 | Auditability. Not an ISO/IEC 25010 name; the nearest is Security – Non-repudiation. | Each run shall record its status, its counts when it completes, and a receipt for each deletion. | Every deletion that a run records is listed in exactly one receipt of that run. | SCAN-12, SCAN-19, SCAN-20 |

## Constraints

| Id | Constraint | Derived from |
|---|---|---|
| SCAN-C1 | Frame condition: scan shall not create, change or delete anything in a root, except receipt files in its ledger directory (`.canon-ledger/`). | G2-MG1 |

## Future requirements

These requirements are not in force. The design shall not preclude them.

| Requirement | Priority (MoSCoW) | Source |
|---|---|---|
| The walk shall be resumable: after abnormal termination, the next scan skips the subtrees that were walked completely. | Should have | The product owner |
| An incremental walk: scan reads the modification time of each known directory and lists only the directories that changed. | Could have | The product owner |
| Bounded memory on a root with millions of sources. | Not set | Proposed, not confirmed |

## Known limitations (accepted risks)

- Change detection does not read the whole content of a file. A modification that it does not
  show is detected only with `--verify`.
- A file that is modified and moved between two scans is classified as indexed plus deleted.
- Paths are compared case-sensitively.
- A directory tree that is already a root, mounted at a different path and added again, becomes
  a second root. That is the user's choice.
- Deliberate misuse is out of scope. Only reasonably foreseeable misuse is guarded against.
- An excluded source that is deleted and observed again stays excluded, and its `decision_id`
  references the scan decision.

## Interfaces

- Command: `canon scan`.
- Scan depends on `core` only. No other component depends on scan.

## Architecture decisions

| Id | Decision | Rationale |
|---|---|---|
| D1 | Three stages per file: observe, reconcile (a pure function), persist. | Classification is testable without file I/O and without a database. |
| D2 | One short write transaction per directory entry or per batch of unchanged entries. No transaction over the whole run. | Abnormal termination loses only uncommitted entries. Lock contention between concurrent scans stays low. |
| D3 | File I/O is performed outside any transaction. | The write lock is never held across file I/O on slow storage. |
| D4 | A deletion is inferred by set difference (present sources minus observed paths) over a complete walk, never per file. | A read error is not evidence of a deletion. |
| D5 | A move passes three checks: the old path is verified absent on the same device; size, modification time and partial hash match; the candidate is validated again inside the write transaction, which closes the time-of-check to time-of-use window. | A false positive attaches the decision history of one source to a different file and cannot be detected later. A false negative is classified as indexed plus deleted and can be linked again through the receipts. Rule: the Physical-Identity Law. |
| D6 | An inode number is a hint for candidate selection, never an identity. A device id is evidence that the volume is mounted. | Neither is stable across remounts. |
| D7 | A single-file scan uses the same classification functions as the walk. | A named file gets the same classification as in a walk. |
| D8 | Input validation precedes the decision record (fail-fast). | A decision exists only for a run that passed validation. |

## Open design decisions

- How scan establishes that the storage at the path of a root is the storage that the root was
  scanned on, given that a device id can change when the same storage is mounted again, and
  whether the check is a setting per root. SCAN-7 and SCAN-10 stay in force.
- Where the receipt of a deletion goes when the root's directory does not exist or cannot be
  written. SCAN-12 and SCAN-C1 stay in force.
- What scan does when `--missing` names a path that exists. SCAN-10 and SCAN-13 stay in force.
- Whether scan exits with a non-zero status when it skipped a target (SCAN-22) or when
  `--verify` could not read a file (SCAN-6). SCAN-6, SCAN-15 and SCAN-22 stay in force.
- What scan does when the database fails on the write for one entry: end the run, or skip the
  entry and continue. SCAN-6 and SCAN-20 stay in force.
- Whether a deletion and its receipt must survive a kill of the run together. SCAN-12 and
  SCAN-Q6 stay in force.
