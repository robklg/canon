# archive

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of archive. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Archive brings content into the archive in two steps. `cluster generate` selects sources and
writes a manifest (register: Manifest) with its lock. The user edits the manifest: its pattern
gives each file its place in the archive. `apply` copies or moves the files to those places,
registers them in the index, and records what it did as a decision with a receipt. `cluster
refresh` selects again from what the manifest records. `cluster status` reports the state of a
manifest and its next step.

`cluster generate` and `cluster refresh` record a decision and write no receipt, because they
give no source a fate. `cluster status` records nothing.

The user relies on archive three times. `apply` writes into the archive and, in a moving
transfer mode, removes files from the source storage, so a wrong step can lose a file. A
destination cannot be taken back after a move. And the user dismisses or deletes a location, or
retires a root, on the record that its content is archived.

Archive realizes the user tasks R1, R2 and R6 of the user story map (`product/MAP.md`). It
serves A5, whose use case is in the specification of `expr`, and R3 with the flow requirement
X3, whose use case is in the specification of `exclude`.

Terms used on this page:

- **Lock**: the file beside a manifest that holds the selection as `cluster generate` or
  `cluster refresh` settled it. The manifest is the intent that the user edits. The lock is the
  settled result (ARCHIVE-D1).
- **Recorded query, recorded time zone, recorded acknowledgements**: what the manifest holds
  in `meta.query`, `meta.zone` and `options.allow`. The manifest holds the recorded scope in
  `meta.scope`.
- **Confirmed path**: a path of the recorded scope that scope resolution confirmed (CORE-7).
- **Acknowledgement**: a value given with `--allow` (CANON-20).
- **Destination**: the path at which `apply` places the file of a lock entry: the path that the
  pattern gives the entry, below the destination directory.
- **Origin**: the file of a lock entry at the path of its source.
- **Transfer mode**: copy, rename (`--rename`) or move (`--move`). Copy is the default. Copy
  leaves the origin in place. Rename and move are the moving transfer modes: they remove the
  origin.
- **Stale**: a lock entry is stale where its source or its origin is no longer what the lock
  records (ARCHIVE-25).
- **Duplicates**: two or more selected sources that are not empty and have the same content.
- **Placed**: a lock entry is placed where the file of the entry is at its destination on disk.
- **Registered**: a lock entry is registered where a file of the size of the entry is at its
  destination, and the index holds a present source there with the object of the entry.
- **Pending**: a lock entry is pending where it has a destination, is not registered, no file
  is at its destination, and its origin is in place.
- **Resume**: a run of `apply --resume`.

The terms lock entry and destination directory are used as the specification of `expr` defines
them. The terms recorded scope and archive copy are used as the specification of `core` defines
them.

## Context of use (ISO 9241-11)

- A selection of thousands of sources from several roots, with different directory structures.
- The user edits the manifest between its generation and the apply. Days or weeks pass, and
  files at the origins change in that time.
- A manifest is generated on one machine and refreshed or applied on another, in another time
  zone, by another version of Canon.
- The destination or the origins are on a network share, where each file costs a round trip.
- Abnormal termination: the user stops the run, the computer sleeps, a cable disconnects, or
  the process is killed. The user returns later and resumes.
- A moving transfer mode to another storage device: the origin is removed after the copy.
- The selection holds duplicates, empty files, sources without a content hash, excluded sources
  and content that is already in the archive.
- A root of the recorded scope, the root of a lock entry or the destination archive root is
  suspended after the manifest was generated.
- A path of the recorded scope is retyped in another Unicode normalization form, refers to a
  directory that was moved, or lies under a root that was removed.
- The user runs `cluster generate` with no path, from a directory that is not scanned yet.
- The storage of a source root is detached. `cluster generate`, `cluster refresh` and `cluster
  status` work from the index. `apply` needs the storage of the origins and of the destination.
- Two machines, each with its own index, apply into one archive root.
- The user archives the last unresolved content of a location and then discards the location.
- Another Canon process runs concurrently.

## Use case R1: archive a selection

**Primary actor**: the user. **Supporting actor**: Storage.

**Stakeholders and interests**:

- The user wants the content in its canonical home, each file at the place that the manifest
  gives it. A file that `apply` replaces, or an origin that it removes without a complete copy,
  is a lost file. After a move the user cannot take a destination back.
- The user who returns to a location wants the decision, its reason and the files that it
  transferred (O3). The user who retires a root relies on the record that its content is
  archived (L1, L2).

**Preconditions**: the sources are scanned and hashed (G1, G2). An archive root exists (G5).
For the apply, the storage of the origins and of the destination is attached.

**Minimal guarantee**:

- MG1: `apply` replaces no file (ARCHIVE-27, ARCHIVE-Q1).
- MG2: `apply` removes an origin only in a moving transfer mode, and only after the entry is
  placed (CORE-36, CORE-Q1).
- MG3: a check that fails before the transfer leaves every file where it was (ARCHIVE-21).
- MG4: `apply` transfers only entries of the lock, and only files that are what the lock
  records (ARCHIVE-10, ARCHIVE-25).
- MG5: the decision states how the run ended (CANON-12), and the receipt lists only entries
  that the run placed and registered, or verified and registered (ARCHIVE-33). A run that did
  not finish can be resumed (R2).

**Success guarantee**:

- SG1: each lock entry is placed and registered.
- SG2: each placed file is a present source on the archive root, registered without a scan and
  not excluded (ARCHIVE-31).
- SG3: a decision records the command, the scope that the lock holds, the time zone, the reason
  and the summary. A receipt in the destination archive root lists each file (CANON-9,
  CANON-10). The index of past transfers holds the rows of the run (CORE-31).
- SG4: after a copy, each origin is in place and its source keeps its decision reference
  (CANON-13). After a rename or a move, no origin remains.

**Trigger**: a selection is ready to archive, after a survey (O1) or an assembly (A1, A2).

**Main success scenario**:

1. The user runs `canon cluster generate [<path>…] --where <filter> --dest <directory>`.
2. Canon resolves the scope, type checks the filters, and checks that the destination is at or
   under an archive root.
3. Canon selects the sources (ARCHIVE-1) and checks the selection for duplicates.
4. Canon writes the lock and the manifest, and records a decision. It prints the number of
   sources, the number per root, the number that have no archive copy, the lines that the
   filter requires (EXPR-23, EXPR-24) and the recorded time zone.
5. Canon opens the manifest in the editor of the user. The user sets the pattern and the
   destination directory, and writes notes (A5).
6. The user runs `canon apply <manifest>`.
7. Canon reads the manifest and the lock. It checks the format, that the lock is the one that
   the manifest records, that the root of no entry is suspended, and that the destination
   archive root is not suspended.
8. Canon computes the destination of every entry and checks every entry, every origin and
   every destination (ARCHIVE-24 to ARCHIVE-29).
9. Canon shows the transfer mode and the number of files, and asks for confirmation.
10. The user confirms.
11. Canon records the decision with the status `started`. It transfers each file and registers
    it.
12. Canon writes the receipt and the rows of the index of past transfers, sets the terminal
    status, and prints the summary.

**Extensions**:

- 1a. The user gives no path: the scope is the working directory where it is under a root, and
  all roots otherwise (CANON-1). A working directory with no known sources is not refused
  (CORE-5).
- 1b. The user gives `--allow archived`: step 3 keeps sources on archive roots and sources
  whose content has an archive copy.
- 1c. The user gives `--show-archived`: Canon lists the sources that step 3 left out as
  already archived.
- 1d. The user gives `-o <file>` or `-O`: Canon writes the manifest to that file, or at the
  destination.
- 1e. The user gives `--no-edit`: Canon skips step 5.
- 2a. A given path is under no root: Canon refuses (CANON-2).
- 2b. A given path has no known sources: where another given path has known sources, Canon
  leaves the path out, states it (CANON-4) and proceeds. Otherwise Canon refuses (CANON-3).
- 2c. A given path is on a suspended root: where other given paths remain, Canon leaves the
  path out, states it (CANON-4) and proceeds. Otherwise Canon refuses (register: Suspension).
- 2d. Canon cannot interpret a filter: Canon refuses and states the value (CANON-26).
- 2e. The destination is not at or under an archive root: Canon refuses (ARCHIVE-4).
- 2f. The destination is on a suspended archive root: Canon refuses, and says which root is
  suspended and how to unsuspend it (ARCHIVE-46).
- 2g. The time zone of the machine has no name that Canon can record: Canon refuses
  (ARCHIVE-13).
- 2h. A manifest exists at the path of the output and `--force` is not given: Canon refuses
  (ARCHIVE-5).
- 3a. Sources of the scope have no content hash: Canon states the number of sources that it
  left out for that reason (CANON-Q4).
- 3b. The selection holds empty files: Canon does not leave them out as already archived and
  does not count them as duplicates (CANON-23). They are lock entries like any other.
- 3c. The selection holds duplicates: Canon refuses and writes nothing (ARCHIVE-2). The user
  runs `canon exclude duplicates` (R3, X3) and generates again, or gives `--allow duplicates`.
- 5a. The user changes the query, the scope, the time zone or the acknowledgements: the change
  takes effect when the user runs `canon cluster refresh <manifest>` (ARCHIVE-10). The refresh
  resolves the recorded scope (ARCHIVE-15), type checks the recorded query, selects (ARCHIVE-1,
  ARCHIVE-2), writes the lock and the manifest, records a decision and prints the summary. It
  keeps the notes, `[options]` and `[output]` (ARCHIVE-11).
- 5b. The refresh cannot use what the manifest records: Canon refuses, changes neither file,
  and states each cause. A path of the recorded scope is on a suspended root (ARCHIVE-17). No
  path of the recorded scope is confirmed, and at least one path has no known sources
  (ARCHIVE-16). Canon cannot interpret the recorded time zone or the recorded query
  (ARCHIVE-19). The manifest records no time zone, and the time zone of the machine has no
  name that Canon can record (ARCHIVE-13).
- 5c. The refresh selects no source: Canon removes the lock and records in the manifest that
  the selection is empty (ARCHIVE-20).
- 5d. Every path of the recorded scope is under no root: Canon states each path (ARCHIVE-15)
  and selects nothing (CORE-8), and 5c follows. The user corrects the scope with `canon cluster
  refresh --edit <manifest>`.
- 6a. The user gives `--dry-run`: Canon makes steps 7 and 8 without reading the content of the
  origins, shows what a run would do, and records nothing. A file that changed since the last
  scan is not detected.
- 6b. The user gives `--rename` or `--move`: step 9 also states that the origins will be
  removed, and the number of files per source root (ARCHIVE-30).
- 6c. The user gives `--root`: steps 7 to 12 cover only the entries on the given roots.
- 6d. The user gives `--reason`: the decision records it. Otherwise the notes of the manifest
  are the reason (ARCHIVE-32).
- 6e. The user gives `--yes`: Canon skips step 9 and no check (CANON-18).
- 7a. The manifest has a format of a later version of Canon, or records its scope as one text
  instead of a list: Canon refuses (ARCHIVE-12).
- 7b. The lock is absent: Canon refuses and refers to `cluster status`. The lock is there and
  cannot be read: Canon reports the error (ARCHIVE-22).
- 7c. The lock is not the one that the manifest records, has an earlier format, or records no
  time zone that Canon can interpret: Canon refuses and refers to `cluster refresh`
  (ARCHIVE-9, ARCHIVE-14).
- 7d. The root of an entry or the destination archive root is suspended: Canon refuses, says
  which root is suspended and how to unsuspend it, and records nothing (ARCHIVE-23).
- 7e. The destination directory does not lie inside the archive root (CORE-10), or the root of
  the destination is no archive root: Canon refuses.
- 8a. Canon cannot interpret the pattern, or an entry has no destination: Canon refuses and
  states every cause with the number of entries and the remedy (EXPR-20, ARCHIVE-29).
- 8b. The source of an entry is excluded or has no content hash: Canon refuses (ARCHIVE-24).
- 8c. An entry is stale, or an origin is missing or cannot be read: Canon refuses, lists the
  entries and states the remedy (ARCHIVE-25, ARCHIVE-26).
- 8d. A destination is occupied, two entries have the same destination, a file stands where a
  directory is needed, or the destination cannot be written: Canon refuses (ARCHIVE-27).
- 8e. The content of an entry has an archive copy, and the matching acknowledgement is not
  given: Canon refuses (ARCHIVE-28).
- 10a. The user declines, or interrupts at the question: Canon transfers nothing and records
  nothing (CORE-23).
- 11a. Canon finds an entry stale when it reads the origin, before the first transfer: Canon
  refuses, transfers nothing and sets the status `refused` (CORE-25).
- 11b. Canon finds an entry stale after it transferred a file: Canon skips the entry,
  continues, and states the skipped entries with `canon apply --resume` (ARCHIVE-34).
- 11c. The user interrupts the run: Canon finishes the file in transfer, stops, writes the
  receipt for the entries that it placed and registered, and sets the status `interrupted`
  (ARCHIVE-35). The user resumes (R2).
- 11d. The process is killed, or the user interrupts a second time: the decision keeps the
  status `started`, and the run writes no receipt (CANON-12). The user resumes (R2).
- 11e. A move to another storage device cannot verify its copy: Canon removes the copy and
  leaves the origin in place (CORE-37).
- 11f. Canon placed a file and cannot register it: Canon states where the file is and that a
  resume registers it (ARCHIVE-31).
- 12a. The recording mode is `Records`, or `--no-receipt` is given: Canon writes no receipt,
  and the decision records why (CANON-11, CANON-17). The rows of the index of past transfers
  are written (CORE-31).

## Use case R2: resume an apply that terminated abnormally

**Primary actor**: the user. **Supporting actor**: Storage.

**Stakeholders and interests**:

- The user wants the apply completed without manual repair: no file transferred twice, none
  replaced, and no entry placed without being registered.
- The user who later reads the record wants every archived file in a receipt (CANON-Q1), also
  the files that a run placed before it was killed.

**Preconditions**: an apply of the manifest ended before every entry was placed and registered.
The manifest and the lock are the ones of that apply.

**Minimal guarantee**:

- MG1: the minimal guarantee of R1 holds.
- MG2: Canon registers a file that it finds at a destination only where the content of the file
  is the content that the lock records for the entry (ARCHIVE-37).
- MG3: where a destination holds a file that is not the file of its entry, Canon refuses before
  it transfers anything (ARCHIVE-38).

**Success guarantee**:

- SG1: every lock entry is placed and registered.
- SG2: every entry that the resume placed and registered, or verified and registered, is
  listed in its receipt (ARCHIVE-33, ARCHIVE-39). Under the recording mode `Full` and without
  `--no-receipt`, every file that a run placed is listed in a receipt that is linked to a
  decision, also where that run was killed (ARCHIVE-Q2).
- SG3: the decision of the resume records what the resume did. The decision of a run that was
  killed keeps the status `started`, so that the run can be found (CANON-Q2).

**Trigger**: an apply was interrupted or killed, or ended with the status `partial`, and the
user runs `canon apply <manifest> --resume`.

**Main success scenario**:

1. The user runs `canon apply <manifest> --resume`, with the transfer mode of the first run.
2. Canon makes the checks of R1 step 7 and computes the destination of every entry.
3. Canon examines each destination (ARCHIVE-37): the entry is registered, a file is there and
   the entry is not registered, or no file is there.
4. Canon compares the content of each file of an entry that is not registered with the content
   hash that the lock holds. The content is the same.
5. Canon checks the entries that it is about to transfer as in R1 step 8.
6. Canon shows the summary and asks for confirmation, and the user confirms.
7. Canon records the decision, registers the files that step 4 verified, and transfers the
   entries that have no file at their destination.
8. Canon writes the receipt, which lists the entries that this run placed and registered, or
   verified and registered. It writes the rows of the index of past transfers and sets the
   terminal status.

**Extensions**:

- 1a. The user gives `--dry-run`: Canon shows what the resume would do and records nothing.
- 1b. Canon printed the command that continues the run: the command holds the transfer mode of
  that run (ARCHIVE-36).
- 3a. A file at a destination has not the size of its entry: Canon refuses before any
  transfer (ARCHIVE-38). The user examines the file.
- 4a. The content of a file differs from the content hash that the lock holds, or the lock
  holds no content hash for the entry: Canon refuses before any transfer (ARCHIVE-38).
- 5a. The content of an entry that Canon is about to transfer has an archive copy: Canon
  refuses as in R1-8e. Canon does not make this check for an entry that is registered
  (ARCHIVE-40).
- 7a. The user interrupts before the first transfer: Canon transfers nothing, registers
  nothing, and writes no receipt (ARCHIVE-35). The next resume verifies the same files again.
- 7b. The run ends again before every entry is placed and registered: the user resumes again.

## Use case R6: verify that a manifest omitted nothing

**Primary actor**: the user.

**Stakeholders and interests**:

- The user archived the last unresolved content of a location and wants to know that nothing
  is left behind, before the user excludes or deletes the location (T2, T4) or retires the
  root (L1, L2). An entry that is counted as registered while its file is not there, or a
  source of the location that the manifest left out without notice, can cost a file.

**Preconditions**: a manifest was generated with the location as its scope, and applied (R1).

**Minimal guarantee**:

- MG1: `cluster status` changes no file (ARCHIVE-C1).
- MG2: Canon counts an entry as registered only by the rule that a resume uses (ARCHIVE-37).
- MG3: Canon assigns each entry to exactly one class (ARCHIVE-41).
- MG4: Canon states no command as the next step that would be refused for a cause that
  `cluster status` examines (ARCHIVE-43).

**Success guarantee**:

- SG1: the user has the number of entries in each class (ARCHIVE-41), and each entry that
  needs attention with its cause.
- SG2: the user has the next step, or for each cause that stops it the remedy (ARCHIVE-44).

**Trigger**: the user applied a manifest for the residual of a location and runs `canon
cluster status <manifest>`.

**Main success scenario**:

1. The user runs `canon cluster status <manifest>`.
2. Canon reads the manifest and the lock, and checks that the lock is the one that the
   manifest records.
3. Canon resolves the recorded scope. It states each path that is not confirmed, and each
   suspended root that an apply or a refresh would meet.
4. Canon computes the destination of each entry in the time zone of the lock (A5), and assigns
   each entry to one class.
5. Canon prints the manifest, the destination, the pattern, the number of entries, the time
   zone, the entries that need attention with their cause, and the number of entries in each
   class.
6. Every entry is registered. Canon states no next step.
7. The user scans the location (G2) and reads the summary of the scan.
8. The user excludes or deletes the location, or retires the root.

**Extensions**:

- 2a. The lock is absent: Canon states which of two cases holds, the lock is lost or the last
  refresh selected nothing, and the step for that case (ARCHIVE-44). The lock is there and
  cannot be read: Canon reports the error.
- 2b. The lock is not the one that the manifest records, or has an earlier format: Canon
  states it, and states `cluster refresh` where a refresh would run (ARCHIVE-43).
- 2c. The lock records no time zone that Canon can interpret: Canon computes no destination
  and states no count (ARCHIVE-14).
- 3a. The recorded time zone differs from the time zone of the lock: Canon states it and
  states `cluster refresh`. This stops no apply (ARCHIVE-13).
- 3b. No path of the recorded scope is confirmed: Canon states the paths (ARCHIVE-42). Where
  this stops the next step, Canon states that the user scans the paths or edits the scope
  (ARCHIVE-44).
- 4a. Canon cannot interpret the pattern, or the destination directory does not lie inside the
  archive root: Canon states it with its remedy, and does not state `canon apply` as the next step.
- 4b. Entries have no destination: Canon states each cause with the number of entries
  (EXPR-20) and the remedy by cause (ARCHIVE-29).
- 4c. A file of the size of the entry is at a destination and the index does not record it
  there: Canon marks the entry `NOT CONFIRMED` and states `canon apply --resume`, where an
  apply would run.
- 4d. A file of another size is at a destination: Canon states it.
- 4e. An entry is in the class of a missing origin: Canon states it, and the remedy by
  whether a refresh would run (ARCHIVE-44).
- 6a. Entries are pending and nothing stops an apply: Canon states `canon apply` as the next
  step.
- 6b. A suspended root stops the apply or the refresh: Canon states for each such root which
  command would be rejected and how to unsuspend the root, and states no step that the root
  stops (ARCHIVE-43, ARCHIVE-44).
- 7a. The location holds empty directories: `apply` does not transfer them (the first known
  limitation).

## Functional requirements

Every requirement in these tables has priority Must have.

### Selection and generation

| Id | Requirement | Derived from |
|---|---|---|
| ARCHIVE-1 | `cluster generate` and `cluster refresh` shall select the sources at or under the scope that match the filters and that are present, not excluded, on a root that is not suspended, and whose content Canon identified by its hash. They shall leave out a source on an archive root and a source whose content has an archive copy. Where the acknowledgement `archived` is given, they shall keep both. When `--show-archived` is given, `cluster generate` shall list the sources that it left out as already archived. | R1, R6; EXPR-26; the user documentation; register: Exclusion, Suspension. Prevents content from being archived a second time, and dismissed content from entering the archive. Prevents a lock entry without a content hash: `apply` could not compare the content of such an entry with the archive or with a file at its destination. |
| ARCHIVE-2 | If the selection holds duplicates and the acknowledgement `duplicates` is not given, then `cluster generate` and `cluster refresh` shall refuse and shall write neither a manifest nor a lock. | R3, X3; the user documentation. Prevents two copies of one content from entering the archive without the user knowing it. |
| ARCHIVE-3 | `cluster generate` shall record the acknowledgements that it was given in the manifest. `cluster refresh` shall use the recorded acknowledgements and shall accept no `--allow`. `apply` shall take from the recorded acknowledgements only `duplicates`. `apply` shall take every other acknowledgement from its own `--allow`. | CANON-20: an acknowledgement applies to the invocation that needs it. A refresh selects again and needs what the generation was given. `apply` selects nothing, and `duplicates` concerns the content that it is about to transfer, so that acknowledgement travels with the content. Prevents the acknowledgement `archived`, which concerns which sources a selection keeps, from permitting the transfer of content that has an archive copy (ARCHIVE-28). |
| ARCHIVE-4 | If the directory given with `--dest` is not at or under an archive root, then `cluster generate` shall refuse. | R1; the user documentation. Prevents a manifest that no apply can carry out, and content that is recorded as archived at a place outside the archive. |
| ARCHIVE-46 | If the directory given with `--dest` is on a suspended archive root, then `cluster generate` shall refuse, and shall say which root is suspended and how to unsuspend it. | Register: Suspension ("Any other act that is given a place on a suspended root is rejected, and the message says which root is suspended and how to unsuspend it"); L4; the user documentation. The destination is a place that the user gives. With `-O` the command would write the manifest into the suspended root. Prevents a manifest for a destination on which no apply can act, and a file written into a root that the user suspended. |
| ARCHIVE-5 | If a manifest exists at the path that `cluster generate` would write and `--force` is not given, then `cluster generate` shall refuse and shall refer to `cluster refresh`. | R1, A5. Prevents the loss of the pattern and the notes that the user wrote into a manifest. |
| ARCHIVE-6 | `cluster generate` shall write `{scope.rel_path}` as the pattern where the manifest records a scope, and `{source.rel_path}` otherwise. | A5-1a; the user documentation. With no edit, the files keep the directory structure in which they were found. Prevents a first apply that flattens a directory tree or makes its files collide. |

### The manifest and the lock

| Id | Requirement | Derived from |
|---|---|---|
| ARCHIVE-7 | A manifest shall record: its format version; the query; the scope, as a list of paths; the time zone; the acknowledgements; the pattern; the destination archive root and the destination directory; the time of its generation; the hash of its lock; a summary of the selection; and the notes of the user. Where the generation had no scope, the manifest shall record no scope. The summary shall hold the number of sources, the number per root, and the number of sources that have no archive copy, as the command printed them. | R1, A5; CANON-14; the user documentation. EXPR-8 states the form of the recorded query, and EXPR-25 the lines under the count. The manifest is what the user reviews before the apply. Prevents a refresh on another day or another machine from selecting by something that the manifest does not show. |
| ARCHIVE-8 | The lock shall hold a header and one entry for each selected source. The header shall hold the confirmed paths of the recorded scope and the time zone. An entry shall hold the source, what ARCHIVE-25 compares, and the content hash. Where the header holds a scope, an entry shall also hold the path of the source relative to the scope (CORE-9). The lock shall hold no fact and no destination. | R1, A5; CORE-7, CORE-9, EXPR-18, EXPR-19; the user documentation. A fact can be looked up when the pattern is evaluated. The path relative to the scope cannot: it depends on the scope that the user gave, and not on where the files are. Prevents a file from being placed by a fact that was corrected after the generation. Prevents a path relative to the scope that `apply` and `cluster status` compute differently, or that changes with an edit of the scope before a refresh. |
| ARCHIVE-9 | Canon shall not change a lock after it is written. `cluster refresh` shall write a new lock. If the hash of the lock differs from the hash that the manifest records, then `apply` shall refuse and shall refer to `cluster refresh`. | R1-MG4; ARCHIVE-D1. Prevents an apply of entries that no generation or refresh selected: a lock that was edited, cut short, or left from another manifest. |
| ARCHIVE-10 | `apply` and `cluster status` shall take the entries, the scope and the time zone from the lock. They shall select no source, and shall resolve no scope for the entries, for the placement or for the scope of the decision. `cluster status` shall resolve the recorded scope only to state the paths that are not confirmed and the suspended roots (ARCHIVE-42), and to decide whether a refresh would run (ARCHIVE-43, ARCHIVE-44). A change of the recorded query, the recorded scope, the recorded time zone or the recorded acknowledgements shall take effect at the next refresh. A change of the pattern or of the destination directory shall take effect at the next `apply` or `cluster status`. The scope of the decision of an `apply` shall be the scope that the header of the lock holds. | ARCHIVE-D1; CANON-8, CANON-28; the user documentation. The pattern says how the files are arranged and is no property of the selection. Prevents an edit of the scope from changing where files are placed without changing which files are selected, and a decision that records a scope other than the one that selected its files. |
| ARCHIVE-11 | `cluster refresh` shall replace the summary of the selection in the manifest, and shall keep the notes, `[options]` and `[output]` as they are. | R1-5a; the user documentation. Prevents a refresh from removing the reasons and the arrangement that the user wrote. |
| ARCHIVE-12 | If the format version of a manifest is later than the version that this Canon writes, then every command that reads the manifest shall refuse and shall state that a later version of Canon is needed, also where Canon cannot interpret the rest of the manifest. If a manifest records its scope as one text instead of a list, then Canon shall refuse the manifest and shall state how to write the scope as a list. This holds also where the text holds one path. Canon shall not split the text into paths. Canon shall not convert a lock of an earlier format: a refresh writes a new lock. | R1-7a; context of use: another version of Canon. A change of the version announces a change of the format, so the manifest that most needs the statement is one that Canon cannot interpret. Splitting the text is a guess about where files are placed: the name of a directory can hold the separator. To decide which texts are safe to take as one path is the same guess. Prevents a manifest that is refused for a detail of its form while the cause is its version, and files placed by a scope that Canon guessed. |
| ARCHIVE-13 | `cluster generate` shall record the time zone of the machine in the manifest and in the lock, as a time zone given by its name, with its rules for daylight saving time, and never as a fixed offset. If the time zone of the machine has no name that Canon can record, then `cluster generate` shall refuse. `cluster refresh` shall select in the recorded time zone and shall write the recorded time zone into the lock. Where the manifest records no time zone, `cluster refresh` shall use the time zone of the machine and shall write that time zone into the manifest. If the manifest records no time zone and the time zone of the machine has no name that Canon can record, then `cluster refresh` shall refuse. When a refresh writes a time zone other than the time zone of the lock that it replaces, and the selection depended on the time zone (EXPR-14), `cluster refresh` shall state that the selection can have changed. Where the recorded time zone differs from the time zone of the lock, `cluster status` shall state the difference and shall state `cluster refresh`, and `apply` shall not refuse for that reason. | CANON-28, CORE-17, EXPR-14; the user documentation. The time zone is an input of the selection and of the placement, beside the query and the scope, so the manifest records it and a refresh takes it from there. Prevents a refresh on another machine from changing, without notice, which sources a recorded query selects and where the pattern places them. |
| ARCHIVE-14 | If the lock has no header, then `apply` shall refuse, whatever the pattern is, and shall refer to `cluster refresh`. If the lock records no time zone that Canon can interpret on this machine, then `apply` shall refuse, and `cluster status` shall compute no destination and shall state no count of entries per class. | CANON-8, CANON-28; EXPR-19. A lock without a header holds no scope for the decision. Prevents an apply on a scope that is recorded as a global one, a placement that depends on the machine on which the command runs, and a count of zero that nothing measured. |

### Refresh

| Id | Requirement | Derived from |
|---|---|---|
| ARCHIVE-15 | When a path of the recorded scope is under no root, or is below a root and has no known sources (CORE-7), `cluster refresh` shall state the path and which of the two holds before it selects (CANON-4), shall proceed with the confirmed paths, and shall keep the path in the manifest as the user wrote it. `cluster refresh` shall write each confirmed path into the manifest in the form that the index stores (CANON-5). | CORE-7, CANON-4, CANON-5; R1-5a. Nothing tells Canon what a path that it cannot confirm was meant to be. Prevents a refresh from narrowing the scope in the file of the user without notice. A path in another Unicode normalization form is corrected in the manifest itself. |
| ARCHIVE-16 | If a manifest records a scope, no path of it is confirmed, and at least one path is below a root and has no known sources, then `cluster refresh` shall refuse, shall state each such path, and shall state both remedies: to scan the paths, and to edit the scope. The scan comes first. Where every path of the recorded scope is under no root, `cluster refresh` shall not refuse for that reason. Where a path of the recorded scope is on a suspended root, `cluster refresh` shall refuse by ARCHIVE-17 and not by this requirement. | CORE-7, CORE-8, CANON-3; R1-5b. A scope of which nothing is kept must not read as a narrowed scope. A suspension takes precedence over this refusal: a path on a suspended root can be confirmed once the root is unsuspended, so the scan and the edit can be the wrong remedies before that. Nothing on disk tells a directory that was never scanned from a wrong path, so the scan is offered before the edit. A refresh is the way to repair a manifest whose root was removed, so a refusal there would leave the user without a command to repair it. |
| ARCHIVE-17 | If a path of the recorded scope is on a suspended root, then `cluster refresh` shall refuse before it selects, shall change neither the manifest nor the lock, and shall state that both are unchanged. It shall refuse also where other paths of the recorded scope are on roots that are not suspended. | Register: Suspension; L4; R1-5b. A path given as an argument holds for one run. Where other given paths remain, Canon leaves a given path on a suspended root out and proceeds (R1-2c). A recorded scope declares what the manifest gathers. Prevents a lock that was selected from a part of the recorded scope and reads as the whole. |
| ARCHIVE-18 | `cluster refresh` shall not refuse because the destination archive root is suspended, or because an entry of the lock that it replaces is on a suspended root. | Register: Suspension ("an act or a view that covers more than the suspended root leaves that root out"); ARCHIVE-1. A refresh acts on neither: it selects from roots that are not suspended, and it writes nothing to the destination. A refresh that leaves the entries on suspended roots out is what makes the apply possible. |
| ARCHIVE-19 | If Canon cannot interpret the recorded time zone or the recorded query, or a key of the recorded query is of mixed type (EXPR-10), then `cluster refresh` shall refuse before it selects, and shall state every such cause with its remedy. The refusal of ARCHIVE-13 for a manifest that records no time zone is one of these causes. For a recorded query that Canon cannot interpret, the remedy shall be `cluster refresh --edit`. For a key of mixed type, the remedy shall be the `canon facts convert` command and then a refresh without `--edit`. Where both hold, one line shall give both steps. For a recorded time zone that Canon cannot interpret, the remedy shall be to edit the line of the time zone, or to delete the line so that the refresh takes the time zone of the machine. | CANON-26, EXPR-10, EXPR-12; R1-5b; the user documentation (the header of the manifest). Prevents one run per cause, and advice to edit a query that is correct. |
| ARCHIVE-20 | When `cluster refresh` selects no source, it shall remove the lock and shall record in the manifest, as an empty hash of the lock, that the selection is empty. | R1-5c; the user documentation. Prevents an apply of the entries of an earlier selection, and lets `cluster status` tell a lock that is lost from a selection that is empty (ARCHIVE-44). |

### Apply: the checks before the transfer

| Id | Requirement | Derived from |
|---|---|---|
| ARCHIVE-21 | `apply` shall transfer no file before every check of ARCHIVE-22 to ARCHIVE-29 has passed for every entry. If a check fails, then `apply` shall transfer nothing, and shall state the entries that fail the check or their number. `apply` shall make the checks of ARCHIVE-9, ARCHIVE-12, ARCHIVE-14, ARCHIVE-22 and ARCHIVE-23, and the check that the destination directory lies inside the archive root (CORE-10), before it shows the summary or asks for confirmation. Where one of these fails, `apply` shall record no decision. | R1-MG3; the user documentation ("stops with nothing moved if a check fails"); CORE-23. Prevents a transfer that stops halfway on a cause that was known at the start, and a decision for a run that the state of the manifest ruled out. |
| ARCHIVE-22 | If the lock is absent, then `apply` shall refuse, shall refer to `cluster status`, and shall state no cause for the absence. If the lock is there and cannot be read, then `apply` shall report an error, and shall not treat the lock as absent. | CANON-17 (no inferred reason); R1-7b. A lock is absent because it is lost or because the last refresh selected nothing, and the remedies differ. `cluster status` states which holds (ARCHIVE-44). A lock that cannot be read is not absent. Prevents a lock that cannot be read from being reported as absent, which sends the user to a refresh that replaces it. |
| ARCHIVE-23 | If the source of an entry is on a suspended root, or the destination archive root is suspended, then `apply` shall refuse and shall say which root is suspended and how to unsuspend it. This holds with `--dry-run`, with `--resume` and with `--yes`. `apply` shall decide by the root on which the index holds the source now, and not by the root that the lock records. With `--root`, the check covers the entries that `--root` leaves. Where a path of the recorded scope is on a suspended root and no entry is, `apply` shall not refuse. | Register: Suspension ("Nothing is done on a suspended root"); L4; the user documentation ("`apply` at either end"). The lock records where a source was. Whether a root is suspended is a question about now. `apply` does not use the recorded scope (ARCHIVE-10). Prevents a transfer from or into a root that the user suspended. |
| ARCHIVE-24 | If the source of an entry that `apply` is about to transfer, or whose file a resume verifies (ARCHIVE-37), is excluded or has no content hash when `apply` runs, then `apply` shall refuse. If the root of the destination is no archive root, then `apply` shall refuse. In a resume, the entries that `apply` is about to transfer are the entries that are not registered and have no file at their destination. | Register: Exclusion; the user documentation ("Blocks if manifest has excluded"); ARCHIVE-1, ARCHIVE-4; CANON-Q2; ARCHIVE-Q4. Prevents content that the user dismissed after the generation from entering the archive, and a transfer to a place that is no longer in the archive. An entry that is registered is in the archive already and is recorded there. Prevents a resume that refuses for such an entry, which would stop the completion of the manifest (CANON-Q2) for an entry that `cluster status` counts as registered (ARCHIVE-Q4). |
| ARCHIVE-25 | `apply` shall transfer the file of an entry only where the entry is not stale. An entry is stale by the index where the index no longer holds the source as present at the recorded path, or recorded a change of the size or the modification time of the source after the lock was written. An entry is stale by the disk where the origin has not the size, the modification time and the partial hash that the lock records. A run that transfers shall make the check by the disk for every entry that it is about to transfer (ARCHIVE-24), before the first transfer. Facts do not make an entry stale. If an entry that `apply` is about to transfer is stale, or its origin is missing or cannot be read, then `apply` shall refuse and shall list those entries. | R1-MG4; the user documentation; CANON-Q2; ARCHIVE-Q4. The lock holds what the user reviewed. Prevents the transfer of a file whose content is not the content that was selected, and its registration under the content hash of the earlier content. After a rename the index holds the source at the destination, and after a move to another storage device it holds the origin as deleted. After a run in a moving transfer mode was killed, the origin of an entry whose file the resume verifies can be removed, and a scan then records it as deleted. A resume registers such a file only where its content is the content hash of the lock (ARCHIVE-37, ARCHIVE-38). Prevents a check over the entries that are registered or verified, which would refuse every resume of a run in a moving transfer mode. |
| ARCHIVE-26 | Where `apply` states the remedy for stale entries, the remedy shall cover every stale entry: a scan, a refresh and a new apply. The scan command shall give the paths of the stale entries only where `apply` lists all of them. Otherwise it shall give the root of each stale entry. | R1-8c. A command that holds a part of the stale files repairs nothing, and reads as if it repaired all of them. |
| ARCHIVE-27 | `apply` shall replace no file, in any transfer mode. If a file exists at a destination, the index holds a present source at a destination, two entries have the same destination, a file stands at a path at which a destination needs a directory, or the destination cannot be written, then `apply` shall refuse. In a resume, the first two conditions do not apply: ARCHIVE-37 and ARCHIVE-38 decide for an entry that is registered or that has a file at its destination. | R1-MG1; CANON-24; the user documentation ("No mode overwrites"). Prevents the loss of a file in the archive, and of one of two files that the pattern places at the same path. |
| ARCHIVE-28 | If the content of an entry has an archive copy and the matching acknowledgement is not given, then `apply` shall refuse. The acknowledgement is `duplicates` where a copy is on the destination archive root. It is `cross-archive-duplicates` where every copy is on another archive root. Where the content has a copy on the destination archive root and a copy on another archive root, the copy on the destination archive root decides. | R1-8e; CANON-20, CANON-23; the user documentation. Prevents a second copy of one content in the archive without the user knowing it, and the acknowledgement for a copy in another archive from permitting a duplicate inside the destination archive. |
| ARCHIVE-29 | If an entry has no destination, then `apply` shall refuse (EXPR-20). The remedy that `apply` and `cluster status` state for entries without a destination shall follow the cause. Where sources have no value for a fact, the remedy shall be to import the fact, to change the pattern, or to add the filter of EXPR-20 to the recorded query and refresh. Where a time is coarser than a modifier needs, the remedy shall be a coarser modifier in the pattern, which needs no refresh, or that filter. Where the pattern uses `{scope.rel_path}` and the lock has a format from before Canon recorded that path, the remedy shall be a refresh, and only where the recorded scope has a confirmed path. Where the pattern uses `{scope.rel_path}` and the lock was built while the manifest recorded no scope, the remedy shall be `{source.rel_path}` in the pattern, or a scope in the manifest and a refresh. The remedy for a missing path relative to the scope shall never be an import of facts. Where a value cannot be one name, or a destination does not lie inside the destination directory, the remedy shall be a change of the pattern. `apply` and `cluster status` shall decide between the two causes of a missing path relative to the scope by the lock as a whole, and not by the entries that `--root` leaves. Where a missing scope and a missing fact occur together, the remedy for the scope shall come first. For the same cause, `apply` and `cluster status` shall state the same remedy. | A5-4a to A5-4c; EXPR-19, EXPR-20, EXPR-D6; the user documentation. A missing scope and a missing fact have opposite remedies. Prevents a remedy that cannot work: a refresh that writes the same lock again, or an import of facts for a path that is no fact. |

### Apply: the transfer and the record

| Id | Requirement | Derived from |
|---|---|---|
| ARCHIVE-30 | `apply` shall leave every origin in place, unless a moving transfer mode is given. With `--rename`, `apply` shall rename each file. If a destination is on another storage device than its origin, then the rename fails, and `apply` shall not copy the file instead. With `--move`, `apply` shall rename each file where the destination is on the storage device of the origin, and shall copy the file and remove the origin otherwise (CORE-36). In a moving transfer mode, the confirmation shall state the mode, that the origins will be removed, and the number of files per source root. | R1-6b; CANON-18; the user documentation. Prevents the removal of files from a source root that the user did not see in the confirmation. |
| ARCHIVE-31 | When `apply` placed a file, it shall register the file in the index as a present source at the destination, on the archive root, with the object of the entry, so that no scan is needed. That source shall not be excluded. Where the index holds at the destination a source that is recorded as deleted, `apply` shall register the placed file all the same. After a transfer in a moving transfer mode, the index shall hold no present source at the path of the origin. If `apply` placed a file and cannot register it, then `apply` shall state where the file is and that a resume registers it. | R1-SG2; CANON-13; the user documentation ("registers them, so no `scan` is needed"). To place a file in the archive is an act that the user performed and that the decision records, so the file is in consideration, also where the index held an excluded source that is recorded as deleted at that path. Prevents a file in the archive that the index does not know, an archived file that stays out of view as excluded, and a move that fails after the file was placed because the index holds an earlier record at that path. |
| ARCHIVE-32 | The decision of an `apply` shall record the time zone of the lock. Where the user gives no `--reason`, the reason of the decision shall be the notes of the manifest. | CANON-7, CANON-28; R4; the user documentation. The notes are the reasons that the user wrote while arranging the collection. Prevents a decision without the reason that the user wrote down. |
| ARCHIVE-33 | The receipt of an `apply` shall list each entry that the run placed and registered, and each entry whose file a resume verified and registered (ARCHIVE-39), and no other entry. It shall not list an entry whose transfer failed, was skipped or did not start. For each entry the receipt shall state: the source root and the path of the origin; the path of the destination; the content hash; the size; the modification time; and the decision that the source whose decision reference the run set (CANON-13) referenced before (CANON-9). | CANON-9, CANON-15, CANON-Q1, CANON-Q5; CORE-12, CORE-32; the user documentation. A book and a rebuild of the index of past transfers read the receipt per file. Prevents a receipt that states a file as archived that is not in the archive, and a receipt from which the origin of a file cannot be told after the source root is gone. |
| ARCHIVE-34 | If `apply` finds an entry stale after it transferred a file, then `apply` shall skip the entry, shall continue with the other entries, and shall state the skipped entries when the run ends. The remedy that it states shall end with `canon apply --resume`. | R2; ARCHIVE-25, ARCHIVE-27. A new apply without `--resume` would be refused for every file that the run placed. Prevents advice that Canon refuses when the user follows it. |
| ARCHIVE-35 | When the user interrupts `apply` during the transfer for the first time, `apply` shall finish the file in transfer, shall stop, shall write the receipt for the entries that it placed and registered, and shall set the status `interrupted`. It shall state at once that the run stops after the current file and that a second interrupt ends the process without a receipt. When the interrupt arrives after the confirmation and before the first transfer, `apply` shall transfer nothing, shall register nothing, shall write no receipt, and shall set the status `interrupted`. A check that an interrupt cut short shall refuse nothing. | R2; CANON-12; the user documentation. The receipt is written when the transfers end. Prevents a file that is half written at a destination, and a second interrupt by a user who does not know that it costs the receipt. A check that did not see every entry has no complete result. |
| ARCHIVE-36 | Where Canon prints a command that continues a run of `apply`, the command shall hold the transfer mode of that run. Where Canon prints a command that holds the path of a manifest, Canon shall quote the path so that a shell passes the path as written. This is a case of CANON-26. | R2-1b; CANON-26. Prevents a move that the user continues as a copy, so that the origins stay while the user takes them as moved. Prevents a printed command that a shell cannot run, or that acts on another path, where the path of the manifest holds a space or an apostrophe. |

### Resume

| Id | Requirement | Derived from |
|---|---|---|
| ARCHIVE-37 | A resume shall decide for each entry by what is at its destination. Where the entry is registered, the resume shall write no file for the entry. Where a file of the size of the entry is at the destination and the entry is not registered, the resume shall compare the content of the file with the content hash that the lock holds. Where the entry is not registered and no file is at the destination, the resume shall transfer the entry. `cluster status` shall count an entry as registered by the same rule. | R2; the user documentation (Resume mode); CANON-Q2. Prevents a second transfer of a file, and the registration of a file whose content nobody checked. Prevents a report that counts an entry as registered which a resume then refuses. |
| ARCHIVE-38 | If a file at a destination has not the size of its entry, or its content differs from the content hash that the lock holds, or the lock holds no content hash for the entry, then the resume shall refuse before it transfers or registers anything. | R2-MG3; ARCHIVE-27; the user documentation ("a difference stops the run"). Prevents the registration of another file as the archived copy, and the replacement of a file that the user must examine first. |
| ARCHIVE-39 | When a resume verified the content of a file that it found at a destination (ARCHIVE-37), it shall register the file from the file itself (ARCHIVE-31), and shall list the file in the receipt of this run and in the rows that this run writes to the index of past transfers. | R2-SG2; CANON-Q1, CANON-15; CORE-31. No receipt of an earlier run lists such a file. Prevents an archived file that no receipt lists: a rebuild of the index from the receipts would lose it, and a book could not state where it went. |
| ARCHIVE-40 | A resume shall make the check of ARCHIVE-28 for every entry that it is about to transfer, and for no other entry. | R2-5a; ARCHIVE-28. The files that an earlier run of the manifest placed and registered are archive copies of their own content. Prevents a resume that refuses on the files of the run that it completes, and a resume that passes a duplicate which a first run would refuse. |

### Cluster status

| Id | Requirement | Derived from |
|---|---|---|
| ARCHIVE-41 | `cluster status` shall assign each lock entry to exactly one class. The classes are: without a destination; registered; a file is at the destination and the entry is not registered; the origin is missing; pending. For an entry that has a file at its destination and is not registered, `cluster status` shall state `NOT CONFIRMED` where the file has the size of the entry, and that the size differs otherwise. The summary prints the number of registered entries as `at destination`. The count that `cluster status` prints for a class shall be the number of entries that `cluster status` assigned to that class. In the list of entries that need attention and in every warning, `cluster status` shall not state or count an entry as an entry of a class other than the class to which `cluster status` assigned the entry. | R6-MG3, R6-SG1; the user documentation. Prevents counts that disagree with the list of entries that need attention, where an entry meets the condition of more than one class. |
| ARCHIVE-42 | `cluster status` shall state for each suspended root that an apply or a refresh of the manifest would meet: the root, which command would be rejected, what of the manifest is on the root, and how to unsuspend the root. What of the manifest is on the root is a path of the recorded scope, the destination, or the origin of N sources. It shall state each such root once. Where an apply and a refresh would both meet the root, it shall state both commands. `cluster status` shall confirm the paths of the recorded scope that `cluster refresh` confirms, and no other path. `cluster status` shall state each path that is not confirmed as `cluster refresh` states it (ARCHIVE-15). | Register: Suspension ("That a root is suspended is never hidden"); CORE-7; R6. A report rejects nothing, so it states what would be rejected. Prevents a report that withholds a step without the reason, and a report that leaves out, without notice, a path of the recorded scope that it cannot match to a root. |
| ARCHIVE-43 | `cluster status` shall state a command as the next step only where that command would not be refused for a cause that `cluster status` examines, and where the command brings the manifest closer to a completed apply. The causes that stop `apply` are: an absent lock; a lock that is not the one that the manifest records; a lock without a header; a lock without a time zone that Canon can interpret on this machine; a pattern that Canon cannot interpret; entries without a destination; a destination directory that does not lie inside the archive root; a suspended root of an entry; a suspended destination archive root. The causes that stop `cluster refresh` are: a path of the recorded scope on a suspended root; a recorded scope of which nothing is kept (ARCHIVE-16); a recorded time zone or a recorded query that Canon cannot interpret; a key of mixed type in the recorded query; a manifest that records no time zone on a machine whose time zone has no name that Canon can record. `cluster status` shall state `cluster refresh` as the next step only where a refresh would run and would remove every cause that stops `apply`. The remedy that `cluster status` states for one cause (ARCHIVE-13, ARCHIVE-29, ARCHIVE-44) is not a next step. A refresh removes: an absent lock that is lost; a lock that is not the one that the manifest records; a lock without a header, without a time zone, or with a time zone that Canon cannot interpret on this machine; entries on suspended roots; and entries without a destination only where the cause is a missing path relative to the scope and the recorded scope has a confirmed path. The path relative to the scope is missing where the lock has a format from before Canon recorded that path, or where the lock was built while the manifest recorded no scope. A refresh removes none of these: a suspended destination archive root; a missing fact; a pattern that Canon cannot interpret; a destination directory that does not lie inside the archive root. `cluster status` shall state `canon apply --resume` for a file that is `NOT CONFIRMED` only where an apply would run. | R6-MG4; ARCHIVE-D4. The user runs the command that `cluster status` states as the next step, and that command has all its effects. Prevents a report that sends the user to a command that Canon then refuses, and to a refresh that changes nothing. |
| ARCHIVE-44 | Where `cluster status` states no next step because a cause stops it, it shall state for each cause the remedy. For a suspended root the remedy is the command that unsuspends it. For a recorded scope of which nothing is kept the remedy is to scan the paths or to edit the scope, in that order, in a sentence that refers to the paths that were left out. For entries without a destination the remedy follows ARCHIVE-29. For a recorded time zone or a recorded query the remedy is the one that `cluster refresh` states (ARCHIVE-19). Where the lock is absent, `cluster status` shall state which holds: the lock is lost, or the last refresh selected nothing (ARCHIVE-20). Where the lock is there and cannot be read, `cluster status` shall report an error and shall state neither of the two. For a lost lock the remedy is a refresh. For an empty selection the remedy is to change the query or the scope, and not a refresh of the same query. Where an entry is in the class of a missing origin, the remedy shall follow whether a refresh would run and, if not, why not. | R6-SG2; CANON-17, CANON-Q4. A refresh of a query that selected nothing selects nothing again. Prevents a report that leaves the user with a cause and no command, and one that states the wrong one of two absences and so sends the user to the command that cannot help. |
| ARCHIVE-45 | Where the lock is present, no entry is pending and no entry is without a destination, `cluster status` shall state no next step. Where an entry is in the class of a missing origin, or an entry has a file at its destination and is not registered, `cluster status` shall state no next step for the manifest as a whole. It shall state what ARCHIVE-43 and ARCHIVE-44 require for that entry. | R6 step 6; ARCHIVE-1, ARCHIVE-20. After an apply the selection of the same query is empty or another one, because the archived sources are left out. Prevents advice to refresh a manifest that is completely applied, which removes its lock. |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion | Refined by |
|---|---|---|---|---|
| ARCHIVE-Q1 | Reliability – Fault tolerance | Invariant: `apply` shall replace no file, and shall remove no origin whose entry is not placed. | At every moment of a run, in every transfer mode, and after a failure or a kill at any point: every file that was at a destination before the run is unchanged; and for each entry the origin is in place, or the entry is placed. | ARCHIVE-27, ARCHIVE-30; CORE-36, CORE-37, CORE-Q1 |
| ARCHIVE-Q2 | Reliability – Recoverability (CANON-Q2) | A resume shall complete an `apply` that terminated abnormally so that every entry is placed and registered. Under the recording mode `Full` and without `--no-receipt`, every file that a run of `apply` placed shall be listed in a receipt that is linked to a decision, also where that run was killed. | After a kill of `apply` at any point, a resume with the same manifest and the same transfer mode ends with every entry placed and registered. Under the recording mode `Full` and without `--no-receipt`, every file that the first run or the resume placed is then listed in a receipt that is linked to a decision. | ARCHIVE-31, ARCHIVE-35, ARCHIVE-37 to ARCHIVE-40; CANON-Q1, CANON-15 |
| ARCHIVE-Q3 | Functional suitability – Functional correctness | The lock shall depend only on the recorded query, the recorded scope, the recorded time zone, the recorded acknowledgements and the index. | `cluster generate`, and a `cluster refresh` of the manifest that it wrote, write the same lock, byte for byte, where the index did not change. This holds on another machine and in another time zone. | ARCHIVE-10, ARCHIVE-13, ARCHIVE-D2; CANON-28, EXPR-Q2 |
| ARCHIVE-Q4 | Interaction capability – Self-descriptiveness | What `cluster status` states shall agree with what `apply` and `cluster refresh` do. | For every state of a manifest, its lock and the index: a command that `cluster status` states as the next step is not refused for a cause of ARCHIVE-43; an entry that `cluster status` counts as registered is neither transferred nor refused by a resume; and where `cluster status` states no next step for a cause, it states the remedy for that cause. | ARCHIVE-37, ARCHIVE-41 to ARCHIVE-45, ARCHIVE-D4 |

## Constraints

| Id | Constraint | Derived from |
|---|---|---|
| ARCHIVE-C1 | Frame condition: archive shall create, change or delete nothing in a root, except: the files that `apply` places at destinations, with the directories that they need; the origins that `apply` removes in a moving transfer mode; receipt files in a `.canon-ledger/` directory in the destination archive root, at the place that the layout setting gives (CORE-29); and a manifest with its lock where the user has them written inside a root. `cluster generate`, `cluster refresh` and `cluster status` shall create, change or delete no other file than a manifest and its lock. | R1-MG1; ARCHIVE-27, ARCHIVE-30; CANON-10, CORE-29; the user documentation |

## Known limitations (accepted risks)

- `apply` transfers files only. An empty directory is not transferred (the gap of R6 on the
  map).
- A run that is killed, or that the user ends with a second interrupt, writes no receipt. Its
  decision keeps the status `started`.
- A file that a killed run placed and did not register is unknown to the index until a resume
  registers it. A scan of the archive root before the resume indexes the file as a new source.
- A resume relies on the index for an entry that is registered: it does not read the content of
  the file. A change of the content after the registration that keeps the size of the file is
  not detected.
- `apply --dry-run` does not read the content of the origins. A file that changed since the
  last scan is detected only by a run that transfers.
- `cluster status` does not examine every check of `apply`. A stated `canon apply` can still
  be refused: for an entry that is stale, excluded or without a content hash, for an occupied
  destination, for content that has an archive copy, or because the root of the destination is
  no archive root.
- `cluster status` examines suspended roots over all entries. An `apply --root` can run where
  `cluster status` stated no step.
- Where `cluster status` states a refresh as the next step for entries whose path relative to
  the scope is missing, it does not take into account whether the pattern also uses a fact that
  some sources have no value for. `apply` then still refuses after the refresh.
- For a file of another size at a destination, `cluster status` states no remedy.
- `--rename` and `--move` are available on Unix only.
- Where a later version of Canon gives a recorded query another meaning, Canon converts
  nothing and states nothing. A refresh selects by the meaning of the version that runs it.

## Interfaces

- Commands: `canon cluster generate`, `canon cluster refresh`, `canon cluster status` and
  `canon apply`. The user documentation states the flags.
- Files: the manifest (`.toml`), which the user edits, and the lock (`.lock`) beside it. The
  receipt of an `apply` is in a `.canon-ledger/` directory in the destination archive root, at
  the place that the layout setting gives (CANON-10, CORE-29).
- The scope and the recorded scope are resolved by `core` (CORE-4 to CORE-9). Copying and
  moving a file are requirements of `core` (CORE-36 to CORE-39). The receipt and the index of
  past transfers are requirements of `core` (CORE-27 to CORE-35). Archive defines the body of
  the receipt of an `apply` (ARCHIVE-33).
- The filters, the pattern and the destinations are requirements of `expr` (EXPR-8, EXPR-15 to
  EXPR-20). The lines under the count of `cluster generate` and `cluster refresh` are
  requirements of `expr` (EXPR-23 to EXPR-25).
- Archive depends on `core` and `expr`. The rebuild of the index of past transfers (CORE-32)
  and a book (CORE-12) read the body of the receipt of an `apply`, which archive defines
  (ARCHIVE-33).

## Architecture decisions

| Id | Decision | Rationale |
|---|---|---|
| ARCHIVE-D1 | The manifest is the intent that the user edits. The lock is the settled result. Only `cluster generate` and `cluster refresh` write a lock, and they settle in it what depends on the selection: the entries, the confirmed scope, the path of each entry relative to the scope, and the time zone. `apply` and `cluster status` carry out and report a lock that is already built. | An edit of the scope, the query or the time zone takes effect together with the selection, at a refresh. Otherwise an edit would change where files are placed and not which files are selected, and half of the edit would take effect without notice. What the user reviewed with `cluster status` or with a dry run is what `apply` transfers. |
| ARCHIVE-D2 | One function computes the entries of the lock, with the path relative to the scope, for `cluster generate` and for `cluster refresh`. `cluster generate`, `cluster refresh` and `cluster status` resolve the recorded scope through the same scope resolution of `core`. | ARCHIVE-Q3 holds by construction. Two implementations of the same computation come to differ, and a generation and a refresh would then disagree about one manifest. A reader that matches the paths of the recorded scope to roots on its own leaves out a path that it cannot match, without notice. |
| ARCHIVE-D3 | `cluster generate` and `cluster refresh` write the lock and synchronize it to storage. They compute its hash from the written file. They then write the manifest with that hash and synchronize it to storage. | In any other order the manifest can record the hash of bytes that were never on disk, or of a lock that did not survive a loss of power. Every later `apply` then refuses the two files (ARCHIVE-9). |
| ARCHIVE-D4 | The causes that stop `apply` or `cluster refresh` for the state of a manifest are one enumerated set in the domain layer. Each cause stops exactly one of the two commands. `cluster status` derives from that set the next step and the remedy for each cause of the set, with a case for every member and no default case. The classes of single entries (ARCHIVE-41) are not members of the set. Where an entry is in the class of a missing origin, or has a file at its destination and is not registered, `cluster status` withholds the next step by that class (ARCHIVE-45). The answer whether an entry is registered, and the number of entries on suspended roots, are each computed in one place that `apply` and `cluster status` both use. | CANON-C8. A next step that is computed from conditions of its own omits causes for which `apply` refuses, and the report then states a command that Canon refuses. |
| ARCHIVE-D5 | `cluster generate` and `cluster refresh` select their sources through the shared selection of `expr`. After that selection, they leave out the sources whose content has an archive copy, by a rule of their own (ARCHIVE-1). This rule deviates from CANON-C8 for the selection of sources. EXPR-26 permits a rule that the specification of a command states. | The rule applies after the selection, so that the two commands can count and list the sources that it leaves out (ARCHIVE-1, `--show-archived`). The rest of the selection has one owner (CANON-C8), so that what the user acts on is what the user saw (register: Selection). |
| ARCHIVE-D6 | `apply` checks that every origin can be read before it reads the content of any origin for the check of ARCHIVE-25. The two checks are two passes over the entries, and each reports its progress. | On a network share each pass costs one round trip per file. A refusal for an origin that cannot be read must not cost a read of the head of every file. |
| ARCHIVE-D7 | The interface layer installs the handler for an interrupt, after the confirmation. The operations layer reads the interrupt between two files. The interface layer answers the first interrupt at once. | CANON-C2: only the interface layer writes to the terminal. The operations layer notices an interrupt only when a file ends, which can take long for a large file. An interrupt at the confirmation keeps its usual effect and ends the process. |
| ARCHIVE-D9 | A refresh that is refused for a path of the recorded scope on a suspended root, for the recorded time zone or for the recorded query is one typed result that is built from its causes. The text of the refusal, and whether the refusal is a negative result (CANON-19) or an error, both derive from the causes. A refresh that is refused because no path of the recorded scope is kept (ARCHIVE-16) is an error, as the same refusal is for a path given as an argument (CANON-3). | A refused refresh can hold several causes, of which some are negative results and some are errors. A text alone does not tell which of the two the refusal is. Derived from the same causes, the text and the exit status cannot disagree. A scope of which nothing is kept makes the refusal an error whatever the other causes are, so that refusal needs no derivation. |
