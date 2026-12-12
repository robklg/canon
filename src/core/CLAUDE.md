# core

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of core. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Core is the shared base that every component uses. It is no component and has no command. It
provides the domain types (root, source, object, fact, value, standing), the shared database
access, the recording of decisions and receipts, scope resolution, and filesystem access.

Core realizes no user task of the user story map (`product/MAP.md`) alone. The functions of these
user tasks rest on it:

- scope resolution: every user task whose command takes a scope or reads a manifest, among them
  D1, O1, T2, R1 and R3;
- the standing of a source: O4, L1 and L2;
- values and their types: G3, G4, D1 and K4;
- decisions and receipts: every user task with an effectful command, and O3, R4 and K2;
- copying and moving files: R1 and R2.

Terms used on this page:

- **Given path**: a path that the user gives as an argument, as a scope or as a path that the
  command requires for its result (CANON-6).
- **Known sources**: a path has known sources when the index holds a source at or under it,
  present or recorded as deleted.
- **Recorded scope**: the paths that a manifest records as its scope.
- **Archive copy**: a present, non-empty source on an archive root.
- **Archived from here**: the standing of a present source that an `apply` transferred to the
  archive. The register uses "archived" also for content that has any archive copy. This page
  says "has an archive copy" for that.
- **Index of past transfers**: what the index holds about each `apply` (CANON-15): per source
  root, origin directory and destination directory, the files and bytes transferred.
- **Rebuild**: the operation behind `canon ledger reindex`. It writes the index of past
  transfers from the receipts of `apply` on disk.
- **Span**: the period that a time covers at its precision, in the time zone of the user
  (CANON-27).

## Context of use (ISO 9241-11)

- Every component calls core. A defect in core shows in every command.
- The storage of a root is detached. Commands that read the index still run.
- A path is given in one Unicode normalization form and stored in another.
- A root is on a network share: a write error arrives late, and the server changes a
  modification time after the write.
- The working directory was deleted, or its storage was detached.
- A command terminates abnormally after it recorded its decision.
- Several Canon processes run concurrently.
- A root is removed, and a directory at the same path is added as a root later.
- A receipt is read years later, without Canon and without the index.
- Paths and values contain multi-byte characters.

## Functional requirements

Every requirement in these tables has priority Must have.

### Paths and scope

| Id | Requirement | Derived from |
|---|---|---|
| CORE-1 | Canon shall treat a path as under another path only where the two are equal or the first continues the second after a path separator. No character of a path shall act as a wildcard in a comparison. | CANON-C5; T2, T4. Prevents a path from counting as under another path whose name only begins with the same characters, and prevents a character of a path from matching other characters. A scope would then hold sources from outside it. |
| CORE-2 | Where a path, in one of the forms of CANON-5, lies under a root, Canon shall resolve it without access to the file system. This does not apply to `scan`, which reads the disk. | Context of use: detached storage |
| CORE-3 | Canon shall apply CANON-5 to the part of a path that is the path of the root and to the part below the root separately, the root first. The two parts can be stored in different forms. A path has no known sources only where none of its forms has. | CANON-5 |
| CORE-4 | Canon shall check each given path in this order: the path is under a root (CANON-2); the root is not suspended; the path has known sources (CANON-3). Canon shall report the first check that fails. | Suspension: never a false "empty" |
| CORE-5 | When no path is given and the scope is the working directory (CANON-1), Canon shall not refuse the command for the reason that the working directory has no known sources. The check for a suspended root applies to the working directory (CORE-40). | CANON-1, CANON-3; R1 |
| CORE-6 | If Canon cannot determine the working directory, then Canon shall refuse a command only where a relative path needs the working directory, and shall state that path. | Context of use: working directory deleted |
| CORE-7 | When Canon resolves a recorded scope, Canon shall classify each path as exactly one of: under no root; on a suspended root; below a root and without known sources; confirmed. The checks have the order of CORE-4. The path of a root that is not suspended is confirmed. Only a confirmed path shall become part of the selection, of the scope of the decision, and of the paths from which Canon derives the base directory of `{scope.rel_path}` (CORE-9). | R1, A5; CANON-4 |
| CORE-8 | If a manifest records a scope and Canon confirmed none of its paths, then Canon shall not select from all roots. | R1 |
| CORE-9 | `{scope.rel_path}` is the path of a source relative to a base directory. The base directory is derived from the recorded scope. It depends on what the confirmed paths of the recorded scope in the root of the source are, and on how many there are. Where there is one path and it is a directory, the base directory is that directory. Where there is one path and it is a file, the base directory is the directory that the file is in. Where there are several paths, the base directory is the deepest directory that they share (a file stands for the directory that it is in), so that the directory structure between the paths is preserved. With this base directory, each path keeps its name and its place in `{scope.rel_path}`, and sources from different paths are neither flattened into one directory nor made to collide. To know whether a path of the recorded scope is a file or a directory, Canon shall use the index alone and shall not look at the disk. A path of the recorded scope is a file where a present source is at exactly that path, and a directory otherwise. The base directory is then the same whether or not the storage of the root is attached. This rule serves `{scope.rel_path}` only. It changes neither which sources are selected nor the scope that the decision records. | R1, A5 |
| CORE-10 | A destination that Canon joins under a directory shall consist of ordinary file names only, so that the joined path lies inside that directory. | R1 |
| CORE-40 | When no path and no `--global` is given and the working directory is on a suspended root, Canon shall not use all roots as the scope. It shall state that the working directory is on a suspended root, as it does for a given path. | Suspension: never a widened view; L4 |

### Standing

| Id | Requirement | Derived from |
|---|---|---|
| CORE-11 | Canon shall give each present source exactly one standing, the first that applies in this order: excluded, contentless, archived from here, covered, unresolved. A source that has no content hash, is not empty and is not excluded is unresolved. An empty source that is not excluded is contentless, also where an `apply` transferred it. CANON-23 holds for the fate of such a source: the receipt and the index of past transfers state that it is archived. The inventory of a book that can read the receipt also states that such a source is archived. The standing of such a source does not. | L1, O4 |
| CORE-12 | Canon shall give a present source that is not empty the standing archived from here only where an `apply` transferred it and an archive copy of its content that this `apply` placed exists. Where a book can read the receipt, the book decides from the receipt whether the `apply` transferred the source. The receipt lists each file. Every other output, and a book that cannot read the receipt, decides from the origin and destination directories that the index of past transfers holds for that `apply`, not per file. | L1 |
| CORE-13 | Canon shall count content as held only on suspended roots where the content has at least one archive copy and every archive copy of it is on a suspended root, and in no other case. A statement of that count shall list only roots that hold such a copy. | Suspension: copies count as evidence, and this is stated |

### Values

| Id | Requirement | Derived from |
|---|---|---|
| CORE-14 | Canon shall store a time as one of three kinds: an instant, an instant with the offset that was written, or a time with no offset. It shall keep the precision at which the time was written, from a year to a fraction of a second, and shall not pad it. | CANON-26, CANON-27; G3, G4 |
| CORE-15 | Canon shall accept the same written forms of a time wherever a time is entered, imported or converted from text. The forms are: a year `YYYY`; a month `YYYY-MM`; a date `YYYY-MM-DD` or `YYYY:MM:DD`; a date followed by a time of day; and such a date and time followed by an offset. The time of day follows the date after `T` or one space. The time of day is `HH:MM` or `HH:MM:SS` with up to nine digits of a fraction of a second. The offset follows the time of day directly or after one space. The offset is `Z` or `±HH:MM`. Any other text is not a time. Canon shall not interpret a number as seconds since the epoch. | CANON-26; G4, K4 |
| CORE-16 | A comparison of a stored time with an entered time shall select the stored time only where its whole span satisfies the operator. The span of the stored time satisfies each operator as follows: `=` where it lies inside the entered span; `<` where it lies before the entered span; `>` where it lies after the entered span; `>=` where it starts at or after the start of the entered span; `<=` where it ends at or before the end of the entered span. A stored time whose span reaches over a boundary of the entered span satisfies none of `=`, `<` and `>`. A filter and a time selection of the trail use this one rule. | CANON-27; D1, O3 |
| CORE-17 | Canon shall treat two recorded time zones as the same where their names match or their rules agree over their whole history, so that another name for one zone is not a change of zone. | CANON-28; R1 |
| CORE-18 | Canon shall write a time in UTC, marked `Z`, in the fields that a program reads: those of a receipt, those of a book, and the time stamp of a manifest. | CANON-Q5 |
| CORE-19 | Canon shall interpret text as a number by one grammar wherever a number is entered, imported or converted from text. It shall write a number as the shortest decimal form, without an exponent, that is interpreted as the same number. | CANON-26; G4, K4 |
| CORE-20 | Canon shall convert a stored value, and a text value that it imports, to another type only in these directions: text to number, text to time, number to text, time to text. It shall convert a stored value neither between a number and a time, nor to or from a path. | K4 |
| CORE-21 | A conversion of text to a number loses information where the number stored is not exactly the number written, where the whole part has a leading zero, or where the fraction ends in a zero. Another spelling of the same number, such as an exponent or `-0`, is no loss. A conversion of text to a time, and of any type to text, loses nothing: the value is unchanged or does not convert. | K4 |

### Roots

| Id | Requirement | Derived from |
|---|---|---|
| CORE-22 | Canon shall give a new root an id that no root of the index has had, also after the root with the highest id was removed, and also under the recording mode `Off`. | L2, O3: a record or a book would give the wrong root |

### Decisions and receipts

| Id | Requirement | Derived from |
|---|---|---|
| CORE-23 | Canon shall record the decision after the user confirmed, or directly before the command acts where the command asks no confirmation. A dry run records nothing. Where the user declines the confirmation that precedes the decision, Canon records nothing. | CANON-12; O3 |
| CORE-24 | A decision shall record, besides what CANON-7 lists, the command line as entered, the version of Canon, and the counts of items attempted, completed, failed and skipped. | O3 |
| CORE-25 | When a check stops a command after Canon recorded the decision and before the command changed anything, Canon shall set the status `refused` and record no counts. | CANON-12 |
| CORE-26 | A decision shall keep, for each root in its scope and for the origin and the destination of each transfer, the path of the root as it was when the decision was recorded. Canon shall show these paths after the root is removed from the index. | O3; CANON-8 |
| CORE-27 | Every receipt shall state in a `[meta]` table: the version of the receipt format; the id of the decision; the command; the transition; the posture; the status; the summary; the version of Canon; the command line; the time zone that the decision records; the reason, where the decision has one; and the root that holds the receipt, by its path at that time and its id. The transition is archived, excluded, restored or deleted. The posture is `observed` for a deletion that a scan recorded, and `performed` otherwise. The receipt of an `apply` also states whether the origin files remain. Where the trail states the transition of a decision, the trail shall state the transition that the receipt of that decision states, or, for a decision without a receipt on disk, the transition that a receipt of that decision would state. Where the trail states the posture of a decision, the trail shall state the posture that the receipt of that decision states, or, for a decision without a receipt on disk, the posture that a receipt of that decision would state. | CANON-Q5; O3 |
| CORE-28 | Canon shall write a receipt in a `.canon-ledger/` directory inside a root. Canon shall name the file of the receipt after the id of the decision, in six digits, and the command, so that the earlier decision that a receipt gives for a source leads to the file of the earlier receipt. | CANON-15, CANON-Q5 |
| CORE-29 | The layout setting shall decide the place of the receipt of an `apply`. Under `Central` the receipt is in the `.canon-ledger/` directory at the top of the archive root, at the path that mirrors the directory of the destination (`output.base_dir` of the manifest). Under `Alongside` it is in a `.canon-ledger/` directory inside the directory of the destination, beside the content. The receipt of an exclusion or of a deletion is at the top of the `.canon-ledger/` directory of its root under either layout. | CANON-10 |
| CORE-30 | Where the configuration sets no recording mode, Canon shall use `Full`. Where it sets no layout, Canon shall use `Central`. The default ledger root (CANON-16) is the archive root with the lowest id that is not suspended. | CANON-11, CANON-16 |

### The index of past transfers

| Id | Requirement | Derived from |
|---|---|---|
| CORE-31 | For each `apply` whose decision is recorded, Canon shall write to the index of past transfers, per source root, origin directory and destination directory: the number of files, the number of bytes, and whether the origin files remain. It shall write these rows also where no receipt is written. | K2, O3; CANON-11 |
| CORE-32 | The rows that a rebuild writes for a decision from its receipt shall equal the rows that an `apply` writes for the same transfers. | CANON-15; K2 |
| CORE-33 | When Canon writes the rows of a decision again, it shall replace all rows of that decision in one transaction. | K2: a file counted twice |
| CORE-34 | For a decision that has rows in the index of past transfers, a rebuild shall rebuild rows only for the roots that those rows refer to and that are in the index. The rebuild shall keep every other row of the decision unchanged, and shall assign no file of the decision to another root, also where that root is at, above or below the path of a removed root. For a decision that has no rows, a rebuild shall match the receipt by path against the roots in the index. | K2; CORE-22 |
| CORE-35 | A rebuild shall report each `apply` decision in exactly one class: indexed; already current; skipped; no receipt; unreachable; malformed. The class is skipped where every root that the rows of the decision refer to has left the index. The class is unreachable where the receipt of the decision cannot be read at this time. The class is malformed where the receipt of the decision fails an integrity check. The rows of a skipped decision stay unchanged. | K2; CANON-Q4 |

### Files

| Id | Requirement | Derived from |
|---|---|---|
| CORE-36 | When Canon moves a file to another storage device, Canon shall remove the origin only after all of these hold: the copy was synchronized to storage through the file handle that wrote the copy; the copy has the length of the origin; the length and the modification time of the origin are the same as before the copy. | R1, R2: a file is lost |
| CORE-37 | If a check of CORE-36 fails, or the removal of the origin fails, then Canon shall remove the copy that this move created and leave the origin in place. If the origin no longer exists, then Canon shall keep the copy. | R1, R2 |
| CORE-38 | When Canon copies a file, it shall synchronize the copy to storage. If the synchronization reports an error, then the copy fails. | R1; context of use: network share |
| CORE-39 | On Unix, Canon shall give a copy the modification time and the permissions of its origin. It shall set the modification time so that a pending update by the server of a network share does not replace it. | R1; context of use: network share |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion | Refined by |
|---|---|---|---|---|
| CORE-Q1 | Reliability – Fault tolerance | Invariant: a move shall not remove an origin whose copy is not verified. | At every moment of a move to another storage device, and after a failure of any step, the origin is in place or a copy that passed the checks of CORE-36 is at the destination. | CORE-36, CORE-37 |
| CORE-Q2 | Isolation (ACID). ISO/IEC 25010 has no sub-characteristic for it. | While a process writes the rows of a decision in the index of past transfers, a concurrent reader shall see either all earlier rows of that decision or all new rows. | A read of the trail during a rebuild counts no file of a decision twice and omits none. | CORE-33 |
| CORE-Q3 | Reliability – Faultlessness | Canon shall shorten text only at a boundary between characters. | Shortening a text with multi-byte characters at any length ends without abnormal termination. | — |

## Constraints

| Id | Constraint | Rationale |
|---|---|---|
| CORE-C1 | Core depends on no component. A test in core references no component. | Core is the base that every component relies on. It stops being that when it depends on one of them. |
| CORE-C2 | Core holds code on one of three grounds: the product-level specification or this specification gives the code to core; the code is a primitive of database access (CANON-C7); or two or more components each use the code to compute a result of their own. On the first two grounds the number of components that use the code does not decide. Other code that one component uses is in that component. A finished result that one component computes and another uses stays in the component that computes it. | CANON-C6, CANON-C7. The place of code follows what the code is. The number of its users decides only where nothing else does. A rule that waits for a second user depends on someone who sees both users. The separation of components makes that rare. |

## Known limitations (accepted risks)

- The check of CORE-10 reads names only. A symbolic link below the directory can lead outside
  it.
- A move to another storage device does not read the copy back. It compares lengths and
  modification times.
- A write that fails partway, and a plain copy whose synchronization fails, leave their file at
  the destination. The origin stays in place.
- The synchronization of a plain copy reports a late write error. It does not prove that the
  data reached the storage medium.
- CORE-39 is verified for one client and one server of a network share only. Where the
  synchronization of a move falls back to the plain form, the server can replace the
  modification time.
- An archive copy that was moved after the `apply` is linked to no transfer. Its origin is shown
  as covered.
- A rebuild of a decision that has no rows in the index of past transfers can assign the
  decision to a root that was added later at the path of its origin root. A row that an earlier
  rebuild assigned in this way is kept.
- An index that gave one id to two roots is not repaired. An id is unique within one index only.
- A path of a recorded scope is not cleaned: a `..` in it is matched literally.

## Interfaces

- Core has no command. `canon ledger reindex` runs the rebuild of the index of past transfers.
- Every component depends on core.
- Files: receipts in `.canon-ledger/` directories; the settings `ledger.recording`,
  `ledger.layout` and `ledger.root` in `config.toml` in the Canon home.

## Architecture decisions

| Id | Decision | Rationale |
|---|---|---|
| D1 | Path resolution has two parts. The domain layer matches a path against the known roots. The operations layer asks the index for the part below the root and, where no root matches, the file system. | Path matching and scope resolution are testable with known input, without a database or a disk. |
| D2 | Where every place of a scope, given or the working directory by default, is on a suspended root, scope resolution returns a result of its own kind and no resolved scope. That result holds the suspended roots. Each caller handles that kind of result as a case of its own. A place on a suspended root that is given beside other places is held by the resolved scope as a path that was left out. | A resolved scope with no path means all roots. A place on a suspended root must not be read as all roots, and a caller must not find out again whether a root is suspended. |
| D3 | The receipt writer writes any body and reads no part of it. Each command defines the body of its receipt in its own component. Core derives `[meta]` from the kind of the receipt. | The form of a receipt body stays local to its command, and no writer states a transition or a posture of its own. |
| D4 | The command decides which terminal status and which summary an outcome gets. Core decides only the status `refused`. | Only the command knows its results. A refusal always has the same form: no counts and no receipt. |
| D5 | Where a command records its decision outside its transaction and an error ends the command, the terminal status is written after the transaction is rolled back, outside that transaction. | A status written inside the transaction is rolled back with it, and the decision keeps `started` for a run that reached its last step. |
| D6 | A panic writes no terminal status. | A write to the database while the process unwinds can turn the panic into an abort. |
| D7 | One function builds the rows of the index of past transfers, for `apply` and for the rebuild. | CORE-32 holds by construction and not by the agreement of two implementations. |
| D8 | The id of a new root is one above the highest of: the ids of the roots, every id of a root that a record in the index holds, and a mark that is written before a root is removed. | Under the recording mode `Off` no record holds the id of a removed root. The mark keeps it. |
| D9 | One sentence that the screen shows is composed in the domain layer of core: the sentence that states that a root is suspended and gives the command that unsuspends it. This deviates from CANON-C9, which puts text that only the screen shows in the interface layer. Its form is `<root> suspended — <verb>: <what> · <command>`, with or without the verb part. The command that unsuspends a root is spelled in the same place and nowhere else. Every other sentence about suspended roots is composed by the component that shows it, with the command taken from core. | Operations and the interfaces of several components state this sentence. With more than one place that composes it, the wordings would differ. |
| D10 | One place in the domain layer of core reads the current time, and one place reads the time zone of the machine. This deviates from CANON-C4, which keeps input out of the domain layer. Reading the clock or the time zone of the machine is input. All other code takes the current time and the time zone from there and reads neither itself. No test reads the time zone of the machine. A test that needs a fixed current time sets it. | A second reader is a second derivation of the current time or of the user's zone. |
