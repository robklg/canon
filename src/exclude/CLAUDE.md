# exclude

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of exclude. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Exclude sets and restores exclusions (register: Exclusion). An exclusion dismisses content from
consideration and destroys nothing. Exclude works at two levels: it excludes one source at its
path, or an object. The object is the content in every source that holds it. Exclude records
each change as a decision, with a receipt where CANON-9 to CANON-11 require one. The user relies
on exclude twice. Excluded content counts as resolved, so a wrong exclusion can lead the user to
discard storage that holds content that was never archived. And `exclude duplicates` decides
which copy of a content stays in consideration.

Exclude realizes the user tasks T2 and R3 of the user story map (`product/MAP.md`), and serves
the flow requirement X3.

Terms used on this page:

- **Source-level exclusion**: the exclusion of one source. Other sources of the same content
  are not affected.
- **Object-level exclusion**: the exclusion of an object.
- **Excluded**: a source is excluded where it has a source-level exclusion or its object has an
  object-level exclusion.
- **Restore**: to remove an exclusion. The transition is restored.
- **Single target**: one source, given by the path of its file or by `--id`, or one object,
  given by the path of a file or by `--hash`.
- **Plan**: what a command will change, as Canon shows it before it acts.
- **Preferred path**: the path given with `--prefer` to `exclude duplicates`.
- **Kept copy**: a present source that is at or under the preferred path and is not excluded.

## Context of use (ISO 9241-11)

- The user dismisses the content of a location after a survey or a comparison (O1, T5), by a
  filter over thousands of sources or by the path of one file.
- The storage of the sources is detached. The user works from the index.
- No archive root exists yet, or every archive root is suspended.
- The same content has copies on several roots, some of them suspended, and in the archive.
- A scope holds empty files and sources that have no content hash.
- The user runs the command from a script, with `--yes`.
- The user returns later to find what was excluded and why (O3), or to restore it.
- Another Canon process changes the index while exclude waits for the confirmation.

## Use case T2: exclude content that is not worth keeping

**Primary actor**: the user.

**Stakeholders and interests**:

- The user wants content out of consideration without destroying it, and wants to undo the
  dismissal later. Excluded content counts as resolved in the readiness review of a root (L1).
  Where the user did not intend the exclusion of a source, that exclusion can end in the loss
  of a file.
- The user who returns to a location wants the decision, its reason and the sources it
  changed (O3).

**Preconditions**: the sources have been scanned (G1, G2). For an object-level exclusion they
have a content hash.

**Minimal guarantee**:

- MG1: Canon creates, changes and deletes nothing in a root, except the receipt (EXCLUDE-C1).
- MG2: a run is atomic (EXCLUDE-Q1).
- MG3: Canon changes the exclusion only of the sources in the plan, or of the objects in the
  plan.
- MG4: every exclusion can be restored (EXCLUDE-Q3).

**Success guarantee**:

- SG1: each selected source, or each source of each selected object, is excluded.
- SG2: a decision records the command, the scope, the reason where given, and the summary that
  Canon printed.
- SG3: a receipt in the archive ledger root lists each source. Where Canon writes none by the
  user's choice or for want of an archive root, the decision records why (CANON-17). Where the
  write failed, Canon stated a warning (CANON-11).

**Trigger**: the user judges that content is not worth keeping and runs `canon exclude set`.

**Main success scenario**:

1. The user runs `canon exclude set [<path>…] --where <filter>`, with or without `--reason`.
2. Canon resolves the scope, checks each path and type checks the filter. The checks of a path
   are: under a root, the root not suspended, known sources.
3. Canon selects the sources.
4. Canon shows the plan: the scope, the number of sources, the number per root, and the lines
   that the filter requires (EXPR-23, EXPR-24). It asks for confirmation.
5. The user confirms.
6. Canon excludes the sources and records the decision, in one transaction.
7. Canon writes the receipt in the archive ledger root and prints the summary.

**Extensions**:

- 1a. The user gives the path of one file, or `--id`: Canon excludes that one source and asks
  no question.
- 1b. The user runs `exclude set-object` with a file, with `--hash`, or with a scope and a
  filter: Canon shows the objects and the number of present sources that hold them, on every
  root, and changes nothing. With `--yes` it excludes the objects.
- 1c. The user gives `--dry-run`: Canon stops after step 4, asks nothing and records nothing.
- 1d. The user gives `--yes`: Canon asks no question.
- 1e. The user restores: `exclude clear` follows the same steps for source-level exclusions,
  and `exclude clear-object <hash>` restores one object.
- 2a. A given path, or the source given by `--id`, is on a suspended root: Canon says which
  root is suspended and how to unsuspend it. Where other given paths remain, Canon leaves that
  path out of the scope, states that path (CANON-4), and proceeds with the others (register:
  Suspension). Otherwise it refuses the command.
- 2b. Canon cannot interpret the filter: Canon refuses the command (CANON-26).
- 3a. The selection is empty: Canon says so and records no decision (CANON-7).
- 3b. `set-object` selects empty sources or sources without a content hash: Canon leaves them
  out and states their numbers. `set-object` with the path of one empty file is refused
  (CANON-23).
- 5a. The user declines: Canon changes nothing and records nothing.
- 6a. A root of the plan was suspended after step 3: Canon refuses and changes nothing.
- 6b. A write fails: Canon changes nothing and records no decision.
- 7a. No archive root exists, every archive root is suspended, `--no-receipt` is given, or the
  recording mode is `Records`: Canon writes no receipt, and the decision records the reason
  (CANON-17).
- 7b. Canon cannot write the receipt: the exclusion stays, and Canon states a warning
  (CANON-11).

## Use case R3: keep one copy of each duplicate

**Primary actor**: the user.

**Stakeholders and interests**:

- The user wants one copy of each content to stay in consideration, at the place that the user
  prefers, so that a manifest can be generated (R1). The other copies are dismissed, not
  destroyed. A source that is excluded while no copy is kept leaves its content out of the
  archive without notice.

**Preconditions**: the scope and the preferred path have been scanned (G1, G2).

**Minimal guarantee**:

- MG1: Canon excludes a source only where the same content has a kept copy.
- MG2: Canon excludes no source at or under the preferred path.
- MG3: Canon excludes no source as a duplicate on the evidence of empty content or without a
  content hash.
- MG4: the minimal guarantee of T2 holds.

**Success guarantee**:

- SG1: every selected source that is outside the preferred path, is not empty, has a content
  hash, and whose content has a kept copy, is excluded.
- SG2: Canon stated the numbers of sources that it left unchanged, as EXCLUDE-10 requires.
- SG3: the decision and the receipt are as in T2.

**Trigger**: `cluster generate` stops on duplicates in a selection (X3), or a survey shows
that two locations hold the same content, and the user runs `canon exclude duplicates`.

**Main success scenario**:

1. The user runs `canon exclude duplicates <scope> --prefer <path>`, with or without a filter.
2. Canon checks both paths: under a root, the root not suspended, known sources.
3. Canon selects the sources and decides for each by its content (EXCLUDE-9).
4. Canon shows the plan: the scope, the number of sources to exclude, the number per root, and
   the number of sources left unchanged by reason. It asks for confirmation.
5. The user confirms.
6. Canon excludes the sources, records the decision and writes the receipt (T2, steps 6 and 7).
7. The user generates the manifest again.

**Extensions**:

- 2a. A path is under no root or has no known sources, also where it is a root: Canon refuses
  (CANON-2, CANON-6).
- 2b. A path is on a suspended root: Canon refuses.
- 3a. A content has no kept copy, for example where all its copies are in one directory: Canon
  leaves those sources unchanged and counts them. The user gives another preferred path, or
  excludes single sources (T2-1a).
- 3b. A source is empty or has no content hash: Canon leaves it unchanged and counts it.
- 4a. No source is to be excluded: Canon states the counts and records no decision.
- 4b. `--dry-run`, `--yes` and a declined confirmation are as in T2.
- 6a. A root of the plan, or the root of the preferred path, was suspended after step 3: Canon
  refuses, changes nothing and records no decision (EXCLUDE-15).

## Functional requirements

Every requirement in these tables has priority Must have.

### Levels and selection

| Id | Requirement | Derived from |
|---|---|---|
| EXCLUDE-1 | `exclude set`, `exclude clear` and `exclude duplicates` shall change source-level exclusions only, and only of the sources in their plan. They shall change no object-level exclusion and no other source of the same content. | T2; the user documentation: two levels. Prevents the dismissal of one file from dismissing its copies elsewhere. |
| EXCLUDE-2 | `exclude set-object` shall exclude the object. Every source of the object is then excluded: on a source root and on an archive root, present or deleted, and a source of that content that a later scan indexes. | T2; register: Exclusion ("an object everywhere"); the user documentation. Prevents content that the user dismissed everywhere from returning to consideration with each copy that is found later. |
| EXCLUDE-3 | Where `exclude set`, `exclude duplicates` or `exclude set-object` selects by a scope or a filter, it shall select sources on source roots only. A scope shall not offer a source on an archive root for exclusion. | T2. A scope never offers the archive itself for dismissal. Prevents content from being selected for dismissal through its copy in the archive. |
| EXCLUDE-4 | When the user gives `exclude set` the path of one file or `--id`, exclude shall exclude that one source. The source can be on a source root or on an archive root. | T2-1a. The acceptance of a source on an archive root is deliberate: EXCLUDE-3 limits only a selection by a scope or a filter. |
| EXCLUDE-5 | Exclude shall decide from the index, and not from the disk, whether a given path is one source or a directory. It shall give the same result whether the storage of the sources is attached or not. | AD-4: an exclusion is decided from the index, also while the storage of the source is detached. A check on the disk takes every path that it cannot see as a directory. Prevents the path of one file from being taken as a directory once its storage is detached. |
| EXCLUDE-6 | `exclude clear` shall select the sources that are at or under the scope, match the filter and have a source-level exclusion, on source roots and on archive roots, and shall restore them. It shall change no object-level exclusion: a source whose object is excluded stays excluded. | Register: Exclusion ("it can be restored"); the user documentation: two levels, and the object level has a command of its own (EXCLUDE-7). What `exclude set` can reach, `exclude clear` must be able to undo. Prevents an exclusion that cannot be restored, and a restoration in one scope that returns content that the user dismissed everywhere. |
| EXCLUDE-7 | `exclude clear-object <hash>` shall restore the object-level exclusion of that object and shall change no source-level exclusion. `exclude list-objects` shall list every excluded object with its full content hash. | The user documentation: `clear-object` takes the full hash as `list-objects` prints it; CANON-26; register: Exclusion ("it can be restored"). Prevents an object-level exclusion that the user cannot find or cannot undo. |

### Empty content and duplicates

| Id | Requirement | Derived from |
|---|---|---|
| EXCLUDE-8 | Where `exclude set-object` selects by a scope or a filter, it shall leave out each empty source and each source without a content hash, shall state in the plan the number of empty sources and the number of sources without a content hash, and shall state the number of empty sources also when it executes. An empty source that has no content hash counts as empty only. | CANON-23, CANON-Q4; the contentless law: every empty file shares one object; register: Contentless ("stated, never silent"). The order of the two reasons is that of EXCLUDE-10 and CORE-11: empty before no content hash. Prevents one filter from dismissing every empty file on every root, a source from being dropped without notice, and two numbers whose sum exceeds the number of sources left out. The user who gives `--yes` sees no plan. |
| EXCLUDE-9 | `exclude duplicates` shall exclude a selected source only where the source is outside the preferred path and its content has a kept copy. It shall exclude no source at or under the preferred path. | R3, R3-MG1; register: Suspension (a copy on a suspended root never justifies a dismissal; EXCLUDE-14 refuses a preferred path there). Prevents the exclusion of the last copy that is in consideration. |
| EXCLUDE-10 | `exclude duplicates` shall leave an empty source and a source without a content hash unchanged. It shall state in the plan the number of selected sources that it leaves unchanged, by the first reason that applies: at or under the preferred path, empty, no content hash, no kept copy. It shall state the number of empty sources in the summary as well. | CANON-23, CANON-Q4; Contentless: stated, never silent. A duplicate is a claim of identity, so an empty source is left out before the content hashes are compared. Prevents the exclusion of an empty file because another empty file exists, and a count of duplicates that hides what stays. |

### Confirmation

| Id | Requirement | Derived from |
|---|---|---|
| EXCLUDE-11 | When the plan of `exclude set`, `exclude clear` or `exclude duplicates` holds more than one source, exclude shall ask for confirmation (CANON-18), unless `--yes` is given. When the plan holds one source, it shall act without a question. With `--dry-run` it shall show the plan, change nothing and record nothing. | T2; CANON-18; the user documentation. Prevents the exclusion of many sources by a filter whose result the user did not see. One source that the user gave needs no question. |
| EXCLUDE-12 | `exclude set-object` shall show what it would exclude and shall change nothing, unless `--yes` is given. This holds for a file, for `--hash` and for a selection. | The user documentation: `set-object` defaults to a dry run. An object-level exclusion reaches copies outside the scope that the user gave, so the act needs an explicit flag. |
| EXCLUDE-13 | `exclude set-object` shall state the number of objects and the number of present sources that hold them, on every root. Where sources on suspended roots are among these present sources, it shall state `of which N on suspended roots` directly under the number of present sources. It shall make each of these statements both in the plan and when it executes. | Register: Suspension (the act applies to copies on suspended roots, and Canon counts them where leaving them out would mislead; a deleted file contains nothing); the user documentation ("Reach every copy of the content, and state how many are on suspended roots"). The count on suspended roots is a share of the number of sources and reads as one only directly under it. Prevents a plan that shows the sources of the scope while the act reaches every copy. The user who gives `--yes` sees no plan. |

### Suspended roots

| Id | Requirement | Derived from |
|---|---|---|
| EXCLUDE-14 | Exclude shall make the check for a suspended root (register: Suspension) for every place that a command is given: a path, the source given by `--id`, the file given to `set-object`, and the scope and the preferred path of `exclude duplicates`. It shall make the check before it shows a plan, also under `--dry-run`. | Register: Suspension; the user documentation: an act at a suspended place is rejected before any plan or confirmation, so `--yes` and `--dry-run` state it too. Prevents a plan for a root on which the act is refused, and a source from being reached by its id on a root that the user suspended. |
| EXCLUDE-15 | If a root that holds a source of the plan is suspended when exclude executes, then exclude shall refuse inside the transaction, change nothing and record no decision. This holds for a plan that `exclude set`, `exclude clear` or `exclude duplicates` selected by a scope or a filter. `exclude duplicates` shall refuse in the same way where the root of the preferred path is suspended when it executes. This requirement does not apply to a single target (EXCLUDE-D2), nor to `set-object` and `clear-object`, which reach suspended roots (EXCLUDE-2). | Register: Suspension (a copy on a suspended root "never justifies a dismissal"); CANON-Q3; AD-2 and EXCLUDE-Q1: the refusal is inside the transaction, and the rollback removes the decision with the changes. Prevents an act on a root that another process suspended between the plan and the execution, and a dismissal justified by a copy on such a root. |

### The record

| Id | Requirement | Derived from |
|---|---|---|
| EXCLUDE-16 | When exclude excludes or restores an object, it shall set the decision reference of every source of the object, present or deleted, on every root. The receipt shall list exactly those sources, each with the decision that the source referenced before, and shall mark the deleted ones. Exclude shall read the earlier references in the transaction that changes them. | The stamp set equals the receipt set: a receipt lists every source whose decision reference its decision set. CANON-9, CANON-13; AD-1. Prevents a decision reference that no receipt lists, which a rebuild of the index would lose, and a deleted file that returns without the record of its exclusion. |
| EXCLUDE-17 | Where exclude writes no receipt because no archive root exists or every archive root is suspended, the first line of the summary shall state that reason. The summary shall state no remedy. | CANON-14, CANON-17. The list of the trail shows the first line only. Nothing is blocked, and a later unsuspension does not write the receipt, so a remedy would mislead. |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion | Refined by |
|---|---|---|---|---|
| EXCLUDE-Q1 | Atomicity (ACID). ISO/IEC 25010 has no sub-characteristic for it; the nearest is Reliability – Recoverability. | A run of exclude shall make every change of its plan and record its decision, or change nothing and record nothing. | After a failure or a kill at any point, either no exclusion changed and no decision of the run exists, or every item of the plan changed and the decision has a terminal status. No decision of exclude has the status `started`. | EXCLUDE-15, EXCLUDE-D1 |
| EXCLUDE-Q2 | Isolation (CANON-Q3) | The receipt of a run of exclude shall list as excluded or restored exactly the sources whose decision reference the run changed. It shall give for each the reference that the source held when the run changed that reference. Both hold while other Canon processes change the index. A run on one source given by its path or by `--id` is excepted (known limitations). Exclude shall hold no write lock while it waits for the user. | A second process can write to the index while exclude waits at a confirmation. The receipt lists exactly the sources whose decision reference the run set, each with the reference that it held just before, also where another process changed, excluded or removed a source of the plan or of the object during the run. | EXCLUDE-16, EXCLUDE-D2 |
| EXCLUDE-Q3 | Functional suitability – Functional correctness | Invariant: every exclusion that exclude sets can be restored. | On roots that are not suspended, `exclude clear` with a scope that contains a source restores its source-level exclusion, and `exclude clear-object` with a hash that `list-objects` prints restores that object. | EXCLUDE-6, EXCLUDE-7 |

## Constraints

| Id | Constraint | Derived from |
|---|---|---|
| EXCLUDE-C1 | Frame condition: exclude shall not create, change or delete anything in a root, except a receipt file in the ledger directory (`.canon-ledger/`) of the archive ledger root. | Register: Exclusion ("nothing is destroyed"); AD-4; T2 |

## Known limitations (accepted risks)

- Exclude decides from the index and not from the disk (EXCLUDE-5). A file that changed or was
  deleted since the last scan is excluded, or counts as a kept copy, as the index records it.
- Between the check and the execution of a command on a single target, another process can
  change that source or object, or suspend its root. Exclude acts on what the check found.
- A kill between the commit and the write of the receipt leaves an exclusion and its decision
  with no receipt on disk, while the decision references that receipt.
- An exclusion with no archive root has no receipt. If the index is lost before the root is
  retired, the record of that judgment is lost.
- `exclude duplicates` has no rule for a content whose copies are all outside the preferred
  path, such as duplicates in one directory (the gap of R3 on the map).

## Interfaces

- Commands: `canon exclude set`, `exclude clear`, `exclude duplicates <scope> --prefer <path>`,
  `exclude set-object`, `exclude clear-object <hash>` and `exclude list-objects`. The user
  documentation states the flags.
- The lines under the count of a command that acts on a filter are requirements of expr
  (EXPR-23 to EXPR-25).
- What a command does with an excluded source is stated by the specification of that command.
- Exclude depends on `core` and `expr`.

## Architecture decisions

| Id | Decision | Rationale |
|---|---|---|
| EXCLUDE-D1 | One transaction per run holds the decision, its reference to the receipt, the changes of exclusion and of decision reference, and the terminal status of the decision. The receipt is written after the commit, outside the transaction. Where the write of the receipt fails, exclude removes that reference after the commit (CANON-17). | AD-2. A partial exclusion is never repaired: no scan changes an exclusion. A transaction that also held the write of a file would keep the write lock longer and protect nothing, because a file is outside the database. |
| EXCLUDE-D2 | The checks and the plan run before the transaction. The transaction opens after the confirmation. | The confirmation shows the result of the plan, and a lock held across a question would block every other process. The index can therefore change between the plan and the execution. EXCLUDE-15, EXCLUDE-16 and EXCLUDE-Q2 close that window where exclude would act on a suspended root, rely on a kept copy on a suspended root, or write a wrong receipt. R3-MG1 holds when exclude executes: a copy that another process excluded or recorded as deleted in that window is no kept copy. For a single target the window is accepted. |
| EXCLUDE-D3 | `exclude clear` selects its sources by a rule of its own (EXCLUDE-6). The rule is not an option of the shared selection. | The shared selection leaves excluded sources out by default, and these are the sources that a restoration must find. Only `exclude clear` asks for the sources that have a source-level exclusion. |
