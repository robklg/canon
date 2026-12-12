# roots

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of roots. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Roots lists the roots of the index, and changes what the index holds about a root as a whole.
It sets the comment of a root. It suspends a root and unsuspends it (register: Suspension). It
removes a root from the index. The user relies on roots in three ways. The list shows which
roots the index holds, and gives the id and the path by which the user refers to a root in
another command. `roots suspend` and `roots unsuspend` are the only control over whether a
root is suspended. `roots rm` takes a root out of the index without a book.

Roots realizes the user tasks O4 (together with `coverage` and `sweep`) and L4 of the user
story map (`product/MAP.md`). It serves R4 through `--reason`, and O3 through the decisions
that stay in the index after a removal. The removal also serves L2: the release of
`roots retire` performs it (ROOTS-D2). The comment of a root serves L1: the readiness review
shows it.

A root is added by `scan --add` (SCAN-23). `roots story` belongs to the component `story`.
`roots retire` and `roots retired` belong to the component `retire`.

Terms used on this page:

- **Root specifier**: the form in which a command takes one root. `id:<N>` refers to the root
  that has the id N. `path:<path>` refers to the root whose path is the given path. The user
  documentation calls the form a root specification ("Root Specs").
- **Selected roots**: the roots that the arguments of `canon roots` select, before suspension
  is taken into account (ROOTS-5, ROOTS-6).
- **Comment**: one text that the user sets on a root.
- **Removal**: the operation that takes a root out of the index (ROOTS-13).
- **A root that has a book**: a root for which `roots retire` bound a book and did not release
  the root. The book is on the shelf, and the index still holds the root.

## Context of use (ISO 9241-11)

- The index holds several roots, and the user chooses the root to work on next (O4).
- The user returns after weeks, and no longer knows which roots the index holds or which of
  them are suspended.
- The storage of a root is detached, or the user discarded it.
- Another command stated that a root is suspended and printed the command that unsuspends it.
  The user runs that command as printed.
- The user suspends a root of either role that Canon must not act on for now (L4).
- The user removes a root for which no book is wanted, or for which `roots retire` cannot bind
  a book because no archive root exists.
- The user removes a root that has a book.
- The user removes a root in order to add the directory again with the other role.
- A directory at the path of a removed root is added as a root later.
- A removal terminates abnormally.
- Several Canon processes run concurrently.

## Functional requirements

Every requirement in these tables has priority Must have.

### The root that a command is given

| Id | Requirement | Derived from |
|---|---|---|
| ROOTS-1 | `roots rm`, `roots comment`, `roots suspend` and `roots unsuspend` shall take the root as a root specifier. A `path:` specifier whose path lies below a root refers to no root. | L4; CORE D9; CANON-5, which holds for the path of a root specifier; the user documentation ("Root Specs": "By exact path"). Other commands print `canon roots unsuspend path:<root>` where they state that a root is suspended. Prevents a printed command that does not run, and a command that suspends or removes a whole root when the user gives a directory inside the root. |
| ROOTS-2 | Roots shall look for the root of a root specifier among all roots of the index, suspended or not. If the index holds no root for the root specifier, then roots shall refuse the command and state that the index holds no root for the root specifier. Roots shall not make that statement about a root that the index holds. | L4; register: Suspension ("never a false 'empty'"). Prevents the statement that no root exists at a path where the user suspended a root, and a `roots unsuspend` that cannot find the root that it is given. |
| ROOTS-3 | No command of roots shall require that the directory of a root exists or can be read. | CORE-2; register: Suspension (suspension "says nothing about whether the root's directory can be found right now"); the user documentation ("Commands that read the index work with the storage detached. `scan` and `apply` need it online"); context of use: the storage is detached or discarded. Prevents a root whose storage is gone from staying in the index because the user can neither remove nor suspend the root. |

### The list

| Id | Requirement | Derived from |
|---|---|---|
| ROOTS-4 | `canon roots` shall print one line for each root that it lists. The line gives: the id of the root, the role of the root, the number of present sources on the root, the time of the last scan of the root, the path of the root, and the comment of the root where the root has one. Where the index holds no last scan for the root, the line says that the root was never scanned. | O4; register: Source ("a file on disk"); CORE-11 (an excluded source is a present source); the user documentation ("List all roots with file counts and last scan time", and the example output). The id and the path are what a root specifier takes. Prevents a list from which the user cannot refer to a root in the next command, or cannot tell two roots apart. |
| ROOTS-5 | When the user gives no path, the selected roots shall be all roots of the index, whatever the working directory is. | O4; the user documentation ("List all roots"). `canon roots` takes no scope (Interfaces), so CANON-1 does not give it the working directory. O4 compares roots. Prevents a list of one root for a user whose working directory is inside that root. |
| ROOTS-6 | When the user gives a path, the selected roots shall be the roots whose path is at or under the given path (CORE-1). `canon roots` shall accept a path that is under no root. | O4; CORE-1; the user documentation ("List roots at or beneath a specific path"). Roots do not contain each other, so a root can lie below the given path only where the given path is under no root. Such a path is the mount point of a storage device that holds several roots. A path that lies below a root selects no root. Prevents the refusal of a path that is under no root, which is the path that the user gives to list the roots beneath it. |
| ROOTS-7 | Without `--suspended`, `canon roots` shall list the selected roots that are not suspended, and no suspended root. With `--suspended`, `canon roots` shall list the selected roots that are suspended, and no other root. | L4; register: Suspension (suspension takes a root "out of view"; Canon "lists it when asked"); the user documentation ("A suspended root is hidden from `canon roots` (use `--suspended` to list only suspended roots)"). Prevents a suspended root from returning in every list, and a suspended root that the user can no longer find. |
| ROOTS-8 | If `--suspended` is not given, at least one root is selected, and every selected root is suspended, then `canon roots` shall state for each selected root that the root is suspended, and shall give the command that unsuspends the root (CORE D9). `canon roots` shall not state that the index holds no root. | L4; register: Suspension ("never silence, never a widened view, never a false 'empty'"); CORE D9; CANON-19, which holds where the given path is the path of a suspended root; the user documentation ("When `canon roots` finds only suspended roots, it lists each one as suspended"). Prevents an empty list that reads as an index without roots, after which the user adds a directory again that is already a root. |

### The comment

| Id | Requirement | Derived from |
|---|---|---|
| ROOTS-9 | When the user gives `roots comment` a root that is not suspended and a text, roots shall set the comment of the root to that text, in place of an earlier comment. When the user gives `roots comment` a root that is not suspended and no text, roots shall remove the comment of the root. | O4, L1; register: Suspension, which holds for a suspended root; the user documentation ("Set a comment on a root (omit text to clear)"). The list and the readiness review show the comment. Prevents a comment that the user cannot correct or take back. |

### Suspension

| Id | Requirement | Derived from |
|---|---|---|
| ROOTS-10 | When the user runs `roots suspend` on a root that is not suspended, roots shall make the root suspended. When the user runs `roots unsuspend` on a suspended root, roots shall make the root not suspended. Both commands accept a root of either role. | L4; register: Suspension; CANON-16 and CORE-30 (an archive root can be suspended). The register states what every command does with a suspended root. Prevents a root that the user cannot take out of reach, or cannot bring back. |
| ROOTS-11 | If the root given to `roots suspend` is already suspended, then `roots suspend` shall change nothing, state that the root is already suspended, and end with the exit status zero. If the root given to `roots unsuspend` is not suspended, then `roots unsuspend` shall change nothing, state that the root is not suspended, and end with the exit status zero. | L4, O3; CANON-7 (no decision where the plan of a command holds no item) and ROOTS-D1. The state that the user asked for holds already. Prevents an error for a command whose aim is met. |
| ROOTS-12 | The decision of `roots suspend` and the decision of `roots unsuspend` shall record no counts. `roots suspend` and `roots unsuspend` shall accept `--reason`. | L4, R4, O3; CANON-7 and CANON-8, which give the decision and its scope, the root; CORE-24, which requires the counts of a decision, and to which this requirement is an exception. Each of the two commands changes the root as a whole and has no per-item outcome to report. A note cannot be added at a place on a suspended root, so the reason of the decision is where the user records why the root is suspended, and the trail of the root shows that reason. Prevents a suspension whose reason has no place, and counts for a command that has no per-item outcome. |

### Removal

| Id | Requirement | Derived from |
|---|---|---|
| ROOTS-13 | When the user confirms `roots rm`, or gives `--yes`, roots shall remove from the index: the root, the sources of the root, the facts stored on those sources, and the notes at locations on the root. | The user documentation ("Removing a root removes its sources, facts, and notes from the database, and deletes no files on disk"); register: Suspension (the facts of content belong "to the content, not to any one copy"). Prevents sources, facts or notes that stay in the index for a root that the index no longer holds. |
| ROOTS-14 | The removal shall remove no decision and no row of the index of past transfers. | O3, K2; CORE-26, which keeps the path of the root in the scope of each decision; CORE-34, CORE-35; the user documentation ("The earlier root's decisions stay in the trail"; "A row stays readable after its source root is removed"). After a removal without a book, the decisions are the only record of what was done on the root. Prevents a trail that loses that record, and archived content whose origin can no longer be stated. |
| ROOTS-15 | Before `roots rm` asks for confirmation, `roots rm` shall state whether the root has a book. Where the root has no book, `roots rm` shall state what the removal removes from the index, and shall give the command that retires the root (`canon roots retire`). Where the root has a book, `roots rm` shall state the path of the book. `roots rm` shall not refuse the removal, and shall require no acknowledgement, for the reason that the root has no book. `--yes` skips these statements and the question, and skips no check. | CANON-18, which states the content of a confirmation only for a command that takes a scope; register: Book, and the rule of the register that a metaphor comes with the path that it refers to; the user documentation ("If you don't want a book, `canon roots rm` deletes the root's index outright"). The statement informs the user, and the user decides. Prevents a removal by a user who did not know that the story of the root is lost without a book, and a removal that Canon blocks although the user wants no book. |
| ROOTS-16 | If the root given to `roots rm` is suspended, then `roots rm` shall refuse before it makes a statement of ROOTS-15 or asks for confirmation, and shall change nothing and record nothing. `--yes` does not skip this refusal. | L4; register: Suspension ("Any other act that is given a place on a suspended root is rejected, and the message says which root is suspended and how to unsuspend it"); CANON-19; CORE D9; the user documentation ("Rejected by name before any plan or confirmation, so `--yes` and `--dry-run` state it too. Nothing is written"). Prevents the removal of a root that the user took out of reach. |
| ROOTS-17 | In the decision of `roots rm`, the count of items attempted shall be the number of sources that the index held for the root when `roots rm` made its plan. The count of items completed shall be the number of sources that the removal removed. `roots rm` shall accept `--reason`. `roots rm` shall write no receipt. | R4, O3; CANON-7 and CANON-8, which give the decision and its scope, the root; CANON-9: a removal gives no source a fate; CORE-24; the user documentation ("Removal is recorded as a decision; add `--reason` to say why the root is going"). Prevents counts that do not say how much the removal took out of the index, and a receipt that lists removed sources as deleted files. |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion | Refined by |
|---|---|---|---|---|
| ROOTS-Q1 | Atomicity and isolation (ACID; AD-2, CANON-Q3). ISO/IEC 25010 has no sub-characteristic for them; the nearest is Reliability – Recoverability. | A run of `roots rm`, `roots suspend` or `roots unsuspend` shall make its change and record its decision with a terminal status, or change nothing and record nothing. | After a failure or a kill at any point, either the index holds the root as before and no decision of the run exists, or the change is complete and the decision has a terminal status. No decision of these commands has the status `started`. At no moment does another Canon process find a source, a fact or a note of a root that the index does not hold. | ROOTS-10, ROOTS-13, ROOTS-D2 |
| ROOTS-Q2 | Functional suitability – Functional correctness | Invariant: whether a root is suspended shall change only through `roots suspend` and `roots unsuspend`. | After every sequence of commands, a root of the index is suspended exactly where the last of `roots suspend` and `roots unsuspend` that took effect on the root is a `roots suspend`. No other command, and no flag of another command, makes a root suspended or not suspended. | ROOTS-10, ROOTS-11 |

## Constraints

| Id | Constraint | Derived from |
|---|---|---|
| ROOTS-C1 | Frame condition: roots shall not create, change or delete anything in the directory of a root. The receipts in the ledger directory (`.canon-ledger/`) of a removed root stay in that directory. | The user documentation ("deletes no files on disk"; "the storage's deletion receipts stay on the storage"); ROOTS-3. Prevents the loss of a file through a command that changes the index. |

## Known limitations (accepted risks)

- `roots rm` binds no book and writes no receipt. After the removal, the notes of the root are
  gone, and content of the root that no decision acted on has no record.
- The receipts of deletions in the ledger directory of the removed root stay on the storage of
  the root. Only a retirement gathers them into a book.
- The trail of a path does not show the decisions of a removed root at that path. `canon trail
  --global --all` and a view by date show them.
- A directory that is added again at the path of a removed root is a new root with a new id
  (CORE-22). The story of the new root starts empty, and the facts that were stored on the
  sources of the removed root must be imported again.
- The role of a root cannot be changed. The user removes the root and adds the directory again
  with the other role.
- The list gives the number of present sources of a root, and not the number of unresolved
  sources. The readiness review of `roots retire --dry-run` gives that number (the gap of L3
  on the map).
- The number of sources that the decision of `roots rm` records as attempted is the number at
  the time of the plan. Another Canon process can change the sources of the root before the
  removal. The decision records both numbers (ROOTS-17).

## Interfaces

- Commands: `canon roots [<path>] [--suspended]`, `roots comment <root> [<text>]`,
  `roots suspend <root>`, `roots unsuspend <root>` and `roots rm <root> [--yes]`. `<root>` is
  a root specifier. `roots suspend`, `roots unsuspend` and `roots rm` take `--reason`.
- `canon roots list` is `canon roots` (CANON-22).
- `canon roots` takes no scope. CANON-1 to CANON-6 and CANON-21 state requirements on a
  command that takes a scope.
- The register (Suspension) states what a command does at a place on a suspended root. The
  user documentation lists the commands (`docs/src/commands/roots/roots.md`, the table "At a
  suspended place").
- Roots states how a root becomes suspended (ROOTS-10), how the list shows suspended roots
  (ROOTS-7, ROOTS-8), and what `roots rm` does with a suspended root (ROOTS-16). For
  `roots comment` the register holds without an addition.
- CORE D9 states the sentence that says that a root is suspended, and the command that
  unsuspends a root. ROOTS-1 and ROOTS-2 keep that command valid.
- The removal keeps what CORE-22 needs: the id of a removed root is given to no later root.
- Whether a root is suspended, and whether a path is at or under the path of a root, are
  meanings that every component depends on. Their owner is `core` (CANON-C8, CANON-C5). Roots
  needs no domain layer of its own.
- Roots depends on `core`. The release of `roots retire` uses the removal (ROOTS-D2).

## Architecture decisions

| Id | Decision | Rationale |
|---|---|---|
| ROOTS-D1 | Each effectful command of roots makes its checks before it records the decision. The checks are: the index holds the root; for `roots rm`, the root is not suspended; for `roots suspend` and `roots unsuspend`, the root is not already in the state that the command gives it. | A decision exists only for a command that changes something. A refusal and a command that finds its aim met leave no decision in the trail. |
| ROOTS-D2 | The removal is one operation. `roots rm` and the release of `roots retire` both use it, each under its own decision and in its own transaction. | CANON-C8; AD-2. With two implementations, a removal without a book and a removal after a book could take different things out of the index, and no test would fail. |
