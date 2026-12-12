# retire

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of retire. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Retire closes a source root that the user judges resolved (register: Retirement). It has three
functions.

- The readiness review states what the index holds about one root: what happened to the sources
  that the root ever had, and what stands on the root now. The review proves that a root is not
  ready for retirement. It never states that a root is ready.
- The retirement binds the story of the root into a book on the shelf, and then releases the
  root from the index. The user inspects the book between the bind and the release.
- The shelf listing lists the books on the shelf.

`canon roots retire` runs the readiness review and then the retirement. `canon roots retire
--dry-run` runs the readiness review alone. `canon roots retired` prints the shelf listing.

The user relies on retire when letting go of storage. After the release the index holds no
source of the root, and the user discards, erases or gives away the storage. The book is then
the only readable story of the root. A person reads the book without Canon, without the index
and without the storage.

Retire realizes the user task L2 of the user story map (`product/MAP.md`). It realizes the user
task L1 together with `roots story` of `story`. Through the shelf listing it serves the user
task L3, together with `coverage`. L1 and L2 are the last two user tasks of the journey J1.

Terms used on this page:

- **Readiness review**: what `roots retire` computes and prints about the root before it asks
  anything. With `--dry-run` it is all that the command does.
- **Resolution account**: the counts of the readiness review. It has two parts. The first part
  counts what happened to the sources over the whole history of the root (printed as `the story
  so far`). The second part counts the present sources by their standing (printed as `standing
  here now`).
- **Verdict**: the statement of the readiness review on whether it found a blocker. It is NOT
  READY, or it is the statement that the review found no blocker.
- **Points to weigh**: the statements of the readiness review about the quality of the record
  (printed under the heading `Facts to weigh`). They are no facts in the sense of the register.
- **Shelf**: the directory `retired/` at the top of the archive ledger root (register: Shelf;
  CANON-16, CORE-30).
- **Book**: a directory on the shelf that holds the bound story of one root (register: Book).
  The user documentation states its files and fields: the book format
  (`docs/src/reference/book-format.md`).
- **Compile directory**: the directory on the shelf in which retire writes a book before the
  book gets its name. A compile directory is no book.
- **Inspection window**: the time from the moment the book stands on the shelf until the user
  answers the second confirmation. With `--yes` it ends at once.
- **Entry**: one line of the file `inventory.jsonl` of a book. It stands for one source that the
  root ever had.
- **Fate word**: the value of the field `fate` of an entry. For a source that got a fate
  (register: Fate) it is that fate: `archived`, `excluded` or `deleted`. For every other source
  it is the standing of the source at the bind: `covered`, `contentless`, `present` for an
  unresolved source, or `missing_unexplained` for a missing source.
- **Archived from here**: the standing of a present source that an `apply` transferred to the
  archive (CORE-12).
- **Moved to the archive**: an `apply` moved the file from the root to the archive. The index no
  longer holds a source for the file at the root.
- **Missing**: a source that is no longer present and for which the index records neither a
  deletion that a scan observed nor an `apply` that moved the source to the archive.
- **The root's own ledger**: the `.canon-ledger/` directory in the root that is retired. It
  holds the receipts of the deletions on that root (CANON-10).
- **Gap**: something that a book ought to hold and does not hold.
- **Composed story**: the text of the file `story.md` as Canon composes it, before the user
  edits it.
- **Foreword**: the section of `story.md` for the user's own words about the root.

## Context of use (ISO 9241-11)

- The last command on a root before the user discards, sells or erases its storage (J1).
- A root with tens of thousands of sources, resolved over weeks by many decisions.
- The storage of the root is detached, faulty or already gone. The user retires the root from
  the index.
- The root is suspended. The user reads the readiness review.
- No archive root exists, every archive root is suspended, or the storage of the archive is
  detached.
- An `apply` moved files of the root to the archive. The index no longer holds a source for
  them at the root.
- A receipt of an `apply` cannot be read: its storage is detached, the receipt was never
  written, or the receipt was removed.
- The root holds empty files, and sources that were never hashed.
- The user stops in the inspection window, and returns later the same day or on another day.
- The process is killed during the bind or in the inspection window.
- Another Canon process changes the root while the retirement runs.
- Unattended use with `--yes`.
- The recording mode is `Off`.
- A root was retired. A directory at the same path is added as a root later and is retired too.
- The shelf holds books that earlier versions of Canon bound, and books that another index
  bound in the same archive.
- A person reads a book years later, without Canon, without the index and without the storage.

## Use case L1: see what is unresolved on a root

**Primary actor**: the user.

**Stakeholders and interests**:

- The user wants to know whether the root still holds content that has no copy in the archive
  and that the user did not dismiss. The user discards the storage when the review shows none.
  An unresolved source that the review does not count can cost a file.
- The user wants to know how far the record supports the counts: sources that were never
  hashed, sources that are missing without a recorded deletion, and copies that stand only on
  suspended roots.
- The user wants to keep the judgment that the root is resolved. Canon states what it can
  prove.

**Preconditions**: the root has been scanned (G1, G2). The review describes the root as the
index records it.

**Minimal guarantee**:

- MG1: Canon never states that the root is ready for retirement or that it is resolved.
- MG2: the review changes neither the index nor a file, and records no decision.
- MG3: Canon counts every present source of the root in exactly one standing. No unresolved
  source is left out of the count of unresolved sources.

**Success guarantee**:

- SG1: the user has the number of unresolved sources of the root, and the number of them that
  have no content hash.
- SG2: the user has what happened to the sources that the root ever had: how many were archived
  from here, how many a scan recorded as deleted, and how many are missing.
- SG3: the user has the points to weigh.
- SG4: the user has the verdict and the command that shows the places behind the counts.

**Trigger**: a root appears to have no unresolved content, for example after the user excluded
content (T2) and deleted files (T4), and the user runs `canon roots retire <root> --dry-run`.

**Main success scenario**:

1. The user runs `canon roots retire <root> --dry-run`, and gives the root by its id or by its
   path.
2. Canon finds the root and checks that it has the source role.
3. Canon computes the resolution account from the index.
4. Canon prints the path of the root, its role, its comment, whether it is suspended, when it
   was first indexed and when it was last scanned.
5. Canon prints the first part of the resolution account: the number of sources that the root
   ever had, the files archived from here, the sources that a scan recorded as deleted, and the
   missing sources.
6. Canon prints the second part of the resolution account: the number of present sources, and
   how many of them have each standing.
7. Canon prints the points to weigh.
8. Canon prints the verdict: it found no blocker, and whether the story is complete is the
   user's judgment.
9. Canon gives the `canon roots story` command for the root, and exits. The user judges the
   root resolved and retires it (L2), or reads the story of the root first.

**Extensions**:

- 1a. The user does not give `--dry-run`: steps 3 to 8 are step 3 of use case L2, and that use
  case continues.
- 2a. The id or the path gives no root of the index: Canon refuses the command.
- 2b. The root has the archive role: Canon refuses the command.
- 2c. The root is suspended: Canon continues with step 3. After the verdict it states that the
  root is suspended and how to unsuspend it.
- 2d. The directory of the root cannot be reached: Canon continues with step 3, and states that
  the review rests on what Canon last observed there.
- 5a. The record does not state for every `apply` whether it moved or copied the files: Canon
  omits the number of sources that the root ever had, and states the number of transferred
  files for which the record does not state whether they were moved or copied.
- 5b. The record does not hold the size of every file of a count: Canon states no number of
  bytes for that count.
- 6a. The root holds empty sources that are not excluded: Canon counts them as empty files and
  not as unresolved sources (CORE-11).
- 6b. The root holds present sources that have no content hash, are not empty and are not
  excluded: Canon counts them as unresolved, and states how many unresolved sources have no
  content hash.
- 6c. The content of covered sources, or of sources archived from here, has copies only on
  suspended roots: Canon states, on the line of that count, the number of those sources and the
  roots that hold the copies.
- 8a. The root holds unresolved sources: the verdict is NOT READY, with the number of
  unresolved sources. Canon gives the command that retires the root despite the verdict. It does
  not give that command where the root is suspended (2c). CANON-19 holds for this result.
- 9a. No archive root can hold the shelf: Canon states this after the review, and says whether
  no archive root is registered or every archive root is suspended. It is no refusal under
  `--dry-run`.
- 9b. The user wants the sources behind a count: Canon lists no sources (X4). `canon roots
  story` shows the places at which the sources lie.

## Use case L2: retire a root

**Primary actor**: the user.

**Stakeholders and interests**:

- The user wants to let go of the storage of the root, and to keep a record of what the storage
  held and of what was decided about it. After the release the user discards the storage. A
  root that is released without a complete book leaves no such record.
- A later reader, who is the user years later or another person, wants to read that record
  without Canon, without the index and without the storage.
- The user wants to inspect the book before the root leaves the index, and to stop there
  without losing the root or the book.
- The user who returns to the archive wants the trail to state truthfully whether the root was
  released, and where its book is.

**Preconditions**: the user judges the root resolved (L1). An archive root exists that is not
suspended, and its storage is attached. The root is not suspended.

**Minimal guarantee**:

- MG1: at every moment the index holds the root with all of its sources, facts and notes, or
  the complete book that passed the verification stands on the shelf.
- MG2: Canon replaces only a book whose `meta.toml` gives the id and the path of this root.
  Canon changes no other book.
- MG3: Canon changes nothing in the directory tree of the root.
- MG4: the decision states that the root remains in the index only where it does. The decision
  references no book before that book stands on the shelf. A retirement that did not finish can
  be found.
- MG5: Canon retires no root that holds unresolved sources unless the user gave `--allow
  unresolved`.
- MG6: the parts of the book that Canon composes state nothing that the record does not
  support. They omit a value that the record cannot support, and the book states each gap.

**Success guarantee**:

- SG1: the book stands on the shelf and passed the verification. It holds an entry with a fate
  word for every source that the root ever had, the decisions that acted on the root with their
  reasons, the notes of the root, the receipts of the root's own ledger, and the story.
- SG2: the index no longer holds the root, its sources, the facts stored on those sources, or
  its notes. The decisions stay in the index.
- SG3: the decision of the retirement has the status `completed`, carries the reason that the
  user gave, and references the book.
- SG4: `canon roots retired` lists the book.

**Trigger**: the user judges a root resolved and runs `canon roots retire <root>`.

**Main success scenario**:

1. The user runs `canon roots retire <root>`, with or without `--reason`.
2. Canon finds the root and checks three things: the root has the source role; the root is not
   suspended; an archive root that is not suspended can hold the shelf.
3. Canon prints the readiness review (steps 3 to 8 of use case L1). The verdict states no
   blocker.
4. Canon states the path at which the book will stand, and asks for the first confirmation. The
   user confirms.
5. Canon records the decision with the status `started`.
6. Canon composes the story, and asks once whether the user wants to edit it. The user
   declines.
7. Canon compiles the book in a compile directory on the shelf: the inventory, the timeline,
   the notes, the copy of the root's own ledger, the story, `meta.toml` and the README.
8. Canon verifies the compiled book.
9. Canon gives the book its name on the shelf. The decision references the book.
10. Canon prints the path of the book, the number of entries and the number of receipts that it
    gathered. The user inspects the book.
11. Canon asks for the second confirmation: whether to remove the root from the index. The user
    confirms.
12. Canon checks that the root has not changed since the readiness review. It removes the root,
    its sources, the facts stored on those sources and the notes of the root, in one
    transaction.
13. Canon sets the status of the decision to `completed`. It prints the summary, and states
    that the storage is the user's to discard.

**Extensions**:

- 1a. The user gives `--yes`: Canon asks neither confirmation (steps 4 and 11) and does not
  offer the editor (step 6). It skips no check, not the verification, and not the order of the
  steps.
- 2a. The root has the archive role: Canon refuses the command.
- 2b. The root is suspended: Canon refuses the command before it prints the review. It says
  which root is suspended and how to unsuspend it. This holds also where no archive root can
  hold the shelf.
- 2c. No archive root is registered: Canon refuses the command, and refers the user to `canon
  roots rm`, which removes a root without a book.
- 2d. Archive roots exist and every one of them is suspended: Canon states this and gives the
  command that unsuspends a root. It does not refer the user to `canon roots rm`. CANON-19 holds
  for this result.
- 2e. The directory of the root cannot be reached: Canon continues. The book records that
  Canon did not reach the root at the bind. Extension 7c applies to the root's own ledger.
- 3a. The verdict is NOT READY and the user did not give `--allow unresolved`: Canon ends the
  command after the review. It records no decision and writes nothing. CANON-19 holds for this
  result.
- 3b. The verdict is NOT READY and the user gave `--allow unresolved`: Canon continues. The
  book lists each unresolved source with the fate word `present`, and its account states the
  number of unresolved sources.
- 4a. The user declines: Canon records nothing and writes nothing.
- 4b. A book with the same name stands on the shelf and is the book of this root: Canon states
  that the bind replaces that book. Where the story of that book was edited by hand, Canon also
  states that those edits will be lost.
- 4c. A book with the same name stands on the shelf and is the book of another root: Canon
  leaves that book unchanged, and binds the new book beside it under a name with a number.
- 4d. A directory with the same name stands on the shelf and Canon cannot identify it as a
  book: Canon refuses the bind.
- 4e. The recording mode is `Off`: Canon states that it will record no decision, and
  continues. Steps 5, 9 and 13 record nothing.
- 6a. The user accepts: Canon opens the composed story in the user's editor. The book holds
  the text as the user left it, and records that the story was edited by hand where the text
  differs from the composed story.
- 6b. The user writes a foreword: the book holds the foreword word for word.
- 6c. The user leaves the foreword section as Canon composed it: the book does not hold the
  section.
- 6d. The editor cannot be started, or ends with an error: Canon does not end the retirement,
  and asks again whether the user wants to edit the story.
- 6e. The story holds no text after the edit: Canon binds no book with that story.
- 7a. Canon cannot read the receipt of an `apply` that transferred files from the root: Canon
  continues, and records a gap. The sources that still stand on the root, and that CORE-12
  counts as archived from here by the directories of that `apply`, get the fate word `covered`.
  The gap states their number. Where the `apply` moved files, those files have no entry, and the
  gap states their number too.
- 7b. The root kept no receipts: the book holds no `ledger/` directory, and the README says
  that the root kept no receipts.
- 7c. The root's own ledger cannot be reached: the book holds no `ledger/` directory, and Canon
  records a gap.
- 7d. Canon cannot write a file of the book: Canon places no book, leaves the root unchanged,
  sets the status of the decision to `interrupted`, and ends the command.
- 7e. A compile directory of an earlier run stands on the shelf: Canon removes it and compiles
  anew.
- 8a. The verification does not pass: Canon places no book and leaves the root unchanged. A
  book that stands under the same name stays unchanged. Canon keeps the compile directory for
  inspection, sets the status of the decision to `interrupted`, and ends the command.
- 9a. The bind replaces a book of this root (4b): the earlier book stands unchanged until the
  new book passed the verification.
- 10a. The process ends after step 9 and before the user answers the second confirmation: the
  root is unchanged and the book stands on the shelf. The decision keeps the status `started`
  (CANON-12) and references the book. The user runs the command again.
- 11a. The user declines: the root stays in the index and the book stays on the shelf. Canon
  sets the status of the decision to `partial`. The summary states that the book is bound, that
  the root remains in the index, and that the user declined the release.
- 11b. Canon cannot ask for the second confirmation: as 11a, and the summary states that the
  confirmation could not be asked.
- 11c. The user runs the command again after 11a: on the same day the bind replaces the book
  (4b). On a later day Canon binds a new book beside the earlier one. The date in the name of
  each book tells the two apart. The earlier book is the user's to remove.
- 12a. The root changed since the readiness review: Canon removes nothing. It states that the
  root changed, that the root and the book are intact, and that the user runs the command again.
  The status of the decision is `partial`.
- 12b. The removal fails: the transaction is rolled back and the root stays in the index. The
  status of the decision is `partial`, and the summary states that the release failed.
- 13a. The user runs `canon roots retired`: Canon lists the book among the books on the shelf.

## Functional requirements

Every requirement in these tables has priority Must have.

### The command

| Id | Requirement | Derived from |
|---|---|---|
| RETIRE-1 | `roots retire` shall take one root, which the user gives by its id or by its path. If the root has the archive role, then retire shall refuse the command. This holds with and without `--dry-run`. | L1 step 2, L1-2b, L2-2a; register: Shelf; the user documentation ("The target must be a source root"). The archive is where the books stand and where the archived content is. Prevents a retirement that removes from the index the root that holds the shelf and the copies that every other root relies on. |
| RETIRE-2 | If the root is suspended and `--dry-run` is not given, then retire shall refuse the command before it prints the readiness review. Retire shall apply this check before the check of RETIRE-3. | L2-2b; L4; register: Suspension ("to retire it … the user unsuspends it first"). The user gave this root, so the suspension of this root is the answer to the command. Prevents, where the root and every archive root are suspended, a message about the archive alone: the user then unsuspends an archive root and is refused a second time. Prevents a review that reads as the start of a retirement which Canon then refuses. |
| RETIRE-3 | If no archive root that is not suspended exists and `--dry-run` is not given, then retire shall refuse the command and shall write nothing. Where no archive root is registered, retire shall say so, and shall refer the user to `canon roots rm` as the removal of a root without a book. Where archive roots exist and every one of them is suspended, retire shall say so, shall give the command that unsuspends a root, and shall not refer the user to `canon roots rm`. CANON-19 holds for that second case. | L2 step 2, L2-2c, L2-2d; register: Suspension ("the message says which root is suspended and how to unsuspend it"); the user documentation ("Retiring needs a registered archive root because the book needs a shelf"). A statement that something is absent says which absence Canon met. Where every archive root is suspended, the shelf and its books stand where they stood, and unsuspending a root is all that the user needs. Prevents the statement that no archive root is registered where one exists. Prevents advice to remove the root without a book to a user who has a shelf. |
| RETIRE-4 | While `--dry-run` is given, retire shall print the readiness review also where the root is suspended, and also where no archive root can hold the shelf. After the review, retire shall state that the root is suspended and how to unsuspend it, where that holds. After that, retire shall state that no archive root can hold the shelf, where that holds. That statement shall say which of the two cases of RETIRE-3 holds. Where no archive root is registered, the statement shall refer the user to `canon roots rm`. Where every archive root is suspended, the statement shall give the command that unsuspends a root, and shall not refer the user to `canon roots rm`. | L1-2c, L1-9a; register: Suspension ("everything about it can be read"); the user documentation ("`--dry-run` still shows the review"). The review is a reading, and the conditions of RETIRE-2 and RETIRE-3 are conditions of the act. Prevents a user who cannot read what is unresolved on a root without first unsuspending the root or adding an archive root. Prevents the statement that no archive root is registered where every archive root is suspended. |
| RETIRE-5 | If the directory of the root cannot be reached, then retire shall not refuse the command, shall state that the directory cannot be reached, and shall compute the review from the index. The book shall then rest on the index and on the receipts in the archive that the bind can read. The book shall record that Canon did not reach the root at the bind, and why. | L1-2d, L2-2e; the user documentation ("An unreachable root can be retired: the story is bound from what Canon last observed there"; the book format, `[posture]`). The storage of a root often fails or is gone before the user retires the root. Prevents a root that can never be retired. Prevents a book that reads as checked against the storage on the day of the bind. |

### The readiness review

| Id | Requirement | Derived from |
|---|---|---|
| RETIRE-6 | The readiness review shall state the path of the root, its role, its comment, whether the root is suspended, when the root was first indexed, and when the root was last scanned. | L1 step 4; the user documentation (the sample output of the review). The review reads the index and not the disk. Prevents the user from taking the counts of an old scan for the present content of the storage. |
| RETIRE-7 | The first part of the resolution account shall count over every source that the index ever held for the root. It shall state the number of files that an `apply` transferred from the root to the archive, and how many of them were moved and how many were copied. It shall state the number of sources that a scan recorded as deleted, and shall mark these deletions as observed by a scan. It shall state the number of missing sources. | L1 step 5, L1-SG2; register: Story ("everything it ever contained"), Observed vs. performed ("an observation must never read as an act"); the user documentation (the sample output). Prevents a review that states only what stands on the root now, and so hides the files that left the root without a record. Prevents a deletion that Canon observed from reading as a deletion that the user decided. |
| RETIRE-8 | The second part of the resolution account shall state the number of present sources of the root, and how many of them have each standing of CORE-11: archived from here, covered, excluded, empty, unresolved. It shall count each present source in exactly one standing. It shall state how many of the unresolved sources have no content hash. | L1 step 6, L1-6a, L1-6b, L1-MG3, L1-SG1; CORE-11, CORE-12; register: Unresolved, Contentless; the user documentation (the sample output; "19 unhashed — listed by name only"). A source without a content hash cannot be verified by its content, so the user needs that number apart. Prevents a present source that no count holds, and an unresolved source that the review counts under another standing. |
| RETIRE-9 | The readiness review shall state the number of sources that the root ever had. That number is the sum of the present sources, the sources recorded as deleted, the missing sources, and the files that an `apply` moved to the archive. If the record does not state for every `apply` that transferred files from the root whether the files were moved or copied, then the review shall omit that number, and shall state the number of transferred files for which the record does not state whether they were moved or copied. The review shall state a number of bytes for a count only where the record holds the size of every file of that count. | L1 step 5, L1-5a, L1-5b; CANON-Q4; the user documentation ("Bytes and derived totals are omitted, never guessed, when the record cannot support them"; "The two do not reconcile: a file copied to the archive appears in both"). A file that an `apply` copied is counted in both parts of the account, and the total counts it once. The numbers of moved and of copied files that the record states are no derived total. Prevents a total that counts a copied file twice or leaves out the files that were moved. Prevents a number that rests on a guess. Prevents a division into moved and copied files that does not add up to the transferred files and does not say why. |
| RETIRE-10 | Where the content of covered sources, or of sources archived from here, is held only on suspended roots (CORE-13), the readiness review shall state, on the line of each of the two counts, the number of those sources and the roots that hold their copies. Each line shall list only the roots that hold copies of the content that this line counts. This statement shall not change the verdict. | L1-6c; CORE-13; register: Suspension ("this is stated, never the headline"), Standing ("archived above merely-present above suspended — is what makes acting on a finding safe"). The review is what the user reads before letting go of the storage. Prevents a count of covered content that hides that the only copies of a part of it stand on roots that the user took out of reach. Prevents a line that lists a root on which none of its copies stand. |
| RETIRE-11 | The readiness review shall state each point to weigh that holds for the root, with its number. The points are: sources that are missing; present sources that have no content hash; `cluster generate` decisions on the root that no `apply` followed. No point to weigh shall change the verdict. | L1 step 7, L1-SG3; the user documentation (the sample output under `Facts to weigh`; "Facts to weigh never block retirement"). These points say how far the record supports the counts. Prevents a user who discards the storage without knowing that files left the root without a recorded deletion, or that a manifest was generated for the root and never applied. |
| RETIRE-12 | The readiness review shall state the verdict NOT READY, with the number of unresolved sources, where the root holds at least one unresolved source. In every other case it shall state that it found no blocker and that the judgment whether the story is complete is the user's. Nothing but an unresolved source shall cause the verdict NOT READY. | L1 step 8, L1-8a, L1-MG1; the map, function allocation ("The readiness review proves that a root is not ready. It never certifies that a root is ready"); register: Unresolved, Resolution, Contentless ("never blocking"); the user documentation ("No blockers found. Whether this story is complete is yours to judge."). Prevents a verdict that reads as a certificate, after which the user discards storage on the word of Canon. Prevents a root that can never pass because of empty files or of a point to weigh. |
| RETIRE-13 | The readiness review shall give the `canon roots story` command for the root. Where the verdict is NOT READY and the root is not suspended, the review shall give the `roots retire` command for the root with `--allow unresolved`. Where the root is suspended, the review shall not give that command. | L1 step 9, L1-8a, L1-9b, L1-SG4; X4; the user documentation (the sample output: `To retire anyway:` and `To read the story behind these counts:`). The review states counts, and the story shows the places behind them. Prevents a user who has a count of unresolved sources and no way to the places that hold them. Prevents advice of a command that Canon refuses on a suspended root. |

### Before the bind

| Id | Requirement | Derived from |
|---|---|---|
| RETIRE-14 | If the verdict is NOT READY and the user did not give `--allow unresolved`, then retire shall end the command after the readiness review, shall record no decision and shall write nothing. `--yes` shall not stand for `--allow unresolved`. | L2-3a, L2-3b, L2-MG5; CANON-18, CANON-19, CANON-20; the user documentation ("Never implied by `--yes`"). An unresolved source can be the only copy of its content. Prevents the retirement of a root with unresolved content by a user who only answered a confirmation, or who runs the command unattended. |
| RETIRE-15 | Before retire writes anything, it shall state the path at which the book will stand, and shall ask for the first confirmation. | L2 step 4, L2-4a; CORE-23; the user documentation ("A confirmation comes before anything is written"). Prevents a book in an archive root that the user did not expect, such as the default ledger root where the configured one is missing (CANON-16). |
| RETIRE-16 | Where the bind will replace a book (RETIRE-26), retire shall say so when it asks for the first confirmation. Where that book records that its story was edited by hand, retire shall also state that those edits will be lost. | L2-4b; the user documentation ("A re-run the same day replaces that book, and any edits you made to it are lost"). The user may have written a foreword into the earlier book. Prevents the loss of that text without notice. |
| RETIRE-17 | While the recording mode is `Off`, retire shall bind and release as under every other recording mode, and shall state, when it asks for the first confirmation, that it will record no decision. | L2-4e; CANON-11. Under `Off` no decision records the retirement, and the release cannot detect every change that another process makes (known limitations). Prevents a refusal of the retirement for a user who chose to record nothing. Prevents a user who expects the retirement in the trail and finds nothing. |

### The story of the book

| Id | Requirement | Derived from |
|---|---|---|
| RETIRE-18 | After the first confirmation and before the compile, retire shall compose the story, and shall ask once whether the user wants to edit it. Where the user accepts, retire shall open the composed story in the editor that `$VISUAL` or `$EDITOR` gives. Where the user declines, retire shall bind the story as Canon composed it. Where the user gave `--yes`, retire shall not ask, and shall bind the story as Canon composed it. | L2 step 6, L2-1a, L2-6a; register: Story, Book ("never rewritten"); the user documentation ("Before the compile, Canon asks once"; "If you do not edit the page, the story is bound as Canon composed it"). The user knows what the root was, and the record does not. A book is not rewritten, so the bind is the one moment for the user's words. Prevents an unattended run that waits for an editor. |
| RETIRE-19 | The composed story shall hold a foreword section. Where the user wrote a foreword, the book shall hold it word for word, above the guide to the entries and the places. Where the user left the foreword section exactly as Canon composed it, the book shall not hold the section. Where the user changed the section in any way, the book shall hold it. | L2-6b, L2-6c; the user documentation ("The book shows your foreword above Canon's narration. If you leave that section as it is, it drops out of the book"). Prevents a book that holds an empty section with the text of a prompt. Prevents the loss of a foreword that resembles that text. |
| RETIRE-20 | The book shall record that its story was edited by hand where the text of `story.md` differs from the composed story, and in no other case. | L2-6a; the user documentation ("A page edited by hand is marked in `meta.toml` (`hand_edited`)"). The mark states which words are the user's and which are Canon's composition from the record. Prevents a story that the user changed from reading as the record. Prevents the mark on a story that the user opened and left unchanged, after which RETIRE-16 warns of a loss that does not exist. |
| RETIRE-21 | If the editor cannot be started or ends with an error, then retire shall not end the retirement, and shall ask again whether the user wants to edit the story. A value of `$VISUAL` or `$EDITOR` that holds arguments shall start the editor with those arguments. | L2-6d. At this point the decision is recorded and nothing is bound. Prevents a retirement that ends with the status `interrupted` because of a setting of the editor. Prevents an editor that never starts because its setting holds an argument. |
| RETIRE-22 | Retire shall bind no book whose `story.md` holds no text. | L2-6e; register: Story ("it must *read* as one"); the user documentation ("Verification requires the file to exist and hold text"). The README refers the reader to `story.md` first. Prevents a book whose first page is empty. |
| RETIRE-23 | `story.md` shall hold these parts in this order: an opening, a guide to the entries, the places, a tally, the gaps, and a last page. The opening shall state what the document is, its date, and the time zone of its dates. The guide shall state how the number of a decision in the places leads to `timeline.md` and to `inventory.jsonl`. The places shall be the places of a book that `story` composes (STORY-30 to STORY-32). The tally shall state where the sources of the root went, in the counts of the resolution account, and shall omit a count of zero. Where the root never held a source, the tally shall say so. Where the counts of the tally count a file that an `apply` copied more than once, the tally shall state the exact number by which its counts exceed the number of sources that the root ever had. The tally shall omit that statement where the record does not state for every `apply` whether it moved or copied the files (RETIRE-36). The part on the gaps shall be present only where the book has a gap. | L2 step 7, L2-SG1; register: Story ("self-explanatory, needing no index"); the user documentation (the book format, "The page runs in a fixed order"). A reader with no memory of the root starts here. The two parts of the resolution account overlap by design (RETIRE-9), so the counts of the tally can sum to more than the root ever held. Prevents a story whose reader cannot follow a number to the decision and to the files behind it. Prevents a tally whose counts do not add up, in a book whose reader has no one to ask. The statement that a book has no gap is the empty list in `meta.toml` (RETIRE-41), so the story carries no part that says only that nothing is missing. |
| RETIRE-24 | The parts of `story.md` that retire composes shall use the plain words that the book format documents for a reader without Canon, and shall explain each of these words where the story first uses it. They shall give no Canon command. Retire shall compose these parts from the record alone. | L2-MG6; CANON-Q5; register: Story, Book ("readable forever, without Canon"); STORY-32 states the same for the places; the user documentation (the book format, "written for someone with no Canon and no memory of the place"). Words about the root that no record holds come from the user's edit, or are absent. Prevents a book whose reader needs the vocabulary of Canon. Prevents a description of the root that Canon made up. |

### The bind

| Id | Requirement | Derived from |
|---|---|---|
| RETIRE-25 | Retire shall bind the book as a directory on the shelf. The name of the directory shall consist of a name taken from the path of the root and the date of the bind. RETIRE-42 states the time zone of that date. | L2 step 9; CANON-Q5 ("plain names"); AD-4 of the product-level specification; the user documentation ("`retired/<name>-<date>/` on the shelf at the archive ledger root"). The record of a root that leaves the index stays where the surviving content is. Prevents a book whose name does not tell a person which root it is and when it was bound. |
| RETIRE-26 | Where a directory with the name of RETIRE-25 stands on the shelf and its `meta.toml` gives the id of the root and the path of the root, retire shall replace that book with the new book. The path is the same path in either Unicode normalization form (CANON-5). Where the `meta.toml` of that directory gives another id, no id, or another path, retire shall leave that book unchanged, and shall bind the new book beside it under the name with a number added. Where that directory cannot be identified as a book, retire shall refuse the bind. Retire shall replace no other book on the shelf. | L2-4b, L2-4c, L2-4d, L2-11c, L2-MG2; register: Book ("A book once bound is never rewritten"); CORE-22; the user documentation ("A re-run the same day replaces that book"; "A re-run on a later day binds a new book beside it"). A root that is in the index has an id that no other root of the index has had, so only the book of a retirement that did not release its root can match. Prevents the replacement of the book of a root that is gone, which is the only readable story of that root. Prevents two books for one root and one day where the storage returned the path in the other normalization form. |
| RETIRE-27 | Retire shall compile the book in a compile directory on the shelf, and shall verify the book there (RETIRE-28). Retire shall give the book its name only after the verification passed. A directory that has the name of a book shall at every moment hold a complete book that passed the verification. Where the bind replaces a book, the earlier book shall stand unchanged until the new book passed the verification. | L2 steps 7 to 9, L2-9a, L2-MG1; the user documentation ("The root cannot be removed until the book has passed verification and is on the shelf"). Prevents a half-written book that a person, or a later run, takes for the story of the root. Prevents the loss of a good earlier book to a compile that failed. |
| RETIRE-28 | The verification of a compiled book shall pass only where all of these hold: `meta.toml` can be read; the format version of the book is one that this version of Canon knows; every file that `meta.toml` claims is present; for each fate word, the number of entries equals the count that `meta.toml` states; the number of files in `ledger/` equals the number that `meta.toml` states; `story.md` holds text. The verification shall not check the wording or the numbers in the text of `story.md`. | L2 step 8, L2-8a; the user documentation (the book format: "Before any removal, Canon recounts the inventory and compares it with them"; "Verification requires the file to exist and hold text"). The release removes the index on the strength of this check. Prevents a release after a book that lost entries or files on the way to the disk. The last sentence keeps a story that the user edited from failing the verification. |
| RETIRE-29 | If retire cannot write a file of the book, or the verification does not pass, then retire shall place no book, shall leave the root unchanged, shall set the status of the decision to `interrupted`, and shall end the command. Where the verification did not pass, retire shall keep the compile directory. A receipt that cannot be read and a ledger that cannot be reached are gaps (RETIRE-34, RETIRE-39). A gap shall not end the bind. A compile directory that an earlier run left shall not stop a later bind: retire shall remove it and compile anew. | L2-7d, L2-7e, L2-8a; CANON-12. A failure of the storage of the archive is a fault of this run, and a receipt that is not there is a fact about the record. Prevents a retirement that cannot complete for a root whose receipts are lost. Prevents a compile that failed from leaving nothing to inspect. Prevents a shelf that the user must repair by hand before the next run. |
| RETIRE-30 | When the book stands on the shelf, retire shall print the path of the book, the number of its entries and the number of receipts that it gathered. | L2 step 10; the map, function allocation ("The release of a retired root waits until the user has inspected the book"); the user documentation (the sample output after the bind). Prevents an inspection window in which the user does not know where the book is. |

### The book

| Id | Requirement | Derived from |
|---|---|---|
| RETIRE-31 | A book shall hold the files, the fields and the words that the book format states (`docs/src/reference/book-format.md`): `README.md`, `story.md`, `inventory.jsonl`, `timeline.md`, `notes.md` and `meta.toml`, and the directory `ledger/` where retire gathered receipts. | L2-SG1; CANON-Q5; register: Book; RETIRE-C2. A person and a program read books that were bound over many years. Prevents a book whose content differs from the published format. |
| RETIRE-32 | The inventory shall hold exactly one entry for each source that the root ever had: each present source, each source recorded as deleted, each missing source, and each file that an `apply` moved to the archive. Retire shall take the entries of the files that were moved to the archive from the receipts of those `apply` decisions. An exception holds where retire cannot read the receipt of an `apply` that moved files: the inventory then holds no entry for those files, and RETIRE-34 states the gap. An item of such a receipt that belongs to another source root shall be no entry and no gap. | L2 step 7, L2-SG1; register: Story ("everything it ever contained"), Book ("the fate of every part"); AD-1 of the product-level specification; the user documentation ("every source the root ever had, with fates"; "Entries for sources moved into the archive are recovered from the apply receipts"). The index no longer holds a source at the root for a file that an `apply` moved, so only the receipt lists the file. Prevents a book that leaves out the files that the user archived by moving them. Prevents a book that lists the files of another root. |
| RETIRE-33 | Retire shall give each entry exactly one fate word. For a present source, the fate word shall follow the standing of the source (CORE-11, CORE-12): `excluded`; `archived` for archived from here; `covered`; `contentless`; `present` for unresolved. An exception holds for a present source that is not excluded and that a receipt lists as transferred by an `apply`: where its standing is contentless or covered, its fate word shall be `archived`. A file that was moved to the archive shall have the fate word `archived`. A source that a scan recorded as deleted shall have the fate word `deleted`. A missing source shall have the fate word `missing_unexplained`. | L2-SG1, L2-3b; CORE-11, CORE-12, CANON-23; register: Fate, Standing; the user documentation (the book format, "Fate vocabulary": "`archived` — archived from here: an apply receipt names this path as an origin"; "`covered` — … archived from here when no receipt survives to say so"). The receipt states that this path went to that destination, and that statement does not rest on the content of the file. The fate is the event that the receipt records, and the standing is the state at the bind. An empty source has no content to identify (CORE-11). A source whose archive copy a later `apply` arranged anew in the archive, or whose copy was removed while another copy exists, is covered (CORE-12). Neither changes the event. Prevents an entry without a fate, and a file that the user archived from being listed as a file that only happens to have a copy. |
| RETIRE-34 | If retire cannot read the receipt of an `apply` that transferred files from the root, then retire shall record a gap that gives the decision. Each source that still stands on the root and that CORE-12 then counts as archived from here by the directories of that `apply` shall have the fate word `covered`. The gap shall state the number of these sources. Where the `apply` moved files from the root, the gap shall also state the number of moved files that have no entry (RETIRE-32). | L2-7a, L2-MG6; CORE-12, CORE-31; CANON-17, CANON-Q4; the user documentation (the book format: "archived from here when no receipt survives to say so (recorded as a gap)"). Without the receipt, no record says that this file was transferred. The index of past transfers still holds how many files the `apply` moved from each directory. Prevents a book that leaves moved files out of the inventory and does not say how many. Prevents an entry that states `archived` for a file on the evidence of its directory alone. Prevents an account and an inventory whose counts differ without an explanation. |
| RETIRE-35 | An entry shall state that it is verified by content only where the entry holds a content hash. Every other entry shall state that it is listed by name only. | L2-SG1; CORE-11; the user documentation (the book format, field `verification`). Prevents a book that claims a verification of content for a file that was never hashed. |
| RETIRE-36 | The book shall state a value only where the record supports it. Where the record cannot support a value, the book shall omit the value, and retire shall not guess it. This holds in particular for: whether an `apply` moved or copied a file; the decision behind a fate word; a number of bytes; a total over counts; the id of the decision of the retirement; the modification time of a file that was moved to the archive. | L2-MG6; CANON-17 ("It shall not infer a reason"); register: Book ("never rewritten"); the user documentation ("omitted, never guessed"). A reader cannot tell a guess in a book from a record, and no later run corrects the book. Prevents a false statement that is bound for good. |
| RETIRE-37 | The timeline shall list every decision that acted on the root, each with its summary as the decision stores it (CANON-14) and with its reason. It shall state the number of decisions with global scope (CANON-8) and shall not list them. It shall not list the decision of the retirement that binds the book. It shall list an earlier retirement of the root that bound a book and did not release the root. | L2-SG1; R4; register: Story ("the decisions and their reasons"); the user documentation (the book format, `timeline.md`). The reader of a book has no index (CANON-Q5), so the book carries the decisions itself. The decision of the running retirement is not complete when the book is bound. Prevents a book without the reasons that the user recorded. Prevents a timeline that states a retirement as done before its release. |
| RETIRE-38 | The file `notes.md` shall hold every note of the root, the oldest first, each with its location. | L2-SG1; O2; the user documentation (the book format, `notes.md`; "The root's sources, facts, and notes are deleted from the database"). The release removes the notes from the index. Prevents the loss of what the user noted at the places of the root. |
| RETIRE-39 | Retire shall copy the root's own ledger into the book as `ledger/`: every file, at the path that the file has below the root's own ledger, with its content and its modification time unchanged. Where the root kept no receipts, the book shall hold no `ledger/` directory, and the README shall say that the root kept no receipts. If the root's own ledger cannot be reached, then the book shall hold no `ledger/` directory, and retire shall record a gap. No page of the book shall refer to `ledger/` as present where the book does not hold it. | L2 step 7, L2-7b, L2-7c, L2-MG6; AD-4 of the product-level specification ("When a root is retired, its record moves into the book in the archive"); CANON-10, CORE-28; the map, supporting actor Storage ("Can be unavailable, slow, faulty, or mounted at a different mount point"); the user documentation (the book format, `ledger/`: "If the drive kept no receipts or was unreachable at compile time, there is no `ledger/` directory, and the README says so"). The receipts of deletions stand in the root and leave with its storage. The directory at the path of the root can be a mount point whose storage is detached, so a ledger that holds no file there does not show that the root kept no receipts. Prevents the loss of the only record that lists each deleted file with the decision. Prevents a README that states that the root kept no receipts while the receipts of its deletions stand on storage that the user then discards. The unchanged paths keep the way from the earlier decision in a receipt to the file of that earlier receipt, and `trail show` finds a receipt in the book at that path (TRAIL-30). |
| RETIRE-40 | The book shall state where each kind of receipt is. It shall state where the receipts of `apply` and the receipts of exclusions are, as CANON-10 and CORE-29 place them. It shall give no directory for a receipt that is not in that directory. It shall state that `ledger/` of the book holds the receipts that stood in the root. The book shall hold no copy of a receipt of an `apply` or of an exclusion. | L2-SG1, L2-MG6; CANON-10, CORE-29, CANON-Q5; register: Book ("never rewritten"); the user documentation (the book format: "The receipts of archiving and exclusion live in the archive's own ledger …, and the book points there"). A receipt of an `apply` or of an exclusion of an object lists sources of several roots, and it stays in the archive that outlives the root. The receipt of an `apply` is in the destination archive root, and under the layout `Alongside` it is beside the destination. The receipt of an exclusion is in the archive ledger root. Prevents a reader who looks for the receipt of a decision in the book and finds none. Prevents a book that sends the reader to a directory which does not hold the receipt, and which no later run corrects. Prevents a book that holds the files of other roots. |
| RETIRE-41 | Retire shall record each gap in the list `gaps` of `meta.toml`, and the README shall state each gap. A book without a gap shall hold an empty list. | L2-MG6; CANON-Q4; the user documentation (the book format: "An empty list asserts that nothing this book should hold is missing from it"). A reader takes a book for complete unless the book says otherwise. Prevents a book that lacks receipts or entries and reads as the whole story. |
| RETIRE-42 | The dates in the text of a book, and the date in the name of the book, shall be in one time zone: the time zone of the user when the retirement starts (CANON-27). The decision of the retirement shall record the same time zone. The book shall state that time zone in the opening of `story.md`, in the README and in `meta.toml`. | CANON-27, CORE-18, CORE-27; the user documentation (the book format: "Dates in this book's text … and in this folder's name are in this time zone"). The fields that a program reads are in UTC (CORE-18). Prevents a book that is bound in the evening from dating its README one day after its story. Prevents a book and a decision that give two time zones for one retirement. |
| RETIRE-43 | The README shall be the entry of the book for a person. It shall refer the reader to `story.md` as the place to start. It shall explain the other files of the book. It shall give, for each plain word of the story, the word that Canon uses. | L2-SG1; CANON-Q5; register: Story, Book; the user documentation (the book format, `README.md`). Prevents a reader who opens the directory and does not know which file to read, or who cannot relate the words of the story to the fields of the inventory. |
| RETIRE-44 | The book shall state the reason that the user gave with `--reason`. It shall state the id of the decision of the retirement, where a decision is recorded. | R4; CANON-7, CANON-11; the user documentation ("`--reason <text>`: recorded with the decision and on the book's identity page"; the book format, `[identity]`). The id leads from the book to the decision in the trail. Prevents a book that does not say why the root was retired. |

### The release

| Id | Requirement | Derived from |
|---|---|---|
| RETIRE-45 | Retire shall remove a root from the index only after the book of this run passed the verification and stands on the shelf, and only after the user confirmed the release or gave `--yes`. When retire asks for the second confirmation, it shall state that declining keeps both the root and the book. From the moment the book stands on the shelf until the user answers, retire shall change neither the root nor the book. With `--yes`, the inspection window ends at once. | L2 steps 10 and 11, L2-11a, L2-MG1; the map, function allocation ("The release of a retired root waits until the user has inspected the book"); CANON-18; the user documentation ("another before anything is removed"; "Between the two confirmations is an inspection window: the verified book is on the shelf, and the root is untouched"). The reference to the book is recorded in the decision after the book stands (RETIRE-48). The removal cannot be undone: a root that is added again starts with an empty story. Prevents the removal of a root whose book is not on the shelf. Prevents, without `--yes`, the removal of a root whose book the user had no chance to inspect. |
| RETIRE-46 | If, at the release, the number of sources of the root differs from the number at the readiness review, or a decision other than this retirement has acted on the root since the review, then retire shall remove nothing, shall state that the root changed and that the root and the book are intact, and shall tell the user to run the command again. This outcome is a result and no failure (CANON-19). | L2 step 12, L2-12a; CANON-Q3; the user documentation ("If anything changed on the root since the review, the release stops with root and book intact, and asks to be re-run"). The inspection window has no limit, and another process can scan or change the root in it. Prevents the removal of sources that the book does not list. |
| RETIRE-47 | The release shall remove, in one transaction: the root; its sources; the facts stored on those sources; the notes of the root. The release shall remove no decision. | L2 step 12, L2-12b, L2-SG2; CORE-26; the user documentation ("the root's sources, facts and notes are removed in one transaction"; "`canon trail` keeps showing the retired root's history"). Prevents a root that is removed in part. Prevents the loss of the decisions, which the trail shows after the root is gone. |

### The decision

| Id | Requirement | Derived from |
|---|---|---|
| RETIRE-48 | A retirement shall record one decision for the bind and the release together. Retire shall write no receipt. Retire shall record the reference to the book in the decision directly after the book stands on the shelf, before retire states the path of the book (RETIRE-30), also while the status of the decision is `started`. A decision shall reference no book before that book stands on the shelf. `--no-receipt` and the recording mode `Records` shall suppress neither the book nor this reference. | L2 steps 5 and 9, L2-10a, L2-MG4, L2-SG3; CANON-7, CANON-9, CANON-11, CANON-17; AD-2 of the product-level specification, and the rationale of its AD-3. A book is no receipt: it is the record of the root itself. No transaction spans a file system and a database, so the reference follows the placement and is not written in the same step. Prevents a retirement that ended after retire stated the path of the book from leaving a book that no decision leads to. Prevents a decision that refers to a book which was never placed. Prevents a root that is released without a book because the user chose to write no receipts. |
| RETIRE-49 | Where the bind fails and no book was placed, the status of the decision shall be `interrupted`. Where the book stands on the shelf and the command ends without the release of the root, the status shall be `partial`. This holds for each of these ways to that end: the user declined the second confirmation; the second confirmation could not be asked; the root changed (RETIRE-46); the removal failed. The summary shall then state that the book is bound, that the root remains in the index, and which of these happened. Where the root was released, the status shall be `completed`. | L2-7d, L2-8a, L2-11a, L2-11b, L2-12a, L2-12b; CANON-12, CANON-14, CORE-25. The status says where the retirement stands: no book, a book and the root, or a book alone. CORE-25 gives the status `refused` where a check stops a command before the command changed anything. Prevents a status that depends on which step failed and not on what is left. Prevents an end after the bind that leaves the decision at `started`, which reads as a process that was killed. |
| RETIRE-50 | The summary of the decision shall state that the root remains in the index only where the root is in the index when the command ends. | L2-MG4; CANON-12; criticality `high` of L2 ("the decision record states something false that the user acts on"). The decision is what the trail shows after the root is gone. Prevents a record that tells the user that a root is still indexed when its sources, facts and notes are removed. |
| RETIRE-51 | The summary of a completed retirement shall state the path of the root, the number of sources released, and the path of the book. After the release, retire shall state that the storage is the user's to discard. | L2 step 13; CANON-14, CORE-26; O3; the user documentation (the sample output: `Retired /mnt/photos-backup: 14,215 sources released; the story is bound at …`). Prevents a decision in the trail that says a root was retired and not where its book is. |

### The shelf listing

| Id | Requirement | Derived from |
|---|---|---|
| RETIRE-52 | `roots retired` shall list the books on the shelf, one line for each book. A line shall state the date of the retirement, the path of the root, the number of entries, the name of the book, and the reason where the user gave one. The listing shall state the number of books and the path of the shelf. | L2-13a, L2-SG4; L3; register: Shelf ("a metaphor always comes with what it refers to"); the user documentation (the sample output of `canon roots retired`). Prevents a user who cannot see which roots are retired and where their books are. |
| RETIRE-53 | `roots retired` shall take the path of the root and the number of entries of a book from the `meta.toml` of the book. It shall not verify a book. It shall list a book of every format version, also of a version that this version of Canon cannot verify. | L3; RETIRE-C2; the user documentation ("Identification is not verification: the listing reads each book's `meta.toml` identity and counts, nothing more"). The shelf holds books of many years. Prevents a listing that leaves out a book because a later version of Canon bound it. |
| RETIRE-54 | Where no decision of the index references a book on the shelf, `roots retired` shall list the book and state that the index holds no decision for it. Where a decision references a book that is not on the shelf, the listing shall list that retirement and state that its book is not on the shelf. Where a directory on the shelf cannot be identified as a book, the listing shall count it and say so. The listing shall leave out none of these. A compile directory shall be neither listed nor counted. Where several decisions reference one book, the listing shall state one line for the book, from the latest of these decisions. | L3; CANON-Q4; CANON-15 ("The receipts on disk are the record"); L2-11c. The shelf belongs to the archive, and the index can be another one or a rebuilt one. Prevents a book that is missing from the shelf from going unnoticed, and a book that another index bound from being hidden. Prevents two lines for a book that a second run replaced. |
| RETIRE-55 | If the shelf cannot be reached, then `roots retired` shall list the retirements that the decisions of the index record, and shall state that the shelf could not be reached and that the listing rests on the index alone. | L3; context of use: the storage of the archive is detached; the user documentation ("Commands that read the index work with the storage detached"). Prevents an empty listing that reads as no retired root. Prevents a listing from the index that reads as a look at the shelf. |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion | Refined by |
|---|---|---|---|---|
| RETIRE-Q1 | Reliability – Fault tolerance | Invariant: at every moment of a retirement, the root is whole in the index, or the complete book that passed the verification stands on the shelf. | After a kill of the process, or a failure of any step, at any point of `roots retire`: the index holds the root with every source, fact and note that it held before the command, or the index no longer holds the root, its sources, the facts stored on those sources, or its notes, and the shelf holds the book that passed the verification in this run. In no state is the root removed in part. In no state does a directory with the name of a book hold an incomplete book. | RETIRE-27, RETIRE-45, RETIRE-47 |
| RETIRE-Q2 | Functional suitability – Functional correctness | Invariant: the pages of one book shall state one account, and every source that the root ever had shall have exactly one entry. The exception of RETIRE-32 holds for this invariant. | For every book: for each fate word, the number of entries equals the count that `meta.toml` states for that word. These counts of the account in `meta.toml` have corresponding fate words: the counts of the present sources by standing, the count of the sources recorded as deleted, the count of the missing sources, and the count of the files moved to the archive. Each of these counts equals the number of entries that the count stands for, with three exceptions. First exception: an empty source that a receipt lists as transferred has the fate word `archived` in the inventory, and the account counts it as an empty file (CORE-11). Second exception: the sources that a gap counts under RETIRE-34 have the fate word `covered`, and the account counts them as archived from here. Third exception: a present source whose standing is covered and that a receipt lists as transferred has the fate word `archived` in the inventory (RETIRE-33), and the account counts it as covered (CORE-12). The count of the files archived from here in the first part of the account has no corresponding fate word, because it also counts each copied file that still stands on the root, which the second part counts too. The number of entries equals the number of sources that the root ever had (RETIRE-9), apart from the moved files without an entry that a gap states (RETIRE-32, RETIRE-34). The README and the composed story state the numbers of that account. The readiness review, computed from the same state of the index, states the same counts, apart from the division between archived from here and covered that CORE-12 allows. | RETIRE-8, RETIRE-9, RETIRE-28, RETIRE-32 to RETIRE-34; STORY-Q1; CORE-11, CORE-12 |
| RETIRE-Q3 | Isolation (ACID). ISO/IEC 25010 has no sub-characteristic for it. | While other Canon processes run, the check of RETIRE-46 and the removal of RETIRE-47 shall be one atomic and isolated step. | For every change to the root that another process commits during a retirement: the release sees the change and removes nothing, or the change is committed after the root is removed. No change is committed between the check and the removal. | RETIRE-46, RETIRE-47; CANON-Q3 |
| RETIRE-Q4 | Reliability – Recoverability | A retirement that did not finish shall be findable, and the user shall be able to run it again without manual repair. | After a kill at any point after the decision was recorded, the decision keeps the status `started` (CANON-12). After a kill at any point after retire stated the path of the book (RETIRE-30), the decision also references the book. Where the root is still in the index, a second run of `roots retire` on the same root binds a book and releases the root without a manual change on the shelf or in the index. | RETIRE-26, RETIRE-29, RETIRE-48; CANON-Q2 |

## Constraints

| Id | Constraint | Derived from |
|---|---|---|
| RETIRE-C1 | Frame condition: retire shall create, change or delete no file in a root, except on the shelf. It shall change nothing in the directory tree of the root that it retires, also not the root's own ledger. `roots retire --dry-run` and `roots retired` shall change neither the index nor a file. | L1-MG2, L2-MG3; the user documentation ("Retirement: removes the index only"; "Discarding the storage is yours to do"). The user decides what happens to the storage. Prevents a retirement that deletes or changes files of the user. |
| RETIRE-C2 | The book format is a public contract with a version, which `meta.toml` states. Within one version, a field or a fate word may be added. The meaning of an existing field or word shall not change within a version. A book that was bound before a field or a word was added shall pass the verification without it. The verification shall fail for a book of a version that this version of Canon does not know. | CANON-Q5; register: Book ("readable forever, without Canon"; "improvements bind forward into future books"); the user documentation (the book format, "Versioning"). Books of many years stand on one shelf, and a program of the user may read them. Prevents a change of Canon that makes an earlier book mean something else, or that makes it fail. |
| RETIRE-C3 | The readiness review shall take every count from the index. It shall read no receipt. Only the bind reads receipts. | CORE-12; STORY-C2; context of use: the storage of the archive is detached. A query that reads the receipt files becomes slower with every decision, and fails where the storage of a ledger is detached. Prevents a review that the user cannot run with the storage detached. |

## Known limitations (accepted risks)

- The readiness review reads the index and not the disk. It counts a file that changed or was
  deleted since the last scan as the index records it. The review states when the root was last
  scanned.
- The review lists no source. It leads from a count to `canon roots story`, which shows the
  places. The map states this gap (X4).
- The readiness review decides by the origin and destination directories whether a source is
  archived from here. A book decides it by the receipt where it can read the receipt (CORE-12).
  The review and the book can therefore divide the same sources differently between archived
  from here and covered.
- Where the receipt of an `apply` that moved files cannot be read, the inventory holds no entry
  for those files. The gap gives the decision and the number of those files (RETIRE-34).
- A book holds no facts. The release removes the facts stored on the sources of the root.
- The release detects a change of the root by the number of its sources and by the decisions
  that acted on it. Under the recording mode `Off` no decision is recorded, so a change by
  another process that keeps the number of sources is not detected.
- Notes, and the locations of archive copies, are read when the story is composed and not with
  the rest of the data of the root.
- No transaction spans a file system and a database (the rationale of AD-3 of the product-level
  specification). A kill after the book stands on the shelf and before retire recorded the
  reference to the book leaves a book that the decision does not reference. The decision keeps
  the status `started`, so the retirement can still be found (CANON-12).
- A retirement that the user stopped after the bind leaves its book on the shelf. A run on a
  later day binds a second book beside it. Canon removes no book: the earlier one is the user's
  to remove.
- The books of two roots that were retired from the same path show the same path in the shelf
  listing. A comment on each root, or a reason for each retirement, tells them apart.
- The time when the root was first indexed is taken from the sources that the index still holds
  for the root.
- A directory that holds no file is not indexed (SCAN-3). The book does not list it.
- An id of a root is unique within one index only. The shelf belongs to the archive, which
  several indexes can use. A book that another index bound on the same day, for a root with the
  same id and the same path, is taken for the book of this root (RETIRE-26).

## Interfaces

- Commands: `canon roots retire <id:N|path:/path>`, with `--dry-run`, `--allow unresolved`,
  `--reason <text>` and `--yes`; `canon roots retired`.
- Files: the shelf, which is the directory `retired/` at the top of the archive ledger root
  (CANON-16, CORE-30), with a README that retire writes when it creates the shelf; the books on
  the shelf, in the book format of the user documentation; the root's own ledger, which retire
  reads and copies.
- Environment: `$VISUAL` and `$EDITOR` give the editor of RETIRE-18.
- On a suspended root, retire follows the register (Suspension): the retirement is refused, and
  the readiness review can be read. RETIRE-2 to RETIRE-4 state the order and the two cases of
  the shelf.
- The standing of each source follows CORE-11 to CORE-13. An empty file follows CANON-23 and
  the register (Contentless). A time follows CANON-27 and CORE-18. The id of a root follows
  CORE-22.
- Retire takes the places of a book from `story` (STORY-30 to STORY-32, STORY-Q3). Retire
  composes the other parts of `story.md` and owns the edit of that file by the user.
- The readiness review refers the user to `roots story`, and `roots story` refers the user to
  the readiness review (STORY-27). `sweep` refers the user to the readiness review as well.
- `canon roots rm` removes a root without a book. It belongs to `roots`.
- `trail` states the retirement of a root in three places. Where CANON-2 refuses a given path
  that is at or under the path of a retired root, the refusal states that the root was retired
  (TRAIL-6). After the path of an origin root that was retired, `trail` states that the root was
  retired, with the path of its book (TRAIL-47). For a receipt of the root's own ledger of a
  retired root, `trail show` gives the path of the file in `ledger/` of the book (TRAIL-30).
  Retire gives `trail` the retirement whose recorded path of the root holds a given path, and
  the path of its book.
- Retire takes the trail of the root from `trail` as a typed result, and compiles `timeline.md`
  from it (RETIRE-37).
- Retire depends on `core`, on `story` and on `trail`, through the front doors of `story` and
  of `trail` (CANON-C6). `trail` depends on retire.

## Architecture decisions

| Id | Decision | Rationale |
|---|---|---|
| D1 | Retire computes the readiness review and the book from the data of the root that `core` reads in one read. The review is one computation over that data, and the compile of the book is another. `roots story` computes from the same read. The review keeps two values of that read for the release: the number of sources of the root, and the latest decision that acted on the root. | The verdict and the book describe one state of the index by construction, and not by two reads that happen to agree (RETIRE-Q2, STORY-Q1, CANON-C8). The two values are what RETIRE-46 compares. |
| D2 | The verdict is a type with two values: not ready, and no blocker found. It has no value for ready. The function that decides whether the verdict stops the retirement takes the acknowledgement `--allow unresolved` as its only input. | No code can state that a root is ready (RETIRE-12). `--yes` cannot reach the place that decides (RETIRE-14). Both hold by the type system and not by review. |
| D3 | One object in the operations layer carries a retirement from the plan of the bind to its end. It owns the order of the steps, the decision, and the condition that the release requires a verified book. The interface layer asks the confirmations and prints. Where a confirmation cannot be asked, the interface layer hands the case back to the operations layer, which decides the status and the summary. | One decision spans the bind and the release, with the questions of the interface between them (CANON-C2, CANON-C3, CANON-C10). The interface chooses neither a status nor a wording of the record. |
| D4 | Every exit after the bind that returns passes through one place, which settles the decision. What that place records depends on whether the root was released, and not on the step that failed. Where the root was released, that place leaves the status and the summary of the release unchanged. The settlement is written after the transaction of the release has ended, outside that transaction. | RETIRE-49 and RETIRE-50 hold for a step that is added later, without a list of steps. A status that is written inside the transaction is rolled back with it (the specification of `core`, D5). |
| D5 | One function composes the summary for a book that is bound while the root remains in the index. Each way to that end adds only the part that states what happened. | One meaning has one wording (CANON-C8, CANON-C9, RETIRE-49). |
| D6 | The compile directory is on the shelf itself, under a name that marks it as no book. The book gets its name by a rename. Where a book is replaced, the earlier book is moved aside, the new book is renamed in, and the earlier book is then removed. The README is the last file that the compile writes. | The compile directory and the book are on one file system, so the rename is atomic (RETIRE-27, RETIRE-Q1). A directory without a README is visibly incomplete to a person without Canon. |
| D7 | Retire decides whether a book on the shelf is the book of this root (RETIRE-26) from the `meta.toml` of that book, and not from the decisions in the index. It compares the two paths through the owner of path forms in `core` (CANON-5, CANON-C5). | Under the recording mode `Off` a bind leaves no decision. The decision from the disk holds under every recording mode, and for a book that another index bound. |
| D8 | The verification is part of the product and no test helper. It reads the files of the compile directory and takes nothing from the memory of the compile. It derives the fate words from the same owner as the compile. | The verification proves what is on the disk (RETIRE-28). With a second spelling of the fate words, the compile and the verification could agree on a wrong word or disagree on a right one (CANON-C8). |
| D9 | The fate word of an entry comes from the classification of standing that `core` owns and that the resolution account uses. The words of the fates come from the one owner of the transition vocabulary. Whether an entry is verified by content is computed from whether the entry holds a content hash, and is stored nowhere. | The inventory and the account rest on one classification of standing, so they differ for a source only in the three exceptions that RETIRE-Q2 states (CANON-C8). RETIRE-35 holds by construction. |
| D10 | Retire reads the receipts of the `apply` decisions once per retirement. The story, the README, the account and the inventory use that one reading. Retire passes it to `story` together with the data of the root. Notes and the locations of archive copies are read apart, when the story is composed. | The pages of one book rest on the same evidence (RETIRE-Q2). A change of the sources of the root during the retirement cannot enter one page alone. |
| D11 | The database access that only retire needs is in retire: the retirements that bound a book, the retirement whose recorded path of the root holds a given path, and the two values of RETIRE-46. The read of the data of a root is in `core`, because the readiness review, the book and `roots story` use it. | The owner of a query is the code that needs it (CANON-C7). |
| D12 | The shelf listing starts from the directories on the shelf. It joins each directory with the decision whose reference to a book ends in the name of that directory. | The shelf is the record, and the index is rebuilt or replaced (CANON-15). One key serves every book, also a book whose `meta.toml` holds no id of a decision. |
| D13 | The time zone of a retirement is determined once, when the retirement starts. The decision, `story.md`, the README and `meta.toml` take it from there. | RETIRE-42 holds by construction. |
| D14 | Retire composes the parts of `story.md` around the places in its operations layer, and takes the places from `story` through the front door of `story`. The bind requires the text of the story as an input. | The file `story.md` holds the text, so the text is composed in the operations layer (CANON-C9, CANON-C6). No bind is possible without a story (RETIRE-22). |
