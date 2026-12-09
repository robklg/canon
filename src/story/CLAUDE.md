# story

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of story. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Story tells the resolution story of one source root (register: Story) as a list of places. For
each place it states what decisions did there and why, and what stands there now, whether or
not a decision concerns it. `canon roots story` is a query command: it reads the index, changes
nothing and records no decision. Story gives no verdict on the root. The statement that a root
is not ready for retirement belongs to the readiness review (`canon roots retire --dry-run`).
The judgment that a root is resolved belongs to the user.

Story also composes the places of a book: the list of places in the file `story.md` that
retirement binds into the book of the root. The places of a book are the same places with the
same counts. Their wording is that of a record which a person reads without Canon, after the
root has left the index.

The user relies on story in two ways. Before retiring a root, the user reads where the
unresolved content of the root lies and what was done with the rest. On returning to a root,
the user reads what was decided where, and why, without repeating the analysis.

Story realizes the user task L1 of the user story map (`product/MAP.md`), together with the
readiness review of `retire`. It realizes the user task O3, together with `trail` and `note`.
Through the places of a book it serves the user task L2.

Terms used on this page:

- **Place**: a directory of the root, or a file with a note, for which story states an entry.
  The root directory is a place. STORY-3 to STORY-9 select the places. STORY-11 replaces some
  of the selected places by a directory below them.
- **Entry**: what story states for one place: the path of the place and the lines below it.
  Among these lines are the transition lines and the standing lines.
- **To account for**: a place accounts for a source where the place is the nearest place at or
  above the directory of the source. A place that is a file with a note (STORY-4) accounts for
  the source at the path of that file. No other place accounts for that source.
- **Merged directory**: a directory that is not a place. The nearest place above it accounts
  for its sources.
- **Transition line**: a line of an entry that states a transition (register: Transition): the
  transition, the number of sources and the decisions. STORY-13 states for which transitions
  story states a line.
- **Standing line**: a line of an entry that states how many sources of the place have one
  standing (register: Standing).
- **Archived from here**: the standing of a present source that an `apply` transferred to the
  archive (CORE-12).
- **Missing**: a source that is no longer present and for which the index records neither a
  deletion that a scan observed nor an `apply` that moved the source to the archive.
- **Sources in question**: the present sources that are neither excluded nor empty, the sources
  recorded as deleted, and the missing sources.
- **Location**: a directory that a transition line gives as the destination of content, or that
  a standing line gives as the directory where copies of covered content stand.
- **Closing totals**: the lines after the places in the output of `roots story` that state the
  number of present sources of the root and the number of present sources in each standing.
- **Index of past transfers**: what the index holds about each `apply` (CANON-15), as the
  specification of `core` defines it.
- **Output of `roots story`**: what `canon roots story` prints.
- **Places of a book**: the places that story composes for the file `story.md` of a book.
  Retire composes the rest of that file.

## Context of use (ISO 9241-11)

- The readiness review of a root states counts. The user runs `roots story` to read at which
  places the sources behind those counts lie (L1).
- The user returns to a root, at any point of the triage, and reads what was decided where, and
  why (O3).
- A root with tens of thousands of sources in hundreds of directories.
- A root that is mostly resolved. The places that the user resolved by archiving or deleting
  hold few present files or none.
- One decision acted on sources in many directories, such as an exclusion of scattered files.
- The index holds excluded sources for which it records no decision.
- The storage of the root is detached, or the root is suspended. The user works from the index.
- Archive roots that hold the copies of the content of the root are suspended.
- Retirement: retire takes the places of a book from story. A person reads the book years
  later, without Canon, without the index and without the storage of the root (L2).

## Functional requirements

Every requirement in these tables has priority Must have. A requirement holds for the output
of `roots story` and for the places of a book, unless the requirement states one of the two.

### The command

| Id | Requirement | Derived from |
|---|---|---|
| STORY-1 | `roots story` shall take one root, which the user gives by its id or by its path. If the root has the archive role, then story shall refuse the command and shall refer the user to `canon trail`. | O3; register: Provenance card; the user documentation ("The target is a source root. An archive root's places are served by `canon trail` and its composition card"). `canon trail` describes the places of an archive root. Prevents a resolution story for a root whose content is the archive itself, where the provenance card is the statement that Canon makes about an archive location. |
| STORY-2 | If the directory of the root cannot be reached, then story shall not refuse the command, and shall state in its header that the directory cannot be reached. | L1; the user documentation ("For a suspended or unreachable root, the story shows what Canon last observed there, and the header says so"). Story reads the index and not the disk (STORY-C2). Prevents the user from taking the story for the present state of the storage. |

### Places

| Id | Requirement | Derived from |
|---|---|---|
| STORY-3 | Story shall account for each source that the index holds for the root, present or no longer present, in exactly one place. The root directory shall always be a place. | L1; register: Story ("everything it ever contained"). Prevents a source that no entry counts, and a source that two entries count. |
| STORY-4 | Story shall make a place of each directory at which a note is recorded. Where a note is recorded at a file, story shall make a place of that file. A note shall change the standing of no source. Story shall state no transition because of a note. | O3; register: Note ("never the record of actions"); the user documentation ("A directory gets a line when … it has a note"). Prevents the directory at which the user left a note from being merged into a larger place, where the user who returns does not find it. Prevents a note from being read as a decision. |
| STORY-5 | For each decision that has a reason and that acted on sources of the root, story shall make a place of the lowest directory that contains every directory in which the decision acted on sources of the root. The thresholds of STORY-9 do not apply to this place. A decision without a reason causes no place by this requirement. | R4, O3; the user documentation ("A directory gets a line when … it has an action you gave a reason"). Prevents a decision for which the user recorded a reason from being told only at a place that is wider than what the decision concerned, and from being merged because the decision concerned few files. |
| STORY-6 | Story shall make a place of a directory that is not a place by STORY-3 to STORY-5, where the directory differs from the nearest place above it. The grounds of a difference include the proportions of the standings of the sources (STORY-7) and the transitions that STORY-8 compares. Otherwise story shall merge the directory. Story shall compare a directory below a merged directory with the nearest place above it in the same way. | L1, O3; the user documentation ("Only some directories get a line. The rest merge into the nearest listed place"; "It differs from its surroundings"). Prevents one entry for a whole root, which does not show in which directory the unresolved content lies. Prevents one entry for each of thousands of directories, among which the user does not find that directory. The last sentence prevents a directory that differs from being hidden because the directory above it was merged. |
| STORY-7 | The comparison of standings in STORY-6 shall compare the proportions of the standings among the sources in question. The standings archived from here and covered shall count as one standing in this comparison. A directory that holds no source in question shall not become a place by the comparison of standings. | register: Exclusion ("released from attention"), Contentless ("never blocking"); CANON-23. Both standings, archived from here and covered, mean that a copy of the content is in the archive. Prevents a directory that holds only content that the user dismissed, or only empty files, from becoming a place by its standings, where nothing in it needs the attention of the user. Prevents a directory from becoming a place only because its content was sent to the archive from here and not from elsewhere. |
| STORY-8 | The comparison of transitions in STORY-6 shall take, for each archiving by an `apply` and for each deletion that a scan observed, the transition, whether a decision performed or observed it, and the destination. For an `apply`, the destination in this comparison shall be one destination for the whole decision, taken over every file that the decision transferred. The reason of a decision shall not be part of the comparison. | O3, R4. Prevents an `apply` that keeps the directory structure at the destination from making a place of every origin directory. Prevents two series of decisions with different reasons, spread over the same directories, from making a place of every directory. A decision with a reason gets its place by STORY-5. |
| STORY-9 | Story may merge a directory that differs (STORY-6) only where both of these are below their thresholds: the size of the present sources under the directory, and the weight of the transitions that story states for the sources under the directory. | L1, O3. A directory from which the user archived or deleted the content holds no present file and holds the transitions. Prevents the directories that the user resolved from being left out of the story because nothing stands there. |
| STORY-10 | The tolerance within which STORY-6 counts two proportions as equal shall be below 0.20. The threshold of STORY-9 for the size of the present sources shall not be above 5 MB. | L1. A tolerance of 0.20 merges the small directories of a mostly resolved root that still differ from their surroundings. A higher threshold of size merges small directories of photos. Prevents a directory that holds unresolved content from being merged away by a change of these values. |
| STORY-11 | Where a place holds no source directly in it, states no transition line, has no note at its own directory, is not the place of a decision by STORY-5, and has all the content that it accounts for under one directory below it, story shall replace the place by that directory. That directory is the lowest directory that contains all of that content. Where the place is the root, the root shall stay a place beside that directory. The replacement shall change only the place at which the content is shown. It shall change no sum over the places. | O3, L1; the user documentation ("A place with no files, action or note of its own, whose content all lies in one directory below it, is shown at that directory instead"). The user reads the content at the directory that holds it. Prevents a second, empty entry above the entry of the content. |
| STORY-12 | Where a place accounts for the sources of merged directories, the entry shall state the number of directories whose sources the place accounts for. | L1; CANON-Q4; the user documentation ("`· across 214 folders` shows how many that covers"). Prevents an entry that stands for many directories from reading as one directory. |

### Transitions

| Id | Requirement | Derived from |
|---|---|---|
| STORY-13 | Story shall state a transition line for these transitions and for no other: archived, where an `apply` transferred files of the root; excluded and restored, where a decision performed the transition and the decision reference (CANON-13) of a source refers to that decision; deleted, where a scan observed the deletion. Story shall state a transition at the places that hold the sources concerned, and not at the scope that the decision records (CANON-8). Story shall place the files that an `apply` transferred by the origin directory that the index of past transfers holds. Story shall place an exclusion or a restoration by the directory of each source whose decision reference refers to the decision, also where the source is no longer present. Story shall place a deletion that a scan observed by the directory of each source that the scan recorded as deleted. | O3; CANON-13; register: Story ("everything it ever contained"), Transition; the user documentation (the book format: the words of the story for archived, excluded and restored; the sample output: `no decision here` at a place whose sources a scan indexed). Prevents a decision from being stated at a place where it acted on nothing, and at one place with a count that belongs to several places. The fourth sentence prevents the count of an exclusion from leaving out the excluded sources that are no longer present. |
| STORY-14 | Story shall state a transition only where the index records the decision that performed or observed it. Story shall infer no transition from the standing of a source. Where the decision reference of a source refers to a decision that story cannot relate to a transition of STORY-13, story shall state no transition for the source, shall count the source by its standing alone, and shall treat the source as one on which no decision acted. | L1, O3; register: Decision, Observed vs. performed; CANON-17 states the same rule for a receipt ("It shall not infer a reason"). The user reads the story as the record of what was done, and retirement binds it into a book that is never rewritten. Prevents the story from stating a decision that nobody recorded. |
| STORY-15 | A transition line shall state the transition, the number of sources, and the ids of the decisions. Where a decision sent the content to a destination, the transition line shall state the destination. Where a scan observed a deletion, the transition line shall mark the deletion as observed by a scan. Where one decision acted on sources in several places, the transition line that states the decision at each of these places shall count, for that decision, exactly the sources on which the decision acted in that place. No place shall state the total of such a decision as its own count. | O3; register: Observed vs. performed ("an observation must never read as an act"); the user documentation ("One action at several places: partial counts at each, none of them the action's total"; "A deletion a scan observed is marked `scan-observed`"; the sample output: `excluded 4,890 files   across 3 decisions`, one count for the decisions of one transition line, STORY-16). Prevents the user from adding the same sources twice, and from reading a deletion that Canon observed as a deletion that the user decided. |
| STORY-16 | Story may state several decisions at one place in one transition line only where their transitions are the same, are all performed or all observed, and have the same destination. Such a transition line shall state each distinct reason that STORY-17 places at this line, with the ids of the decisions that have that reason. It shall give together, without a reason, the ids of the decisions whose reason an earlier transition line states. It shall state the ids of the decisions that have no reason, and that they have none. Where the size is not known for every decision of a transition line, the transition line shall state no size. Where it is not known for every decision of a transition line whether the files were moved or copied, the transition line shall not state that division. | R4, O3; CANON-Q4; the user documentation (the sample output: `across 3 decisions`, `· "installer junk"   #57, #61`, `· #63 — no reason given`). Prevents a reason that the user recorded from being lost when transitions are combined. Prevents content from being shown under a destination to which it did not go. Prevents a size or a division that covers part of the files from being read as covering all of them. |
| STORY-17 | Story shall list a place before the places below it. Story shall state the reason of a decision in full once: at the first transition line, in that order, that states the decision. Every other transition line of that decision shall give the id of the decision without the reason. | R4, O3; the user documentation (the sample output: `#66 · "final export before the disk goes"` at the root, and `#66` alone at `pictures/italy`). Prevents the reader from meeting the id of a decision before the reason of that decision. |
| STORY-18 | The output of `roots story` shall state a destination to which a decision sent content with `→`. It shall state a location where copies of covered content stand with `copies stand in`. It shall use neither wording for the other. The places of a book shall keep the same distinction in their own wording. | register: Covered ("though not archived from here"), Observed vs. performed; the user documentation ("`→` always means sent there by your action. `copies stand in` always means observed there today"). Prevents a location where copies happen to stand from reading as a destination that the user chose. |
| STORY-19 | Where the destinations of a transition line, or the copies of a standing line, lie in several directories that have no common directory below a root, story shall state directories below a root as the locations, each with the number of sources that it accounts for. Story shall not state a root alone as the location in that case. | L1; the user documentation (the sample output: `copies stand in /archive/staging-2019 (3,401), /archive/games (11)`). Prevents a line that states only that the copies are in the archive, which does not tell the user where the copies are. |

### Standing lines

| Id | Requirement | Derived from |
|---|---|---|
| STORY-20 | For each place, story shall state how many of the sources that the place accounts for have each of these standings: covered, archived from here, unresolved, excluded, empty (register: Contentless) and missing. Story shall state no line whose number is zero. STORY-21 and STORY-30 state which other lines story leaves out. Story shall not omit the line of covered, of unresolved or of missing sources where the place accounts for such a source. The line of unresolved sources shall state how many of these sources have no content hash. The line of covered sources shall state where the copies stand (STORY-18, STORY-19). | L1 ("See what is unresolved on it"); CORE-11; the user documentation (the table of lines; "any never-hashed count is called out"; "cannot be content-verified"). L1 expects the user to see the unresolved sources of a root. A source without a content hash cannot be verified by its content, so the user needs that number apart. |
| STORY-21 | Story may omit the line of excluded sources of a place only where the transition lines of the place state the same: the exclusions performed at the place count exactly the excluded sources of the place, and each source that those exclusions count is present. | the user documentation ("`excluded` — shown when the lines above don't already say it"); CANON-Q4. Where an exclusion at the place counts sources that are no longer present, an entry without the line reads as if every excluded file still stands at the place. Prevents that reading. |
| STORY-22 | Where the index records no decision for the exclusion of a source, story shall state that no decision is recorded for that exclusion. Story shall not state that no decision was made. Where this holds for some and not for all of the excluded sources of a place, story shall state the number of those sources. Where it holds for no excluded source of a place, story shall make no such statement. | T2; register: Exclusion ("consciously dismissing"); CANON-17 states the same rule for a receipt. An exclusion is always the decision of the user, and only the record of it can be absent. Prevents the story from stating that nothing was decided about content that the user dismissed. Prevents a place that holds both kinds of excluded sources from carrying no statement, and a place whose excluded sources all have a recorded decision from carrying a false one. |
| STORY-23 | The output of `roots story` shall state `no decision here` for a place only where no decision acted on the sources of the place and the place accounts for sources in question. | L1; the user documentation (the sample output at `minecraft-worlds`). Prevents `no decision here` at a place that holds only excluded sources or empty files. An exclusion is a decision (STORY-22), and an empty file needs none. |

### Suspended roots

| Id | Requirement | Derived from |
|---|---|---|
| STORY-24 | The output of `roots story` shall mark each location of a standing line where every copy that the location accounts for is on a suspended root. The mark shall belong to the location and not to the line. A location that accounts for copies on a suspended root and for copies on a root that is not suspended shall carry no mark. The output shall list the locations of a line that carry no mark before the locations that carry one. | L1; register: Suspension ("content with a copy on a suspended archive root stays archived … this is stated, never the headline"), Standing ("archived above merely-present above suspended — is what makes acting on a finding safe"); CORE-13. Before the user lets go of the storage of a root, the user must see which content has its only copies on a root that the user took out of reach. Prevents a mark on a whole line from casting doubt on a location that is on no suspended root. Prevents a location on a suspended root from standing first in a line. |
| STORY-25 | Where the content of covered sources, or of sources archived from here, is held only on suspended roots (CORE-13), the closing totals shall state, for each of the two counts, the number of those sources and the roots that hold their copies. | L1; CORE-13; register: Suspension ("counts it where leaving it out would mislead"). Prevents a total of covered content that hides that the copies of a part of it are only on suspended roots. Prevents the story and the readiness review from stating different roots for one fact (STORY-Q1). |

### The close of the output

| Id | Requirement | Derived from |
|---|---|---|
| STORY-26 | The output of `roots story` shall state the closing totals after the places. The closing totals shall count every present source of the root, also where STORY-28 leaves places out. | L1; CANON-Q4; the user documentation (the sample output: `Standing: 20,911 sources — 3,980 covered · 16,896 excluded · 35 unresolved (19 never hashed)`). Prevents a limit on the number of places from hiding that the root holds unresolved sources. |
| STORY-27 | Story shall state no verdict on whether the root is resolved or ready for retirement. The output of `roots story` shall state that this judgment is the user's, and shall give the command of the readiness review. | L1; the map, function allocation ("The readiness review proves that a root is not ready. It never certifies that a root is ready"); register: Resolution ("Canon can prove unresolved; it never certifies resolved"); the user documentation ("The story gives no verdict"). Prevents a second verdict beside the verdict of the readiness review. Prevents a story without unresolved sources from reading as a certificate that the root is resolved. |
| STORY-28 | The output of `roots story` shall show at most 50 places. Where the user gives `--limit N`, it shall show at most N places. Where the user gives `--all`, it shall show every place. Where it leaves places out, it shall state the number of places that it left out. | CANON-Q4; the user documentation ("`--limit N`: cap the number of place lines (default 50). Omissions are counted. `--all`: every place line"). Prevents an output of thousands of lines for a root with many places, and a shortened story that reads as the whole story. |
| STORY-29 | For each place, the output of `roots story` shall give the `canon trail` command for the path of the place. `canon trail` shall accept the command as story prints it. | O3; CANON-26; the user documentation (the sample output: `→ canon trail /mnt/old-disk/pictures`). The story states in counts what was decided at a place, and the trail lists the decisions. Prevents a command that the shell or `canon trail` does not accept, such as a path with a space that is not quoted. |

### The places of a book

| Id | Requirement | Derived from |
|---|---|---|
| STORY-30 | The places of a book shall state what the root ever contained and where each part went. They shall not state that a source is present at the root, nor that nothing stands at a place. They shall hold no line of sources that are archived from here and still stand at the root, and no `no decision here`. Story shall leave these lines out of the places of a book and shall not word them anew. | L2; register: Book ("A book once bound is never rewritten"), Retirement ("so the user can let go of the storage it was on"). After the retirement the user lets go of the storage. Prevents a book that keeps stating that files stand at a root which is gone. |
| STORY-31 | The places of a book shall carry no mark of a suspended root. The order of the locations of a line in the places of a book shall not depend on which roots are suspended. | L2; register: Book ("never rewritten"), Suspension ("until the user unsuspends it"). Which roots are suspended on the day of the bind is a fact of that day, whether a mark states it or an order shows it. Prevents a book that keeps stating a suspension which the user has ended. |
| STORY-32 | The places of a book shall use the plain words that the book format documents for a reader without Canon. They shall give no Canon command. | L2; CANON-Q5; register: Story ("self-explanatory, needing no index"), Book ("readable forever, without Canon"); the user documentation (the book format: "written for someone with no Canon and no memory of the place", and the table of the words of the story). Prevents a book whose reader needs the vocabulary of Canon, or a Canon command, to follow it. |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion | Refined by |
|---|---|---|---|---|
| STORY-Q1 | Functional suitability – Functional correctness | Invariant: the places together shall state the same counts as the resolution account of the root. The resolution account is the part of the readiness review with that heading (the user documentation of `roots retire`). | For every root and one state of the index: for each standing, the number of sources that all places together account for equals the number that the readiness review (`canon roots retire --dry-run`) states. For each standing of a present source, the number of sources that all places together account for also equals the number in the closing totals. The number of sources that are held only on suspended roots, and the roots stated for that number, are equal in the same way. The places of a book agree in the same way with the account of that book. | STORY-3, STORY-20, STORY-25, STORY-26; CORE-11 to CORE-13 |
| STORY-Q2 | Functional suitability – Functional correctness | Invariant: for each decision that story states in a transition line, the numbers of sources that the transition lines of the places count for the decision shall sum to the number of sources of the root on which the decision acted. | With `--all`, for every decision that story states in a transition line: the sum, over all places, of the number of sources that the transition line of the place counts for the decision equals the number of sources of the root whose decision reference refers to the decision. For a scan, the sum equals the number of sources of the root whose decision reference refers to the scan and that the scan recorded as deleted. For an `apply`, the sum equals the number of files that the index of past transfers holds for the decision and the root, and each of these files is counted once. The count of a transition line that states several decisions equals the sum, over these decisions, of the number of sources on which the decision acted in the place of the transition line. | STORY-13, STORY-15, STORY-16 |
| STORY-Q3 | Functional suitability – Functional correctness | The output of `roots story` and the places of a book shall tell one story. | Computed from one state of the index, the places of a book are the places of `roots story --all`: every place, without a limit. Each transition line of the one states the same transition, the same number of sources and the same decisions as the transition line of the other. The two differ only in their wording, in what STORY-30 to STORY-32 state, and in the division between archived from here and covered that CORE-12 allows. | STORY-3 to STORY-19, STORY-30 to STORY-32 |

## Constraints

| Id | Constraint | Derived from |
|---|---|---|
| STORY-C1 | `roots story` shall compute the story anew in each run, and shall store no part of it. | The user documentation ("shows the map of a root's places at any point in the triage, and records nothing"). Prevents a story that states an earlier state of the index. |
| STORY-C2 | `roots story` shall take every count and every statement about sources and decisions from the index. It shall read no receipt. | CORE-12; the user documentation ("Commands that read the index work with the storage detached"). A query that reads the receipt files becomes slower with every decision that the ledgers hold. The bind of a book and the rebuild of the index of past transfers read receipts. A query does not. |

## Known limitations (accepted risks)

- Story reads the index and not the disk. It tells a file that changed or was deleted since the
  last scan as the index records it.
- `roots story` decides by the origin and destination directories whether a source is archived
  from here. The places of a book decide it by the receipt where the book can read the receipt
  (CORE-12). The two can therefore divide the same sources differently between archived from
  here and covered.
- Story lists no source. It leads from a count to the places and from a place to `canon trail`.
  The map states the same gap for a count of the readiness review (X4).
- This specification fixes the thresholds of STORY-6 and STORY-9 only by the bounds of STORY-10.
  It does not fix how STORY-6 measures a difference, nor how STORY-9 measures the weight of
  transitions. A directory with a small share of unresolved sources can be merged. Its
  unresolved sources are then counted in the line of unresolved sources of the place that
  accounts for them (STORY-20) and in the closing totals (STORY-26).
- STORY-6 and STORY-8 do not list every ground on which a directory differs. STORY-8 states the
  comparison for archivings and observed deletions only.
- A location that accounts for copies on a suspended root and for copies on a root that is not
  suspended carries no mark (STORY-24). Such a location occurs where one location stands for
  directories of two archive roots.
- Where sources of a place are no longer present, a standing line and the transition lines of
  the place can state different numbers. Story states no explanation of the difference. The
  inventory of a book states the fate of each file.
- An empty file that an `apply` transferred is counted in the transition line of that `apply`
  (CANON-23) and, where it still stands at the root, in the line of empty files (CORE-11).
- A directory that holds no file is not indexed (SCAN-3). It is no place, and no entry states
  it.

## Interfaces

- Command: `canon roots story <id:N|path:/path>`, with `--limit N` and `--all`.
- On a suspended root, story follows the register (Suspension): the story of a suspended root
  can be read. Story states in its header that the root is suspended. Story adds no rule of
  its own to the register.
- The standing of each source follows CORE-11 to CORE-13. An empty file follows CANON-23 and
  the register (Contentless). A time follows CANON-27.
- `retire` takes the places of a book from story. `retire` composes the rest of `story.md`:
  the opening, the foreword, the guide to the entries, the tally, the gaps and the last page.
  `retire` also owns the edit of that file by the user, the readiness review and the book.
- The readiness review of `retire` refers the user to `roots story`, and `roots story` refers
  the user to the readiness review (STORY-27).
- The command of STORY-29 often gives a place that holds no present source, because the user
  resolved it. CANON-3 does not apply to `trail`, which reads the history of a place.
- Story depends on `core`. `retire` depends on story, through the front door of story
  (CANON-C6). The model of places is a finished result of story and stays in story (CORE-C2).

## Architecture decisions

| Id | Decision | Rationale |
|---|---|---|
| D1 | Story computes the counts and the standings from the data of a root that `core` reads in one read. The readiness review and the compile of a book compute from the same read. Story classifies each source with the classification of standing that `core` owns (CORE-11, CORE-12), and has no classification of its own. Notes and the locations of copies are read apart from that read. | STORY-Q1 holds by construction. The readiness review, the book and the story cannot state different counts for one root, because none of the three reads or classifies on its own (CANON-C8). |
| D2 | Story offers its computation over the data of a root that the caller has read. `roots story` reads the data itself. `retire` passes the data that it read for the book, together with the transfers that it read from the receipts. | The places of a book rest on the same read and on the same evidence as the account and the inventory of that book, so the pages of one book agree (STORY-Q1). A change of the sources of the root during the retirement cannot enter the places alone. |
| D3 | One composition in the operations layer produces the places for both outputs. A parameter selects the wording. The places, the counts, the transitions and the transition line that states a reason in full are computed once, before the wording. | The file `story.md` of a book holds the text, so the text is composed in the operations layer (CANON-C9). With two compositions, the book and the command would state one meaning in two forms, and the two forms would drift apart (CANON-C8, STORY-Q3). A difference between the two outputs exists only where the composition tests the parameter. |
| D4 | The locations of a line are selected, and ordered by their number of sources and then by their path, without regard to suspension. The marks of STORY-24 and the order by suspension are applied where a line of the output of `roots story` is worded, and nowhere before that. | The places of a book use the same selection. A selection or an order that depended on suspension would bring into a book what STORY-31 keeps out of it. |
| D5 | The rule that decides which directories are places belongs to story alone. `survey` and `sweep` each have a rule of their own for the directories that they report. The three share only the directory tree that `core` provides. | Each of the three rules is the function of its command: the three commands ask different questions of one tree. One shared rule would give the three commands one answer. The three rules are three meanings, and not three implementations of one meaning (CANON-C8). |
| D6 | The input of the computation holds no scope of a decision (CANON-8). | STORY-13 holds by construction: story cannot place a transition by a scope that the computation does not hold. |
