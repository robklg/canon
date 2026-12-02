# Canon: user story map

Format: a user story map (Patton). The backbone is the row of activities. Each activity has user
tasks. Each user task is written as a job story (Klement): situation, motivation, expected
outcome. A user journey is a sequence of user tasks toward one goal.

**Support** of a user task, by fit–gap analysis: `fit` · `partial fit` · `gap`. The column
**Defect** states what is missing or wrong. "Low discoverability" means that the function exists
and the user does not find it. Delivery status (planned, in progress) is not kept on the map.

**Criticality** of a user task, by the consequence of a failure of the function that realizes it:

| Class | Consequence of a failure |
|---|---|
| `high` | A file is lost, or the index or the decision record states something false that the user acts on |
| `medium` | A result is wrong and the user can recover from it |
| `low` | The user loses convenience |

The class determines the rigor for the user task:

| | high | medium | low |
|---|---|---|---|
| Specification | Fully dressed use case (Cockburn) | Use-case brief (the row on this map) | Use-case brief |
| Verification | Every requirement has an automated test or a stronger method (a static check at build time, or enforcement by the type system) | Every functional requirement has an automated test | Tests at the author's judgment |
| Review | Review against the use case, the requirements and the product-level quality requirements | Review against the requirements | No separate review |

## Actors

| Actor | Type | Description |
|---|---|---|
| The user | Primary actor | Owns the storage and the archive. Makes every judgment. |
| A scheduler | Primary actor | Runs unattended checks, such as a fixity check (K1). |
| External tools | Supporting actor | Compute facts. They receive a worklist and return facts. |
| Storage | Supporting actor | Local disks and network shares. Can be unavailable, slow, faulty, or mounted at a different mount point. |

## User journeys

A journey shows one typical path, not the only path. In practice the user iterates within a
journey and switches between journeys. The user tasks are the stable structure of the map; the
paths are examples.

| # | User journey | Typical path |
|---|---|---|
| J1 | Resolve one root and retire it | G1 → O1 → D1 → O2 → G3 → R1 → T2 → T4 → L1 → L2 |
| J2 | Assemble one collection from several locations and archive it | D1 → O1 → A1 → A2 → (assembly) → A5 → R1; repeated when more content is found |
| J3 | Reduce the universe, largest reduction opportunity first | T1 → O1 → T5 → R1 or T2 → T4 → T1 |
| J4 | Change the arrangement of archived content | R5 (one step) |
| J5 | Preserve the archive and its records | K1, K2, K3, K4, K5 (unordered) |

## User tasks

### Gather

| # | Situation | Motivation | Expected outcome | Realized by | Criticality | Support | Defect |
|---|---|---|---|---|---|---|---|
| G1 | A directory is not yet a root | Add it as a root and index it | Its sources are available | `scan --add` | high | fit | |
| G2 | Files changed under a root | Update the index | Each changed source has its transition recorded: modified, moved or deleted | `scan`, `scan --missing` | high | partial fit | The walk is not resumable |
| G3 | Sources lack the facts needed to select them | Enrich them with external tools | Filters can use the new facts | `worklist`, `import-facts` | medium | fit | |
| G4 | The user classified files in another tool | Import the classification as facts | A filter can select sources by it | `import-facts` | medium | fit | |
| G5 | An organised library exists outside Canon | Add it as an archive root | Content that has a copy in the library is covered | `scan --add --role archive` | high | fit | |
| G6 | A directory tree contains directories under no root | List those directories | The user can choose which directories to add as roots | `scan --candidates` | low | fit | |

### Discover

| # | Situation | Motivation | Expected outcome | Realized by | Criticality | Support | Defect |
|---|---|---|---|---|---|---|---|
| D1 | The user has not examined a location | List and filter its sources | The user has the list of sources that match | `ls`, `facts` | medium | fit | |
| D2 | The user does not know which fact keys exist | List the keys and the distribution of their values | The user has the keys and values needed to write filters | `facts` | low | partial fit | Values of several keys for one source: low discoverability. Values cannot be sorted |

### Orient

| # | Situation | Motivation | Expected outcome | Realized by | Criticality | Support | Defect |
|---|---|---|---|---|---|---|---|
| O1 | The user is at a location they have not examined | See what it contains and which other locations share its content | The user chooses to assemble it, exclude it or leave it | `survey` | high | partial fit | Related locations are found by shared objects only, not by facts |
| O2 | The user notices something they cannot act on now | Add a note at the location | The note is shown when the user returns to the location | `note` | low | fit | |
| O3 | The user returns to a location | See the decisions and notes recorded there | The user continues without repeating earlier analysis | `trail`, `roots story`, `note` | medium | partial fit | In the trail, the order of decisions is unclear, and a decision with a wider scope is listed without the reason it matches |
| O4 | Several roots have unresolved content | See which root has the least unresolved content | The user can work on that root first | `roots`, `coverage`, `sweep` | low | fit | Low discoverability. `sweep` has no filter by root |

### Assemble

Assembly as a whole has no fixed sequence: the user decides what belongs to a collection during
the work. It is opportunity P1. The user tasks below are the ones with a defined form.

| # | Situation | Motivation | Expected outcome | Realized by | Criticality | Support | Defect |
|---|---|---|---|---|---|---|---|
| A1 | The user has a selection | See which other locations hold related content | The user has the list of related locations | `survey --affinity` | medium | fit | |
| A2 | New content relates to a collection that is already archived | See what is archived and the reasons recorded for its arrangement | The user extends the collection in its existing arrangement | `survey`, `trail` | medium | partial fit | The recorded reasons are not shown at this task |
| A3 | One command produced a set of sources | Pipe the result set into the next command | The next command lists, totals, archives or excludes the set | `-0` with `xargs` | medium | gap | No command accepts a result set as its selection |
| A4 | An assembly spans several queries and sessions | Save each query and see how the queries combine | A later session resumes from the saved state | none | medium | gap | No assembly artifact exists |
| A5 | A collection comes from locations with different directory structures | Give it one arrangement in the archive | The collection is one directory tree in its canonical home | manifest pattern | high | partial fit | Merging the structures is manual |

### Archive

| # | Situation | Motivation | Expected outcome | Realized by | Criticality | Support | Defect |
|---|---|---|---|---|---|---|---|
| R1 | A selection is ready to archive | Generate and review the manifest, then apply it | The content is in its canonical home | `cluster generate`, `apply` | high | fit | |
| R2 | An apply terminated abnormally | Resume it | The apply completes without manual repair | `apply --resume` | high | fit | |
| R3 | Duplicates stop the generation of a manifest | Keep one copy of each duplicate by a rule | The manifest is generated | `exclude duplicates` | high | partial fit | No tie-breaking rule for duplicates in one directory |
| R4 | The user runs an effectful command | Record the reason | The decision carries the reason | `--reason` | medium | fit | |
| R5 | Archived content needs a different arrangement | Change the arrangement inside the archive (curation) | The content has the new arrangement and stays archived | none | high | gap | No function exists |
| R6 | The user archives the residual of a location | Verify that the manifest omitted nothing | Nothing at the location is unresolved | `cluster status`, scan summary | high | partial fit | Empty directories are not transferred |

### Triage

| # | Situation | Motivation | Expected outcome | Realized by | Criticality | Support | Defect |
|---|---|---|---|---|---|---|---|
| T1 | The user does not know where to work next | Get the reduction opportunities ranked | The user works on the largest reduction opportunity | `sweep` | medium | fit | No function leads from a sweep entry to the action (X2) |
| T2 | Content is not worth keeping | Exclude it | The content is excluded, with a decision | `exclude` | high | fit | |
| T3 | The residual of a directory needs no further action | Record that judgment for the directory | The sweep no longer lists the directory | none | high | gap | No function exists. No registered term exists for this judgment |
| T4 | Sources are archived or covered | Delete their files | Storage space is reclaimed, and each deletion has a decision | `rm`, then `scan --missing` | high | partial fit | Canon observes the deletion and does not perform it |
| T5 | Two directories appear to hold the same content | Compare them by content hash | The user has the differences between the two | `compare` | high | fit | |

### Retire

| # | Situation | Motivation | Expected outcome | Realized by | Criticality | Support | Defect |
|---|---|---|---|---|---|---|---|
| L1 | A root appears to have no unresolved content | See what is unresolved on it | The user resolves the rest or judges the root resolved | `roots retire --dry-run`, `roots story` | high | partial fit | No drill-down from a count in the readiness review to its sources (X4) |
| L2 | The user judges a root resolved | Retire it | The book (the bound record of the root) is on the shelf in the archive, and the root is removed from the index | `roots retire`, `roots retired` | high | fit | |
| L3 | The user considers the whole universe | See the coverage and the retired roots | The user has the amount of unresolved content | `coverage`, `roots retired` | low | partial fit | The unresolved content of a root is shown only in its readiness review |
| L4 | A root must not be acted on for now | Suspend it | No command acts on the root until the user unsuspends it | `roots suspend` | medium | fit | |

### Preserve

| # | Situation | Motivation | Expected outcome | Realized by | Criticality | Support | Defect |
|---|---|---|---|---|---|---|---|
| K1 | The archive is stored for years | Run a fixity check | Silent data corruption is detected | `scan --verify` | high | fit | |
| K2 | The index of past applies is missing or has only coarse rows | Rebuild it from the apply receipts | The trail shows the origin and destination directories of each apply | `ledger reindex` | medium | fit | |
| K3 | A decision record is wrong | Add a correcting entry | The trail reports the corrected fact | none | high | gap | No function exists |
| K4 | A fact key has the wrong type or wrong values | Convert or delete the facts of the key | A filter on the key selects the intended sources | `facts convert`, `facts delete` | medium | fit | |
| K5 | The user works on archived content | Query and enrich archive sources | Queries and imports include archive sources | `--include archived` | medium | fit | Low discoverability: archive sources are omitted by default, without a notice |

## Requirements on the flow between user tasks

Such a requirement belongs to no single command, so it is stated on the map.

| # | From → to | Kind | Support |
|---|---|---|---|
| X1 | The result set of one command → the selection of the next command (A3) | Interoperability | gap |
| X2 | A sweep entry → the archive or exclude action for it (T1 → R1, T2) | Missing function | gap |
| X3 | A manifest stopped by duplicates → `exclude duplicates` → the manifest again (R3) | Interoperability | partial fit |
| X4 | A count in the readiness review → the sources behind it (L1) | Drill-down | gap |
| X5 | A crossing in `trail crossings` → its sources in `trail show` (O3) | Drill-down | fit; low discoverability |
| X6 | One assembly session → the next session (A4) | Missing function | gap |
| X7 | The judgment to delete → the deletion (T4) | Missing function | gap |

## Function allocation

Three judgments are allocated to the user by design:

- The readiness review proves that a root is not ready. It never certifies that a root is ready.
- The release of a retired root waits until the user has inspected the book (the bound record of
  the root).
- The sweep ranks reduction opportunities. It recommends no action.

## Opportunities

Format: an opportunity solution tree (Torres). The desired outcome is the one in the product
vision: the universe is resolved. An opportunity is a user need with no known adequate solution.

| # | Opportunity | Related user tasks | Solutions |
|---|---|---|---|
| P1 | The user cannot keep the state of an assembly across queries and sessions | A3, A4, X1, X6 | Notes and the decision trail keep part of it. Assembly artifact: no direction chosen |
| P2 | The user cannot go from a ranked reduction opportunity to the decision that resolves it | T1, X2, X3 | `sweep` ranks. No solution for the action |
| P3 | The user cannot record that the residual of a directory needs no further action | T3 | One candidate solution: a recorded judgment per directory. Not built |
| P5 | The user cannot change the arrangement of archived content | R5, J4 | None. Done once manually |
| P6 | The user cannot see progress on the whole universe | L3, O4 | Coverage and the list of retired roots show part of it |

Open design decisions. Each is a question about what Canon ought to do that no requirement
settles. The requirements in force stay in force until the product owner decides. The last
column lists rows of this map.

| # | Decision | User tasks on this map |
|---|---|---|
| P4 | Whether Canon performs deletions or only observes them | T4, X7 |
| DD1 | How scan establishes that the storage at the path of a root is the storage that the root was scanned on, and whether that check is a setting per root | G2, T4 |
| DD2 | Where the receipt of a deletion goes when the directory of the root does not exist or cannot be written, and what an exclusion does when the ledger root cannot be written | T4, T2, R3 |
| DD3 | What scan does when `--missing` is given with a path that exists | T4 |
| DD4 | Whether scan exits with a non-zero status when it skipped a target, or when the fixity check could not read a file | G2, K1 |
| DD5 | What scan does when the database fails on the write for one entry: end the run, or skip the entry and continue | G2 |
| DD6 | Whether a deletion and its receipt must survive a kill of the run together | G2, T4 |
| DD7 | Whether a decision records why no receipt was written | O3, R4 |
| DD8 | Whether a decision keeps `started` when the process reached its last step and could not write the terminal status | O3, R2 |
| DD9 | What scope a command with no path gets when Canon cannot determine the working directory: all roots, also for an effectful command, or a refusal | D1, T2, L4 |
| DD10 | What Canon does when a receipt file of the same name exists in the ledger directory, given that a decision id is unique within one index only and a root can outlive an index | K2, O3, R1, T2, T4 |
| DD11 | Whether a resume in a moving transfer mode removes an origin that still stands once it has verified the destination, or leaves the origin and records that file as retained | R2, T4 |
| DD12 | In which class a rebuild reports a decision whose receipt is readable and yields no rows, and how it reports an origin root of a receipt that matches no root in the index | K2 |
| DD13 | What a rebuild does with a receipt that no decision in the index refers to, after a loss of the database or a restore of an older copy: whether it restores the decision and its rows | K2, O3 |
| DD14 | What a copy does on a destination whose file system offers no synchronization: the copy fails, or Canon copies and states that the copy was not synchronized | R1, R2, L2 |
| DD15 | Whether the user can exclude empty content by giving its hash. The product-level specification says an empty file is not excluded through its object; the user documentation gives the hash as the explicit way | T2 |
| DD16 | Which exit status `compare` gives when no object is only in one side and it left out sources that have no content hash, and how a script tells "the sides differ" from "compare refused or failed" | T5, T4 |
| DD17 | Whether `compare` refuses, or states, two sides of which one is the same as the other or lies under it | T5, T2, T4 |
| DD18 | Whether `compare` always states how many excluded sources it left out of a side, or only when the filter asks for excluded sources | T5 |
| DD19 | Whether `compare` states the empty sources and the sources without a content hash that it left out per side, and whether it prints them on the standard output with the counts or on the standard error stream | T5 |

## Open questions

- The user often switches between journeys before one is finished. Is that a property of the
  work, or does it indicate an unmet need, such as resuming a journey that was left?
- Is the assembly artifact (A4, P1) the right solution to look for, or does the need behind it
  call for something else?
