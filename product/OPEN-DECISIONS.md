# Canon: open design decisions

An open design decision is a question about what Canon ought to do that no requirement settles.
The requirements in force stay in force until the product owner decides. When a decision is
made, its answer becomes a requirement in a specification, and its row is removed here. An id is
not used again.

The rows are grouped by the specification that the answer belongs to. "Product" is the
product-level specification, the root `CLAUDE.md`. The last column lists the user tasks and the
flow requirements of the user story map (`MAP.md`) that the decision concerns.

## Product

| # | Decision | Rows of the map |
|---|---|---|
| P4 | Whether Canon performs deletions or only observes them | T4, X7 |
| DD7 | Whether Canon records anything under the recording mode `Off`, where CANON-11 says that it records nothing | O3, R4 |
| DD32 | Whether a run that a check refuses inside its transaction, before it changes anything, records a decision with the status `refused` (CANON-12, CORE-25) or no decision, because the rollback removes it (AD-2, EXCLUDE-15, EXCLUDE-Q1, and `facts convert`, FACTS-48) | T2, R3, O3, K4 |
| DD33 | What Canon states when it cannot write the receipt of an `apply` after the transfers, a case that CANON-11 does not list (a warning or an error, and which exit status), and whether a later command can write that receipt | R1, O3, K2 |
| DD34 | Whether a command whose plan holds no source, and that still changes something, records a decision as an effectful command (CANON-7, first sentence) or records none because its plan holds no item (CANON-7, last sentence). The cases: a `cluster refresh` that selects no source, and so removes the lock and writes the manifest again (ARCHIVE-20); a `roots rm` of a root that has no source, which removes the root and its notes (ROOTS-17 counts sources as its items); `roots suspend` and `roots unsuspend`, which change the root and count no items (ROOTS-12). The user documentation lists `roots rm/suspend/unsuspend` among the commands that write a decision record, and says "Removal is recorded as a decision" | R1, O3, L4 |
| DD63 | Whether a command that refuses because no given path has known sources (CANON-3) ends with a negative result, without `Error:` and with a non-zero status (CANON-19, like "nothing records a place"), or with an error | D1, T2, R1 |
| DD64 | What a command does when the user gives paths together with `--global` (CANON-1): use the paths, use all roots, or refuse; and whether it states that it ignored one of the two | D1, T2 |
| DD65 | Whether CANON-26 reaches a value inside a screen layout: a date in a column layout and a rounded size (`ls -l`), and a shortened content hash (`ls --duplicates`, the plan of `exclude set-object`), and the example value of 60 characters at most that `import-facts` gives for the values of a key that it did not store (FACTS-17), so that the value must be accepted when entered again or be shown in full | D1, T2, R3, G3 |
| DD66 | Whether a view over all roots, or over the working directory of a root that is not suspended, counts the sources that it leaves out on suspended roots, and whether a listing of `canon note` over all roots counts the notes that it leaves out on suspended roots ("including N on suspended roots", register: Suspension), or each leaves them out without a count because the suspension is the user's own act of attention | D1, O3, L4 |
| DD102 | In which form `roots story` refuses an archive root (STORY-1): as an error with `Error:`, or as a negative result in the sense of CANON-19, which does not list this case, and with which exit status (the same question as DD63 for another refusal) | O3 |
| DD104 | Which standing a source has that is no longer present and whose decision reference refers to an exclusion or a restoration, as where an exclusion of its object reached the source after it was gone (CANON-13 then replaces the reference to the scan that recorded the deletion). The options: missing, which the readiness review and the book state as absent without a recorded reason, although the exclusion is recorded; deleted, where a scan recorded its deletion before, which the index no longer links to the source and which only the receipt of that scan lists; or excluded, a fate of the register. Story reads no receipt (STORY-C2) | L1, L2, T2 |
| DD105 | What `canon trail` and `trail crossings` do for a given path that is under no root and at or under the path of a retired root: refuse the command as CANON-2 requires, with the statement that the root was retired (TRAIL-6), or state the retirement as a result and exit with the status zero; what the statement holds: only that the root was retired, also the path of its book, or also the decisions whose recorded scope held the path (CORE-26); on which stream the statement is printed, also under `--jsonl`; and which retirement is stated where several given paths are at or under the paths of different retired roots. Or is this a product-level question: whether every command that takes a scope states that the root was retired, and where its book is, when it refuses a given path that is under no root and at or under the path of a retired root, as the register requires for a place on a suspended root; and whether `canon trail` then refuses like every other command, gives the retirement as its result with the status zero, or gives it as a negative result (CANON-19) | O3, L2 |
| DD112 | What `canon trail` and `trail crossings` do where no path is given and the working directory is under no root and at or under the path of a retired root: use all roots, as CANON-1 requires, or state the retirement as for a given path (TRAIL-6, DD105), so that the same place gives the same result whether the user gives its path or stands in it (TRAIL-1) | O3, L2 |
| DD93 | Whether the register (Suspension) allows `roots comment` on a suspended root, because a comment is a label on the root as a whole and changes no standing, or keeps the refusal that it states for every act | L4, L1 |
| DD158 | Whether the scope of a decision (CANON-8) gives only the places where the command changed something, or also a place for which it read input and changed nothing, such as a root for which `import-facts` read import lines and stored no value | O3, G3 |

## `scan`

| # | Decision | Rows of the map |
|---|---|---|
| DD1 | How scan establishes that the storage at the path of a root is the storage that the root was scanned on, and whether that check is a setting per root | G2, T4 |
| DD3 | What scan does when `--missing` is given with a path that exists | T4 |
| DD4 | Whether scan exits with a non-zero status when it skipped a target, or when the fixity check could not read a file | G2, K1 |
| DD5 | What scan does when the database fails on the write for one entry: end the run, or skip the entry and continue | G2 |
| DD6 | Whether a deletion and its receipt must survive a kill of the run together | G2, T4 |

## `core`

| # | Decision | Rows of the map |
|---|---|---|
| DD8 | Whether a decision keeps `started` when the process reached its last step and could not write the terminal status | O3, R2 |
| DD9 | What scope a command with no path gets when Canon cannot determine the working directory: all roots, also for an effectful command, or a refusal | D1, T2, L4 |
| DD10 | What Canon does when a receipt file of the same name exists in the ledger directory, given that a decision id is unique within one index only and a root can outlive an index | K2, O3, R1, T2, T4 |
| DD11 | Whether a resume in a moving transfer mode removes an origin that still stands once it has verified the destination, or leaves the origin and records that file as retained | R2, T4 |
| DD12 | In which class a rebuild reports a decision whose receipt is readable and yields no rows, and how it reports an origin root of a receipt that matches no root in the index | K2 |
| DD13 | What a rebuild does with a receipt that no decision in the index refers to, after a loss of the database or a restore of an older copy: whether it restores the decision and its rows | K2, O3 |
| DD14 | What a copy does on a destination whose file system offers no synchronization: the copy fails, or Canon copies and states that the copy was not synchronized | R1, R2, L2 |

## `compare`

| # | Decision | Rows of the map |
|---|---|---|
| DD16 | Which exit status `compare` gives when no object is only in one side and it left out sources that have no content hash, and how a script tells "the sides differ" from "compare refused or failed" | T5, T4 |
| DD17 | Whether `compare` refuses, or states, two sides of which one is the same as the other or lies under it | T5, T2, T4 |
| DD18 | Whether `compare` always states how many excluded sources it left out of a side, or only when the filter asks for excluded sources | T5 |
| DD19 | Whether `compare` states the empty sources and the sources without a content hash that it left out per side, and whether it prints them on the standard output with the counts or on the standard error stream | T5 |

## `expr`

| # | Decision | Rows of the map |
|---|---|---|
| DD20 | Whether a filter that uses `excluded?` or `archived?` without the matching `--include` states that the default left those sources out, or includes them | D1, K5, T2 |
| DD21 | Whether Canon states that a key has no facts when the key is used with `?` alone: a misspelled key, or `Archived?`, selects no source, and with `NOT` every source, without a statement | D1, G3, T2, R1 |
| DD23 | Whether Canon checks the names that a pattern gives against what the storage of the destination allows, such as a `:` from a time of day | A5, R1 |
| DD24 | What value a source has for a key when the fact stored on its content cannot be read | G4, K4 |

## `exclude`

| # | Decision | Rows of the map |
|---|---|---|
| DD25 | Whether `exclude clear-object` and `exclude set-object --hash` accept a content hash in the form that a receipt records (`sha256:<hash>`) and in the shortened form that the plan of `set-object` shows, or only the full bare form that `list-objects` prints, and whether a receipt is a place where Canon shows a value (CANON-26) | T2, O3 |
| DD26 | Whether `exclude set-object` and `exclude duplicates` state in their summary the number of sources that they left unchanged, by reason (no content hash, object already excluded, no kept copy, at or under the preferred path), so that a run with `--yes`, which shows no plan, states them too | T2, R3, X3 |
| DD27 | Which scope the decision of an object-level exclusion or restoration records: the place that the user gave (a file, a scope, or global scope for `--hash`), or each place that holds a source of the object, so that the trail of every such place finds the decision | T2, O3 |
| DD28 | What `exclude set`, `exclude duplicates` and `exclude set-object` do with a directory on an archive root given as the scope: refuse it, state it as left out (CANON-4), or select nothing | T2, K5 |
| DD29 | What `exclude set-object --hash` does for content that has no present source on a root that is not suspended, or no source at all: refuse, state that there is nothing to exclude, or exclude the content ahead of a later scan | T2 |
| DD30 | Whether the filter of `exclude duplicates` also applies to the kept copies, or only to the sources that it may exclude | R3, X3 |
| DD31 | Which part of the plan of an exclude command goes to the standard output and which to the standard error stream | T2, A3, X1 |

## `archive`

| # | Decision | Rows of the map |
|---|---|---|
| DD35 | What `cluster generate` does when it selects no source: write a manifest without a lock, as `cluster refresh` does (ARCHIVE-20), or refuse; in both cases it records no decision (CANON-7) | R1 |
| DD36 | Whether `cluster refresh` keeps the comments in the manifest (such as a pattern that the user commented out, and the lines in which `cluster generate` gives each filter as the user gave it through an alias) and the keys of `[options]` and `[output]` that Canon does not know, or keeps only the values of the keys that it knows (ARCHIVE-11) | R1, A5 |
| DD37 | Which terminal status (CANON-12) the decision of `cluster generate` or `cluster refresh` gets when an error stops the command after it recorded the decision | R1, O3 |
| DD38 | What `cluster generate` and `cluster refresh` do where the time zone of the machine has no name and keeps one fixed offset all year: refuse (ARCHIVE-13, which records no fixed offset because of daylight saving time) or record that offset, and whether the line of the time zone in a manifest may hold an offset | R1, A5 |
| DD39 | Whether `apply` makes the checks of ARCHIVE-24 to ARCHIVE-29 before it asks for confirmation, as R1 orders steps 8 and 9, so that a confirmed run is not refused for a cause that was known before the question, or after the confirmation, where a refusal records a decision with the status `refused` (CORE-25) | R1, R2 |
| DD40 | Whether `apply` checks, before it writes, that the storage at the destination archive root is attached and is the storage on which the root was scanned, so that it does not write files onto the storage that holds the mount point, record them as archived and remove their origins, and by which evidence: that the directory of the root exists, or the evidence that DD1 settles for `scan` | R1, R2, L1, L2 |
| DD41 | What `apply` guarantees when another Canon process changes the index or applies the same manifest between the checks and the transfer, as the fit criterion of CANON-Q3 for archive | R1, R2 |
| DD42 | What `apply` does when the transfer of one file fails: continue with the other entries and end with the status `partial`, or stop | R1, R2 |
| DD43 | Which terminal status an `apply` records when it skipped entries whose origin vanished or changed after the checks (ARCHIVE-34) and no transfer failed: `completed`, or `partial`, which R2 gives as a reason to resume | R1, R2, O3 |
| DD44 | Whether `apply` exits with a non-zero status when it ends with the status `partial` or `interrupted` | R1, R2 |
| DD45 | Which places the scope of the decision of an `apply` gives (CANON-8): the scope that the header of the lock holds (ARCHIVE-10); under `--root`, only the paths of the header that concern the entries that the run covers; or also the destination directory, which the decision already keeps as the destination of each transfer (CORE-26) | R1, O3 |
| DD46 | Which earlier decision the receipt of an `apply` states (ARCHIVE-33, CANON-9) for an entry where the run set the decision reference of two sources, the source of the origin and a source at the destination: the decision of the one, of the other, or of both; this happens in a move to another storage device, and in a placement at a path where the index holds a source recorded as deleted | O3, K2, L2 |
| DD47 | Whether the receipt of an `apply` that places a file at a path where the index held an excluded source recorded as deleted (ARCHIVE-31) lists a restoration for that source, as CANON-9 ("or restores an exclusion") can be read, or lists only the transition archived with the decision that the source referenced before | R1, T2, O3 |
| DD48 | How the files that a killed `apply` placed and registered come to be listed in a receipt that is linked to a decision (ARCHIVE-Q2), also where a scan indexed them before the resume: the resume lists them and sets their decision reference to its own decision, also where that reference is the decision of the killed run, which kept `started` and has no receipt (CANON-13 and ARCHIVE-33 then need that case); or the resume or a later command writes the receipt of the killed run and settles the status of its decision (near DD8) | R2, O3, K2, L1, L2 |
| DD49 | What `cluster status` prints as the command that continues an `apply`, given that ARCHIVE-36 requires the transfer mode of that run and the manifest records none: the copy form with the hint to add `--move` or `--rename`, the transfer mode of the last `apply` of the manifest as its decision records it, or no command | R2, R6 |
| DD50 | Whether `cluster status` states the sources at the recorded scope that the lock does not hold (sources without a content hash, sources indexed after the lock was written), so that one command answers R6, and what the summary of a scan states for R6 | R6, L1 |
| DD51 | In which class of ARCHIVE-41 `cluster status` counts an entry that fits two: an entry that has a file at its destination, is not registered and has no origin (the class of a file at the destination, or the class of a missing origin), and an entry without a destination whose origin is missing (the class without a destination, or the class of a missing origin) | R6, R2 |
| DD52 | Whether `cluster status` keeps the accepted risk that it states a refresh as the next step for entries whose path relative to the scope is missing, without taking into account whether the pattern also uses a fact that some sources have no value for, or ARCHIVE-43 holds without that exception, so that `cluster status` states no refresh after which `apply` still refuses | R6, A5 |
| DD53 | Whether `cluster status` exits with a non-zero status (CANON-19) when it states no next step because a cause stops it, or when an entry needs attention | R6, L1 |

## `ls`

| # | Decision | Rows of the map |
|---|---|---|
| DD54 | What `ls` does with a scope of several paths of which some are at or under an archive root and some under a source root: whether it takes in the sources on archive roots under the archive paths only (LS-4 per path), or only where every path is at or under an archive root | D1, K5 |
| DD55 | Whether `ls` and `worklist` state how many excluded sources the default left out (CANON-Q4), whether `worklist` states how many excluded sources `--include excluded` took in, and whether such a number counts the excluded sources at or under the scope or only those that the filter would also select | D1, G3, T2 |
| DD56 | Which form the path of a line of the listing has: relative to the scope, to its root or to the working directory, or absolute; whether the form depends on whether the user gave the scope as a path; whether `-0` prints an absolute path (LS-10 allows both forms); and how two sources with the same relative path are told apart under several paths or under all roots | D1, A3, X1 |
| DD57 | In which order `ls` lists the sources, and the duplicate groups and their sources, where the user gives no `--sort`, and in which order it lists the sources that are equal under the key | D1, A3 |
| DD58 | Which mark the long format shows where more than one applies (a source-level and an object-level exclusion; an exclusion of a source on an archive root), and whether it shows the marks where LS-4 takes in the sources on archive roots without `--include` | D1, K5, T2 |
| DD59 | On which stream `ls --duplicates` prints the groups, its summary and the numbers of LS-13 and LS-14 (the same question as DD19 for `compare` and DD31 for `exclude`) | D1, A3 |
| DD60 | Which exit status `ls` and `worklist` give when the selection is empty, and how a script tells "nothing matches" from a refusal | D1, A3, G3 |
| DD61 | Whether `ls --duplicates` states a size for a duplicate group, and which: the size of one copy or of all copies of the group; and what it states where the index holds sources of one object with different sizes | D1, T2 |
| DD62 | Whether `-l`, `-0`, `--sort` and `-r` together with `--duplicates` are refused, applied to the groups, or ignored | D1, A3, X1 |

## `worklist`

| # | Decision | Rows of the map |
|---|---|---|
| DD67 | Whether `worklist` takes the sources on archive roots into the selection also where a path given as an argument is at or under an archive root, as `ls` does (LS-4), or only where the working directory is the scope (WORKLIST-4). Until a decision, WORKLIST-3 holds for a given path. If the answer is yes, DD54 concerns `worklist` too | G3, K5 |
| DD68 | What `worklist --emit` does with a key that has no facts and with a key of mixed type: write `null` for every source and each value in the form of its type, or refuse the key, as EXPR-2 and EXPR-10 do for a text that compares, reports, modifies or places the value (near DD21). Until a decision, WORKLIST-10, WORKLIST-12 and WORKLIST-13 hold | G3, K4 |
| DD69 | What `worklist --emit` does with a text that holds an accessor or a modifier, such as `DateTimeOriginal\|year` or `source.path[0]`: refuse it, emit the value of the key expression as a report key does (EXPR-1), or take the whole text as the name of a key (WORKLIST-9) | G3 |
| DD70 | What `worklist --unique-content` does with the empty sources of the selection that have a content hash: print an entry for each of them, or print no entry for them and state their number, as `ls --duplicates` does (LS-13). Until a decision, both forms meet WORKLIST-14, WORKLIST-15 and WORKLIST-Q1 | G3 |
| DD71 | Which of the sources of one object gets the entry under `worklist --unique-content` (WORKLIST-14), and in which order `worklist` prints the entries. The choice matters where the storage of one copy is detached and another copy can be read, and where one copy is on an archive root, because `import-facts` stores no fact for a source on an archive root without `--allow archived` | G3, K5 |
| DD72 | Whether the form of the value of a field of the entry, such as `mtime` in seconds since the epoch (WORKLIST-6), is part of the public interface of WORKLIST-Q3, and whether a new field of the entry is a breaking change. Until a decision, WORKLIST-Q3 holds the names and the presence of the fields | G3 |

## `story`

| # | Decision | Rows of the map |
|---|---|---|
| DD95 | By which measure a directory differs from the nearest place above it (STORY-6): with which sources of that place the directory is compared (all sources under that place, or only those that it accounts for), and whether the share of the sources in question among all sources under the directory is a ground (STORY-7); by which measure the transitions under a directory are small (STORY-9), and whether the present sources and the transitions at places below the directory, such as the place of a note or of a reasoned decision, count in the two measures of STORY-9; and which values the thresholds have inside the bounds of STORY-10. The values are a calibration that a release may change; the bounds are requirements | L1, O3 |
| DD96 | Whether a difference in the locations of the copies of covered content makes a directory a place. One rule gives two grounds for a place: a difference in the standings and a difference in the transitions (STORY-6 to STORY-8). The user documentation (`docs/src/commands/roots/story.md`) gives three: "It differs from its surroundings: in standings, actions or covered-copy locations". STORY-6 states the two grounds and does not exclude the third | L1, O3 |
| DD97 | Whether exclusions and restorations take part in the comparison of transitions (STORY-8), and so whether a directory that holds only an exclusion without a reason becomes a place. One rule keeps exclusions out of that comparison, as STORY-7 keeps excluded sources out of the comparison of standings: content that the user dismissed is no question. The sample output of the user documentation (`docs/src/commands/roots/story.md`) shows such a place: `system-cache`, whose only line is an exclusion without a reason. No source states whether a restoration takes part. STORY-8 states the comparison for archivings and observed deletions only | O3, T2 |
| DD98 | In which order `roots story` lists the places that are below one directory, and which places `--limit N` keeps (STORY-28). STORY-17 settles that a place comes before the places below it | L1, O3 |
| DD99 | Whether `roots story` shows the text of a note at the place of the note, or only gives that place an entry (STORY-4), given that O3 expects the user to see the notes recorded at a location. For showing the text: a note is the statement of the user beside the standings of its place, and story reads the notes when it composes the places. Against: the sample output of the user documentation (`docs/src/commands/roots/story.md`) shows no note | O3 |
| DD101 | How many locations a line states at most (STORY-19). CANON-Q4 settles that a line states what it leaves out where the omission would mislead | L1 |
| DD103 | Whether story may leave out the line of excluded sources at a place that also holds sources of another standing. One rule allows the omission only where every other count of the place is zero. The sample output of the user documentation (`docs/src/commands/roots/story.md`, the place `downloads`) leaves the line out beside 35 unresolved and 1,204 deleted sources. STORY-21 states the two conditions that both support and does not decide this one | L1, T2 |

## `trail`

| # | Decision | Rows of the map |
|---|---|---|
| DD106 | Which exit status `canon trail` gives for a recorded place that has no event, and `trail crossings` where nothing crossed (TRAIL-39, TRAIL-40): zero, or a non-zero status as a negative result (CANON-19); and how a script tells that result from a refusal (the same question as DD60 for `ls`) | O3, X5 |
| DD107 | Which notes the timeline of `canon trail` lists where `--limit` leaves decisions out (TRAIL-12, TRAIL-13); and whether the limit applies with a time selection, where it also leaves out decisions that the heading of a day would count (TRAIL-25) | O2, O3 |
| DD108 | Whether a view of places in `canon trail` states the number of decisions with global scope that it does not list (TRAIL-9), as the book does at the end of its timeline | O3 |
| DD110 | Whether every list that `canon trail` and `trail show` cut has an invocation that shows the rest, as TRAIL-44 requires for `trail crossings`: the places of the scope and the `drew from:` lines of `trail show` (TRAIL-28, TRAIL-29), and the origin lines and the lines with an id of the provenance card (TRAIL-53) | O3, X5, A2 |
| DD111 | What `trail show <id>` states, and which exit status it gives, where no decision has the id: an error, or a negative result (CANON-19) | O3, X5 |
| DD113 | What a global view of trail leaves out for a suspended root (TRAIL-9, TRAIL-12), also with a time selection and for `trail crossings --global`, given that the register (Suspension) requires such a view to leave the root out: every decision and note that has a place on the suspended root, or only those whose places are all on suspended roots; whether a transfer row with one end on a suspended root is left out; whether the view counts what it leaves out (with DD66); and whether the line of the origins that the provenance card left out (TRAIL-53) states how many of them are on suspended roots | O3, L4 |
| DD115 | How `canon trail` and `trail crossings` match a path of the view against transfer rows that hold the path in the other normalization form, after a scan from storage that returns that form (TRAIL-4, TRAIL-10, TRAIL-32, TRAIL-37): try the forms of the path of the view against the transfer rows, as TRAIL-37 does for a given end, or match the form under which the view was resolved only. TRAIL-4 heals the form only for a path that the check of TRAIL-2 reads, and not for a path that has sources in the new form or for the path of a root | O3, A2, L2 |
| DD120 | Whether `canon trail` adds the command `canon trail show <id>` with the argument where the user gives one argument of digits only and CANON-2 refuses it because the working directory is under no root, as the statement of an unrecorded place does (TRAIL-5) | O3, X5 |
| DD121 | Which form of a place the view of `canon trail` uses where the index holds records of the place under two Unicode normalization forms, such as sources under the form of a later scan and transfer rows under the earlier form: only the first form that CANON-5 finds (TRAIL-4), or every form under which the index holds a record, so that the transfers and the totals of the place stay in the view after the scan; and whether the totals of `canon trail` and of `trail crossings`, which tries the forms against the transfer rows (TRAIL-37), may then differ (TRAIL-Q3) | O3, A2, K2 |
| DD122 | From which record the heading of a day (TRAIL-25) counts the files of each fate: the counts that the decision recorded, or the sources whose decision reference is the decision now (CANON-13), a number that shrinks when a later decision changes the reference; and whether, in a view of places with a time selection, the heading counts only the sources at or under the view or all sources of the decision | O3 |
| DD123 | Whether the JSON object of a decision (TRAIL-59) holds every field that the index records for the decision: also the command line, the version of Canon, the time zone that the decision records, and the receipt of each place of the scope, so that a program can read what `trail show` shows (TRAIL-27) | O3 |
| DD124 | Whether `canon trail` prints the provenance card in a view of places where the user gave a time selection (TRAIL-48): the card after the events of the period, as without a time selection, or no card, as the totals are absent there (TRAIL-22) | O3, A2 |
| DD125 | What trail states beside an origin root that was retired or removed, where a root was added later at or above its recorded path: nothing, because a root of the index contains the path (TRAIL-47), or the retirement with the book and the removal, because the content came from the earlier root (TRAIL-11); and, where the later root is suspended, whether the card states the suspension | O3, A2, L2 |
| DD126 | Whether the heading of a section of `trail crossings` that gives a given end states that the root at that end was retired or removed, as an entry does (TRAIL-47) | O3, L2 |

## `coverage`

| # | Decision | Rows of the map |
|---|---|---|
| DD73 | What `coverage` does at a scope at or under an archive root where the user does not give `--include archived`: take the sources on archive roots into the selection, as `ls` does (LS-4), or leave them out and report on no source; and what the numbers then state, given that a present, non-empty source on an archive root is itself an archive copy of its content. COVERAGE-3 states the default only for a scope that is not at or under an archive root | K5, L3 |
| DD74 | Whether `coverage` states how many excluded sources the default left out (CANON-Q4), so that the user who takes the numbers as the amount of unresolved content can tell dismissed content from content that was never in the selection (the same question as DD55 for `ls` and DD18 for `compare`) | L3, O4, T2 |
| DD75 | What `coverage` states as the share of archived sources where the selection holds no non-empty source that has a content hash (only empty sources, only sources without a content hash, or no source): 0%, 100%, or no share | O4, L3 |
| DD77 | What the compact report holds: which columns a line has and in which order; whether it has a line for all roots together; where it states the number of empty sources (COVERAGE-8): in a column or on the standard error stream; and what `--compact` prints for a scope that is not all roots | O4, L3, X1 |
| DD78 | Whether `coverage` states the numbers per root where the scope is given paths on more than one root; whether the report over all roots lists a root that holds no source of the selection; in which order it lists the roots, given that O4 asks for the root with the least unresolved content; and whether, for a scope over all roots, the number of sources whose content is held only on suspended roots (COVERAGE-11, COVERAGE-15) is stated for each root, for all roots together, or both, in the full report and in the compact report | O4, L3 |

## `notes`

| # | Decision | Rows of the map |
|---|---|---|
| DD79 | Whether `note -m` records a decision. CANON-7 requires a decision for every effectful command and excepts only `ledger reindex`. The register (Note) keeps notes apart from the record of actions, the user documentation lists `note clear` alone among the commands that record a decision, and the trail shows each note as an entry of its own beside the decisions. The answer also settles what "act" means in the register (Suspension): NOTES-11 treats adding a note as an act that a suspended root refuses | O2, O3 |
| DD80 | What `note --clear` does when no path is given and the command has no location, because the working directory is under no root or `--global` is given. CANON-1 then gives all roots as the scope. The choices: refuse; or clear the notes of all roots that are not suspended, after a confirmation that states their number | O2 |
| DD83 | What the view counts for the locations below and above its location: notes, or locations that hold a note (the user documentation says the first in its text and shows the second in its sample output); and whether `--limit` applies to the view | O2, O3 |
| DD84 | Whether CANON-3 applies to `note`: a path given to `note` that lies below a root and has no known sources is refused, while the working directory without known sources is accepted (CORE-5). Known sources include sources recorded as deleted, so the case is a directory of which no source was ever indexed (not yet scanned, or empty), and a location whose sources a scan recorded as moved. The trail takes a note at a path as evidence that the path has a history and is excepted from CANON-3. With CANON-3 in force, a note at such a path can be added from inside the directory and cannot be shown or cleared by its path | O2, O3 |
| DD85 | Whether a note follows its location when a scan records the sources at that location as moved, or stays at the path where the user added it, where the view no longer shows it "when the user returns to the location" (O2) | O2, O3, G2 |
| DD86 | What `canon note` prints, and which exit status it gives, when the view finds no note at, above or below its location, or a listing finds no note: nothing and status 0, a statement, or a negative result in the sense of CANON-19 ("nothing records a place"). The same question as DD60 for `ls` | O2, O3 |

## `roots`

| # | Decision | Rows of the map |
|---|---|---|
| DD87 | Whether `roots comment` records a decision, as CANON-7 requires of every effectful command and as `note clear` does, or records none because a comment is a label on the root; and, if it records one, whether it takes `--reason`; the same question as DD79 for `note -m` | O3, R4 |
| DD88 | Whether `canon roots` states the number of suspended roots that it leaves out when it lists other roots (CANON-Q4; register: Suspension, "counts it where leaving it out would mislead"), or leaves them out without a count because the suspension is the user's own act; the same question as DD66 for sources | L4, O4 |
| DD90 | What `canon roots` does when it lists no root, in the cases that CANON-19 does not settle. Which exit status and which statement it gives where: the index holds no root; no root is at or under the given path, also where the path lies below a root that is not suspended; `--suspended` is given and no root is suspended. The exit status only, where no path is given, or a path that is under no root, and every selected root is suspended: ROOTS-8 states the statement for that case. CANON-19 settles the case in which the given path is the path of a suspended root or lies below one | O4, L4 |
| DD92 | What the confirmation of `roots rm` states for a root that has no book and that `roots retire` would refuse (an archive root; a source root while no archive root exists): the command that retires the root, as ROOTS-15 requires for every root without a book, or no such command, because the user would be sent to a command that sends the user back to `roots rm` | L2 |
| DD94 | Whether `roots rm`, `roots suspend` and `roots unsuspend` repeat the checks of ROOTS-D1 inside their transaction (the index holds the root; for `roots rm`, the root is not suspended; for `roots suspend` and `roots unsuspend`, the root is not already in the state that the command gives it), and refuse or state the no-op of ROOTS-11 there, where another Canon process changed the root after the first check, as EXCLUDE-15 does for exclude (register: Suspension; CANON-Q3); or accept that window, as EXCLUDE-D2 does for a single target. Without the repeated checks, a suspended root can be removed after the confirmation, two concurrent suspensions each record a decision, and a decision can record the removal or suspension of a root that another process removed. A neighbour of DD32 | L4, O3 |

## `survey`

| # | Decision | Rows of the map |
|---|---|---|
| DD127 | Whether an excluded source on an archive root counts as a copy in the archive for survey. SURVEY-6 keeps every excluded source out of the compared sources, while the filter `archived?` (EXPR-27) does not leave an excluded copy out; where both mean "has a copy in the archive", CANON-C8 requires one owner of that meaning | O1, A2, T2 |
| DD128 | Whether, with `--affinity`, the list of related locations holds locations on archive roots (without `--affinity` it holds none, SURVEY-12) | A1 |
| DD129 | Which directory survey reports as the location of a copy: the directory that holds the copy or a directory above it; how nested directories are reported; whether a directory inside the scope, or the scope itself, can be a related location; and whether survey lists a location for every copy | O1, A1 |
| DD130 | In which order survey lists locations beyond SURVEY-16, and what the number beside an archive location counts: the sources at the archive location, or the sources of the selection that have a copy there, so that the summary and `--detail archived` show the same number | O1, A2 |
| DD131 | What `--detail residual` lists when the user gives several reference locations: the sources that have no copy at any of them, the sources that lack a copy at one of them at least, or one list per reference location; and whether the view with `-0` gives the same answer as the view without it | O1, T1 |
| DD132 | The affinity classes (SURVEY-25): the share of the selection that is "nearly all"; the share of the sources at a location that is "most", where the user documentation also says "high overlap"; the share at which other content is "significant"; whether every related location has a class; and what "nowhere else" in "(K unique)" is measured against, including whether an excluded copy counts | A1 |
| DD133 | Whether `--detail archived`, `--detail overlap` and `--detail complement` state the number of sources without a content hash, and whether a bare stream of data states the numbers of empty sources and of sources without a content hash on the standard error stream or not at all (the same question as DD19 for `compare` and DD59 for `ls`) | O1, A3 |
| DD134 | Whether the summary states how many sources of the selection have copies on suspended roots only (register, Suspension: "counts it where leaving it out would mislead"), beside the mark of each location (SURVEY-15); near DD66 | O1, L4 |
| DD135 | Which exit status survey gives for an empty selection and for a selection of which no source has a content hash, and how a script tells "nothing is unique here" from these cases (the same question as DD60 for `ls`) | O1, A3 |
| DD136 | Whether `--archive <root>` also limits `--detail archived`, and, where it does, whether that view marks a suspended `--archive` root that holds no copy of the selection; and what survey does when the given root is a source root | A2 |
| DD137 | What survey does with flag combinations that no requirement covers: `-0` without `--detail` or with `--detail complement`; `--brief` without `--affinity`, or together with `--detail`; `--other` together with `--affinity` or `--detail complement`, and there whether a reference location without a copy gets a class or is listed as having no complementary content | O1, A1, A3 |
| DD138 | What survey does when a reference location is a path of the scope, contains one, or lies under one: refuse, or answer with the copies outside the selection; and whether it states the case (the same question as DD17 for `compare`) | O1, T1, T5 |
| DD139 | Whether survey always states how many excluded sources it left out of the selection (CANON-Q4), or only where a filter uses `excluded?` (the same question as DD18 for `compare` and DD55 for `ls`; DD20 asks it for the filter alone) | O1, T2 |

## `facts`

| # | Decision | Rows of the map |
|---|---|---|
| DD140 | What `import-facts` does with a line that is no import line (no JSON object, not UTF-8, no `source_id` or no `basis_rev`, or a field that no entry of `worklist` holds), with a `source_id` that the index does not hold, and with a source that is recorded as deleted: end the run, or leave the line out and count it in the summary (FACTS-19); and whether the run continues after one import line failed and was undone (FACTS-18), and whether the summary counts that line. The same kind of question as DD5 for `scan` | G3, G4 |
| DD141 | Which terminal status the decision of an import gets when the run ends early (FACTS-21): `interrupted` or `partial`. The user documentation allows both. The same question as DD37 for `cluster` | G3, O3 |
| DD142 | Whether `import-facts` checks that a content hash that a tool gives (FACTS-3) has the form of a SHA-256 hash, and what it does where the source already has another content hash: replace it, leave the line out and count it, or refuse. A wrong hash can make content covered that has no copy in the archive | G3, T4, L1 |
| DD143 | What becomes of the facts that are stored on a source when the content of the source is identified later, by an import or by a scan: they stay on the source, as the register (Fact) allows, or they move to the content; and, where they move and the content already holds a fact of the key, which value stays | G3, G2, D1 |
| DD144 | What `import-facts` does with a name that starts with `source.`, such as the name that `worklist --emit source.mtime` wrote, when a tool passes the field `facts` of the entry on: store it as a content fact, leave it out and count it, or refuse; and whether a value under the name `content.hash.sha256` is the content hash of the source, as a value under `hash.sha256` is (FACTS-3) | G3 |
| DD145 | What `import-facts` does with a value for a key of mixed type: store it where it fits one of the types, or not store it and give the `canon facts convert` command | G3, K4 |
| DD146 | Which excluded sources the number of FACTS-23 holds: the excluded sources at or under the scope, or only those that the filters would also select. The same question as DD55 for `ls` | D1, T2 |
| DD147 | Which exit status `canon facts` gives when the selection is empty, and how a script tells that from a refusal. The same question as DD60 for `ls` | D1, D2 |
| DD148 | In which order `canon facts` prints the rows of a report where the user cannot choose one (by count, by value, by time), which rows `--limit` then keeps, and whether `--limit` applies to the list of keys and to the rows of a grouped report | D2 |
| DD149 | What the row filter of a row is for a key of mixed type (FACTS-35), where EXPR-10 refuses every comparison on the key: no row filter, with a statement, or a filter that the language does not have yet. Until a decision, FACTS-30 and FACTS-Q6 except such a row | D2, K4 |
| DD150 | Which key the name `hash` is for `facts delete` and `facts convert`: the content fact `content.hash` (FACTS-38), or the content hash, which FACTS-39 refuses; what the two commands do for a name that starts with `source.`, for which FACTS-38 decides nothing; and what they do for a key that has no facts | K4 |
| DD151 | What `facts delete` does when a failure stops it after it recorded the decision: delete every fact of its preview or none (FACTS-58, FACTS-D6); and whether the count that its decision states and the deletion read the facts in one transaction, so that an import that commits between them cannot make the decision state another number than the deletion removed. Until a decision, FACTS-58 holds | K4, O3 |
| DD152 | Which scope the decisions of `facts delete --on object`, of `facts convert` and of `prune` record: the places that the user gave, global scope where the user gave none (FACTS-51, FACTS-63), or each place that holds a source whose fact the run changed or deleted, so that the trail of every such place finds the decision. The same question as DD27 for `exclude` | K4, O3 |
| DD153 | Whether `prune --orphaned-objects` deletes the sources recorded as deleted that the story and the book of their root state (register: Story, "everything it ever contained"); whether it deletes them on a suspended root (register: Suspension, "everything about it can be read"); and whether the preview and the summary state their number per root. Until a decision, FACTS-60 holds | L1, L2, O3, L4 |
| DD154 | Whether `prune --stale-facts` and `prune --excluded-facts` delete the facts that are stored on a source that is recorded as deleted on a suspended root ("A deleted file contains nothing"), or leave them because "Nothing is done on a suspended root, and everything about it can be read" (register: Suspension). Until a decision, the register holds | L4, O3 |
| DD155 | What `facts delete` does when the user gives several places and one of them is on a suspended root: refuse the command (FACTS-57), or leave that place out, state it and run on the other places, as `exclude` and `cluster generate` do (register: Suspension, "an act or a view that covers more than the suspended root leaves that root out"; CANON-4). Until a decision, FACTS-57 holds | L4, K4 |
| DD156 | Which fields a line of `facts convert --list` holds and in which order, and what the third field of the sample in the user documentation holds; which fields the line that states the empty files holds (FACTS-47), and how a program tells it from a line of FACTS-46; and, with `-0`, how a program finds the end of a line when FACTS-46 gives "at least" four fields, each ended by a NUL | K4, A3 |
| DD157 | Whether the preview and the summary of a conversion state every distinct lossy and removed value, or the most frequent ones with the number of the others. Until a decision, FACTS-44 and FACTS-51 hold | K4, O3 |
