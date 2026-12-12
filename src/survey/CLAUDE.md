# survey

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of survey. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Survey reports on a selection (register: Survey, Selection). It answers three questions about
the selection at once: how much of it has a copy in the archive, which other locations hold
copies of its content, and which content is held only here. The comparison has a direction: the
selection is the subject, and survey looks for copies of its content among the compared sources.
Survey decides by content hash: the same bytes are the same content, wherever the sources are
and whatever their names. Survey is a query command: it reads the index, changes nothing and
records no decision. The user relies on the result in two ways. At a location that the user has
not examined, the result is the ground on which the user chooses to assemble the location, to
exclude it or to leave it. After a finding of the sweep, the result is the ground on which the
user dismisses a place or keeps it.

Survey realizes the user tasks O1 and A1 of the user story map (`product/MAP.md`), and A2
together with `trail`. It serves the user tasks T1 (the sweep prints a `canon survey` command
for a finding), O2 and O3 (the summary shows the notes at the location) and A3 (`-0`).

O1 has high criticality, and this page holds its use case. A1 and A2 have medium criticality.
Their rows on the map are their use-case briefs.

Terms used on this page:

- **Selection**: the sources that a run reports on. SURVEY-1 and SURVEY-2 state which sources
  these are.
- **Compared sources**: the sources among which survey looks for copies. SURVEY-6 states which
  sources these are.
- **Copy**: a compared source that is not in the selection and maps to the same object as a
  source of the selection. A source of the selection has a copy at a location where such a
  compared source is at or under the location.
- **Location**: a directory in a root.
- **Related location**: a location that holds at least one copy and that survey found itself.
- **Reference location**: a location that the user gives with `--other`.
- **Archive location**: a location on an archive root that holds at least one copy.
- **Unique here**: an object is unique here where a source of the selection maps to it and no
  compared source outside the selection maps to it. The object of empty content is never unique
  here (SURVEY-7).
- **Overlap** of a location: the sources of the selection that have a copy at the location.
- **Total** of a location: the compared sources at or under the location.
- **Residual** (register: Residual): the sources of the selection that have no copy at the
  reference location. An empty source is never in the residual (SURVEY-7).
- **Complementary content** of a related location: the compared sources at or under the
  location that match every filter and map to no object of the selection.
- **Summary**: what survey prints without `--detail`.
- **Detail view**: what survey prints with `--detail <mode>`, in place of the sections of the
  summary.
- **Marked as suspended**: shown with a mark that says that the place is suspended. For the
  archive root that the user gives with `--archive`, the mark is the label `(suspended)`.
- **Printed labels**: the summary prints `unique here` for the objects that are unique here. It
  prints `N of M overlap` for the overlap of a location, where M is the number of sources of
  the selection that are not empty. It prints `(T total)` for the total of a location. It prints
  `+N more` for the complementary content of a location.

## Context of use (ISO 9241-11)

- The first look at a location that the user has not examined: a directory of an old backup,
  with unknown content (O1).
- The user follows a finding of the sweep and runs the `canon survey` command that the sweep
  printed, with or without `--other` (T1).
- The user excludes the location, or deletes its files, on the evidence of the result (T2, T4).
- The user compares the location with a related location next (T5).
- The selection is shaped by a filter, over one location or over all roots (A1).
- New content relates to a collection that is already in the archive (A2).
- The storage of the selection, or of a location that holds copies, is detached. The user works
  from the index.
- Other roots are suspended, among them archive roots.
- The selection holds empty files, sources without a content hash, excluded sources, and
  several copies of one content.
- The scope is in an archive root, or the working directory is.
- The user pipes a detail view into another program with `-0` and `xargs -0` (A3).
- The user returns to a location at which notes are recorded (O2, O3).

## Use case O1: see what a location contains and which other locations share its content

**Primary actor**: the user.

**Stakeholders and interests**:

- The user at a location that they have not examined wants to know how much of it is in the
  archive, where else its content is, and what is only here, to choose between assembling the
  location, excluding it and leaving it. The user dismisses content when the result says that
  a copy exists elsewhere. A wrong statement that content has a copy, or a source that is left
  out without notice, can cost a file.
- The user who follows a finding of the sweep wants to judge the finding: whether the content
  of the subject is at the counterpart, and which sources are not.
- The user who suspended a root wants its copies to count as before, and wants to see which of
  the places with copies are out of reach until the root is unsuspended.
- The user who pipes a detail view into another program wants a stream that holds paths only.

**Preconditions**: the location and the other roots have been scanned and hashed (G1, G2). The
result describes the selection and its copies as the index records them.

**Minimal guarantee**:

- MG1: Canon changes nothing: not the index, not a file, not a record.
- MG2: Canon states that content of the selection has a copy only where a compared source
  outside the selection has that content hash.
- MG3: Canon prints numbers only about the selection that the scope and the filters give, and
  about the locations that hold its copies. Where it leaves a path of the scope out, it states
  the path. Where it leaves out every path of the scope, it prints no number.
- MG4: In a bare stream of data, the standard output holds only paths (CANON-21, SURVEY-23).

**Success guarantee**:

- SG1: the user has the number of sources of the selection, the number of them that have a copy
  in the archive, and the number of objects that are unique here.
- SG2: the user has the locations that hold copies, each with its overlap and its total, and
  with the mark of each location whose compared sources are all on suspended roots (SURVEY-15).
- SG3: every source of the selection is accounted for: it has a copy, or its object is unique
  here, or it is in a stated count of sources that survey could not compare.
- SG4: the user has the notes that are recorded at the location.

**Trigger**: the user is at a location that they have not examined, after its first scan (G1)
or a listing (D1), or the sweep printed a `canon survey` command for a finding (T1).

**Main success scenario**:

1. The user runs `canon survey <path>`, with or without a filter (`--where`).
2. Canon resolves the scope and checks each path: it is under a root, the root is not
   suspended, the path has known sources, and the root is a source root.
3. Canon selects the sources of the selection.
4. Canon looks for copies of the content of the selection among the compared sources.
5. Canon prints the scope, the number of sources of the selection, the number of them that have
   no content hash, and the number of objects that are unique here.
6. Canon prints the number of sources of the selection that have a copy in the archive, and the
   archive locations.
7. Canon prints the related locations, each with its overlap and its total.
8. Canon prints the notes at the scope and below it.
9. The user chooses the next user task: a listing (D1), a look at related content (A1), a
   comparison with one location (T5), an exclusion (T2), a note (O2), or nothing.

**Extensions**:

- 1a. The user gives no path: the scope is the working directory, or all roots (CANON-1).
- 1b. The user gives `--global`: the scope is all roots (CANON-1).
- 1c. The user gives `--include excluded`: step 3 includes excluded sources.
- 1d. The user gives `--other`: step 7 shows the reference locations in place of the related
  locations.
- 1e. The user gives `--detail <mode>`: Canon prints the scope, the number of empty sources
  (SURVEY-7), the number of sources that are not empty and have no content hash (SURVEY-8),
  and the detail view. The detail view takes the place of the other numbers of step 5 and of
  steps 6 to 8. In a bare stream of data, the scope and the two numbers go to the standard
  error stream (CANON-21).
- 1f. The user gives `--archive <root>`: step 6 is limited to the copies on that archive root.
  Where that root is suspended, Canon answers and marks the root as suspended (SURVEY-11).
- 1g. The user gives `--affinity` with a filter: step 7 also shows the complementary content
  and the class of each related location (A1).
- 1h. The user gives `-0` with a detail view: Canon prints the absolute paths, each ended by a
  null character, and nothing else on the standard output (SURVEY-23).
- 2a. Canon cannot interpret the filter: Canon refuses the command and states the value that
  it cannot interpret (CANON-26).
- 2b. A path of the scope is under no root: Canon refuses the command (CANON-2).
- 2c. A path of the scope has no known sources: where no path of the scope has known sources,
  Canon refuses the command. Where other paths of the scope have known sources, Canon leaves
  the path without known sources out, states it and continues (CANON-3, CANON-4).
- 2d. A path of the scope is on a suspended root: Canon says which root is suspended and how to
  unsuspend it. Where other paths remain, Canon leaves the path out and continues (CANON-4).
  Where no path remains, Canon exits with a non-zero status and does not print `Error:`
  (CANON-19).
- 2e. Every path of the scope is at or under an archive root: Canon surveys nothing, states
  that survey works on selections on source roots, and exits with a non-zero status (SURVEY-3).
- 2f. The user gives paths of which some are at or under an archive root and some are on a
  source root: Canon surveys the paths on source roots and states each path that it left out
  (SURVEY-5).
- 2g. A reference location is under no root, is on a suspended root or has no known sources:
  Canon refuses the command (CORE-4, CANON-6, SURVEY-14).
- 2h. The user gives `--detail residual` without `--other`, or `--affinity` or
  `--detail complement` without a filter: Canon refuses the command.
- 3a. The selection holds no source: Canon reports an empty selection. It does not give the
  statement of 2e.
- 4a. The selection holds empty sources: Canon bases no statement on them and states their
  number.
- 4b. The selection holds sources that have no content hash: Canon cannot find a copy of them.
  Step 5 states their number.
- 4c. A copy is on a suspended root: the copy counts like any other copy. Steps 6 and 7 mark a
  location whose compared sources are all on suspended roots (SURVEY-15). In a list of
  locations that survey found, Canon lists such a location after the others (SURVEY-16).
- 6a. Canon found more archive locations or more related locations than it shows: Canon states
  the number that it did not show. With `--verbose` it shows all of them.
- 7a. Canon finds no related location: Canon states that it found no related locations.
- 8a. More than 5 notes are recorded at the scope and below it: Canon shows the 5 most recent
  notes and states the number of earlier notes. With `--verbose` it shows all of them.

## Functional requirements

Every requirement in these tables has priority Must have.

### The selection

| Id | Requirement | Derived from |
|---|---|---|
| SURVEY-1 | Survey shall take as its selection every present source on a source root that is at or under the scope and matches every filter. A source on a suspended root is not in the selection (register: Suspension). SURVEY-2 states which other sources survey leaves out. | O1 step 3, A1; register: Survey ("outward-looking comparison from a shaped selection"), Selection; the user documentation ("Survey works on source-side selections"). The question of a survey is how much of the content that is here is resolved, and the archive is where survey looks for the answer. Prevents a result over all roots in which the copies in the archive are counted as content that the user still has to resolve. |
| SURVEY-2 | Survey shall leave each excluded source out of the selection, unless the user gives `--include excluded`. A source is excluded where the source itself is excluded or its object is excluded. | O1-1c, T2; CANON-20; register: Exclusion ("released from attention"); the user documentation. Prevents content that the user dismissed from returning in every survey as content that is unique here or not in the archive. |
| SURVEY-3 | If every path of the scope is at or under an archive root, then survey shall survey nothing, shall state once that survey works on selections on source roots, and shall exit with a non-zero status without printing `Error:` (CANON-19). The statement shall give each archive root of the scope once. The statement shall refer to `canon trail` and `canon ls` for the place. Survey shall print no number of sources for the place. The checks of a path of the scope (CORE-4) and of a working directory on a suspended root (CORE-40) precede this statement. | O1-2e, A2; CANON-19; the user documentation ("a scope inside archive roots is refused"). A scope in the archive has no source on a source root, so the selection is empty by the definition of survey and not because the place holds nothing. Prevents an empty result that reads as "nothing is here" for a directory of the archive that holds sources. A number for the place would answer the question that survey does not take. |
| SURVEY-4 | If the scope is on a source root and the selection holds no source, then survey shall report an empty selection. | O1-3a, O1-MG3. The statement of SURVEY-3 follows from the roles of the roots, and never from an empty selection. Prevents a filter that matches nothing on a source root from being answered with a statement about archive roots. The user would look for the cause in the place and not in the filter. |
| SURVEY-5 | Where the user gives paths on source roots and paths at or under archive roots, survey shall survey the paths on source roots, and shall print only those paths as the scope. Survey shall print the statement of the paths that it left out (CANON-4) directly under the scope. | O1-2f, O1-MG3; CANON-4. Prevents a result whose scope line gives more places than survey read. CANON-4 holds for every path that survey left out, whatever the reason. Prevents the statement about a path without known sources from being lost when the user gives a path in the archive beside it. |

### The compared sources

| Id | Requirement | Derived from |
|---|---|---|
| SURVEY-6 | Survey shall take as the compared sources the present sources of every root, on source roots and on archive roots, suspended or not (register: Suspension), that are not excluded, are not empty and have a content hash. `--include excluded` does not make an excluded source a compared source. | O1 step 4, O1-MG2, O1-4c, A2; register: Suspension ("Its copies still count as evidence about other places", "content with a copy on a suspended archive root stays archived"), Exclusion ("dismissing a source … from consideration"); CANON-23. Where else the content is does not change when the user suspends a root: suspension is about the user's attention. Prevents content from being stated as unique here, or as not in the archive, because the root that holds its copy is suspended. Prevents a source that the user dismissed from counting as the copy that makes the content here dispensable. |
| SURVEY-7 | An empty source of the selection maps to no object that is unique here, is in no overlap, is not counted as having a copy in the archive, and is not in the residual. An empty source outside the selection is no copy, is no complementary content, and is not in the total of a location. Where the selection holds empty sources, survey shall state the number of sources that it left out as empty. | O1-4a, O1-SG3; CANON-23, CANON-Q4; register: Contentless ("stated, never silent"). Every empty file maps to the one object of empty content. Prevents an empty file from being stated as unique content, as content shared with every location that holds an empty file, or as content that is missing at a reference location that holds an empty file. Prevents an empty file from being dropped without notice. |
| SURVEY-8 | Survey shall state the number of sources of the selection that are not empty and have no content hash. Such a source is in the residual. | O1-4b, O1-SG3; CANON-Q4; the user documentation ("unhashed files can't be matched"). Such a source maps to no object, so survey can find no copy of it and cannot count its content as unique here. Nothing shows that its content is at the reference location. Prevents a result without unique content from reading as "everything here is elsewhere" while part of the selection was never compared. Prevents a residual that omits a file of which no copy is known. |

### The summary

| Id | Requirement | Derived from |
|---|---|---|
| SURVEY-9 | Survey shall state the number of sources of the selection and the number of objects that are unique here. It shall count an object that is unique here once, whatever the number of sources of the selection that map to it. Every other number that survey states about content is a number of sources. | O1 step 5, O1-SG1; the user documentation ("content that exists nowhere else in Canon's universe"). Several copies inside the selection do not make content harder to replace. Prevents a number that grows with the duplicates inside the location and overstates what the user would lose with it. |
| SURVEY-10 | Survey shall state the number of sources of the selection that have a copy on an archive root, beside the number of sources of the selection that are not empty, and as a share of that number. Survey shall list the archive locations. | O1 step 6, O1-SG1, A2; the user documentation ("your files with a copy in an archive"); register: Covered, Contentless ("never covered", "never unresolved"); CANON-23. Without this number the user learns that content is elsewhere and not whether it is in the archive. Without the archive locations the user who extends an archived collection does not learn where the collection is. An empty source can have no copy (SURVEY-7). Prevents a share that never reaches the whole of a location that holds an empty file, and that counts the empty file as content that is not in the archive. A source that is not empty and has no content hash stays in the second number, because nothing shows that its content is in the archive (SURVEY-8). Prevents a share that reads as "all of it is in the archive" while part of the selection was never compared. |
| SURVEY-11 | When the user gives `--archive <root>`, survey shall limit the archive section to the copies on that archive root. Where that archive root is suspended, survey shall answer, and shall mark the root as suspended. | O1-1f, A2; the user documentation; register: Suspension ("everything about it can be read"). The copies on a suspended archive root count in every survey (SURVEY-6). Prevents the refusal of a question about evidence that Canon counts in any case. |
| SURVEY-12 | Without `--other`, survey shall list the related locations. Without `--affinity`, survey shall list no location on an archive root among the related locations. SURVEY-10 lists the archive locations. For each related location that it lists, survey shall state the overlap of the location beside the number of sources of the selection that are not empty, and the total of the location. If survey finds no related location, then survey shall state that it found no related locations. | O1 step 7, O1-SG2, O1-7a, A1; the user documentation ("other places that share content with your selection"; "`--detail overlap --other <archive-path>` shows which files are at a given location"); register: Contentless ("Content identity has nothing to identify"); CANON-23. The overlap says how much of the selection the location holds. The total says whether the location holds more than that. Prevents a list of locations from which the user cannot tell a full second copy from a directory that shares one file. An empty source is in no overlap (SURVEY-7). Prevents a full second copy of a selection that holds an empty file from reading as a copy that lacks a file. A source that is not empty and has no content hash stays in the number, because nothing shows that its content is at the location (SURVEY-8). Prevents a line that reads as a full second copy while part of the selection was never compared. |
| SURVEY-13 | When the user gives `--other`, survey shall report on the reference locations in place of the related locations that it would find, in the order in which the user gave them. Survey shall accept a reference location on a source root and a reference location on an archive root. | O1-1d, T1; register: Counterpart ("the handoff maps a counterpart onto survey's `--other`"); the user documentation ("`--other` names locations instead of discovering them"). The user who judges one pair of places asks about that pair. Prevents a finding of the sweep whose counterpart is in the archive from having no command that judges it. |
| SURVEY-14 | If a reference location is on a suspended root, then survey shall refuse the command, shall say which root is suspended and how to unsuspend it, and shall print no result. | O1-2g, L4; register: Suspension ("Canon states it when the user gives a place on the root", "never a false 'empty'"); CORE-4; the user documentation (`survey --other` at a suspended place). A copy that survey finds on a suspended root is evidence. A reference location is a place that the user gives. Prevents a comparison with a place that the user put out of reach from reading as an ordinary result. |
| SURVEY-15 | For each location that survey lists, survey shall mark the location as suspended where at least one compared source is at or under the location and every compared source at or under the location is on a suspended root. Survey shall mark no other location that survey lists. A location shall have the same mark in the summary and in every detail view. | O1-SG2, O1-4c, L4; register: Suspension ("It applies to a whole root", "That a root is suspended is never hidden", "this is stated"); SURVEY-14. The mark says that the user reaches the copies at the location only after unsuspending a root. Where one copy is on a root that is not suspended, nothing needs to be unsuspended. A reference location that survey lists is on a root that is not suspended (SURVEY-14). Such a reference location holds no compared source where, for example, every source at the reference location has no content hash. Prevents the user from counting on copies at a place that is out of reach without knowing it, and a mark on a place that the user can reach. |
| SURVEY-16 | In each list of locations that survey found itself, survey shall list every location that is not marked as suspended before every location that is marked. This holds also where a marked location holds more copies. SURVEY-13 gives the order of reference locations. | O1-4c; register: Suspension ("this is stated, never the headline", "a copy on a suspended root can be pointed out as redundancy but never justifies a dismissal"). The first line of a list reads as the main result. Prevents a place on which the user cannot act from leading the list of places with copies. |
| SURVEY-17 | In the summary, survey shall show the notes that are recorded at the scope and at the directories below it, each with its date and its location. It shall show the 5 most recent notes, and shall state the number of earlier notes that it did not show. When the user gives `--verbose`, survey shall show all of these notes. | O1 step 8, O1-SG4, O1-8a, O2 ("The note is shown when the user returns to the location"), O3; the user documentation. Prevents the user from repeating an analysis whose result they noted at the location. |
| SURVEY-18 | Survey may shorten a list of locations in the summary, and a list of paths under a location in a detail view. Where survey shortens a list, it shall state the number of entries that it did not show. When the user gives `--verbose`, survey shall show every location and every path. Survey shall not shorten a bare stream of data (SURVEY-23). | O1-6a; CANON-Q4; A3; the user documentation ("... and 6 more locations (use --verbose to show all)"). Prevents a shortened list from reading as the whole result, and a pipe from receiving part of the sources. |

### The detail views

| Id | Requirement | Derived from |
|---|---|---|
| SURVEY-19 | When the user gives `--detail archived`, survey shall list, for each archive location, the sources of the selection that have a copy at the location, each with the paths of its copies there. | A2, O1-1e; the user documentation ("Which files are archived, and where?"). The paths of the copies show the arrangement of the archived collection. Prevents the user from placing new content of a collection in another arrangement than the one that the collection has. |
| SURVEY-20 | When the user gives `--detail unique`, survey shall print the path of each source of the selection that maps to an object that is unique here. | O1-1e; the user documentation ("Paths of files whose content exists nowhere else"). The number of SURVEY-9 says how much is only here and not which files. These are the files whose content is lost when the files of the selection are deleted (T4). A source in the scope that the filter does not match is not in the selection (SURVEY-1). Where that source is a compared source (SURVEY-6), the content of that source is not unique here. |
| SURVEY-21 | When the user gives `--detail overlap`, survey shall list, for each related location or each reference location, the sources of the overlap of the location, each with the paths of its copies there. | O1-1e, T5; the user documentation ("Which of my files are at that location?"). Prevents an overlap that the user cannot trace to the files on both sides before excluding one of them. |
| SURVEY-22 | When the user gives `--detail residual` with `--other`, survey shall list the residual. If the user gives `--detail residual` without `--other`, then survey shall refuse the command. | O1-2h, T1, T2, T4; register: Residual ("content found only here, not at the reference"); the user documentation. The user who judges a finding of the sweep dismisses the subject where its content is at the counterpart. Prevents a file that is not at the reference location from being absent from the list on which the user decides the dismissal. |
| SURVEY-23 | `--detail unique` is a bare stream of data in the sense of CANON-21. `--detail archived`, `--detail overlap` and `--detail residual` with `-0` are bare streams of data. When the user gives `-0`, survey shall print the absolute path of each source of the selection that the detail view lists, once, and shall end each path with a null character in place of a line break. | O1-1h, O1-MG4, A3, X1; CANON-21; the user documentation ("`-0` gives flat, deduplicated, absolute paths from your selection"). Prevents the next program in a pipe from receiving a heading, the scope or a statement as if it were a path. Prevents a path that holds a space from reaching the next program as two arguments, and a source that has copies at several locations from reaching it several times. |

### Affinity

| Id | Requirement | Derived from |
|---|---|---|
| SURVEY-24 | When the user gives `--affinity` with a filter, survey shall state for each related location the number of sources of its complementary content, and how many of these hold content that exists nowhere else. If the user gives `--affinity` or `--detail complement` without a filter, then survey shall refuse the command. | A1, O1-1g, O1-2h; register: Survey ("affinity is its assembly-oriented lens"), Assembly; the user documentation ("files here that match your filters but have different content from your selection"). The filter says what the user assembles. Without a filter, every other file at a related location would count as complementary content. Prevents the user from missing, at a location that shares content, the content that belongs to the collection and that the selection does not hold. |
| SURVEY-25 | With `--affinity`, survey shall show the class of a related location by its symbol. The classes are: Superset (`≥`), where the location holds copies of nearly all of the selection and holds complementary content; Lead (`>`), where the location holds copies of a part of the selection and holds complementary content; Subset (`⊆`), where the location holds no complementary content and most of the sources at the location are copies; Mirror (`=`), where the location holds copies, holds no complementary content, and holds a significant amount of other content that the filter does not match. | A1; the user documentation ("The four dispositions"; the sample "`⊆ 30 of 388 overlap (30 total)`", a Subset whose overlap is a small part of the selection and all of the location). The class says in one symbol what the user gains at the location: more content for the collection, or nothing beyond what the selection holds. Prevents the user from reading the numbers of each related location anew to find the locations that hold more. |
| SURVEY-26 | When the user gives `--detail complement` with a filter, survey shall list, for each related location, the sources of its complementary content. | A1, O1-1e; the user documentation ("What matching content is over there?"). The number of SURVEY-24 says how much complementary content a location holds and not which files. |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion | Refined by |
|---|---|---|---|---|
| SURVEY-Q1 | Functional suitability – Functional correctness | Invariant: survey shall account for every source of the selection: the source has a copy, or it maps to an object that is unique here, or it is in a stated count of sources that survey could not compare. | Each source of the selection is in exactly one of four groups: the sources left out as empty; the sources that are not empty and have no content hash; the sources that map to an object that is unique here; the sources that have a copy. Survey states the number of the first two groups. Where the result states no object that is unique here and no source without a content hash, every source of the selection that is not empty has a copy among the compared sources. This holds for a selection and an index of any size (CANON-C11). | SURVEY-6 to SURVEY-9; CANON-23, CANON-Q4 |
| SURVEY-Q2 | Functional suitability – Functional correctness | A detail view shall list the sources that the matching number of the summary counts. | With `--verbose` or `-0`: `--detail archived` lists exactly the sources that SURVEY-10 counts; `--detail unique` lists exactly the sources that map to the objects that SURVEY-9 counts; `--detail overlap` lists under each location exactly the sources of its overlap; `--detail complement` lists under each location exactly the sources that SURVEY-24 counts. | SURVEY-19 to SURVEY-21, SURVEY-26 |
| SURVEY-Q3 | Functional suitability – Functional correctness | Invariant: suspending or unsuspending a root that holds no source of the selection shall change no number that survey states about the selection. | For a selection on roots that are not suspended, the numbers of SURVEY-8 to SURVEY-10 and the overlap and the total of every location are the same before and after the user suspends or unsuspends any other root. Only the marks and the order of the locations differ. | SURVEY-6, SURVEY-15, SURVEY-16 |

## Known limitations (accepted risks)

- Survey reads the index and not the disk. It reports a file that changed or was deleted since
  the last scan as the index records it.
- Survey finds related locations by shared objects only, not by facts (the gap of O1 on the
  map). Two files that show the same picture and differ in one byte are two contents.
- A copy says that the content is at another place. It says nothing about the name of the copy,
  about the directory structure there, or about whether the user chose that place (register:
  Covered).
- A source without a content hash cannot be matched. Survey states the number of these sources
  and cannot say whether their content is elsewhere (SURVEY-8).
- Content of which every other copy is excluded is unique here (SURVEY-6).
- Survey does not show the reasons that are recorded for the arrangement of archived content
  (the gap of A2 on the map). The user reads them with `canon trail` at the archive location.
- Survey takes no scope in the archive (SURVEY-3). For a directory of the archive, the user
  lists the sources with `canon ls` and reads the history with `canon trail`.
- The classes of SURVEY-25 are stated in words. No requirement gives the share of the selection
  that is "nearly all", the share of the sources at a location that is "most", or the share at
  which other content is "significant".

## Interfaces

- Command: `canon survey [<path>…]`, with `--where`, `--include`, `--global`, `--other <path>`,
  `--archive <root>`, `--detail <mode>`, `--affinity`, `--brief`, `--verbose` and `-0`.
- `--detail` accepts `archived`, `unique`, `overlap`, `residual` and `complement`.
- `--include` accepts `excluded` only: a source on an archive root is never in the selection
  (SURVEY-1) and is a compared source whatever `--include` says (SURVEY-6).
- `--other` can be given several times. `--archive` takes a root by its id (`id:N`) or by its
  path (`path:/…`).
- `--brief`, with `--affinity`, leaves out the numbers and the class of SURVEY-24 and
  SURVEY-25.
- `-0` applies to `--detail archived`, `unique`, `overlap` and `residual`.
- The scope of survey follows CANON-1 to CANON-5, CORE-4 to CORE-6 and CORE-40. At a path of
  the scope that is on a suspended root, survey follows the register (Suspension) and CANON-19.
- A reference location is a path that survey requires for its result (CANON-6). CORE-4 gives
  the order of its checks.
- The specification of `expr` states the requirements on a filter.
- The sweep prints a `canon survey` command for a finding. The scope is a place on a source
  root. Where the finding has a second place, that place is `--other` (register: Counterpart;
  the user documentation of `sweep`).
- Survey depends on `core`, `expr` and `notes`. No other component depends on survey.

## Architecture decisions

| Id | Decision | Rationale |
|---|---|---|
| SURVEY-D1 | Survey takes its selection from the shared selection of `expr`, limited to source roots (SURVEY-1, SURVEY-2). Survey computes the compared sources itself (SURVEY-6). Where survey applies the filters to compared sources, for the complementary content, survey gives the filters to `expr` for the type check and for the evaluation. | The selection has one owner (CANON-C8), so that the sources that the user surveys are the sources that a listing with the same scope and the same filters showed (register: Selection). The compared sources follow another rule than a selection: they are on every root, suspended or not, and never hold an excluded source. The shared selection gives one set under one rule and does not give this second set. A rule of the expression language has one place (register: Expression facility). A filter that survey evaluated itself would select other sources than the same filter in the selection. |
| SURVEY-D2 | Survey looks up the sources of an object through one structure, and that structure accepts no empty source. The caller of the structure decides which roots and which excluded sources enter it. A computation of survey that reads sources without that structure applies the test for empty content of `core` itself. | Every computation that reads through the structure meets CANON-23 by construction: an empty file cannot create an overlap or an archive copy there. The rule for empty content is the same for every survey. The choice of roots and of excluded sources differs between the selection and the compared sources, so it stays with the caller. |
| SURVEY-D3 | Survey decides whether the scope is in the archive (SURVEY-3) from the roles of the roots, when it resolves the scope and before it selects sources. | A decision from an empty selection cannot tell a scope in the archive from a filter that matches nothing (SURVEY-4). |
