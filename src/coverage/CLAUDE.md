# coverage

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of coverage. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Coverage reports how much of a selection (register: Selection) has a copy in the archive. It
counts the sources of the selection. Among the sources that have a content hash and are not
empty, it states how many have content with an archive copy, and how many do not. Over all
roots it states these numbers for each root and for all roots together. Coverage is a query
command: it reads the index, changes nothing and records no decision. The numbers are evidence
for the judgment that content is resolved (register: Resolution, Covered). The judgment is the
user's. The user relies on coverage in two ways. The numbers per root show which root has the
least content without a copy in the archive, so that the user can work on that root first. The
numbers for all roots together show how much of the universe still has no copy in the archive.

Coverage realizes the user task O4 of the user story map (`product/MAP.md`), together with
`roots` and `sweep`. It realizes the user task L3, together with `roots retired`.

Terms used on this page:

- **Archive copy**: a present, non-empty source on an archive root. The specification of `core`
  defines this term.
- **Held only on suspended roots**: content that has at least one archive copy, and every
  archive copy of which is on a suspended root (CORE-13).
- **Full report**: what coverage prints without `--compact`.
- **Compact report**: what coverage prints with `--compact`.
- **Printed labels**: the full report prints these labels:
  - `Total sources`: the sources of the selection.
  - `Hashed`: the sources that have a content hash.
  - `Empty files`: the empty sources.
  - `Archived`: the sources that are counted as archived (COVERAGE-5, COVERAGE-9).
  - `Unarchived`: the non-empty sources that have a content hash and are not counted as
    archived.
  - "with content": the non-empty sources that have a content hash.

## Context of use (ISO 9241-11)

- Several source roots hold unresolved content. The user chooses the root to work on first
  (O4).
- The user considers the whole universe and wants to know how much work remains (L3).
- The user is in a directory of a root and asks about that directory, with or without a filter.
- A root was never hashed, or only a part of it was.
- A root holds many empty files.
- Several sources of the selection hold the same content.
- A library was added as an archive root (G5). Its content has archive copies that no `apply`
  placed.
- The user has more than one archive root and asks about one of them (`--archive`).
- An archive root is suspended.
- The storage of the sources or of the archive is detached. The user works from the index.
- Another program reads the compact report.
- A selection holds hundreds of thousands of sources.

## Functional requirements

Every requirement in these tables has priority Must have.

### The selection

| Id | Requirement | Derived from |
|---|---|---|
| COVERAGE-1 | Coverage shall take as its selection every present source that is at or under the scope and matches every filter. A source on a suspended root is not in the selection (register: Suspension). COVERAGE-2 and COVERAGE-3 state which other sources coverage leaves out. | O4, L3; register: Selection; EXPR-26. Prevents numbers about other sources than the sources on which an effectful command acts with the same scope and the same filters. |
| COVERAGE-2 | Coverage shall leave each excluded source out of the selection, unless the user gives `--include excluded`. Where the user gives `--include excluded`, coverage shall count an excluded source like every other source of the selection. | T2; CANON-20; register: Exclusion ("released from attention"); the user documentation ("hiding excluded and archived sources"). Prevents content that the user dismissed from counting as content that still has no copy in the archive. |
| COVERAGE-3 | While the scope is not at or under an archive root, coverage shall leave each source on an archive root out of the selection, unless the user gives `--include archived`. | K5; CANON-20; the user documentation ("Global overview of all source roots", "Include archive roots in analysis"). A present, non-empty source on an archive root is itself an archive copy of its content. Prevents the copies in the archive from raising the share of archived sources among the sources that the user still has to resolve. |

### The numbers

| Id | Requirement | Derived from |
|---|---|---|
| COVERAGE-4 | The full report shall state the number of sources of the selection. It shall state the number of these sources that have a content hash, and the share of the selection that this number is. An empty source that has a content hash is in the number of sources that have a content hash. | O4, L3; CANON-Q4; the user documentation ("how many sources are hashed", "**Hashed**: sources with a content hash", "Coverage, duplicate detection, and cluster selection skip sources with no content hash"). Coverage cannot compare a source without a content hash with the archive. Prevents the share of archived sources from reading as a statement about every source while a part of the selection was never compared. |
| COVERAGE-5 | Coverage shall count a source as archived where the source has a content hash, is not empty, and has content with an archive copy. The content hash alone decides whether content has an archive copy. The path and the name of a source do not decide it. Without `--archive`, an archive copy on any archive root counts, also on a suspended archive root (register: Suspension). A source with the standing archived from here and a source with the standing covered are both counted as archived. | O4, L3, G5; EXPR-27; register: Covered ("verified present in the archive by identity, though not archived from here"); the user documentation ("Archived: sources whose content exists in an archive root"). Prevents a source from being counted as archived because a file of the same name is in the archive. Prevents content that an added library holds from being reported as not archived. |
| COVERAGE-6 | Coverage shall count sources, not objects. Where several sources of the selection map to one object, coverage shall count each of them. | O4, L3; the user documentation ("When content exists in an archive, all sources with that hash count as archived"). Several sources can map to one object, and the user is told about the files at a place. Prevents numbers that the user cannot relate to the files of the place. |
| COVERAGE-7 | The full report shall state the number of sources that are counted as archived, the number of non-empty sources that have a content hash, and the share of the second number that the first number is. It shall state the number of non-empty sources that have a content hash and are not counted as archived. | O4 ("See which root has the least unresolved content"), L3; the user documentation (`Archived: 850 (80.2% of 1,060 with content)`, `Unarchived: 210`). The share is taken over the non-empty sources that have a content hash, not over the selection. Prevents the share from being read against the number of all sources. |
| COVERAGE-8 | Coverage shall count an empty source neither as archived nor as not archived, and shall leave an empty source out of the number over which the share of COVERAGE-7 is taken. This holds also for an empty source that an `apply` transferred (CORE-11). Where the selection holds empty sources, coverage shall state their number. That number holds every empty source of the selection, with or without a content hash. | CANON-23, CANON-Q4; CORE-11; register: Contentless ("never covered", "never unresolved", "stated, never silent"); the user documentation ("counted in neither `Archived` nor `Unarchived`"). Every empty file maps to the one object of empty content. Prevents every empty file from being counted as archived because one empty file is in the archive. Prevents a place whose content is all in the archive from reading below 100% because of its empty files. Prevents an empty file from being dropped without notice. |
| COVERAGE-9 | When the user gives `--archive`, coverage shall count a source as archived only where the content of the source has an archive copy on the given root, and the full report shall state the given root in its header. | Context of use: more than one archive root; the user documentation ("Coverage relative to a specific archive root"). Prevents numbers about one archive root from reading as numbers about every archive root. |

### Suspended roots

| Id | Requirement | Derived from |
|---|---|---|
| COVERAGE-10 | When the root given with `--archive` is suspended, coverage shall report against the given root as against an archive root that is not suspended, shall state that the given root is suspended, and shall not refuse the command. | Register: Suspension ("everything about it can be read", "Its copies still count as evidence about other places", "That a root is suspended is never hidden"). The archive copies on a suspended root are in the index, so the question has an answer. Prevents the refusal of a question that the index answers. Prevents numbers that rest on a suspended root from reading like numbers that rest on a root in reach. |
| COVERAGE-11 | Without `--archive`, where the selection holds sources that are counted as archived and whose content is held only on suspended roots, coverage shall state the number of these sources, shall list the suspended roots that hold the archive copies of these sources (CORE-13), and in the full report shall make this statement with the number of archived sources. The number of archived sources includes these sources. Coverage shall print this statement neither as a warning nor with the command that unsuspends a root. Where the selection holds no such source, coverage shall state nothing about content that is held only on suspended roots. | CORE-13; register: Suspension ("this is stated, never the headline", "a copy on a suspended root can be pointed out as redundancy but never justifies a dismissal"). The statement says what the number of archived sources rests on. Suspension does not undo that content is archived. The statement is not a refusal: coverage states what it found. Where no source of the selection has content that is held only on suspended roots, a statement with the number zero tells the user about a situation that does not exist. Prevents the user from dismissing or deleting sources on the evidence of archive copies without knowing that every such copy is on a suspended root. |
| COVERAGE-12 | While `--archive` is given, coverage shall state no number of sources whose content is held only on suspended roots. | CORE-13 ("every archive copy of it is on a suspended root, and in no other case"). With `--archive`, coverage takes into account only the archive copies on the given root (COVERAGE-9). If the given root is suspended, every archive copy that coverage takes into account is on a suspended root. The content can have another archive copy on an archive root that is not suspended. Prevents the statement that content is held only on suspended roots about content that has an archive copy on a root in reach. A correct statement needs the archive copies on every archive root, and that is another question than the question that `--archive` asks. The header states that the given root is suspended (COVERAGE-10). |

### The report

| Id | Requirement | Derived from |
|---|---|---|
| COVERAGE-13 | When the scope is all roots, the full report shall state the numbers of COVERAGE-4, COVERAGE-7 and COVERAGE-8 for each root and for all roots together, and shall state for each root the id, the path and the role of the root. | O4 ("See which root has the least unresolved content"), L3 ("The user considers the whole universe"); the user documentation (`Root 1: /path/to/backup1 (source)`, `Overall:`). Prevents a total over all roots that does not show on which root the content without an archive copy is. |
| COVERAGE-14 | When the user gives `--compact` and the scope is all roots, coverage shall print one line for each root on the standard output. The compact report is a bare stream of data in the sense of CANON-21. | O4; CANON-21; the user documentation ("One line per root", given for `canon coverage --global --compact`). Another program reads the lines. Prevents the next program from receiving a header or a statement as if it were the line of a root. |
| COVERAGE-15 | When the user gives `--compact`, coverage shall print these statements on the standard error stream: each path that coverage left out (CANON-4), each place on a suspended root (register: Suspension), that the root given with `--archive` is suspended (COVERAGE-10), and the number of sources whose content is held only on suspended roots, with the suspended roots that hold the archive copies of these sources (COVERAGE-11). | CANON-4, CANON-21; register: Suspension ("never hidden", "this is stated, never the headline"). The compact report has no header that can carry a statement, and its lines get no column for one, because other programs read the columns. CANON-21 leaves the standard error stream as the only place. The standard output stays the data that the other program asked for, and the statement is still made. Prevents a path that was left out, a suspended root, or archive copies that are all on suspended roots from going unstated. |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion | Refined by |
|---|---|---|---|---|
| COVERAGE-Q1 | Functional suitability – Functional correctness | Invariant: coverage shall account for every source of the selection: the source is counted as archived, or is counted as not archived, or is in the stated number of empty sources, or is among the sources that the report shows to have no content hash. | For every scope, every filter and every value of `--include`, with and without `--archive`, the number of archived sources plus the number of sources that are not archived equals the stated number of non-empty sources that have a content hash. Neither number holds an empty source or a source without a content hash. A selection that holds at least one non-empty source that has a content hash, and in which every such source has content with an archive copy, reads 100% archived and 0 not archived, also where the selection holds empty sources. Over all roots, each number for all roots together is the sum of that number over the roots. Each number of a compact line is the number that the full report states for the same root. This holds for a selection of any size (CANON-C11). | COVERAGE-4 to COVERAGE-8, COVERAGE-13, COVERAGE-14; CANON-23, CANON-Q4 |

## Known limitations (accepted risks)

- Coverage reads the index and not the disk. It counts a file that changed or was deleted since
  the last scan as the index records it. An archive copy that was deleted since the last scan
  of its archive root still counts.
- The number of sources that are not archived is not the number of unresolved sources
  (register: Unresolved). A source that has no content hash and is not empty is unresolved,
  unless it is excluded. Such a source is in neither the number of archived sources nor the
  number of sources that are not archived. Coverage states no number of unresolved sources. The
  unresolved content of a root is shown only in its readiness review (the gap of L3 on the
  map).
- The full report states no number of the sources that have no content hash. The difference
  between the number of sources and the number of sources that have a content hash gives that
  number. The difference includes the empty sources that have no content hash.
- Coverage does not tell apart the sources with the standing archived from here and the sources
  with the standing covered (COVERAGE-5). The number of archived sources says nothing about the
  arrangement of the archive copies, or about whether the user chose them (register: Covered).
- The numbers count sources (COVERAGE-6). Content that several sources of the selection hold is
  counted once for each of these sources.
- Coverage leaves the sources on archive roots out by default without a notice (the gap of K5
  on the map).
- The user does not easily find coverage when choosing the root to work on first (the gap of O4
  on the map: low discoverability).

## Interfaces

- Command: `canon coverage [<path>…]`, with `--where`, `--include`, `--global`,
  `--archive <root>` and `--compact`.
- `--include` accepts `excluded`, `archived` and `all`. `all` stands for both.
- `--archive` takes a root in one of two forms: `id:N` or `path:/…`.
- The full report is the output of a report command in the sense of CANON-21: it prints its
  scope on the standard output. The compact report has no header and prints no scope.
- The scope of coverage follows CANON-1 to CANON-5, CORE-4 to CORE-6 and CORE-40. At a place on
  a suspended root, coverage follows the register (Suspension) and CANON-19. Coverage adds to
  these only the stream on which the compact report makes its statements (COVERAGE-15).
- The specification of `expr` states the requirements on a filter.
- Coverage depends on `core` and `expr`. No other component depends on coverage.

## Architecture decisions

| Id | Decision | Rationale |
|---|---|---|
| D1 | Coverage takes the answer to the question whether content has an archive copy, and on which roots, from the one owner of that meaning in the code (CANON-C7, CANON-C8). Coverage derives no answer of its own from paths. Coverage requires two properties of the answer. Empty content has no archive copy. An archive copy on a suspended root is part of the answer, together with the fact that its root is suspended. | Coverage and `archived?` (EXPR-27) then mean the same by an archive copy. CANON-23 needs the first property. COVERAGE-5, COVERAGE-10 and COVERAGE-11 need the second property. |
| D2 | One computation of the numbers serves the full report and the compact report. | CANON-C8. The two reports differ in how much they show, not in what they state. Two computations could state different numbers for one root. |
