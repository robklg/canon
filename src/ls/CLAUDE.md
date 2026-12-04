# ls

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of ls. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Ls lists the sources of a selection (register: Selection): one line per source, in the order
that the user asks for. With `--duplicates` it groups the same selection by content, and shows
the content that the selection holds more than once. Ls is a query command: it reads the index,
changes nothing and records no decision. The user relies on ls in three ways. The listing shows
which sources a scope and a filter select, before the user gives the same scope and filter to
an effectful command. The listing is the input of another program through a pipe. The duplicate
groups give the ids by which the user excludes single sources.

Ls realizes the user task D1 of the user story map (`product/MAP.md`), together with `facts`.
It serves the user tasks A3 (`-0`), K5 (`--include archived`), and T2 and R3 (the id of a
source for `exclude set --id`).

Terms used on this page:

- **Listing**: what ls prints on the standard output without `--duplicates`: one line per
  source of the selection, or with `-0` one path per source.
- **Duplicate group**: the sources of the selection that are not empty and map to one object,
  where the selection holds two or more such sources. An object has one content hash, so the
  sources of a duplicate group have the same content hash.
- **Source-level exclusion**: the exclusion of one source.
- **Object-level exclusion**: the exclusion of an object, which excludes every source of the
  object.
- **Mark**: the letter `E`, `X` or `A` that the long format shows for a source (LS-8).

## Context of use (ISO 9241-11)

- The first look at a location that the user has not examined, before or after a survey (O1).
- The user tries a scope and a filter in ls, and then gives the same scope and filter to an
  effectful command (T2, R1).
- The user pipes the listing into another program with `-0` and `xargs -0` (A3).
- A selection holds hundreds of thousands of sources.
- The storage of the sources is detached. The user works from the index.
- The scope is in an archive root (K5), or on a suspended root.
- The scope holds empty files, sources without a content hash, excluded sources, and several
  copies of one content.
- The user looks for duplicates before excluding single sources by id (T2, R3).

## Functional requirements

Every requirement in these tables has priority Must have.

### The selection

| Id | Requirement | Derived from |
|---|---|---|
| LS-1 | Ls shall take as its selection every present source that is at or under the scope and matches every filter. A source on a suspended root is not in the selection (register: Suspension). LS-2 and LS-3 state which other sources ls leaves out. | D1; register: Selection ("what you act on is what you saw"); EXPR-26. Prevents a listing that differs from the sources on which an effectful command acts with the same scope and the same filters. |
| LS-2 | Ls shall leave each excluded source out of the selection, unless the user gives `--include excluded`. A source is excluded where it has a source-level exclusion or its object has an object-level exclusion. | D1, T2; CANON-20; register: Exclusion ("released from attention"); the user documentation. Prevents content that the user dismissed from returning in every listing. |
| LS-3 | Ls shall leave each source on an archive root out of the selection, unless the user gives `--include archived`. LS-4 states the exception. | D1, K5; CANON-20; the user documentation ("query commands … show sources from active source roots, hiding excluded and archived sources"). Prevents a listing over all roots from mixing the copies in the archive with the sources that the user still has to resolve. |
| LS-4 | While the scope is at or under an archive root, ls shall take the sources on archive roots into the selection, also where the user does not give `--include archived`. | K5; the user documentation ("automatic when scope is in an archive"). Prevents a listing that reads as empty for a directory of the archive that holds sources. |

### The listing

| Id | Requirement | Derived from |
|---|---|---|
| LS-5 | Without `--duplicates`, ls shall print one line for each source of the selection, and no line for any other source. The line gives the path of the source. | D1 ("The user has the list of sources that match"). Prevents a listing that is cut off, or that shows a source twice. |
| LS-6 | When the user gives `--sort`, ls shall list the sources in the order of the given key. The keys are: `path`, `size`, `mtime` (the modification time) and `name` (the file name). When the user gives `-r`, ls shall reverse the order of the listing. | D1; the user documentation. In a listing of thousands of sources the user finds the largest or the most recent sources only where they come first. |
| LS-7 | When the user gives `-l`, ls shall show on the line of each source the size of the source and the date on which the source was last modified. | D1; the user documentation ("Long format with size and date"). The path alone shows neither the size of a source nor the date on which the source was last modified. |
| LS-8 | When the user gives `-l` together with `--include`, ls shall show on the line of each source the mark of the source, where the source has one. The mark is `E` where the source has a source-level exclusion. The mark is `X` where the object of the source has an object-level exclusion. The mark is `A` where the source is on an archive root. Every other source has no mark. | D1, K5, T2; CANON-20; the user documentation. `--include` adds sources that the default leaves out. Prevents the user from taking an excluded source, or a copy in the archive, for a source that still has to be resolved. |
| LS-9 | The listing, with or without `-l` and `-0`, is a bare stream of data in the sense of CANON-21. Ls shall print the number of sources of the listing on the standard error stream. | A3, X1; CANON-21; the user documentation ("Paths go to stdout, the scope line and the count to stderr"). Prevents the next program in a pipe from receiving the count, the scope or a statement as if it were a source. |
| LS-10 | When the user gives `-0`, ls shall print the path of each source of the selection, and shall end each path with a null character in place of a line break. Each of these paths shall be absolute, or relative to the working directory in which the user runs ls. | A3, X1; the user documentation (`canon ls -0 … \| xargs -0 open`). Prevents a path that holds a space or a line break from reaching the next program as two arguments, and a path in a form that the next program cannot follow from the directory in which it runs. |

### Duplicates

| Id | Requirement | Derived from |
|---|---|---|
| LS-11 | When the user gives `--duplicates`, ls shall show the duplicate groups of the selection in place of the listing. | D1, R3; the user documentation ("Show duplicate files (same content hash), grouped by hash"). The question is what the selection holds more than once, not where else its content is. Prevents a source from being shown as a duplicate on the evidence of a copy that the listing of the same selection does not show. |
| LS-12 | For each duplicate group, ls shall state the content hash. For each source of the group, ls shall state the id and the path of the source. The id is the id that `exclude set --id` accepts. | T2, R3; the user documentation ("Exclude by source ID (shown in ls --duplicates output)"). The id leads from a group to the exclusion of one of its copies, also where the copies are in one directory (the gap of R3 on the map). |
| LS-13 | `ls --duplicates` shall put no empty source in a duplicate group. Where the selection holds empty sources, `ls --duplicates` shall state the number of sources that it left out as empty. | CANON-23, CANON-Q4; register: Contentless ("stated, never silent"). Every empty file maps to the one object of empty content. Prevents one group that presents every empty file of the selection as copies of one content, and an empty file that is dropped without notice. |
| LS-14 | `ls --duplicates` shall put no source that has no content hash in a duplicate group. Where the selection holds sources without a content hash, `ls --duplicates` shall state the number of these sources. | CANON-Q4; the user documentation ("duplicate detection … skip sources with no content hash"). Prevents a result without duplicates from reading as "no content is here twice" while part of the selection was never compared. |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion | Refined by |
|---|---|---|---|---|
| LS-Q1 | Functional suitability – Functional correctness | Invariant: the listing shall hold each source of the selection exactly once, and no other source. | For every scope, every filter and every value of `--include`, each source of the selection has exactly one line, or with `-0` one null-terminated path, on the standard output. The standard output holds nothing else. The number on the standard error stream is the number of those lines or paths. This holds for a selection of any size (CANON-C11). | LS-1 to LS-5, LS-9, LS-10 |
| LS-Q2 | Functional suitability – Functional correctness | Invariant: `ls --duplicates` shall account for every source of the selection: the source is in exactly one duplicate group, or no other source of the selection maps to its object, or the source is in a stated count of sources left out. | Every two sources of the selection that are not empty and map to one object are in one group. No group holds sources of two objects. No group holds a source outside the selection. This holds for a selection of any size (CANON-C11). | LS-11, LS-13, LS-14; CANON-23, CANON-Q4 |

## Known limitations (accepted risks)

- Ls reads the index and not the disk. It lists a file that changed or was deleted since the
  last scan as the index records it, and a path that `-0` prints can lead to no file.
- A duplicate group holds the copies inside the selection only. A source whose content has
  another copy only outside the selection is in no group. A copy outside the scope is outside
  the selection. Without `--include excluded`, an excluded copy is outside the selection
  (LS-2). Without `--include archived`, a copy on an archive root is outside the selection
  where LS-4 does not take it in (LS-3).
- A filter that requires `excluded?` selects no source unless `--include excluded` is given,
  because LS-2 leaves the excluded sources out.
- Ls leaves the sources on archive roots out by default without a notice (the gap of K5 on
  the map).
- Ls shows a mark only in the long format and only with `--include` (LS-8).
- No command accepts the listing as its selection (the gap of A3 on the map).

## Interfaces

- Command: `canon ls [<path>…]`, with `--where`, `--include`, `--global`, `-l`, `--sort <key>`,
  `-r`, `-0` and `--duplicates`.
- `--include` accepts `excluded`, `archived` and `all`. `all` stands for both.
- `--duplicates` is the only display mode besides the listing.
- Ls has no flag that narrows the selection to a status. The user narrows the selection to a
  status with a status predicate in `--where` (the specification of `expr`).
- The scope of ls follows CANON-1 to CANON-5, CORE-4 to CORE-6 and CORE-40. At a place on a
  suspended root, ls follows the register (Suspension) and CANON-19. Ls adds no rule of its
  own to these.
- The specification of `expr` states the requirements on a filter. An empty file is listed
  like any other file (CANON-24).
- Ls depends on `core` and `expr`. No other component depends on ls.
