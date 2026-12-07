# compare

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of compare. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Compare answers what each of two directories holds that the other does not. It decides by
content hash: the same bytes are the same content, wherever the sources are and whatever their
names. Neither directory is the subject; both are treated alike. Compare is a query command: it
reads the index, changes nothing and records no decision. The user relies on the result when
excluding or deleting one of the two directories.

Compare realizes the user task T5 of the user story map (`product/MAP.md`).

Terms used on this page:

- **Side**: one of the two directories that a run compares, A or B.
- **Sources of a side**: the sources that COMPARE-3 gives the side.
- **Class**: what compare states about an object: in both, only in A, or only in B.

## Context of use (ISO 9241-11)

- Two copies of the same material, with different directory structures and file names.
- One directory is in an archive root and the other in a source root, or both are under one
  root.
- The user is in one directory and gives the path of the other.
- The user excludes or deletes one directory based on the result (T2, T4).
- A script reads the exit status.
- A side holds empty files, several copies of one content, or sources that are not hashed.
- The storage of a side is detached.
- A side is on a suspended root.

## Use case T5: compare two directories by content

**Primary actor**: the user.

**Stakeholders and interests**:

- The user wants to know what each directory holds that the other does not, to decide which one
  to keep. The user dismisses a directory when the result says that the other holds all of its
  content. A wrong "in both", or a source left out without notice, can cost a file.
- The user who runs compare from a script wants an exit status that says whether the
  directories differ.

**Preconditions**: both directories have been scanned (G1, G2). The result describes each
directory as the index records it.

**Minimal guarantee**:

- MG1: Canon prints counts only for both sides as the user gave them. Where it cannot use a
  side as given, it refuses and prints no count.
- MG2: Canon states that an object is in both sides only where a source of each side has that
  content hash.

**Success guarantee**:

- SG1: the user has the number of objects in both sides, only in A and only in B.
- SG2: every source of a side is counted through its object, or is in a stated count of sources
  left out.
- SG3: the exit status is 1 where an object is only in one side. It is 0 where no object is
  only in one side and Canon left out no source other than empty sources.

**Trigger**: two directories appear to hold the same content, for example in a survey (O1), and
the user runs `canon compare`.

**Main success scenario**:

1. The user runs `canon compare <A> <B>`, with or without a filter (`--where`).
2. Canon resolves both paths and checks each side: it is under a root, the root is not
   suspended, and the path has known sources.
3. Canon selects the sources of each side.
4. Canon assigns each object of the two sides to one class.
5. Canon prints the path of each side, labelled A and B, and the number of objects in each
   class.
6. Canon exits with status 1 where an object is only in one side. It exits with status 0 where
   no object is only in one side and it left out no source other than empty sources.

**Extensions**:

- 1a. The user gives one path: the working directory is side A. Step 2 checks the working
  directory like a side given as a path.
- 1b. The user gives `--include excluded`: step 3 includes excluded sources.
- 2a. Canon cannot interpret the filter: Canon refuses the command and states the value that
  it cannot interpret (CANON-26).
- 2b. A side is under no root, or has no known sources: Canon refuses the command (CANON-2,
  CANON-6).
- 2c. A side is on a suspended root: Canon refuses the command, and says which root is
  suspended and how to unsuspend it.
- 4a. A side holds empty sources: Canon leaves them out of the classes and states their number
  in step 5.
- 4b. A side holds sources that have no content hash: Canon cannot assign them to a class.
  Canon leaves none of them out without stating their number (CANON-Q4).
- 5a. The user gave `--verbose`: Canon also prints, for each object that is only in one side,
  the path of a source that holds it.

## Functional requirements

Every requirement in this table has priority Must have.

| Id | Requirement | Derived from |
|---|---|---|
| COMPARE-1 | Compare shall compare two sides. When the user gives two paths, the first is side A and the second is side B. When the user gives one path, the working directory is side A and the path is side B. | T5 step 1, T5-1a |
| COMPARE-2 | When the working directory is side A, compare shall apply to it every check that applies to a side given as a path (CANON-2, CANON-6, COMPARE-4), and shall not use all roots in place of the working directory (CANON-1). | T5-1a, T5-MG1; the user gives a directory by being in it. Prevents counts for a side A that is all roots, or that is a directory never scanned and reads as empty. |
| COMPARE-3 | Compare shall take as the sources of a side every present source that is at or under the path of the side and that matches the filter, on a source root and on an archive root alike. It shall leave out an excluded source unless `--include excluded` is given. | T5 step 3, T5-1b. The question is about the two directories, not about whether one of them is in the archive. Prevents a directory in an archive root from being compared as if it held nothing. |
| COMPARE-4 | If a side is on a suspended root, then compare shall refuse the command and print no count. It shall not compare the other side alone. | T5-MG1, T5-2c; Suspension: never a false "empty". Prevents counts that cover less than the two sides that the user gave, and a side on a suspended root that reads as empty. |
| COMPARE-5 | Compare shall assign to exactly one class each object that a source of a side maps to. This does not apply to the object of empty content (COMPARE-6). The classes are: in both, where a source of each side maps to the object; only in A; only in B. The content hash alone decides the class. The path and the name of a source do not decide the class. Compare shall print the number of objects in each class. | T5-SG1, T5-MG2. Prevents two files of the same name and different content from being stated as shared. Prevents one content under two names from being stated as a difference. |
| COMPARE-6 | Where a side holds empty sources, compare shall leave them out of the three classes and shall state the number of sources that it left out as empty. | T5-4a; CANON-23; Contentless: stated, never silent. Prevents two directories from being stated as sharing content because each holds an empty file. Prevents an empty file from being dropped without notice. |
| COMPARE-7 | When the user gives `--verbose`, compare shall print, for each object that is only in one side, the path of at least one source of that side that maps to it. | T5-5a. With the counts alone the user knows that the sides differ and not in which files. |
| COMPARE-8 | When compare has printed the counts, it shall exit with status 1 where an object is only in A or only in B. It shall exit with status 0 where no object is only in A, no object is only in B, and every source of a side that it left out is empty. | T5-SG3; context of use: a script; Contentless: never blocking. Prevents a script from treating two directories that differ as identical. |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion | Refined by |
|---|---|---|---|---|
| COMPARE-Q1 | Functional suitability – Functional correctness | Invariant: compare shall account for every source of a side: its object is in one of the three classes, or the source is in a stated count of sources left out. | Where the result states no object only in A and no source left out, side B holds, as the index records it, the content of every source of A. The same holds with A and B exchanged. | COMPARE-5, COMPARE-6, CANON-Q4 |

## Known limitations (accepted risks)

- Compare reads the index and not the disk. A file that changed since the last scan of its side
  is compared as the index records it.
- The result states which content each side holds. It states nothing about names, about the
  directory structure, or about the number of sources that hold an object.

## Interfaces

- Command: `canon compare [<A>] <B>`, with `--where`, `--include excluded` and `--verbose`.
- `--include` accepts `excluded` only: sources on archive roots are always among the sources of
  a side (COMPARE-3). Compare takes no `--global`: a side is one directory (COMPARE-2).
- Compare depends on `core` and `expr`. No other component depends on compare.

## Architecture decisions

| Id | Decision | Rationale |
|---|---|---|
| D1 | Compare builds the set of objects of each side from its own two selections. It does not use the shared answer of `core` to the question whether content has an archive copy. | The comparison intersects and subtracts two sets and asks for no standing. The shared answer leaves empty content out for its callers. Compare therefore applies CANON-23 itself (COMPARE-5, COMPARE-6), with the test for empty content that `core` provides. |
