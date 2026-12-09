# worklist

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of worklist. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Worklist prints the sources of a selection (register: Selection) for an external tool: one entry
per source, as JSON Lines on the standard output. The tool reads each entry, opens the file at
the path that the entry gives, computes facts, and gives the facts to `canon import-facts`,
which stores them. Worklist is the outgoing half of enrichment (register: Enrichment): Canon
provides the infrastructure, and the tools provide the knowledge of file formats (AD-5).
`import-facts` belongs to the component `facts`. Worklist is a query command: it reads the
index, changes nothing and records no decision. The user relies on worklist in three ways. The
selection decides which files a tool reads. Programs that the user and other people wrote parse
the entry. The entry carries what `import-facts` needs to store a fact on the source whose file
the tool read, and to tell whether that file changed between the worklist and the import.

Worklist realizes the user task G3 of the user story map (`product/MAP.md`), together with
`import-facts`. It serves the user task K5 (`--include archived`). The supporting actor
"External tools" of the map receives the entries.

Terms used on this page:

- **Entry**: the JSON object that worklist prints for one source, on one line of the standard
  output.
- **Tool**: an external program that reads entries and writes import lines. The user
  documentation calls a tool a processor.
- **Import line**: one line of the input of `import-facts`: a JSON object with the fields
  `source_id`, `basis_rev` and `facts`. The user documentation calls an import line a record.
  This page does not, because the product-level specification uses "record" for what Canon
  keeps about a decision.
- **Emitted key**: a key that the user gives with `--emit`.
- **Revision**: a counter that the index keeps for each source. The revision of a source
  increases when Canon records a change of the size or of the modification time of the source.

## Context of use (ISO 9241-11)

- A pipeline: `canon worklist … | <tool> | canon import-facts`. A program reads the entries, and
  no person does.
- A tool that the user or another person wrote long ago parses the entries, with a JSON parser
  or with a shell script.
- A root holds more than a million files (the context of use of `scan`), and the selection
  holds all of them. The tool reads each file.
- A repeated pass: a filter selects the sources that still lack a fact, and each import makes
  the selection smaller.
- Chained enrichment: a tool computes a fact from the values of other facts, such as the name
  of a place from coordinates.
- The sources have no content hash yet, and a tool computes the content hash.
- The scope is in an archive root, or the user adds facts to archived content (K5).
- The selection holds several copies of one content, empty files, sources without a content
  hash, and excluded sources.
- The stored times come from different tools: instants with and without an offset, times with
  no offset, and times that are known to the year or to a fraction of a second.
- A file changes or is deleted between the scan, the worklist and the import.
- The storage of a root is detached. Worklist prints the entries from the index, and the tool
  finds no file.

## Functional requirements

Every requirement in these tables has priority Must have.

### The selection

| Id | Requirement | Derived from |
|---|---|---|
| WORKLIST-1 | Worklist shall take as its selection every present source that is at or under the scope and matches every filter. A source on a suspended root is not in the selection, with any value of `--include` (register: Suspension). WORKLIST-2 and WORKLIST-3 state which other sources worklist leaves out. | G3; register: Selection; EXPR-26; the user documentation ("To re-read every file with a key, except on suspended roots"). Prevents a tool from reading other files than the sources that `ls` lists for the same scope and the same filters, and an entry for a source that has no file. |
| WORKLIST-2 | Worklist shall leave each excluded source out of the selection, unless the user gives `--include excluded`. A source is excluded where the source itself is excluded or its object is excluded. | G3; CANON-20; register: Exclusion ("released from attention"); the user documentation ("`worklist`: Skips excluded"). Prevents a tool from computing facts, in every pass, for content that the user dismissed. |
| WORKLIST-3 | Worklist shall leave each source on an archive root out of the selection, unless the user gives `--include archived`. WORKLIST-4 states the exception. | G3, K5; CANON-20; the user documentation ("query commands … show sources from active source roots, hiding excluded and archived sources"; "Facts for sources in archive roots are skipped without `--allow archived`"). Prevents a pass over all roots from reading every copy in the archive beside the sources that the user still has to resolve, for facts that `import-facts` then does not store. |
| WORKLIST-4 | When the user gives no path and no `--global`, and the working directory is at or under an archive root, worklist shall take the sources on archive roots into the selection, also where the user does not give `--include archived`. | K5; CANON-1. The scope is then the working directory, and every source at or under it is on an archive root. Prevents a worklist without entries for the user who works in a directory of the archive that holds sources. |

### The entries

| Id | Requirement | Derived from |
|---|---|---|
| WORKLIST-5 | Without `--unique-content`, worklist shall print exactly one entry for each source of the selection, and no entry for any other source. Worklist shall print the entries as JSON Lines: each entry is one JSON object on a line of its own. | G3; actor External tools ("They receive a worklist and return facts"); the user documentation ("Sources as JSONL, for external tools"). Prevents a source that no tool reads, a file that a tool reads twice, and an entry that a tool reading line by line receives in two parts because a path holds a line break. |
| WORKLIST-6 | Each entry shall hold the fields `path`, `root_id`, `size` and `mtime`. `path` is the absolute path of the file of the source, as a JSON string. `root_id` is the id of the root of the source, as a JSON number. `size` is the size of the source in bytes, as a JSON number. `mtime` is the modification time of the source, as a JSON number of whole seconds since 1970-01-01T00:00:00 UTC. | G3; the user documentation (the table of the output format). A tool opens the file at `path` from the directory in which the tool runs, so a path relative to the scope or to the root would lead the tool to no file or to another file. A program reads `mtime`. A number of seconds since the epoch needs no interpretation in a time zone. |
| WORKLIST-7 | Each entry shall hold the fields `source_id` and `basis_rev`. `source_id` is the id of the source, as a JSON number. `basis_rev` is the revision of the source as the index holds it when worklist runs, as a JSON number. | G3; the user documentation ("The processor must pass through `source_id` and `basis_rev` unchanged"; "Revision counter for staleness detection"). `import-facts` requires both fields in each import line. Prevents a fact that is stored on another source than the one whose file the tool read, and a fact that a tool computed from an earlier state of a file and that `import-facts` cannot tell from a fact of the file as the index now records it. |
| WORKLIST-8 | Worklist is a list command in the sense of CANON-21. The entries are a bare stream of data in that sense. Worklist shall print every statement that it makes about the run on the standard error stream. | G3; CANON-21, CANON-4. Prevents the next program in the pipe from receiving the scope, a count or a statement about a path that was left out as if it were an entry. |

### Emitted keys

| Id | Requirement | Derived from |
|---|---|---|
| WORKLIST-9 | The argument of `--emit` is the name of a key (EXPR-1). Worklist shall accept a name that holds a space without quotes around the name. | G3; EXPR-1, EXPR-21; the user documentation ("Key names in `--emit` follow the same rules as in `--where`, except that a name with a space needs no quotes"). In a filter, a name that holds a space needs quotes. Prevents the refusal of a name with a space that the user quoted for the shell only. |
| WORKLIST-10 | When the user gives `--emit`, worklist shall add to each entry a field `facts`. `facts` is a JSON object that holds one field for each emitted key. The value of that field is the value of the emitted key for the source of the entry (CANON-25, EXPR-1). Where the source has no value for the emitted key, the value of the field shall be `null`. | G3; CANON-25; the user documentation ("`--emit` adds each source's value for a key (`null` if it has none)"; "`null`: Nothing stored"). A tool that computes a fact from other facts has no other access to them. Prevents an emitted value that differs from the value by which the filter of the same run selected the source, a tool that takes a missing value for a value, and a fact that `import-facts` stores for a source that has no value for the key, when a tool passes the field on. |
| WORKLIST-11 | The name of the field of an emitted key in `facts` shall be the name that the user gave with `--emit`. Where the user gave the name in the quoted form in which Canon prints a name (EXPR-21), the name of the field is the name that the quoted form stands for. The name of the field is the full name of the key only where the user gave the full name. | G3; EXPR-1 ("Quotes around a name do not change which key it is"), EXPR-21; the user documentation (`--emit Make` gives the field `Make`, and `--emit content.geo.lat` gives the field `content.geo.lat`). A name entered with quotes and the same name entered without quotes give one field. Prevents a tool that looks for the value under the name that the user entered with `--emit` from finding no field, because the field has the full name of the key, or holds the quotes. |
| WORKLIST-12 | Worklist shall write an emitted value that is text as a JSON string, and an emitted value that is a number as a JSON number. | G3; CANON-26, CORE-19; the user documentation (the examples of `--emit`; "The Key Decides": a string gives a new key the type text, and a JSON number gives it the type number). Prevents a number that a tool passes on under a new key from making that key a text key. |
| WORKLIST-13 | Worklist shall write an emitted value that is a time as a JSON string in ISO 8601 form, with the precision at which the time is stored (CORE-14), a fraction of a second included. Worklist shall write an instant that has a recorded offset as the local time of that offset, followed by that offset. Worklist shall write an instant that has no recorded offset in UTC, followed by the offset `-00:00`. Worklist shall write a time with no offset without an offset. | G3; CANON-27 ("A recorded offset is stored"), CORE-14, CORE-15, CORE-21; the user documentation ("A time is written as ISO 8601 text, in the form and at the precision it is stored"; a conversion of a time to text gives "the spelling `worklist --emit` writes"). A program reads the value. EXPR-21 states the form of a time that Canon prints in a report, in the list of keys, in a refusal and in the statement that a key is of mixed type, and not the form of an emitted time. `import-facts` interprets the offset `-00:00` as an instant of which only the UTC time is known (the user documentation, on writing a processor). Prevents a year that reaches a tool as the first second of that year, the loss of the offset that was written with the time, an emitted text that differs between two machines in different time zones, and a text that `import-facts` does not accept as a time or stores as another time. |

### One entry per content

| Id | Requirement | Derived from |
|---|---|---|
| WORKLIST-14 | When the user gives `--unique-content`, worklist shall print, for each object, an entry for exactly one of the sources of the selection that are not empty and map to that object, shall print no entry for a source of the selection that has no content hash, and shall leave no empty source out for the reason that another source maps to the same object. | G3; CANON-23; register: Content fact ("it belongs to the content, not to any one copy"), Object, Contentless. A fact that a tool computes from the content of one copy holds for every copy. Prevents a tool from reading every copy of one content for the same facts. Worklist cannot tell whether two sources without a content hash hold the same content. Every empty file maps to the one object of empty content. Prevents worklist from treating every empty file but one as a copy of another, which is a claim of identity on empty content. |
| WORKLIST-15 | When the user gives `--unique-content`, worklist shall state the number of sources of the selection that it left out because they have no content hash, and the number of sources that it left out because another source of the same object has the entry. The second number holds no empty source. | G3; CANON-Q4, CANON-23; WORKLIST-8. A number of sources left out as copies states that those sources share their content with another source. Prevents the user from believing that the tool read every source that the scope and the filters select: the two numbers state that the tool received fewer sources, and why. |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion | Refined by |
|---|---|---|---|---|
| WORKLIST-Q1 | Functional suitability – Functional correctness | Invariant: worklist shall account for every source of the selection (CANON-Q4): the source has an entry, or the source is in a stated number of sources left out. | For every scope, every filter, every value of `--include` and every emitted key, each line of the standard output is one JSON object, also where a path holds a quote, a backslash or a line break. Without `--unique-content`, each source of the selection has exactly one entry and no other source has one. With `--unique-content`, no two entries have sources that are not empty and map to one object. Each source of the selection that is not empty, or that has no content hash, then has an entry or is in exactly one of the two numbers of WORKLIST-15. Each empty source that has a content hash then has an entry or is in a stated number of empty sources (CANON-23; register: Contentless, "stated, never silent"). This holds for a selection of any size (CANON-C11). | WORKLIST-1 to WORKLIST-5, WORKLIST-8, WORKLIST-14, WORKLIST-15 |
| WORKLIST-Q2 | Functional suitability – Functional correctness | Invariant (round trip): an emitted value that `import-facts` receives as worklist wrote it is the value that the source had (CANON-26, CORE-21). | For every stored value of a content fact that is text, a number or a time, the value that `--emit` writes, given to `import-facts` for the same source under the same key, leaves the stored value unchanged: the same type, the same value, and for a time the same kind, the same offset and the same precision (CORE-14). This holds for an instant, for an instant with a recorded offset and for a time with no offset, at each precision from a year to a fraction of a second. A time outside the years 0000 to 9999 is excepted (CORE-15). | WORKLIST-10, WORKLIST-12, WORKLIST-13 |
| WORKLIST-Q3 | Compatibility – Interoperability | The format of the entry is a public interface of Canon. Worklist shall keep the name of each field of the entry, and shall remove no field. | A tool that reads a field of WORKLIST-6 or WORKLIST-7 by its name finds a field of that name in each entry of every later version of Canon. A tool that reads the field `facts` by its name finds it in each entry of every later version where the user gives `--emit`. | WORKLIST-6, WORKLIST-7, WORKLIST-10 |

WORKLIST-Q3 rests on the context of use. External tools that the user and other people wrote
parse the entry. A field that is renamed or removed breaks each of these tools, while Canon
itself shows no failure.

## Known limitations (accepted risks)

- Worklist reads the index and not the disk. An entry gives a source as the index records it:
  the `path` can lead to no file, and the `size` and the `mtime` can differ from the file since
  the last scan.
- The revision of a source increases when Canon records a change. A file that changed after
  the last scan keeps the revision of its entry until the next scan.
- A filter does not accept the value of the field `mtime`: Canon does not interpret a number as
  seconds since the epoch (CORE-15). `--emit source.mtime` gives the modification time in a
  form that Canon accepts as a time.
- Worklist leaves the sources on archive roots out by default without a notice (the gap of K5
  on the map).
- Where the user gives a path at or under an archive root and no `--include archived`,
  WORKLIST-3 leaves the sources at or under that path out. `ls` lists them for the same path
  (LS-4).
- A filter that requires `excluded?` selects no source unless `--include excluded` is given,
  because WORKLIST-2 leaves the excluded sources out.
- With `--unique-content`, the one entry of an object stands for the copies inside the
  selection only. A copy outside the scope, an excluded copy without `--include excluded`, and
  a copy on an archive root that WORKLIST-3 leaves out are in neither number of WORKLIST-15.

## Interfaces

- Command: `canon worklist [<path>…]`, with `--where`, `--include`, `--global`, `--emit <key>`
  and `--unique-content`. The user gives `--emit` once for each emitted key.
- `--include` accepts `excluded`, `archived` and `all`. `all` stands for both.
- Output: the entries on the standard output. `canon import-facts` of the component `facts`
  reads the import lines that a tool makes from the entries.
- The scope of worklist follows CANON-1 to CANON-5, CORE-4 to CORE-6 and CORE-40. At a place on
  a suspended root, worklist follows the register (Suspension) and CANON-19. Worklist adds no
  rule of its own to these.
- The specification of `expr` states the requirements on a filter and on the name of a key.
  EXPR-1 states which key a name is, in `--emit` as in a filter. EXPR-2 refuses a name that
  starts with `source.` and is no source fact. EXPR-3 refuses the word of a status predicate,
  unquoted and in lower case, in `--emit`. EXPR-12 states that Canon refuses before it selects
  anything, with every problem in every text that the command was given.
- EXPR-21 states the printed form of a time in a report: without an offset and to the second
  at most. WORKLIST-13 states the form of an emitted time. CORE-18 concerns the fields of a
  receipt, of a book and of a manifest, and not the entry.
- Without `--unique-content`, an empty file gets an entry like any other file (CANON-24). With
  `--unique-content`, WORKLIST-14 and WORKLIST-15 state what holds for an empty source
  (CANON-23).
- The user documentation gives the format of the entry with examples: the pages on `worklist`,
  on `import-facts` and on writing a processor.
- Worklist depends on `core` and `expr`. No other component depends on worklist.
