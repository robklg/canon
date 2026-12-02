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
| DD2 | Where the receipt of a deletion goes when the directory of the root does not exist or cannot be written, and what an exclusion does when the ledger root cannot be written | T4, T2, R3 |
| DD7 | Whether a decision records why no receipt was written | O3, R4 |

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
| DD15 | Whether the user can exclude empty content by giving its hash. The product-level specification says an empty file is not excluded through its object; the user documentation gives the hash as the explicit way | T2 |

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
| DD22 | Whether a refusal because a key is of mixed type, or because its type changed during the evaluation, is a negative result without `Error:` (CANON-19) or an error, and whether a filter and a pattern differ in this | D1, K4, A5 |
| DD23 | Whether Canon checks the names that a pattern gives against what the storage of the destination allows, such as a `:` from a time of day | A5, R1 |
| DD24 | What value a source has for a key when the fact stored on its content cannot be read | G4, K4 |
