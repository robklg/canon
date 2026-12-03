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
| DD32 | Whether a run that a check refuses inside its transaction, before it changes anything, records a decision with the status `refused` (CANON-12, CORE-25) or no decision, because the rollback removes it (AD-2, EXCLUDE-15, EXCLUDE-Q1) | T2, R3, O3 |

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
| DD22 | Whether a refusal because a key is of mixed type, or because its type changed during the evaluation, is a negative result without `Error:` (CANON-19) or an error, and whether a filter and a pattern differ in this | D1, K4, A5 |
| DD23 | Whether Canon checks the names that a pattern gives against what the storage of the destination allows, such as a `:` from a time of day | A5, R1 |
| DD24 | What value a source has for a key when the fact stored on its content cannot be read | G4, K4 |

## `exclude`

| # | Decision | Rows of the map |
|---|---|---|
| DD25 | Whether `exclude clear-object` and `exclude set-object --hash` accept a content hash in the form that a receipt records (`sha256:<hash>`) and in the shortened form that the plan of `set-object` shows, or only the full bare form that `list-objects` prints, and whether a receipt and a shortened display are places where Canon shows a value (CANON-26) | T2, O3 |
| DD26 | Whether `exclude set-object` and `exclude duplicates` state in their summary the number of sources that they left unchanged, by reason (no content hash, object already excluded, no kept copy, at or under the preferred path), so that a run with `--yes`, which shows no plan, states them too | T2, R3, X3 |
| DD27 | Which scope the decision of an object-level exclusion or restoration records: the place that the user gave (a file, a scope, or global scope for `--hash`), or each place that holds a source of the object, so that the trail of every such place finds the decision | T2, O3 |
| DD28 | What `exclude set`, `exclude duplicates` and `exclude set-object` do with a directory on an archive root given as the scope: refuse it, state it as left out (CANON-4), or select nothing | T2, K5 |
| DD29 | What `exclude set-object --hash` does for content that has no present source on a root that is not suspended, or no source at all: refuse, state that there is nothing to exclude, or exclude the content ahead of a later scan | T2 |
| DD30 | Whether the filter of `exclude duplicates` also applies to the kept copies, or only to the sources that it may exclude | R3, X3 |
| DD31 | Which part of the plan of an exclude command goes to the standard output and which to the standard error stream | T2, A3, X1 |
