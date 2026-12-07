# Canon

Product-level specification: the requirements and constraints that hold for every command, and
the architecture of the whole product.

This file states required behaviour and required structure. The code states the actual
behaviour. A difference between the two is a defect in the code, unless the product owner
changes the requirement. A requirement in this file takes precedence over a requirement in a
component specification (`src/<component>/CLAUDE.md`), and a component specification does not
repeat it.

## Purpose

Canon is a command-line tool that organizes a large media library, scattered over backups and
devices, into one archive. It indexes files, identifies their content by hash, keeps metadata
about them, and records every operation that changes something.

- What the user does with Canon: the user story map, `product/MAP.md`.
- What the product owner has not decided yet: the open design decisions,
  `product/OPEN-DECISIONS.md`. Until a decision is made, the requirements in force hold.
- The domain terms: the language register, imported below. Where a definition there states what
  Canon does, it is a product-level requirement, and this file does not repeat it. This holds in
  particular for Suspension, Contentless, Standing, Transition, Decision, Receipt and Retirement.
- The wording of every sentence a user reads: `product/STYLE.md`.

@product/LANGUAGE.md

## Build commands

```bash
cargo build          # Build the project
cargo run -- <cmd>   # Run with subcommand
cargo test           # Run all tests
cargo clippy         # Run linter
cargo fmt            # Format code
```

## Functional requirements

### Scope

| Id | Requirement |
|---|---|
| CANON-1 | When a command that takes a scope is given no path, Canon shall use the working directory as the scope if it is under a root, and all roots otherwise. Where `--global` is given, the scope is all roots. |
| CANON-2 | If a path given as an argument for the scope is under no root, then Canon shall refuse the command. |
| CANON-3 | If a path given as a scope lies below a root and has no known sources, then Canon shall refuse the command where none of the given paths has sources, and shall proceed with the other paths where at least one has. This requirement does not apply to `scan` or to `trail`. `scan` reads the disk, and `trail` reads the history of a place. |
| CANON-4 | If the scope that a command runs on differs from the scope that the user gave, then Canon shall state each path it left out, before it shows a plan or asks for confirmation. A path that was left out never becomes part of the scope of a decision. |
| CANON-5 | Canon shall resolve a path, given as an argument or recorded in a manifest, to the form that the index stores. It tries the path as written first, and after that its Unicode normalization forms, NFC and then NFD, because two spellings can be two different directories. Canon shall not rewrite stored paths. |
| CANON-6 | A command requires some paths for its result: the two sides of `compare`, the scope and the preferred path of `exclude duplicates`, the reference of `survey --other`. If a required path has no known sources, then Canon shall refuse the command, also where other paths have sources and also where the path is a root. |

### Decisions and receipts

| Id | Requirement |
|---|---|
| CANON-7 | Canon shall record a decision for every effectful command: the command, its scope, the time and the time zone, a status, a summary, and the reason where the user gave one. Index maintenance that changes no content (`ledger reindex`) records none. If the plan of a command holds no item, Canon shall record no decision. |
| CANON-8 | The scope of a decision shall give a root and a path below it, for each place the command acted on. A decision with no such place has global scope. |
| CANON-9 | When a decision gives sources a fate (archived, excluded, deleted) or restores an exclusion, Canon shall write a receipt that lists each source with the decision that the source referenced before. A command that changes only notes or facts writes no receipt. |
| CANON-10 | Canon shall place a receipt in the root where the effect of the action is: the destination archive root for `apply`, the source root that contained the file for a deletion, and the archive ledger root for an exclusion. The receipt of a deletion is never placed in another root, also where no archive root exists. |
| CANON-11 | While the recording mode is `Records`, or `--no-receipt` is given under the mode `Full`, Canon shall record the decision and write no receipt. While the recording mode is `Off`, Canon shall record nothing. Where no archive root exists, Canon shall record an exclusion and write no receipt for it. If Canon cannot write the receipt of an exclusion, of its restoration or of a deletion, then Canon shall keep the change and its decision, and shall state a warning. |
| CANON-12 | Canon shall set the status of a decision to `started` before the command acts, and to a terminal status when the command ends. The terminal statuses are `completed`, `partial`, `interrupted` and `refused`. A decision keeps `started` only when the process ended without reaching its last step. |
| CANON-13 | The decision reference of a source shall refer to the decision that last indexed it, created or relocated it in `apply`, excluded or restored it, or recorded it as deleted. A scan that finds a source modified, moved or unchanged shall leave the reference unchanged, and so shall a scan that finds an excluded source again. A source that `apply` copied from and left in place keeps its reference. |
| CANON-14 | The summary that a command prints shall be the summary that its decision stores. |
| CANON-15 | The receipts on disk are the record. Canon shall be able to rebuild what the index holds about past transfers from the receipts. |
| CANON-16 | If the ledger root given in the configuration is missing, suspended or not an archive root, then Canon shall use the default ledger root and shall not fail. |
| CANON-17 | When a command ends, its decision shall reference a receipt only if the receipt is on disk. Where Canon writes no receipt by the user's choice, or because an exclusion has no archive root or every archive root is suspended, the decision shall record that reason, so that the record distinguishes this absence from a loss. The user's choice is `--no-receipt` or the recording mode `Records`. When Canon shows a decision that has no receipt on disk, it shall say so. It shall give a reason for the missing receipt only where the decision records that reason. It shall not infer a reason. |

### Interface

| Id | Requirement |
|---|---|
| CANON-18 | An effectful command that takes a scope shall show the scope, the count and the count per root when it asks for confirmation. `--yes` skips the display and the question, and skips no check. |
| CANON-19 | When a command ends with a negative result and nothing failed, Canon shall state the result, exit with a non-zero status, and shall not print `Error:`. Each of the following is such a result: a root is not ready for retirement, a place is on a suspended root, nothing records a place. |
| CANON-20 | `--include` shall only widen what a query command shows. `--allow` on an effectful command acknowledges a selection that is not the default. An acknowledgement applies to the invocation that needs it. |
| CANON-21 | A report command shall print its scope on the standard output. A list command shall print its scope on the standard error stream when it is scoped. A mode that prints a bare stream of data shall print nothing else on the standard output. |
| CANON-22 | `canon roots` and `canon roots list` shall behave identically. |

### Content and values

| Id | Requirement |
|---|---|
| CANON-23 | Canon shall base no claim of identity on empty content. An empty file is not covered, not a duplicate and not moved on the evidence of its content, and its object is not excluded through the file. If the user gives the path of an empty file to exclude its object, then Canon shall refuse and refer to `--hash`. Canon shall exclude that object only where the user gives its hash. An empty file that `apply` transferred is archived. |
| CANON-24 | Counting and listing commands (`ls`, `worklist`, `facts`), path collisions in `apply`, exclusion of a source, and the indexing and hashing of scan treat an empty file like any other file. |
| CANON-25 | The value of a key for a source shall be the content fact stored on the content where one exists, and the one stored on the source otherwise. Filters, patterns, reports and the worklist use this one value. |
| CANON-26 | A value that Canon shows shall mean the same when the user enters it again. If Canon cannot interpret an entered value as the type of its key, then Canon shall refuse the command and state that value, before anything runs. |
| CANON-27 | Canon shall interpret every time in the time zone of the user, and shall compare times by the span they cover in that zone. A recorded offset is stored and is not used for the interpretation. |
| CANON-28 | A manifest shall record the time zone it was made in, and its lock shall hold that zone. `apply` and `cluster status` use the zone of the lock, so that the placement of files does not depend on where a command runs. |
| CANON-29 | The type of a key is derived from all facts of the key. It is set by the first import and changed only by a conversion. |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion |
|---|---|---|---|
| CANON-Q1 | Auditability (nearest: Security – Non-repudiation) | By default, each fate of a source shall leave a durable record that is linked to a decision. | Under the recording mode `Full`, without `--no-receipt`, and with an archive root for exclusions, a receipt lists every source that is archived, excluded or deleted. |
| CANON-Q2 | Reliability – Recoverability | An interrupted `apply` shall be resumable. A decision that did not reach its last step keeps the status `started`, so that the run can be found. | After a kill of `apply` at any point, a resume completes the transfer without manual repair. |
| CANON-Q3 | Isolation (ACID; no ISO/IEC 25010 name) | Several Canon processes may run at once. Each operation chooses its transactions so that concurrent processes leave the index consistent. | Stated per component. |
| CANON-Q4 | Interaction capability – Self-descriptiveness | Where Canon leaves sources out of a result and the omission would mislead, Canon shall state the omission, with a count. | A result whose meaning changes through an omission states the count and the reason. |
| CANON-Q5 | Durability of the record (no ISO/IEC 25010 name) | Receipts and books shall be readable without Canon: plain text files with plain names. | A person without Canon can read what a decision did from its receipt. |

## Constraints on the structure of the code

A component deviates from a constraint only through an architecture decision in its
specification. The decision references the constraint and gives the rationale.

| Id | Constraint | Rationale |
|---|---|---|
| CANON-C1 | The code has an interface layer, an operations layer, and below them three peers: repository, domain and filesystem. The interface calls operations. Operations call the three peers. | Pure logic is testable with known input and output, without a database or a disk. |
| CANON-C2 | Only the interface layer reads from or writes to the terminal. It parses arguments, creates the directory walk that an operation reads, calls operations and formats output. It holds no business logic. It may open the database and hold the connection, using only a closed list of items of the repository layer. It moves no data through a repository function. | One place decides what the user sees. |
| CANON-C3 | The operations layer composes domain, repository and filesystem into behaviours with typed results. It decides the policy of a confirmation and owns the transactions of write operations. | Behaviour is testable without a terminal. |
| CANON-C4 | The domain layer performs no input or output. The repository layer holds all SQL, returns domain types and manages no transaction. The filesystem layer copies, renames, hashes and reads metadata, and touches neither the database nor the terminal. | Each kind of side effect has one place. |
| CANON-C5 | SQL does not build or compare paths. The domain computes and compares paths. Containment of a path under another has one owner, and SQL uses it only through that owner's two helpers. | A comparison of paths written by hand gets the boundary between two paths wrong. |
| CANON-C6 | Each component is a top-level directory under `src/` with its own layers, behind a front door that exports a fixed set of items. A new command gets a component of its own. `core` is the shared base and is no component. | A change stays local to the component it concerns. |
| CANON-C7 | Database access that two or more components need is in `core`. The primitives of database access (connection, transaction, temporary table, batch of identifiers) are in `core`, whatever the number of components that use them. Other database access that one component needs is in that component. | The owner of a query is the code that needs it. A primitive has one form for every component. |
| CANON-C8 | A meaning that several places depend on has one owner in the code, and every other place calls the owner (single source of truth). | A second implementation drifts from the first without a failing test. |
| CANON-C9 | Text that a record or an artifact also holds is composed in the operations layer. Text that only the screen shows is composed in the interface layer. | One meaning has one wording. |
| CANON-C10 | Where a command shows a plan or asks for confirmation before it acts, the plan is separate from the execution. The plan returns what will happen as a typed result. The execution performs it and returns the summary. | The interface decides between a dry run, a confirmation and an immediate run. |
| CANON-C11 | A statement with a list of identifiers handles a list of any length, by chunks or by a temporary table. | SQLite limits the number of variables in one statement. |
| CANON-C12 | The schema changes only by a new migration at the end of the list. A released migration is never edited or reordered. | The version number of a database counts the migrations it has applied. |
| CANON-C13 | A test database is built with the production schema. | A schema written for a test drifts from the real one and hides defects. |
| CANON-C14 | A test that verifies a requirement derives its expected value from the requirement, not from the output of the code, and is shown to fail against the defect it guards against. | A test that cannot fail protects nothing. |
| CANON-C15 | The index, the aliases and the configuration are under one directory, the Canon home. A flag takes precedence over the environment variable, and that over the default. | — |

## Architecture decisions

| Id | Decision | Rationale |
|---|---|---|
| AD-1 | The receipts on disk are the durable record. The database is an index over them that can be rebuilt. It holds no second copy of what a receipt lists per item. | The record of what happened to content survives the loss of the database. |
| AD-2 | A decision is recorded in two steps, `started` and a terminal status, around effects that cannot be rolled back. An operation that changes only the database runs in one transaction. | An effect on files cannot be undone by a rollback, so the record must show a run that did not finish. |
| AD-3 | `apply` is not one transaction over files and database. It recovers by continuing forward. | No transaction spans a filesystem and a database. |
| AD-4 | A receipt is placed where the effect is. The receipt of an exclusion goes to the archive, because the judgment must outlive the source storage that it clears. When a root is retired, its record moves into the book in the archive. | A deletion must be recordable when no archive root exists, and a record must stay where the surviving content is. An exclusion is decided from the index, also while the storage of the source is detached, and can cover copies on several roots, so a receipt on the source root could not always be written. |
| AD-5 | External tools compute metadata. Canon exports a worklist and imports facts. | Canon provides the infrastructure; the tools provide the knowledge of file formats. |
| AD-7 | The architecture is checked by a test at build time that refuses what it does not know. | A rule that only a document states is broken without notice. |

## Components and the shared base

| Part | Responsibility |
|---|---|
| `core` (shared base) | The domain types that every component uses, shared database access, the recording of decisions and receipts, scope resolution, filesystem access |
| `expr` | The expression language: filters, patterns, aliases, and the selection of sources |
| `scan` | Indexes a directory tree and records what changed |
| `roots` | Lists, suspends, comments and removes roots |
| `facts` | Imports facts, reports on them, converts and deletes them |
| `ls` | Lists sources, and groups duplicates |
| `worklist` | Exports sources for external tools |
| `coverage` | Reports how much content has a copy in the archive |
| `compare` | Compares two directories by content |
| `survey` | Shows what a location holds and which other locations share its content |
| `sweep` | Ranks reduction opportunities over all roots |
| `exclude` | Sets and clears exclusions of sources and objects |
| `notes` | Keeps notes at locations |
| `archive` | Generates and refreshes manifests, and applies them |
| `trail` | Shows the decisions and crossings of a place |
| `story` | Tells the resolution story of a root |
| `retire` | Reviews a root, binds its book and releases it |
| `ledger` (one file at the top of `src/`, a deviation from CANON-C6) | Rebuilds the index of past transfers from the receipts |
