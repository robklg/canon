# expr

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of expr. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Expr is the expression language of Canon (register: Expression, Expression facility, Selection).
A filter selects sources by their facts. A pattern gives each source of a manifest its
destination path in the archive. Expr parses both, type checks them against the types of the
keys, evaluates them, and prints values and keys in the form in which the user can enter them
again. Expr has no command. The user relies on it twice: an effectful command acts on the
sources that a filter selects, and `apply` puts each file where a pattern says.

Expr serves the user tasks G3, G4, D1, D2, A1, A5, R1, T2 and K4 of the user story map
(`product/MAP.md`). It holds the use case of A5, which the manifest pattern realizes.

Terms used on this page:

- **Filter**: a boolean expression over facts, given with `--where` or recorded in the `query`
  of a manifest. Several filters combine with AND.
- **Pattern**: the `output.pattern` of a manifest: literal text and placeholders. It gives each
  source its destination path below the destination directory.
- **Placeholder**: `{…}` in a pattern. It holds one key expression.
- **Key expression**: a key, followed by any number of path accessors (`[i]`, `[a:b]`) and
  modifiers (`|name`).
- **Report key**: a key expression given with `facts --key` or `--group-by`.
- **Status predicate**: `archived?`, `hashed?`, `excluded?` or `enriched?`. A status predicate
  is true or false for a source, by a state of the source or of its content (EXPR-27 to
  EXPR-30), and is no key.
- **Alias**: a filter or a key expression that has a name in `aliases.toml` in the Canon home,
  used as `@name`.
- **Type check**: the step between parsing and evaluation. Canon determines the type of each key
  (CANON-29) and interprets each entered value as that type (CANON-26).
- **No value**: a source has no value for a key expression where it has no value for the key
  (CANON-25), or where an accessor or a modifier gives none (EXPR-9).
- **Mixed type**: the type of a key whose facts hold more than one type.
- **Lock entry**: the record of one source in the lock of a manifest. The specification of
  `archive` states what the lock holds.
- **Destination directory**: the directory `output.base_dir` in the archive root of the
  manifest.

## Context of use (ISO 9241-11)

- The user types a filter in a shell. Values hold spaces, quotes and characters of any
  language, some of which consist of several code points.
- The user enters a value, a key or a filter that Canon printed in a report or in a refusal.
- The user tries a filter in a query command and then gives it to an effectful command.
- A manifest records a filter. Canon evaluates the filter again weeks later, on another machine, in
  another time zone, with another aliases file.
- The user edits a pattern by hand, and `apply` moves thousands of files to its destinations.
- Facts come from external tools: text in the form of a number or a date, times of different
  precision, empty values, values that hold `/`, keys of mixed type.
- A key has no facts yet, before its first import.
- Another Canon process imports or converts facts while a selection or an `apply` runs.

## Use case A5: give a collection one arrangement in the archive

**Primary actor**: the user.

**Stakeholders and interests**:

- The user wants the collection as one directory tree in its canonical home, arranged by facts
  or by the directory structure in which it was found. After a move the user cannot take a
  destination back: a file in the wrong place must be found and moved by hand.

**Preconditions**: a manifest and its lock exist for the selection (R1).

**Minimal guarantee**:

- MG1: Canon gives a source a destination only from the pattern as written, the lock entry, the
  facts of the source and the time zone that the lock records. It uses no fallback value.
- MG2: every destination lies inside the destination directory.
- MG3: where Canon cannot parse or type check the pattern, no source gets a destination.
- MG4: Canon states how many sources have no destination, and each cause with the number of
  sources that met it.

**Success guarantee**:

- SG1: every source in the lock has exactly one destination.
- SG2: the destination of a source is the same on every machine and in every run, while the
  pattern, the lock and the facts are unchanged.
- SG3: sources from locations with different directory structures are in one directory tree,
  arranged by the pattern.

**Trigger**: the user opens the manifest of a selection to choose its arrangement.

**Main success scenario**:

1. The user writes the pattern in `output.pattern`: literal text and placeholders.
2. The user runs `canon cluster status <manifest>` or `canon apply <manifest> --dry-run`.
3. Canon parses the pattern and type checks each placeholder.
4. Canon evaluates the pattern for each lock entry, in the time zone that the lock records. A
   path gives one directory per segment. Any other value gives one name.
5. Canon states how many entries have no destination, and the user reviews the destinations.
6. The user repeats steps 1 to 5 until the arrangement is as intended, and applies the manifest
   (R1).

**Extensions**:

- 1a. The user keeps the directory structure as found: `{scope.rel_path}` keeps it below the
  scope of the manifest, `{source.rel_path}` below the root.
- 3a. The pattern has a syntax error, uses an alias or a status predicate, or uses a key that
  has no facts or is of mixed type: Canon refuses the pattern and states every problem.
- 4a. A source has no value for a placeholder: the source has no destination (EXPR-20). The
  user imports the facts, changes the pattern, or adds the filter that Canon gives to the query
  and refreshes the manifest.
- 4b. A value cannot be one name: the source has no destination (EXPR-17), stated as in 4a.
- 4c. The pattern uses `{scope.rel_path}` and the lock entry records no path relative to the
  scope: the source has no destination. Canon states the reason and uses no other value.
- 4d. The type of a key changes during the run: Canon stops the evaluation and states the key.
- 5a. Two sources have the same destination: `apply` refuses (R1). The user adds a placeholder
  that distinguishes them, such as `{hash_short}`.

## Functional requirements

Every requirement in these tables has priority Must have.

### Keys

| Id | Requirement | Derived from |
|---|---|---|
| EXPR-1 | Canon shall interpret a key expression by one rule in a filter, in a report key and in a placeholder. The rule covers the name of the key, each accessor and each modifier. Where one of the three accepts a key with its accessors and modifiers, the other two shall accept the same key with the same accessors and modifiers. This requirement compares the key that a text stands for, and not the text. A key alias stands for its key expression (EXPR-7). The query of a manifest and a pattern refuse an alias (EXPR-8) and accept the key expression that the alias stands for. `scope.rel_path` is excepted, because it is a key in a pattern only (EXPR-19). A key that has no facts and a key of mixed type are excepted. EXPR-2 and EXPR-10 state where Canon refuses such a key. Canon shall interpret the name of a key by the same rule in `worklist --emit`. The name of a built-in key is that key. A name with the prefix `source.` or `content.` is that source fact or content fact. Any other name is the content fact of that name. Quotes around a name do not change which key it is. A built-in key that stands for another key expression (`size`, `ext`, `mtime`, `id`, `hash`, `hash_short`) has the value of that expression in every use. | D1, D2, A5; the user documentation. Prevents a filter that selects by one fact and a pattern that places by another under one name, and a content fact imported as `size` from replacing the size of the file. Prevents a key expression that a report accepts and a filter or a pattern refuses: the user could not select or place by what the report counted. |
| EXPR-2 | If a name that starts with `source.` is no source fact, then Canon shall refuse the text, in every use. If a content fact other than the content hash has no facts, then Canon shall refuse a text that compares, reports or places its value. Canon shall accept such a key with `?`, with or without accessors and modifiers, and such a key with `?` selects no source. | CANON-26; G3: a filter selects the sources that lack a fact before the first import of its key. Prevents a comparison on a misspelled key that is false for every source, which `NOT` turns into every source. |

### Filters

| Id | Requirement | Derived from |
|---|---|---|
| EXPR-3 | Canon shall treat `AND`, `OR`, `NOT` and `IN` as operators only in capitals and only where an operator can stand. Canon shall treat a word as a status predicate only where it is unquoted and in lower case, and shall accept it with `?` alone: not with a comparison operator, an accessor or a modifier. The comparison operators are `=`, `!=`, `~`, `!~`, `<`, `<=`, `>`, `>=`, `IN` and `NOT IN`. In a report key, in `worklist --emit` and in a placeholder, Canon shall refuse the word unquoted and in lower case. Quoted or in another case, the word is the name of a key. Where a value stands, the word is a value, however it is written. | D1, A5-3a; the user documentation. Prevents a value `OR`, or a content fact `archived`, from being out of reach of a filter. |
| EXPR-4 | `<key>!=<value>`, `<key>!~<glob>` and `<key> NOT IN (…)` shall select exactly the sources that `NOT` of the positive form selects. They select a source that has no value. | D1, T2; the user documentation. Prevents two meanings of one negation. |
| EXPR-5 | Canon shall accept a glob, after `~` or `!~`, only for a key expression that gives text or a path. `*` matches any run of characters, `/` included. `?` and a member of a set match one extended grapheme cluster. A quoted part matches its text literally. Canon shall match text as stored: case-sensitively and without Unicode normalization. | D1; the user documentation. Prevents `?` from matching part of a character that the user sees as one, and a quoted `[2024]` from being interpreted as a set. |
| EXPR-6 | While a key expression gives text or a path, Canon shall refuse an unquoted entered value that has the form of a number, a time or a time of day, and shall interpret the same value in quotes as text. While a key expression gives a number or a time, a quoted value means the same as the unquoted value. Canon shall compare numbers exactly and text by code point. The comparison of times follows CORE-16. | CANON-26; G4, K4; the user documentation. Prevents a comparison in character order, in which `10` is before `9`, where the user asked about numbers or dates, and `=0.3` from selecting a number that only rounds to 0.3. |
| EXPR-7 | Canon shall interpret a filter alias as its value in parentheses, and a key alias as its key expression. Modifiers can follow a key alias. An accessor can follow a key alias only where the value of the alias is a key alone. The value of an alias is one filter or one key expression and uses no alias. If an entry of the aliases file is invalid, then Canon shall refuse each text that uses an alias and shall state the entry. A command that uses no alias does not depend on the file. | D1; the user documentation. Prevents `NOT @a`, or `@a AND @b`, from applying to a part of the value of the alias only. |
| EXPR-8 | When `cluster generate` records a filter in a manifest, the recorded text shall hold the value of each filter alias in parentheses and the key expression of each key alias, so that the recorded text selects what the entered text selected. Canon shall refuse `@name` in the query of a manifest and in a pattern, and shall state the name. | R1, A5. Prevents a manifest whose selection changes when the aliases file changes or when the manifest is used on another machine. |

### Status predicates

| Id | Requirement | Derived from |
|---|---|---|
| EXPR-27 | `archived?` shall be true for a source where the content of the source has an archive copy, as the specification of `core` defines that term, and false for every other source. A source that has no content hash is such a source. `archived?` is true for a source with the standing archived from here and for a source with the standing covered. | T2, R1; the user documentation ("Content exists in at least one archive root"; `NOT archived?` includes a source without a content hash); register: Covered, Suspension ("content with a copy on a suspended archive root stays archived"); CANON-23. Prevents a predicate that asks for the standing archived from here: covered content would show as not archived and enter a manifest again. Prevents an exclusion on the evidence of an archive copy that is recorded as deleted. |
| EXPR-28 | `hashed?` shall be true for a source whose content Canon identified by its hash (register: Object), and false for every other source. `hashed?` asks for that identification, and not for the content fact `content.hash.sha256`. Where the two differ, the identification decides. | G3, D1; the user documentation ("Content hash has been computed"; "Status predicates check computed state"). Prevents a source whose content is identified from being selected as not identified because a stored fact is missing. |
| EXPR-29 | `excluded?` shall be true for a source that is excluded, by an exclusion of the source or by an exclusion of its object (register: Exclusion), and false for every other source. | T2, D1; the user documentation ("Source or object is excluded"). Prevents a source that is excluded through its object from showing as not excluded. |
| EXPR-30 | `enriched?` shall be true for a source for which at least one content fact other than the content hash is stored, on the source or on its content, and false for every other source. | G3; the user documentation ("Has any stored metadata beyond the content hash"); register: Content fact ("it belongs to the content, not to any one copy"). Prevents a source from showing as not enriched while its content has facts, and a source from showing as enriched because Canon hashed it. |

### Type check and evaluation

| Id | Requirement | Derived from |
|---|---|---|
| EXPR-9 | Where an accessor or a modifier cannot give a value for the stored value of a source, the source shall have no value for the key expression. Such cases are: a time that is coarser than the modifier needs, text that is no number for `\|number`, a number below zero for `\|bucket` without thresholds, an index beyond the last segment. `?` is then false, and a pattern gives the source no destination. A slice beyond the last segment gives a path with no segments, which is a value. | CORE-14; G3, A5. Prevents a time that is known to the year from being selected or placed as January. |
| EXPR-10 | Canon shall type check each accessor and each modifier against what the step before it gives, by the rule that evaluation uses, and shall refuse a step that cannot take it. After `\|time`, Canon shall accept of the time modifiers only `\|hour`, `\|minute`, `\|second` and `\|time`, and a text modifier takes the printed form of the result of `\|time` (EXPR-22). `\|time` gives a time of day without a date. Canon shall refuse a key of mixed type wherever a text compares, modifies or places its value, and shall state the types and the `canon facts convert` command for the key. | CANON-26, CANON-29; K4, A5. Prevents an evaluation that fails at a step that cannot take its input, and a directory with the name of a date that Canon took from a time of day. |
| EXPR-11 | If, during an evaluation, a value of a key is not of the type that the text was checked against, or a key that was checked as having no facts has a fact that an accessor or a modifier reads, then Canon shall stop the evaluation, shall state the key, and shall give no selection and no destination. In a pattern, such a value or such a fact is no cause of EXPR-20. | CANON-Q3, CANON-29; T2, R1. Prevents a selection or an arrangement computed partly under one type and partly under another. |
| EXPR-12 | When Canon refuses a text, it shall refuse the text before Canon selects or places anything, and shall state every problem that it finds in every text that the command was given, each with the text as entered and the position of the problem. After an unclosed quote, `[` or `\|bucket(` Canon examines nothing further in that text. For a problem in the value of an alias, the position is the use of the alias, and Canon states the alias. | CANON-26; D1. Prevents a result from a text of which only a part was understood, and one run per problem. |
| EXPR-13 | Canon shall offer a corrected text in a refusal only where the corrected text itself passes parsing and the type check. It shall offer a quoted key name only where a key of that name has facts. It shall offer only corrections of the form of the text, and no filter of another meaning. A `canon facts convert` command that Canon prints shall refer to the full stored key, quoted for the shell only. | CANON-26; D1, K4. Prevents advice that Canon refuses when the user follows it, and a suggestion that selects what the user did not ask for. |
| EXPR-14 | A selection depended on the time zone where Canon, to compute the selection, compared or printed an instant, gave an instant or text in the form of one to a time modifier, or interpreted an entered time with an offset. The destinations of a manifest depended on the time zone where Canon did one of these to compute the destinations. Times without an offset and numbers do not depend on the time zone. | CANON-28; R1: a refresh in a changed time zone states that the selection can change. Prevents a silent change, and a warning where the time zone cannot matter. |

### Patterns

| Id | Requirement | Derived from |
|---|---|---|
| EXPR-15 | Canon shall refuse a pattern whose literal text starts or ends with `/`, holds `//`, holds a path component `.` or `..`, or holds a `}` without a `{`. It shall refuse a placeholder that is not one key expression. | A5-3a; CORE-10. Prevents a destination with an empty component, or one outside the destination directory. |
| EXPR-16 | The type of the value of a placeholder shall decide what the placeholder gives. A path gives one directory per segment. A path with no segments gives nothing, and a `/` beside it is left out where keeping the `/` would give `//` or a leading `/`. Any other value gives exactly one name: its printed form, without quotes. | A5 step 4; the user documentation. Prevents a value that is not a path from adding directories that the pattern does not state. |
| EXPR-17 | If a value that is not a path holds `/` or a null character, is empty, or is `.` or `..`, then the source shall have no destination. If the pattern gives a source no file name, or a path that does not lie inside the destination directory (CORE-10), then the source shall have no destination. | A5-MG2, A5-4b. Prevents a value such as `a/b` or `..` from placing a file in a directory that the user did not write, or outside the archive. |
| EXPR-18 | For a key whose value the source itself gives or the lock entry gives, a pattern shall use that value and never a stored fact of the same name. The source itself gives the value of a source fact or a built-in key. The lock entry gives the value of `scope.rel_path`, and the content hash for `hash`, `hash_short` and `content.hash.sha256`. | A5-MG1. Prevents a stored fact under the name of such a key from taking the place of the value and changing where files are put. |
| EXPR-19 | `scope.rel_path` is a key in a pattern only. For `{scope.rel_path}` Canon shall use the path that the lock entry records (CORE-9). If the entry records none, then the source shall have no destination, and Canon shall state which reason holds: the lock has a format from before Canon recorded that path, or the lock was built while the manifest recorded no scope. The reason is about the lock, not about the manifest as it is now. Canon shall use no other value. | A5-4c, A5-MG1. A destination is the one decision that the user cannot take back after a move. Prevents a reason that leads to a remedy that does not help when the user follows it (ARCHIVE-29). |
| EXPR-20 | Canon shall give every cause of every placeholder for the sources without a destination, with the placeholder as written. It shall count the sources per placeholder and cause. Where sources have no value for a placeholder whose key expression can stand in a filter, Canon shall give the filter that leaves those sources out, in a form that the query of a manifest accepts. | A5-4a, A5-MG4; CANON-Q4. Prevents one run per cause, and a filter that Canon refuses when the user adds it to the manifest. |

### Printed forms

| Id | Requirement | Derived from |
|---|---|---|
| EXPR-21 | Canon shall print a value, a key and the range label of `\|bucket` as text that the parser and the type check interpret as that same value, key or label. This holds where the value, the key or the label consists of printable characters. Canon shall print the text unquoted where the unquoted text is interpreted as itself, and in double quotes otherwise. Canon shall print a time without an offset and to the second at most. A time that is entered as printed means the span that it shows. A time outside the years 0000 to 9999 is excepted from this requirement. The requirement holds in a report, in the list of keys, in a refusal and in the statement that a key is of mixed type. A key in its printed form, entered as the key of `facts delete`, `facts convert` or `worklist --emit`, is that key. | CANON-26, CANON-27; D2, D1; the user documentation. Prevents a printed value that, entered as printed, is refused or selects other sources. CORE-15: an entered time has a year of four digits. No text is therefore interpreted as a time outside the years 0000 to 9999. |
| EXPR-22 | The result of a modifier shall have one printed form: in a report, in a name that a pattern gives, as the input of a text modifier that follows it, and in a refusal. | D2, A5. Prevents a report that shows `Q3` for sources that `apply` puts in a directory of another name. |

### Selection

| Id | Requirement | Derived from |
|---|---|---|
| EXPR-26 | For the same filters, the same scope and the same time zone, Canon shall select the same sources in a query command as in an effectful command. The two differ only by the sources that a command includes or leaves out by a rule that its own specification states (CANON-20). | Register: Selection, "what you act on is what you saw"; D1, T2, R1. Prevents an effectful command from acting on sources that the query command did not show. |

### Statements under the count of an effectful command

These requirements hold for the commands that act on the sources that a filter selects: `exclude
set`, `exclude clear`, `exclude duplicates`, `exclude set-object`, `cluster generate`, `cluster
refresh` and `facts delete`.

| Id | Requirement | Derived from |
|---|---|---|
| EXPR-23 | Where the filter holds a comparison on a key expression under an odd number of negations, Canon shall state under the count `of which N have no <key>`, with the key expression as entered. `NOT`, `!=`, `!~` and `NOT IN` count one negation each. N is the number of sources that the command acts on for which `<key>?` is false. For `exclude set-object`, an object counts where none of its selected sources has a value. Canon shall print no line where N is 0, and none for `NOT <key>?` alone. | T2, R1; EXPR-4; CANON-Q4. Prevents an exclusion or a manifest that takes sources only because they lack a fact, without the user knowing it. |
| EXPR-24 | Where the filter compares a time with an entered period, and the span of a stored time reaches over a boundary of that period (CORE-16), Canon shall state how many such sources the filter did not select, how many the command acts on, and the sum of the two. A source that the filter selected and the command does not act on is in neither count. | T2, R1; CORE-16; CANON-Q4. Prevents a time that is known to the year from being excluded or left out by a filter on a month, without notice. |
| EXPR-25 | Canon shall take the counts of EXPR-23 and EXPR-24 in the evaluation that selects the sources, and shall count the sources that the command acts on, not the whole selection. The lines are the same in the plan, under `--yes`, in the summary of the decision, in the receipt and in the manifest. | CANON-14. Prevents a line that disagrees with the act where facts change while the command runs, and a count of sources that the act does not change. |

## Quality requirements (ISO/IEC 25010:2023)

| Id | Characteristic – sub-characteristic | Requirement | Fit criterion | Refined by |
|---|---|---|---|---|
| EXPR-Q1 | Functional suitability – Functional correctness | Invariant (round trip): a value or a key that Canon prints for use in a filter is interpreted, when entered, as that value or key. | For every key expression that gives text or a path and every value of printable characters, `<key expression>=<value>`, both as printed, selects exactly the sources for which the key expression gives that value. For every key expression that gives a number, `<key expression>=<value>`, both as printed, selects exactly the sources for which the key expression gives that number. This includes a number that a modifier prints in another form, such as `Q3` or `Tuesday` (EXPR-22). For every key expression that gives a time, `<key expression>=<value>`, both as printed and entered in the time zone in which Canon printed them, selects exactly the sources for which the span of the time lies inside the span that the printed value shows (CORE-16). These are the sources whose time prints the same, and the sources whose time is finer and has a span inside the span that the printed value shows. This holds for a time in the hour that a clock change repeats and for a time in the hour that a clock change skips. A time outside the years 0000 to 9999 is excepted (CORE-15). For every range label that `\|bucket` gives, `<key expression>=<label>`, both as printed, selects exactly the sources for which the key expression gives that label. | EXPR-13, EXPR-21, EXPR-22; CANON-26 |
| EXPR-Q2 | Functional suitability – Functional correctness | The destination of a source depends only on the pattern, the lock entry, the stored facts of the source and the time zone that the lock records. | Two evaluations of one manifest on machines with different time zones, working directories and aliases files give the same destination for every entry. | EXPR-8, EXPR-18, EXPR-19; CANON-28 |
| EXPR-Q3 | Performance efficiency – Time behaviour | The time to match a glob against a value is polynomial in the lengths of the glob and the value. | A glob of n `*` wildcards, matched against a value of n characters that it does not match, ends in time polynomial in n. | EXPR-5 |

## Constraints

| Id | Constraint | Rationale |
|---|---|---|
| EXPR-C1 | Expr reads neither a manifest nor a lock, and resolves no scope. Its caller gives it the values of the lock entry, the reason for a missing path relative to the scope, and the time zone. | What "the scope" means where a manifest records several paths is decided once, where the manifest is written (CORE-9), and not at each evaluation. |

## Known limitations (accepted risks)

- Text is compared as stored: `B` is before `a`, `10` is before `9`, and one letter in two
  Unicode normalization forms is two texts. CANON-5 applies to a path given as an argument, not
  to a value in a filter.
- `<key>?` is accepted for a key that has no facts (EXPR-2). With a misspelled key, `<key>?`
  selects nothing and `NOT <key>?` selects every source, without a refusal and without a line
  under the count (EXPR-23). A status predicate in another case, such as `Archived?`, is the
  content fact of that name (EXPR-3), with the same effect where no such fact exists.
- A time with a time of day puts `:` into a name. Some file systems do not allow that, and expr
  does not check the storage of the destination.
- A pattern is one rule for all sources of a manifest. Merging different directory structures
  is manual (the gap of A5 on the map).

## Interfaces

- Expr has no command and no interface layer. The user reaches it through `--where`, `facts
  --key`, `--group-by`, `worklist --emit`, the `query` and the `output.pattern` of a manifest,
  and `aliases.toml` in the Canon home.
- The user documentation states the syntax in full: the reference pages on filters, patterns,
  facts and built-in keys.
- Expr gives its callers typed results (EXPR-D6), among them the selection and, for a report row,
  its value, its printed form and its filter. The specification of `facts` states the
  requirements on that filter. With each selection, expr gives whether the selection depended
  on the time zone (EXPR-14). With the destinations of a manifest, expr gives whether the
  destinations depended on the time zone (EXPR-14).
- Every component whose command takes a filter, a report key or a pattern uses expr.

## Architecture decisions

| Id | Decision | Rationale |
|---|---|---|
| EXPR-D1 | Evaluation accepts only a filter or a pattern that passed the type check. The type system enforces it: the type check is the only way to obtain the form that evaluation takes. | CANON-26 holds by construction. No caller can evaluate a text that was not checked. |
| EXPR-D2 | To decide whether a value or a key is printed unquoted, expr asks the parser and the type check how they interpret the unquoted text. It keeps no list of the characters that need quotes. | A list beside the parser differs from it after the next change of the grammar. EXPR-Q1 holds by construction. |
| EXPR-D3 | Expr gives its callers the stored facts for a pattern with the keys of EXPR-18 already left out. It does not offer the rule as a check that each caller applies. | A check that each caller must apply is omitted by one of them, and a stored fact then decides a destination. |
| EXPR-D4 | Expr computes the base directory of `{scope.rel_path}` (CORE-9) once per run, where a manifest is written, and only from directories that scope resolution confirmed (CORE-7). The computation accepts neither the text of a manifest nor the path of a file. | Which root a path is under, and whether a recorded path is a file or a directory, are answered once, outside this computation. A file path taken as the base directory gives an empty relative path, and the entry gets the destination directory itself as its destination. |
| EXPR-D5 | The sentences of a refusal and of the causes of EXPR-20, and the statement that a key is of mixed type with its `canon facts convert` command are composed in expr, not in the interface layer of the calling command. This deviates from CANON-C9, which puts text that only the screen shows in the interface layer. It deviates from CANON-C2 in one respect: expr lays out a problem, and CANON-C2 gives the formatting of output to the interface layer. The layout of a problem is the text as entered with a mark under the position. Expr writes nothing to the terminal: it returns the text, and the calling command prints it. The remedy for a source without a destination, beyond the filter of EXPR-20, stays with the calling command (ARCHIVE-29, EXPR-D6). | Register, Expression facility: "A language rule is spoken exactly once, there; the rest of the engine consumes finished results, never re-derives a rule." The sentence depends on the position in the grammar and on the types, which only expr knows, so every command prints the same sentence for the same problem. For a source whose path relative to the scope is missing, whether a refresh helps depends on whether the recorded scope has a confirmed path (CORE-7), and expr resolves no scope (EXPR-C1). |
| EXPR-D6 | A caller decides by the typed results of expr, such as the cause of a source without a destination and whether a pattern uses `{scope.rel_path}`. It matches neither the spelling of a key nor the wording of a sentence, and it composes no filter text. | A missing scope and a missing fact have opposite remedies, and the caller must distinguish them. A caller that matches text holds a second copy of a rule of the language (register: Expression facility). |
