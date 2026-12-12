# notes

Component specification: requirements (ISO/IEC/IEEE 29148, EARS) and an arc42 black box
description.

This page states the required behaviour of notes. The code states the actual behaviour. A
difference between the two is a defect in the code, unless the product owner changes the
requirement.

## Purpose and responsibility

Notes keeps the notes of the user (register: Note). A note is a text with a time, at one
location. The command `canon note` adds a note, shows the notes of a location, lists the notes
at and below a location or of all roots, and clears the notes of a location, or of a location
and the locations below it. A note holds a thought of the user: an observation, a question, a
hunch. A note is not the record of an action. The decision trail records the actions (register:
Note, Decision trail). The user relies on a note to continue at a location without repeating
the analysis that led to the note.

`note --clear` is an effectful command: it records a decision (CANON-7) and writes no receipt
(CANON-9).

Notes realizes the user task O2 of the user story map (`product/MAP.md`). It realizes the user
task O3 together with `trail` and `story`.

Terms used on this page:

- **Location**: a root and a path at or below the root. A note is at one location.
- **Location of the command**: the path that the user gives to `canon note`. Where the user
  gives neither a path nor `--global`, and the working directory is under a root, the location
  of the command is the working directory (CANON-1). Where the user gives no path and gives
  `--global`, the command has no location, and its scope is all roots (CANON-1). Where the user
  gives no path and the working directory is under no root, the command has no location, and
  its scope is all roots (CANON-1).
- **Below a location**: at a path that continues the path of the location after a path
  separator (CORE-1). One root never lies under another root (SCAN-23). A location below a
  location is therefore on the same root.
- **Above a location**: at a path that the location is below.
- **View**: what `canon note` shows for the location of the command, where the user gives none
  of `-m`, `--clear`, `-r`, `--global` and `--by-scope`.
- **Listing**: what `canon note` shows where the user gives `-r` or `--global`, and neither
  `-m` nor `--clear`. A listing with `-r` covers the location of the command and the locations
  below it. A listing with `--global` covers all roots that are not suspended (register:
  Suspension).
- **Limit**: the largest number of notes, or with `--by-scope` of locations, that a listing
  shows. The limit is 10 where the user gives no `--limit`. `--limit 0` sets no limit.

## Context of use (ISO 9241-11)

- The user examines a location with `survey` or `ls`, and notices something that the user
  cannot act on now (O2, in the journey J1 after O1 and D1).
- The user returns to the location in a later session, and does not remember the earlier
  analysis (O3).
- The user works in the directory itself. The working directory is the location of the
  command.
- The storage of the root is detached. The user works from the index.
- The location is on a suspended root.
- The resolution of a root takes many sessions. Notes accumulate at many locations of several
  roots, and the user does not remember where the notes are.
- Notes keep a part of the state of an assembly between sessions (opportunity P1 of the map).
- The work at a location is finished, and the user clears its notes.
- A root that holds notes is removed or retired.

## Functional requirements

Every requirement in these tables has priority Must have.

### Adding a note

| Id | Requirement | Derived from |
|---|---|---|
| NOTES-1 | When the user gives `-m` with a text, `canon note` shall add one note at the location of the command, with that text and the current time, and shall state the location at which it added the note. | O2; register: Note ("a timestamped, location-level annotation"); the user documentation (`Note added: phone-export`). Where the user gives no path, the location is the working directory. Prevents a note at another location than the user meant, without the user seeing where the note is. |
| NOTES-2 | When `canon note` adds a note, it shall change no existing note and shall remove none. | O2, O3; the user documentation ("each `-m` adds a timestamped entry, and notes are never edited in place"). Prevents a later note from replacing an earlier note of the same location. |

### The view

| Id | Requirement | Derived from |
|---|---|---|
| NOTES-3 | The view shall show the notes at the location of the command, each with its date and its text, the oldest first. The view shall show the text of no note of another location. | O2 ("The note is shown when the user returns to the location"), O3; the user documentation ("shows the notes at the exact scope", and the sample output for the order). Prevents the user from repeating an analysis whose result a note holds, and from taking the note of another directory for a statement about this directory. |
| NOTES-4 | Where a location below the location of the command holds a note, the view shall state this with a count. Where a location above the location of the command holds a note, the view shall state this with a count. | O3; the user documentation ("with counts of the notes above and below it", `1 noted location below (-r to show)`). The view shows the notes of one location only (NOTES-3). Prevents the user from concluding that nothing is noted, while a note is at a subdirectory or at a directory above. |

### The listings

| Id | Requirement | Derived from |
|---|---|---|
| NOTES-5 | Without `--by-scope`, a listing shall show the notes that it covers, one line for each note, with the location, the date and the text of the note. Where the listing covers more notes than the limit, it shall show only the most recent notes, as many as the limit. The lines shall be in the order of the dates, the oldest first. | O3; the user documentation ("The most recent notes, by date", and the sample output for the order). The user does not remember at which locations the notes are. Prevents the user from having to visit each directory to find a note, and a listing in which the recent notes are lost among old ones. |
| NOTES-6 | Where the limit leaves notes out of a listing without `--by-scope`, the listing shall state the number of notes that the listing left out, and the number of locations that hold a note and have no line in the listing. | The user documentation (`(4 more notes, 2 more locations)`). CANON-Q4 states the same for sources, and a note is no source. Prevents the user from taking the lines shown for all notes. |
| NOTES-7 | With `--by-scope`, a listing shall show one line for each location that it covers and that holds a note. The line shall give the location, the number of notes at the location, and the date and the text of the most recent of these notes. Where the listing covers more such locations than the limit, it shall show only the locations with the most recent notes, as many as the limit, and shall state the number of locations that it left out. | O3; the user documentation ("One line per location: its most recent note and its note count", `(3 more locations with notes)`). Prevents a location with many notes from filling the listing, so that the user does not see the other locations that hold notes. |
| NOTES-8 | A listing with `-r` shall give the location of each note relative to the location of the command. A listing over all roots shall give the location of each note as an absolute path. | The user documentation (the sample outputs of `canon note -r` and `canon note --global`). Two roots can hold the same path below the root. Prevents a line that does not tell at which location the note is. |
| NOTES-13 | While the command has no location and the user gives neither `-m` nor `--clear`, `canon note` shall show the listing that `--global` gives. | CANON-1: the scope is all roots, as with `--global`. O3. A view needs one location, and no note is at all roots. Prevents an answer that shows no note to a user who asks from a directory under no root. |

### Clearing notes

| Id | Requirement | Derived from |
|---|---|---|
| NOTES-9 | When the user gives `--clear` without `-r`, `canon note` shall remove the notes at the location of the command and no other note, shall ask for no confirmation, and shall state the number of notes that it removed and the location. | The user documentation ("Without `-r`, `--clear` clears the notes at the exact scope, with no confirmation", `Cleared 2 notes at phone-export`). Prevents the removal of the notes of subdirectories together with the notes of a directory. |
| NOTES-10 | When the user gives `--clear` with `-r`, `canon note` shall ask for confirmation. After the user confirmed, `canon note` shall remove the notes at the location of the command and below it, and no other note. The confirmation shall state the number of these notes, the number of locations that hold them, and the location of the command. | CANON-18; the user documentation (`Clear 3 notes across 3 locations under /mnt/old-drive?`). No receipt lists a note (CANON-9), so the text of a removed note is kept nowhere. Prevents the removal of the notes of a directory tree without the user knowing how many notes at how many locations the tree holds. |

### Suspended roots

| Id | Requirement | Derived from |
|---|---|---|
| NOTES-11 | Adding a note and clearing notes are acts in the sense of the register (Suspension). If the location of a command with `-m` or `--clear` is on a suspended root, then `canon note` shall refuse the command before it asks for confirmation, and shall add no note and remove none. | Register: Suspension ("Nothing is done on a suspended root"; "Any other act that is given a place on a suspended root is rejected"); L4; CANON-18 (`--yes` skips no check); the user documentation of `roots` ("Rejected by name before any plan or confirmation, so `--yes` and `--dry-run` state it too. Nothing is written"). The thought that goes with a suspension has a place of its own: the reason that the user gives to `roots suspend`. Prevents a change of the notes of a root that the user took out of reach. |
| NOTES-12 | While the location of the command is on a suspended root, the view and a listing with `-r` shall show the notes as on a root that is not suspended, and shall state once that the root is suspended. | Register: Suspension ("everything about it can be read: its trail, story, notes, books and facts"; "never silence, never a widened view, never a false "empty""); CORE-40; O3; the user documentation of `roots` ("Work as usual, and say the root is suspended"). Prevents the user from being without the notes of a root while the root is suspended. |

## Constraints

| Id | Constraint | Derived from |
|---|---|---|
| NOTES-C1 | Frame condition: `canon note` shall not create, change or delete anything in a root. `canon note` shall need no access to the storage of a root. | CANON-9: a command that changes only notes writes no receipt. CORE-2. The user documentation ("Commands that read the index work with the storage detached. `scan` and `apply` need it online"). Prevents a note that the user cannot add or read because the storage of the location is detached. |

## Known limitations (accepted risks)

- A note is kept in the index only. No receipt lists a note (CANON-9), and no file in a root
  holds one. A rebuild of the index from the receipts (AD-1) restores no note. A loss of the
  index loses every note that no book holds.
- The decision of `note --clear` records that notes were cleared, at which location, and how
  many. It does not record the text of a cleared note. Notes are working material of the user
  and not content, so clearing a note is no fate.
- `roots rm` deletes the notes of a root together with the root. Only retirement binds the
  notes of a root into the book before they are removed.
- `note --clear` removes all notes of a location. No command removes one note among several of
  a location. No command changes a note.
- The view states a count for the locations above and shows none of their notes (NOTES-4). A
  listing with `-r` covers no location above the location of the command.

## Interfaces

- Command: `canon note [<path>]`, with `-m <text>`, `-r` (`--recursive`), `--global`,
  `--by-scope`, `--limit <n>`, `--clear` and `--yes`.
- `--yes` skips the confirmation of `--clear -r` (CANON-18). `--clear` without `-r` asks for
  none (NOTES-9).
- The location of the command follows CANON-1 to CANON-5 and CORE-4 to CORE-6. At a location on
  a suspended root, NOTES-11 and NOTES-12 hold. NOTES-12 is an exception to the second check of
  CORE-4. A refusal under NOTES-11 follows CANON-19.
- A date that `canon note` shows follows CANON-27.
- Other components show notes: `survey` at and below its scope, `trail` in its timeline,
  `sweep` with an entry, `roots story` at the location of a note, and retirement in the book
  (`notes.md`). The specification of each of these components states what it shows.
- `roots rm` and retirement remove the notes of a root. The specifications of roots and retire
  state this.
- Notes depends on `core` only.
