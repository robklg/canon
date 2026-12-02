//! The word budget of the context files.
//!
//! The root `CLAUDE.md`, the `CLAUDE.md` of each component and the language
//! register are loaded into the context of every session that works on the
//! code they cover. Prose about code grows: each change has a reason to add a
//! sentence and none has a reason to remove one.
//!
//! Each kind of file has one fixed budget in words. A budget does not follow
//! the size of a file. A file within its budget changes freely, and this test
//! needs no edit. A file that crosses its budget fails the build, and the
//! answer is to cut the file or to split what it covers.
//!
//! A file that is larger than its budget today is listed in `OVER_BUDGET`. The
//! list only shrinks: a listed file that is within its budget fails the build
//! until its entry is removed.
//!
//! Two further checks hold the set of files: every `src/` subdirectory has a
//! `CLAUDE.md`, and none exists deeper than that.

use std::fs;
use std::path::Path;

mod common;

use common::LANGUAGE_REGISTER;

/// The budget of the root `CLAUDE.md`, in words.
const ROOT_BUDGET: usize = 3500;
/// The budget of the language register, in words.
const LANGUAGE_REGISTER_BUDGET: usize = 3000;
/// The budget of the `CLAUDE.md` of one component, in words.
const COMPONENT_BUDGET: usize = 5000;

/// The files that are larger than their budget today.
const OVER_BUDGET: &[&str] = &[
    "src/archive/CLAUDE.md",
    "src/expr/CLAUDE.md",
    "src/trail/CLAUDE.md",
];

// ---------------------------------------------------------------------------
// Measurement.
// ---------------------------------------------------------------------------

struct Measured {
    path: String,
    words: usize,
}

/// Words, counted as `wc -w` counts them: runs separated by whitespace.
fn word_count(text: &str) -> usize {
    text.split_whitespace().count()
}

fn budget_of(path: &str) -> usize {
    if path == "CLAUDE.md" {
        ROOT_BUDGET
    } else if path == LANGUAGE_REGISTER {
        LANGUAGE_REGISTER_BUDGET
    } else {
        COMPONENT_BUDGET
    }
}

/// Every file that has a budget: the root `CLAUDE.md`, one per `src/`
/// subdirectory, and the language register.
fn context_files(root: &Path) -> Vec<String> {
    let mut paths: Vec<String> = common::claude_md_paths(root)
        .iter()
        .map(|p| common::relative_slash_path(root, p))
        .collect();
    paths.push(LANGUAGE_REGISTER.to_string());
    paths.sort();
    paths
}

// ---------------------------------------------------------------------------
// The rules, as pure functions over measurements, so that each can be run
// against the defect it guards against without a tree.
// ---------------------------------------------------------------------------

/// The files that exceed their budget and are not listed as over budget.
fn over_budget(measured: &[Measured], listed: &[&str]) -> Vec<String> {
    measured
        .iter()
        .filter(|m| m.words > budget_of(&m.path) && !listed.contains(&m.path.as_str()))
        .map(|m| {
            format!(
                "  {}: {} words, budget {}",
                m.path,
                m.words,
                budget_of(&m.path)
            )
        })
        .collect()
}

/// The entries of the list that no longer belong on it: the file is within its
/// budget, or no such file is measured.
fn stale_entries(measured: &[Measured], listed: &[&str]) -> Vec<String> {
    listed
        .iter()
        .filter_map(|path| match measured.iter().find(|m| m.path == *path) {
            None => Some(format!("  {path}: listed, and no such file has a budget")),
            Some(m) if m.words <= budget_of(path) => Some(format!(
                "  {path}: listed, and within its budget ({} words, budget {})",
                m.words,
                budget_of(path),
            )),
            Some(_) => None,
        })
        .collect()
}

/// The files of `expected` that are not on disk.
///
/// The measurement skips a file it cannot read, so a deleted `CLAUDE.md` whose
/// directory still stands passes the budget check. This check alone finds it.
/// Existence is a supplied predicate, so the check can be run without a tree.
fn absent(expected: &[String], exists: impl Fn(&str) -> bool) -> Vec<String> {
    expected
        .iter()
        .filter(|p| !exists(p))
        .map(|p| p.to_string())
        .collect()
}

// ---------------------------------------------------------------------------
// The checks over the real tree.
// ---------------------------------------------------------------------------

fn measure_all(root: &Path) -> Vec<Measured> {
    context_files(root)
        .into_iter()
        .filter_map(|path| {
            let text = fs::read_to_string(root.join(&path)).ok()?;
            Some(Measured {
                words: word_count(&text),
                path,
            })
        })
        .collect()
}

#[test]
fn every_context_file_stays_within_its_budget() {
    let root = common::repo_root();
    let over = over_budget(&measure_all(&root), OVER_BUDGET);
    assert!(
        over.is_empty(),
        "a context file exceeds the word budget of its kind:\n{}\n  \
         Cut the file, or split what it covers. The budget is fixed.",
        over.join("\n"),
    );
}

#[test]
fn the_over_budget_list_holds_only_files_that_exceed_their_budget() {
    let root = common::repo_root();
    let stale = stale_entries(&measure_all(&root), OVER_BUDGET);
    assert!(
        stale.is_empty(),
        "remove these entries from OVER_BUDGET in tests/registers.rs:\n{}",
        stale.join("\n"),
    );
}

#[test]
fn every_src_subdirectory_has_its_claude_md() {
    let root = common::repo_root();
    let missing = absent(&context_files(&root), |p| root.join(p).is_file());
    assert!(
        missing.is_empty(),
        "a context file is absent. Every src/ subdirectory has a CLAUDE.md that \
         states what its code is required to do:\n  {}",
        missing.join("\n  "),
    );
}

/// Every `CLAUDE.md` that is nested deeper than a `src/*` directory. The
/// budget check and the citation check read the root file and one file per
/// `src/*` directory (`claude_md_paths`), so a deeper file is checked by
/// neither and must not exist.
fn claude_md_paths_below_depth_one(root: &Path) -> Vec<String> {
    let mut found = Vec::new();
    if let Ok(entries) = fs::read_dir(root.join("src")) {
        for entry in entries.flatten() {
            let subsystem = entry.path();
            if !subsystem.is_dir() {
                continue;
            }
            // The `CLAUDE.md` directly in this directory is the expected one.
            // Only the subdirectories are walked.
            let Ok(nested) = fs::read_dir(&subsystem) else {
                continue;
            };
            for entry in nested.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk_for_claude_md(&path, root, &mut found);
                }
            }
        }
    }
    found.sort();
    found
}

fn walk_for_claude_md(dir: &Path, root: &Path, out: &mut Vec<String>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            walk_for_claude_md(&path, root, out);
        } else if path.file_name().and_then(|n| n.to_str()) == Some("CLAUDE.md") {
            out.push(common::relative_slash_path(root, &path));
        }
    }
}

#[test]
fn no_claude_md_is_nested_below_a_src_subdirectory() {
    let root = common::repo_root();
    let deep = claude_md_paths_below_depth_one(&root);
    assert!(
        deep.is_empty(),
        "a CLAUDE.md is nested below a src/*/ directory, where no check reads \
         it. Move its content to the CLAUDE.md of that directory:\n  {}",
        deep.join("\n  "),
    );
}

// ---------------------------------------------------------------------------
// Each rule, run against the defect it guards against.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod self_tests {
    use super::*;

    fn measured(path: &str, words: usize) -> Measured {
        Measured {
            path: path.to_string(),
            words,
        }
    }

    #[test]
    fn a_file_one_word_over_its_budget_is_reported_and_one_at_the_budget_is_not() {
        let over = over_budget(&[measured("src/a/CLAUDE.md", COMPONENT_BUDGET + 1)], &[]);
        assert_eq!(over.len(), 1, "{over:?}");
        assert!(over[0].contains("src/a/CLAUDE.md"), "{over:?}");
        assert!(over_budget(&[measured("src/a/CLAUDE.md", COMPONENT_BUDGET)], &[]).is_empty());
    }

    #[test]
    fn each_kind_of_file_is_measured_against_its_own_budget() {
        // The root file has a smaller budget than a component file, and the
        // language register a smaller one than the root file.
        let files = [
            measured("CLAUDE.md", ROOT_BUDGET + 1),
            measured(LANGUAGE_REGISTER, LANGUAGE_REGISTER_BUDGET + 1),
            measured("src/a/CLAUDE.md", ROOT_BUDGET + 1),
        ];
        let over = over_budget(&files, &[]);
        assert_eq!(over.len(), 2, "{over:?}");
        assert!(over.iter().all(|line| !line.contains("src/a")), "{over:?}");
    }

    #[test]
    fn a_listed_file_over_its_budget_is_not_reported() {
        let files = [measured("src/a/CLAUDE.md", COMPONENT_BUDGET + 1)];
        assert!(over_budget(&files, &["src/a/CLAUDE.md"]).is_empty());
        assert!(stale_entries(&files, &["src/a/CLAUDE.md"]).is_empty());
    }

    #[test]
    fn a_listed_file_within_its_budget_is_a_stale_entry() {
        let files = [measured("src/a/CLAUDE.md", COMPONENT_BUDGET)];
        let stale = stale_entries(&files, &["src/a/CLAUDE.md"]);
        assert_eq!(stale.len(), 1, "{stale:?}");
        assert!(stale[0].contains("within its budget"), "{stale:?}");
    }

    #[test]
    fn a_listed_file_that_does_not_exist_is_a_stale_entry() {
        let stale = stale_entries(&[], &["src/gone/CLAUDE.md"]);
        assert_eq!(stale.len(), 1, "{stale:?}");
        assert!(stale[0].contains("no such file"), "{stale:?}");
    }

    #[test]
    fn a_deleted_file_whose_directory_stands_is_reported() {
        let expected = ["a/CLAUDE.md".to_string(), "b/CLAUDE.md".to_string()];
        let missing = absent(&expected, |p| p == "a/CLAUDE.md");
        assert_eq!(missing, vec!["b/CLAUDE.md".to_string()]);
        // The budget check does not see it: a file that cannot be read has no
        // measurement.
        assert!(over_budget(&[measured("a/CLAUDE.md", 1)], &[]).is_empty());
    }

    #[test]
    fn a_claude_md_below_depth_one_is_named_and_a_depth_one_one_is_not() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        fs::create_dir_all(root.join("src/widget")).expect("mkdir");
        fs::write(root.join("src/widget/CLAUDE.md"), "# depth one, expected").expect("write");
        // A file directly in the `src/*` directory is not reported.
        assert!(claude_md_paths_below_depth_one(root).is_empty());

        fs::create_dir_all(root.join("src/widget/ops")).expect("mkdir");
        fs::write(root.join("src/widget/ops/CLAUDE.md"), "# too deep").expect("write");
        let found = claude_md_paths_below_depth_one(root);
        assert_eq!(
            found,
            vec!["src/widget/ops/CLAUDE.md".to_string()],
            "{found:?}"
        );
    }
}
