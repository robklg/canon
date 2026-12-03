//! The set of context files.
//!
//! The root `CLAUDE.md` states what the product is required to do, and the
//! `CLAUDE.md` of each `src/` subdirectory states it for that part of the
//! code. Two checks hold the set of these files: every `src/` subdirectory has
//! a `CLAUDE.md`, and none exists deeper than that.

use std::fs;
use std::path::Path;

mod common;

use common::LANGUAGE_REGISTER;

/// The files that must exist: the root `CLAUDE.md`, one per `src/`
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

/// The files of `expected` that are not on disk.
///
/// A check that reads these files skips one it cannot read, so a deleted
/// `CLAUDE.md` whose directory still stands goes unnoticed elsewhere. Existence
/// is a supplied predicate, so the rule can be run without a tree.
fn absent(expected: &[String], exists: impl Fn(&str) -> bool) -> Vec<String> {
    expected
        .iter()
        .filter(|p| !exists(p))
        .map(|p| p.to_string())
        .collect()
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
/// citation check reads the root file and one file per `src/*` directory
/// (`claude_md_paths`), so a deeper file is not checked and must not exist.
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

    #[test]
    fn a_deleted_file_whose_directory_stands_is_reported() {
        let expected = ["a/CLAUDE.md".to_string(), "b/CLAUDE.md".to_string()];
        let missing = absent(&expected, |p| p == "a/CLAUDE.md");
        assert_eq!(missing, vec!["b/CLAUDE.md".to_string()]);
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
