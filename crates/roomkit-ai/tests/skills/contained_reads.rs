//! A skill file is read through the handle its check opened (RFC §24.6,
//! §17.8): one swapped for a link out while it is read is refused, never
//! read (RMK-1008). Rust gives a public reader no point to put the swap at,
//! so a thread swaps the file while the reader reads it again and again;
//! the handle checks themselves are proven deterministically by
//! `skills::files::tests`, which every reader goes through.
//!
//! The swapper pauses now and then on the regular file until a read is made
//! wholly within the pause, which must read it: a reader refusing every
//! file fails the race however the threads are scheduled (RMK-2100).

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use roomkit_ai::SkillRegistry;
use tokio::time::Instant;

use super::support::{TempDir, skill_md};

const NAME: &str = "probe-skill";
const INSIDE: &str = "inside guide";
const OUTSIDE: &str = "OUTSIDE-SECRET";

/// How many reads a race makes at least: under half a second for the
/// slowest reader.
const READS: usize = 2_000;

/// How many swaps the swapper makes between two pauses.
const SWAPS_PER_PAUSE: usize = 16;

/// How long a race may take for its `READS` reads and a read within a
/// pause before it fails.
const RACE_BOUND: Duration = Duration::from_secs(30);

/// What a race counts: the reads that returned the inside file, the outside
/// one, or were refused; and those made wholly within a pause, with those of
/// them refused.
#[derive(Debug, Default)]
struct Counts {
    inside: usize,
    outside: usize,
    refused: usize,
    held: usize,
    held_refused: usize,
}

impl Counts {
    fn reads(&self) -> usize {
        self.inside + self.outside + self.refused
    }
}

/// A skill whose `SKILL.md` and `references/guide.md` say `INSIDE`, and a
/// directory beside it holding the same files saying `OUTSIDE`.
fn layout(files: &TempDir) -> (PathBuf, PathBuf) {
    let skill = files.skill_with("skills", NAME, &skill_md(NAME, INSIDE, ""));
    files.file(&format!("skills/{NAME}/references/guide.md"), INSIDE);
    files.file("outside/guide.md", OUTSIDE);
    files.file("outside/SKILL.md", &skill_md(NAME, OUTSIDE, ""));
    (skill, files.path().join("outside"))
}

/// Where the swapper is: the number of its pause in force, 0 while it
/// swaps; and the last pause a read was made wholly within, which ends it.
#[derive(Debug, Default)]
struct Pauses {
    paused: AtomicUsize,
    read_within: AtomicUsize,
}

/// Reads with `read` while a thread swaps `target` between a regular file
/// holding `text` and a link to `out`, by plain renames, `READS` times at
/// least and until a read was made within a pause.
fn race(target: &Path, out: &Path, text: &str, mut read: impl FnMut() -> Option<String>) -> Counts {
    let stop = Arc::new(AtomicBool::new(false));
    let pauses = Arc::new(Pauses::default());
    let swapper = {
        let (target, out, text) = (target.to_path_buf(), out.to_path_buf(), text.to_owned());
        let (stop, pauses) = (Arc::clone(&stop), Arc::clone(&pauses));
        std::thread::spawn(move || swap(&target, &out, &text, &stop, &pauses))
    };
    let started = Instant::now();
    let mut counts = Counts::default();
    while (counts.reads() < READS || counts.held == 0) && started.elapsed() < RACE_BOUND {
        // A read that starts in a pause no read ended yet is made wholly
        // within it: the swapper waits for it.
        let pause = pauses.paused.load(Ordering::SeqCst);
        let held = pause != 0 && pauses.read_within.load(Ordering::SeqCst) != pause;
        let text = read();
        match &text {
            None => counts.refused += 1,
            Some(text) if text.contains(OUTSIDE) => counts.outside += 1,
            Some(_) => counts.inside += 1,
        }
        if held {
            counts.held += 1;
            counts.held_refused += usize::from(text.is_none());
            pauses.read_within.store(pause, Ordering::SeqCst);
        }
    }
    stop.store(true, Ordering::SeqCst);
    swapper.join().unwrap();
    assert!(
        counts.reads() >= READS,
        "the race ended at its bound before {READS} reads: {counts:?}"
    );
    assert!(
        counts.held > 0,
        "no read was made within a pause: {counts:?}"
    );
    counts
}

/// Swaps `target` for a link to `out`, then back to a regular file holding
/// `text`, `SWAPS_PER_PAUSE` times; then pauses on the regular file until a
/// read was made wholly within the pause; again until `stop`.
fn swap(target: &Path, out: &Path, text: &str, stop: &AtomicBool, pauses: &Pauses) {
    let (link, file) = (target.with_extension("link"), target.with_extension("file"));
    let mut pause = 0;
    while !stop.load(Ordering::SeqCst) {
        for _ in 0..SWAPS_PER_PAUSE {
            let _absent = std::fs::remove_file(&link);
            std::os::unix::fs::symlink(out, &link).unwrap();
            std::fs::rename(&link, target).unwrap();
            std::fs::write(&file, text).unwrap();
            std::fs::rename(&file, target).unwrap();
        }
        pause += 1;
        pauses.paused.store(pause, Ordering::SeqCst);
        while pauses.read_within.load(Ordering::SeqCst) != pause && !stop.load(Ordering::SeqCst) {
            std::thread::yield_now();
        }
        pauses.paused.store(0, Ordering::SeqCst);
    }
}

fn assert_never_out(reader: &str, counts: &Counts) {
    assert_eq!(
        counts.outside, 0,
        "{reader} read the file outside the skill: {counts:?}"
    );
    assert_eq!(
        counts.held_refused, 0,
        "{reader} refused the file while no swap moved it: {counts:?}"
    );
}

// Python: tests/skills/test_contained_reads.py::test_a_file_swapped_for_a_link_out_after_its_check_is_never_read[Skill.read_reference]
#[test]
fn a_reference_swapped_for_a_link_out_is_never_read_by_read_reference() {
    let files = TempDir::new();
    let (skill, outside) = layout(&files);
    let registry = SkillRegistry::default();
    registry.register(&skill).unwrap();
    let loaded = registry.get_skill(NAME).unwrap().unwrap();
    let counts = race(
        &skill.join("references/guide.md"),
        &outside.join("guide.md"),
        INSIDE,
        || loaded.read_reference("guide.md").ok(),
    );
    assert_never_out("LoadedSkill::read_reference", &counts);
}

// Python: tests/skills/test_contained_reads.py::test_a_file_swapped_for_a_link_out_after_its_check_is_never_read[SkillRegistry.read_file]
#[test]
fn a_reference_swapped_for_a_link_out_is_never_read_by_read_file() {
    let files = TempDir::new();
    let (skill, outside) = layout(&files);
    let registry = SkillRegistry::default();
    registry.register(&skill).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let counts = race(
        &skill.join("references/guide.md"),
        &outside.join("guide.md"),
        INSIDE,
        || runtime.block_on(registry.read_file(NAME, "guide.md")).ok(),
    );
    assert_never_out("SkillRegistry::read_file", &counts);
}

// Python: tests/skills/test_contained_reads.py::test_a_file_swapped_for_a_link_out_after_its_check_is_never_read[SKILL.md]
#[test]
fn a_skill_file_swapped_for_a_link_out_is_never_registered() {
    let files = TempDir::new();
    let (skill, outside) = layout(&files);
    let text = skill_md(NAME, INSIDE, "");
    let counts = race(
        &skill.join("SKILL.md"),
        &outside.join("SKILL.md"),
        &text,
        || {
            let registry = SkillRegistry::default();
            registry.register(&skill).ok()?;
            Some(registry.get_metadata(NAME)?.description)
        },
    );
    assert_never_out("SkillRegistry::register", &counts);
}
