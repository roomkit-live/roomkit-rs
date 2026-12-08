//! A provider can request pipeline teardown while its own DSP lock is held.
//! Run that request at the outermost call boundary, before returning to the caller.
use super::AudioPipeline;
use std::cell::RefCell;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Change {
    Reset,
    Close,
}

struct Operation {
    pipeline: usize,
    change: Option<Change>,
    pending: Option<Change>,
}

thread_local! {
    static STACK: RefCell<Vec<Operation>> = const { RefCell::new(Vec::new()) };
}

struct Entry;

impl Drop for Entry {
    fn drop(&mut self) {
        STACK.with_borrow_mut(Vec::pop);
    }
}

fn address(pipeline: &AudioPipeline) -> usize {
    std::ptr::from_ref(pipeline).addr()
}

pub(super) fn changing_here(pipeline: &AudioPipeline) -> bool {
    STACK.with_borrow(|stack| {
        stack.iter().any(|op| {
            op.pipeline == address(pipeline) && (op.change.is_some() || op.pending.is_some())
        })
    })
}

pub(super) fn defer(pipeline: &AudioPipeline, request: Change) -> bool {
    STACK.with_borrow_mut(|stack| {
        let Some(op) = stack
            .iter_mut()
            .rev()
            .find(|op| op.pipeline == address(pipeline))
        else {
            return false;
        };
        if op.change != Some(Change::Close)
            && op.change != Some(request)
            && op.pending != Some(Change::Close)
        {
            op.pending = Some(request);
        }
        true
    })
}

pub(super) fn run<T>(
    pipeline: &AudioPipeline,
    change: Option<Change>,
    work: impl FnOnce() -> T,
) -> (T, Option<Change>) {
    let pipeline = address(pipeline);
    let outer = STACK.with_borrow_mut(|stack| {
        if stack.iter().any(|op| op.pipeline == pipeline) {
            return false;
        }
        stack.push(Operation {
            pipeline,
            change,
            pending: None,
        });
        true
    });
    if !outer {
        return (work(), None);
    }
    let _entry = Entry;
    let value = work();
    (
        value,
        STACK.with_borrow(|stack| stack.last().and_then(|op| op.pending)),
    )
}
