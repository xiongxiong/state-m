use arc_swap::ArcSwap;
use chrono::{DateTime, Utc};
use derivative::Derivative;
use std::{
    fmt::{self, Debug},
    sync::Arc,
};
use tokio::sync::mpsc;

/// State type.
/// * `value` - the state value.
/// * `timestamp` - timestamp at which the current state value was created.
#[derive(Clone, PartialEq)]
pub struct State<S>
where
    S: Default + PartialEq,
{
    pub value: S,
    pub timestamp: DateTime<Utc>,
}

impl<S> Default for State<S>
where
    S: Default + PartialEq,
{
    fn default() -> Self {
        Self {
            value: Default::default(),
            timestamp: Utc::now(),
        }
    }
}

impl<S> Debug for State<S>
where
    S: Debug + Default + PartialEq,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?} | {}", self.value, self.timestamp)
    }
}

impl<S> State<S>
where
    S: Debug + Default + PartialEq,
{
    pub fn new(value: S) -> Self {
        Self {
            value,
            timestamp: Utc::now(),
        }
    }
}

impl<S> State<S>
where
    S: Default + PartialEq,
{
    /// Placeholder for a reader that has no upstream state yet.
    ///
    /// The timestamp is the minimum possible value so any real event is
    /// considered newer when the handle decides whether to skip stale events.
    pub(crate) fn unset() -> Self {
        Self {
            value: S::default(),
            timestamp: DateTime::<Utc>::MIN_UTC,
        }
    }
}

/// Lock-free cache holding the current state of a source or reader.
///
/// Readers use `load()` and never observe a poisoned lock. Sources serialize
/// writers with [`Source::write_lock`], so `store()` remains atomic from the
/// writer's point of view.
pub(crate) type StateCache<S> = Arc<ArcSwap<State<S>>>;

pub(crate) fn state_cache<S>() -> StateCache<S>
where
    S: Default + PartialEq + 'static,
{
    Arc::new(ArcSwap::from_pointee(State::default()))
}

pub(crate) fn load_state<S>(cache: &StateCache<S>) -> State<S>
where
    S: Clone + Default + PartialEq,
{
    (**cache.load()).clone()
}

/// Completion token for an event delivered with `wait_arrival`.
///
/// Clones are carried inside every event copy held by broadcast rings and
/// bridge tasks. The paired receiver completes when all copies have been
/// dropped, i.e. every subscribed reader handle has consumed or discarded the
/// event. The channel itself is never sent on.
#[derive(Clone, Debug)]
pub(crate) struct WaitToken(
    // Kept alive only so dropping the last clone wakes the paired receiver.
    #[allow(dead_code)] mpsc::Sender<()>,
);

impl WaitToken {
    pub(crate) fn channel() -> (Self, mpsc::Receiver<()>) {
        let (tx, rx) = mpsc::channel(1);
        (Self(tx), rx)
    }
}

/// State change event.
/// * `state` - state associated with event.
#[derive(Clone, Derivative)]
#[derivative(Debug)]
pub struct StateEvent<S>
where
    S: Default + PartialEq,
{
    pub state: State<S>,
    pub(crate) is_touch: bool,
    #[derivative(Debug = "ignore")]
    pub(crate) wait: Option<WaitToken>,
}

impl<S> Default for StateEvent<S>
where
    S: Default + PartialEq,
{
    fn default() -> Self {
        Self {
            state: Default::default(),
            is_touch: Default::default(),
            wait: Default::default(),
        }
    }
}

impl<S> StateEvent<S>
where
    S: Default + PartialEq,
{
    /// Create a regular (non-wait) state event.
    ///
    /// Internal bridge code uses this constructor instead of a struct literal,
    /// so adding private bookkeeping fields to [`StateEvent`] does not require
    /// regenerating every macro expansion.
    pub(crate) fn new(state: State<S>, is_touch: bool) -> Self {
        Self {
            state,
            is_touch,
            wait: None,
        }
    }
}
