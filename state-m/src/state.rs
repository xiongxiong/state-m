use chrono::{DateTime, Utc};
use derivative::Derivative;
use std::fmt::{self, Debug};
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
    pub(crate) close_handle: Option<mpsc::Sender<()>>,
}

impl<S> Default for StateEvent<S>
where
    S: Default + PartialEq,
{
    fn default() -> Self {
        Self {
            state: Default::default(),
            is_touch: Default::default(),
            close_handle: Default::default(),
        }
    }
}
