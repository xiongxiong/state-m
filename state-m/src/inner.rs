use crate::{AsState, barrier::AsPassCheck, state::StateEvent};
use std::{
    fmt::Debug,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::broadcast::{Sender, channel};

/// Whether the producer feeding a channel is still able to emit events.
///
/// A channel's `Sender` stays alive as long as any `Reader` clone holds it, so
/// `Receiver::is_closed` can never observe the end of the producer. This flag
/// is closed explicitly when the producer (a source handle or a bridge task)
/// terminates. `upstream` propagates closure through `derive` chains and
/// composed bridges; a reader is closed as soon as any upstream is closed.
#[derive(Clone, Copy, Debug)]
pub(crate) enum UpstreamMode {
    /// Closed as soon as any upstream is closed (derived chains, inputs whose
    /// loss terminates the bridge).
    Any,
    /// Closed only when every upstream is closed (aggregates that keep
    /// running as long as one input remains).
    All,
}

#[derive(Debug)]
pub(crate) struct Liveness {
    closed: AtomicBool,
    upstream: Vec<Arc<Liveness>>,
    mode: UpstreamMode,
}

impl Liveness {
    pub(crate) fn new(upstream: Vec<Arc<Liveness>>) -> Arc<Self> {
        Self::with_mode(upstream, UpstreamMode::Any)
    }

    pub(crate) fn all(upstream: Vec<Arc<Liveness>>) -> Arc<Self> {
        Self::with_mode(upstream, UpstreamMode::All)
    }

    fn with_mode(upstream: Vec<Arc<Liveness>>, mode: UpstreamMode) -> Arc<Self> {
        Arc::new(Self {
            closed: AtomicBool::new(false),
            upstream,
            mode,
        })
    }

    pub(crate) fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    pub(crate) fn is_closed(&self) -> bool {
        if self.closed.load(Ordering::Acquire) {
            return true;
        }
        match self.mode {
            UpstreamMode::Any => self.upstream.iter().any(|upstream| upstream.is_closed()),
            UpstreamMode::All => {
                !self.upstream.is_empty()
                    && self.upstream.iter().all(|upstream| upstream.is_closed())
            }
        }
    }
}

#[derive(Clone, Debug)]
pub struct Inner<S>
where
    S: AsState,
{
    pub(crate) capacity: usize,
    pub(crate) sender: Sender<StateEvent<S>>,
    pub(crate) pass_checks: Arc<Vec<Arc<dyn AsPassCheck + Send + Sync>>>,
    pub(crate) liveness: Arc<Liveness>,
}

impl<S> Inner<S>
where
    S: AsState,
{
    pub fn new(
        capacity: usize,
        pass_checks: Option<Vec<Arc<dyn AsPassCheck + Send + Sync>>>,
    ) -> Self {
        assert!(capacity > 0, "capacity must be greater than zero");
        let (tx, _) = channel(capacity);
        Self {
            capacity,
            sender: tx,
            pass_checks: match pass_checks {
                Some(chks) => Arc::new(chks),
                None => Arc::new(Vec::new()),
            },
            liveness: Liveness::new(Vec::new()),
        }
    }

    pub(crate) fn close(&self) {
        self.liveness.close();
    }
}
