use crate::{
    AsState,
    barrier::AsPassCheck,
    inner::{Inner, Liveness},
    state::{State, StateEvent},
};
use derivative::Derivative;
use state_m_macro::influx_reader;
use std::{
    ops::Deref,
    pin::Pin,
    sync::{Arc, Mutex, Once, RwLock},
};
use tokio::sync::broadcast::{Receiver, Sender, WeakSender, channel, error::RecvError};
use tokio_stream::{StreamExt as _, StreamMap, wrappers::BroadcastStream};

pub type GetIni<S> =
    Pin<Arc<dyn Fn() -> Pin<Box<dyn Future<Output = State<S>> + Send>> + Send + Sync>>;

/// Starts a bridge task on first use, at most once.
///
/// Cloning a [`Reader`] clones this handle, so all clones share a single
/// bridge task. A ready start is a no-op, used by readers whose task already
/// exists or that do not need one.
#[derive(Clone)]
pub(crate) struct StartOnce {
    once: Arc<Once>,
    f: Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>,
}

impl StartOnce {
    pub(crate) fn ready() -> Self {
        Self {
            once: Arc::new(Once::new()),
            f: Arc::new(Mutex::new(None)),
        }
    }

    pub(crate) fn deferred(f: impl FnOnce() + Send + 'static) -> Self {
        Self {
            once: Arc::new(Once::new()),
            f: Arc::new(Mutex::new(Some(Box::new(f)))),
        }
    }

    pub(crate) fn start(&self) {
        self.once.call_once(|| {
            let f = self.f.lock().unwrap().take();
            if let Some(f) = f {
                f();
            }
        });
    }
}

/// Reader of state, to receive state change events.
#[derive(Derivative)]
#[derivative(Debug)]
pub struct Reader<S>
where
    S: AsState,
{
    pub(crate) inner: Inner<S>,
    pub(crate) cache_r: Arc<RwLock<State<S>>>,
    #[derivative(Debug = "ignore")]
    pub(crate) get_ini: GetIni<S>,
    #[derivative(Debug = "ignore")]
    pub(crate) start: StartOnce,
}

impl<S> Deref for Reader<S>
where
    S: AsState,
{
    type Target = Inner<S>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<S> Clone for Reader<S>
where
    S: AsState,
{
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            cache_r: Default::default(),
            get_ini: self.get_ini.clone(),
            start: self.start.clone(),
        }
    }
}

impl<S> Default for Reader<S>
where
    S: AsState,
{
    fn default() -> Self {
        let inner = Inner::new(1, None);
        // A default reader has no producer, so it can never emit events.
        inner.close();
        Self {
            inner,
            cache_r: Default::default(),
            get_ini: Arc::pin(|| Box::pin(async move { State::unset() })),
            start: StartOnce::ready(),
        }
    }
}

impl<S> Reader<S>
where
    S: AsState,
{
    pub(crate) fn from(inner: Inner<S>, get_ini: GetIni<S>) -> Self {
        Self {
            inner,
            cache_r: Default::default(),
            get_ini,
            start: StartOnce::ready(),
        }
    }

    pub(crate) fn new(capacity: usize, sender: Sender<StateEvent<S>>, get_ini: GetIni<S>) -> Self {
        Self::from_parts(capacity, sender, Default::default(), get_ini)
    }

    /// Build a reader from an already constructed channel, preserving the
    /// upstream pass checks (doors / barriers).
    pub(crate) fn from_parts(
        capacity: usize,
        sender: Sender<StateEvent<S>>,
        pass_checks: Arc<Vec<Arc<dyn AsPassCheck + Send + Sync>>>,
        get_ini: GetIni<S>,
    ) -> Self {
        Self {
            inner: Inner {
                capacity,
                sender,
                pass_checks,
                liveness: Liveness::new(Vec::new()),
            },
            cache_r: Default::default(),
            get_ini,
            start: StartOnce::ready(),
        }
    }

    /// Liveness shared with this reader's bridge task.
    pub(crate) fn liveness(&self) -> Arc<Liveness> {
        self.inner.liveness.clone()
    }

    /// Mark this reader closed as soon as any upstream is closed.
    pub(crate) fn set_upstreams(&mut self, upstreams: Vec<Arc<Liveness>>) {
        self.inner.liveness = Liveness::new(upstreams);
    }

    /// Mark this reader closed only when every upstream is closed.
    pub(crate) fn set_upstreams_all(&mut self, upstreams: Vec<Arc<Liveness>>) {
        self.inner.liveness = Liveness::all(upstreams);
    }

    /// Take a handle to this reader's start hook (shared with its clones).
    pub(crate) fn start_handle(&self) -> StartOnce {
        self.start.clone()
    }

    /// Replace this reader's start hook with a lazily spawned bridge.
    ///
    /// The closure receives the liveness handle it must close when the bridge
    /// task ends.
    pub(crate) fn defer_start<F>(&mut self, f: F)
    where
        F: FnOnce(Arc<Liveness>) + Send + 'static,
    {
        let liveness = self.inner.liveness.clone();
        self.start = StartOnce::deferred(move || f(liveness));
    }

    /// Share another reader's start hook and liveness, used when a single
    /// bridge task feeds several output readers.
    pub(crate) fn adopt_pipeline(&mut self, start: StartOnce, liveness: Arc<Liveness>) {
        self.start = start;
        self.inner.liveness = liveness;
    }

    /// Weak channel sender and start hook of this reader, for bridging it
    /// without keeping the producer alive.
    pub(crate) fn producer(&self) -> (WeakSender<StateEvent<S>>, StartOnce) {
        (self.inner.sender.downgrade(), self.start.clone())
    }

    /// Subscribe to this reader's events, starting its bridge task if needed.
    ///
    /// The subscription is created before the task is started so the task
    /// always has at least one receiver and does not exit on a send error.
    pub(crate) fn subscribe(&self) -> Receiver<StateEvent<S>> {
        let rx = self.inner.sender.subscribe();
        self.start.start();
        rx
    }

    /// Get initial value of a reader
    pub async fn init_value(&self) -> S {
        self.get_ini.as_ref()().await.value
    }
}

impl<S> Reader<S>
where
    S: AsState,
{
    /// Check whether the producer feeding this reader has terminated.
    ///
    /// A reader can no longer emit events once its source handle was dropped
    /// or its bridge task exited. Derived readers propagate closure from their
    /// upstream; single-input bridges close as soon as that input closes, while
    /// aggregating bridges close only once every input is closed. This does not
    /// consume or start the reader.
    pub fn is_closed(&self) -> bool {
        self.inner.liveness.is_closed()
    }

    /// Convert data type of state reader.
    /// # Arguments
    /// # Returns
    /// Reader of new data type.
    pub fn derive<T>(&self) -> Reader<T>
    where
        T: AsState + From<S> + Send,
    {
        self.derive_by(T::from)
    }

    /// Convert data type of state reader, with an closure.
    ///
    /// The conversion task starts lazily when the returned reader is first
    /// consumed (added to a state machine, derived from, or merged). Events
    /// emitted before that are not replayed; the initial value is computed
    /// from the current upstream state instead.
    /// # Arguments
    /// * `f` - an closure, which takes the old state value as parameter, and return the new state value.
    /// # Returns
    /// Reader of new data type.
    pub fn derive_by<T, F>(&self, f: F) -> Reader<T>
    where
        T: AsState,
        F: Fn(S) -> T + Send + Sync + 'static,
    {
        self.derive_by_async(move |s| std::future::ready(f(s)))
    }

    /// Convert data type of state reader, with an async closure.
    ///
    /// The conversion task starts lazily when the returned reader is first
    /// consumed (added to a state machine, derived from, or merged). Events
    /// emitted before that are not replayed; the initial value is computed
    /// from the current upstream state instead.
    /// # Arguments
    /// * `f` - an async closure, which takes the old state value as parameter, and return the new state value.
    /// # Returns
    /// Reader of new data type.
    pub fn derive_by_async<T, F, Fut>(&self, f: F) -> Reader<T>
    where
        T: AsState,
        F: Fn(S) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = T> + Send,
    {
        let (tx, _) = channel(self.inner.capacity);
        let tx_c = tx.clone();
        let parent_sender = self.inner.sender.clone();
        let parent_start = self.start.clone();
        let arc_f = Arc::new(f);
        let arc_f_c = arc_f.clone();
        let get_ini_s = self.get_ini.clone();
        let get_ini_t: GetIni<T> = Arc::pin(move || {
            let get_ini_sc = get_ini_s.clone();
            let arc_f_cc = arc_f_c.clone();
            Box::pin(async move {
                let state = get_ini_sc.as_ref()().await;
                let value = arc_f_cc.as_ref()(state.value).await;
                State {
                    value,
                    timestamp: state.timestamp,
                }
            })
        });
        let mut reader = Reader::from_parts(
            self.inner.capacity,
            tx,
            self.inner.pass_checks.clone(),
            get_ini_t,
        );
        // Closure propagates through derive chains.
        reader.set_upstreams(vec![self.inner.liveness.clone()]);
        // The conversion task is only spawned once a consumer subscribes, so
        // deriving a reader no longer starts a background task by itself.
        reader.defer_start(move |liveness| {
            // Subscribe upstream before starting it: the parent bridge must
            // always observe a receiver, otherwise it exits on SendError.
            let mut rx_o = parent_sender.subscribe();
            parent_start.start();
            tokio::spawn(async move {
                loop {
                    match rx_o.recv().await {
                        Ok(s) => {
                            tracing::trace!("recv -- {:?}", s.state);
                            let s_new = StateEvent {
                                state: State {
                                    value: arc_f.as_ref()(s.state.value).await,
                                    timestamp: s.state.timestamp,
                                },
                                is_touch: s.is_touch,
                                close_handle: s.close_handle,
                            };
                            if tx_c.send(s_new).is_err() {
                                break;
                            }
                        }
                        Err(RecvError::Closed) => break,
                        Err(RecvError::Lagged(n)) => {
                            tracing::warn!("Lagged, skipped {n} messages.")
                        }
                    }
                }
                liveness.close();
            });
        });
        reader
    }
}

/// Influx of a group of readers.
///
/// The bridge task starts when the returned reader is first consumed. Events
/// emitted before that are not replayed.
pub fn influx_group<T>(readers: Vec<Reader<T>>, capacity: usize) -> Reader<T>
where
    T: AsState,
{
    let (tx, _) = channel(capacity);
    let tx_c = tx.clone();
    let pass_checks: Vec<_> = itertools::concat(readers.iter().map(|item| {
        item.inner
            .pass_checks
            .as_ref()
            .iter()
            .map(|v| v.clone())
            .collect::<Vec<_>>()
    }));
    let upstreams: Vec<_> = readers.iter().map(|item| item.liveness()).collect();
    let producers: Vec<_> = readers.iter().map(|item| item.producer()).collect();
    let mut reader = Reader::from_parts(
        capacity,
        tx,
        Arc::new(pass_checks),
        Arc::pin(|| Box::pin(async move { State::unset() })),
    );
    reader.set_upstreams_all(upstreams);
    reader.defer_start(move |liveness| {
        if liveness.is_closed() {
            return;
        }
        let mut senders = Vec::with_capacity(producers.len());
        for (weak, _) in producers.iter() {
            match weak.upgrade() {
                Some(sender) => senders.push(sender),
                None => {
                    liveness.close();
                    return;
                }
            }
        }
        let mut stream_map: StreamMap<usize, _> = StreamMap::new();
        for (i, sender) in senders.iter().enumerate() {
            stream_map.insert(i, BroadcastStream::new(sender.subscribe()));
        }
        for (_, start) in producers.iter() {
            start.start();
        }
        tokio::spawn(async move {
            while let Some((_, Ok(s))) = stream_map.next().await {
                if tx_c.send(s).is_err() {
                    break;
                }
            }
            liveness.close();
        });
    });
    reader
}

influx_reader!(2);
influx_reader!(3);
influx_reader!(4);
influx_reader!(5);
influx_reader!(6);
influx_reader!(7);
influx_reader!(8);
influx_reader!(9);
influx_reader!(10);
