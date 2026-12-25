use crate::{
    AsState, StateTag,
    barrier::{AsPassCheck, wait_open},
    inner::Liveness,
    reader::Reader,
    source::Source,
    state::{State, StateCache, StateEvent, load_state},
};
use chrono::{DateTime, Utc};
use downcast_rs::{Downcast, impl_downcast};
use std::{
    fmt::Debug,
    ops::Deref,
    sync::{Arc, OnceLock, Weak},
};
use thiserror::Error;
use tokio::sync::broadcast::{Sender, channel};
use tokio::{
    select,
    sync::broadcast::{
        Receiver,
        error::{RecvError, SendError},
    },
};
use tokio_util::sync::CancellationToken;

pub(crate) struct DebugStateH {
    pub state: String,
    pub timestamp: DateTime<Utc>,
}

pub trait AsHandle: Debug + Downcast + Send + Sync {
    fn debug_state(&self) -> DebugStateH;
}

impl_downcast!(AsHandle);

#[derive(Clone, Debug)]
pub(crate) struct ArcHandle<T>(pub Arc<Handle<T>>)
where
    T: Clone + Debug + StateTag,
    T::Value: AsState;

impl<T> Deref for ArcHandle<T>
where
    T: Clone + Debug + StateTag,
    T::Value: AsState,
{
    type Target = Handle<T>;

    fn deref(&self) -> &Self::Target {
        self.0.as_ref()
    }
}

impl<T> ArcHandle<T>
where
    T: Clone + Debug + StateTag,
    T::Value: AsState,
{
    /// Weak handle used by deferred bridges, so they do not keep a dropped
    /// source alive past the end of its state machine.
    pub(crate) fn downgrade(&self) -> Weak<Handle<T>> {
        Arc::downgrade(&self.0)
    }

    pub(crate) fn upgrade(weak: &Weak<Handle<T>>) -> Option<Self> {
        weak.upgrade().map(Self)
    }
}

impl<T> AsHandle for ArcHandle<T>
where
    T: 'static + Clone + Debug + StateTag + Send + Sync,
    T::Value: AsState,
{
    fn debug_state(&self) -> DebugStateH {
        let state = self.state();
        DebugStateH {
            state: format!("{:?}", state.value),
            timestamp: state.timestamp,
        }
    }
}

#[derive(Debug)]
enum HandleI<S>
where
    S: AsState,
{
    Source(Source<S>),
    Reader(Reader<S>),
}

#[derive(Debug)]
pub(crate) struct Handle<T>
where
    T: Clone + Debug + StateTag,
    T::Value: AsState,
{
    sm_id: String,
    tag: T,
    inner: HandleI<T::Value>,
    cancel_token: CancellationToken,
    fanout_tx: OnceLock<Sender<(State<T::Value>, State<T::Value>)>>,
    /// Closed when this handle is dropped; used as an upstream signal by
    /// bridges that consume this handle.
    lifeline: Arc<Liveness>,
}

impl<T> Drop for Handle<T>
where
    T: Clone + Debug + StateTag,
    T::Value: AsState,
{
    fn drop(&mut self) {
        self.cancel_token.cancel();
        self.lifeline.close();
        // A source handle is the only producer for its channel; readers hold
        // sender clones, so the channel itself never closes. Mark it closed so
        // `Reader::is_closed` can report it.
        if let HandleI::Source(ref source) = self.inner {
            source.inner.close();
        }
    }
}

impl<T> Handle<T>
where
    T: Clone + Debug + StateTag,
    T::Value: AsState,
{
    fn recver(&self) -> Receiver<StateEvent<T::Value>> {
        match self.inner {
            HandleI::Source(ref source) => source.sender.subscribe(),
            HandleI::Reader(ref reader) => reader.subscribe(),
        }
    }

    fn pass_checks(&self) -> Arc<Vec<Arc<dyn AsPassCheck + Send + Sync>>> {
        match self.inner {
            HandleI::Source(ref source) => source.pass_checks.clone(),
            HandleI::Reader(ref reader) => reader.pass_checks.clone(),
        }
    }

    /// Current state cache of the handle. For sources this is the
    /// authoritative write cache, so reads observe updates immediately; for
    /// readers it is the cache maintained by the reader's init loop.
    pub fn cache_r(&self) -> StateCache<T::Value> {
        match self.inner {
            HandleI::Source(ref source) => source.cache_w.clone(),
            HandleI::Reader(ref reader) => reader.cache_r.clone(),
        }
    }

    async fn inner_change(
        &self,
        f: impl FnOnce(T::Value) -> T::Value,
        is_touch: bool,
        wait_arrival: bool,
        to_cmp: Option<T::Value>,
    ) -> Result<(), StateChangeError<T::Value>> {
        match self.inner {
            HandleI::Source(ref source) => {
                let sm_id = &self.sm_id;
                let tag = &self.tag;
                for check in source.pass_checks.iter() {
                    if !check.is_open() {
                        if T::RECORD {
                            tracing::debug!("{sm_id} | {tag:?} | wait pass_check -- {check:?}");
                        }
                        wait_open(check.as_ref()).await;
                    }
                }
                let res = {
                    let _write = source.lock_writes();
                    let old_state = load_state(&source.cache_w);
                    let v_old = old_state.value.clone();
                    let v = f(v_old.clone());
                    if let Some(v_cmp) = to_cmp
                        && v_cmp != v_old
                    {
                        return Err(StateChangeError::CompareFailure(
                            v_cmp.clone(),
                            v.clone(),
                            v_old.clone(),
                        ));
                    }
                    if is_touch || v_old != v {
                        let state = State {
                            value: v,
                            timestamp: Utc::now(),
                        };
                        let (event, wait_rx) = if wait_arrival {
                            let (token, rx) = crate::state::WaitToken::channel();
                            (
                                StateEvent {
                                    state: state.clone(),
                                    is_touch,
                                    wait: Some(token),
                                },
                                Some(rx),
                            )
                        } else {
                            (
                                StateEvent {
                                    state: state.clone(),
                                    is_touch,
                                    wait: None,
                                },
                                None,
                            )
                        };
                        source.cache_w.store(Arc::new(state.clone()));
                        match source.sender.send(event) {
                            Ok(recver_count) => {
                                if T::RECORD {
                                    tracing::debug!(
                                        "{sm_id} | {tag:?} | send | {recver_count} -- {state:?}"
                                    );
                                }
                                (state, wait_rx)
                            }
                            Err(e) => {
                                source.cache_w.store(Arc::new(old_state));
                                return Err(e.into());
                            }
                        }
                    } else {
                        return Ok(());
                    }
                };
                if let (state, Some(mut rx)) = res {
                    _ = rx.recv().await;
                    if T::RECORD {
                        tracing::debug!("{sm_id} | {tag:?} | done -- {state:?}");
                    }
                } else {
                    tokio::task::yield_now().await;
                }
            }
            HandleI::Reader(_) => return Err(StateChangeError::StateReadOnly),
        }
        Ok(())
    }
}

impl<T> Handle<T>
where
    T: Clone + Debug + StateTag,
    T::Value: AsState,
{
    pub fn is_source(&self) -> bool {
        match self.inner {
            HandleI::Source(_) => true,
            HandleI::Reader(_) => false,
        }
    }

    pub fn capacity(&self) -> usize {
        match self.inner {
            HandleI::Source(ref source) => source.capacity,
            HandleI::Reader(ref reader) => reader.capacity,
        }
    }

    pub fn from_source(sm_id: String, tag: T, source: Source<T::Value>) -> Self {
        Self {
            sm_id,
            tag,
            inner: HandleI::Source(source),
            cancel_token: Default::default(),
            fanout_tx: OnceLock::new(),
            lifeline: Liveness::new(Vec::new()),
        }
    }

    pub fn from_reader(sm_id: String, tag: T, reader: Reader<T::Value>) -> Self {
        Self {
            sm_id,
            tag,
            inner: HandleI::Reader(reader),
            cancel_token: Default::default(),
            fanout_tx: OnceLock::new(),
            lifeline: Liveness::new(Vec::new()),
        }
    }

    /// Liveness of this handle itself; closed when the handle is dropped.
    pub(crate) fn lifeline(&self) -> Arc<Liveness> {
        self.lifeline.clone()
    }

    pub fn reader(&self) -> Reader<T::Value> {
        match self.inner {
            HandleI::Source(ref source) => source.reader(),
            HandleI::Reader(ref reader) => reader.clone(),
        }
    }

    pub fn close(&self) {
        self.cancel_token.cancel();
    }

    pub fn value(&self) -> T::Value {
        self.state().value
    }

    pub fn state(&self) -> State<T::Value> {
        load_state(&self.cache_r())
    }

    pub async fn touch(&self) -> Result<(), StateChangeError<T::Value>> {
        self.inner_change(|s| s.clone(), true, false, None).await
    }

    pub async fn wait_touch(&self) -> Result<(), StateChangeError<T::Value>> {
        self.inner_change(|s| s.clone(), true, true, None).await
    }

    pub async fn force(&self, s: T::Value) -> Result<(), StateChangeError<T::Value>> {
        self.inner_change(|_| s, true, false, None).await
    }

    pub async fn wait_force(&self, s: T::Value) -> Result<(), StateChangeError<T::Value>> {
        self.inner_change(|_| s, true, true, None).await
    }

    pub async fn alter(&self, s: T::Value) -> Result<(), StateChangeError<T::Value>> {
        self.inner_change(|_| s, false, false, None).await
    }

    pub async fn cmp_alter(
        &self,
        s: T::Value,
        s_cmp: T::Value,
    ) -> Result<(), StateChangeError<T::Value>> {
        self.inner_change(|_| s, false, false, Some(s_cmp)).await
    }

    pub async fn wait_alter(&self, s: T::Value) -> Result<(), StateChangeError<T::Value>> {
        self.inner_change(|_| s, false, true, None).await
    }

    pub async fn wait_cmp_alter(
        &self,
        s: T::Value,
        s_cmp: T::Value,
    ) -> Result<(), StateChangeError<T::Value>> {
        self.inner_change(|_| s, false, true, Some(s_cmp)).await
    }

    pub async fn amend(
        &self,
        f: impl FnOnce(T::Value) -> T::Value,
    ) -> Result<(), StateChangeError<T::Value>> {
        self.inner_change(f, false, false, None).await
    }

    pub async fn cmp_amend(
        &self,
        f: impl FnOnce(T::Value) -> T::Value,
        s_cmp: T::Value,
    ) -> Result<(), StateChangeError<T::Value>> {
        self.inner_change(f, false, false, Some(s_cmp)).await
    }

    pub async fn wait_amend(
        &self,
        f: impl FnOnce(T::Value) -> T::Value,
    ) -> Result<(), StateChangeError<T::Value>> {
        self.inner_change(f, false, true, None).await
    }

    pub async fn wait_cmp_amend(
        &self,
        f: impl FnOnce(T::Value) -> T::Value,
        s_cmp: T::Value,
    ) -> Result<(), StateChangeError<T::Value>> {
        self.inner_change(f, false, true, Some(s_cmp)).await
    }

    pub fn fanout(
        &self,
    ) -> (
        Receiver<(State<T::Value>, State<T::Value>)>,
        CancellationToken,
    ) {
        let rx = self
            .fanout_tx
            .get()
            .expect("The field 'fanout_tx' should have been set.")
            .subscribe();
        let token = self.cancel_token.child_token();
        (rx, token)
    }
}

impl<T> Handle<T>
where
    T: 'static + Clone + Debug + StateTag + Send,
    T::Value: AsState,
{
    pub async fn init(&self) {
        let (fanout_tx, mut fanout_rx) = channel(self.capacity());
        self.fanout_tx
            .set(fanout_tx.clone())
            .expect("The 'init' method can only be called once.");
        let cache_r = self.cache_r();
        // Subscribe (and start a lazy reader) before reading the initial value
        // so events produced from now on are queued instead of lost.
        let mut recver = self.recver();
        if let HandleI::Reader(ref reader) = self.inner {
            cache_r.store(Arc::new(reader.get_ini.as_ref()().await));
        }
        let sm_id = self.sm_id.clone();
        let tag = self.tag.clone();
        let cancel_token = self.cancel_token.clone();
        let pass_checks = self.pass_checks();
        let is_source = self.is_source();
        // For sources, `cache_r` is the authoritative write cache that
        // `inner_change` already updated before sending; the init loop only
        // tracks the last state it forwarded for fanout's `old` value.
        let mut last_source_state = State::<T::Value>::default();
        tokio::spawn(async move {
            tracing::info!("{sm_id} | {tag:?} | init -- start");
            loop {
                select! {
                    biased;
                    _ = cancel_token.cancelled() => break,
                    r = fanout_rx.recv() => {
                        if r.is_err() {
                            break;
                        }
                    },
                    r = recver.recv() => {
                        match r {
                            Ok(event) => {
                                let s_new = event.state.clone();
                                let s_old = if is_source {
                                    last_source_state.clone()
                                } else {
                                    load_state(&cache_r)
                                };
                                // The initial value was read from the latest
                                // upstream state; queued events older than it
                                // must not overwrite it and cause a rollback.
                                if !is_source && s_new.timestamp < s_old.timestamp {
                                    tracing::trace!(
                                        "{sm_id} | {tag:?} | skip stale -- {s_new:?}"
                                    );
                                } else if event.is_touch || s_new.value != s_old.value {
                                    for check in pass_checks.iter() {
                                        if !check.is_open() {
                                            if T::RECORD {
                                                tracing::debug!("{sm_id} | {tag:?} | wait pass_check -- {check:?}");
                                            }
                                            wait_open(check.as_ref()).await;
                                        }
                                    }
                                    if !is_source && T::RECORD {
                                        tracing::debug!("{sm_id} | {tag:?} | recv -- {s_new:?}");
                                    }
                                    if is_source {
                                        last_source_state = s_new.clone();
                                    } else {
                                        cache_r.store(Arc::new(s_new.clone()));
                                    }
                                    if fanout_tx.send((s_new, s_old)).is_err() {
                                        break;
                                    }
                                }
                            }
                            Err(e) => match e {
                                RecvError::Closed => break,
                                RecvError::Lagged(n) => {
                                    tracing::warn!("{sm_id} | {tag:?} | Lagged, skipped {n} messages.")
                                },
                            },
                        }
                    }
                }
            }
            tracing::info!("{sm_id} | {tag:?} | init -- close");
        });
    }
}

#[derive(Debug, Error)]
pub enum StateChangeError<S>
where
    S: Debug + Default + PartialEq,
{
    #[error("This state is read only.")]
    StateReadOnly,
    #[error("Compare failure, change from {_0:?} to {_1:?}, but current value is {_2:?}")]
    CompareFailure(S, S, S),
    #[error(transparent)]
    SendError(#[from] SendError<StateEvent<S>>),
    #[error(transparent)]
    RecvError(#[from] RecvError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        StateTag,
        reader::{GetIni, Reader},
    };
    use chrono::{DateTime, Utc};
    use std::sync::Arc;
    use tokio::sync::{Mutex, oneshot};

    #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
    struct TestTag;

    impl StateTag for TestTag {
        type Value = String;
        const HIDDEN: bool = false;
        const RECORD: bool = false;
    }

    /// init() reads the latest upstream state as its initial value; events
    /// queued while get_ini was awaiting can be older than that state and must
    /// not roll the cache back.
    #[tokio::test]
    async fn init_skips_stale_queued_events() {
        let (tx, _rx) = tokio::sync::broadcast::channel::<StateEvent<String>>(10);
        let tx_send = tx.clone();

        let old_ts = DateTime::<Utc>::from_timestamp(1_000, 0).unwrap();
        let latest_ts = DateTime::<Utc>::from_timestamp(2_000, 0).unwrap();
        let new_ts = DateTime::<Utc>::from_timestamp(3_000, 0).unwrap();

        let (entered_tx, entered_rx) = oneshot::channel::<()>();
        let (gate_tx, gate_rx) = oneshot::channel::<()>();
        let gate = Arc::new(Mutex::new(Some(gate_rx)));
        let entered = Arc::new(Mutex::new(Some(entered_tx)));
        let get_ini: GetIni<String> = Arc::pin(move || {
            let gate = gate.clone();
            let entered = entered.clone();
            Box::pin(async move {
                if let Some(tx) = entered.lock().await.take() {
                    let _ = tx.send(());
                }
                if let Some(rx) = gate.lock().await.take() {
                    let _ = rx.await;
                }
                State {
                    value: "latest".to_string(),
                    timestamp: latest_ts,
                }
            })
        });
        let reader: Reader<String> = Reader::from_parts(10, tx, Default::default(), get_ini);
        let handle = Arc::new(Handle::from_reader("test".into(), TestTag, reader));
        let cache = handle.cache_r();

        let h = handle.clone();
        let init_task = tokio::spawn(async move { h.init().await });
        // Wait until init() has subscribed and is blocked inside get_ini.
        entered_rx.await.unwrap();

        tx_send
            .send(StateEvent {
                state: State {
                    value: "old".to_string(),
                    timestamp: old_ts,
                },
                is_touch: false,
                wait: None,
            })
            .unwrap();
        gate_tx.send(()).unwrap();
        init_task.await.unwrap();

        assert_eq!("latest", crate::state::load_state(&cache).value);
        assert_eq!(latest_ts, crate::state::load_state(&cache).timestamp);

        // Let the init loop drain the queued stale event.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!("latest", crate::state::load_state(&cache).value);
        assert_eq!(latest_ts, crate::state::load_state(&cache).timestamp);

        // A newer event is still applied.
        tx_send
            .send(StateEvent {
                state: State {
                    value: "new".to_string(),
                    timestamp: new_ts,
                },
                is_touch: false,
                wait: None,
            })
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!("new", crate::state::load_state(&cache).value);
        assert_eq!(new_ts, crate::state::load_state(&cache).timestamp);
    }
}
