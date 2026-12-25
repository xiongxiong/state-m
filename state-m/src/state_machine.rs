use crate::{
    AsKey, AsState, DebugState, KeyIsTag, State, StateEvent, StateTag,
    barrier::AsPassCheck,
    handle::{ArcHandle, AsHandle, Handle, StateChangeError as HandleStateChangeError},
    reader::{Reader, send_weak},
    source::Source,
};
use async_trait::async_trait;
use itertools::Itertools;
use state_m_macro::*;
use std::{
    any::type_name,
    collections::HashMap,
    fmt::{self, Debug},
    pin::Pin,
    sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard},
};
use thiserror::Error;
use tokio_stream::{StreamExt, StreamMap, wrappers::BroadcastStream};
use tokio_util::sync::CancellationToken;

/// Expand a family macro for every supported arity (2..=10).
macro_rules! for_arity {
    ($m:ident) => {
        $m!(2);
        $m!(3);
        $m!(4);
        $m!(5);
        $m!(6);
        $m!(7);
        $m!(8);
        $m!(9);
        $m!(10);
    };
}

/// The id of state machine.
type Id = String;
/// If hide handle's debug_state or not
type Hidden = bool;
/// The label of handle.
type Label = String;
/// State change stream of a single handle.
type Fanout<S> = BroadcastStream<(State<S>, State<S>)>;
/// Tags of one tag type plus their handles.
type GroupItems<T> = (Vec<T>, Vec<ArcHandle<T>>);
/// One registered handle plus its display metadata.
type HandleEntry = (Label, Hidden, Box<dyn AsHandle>);
type HandleMap<K> = HashMap<K, HandleEntry>;

/// Build a merged event stream from a group's handles.
fn group_streams<T>(tags: &[T], handles: &[ArcHandle<T>]) -> StreamMap<T, Fanout<T::Value>>
where
    T: 'static + Clone + Debug + Eq + std::hash::Hash + StateTag + Send + Sync + Unpin,
    T::Value: AsState,
{
    let mut stream_map: StreamMap<T, Fanout<T::Value>> = StreamMap::new();
    for (t, h) in tags.iter().zip(handles.iter()) {
        stream_map.insert((*t).clone(), BroadcastStream::new(h.fanout().0));
    }
    stream_map
}

/// StateMachine: data structure to store handles.
/// * `K` - the `Tag` type to distinguish different handles.
#[derive(Clone)]
pub struct StateMachine<K>(Id, Arc<RwLock<HandleMap<K>>>)
where
    K: AsKey;

impl<K> StateMachine<K>
where
    K: AsKey,
{
    fn map_read(&self) -> RwLockReadGuard<'_, HandleMap<K>> {
        self.1
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn map_write(&self) -> RwLockWriteGuard<'_, HandleMap<K>> {
        self.1
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

impl<K> Debug for StateMachine<K>
where
    K: AsKey,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} | keys - {}", self.0, self.map_read().len())
    }
}

impl<K> Default for StateMachine<K>
where
    K: AsKey,
{
    fn default() -> Self {
        Self(Default::default(), Default::default())
    }
}

impl<K> StateMachine<K>
where
    K: 'static + AsKey,
{
    /// Look up a handle by a borrowed tag. Only the map key is cloned; the
    /// tag itself is left with the caller.
    fn get_handle<T>(&self, tag: &T) -> Result<ArcHandle<T>, GetHandleError<K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        let k: K = tag.clone().into();
        let map = self.map_read();
        match map.get(&k) {
            Some(v) => match v.2.downcast_ref::<ArcHandle<T>>() {
                Some(h) => Ok(h.clone()),
                None => Err(GetHandleError::TypeNotMatch(self.id(), k)),
            },
            None => Err(GetHandleError::HandleNotExist(self.id(), k)),
        }
    }
}

impl<K> StateMachine<K>
where
    K: 'static + AsKey,
{
    /// Create a state machine.
    /// * `id` - used to distinguish between different log messages.
    pub fn new(id: &str) -> Self {
        Self(id.into(), Default::default())
    }

    /// Get id of state machine.
    pub fn id(&self) -> String {
        self.0.clone()
    }

    /// Structured debug state of state machine.
    pub fn debug_state(&self) -> Vec<DebugState> {
        let mut states: Vec<DebugState> = Vec::new();
        let map = self.map_read();
        for (_, (label, hidden, handle)) in map.iter().sorted_by_key(|(k, _)| *k) {
            let state_h = handle.debug_state();
            if !hidden {
                states.push(DebugState {
                    label: label.clone(),
                    state: state_h.state,
                    timestamp: state_h.timestamp,
                });
            }
        }
        states
    }

    /// Judge if a Tag for state machine is a Source or Reader.
    /// * `tag` - the `Tag` of the source.
    pub fn is_source<T>(&self, tag: T) -> Result<bool, GetHandleError<K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.get_handle(&tag).map(|v| v.is_source())
    }

    /// Remove state source from state machine.
    pub fn del_handle<T>(&self, tag: &T) -> Result<bool, GetHandleError<K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        let k: K = tag.clone().into();
        let removed = self.map_write().remove(&k);
        match removed {
            Some(v) => match v.2.downcast_ref::<ArcHandle<T>>() {
                Some(h) => {
                    h.close();
                    Ok(true)
                }
                None => Err(GetHandleError::TypeNotMatch(self.id(), k)),
            },
            None => Ok(false),
        }
    }

    /// If state source of tag exists in state machine.
    pub fn has_handle<T>(&self, tag: &T) -> bool
    where
        T: Clone + Into<K>,
    {
        self.map_read().contains_key(&tag.clone().into())
    }

    /// Count handles of tag type T.
    pub fn count_handles<T>(&self) -> usize
    where
        K: KeyIsTag<T>,
        T: Clone + TryFrom<K>,
        <T as TryFrom<K>>::Error: Debug,
    {
        self.map_read()
            .keys()
            .filter(|k| KeyIsTag::<T>::predicate(*k))
            .count()
    }

    /// Get reader of tag.
    pub fn reader<T>(&self, tag: T) -> Result<Reader<T::Value>, GetHandleError<K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.reader())
    }

    pub fn keys(&self) -> Vec<K> {
        self.map_read().keys().cloned().sorted().collect()
    }

    /// List all tags.
    pub fn tags<T>(&self) -> Vec<T>
    where
        K: KeyIsTag<T>,
        T: Into<K> + Ord + TryFrom<K, Error = &'static str>,
    {
        self.map_read()
            .keys()
            .filter(|k| KeyIsTag::<T>::predicate(*k))
            .filter_map(|k| {
                let tag = T::try_from(k.clone()).ok();
                debug_assert!(tag.is_some(), "KeyIsTag predicate disagreed with TryFrom");
                tag
            })
            .sorted()
            .collect()
    }

    /// Get value of tag.
    pub fn value<T>(&self, tag: T) -> Result<T::Value, GetHandleError<K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.value())
    }

    /// Get state of tag.
    pub fn state<T>(&self, tag: T) -> Result<State<T::Value>, GetHandleError<K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.state())
    }

    /// Add source to state machine.
    pub async fn add_source<T>(
        &self,
        tag: T,
        capacity: usize,
        pass_checks: Option<Vec<Arc<dyn AsPassCheck + Send + Sync>>>,
    ) -> Result<(), AddHandleError<K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        if capacity == 0 {
            return Err(AddHandleError::InvalidCapacity(
                self.id(),
                tag.into(),
                capacity,
            ));
        }
        let k: K = tag.clone().into();
        if self.map_read().contains_key(&k) {
            return Err(AddHandleError::AlreadyExist(self.id(), k));
        }
        let label = format!("{tag:?}");
        let h = ArcHandle(Arc::new(Handle::from_source(
            self.id(),
            tag,
            Source::<T::Value>::new(capacity, pass_checks),
        )));
        h.init().await;
        let mut map = self.map_write();
        // Re-check under the write lock: a concurrent add may have won the
        // race while `init` was running. Never overwrite a live handle.
        if map.contains_key(&k) {
            return Err(AddHandleError::AlreadyExist(self.id(), k));
        }
        map.insert(k, (label, T::HIDDEN, Box::new(h)));
        Ok(())
    }

    /// Add reader to state machine.
    pub async fn add_reader<T>(
        &self,
        tag: T,
        reader: Reader<T::Value>,
    ) -> Result<(), AddHandleError<K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        let k: K = tag.clone().into();
        if self.map_read().contains_key(&k) {
            return Err(AddHandleError::AlreadyExist(self.id(), k));
        }
        if reader.is_closed() {
            return Err(AddHandleError::ChannelClosed(self.id(), k));
        }
        let label = format!("{tag:?}");
        let h = ArcHandle(Arc::new(Handle::from_reader(self.id(), tag, reader)));
        h.init().await;
        let mut map = self.map_write();
        if map.contains_key(&k) {
            return Err(AddHandleError::AlreadyExist(self.id(), k));
        }
        map.insert(k, (label, T::HIDDEN, Box::new(h)));
        Ok(())
    }

    /// Touch a tag, trigger an state event using the value same as before.
    pub async fn touch<T>(&self, tag: T) -> Result<(), StateChangeError<T, K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.touch().await?)
    }

    /// Touch a tag, trigger an state event using the value which is same as before, and wait until the event is delivered to all currently subscribed readers.
    pub async fn wait_touch<T>(&self, tag: T) -> Result<(), StateChangeError<T, K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.wait_touch().await?)
    }

    /// Change a tag forcefully, ignore whether the value has changed.
    pub async fn force<T>(&self, tag: T, s: T::Value) -> Result<(), StateChangeError<T, K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.force(s).await?)
    }

    /// Change a tag forcefully, ignore whether the value has changed, and wait until the event is delivered to all currently subscribed readers.
    pub async fn wait_force<T>(&self, tag: T, s: T::Value) -> Result<(), StateChangeError<T, K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.wait_force(s).await?)
    }

    /// Alter a tag, if the value is same as before, no state event will be triggered.
    pub async fn alter<T>(&self, tag: T, s: T::Value) -> Result<(), StateChangeError<T, K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.alter(s).await?)
    }

    /// Try to change a tag, if the current value of tag is same as the value to compare, change the tag with the new value, otherwise nothing will happen.
    pub async fn cmp_alter<T>(
        &self,
        tag: T,
        s: T::Value,
        s_cmp: T::Value,
    ) -> Result<(), StateChangeError<T, K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.cmp_alter(s, s_cmp).await?)
    }

    /// Alter a tag, and wait until the event is delivered to all currently subscribed readers, if the value is same as before, no state event will be triggered.
    pub async fn wait_alter<T>(&self, tag: T, s: T::Value) -> Result<(), StateChangeError<T, K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.wait_alter(s).await?)
    }

    /// Try to change a tag, if the current value of tag is same as the value to compare, change the tag with the new value, and wait until the event is delivered to all currently subscribed readers, otherwise nothing will happen.
    pub async fn wait_cmp_alter<T>(
        &self,
        tag: T,
        s: T::Value,
        s_cmp: T::Value,
    ) -> Result<(), StateChangeError<T, K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.wait_cmp_alter(s, s_cmp).await?)
    }

    /// Amend a tag, using a function which takes current value of the tag and produce new value of the tag.
    pub async fn amend<T>(
        &self,
        tag: T,
        f: impl FnOnce(T::Value) -> T::Value + Send,
    ) -> Result<(), StateChangeError<T, K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.amend(f).await?)
    }

    /// Try to amend a tag, using a function which takes current value of the tag and produce new value of the tag,
    /// if the current value of tag is same as the value to compare, change the tag with the new value.
    pub async fn cmp_amend<T>(
        &self,
        tag: T,
        f: impl FnOnce(T::Value) -> T::Value + Send,
        s_cmp: T::Value,
    ) -> Result<(), StateChangeError<T, K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.cmp_amend(f, s_cmp).await?)
    }

    /// Amend a tag, using a function which takes current value of the tag and produce new value of the tag, and wait until the event is delivered to all currently subscribed readers.
    pub async fn wait_amend<T>(
        &self,
        tag: T,
        f: impl FnOnce(T::Value) -> T::Value + Send,
    ) -> Result<(), StateChangeError<T, K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.wait_amend(f).await?)
    }

    /// Try to amend a tag, using a function which takes current value of the tag and produce new value of the tag,
    /// if the current value of tag is same as the value to compare, change the tag with the new value, and wait until the event is delivered to all currently subscribed readers.
    pub async fn wait_cmp_amend<T>(
        &self,
        tag: T,
        f: impl FnOnce(T::Value) -> T::Value + Send,
        s_cmp: T::Value,
    ) -> Result<(), StateChangeError<T, K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        Ok(self.get_handle(&tag)?.wait_cmp_amend(f, s_cmp).await?)
    }

    /// Watch a tag, and responds to it's state events.
    pub fn watch<T, F>(&self, tag: T, func: F) -> Result<CancellationToken, GetHandleError<K>>
    where
        T: 'static + Clone + Debug + Into<K> + StateTag + Send + Sync,
        T::Value: AsState,
        F: 'static
            + Fn(
                (T, StateChange<T::Value>),
            ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>
            + Send,
    {
        let id = self.id();
        let cancel_token = CancellationToken::new();
        let cancel_token_c = cancel_token.clone();
        let handle = self.get_handle(&tag)?;
        let (mut rx, token) = handle.fanout();
        tokio::spawn(async move {
            tracing::info!("{id} | watch | {tag:?} -- start");
            loop {
                tokio::select! {
                    biased;
                    _ = cancel_token_c.cancelled() => break,
                    _ = token.cancelled() => break,
                    r = rx.recv() => match r {
                        Ok((s_cur, s_old)) => {
                            if let Err(e) = func((tag.clone(), StateChange::Change(s_cur, s_old))).await {
                                tracing::error!("{id} | watch | {:?} | error -- {e:?}", tag);
                            }
                        }
                        Err(_) => break,
                    }
                }
            }
            tracing::info!("{id} | {tag:?} -- close");
        });
        Ok(cancel_token)
    }

    /// Collect all tags of type `T` together with their handles.
    /// Shared by the group-oriented operations.
    fn group_items<T>(&self) -> Result<GroupItems<T>, TagGroupUsageError<K>>
    where
        K: KeyIsTag<T>,
        T: 'static
            + Clone
            + Debug
            + Eq
            + std::hash::Hash
            + Into<K>
            + StateTag
            + Ord
            + PartialEq
            + PartialOrd
            + Send
            + Sync
            + TryFrom<K, Error = &'static str>
            + Unpin,
        T::Value: AsState,
    {
        let map = self.map_read();
        let tags = map
            .keys()
            .filter(|k| KeyIsTag::<T>::predicate(*k))
            .filter_map(|k| {
                let tag = T::try_from(k.clone()).ok();
                debug_assert!(tag.is_some(), "KeyIsTag predicate disagreed with TryFrom");
                tag
            })
            .sorted()
            .collect::<Vec<_>>();
        if tags.is_empty() {
            return Err(TagGroupUsageError::NoTagOfTyp(
                std::any::type_name::<T>().into(),
            ));
        }
        let handles: Vec<_> = tags
            .iter()
            .map(|t| {
                let k: K = t.clone().into();
                map.get(&k)
                    .and_then(|v| v.2.downcast_ref::<ArcHandle<T>>())
                    .expect("handle disappeared while holding the map read lock")
                    .clone()
            })
            .collect();
        Ok((tags, handles))
    }

    /// Watch a group of tags, and responds to their state events, all of these tags should have the same associated value type.
    pub fn watch_group<T, F>(&self, func: F) -> Result<CancellationToken, TagGroupUsageError<K>>
    where
        K: KeyIsTag<T>,
        T: 'static
            + Clone
            + Debug
            + Eq
            + std::hash::Hash
            + Into<K>
            + StateTag
            + Ord
            + PartialEq
            + PartialOrd
            + Send
            + Sync
            + TryFrom<K, Error = &'static str>
            + Unpin,
        T::Value: AsState,
        F: 'static
            + Fn(
                Vec<(T, StateChange<T::Value>)>,
            ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>
            + Send,
    {
        let (tags, handles) = self.group_items::<T>()?;
        let mut stream_map = group_streams(&tags, &handles);
        let get_all_states = move || {
            tags.iter()
                .zip(handles.iter())
                .map(|(t, h)| (t.clone(), StateChange::UnChange(h.state())))
                .collect::<Vec<_>>()
        };
        let id = self.id();
        let cancel_token = CancellationToken::new();
        let cancel_token_c = cancel_token.clone();
        tokio::spawn(async move {
            tracing::info!("{id} | watch_group | {} -- start", type_name::<T>());
            loop {
                tokio::select! {
                    biased;
                    _ = cancel_token_c.cancelled() => break,
                    r = stream_map.next() => {
                        match r {
                            Some((t, Ok((s_cur, s_old)))) => {
                                let states = get_all_states().iter().map(|(t_i, c_i)| {
                                    if *t_i == t {
                                        (t.clone(), StateChange::Change(s_cur.clone(), s_old.clone()))
                                    } else {
                                        (t_i.clone(), c_i.clone())
                                    }
                                }).collect::<Vec<_>>();
                                if let Err(e) = func(states).await {
                                    tracing::error!("{id} | watch_group | {:?} | error -- {e:?}", t);
                                }
                            }
                            _ => break
                        }
                    }
                }
            }
            tracing::info!("{id} | watch_group | {} -- close", type_name::<T>());
        });
        Ok(cancel_token)
    }

    /// Influx a group of tags to get a single reader.
    ///
    /// The bridge task starts when the returned reader is first consumed.
    /// Events emitted before that are not replayed.
    pub fn influx_grp_tags<T>(
        &self,
        capacity: usize,
    ) -> Result<Reader<T::Value>, TagGroupUsageError<K>>
    where
        K: KeyIsTag<T>,
        T: 'static
            + Clone
            + Debug
            + Eq
            + std::hash::Hash
            + Into<K>
            + StateTag
            + Ord
            + PartialEq
            + PartialOrd
            + Send
            + Sync
            + TryFrom<K, Error = &'static str>
            + Unpin,
        T::Value: AsState,
    {
        if capacity == 0 {
            return Err(TagGroupUsageError::InvalidCapacity(capacity));
        }
        let (tags, handles) = self.group_items::<T>()?;
        let upstreams = handles.iter().map(|h| h.lifeline()).collect();
        let weaks = handles.iter().map(|h| h.downgrade()).collect::<Vec<_>>();
        let id = self.id();
        let (tx, _) = tokio::sync::broadcast::channel(capacity);
        let tx_weak = tx.downgrade();
        let mut reader = Reader::new(
            capacity,
            tx,
            Arc::pin(|| Box::pin(async move { State::unset() })),
        );
        reader.set_upstreams_all(upstreams);
        reader.defer_start(move |liveness| {
            if liveness.is_closed() {
                return;
            }
            let mut handles = Vec::with_capacity(weaks.len());
            for weak in &weaks {
                match ArcHandle::upgrade(weak) {
                    Some(h) => handles.push(h),
                    None => {
                        liveness.close();
                        return;
                    }
                }
            }
            let mut stream_map = group_streams(&tags, &handles);
            tokio::spawn(async move {
                tracing::info!("{id} | influx_grp_tags -- start");
                while let Some((_, Ok((s_new, _)))) = stream_map.next().await {
                    let event = StateEvent {
                        state: s_new,
                        is_touch: false,
                        wait: None,
                    };
                    if !send_weak(&tx_weak, event) {
                        break;
                    }
                }
                liveness.close();
                tracing::info!("{id} | influx_grp_tags -- close");
            });
        });
        Ok(reader)
    }

    /// Merge readers of a group of tags into a single reader, all of these tags should have the same associated value type.
    ///
    /// The bridge task starts when the returned reader is first consumed.
    /// Events emitted before that are not replayed.
    pub fn merge_grp_tags<T, S, F>(
        &self,
        capacity: usize,
        func: F,
    ) -> Result<Reader<S>, TagGroupUsageError<K>>
    where
        K: KeyIsTag<T>,
        T: 'static
            + Clone
            + Debug
            + Eq
            + std::hash::Hash
            + Into<K>
            + StateTag
            + Ord
            + PartialEq
            + Send
            + Sync
            + TryFrom<K, Error = &'static str>
            + Unpin,
        T::Value: AsState,
        S: AsState,
        F: 'static + Fn(Vec<(T, T::Value)>) -> S + Send,
    {
        if capacity == 0 {
            return Err(TagGroupUsageError::InvalidCapacity(capacity));
        }
        let (tags, handles) = self.group_items::<T>()?;
        let upstreams = handles.iter().map(|h| h.lifeline()).collect();
        let weaks = handles.iter().map(|h| h.downgrade()).collect::<Vec<_>>();
        let caches: Vec<_> = handles.iter().map(|h| h.cache_r()).collect();
        let id = self.id();
        let (tx, _) = tokio::sync::broadcast::channel(capacity);
        let tx_weak = tx.downgrade();
        let mut reader = Reader::new(
            capacity,
            tx,
            Arc::pin(|| Box::pin(async move { State::unset() })),
        );
        reader.set_upstreams_all(upstreams);
        reader.defer_start(move |liveness| {
            if liveness.is_closed() {
                return;
            }
            let mut handles = Vec::with_capacity(weaks.len());
            for weak in &weaks {
                match ArcHandle::upgrade(weak) {
                    Some(h) => handles.push(h),
                    None => {
                        liveness.close();
                        return;
                    }
                }
            }
            let mut stream_map = group_streams(&tags, &handles);
            let get_all_states = move || {
                tags.iter()
                    .zip(caches.iter())
                    .map(|(t, c)| ((*t).clone(), c.load().value.clone()))
                    .collect::<Vec<_>>()
            };
            tokio::spawn(async move {
                tracing::info!("{id} | merge_grp_tags -- start");
                while let Some((_, Ok(_))) = stream_map.next().await {
                    let states = get_all_states();
                    let value = func(states);
                    let event = StateEvent {
                        state: State {
                            value,
                            timestamp: chrono::Utc::now(),
                        },
                        is_touch: false,
                        wait: None,
                    };
                    if !send_weak(&tx_weak, event) {
                        break;
                    }
                }
                liveness.close();
                tracing::info!("{id} | merge_grp_tags -- close");
            });
        });
        Ok(reader)
    }

    for_arity!(watch_sm);

    for_arity!(merge_tags_sm);

    for_arity!(split_tag_sm);

    for_arity!(watch_group_sm);

    for_arity!(merge_grp_tags_sm);
}

/// State change result.
#[derive(Clone, Debug)]
pub enum StateChange<T>
where
    T: AsState,
{
    /// State changed.
    /// * `0` - cur state.
    /// * `1` - old state.
    Change(State<T>, State<T>),
    /// State unchange.
    /// * `0` - cur state.
    UnChange(State<T>),
}

impl<T> StateChange<T>
where
    T: AsState,
{
    pub fn cur(&self) -> State<T> {
        match self {
            StateChange::Change(v, _) => v.clone(),
            StateChange::UnChange(v) => v.clone(),
        }
    }

    pub fn old(&self) -> State<T> {
        match self {
            StateChange::Change(_, v) => v.clone(),
            StateChange::UnChange(v) => v.clone(),
        }
    }

    pub fn is_change(&self) -> bool {
        match self {
            StateChange::Change(_, _) => true,
            StateChange::UnChange(_) => false,
        }
    }
}

pub trait HasStateMachine {
    type K: AsKey;

    fn state_machine(&self) -> &StateMachine<Self::K>;
}

/// Blanket extension trait providing state machine operations.
///
/// The `wait_*` methods complete once the change has been delivered to every
/// reader currently subscribed to the source, including lazy chains. They do
/// not wait for `watch` callbacks. A wait future may be dropped at any time:
/// if the change already committed it stays applied, and a cancelled wait
/// never rolls it back. Wrap `wait_*` with `tokio::time::timeout` or
/// `tokio::select!` when a bound or cancellation is required.
#[async_trait]
pub trait UseStateMachine: 'static + HasStateMachine + Sync {
    /// Judge if a Tag for state machine is a Source or Reader.
    /// * `tag` - the `Tag` of the source.
    fn is_source<T>(&self, tag: T) -> Result<bool, GetHandleError<Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().is_source(tag)
    }

    /// Add state source into state machine.
    /// * `tag` - the `Tag` of the source.
    /// * `capacity` - the capacity of broadcast channel.
    /// * `pass_checks` - check conditions to continue to recieve state change events.
    async fn add_source<T>(
        &self,
        tag: T,
        capacity: usize,
        pass_checks: Option<Vec<Arc<dyn AsPassCheck + Send + Sync>>>,
    ) -> Result<(), AddHandleError<Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine()
            .add_source(tag, capacity, pass_checks)
            .await
    }

    /// Add state reader into state machine.
    /// * `tag` - the `Tag` of the reader.
    /// * `reader` - the reader to be added into state machine.
    async fn add_reader<T>(
        &self,
        tag: T,
        reader: Reader<T::Value>,
    ) -> Result<(), AddHandleError<Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().add_reader(tag, reader).await
    }

    /// Delete state handle (source or reader) from state machine.
    /// * `tag` - the `Tag` of the handle to be deleted.
    fn del_handle<T>(&self, tag: &T) -> Result<bool, GetHandleError<Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().del_handle(tag)
    }

    /// If there is a handle (source or reader) in state machine for a tag.
    /// * `tag` - the `Tag` to find handle associated with it.
    fn has_handle<T>(&self, tag: &T) -> bool
    where
        T: Clone + Into<Self::K>,
    {
        self.state_machine().has_handle(tag)
    }

    /// Count handles of tag type T.
    fn count_handles<T>(&self) -> usize
    where
        Self::K: KeyIsTag<T>,
        T: Clone + TryFrom<Self::K>,
        <T as TryFrom<Self::K>>::Error: Debug,
    {
        self.state_machine().count_handles()
    }

    /// Get a new reader from state machine, which will receive state change events individually.
    /// * `tag` - the `Tag` of the handle which you want to get a reader from it.
    fn reader<T>(&self, tag: T) -> Result<Reader<T::Value>, GetHandleError<Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().reader(tag)
    }

    /// Get all keys of state machine.
    fn keys(&self) -> Vec<Self::K> {
        self.state_machine().keys()
    }

    /// Get all tags of type T.
    fn tags<T>(&self) -> Vec<T>
    where
        Self::K: KeyIsTag<T>,
        T: Into<Self::K> + Ord + TryFrom<Self::K, Error = &'static str>,
    {
        self.state_machine().tags::<T>()
    }

    /// Get current state value of a tag in state machine.
    /// * `tag` - the `Tag` of the handle which you want to get state value from it.
    fn value<T>(&self, tag: T) -> Result<T::Value, GetHandleError<Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().value(tag)
    }

    /// Get current state of a tag in state machine.
    /// * `tag` - the `Tag` of the handle which you want to get state from it.
    fn state<T>(&self, tag: T) -> Result<State<T::Value>, GetHandleError<Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().state(tag)
    }

    /// Trigger a state change event, but doesn't change the state value.
    /// * `tag` - the `Tag` of the handle which you want to touch.
    async fn touch<T>(&self, tag: T) -> Result<(), StateChangeError<T, Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().touch(tag).await
    }

    /// Trigger a state change event, but doesn't change the state value, and wait until the event is delivered to all currently subscribed readers.
    /// * `tag` - the `Tag` of the handle which you want to touch.
    async fn wait_touch<T>(&self, tag: T) -> Result<(), StateChangeError<T, Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().wait_touch(tag).await
    }

    /// Change a tag forcefully, ignore whether the value has changed.
    /// * `tag` - the `Tag` of the handle which you want to alter.
    /// * `s` - the state to set.
    async fn force<T>(&self, tag: T, s: T::Value) -> Result<(), StateChangeError<T, Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().force(tag, s).await
    }

    /// Change a tag forcefully, ignore whether the value has changed, and wait until the event is delivered to all currently subscribed readers.
    /// * `tag` - the `Tag` of the handle which you want to alter.
    /// * `s` - the state to set.
    async fn wait_force<T>(&self, tag: T, s: T::Value) -> Result<(), StateChangeError<T, Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().wait_force(tag, s).await
    }

    /// Alter a state in state machine.
    /// * `tag` - the `Tag` of the handle which you want to alter.
    /// * `s` - the state to set.
    async fn alter<T>(&self, tag: T, s: T::Value) -> Result<(), StateChangeError<T, Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().alter(tag, s).await
    }

    /// Alter a state in state machine.
    /// * `tag` - the `Tag` of the handle which you want to alter.
    /// * `s` - the state to set.
    /// * `s_cmp` - the state to compare before set, if it is not the same as the current state, state will stay untouched.
    async fn cmp_alter<T>(
        &self,
        tag: T,
        s: T::Value,
        s_cmp: T::Value,
    ) -> Result<(), StateChangeError<T, Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().cmp_alter(tag, s, s_cmp).await
    }

    /// Alter a state in state machine, and wait until the event is delivered to all currently subscribed readers.
    /// * `tag` - the `Tag` of the handle which you want to alter.
    /// * `s` - the state to set.
    async fn wait_alter<T>(&self, tag: T, s: T::Value) -> Result<(), StateChangeError<T, Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().wait_alter(tag, s).await
    }

    /// Alter a state in state machine, and wait until the event is delivered to all currently subscribed readers.
    /// * `tag` - the `Tag` of the handle which you want to alter.
    /// * `s` - the state to set.
    /// * `s_cmp` - the state to compare before set, if it is not the same as the current state, state will stay untouched.
    async fn wait_cmp_alter<T>(
        &self,
        tag: T,
        s: T::Value,
        s_cmp: T::Value,
    ) -> Result<(), StateChangeError<T, Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().wait_cmp_alter(tag, s, s_cmp).await
    }

    /// Amend a state in state machine, with a closure which take the current state value as parameter and return new state value.
    /// * `tag` - the `Tag` of the handle which you want to amend.
    /// * `f` - the closure to be used on the current state to get a new state.
    async fn amend<T>(
        &self,
        tag: T,
        f: impl FnOnce(T::Value) -> T::Value + Send,
    ) -> Result<(), StateChangeError<T, Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().amend(tag, f).await
    }

    /// Amend a state in state machine, with a closure which take the current state value as parameter and return new state value.
    /// * `tag` - the `Tag` of the handle which you want to amend.
    /// * `f` - the closure to be used on the current state to get a new state.
    /// * `s_cmp` - the state to compare before set, if it is not the same as the current state, state will stay untouched.
    async fn cmp_amend<T>(
        &self,
        tag: T,
        f: impl FnOnce(T::Value) -> T::Value + Send,
        s_cmp: T::Value,
    ) -> Result<(), StateChangeError<T, Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().cmp_amend(tag, f, s_cmp).await
    }

    /// Amend a state in state machine, with a closure which take the current state value as parameter and return new state value, and wait until the event is delivered to all currently subscribed readers.
    /// * `tag` - the `Tag` of the handle which you want to amend.
    /// * `f` - the closure to be used on the current state to get a new state.
    async fn wait_amend<T>(
        &self,
        tag: T,
        f: impl FnOnce(T::Value) -> T::Value + Send,
    ) -> Result<(), StateChangeError<T, Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().wait_amend(tag, f).await
    }

    /// Amend a state in state machine, with a closure which take the current state value as parameter and return new state value, and wait until the event is delivered to all currently subscribed readers.
    /// * `tag` - the `Tag` of the handle which you want to amend.
    /// * `f` - the closure to be used on the current state to get a new state.
    /// * `s_cmp` - the state to compare before set, if it is not the same as the current state, state will stay untouched.
    async fn wait_cmp_amend<T>(
        &self,
        tag: T,
        f: impl FnOnce(T::Value) -> T::Value + Send,
        s_cmp: T::Value,
    ) -> Result<(), StateChangeError<T, Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
    {
        self.state_machine().wait_cmp_amend(tag, f, s_cmp).await
    }

    /// Get debug state of state machine, ordered by tag.
    fn debug_state(&self) -> Vec<DebugState> {
        self.state_machine().debug_state()
    }

    /// Watch a state handle, responding to state change events.
    /// * `tag` - the 'Tag' of the state handle.
    /// * `func` - the function used to handle state change events.
    fn watch<T, F>(&self, tag: T, func: F) -> Result<CancellationToken, GetHandleError<Self::K>>
    where
        T: 'static + Clone + Debug + Into<Self::K> + StateTag + Send + Sync,
        T::Value: AsState,
        F: 'static
            + Fn(
                (T, StateChange<T::Value>),
            ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>
            + Send,
    {
        self.state_machine().watch(tag, func)
    }

    /// Watch states of tags in the dimension of tag type.
    /// * `func` - how to respond to state change events of tags of the same tag type.
    fn watch_group<T, F>(&self, func: F) -> Result<CancellationToken, TagGroupUsageError<Self::K>>
    where
        Self::K: KeyIsTag<T>,
        T: 'static
            + Clone
            + Debug
            + Eq
            + std::hash::Hash
            + Into<Self::K>
            + StateTag
            + Ord
            + PartialEq
            + PartialOrd
            + Send
            + Sync
            + TryFrom<Self::K, Error = &'static str>
            + Unpin,
        T::Value: AsState,
        F: 'static
            + Fn(
                Vec<(T, StateChange<T::Value>)>,
            ) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>
            + Send,
    {
        self.state_machine().watch_group::<T, _>(func)
    }

    /// Influx a group of tags to get a single reader.
    ///
    /// The bridge task starts when the returned reader is first consumed.
    /// * `capacity` - the capacity of new state channel.
    fn influx_grp_tags<T>(
        &self,
        capacity: usize,
    ) -> Result<Reader<T::Value>, TagGroupUsageError<Self::K>>
    where
        Self::K: KeyIsTag<T>,
        T: 'static
            + Clone
            + Debug
            + Eq
            + std::hash::Hash
            + Into<Self::K>
            + StateTag
            + Ord
            + PartialEq
            + PartialOrd
            + Send
            + Sync
            + TryFrom<Self::K, Error = &'static str>
            + Unpin,
        T::Value: AsState,
    {
        self.state_machine().influx_grp_tags::<T>(capacity)
    }

    /// Merge states of tags in the dimension of tag type.
    ///
    /// The bridge task starts when the returned reader is first consumed.
    /// * `capacity` - the capacity of new state channel.
    /// * `func` - how to merge states of tags of the same tag type.
    fn merge_grp_tags<T, S, F>(
        &self,
        capacity: usize,
        func: F,
    ) -> Result<Reader<S>, TagGroupUsageError<Self::K>>
    where
        Self::K: KeyIsTag<T>,
        T: 'static
            + Clone
            + Debug
            + Eq
            + std::hash::Hash
            + Into<Self::K>
            + StateTag
            + Ord
            + PartialEq
            + Send
            + Sync
            + TryFrom<Self::K, Error = &'static str>
            + Unpin,
        T::Value: AsState,
        S: AsState,
        F: 'static + Fn(Vec<(T, T::Value)>) -> S + Send,
    {
        self.state_machine().merge_grp_tags(capacity, func)
    }

    for_arity!(watch_impl);

    for_arity!(merge_tags_impl);

    for_arity!(split_tag_impl);

    for_arity!(watch_group_impl);

    for_arity!(merge_grp_tags_impl);
}

#[async_trait]
impl<M> UseStateMachine for M where M: 'static + HasStateMachine + Send + Sync {}

/// StateChangeError
#[derive(Debug, Error)]
pub enum StateChangeError<T, K>
where
    T: Debug + Into<K> + StateTag,
    T::Value: Debug + Default + PartialEq,
    K: AsKey,
{
    #[error(transparent)]
    GetHandleError(#[from] GetHandleError<K>),
    #[error(transparent)]
    StateChangeError(#[from] HandleStateChangeError<T::Value>),
}

/// GetHandleError
#[derive(Debug, Error)]
pub enum GetHandleError<K>
where
    K: AsKey,
{
    #[error("{0} | state handle for tag [{1:?}] not exist.")]
    HandleNotExist(Id, K),
    #[error("{0} | type of state value for tag [{1:?}] does not match.")]
    TypeNotMatch(Id, K),
}

/// AddHandleError
#[derive(Debug, Error)]
pub enum AddHandleError<K>
where
    K: AsKey,
{
    #[error("{0} | state handle for tag [{1:?}] already exist.")]
    AlreadyExist(Id, K),
    #[error("{0} | the state channel for tag [{1:?}] has been closed.")]
    ChannelClosed(Id, K),
    #[error("{0} | invalid capacity {2} for tag [{1:?}]; capacity must be greater than zero.")]
    InvalidCapacity(Id, K, usize),
}

#[derive(Debug, Error)]
pub enum TagUsageError<K>
where
    K: AsKey,
{
    #[error("Should not use duplicate tags.")]
    DuplicatedTags,
    #[error("Invalid capacity {0}; capacity must be greater than zero.")]
    InvalidCapacity(usize),
    #[error(transparent)]
    GetHandleError(#[from] GetHandleError<K>),
}

#[derive(Debug, Error)]
pub enum TagGroupUsageError<K>
where
    K: AsKey,
{
    #[error("Should not use duplicate tag types.")]
    DuplicatedTagTyps,
    #[error("There is no tag of type '{_0}'")]
    NoTagOfTyp(String),
    #[error("Invalid capacity {0}; capacity must be greater than zero.")]
    InvalidCapacity(usize),
    #[error(transparent)]
    TagUsageError(#[from] TagUsageError<K>),
}
