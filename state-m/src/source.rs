use crate::{
    AsState, GetIni,
    barrier::AsPassCheck,
    inner::Inner,
    reader::Reader,
    state::{StateCache, load_state, state_cache},
};
use std::{
    fmt::Debug,
    ops::Deref,
    sync::{Arc, Mutex},
};

#[derive(Debug)]
pub(crate) struct Source<S>
where
    S: AsState,
{
    pub(crate) inner: Inner<S>,
    pub(crate) cache_w: StateCache<S>,
    /// Serializes writers; readers stay lock-free through `cache_w`.
    pub(crate) write_lock: Mutex<()>,
}

impl<S> Deref for Source<S>
where
    S: AsState,
{
    type Target = Inner<S>;

    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl<S> Source<S>
where
    S: AsState,
{
    pub fn new(
        capacity: usize,
        pass_checks: Option<Vec<Arc<dyn AsPassCheck + Send + Sync>>>,
    ) -> Self {
        Self {
            inner: Inner::new(capacity, pass_checks),
            cache_w: state_cache(),
            write_lock: Mutex::new(()),
        }
    }

    pub fn reader(&self) -> Reader<S> {
        let cache_w = self.cache_w.clone();
        let get_ini: GetIni<S> = Arc::pin(move || {
            let cache_w_c = cache_w.clone();
            Box::pin(async move { load_state(&cache_w_c) })
        });
        Reader::from(self.inner.clone(), get_ini)
    }

    pub(crate) fn lock_writes(&self) -> std::sync::MutexGuard<'_, ()> {
        self.write_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}
