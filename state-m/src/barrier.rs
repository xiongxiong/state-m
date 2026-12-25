use std::{
    fmt::Debug,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::sync::{Notify, futures::Notified};

pub trait AsPassCheck: Debug {
    fn is_open(&self) -> bool;

    fn notified(&self) -> Notified<'_>;
}

/// Wait until `check` is open without missing a wakeup.
///
/// Checking `is_open()` and then awaiting `notified()` races with `open()`:
/// a notification delivered between the check and the registration is lost and
/// the waiter sleeps forever. Registering with [`Notified::enable`] first
/// closes that window; the state is re-checked afterwards, and the loop also
/// covers a check that closes again before the waiter observes it.
pub async fn wait_open<C>(check: &C)
where
    C: AsPassCheck + ?Sized,
{
    loop {
        let notified = check.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if check.is_open() {
            return;
        }
        notified.await;
    }
}

impl<T> AsPassCheck for Arc<T>
where
    T: AsPassCheck + ?Sized,
{
    fn is_open(&self) -> bool {
        self.as_ref().is_open()
    }

    fn notified(&self) -> Notified<'_> {
        self.as_ref().notified()
    }
}

#[derive(Debug, Default)]
pub struct Barrier(Arc<AtomicUsize>, Arc<Notify>);

impl Drop for Barrier {
    fn drop(&mut self) {
        let previous = self
            .0
            .fetch_update(Ordering::Release, Ordering::Acquire, |c| {
                Some(c.saturating_sub(1))
            })
            .unwrap_or(usize::MIN);
        if previous <= 1 {
            self.1.notify_waiters();
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Barriers(Arc<AtomicUsize>, Arc<Notify>);

impl AsPassCheck for Barriers {
    fn is_open(&self) -> bool {
        self.0.load(Ordering::Acquire) == 0
    }

    fn notified(&self) -> Notified<'_> {
        self.1.notified()
    }
}

impl Barriers {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_barrier(&self) -> Option<Barrier> {
        match self
            .0
            .fetch_update(Ordering::Release, Ordering::Acquire, |c| c.checked_add(1))
        {
            Ok(_) => Some(Barrier(self.0.clone(), self.1.clone())),
            Err(_) => None,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct Door(Arc<AtomicBool>, Arc<Notify>);

impl AsPassCheck for Door {
    fn is_open(&self) -> bool {
        !self.0.load(Ordering::Acquire)
    }

    fn notified(&self) -> Notified<'_> {
        self.1.notified()
    }
}

impl Door {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn open(&self) {
        self.0.store(false, Ordering::Release);
        self.1.notify_waiters();
    }

    pub fn close(&self) {
        self.0.store(true, Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::task::JoinSet;

    /// `is_open()` flips the check open and notifies while the waiter is
    /// between its state check and registration. `wait_open` must not miss
    /// that notification.
    #[derive(Default)]
    struct NotifyOnCheck {
        open: AtomicBool,
        fired: AtomicBool,
        notify: Notify,
    }

    impl std::fmt::Debug for NotifyOnCheck {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("NotifyOnCheck").finish()
        }
    }

    impl AsPassCheck for NotifyOnCheck {
        fn is_open(&self) -> bool {
            if self.open.load(Ordering::Acquire) {
                return true;
            }
            if !self.fired.swap(true, Ordering::AcqRel) {
                self.open.store(true, Ordering::Release);
                self.notify.notify_waiters();
            }
            false
        }

        fn notified(&self) -> Notified<'_> {
            self.notify.notified()
        }
    }

    #[test]
    fn test_barrier_counter_overflow() {
        let barriers = Barriers::default();
        barriers.0.store(usize::MAX, Ordering::Release);
        assert!(barriers.add_barrier().is_none());
        assert_eq!(usize::MAX, barriers.0.load(Ordering::Acquire));

        barriers.0.store(usize::MAX - 1, Ordering::Release);
        let guard = barriers.add_barrier().expect("one barrier still fits");
        assert_eq!(usize::MAX, barriers.0.load(Ordering::Acquire));
        assert!(barriers.add_barrier().is_none());
        drop(guard);
        assert_eq!(usize::MAX - 1, barriers.0.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn test_wait_open_arc_dyn() {
        let check: Arc<dyn AsPassCheck + Send + Sync> = Arc::new(Door::new());
        wait_open(&check).await;
    }

    #[tokio::test]
    async fn test_wait_open_no_lost_wakeup() {
        let check = NotifyOnCheck::default();
        tokio::time::timeout(std::time::Duration::from_millis(100), wait_open(&check))
            .await
            .expect("wait_open missed the notification");
        assert!(check.is_open());
    }

    #[tokio::test(start_paused = true)]
    async fn test_door() {
        let res: Arc<AtomicUsize> = Default::default();
        let door = Door::new();
        let func = |join_set: &mut JoinSet<_>, (door, res): (Door, Arc<AtomicUsize>)| {
            join_set.spawn(async move {
                if door.is_open() {
                    println!("door is open");
                    res.fetch_add(1, Ordering::AcqRel);
                } else {
                    println!("door is closed");
                    wait_open(&door).await;
                    println!("door is open now");
                    res.fetch_add(10, Ordering::AcqRel);
                }
            })
        };
        let mut join_set = JoinSet::new();
        for _ in 0..10 {
            let vars = (door.clone(), res.clone());
            func(&mut join_set, vars);
        }
        join_set.join_all().await;
        assert_eq!(10, res.load(Ordering::Acquire));

        door.close();
        res.store(0, Ordering::Release);
        let mut join_set = JoinSet::new();
        for _ in 0..10 {
            let vars = (door.clone(), res.clone());
            func(&mut join_set, vars);
        }
        let door_c = door.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            door_c.open();
        });
        join_set.join_all().await;
        assert_eq!(100, res.load(Ordering::Acquire));
    }

    #[tokio::test(start_paused = true)]
    async fn test_barrier() {
        let res: Arc<AtomicUsize> = Default::default();
        let barriers = Barriers::new();
        let func = |join_set: &mut JoinSet<_>, (barriers, res): (Barriers, Arc<AtomicUsize>)| {
            join_set.spawn(async move {
                if barriers.is_open() {
                    println!("door is open");
                    res.fetch_add(1, Ordering::AcqRel);
                } else {
                    println!("door is closed");
                    wait_open(&barriers).await;
                    println!("door is open now");
                    res.fetch_add(10, Ordering::AcqRel);
                }
            })
        };
        let mut join_set = JoinSet::new();
        for _ in 0..10 {
            let vars = (barriers.clone(), res.clone());
            func(&mut join_set, vars);
        }
        join_set.join_all().await;
        assert_eq!(10, res.load(Ordering::Acquire));

        res.store(0, Ordering::Release);
        let mut join_set = JoinSet::new();
        let barriers_c = barriers.clone();
        tokio::spawn(async move {
            let barrier = barriers_c.add_barrier();
            assert!(barrier.is_some());
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        });
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        for _ in 0..10 {
            let vars = (barriers.clone(), res.clone());
            func(&mut join_set, vars);
        }
        join_set.join_all().await;
        assert_eq!(100, res.load(Ordering::Acquire));
    }
}
