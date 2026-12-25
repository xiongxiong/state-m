use state_m::*;
use std::{fmt::Debug, marker::PhantomData, sync::Arc};

#[derive(Clone, Debug, Default)]
pub struct UnitS {
    state_machine: StateMachine<TagInner>,
}

impl HasStateMachine for UnitS {
    type K = TagInner;

    fn state_machine(&self) -> &StateMachine<Self::K> {
        &self.state_machine
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, StateTag)]
pub enum Tag<IdI, IdO, IdX>
where
    IdI: AsKey + StateTag,
    IdO: AsKey + StateTag,
    IdX: AsState,
{
    #[state_tag(assoc = String, label = format!("inner_{}", self.0))]
    Inner(usize),
    #[state_tag(assoc = String, label = format!("outer_{}_{}", self.0, self.1))]
    Outer(usize, usize),
    #[state_tag(assoc = MyCusTyp, hidden = true)]
    OuterEx1,
    #[state_tag(assoc = usize)]
    OuterEx2(OuterEx2),
    #[state_tag(assoc = OuterEx3)]
    OuterEx3,
    #[state_tag(assoc = IdI::Value, label = format!("route_i_{:?}", self.0))]
    RouteI(IdI),
    #[state_tag(assoc = IdO::Value, label = format!("route_o_{:?}", self.0))]
    RouteO(IdO),
    #[state_tag(generics = <IdI, IdO>, assoc = (IdI::Value, IdO::Value) label = "uni_route_i")]
    UniRouteI,
    #[state_tag(generics = <IdI, IdO>, assoc = (IdI::Value, IdO::Value) label = "uni_route_o")]
    UniRouteO,
    #[state_tag(generics = <IdX>, assoc = Option<IdX>, label = "phan")]
    Phan(PhantomData<IdX>),
}

#[derive(Clone, Debug, Default, Eq, PartialEq, PartialOrd, Ord)]
pub struct MyCusTyp(usize);

impl From<String> for MyCusTyp {
    fn from(value: String) -> Self {
        Self(value.len())
    }
}

#[derive(Clone, Debug, Default, Eq, Hash, PartialEq, PartialOrd, Ord)]
pub struct OuterEx2 {
    pub name: String,
    pub age: usize,
}

#[derive(Clone, Debug, Default, Eq, Hash, PartialEq, PartialOrd, Ord)]
pub struct OuterEx3 {
    pub name: String,
    pub age: usize,
    pub weight: usize,
}

#[derive(Clone, Debug, Default)]
pub struct Unit<IdI, IdO>
where
    IdI: AsKey + StateTag,
    IdO: AsKey + StateTag,
{
    state_machine: StateMachine<Tag<IdI, IdO, ()>>,
}

impl<IdI, IdO> Unit<IdI, IdO>
where
    IdI: AsKey + StateTag,
    IdO: AsKey + StateTag,
{
    pub fn new(id: &str) -> Arc<Self> {
        Arc::new(Self {
            state_machine: StateMachine::<Tag<IdI, IdO, ()>>::new(id),
        })
    }
}

impl<IdI, IdO> HasStateMachine for Unit<IdI, IdO>
where
    IdI: AsKey + StateTag,
    IdO: AsKey + StateTag,
{
    type K = Tag<IdI, IdO, ()>;

    fn state_machine(&self) -> &StateMachine<Self::K> {
        &self.state_machine
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Result;
    use std::sync::{
        Arc, Once,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::task::JoinSet;

    static CALL_ONCE: Once = Once::new();

    fn init_tracing() {
        CALL_ONCE.call_once(|| {
            tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .init();
        });
    }

    /// Let spawned bridge/watch tasks run a few scheduling rounds without
    /// depending on wall-clock sleeps.
    async fn settle() {
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn test_debug_state() -> Result<()> {
        let sm: Arc<StateMachine<Tag<TagInner, TagInner, ()>>> = Default::default();
        assert_eq!(" | keys - 0", format!("{sm:?}"));

        let sm = StateMachine::<Tag<TagInner, TagInner, ()>>::new("sm");
        assert_eq!("sm | keys - 0", format!("{sm:?}"));
        Ok(())
    }

    #[tokio::test]
    async fn test_enum_tag() -> Result<()> {
        init_tracing();
        let unit = UnitS::default();
        unit.add_source(TagInner(0), 10, None).await?;
        for i in 0..10 {
            unit.alter(TagInner(0), format!("{i}")).await?;
        }
        for i in 0..10 {
            unit.amend(TagInner(0), |v| format!("{v}_{}", i)).await?;
        }
        unit.wait_touch(TagInner(0)).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_init() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.alter(TagInner(0), "0".into()).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b
            .add_reader(TagOuter(0, 0), unit_a.reader(TagInner(0))?)
            .await?;
        assert_eq!(unit_b.value(TagOuter(0, 0))?, String::from("0"));
        Ok(())
    }

    struct BlockAfterFirst(std::sync::atomic::AtomicUsize, tokio::sync::Notify);

    impl std::fmt::Debug for BlockAfterFirst {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("BlockAfterFirst").finish()
        }
    }

    impl AsPassCheck for BlockAfterFirst {
        fn is_open(&self) -> bool {
            self.0.fetch_add(1, Ordering::AcqRel) == 0
        }

        fn notified(&self) -> tokio::sync::futures::Notified<'_> {
            self.1.notified()
        }
    }

    #[tokio::test]
    async fn test_source_value_is_immediately_visible() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        let gate = Arc::new(BlockAfterFirst(
            std::sync::atomic::AtomicUsize::new(0),
            tokio::sync::Notify::new(),
        ));
        unit.add_source(TagInner(0), 10, Some(vec![gate.clone()]))
            .await?;

        // The update path sees the gate open once; the source handle's init
        // loop then blocks on the closed gate, so its forwarding state never
        // updates. Reads must still observe the committed value.
        unit.alter(TagInner(0), "fresh".into()).await?;
        settle().await;
        assert_eq!("fresh", unit.value(TagInner(0))?);
        assert_eq!("fresh", unit.state(TagInner(0))?.value);
        Ok(())
    }

    #[tokio::test]
    async fn test_wait_timeout_and_cancel_is_safe() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        let door = Arc::new(Door::new());
        unit.add_source(TagInner(0), 10, Some(vec![door.clone()]))
            .await?;
        door.close();

        let timed_out = tokio::time::timeout(
            std::time::Duration::from_millis(30),
            unit.wait_alter(TagInner(0), "blocked".into()),
        )
        .await;
        assert!(timed_out.is_err());
        // The change never committed while the gate was closed, and dropping
        // the wait future left no partial update behind.
        assert_eq!("", unit.value(TagInner(0))?);

        door.open();
        unit.wait_alter(TagInner(0), "released".into()).await?;
        assert_eq!("released", unit.value(TagInner(0))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_zero_capacity_is_rejected() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        assert!(matches!(
            unit.add_source(TagInner(0), 0, None).await,
            Err(AddHandleError::InvalidCapacity(..))
        ));
        unit.add_source(TagInner(0), 10, None).await?;
        unit.add_source(TagInner(1), 10, None).await?;

        let err = unit
            .merge_tags_2(TagInner(0), TagInner(1), 0, |a: String, b: String| {
                format!("{a}{b}")
            })
            .unwrap_err();
        assert!(matches!(err, TagUsageError::InvalidCapacity(0)));

        let err = unit.influx_grp_tags::<TagInner>(0).unwrap_err();
        assert!(matches!(err, TagGroupUsageError::InvalidCapacity(0)));

        let err = unit
            .merge_grp_tags::<TagInner, _, _>(0, |_| String::new())
            .unwrap_err();
        assert!(matches!(err, TagGroupUsageError::InvalidCapacity(0)));

        let err = unit
            .merge_grp_tags_2::<TagInner, TagOuter, String, _>(0, |_, _| String::new())
            .unwrap_err();
        assert!(matches!(err, TagGroupUsageError::InvalidCapacity(0)));
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_handle_removed_then_reattached() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let reader = unit_a.reader(TagInner(0))?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b.add_reader(TagOuter(0, 0), reader.clone()).await?;

        unit_b.del_handle(&TagOuter(0, 0))?;
        unit_b.add_reader(TagOuter(0, 0), reader).await?;
        unit_a.wait_alter(TagInner(0), "again".into()).await?;
        settle().await;
        assert_eq!("again", unit_b.value(TagOuter(0, 0))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_tags_are_sorted() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        for i in [2usize, 0, 1] {
            unit.add_source(TagInner(i), 10, None).await?;
        }
        assert_eq!(
            vec![TagInner(0), TagInner(1), TagInner(2)],
            unit.tags::<TagInner>()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_concurrent_add_same_tag_reports_already_exist() -> Result<()> {
        init_tracing();
        let source = Unit::<TagInner, TagInner>::new("A");
        source.add_source(TagInner(0), 10, None).await?;

        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let make_reader = |barrier: Arc<tokio::sync::Barrier>| {
            source
                .reader(TagInner(0))
                .unwrap()
                .derive_by_async(move |value: String| {
                    let barrier = barrier.clone();
                    async move {
                        barrier.wait().await;
                        value
                    }
                })
        };
        let reader_a = make_reader(barrier.clone());
        let reader_b = make_reader(barrier);

        let target = Unit::<TagInner, TagInner>::new("B");
        let (res_a, res_b) = tokio::join!(
            target.add_reader(TagOuter(0, 0), reader_a),
            target.add_reader(TagOuter(0, 0), reader_b),
        );
        let successes = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
        assert_eq!(1, successes);
        assert!(matches!(
            res_a.err().or_else(|| res_b.err()),
            Some(AddHandleError::AlreadyExist(..))
        ));
        assert_eq!(1, target.count_handles::<TagOuter>());
        Ok(())
    }

    #[tokio::test]
    #[should_panic(expected = "capacity must be greater than zero")]
    async fn test_influx_readers_zero_capacity_panics() {
        let reader = Reader::<String>::default();
        let _ = influx_readers_2(reader.clone(), reader, 0);
    }

    #[tokio::test]
    #[should_panic(expected = "capacity must be greater than zero")]
    async fn test_influx_grp_readers_zero_capacity_panics() {
        let _ = influx_grp_readers(Vec::<Reader<String>>::new(), 0);
    }

    #[tokio::test]
    async fn test_alter() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("X");
        unit.add_source(TagInner(0), 10, None).await?;
        for i in 0..10 {
            unit.alter(TagInner(0), format!("{i}")).await?;
        }
        for i in 0..10 {
            unit.amend(TagInner(0), |v| format!("{v}_{}", i)).await?;
        }
        unit.wait_touch(TagInner(0)).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_cmp_and_wait_variants() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        unit.add_source(TagInner(0), 10, None).await?;
        unit.alter(TagInner(0), "a".into()).await?;

        unit.cmp_alter(TagInner(0), "b".into(), "a".into()).await?;
        assert_eq!("b", unit.value(TagInner(0))?);
        let err = unit
            .cmp_alter(TagInner(0), "c".into(), "a".into())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Compare failure"));
        assert_eq!("b", unit.value(TagInner(0))?);

        unit.cmp_amend(TagInner(0), |v| format!("{v}!"), "b".into())
            .await?;
        assert_eq!("b!", unit.value(TagInner(0))?);
        let err = unit
            .cmp_amend(TagInner(0), |v| format!("{v}?"), "wrong".into())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("Compare failure"));

        unit.wait_cmp_alter(TagInner(0), "c".into(), "b!".into())
            .await?;
        unit.wait_cmp_amend(TagInner(0), |v| format!("{v}?"), "c".into())
            .await?;
        assert_eq!("c?", unit.value(TagInner(0))?);
        unit.wait_amend(TagInner(0), |v| format!("{v}#")).await?;
        assert_eq!("c?#", unit.value(TagInner(0))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_watch_group_callback() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        unit.add_source(TagInner(0), 10, None).await?;
        unit.add_source(TagInner(1), 10, None).await?;

        let calls = Arc::new(AtomicUsize::new(0));
        let entries = Arc::new(AtomicUsize::new(0));
        let calls_c = calls.clone();
        let entries_c = entries.clone();
        let _token = unit.watch_group::<TagInner, _>(move |states| {
            let calls = calls_c.clone();
            let entries = entries_c.clone();
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                entries.fetch_add(states.len(), Ordering::SeqCst);
                Ok(())
            })
        })?;

        unit.wait_alter(TagInner(0), "x".into()).await?;
        settle().await;
        assert!(calls.load(Ordering::SeqCst) >= 1);
        assert!(entries.load(Ordering::SeqCst) >= 2);
        Ok(())
    }

    #[tokio::test]
    async fn test_debug_state_contents() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        unit.add_source(TagInner(1), 10, None).await?;
        unit.add_source(TagInner(0), 10, None).await?;
        // hidden = true: must not appear in debug_state.
        unit.add_source(TagOuterEx1, 10, None).await?;
        unit.alter(TagInner(0), "zero".into()).await?;
        unit.alter(TagInner(1), "one".into()).await?;
        settle().await;

        let states = unit.debug_state();
        assert_eq!(
            vec!["inner_0", "inner_1"],
            states
                .iter()
                .map(|state| state.label.as_str())
                .collect::<Vec<_>>()
        );
        assert!(states[0].state.contains("zero"));
        Ok(())
    }

    #[tokio::test]
    async fn test_amend() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("X");
        unit.add_source(TagOuterEx3, 10, None).await?;
        let unit_c = unit.clone();
        let h_1 = tokio::spawn(async move {
            for _ in 0..1000 {
                unit_c
                    .amend(TagOuterEx3, |v| OuterEx3 {
                        age: v.age + 1,
                        ..v
                    })
                    .await?;
            }
            anyhow::Ok(())
        });
        let unit_c = unit.clone();
        let h_2 = tokio::spawn(async move {
            for _ in 0..1000 {
                unit_c
                    .amend(TagOuterEx3, |v| OuterEx3 {
                        weight: v.weight + 1,
                        ..v
                    })
                    .await?;
            }
            anyhow::Ok(())
        });
        _ = h_1.await?;
        _ = h_2.await?;
        assert_eq!(1000, unit.value(TagOuterEx3)?.age);
        assert_eq!(1000, unit.value(TagOuterEx3)?.weight);
        Ok(())
    }

    #[tokio::test]
    async fn test_wait() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b
            .add_reader(TagOuter(0, 0), unit_a.reader(TagInner(0))?)
            .await?;
        unit_a.wait_alter(TagInner(0), "A".into()).await?;
        unit_a.wait_alter(TagInner(0), "B".into()).await?;
        unit_a.wait_alter(TagInner(0), "C".into()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_extend() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b
            .add_reader(TagOuterEx1, unit_a.reader(TagInner(0))?.derive())
            .await?;
        unit_b
            .add_reader(
                TagOuterEx2(OuterEx2 {
                    name: "wang".into(),
                    age: 18,
                }),
                unit_a.reader(TagInner(0))?.derive_by(|s| s.len()),
            )
            .await?;
        unit_a.alter(TagInner(0), "Hello".into()).await?;
        unit_a.alter(TagInner(0), "Workspace".into()).await?;
        unit_a.wait_alter(TagInner(0), "Love".into()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_derive_starts_on_add() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");

        let mapped = Arc::new(AtomicUsize::new(0));
        let mapped_c = mapped.clone();
        let reader = unit_a.reader(TagInner(0))?.derive_by(move |s: String| {
            mapped_c.fetch_add(1, Ordering::SeqCst);
            s.len()
        });

        // Nothing consumes the derived reader yet, so its bridge must stay
        // idle and the event must not be mapped.
        unit_a.wait_alter(TagInner(0), "hello".into()).await?;
        assert_eq!(0, mapped.load(Ordering::SeqCst));

        unit_b
            .add_reader(TagOuterEx2(OuterEx2::default()), reader)
            .await?;
        // The initial value is computed lazily from the latest upstream state.
        assert_eq!(5, unit_b.value(TagOuterEx2(OuterEx2::default()))?);
        assert_eq!(1, mapped.load(Ordering::SeqCst));

        unit_a.wait_alter(TagInner(0), "world!".into()).await?;
        settle().await;
        assert_eq!(6, unit_b.value(TagOuterEx2(OuterEx2::default()))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_derive_chain_starts_from_leaf() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");

        // The intermediate reader is never added to a state machine; adding
        // the leaf must start the whole upstream chain.
        let reader = unit_a
            .reader(TagInner(0))?
            .derive_by_async(|s: String| async move { s.len() })
            .derive_by(|v: usize| v + 1);

        unit_b
            .add_reader(TagOuterEx2(OuterEx2::default()), reader)
            .await?;
        assert_eq!(1, unit_b.value(TagOuterEx2(OuterEx2::default()))?);

        unit_a.wait_alter(TagInner(0), "hello".into()).await?;
        settle().await;
        assert_eq!(6, unit_b.value(TagOuterEx2(OuterEx2::default()))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_derive_clone_single_bridge() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let reader = unit_a.reader(TagInner(0))?.derive_by(|s: String| s.len());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        let unit_c = Unit::<TagInner, TagInner>::new("C");
        unit_b
            .add_reader(TagOuterEx2(OuterEx2::default()), reader.clone())
            .await?;
        unit_c
            .add_reader(TagOuterEx2(OuterEx2::default()), reader)
            .await?;

        let count_b = Arc::new(AtomicUsize::new(0));
        let count_c = Arc::new(AtomicUsize::new(0));
        let count_b_c = count_b.clone();
        unit_b.watch(TagOuterEx2(OuterEx2::default()), move |_| {
            let count = count_b_c.clone();
            Box::pin(async move {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        })?;
        let count_c_c = count_c.clone();
        unit_c.watch(TagOuterEx2(OuterEx2::default()), move |_| {
            let count = count_c_c.clone();
            Box::pin(async move {
                count.fetch_add(1, Ordering::SeqCst);
                Ok(())
            })
        })?;

        // Touch events are not deduplicated, so a second bridge would make
        // every watcher observe the event twice.
        unit_a.wait_touch(TagInner(0)).await?;
        settle().await;
        assert_eq!(1, count_b.load(Ordering::SeqCst));
        assert_eq!(1, count_c.load(Ordering::SeqCst));
        Ok(())
    }

    #[tokio::test]
    async fn test_reader_closed_after_source_delete() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let reader = unit_a.reader(TagInner(0))?;
        let derived = reader.clone().derive_by(|s: String| s.len());
        assert!(!reader.is_closed());
        assert!(!derived.is_closed());

        unit_a.del_handle(&TagInner(0))?;
        assert!(reader.is_closed());
        assert!(derived.is_closed(), "closure must propagate through derive");

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        let res = unit_b
            .add_reader(TagOuterEx2(OuterEx2::default()), derived)
            .await;
        assert!(matches!(res, Err(AddHandleError::ChannelClosed(..))));
        Ok(())
    }

    #[tokio::test]
    async fn test_derived_reader_survives_consumer_drop() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let reader = unit_a.reader(TagInner(0))?.derive_by(|s: String| s.len());
        let probe = reader.clone();
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b
            .add_reader(TagOuterEx2(OuterEx2::default()), reader)
            .await?;
        assert!(!probe.is_closed());

        // Dropping the only consumer does not stop the bridge: the Reader still
        // exists and can be attached again.
        unit_b.del_handle(&TagOuterEx2(OuterEx2::default()))?;
        settle().await;
        unit_a.wait_alter(TagInner(0), "hello".into()).await?;
        assert!(!probe.is_closed());

        let unit_c = Unit::<TagInner, TagInner>::new("C");
        unit_c
            .add_reader(TagOuterEx2(OuterEx2::default()), probe)
            .await?;
        assert_eq!(5, unit_c.value(TagOuterEx2(OuterEx2::default()))?);
        unit_a.wait_alter(TagInner(0), "worldwide".into()).await?;
        settle().await;
        assert_eq!(9, unit_c.value(TagOuterEx2(OuterEx2::default()))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_tags_starts_lazily_and_survives_consumer_drop() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        unit.add_source(TagInner(0), 10, None).await?;
        unit.add_source(TagInner(1), 10, None).await?;
        let merged = unit.merge_tags_2(TagInner(0), TagInner(1), 10, |a, b| {
            format!("[{a}] + [{b}]")
        })?;
        let probe = merged.clone();

        // No consumer yet: the bridge must not start, so an event neither
        // starts it nor marks it closed.
        unit.wait_alter(TagInner(0), "pre".into()).await?;
        assert!(!probe.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b.add_reader(TagOuter(0, 0), merged).await?;
        unit.wait_alter(TagInner(0), "hello".into()).await?;
        settle().await;
        assert_eq!("[hello] + []", unit_b.value(TagOuter(0, 0))?);

        // The bridge stays alive while the Reader exists; re-adding works.
        unit_b.del_handle(&TagOuter(0, 0))?;
        settle().await;
        unit.wait_alter(TagInner(0), "bye".into()).await?;
        assert!(!probe.is_closed());

        let unit_c = Unit::<TagInner, TagInner>::new("C");
        unit_c.add_reader(TagOuter(0, 0), probe).await?;
        unit.wait_alter(TagInner(0), "again".into()).await?;
        settle().await;
        assert_eq!("[again] + []", unit_c.value(TagOuter(0, 0))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_tags_closed_when_upstream_sm_dropped() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagInner(1), 10, None).await?;
        let merged = unit_a.merge_tags_2(TagInner(0), TagInner(1), 10, |a, b| format!("{a}{b}"))?;
        let probe = merged.clone();
        assert!(!probe.is_closed());

        drop(unit_a);
        assert!(probe.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        let res = unit_b.add_reader(TagOuter(0, 0), merged).await;
        assert!(matches!(res, Err(AddHandleError::ChannelClosed(..))));
        Ok(())
    }

    #[tokio::test]
    async fn test_split_tag_closed_when_upstream_sm_dropped() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let (reader_new, reader_len) =
            unit_a.split_tag_2(TagInner(0), |v: String| (format!("NEW_{v}"), v.len()))?;
        let probe = reader_new.clone();
        assert!(!probe.is_closed());

        drop(unit_a);
        assert!(probe.is_closed());
        assert!(reader_len.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        let res = unit_b.add_reader(TagOuter(0, 0), reader_new).await;
        assert!(matches!(res, Err(AddHandleError::ChannelClosed(..))));
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_grp_tags_closed_when_upstream_sm_dropped() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagOuter(0, 0), 10, None).await?;
        let group = unit_a
            .merge_grp_tags::<TagInner, _, _>(10, |states: Vec<(TagInner, String)>| {
                states[0].1.clone()
            })?;
        let grouped = unit_a.merge_grp_tags_2::<TagInner, TagOuter, String, _>(
            10,
            |a: Vec<(TagInner, String)>, b: Vec<(TagOuter, String)>| {
                format!("{}:{}", a[0].1, b[0].1)
            },
        )?;
        let probe_group = group.clone();
        let probe_grouped = grouped.clone();
        assert!(!probe_group.is_closed());
        assert!(!probe_grouped.is_closed());

        drop(unit_a);
        assert!(probe_group.is_closed());
        assert!(probe_grouped.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        let res = unit_b.add_reader(TagOuter(0, 1), group).await;
        assert!(matches!(res, Err(AddHandleError::ChannelClosed(..))));
        Ok(())
    }

    #[tokio::test]
    async fn test_influx_closed_when_upstream_sm_dropped() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagInner(1), 10, None).await?;
        let reader_0 = unit_a.reader(TagInner(0))?;
        let reader_1 = unit_a.reader(TagInner(1))?;
        let merged = influx_readers_2(reader_0.clone(), reader_1.clone(), 10);
        let grouped = influx_grp_readers(vec![reader_0, reader_1], 10);
        let probe_merged = merged.clone();
        let probe_grouped = grouped.clone();
        assert!(!probe_merged.is_closed());
        assert!(!probe_grouped.is_closed());

        drop(unit_a);
        assert!(probe_merged.is_closed());
        assert!(probe_grouped.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        let res = unit_b.add_reader(TagOuter(0, 0), merged).await;
        assert!(matches!(res, Err(AddHandleError::ChannelClosed(..))));
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_grp_tags_starts_lazily() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        unit.add_source(TagInner(0), 10, None).await?;
        unit.add_source(TagInner(1), 10, None).await?;
        let merged =
            unit.merge_grp_tags::<TagInner, _, _>(10, |states: Vec<(TagInner, String)>| {
                states
                    .iter()
                    .map(|(_, v)| v.clone())
                    .collect::<Vec<_>>()
                    .join("+")
            })?;
        let probe = merged.clone();

        unit.wait_alter(TagInner(0), "hello".into()).await?;
        assert!(!probe.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b.add_reader(TagOuter(0, 0), merged).await?;
        assert_eq!("", unit_b.value(TagOuter(0, 0))?);
        unit.wait_alter(TagInner(1), "world".into()).await?;
        settle().await;
        assert_eq!("hello+world", unit_b.value(TagOuter(0, 0))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_grp_tags_sm_starts_lazily() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        unit.add_source(TagInner(0), 10, None).await?;
        unit.add_source(TagOuter(0, 0), 10, None).await?;
        let merged = unit.merge_grp_tags_2::<TagInner, TagOuter, String, _>(
            10,
            |a: Vec<(TagInner, String)>, b: Vec<(TagOuter, String)>| {
                format!("{}:{}", a[0].1, b[0].1)
            },
        )?;
        let probe = merged.clone();

        unit.wait_alter(TagInner(0), "hello".into()).await?;
        assert!(!probe.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b.add_reader(TagOuter(0, 1), merged).await?;
        unit.wait_alter(TagInner(0), "world".into()).await?;
        settle().await;
        assert_eq!("world:", unit_b.value(TagOuter(0, 1))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_influx_grp_tags_starts_lazily() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        unit.add_source(TagInner(0), 10, None).await?;
        let merged = unit.influx_grp_tags::<TagInner>(10)?;
        let probe = merged.clone();

        unit.wait_alter(TagInner(0), "hello".into()).await?;
        assert!(!probe.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b.add_reader(TagOuter(0, 0), merged).await?;
        unit.wait_alter(TagInner(0), "world".into()).await?;
        settle().await;
        assert_eq!("world", unit_b.value(TagOuter(0, 0))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_influx_readers_starts_lazily() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagInner(1), 10, None).await?;
        let mapped = Arc::new(AtomicUsize::new(0));
        let mapped_c = mapped.clone();
        let reader_0 = unit_a.reader(TagInner(0))?.derive_by(move |s: String| {
            mapped_c.fetch_add(1, Ordering::SeqCst);
            format!("from_0 | {s}")
        });
        let reader_1 = unit_a
            .reader(TagInner(1))?
            .derive_by(|s: String| format!("from_1 | {s}"));
        let merged = influx_readers_2(reader_0, reader_1, 10);

        unit_a.wait_alter(TagInner(0), "hello".into()).await?;
        assert_eq!(0, mapped.load(Ordering::SeqCst));
        assert!(!merged.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b.add_reader(TagOuter(0, 0), merged).await?;
        assert_eq!("", unit_b.value(TagOuter(0, 0))?);
        unit_a.wait_alter(TagInner(0), "world".into()).await?;
        settle().await;
        assert_eq!("from_0 | world", unit_b.value(TagOuter(0, 0))?);
        assert_eq!(1, mapped.load(Ordering::SeqCst));
        Ok(())
    }

    #[tokio::test]
    async fn test_influx_grp_readers_starts_lazily() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagInner(1), 10, None).await?;
        let mapped = Arc::new(AtomicUsize::new(0));
        let mapped_c = mapped.clone();
        let reader_0 = unit_a.reader(TagInner(0))?.derive_by(move |s: String| {
            mapped_c.fetch_add(1, Ordering::SeqCst);
            format!("from_0 | {s}")
        });
        let reader_1 = unit_a
            .reader(TagInner(1))?
            .derive_by(|s: String| format!("from_1 | {s}"));
        let merged = influx_grp_readers(vec![reader_0, reader_1], 10);

        unit_a.wait_alter(TagInner(0), "hello".into()).await?;
        assert_eq!(0, mapped.load(Ordering::SeqCst));
        assert!(!merged.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b.add_reader(TagOuter(0, 0), merged).await?;
        unit_a.wait_alter(TagInner(0), "world".into()).await?;
        settle().await;
        assert_eq!("from_0 | world", unit_b.value(TagOuter(0, 0))?);
        assert_eq!(1, mapped.load(Ordering::SeqCst));
        Ok(())
    }

    #[tokio::test]
    async fn test_split_tag_starts_lazily() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let (reader_new, reader_len) =
            unit_a.split_tag_2(TagInner(0), |v: String| (format!("NEW_{v}"), v.len()))?;
        let probe = reader_new.clone();

        unit_a.wait_alter(TagInner(0), "hello".into()).await?;
        assert!(!probe.is_closed());
        assert!(!reader_len.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        let unit_c = Unit::<TagInner, TagInner>::new("C");
        unit_b.add_reader(TagOuter(0, 0), reader_new).await?;
        unit_c
            .add_reader(TagOuterEx2(OuterEx2::default()), reader_len)
            .await?;
        assert_eq!("", unit_b.value(TagOuter(0, 0))?);
        assert_eq!(0, unit_c.value(TagOuterEx2(OuterEx2::default()))?);

        unit_a.wait_alter(TagInner(0), "world".into()).await?;
        settle().await;
        assert_eq!("NEW_world", unit_b.value(TagOuter(0, 0))?);
        assert_eq!(5, unit_c.value(TagOuterEx2(OuterEx2::default()))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_default_reader_is_closed() -> Result<()> {
        let reader = Reader::<usize>::default();
        assert!(reader.is_closed());
        let unit = Unit::<TagInner, TagInner>::new("B");
        let res = unit
            .add_reader(TagOuterEx2(OuterEx2::default()), reader)
            .await;
        assert!(matches!(res, Err(AddHandleError::ChannelClosed(..))));
        Ok(())
    }

    #[tokio::test]
    async fn test_delete() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b
            .add_reader(TagOuter(0, 0), unit_a.reader(TagInner(0))?)
            .await?;
        unit_a.wait_alter(TagInner(0), "A".into()).await?;
        unit_a.wait_alter(TagInner(0), "B".into()).await?;
        unit_b.del_handle(&TagOuter(0, 0))?;
        unit_a.wait_alter(TagInner(0), "C".into()).await?;
        settle().await;
        unit_a.wait_alter(TagInner(0), "D".into()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_watch() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagInner(1), 10, None).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b
            .add_reader(TagOuter(0, 0), unit_a.reader(TagInner(0))?)
            .await?;
        unit_b
            .add_reader(TagOuter(0, 1), unit_a.reader(TagInner(1))?)
            .await?;
        unit_b.watch_2(TagOuter(0, 0), TagOuter(0, 1), |sc_0, sc_1| {
            Box::pin(async move {
                tracing::info!("sc_0 -- {sc_0:?}, sc_1 -- {sc_1:?}");
                Err(anyhow::anyhow!("error happened"))
            })
        })?;
        for i in 0..10 {
            unit_a.alter(TagInner(0), format!("A_{i}")).await?;
            unit_a.alter(TagInner(1), format!("B_{i}")).await?;
        }
        tracing::info!("state_machine: unit_a\n{:?}", unit_a.state_machine);
        tracing::info!("state_machine: unit_b\n{:?}", unit_b.state_machine);
        unit_b.del_handle(&TagOuter(0, 0))?;
        unit_a.wait_alter(TagInner(0), "C".into()).await?;
        settle().await;
        unit_a.wait_alter(TagInner(0), "D".into()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_influx_readers() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagInner(1), 10, None).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        let reader_0 = unit_a.reader(TagInner(0))?;
        let reader_1 = unit_a.reader(TagInner(1))?;
        let reader_m = influx_readers_2(
            reader_0.derive_by(|s| format!("from_0 | {s}")),
            reader_1.derive_by(|s| format!("from_1 | {s}")),
            10,
        );
        unit_b.add_reader(TagOuter(0, 0), reader_m).await?;
        for i in 0..10 {
            unit_a.alter(TagInner(0), format!("A_{i}")).await?;
            unit_a.alter(TagInner(1), format!("B_{i}")).await?;
        }
        tracing::info!("state_machine: unit_a\n{:?}", unit_a.state_machine);
        tracing::info!("state_machine: unit_b\n{:?}", unit_b.state_machine);
        unit_a.wait_alter(TagInner(0), "C".into()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_influx_grp_readers() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagInner(1), 10, None).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        let reader_0 = unit_a.reader(TagInner(0))?;
        let reader_1 = unit_a.reader(TagInner(1))?;
        let reader_m = influx_grp_readers(
            vec![
                reader_0.derive_by(|s| format!("from_0 | {s}")),
                reader_1.derive_by(|s| format!("from_1 | {s}")),
            ],
            10,
        );
        unit_b.add_reader(TagOuter(0, 0), reader_m).await?;
        for i in 0..10 {
            unit_a.alter(TagInner(0), format!("A_{i}")).await?;
            unit_a.alter(TagInner(1), format!("B_{i}")).await?;
        }
        tracing::info!("state_machine: unit_a\n{:?}", unit_a.state_machine);
        tracing::info!("state_machine: unit_b\n{:?}", unit_b.state_machine);
        unit_a.wait_alter(TagInner(0), "C".into()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_tags() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagInner(1), 10, None).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b
            .add_reader(TagOuter(0, 0), unit_a.reader(TagInner(0))?)
            .await?;
        unit_b
            .add_reader(TagOuter(0, 1), unit_a.reader(TagInner(1))?)
            .await?;
        let reader_2 = unit_b.merge_tags_2(TagOuter(0, 0), TagOuter(0, 1), 10, |a, b| {
            format!("merged [{}] and [{}]", a, b)
        })?;
        unit_b.add_reader(TagOuter(0, 2), reader_2).await?;
        for i in 0..10 {
            unit_a.alter(TagInner(0), format!("A_{i}")).await?;
            unit_a.alter(TagInner(1), format!("B_{i}")).await?;
        }
        tracing::info!("state_machine: unit_a\n{:?}", unit_a.state_machine);
        tracing::info!("state_machine: unit_b\n{:?}", unit_b.state_machine);
        unit_a.wait_alter(TagInner(0), "C".into()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_grp_tags() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagInner(1), 10, None).await?;
        let reader = unit_a.merge_grp_tags::<TagInner, _, _>(10, |states| {
            states
                .iter()
                .fold("".into(), |init, item| format!("{init}, {}", item.1))
        })?;
        unit_a.add_reader(TagOuter(0, 0), reader).await?;
        for i in 0..10 {
            unit_a.alter(TagInner(0), format!("A_{i}")).await?;
            unit_a.alter(TagInner(1), format!("B_{i}")).await?;
        }
        tracing::info!("state_machine: unit_a\n{:?}", unit_a.state_machine);
        unit_a.wait_alter(TagInner(0), "C".into()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_split_tag() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b
            .add_reader(TagOuter(0, 0), unit_a.reader(TagInner(0))?)
            .await?;
        let (reader_1, reader_2) =
            unit_b.split_tag_2(TagOuter(0, 0), |ref v| (format!("NEW_{}", v), v.len()))?;
        unit_b.add_reader(TagOuter(0, 1), reader_1).await?;
        unit_b
            .add_reader(
                TagOuterEx2(OuterEx2 {
                    name: "wang".into(),
                    age: 18,
                }),
                reader_2,
            )
            .await?;
        for i in 0..10 {
            unit_a.alter(TagInner(0), format!("A_{i}")).await?;
        }
        tracing::info!("state_machine: unit_a\n{:?}", unit_a.state_machine);
        tracing::info!("state_machine: unit_b\n{:?}", unit_b.state_machine);
        unit_a.wait_alter(TagInner(0), "C".into()).await?;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_stw_by_door() -> Result<()> {
        init_tracing();
        const COUNT: usize = 1000;
        let door = Arc::new(Door::new());
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a
            .add_source(TagInner(0), 10, Some(vec![Arc::new(door.clone())]))
            .await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b
            .add_reader(TagOuter(0, 0), unit_a.reader(TagInner(0))?)
            .await?;
        let counter = Arc::new(AtomicUsize::new(0));
        let counter_c = counter.clone();
        unit_b.watch(TagOuter(0, 0), move |_| {
            let counter_cc = counter_c.clone();
            Box::pin(async move {
                counter_cc.fetch_add(1, Ordering::AcqRel);
                Ok(())
            })
        })?;
        let mut join_set = JoinSet::new();
        join_set.spawn(async move {
            let mut i = 0;
            while i < COUNT {
                match unit_a.alter(TagInner(0), format!("A_{i}")).await {
                    Ok(_) => {
                        i += 1;
                    }
                    Err(e) => tracing::error!("{e}"),
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            anyhow::Ok(())
        });
        join_set.spawn(async move {
            for _ in 0..100 {
                door.close();
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                door.open();
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            Ok(())
        });
        join_set.join_all().await;
        assert_eq!(COUNT, counter.load(Ordering::Acquire));
        settle().await;
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn test_stw_by_barrier() -> Result<()> {
        init_tracing();
        const COUNT: usize = 1000;
        let barriers = Arc::new(Barriers::new());
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a
            .add_source(TagInner(0), 10, Some(vec![Arc::new(barriers.clone())]))
            .await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b
            .add_reader(TagOuter(0, 0), unit_a.reader(TagInner(0))?)
            .await?;
        let counter = Arc::new(AtomicUsize::new(0));
        let counter_c = counter.clone();
        unit_b.watch(TagOuter(0, 0), move |_| {
            let counter_cc = counter_c.clone();
            Box::pin(async move {
                counter_cc.fetch_add(1, Ordering::AcqRel);
                Ok(())
            })
        })?;
        let mut join_set = JoinSet::new();
        join_set.spawn(async move {
            let mut i = 0;
            while i < COUNT {
                match unit_a.alter(TagInner(0), format!("A_{i}")).await {
                    Ok(_) => {
                        i += 1;
                    }
                    Err(e) => tracing::error!("{e}"),
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            anyhow::Ok(())
        });
        join_set.spawn(async move {
            for _ in 0..100 {
                let _barrier_1 = barriers.add_barrier();
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                let _barrier_2 = barriers.add_barrier();
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                let _barrier_3 = barriers.add_barrier();
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            Ok(())
        });
        join_set.join_all().await;
        assert_eq!(COUNT, counter.load(Ordering::Acquire));
        settle().await;
        Ok(())
    }
}
