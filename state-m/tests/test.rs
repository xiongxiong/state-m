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
    #[state_tag(generics = <IdI, IdO>, assoc = (IdI::Value, IdO::Value) label = format!("uni_route_i"))]
    UniRouteI,
    #[state_tag(generics = <IdI, IdO>, assoc = (IdI::Value, IdO::Value) label = format!("uni_route_o"))]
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
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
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
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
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
        unit_b
            .watch(TagOuterEx2(OuterEx2::default()), move |_| {
                let count = count_b_c.clone();
                Box::pin(async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })
            })
            .await?;
        let count_c_c = count_c.clone();
        unit_c
            .watch(TagOuterEx2(OuterEx2::default()), move |_| {
                let count = count_c_c.clone();
                Box::pin(async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    Ok(())
                })
            })
            .await?;

        // Touch events are not deduplicated, so a second bridge would make
        // every watcher observe the event twice.
        unit_a.wait_touch(TagInner(0)).await?;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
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
    async fn test_derived_reader_closed_when_bridge_exits() -> Result<()> {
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

        unit_b.del_handle(&TagOuterEx2(OuterEx2::default()))?;
        // Let the dropped handle release its receiver, then emit an event: the
        // bridge finds no receiver, exits and marks itself closed.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        unit_a.wait_alter(TagInner(0), "hello".into()).await?;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(probe.is_closed());

        let unit_c = Unit::<TagInner, TagInner>::new("C");
        let res = unit_c
            .add_reader(TagOuterEx2(OuterEx2::default()), probe)
            .await;
        assert!(matches!(res, Err(AddHandleError::ChannelClosed(..))));
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_reader_starts_lazily_and_closes() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        unit.add_source(TagInner(0), 10, None).await?;
        unit.add_source(TagInner(1), 10, None).await?;
        let merged = unit
            .merge_reader_2(TagInner(0), TagInner(1), 10, |a, b| {
                format!("[{a}] + [{b}]")
            })
            .await?;
        let probe = merged.clone();

        // No consumer: the bridge must not start, so an event neither kills it
        // nor marks it closed.
        unit.wait_alter(TagInner(0), "pre".into()).await?;
        assert!(!probe.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b.add_reader(TagOuter(0, 0), merged).await?;
        unit.wait_alter(TagInner(0), "hello".into()).await?;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!("[hello] + []", unit_b.value(TagOuter(0, 0))?);

        // Once every consumer is gone the bridge exits and reports closed.
        unit_b.del_handle(&TagOuter(0, 0))?;
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        unit.wait_alter(TagInner(0), "bye".into()).await?;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(probe.is_closed());
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_reader_closed_when_upstream_sm_dropped() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagInner(1), 10, None).await?;
        let merged = unit_a
            .merge_reader_2(TagInner(0), TagInner(1), 10, |a, b| format!("{a}{b}"))
            .await?;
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
    async fn test_split_reader_closed_when_upstream_sm_dropped() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let (reader_new, reader_len) = unit_a
            .split_reader_2(TagInner(0), |v: String| (format!("NEW_{v}"), v.len()))
            .await?;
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
    async fn test_merge_group_closed_when_upstream_sm_dropped() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagOuter(0, 0), 10, None).await?;
        let group = unit_a
            .merge_group::<TagInner, _, _>(10, |states: Vec<(TagInner, String)>| {
                states[0].1.clone()
            })
            .await?;
        let grouped = unit_a
            .merge_group_2::<TagInner, TagOuter, String, _>(
                10,
                |a: Vec<(TagInner, String)>, b: Vec<(TagOuter, String)>| {
                    format!("{}:{}", a[0].1, b[0].1)
                },
            )
            .await?;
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
        let merged = influx_reader_2(reader_0.clone(), reader_1.clone(), 10);
        let grouped = influx_group(vec![reader_0, reader_1], 10);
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
    async fn test_merge_group_starts_lazily() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        unit.add_source(TagInner(0), 10, None).await?;
        unit.add_source(TagInner(1), 10, None).await?;
        let merged = unit
            .merge_group::<TagInner, _, _>(10, |states: Vec<(TagInner, String)>| {
                states
                    .iter()
                    .map(|(_, v)| v.clone())
                    .collect::<Vec<_>>()
                    .join("+")
            })
            .await?;
        let probe = merged.clone();

        unit.wait_alter(TagInner(0), "hello".into()).await?;
        assert!(!probe.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b.add_reader(TagOuter(0, 0), merged).await?;
        assert_eq!("", unit_b.value(TagOuter(0, 0))?);
        unit.wait_alter(TagInner(1), "world".into()).await?;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!("hello+world", unit_b.value(TagOuter(0, 0))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_merge_group_sm_starts_lazily() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        unit.add_source(TagInner(0), 10, None).await?;
        unit.add_source(TagOuter(0, 0), 10, None).await?;
        let merged = unit
            .merge_group_2::<TagInner, TagOuter, String, _>(
                10,
                |a: Vec<(TagInner, String)>, b: Vec<(TagOuter, String)>| {
                    format!("{}:{}", a[0].1, b[0].1)
                },
            )
            .await?;
        let probe = merged.clone();

        unit.wait_alter(TagInner(0), "hello".into()).await?;
        assert!(!probe.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b.add_reader(TagOuter(0, 1), merged).await?;
        unit.wait_alter(TagInner(0), "world".into()).await?;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!("world:", unit_b.value(TagOuter(0, 1))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_influx_group_sm_starts_lazily() -> Result<()> {
        init_tracing();
        let unit = Unit::<TagInner, TagInner>::new("A");
        unit.add_source(TagInner(0), 10, None).await?;
        let merged = unit.influx_group::<TagInner>(10).await?;
        let probe = merged.clone();

        unit.wait_alter(TagInner(0), "hello".into()).await?;
        assert!(!probe.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b.add_reader(TagOuter(0, 0), merged).await?;
        unit.wait_alter(TagInner(0), "world".into()).await?;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!("world", unit_b.value(TagOuter(0, 0))?);
        Ok(())
    }

    #[tokio::test]
    async fn test_influx_reader_starts_lazily() -> Result<()> {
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
        let merged = influx_reader_2(reader_0, reader_1, 10);

        unit_a.wait_alter(TagInner(0), "hello".into()).await?;
        assert_eq!(0, mapped.load(Ordering::SeqCst));
        assert!(!merged.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b.add_reader(TagOuter(0, 0), merged).await?;
        assert_eq!("", unit_b.value(TagOuter(0, 0))?);
        unit_a.wait_alter(TagInner(0), "world".into()).await?;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!("from_0 | world", unit_b.value(TagOuter(0, 0))?);
        assert_eq!(1, mapped.load(Ordering::SeqCst));
        Ok(())
    }

    #[tokio::test]
    async fn test_influx_group_starts_lazily() -> Result<()> {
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
        let merged = influx_group(vec![reader_0, reader_1], 10);

        unit_a.wait_alter(TagInner(0), "hello".into()).await?;
        assert_eq!(0, mapped.load(Ordering::SeqCst));
        assert!(!merged.is_closed());

        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b.add_reader(TagOuter(0, 0), merged).await?;
        unit_a.wait_alter(TagInner(0), "world".into()).await?;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert_eq!("from_0 | world", unit_b.value(TagOuter(0, 0))?);
        assert_eq!(1, mapped.load(Ordering::SeqCst));
        Ok(())
    }

    #[tokio::test]
    async fn test_split_reader_starts_lazily() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let (reader_new, reader_len) = unit_a
            .split_reader_2(TagInner(0), |v: String| (format!("NEW_{v}"), v.len()))
            .await?;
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
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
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
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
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
        unit_b
            .watch_2(TagOuter(0, 0), TagOuter(0, 1), |sc_0, sc_1| {
                Box::pin(async move {
                    tracing::info!("sc_0 -- {sc_0:?}, sc_1 -- {sc_1:?}");
                    return Err(anyhow::anyhow!("error happened"));
                })
            })
            .await?;
        for i in 0..10 {
            unit_a.alter(TagInner(0), format!("A_{i}")).await?;
            unit_a.alter(TagInner(1), format!("B_{i}")).await?;
        }
        tracing::info!("state_machine: unit_a\n{:?}", unit_a.state_machine);
        tracing::info!("state_machine: unit_b\n{:?}", unit_b.state_machine);
        unit_b.del_handle(&TagOuter(0, 0))?;
        unit_a.wait_alter(TagInner(0), "C".into()).await?;
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        unit_a.wait_alter(TagInner(0), "D".into()).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_influx_reader() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagInner(1), 10, None).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        let reader_0 = unit_a.reader(TagInner(0))?;
        let reader_1 = unit_a.reader(TagInner(1))?;
        let reader_m = influx_reader_2(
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
    async fn test_influx_group() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagInner(1), 10, None).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        let reader_0 = unit_a.reader(TagInner(0))?;
        let reader_1 = unit_a.reader(TagInner(1))?;
        let reader_m = influx_group(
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
    async fn test_merge() -> Result<()> {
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
        let reader_2 = unit_b
            .merge_reader_2(TagOuter(0, 0), TagOuter(0, 1), 10, |a, b| {
                format!("merged [{}] and [{}]", a, b)
            })
            .await?;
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
    async fn test_merge_group() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        unit_a.add_source(TagInner(1), 10, None).await?;
        let reader = unit_a
            .merge_group::<TagInner, _, _>(10, |states| {
                states
                    .iter()
                    .fold("".into(), |init, item| format!("{init}, {}", item.1))
            })
            .await?;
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
    async fn test_split() -> Result<()> {
        init_tracing();
        let unit_a = Unit::<TagInner, TagInner>::new("A");
        unit_a.add_source(TagInner(0), 10, None).await?;
        let unit_b = Unit::<TagInner, TagInner>::new("B");
        unit_b
            .add_reader(TagOuter(0, 0), unit_a.reader(TagInner(0))?)
            .await?;
        let (reader_1, reader_2) = unit_b
            .split_reader_2(TagOuter(0, 0), |ref v| (format!("NEW_{}", v), v.len()))
            .await?;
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

    #[tokio::test]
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
        unit_b
            .watch(TagOuter(0, 0), move |_| {
                let counter_cc = counter_c.clone();
                Box::pin(async move {
                    counter_cc.fetch_add(1, Ordering::AcqRel);
                    Ok(())
                })
            })
            .await?;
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
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        Ok(())
    }

    #[tokio::test]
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
        unit_b
            .watch(TagOuter(0, 0), move |_| {
                let counter_cc = counter_c.clone();
                Box::pin(async move {
                    counter_cc.fetch_add(1, Ordering::AcqRel);
                    Ok(())
                })
            })
            .await?;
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
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        Ok(())
    }
}
