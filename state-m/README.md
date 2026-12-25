# state-m

Typed state distribution and management for async Rust components.

`state-m` separates who owns a piece of state from who reacts to it. A **source** owns a value and accepts updates; any number of **readers** receive synchronized copies with timestamps. Readers can be transformed, split, merged, grouped and watched, and sources can be paused with stop-the-world gates.

Tags are not strings or integers: an enum variant becomes a tag type whose associated state type is checked at compile time. You cannot pass a `String` tag where an `usize` value is expected.

## Highlights

- **Typed tags** — one enum variant per handle; each variant declares its state value type. Wrong tag/value combinations fail to compile.
- **Source/reader separation** — only sources mutate; readers are cheap clones with their own cache, channel and timestamp.
- **Change semantics** — `alter`/`amend` emit only real changes; `force` and `touch` override deduplication.
- **Reader algebra** — `derive`, `split_tag_2..10`, `merge_tags_2..10`, `influx_readers_2..10`, and per-tag-type group variants.
- **Watchers** — `watch`, `watch_2..10`, `watch_group`, `watch_group_2..10`.
- **Stop-the-world** — `Door`, `Barriers`, and custom `AsPassCheck` gates. `wait_open` is lost-wakeup safe.
- **Lazy bridges and liveness** — conversion/merge/split tasks start on first consumption; `Reader::is_closed` reports dead producers and `add_reader` rejects them.
- **Debuggability** — human-readable labels, `hidden`, `record`, and structured `debug_state()`.

## Installation

Requires Rust 2024 edition (Rust 1.85+) and a Tokio runtime for state mutation, reader registration and task spawning.

```toml
[dependencies]
state-m = "1.0"
tokio = { version = "1", features = ["macros", "rt-multi-thread", "sync", "time"] }
anyhow = "1" # if you use watch callbacks
```

## Quick start

```rust
use state_m::*;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, StateTag)]
pub enum Tag {
    #[state_tag(assoc = String, label = format!("inner_{}", self.0))]
    Inner(usize),
    #[state_tag(assoc = String, label = "outer")]
    Outer,
}

#[derive(Clone, Debug, Default)]
pub struct Unit {
    state_machine: StateMachine<Tag>,
}

impl HasStateMachine for Unit {
    type K = Tag;

    fn state_machine(&self) -> &StateMachine<Self::K> {
        &self.state_machine
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let producer = Unit::default();
    producer.add_source(TagInner(0), 16, None).await?;
    producer.alter(TagInner(0), "hello".into()).await?;

    let consumer = Unit::default();
    consumer
        .add_reader(TagOuter, producer.reader(TagInner(0))?)
        .await?;
    assert_eq!("hello", consumer.value(TagOuter)?);

    producer.wait_alter(TagInner(0), "world".into()).await?;
    assert_eq!("world", consumer.value(TagOuter)?);

    let _token = consumer
        .watch(TagOuter, |(tag, change)| {
            Box::pin(async move {
                println!("{tag:?}: {:?}", change.cur().value);
                Ok(())
            })
        })?;
    Ok(())
}
```

What the derive generated:

- the enum `Tag` is the key type stored in `StateMachine`;
- each variant also produces a **tag struct** used by the API: `TagInner(usize)` and `TagOuter`;
- `TagInner` carries `Value = String` and a `Debug` label; `TagOuter` is a unit struct.

`StateMachine<Tag>` is cheap to clone and `Default` creates an empty machine.

## Mental model

| Concept | Meaning |
|---|---|
| `Tag` enum (`K`) | identity of handles; `Hash + Eq + Ord + Send + Sync` |
| generated tag (`TagInner`, `TagOuter`) | the value you pass to APIs; its type carries `Value` |
| source | owns the state; `add_source`, then `alter`/`amend`/`force`/`touch` |
| reader | read-only stream of `State<Value>`; can be added to any machine |
| handle | a source or reader registered under a tag in a machine |

The derive creates, for each variant, a tag struct named `{Enum}{Variant}`. All handles in one state machine must use different tag values.

A source is the only writer for its tag. Calling `alter`/`amend` through a reader handle returns `StateChangeError::StateReadOnly`.

## Mutating state

| Method | Emits when | Notes |
|---|---|---|
| `alter(tag, value)` | value differs from current | regular update |
| `force(tag, value)` | always | emits even for an equal value |
| `touch(tag)` | always | keeps the value, emits a `touch` event |
| `amend(tag, f)` | result differs | update from the current value |
| `cmp_alter(tag, value, expected)` | expected matches current, then value differs | mismatch returns `CompareFailure` |
| `cmp_amend(tag, f, expected)` | expected matches current, then result differs | same comparison rule |
| `wait_*` variants | same as above | additionally wait for delivery, see below |

Deduplication compares `PartialEq` on the value. `touch` and `force` are the escape hatches: watchers receive them as `StateChange::Change` where the current and old values may be equal.

Every state carries a timestamp:

```rust
let state: State<String> = producer.state(TagInner(0))?;
println!("{} @ {}", state.value, state.timestamp);
```

Reading APIs: `value(tag)`, `state(tag)`, `reader(tag)`, `debug_state()`, `keys()`, `tags::<T>()`, `has_handle`, `count_handles`, `is_source`, `del_handle`.

## Watching

```rust
let token = consumer
    .watch(TagOuter, |(tag, change)| {
        Box::pin(async move {
            // old() == cur() for touch events.
            println!(
                "{tag:?}: {:?} -> {:?}",
                change.old().value,
                change.cur().value
            );
            Ok(())
        })
    })?;

token.cancel(); // stop the watcher
```

- `watch(tag, f)` watches one tag.
- `watch_2..watch_10(tag0, tag1, ..., f)` watches up to ten heterogeneous tags; the callback receives each tag with its `StateChange` (`UnChange` for tags that did not emit).
- `watch_group::<T, _>(f)` watches **all tags of type `T`**; the callback receives `Vec<(T, StateChange<T::Value>)>`, again with `UnChange` for unchanged members.
- `watch_group_2..10(f)` does the same for up to ten tag types at once.
- Callback errors are logged and do not propagate to the producer.

## Reader algebra

### Transform

```rust
let len = producer
    .reader(TagInner(0))?
    .derive_by(|s: String| s.len());
let len_async = producer
    .reader(TagInner(0))?
    .derive_by_async(|s: String| async move { s.len() });
```

`derive::<U>()` uses `U: From<S>`.

### Split

```rust
let (upper, lower) = producer
    .split_tag_2(TagInner(0), |s: String| (s.to_uppercase(), s.to_lowercase()))?;
// Add each output under a tag whose Value matches String.
consumer.add_reader(TagOuter, upper).await?;
```

`split_tag_2..10(tag, f)` turns one event into 2..10 readers. The output capacity is inherited from the input handle.

### Merge and influx

```rust
// Merge the latest values of several handles in the same machine.
let merged = producer
    .merge_tags_2(TagInner(0), TagInner(1), 16, |a: String, b: String| {
        format!("{a}/{b}")
    })?;

// Influx events from independent readers (possibly from other machines).
let influx = influx_readers_2(
    producer.reader(TagInner(0))?.derive_by(|s: String| s.len()),
    producer.reader(TagInner(1))?.derive_by(|s: String| s.len()),
    16,
);
```

- `merge_tags_2..10` takes **tags** in one machine, reads their latest states, and computes a new value.
- `influx_readers_2..10` takes **readers** and forwards their events without a combiner.
- `merge_grp_tags::<T, _, _>(capacity, f)` merges all handles of one tag type; the callback receives `Vec<(T, T::Value)>`.
- `merge_grp_tags_2..10(capacity, f)` merges several tag types, with one group vector per type.
- `StateMachine::influx_grp_tags::<T>(capacity)` forwards events of every handle of one tag type.
- `influx_grp_readers(Vec<Reader<T>>, capacity)` merges a collection of readers into one.
- `watch_group` completes the group family for callbacks.

All arity-suffixed operators exist for `2..=10`.

### Choosing an operator

| Need | Operator |
|---|---|
| change value type | `derive_by` / `derive_by_async` |
| one event, several outputs | `split_tag_2..10` |
| latest values of several tags | `merge_tags_2..10` |
| latest values of every tag of one type | `merge_grp_tags` |
| combine events from independent readers | `influx_readers_2..10` / `influx_grp_readers` |
| callback on one tag | `watch` |
| callback on several tags | `watch_2..10` |
| callback on every tag of one type | `watch_group` |

## Stop-the-world gates

A `pass_check` is applied before a source commits a change, and again when readers consume it. A closed gate pauses the source and its readers.

### Door (binary gate)

```rust
use state_m::*;
use std::sync::Arc;

let producer = Unit::default();
let door = Arc::new(Door::new());
producer
    .add_source(TagInner(0), 16, Some(vec![door.clone()]))
    .await?;

door.close();

// This update and deliveries are paused until the door opens.
let open_door = door.clone();
tokio::spawn(async move {
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    open_door.open();
});
producer.wait_alter(TagInner(0), "released".into()).await?;
```

`Door::close()` blocks; `Door::open()` releases all waiters.

### Barriers (hold until every guard is dropped)

```rust
let barriers = Arc::new(Barriers::new());
producer
    .add_source(TagInner(0), 16, Some(vec![barriers.clone()]))
    .await?;

let guard = barriers.add_barrier().unwrap();
// ... state stays paused ...
drop(guard); // the last guard opens the gate
```

- `Barriers::new()` is open when no guard exists.
- `add_barrier()` returns `Some(guard)`; hold the guard for as long as state must stay blocked.

### Custom gates

`Door` and `Barriers` implement `AsPassCheck`:

```rust
pub trait AsPassCheck: Debug {
    fn is_open(&self) -> bool;
    fn notified(&self) -> tokio::sync::futures::Notified<'_>;
}
```

If you write your own wait loop, register the notification **before** checking the state, or use the provided helper:

```rust
use std::sync::Arc;

let gate: Arc<dyn AsPassCheck + Send + Sync> = Arc::new(my_gate);
wait_open(gate.as_ref()).await;
producer
    .add_source(TagInner(0), 16, Some(vec![gate]))
    .await?;
```

`wait_open` uses `Notified::enable()` and re-checks the state, avoiding the classic lost-wakeup race. Do not implement `is_open()`-then-`notified().await` manually.

## Semantics and guarantees

- **Sync vs async**: `derive*`, `split_tag_*`, `merge_tags_*`, `influx_readers_*`, `merge_grp_tags*`, `influx_grp_tags` and watcher registration return `Result` directly. `add_source`, `add_reader`, state mutations (`alter`, `amend`, `force`, `touch`, `cmp_*`) and all `wait_*` variants remain `async`. Watcher registration spawns immediately and needs an active runtime; lazy reader constructors do not spawn until consumed.
- **Delivery**: each reader has a broadcast channel with its own capacity. Slow readers that lag skip messages (with a `Lagged` warning) and continue from a later state.
- **Timestamps**: `State::timestamp` is created with the change. At reader initialization, events queued before the latest upstream state are skipped by timestamp, so the cache never rolls back through stale events.
- **Lazy startup**: readers returned by `derive*`, `split_tag_*`, `merge_tags_*`, `influx_readers_*`, `merge_grp_tags*` start their bridge on first consumption (for example `add_reader`). Events emitted before that are not replayed. Derived readers compute their initial value from the current upstream state; aggregating readers keep `Default` until their first event.
- **Liveness and re-attaching**: a lazy bridge stays alive while at least one `Reader` clone exists, even if every subscribed handle was removed. Removing a handle with `del_handle` does **not** close the reader; the same reader can be attached again later with `add_reader`. `Reader::is_closed()` reports a source handle/upstream that is permanently gone, or the case where every reader clone was dropped. Single-input bridges close as soon as their input closes; aggregating bridges close once every input is closed. `add_reader` rejects closed readers with `AddHandleError::ChannelClosed`. **A dropped source handle is not recoverable for existing readers**: `add_source` creates a new channel, so construct new readers from the new source instead of trying to reopen old ones. Once an upstream is closed, a bridge that was keeping its upstream channel alive may stay parked until the `Reader` is dropped; `is_closed()` already reports the dead upstream during that period.
- **Waits**: `wait_*` waits until the event has been delivered to every reader currently subscribed to the source, including lazy chains. It does **not** wait for watch callbacks to finish. Wait futures are cancel-safe: dropping one doesn't roll back a change that already committed. There is no built-in timeout; wrap them when a bound is required:

  ```rust
  let result = tokio::time::timeout(
      std::time::Duration::from_millis(100),
      producer.wait_alter(TagInner(0), "next".into()),
  )
  .await;
  match result {
      Ok(res) => res?,
      Err(_) => { /* timed out; no change if the update never committed */ }
  }
  ```

- **Gates + waits**: do not hold a gate guard while calling `wait_*` on readers that depend on that gate; both sides will block. This is the intended stop-the-world behavior, but it can deadlock a naive caller.
- **Cloning**: state values are cloned to every subscriber. Values should be cheap to clone (`Arc`, small structs) for hot paths.

## Errors

| Error | Variants |
|---|---|
| `GetHandleError` | `HandleNotExist`, `TypeNotMatch` |
| `AddHandleError` | `AlreadyExist`, `ChannelClosed`, `InvalidCapacity` |
| `StateChangeError<T, K>` | wraps `GetHandleError` and the handle error: `StateReadOnly`, `CompareFailure`, send/receive errors |
| `TagUsageError` | `DuplicatedTags`, `InvalidCapacity`, nested `GetHandleError` |
| `TagGroupUsageError` | `DuplicatedTagTyps`, `NoTagOfTyp`, `InvalidCapacity`, nested `TagUsageError` |

## Requirements and limitations

- `StateTag` is derived for **enums only**. A single tag type is a single-variant enum.
- Every variant needs `#[state_tag(assoc = ...)]`; `assoc` is mandatory. `label`, `hidden`, `record`, `generics` are optional. `record` defaults to `true` (per-change tracing logs); set `record = false` for hot tags where that logging overhead is unwanted.
- Tag structs are generated as `{Enum}{Variant}` with public fields; the enum itself derives `Clone, Debug, Eq, Hash, PartialEq, PartialOrd, Ord`.
- State types must satisfy `AsState` (`'static + Clone + Debug + Default + PartialEq + Send + Sync`).
- Capacity must be greater than zero. `add_source`, `merge_tags_*`, `influx_grp_tags` (method), `merge_grp_tags`, and `merge_grp_tags_*` return the corresponding `InvalidCapacity` error when given zero; the free helpers `influx_readers_*` and `influx_grp_readers(Vec<Reader<_>>, _)` panic with `capacity must be greater than zero`. `derive*` inherits the upstream capacity, `split_tag_*` inherits the input handle capacity, and the remaining constructors take an explicit capacity.
- The machine is a typed state registry, not an FSM: it does not model transitions or guards. Use it to distribute state, not to encode a statechart.
- Async APIs and lazy bridges require a Tokio runtime.

## License

MIT.
