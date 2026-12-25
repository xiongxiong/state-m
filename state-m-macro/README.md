# state-m-macro

Procedural macros used by [`state-m`](https://crates.io/crates/state-m).

The crate provides the `StateTag` derive and a set of function-like macros that generate the arity-specific reader operators used internally by `state-m`.

> **Use `state-m`, not this crate, in applications.** `state-m` re-exports the `StateTag` derive. The function-like macros are implementation details, are not re-exported by `state-m`, and generate code that depends on `state-m` internals. Depend on `state-m-macro` directly only when working on the macro itself.

## Installation

```toml
[dependencies]
state-m = "1.0"
```

`state-m` 1.0 depends on `state-m-macro` 1.0; keep the two versions in sync when using the macro crate directly.

## Deriving `StateTag`

Add the derive to an enum. Every variant must have a `#[state_tag(...)]` attribute whose `assoc` entry names the state value type for that variant.

```rust
use state_m::*;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, StateTag)]
pub enum Tag {
    #[state_tag(assoc = String, label = format!("inner_{}", self.0))]
    Inner(usize),

    #[state_tag(assoc = String, label = "outer")]
    Outer,
}
```

For each variant, the derive creates a **tag struct** in the same module:

```rust
TagInner(0) // tuple variant: field types and visibility are preserved, fields are public
TagOuter    // unit variant
```

Application code passes these tag structs to `state-m`; the enum remains the private key type inside `StateMachine`.

### What is generated

For `Inner(usize)` above, the derive emits roughly:

```rust
pub struct TagInner(pub usize);

impl StateTag for TagInner {
    type Value = String;
    const HIDDEN: bool = false;
    const RECORD: bool = true;
}

impl core::fmt::Debug for TagInner { /* format!("inner_{}", self.0) */ }
impl From<TagInner> for Tag { /* Tag::Inner(value.0) */ }
impl TryFrom<Tag> for TagInner {
    type Error = &'static str;
    /* succeeds only for Tag::Inner */
}
impl KeyIsTag<TagInner> for Tag {
    fn predicate(&self) -> bool { matches!(self, Tag::Inner(_)) }
}
```

The `Debug` label is what appears in `debug_state()`, the generated tag struct names, and tracing logs. Without `label`, it is the generated type name (for example `TagInner`).

## Attribute reference

`#[state_tag(...)]` accepts these entries:

| Entry | Value | Required | Default | Meaning |
|---|---|---|---|---|
| `assoc` | type | **yes** | — | associated state value type, exposed as `StateTag::Value` |
| `label` | expression | no | generated type name | `Debug` text; the expression evaluates on the generated tag struct (`self.0`, `self.field`, …) |
| `hidden` | bool | no | `false` | omit the tag from `StateMachine::debug_state()` |
| `record` | bool | no | `true` | emit per-change tracing logs for this tag |
| `generics` | `<A, B>` | no | — | include enum generic parameters in unit-variant tag structs |

`generics` is needed only when a unit variant's tag type must carry generic parameters that are not present in its fields. On non-unit variants the type parameters are already inferred from the fields, so the entry is not needed.

### Named fields

```rust
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, StateTag)]
pub enum Tag {
    #[state_tag(assoc = String, label = format!("user_{}", self.name))]
    User { name: String, age: usize },
}
```

generates `TagUser { pub name: String, pub age: usize }`; the label can read `self.name` and `self.age`.

### Generic enums and unit variants

```rust
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, StateTag)]
pub enum Tag<IdI, IdO>
where
    IdI: AsKey + StateTag,
    IdO: AsKey + StateTag,
{
    #[state_tag(assoc = IdI::Value, label = format!("route_{:?}", self.0))]
    Route(IdI),

    // The unit tag type carries both generic parameters via PhantomData.
    #[state_tag(generics = <IdI, IdO>, assoc = (IdI::Value, IdO::Value))]
    UnitRoute,
}
```

- `assoc` may depend on generic parameters (`IdI::Value`), which requires `IdI: StateTag` in the enum's `where` clause.
- `generics` on a unit variant makes the generated struct generic (`TagUnitRoute<IdI, IdO>`) so that a single tag type can represent the association.

## Required derives

The enum is the key type used by `StateMachine`, so it must satisfy `AsKey`: derive

```rust
#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
```

in addition to `StateTag`. The associated value types must satisfy `AsState` when used as handles:
`'static + Clone + Debug + Default + PartialEq + Send + Sync`.

The generated code refers to `StateTag` and `KeyIsTag` unqualified, so import the crate prelude at the derive site:

```rust
use state_m::*;
```

## Restrictions and diagnostics

- **Enums only.** Deriving on a struct or union is rejected with a spanned compile error: `StateTag can only be derived for enums.` A single tag type is expressed as a single-variant enum.
- Every variant must carry a `#[state_tag(...)]` attribute with `assoc`.
- Unknown entries, malformed values, and missing `assoc` are reported at the offending token; errors from multiple variants are combined into one compile pass.
- Tag struct names are `{EnumName}{VariantName}`; variant names must therefore be unique within the enum (Rust already guarantees this).
- Generated tag struct fields are public; the struct itself uses the enum's visibility. The enum itself normally stays private to the component.
- `hidden` and `record` are per variant; the `record` default is `true`.

## Function-like macros (internal)

`state-m-macro` also exports the macros that generate the 2..=10 arity APIs of `state-m`:

| Macro family | Generated API |
|---|---|
| `influx_reader!(N)` | `influx_reader_N` |
| `watch_sm!(N)`, `watch_decl!(N)`, `watch_impl!(N)` | `watch_N` |
| `merge_reader_sm!(N)`, `merge_reader_decl!(N)`, `merge_reader_impl!(N)` | `merge_reader_N` |
| `split_reader_sm!(N)`, `split_reader_decl!(N)`, `split_reader_impl!(N)` | `split_reader_N` |
| `watch_group_sm!(N)`, `watch_group_decl!(N)`, `watch_group_impl!(N)` | `watch_group_N` |
| `merge_group_sm!(N)`, `merge_group_decl!(N)`, `merge_group_impl!(N)` | `merge_group_N` |

`N` must be greater than 1. `state-m` expands each family for `2..=10`. The generated code uses private `state-m` types and accessors, so these macros are not a stable user-facing API and are not re-exported by `state-m`.

## License

MIT.
