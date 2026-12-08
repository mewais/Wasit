//! Agent settings: per-scope override layers merged over what the agent CLI already has.
//!
//! - [`layer`]: the stored override format ([`OverrideLayer`], [`LayerScope`], [`ItemOverride`],
//!   [`AutomaticItem`]).
//! - [`effective`]: the merged result with provenance ([`EffectiveConfig`]).
//! - [`merge()`]: base items + ordered layers + automatic items → [`EffectiveConfig`]; asks the
//!   driver's [`ConfigRenderer`](crate::ConfigRenderer) what it cannot honour.
//!
//! Merge order is broadest first: base → layers in the given order → automatic (locked).
//! Within a layer, items apply in order. Env is last-writer-wins per key, extra instructions
//! concatenate, disallowed tools union. Serialized shapes are the stored format.

mod effective;
mod layer;
mod merge;

#[cfg(test)]
mod fixture_tests;
#[cfg(test)]
mod tests;

pub use crate::{HostId, SessionId};
pub use effective::{
    Contribution, EffectiveConfig, EffectiveItem, IgnoredOverride, ItemState, Provenance,
};
pub use layer::{
    AutomaticItem, ItemOverride, ItemValue, LayerScope, OverrideAction, OverrideLayer,
};
pub use merge::merge;
