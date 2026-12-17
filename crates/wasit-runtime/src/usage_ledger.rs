//! A session's usage across process generations.
//!
//! The snapshot shows two views: the whole conversation (`usage`, `usage_by_model`: every
//! generation, subagents included) and this run (`run_usage`, `run_usage_by_model`: the current
//! generation, since the last start). Drivers report their CLI's own counters, which either start
//! at zero in every process or count the conversation's lifetime ([`UsageBasis`]). The ledger
//! turns each report into both views:
//!
//! - this run = the report minus what the driver's counters stood at when the generation
//!   started (zero for a per-process counter or a new conversation; the previous generation's
//!   last report for a lifetime counter of the same conversation);
//! - overall = the overall figures when the generation started + this run.
//!
//! So nothing is carried twice, and both views keep `Σ by_model.cost == total.cost` whenever the
//! driver's report does. Everything here is reduced from journaled events, so a replay rebuilds
//! it exactly.

use std::collections::{BTreeMap, HashMap};

use wasit_core::{ModelUsage, ResumeMode, Usage, UsageBasis};

use crate::wire::SessionSnapshot;

/// A total with its per-model breakdown.
#[derive(Debug, Clone, Default, PartialEq)]
struct Tally {
    total: Usage,
    by_model: BTreeMap<String, ModelUsage>,
}

#[derive(Debug, Clone)]
pub(crate) struct UsageLedger {
    basis: UsageBasis,
    /// The overall figures when the current generation started.
    base: Tally,
    /// The driver's counters when the current generation started.
    offset: Tally,
    /// The driver's counters as last reported in this generation (the start figure of the next
    /// generation of the same conversation, for a lifetime counter).
    last: Tally,
}

impl UsageLedger {
    pub(crate) fn new(basis: UsageBasis) -> Self {
        UsageLedger {
            basis,
            base: Tally::default(),
            offset: Tally::default(),
            last: Tally::default(),
        }
    }

    /// A process generation starts with `resume`: this run starts from zero.
    pub(crate) fn begin_generation(&mut self, resume: &ResumeMode, snap: &mut SessionSnapshot) {
        self.base = Tally {
            total: snap.usage.clone(),
            by_model: snap.usage_by_model.clone(),
        };
        let same_conversation = matches!(resume, ResumeMode::Resume(_) | ResumeMode::Continue);
        self.offset = match self.basis {
            UsageBasis::Conversation if same_conversation => self.last.clone(),
            _ => Tally::default(),
        };
        self.last = self.offset.clone();
        snap.run_usage = Usage::default();
        snap.run_usage_by_model.clear();
    }

    /// A turn's cumulative report. A report without figures is not a reading (the CLI said
    /// nothing) and changes nothing. Without a per-model breakdown the whole report is the
    /// session's `model`'s (an empty key while the model is unknown), so the views still add up.
    pub(crate) fn report(
        &mut self,
        total: &Usage,
        per_model: &HashMap<String, ModelUsage>,
        model: Option<&str>,
        snap: &mut SessionSnapshot,
    ) {
        if *total == Usage::default() {
            return;
        }
        let by_model = if per_model.is_empty() {
            BTreeMap::from([(model.unwrap_or_default().to_string(), model_row(total))])
        } else {
            per_model
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        };
        self.last = Tally {
            total: total.clone(),
            by_model,
        };
        self.publish(snap);
    }

    /// A live cost reading between turns' reports, on the same counter. It only ever raises the
    /// cost (a reading without a cost, or a lower one, is not newer spend); the rise is the
    /// session's current `model`'s until the turn's report breaks it down.
    pub(crate) fn live_cost(&mut self, cost: f64, model: Option<&str>, snap: &mut SessionSnapshot) {
        let rise = cost - self.last.total.cost_usd;
        if rise <= 0.0 {
            return;
        }
        self.last.total.cost_usd = cost;
        self.last
            .by_model
            .entry(model.unwrap_or_default().to_string())
            .or_default()
            .cost_usd += rise;
        self.publish(snap);
    }

    fn publish(&self, snap: &mut SessionSnapshot) {
        let run = Tally {
            total: usage_since(&self.last.total, &self.offset.total),
            by_model: self
                .last
                .by_model
                .iter()
                .filter_map(|(m, now)| {
                    let used = match self.offset.by_model.get(m) {
                        Some(start) => row_since(now, start),
                        None => now.clone(),
                    };
                    (used != ModelUsage::default()).then(|| (m.clone(), used))
                })
                .collect(),
        };
        let mut overall = self.base.clone();
        add_usage(&mut overall.total, &run.total);
        for (m, used) in &run.by_model {
            add_row(overall.by_model.entry(m.clone()).or_default(), used);
        }
        snap.usage = overall.total;
        snap.usage_by_model = overall.by_model;
        snap.run_usage = run.total;
        snap.run_usage_by_model = run.by_model;
    }
}

fn model_row(u: &Usage) -> ModelUsage {
    ModelUsage {
        input_tokens: u.input_tokens,
        output_tokens: u.output_tokens,
        cost_usd: u.cost_usd,
        estimated: false,
    }
}

// A lifetime counter below its start figure has not caught up with what earlier generations
// counted yet (Kilo before its stored spend is seeded): it has used nothing new, field by field.

fn usage_since(now: &Usage, start: &Usage) -> Usage {
    Usage {
        input_tokens: now.input_tokens.saturating_sub(start.input_tokens),
        output_tokens: now.output_tokens.saturating_sub(start.output_tokens),
        cache_read_tokens: now
            .cache_read_tokens
            .saturating_sub(start.cache_read_tokens),
        cache_creation_tokens: now
            .cache_creation_tokens
            .saturating_sub(start.cache_creation_tokens),
        cost_usd: (now.cost_usd - start.cost_usd).max(0.0),
    }
}

fn row_since(now: &ModelUsage, start: &ModelUsage) -> ModelUsage {
    ModelUsage {
        input_tokens: now.input_tokens.saturating_sub(start.input_tokens),
        output_tokens: now.output_tokens.saturating_sub(start.output_tokens),
        cost_usd: (now.cost_usd - start.cost_usd).max(0.0),
        estimated: now.estimated,
    }
}

fn add_usage(into: &mut Usage, u: &Usage) {
    into.input_tokens += u.input_tokens;
    into.output_tokens += u.output_tokens;
    into.cache_read_tokens += u.cache_read_tokens;
    into.cache_creation_tokens += u.cache_creation_tokens;
    into.cost_usd += u.cost_usd;
}

fn add_row(into: &mut ModelUsage, u: &ModelUsage) {
    into.input_tokens += u.input_tokens;
    into.output_tokens += u.output_tokens;
    into.cost_usd += u.cost_usd;
    into.estimated |= u.estimated;
}
