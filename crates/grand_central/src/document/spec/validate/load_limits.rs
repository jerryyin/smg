//! The load limits of the admissions that are on, and their rate limits,
//! built for the engine that keeps them.
//!
//! An admission under `count-only` judges each request of a band it holds
//! and counts what it would hold. It holds no request. Its load limits are the
//! document's: each load limit's metrics by the names of `has-room`, its limit
//! less the headroom, its reopen mark, the pool of its role and that
//! role's count of sends.
//!
//! An admission under `enforce` holds requests, under a host that says it
//! holds them: the engine keeps the words of its hold beside its load limits
//! ([`Hold`]).
//!
//! What this build does not run is noted by its path, behind the checks
//! of the admissions' shape and of what they ask of a host
//! ([`check_admissions`](super::admission::check_admissions)): a load limit of
//! the `encode` role that names a `sent.` metric, and an admission
//! whose bindings keep two counts of sends on one side.
//!
//! An admission's limits are built here too, each with its budget by the
//! admission's `share` and in its own mode. The words of a load limit are asked
//! of an admission that states one: an admission with no load limit holds no
//! request, reads no pool, and keeps no count of sends.

use std::sync::Arc;

use super::{
    admission::{bands_of, keep_one_tally, profile_of, NO_CAPACITY, UNSET},
    named_term,
    profile::mean_prefill,
    At, Deferred, Named,
};
use crate::{
    document::spec::{
        AdmissionLoadLimit, AdmissionMode, AdmissionQueue, AdmissionRateLimit, AdmissionScheduler,
        BindingAdmission, BindingSpec, PolicySpec, QueueOrder, SpecError,
        MAX_ADMISSION_LOAD_LIMITS, MAX_ADMISSION_QUEUES,
    },
    engine::framework::{
        admission::{put_out, Admitted, BandEntries, BandTerms, Hold, LoadLimitRule},
        limits::Limit,
    },
    load::signals::SignalColumn,
    stages::cost_terms::{Coefficients, CostTerm},
    tracking::dispatch_credit::{DispatchCredit, SentSettings},
};

/// What this build lacks under a load limit of the `encode` role that names
/// a `sent.` metric: no count takes an encoder's send. A load limit of the
/// encoders reads what they report, and only gates.
const ENCODE_LOAD_LIMIT_COUNTS_SENDS: &str =
    "an admission that a binding names, whose load limit of the `encode` role names a `sent.` metric";

/// What this build lacks where two bindings of one admission keep two
/// counts of sends on one side: an admission's load limit reads one count.
const SECOND_TALLY: &str = "an admission that a binding names, whose bindings' profiles of one \
                            side state another `sent_ttl_ms` or `sent_report_delay_ms`";

// The engine keeps as many entries as a scheduler may list queues: a list
// that the shape's check takes is held whole, and no queue of it is
// dropped.
const _: () = assert!(BandEntries::MOST >= MAX_ADMISSION_QUEUES);

// An arrival that may put a request out keeps what it lacks on each load
// limit of its admission: as many as a document may list.
const _: () = assert!(put_out::RULES >= MAX_ADMISSION_LOAD_LIMITS);

/// Whether `binding` names the admission `name`.
fn names(binding: &BindingSpec, name: &str) -> bool {
    matches!(&binding.admission, Some(BindingAdmission::Named(named)) if named == name)
}

/// What the engine keeps of the admissions `spec` turns on, each with the
/// bindings that name it: `None` where it turns none on. An admission that
/// no binding names does nothing. One that states load limits is turned on with
/// them, and one that states rate limits with those: an admission of both is
/// both. `signals` are the document's, resolved.
/// `sent` hands out the count of sends under a profile's two settings: a
/// load limit with a `sent.` metric makes the profiles of its role keep that
/// count, as a `least-cost` with such a term does. A load limit that names a
/// signal, among its metrics or as its limit, has the engine keep the
/// document's signals ([`Admitted::name_signals`]).
/// `reads_share` is the host's word of an admission's `share`: for a
/// host that reads none each hold is built at the whole share, and each
/// limit's budget with the limit's whole amount, whatever the document
/// states. Such a host counts for every gateway at once.
///
/// # Errors
///
/// A name of a load limit's metrics that reads neither a field of this build
/// nor a signal the document declares, and a limit that is neither a finite
/// number above zero nor such a signal.
pub(super) fn admitted_of(
    spec: &PolicySpec,
    signals: &[SignalColumn],
    mut sent: impl FnMut(SentSettings) -> Arc<DispatchCredit>,
    reads_share: bool,
    deferred: &mut Deferred,
) -> Result<Option<Admitted>, SpecError> {
    let max_age = spec.view.max_report_age_ms;
    let max_age_micros = max_age.map_or(u64::MAX, |ms| ms.saturating_mul(1000));
    let mut admitted = Admitted::new(spec.bindings.len(), max_age_micros);
    let (mut any, mut reads) = (false, false);
    for (name, admission) in &spec.admissions {
        let bindings = spec.bindings.iter().enumerate();
        let named: Vec<_> = bindings
            .filter(|(_, binding)| names(binding, name))
            .collect();
        // An admission that a binding names is on.
        let Some((_, first)) = named.first() else {
            continue;
        };
        let at = At::new(format!("admissions.{name}"));
        let load_limited = !admission.load_limits.is_empty();
        for (place, binding) in &named {
            let path = || format!("bindings[{place}].admission");
            // A load limit reads one count of sends a side: the first
            // binding's.
            if load_limited && !keep_one_tally(first, binding, &spec.profiles) {
                deferred.note(path(), SECOND_TALLY);
            }
        }
        let listed = admission.load_limits.values().map(Vec::len).sum();
        let mut rules = Vec::with_capacity(listed);
        for (side, index, load_limit) in admission.load_limits_listed() {
            let at = At::new(format!("{}.load_limits.{side}[{index}]", at.0));
            let mut terms = Vec::with_capacity(load_limit.metrics.len());
            let mut signal_terms = Vec::new();
            // The multiplier of the load limit's own metric, which the names'
            // one resolver does not know: the shape's check took the name
            // for this load limit, or refused it.
            let mut uncached = 0.0;
            for (place, metric) in load_limit.metrics.iter().enumerate() {
                let (written, multiplier) = (metric.name.as_str(), metric.multiplier);
                if written == AdmissionLoadLimit::UNCACHED_TOKENS {
                    uncached = multiplier;
                    continue;
                }
                let at = At::new(format!("{}.metrics[{place}]", at.0));
                match named_term(signals, &at, "name", written)? {
                    Named::Field(term) => terms.push((term, multiplier)),
                    Named::Signal(signal) => signal_terms.push((written, signal, multiplier)),
                }
            }
            // The signals add up in the order of their names, as the map of
            // `has-room` hands them, whatever order the list writes. The
            // same terms added in another order can end a step apart, on
            // the other side of a ceiling.
            signal_terms.sort_unstable_by_key(|&(written, ..)| written);
            // The shape's check refused a load limit that leaves its limit
            // out. Under a signal the limit is one: each worker's value
            // scales the load limit's bound.
            let limit = load_limit.limit.as_ref();
            let limit = limit.ok_or_else(|| at.bad("limit", UNSET, NO_CAPACITY))?;
            let (capacity, by_signal) = super::profile::capacity_of(limit, signals, &at, "limit")?;
            reads |= !signal_terms.is_empty() || by_signal.is_some();
            // A decode worker prefills nothing: a request is sized whole on
            // a load limit of the decodes, and a decode's send counts whole.
            // The load limit's own term reads the side's whole tokens there,
            // one count with `sent.tokens`, and the first pool alone keeps
            // the tokens left to prefill.
            if side == "decode" && uncached != 0.0 {
                let whole = terms
                    .iter_mut()
                    .find(|(term, _)| matches!(term, CostTerm::SentTokens));
                match whole {
                    Some((_, coefficient)) => *coefficient += uncached,
                    None => terms.push((CostTerm::SentTokens, uncached)),
                }
                uncached = 0.0;
            }
            let counts = terms.iter().any(|(term, _)| term.reads_sent());
            if side == "encode" && counts {
                deferred.note(at.field("metrics"), ENCODE_LOAD_LIMIT_COUNTS_SENDS);
                continue;
            }
            // The side's count of sends, under the two settings of the
            // profile the first binding names for the side: whole sends.
            let profile = profile_of(first, side).and_then(|name| spec.profiles.get(name));
            let settings = profile.map(|profile| SentSettings {
                ttl_ms: profile.sent_ttl_ms,
                report_delay_ms: profile.sent_report_delay_ms,
                uncached_floor: None,
                credits_text: false,
            });
            let pool = LoadLimitRule::pool_of(side);
            let tally = settings.filter(|_| counts).map(&mut sent);
            // The side's count for the load limit's own term: the same two
            // settings, under the floor of that profile's mean prefill.
            // A send stands there at the tokens left to prefill, a send of
            // text too. So it is no profile's count: one that credits
            // under the same floor leaves a send of text whole.
            let left = profile.filter(|_| uncached != 0.0).map(|profile| {
                sent(SentSettings {
                    ttl_ms: profile.sent_ttl_ms,
                    report_delay_ms: profile.sent_report_delay_ms,
                    uncached_floor: Some(mean_prefill(profile)),
                    credits_text: true,
                })
            });
            // The admissions' own count beside the side's, under the same
            // two settings: it takes the send of a pick that a sessions
            // rule keeps from the profile, which the side's count does not.
            // It stands whatever the bindings say of such a rule. So a spec
            // that drops the rule keeps the sends counted under it, and a
            // pick kept under an earlier spec is counted at its send.
            let beside = tally.as_ref().or(left.as_ref());
            rules.push(LoadLimitRule {
                pool,
                loads: terms.iter().any(|(term, _)| term.reads_load()),
                terms: Coefficients::of(&terms),
                // The engine keeps both percents as shares, each one step to
                // its open side: no share that the same digits write leaves
                // a worker more room or clears a load limit earlier.
                bound: (1.0 - headroom_share(load_limit.headroom_percent)) * capacity,
                reopen: reopen_share(load_limit.reopen_at_percent),
                untold: beside.map(|count| admitted.untold_count(pool, count)),
                sent: tally,
                uncached,
                left,
                signals: signal_terms
                    .into_iter()
                    .map(|(_, signal, multiplier)| (signal, multiplier))
                    .collect(),
                capacity: by_signal,
            });
        }
        let places = || named.iter().map(|(place, _)| *place);
        if !admission.rate_limits.is_empty() {
            // A host that counts for every gateway at once reads no share:
            // each budget there is the limit's whole amount.
            let share = if reads_share { admission.share } else { 1.0 };
            let built = |limit: &AdmissionRateLimit| {
                let [(_, requests), (_, tokens), kinds @ ..] = limit.amounts();
                let kinds = kinds.map(|(_, amount)| amount);
                let enforces = limit.mode == AdmissionMode::Enforce;
                let seconds = limit.burst_s;
                let limit = Limit::new(limit.by, requests, tokens, share);
                let limit = limit.with_kinds(kinds, share).bursting(seconds);
                limit.enforcing(enforces)
            };
            admitted.limit(
                name,
                admission.rate_limits.iter().map(built).collect(),
                places(),
            );
        }
        // The shape's check refused an admission with a load limit that
        // states no scheduler. An admission with no load limit states no
        // scheduler, and builds no hold.
        if let (true, Some(scheduler)) = (load_limited, &admission.scheduler) {
            let share = if reads_share { admission.share } else { 1.0 };
            let (bands, hold) = hold_of(scheduler, share);
            admitted.admit(name, bands, rules, hold, places());
        }
        any = true;
    }
    // A load limit that names a signal reads each worker's named values, which
    // are made under the document's whole list of signals.
    if reads {
        admitted.name_signals(signals);
    }
    Ok(any.then_some(admitted))
}

/// The share of a reopen percent that the engine keeps: the percent's
/// quotient by 100, one number up, and 1 at the most. A crossed load limit
/// clears at this share times its ceiling, and a share that stands a step
/// low holds a whole mark under itself: 0.29 times 100 is a step under 29,
/// where a load limit would clear at 28.
///
/// No share that the same digits write stands over this one. Such a share
/// is the number nearest to its text; the percent is the number nearest to
/// that text's hundredfold; the quotient is the number nearest to the
/// percent's hundredth. In steps of the share the three roundings move it
/// by 0.5, 0.64 and 0.5 at the most: under two steps together, so the share
/// stands one step over the quotient at the most.
///
/// A load limit so never clears later than under such a share. It can
/// clear one request earlier, and only where that share's mark stood a
/// step under a whole number.
fn reopen_share(percent: f64) -> f64 {
    (percent / 100.0).next_up().min(1.0)
}

/// The share of a headroom percent that the engine keeps: the percent's
/// quotient by 100, one number down, and 0 at the least. It mirrors
/// [`reopen_share`]: no share that the same digits write stands under this
/// one, so a worker's ceiling never stands under that share's. A worker
/// can take one request more, and only where that ceiling stood a step
/// under a whole number: a limit of 90 less 30 percent is 63, where the
/// share 0.3 left a step under 63. A headroom of 0 stays 0, and the whole
/// limit stands.
fn headroom_share(percent: f64) -> f64 {
    (percent / 100.0).next_down().max(0.0)
}

/// What the engine keeps of the scheduler of an admission's hold: the
/// range of bands the admission holds, and the hold's words at `share`.
///
/// The held range runs from the lowest queue's least band to the highest
/// queue's last one: the queues' ranges make one range. The cap over all
/// queues is the scheduler's own, or the sum of the queues' sizes, which
/// the shape's check holds to the cap's kind of number.
///
/// The hold keeps one size and one wait of its own, which a held band
/// reads where no entry names it. A queue that says nothing more than
/// those two gives no entry: it reserves nothing, does not age, is `fifo`,
/// states no right to put a request out, its size is the cap and its wait
/// is the hold's own, the longest among such queues. So a scheduler of one
/// such queue is kept in the forms of a hold with no entry, and a ticket of
/// its bands reads none. Every other queue gives one entry, with its own
/// words.
///
/// A queue's right to put a request out (`can_preempt`) acts where the
/// admission holds: under `count-only` every request is placed, and nobody
/// is put out.
///
/// The shape's check refused a scheduler that leaves a word with no
/// default out: each such word is read here with one that holds nothing.
fn hold_of(scheduler: &AdmissionScheduler, share: f64) -> ((i32, i32), Hold) {
    let queues = &scheduler.queues;
    let ends = queues.iter().map(bands_of);
    let bands = ends.fold((i32::MAX, i32::MIN), |(least, most), (min, max)| {
        (least.min(min), most.max(max))
    });
    let retry = scheduler.retry_after_s.as_ref();
    let least = retry.and_then(|retry| retry.min).unwrap_or(1);
    let most = retry.and_then(|retry| retry.max).unwrap_or(least);
    let queue_size = u16::try_from(scheduler.cap()).unwrap_or(u16::MAX);
    let plain = |queue: &&AdmissionQueue| {
        queue.reserved_share == 0.0
            && queue.starvation_threshold_ms.is_none()
            && queue.order.unwrap_or_default() == QueueOrder::Fifo
            && queue.size == Some(queue_size)
            && !queue.can_preempt
    };
    let waits = |queue: &AdmissionQueue| queue.timeout_ms;
    let own = queues.iter().filter(plain).filter_map(waits).max();
    let longest = queues.iter().filter_map(waits).max();
    let entry = |queue: &AdmissionQueue| BandTerms {
        bands: bands_of(queue),
        queue_timeout_ms: queue.timeout_ms.unwrap_or(0),
        starvation_threshold_ms: queue.starvation_threshold_ms.unwrap_or(0),
        queue_size: queue.size.unwrap_or(0),
        queue_order: queue.order.unwrap_or_default(),
        reserved_share: queue.reserved_share,
    };
    let gives_entry = |queue: &&AdmissionQueue| !(plain(queue) && queue.timeout_ms == own);
    let enforce = scheduler.mode == AdmissionMode::Enforce;
    let entries = BandEntries::of(queues.iter().filter(gives_entry).map(entry));
    let rights = queues.iter().filter(gives_entry);
    let rights = rights.map(|queue| queue.can_preempt && enforce);
    let hold = Hold {
        enforce,
        share,
        queue_timeout_ms: own.or(longest).unwrap_or(0),
        queue_size,
        retry_after_s: (least, most.max(least)),
        entries: entries.putting_out(rights),
    };
    (bands, hold)
}

#[cfg(test)]
#[path = "../../../../tests/unit/document/spec/validate/load_limits/queues.rs"]
mod queues;

#[cfg(test)]
#[path = "../../../../tests/unit/document/spec/validate/load_limits/tests.rs"]
mod tests;
