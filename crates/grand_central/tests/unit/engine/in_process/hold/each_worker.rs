//! The cases of a load limit that judges each worker by itself. A request
//! of a queued priority waits only while every worker of its role is
//! overloaded, and one waiting request goes for each worker that has room.
//! A worker has room again as soon as its load stands under its limit.

use std::collections::HashMap;

use smg_worker::{load::state::one_rank_load_reqs_only, worker::WorkerLoadResponse};

use super::*;
use crate::engine::in_process::task::tests::{monitor, settle, spawned};

/// One report a worker, under the worker's address.
type Reports = HashMap<String, WorkerLoadResponse>;

/// The queued requests at which a host's load monitor marks a worker
/// overloaded: the threshold built in.
const OVERLOADED_AT: i32 = 8;

/// The load limits of the role of a request that one worker answers. This
/// function and [`limit`] write a load limit as the spec reads it: no case
/// writes one itself.
fn single(limits: &[Value]) -> Value {
    json!(limits)
}

/// One load limit: `limit` for each worker, on the sum of `metrics`. It
/// reopens at the limit itself: a worker has room again as soon as its
/// load stands under it.
fn limit(limit: u64, metrics: &[&str]) -> Value {
    let mut used = json!({});
    for &name in metrics {
        used[name] = json!(1);
    }
    json!({ "used": used, "capacity_per_worker": limit, "reopen": 1 })
}

/// `document` whose reports stay fresh for a minute.
fn fresh(mut document: PolicySpec) -> PolicySpec {
    document.view.max_report_age_ms = Some(60_000);
    document
}

/// The engine of the preset `round_robin` under an admission that holds
/// every priority under zero, with `load_limits` and room for 8 tickets.
fn engine_of(load_limits: Value) -> &'static InProcess {
    hosted(&fresh(holding(stock("round_robin"), 1, load_limits, 8)))
}

/// One report a worker of the list, sampled now: `report` makes the one of
/// the worker at each place from that place's entry of `loads`.
fn stating<T>(loads: &[T], report: impl Fn(&T) -> WorkerLoadResponse) -> Reports {
    let sampled_at = Some(tokio::time::Instant::now().into_std());
    let stated = loads.iter().map(report).enumerate();
    stated
        .map(|(at, mut report)| {
            report.sampled_at = sampled_at;
            (url(at), report)
        })
        .collect()
}

/// One report a worker of `list`, sampled now: the worker at each place
/// states that many queued and running requests. Each worker is marked as
/// a host's load monitor marks it at a report: overloaded at
/// [`OVERLOADED_AT`] queued requests. A stock profile passes over a worker
/// so marked.
fn stating_queued_and_running(list: &[Arc<dyn Worker>], loads: &[(i32, i32)]) -> Reports {
    for (worker, &(queued, _)) in list.iter().zip(loads) {
        let _changed = worker.set_overloaded(queued >= OVERLOADED_AT);
    }
    stating(loads, |&(queued, running)| {
        let mut report = one_rank_load_reqs_only(queued, 0.0, 0.0);
        report.loads[0].num_running_reqs = running;
        report
    })
}

/// [`stating_queued_and_running`] where no worker runs a request.
fn stating_queued(list: &[Arc<dyn Worker>], queued: &[i32]) -> Reports {
    let loads: Vec<_> = queued.iter().map(|&queued| (queued, 0)).collect();
    stating_queued_and_running(list, &loads)
}

/// One report a worker of the list, sampled now: the worker at each place
/// states that many resident tokens, and no request.
fn stating_tokens(tokens: &[i64]) -> Reports {
    stating(tokens, |&tokens| {
        let mut report = one_rank_load_reqs_only(0, 0.0, 0.0);
        report.loads[0].num_resident_tokens = Some(tokens);
        report
    })
}

/// Four workers stand under a limit of 8 requests each, queued or sent
/// since their report. Two report 12 queued requests and two report 4. A
/// request of a queued priority passes, for two workers have room, and its
/// profile places it on one of them. So does the next.
#[tokio::test(start_paused = true)]
async fn a_request_passes_where_a_worker_has_room_and_goes_to_such_a_worker() {
    let engine = engine_of(single(&[limit(8, &["load.queued", "sent.requests"])]));
    let list = pool(4);
    let members = PublishedList::new(Arc::clone(&list));
    let (_feed, channel) = monitor(&stating_queued(&list, &[12, 12, 4, 4]));
    engine.set_loads(channel);
    let task = spawned(engine.run()).await;
    let place = || {
        let request = request(-100, 0, None, WorkerLists::Single(members.lent()));
        engine.place(&request)
    };
    // On main the request waits: the four loads add up to four limits.
    for _ in 0..2 {
        let mut placed = place().expect("a worker has room");
        assert!(
            Arc::ptr_eq(&placed.worker, &list[2]) || Arc::ptr_eq(&placed.worker, &list[3]),
            "a worker with room"
        );
        placed.sent(Side::Single);
    }
    task.abort();
}

/// Four workers stand at their limit of 8, and four requests wait on
/// tickets. Then the third worker reports 7. One worker has room, so one
/// request goes: the first in line. It is placed on that worker, and its
/// send brings the worker to its limit again. Nobody else goes.
#[tokio::test(start_paused = true)]
async fn one_request_goes_where_one_worker_has_room() {
    let engine = engine_of(single(&[limit(8, &["load.queued", "sent.requests"])]));
    let list = pool(4);
    let members = PublishedList::new(Arc::clone(&list));
    let (feed, channel) = monitor(&stating_queued(&list, &[8, 8, 8, 8]));
    engine.set_loads(channel);
    let task = spawned(engine.run()).await;
    let place = |ticket: Option<Ticket>| {
        let request = request(-100, 0, ticket, WorkerLists::Single(members.lent()));
        engine.place(&request)
    };
    let waits = |answer: Result<_, Unplaced>| match answer.map(|_| ()) {
        Err(Unplaced::Held(ticket)) => ticket,
        other => panic!("every worker is overloaded: {other:?}"),
    };
    let turned = |ticket: Ticket| engine.tickets.turned_for(ticket.id, MODEL, 1);
    let tickets = [(); 4].map(|()| waits(place(None)));

    feed.publish(&stating_queued(&list, &[8, 8, 7, 8]));
    settle().await;
    // On main nobody goes until the four loads add up to 28 or less.
    assert_eq!(
        tickets.map(turned),
        [true, false, false, false],
        "one worker has room: one request goes"
    );
    assert_eq!(engine.turn(tickets[0]).await, Turn::Now);
    let mut placed = place(Some(tickets[0])).expect("its turn came");
    assert!(
        Arc::ptr_eq(&placed.worker, &list[2]),
        "the worker that has room"
    );
    placed.sent(Side::Single);
    assert_eq!(
        [tickets[1], tickets[2], tickets[3]].map(turned),
        [false, false, false],
        "the worker stands at its limit again: nobody goes"
    );
    task.abort();
}

/// A spec that writes no `reopen_at_percent` reads 100: a worker has room
/// again as soon as its load stands under its limit. Two workers run 20
/// requests each under a limit of 20, and two requests wait. A report of
/// 20 again leaves both workers overloaded. At 19 the first worker has
/// room and one request goes, though 19 stands over nine tenths of 20.
#[tokio::test(start_paused = true)]
async fn a_worker_under_its_limit_again_takes_a_request_with_no_rest() {
    let engine = engine_of(single(&[limit(20, &["load.running", "sent.requests"])]));
    let list = pool(2);
    let members = PublishedList::new(Arc::clone(&list));
    let (feed, channel) = monitor(&stating_queued_and_running(&list, &[(0, 20), (0, 20)]));
    engine.set_loads(channel);
    let task = spawned(engine.run()).await;
    let place = |ticket: Option<Ticket>| {
        let request = request(-100, 0, ticket, WorkerLists::Single(members.lent()));
        engine.place(&request)
    };
    let waits = |answer: Result<_, Unplaced>| match answer.map(|_| ()) {
        Err(Unplaced::Held(ticket)) => ticket,
        other => panic!("every worker is overloaded: {other:?}"),
    };
    let turned = |ticket: Ticket| engine.tickets.turned_for(ticket.id, MODEL, 1);
    let tickets = [(); 2].map(|()| waits(place(None)));

    feed.publish(&stating_queued_and_running(&list, &[(0, 20), (0, 20)]));
    settle().await;
    assert_eq!(
        tickets.map(turned),
        [false, false],
        "a load at the limit is overloaded"
    );
    feed.publish(&stating_queued_and_running(&list, &[(0, 19), (0, 20)]));
    settle().await;
    // On main nobody goes until the two loads add up to 36 or less.
    assert_eq!(
        tickets.map(turned),
        [true, false],
        "19 stands under 20: one request goes"
    );
    assert_eq!(engine.turn(tickets[0]).await, Turn::Now);
    let placed = place(Some(tickets[0])).expect("its turn came");
    drop(placed);
    task.abort();
}

/// One waiting request goes for each worker that has room, and the next
/// when that one has been placed. Four workers stand at their limit of 8,
/// and six requests wait. While no worker has room nobody goes. Then two
/// workers report an empty queue: two requests go, not six, though the two
/// workers have room for sixteen. The first is placed and sent, and the
/// third goes. The second is placed and given up ahead of its send, and
/// the fourth goes.
#[tokio::test(start_paused = true)]
async fn one_turn_goes_out_for_each_worker_that_has_room() {
    let engine = engine_of(single(&[limit(8, &["load.queued", "sent.requests"])]));
    let list = pool(4);
    let members = PublishedList::new(Arc::clone(&list));
    let (feed, channel) = monitor(&stating_queued(&list, &[8, 8, 8, 8]));
    engine.set_loads(channel);
    let task = spawned(engine.run()).await;
    let place = |ticket: Option<Ticket>| {
        let request = request(-100, 0, ticket, WorkerLists::Single(members.lent()));
        engine.place(&request)
    };
    let waits = |answer: Result<_, Unplaced>| match answer.map(|_| ()) {
        Err(Unplaced::Held(ticket)) => ticket,
        other => panic!("every worker is overloaded: {other:?}"),
    };
    let turned = |ticket: Ticket| engine.tickets.turned_for(ticket.id, MODEL, 1);
    let tickets = [(); 6].map(|()| waits(place(None)));

    feed.publish(&stating_queued(&list, &[8, 8, 8, 8]));
    settle().await;
    assert_eq!(
        tickets.map(turned),
        [false; 6],
        "no worker has room: nobody goes"
    );
    feed.publish(&stating_queued(&list, &[0, 0, 8, 8]));
    settle().await;
    // On main all six go here: their role stands 16 requests under its limits.
    assert_eq!(
        tickets.map(turned),
        [true, true, false, false, false, false],
        "two workers have room: two requests go"
    );
    assert_eq!(engine.turn(tickets[0]).await, Turn::Now);
    let mut placed = place(Some(tickets[0])).expect("its turn came");
    assert!(
        Arc::ptr_eq(&placed.worker, &list[0]) || Arc::ptr_eq(&placed.worker, &list[1]),
        "a worker with room"
    );
    placed.sent(Side::Single);
    assert_eq!(
        [tickets[1], tickets[2], tickets[3]].map(turned),
        [true, true, false],
        "one was placed: the next goes"
    );
    assert_eq!(engine.turn(tickets[1]).await, Turn::Now);
    let given_up = place(Some(tickets[1])).expect("its turn came");
    drop(given_up);
    assert_eq!(
        [tickets[2], tickets[3], tickets[4], tickets[5]].map(turned),
        [true, true, false, false],
        "a turn given up frees the next"
    );
    task.abort();
}

/// A worker is overloaded where it stands over any one limit of its role.
/// Two workers stand under two limits: 4 requests running or sent, and 8
/// queued. The first reports 9 queued: it is over the second limit alone,
/// and the other worker takes the request. Then the other reports 4
/// running. Each worker is over one of its limits, so the next request
/// waits.
#[tokio::test(start_paused = true)]
async fn a_worker_over_one_of_two_limits_takes_nothing_while_another_takes_the_request() {
    let engine = engine_of(single(&[
        limit(4, &["load.running", "sent.requests"]),
        limit(8, &["load.queued"]),
    ]));
    let list = pool(2);
    let members = PublishedList::new(Arc::clone(&list));
    let (feed, channel) = monitor(&stating_queued_and_running(&list, &[(9, 1), (2, 1)]));
    engine.set_loads(channel);
    let task = spawned(engine.run()).await;
    let place = || {
        let request = request(-100, 0, None, WorkerLists::Single(members.lent()));
        engine.place(&request)
    };
    let mut placed = place().expect("the second worker has room");
    assert!(
        Arc::ptr_eq(&placed.worker, &list[1]),
        "the worker under both limits"
    );
    placed.sent(Side::Single);

    feed.publish(&stating_queued_and_running(&list, &[(9, 1), (2, 4)]));
    settle().await;
    // On main this request passes: neither limit is reached by the loads' sum.
    let waits = place().map(|_| ());
    assert!(
        matches!(waits, Err(Unplaced::Held(_))),
        "each worker is over one of its limits: {waits:?}"
    );
    task.abort();
}

/// A limit in tokens opens the same way. Two workers hold 200,000 resident
/// tokens each under a limit of 200,000, and two requests of 150 tokens
/// wait. A report of 200,000 again leaves both workers overloaded. At
/// 199,999 the first worker has room and one request goes. Room is yes or
/// no: the request's 150 tokens play no part.
#[tokio::test(start_paused = true)]
async fn a_limit_in_tokens_opens_as_soon_as_a_worker_stands_under_it() {
    let tokens = limit(200_000, &["load.resident_tokens", "sent.tokens"]);
    let engine = engine_of(single(&[tokens]));
    let members = PublishedList::new(pool(2));
    let (feed, channel) = monitor(&stating_tokens(&[200_000, 200_000]));
    engine.set_loads(channel);
    let task = spawned(engine.run()).await;
    let ids = [7_u32; 150];
    let place = |ticket: Option<Ticket>| {
        let prompt = Prompt {
            tokens: Some(&ids[..]),
            ..Prompt::NONE
        };
        engine.place(&PlaceRequest {
            prompt,
            ..request(-100, 0, ticket, WorkerLists::Single(members.lent()))
        })
    };
    let waits = |answer: Result<_, Unplaced>| match answer.map(|_| ()) {
        Err(Unplaced::Held(ticket)) => ticket,
        other => panic!("every worker is overloaded: {other:?}"),
    };
    let turned = |ticket: Ticket| engine.tickets.turned_for(ticket.id, MODEL, 1);
    let tickets = [(); 2].map(|()| waits(place(None)));

    feed.publish(&stating_tokens(&[200_000, 200_000]));
    settle().await;
    assert_eq!(
        tickets.map(turned),
        [false, false],
        "a load at the limit is overloaded"
    );
    feed.publish(&stating_tokens(&[199_999, 200_000]));
    settle().await;
    // On main nobody goes until the two loads add up to 360,000 or less.
    assert_eq!(
        tickets.map(turned),
        [true, false],
        "one token under its limit: one request goes"
    );
    assert_eq!(engine.turn(tickets[0]).await, Turn::Now);
    let placed = place(Some(tickets[0])).expect("its size plays no part");
    drop(placed);
    task.abort();
}
