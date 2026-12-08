//! The cases of a load limit that reads a reported value across a pushed
//! spec, fed by the engine's own task.

use std::collections::HashMap;

use smg_worker::{load::state::one_rank_load_reqs_only, worker::WorkerLoadResponse};

use super::*;
use crate::engine::in_process::task::tests::{keep_with, monitor, settle, spawned, take_hand_over};

/// One report a worker of the list, sampled now: the worker at each place
/// states that many running requests.
fn stating(runs: &[i32]) -> HashMap<String, WorkerLoadResponse> {
    let sampled_at = Some(tokio::time::Instant::now().into_std());
    let report = |&runs: &i32| {
        let mut report = WorkerLoadResponse {
            sampled_at,
            ..one_rank_load_reqs_only(0, 0.0, 0.0)
        };
        report.loads[0].num_running_reqs = runs;
        report
    };
    let stated = runs.iter().map(report).enumerate();
    stated.map(|(at, report)| (url(at), report)).collect()
}

/// The cases' load limit: what each worker reports as running, and what
/// this host sent it since. Two requests a worker.
fn running_and_sent() -> Value {
    json!([{ "used": { "sent.requests": 1, "load.running": 1 }, "capacity_per_worker": 2 }])
}

/// `document` whose reports stay fresh for a minute.
fn fresh(mut document: PolicySpec) -> PolicySpec {
    document.view.max_report_age_ms = Some(60_000);
    document
}

/// A request right behind a pushed spec is judged on the last report. The
/// later spec's load limits count no worker until a request asks a list of
/// the model, and that ask reads each worker its report of the snapshot the
/// engine's task keeps at hand: the one its host published before the push.
/// So the request has room where that report leaves room, with no report
/// and no upkeep between the push and the request. The load limit then
/// reads the report's figure and the sends behind it, the one sent before
/// the push among them.
#[tokio::test(start_paused = true)]
async fn a_request_right_behind_a_pushed_spec_is_judged_on_the_last_report() {
    // Two workers of two requests each: the load limit's ceiling is four.
    let document = |number| fresh(holding(stock("round_robin"), number, running_and_sent(), 8));
    let engine = hosted(&document(1));
    let list = pool(2);
    let members = PublishedList::new(Arc::clone(&list));
    // The last report before the push: one request runs, on the first worker.
    let (feed, channel) = monitor(&stating(&[1, 0]));
    engine.set_loads(channel);
    let task = spawned(engine.run()).await;
    let place = || {
        let request = request(-100, 0, None, WorkerLists::Single(members.lent()));
        engine.place(&request)
    };
    let mut before = place().expect("room beside the one that runs");
    before.sent(Side::Single);
    assert_eq!(held(engine), (vec![2.0], 0), "the report's one and a send");

    engine
        .apply(validated(&document(2)))
        .expect("a number above the standing");
    assert_eq!(
        held(engine).0,
        Vec::<f64>::new(),
        "no request asked the later load limits yet"
    );
    let mut behind = place().expect("judged on the report from before the push");
    behind.sent(Side::Single);
    assert_eq!(
        held(engine),
        (vec![3.0], 0),
        "the report's one, the send from before the push and this one"
    );
    // The ceiling is that report's workers': one more fits, and the next waits.
    let last = place().expect("the fourth part");
    let waits = place().map(|_| ());
    assert!(
        matches!(waits, Err(Unplaced::Held(_))),
        "the load limit is full: {waits:?}"
    );
    drop((before, behind, last, feed));
    task.abort();
}

/// Behind a spec that read no load report the same holds. The task kept no
/// snapshot under that spec: no decision of it read one. The push that
/// turns a load limit on takes the newest snapshot of the host's channel
/// itself. So a request right behind it finds the report published before
/// the push, with no upkeep between the two. The load limit reads the
/// report's figure beside the request's own send, and hands out the room
/// that report leaves.
#[tokio::test(start_paused = true)]
async fn behind_a_spec_that_read_no_report_a_request_is_judged_on_the_last_report() {
    let mut plain = stock("round_robin");
    plain.generation = 1;
    let engine = hosted(&plain);
    let list = pool(2);
    let members = PublishedList::new(Arc::clone(&list));
    // The last report before the push: one request runs, on the first worker.
    let (feed, channel) = monitor(&stating(&[1, 0]));
    engine.set_loads(channel);
    let task = spawned(engine.run()).await;
    let place = || {
        let request = request(-100, 0, None, WorkerLists::Single(members.lent()));
        engine.place(&request)
    };

    // Two workers of two requests each: the load limit's ceiling is four.
    let later = fresh(holding(stock("round_robin"), 2, running_and_sent(), 8));
    engine
        .apply(validated(&later))
        .expect("a number above the standing");
    let mut behind = place().expect("judged on the report from before the push");
    behind.sent(Side::Single);
    assert_eq!(
        held(engine),
        (vec![2.0], 0),
        "the report's one and this send"
    );
    // The ceiling is that report's workers': two more fit, and the next waits.
    let more = [place(), place()].map(|placed| placed.expect("a part the report leaves"));
    let waits = place().map(|_| ());
    assert!(
        matches!(waits, Err(Unplaced::Held(_))),
        "the load limit is full: {waits:?}"
    );
    drop((behind, more, feed));
    task.abort();
}

/// A spec that comes in force while the engine's task tells a snapshot is
/// handed none, and a request right behind it reads no report: its load
/// limit counts no worker, and the request waits on a ticket. The task
/// keeps its snapshot behind the telling, and tells it once more there. So
/// the later spec's load limit reads the report at the end of the task's
/// step, and the ticket's turn comes with no publication and no upkeep
/// between.
#[tokio::test(start_paused = true)]
async fn a_request_held_inside_the_tasks_step_gets_its_turn_at_the_steps_end() {
    let mut plain = stock("round_robin");
    plain.generation = 1;
    let engine = hosted(&plain);
    let list = pool(2);
    let members = PublishedList::new(Arc::clone(&list));
    // The last report: one request runs, on the first worker.
    let (feed, channel) = monitor(&stating(&[1, 0]));
    let mut own = channel.clone();
    engine.set_loads(channel);
    let task = spawned(engine.run()).await;
    let place = |ticket: Option<Ticket>| {
        let request = request(-100, 0, ticket, WorkerLists::Single(members.lent()));
        engine.place(&request)
    };

    // Two workers of two requests each. Late in the telling the later spec
    // finds no snapshot at hand, and its request waits.
    let later = fresh(holding(stock("round_robin"), 2, running_and_sent(), 8));
    let mut held = None;
    keep_with(engine, &mut own, || {
        let applied = engine.apply(validated(&later));
        applied.expect("a number above the standing");
        let waits = place(None).map(|_| ());
        let Err(Unplaced::Held(ticket)) = waits else {
            panic!("no report inside the step: {waits:?}");
        };
        held = Some(ticket);
    });
    let ticket = held.expect("the request waited inside the step");
    assert!(
        engine.tickets.turned_for(ticket.id, MODEL, 1),
        "told once more at the step's end: its turn came"
    );
    assert_eq!(engine.turn(ticket).await, Turn::Now);
    let placed = place(Some(ticket)).expect("the report leaves room");
    drop((placed, feed));
    task.abort();
}

/// The same holds on a channel that the task takes just now. A spec that
/// comes in force between the taking and the task's first keep of the
/// channel is handed none, and the task tells its first snapshot once more
/// behind its store. A request that asked its workers late in the first
/// telling read no report: its turn comes at the step's end. The case
/// makes the task's step by hand, and spawns no task.
#[tokio::test(start_paused = true)]
async fn a_request_held_inside_a_new_channels_first_step_gets_its_turn_at_its_end() {
    let mut plain = stock("round_robin");
    plain.generation = 1;
    let engine = hosted(&plain);
    let list = pool(2);
    let members = PublishedList::new(Arc::clone(&list));
    // The last report: one request runs, on the first worker.
    let (feed, channel) = monitor(&stating(&[1, 0]));
    let mut own = channel.clone();
    engine.set_loads(channel);
    let place = |ticket: Option<Ticket>| {
        let request = request(-100, 0, ticket, WorkerLists::Single(members.lent()));
        engine.place(&request)
    };

    // The task's taking of the channel, the spec that comes in force
    // behind it, and then the task's first keep.
    take_hand_over(engine);
    let later = fresh(holding(stock("round_robin"), 2, running_and_sent(), 8));
    let applied = engine.apply(validated(&later));
    applied.expect("a number above the standing");
    let mut held = None;
    keep_with(engine, &mut own, || {
        let waits = place(None).map(|_| ());
        let Err(Unplaced::Held(ticket)) = waits else {
            panic!("no report ahead of the store: {waits:?}");
        };
        held = Some(ticket);
    });
    let ticket = held.expect("the request waited inside the step");
    assert!(
        engine.tickets.turned_for(ticket.id, MODEL, 1),
        "told once more at the step's end: its turn came"
    );
    assert_eq!(engine.turn(ticket).await, Turn::Now);
    let placed = place(Some(ticket)).expect("the report leaves room");
    drop((placed, feed));
}

/// The task's second telling leaves a worker that holds a report of
/// another snapshot than the one kept before. Inside the task's step a
/// spec comes in force, and a request of it waits with no report. The
/// host then reads a newer snapshot itself, as a request that gives one
/// of its own has it read: every worker is full. The task's snapshot,
/// borrowed earlier, says that none is. Told once more at the step's end,
/// it leaves the newer reports, and the ticket waits on. Its turn comes
/// at the next report that leaves room.
#[tokio::test(start_paused = true)]
async fn the_tasks_second_telling_leaves_a_worker_that_holds_a_report() {
    let mut plain = stock("round_robin");
    plain.generation = 1;
    let engine = hosted(&plain);
    let list = pool(2);
    let members = PublishedList::new(Arc::clone(&list));
    // The task's snapshot: no request runs.
    let (feed, channel) = monitor(&stating(&[0, 0]));
    let (mut own, reader) = (channel.clone(), channel.clone());
    engine.set_loads(channel);
    let task = spawned(engine.run()).await;
    let place = |ticket: Option<Ticket>| {
        let request = request(-100, 0, ticket, WorkerLists::Single(members.lent()));
        engine.place(&request)
    };

    // Two workers of two requests each. Inside the step the later spec
    // finds no snapshot at hand, and its request waits. A newer snapshot,
    // read behind that, says that every worker is full. Its sample stands
    // a millisecond behind the first one's: every telling leaves a report
    // of the sample held, so two snapshots of one instant would prove
    // nothing here.
    let later = fresh(holding(stock("round_robin"), 2, running_and_sent(), 8));
    let mut held = None;
    settle().await;
    keep_with(engine, &mut own, || {
        let applied = engine.apply(validated(&later));
        applied.expect("a number above the standing");
        let waits = place(None).map(|_| ());
        let Err(Unplaced::Held(ticket)) = waits else {
            panic!("no report inside the step: {waits:?}");
        };
        held = Some(ticket);
        feed.publish(&stating(&[2, 2]));
        let full = Arc::clone(&reader.borrow());
        engine.reported(&full, tokio::time::Instant::now().into_std());
    });
    let ticket = held.expect("the request waited inside the step");
    assert!(
        !engine.tickets.turned_for(ticket.id, MODEL, 1),
        "the newer reports stand: every worker is full"
    );

    settle().await;
    feed.publish(&stating(&[1, 0]));
    settle().await;
    assert!(
        engine.tickets.turned_for(ticket.id, MODEL, 1),
        "a report that leaves room: its turn came"
    );
    assert_eq!(engine.turn(ticket).await, Turn::Now);
    let placed = place(Some(ticket)).expect("the report leaves room");
    drop((placed, feed));
    task.abort();
}

/// The task's second telling replaces the report of the snapshot that the
/// task kept before. The spec that stands reads load reports, so a
/// snapshot is at hand: no request runs. The task borrows a later one,
/// which says that every worker is full, and inside its step a spec comes
/// in force. A request of it names its workers from the snapshot at hand
/// and is sent. Told once more at the step's end, the task's snapshot
/// takes that report's place, and the next request waits.
#[tokio::test(start_paused = true)]
async fn the_tasks_second_telling_replaces_the_report_of_the_snapshot_kept_before() {
    // Two workers of two requests each, under both specs.
    let document = |number| fresh(holding(stock("round_robin"), number, running_and_sent(), 8));
    let engine = hosted(&document(1));
    let list = pool(2);
    let members = PublishedList::new(Arc::clone(&list));
    // The snapshot the task keeps: no request runs.
    let (feed, channel) = monitor(&stating(&[0, 0]));
    let mut own = channel.clone();
    engine.set_loads(channel);
    let task = spawned(engine.run()).await;
    let place = || {
        let request = request(-100, 0, None, WorkerLists::Single(members.lent()));
        engine.place(&request)
    };

    // A later snapshot, a millisecond behind: every worker is full. The
    // task borrows it, and the later spec comes in force inside the step.
    settle().await;
    feed.publish(&stating(&[2, 2]));
    let mut sent = None;
    keep_with(engine, &mut own, || {
        let applied = engine.apply(validated(&document(2)));
        applied.expect("a number above the standing");
        let mut placed = place().expect("room by the snapshot at hand");
        placed.sent(Side::Single);
        sent = Some(placed);
    });
    let waits = place().map(|_| ());
    assert!(
        matches!(waits, Err(Unplaced::Held(_))),
        "the task's snapshot is read: every worker is full: {waits:?}"
    );
    drop((sent, feed));
    task.abort();
}

/// The task's second telling leaves a report that was read of another
/// snapshot than the one kept before, where the two bear one sample
/// instant too: the load monitor can state a worker's later report under
/// an earlier one's instant. Inside the task's step a spec comes in
/// force, and its first request gives a snapshot of its own, of the kept
/// one's instant: every worker is full, and the request waits. The task's
/// snapshot says that none is. Told once more at the step's end, it
/// leaves the request's reports, and the ticket still waits.
#[tokio::test(start_paused = true)]
async fn the_tasks_second_telling_leaves_a_report_of_the_kept_snapshots_instant() {
    // Two workers of two requests each, under both specs.
    let document = |number| fresh(holding(stock("round_robin"), number, running_and_sent(), 8));
    let engine = hosted(&document(1));
    let members = PublishedList::new(pool(2));
    // Two snapshots of one sample instant: the one the task keeps, where
    // no request runs, and a request's own, where every worker is full.
    let (kept, full) = (stating(&[0, 0]), stating(&[2, 2]));
    let (feed, channel) = monitor(&kept);
    let (_theirs, given) = monitor(&full);
    let given = Arc::clone(&given.borrow());
    let mut own = channel.clone();
    engine.set_loads(channel);
    let task = spawned(engine.run()).await;
    // A request as a controller asks it: it may give a snapshot of its own.
    let ask = |ticket: Option<u64>, loads| {
        let asker = Asker {
            ticket,
            wait_left: None,
            minted_under: 3 << LeaseId::MINTED_UNDER,
            holds: true,
            gateway: GatewayId(7),
            body_tokens: 0,
        };
        let mut asks = Asks::of(stated(), Some(&members));
        asks.request.facts.priority = -100;
        asks.loads = loads;
        let in_force = engine.in_force();
        let front = engine.under(&in_force);
        let decided = front.decide_without_lease_beside(&asks, Some(&asker), Instant::now(), None);
        decided.expect("a decision").0
    };

    // The task's next snapshot, a millisecond behind: no request runs. The
    // task borrows it, and the later spec comes in force inside the step.
    settle().await;
    feed.publish(&stating(&[0, 0]));
    let mut waiting = None;
    keep_with(engine, &mut own, || {
        let applied = engine.apply(validated(&document(2)));
        applied.expect("a number above the standing");
        let waits = ask(None, Some(Arc::clone(&given)));
        let Decision::Queue(queue) = &waits else {
            panic!("the request's snapshot: every worker is full: {waits:?}");
        };
        waiting = Some(queue.ticket);
    });
    let again = ask(waiting, None);
    assert!(
        matches!(again, Decision::Queue(_)),
        "the request's reports stand: the ticket still waits: {again:?}"
    );
    drop(feed);
    task.abort();
}

/// The task's second telling replaces a report the request's snapshot
/// shares with the one the task kept. The other worker keeps the report
/// the request brought. The next request waits.
#[tokio::test(start_paused = true)]
async fn the_tasks_second_telling_replaces_the_kept_report_that_a_requests_snapshot_shares() {
    use smg_worker::{
        common_proto::EngineLoad,
        test_support::{LoadReaders, WorkerMonitor, WorkerRegistry},
    };

    use crate::tracking::DecisionGuard;

    // Two workers of two requests each, under both specs.
    let document = |number| fresh(holding(stock("round_robin"), number, running_and_sent(), 8));
    let engine = hosted(&document(1));
    let list = pool(2);
    let members = PublishedList::new(Arc::clone(&list));
    let registry = Arc::new(WorkerRegistry::new());
    for worker in list.iter() {
        let registered = registry.register(Arc::clone(worker));
        registered.expect("an address of its own");
    }
    let readers = Arc::new(LoadReaders::Aware);
    let monitor = Arc::new(WorkerMonitor::new(registry, readers, 1, false, false));
    let publish = |workers: &[Arc<dyn Worker>], running_requests, received_at| {
        let record = EngineLoad {
            running_requests,
            ..Default::default()
        };
        for worker in workers {
            monitor.apply_pushed_load(worker, 0, &record, received_at);
        }
        monitor.flush_pushed_for_test();
    };
    let now = || tokio::time::Instant::now().into_std();
    let mut own = monitor.subscribe();
    // No request runs in the snapshot the task keeps.
    publish(&list, 0, now());
    engine.set_loads(own.clone());
    let task = spawned(engine.run()).await;

    // Save the second worker's receipt time, then advance to the next
    // receipt. Both publications follow the wait, in one turn.
    let second_at = now();
    settle().await;
    publish(&list[1..], 2, second_at);
    let given = monitor.load_snapshot();
    let kept = engine.loads.newest();
    let kept = kept.as_ref().expect("the snapshot the task kept");
    let shares = |at: usize| {
        let url = list[at].url();
        let (kept, _) = kept.report_or_kept(url).expect("the kept report");
        let (given, _) = given.report_or_kept(url).expect("the request's report");
        std::ptr::eq(kept, given)
    };
    assert!(shares(0), "the first worker's report is shared");
    assert!(!shares(1), "the second worker's report moved");

    // The task borrows the snapshot in which both workers are full.
    publish(&list, 2, now());
    let ask = |loads| {
        let mut asks = Asks::of(stated(), Some(&members));
        asks.request.facts.priority = -100;
        asks.loads = loads;
        let decided = DecisionGuard::decide_under(engine, GatewayId::LOCAL, &asks, now());
        decided.expect("a decision")
    };
    let mut sent = None;
    keep_with(engine, &mut own, || {
        let applied = engine.apply(validated(&document(2)));
        applied.expect("a number above the standing");
        let mut placed = ask(Some(Arc::clone(&given)));
        placed.take(0).expect("room by the request's snapshot");
        placed.dispatched(now());
        assert_eq!(held(engine), (vec![3.0], 0), "two running and one send");
        sent = Some(placed);
    });
    // The first worker takes the task's two and the second keeps its own
    // two. With the send that is 2 + 2 + 1 = 5 of 4. Skipping the first
    // worker would leave 0 + 2 + 1 = 3 of 4, so the next request would fit.
    let next = ask(None);
    let waits = next.decision();
    assert!(
        matches!(waits, Decision::Queue(_)),
        "the load limit is full: {waits:?}"
    );
    assert_eq!(held(engine), (vec![5.0], 0), "both reports and the send");
    drop(sent);
    task.abort();
}

/// A load limit reads the report that was told last, whatever the instant
/// of its sample. The load monitor may date a later report ahead of the
/// one before it: a report of several ranks bears the instant of the rank
/// that came last. So a report of the earlier sample is taken behind one
/// of the later sample, as the later one is taken behind it.
#[tokio::test(start_paused = true)]
async fn a_load_limit_reads_the_report_told_last_whatever_its_sample() {
    // Two workers of two requests each. The host tells its reads itself:
    // the engine is handed no channel, and no task runs.
    let document = fresh(holding(stock("round_robin"), 1, running_and_sent(), 8));
    let engine = hosted(&document);
    let list = pool(2);
    let members = PublishedList::new(Arc::clone(&list));
    let place = |ticket: Option<Ticket>| {
        let request = request(-100, 0, ticket, WorkerLists::Single(members.lent()));
        engine.place(&request)
    };
    // The earlier sample says that every worker is full, the later one
    // that none is.
    let (feed, channel) = monitor(&stating(&[2, 2]));
    let earlier = Arc::clone(&channel.borrow());
    settle().await;
    feed.publish(&stating(&[0, 0]));
    let later = Arc::clone(&channel.borrow());
    let now = tokio::time::Instant::now().into_std();

    // No report yet: the request waits, and its workers are named.
    let waits = place(None).map(|_| ());
    let Err(Unplaced::Held(ticket)) = waits else {
        panic!("no report yet: {waits:?}");
    };
    engine.reported(&earlier, now);
    assert_eq!(held(engine).0, vec![4.0], "every worker is full");
    // The later sample is read: no request runs, and the ticket's turn
    // books the one part.
    engine.reported(&later, now);
    assert_eq!(held(engine).0, vec![1.0], "the later sample is read");
    engine.reported(&earlier, now);
    let used = held(engine).0[0];
    assert!(used >= 4.0, "the earlier one, told last: {used}");
    engine.reported(&later, now);
    assert_eq!(engine.turn(ticket).await, Turn::Now);
    let placed = place(Some(ticket)).expect("the report leaves room");
    drop((placed, feed));
}
