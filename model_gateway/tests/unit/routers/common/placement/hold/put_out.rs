//! A placed request that a queue with `can_preempt` puts out, over the
//! gateway's own engine. The spec's queue of the band -100 holds the right,
//! and the queue under it says how far the right reaches into its requests
//! (`preemptible`). A route's work runs under its handler's watch
//! ([`watched`]), which takes the wait that a placing call leaves and runs
//! the route a second time where the request is put back.
//!
//! Put out while its client has received nothing, a request is put back:
//! its first run ends, it waits at the front of its own queue, and its
//! second run answers it. Seven cases hold that: ahead of the answer's
//! head, for a pair, beside a head that stands ready, at a ticket's turn,
//! ahead of a tool loop's first tool, and for a stream ahead of its first
//! frame, whose head the watch holds until then. A request is put back
//! once: nobody puts its second run out.
//!
//! Two cases are of a stream whose first frame went. Under
//! `before_first_byte` nobody puts it out. Under `always` it is put out:
//! an event stream ends with the error event of its API on a frame of its
//! own, and a stream of another type is cut.
//!
//! Two cases are of the one placing call that a watch lists, the request's
//! first that places, and two of work that a second run must not repeat
//! ([`committed`]). One is of the copy of the body that the watch keeps for
//! the second run, and how long it keeps it. Two are of what is not
//! listed: under a spec whose queues evict nothing and in a gateway with no
//! engine a watch lends no cell, and a request placed outside a watch is
//! never put out.
//!
//! Two cases are of a gateway under a controller's address, where nothing
//! is put back: a request that is put out ahead of its head reads the 503
//! of its own code, and a stream is told its first byte at its head, so
//! that it does not end with no frame.

use std::{
    convert::Infallible,
    pin::pin,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
    task::{Context, Poll, Wake, Waker},
};

use axum::{body::Body, http::header::CONTENT_TYPE};
use bytes::Bytes;
use http_body_util::BodyExt;
use smg_grand_central::{
    service::worker_follower::{LinkKeeper, WorkerFollowerSettings},
    store::MemoryStore,
    worker_host::Objects,
};
use smg_worker::test_support::RefusedAddress;
use tokio::sync::{mpsc, Notify};
use tokio_stream::{wrappers::ReceiverStream, StreamExt};

use super::*;
use crate::middleware::edge_body::at_the_edge;

/// The band of the cases' victim: it lies under the queue that holds the
/// right.
const UNDER: i32 = -200;

/// The band of the cases' arrival: its queue holds the right.
const OVER: i32 = -100;

/// The series of the requests that an arrival put out, up to its labels.
const PUT_OUT_ROWS: &str = "smg_policy_admission_preempted_total{";

/// A gateway's one regular worker, under a spec whose queue of the band
/// -100 may put a placed request of the queue under it out, while that
/// request's client has received nothing.
fn with_the_right() -> (Arc<WorkerRegistry>, PolicyRegistry) {
    banded(serde_json::json!({ "can_preempt": true }))
}

/// [`with_the_right`] under a spec whose lower queue says `always`: its
/// request may be put out behind its first byte too.
fn with_the_right_always() -> (Arc<WorkerRegistry>, PolicyRegistry) {
    let spec = banded_spec(serde_json::json!({ "can_preempt": true }));
    let mut text = serde_json::to_value(spec).expect("the spec's text");
    let queues = &mut text["admissions"]["batch"]["scheduler"]["queues"];
    queues[0]["preemptible"] = "always".into();
    single_under(&serde_json::from_value(text).expect("a lower queue that says always"))
}

/// A waker that notes its wake.
#[derive(Default)]
struct Noted(AtomicBool);

impl Wake for Noted {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

impl Noted {
    /// Whether the waker was woken.
    fn woken(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// One poll of `parked` under a waker of its own, which notes its wake.
/// Nothing else polls `parked`, so a wake of that waker is the wake that
/// the parked future asked for.
fn poll_noting<F: Future>(parked: Pin<&mut F>) -> (Poll<F::Output>, Arc<Noted>) {
    let noted = Arc::new(Noted::default());
    let waker = Waker::from(Arc::clone(&noted));
    let polled = parked.poll(&mut Context::from_waker(&waker));
    (polled, noted)
}

/// A route's road to its placement, as every route walks it: it asks with
/// its hold lent, waits for the turn where the engine holds the request,
/// and asks again with the ticket. `turns` counts the waits.
async fn placed_in(
    registry: &WorkerRegistry,
    policies: &PolicyRegistry,
    band: i32,
    turns: &AtomicUsize,
) -> Placed {
    let mut hold = RequestHold::default();
    loop {
        let asked = ask_as(registry, policies, ("", band), &hold);
        let Some(turning) = turn(hold, policies) else {
            return asked.expect("a request that waits no more is placed");
        };
        drop(asked);
        turns.fetch_add(1, Ordering::AcqRel);
        hold = turning.await.expect("the request's turn comes");
    }
}

/// The arrival: a request of the band that holds the right asks while the
/// worker's one send is taken. It is not placed: it takes a ticket, as any
/// held request does, and its wait is handed back.
fn arrival(registry: &WorkerRegistry, policies: &PolicyRegistry) -> Turning {
    let hold = RequestHold::default();
    let asked = ask_as(registry, policies, ("", OVER), &hold);
    assert!(asked.is_err(), "the load limit is full");
    assert!(hold.waits(), "the arrival takes a ticket");
    turn(hold, policies).expect("the arrival waits")
}

/// The arrival's turn comes, and it is placed with its ticket.
async fn placed_at_its_turn(
    turning: Turning,
    registry: &WorkerRegistry,
    policies: &PolicyRegistry,
) -> Placed {
    let hold = turning.await.expect("the arrival's turn comes");
    let placed = ask_as(registry, policies, ("", OVER), &hold);
    placed.expect("the arrival is placed at its turn")
}

/// The rows of the engine's page of series that count requests put out.
fn put_out_rows(policies: &PolicyRegistry) -> Vec<String> {
    let mut page = String::new();
    let engine = policies.engine().expect("the gateway's engine");
    engine.render_series(&mut page);
    let rows = page.lines().filter(|row| row.starts_with(PUT_OUT_ROWS));
    rows.map(str::to_owned).collect()
}

/// The answer of a request that was put out and not put back: the 503
/// under its own code, with the hint of one second and the header that
/// tells a preemption from an overload.
fn assert_put_out(refusal: &Response) {
    let unavailable = StatusCode::SERVICE_UNAVAILABLE;
    assert_eq!(read(refusal), (unavailable, PREEMPTED_CODE, Some("1")));
    let marked = refusal.headers().get(HEADER_X_SMG_PREEMPTED);
    let marked = marked.map(|sent| sent.to_str().expect("a word"));
    assert_eq!(marked, Some("true"));
}

/// The head of an answer with no body, under `status`.
fn head(status: StatusCode) -> Response {
    let mut head = Response::new(Body::empty());
    *head.status_mut() = status;
    head
}

/// The worker's end of a case's stream: what it sends is a frame of the
/// answer's body.
type Frames = mpsc::Sender<Result<Bytes, Infallible>>;

/// The frames that a case's worker sends, and the answer's head over
/// them: a 200 whose body reads those frames and keeps `placed`, as a
/// route's stream keeps its placement until it ends.
fn stream_over(placed: Placed) -> (Frames, Response) {
    let (worker, frames) = mpsc::channel(1);
    let frames = ReceiverStream::new(frames).map(move |frame| {
        let _kept: &Placed = &placed;
        frame
    });
    (worker, Response::new(Body::from_stream(frames)))
}

/// [`stream_over`] with the head of an event stream.
fn events_over(placed: Placed) -> (Frames, Response) {
    let (worker, mut head) = stream_over(placed);
    let events = "text/event-stream".parse().expect("a header's value");
    head.headers_mut().insert(CONTENT_TYPE, events);
    (worker, head)
}

/// A request that a queue puts out ahead of its answer's head is put back,
/// once, and its second run answers it. The victim's first run places its
/// request and then hears no byte of its worker, for ever. The arrival
/// finds the load limit full, puts the victim out and takes a ticket. The
/// put-out's own wake wakes the watch: nothing else polls it. The watch
/// ends the first run, whose end hands the room to the arrival, and runs
/// the route again: that run asks, is answered the ticket of the put-back
/// and waits for its turn, so the client waits on. The arrival is placed
/// at its turn and ends, the victim's turn comes, and its second run is
/// placed. A second arrival finds nobody to put out: it waits behind the
/// victim. The watch answers the second run's 200, and the engine's page
/// counts one request put out.
#[tokio::test(start_paused = true)]
async fn a_request_put_out_ahead_of_its_head_is_put_back_once_and_its_second_run_answers() {
    let (registry, policies) = with_the_right();
    let (runs, turns) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let ends = Notify::new();
    let route = |()| async {
        let _placed = placed_in(&registry, &policies, UNDER, &turns).await;
        if runs.fetch_add(1, Ordering::AcqRel) == 0 {
            std::future::pending::<()>().await;
        }
        ends.notified().await;
        head(StatusCode::OK)
    };
    let mut victim = pin!(watched(&policies, (), route));
    let (parked, wake) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the worker is silent");
    assert!(!wake.woken(), "nobody put the request out yet");
    let turning = arrival(&registry, &policies);
    until("the put-out's own wake", || wake.woken()).await;
    let (parked, _) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the client waits on");
    let waited = turns.load(Ordering::Acquire);
    assert_eq!(waited, 1, "the second run waits on the put-back's ticket");
    let arrived = placed_at_its_turn(turning, &registry, &policies).await;
    let (parked, turned) = poll_noting(victim.as_mut());
    assert!(
        parked.is_pending(),
        "the arrival holds the worker's one send"
    );
    drop(arrived);
    until("the turn's wake", || turned.woken()).await;
    let (parked, wake) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the second run is placed and runs");
    assert_eq!(runs.load(Ordering::Acquire), 2, "the route ran twice");
    let mut second = arrival(&registry, &policies);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!wake.woken(), "nothing wakes the watch");
    let waits = futures::poll!(&mut second).is_pending();
    assert!(waits, "the second arrival waits behind the request");
    assert_eq!(put_out_rows(&policies).len(), 1, "one request is put out");
    ends.notify_one();
    let answer = victim.await;
    assert_eq!(answer.status(), StatusCode::OK);
    drop(placed_at_its_turn(second, &registry, &policies).await);
}

/// A pair is put back whole. The spec holds a pair behind the one send of
/// its prefill worker, and its queue of the band -100 holds the right. A
/// pair of the queue under it is placed under a watch and hears nothing of
/// its workers. A pair of the band -100 puts it out and takes a ticket.
/// The watch ends the first run and runs the route again, which waits on
/// the put-back's ticket. The arrival's pair is placed at its turn and
/// ends, and the second run's pair is placed and answers.
#[tokio::test(start_paused = true)]
async fn a_pair_put_out_ahead_of_its_head_is_put_back_whole() {
    let right = serde_json::to_value(banded_spec(serde_json::json!({ "can_preempt": true })));
    let right = right.expect("the spec's text");
    let mut text = serde_json::to_value(holding_spec(60_000, true)).expect("the spec's text");
    let scheduler = &right["admissions"]["batch"]["scheduler"];
    text["admissions"]["batch"]["scheduler"] = scheduler.clone();
    let spec: PolicySpec = serde_json::from_value(text).expect("a pair's spec with the right");
    let registry = Arc::new(one_pair());
    let policies = PolicyRegistry::new(PolicyConfig::RoundRobin);
    policies.set_engine(engine_under(&registry, &spec));
    let pairs = pairs_of(&registry, &policies);
    let ask =
        |band: i32, hold: &RequestHold| ask_pair_as(&registry, &policies, &pairs, ("", band), hold);
    let runs = AtomicUsize::new(0);
    let route = |()| async {
        let mut hold = RequestHold::default();
        let _placed = loop {
            let asked = ask(UNDER, &hold);
            let Some(turning) = turn(hold, &policies) else {
                break asked.expect("a pair that waits no more is placed");
            };
            drop(asked);
            hold = turning.await.expect("the pair's turn comes");
        };
        if runs.fetch_add(1, Ordering::AcqRel) == 0 {
            std::future::pending::<()>().await;
        }
        head(StatusCode::OK)
    };
    let mut victim = pin!(watched(&policies, (), route));
    let (parked, wake) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the pair's workers are silent");
    let hold = RequestHold::default();
    assert!(ask(OVER, &hold).is_err(), "the load limit is full");
    assert!(hold.waits(), "the arrival's pair takes a ticket");
    let turning = turn(hold, &policies).expect("the arrival's pair waits");
    until("the put-out's own wake", || wake.woken()).await;
    let (parked, _) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the pair's client waits on");
    let hold = turning.await.expect("the arrival's turn comes");
    let arrived = ask(OVER, &hold).expect("the arrival's pair is placed");
    drop(arrived);
    let answer = victim.await;
    assert_eq!(answer.status(), StatusCode::OK);
    assert_eq!(runs.load(Ordering::Acquire), 2, "the route ran twice");
}

/// A request that is put out while its answer's head stands ready is put
/// back all the same: no byte of that answer went. The victim's first run
/// places its request and waits for its worker's head. The arrival puts
/// the request out, and the worker's head comes before the watch runs
/// again. The watch lets that head go with the first run and runs the
/// route again. The arrival is placed at its turn and ends, and the client
/// reads the second run's answer, not the first's.
#[tokio::test(start_paused = true)]
async fn a_request_put_out_beside_its_ready_head_is_put_back() {
    let (registry, policies) = with_the_right();
    let (runs, turns) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let answers = Notify::new();
    let route = |()| async {
        let _placed = placed_in(&registry, &policies, UNDER, &turns).await;
        if runs.fetch_add(1, Ordering::AcqRel) == 0 {
            answers.notified().await;
            return head(StatusCode::ACCEPTED);
        }
        head(StatusCode::OK)
    };
    let mut victim = pin!(watched(&policies, (), route));
    let (parked, _) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the worker has not answered yet");
    let turning = arrival(&registry, &policies);
    answers.notify_one();
    let (parked, _) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the first run's head goes nowhere");
    drop(placed_at_its_turn(turning, &registry, &policies).await);
    let answer = victim.await;
    assert_eq!(answer.status(), StatusCode::OK, "the second run answers");
}

/// A call that placed nothing leaves the watch open: a request that is
/// placed at its ticket's turn is listed, and an arrival puts it out. A
/// request with no watch about it holds the worker's one send. The
/// victim's first run asks under its watch, finds the load limit full,
/// takes a ticket and waits for its turn. The first request ends, the
/// victim's turn comes, and its second placing call places it: the first
/// of its watch that places. The arrival then puts it out, and the watch
/// puts it back: its second run waits once more, and answers behind the
/// arrival.
#[tokio::test(start_paused = true)]
async fn a_request_placed_at_its_tickets_turn_is_listed_and_is_put_back() {
    let (registry, policies) = with_the_right();
    let hold = RequestHold::default();
    let ahead = ask_as(&registry, &policies, ("", UNDER), &hold);
    let ahead = ahead.expect("the load limit has room");
    let (runs, turns) = (AtomicUsize::new(0), AtomicUsize::new(0));
    let route = |()| async {
        let _placed = placed_in(&registry, &policies, UNDER, &turns).await;
        if runs.fetch_add(1, Ordering::AcqRel) == 0 {
            std::future::pending::<()>().await;
        }
        head(StatusCode::OK)
    };
    let mut victim = pin!(watched(&policies, (), route));
    let (parked, turned) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the request waits for its turn");
    drop(ahead);
    until("the turn's wake", || turned.woken()).await;
    let (parked, wake) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the worker is silent");
    let turning = arrival(&registry, &policies);
    until("the put-out's own wake", || wake.woken()).await;
    let (parked, _) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the client waits on");
    drop(placed_at_its_turn(turning, &registry, &policies).await);
    let answer = victim.await;
    assert_eq!(answer.status(), StatusCode::OK);
    let waited = turns.load(Ordering::Acquire);
    assert_eq!(waited, 2, "one wait of each run");
}

/// A watch lists one placing call, the request's first that places: a
/// second call behind it is the plain call, and nobody puts its placement
/// out. The work places its request, lets that placement go and places
/// again, as a retry on another worker does. The arrival finds the load
/// limit full and nobody to put out: it takes a ticket and waits, nothing
/// wakes the watch, and the engine's page counts no request put out. The
/// work then answers its own head, and the arrival is placed once the
/// second placement ends.
#[tokio::test(start_paused = true)]
async fn a_second_placing_call_behind_one_that_placed_is_not_listed_and_is_not_put_out() {
    let (registry, policies) = with_the_right();
    let ends = Notify::new();
    let route = |()| async {
        let hold = RequestHold::default();
        let first = ask_as(&registry, &policies, ("", UNDER), &hold);
        drop(first.expect("the load limit has room"));
        let hold = RequestHold::default();
        let second = ask_as(&registry, &policies, ("", UNDER), &hold);
        let _second = second.expect("the first placement left its room");
        ends.notified().await;
        head(StatusCode::OK)
    };
    let mut retried = pin!(watched(&policies, (), route));
    let (parked, wake) = poll_noting(retried.as_mut());
    assert!(parked.is_pending(), "the second placement stands");
    let mut turning = arrival(&registry, &policies);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!wake.woken(), "nothing wakes the watch");
    let waits = futures::poll!(&mut turning).is_pending();
    assert!(waits, "the arrival waits behind the second placement");
    assert!(put_out_rows(&policies).is_empty(), "nobody is put out");
    ends.notify_one();
    let answer = retried.await;
    assert_eq!(answer.status(), StatusCode::OK);
    drop(placed_at_its_turn(turning, &registry, &policies).await);
}

/// A request that came to work a second run must not repeat is put out no
/// more. The work places its request and says so ([`committed`]), as a
/// tool loop does ahead of its first tool: the wait is told the first byte
/// and let go. The arrival finds the load limit full and nobody to put
/// out: it takes a ticket and waits, nothing wakes the watch, and the
/// engine's page counts no request put out. The work then answers its own
/// head, and the arrival is placed once the placement ends.
#[tokio::test(start_paused = true)]
async fn a_request_that_committed_is_put_out_no_more() {
    let (registry, policies) = with_the_right();
    let ends = Notify::new();
    let route = |()| async {
        let hold = RequestHold::default();
        let placed = ask_as(&registry, &policies, ("", UNDER), &hold);
        let _placed = placed.expect("the load limit has room");
        committed().await;
        ends.notified().await;
        head(StatusCode::OK)
    };
    let mut running = pin!(watched(&policies, (), route));
    let (parked, wake) = poll_noting(running.as_mut());
    assert!(parked.is_pending(), "the placement stands");
    let mut turning = arrival(&registry, &policies);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!wake.woken(), "nothing wakes the watch");
    let waits = futures::poll!(&mut turning).is_pending();
    assert!(waits, "the arrival waits behind the placement");
    assert!(put_out_rows(&policies).is_empty(), "nobody is put out");
    ends.notify_one();
    let answer = running.await;
    assert_eq!(answer.status(), StatusCode::OK);
    drop(placed_at_its_turn(turning, &registry, &policies).await);
}

/// A request that a queue put out ahead of such work runs none of it, and
/// is put back. The victim's first run places its request and waits for
/// its worker. The arrival puts the request out, and the worker's answer
/// comes ahead of the watch's next poll, as a tool loop's first model call
/// may. The run lets its placement go and comes to its first tool
/// ([`committed`]): it goes no further, and the watch ends it there. The
/// second run waits for its turn behind the arrival, and runs the tool:
/// one tool ran, once.
#[tokio::test(start_paused = true)]
async fn a_request_put_out_ahead_of_its_tools_runs_none_and_is_put_back() {
    let (registry, policies) = with_the_right();
    let (runs, turns, ran) = (
        AtomicUsize::new(0),
        AtomicUsize::new(0),
        AtomicUsize::new(0),
    );
    let answers = Notify::new();
    let route = |()| async {
        let placed = placed_in(&registry, &policies, UNDER, &turns).await;
        if runs.fetch_add(1, Ordering::AcqRel) == 0 {
            answers.notified().await;
        }
        drop(placed);
        committed().await;
        ran.fetch_add(1, Ordering::AcqRel);
        head(StatusCode::OK)
    };
    let mut victim = pin!(watched(&policies, (), route));
    let (parked, _) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the worker has not answered yet");
    let turning = arrival(&registry, &policies);
    answers.notify_one();
    let (parked, _) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the client waits on");
    let tools = ran.load(Ordering::Acquire);
    assert_eq!(tools, 0, "no tool of the first run ran");
    drop(placed_at_its_turn(turning, &registry, &policies).await);
    let answer = victim.await;
    assert_eq!(answer.status(), StatusCode::OK);
    assert_eq!(ran.load(Ordering::Acquire), 1, "the tool ran once");
}

/// A route that says so ahead of its first placing call is never listed,
/// as a background response is: its work runs on behind its answer. The
/// work says it ([`committed`]) and then places its request. The arrival
/// finds nobody to put out: it takes a ticket and waits, and the engine's
/// page counts no request put out. The arrival is placed once the
/// placement ends.
#[tokio::test(start_paused = true)]
async fn a_route_that_committed_ahead_of_its_placing_call_is_not_listed() {
    let (registry, policies) = with_the_right();
    let ends = Notify::new();
    let route = |()| async {
        committed().await;
        let hold = RequestHold::default();
        let placed = ask_as(&registry, &policies, ("", UNDER), &hold);
        let _placed = placed.expect("the load limit has room");
        ends.notified().await;
        head(StatusCode::OK)
    };
    let mut running = pin!(watched(&policies, (), route));
    let (parked, wake) = poll_noting(running.as_mut());
    assert!(parked.is_pending(), "the placement stands");
    let mut turning = arrival(&registry, &policies);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!wake.woken(), "nothing wakes the watch");
    let waits = futures::poll!(&mut turning).is_pending();
    assert!(waits, "the arrival waits behind the placement");
    assert!(put_out_rows(&policies).is_empty(), "nobody is put out");
    ends.notify_one();
    let answer = running.await;
    assert_eq!(answer.status(), StatusCode::OK);
    drop(placed_at_its_turn(turning, &registry, &policies).await);
}

/// The watch keeps a copy of the request's body for a second run while the
/// request may be put back, and no longer. The body is a counted pointer,
/// so the count tells who holds it. A request of the queue under the right
/// is listed: beside the case's pointer and its run's, the watch keeps a
/// third until the answer leaves. A request of the queue that holds the
/// right is listed nowhere: the watch lets its copy go at the poll in
/// which that request is placed. Under a spec whose queues evict nothing
/// the watch makes no copy at all.
#[tokio::test(start_paused = true)]
async fn the_watch_keeps_its_copy_of_the_body_while_the_request_may_be_put_back() {
    let body = Arc::new(());
    let turns = AtomicUsize::new(0);
    let ends = Notify::new();
    let copies = |policies: &PolicyRegistry, registry: &WorkerRegistry, band: i32| {
        let (ends, turns) = (&ends, &turns);
        let route = move |held: Arc<()>| async move {
            let _placed = placed_in(registry, policies, band, turns).await;
            ends.notified().await;
            drop(held);
            head(StatusCode::OK)
        };
        let mut running = pin!(watched(policies, Arc::clone(&body), route));
        let (parked, _) = poll_noting(running.as_mut());
        assert!(parked.is_pending(), "the placement stands");
        let held = Arc::strong_count(&body);
        ends.notify_one();
        let (answer, _) = poll_noting(running.as_mut());
        assert!(answer.is_ready(), "the work answers");
        held
    };
    let (registry, policies) = with_the_right();
    let held = copies(&policies, &registry, UNDER);
    assert_eq!(held, 3, "a listed request's body stands for a second run");
    assert_eq!(Arc::strong_count(&body), 1, "the copy goes with the answer");
    let held = copies(&policies, &registry, OVER);
    assert_eq!(held, 2, "a request listed nowhere keeps no copy");
    let (registry, policies) = banded(serde_json::json!({}));
    let held = copies(&policies, &registry, UNDER);
    assert_eq!(held, 2, "no right, no copy");
}

/// Whether a route's work under the watch of `policies` finds the cell
/// that a placing call leaves its wait in.
async fn lends_a_cell(policies: &PolicyRegistry) -> bool {
    let route = |()| async {
        let lent = PUT_OUT.try_with(|_| ()).is_ok();
        head(if lent {
            StatusCode::OK
        } else {
            StatusCode::NO_CONTENT
        })
    };
    watched(policies, (), route).await.status() == StatusCode::OK
}

/// A watch lends its cell under a spec with the right, and under no
/// other. Under the cases' spec with the right the work finds the cell.
/// Under the same spec without the word it finds none, and so does the
/// work of a gateway that started no engine: each runs alone.
#[tokio::test]
async fn a_watch_lends_its_cell_under_a_spec_with_the_right_alone() {
    let (_registry, policies) = with_the_right();
    assert!(lends_a_cell(&policies).await, "the right lends the cell");
    let (_registry, policies) = banded(serde_json::json!({}));
    assert!(!lends_a_cell(&policies).await, "no right, no cell");
    let policies = PolicyRegistry::new(PolicyConfig::RoundRobin);
    assert!(!lends_a_cell(&policies).await, "no engine, no cell");
}

/// A request placed outside a watch is never put out: nobody would hear
/// it. The spec gives the band -100 the right, and a request of the queue
/// under it takes the worker's one send with no watch about it. The
/// arrival takes a ticket and waits on: the placed request keeps its send,
/// and the engine's page counts no request put out. The arrival is placed
/// once that request ends.
#[tokio::test(start_paused = true)]
async fn a_request_placed_outside_a_watch_is_not_put_out() {
    let (registry, policies) = with_the_right();
    let hold = RequestHold::default();
    let placed = ask_as(&registry, &policies, ("", UNDER), &hold);
    let placed = placed.expect("the load limit has room");
    let mut turning = arrival(&registry, &policies);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let waits = futures::poll!(&mut turning).is_pending();
    assert!(waits, "the arrival waits behind the placed request");
    assert!(put_out_rows(&policies).is_empty(), "nobody is put out");
    drop(placed);
    drop(placed_at_its_turn(turning, &registry, &policies).await);
}

/// A stream's head is held until its first frame, and a stream that a
/// queue puts out ahead of that frame is put back. The victim's first run
/// places its request and answers a 200 head over a body whose first frame
/// never comes. The watch holds that head: its client has received
/// nothing. The arrival puts the request out and takes a ticket. The
/// put-out's own wake wakes the watch, which lets the first run's answer
/// go: its worker's end closes. The second run waits for its turn behind
/// the arrival, and its head goes at once: a request that was put back is
/// listed no more. Its frames go out behind it.
#[tokio::test(start_paused = true)]
async fn a_stream_put_out_ahead_of_its_first_frame_is_put_back() {
    let (registry, policies) = with_the_right();
    let turns = AtomicUsize::new(0);
    let workers = std::sync::Mutex::new(Vec::new());
    let route = |()| async {
        let placed = placed_in(&registry, &policies, UNDER, &turns).await;
        let (frames, head) = stream_over(placed);
        workers.lock().expect("the cases' lock").push(frames);
        head
    };
    let mut victim = pin!(watched(&policies, (), route));
    let (parked, wake) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the head waits for a first frame");
    assert!(!wake.woken(), "nobody put the request out yet");
    let turning = arrival(&registry, &policies);
    until("the put-out's own wake", || wake.woken()).await;
    let (parked, _) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the client waits on");
    let first = workers.lock().expect("the cases' lock").remove(0);
    assert!(first.is_closed(), "the first run's worker is stopped");
    drop(placed_at_its_turn(turning, &registry, &policies).await);
    let head = victim.await;
    assert_eq!(head.status(), StatusCode::OK);
    let second = workers.lock().expect("the cases' lock").remove(0);
    let mut body = at_the_edge(head).into_body();
    let frame = Bytes::from_static(b"data: 1\n\n");
    second
        .send(Ok(frame.clone()))
        .await
        .expect("the body reads");
    let read = body.frame().await.expect("a frame").expect("no error");
    assert_eq!(read.into_data().ok(), Some(frame));
}

/// A stream that a queue puts out is put back also where its worker's
/// first frame stands ready, and that frame is not sent. The victim's
/// first run answers a 200 head over a body, and the watch holds the head.
/// The arrival puts the request out and takes a ticket. The worker's first
/// frame then comes, ahead of the watch's next poll: the watch reads that
/// it was put out, and lets the frame go with the first run. The client
/// reads the second run's frame alone.
#[tokio::test(start_paused = true)]
async fn a_stream_put_out_ahead_of_a_ready_first_frame_sends_no_frame_of_that_run() {
    let (registry, policies) = with_the_right();
    let turns = AtomicUsize::new(0);
    let workers = std::sync::Mutex::new(Vec::new());
    let route = |()| async {
        let placed = placed_in(&registry, &policies, UNDER, &turns).await;
        let (frames, head) = stream_over(placed);
        workers.lock().expect("the cases' lock").push(frames);
        head
    };
    let mut victim = pin!(watched(&policies, (), route));
    let (parked, _) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the head waits for a first frame");
    let turning = arrival(&registry, &policies);
    let first = workers.lock().expect("the cases' lock").remove(0);
    let lost = Bytes::from_static(b"data: lost\n\n");
    first.send(Ok(lost)).await.expect("the body's end stands");
    let (parked, _) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the first run's frame goes nowhere");
    drop(placed_at_its_turn(turning, &registry, &policies).await);
    let head = victim.await;
    let second = workers.lock().expect("the cases' lock").remove(0);
    let mut body = at_the_edge(head).into_body();
    let frame = Bytes::from_static(b"data: 1\n\n");
    second
        .send(Ok(frame.clone()))
        .await
        .expect("the body reads");
    let read = body.frame().await.expect("a frame").expect("no error");
    assert_eq!(read.into_data().ok(), Some(frame));
}

/// The victim of the cases of a stream whose first frame went: its run
/// places its request and answers a 200 head over `over`, the watch holds
/// the head, the worker sends its first frame, and the head goes out with
/// that frame in front. The answer's body at the edge, with the worker's
/// end.
async fn a_stream_whose_first_frame_went(
    registry: &WorkerRegistry,
    policies: &PolicyRegistry,
    over: fn(Placed) -> (Frames, Response),
) -> (Frames, Body) {
    let turns = AtomicUsize::new(0);
    let worker = std::sync::Mutex::new(None);
    let route = |()| async {
        let (frames, head) = over(placed_in(registry, policies, UNDER, &turns).await);
        *worker.lock().expect("the cases' lock") = Some(frames);
        head
    };
    let mut victim = pin!(watched(policies, (), route));
    let (parked, _) = poll_noting(victim.as_mut());
    assert!(parked.is_pending(), "the head waits for a first frame");
    let frames = worker.lock().expect("the cases' lock").take();
    let frames = frames.expect("the work ran");
    let first = Bytes::from_static(b"data: 1\n\n");
    frames
        .send(Ok(first.clone()))
        .await
        .expect("the watch reads");
    let mut body = at_the_edge(victim.await).into_body();
    let read = body.frame().await.expect("a frame").expect("no error");
    assert_eq!(read.into_data().ok(), Some(first));
    (frames, body)
}

/// A stream whose first frame went is not put out under
/// `before_first_byte`. The arrival finds nobody to put out: it takes a
/// ticket and waits, the stream's next frame goes out too, and the
/// engine's page counts no request put out. The arrival is placed once the
/// stream ends.
#[tokio::test(start_paused = true)]
async fn a_stream_whose_first_frame_went_is_not_put_out() {
    let (registry, policies) = with_the_right();
    let (worker, mut body) =
        a_stream_whose_first_frame_went(&registry, &policies, stream_over).await;
    let mut turning = arrival(&registry, &policies);
    tokio::time::sleep(Duration::from_secs(1)).await;
    let waits = futures::poll!(&mut turning).is_pending();
    assert!(waits, "the arrival waits behind the stream");
    let next = Bytes::from_static(b"data: 2\n\n");
    worker
        .send(Ok(next.clone()))
        .await
        .expect("the body reads on");
    let read = body.frame().await.expect("a frame").expect("no error");
    assert_eq!(read.into_data().ok(), Some(next));
    assert!(put_out_rows(&policies).is_empty(), "nobody is put out");
    drop(body);
    drop(placed_at_its_turn(turning, &registry, &policies).await);
}

/// Under `always` an event stream that a queue puts out behind its first
/// frame ends with the error event of its API, and its worker need send
/// nothing for that. The stream's first frame went, and its worker is
/// silent from there. The arrival puts the request out and takes a ticket.
/// The put-out's own wake wakes the body: nothing else polls it. The body
/// then sends one frame more, the error event under `policy_preempted`
/// with its `[DONE]`, and ends: its worker's end closes, and the arrival
/// is placed at its turn.
#[tokio::test(start_paused = true)]
async fn under_always_an_event_stream_put_out_behind_its_first_frame_ends_with_an_error_event() {
    let (registry, policies) = with_the_right_always();
    let (worker, mut body) =
        a_stream_whose_first_frame_went(&registry, &policies, events_over).await;
    let turning = {
        let mut frame = pin!(body.frame());
        let (parked, wake) = poll_noting(frame.as_mut());
        assert!(parked.is_pending(), "the worker is silent");
        let turning = arrival(&registry, &policies);
        until("the put-out's own wake", || wake.woken()).await;
        let (ended, _) = poll_noting(frame.as_mut());
        let Poll::Ready(Some(Ok(event))) = ended else {
            panic!("the body sends the error event");
        };
        let event = event.into_data().expect("a data frame");
        let event = std::str::from_utf8(&event).expect("an event's text");
        let told = event.strip_prefix("data: ").expect("an event of its own");
        let (told, done) = told.split_once("\n\n").expect("the event's end");
        assert_eq!(done, "data: [DONE]\n\n");
        let told: serde_json::Value = serde_json::from_str(told).expect("the event's data");
        assert_eq!(told["error"]["code"], PREEMPTED_CODE);
        assert_eq!(told["error"]["type"], "server_error");
        turning
    };
    assert!(
        body.frame().await.is_none(),
        "the body ends behind the event"
    );
    assert!(worker.is_closed(), "the worker is stopped");
    assert_eq!(put_out_rows(&policies).len(), 1, "one request is put out");
    drop(placed_at_its_turn(turning, &registry, &policies).await);
}

/// Under `always` a stream of another type that a queue puts out behind
/// its first frame is cut: its body ends with an error, so that a part of
/// a document is never taken for the whole. The arrival is placed at its
/// turn.
#[tokio::test(start_paused = true)]
async fn under_always_a_stream_of_another_type_put_out_behind_its_first_frame_is_cut() {
    let (registry, policies) = with_the_right_always();
    let (worker, mut body) =
        a_stream_whose_first_frame_went(&registry, &policies, stream_over).await;
    let turning = arrival(&registry, &policies);
    let cut = body.frame().await.expect("the body's last word");
    assert!(cut.is_err(), "the body is cut");
    assert!(worker.is_closed(), "the worker is stopped");
    drop(placed_at_its_turn(turning, &registry, &policies).await);
}

/// Runs `cases` at a gateway under a controller's address, under the
/// cases' spec with the right. Nothing listens at the address, so the
/// gateway's own engine decides each request.
async fn under_a_controller<Cases: Future<Output = ()>>(
    cases: impl FnOnce(Arc<WorkerRegistry>, PolicyRegistry) -> Cases,
) {
    let (registry, policies) = with_the_right();
    let unserved = RefusedAddress::reserve();
    let address = unserved.addr().to_string();
    let settings = WorkerFollowerSettings::of(address, None, "gateway".to_owned());
    let objects = Arc::new(Objects::new(Arc::clone(&registry)));
    let store = Arc::new(MemoryStore::new());
    let mut keeper = LinkKeeper::start(settings, store, Arc::clone(&objects), || {});
    policies.set_controller(keeper.under_controller(objects));
    cases(registry, policies).await;
    keeper.stop().await;
}

/// Under a controller's address a request that is put out ahead of its
/// answer's head is not put back: it reads the 503 of its own code. The
/// victim's work places its request and hears no byte of its worker. The
/// arrival puts the victim out and takes a ticket. The watch answers 503
/// under `policy_preempted`, with `Retry-After: 1` and
/// `X-SMG-Preempted: true`, the route ran once, and the arrival is placed
/// at its turn.
#[tokio::test]
async fn under_a_controllers_address_a_request_put_out_ahead_of_its_head_reads_the_503() {
    under_a_controller(|registry, policies| async move {
        let (runs, turns) = (AtomicUsize::new(0), AtomicUsize::new(0));
        let route = |()| async {
            let _placed = placed_in(&registry, &policies, UNDER, &turns).await;
            runs.fetch_add(1, Ordering::AcqRel);
            std::future::pending::<Response>().await
        };
        let mut victim = pin!(watched(&policies, (), route));
        let (parked, wake) = poll_noting(victim.as_mut());
        assert!(parked.is_pending(), "the worker is silent");
        let turning = arrival(&registry, &policies);
        until("the put-out's own wake", || wake.woken()).await;
        let (answer, _) = poll_noting(victim.as_mut());
        let Poll::Ready(refusal) = answer else {
            panic!("the watch answers a request that was put out");
        };
        assert_put_out(&refusal);
        assert_eq!(runs.load(Ordering::Acquire), 1, "the route ran once");
        drop(placed_at_its_turn(turning, &registry, &policies).await);
    })
    .await;
}

/// Under a controller's address a stream is told its first byte at its
/// head, so that it never ends with no frame. The victim's work places its
/// request and answers a 200 head over a body whose first frame has not
/// come: the head goes at once. The arrival finds nobody to put out: it
/// takes a ticket and waits, and the engine's page counts no request put
/// out. The stream's frame then goes out, and the arrival is placed once
/// the stream ends.
#[tokio::test]
async fn under_a_controllers_address_a_stream_is_not_put_out_behind_its_head() {
    under_a_controller(|registry, policies| async move {
        let turns = AtomicUsize::new(0);
        let worker = std::sync::Mutex::new(None);
        let route = |()| async {
            let placed = placed_in(&registry, &policies, UNDER, &turns).await;
            let (frames, head) = stream_over(placed);
            *worker.lock().expect("the cases' lock") = Some(frames);
            head
        };
        let head = watched(&policies, (), route).await;
        assert_eq!(head.status(), StatusCode::OK);
        let frames = worker.lock().expect("the cases' lock").take();
        let frames = frames.expect("the work ran");
        let mut body = at_the_edge(head).into_body();
        let mut turning = arrival(&registry, &policies);
        let waits = futures::poll!(&mut turning).is_pending();
        assert!(waits, "the arrival waits behind the stream");
        assert!(put_out_rows(&policies).is_empty(), "nobody is put out");
        let frame = Bytes::from_static(b"data: 1\n\n");
        frames
            .send(Ok(frame.clone()))
            .await
            .expect("the body reads");
        let read = body.frame().await.expect("a frame").expect("no error");
        assert_eq!(read.into_data().ok(), Some(frame));
        drop((frames, body));
        drop(placed_at_its_turn(turning, &registry, &policies).await);
    })
    .await;
}

/// The event that ends a Messages stream whose request was put out is the
/// API's own `error` event, typed as that API types a 503, with no
/// `[DONE]`. Behind bytes that end inside a frame, a blank line opens a
/// frame of its own first. The edge's body wrapper asks for the event with
/// the error that the stream's body ended with: a put-out is found behind
/// an error that wraps it, and no event is made for a stream that is no
/// event stream or for another failure.
#[test]
fn the_event_of_a_messages_stream_put_out_is_the_apis_error_event() {
    let cut = |sent: &[u8]| {
        let mut tail = SentTail::default();
        note_sent(&mut tail, sent);
        axum::Error::new(PutOut(Some(tail)))
    };
    let event = put_out_event("/v1/messages", &cut(b"\n\n")).expect("the event");
    let text = std::str::from_utf8(&event).expect("an event's text");
    let told = text.strip_prefix("event: error\ndata: ");
    let told = told.expect("the API's error event");
    let told = told.strip_suffix("\n\n").expect("the event's end");
    let told: serde_json::Value = serde_json::from_str(told).expect("the event's data");
    assert_eq!(told["type"], "error");
    assert_eq!(told["error"]["type"], "overloaded_error");
    let inside = put_out_event("/v1/messages", &cut(b"\"con")).expect("the event");
    assert_eq!(&inside[..2], b"\n\n", "a blank line opens the frame");
    assert_eq!(inside[2..], event[..]);
    let wrapped = axum::Error::new(cut(b"\n\n"));
    let found = put_out_event("/v1/messages", &wrapped);
    assert_eq!(
        found,
        Some(event),
        "a put-out is found behind an error that wraps it"
    );
    let other = axum::Error::new(PutOut(None));
    let none = put_out_event("/v1/messages", &other);
    assert_eq!(none, None, "a stream that is no event stream is cut");
    let failure = axum::Error::new("a failure of the worker's stream");
    assert_eq!(put_out_event("/v1/messages", &failure), None);
}
