//! Deterministic transaction schedules over a real in-process MCP connection.
mod common;

use std::collections::BTreeSet;
use std::future::{Future, poll_fn};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use gateway::subscription_registry::{SubscriptionRegistry, UpstreamSubKey};
use gateway::subscription_service::{SubscribeError, SubscriptionService, UnsubscribeError};
use mcp_client::{
    SamplingBroker, SharedSamplingBroker, UpstreamEventBus, UpstreamManager, resource_uri,
};
use rmcp::{
    ErrorData, RoleServer, ServerHandler,
    model::{ServerCapabilities, ServerInfo, SubscribeRequestParams, UnsubscribeRequestParams},
    service::RequestContext,
};
use tokio::sync::Semaphore;

const KEYS: [&str; 2] = ["res://a/0", "res://a/{id}"];

struct State {
    fail: AtomicBool,
    pause: AtomicBool,
    entered: Semaphore,
    release: Semaphore,
    actions: Mutex<Vec<(bool, String, bool)>>,
    active: Mutex<BTreeSet<String>>,
}
impl Default for State {
    fn default() -> Self {
        Self {
            fail: AtomicBool::new(false),
            pause: AtomicBool::new(false),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
            actions: Mutex::default(),
            active: Mutex::default(),
        }
    }
}
impl State {
    async fn call(&self, subscribe: bool, uri: String) -> Result<(), ErrorData> {
        let fail = self.fail.swap(false, Ordering::SeqCst);
        self.actions
            .lock()
            .expect("actions lock")
            .push((subscribe, uri.clone(), fail));
        self.entered.add_permits(1);
        if self.pause.load(Ordering::SeqCst) {
            self.release
                .acquire()
                .await
                .expect("release remains open")
                .forget();
        }
        if fail {
            return Err(ErrorData::internal_error("scheduled rejection", None));
        }
        let mut active = self.active.lock().expect("active lock");
        if subscribe {
            active.insert(uri);
        } else {
            active.remove(&uri);
        }
        Ok(())
    }

    async fn wait_entered(&self) {
        bounded(self.entered.acquire())
            .await
            .expect("entry semaphore open")
            .forget();
    }

    fn resume(&self) {
        self.pause.store(false, Ordering::SeqCst);
        self.release.add_permits(1);
    }

    fn assert_active(&self, key: usize, expected: bool) {
        assert_eq!(
            self.active.lock().expect("active lock").contains(KEYS[key]),
            expected
        );
    }

    fn assert_actions(&self, key: usize, expected: &[(bool, bool)]) {
        let expected: Vec<_> = expected
            .iter()
            .map(|&(subscribe, fail)| (subscribe, KEYS[key].to_string(), fail))
            .collect();
        assert_eq!(*self.actions.lock().expect("actions lock"), expected);
    }
}

#[derive(Clone)]
struct Fake(Arc<State>);
impl ServerHandler for Fake {
    fn get_info(&self) -> ServerInfo {
        ServerInfo::new(
            ServerCapabilities::builder()
                .enable_resources()
                .enable_resources_subscribe()
                .build(),
        )
    }
    async fn subscribe(
        &self,
        p: SubscribeRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        self.0.call(true, p.uri).await
    }
    async fn unsubscribe(
        &self,
        p: UnsubscribeRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<(), ErrorData> {
        self.0.call(false, p.uri).await
    }
}

struct Harness {
    service: SubscriptionService,
    registry: Arc<SubscriptionRegistry>,
    state: Arc<State>,
    task: tokio::task::JoinHandle<()>,
    other_task: tokio::task::JoinHandle<()>,
}
impl Harness {
    async fn new() -> Self {
        Self::with_timeout(mcp_client::DEFAULT_CALL_TIMEOUT).await
    }

    async fn with_timeout(call_timeout: Duration) -> Self {
        let state = Arc::new(State::default());
        let bus = Arc::new(UpstreamEventBus::new());
        let broker: SharedSamplingBroker = Arc::new(SamplingBroker::new());
        let (handle, task) = common::spawn_fake_upstream_with_timeout(
            mcp_client::UpstreamConfig::new(
                "fault",
                "fault",
                mcp_client::UpstreamKind::Stdio {
                    command: "unused".into(),
                    args: vec![],
                    env: Default::default(),
                },
            ),
            Fake(state.clone()),
            &bus,
            &broker,
            64 * 1024,
            call_timeout,
        )
        .await;
        let manager = Arc::new(UpstreamManager::new());
        manager.register(handle).await;
        let (other, other_task) = common::spawn_fake_upstream(
            "other",
            "other",
            Fake(Arc::new(State::default())),
            &bus,
            &broker,
        )
        .await;
        manager.register(other).await;
        let registry = Arc::new(SubscriptionRegistry::new());
        let service = SubscriptionService::new(registry.clone(), manager);
        // Direct service fixtures explicitly open their known transport-session IDs.
        for id in [
            "s",
            "fresh",
            "same",
            "other",
            "closing",
            "unrelated",
            "first",
            "second",
            "owner",
            "queued",
            "remaining",
            "new",
        ] {
            service.register_session(id);
        }
        Self {
            service,
            registry,
            state,
            task,
            other_task,
        }
    }

    fn assert_members(&self, key: usize, expected: &[&str]) {
        let actual: BTreeSet<_> = if key == 1 {
            self.registry
                .template_sessions_for("fault", "res://a/probe")
                .into_iter()
                .collect()
        } else {
            self.registry
                .sessions_for(&UpstreamSubKey::new("fault", KEYS[key]))
                .into_iter()
                .collect()
        };
        assert_eq!(actual, expected.iter().map(|s| s.to_string()).collect());
    }

    async fn shutdown(self) {
        drop(self.service);
        bounded(self.task).await.expect("fake task succeeds");
        bounded(self.other_task)
            .await
            .expect("other fake task succeeds");
    }
}

fn uri(key: usize) -> String {
    resource_uri::encode("fault", KEYS[key])
}

async fn bounded<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .expect("operation completes")
}

async fn assert_pending<F: Future>(mut future: Pin<&mut F>) {
    poll_fn(|cx| {
        assert!(
            future.as_mut().poll(cx).is_pending(),
            "operation must wait for the pending transaction"
        );
        Poll::Ready(())
    })
    .await;
}

fn subscribe_rejected(result: Result<(), SubscribeError>) {
    match result.expect_err("scheduled subscribe rejection") {
        SubscribeError::UpstreamCall { upstream, source } => {
            assert_eq!(upstream, "fault");
            assert!(
                source.to_string().contains("scheduled rejection"),
                "{source}"
            );
        }
        other => panic!("expected upstream rejection, got {other:?}"),
    }
}

fn unsubscribe_rejected(result: Result<(), UnsubscribeError>) {
    match result.expect_err("scheduled unsubscribe rejection") {
        UnsubscribeError::UpstreamCall { upstream, source } => {
            assert_eq!(upstream, "fault");
            assert!(
                source.to_string().contains("scheduled rejection"),
                "{source}"
            );
        }
        other => panic!("expected upstream rejection, got {other:?}"),
    }
}

const RPC_TIMEOUT: Duration = Duration::from_millis(100);

fn assert_rpc_timeout(source: rmcp::ServiceError) {
    match source {
        rmcp::ServiceError::Timeout { timeout } => assert_eq!(timeout, RPC_TIMEOUT),
        other => panic!("expected configured RPC timeout, got {other:?}"),
    }
}

#[tokio::test]
async fn unknown_session_operations_and_duplicate_close_make_no_upstream_calls() {
    // Property: raw IDs never open sessions, even after repeated close requests.
    let h = Harness::new().await;
    for _ in 0..2 {
        bounded(h.service.drop_session("unknown")).await;
        match h
            .service
            .subscribe("unknown", &uri(0))
            .await
            .expect_err("unknown session")
        {
            SubscribeError::SessionClosed { session_id } => assert_eq!(session_id, "unknown"),
            other => panic!("expected closed session, got {other:?}"),
        }
        match h
            .service
            .unsubscribe("unknown", &uri(1))
            .await
            .expect_err("unknown session")
        {
            UnsubscribeError::SessionClosed { session_id } => assert_eq!(session_id, "unknown"),
            other => panic!("expected closed session, got {other:?}"),
        }
    }
    assert!(h.state.actions.lock().expect("actions").is_empty());
    h.assert_members(0, &[]);
    h.assert_members(1, &[]);
    h.shutdown().await;
}

#[tokio::test]
async fn subscribe_timeout_releases_transaction_for_retry_and_session_cleanup() {
    // Property: an unanswered connected RPC rolls back local ownership and releases both guards.
    for k in 0..KEYS.len() {
        let h = Harness::with_timeout(RPC_TIMEOUT).await;
        h.state.pause.store(true, Ordering::SeqCst);
        let service = h.service.clone();
        let request = tokio::spawn(async move { service.subscribe("s", &uri(k)).await });
        h.state.wait_entered().await;
        match bounded(request)
            .await
            .expect("subscribe task")
            .expect_err("timeout")
        {
            SubscribeError::UpstreamCall { upstream, source } => {
                assert_eq!(upstream, "fault");
                assert_rpc_timeout(source);
            }
            other => panic!("expected upstream timeout, got {other:?}"),
        }
        h.assert_members(k, &[]);
        bounded(h.service.drop_session("s")).await;
        // Local rollback cannot establish whether a remote server accepted the timed-out RPC.
        h.state.resume();
        h.service.register_session("s");
        bounded(h.service.subscribe("s", &uri(k)))
            .await
            .expect("retry");
        h.assert_members(k, &["s"]);
        h.state.assert_actions(k, &[(true, false), (true, false)]);
        bounded(h.service.drop_session("s")).await;
        h.assert_members(k, &[]);
        h.shutdown().await;
    }
}

#[tokio::test]
async fn unsubscribe_timeout_releases_transaction_for_retry_and_session_cleanup() {
    // Property: timeout restores local ownership, admits a retry, and cannot wedge session close.
    for k in 0..KEYS.len() {
        let h = Harness::with_timeout(RPC_TIMEOUT).await;
        h.service.subscribe("s", &uri(k)).await.expect("subscribe");
        h.state.wait_entered().await;
        h.state.pause.store(true, Ordering::SeqCst);
        let service = h.service.clone();
        let request = tokio::spawn(async move { service.unsubscribe("s", &uri(k)).await });
        h.state.wait_entered().await;
        match bounded(request)
            .await
            .expect("unsubscribe task")
            .expect_err("timeout")
        {
            UnsubscribeError::UpstreamCall { upstream, source } => {
                assert_eq!(upstream, "fault");
                assert_rpc_timeout(source);
            }
            other => panic!("expected upstream timeout, got {other:?}"),
        }
        h.assert_members(k, &["s"]);
        // The retry itself is also unanswered, proving guard release without resuming the server.
        match bounded(h.service.unsubscribe("s", &uri(k)))
            .await
            .expect_err("retry timeout")
        {
            UnsubscribeError::UpstreamCall { upstream, source } => {
                assert_eq!(upstream, "fault");
                assert_rpc_timeout(source);
            }
            other => panic!("expected upstream timeout, got {other:?}"),
        }
        h.state.wait_entered().await;
        h.assert_members(k, &["s"]);
        bounded(h.service.drop_session("s")).await;
        h.state.wait_entered().await;
        h.assert_members(k, &[]);
        h.state.assert_actions(
            k,
            &[
                (true, false),
                (false, false),
                (false, false),
                (false, false),
            ],
        );
        // No remote-state assertion: the server may accept a request even after local timeout.
        h.state.resume();
        h.state.release.add_permits(2);
        bounded(h.service.subscribe("fresh", &uri(k)))
            .await
            .expect("fresh owner");
        h.assert_members(k, &["fresh"]);
        h.shutdown().await;
    }
}

#[tokio::test]
async fn paused_rpc_allows_unrelated_keys_including_same_session() {
    // Property: neither the service nor a session serializes unrelated keys over RPC latency.
    let h = Harness::new().await;
    h.state.pause.store(true, Ordering::SeqCst);
    let service = h.service.clone();
    let slow = tokio::spawn(async move { service.subscribe("same", &uri(0)).await });
    h.state.wait_entered().await;
    // Only the already-entered call remains paused.
    h.state.pause.store(false, Ordering::SeqCst);
    bounded(h.service.subscribe("same", &uri(1)))
        .await
        .expect("same-session unrelated template progresses before release");
    bounded(
        h.service
            .subscribe("other", &resource_uri::encode("fault", "res://other")),
    )
    .await
    .expect("other-session unrelated key progresses before release");
    bounded(
        h.service
            .subscribe("same", &resource_uri::encode("other", KEYS[0])),
    )
    .await
    .expect("other upstream progresses before release");
    bounded(h.service.drop_session("other")).await;
    h.state.resume();
    bounded(slow)
        .await
        .expect("slow task")
        .expect("slow subscribe");
    h.shutdown().await;
}

#[tokio::test]
async fn close_waits_for_own_first_subscribe_but_not_unrelated_close() {
    // Property: close snapshots after its in-flight subscribe, without blocking other sessions.
    for k in 0..KEYS.len() {
        let h = Harness::new().await;
        h.state.pause.store(true, Ordering::SeqCst);
        let service = h.service.clone();
        let slow = tokio::spawn(async move { service.subscribe("closing", &uri(k)).await });
        h.state.wait_entered().await;
        let mut close = Box::pin(h.service.drop_session("closing"));
        assert_pending(close.as_mut()).await;
        bounded(h.service.drop_session("unrelated")).await;
        h.state.resume();
        bounded(slow)
            .await
            .expect("subscribe task")
            .expect("subscribe");
        bounded(close).await;
        h.assert_members(k, &[]);
        h.state.assert_active(k, false);
        h.shutdown().await;
    }
}

#[tokio::test]
async fn late_operations_during_close_are_rejected_without_retaining_tombstones() {
    // Property: late calls reject closed IDs; only explicit registration opens another session.
    let h = Harness::new().await;
    h.service.subscribe("s", &uri(0)).await.expect("subscribe");
    h.state.wait_entered().await;
    h.state.pause.store(true, Ordering::SeqCst);
    let service = h.service.clone();
    let close = tokio::spawn(async move { service.drop_session("s").await });
    h.state.wait_entered().await;
    let name = uri(1);
    let queued = Box::pin(h.service.subscribe("s", &name));
    let queued_remove = Box::pin(h.service.unsubscribe("s", &name));
    match bounded(queued).await.expect_err("closed generation") {
        SubscribeError::SessionClosed { session_id } => assert_eq!(session_id, "s"),
        other => panic!("expected closed session, got {other:?}"),
    }
    match bounded(queued_remove).await.expect_err("closed generation") {
        UnsubscribeError::SessionClosed { session_id } => assert_eq!(session_id, "s"),
        other => panic!("expected closed session, got {other:?}"),
    }
    h.state.resume();
    bounded(close).await.expect("close task");
    h.assert_members(0, &[]);
    h.assert_members(1, &[]);
    h.service.register_session("s");
    h.service
        .subscribe("s", &name)
        .await
        .expect("fresh generation");
    h.shutdown().await;
}

#[tokio::test]
async fn percent_spelling_aliases_share_transaction_key() {
    // Property: alternate namespace encodings cannot bypass pending subscribe rollback.
    for k in 0..KEYS.len() {
        let h = Harness::new().await;
        h.state.pause.store(true, Ordering::SeqCst);
        h.state.fail.store(true, Ordering::SeqCst);
        let service = h.service.clone();
        let first = tokio::spawn(async move { service.subscribe("first", &uri(k)).await });
        h.state.wait_entered().await;
        let alias = uri(k).replace("%3A", "%3a").replace("res", "%72es");
        assert_ne!(alias, uri(k));
        let mut follower = Box::pin(h.service.subscribe("second", &alias));
        assert_pending(follower.as_mut()).await;
        h.state.resume();
        subscribe_rejected(bounded(first).await.expect("first task"));
        bounded(follower).await.expect("alias retries");
        h.assert_members(k, &["second"]);
        h.state.assert_actions(k, &[(true, true), (true, false)]);
        h.shutdown().await;
    }
}

#[tokio::test]
async fn cancelled_queued_operation_never_mutates() {
    // Property: cancelling a key waiter releases its session read guard without admitting work.
    let h = Harness::new().await;
    h.state.pause.store(true, Ordering::SeqCst);
    let service = h.service.clone();
    let slow = tokio::spawn(async move { service.subscribe("owner", &uri(0)).await });
    h.state.wait_entered().await;
    let name = uri(0);
    let mut queued = Box::pin(h.service.subscribe("queued", &name));
    assert_pending(queued.as_mut()).await;
    drop(queued);
    bounded(h.service.drop_session("queued")).await;
    h.state.resume();
    bounded(slow).await.expect("task").expect("subscribe");
    h.assert_members(0, &["owner"]);
    h.state.assert_actions(0, &[(true, false)]);
    h.shutdown().await;
}

#[tokio::test]
async fn close_keeps_later_key_membership_until_that_key_is_locked() {
    // Property: closing one key does not expose other still-active keys as orphaned.
    let h = Harness::new().await;
    for k in 0..KEYS.len() {
        h.service
            .subscribe("closing", &uri(k))
            .await
            .expect("subscribe");
        h.state.wait_entered().await;
    }
    h.state.pause.store(true, Ordering::SeqCst);
    let service = h.service.clone();
    let close = tokio::spawn(async move { service.drop_session("closing").await });
    h.state.wait_entered().await;
    h.assert_members(1, &["closing"]);
    bounded(h.service.subscribe("remaining", &uri(1)))
        .await
        .expect("new template owner");
    h.assert_members(1, &["closing", "remaining"]);
    h.state.resume();
    bounded(close).await.expect("close");
    h.assert_members(0, &[]);
    h.assert_members(1, &["remaining"]);
    h.state.assert_active(1, true);
    assert_eq!(h.state.actions.lock().expect("actions").len(), 3);
    h.shutdown().await;
}

#[tokio::test]
async fn cancelled_close_waiting_for_subscribe_still_finishes_teardown() {
    // Property: removal admits cleanup before waiting, and cancellation cannot abandon it.
    let h = Harness::new().await;
    h.state.pause.store(true, Ordering::SeqCst);
    let service = h.service.clone();
    let request = tokio::spawn(async move { service.subscribe("s", &uri(0)).await });
    h.state.wait_entered().await;
    let mut close = Box::pin(h.service.drop_session("s"));
    assert_pending(close.as_mut()).await;
    drop(close);
    // A duplicate is an immediate no-op, not a wait for the admitted close.
    bounded(h.service.drop_session("s")).await;
    h.state.resume();
    bounded(request).await.expect("task").expect("subscribe");
    h.state.wait_entered().await;
    h.assert_members(0, &[]);
    h.state.assert_actions(0, &[(true, false), (false, false)]);
    h.shutdown().await;
}

#[tokio::test]
async fn cancelled_admitted_close_finishes_and_orders_new_same_key_owner() {
    // Property: admitted close survives caller cancellation and protects teardown from a new owner.
    for k in 0..KEYS.len() {
        let h = Harness::new().await;
        h.service
            .subscribe("closing", &uri(k))
            .await
            .expect("subscribe");
        h.state.wait_entered().await;
        h.state.pause.store(true, Ordering::SeqCst);
        let service = h.service.clone();
        let close = tokio::spawn(async move { service.drop_session("closing").await });
        h.state.wait_entered().await;
        close.abort();
        assert!(
            close
                .await
                .expect_err("cancelled close caller")
                .is_cancelled()
        );
        let name = uri(k);
        let mut follower = Box::pin(h.service.subscribe("new", &name));
        assert_pending(follower.as_mut()).await;
        bounded(h.service.drop_session("unrelated")).await;
        h.state.resume();
        bounded(follower)
            .await
            .expect("new owner subscribes after teardown");
        h.assert_members(k, &["new"]);
        h.state.assert_active(k, true);
        h.state
            .assert_actions(k, &[(true, false), (false, false), (true, false)]);
        h.shutdown().await;
    }
}

#[tokio::test]
async fn follower_waits_for_failed_first_subscribe_and_retries_upstream() {
    // Property: a follower cannot mistake an unaccepted upstream subscription for an established one.
    for k in 0..KEYS.len() {
        let h = Harness::new().await;
        h.state.fail.store(true, Ordering::SeqCst);
        h.state.pause.store(true, Ordering::SeqCst);
        let service = h.service.clone();
        let first = tokio::spawn(async move { service.subscribe("first", &uri(k)).await });
        h.state.wait_entered().await;
        let name = uri(k);
        let mut follower = Box::pin(h.service.subscribe("second", &name));
        assert_pending(follower.as_mut()).await;
        h.state.resume();
        subscribe_rejected(bounded(first).await.expect("first task"));
        bounded(follower).await.expect("follower retries upstream");
        h.assert_members(k, &["second"]);
        h.state.assert_active(k, true);
        h.state.assert_actions(k, &[(true, true), (true, false)]);
        h.shutdown().await;
    }
}

#[tokio::test]
async fn cancelled_subscribe_before_rejection_does_not_wedge_retry() {
    // Property: dropping the caller cannot skip rollback or turn a retry into false success.
    for k in 0..KEYS.len() {
        let h = Harness::new().await;
        h.state.fail.store(true, Ordering::SeqCst);
        h.state.pause.store(true, Ordering::SeqCst);
        let service = h.service.clone();
        let request = tokio::spawn(async move { service.subscribe("s", &uri(k)).await });
        h.state.wait_entered().await;
        request.abort();
        assert!(request.await.expect_err("aborted caller").is_cancelled());
        h.state.resume();
        bounded(h.service.subscribe("s", &uri(k)))
            .await
            .expect("retry succeeds");
        h.state.assert_actions(k, &[(true, true), (true, false)]);
        h.assert_members(k, &["s"]);
        h.state.assert_active(k, true);
        h.shutdown().await;
    }
}

#[tokio::test]
async fn failed_unsubscribe_cannot_restore_a_closed_session() {
    // Property: session close follows rollback and removes ownership permanently.
    for k in 0..KEYS.len() {
        let h = Harness::new().await;
        h.service
            .subscribe("closing", &uri(k))
            .await
            .expect("initial subscribe");
        h.state.wait_entered().await;
        h.state.fail.store(true, Ordering::SeqCst);
        h.state.pause.store(true, Ordering::SeqCst);
        let service = h.service.clone();
        let request = tokio::spawn(async move { service.unsubscribe("closing", &uri(k)).await });
        h.state.wait_entered().await;
        let mut close = Box::pin(h.service.drop_session("closing"));
        assert_pending(close.as_mut()).await;
        h.state.resume();
        unsubscribe_rejected(bounded(request).await.expect("unsubscribe task"));
        bounded(close).await;
        h.assert_members(k, &[]);
        h.state.assert_active(k, false);
        h.state
            .assert_actions(k, &[(true, false), (false, true), (false, false)]);
        h.shutdown().await;
    }
}

#[tokio::test]
async fn successful_unsubscribe_precedes_new_follower_subscribe() {
    // Property: a new subscriber reestablishes upstream state after pending last-owner teardown.
    for k in 0..KEYS.len() {
        let h = Harness::new().await;
        h.service
            .subscribe("first", &uri(k))
            .await
            .expect("initial subscribe");
        h.state.wait_entered().await;
        h.state.pause.store(true, Ordering::SeqCst);
        let service = h.service.clone();
        let request = tokio::spawn(async move { service.unsubscribe("first", &uri(k)).await });
        h.state.wait_entered().await;
        let name = uri(k);
        let mut follower = Box::pin(h.service.subscribe("second", &name));
        assert_pending(follower.as_mut()).await;
        h.state.resume();
        bounded(request)
            .await
            .expect("unsubscribe task")
            .expect("unsubscribe succeeds");
        bounded(follower).await.expect("follower succeeds");
        h.assert_members(k, &["second"]);
        h.state.assert_active(k, true);
        h.state
            .assert_actions(k, &[(true, false), (false, false), (true, false)]);
        h.shutdown().await;
    }
}

#[tokio::test]
async fn cancelled_unsubscribe_finishes_success_or_rollback_before_retry() {
    // Property: caller cancellation preserves both successful teardown and rejected teardown rollback.
    for k in 0..KEYS.len() {
        for fail in [false, true] {
            let h = Harness::new().await;
            h.service
                .subscribe("s", &uri(k))
                .await
                .expect("initial subscribe");
            h.state.wait_entered().await;
            h.state.fail.store(fail, Ordering::SeqCst);
            h.state.pause.store(true, Ordering::SeqCst);
            let service = h.service.clone();
            let request = tokio::spawn(async move { service.unsubscribe("s", &uri(k)).await });
            h.state.wait_entered().await;
            request.abort();
            assert!(request.await.expect_err("aborted caller").is_cancelled());
            h.state.resume();
            bounded(h.service.unsubscribe("s", &uri(k)))
                .await
                .expect("unsubscribe retry");
            h.assert_members(k, &[]);
            h.state.assert_active(k, false);
            if fail {
                h.state
                    .assert_actions(k, &[(true, false), (false, true), (false, false)]);
            } else {
                h.state.assert_actions(k, &[(true, false), (false, false)]);
            }
            h.shutdown().await;
        }
    }
}
