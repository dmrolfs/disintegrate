// Real-event lifecycle regressions; tokens coordinate handler entry and destruction.
use super::*;
use std::future::pending;
use tokio::time::timeout;

#[derive(Clone, Copy)]
enum Behavior {
    Fail,
    Panic,
    Block,
}

struct Handler {
    id: &'static str,
    gate: Option<CancellationToken>,
    query: StreamQuery<PgEventId, ShoppingCartEvent>,
    behavior: Behavior,
    entered: CancellationToken,
    dropped: CancellationToken,
}
struct OnDrop(CancellationToken);
impl Drop for OnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
#[async_trait]
impl EventListener<PgEventId, ShoppingCartEvent> for Handler {
    type Error = sqlx::Error;
    fn id(&self) -> &'static str {
        self.id
    }
    fn query(&self) -> &StreamQuery<PgEventId, ShoppingCartEvent> {
        &self.query
    }
    async fn handle(
        &self,
        _: PersistedEvent<PgEventId, ShoppingCartEvent>,
    ) -> Result<(), Self::Error> {
        let _drop = OnDrop(self.dropped.clone());
        self.entered.cancel();
        if let Some(gate) = &self.gate {
            gate.cancelled().await;
        }
        match self.behavior {
            Behavior::Fail => Err(sqlx::Error::RowNotFound),
            Behavior::Panic => panic!("test handler panic"),
            Behavior::Block => pending().await,
        }
    }
}
async fn listener(
    pool: PgPool,
    behavior: Behavior,
    retry: impl Retry<sqlx::Error> + Send + Sync + Clone + 'static,
) -> (
    PgEventListener<ShoppingCartEvent, Json<ShoppingCartEvent>>,
    CancellationToken,
    CancellationToken,
) {
    let store = PgEventStore::try_new(pool, Json::default()).await.unwrap();
    store
        .append(
            vec![ShoppingCartEvent::Added(CartEventPayload {
                cart_id: "cart".into(),
                product_id: "product".into(),
                quantity: 1,
            })],
            query!(ShoppingCartEvent),
            0,
        )
        .await
        .unwrap();
    let entered = CancellationToken::new();
    let dropped = CancellationToken::new();
    let handler = Handler {
        id: "lifecycle",
        gate: None,
        query: query!(ShoppingCartEvent),
        behavior,
        entered: entered.clone(),
        dropped: dropped.clone(),
    };
    (
        PgEventListener::builder(store).register_listener(
            handler,
            PgEventListenerConfig::poller(Duration::from_millis(10)).with_retry(retry),
        ),
        entered,
        dropped,
    )
}
#[sqlx::test]
async fn terminal_retry_reaches_owner_without_shutdown(pool: PgPool) {
    let (listener, _, _) = listener(pool, Behavior::Fail, |_, _| RetryAction::Abort).await;
    let result = timeout(
        Duration::from_secs(2),
        listener.start_with_shutdown(pending()),
    )
    .await
    .expect("terminal failure hidden behind shutdown");
    assert!(
        matches!(result, Err(Error::ListenerAborted { listener_id }) if listener_id == "lifecycle")
    );
}
#[sqlx::test]
async fn handler_panic_reaches_owner_without_shutdown(pool: PgPool) {
    let (listener, _, _) = listener(pool, Behavior::Panic, |_, _| RetryAction::Abort).await;
    let result = timeout(
        Duration::from_secs(2),
        listener.start_with_shutdown(pending()),
    )
    .await
    .expect("panic hidden behind shutdown");
    assert!(matches!(result, Err(Error::ListenerTask(error)) if error.is_panic()));
}
#[sqlx::test]
async fn dropping_owner_aborts_in_flight_handler(pool: PgPool) {
    let (listener, entered, dropped) =
        listener(pool, Behavior::Block, |_, _| RetryAction::Abort).await;
    let owner = tokio::spawn(listener.start());
    timeout(Duration::from_secs(2), entered.cancelled())
        .await
        .unwrap();
    owner.abort();
    assert!(owner.await.unwrap_err().is_cancelled());
    timeout(Duration::from_secs(2), dropped.cancelled())
        .await
        .expect("handler outlived its owner");
}
#[sqlx::test]
async fn terminal_failure_aborts_and_drains_a_blocked_sibling(pool: PgPool) {
    let (listener, entered, dropped) =
        listener(pool, Behavior::Block, |_, _| RetryAction::Abort).await;
    let listener = listener.register_listener(
        Handler {
            id: "failing_sibling",
            gate: Some(entered),
            query: query!(ShoppingCartEvent),
            behavior: Behavior::Fail,
            entered: CancellationToken::new(),
            dropped: CancellationToken::new(),
        },
        PgEventListenerConfig::poller(Duration::from_millis(10))
            .with_retry(|_, _| RetryAction::Abort),
    );
    let result = timeout(
        Duration::from_secs(2),
        listener.start_with_shutdown(pending()),
    )
    .await
    .unwrap();
    assert!(
        matches!(result, Err(Error::ListenerAborted { listener_id }) if listener_id == "failing_sibling")
    );
    assert!(
        dropped.is_cancelled(),
        "owner returned before sibling stopped"
    );
}
struct ParkedExecutor(CancellationToken);
#[async_trait]
impl EventListenerExecutor<ShoppingCartEvent> for ParkedExecutor {
    async fn init(&self) -> Result<(), Error> {
        Ok(())
    }
    fn run(
        &self,
        tasks: &mut JoinSet<Result<(), Error>>,
    ) -> Option<ExecutorWaker<ShoppingCartEvent>> {
        let guard = OnDrop(self.0.clone());
        tasks.spawn(async move {
            let _guard = guard;
            pending().await
        });
        Some(ExecutorWaker {
            wake_tx: watch::channel(true).0,
            query: query!(ShoppingCartEvent),
        })
    }
}
#[tokio::test]
async fn notifier_connection_failure_is_reported_and_aborts_peers() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://unused:unused@localhost/unused")
        .unwrap();
    pool.close().await;
    let mut listener = PgEventListener::builder(PgEventStore::<
        ShoppingCartEvent,
        Json<ShoppingCartEvent>,
    >::new_uninitialized(pool, Json::default()))
    .uninitialized();
    let dropped = CancellationToken::new();
    listener
        .executors
        .push(Box::new(ParkedExecutor(dropped.clone())));
    let result = timeout(
        Duration::from_secs(2),
        listener.start_with_shutdown(pending()),
    )
    .await
    .unwrap();
    assert!(matches!(
        result,
        Err(Error::Database(sqlx::Error::PoolClosed))
    ));
    assert!(
        dropped.is_cancelled(),
        "notifier failure left an executor alive"
    );
}
#[sqlx::test]
async fn shutdown_interrupts_retry_sleep(pool: PgPool) {
    let retrying = CancellationToken::new();
    let signal = retrying.clone();
    let (listener, _, _) = listener(pool, Behavior::Fail, move |_, _| {
        signal.cancel();
        RetryAction::Wait {
            duration: Duration::from_secs(3600),
        }
    })
    .await;
    let stop = CancellationToken::new();
    let owner = tokio::spawn(listener.start_with_shutdown(stop.clone().cancelled_owned()));
    timeout(Duration::from_secs(2), retrying.cancelled())
        .await
        .unwrap();
    stop.cancel();
    timeout(Duration::from_secs(2), owner)
        .await
        .expect("shutdown waited for retry delay")
        .unwrap()
        .unwrap();
}
