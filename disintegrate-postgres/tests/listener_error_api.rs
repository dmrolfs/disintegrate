#![cfg(feature = "listener")]

use disintegrate_postgres::{Error, PgEventListenerError, PgEventListenerErrorKind};

#[test]
fn retry_policy_can_classify_typed_listener_errors_without_debug_text() {
    let error: PgEventListenerError<std::io::Error> = PgEventListenerError {
        listener_id: "projection.v1".to_owned(),
        kind: PgEventListenerErrorKind::InitTransaction {
            source: Error::Database(sqlx::Error::PoolTimedOut),
        },
    };
    assert!(matches!(
        error.kind,
        PgEventListenerErrorKind::InitTransaction {
            source: Error::Database(sqlx::Error::PoolTimedOut)
        }
    ));
}
