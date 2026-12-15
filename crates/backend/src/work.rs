//! Keep a caller's admission slot until a backend blocking job actually finishes.

use std::sync::Arc;

use tokio::task::JoinHandle;

tokio::task_local! {
    static PERMIT: Arc<dyn Send + Sync>;
}

/// Makes the caller's admission permit available to [`spawn_blocking`] while polling `request`.
/// The scope follows the future across worker threads. It does not propagate to child tasks.
pub async fn with_work_permit<F: Future>(permit: Arc<dyn Send + Sync>, request: F) -> F::Output {
    PERMIT.scope(permit, request).await
}

/// Runs a backend job with the current request's permit, if any. Dropping the join handle
/// cannot stop an active blocking job, so the closure must own the permit until it returns.
/// The caller supplies the tracing span for the closure.
pub fn spawn_blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> JoinHandle<T> {
    let permit = PERMIT.try_with(Arc::clone).ok();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
}
