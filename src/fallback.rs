//! Sequential, cancellable attempts; errors from one host do not leak into the UI.
use crate::models::Server;
use std::future::Future;
use tokio_util::sync::CancellationToken;

#[derive(Debug, PartialEq, Eq)]
pub enum AttemptError<E> {
    Retry(E),
    Stop(E),
}
#[derive(Debug, PartialEq, Eq)]
pub enum Failure<E> {
    Exhausted,
    Cancelled,
    Stopped(E),
}

pub async fn try_servers<T, E, F, Fut>(
    servers: Vec<Server>,
    cancel: &CancellationToken,
    mut attempt: F,
) -> Result<T, Failure<E>>
where
    F: FnMut(Server) -> Fut,
    Fut: Future<Output = Result<T, AttemptError<E>>>,
{
    for server in servers {
        if cancel.is_cancelled() { return Err(Failure::Cancelled); }
        // The attempt handles cancellation itself so it can clean up partial files.
        let result = attempt(server).await;
        if cancel.is_cancelled() { return Err(Failure::Cancelled); }
        match result {
            Ok(value) => return Ok(value),
            Err(AttemptError::Retry(_)) => continue,
            Err(AttemptError::Stop(error)) => return Err(Failure::Stopped(error)),
        }
    }
    if cancel.is_cancelled() { Err(Failure::Cancelled) } else { Err(Failure::Exhausted) }
}
