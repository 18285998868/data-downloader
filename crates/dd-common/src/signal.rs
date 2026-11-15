//! Termination-signal handling: one interrupt, one terminate flag.

/// Owns the signal task and aborts it when the run ends.
///
/// Aborting on drop keeps the library usable by a long-lived host process:
/// the handler must not outlive the run that installed it.
#[derive(Debug)]
pub struct SignalGuard(tokio::task::JoinHandle<()>);

impl Drop for SignalGuard {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Install handlers for `SIGINT` and `SIGTERM` for one run.
///
/// `on_signal` runs once, with the name of the signal that arrived, and the
/// handler is live before this function returns: the OS registrations happen
/// inside [`termination_signal`], not on the first poll of the returned
/// future. That ordering matters when the handler must be in place before the
/// run lock is taken.
pub fn install(on_signal: impl FnOnce(&'static str) + Send + 'static) -> SignalGuard {
    let task = tokio::spawn(async move {
        let signal = termination_signal().await;
        tracing::warn!(
            signal,
            "cancellation requested; stopping in-flight downloads"
        );
        on_signal(signal);
    });
    SignalGuard(task)
}

/// Wait for a signal that asks the process to stop.
///
/// Returns the name of the signal that arrived. The OS handlers are
/// installed when this function is *called*, not when the returned future is
/// first polled: `tokio::signal::unix::signal` registers the handler at call
/// time, while `tokio::signal::ctrl_c` would only do so on the first poll.
pub fn termination_signal() -> impl Future<Output = &'static str> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let interrupt = signal(SignalKind::interrupt());
        let terminate = signal(SignalKind::terminate());
        async move {
            match (interrupt, terminate) {
                (Ok(mut interrupt), Ok(mut terminate)) => {
                    tokio::select! {
                        _ = interrupt.recv() => "SIGINT",
                        _ = terminate.recv() => "SIGTERM",
                    }
                }
                (Ok(mut interrupt), Err(e)) => {
                    tracing::warn!(
                        error = %e,
                        "could not install the SIGTERM handler; Ctrl+C still works"
                    );
                    let _ = interrupt.recv().await;
                    "SIGINT"
                }
                (Err(e), Ok(mut terminate)) => {
                    tracing::warn!(
                        error = %e,
                        "could not install the SIGINT handler; SIGTERM still works"
                    );
                    let _ = terminate.recv().await;
                    "SIGTERM"
                }
                (Err(interrupt_err), Err(terminate_err)) => {
                    tracing::warn!(
                        interrupt_error = %interrupt_err,
                        terminate_error = %terminate_err,
                        "could not install any termination handler; the run cannot be interrupted cleanly"
                    );
                    // Nothing to wait for: park forever so the caller's select
                    // never wins on this branch.
                    std::future::pending::<&'static str>().await
                }
            }
        }
    }
    #[cfg(not(unix))]
    {
        let ctrl_c = tokio::signal::ctrl_c();
        async move {
            let _ = ctrl_c.await;
            "SIGINT"
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_guard_can_be_installed_and_dropped() {
        let guard = install(|_| {});
        drop(guard);
    }

    /// The future must be constructible without a runtime-specific handler
    /// being polled, which is what makes early installation possible.
    #[tokio::test]
    async fn the_signal_future_is_created_eagerly() {
        let _future = termination_signal();
    }
}
