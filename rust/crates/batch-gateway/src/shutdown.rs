//! The process shutdown signal shared by every role.

use tokio::sync::watch;

/// Fires the shutdown of every [`Shutdown`] made from it.
#[derive(Debug)]
pub struct ShutdownTrigger(watch::Sender<bool>);

/// Waits for shutdown. Cheap to clone; every clone observes the same
/// trigger.
#[derive(Clone, Debug)]
pub struct Shutdown(watch::Receiver<bool>);

impl ShutdownTrigger {
    /// A trigger and its first receiver.
    #[must_use]
    pub fn new() -> (Self, Shutdown) {
        let (sender, receiver) = watch::channel(false);
        (Self(sender), Shutdown(receiver))
    }

    /// Start shutdown. Idempotent.
    pub fn trigger(&self) {
        self.0.send_replace(true);
    }
}

impl Shutdown {
    /// Resolve once shutdown has started, or the trigger is gone.
    pub async fn signalled(&mut self) {
        if self.0.wait_for(|started| *started).await.is_err() {
            tracing::debug!("shutdown trigger dropped");
        }
    }

    /// Whether shutdown has started.
    #[must_use]
    pub fn is_signalled(&self) -> bool {
        *self.0.borrow()
    }
}

/// Resolve on SIGTERM or SIGINT.
///
/// # Errors
///
/// Returns the I/O error if a signal handler cannot be installed.
pub async fn os_signal() -> std::io::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = terminate.recv() => tracing::info!("received SIGTERM"),
        result = tokio::signal::ctrl_c() => {
            result?;
            tracing::info!("received SIGINT");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::shutdown::ShutdownTrigger;

    #[tokio::test]
    async fn every_clone_sees_the_trigger() {
        let (trigger, shutdown) = ShutdownTrigger::new();
        let mut other = shutdown.clone();
        assert!(!shutdown.is_signalled());
        trigger.trigger();
        other.signalled().await;
        assert!(shutdown.is_signalled());
        let (trigger, mut dropped) = ShutdownTrigger::new();
        drop(trigger);
        dropped.signalled().await;
    }
}
