//! The thread a connection's SQLite work runs on.
//!
//! SQLite works on whichever thread calls it, and the app awaits its drivers from the UI thread,
//! so a slow statement run in place freezes the window and leaves nobody able to press Stop.

use std::sync::mpsc;
use std::time::Duration;

use tokio::sync::oneshot;
use zqlz_core::{Result, ZqlzError};

type Job = Box<dyn FnOnce() + Send>;

/// A frame costs about 16 ms, so waiting at most this long on the calling thread keeps a quick
/// statement from costing a frame; a slower statement must still leave the thread free.
const QUICK_STATEMENT: Duration = Duration::from_millis(5);

/// Runs jobs one at a time, in the order they were sent. The thread ends with the last clone.
#[derive(Clone)]
pub(crate) struct Worker {
    jobs: mpsc::Sender<Job>,
}

fn stopped() -> ZqlzError {
    ZqlzError::Connection("The SQLite connection's thread has stopped; reconnect".into())
}

impl Worker {
    pub(crate) fn start() -> Result<Self> {
        let (jobs, queue) = mpsc::channel::<Job>();
        std::thread::Builder::new()
            .name("zqlz-sqlite".into())
            .spawn(move || queue.into_iter().for_each(|job| job()))
            .map_err(|error| {
                ZqlzError::Connection(format!("Could not start a thread for SQLite: {error}"))
            })?;
        Ok(Self { jobs })
    }

    pub(crate) fn send(&self, job: impl FnOnce() + Send + 'static) -> Result<()> {
        #[cfg(any(test, feature = "test-support"))]
        if RUN_IN_PLACE.get() {
            job();
            return Ok(());
        }
        self.jobs.send(Box::new(job)).map_err(|_| stopped())
    }

    pub(crate) async fn run<T: Send + 'static>(
        &self,
        work: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (reply, result) = oneshot::channel();
        let (finished_signal, finished) = mpsc::channel::<()>();
        self.send(move || {
            let sent = reply.send(work()).is_ok();
            if !sent {
                tracing::debug!("SQLite finished work nobody waits for any more");
            }
            drop(finished_signal);
        })?;
        if finished.recv_timeout(QUICK_STATEMENT) == Err(mpsc::RecvTimeoutError::Timeout) {
            tracing::trace!("SQLite statement still running; its caller goes on meanwhile");
        }
        result.await.map_err(|_| stopped())?
    }
}

#[cfg(any(test, feature = "test-support"))]
thread_local! {
    static RUN_IN_PLACE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Makes SQLite work requested by this thread run on this thread. GPUI's test executor is
/// deterministic: it neither waits for other threads nor lets them wake its tasks.
#[cfg(any(test, feature = "test-support"))]
pub fn run_on_calling_thread(enabled: bool) {
    RUN_IN_PLACE.set(enabled);
}
