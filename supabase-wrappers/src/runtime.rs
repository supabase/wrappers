//! Async runtime which keeps Postgres interrupts working while blocked on I/O
//!
//! Postgres callbacks are synchronous, so FDWs have to block the backend while
//! waiting on async I/O. A plain `tokio::runtime::Runtime::block_on()` waits
//! inside tokio's event loop, which never looks at Postgres' interrupt flags,
//! so a backend stuck on an unresponsive remote ignores query cancel,
//! `statement_timeout` and `pg_terminate_backend()`.
//!
//! This module takes the same approach as `postgres_fdw` (see
//! `libpqsrv_get_result()`): the backend waits in `WaitLatchOrSocket()` and
//! runs `CHECK_FOR_INTERRUPTS()` every time it wakes up. To make that possible
//! the work is split:
//!
//! - socket and timer readiness is handled by tokio's I/O driver on a single
//!   background thread, shared by every FDW instance in the backend;
//! - the future itself is polled on the backend's main thread, so it doesn't
//!   need to be `Send` and can still call Postgres functions;
//! - when the I/O driver wakes the future, the waker writes a byte to a
//!   process-local socket pair which `WaitLatchOrSocket()` is watching.
//!   Postgres signal handlers set `MyLatch`, which wakes the same wait.
//!
//! Nothing wakes up periodically: the backend sleeps until there is I/O, a
//! timer fires, or Postgres sets the latch.
//!
//! On interrupt, `CHECK_FOR_INTERRUPTS()` raises an `ERROR` (or exits on
//! `FATAL`), which unwinds through [`Runtime::block_on`] and drops the
//! in-flight future, closing any connections it owns.
//!
//! Futures which block inside `poll()` without yielding (e.g. synchronous I/O)
//! can't be interrupted this way, use [`Runtime::run_blocking`] for those.

use pgrx::pg_sys;
use std::future::Future;
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};
use tokio::runtime::Builder;
use tokio::task::JoinHandle;

/// The process-wide tokio runtime driving I/O and timers for all FDWs
static TOKIO_RUNTIME: OnceLock<tokio::runtime::Runtime> = OnceLock::new();

/// How long [`Runtime::run_blocking`] waits for blocking work to stop after
/// interrupting it on backend termination, before letting the process exit
pub const TERMINATION_GRACE_MS: u64 = 1000;

/// Whether the next `CHECK_FOR_INTERRUPTS()` will terminate the backend
fn termination_pending() -> bool {
    unsafe {
        pg_sys::InterruptPending != 0
            && pg_sys::ProcDiePending != 0
            && pg_sys::InterruptHoldoffCount == 0
            && pg_sys::CritSectionCount == 0
    }
}

/// Process-local socket pair used by wakers to wake up the backend's latch wait
static WAKE_PIPE: OnceLock<WakePipe> = OnceLock::new();

struct WakePipe {
    rx: UnixStream,
    tx: UnixStream,
}

impl WakePipe {
    fn new() -> io::Result<Self> {
        let (rx, tx) = UnixStream::pair()?;
        rx.set_nonblocking(true)?;
        tx.set_nonblocking(true)?;
        Ok(Self { rx, tx })
    }

    fn drain(&self) {
        let mut buf = [0u8; 64];
        while matches!((&self.rx).read(&mut buf), Ok(n) if n > 0) {}
    }
}

impl std::fmt::Debug for WakePipe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WakePipe").finish_non_exhaustive()
    }
}

/// Waker for a single `block_on()` call
struct BlockOnWaker {
    notified: AtomicBool,
    pipe: &'static WakePipe,
}

impl Wake for BlockOnWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        // Called from tokio's worker thread, so no Postgres functions here.
        if !self.notified.swap(true, Ordering::AcqRel) {
            // A full socket buffer already guarantees a pending wakeup.
            let _ = (&self.pipe.tx).write(&[1]);
        }
    }
}

/// Postgres signals must be handled on the backend's main thread, so make sure
/// they're never delivered to the runtime's threads.
fn block_all_signals() {
    unsafe {
        let mut set = std::mem::MaybeUninit::<libc::sigset_t>::uninit();
        libc::sigfillset(set.as_mut_ptr());
        libc::pthread_sigmask(libc::SIG_BLOCK, set.as_ptr(), std::ptr::null_mut());
    }
}

fn tokio_runtime() -> io::Result<&'static tokio::runtime::Runtime> {
    if let Some(rt) = TOKIO_RUNTIME.get() {
        return Ok(rt);
    }
    let rt = Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("wrappers-io")
        .on_thread_start(block_all_signals)
        .enable_all()
        .build()?;
    Ok(TOKIO_RUNTIME.get_or_init(|| rt))
}

fn wake_pipe() -> io::Result<&'static WakePipe> {
    if let Some(pipe) = WAKE_PIPE.get() {
        return Ok(pipe);
    }
    let pipe = WakePipe::new()?;
    Ok(WAKE_PIPE.get_or_init(|| pipe))
}

/// Async runtime handle for FDWs which keeps Postgres interrupts working
///
/// Create it with [`create_interruptible_runtime`](crate::utils::create_interruptible_runtime).
/// All instances share one process-wide tokio runtime, so creating and copying
/// it is cheap.
#[derive(Clone, Copy, Debug)]
pub struct Runtime {
    rt: &'static tokio::runtime::Runtime,
    pipe: &'static WakePipe,
}

impl Runtime {
    pub(crate) fn new() -> io::Result<Self> {
        Ok(Self {
            rt: tokio_runtime()?,
            pipe: wake_pipe()?,
        })
    }

    /// Runs a future to completion on the current thread, servicing Postgres
    /// interrupts while waiting
    ///
    /// If a query cancel or `statement_timeout` arrives while waiting, the
    /// corresponding Postgres error is raised and the future is dropped. On
    /// backend termination Postgres exits the process directly from
    /// `CHECK_FOR_INTERRUPTS()` without unwinding, so the future is not
    /// dropped, but the process exits.
    ///
    /// Must be called from the backend's main thread.
    pub fn block_on<F: Future>(&self, fut: F) -> F::Output {
        self.block_on_inner(fut, |_, _| {})
    }

    /// Like [`Runtime::block_on`], but calls `before_exit` right before a
    /// pending backend termination is processed, i.e. right before Postgres
    /// exits the process. Nothing is unwound in that case, so this is the
    /// last chance to stop work running on other threads.
    fn block_on_inner<F: Future>(
        &self,
        fut: F,
        mut before_exit: impl FnMut(Pin<&mut F>, &mut Context<'_>),
    ) -> F::Output {
        let _guard = self.rt.enter();
        let state = Arc::new(BlockOnWaker {
            notified: AtomicBool::new(false),
            pipe: self.pipe,
        });
        let waker = Waker::from(state.clone());
        let mut cx = Context::from_waker(&waker);
        let mut fut = pin!(fut);

        loop {
            if let Poll::Ready(output) = fut.as_mut().poll(&mut cx) {
                return output;
            }

            // Only sleep if the future wasn't woken while it was being polled.
            if !state.notified.load(Ordering::Acquire) {
                self.wait(-1);
            }
            self.pipe.drain();
            state.notified.store(false, Ordering::Release);

            if termination_pending() {
                before_exit(fut.as_mut(), &mut cx);
            }

            // Raises an error on cancel, which drops `fut`, or exits the
            // process on termination.
            pgrx::check_for_interrupts!();
        }
    }

    /// Waits until the latch is set, the wake socket is readable or `timeout`
    /// milliseconds pass (-1 waits forever).
    fn wait(&self, timeout: std::ffi::c_long) {
        let mut events =
            pg_sys::WL_LATCH_SET | pg_sys::WL_SOCKET_READABLE | pg_sys::WL_EXIT_ON_PM_DEATH;
        if timeout >= 0 {
            events |= pg_sys::WL_TIMEOUT;
        }
        unsafe {
            pg_sys::WaitLatchOrSocket(
                pg_sys::MyLatch,
                events as _,
                self.pipe.rx.as_raw_fd(),
                timeout as _,
                pg_sys::PG_WAIT_EXTENSION,
            );
            pg_sys::ResetLatch(pg_sys::MyLatch);
        }
    }

    /// Runs blocking code on the runtime's blocking thread pool, servicing
    /// Postgres interrupts while waiting for it to finish
    ///
    /// For synchronous libraries which can't be polled. If a query cancel,
    /// `statement_timeout` or backend termination arrives while waiting,
    /// `on_interrupt` is called to make `f` stop early (e.g. by interrupting a
    /// query). On cancel the Postgres error is raised without waiting for `f`
    /// to return. On termination, the process is about to exit while `f` may
    /// still be running on another thread (racing with exit handlers and C++
    /// static destructors), so `f` is given up to
    /// [`TERMINATION_GRACE_MS`] to return before exiting.
    ///
    /// `f` must not call any Postgres functions, since it doesn't run on the
    /// backend's main thread.
    pub fn run_blocking<F, R>(&self, f: F, on_interrupt: impl FnOnce()) -> R
    where
        F: FnOnce() -> R + Send + 'static,
        R: Send + 'static,
    {
        struct OnDrop<C: FnOnce()>(Option<C>);

        impl<C: FnOnce()> Drop for OnDrop<C> {
            fn drop(&mut self) {
                if let Some(f) = self.0.take() {
                    f();
                }
            }
        }

        let task = self.rt.spawn_blocking(f);
        let mut on_interrupt = OnDrop(Some(on_interrupt));
        let result = self.block_on_inner(task, |mut task, cx| {
            // Termination doesn't unwind, so `on_interrupt` has to be called
            // here, and `f` waited for before the process exits.
            if let Some(interrupt) = on_interrupt.0.take() {
                interrupt();
            }
            let deadline = Instant::now() + Duration::from_millis(TERMINATION_GRACE_MS);
            loop {
                if task.as_mut().poll(cx).is_ready() {
                    return;
                }
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return;
                }
                self.wait(left.as_millis().max(1) as _);
                self.pipe.drain();
            }
        });
        on_interrupt.0 = None;

        match result {
            Ok(output) => output,
            Err(err) => std::panic::resume_unwind(err.into_panic()),
        }
    }

    /// Spawns a `Send` future onto the runtime's worker thread
    ///
    /// The task must not call any Postgres functions, since it doesn't run on
    /// the backend's main thread. The runtime outlives FDW instances, so tasks
    /// which shouldn't outlive the instance have to be aborted explicitly.
    pub fn spawn<F>(&self, fut: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.rt.spawn(fut)
    }
}
