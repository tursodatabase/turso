#[cfg(shuttle)]
pub mod sync {
    pub use super::async_rwlock::AsyncRwLock;
    pub use shuttle::sync::atomic;
    pub use shuttle::sync::{Arc, Mutex, Weak};
    pub use std::sync::Mutex as StdMutex;
}

#[cfg(not(shuttle))]
pub mod sync {
    pub use super::async_rwlock::AsyncRwLock;
    pub use std::sync::{atomic, Arc, Mutex, Mutex as StdMutex, Weak};
}

#[cfg(shuttle)]
mod async_rwlock {
    use shuttle::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

    pub struct AsyncRwLock<T: ?Sized> {
        inner: RwLock<T>,
    }

    impl<T> AsyncRwLock<T> {
        pub fn new(value: T) -> Self {
            Self {
                inner: RwLock::new(value),
            }
        }
    }

    impl<T: ?Sized> AsyncRwLock<T> {
        pub async fn read(&self) -> RwLockReadGuard<'_, T> {
            self.inner.read().unwrap()
        }

        pub async fn write(&self) -> RwLockWriteGuard<'_, T> {
            self.inner.write().unwrap()
        }
    }
}

#[cfg(not(shuttle))]
mod async_rwlock {
    use tokio::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

    pub struct AsyncRwLock<T: ?Sized> {
        inner: RwLock<T>,
    }

    impl<T> AsyncRwLock<T> {
        pub fn new(value: T) -> Self {
            Self {
                inner: RwLock::new(value),
            }
        }
    }

    impl<T: ?Sized> AsyncRwLock<T> {
        pub async fn read(&self) -> RwLockReadGuard<'_, T> {
            self.inner.read().await
        }

        pub async fn write(&self) -> RwLockWriteGuard<'_, T> {
            self.inner.write().await
        }
    }
}

#[cfg(shuttle)]
pub mod thread {
    pub use shuttle::hint::spin_loop;
    pub use shuttle::thread::{
        current, panicking, park, scope, sleep, spawn, yield_now, Builder, JoinHandle, Scope,
        ScopedJoinHandle, Thread, ThreadId,
    };
    pub use shuttle::thread_local;
}

#[cfg(not(shuttle))]
pub mod thread {
    pub use std::hint::spin_loop;
    pub use std::thread::{
        current, panicking, park, scope, spawn, Builder, JoinHandle, Scope, ScopedJoinHandle,
        Thread, ThreadId,
    };
    pub use std::thread_local;
    pub use tokio::task::yield_now;
    pub use tokio::time::sleep;
}

#[cfg(shuttle)]
pub mod future {
    pub use shuttle::future::{spawn_local as spawn, JoinHandle};

    /// Shuttle has no clock, so a sleep only lets the other tasks run.
    pub async fn sleep(_duration: std::time::Duration) {
        shuttle::future::yield_now().await;
    }
}

#[cfg(not(shuttle))]
pub mod future {
    pub use tokio::{spawn, task::JoinHandle, time::sleep};
}

#[cfg(shuttle)]
pub fn shuttle_config() -> shuttle::Config {
    let mut config = shuttle::Config::default();
    config.stack_size *= 10;
    config.max_steps = shuttle::MaxSteps::FailAfter(10_000_000);
    config
}

/// Under shuttle, reset the scheduler's step counter to mark that the test is
/// making progress. The `max_steps` bound exists to catch livelocks (schedules
/// where no task ever completes work), not to cap total workload size: a full
/// stress run consumes steps proportional to `--nr-commands`, the number of
/// test commands, so without resets a large-but-healthy run trips the bound on
/// unlucky seeds. Call this after each completed test command so the bound
/// instead measures "steps since the last completed command".
#[cfg(shuttle)]
pub fn note_progress() {
    shuttle::current::reset_step_count();
}

#[cfg(not(shuttle))]
pub fn note_progress() {}
