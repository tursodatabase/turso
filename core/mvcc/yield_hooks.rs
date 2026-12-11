use std::fmt::Debug;

use crate::mvcc::yield_points::{FailureInjector, YieldInjector, YieldPoint};
use crate::state_machine::TransitionResult;
use crate::sync::Arc;
use crate::types::IOCompletions;
use crate::types::IOResult;
use crate::Completion;
use crate::LimboError;

pub trait YieldPointMarker: Copy + Debug {
    const POINT_COUNT: u8;

    fn ordinal(self) -> u8;

    fn point(self) -> YieldPoint {
        YieldPoint::new(
            self.ordinal(),
            Self::POINT_COUNT,
            std::any::type_name::<Self>(),
        )
    }
}

impl YieldPoint {
    pub(crate) fn new(ordinal: u8, point_count: u8, family: &'static str) -> Self {
        Self {
            ordinal,
            point_count,
            family,
        }
    }
}

pub(crate) struct YieldContext {
    pub(crate) injector: Option<Arc<dyn YieldInjector>>,
    pub(crate) failure_injector: Option<Arc<dyn FailureInjector>>,
    pub(crate) instance_id: u64,
    pub(crate) selection_key: u64,
}

impl YieldContext {
    pub(crate) fn new(
        injector: Option<Arc<dyn YieldInjector>>,
        failure_injector: Option<Arc<dyn FailureInjector>>,
        instance_id: u64,
        selection_key: u64,
    ) -> Self {
        Self {
            injector,
            failure_injector,
            instance_id,
            selection_key,
        }
    }
}

pub(crate) trait ProvidesYieldContext {
    fn yield_context(&self) -> YieldContext;
}

/// The number of yield injectors and failure injectors that connections have
/// installed. While it is zero, no injection point can yield or fail, so the
/// injection macros skip `yield_context`, which upgrades the connection of a
/// cursor and clones its two injectors at each injection point.
///
/// This is a std atomic, not one of `crate::sync`, because it is a static.
#[cfg(any(test, injected_yields))]
static INSTALLED_INJECTORS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// Returns false when no connection has an injector, so that no injection
/// point can yield or fail.
#[cfg(any(test, injected_yields))]
#[inline(always)]
pub(crate) fn injectors_installed() -> bool {
    INSTALLED_INJECTORS.load(std::sync::atomic::Ordering::Acquire) != 0
}

/// Counts an injector that a connection installs (`installed` is true), or
/// that it clears or drops with the connection (`installed` is false).
#[cfg(any(test, injected_yields))]
pub(crate) fn count_installed_injector(installed: bool) {
    if installed {
        INSTALLED_INJECTORS.fetch_add(1, std::sync::atomic::Ordering::Release);
    } else {
        INSTALLED_INJECTORS.fetch_sub(1, std::sync::atomic::Ordering::Release);
    }
}

pub(crate) fn maybe_inject_transition_yield<T, P: YieldPointMarker>(
    injector: Option<&Arc<dyn YieldInjector>>,
    instance_id: u64,
    selection_key: u64,
    point: P,
) -> Option<TransitionResult<T>> {
    let should_yield = injector
        .is_some_and(|injector| injector.should_yield(instance_id, selection_key, point.point()));
    if should_yield {
        tracing::debug!(?point, "injecting MVCC yield");
        return Some(TransitionResult::Io(IOCompletions(Completion::new_yield())));
    }
    None
}

pub(crate) fn maybe_inject_io_yield<T, P: YieldPointMarker>(
    injector: Option<&Arc<dyn YieldInjector>>,
    instance_id: u64,
    selection_key: u64,
    point: P,
) -> Option<IOResult<T>> {
    let should_yield = injector
        .is_some_and(|injector| injector.should_yield(instance_id, selection_key, point.point()));
    if should_yield {
        tracing::debug!(?point, "injecting MVCC yield");
        return Some(IOResult::IO(IOCompletions(Completion::new_yield())));
    }
    None
}

pub(crate) fn maybe_inject_transition_failure<P: YieldPointMarker>(
    injector: Option<&Arc<dyn FailureInjector>>,
    instance_id: u64,
    selection_key: u64,
    point: P,
) -> Option<LimboError> {
    let err = injector
        .and_then(|injector| injector.should_fail(instance_id, selection_key, point.point()));
    if let Some(ref err) = err {
        tracing::debug!(?point, %err, "injecting MVCC failure");
    }
    err
}
