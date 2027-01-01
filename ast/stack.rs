//! Stack checks for the recursive passes over a statement.

pub const LIMIT_EXCEEDED: &str = "stack depth limit exceeded";

#[cfg(feature = "stacker")]
thread_local! {
    static RESERVE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Keep the first check's reserve until the outermost caller returns.
#[must_use]
pub struct Guard {
    #[cfg(feature = "stacker")]
    previous: Option<usize>,
    // Drop must restore the reserve on the same thread.
    #[cfg(feature = "stacker")]
    thread: std::marker::PhantomData<*const ()>,
}

impl Guard {
    #[cfg(feature = "stacker")]
    pub fn enter() -> Result<Self, &'static str> {
        Self::reserve(0)
    }

    /// Keep extra room for each level when a later pass uses more stack.
    #[cfg(feature = "stacker")]
    pub fn reserve(extra: usize) -> Result<Self, &'static str> {
        // A zero reading can mean a task runs on an alternate stack.
        let left = stacker::remaining_stack().filter(|n| *n != 0);
        let previous = if let Some(left) = left {
            let saved = RESERVE.get();
            // Leave enough room to return an error between checks. A fixed
            // 256 KiB would refuse even SELECT 1 on a 128 KiB thread.
            let base = if saved == 0 {
                (left / 4).clamp(24 * 1024, 256 * 1024)
            } else {
                saved
            };
            let limit = base.saturating_add(extra);
            if left < limit {
                return Err(LIMIT_EXCEEDED);
            }
            RESERVE.set(limit);
            Some(saved)
        } else {
            None
        };
        Ok(Self {
            previous,
            thread: std::marker::PhantomData,
        })
    }

    #[cfg(feature = "stacker")]
    pub fn measured(&self) -> bool {
        self.previous.is_some()
    }

    #[cfg(not(feature = "stacker"))]
    #[inline]
    pub fn enter() -> Result<Self, &'static str> {
        Ok(Self {})
    }
}

#[cfg(feature = "stacker")]
impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(previous) = self.previous {
            RESERVE.set(previous);
        }
    }
}

#[cfg(all(test, feature = "stacker"))]
mod tests {
    use super::*;

    #[test]
    fn an_error_does_not_change_the_reserve_for_the_caller() {
        let outer = Guard::enter().unwrap();
        if !outer.measured() {
            return;
        }
        let reserve = RESERVE.get();
        {
            let _inner = Guard::reserve(1024).unwrap();
            assert_eq!(RESERVE.get(), reserve + 1024);
            assert_eq!(Guard::reserve(usize::MAX).err(), Some(LIMIT_EXCEEDED));
            assert_eq!(RESERVE.get(), reserve + 1024);
        }
        assert_eq!(RESERVE.get(), reserve);
        drop(outer);
        assert_eq!(RESERVE.get(), 0);
    }
}
