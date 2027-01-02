//! The fault library of the server process.
//!
//! `testing/stress-server/fault-library` is a C library that fails calls of the C
//! library: a write that writes only a part of its bytes, and a write, a
//! sync or a truncate that fails. The server process loads it with
//! `LD_PRELOAD`. The library fails no call until the server arms it for a
//! test command.

use std::ffi::c_int;

use crate::protocol::FaultKind;

/// The functions of the fault library that this process loaded.
#[derive(Clone, Copy)]
pub(crate) struct FaultLibrary {
    arm: unsafe extern "C" fn(c_int, u32, u64),
    disarm: unsafe extern "C" fn(),
    injected: unsafe extern "C" fn() -> u64,
}

impl FaultLibrary {
    /// Find the library in this process. The result is `None` if the process
    /// did not load it.
    pub(crate) fn find() -> Option<Self> {
        #[cfg(unix)]
        {
            let address = |name: &std::ffi::CStr| {
                // SAFETY: the name is a C string, and the handle asks for
                // the symbols of the process.
                let address = unsafe { libc::dlsym(libc::RTLD_DEFAULT, name.as_ptr()) };
                (!address.is_null()).then_some(address)
            };
            let arm = address(c"stress_faults_arm")?;
            let disarm = address(c"stress_faults_disarm")?;
            let injected = address(c"stress_faults_injected")?;
            // SAFETY: `testing/stress-server/fault-library/stress-faults.c` gives these
            // signatures to the functions with these names.
            unsafe {
                Some(Self {
                    arm: std::mem::transmute::<
                        *mut libc::c_void,
                        unsafe extern "C" fn(c_int, u32, u64),
                    >(arm),
                    disarm: std::mem::transmute::<*mut libc::c_void, unsafe extern "C" fn()>(
                        disarm,
                    ),
                    injected: std::mem::transmute::<*mut libc::c_void, unsafe extern "C" fn() -> u64>(
                        injected,
                    ),
                })
            }
        }
        #[cfg(not(unix))]
        None
    }

    /// Fail the next `count` calls with a fault of the kind `kind`. `seed`
    /// selects the sizes of the short writes.
    pub(crate) fn arm(&self, kind: FaultKind, count: u32, seed: u64) {
        // The numbers of `enum fault_kind` of the library.
        let kind = match kind {
            FaultKind::ShortWrite => 0,
            FaultKind::NoSpace => 1,
            FaultKind::IoError => 2,
        };
        // SAFETY: the function takes each value of these types.
        unsafe { (self.arm)(kind, count, seed) }
    }

    /// Fail no more calls, until the next [`Self::arm`].
    pub(crate) fn disarm(&self) {
        // SAFETY: the function has no precondition.
        unsafe { (self.disarm)() }
    }

    /// Give the number of calls that the library failed in this process.
    pub(crate) fn injected(&self) -> u64 {
        // SAFETY: the function has no precondition.
        unsafe { (self.injected)() }
    }

    /// A library for a test, with the functions of the test.
    #[cfg(test)]
    pub(crate) fn fake(
        arm: unsafe extern "C" fn(c_int, u32, u64),
        disarm: unsafe extern "C" fn(),
        injected: unsafe extern "C" fn() -> u64,
    ) -> Self {
        Self {
            arm,
            disarm,
            injected,
        }
    }
}
