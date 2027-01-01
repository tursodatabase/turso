//! The allocator that a loaded extension uses.
//!
//! The host and a loaded extension each contain their own copy of an allocator, and a copy can
//! free only the memory that it allocated. The two free the memory of each other: names, table
//! schemas and values. Thus the host gives its allocator to the extension.

use std::alloc::{GlobalAlloc, Layout};
use std::sync::OnceLock;

/// The allocator of the host, as functions that an extension can call.
#[repr(C)]
#[derive(Clone, Copy)]
pub struct HostAllocFns {
    pub alloc: unsafe extern "C" fn(size: usize, align: usize) -> *mut u8,
    pub realloc:
        unsafe extern "C" fn(ptr: *mut u8, size: usize, align: usize, new_size: usize) -> *mut u8,
    pub dealloc: unsafe extern "C" fn(ptr: *mut u8, size: usize, align: usize),
}

/// The type of `turso_set_allocator`, which `register_extension!` exports. The host calls it
/// before `register_extension`.
pub type SetAllocatorFn = unsafe extern "C" fn(host: HostAllocFns);

static HOST: OnceLock<HostAllocFns> = OnceLock::new();

/// Makes [`HostAllocator`] use the allocator of the host. Only the first call has an effect,
/// because the extension can already hold memory from that host.
///
/// # Safety
/// The functions must be one allocator, and they must stay valid while the extension is loaded.
/// Call this before the extension allocates memory. After this call, [`HostAllocator`] frees all
/// memory with the host, also memory that came from the fallback.
pub unsafe fn install_host_allocator(host: HostAllocFns) {
    let _ = HOST.set(host);
}

/// The global allocator of a loaded extension. It uses `F` if the host does not give an
/// allocator, as versions before `turso_set_allocator` do not.
pub struct HostAllocator<F>(pub F);

unsafe impl<F: GlobalAlloc> GlobalAlloc for HostAllocator<F> {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        match HOST.get() {
            Some(host) => unsafe { (host.alloc)(layout.size(), layout.align()) },
            None => unsafe { self.0.alloc(layout) },
        }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        match HOST.get() {
            Some(host) => unsafe { (host.dealloc)(ptr, layout.size(), layout.align()) },
            None => unsafe { self.0.dealloc(ptr, layout) },
        }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        match HOST.get() {
            Some(host) => unsafe { (host.realloc)(ptr, layout.size(), layout.align(), new_size) },
            None => unsafe { self.0.realloc(ptr, layout, new_size) },
        }
    }
}
