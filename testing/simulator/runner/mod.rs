pub(crate) mod bugbase;
pub mod cli;
pub mod clock;
pub(crate) mod differential;
pub(crate) mod doublecheck;
pub(crate) mod env;
pub mod execution;
#[expect(dead_code)]
mod file;
pub(crate) mod io;
pub mod memory;
pub(crate) mod swarm;

const FAULT_ERROR_MSG: &str = "Injected Fault";

pub(crate) trait SimIO: turso_core::IO {
    fn inject_fault(&self, fault: bool);

    /// Inject faults selectively per database file.
    /// Each entry in `faults` is `(path_stem, should_fault)`.
    /// Files whose path contains a given stem get that fault setting.
    fn inject_fault_selective(&self, faults: &[(&str, bool)]);

    fn print_stats(&self);

    fn syncing(&self) -> bool;

    fn close_files(&self);

    /// Discard writes not covered by a completed successful file sync.
    fn power_loss(&self) -> turso_core::Result<()>;

    fn persist_files(&self) -> anyhow::Result<()>;
}
