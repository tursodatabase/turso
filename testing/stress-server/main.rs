//! The stress tool of Turso.
//!
//! The tool has two parts. The server has the database open, and it is the
//! only process that does. A test command is a small unit of work that talks
//! to the server: a few transactions, a checkpoint, an integrity check. A
//! driver decides which test commands run, how many of them run at the same
//! time, and when.
//!
//! - `turso_stress_server server` runs the server. `turso_stress_server client <command>`
//!   runs one test command against it. The Antithesis test template
//!   `testing/antithesis/stress-server` starts the test commands in this way.
//! - Without a subcommand, the tool runs the local mode. One process has the
//!   server and a scheduler that starts the test commands.

mod checkpoint;
mod checks;
mod commands;
mod events;
mod faults;
mod fts;
mod local;
mod logging;
mod opts;
mod progress;
mod protocol;
mod rng;
mod schema;
mod server;
mod session;
mod sql;
mod sql_logging;
#[cfg(not(shuttle))]
mod tcp;

use std::process::ExitCode;

use clap::Parser;

use crate::opts::Opts;

fn main() -> ExitCode {
    let opts = Opts::parse();
    match opts.mode {
        None => local::main(opts.local),
        #[cfg(not(shuttle))]
        Some(opts::Mode::Server(opts)) => tcp::server_main(opts),
        #[cfg(not(shuttle))]
        Some(opts::Mode::Client(opts)) => tcp::client_main(opts),
        #[cfg(shuttle)]
        Some(_) => {
            eprintln!("Error: a Shuttle build has only the local mode");
            ExitCode::FAILURE
        }
    }
}
