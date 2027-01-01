//! `turso-visibility` finds the items that a branch adds or changes and that
//! have more visibility than their uses need. It also finds the fields that
//! break the struct rule: the fields of a struct with methods are private, and
//! the fields of a struct without methods have the visibility of the struct.
//! `scripts/lint/visibility.sh` builds and runs it.
//!
//! The same binary has two roles. The command runs `cargo check` with the
//! binary as `RUSTC_WORKSPACE_WRAPPER`. In that role, the binary is a driver:
//! it compiles each crate of the workspace and records facts about the crate.
//! Then the command reads the facts and finds the lowest visibility of each
//! changed item.

#![feature(rustc_private)]

extern crate rustc_ast;
extern crate rustc_data_structures;
extern crate rustc_driver;
extern crate rustc_hir;
extern crate rustc_interface;
extern crate rustc_lexer;
extern crate rustc_lint;
extern crate rustc_middle;
extern crate rustc_parse;
extern crate rustc_session;
extern crate rustc_span;

mod cargo;
mod check;
mod cli;
mod diff;
mod driver;
mod facts;
mod fix;
mod names;
mod scan;

use std::path::Path;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    // Cargo runs a workspace wrapper as `<wrapper> <path of rustc> <arguments>`.
    let is_rustc = |arg: &String| {
        Path::new(arg)
            .file_stem()
            .is_some_and(|stem| stem == "rustc")
    };
    if args.get(1).is_some_and(is_rustc) {
        std::process::exit(driver::run(args[1..].to_vec()));
    }
    std::process::exit(cli::run(&args[1..]));
}
