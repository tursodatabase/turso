//! Runs the tool on a small workspace in a new git repository: a base commit,
//! and changes in the working tree.

use std::path::{Path, PathBuf};
use std::process::Command;

const TOOL: &str = env!("CARGO_BIN_EXE_turso-visibility");

const DEFAULT_ARGS: &[&str] = &["--workspace", "--all-targets"];

const WORKSPACE: &str = r#"[workspace]
members = ["a", "b", "marker"]
resolver = "2"
"#;

const A_MANIFEST: &str = r#"[package]
name = "a"
version = "0.1.0"
edition = "2021"

[dependencies]
marker = { path = "../marker" }
"#;

const B_MANIFEST: &str = r#"[package]
name = "b"
version = "0.1.0"
edition = "2021"

[dependencies]
a = { path = "../a" }
"#;

const MARKER_MANIFEST: &str = r#"[package]
name = "marker"
version = "0.1.0"
edition = "2021"

[lib]
proc-macro = true
"#;

/// Has the names of `turso_macros::keep_visibility` and of
/// `turso_macros::KeepVisibility`, so the tool sees the same attributes.
const MARKER: &str = r#"use proc_macro::TokenStream;

#[proc_macro_attribute]
pub fn keep_visibility(_: TokenStream, item: TokenStream) -> TokenStream {
    item
}

#[proc_macro_derive(KeepVisibility, attributes(keep_visibility))]
pub fn derive_keep_visibility(_: TokenStream) -> TokenStream {
    TokenStream::new()
}
"#;

const A_BASE: &str = r#"pub mod m {
    pub fn old_helper() -> u32 {
        1
    }
}

pub fn entry() -> u32 {
    m::old_helper()
}
"#;

const B_BASE: &str = r#"pub fn call() -> u32 {
    a::entry()
}
"#;

const A_BRANCH: &str = r#"pub mod m {
    pub fn old_helper() -> u32 {
        1
    }

    pub fn new_helper() -> u32 {
        2
    }

    pub mod inner {
        pub fn deep() -> u32 {
            super::new_helper()
        }
    }

    pub fn only_in_tests() -> u32 {
        3
    }

    pub fn not_used() -> u32 {
        4
    }

    #[marker::keep_visibility("public API")]
    pub fn api() -> u32 {
        5
    }

    #[marker::keep_visibility("not needed")]
    pub fn used_by_b() -> u32 {
        6
    }
}

pub fn entry() -> u32 {
    m::old_helper() + m::inner::deep()
}

#[cfg(test)]
mod tests {
    #[test]
    fn only_in_tests() {
        assert_eq!(super::m::only_in_tests(), 3);
    }
}
"#;

const B_BRANCH: &str = r#"pub fn call() -> u32 {
    a::entry() + a::m::used_by_b()
}
"#;

/// `A_BRANCH` after `--fix`, and after the changes that `--fix` does not do.
const A_DONE: &str = r#"pub mod m {
    pub fn old_helper() -> u32 {
        1
    }

    fn new_helper() -> u32 {
        2
    }

    pub(crate) mod inner {
        pub(crate) fn deep() -> u32 {
            super::new_helper()
        }
    }

    #[cfg(test)]
    pub(crate) fn only_in_tests() -> u32 {
        3
    }

    #[marker::keep_visibility("public API")]
    pub fn api() -> u32 {
        5
    }

    pub fn used_by_b() -> u32 {
        6
    }
}

pub fn entry() -> u32 {
    m::old_helper() + m::inner::deep()
}

#[cfg(test)]
mod tests {
    #[test]
    fn only_in_tests() {
        assert_eq!(super::m::only_in_tests(), 3);
    }
}
"#;

const OTHER_WORKSPACE: &str = r#"[workspace]
members = ["a", "b", "c", "x"]
resolver = "2"
"#;

/// A package that does not depend on `a`.
const C_MANIFEST: &str = r#"[package]
name = "c"
version = "0.1.0"
edition = "2021"
"#;

const OTHER_A_MANIFEST: &str = r#"[package]
name = "a"
version = "0.1.0"
edition = "2021"
"#;

const X_MANIFEST: &str = r#"[package]
name = "x"
version = "0.1.0"
edition = "2021"

[dependencies]
a = { path = "../a" }
"#;

/// Each item has the lowest visibility that all code needs, but `cargo check`
/// on Linux does not compile all uses. The field `y` breaks the struct rule,
/// because `offset_of!` uses it in an other module.
const OTHER_A: &str = r#"pub mod m {
    pub(crate) trait T {
        fn go(&self) -> u32;
    }

    impl T for u32 {
        fn go(&self) -> u32 {
            *self
        }
    }

    pub fn local() -> u32 {
        2u32.go()
    }
}

pub mod n {
    use crate::m::*;

    pub fn call_t() -> u32 {
        1u32.go()
    }
}

pub mod p {
    pub struct P {
        pub(crate) y: u32,
    }

    impl P {
        pub fn get(&self) -> u32 {
            self.y
        }
    }

    pub fn mk() -> P {
        P { y: 2 }
    }
}

pub fn off() -> usize {
    core::mem::offset_of!(p::P, y)
}

pub mod d {
    /// ```
    /// assert_eq!(a::d::doc_only(), 7);
    /// ```
    pub fn doc_only() -> u32 {
        7
    }

    pub fn user() -> u32 {
        doc_only()
    }
}

pub mod w {
    pub(crate) fn win_helper() -> u32 {
        3
    }

    pub(crate) fn macro_helper() -> u32 {
        4
    }

    pub(crate) fn file_helper() -> u32 {
        5
    }

    pub fn excluded_helper() -> u32 {
        6
    }

    pub fn outside_helper() -> u32 {
        7
    }

    pub fn unrelated() -> u32 {
        8
    }

    pub fn shadowed() -> u32 {
        9
    }

    pub(crate) fn statement_helper() -> u32 {
        10
    }

    pub(crate) fn module_helper() -> u32 {
        11
    }

    pub fn linux() -> u32 {
        let local = win_helper() + macro_helper() + file_helper();
        let local = local + statement_helper() + module_helper();
        local + excluded_helper() + outside_helper() + unrelated() + shadowed()
    }
}

pub fn platform() -> u32 {
    #[cfg(windows)]
    let x = w::statement_helper();
    #[cfg(not(windows))]
    let x = 0;
    x
}

mod module_cfg;

#[cfg(windows)]
pub fn on_windows() -> u32 {
    w::win_helper()
}

macro_rules! items {
    ($($item:item)*) => {
        $($item)*
    };
}

items! {
    #[cfg(target_os = "windows")]
    pub fn on_windows_in_macro() -> u32 {
        w::macro_helper()
    }
}

#[cfg(windows)]
mod win;

pub mod r {
    /// A trait method that returns `impl Trait` has an associated type
    /// without a name.
    pub trait Numbers {
        fn numbers(&self) -> impl Iterator<Item = u32>;
    }

    impl Numbers for u32 {
        fn numbers(&self) -> impl Iterator<Item = u32> {
            0..*self
        }
    }
}
"#;

/// No build loads this file.
const OTHER_A_WIN: &str = "pub fn f() -> u32 {\n    crate::w::file_helper()\n}\n";

/// The build loads this file, but `cfg` removes its code.
const OTHER_A_MODULE_CFG: &str = r#"#![cfg(windows)]

pub fn on_windows() -> u32 {
    crate::w::module_helper()
}
"#;

const OTHER_B: &str = r#"fn main() {
    let p = a::p::mk();
    let sum = a::m::local() + a::n::call_t() + p.get() + a::d::user() + a::w::linux();
    let sum = sum + a::platform();
    let numbers: u32 = a::r::Numbers::numbers(&3).sum();
    println!("{} {} {}", sum, a::off(), numbers);
}
"#;

/// The cargo arguments of the test exclude this crate.
const OTHER_X: &str = "pub fn use_it() -> u32 {\n    a::w::excluded_helper()\n}\n";

/// The code of `c` that `cfg` removes names `unrelated`, but `c` cannot use `a`.
const OTHER_C: &str = r#"#[cfg(windows)]
pub fn on_windows() -> u32 {
    unrelated()
}

pub fn unrelated() -> u32 {
    0
}
"#;

/// The example names `shadowed`, but it does not use `a::w::shadowed`.
const OTHER_EXAMPLE: &str = r#"fn shadowed() -> u32 {
    0
}

fn main() {
    println!("{}", shadowed() + a::d::user());
}
"#;

/// A package outside the workspace that uses the code of `a`.
const Y_MANIFEST: &str = r#"[package]
name = "y"
version = "0.1.0"
edition = "2021"

[dependencies]
a = { path = "../a" }

[workspace]
"#;

const OTHER_Y: &str = "pub fn use_it() -> u32 {\n    a::w::outside_helper()\n}\n";

/// A package outside the workspace that has no path dependency on `a`, so
/// it cannot use the code of the workspace.
const Z_MANIFEST: &str = r#"[package]
name = "z"
version = "0.1.0"
edition = "2021"

[workspace]
"#;

const OTHER_Z: &str = "pub fn unrelated() -> u32 {\n    0\n}\n";

const DEAD_WORKSPACE: &str = r#"[workspace]
members = ["a", "b"]
resolver = "2"
"#;

/// With a lower visibility, `rustc` reports a variant that no code
/// constructs, a field of a variant that no code reads, and a method of a
/// trait that no code calls. A pattern does not construct a variant, and
/// neither does an arm of a `match` that needs the same variant. `rustc`
/// ignores the code that `#[derive(Debug)]` and `#[derive(Clone)]` make, and
/// an `impl` block does not use its trait or its self type. Other crates can
/// expand `call_helper!`. The struct `S` has a method, so its fields need the
/// lowest visibility.
const DEAD_A: &str = r#"pub enum E {
    A,
    B,
}

pub enum F {
    A(u32),
}

pub enum G {
    A,
    B,
}

fn same(g: G) -> (G, u32) {
    match g {
        G::A => (G::A, 1),
        G::B => (G::B, 2),
    }
}

pub trait Tr {
    fn used(&self) -> u32;
    fn unused(&self) -> u32;
}

impl Tr for u32 {
    fn used(&self) -> u32 {
        *self
    }

    fn unused(&self) -> u32 {
        0
    }
}

pub trait Marker {}

impl Marker for u32 {}

#[derive(Debug, Clone)]
pub struct S {
    pub x: u32,
    pub y: u32,
}

impl S {
    fn total(&self) -> u32 {
        self.y
    }
}

#[derive(Debug)]
pub struct Never;

pub mod m {
    pub fn helper() -> u32 {
        1
    }
}

#[macro_export]
macro_rules! call_helper {
    () => {
        $crate::m::helper()
    };
}

pub fn f() -> u32 {
    let e = match E::A {
        E::A => 1,
        E::B => 2,
    };
    let _f = F::A(3);
    let (_g, n) = same(G::A);
    let s = S { x: 1, y: 2 };
    let text = format!("{:?}", s.clone());
    e + n + 1u32.used() + s.total() + text.len() as u32 + m::helper()
}
"#;

/// The struct rule. `Counter` has methods in an inherent `impl` block. `Name`
/// has a method in a trait `impl` block of an other file. The other structs
/// have no methods: a derive does not count.
const STRUCT_A: &str = r#"pub mod m {
    #[derive(marker::KeepVisibility)]
    pub struct Counter {
        pub count: u32,
        pub limit: u32,
        #[keep_visibility("the crate `b` reads the size of a step")]
        pub step: u32,
        total: u32,
    }

    impl Counter {
        pub fn start(step: u32) -> Counter {
            Counter {
                count: 0,
                limit: 10,
                step,
                total: 0,
            }
        }

        pub fn bump(&mut self) -> u32 {
            self.count += self.step;
            self.total += 1;
            self.count + self.total
        }
    }

    #[derive(Debug, Clone, Default)]
    pub struct Point {
        pub x: u32,
        y: u32,
        pub(crate) z: u32,
    }

    pub fn sum(point: &Point) -> u32 {
        point.x + point.y + point.z
    }

    pub struct Name {
        pub text: String,
    }

    pub struct Pair(pub u32, u32);

    pub fn pair() -> Pair {
        Pair(1, 2)
    }

    pub fn second(pair: &Pair) -> u32 {
        pair.1
    }

    struct Hidden(u32);

    pub struct Holder {
        inner: Hidden,
    }

    pub fn hold() -> Holder {
        Holder { inner: Hidden(3) }
    }

    pub fn held(holder: &Holder) -> u32 {
        holder.inner.0
    }

    #[derive(marker::KeepVisibility)]
    pub struct Token {
        #[keep_visibility("not needed")]
        pub id: u32,
        #[keep_visibility("only `token` makes a secret")]
        secret: u32,
    }

    pub fn token() -> Token {
        Token { id: 1, secret: 2 }
    }

    pub fn check(token: &Token) -> bool {
        token.secret == 2
    }

    pub(crate) struct Config {
        pub depth: u32,
    }
}

mod show;

pub fn depth() -> u32 {
    let config = m::Config { depth: 4 };
    config.depth
}
"#;

const STRUCT_A_SHOW: &str = r#"use crate::m::Name;
use std::fmt;

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}
"#;

const STRUCT_B: &str = r#"use a::m::{Counter, Name, Point};

fn main() {
    let mut counter = Counter::start(2);
    let name = Name {
        text: "n".to_string(),
    };
    let pair = a::m::pair();
    let token = a::m::token();
    let sum = counter.bump() + counter.limit + counter.step + a::m::sum(&Point::default());
    let sum = sum + pair.0 + a::m::second(&pair) + a::m::held(&a::m::hold()) + token.id;
    if a::m::check(&token) {
        println!("{} {name}", sum + a::depth());
    }
}
"#;

const DEAD_B: &str = "fn main() {\n    println!(\"{}\", a::f());\n}\n";

#[test]
fn finds_and_fixes_the_changed_items() {
    let dir = new_repo(
        "fixture",
        &[
            ("Cargo.toml", WORKSPACE),
            ("a/Cargo.toml", A_MANIFEST),
            ("a/src/lib.rs", A_BASE),
            ("b/Cargo.toml", B_MANIFEST),
            ("b/src/lib.rs", B_BASE),
            ("marker/Cargo.toml", MARKER_MANIFEST),
            ("marker/src/lib.rs", MARKER),
        ],
    );
    write(&dir, "a/src/lib.rs", A_BRANCH);
    write(&dir, "b/src/lib.rs", B_BRANCH);

    let expected = "\
a/src/lib.rs:6: function `m::new_helper` can be private, not `pub`
a/src/lib.rs:10: module `m::inner` can be `pub(crate)`, not `pub`
a/src/lib.rs:11: function `m::inner::deep` can be `pub(crate)`, not `pub`
a/src/lib.rs:16: function `m::only_in_tests` is used only in tests. Write `#[cfg(test)]` on it, or write `keep_visibility` on it.
a/src/lib.rs:20: function `m::not_used` is not used. Remove it, or write `keep_visibility` on it.
a/src/lib.rs:29: remove `keep_visibility` from function `m::used_by_b`: it needs `pub` also without it
";
    let (code, stdout) = run_tool(&dir, &[], DEFAULT_ARGS);
    assert_eq!(code, 1, "{stdout}");
    assert_eq!(
        stdout.strip_suffix(
            "\nTo change the visibility of these items, run `scripts/lint/visibility.sh --fix`.\n"
        ),
        Some(expected)
    );

    let (code, stdout) = run_tool(&dir, &["--fix"], DEFAULT_ARGS);
    assert_eq!(code, 1, "{stdout}");
    assert!(
        stdout.contains("Changed the visibility of 3 items."),
        "{stdout}"
    );
    let fixed = std::fs::read_to_string(dir.join("a/src/lib.rs")).unwrap();
    for line in [
        "    fn new_helper",
        "    pub(crate) mod inner {",
        "        pub(crate) fn deep",
    ] {
        assert!(fixed.contains(line), "{fixed}");
    }

    write(&dir, "a/src/lib.rs", A_DONE);
    let (code, stdout) = run_tool(&dir, &[], DEFAULT_ARGS);
    assert_eq!(code, 0, "{stdout}");
    assert_eq!(
        stdout,
        "The changed items have the visibility that the rules give them.\n"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The tool does not compile doctests, code for other platforms, crates that
/// the cargo arguments exclude, and packages outside the workspace. It must not
/// report an item that such code can use. A trait method call and `offset_of!`
/// also use items.
#[test]
fn keeps_the_items_that_other_code_uses() {
    let dir = new_repo(
        "fixture-other-code",
        &[
            ("Cargo.toml", OTHER_WORKSPACE),
            ("a/Cargo.toml", OTHER_A_MANIFEST),
            ("a/src/lib.rs", "pub fn base() {}\n"),
            ("b/Cargo.toml", B_MANIFEST),
            ("b/src/main.rs", "fn main() {}\n"),
            ("c/Cargo.toml", C_MANIFEST),
            ("c/src/lib.rs", ""),
            ("x/Cargo.toml", X_MANIFEST),
            ("x/src/lib.rs", ""),
        ],
    );
    write(&dir, "a/src/lib.rs", OTHER_A);
    write(&dir, "a/src/win.rs", OTHER_A_WIN);
    write(&dir, "a/src/module_cfg.rs", OTHER_A_MODULE_CFG);
    write(&dir, "a/examples/demo.rs", OTHER_EXAMPLE);
    write(&dir, "b/src/main.rs", OTHER_B);
    write(&dir, "c/src/lib.rs", OTHER_C);
    write(&dir, "x/src/lib.rs", OTHER_X);
    write(&dir, "y/Cargo.toml", Y_MANIFEST);
    write(&dir, "y/src/lib.rs", OTHER_Y);
    write(&dir, "z/Cargo.toml", Z_MANIFEST);
    write(&dir, "z/src/lib.rs", OTHER_Z);

    let cargo_args = ["--workspace", "--all-targets", "--exclude", "x"];
    let (code, stdout) = run_tool(&dir, &[], &cargo_args);
    assert_eq!(code, 1, "{stdout}");
    let expected = "\
a/src/lib.rs:27: warning: field `p::P::y` must be private, not `pub(crate)`, because its struct has methods. \
Use a method in the code of other modules, or write `keep_visibility` on the field.
a/src/lib.rs:79: function `w::unrelated` can be private, not `pub`
a/src/lib.rs:83: function `w::shadowed` can be private, not `pub`

To change the visibility of these items, run `scripts/lint/visibility.sh --fix`.
";
    assert_eq!(stdout, expected);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The tool must not lower a visibility if `rustc` then reports dead code, or
/// if code in other crates then cannot use an item.
#[test]
fn keeps_the_visibility_that_dead_code_and_macros_need() {
    let dir = new_repo(
        "fixture-dead-code",
        &[
            ("Cargo.toml", DEAD_WORKSPACE),
            ("a/Cargo.toml", OTHER_A_MANIFEST),
            ("a/src/lib.rs", "pub fn base() {}\n"),
            ("b/Cargo.toml", B_MANIFEST),
            ("b/src/main.rs", "fn main() {}\n"),
        ],
    );
    write(&dir, "a/src/lib.rs", DEAD_A);
    write(&dir, "b/src/main.rs", DEAD_B);

    let (code, stdout) = run_tool(&dir, &[], DEFAULT_ARGS);
    assert_eq!(code, 1, "{stdout}");
    let expected = "\
a/src/lib.rs:37: trait `Marker` is not used. Remove it, or write `keep_visibility` on it.
a/src/lib.rs:43: field `S::x` is never read. Remove it, or write `keep_visibility` on it.
a/src/lib.rs:44: field `S::y` can be private, not `pub`
a/src/lib.rs:54: struct `Never` is not used. Remove it, or write `keep_visibility` on it.

To change the visibility of these items, run `scripts/lint/visibility.sh --fix`.
";
    assert_eq!(stdout, expected);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The tool makes a field private if its struct has methods and only the
/// module of the struct uses the field. It gives a field the visibility of its
/// struct if the struct has no methods. The other fields that break the struct
/// rule give a warning, and with `--deny-struct-fields` they fail the command.
#[test]
fn checks_and_fixes_the_fields_of_structs() {
    let dir = new_repo(
        "fixture-struct-fields",
        &[
            ("Cargo.toml", WORKSPACE),
            ("a/Cargo.toml", A_MANIFEST),
            ("a/src/lib.rs", "pub fn base() {}\n"),
            ("b/Cargo.toml", B_MANIFEST),
            ("b/src/main.rs", "fn main() {}\n"),
            ("marker/Cargo.toml", MARKER_MANIFEST),
            ("marker/src/lib.rs", MARKER),
        ],
    );
    write(&dir, "a/src/lib.rs", STRUCT_A);
    write(&dir, "a/src/show.rs", STRUCT_A_SHOW);
    write(&dir, "b/src/main.rs", STRUCT_B);

    let methods = "because its struct has methods. \
Use a method in the code of other modules, or write `keep_visibility` on the field.";
    let hidden = "A type of the field has less visibility than the struct. \
Give the type the visibility of the struct, or write `keep_visibility` on the field.";
    let expected = format!(
        "\
a/src/lib.rs:4: field `m::Counter::count` can be private, not `pub`
a/src/lib.rs:5: warning: field `m::Counter::limit` must be private, not `pub`, {methods}
a/src/lib.rs:31: warning: field `m::Point::y` must be `pub`, not private, because its struct has no methods
a/src/lib.rs:32: warning: field `m::Point::z` must be `pub`, not `pub(crate)`, because its struct has no methods
a/src/lib.rs:40: warning: field `m::Name::text` must be private, not `pub`, {methods}
a/src/lib.rs:43: warning: field `m::Pair::1` must be `pub`, not private, because its struct has no methods
a/src/lib.rs:56: warning: field `m::Holder::inner` must be `pub`, not private, because its struct has no methods. {hidden}
a/src/lib.rs:69: warning: remove `keep_visibility` from field `m::Token::id`: it needs `pub` also without it
a/src/lib.rs:84: warning: field `m::Config::depth` must be `pub(crate)`, not `pub`, because its struct has no methods

To change the visibility of these items, run `scripts/lint/visibility.sh --fix`.
"
    );
    let (code, stdout) = run_tool(&dir, &[], DEFAULT_ARGS);
    assert_eq!(code, 1, "{stdout}");
    assert_eq!(stdout, expected);

    // The findings that `--fix` does not fix are warnings.
    let (code, stdout) = run_tool(&dir, &["--fix"], DEFAULT_ARGS);
    assert_eq!(code, 0, "{stdout}");
    assert!(
        stdout.contains("Changed the visibility of 5 items."),
        "{stdout}"
    );
    let fixed = std::fs::read_to_string(dir.join("a/src/lib.rs")).unwrap();
    for line in [
        "\n        count: u32,",
        "\n        pub y: u32,",
        "\n        pub z: u32,",
        "    pub struct Pair(pub u32, pub u32);",
        "\n        pub(crate) depth: u32,",
    ] {
        assert!(fixed.contains(line), "{fixed}");
    }

    let warnings = format!(
        "\
a/src/lib.rs:5: warning: field `m::Counter::limit` must be private, not `pub`, {methods}
a/src/lib.rs:40: warning: field `m::Name::text` must be private, not `pub`, {methods}
a/src/lib.rs:56: warning: field `m::Holder::inner` must be `pub`, not private, because its struct has no methods. {hidden}
a/src/lib.rs:69: warning: remove `keep_visibility` from field `m::Token::id`: it needs `pub` also without it
"
    );
    let (code, stdout) = run_tool(&dir, &[], DEFAULT_ARGS);
    assert_eq!(code, 0, "{stdout}");
    assert_eq!(stdout, warnings);
    let (code, stdout) = run_tool(&dir, &["--deny-struct-fields"], DEFAULT_ARGS);
    assert_eq!(code, 1, "{stdout}");
    assert_eq!(stdout, warnings.replace("warning: ", ""));
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Makes a git repository with the files in a commit.
fn new_repo(name: &str, files: &[(&str, &str)]) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR")).join(name);
    if dir.exists() {
        std::fs::remove_dir_all(&dir).unwrap();
    }
    for (file, text) in files {
        write(&dir, file, text);
    }
    write(&dir, ".gitignore", "/target\n");
    git(&dir, &["init", "--quiet"]);
    git(&dir, &["add", "."]);
    git(&dir, &["commit", "--quiet", "-m", "base"]);
    dir
}

fn write(dir: &Path, file: &str, text: &str) {
    let path = dir.join(file);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

/// Runs git with a configuration that does not depend on the user.
fn git(dir: &Path, args: &[&str]) {
    let config = [
        "user.name=test",
        "user.email=test@example.com",
        "commit.gpgsign=false",
    ];
    let status = Command::new("git")
        .args(config.iter().flat_map(|setting| ["-c", setting]))
        .args(args)
        .current_dir(dir)
        .status()
        .unwrap();
    assert!(status.success(), "git {args:?} failed");
}

/// Returns the exit code and the standard output.
fn run_tool(dir: &Path, args: &[&str], cargo_args: &[&str]) -> (i32, String) {
    let output = Command::new(TOOL)
        .args(args)
        .args(["--base", "HEAD", "--"])
        .args(cargo_args)
        .current_dir(dir)
        .output()
        .unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let code = output.status.code().unwrap();
    if code == 2 {
        panic!(
            "the tool failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    (code, stdout)
}
