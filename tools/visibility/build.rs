use std::hash::{Hash, Hasher};

// The compiler crates link to libraries in `<sysroot>/lib`. That directory is
// not on the default search paths of the linker and of the loader. The tool
// also gets the sysroot, so that it runs cargo with the same compiler.
fn main() {
    let rustc = std::env::var("RUSTC").expect("cargo sets RUSTC");
    let output = std::process::Command::new(rustc)
        .args(["--print", "sysroot"])
        .output()
        .expect("rustc --print sysroot");
    let sysroot = String::from_utf8(output.stdout).expect("the sysroot is UTF-8");
    let sysroot = sysroot.trim();
    println!("cargo:rustc-env=TURSO_VISIBILITY_SYSROOT={sysroot}");
    let lib = format!("{sysroot}/lib");
    println!("cargo:rustc-link-search=native={lib}");
    println!("cargo:rustc-link-arg=-Wl,-rpath,{lib}");

    // Cargo does not compile a crate again when the driver changes. Thus the
    // facts files have the hash of the code that wrote them, and the tool
    // does not read the facts of other code.
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    sysroot.hash(&mut hasher);
    let mut files: Vec<_> = std::fs::read_dir("src")
        .expect("the src directory")
        .map(|entry| entry.expect("a file in src").path())
        .collect();
    files.sort();
    for file in files {
        file.hash(&mut hasher);
        std::fs::read(&file)
            .expect("a source file")
            .hash(&mut hasher);
    }
    println!(
        "cargo:rustc-env=TURSO_VISIBILITY_CODE_HASH={:016x}",
        hasher.finish()
    );
    println!("cargo:rerun-if-changed=src");
    println!("cargo:rerun-if-changed=build.rs");
}
