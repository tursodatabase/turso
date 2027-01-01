// The build script of the copy of pg_query, which builds libpg_query. See
// pg_query/VENDORED.md.

use fs_extra::dir::CopyOptions;
use glob::glob;
use std::collections::hash_map::DefaultHasher;
use std::env;
use std::hash::Hasher;
use std::path::{Path, PathBuf};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let out_dir = PathBuf::from(env::var("OUT_DIR")?);
    let build_path = Path::new("pg_query").join("libpg_query");
    let out_header_path = out_dir.join("pg_query").with_extension("h");
    let out_protobuf_path = out_dir.join("protobuf");
    let target = env::var("TARGET").unwrap();

    println!("cargo:rerun-if-changed=pg_query/libpg_query");
    println!("cargo:rustc-link-search=native={}", out_dir.display());
    println!("cargo:rustc-link-lib=static=pg_query");
    // Dependents' build scripts read this as DEP_PG_QUERY_ROOT, to find libpg_query's headers and sources.
    println!(
        "cargo:root={}",
        Path::new(&env::var("CARGO_MANIFEST_DIR")?)
            .join("pg_query")
            .display()
    );

    // Copy the relevant source files to the OUT_DIR, but only if they changed.
    // Without this check, fs_extra::copy_items overwrites files unconditionally,
    // updating their mtimes and causing Cargo to re-run the build script every time.
    let source_paths = vec![
        build_path.join("pg_query").with_extension("h"),
        build_path.join("pg_query_scan_tokens").with_extension("h"),
        build_path.join("postgres_deparse").with_extension("h"),
        build_path.join("Makefile"),
        build_path.join("src"),
        build_path.join("protobuf"),
        build_path.join("vendor"),
    ];

    let hash_file = out_dir.join(".source_hash");
    let current_hash = hash_source_paths(&source_paths);
    let cached_hash = std::fs::read_to_string(&hash_file).unwrap_or_default();

    if cached_hash.trim() != current_hash {
        let copy_options = CopyOptions {
            overwrite: true,
            ..CopyOptions::default()
        };
        fs_extra::copy_items(&source_paths, &out_dir, &copy_options)?;
        std::fs::write(&hash_file, &current_hash)?;
    }

    // Compile the C library.
    let mut build = cc::Build::new();
    build
        .files(
            glob(out_dir.join("src/*.c").to_str().unwrap())
                .unwrap()
                .map(|p| p.unwrap()),
        )
        .files(
            glob(out_dir.join("src/postgres/*.c").to_str().unwrap())
                .unwrap()
                .map(|p| p.unwrap()),
        )
        .file(out_dir.join("vendor/xxhash/xxhash.c"))
        .file(out_dir.join("vendor/upb/upb.c"))
        .file(out_dir.join("vendor/upb/third_party/utf8_range/utf8_range.c"))
        .file(out_dir.join("protobuf/pg_query.upb_minitable.c"))
        .include(out_dir.join("."))
        .include(out_dir.join("./vendor"))
        .include(out_dir.join("./vendor/upb"))
        .include(out_dir.join("./vendor/upb/third_party/utf8_range"))
        .include(out_dir.join("./src/postgres/include"))
        .include(out_dir.join("./src/include"))
        .warnings(false); // Avoid unnecessary warnings, as they are already considered as part of libpg_query development
    if env::var("PROFILE").unwrap() == "debug" || env::var("DEBUG").unwrap() == "1" {
        build.define("USE_ASSERT_CHECKING", None);
    }
    if !target.contains("msvc") {
        // Required by upb, matching libpg_query's own CFLAGS
        build.flag("-fno-strict-aliasing").flag("-fwrapv");
    }
    if target.contains("windows") {
        build.include(out_dir.join("./src/postgres/include/port/win32"));
        if target.contains("msvc") {
            build.include(out_dir.join("./src/postgres/include/port/win32_msvc"));
        }
    }
    build.compile("pg_query");

    // Generate bindings for Rust
    bindgen::Builder::default()
        .header(out_header_path.to_str().ok_or("Invalid header path")?)
        .generate()
        .map_err(|e| format!("Unable to generate bindings: {e}"))?
        .write_to_file(out_dir.join("bindings.rs"))?;

    // pg_query/protobuf.rs is in the git repository of Turso, so a build writes it
    // again only when REGENERATE_PROTOBUF is set, not each time protoc is
    // installed. See VENDORED.md.
    println!("cargo:rerun-if-env-changed=REGENERATE_PROTOBUF");
    // If the package is being built by docs.rs, we don't want to regenerate the protobuf bindings
    let is_built_by_docs_rs = env::var("DOCS_RS").is_ok();

    if !is_built_by_docs_rs && env::var("REGENERATE_PROTOBUF").is_ok() {
        println!("generating protobuf bindings");
        let src_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?).join("pg_query");
        let proto_tmp_dir = out_dir.join("proto_gen");
        std::fs::create_dir_all(&proto_tmp_dir)?;

        // Generate into a temp dir (inside OUT_DIR) instead of directly into pg_query/
        env::set_var("OUT_DIR", &proto_tmp_dir);

        let mut prost_build = prost_build::Config::new();
        prost_build.type_attribute(".", "#[derive(serde::Serialize)]");
        prost_build.compile_protos(
            &[&out_protobuf_path.join("pg_query").with_extension("proto")],
            &[&out_protobuf_path],
        )?;

        // Only update pg_query/protobuf.rs if the generated output actually changed,
        // to avoid invalidating Cargo's fingerprint on every build
        let generated = std::fs::read_to_string(proto_tmp_dir.join("pg_query.rs"))?;
        let new_content = use_select_stmt_links(&use_node_decoder(&generated));
        let path = src_dir.join("protobuf.rs");
        if std::fs::read_to_string(&path).as_deref().ok() != Some(&new_content) {
            std::fs::write(path, new_content)?;
        }

        // Reset OUT_DIR to the original value
        env::set_var("OUT_DIR", &out_dir);
    } else {
        println!("skipping protobuf generation");
    }

    Ok(())
}

/// Keep the variants and field tags from the schema. Only the SQL Node
/// enum needs smaller stack frames. PL/pgSQL has two other Node enums.
fn use_node_decoder(generated: &str) -> String {
    let header = "pub mod node {
    #[derive(serde::Serialize)]
    #[derive(Clone, PartialEq, ::prost::Oneof)]
    pub enum Node {";
    assert_eq!(
        generated.matches(header).count(),
        1,
        "pg_query.Node changed"
    );
    generated.replace(header, "pub mod node {\n    crate::node::define_node! {")
}

/// A compound SELECT links SelectStmt messages without a Node between them.
/// Use a wrapper that checks stack space before renewing Prost's count budget.
fn use_select_stmt_links(generated: &str) -> String {
    let mut result = generated.to_owned();
    for (field, tag) in [("larg", 19), ("rarg", 20)] {
        let original = format!(
            "#[prost(message, optional, boxed, tag = \"{tag}\")]\n    pub {field}: ::core::option::Option<::prost::alloc::boxed::Box<SelectStmt>>"
        );
        assert_eq!(
            result.matches(&original).count(),
            1,
            "SelectStmt.{field} changed"
        );
        result = result.replace(
            &original,
            &format!(
                "#[prost(message, optional, boxed, tag = \"{tag}\")]\n    pub {field}: ::core::option::Option<::prost::alloc::boxed::Box<crate::select_stmt_link::SelectStmtLink>>"
            ),
        );
    }
    result
}

/// Hash the contents of all files under the given paths to detect changes.
fn hash_source_paths(paths: &[PathBuf]) -> String {
    let mut hasher = DefaultHasher::new();
    for path in paths {
        hash_path(&mut hasher, path);
    }
    format!("{:x}", hasher.finish())
}

fn hash_path(hasher: &mut DefaultHasher, path: &Path) {
    if path.is_file() {
        if let Ok(contents) = std::fs::read(path) {
            hasher.write(path.to_string_lossy().as_bytes());
            hasher.write(&contents);
        }
    } else if path.is_dir() {
        if let Ok(entries) = std::fs::read_dir(path) {
            let mut entries: Vec<_> = entries.filter_map(|e| e.ok()).collect();
            entries.sort_by_key(|e| e.file_name());
            for entry in entries {
                hash_path(hasher, &entry.path());
            }
        }
    }
}
