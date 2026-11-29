use std::path::Path;

fn main() {
    println!("cargo:rerun-if-env-changed=FLEET_LIBKRUN_LIB_DIR");

    if std::env::var_os("CARGO_FEATURE_LIBKRUN").is_none() {
        return;
    }

    let candidate_dirs = [
        std::env::var("FLEET_LIBKRUN_LIB_DIR").ok(),
        Some("/opt/homebrew/lib".to_string()),
        Some("/usr/local/lib".to_string()),
    ];

    for dir in candidate_dirs.into_iter().flatten() {
        let lib_dir = Path::new(&dir);
        if lib_dir.join("libkrun.dylib").exists() || lib_dir.join("libkrun.so").exists() {
            println!("cargo:rustc-link-search=native={dir}");
            break;
        }
    }
}
