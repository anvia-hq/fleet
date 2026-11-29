fn main() {
    println!("cargo:rerun-if-env-changed=FLEET_LIBKRUN_LIB_DIR");

    if std::env::var_os("CARGO_FEATURE_LIBKRUN").is_none() {
        return;
    }

    let target_os = std::env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let target_arch = std::env::var("CARGO_CFG_TARGET_ARCH").unwrap_or_default();

    let mut search_dirs: Vec<String> = Vec::new();
    if let Ok(custom) = std::env::var("FLEET_LIBKRUN_LIB_DIR") {
        if !custom.is_empty() {
            search_dirs.push(custom);
        }
    }

    if target_os == "macos" {
        search_dirs.push("/opt/homebrew/lib".to_string());
        search_dirs.push("/usr/local/lib".to_string());
    } else if target_os == "linux" {
        search_dirs.push("/usr/local/lib64".to_string());
        search_dirs.push("/usr/local/lib".to_string());
        search_dirs.push("/usr/lib64".to_string());
        match target_arch.as_str() {
            "x86_64" => search_dirs.push("/usr/lib/x86_64-linux-gnu".to_string()),
            "aarch64" => search_dirs.push("/usr/lib/aarch64-linux-gnu".to_string()),
            _ => {}
        }
        search_dirs.push("/usr/lib".to_string());
    }

    let lib_file = if target_os == "macos" {
        "libkrun.dylib"
    } else {
        "libkrun.so"
    };

    for dir in &search_dirs {
        let candidate = std::path::Path::new(dir).join(lib_file);
        if candidate.is_file() {
            println!("cargo:rustc-link-search=native={dir}");
            break;
        }
    }
}
