use std::env;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    let target_os = env::var("CARGO_CFG_TARGET_OS").unwrap_or_default();
    let unix = env::var("CARGO_CFG_UNIX").is_ok();

    // A driver loaded next to a driver manager must call its own SQL* functions, not the manager's.
    if target_os == "linux" {
        println!("cargo:rustc-cdylib-link-arg=-Wl,-Bsymbolic");
    }

    // The installer library reads the DSN entries of odbc.ini (SQLGetPrivateProfileString).
    if target_os == "windows" {
        // odbccp32 is a static library in part, and that part needs the other two.
        println!("cargo:rustc-link-lib=odbccp32");
        println!("cargo:rustc-link-lib=user32");
        println!("cargo:rustc-link-lib=legacy_stdio_definitions");
    } else if unix {
        println!("cargo:rerun-if-env-changed=ODBCINST_LIB_DIR");
        println!("cargo:rerun-if-env-changed=ODBCINST_STATIC");
        if let Ok(dir) = env::var("ODBCINST_LIB_DIR") {
            println!("cargo:rustc-link-search=native={dir}");
        }
        // A static unixODBC keeps the macOS driver free of a Homebrew dependency.
        let kind = if env::var_os("ODBCINST_STATIC").is_some() {
            "static="
        } else {
            ""
        };
        println!("cargo:rustc-link-lib={kind}odbcinst");
    }
}
