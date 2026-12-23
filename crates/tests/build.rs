use std::env;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");

    // UserOdbcIni writes odbc.ini entries through the installer library, the one the driver reads them with.
    if env::var("CARGO_CFG_WINDOWS").is_ok() {
        // odbccp32 is a static library in part, and that part needs the other two.
        println!("cargo:rustc-link-lib=odbccp32");
        println!("cargo:rustc-link-lib=user32");
        println!("cargo:rustc-link-lib=legacy_stdio_definitions");
    } else {
        println!("cargo:rerun-if-env-changed=ODBCINST_LIB_DIR");
        if let Ok(dir) = env::var("ODBCINST_LIB_DIR") {
            println!("cargo:rustc-link-search=native={dir}");
        }
        println!("cargo:rustc-link-lib=odbcinst");
    }
}
