use std::env;

fn main() {
    println!("cargo:rerun-if-changed=build.rs");

    // UserOdbcIni writes odbc.ini entries through the installer library, the one the driver reads them with.
    if env::var("CARGO_CFG_WINDOWS").is_ok() {
        println!("cargo:rustc-link-lib=odbccp32");
    } else {
        println!("cargo:rerun-if-env-changed=ODBCINST_LIB_DIR");
        if let Ok(dir) = env::var("ODBCINST_LIB_DIR") {
            println!("cargo:rustc-link-search=native={dir}");
        }
        println!("cargo:rustc-link-lib=odbcinst");
    }
}
