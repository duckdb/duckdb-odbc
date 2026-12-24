//! Temporary directories and the per-process scratch directory.

use std::ffi::c_int;
use std::fs;
use std::hash::{BuildHasher, RandomState};
use std::sync::OnceLock;
use std::time::{SystemTime, UNIX_EPOCH};

/// A fresh directory under the system temp directory, removed with its content on drop.
///
/// `path` uses `/` separators, so tests build file paths with `format!("{}/file.sql", tmpdir.path)`.
pub struct TempDirectory {
    pub path: String,
}

impl TempDirectory {
    /// Creates the directory; panics if no unique name could be created.
    pub fn new() -> Self {
        let base = Self::get_temp_dir();
        for _ in 0..16 {
            let candidate = format!("{base}/{}", Self::make_unique_dirname());
            if fs::create_dir(&candidate).is_ok() {
                return Self { path: candidate };
            }
        }
        panic!("Unable to create temporary directory");
    }

    fn get_temp_dir() -> String {
        let (variable, default) = if cfg!(windows) {
            ("TEMP", ".")
        } else {
            ("TMPDIR", "/tmp")
        };
        std::env::var(variable)
            .unwrap_or_else(|_| default.to_string())
            .replace('\\', "/")
    }

    fn make_unique_dirname() -> String {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| elapsed.as_nanos());
        let random = RandomState::new().hash_one(now) % 100_001;
        format!("tmpdir_duckdbtest_{now}_{random}")
    }

    fn remove_all(path: &str) {
        let _ = fs::remove_dir_all(path);
    }
}

impl Default for TempDirectory {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for TempDirectory {
    fn drop(&mut self) {
        Self::remove_all(&self.path);
    }
}

/// A temp directory private to this test process, removed when the process exits.
pub(crate) fn process_scratch_dir() -> &'static str {
    static SCRATCH: OnceLock<String> = OnceLock::new();
    SCRATCH.get_or_init(|| {
        unsafe extern "C" {
            fn atexit(callback: extern "C" fn()) -> c_int;
        }
        extern "C" fn remove_scratch() {
            if let Some(path) = SCRATCH.get() {
                TempDirectory::remove_all(path);
            }
        }
        let directory = TempDirectory::new();
        let path = directory.path.clone();
        std::mem::forget(directory);
        // SAFETY: registers a plain function; the C runtime calls it on exit.
        unsafe { atexit(remove_scratch) };
        path
    })
}
