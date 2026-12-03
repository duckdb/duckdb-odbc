//! Reading the session init SQL file.

use std::fs;
use std::io::Read;

pub(crate) fn file_exists(path: &str) -> bool {
    #[cfg(windows)]
    {
        fs::metadata(path).is_ok_and(|metadata| !metadata.is_dir())
    }
    #[cfg(not(windows))]
    {
        // like access(F_OK): a directory exists too
        fs::metadata(path).is_ok()
    }
}

pub(crate) fn file_size_bytes(path: &str) -> Result<u64, String> {
    fs::metadata(path)
        .map(|metadata| metadata.len())
        .map_err(|_| format!("Cannot get file size, path: {path}"))
}

/// The first `max_size_bytes` bytes of the file.
pub(crate) fn file_read_to_string(path: &str, max_size_bytes: u64) -> Result<Vec<u8>, String> {
    let read = || -> std::io::Result<Vec<u8>> {
        let mut result = Vec::new();
        fs::File::open(path)?
            .take(max_size_bytes)
            .read_to_end(&mut result)?;
        Ok(result)
    };
    read().map_err(|error| format!("File read error, path: {path}, message: {error}"))
}
