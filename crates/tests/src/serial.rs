//! The process-wide lock for tests that change process-global state.

use std::marker::PhantomData;
use std::sync::{Condvar, Mutex, PoisonError};
use std::thread::{self, ThreadId};

static OWNER: Mutex<Option<(ThreadId, usize)>> = Mutex::new(None);
static RELEASED: Condvar = Condvar::new();

/// Held while a test runs exclusively against the other `serial()` tests of its test binary.
///
/// Reentrant: a thread holding it can take it again (`UserOdbcIni` takes it too).
pub struct SerialGuard {
    _not_send: PhantomData<*const ()>,
}

/// Blocks until no other thread holds the serial lock; see the crate docs for when a test needs it.
pub fn serial() -> SerialGuard {
    let me = thread::current().id();
    let mut owner = OWNER.lock().unwrap_or_else(PoisonError::into_inner);
    loop {
        match owner.as_mut() {
            None => {
                *owner = Some((me, 1));
                break;
            }
            Some((id, depth)) if *id == me => {
                *depth += 1;
                break;
            }
            Some(_) => owner = RELEASED.wait(owner).unwrap_or_else(PoisonError::into_inner),
        }
    }
    SerialGuard {
        _not_send: PhantomData,
    }
}

impl Drop for SerialGuard {
    fn drop(&mut self) {
        let mut owner = OWNER.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some((_, depth)) = owner.as_mut() {
            *depth -= 1;
            if *depth == 0 {
                *owner = None;
                RELEASED.notify_all();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    #[test]
    fn serial_is_reentrant_and_exclusive() {
        let outer = serial();
        let inner = serial();
        let other_entered = AtomicBool::new(false);
        thread::scope(|scope| {
            let other = scope.spawn(|| {
                let _guard = serial();
                other_entered.store(true, Ordering::SeqCst);
            });
            thread::sleep(Duration::from_millis(50));
            drop(inner);
            thread::sleep(Duration::from_millis(50));
            assert!(!other_entered.load(Ordering::SeqCst));
            drop(outer);
            other.join().unwrap();
        });
        assert!(other_entered.load(Ordering::SeqCst));
    }
}
