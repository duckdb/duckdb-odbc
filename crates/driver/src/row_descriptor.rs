//! The row descriptors of a statement: the IRD (the result columns) and the ARD (the application's bound columns),
//! which may be replaced by an explicitly allocated one.

use std::ptr::NonNull;

use odbc_defs::SQL_DESC_ALLOC_USER;

use crate::descriptor::OdbcHandleDesc;
use crate::handles::OdbcHandleDbc;

pub(crate) struct RowDescriptor {
    // the implicit descriptors, owned here; the application reaches them through their handles
    ard: NonNull<OdbcHandleDesc>,
    ird: NonNull<OdbcHandleDesc>,
    // `ard`, or one the application allocated and set (SQL_ATTR_APP_ROW_DESC)
    cur_ard: *mut OdbcHandleDesc,
}

impl Drop for RowDescriptor {
    fn drop(&mut self) {
        // SAFETY: both were allocated in new and are not used after the statement is freed.
        unsafe {
            OdbcHandleDesc::free(self.ard);
            OdbcHandleDesc::free(self.ird);
        }
    }
}

impl RowDescriptor {
    /// The IRD's statement is set once the statement is allocated.
    pub(crate) fn new(dbc: *mut OdbcHandleDbc) -> Self {
        let ard = OdbcHandleDesc::alloc(dbc, std::ptr::null_mut(), false);
        let ird = OdbcHandleDesc::alloc(dbc, std::ptr::null_mut(), false);
        RowDescriptor {
            ard,
            ird,
            cur_ard: ard.as_ptr(),
        }
    }

    /// The implicit ARD, also when the application set another one.
    pub(crate) fn ard(&self) -> &OdbcHandleDesc {
        // SAFETY: owned by self; references to it only live during one entry point call.
        unsafe { self.ard.as_ref() }
    }

    pub(crate) fn ard_mut(&mut self) -> &mut OdbcHandleDesc {
        // SAFETY: as in ard.
        unsafe { self.ard.as_mut() }
    }

    pub(crate) fn ird(&self) -> &OdbcHandleDesc {
        // SAFETY: as in ard.
        unsafe { self.ird.as_ref() }
    }

    pub(crate) fn ird_mut(&mut self) -> &mut OdbcHandleDesc {
        // SAFETY: as in ard.
        unsafe { self.ird.as_mut() }
    }

    pub(crate) fn get_ird(&self) -> *mut OdbcHandleDesc {
        self.ird.as_ptr()
    }

    pub(crate) fn get_ard(&self) -> *mut OdbcHandleDesc {
        self.cur_ard
    }

    /// Uses `new_ard` as the ARD; a null descriptor restores the implicit one.
    ///
    /// # Safety
    /// `new_ard` must be null, the implicit ARD or a live explicit descriptor of the statement's connection.
    pub(crate) unsafe fn set_current_ard(&mut self, new_ard: *mut OdbcHandleDesc) {
        if new_ard.is_null() || new_ard == self.ard.as_ptr() {
            self.reset_current_ard();
            return;
        }
        self.cur_ard = new_ard;
        // SAFETY: guaranteed by the caller.
        unsafe { (*self.cur_ard).header.sql_desc_alloc_type = SQL_DESC_ALLOC_USER };
    }

    pub(crate) fn reset_current_ard(&mut self) {
        self.cur_ard = self.ard.as_ptr();
    }
}
