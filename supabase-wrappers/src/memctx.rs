//! Helper functions for Wrappers Memory Context management
//!
use std::ffi::c_void;
use std::mem;
use std::ptr;

use pgrx::{
    pg_sys::{AsPgCStr, MemoryContext},
    prelude::*,
};

/// Create a child memory context
pub(super) unsafe fn create_child_memctx(parent: MemoryContext, name: &str) -> MemoryContext {
    unsafe {
        // The name must outlive the context, so allocate it in the parent.
        let name = pg_sys::MemoryContextStrdup(parent, name.as_pg_cstr());
        pg_sys::AllocSetContextCreateExtended(
            parent,
            name,
            pg_sys::ALLOCSET_DEFAULT_MINSIZE as usize,
            pg_sys::ALLOCSET_DEFAULT_INITSIZE as usize,
            pg_sys::ALLOCSET_DEFAULT_MAXSIZE as usize,
        )
    }
}

/// Represents a boxed Rust value owned by a Postgres memory context, so that
/// when the memory context is reset or deleted the value is also dropped.
/// The value can also be dropped explicitly by calling [`ContextOwned::drop_value`].
/// During an explicit drop the value is set to None to avoid double drops
/// when the memory context is reset or deleted later. A new value can be
/// created by calling [`ContextOwned::new_in`] to create the value in a
/// specific memory context.
pub(super) struct ContextOwned<T> {
    /// The value owned by the memory context
    value: Option<Box<T>>,

    /// Callback run when the memory context is deleted/reset
    callback: pg_sys::MemoryContextCallback,
}

impl<T> ContextOwned<T> {
    /// Moves the `value` into a newly allocated owner on memory context `ctx`
    pub(super) unsafe fn new_in(ctx: MemoryContext, value: T) -> *mut Self {
        unsafe {
            let owner = pg_sys::MemoryContextAlloc(ctx, mem::size_of::<Self>()) as *mut Self;
            ptr::write(
                owner,
                Self {
                    value: Some(Box::new(value)),
                    callback: pg_sys::MemoryContextCallback {
                        func: Some(drop_context_owned::<T>),
                        arg: owner as *mut c_void,
                        next: ptr::null_mut(),
                    },
                },
            );
            pg_sys::MemoryContextRegisterResetCallback(ctx, &raw mut (*owner).callback);
            owner
        }
    }

    /// Return a mutable reference to the owned value if it's not dropped yet,
    /// `None` otherwise.
    pub(super) unsafe fn get_mut<'a>(owner: *mut c_void) -> Option<&'a mut T> {
        unsafe { (owner as *mut Self).as_mut()?.value.as_deref_mut() }
    }

    /// Drops the owned value if it hasn't already been dropped.
    pub(super) unsafe fn drop_value(owner: *mut c_void) {
        if let Some(owner) = unsafe { (owner as *mut Self).as_mut() } {
            owner.value = None;
        }
    }
}

/// MemoryContextCallback which drops a [`ContextOwned`].
#[pg_guard]
unsafe extern "C-unwind" fn drop_context_owned<T>(owner: *mut c_void) {
    unsafe { ContextOwned::<T>::drop_value(owner) }
}
