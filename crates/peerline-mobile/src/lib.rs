//! Synchronous C boundary for a single cancellable transfer session.
mod session;

use session::{Event, Request};
use std::ffi::{CStr, CString, c_char, c_void};
use std::panic::{AssertUnwindSafe, catch_unwind};
use tokio::sync::watch;

pub struct PeerlineSession {
    cancelled: watch::Sender<bool>,
}

type Callback = extern "C" fn(*mut c_void, *const c_char);

#[unsafe(no_mangle)]
pub extern "C" fn peerline_session_new() -> *mut PeerlineSession {
    let (cancelled, _) = watch::channel(false);
    Box::into_raw(Box::new(PeerlineSession { cancelled }))
}

/// # Safety
/// All pointers must remain valid during this call. The callback must copy any
/// borrowed event data it retains. Each session may be run once.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn peerline_session_run(
    handle: *const PeerlineSession,
    request_json: *const c_char,
    callback: Callback,
    context: *mut c_void,
) {
    let emit = |event: Event| {
        let json = CString::new(serde_json::to_vec(&event).expect("serializable event"))
            .expect("JSON escapes NUL characters");
        callback(context, json.as_ptr());
    };
    let result = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<()> {
        let handle =
            unsafe { handle.as_ref() }.ok_or_else(|| anyhow::anyhow!("Missing session"))?;
        anyhow::ensure!(!request_json.is_null(), "Missing session request");
        let request: Request =
            serde_json::from_slice(unsafe { CStr::from_ptr(request_json) }.to_bytes())?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        runtime.block_on(session::run(request, handle.cancelled.subscribe(), &emit))
    }));
    match result {
        Ok(Ok(())) => {}
        Ok(Err(error)) => emit(Event::Failure {
            message: format!("{error:#}"),
        }),
        Err(_) => emit(Event::Failure {
            message: "The transfer engine stopped unexpectedly".into(),
        }),
    }
    emit(Event::Stopped);
}

/// # Safety
/// The handle must be a live session returned by peerline_session_new.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn peerline_session_cancel(handle: *const PeerlineSession) {
    if let Some(handle) = unsafe { handle.as_ref() } {
        handle.cancelled.send_replace(true);
    }
}

/// # Safety
/// Release exactly once after all other calls using this handle have returned.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn peerline_session_free(handle: *mut PeerlineSession) {
    if !handle.is_null() {
        drop(unsafe { Box::from_raw(handle) });
    }
}
