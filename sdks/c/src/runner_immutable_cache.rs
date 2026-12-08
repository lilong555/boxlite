//! Runner-only transfer callbacks for the local immutable cache.
use crate::archive::parse_required_string;
use crate::error::{BoxliteErrorCode, error_to_code, write_error};
use crate::{CBoxliteError, CBoxliteRuntime};
use boxlite::{BoxliteError, BoxliteResult};
use std::ffi::{CString, c_char};
use std::os::unix::ffi::OsStrExt;
use std::sync::Arc;

type Transfer = extern "C" fn(
    usize,
    u8,
    *const c_char,
    *const c_char,
    *const c_char,
    *const c_char,
    i64,
) -> i64;
type Release = extern "C" fn(usize);

struct GoTransfer {
    token: usize,
    call: Transfer,
    release: Release,
}
impl Drop for GoTransfer {
    fn drop(&mut self) {
        (self.release)(self.token);
    }
}
impl GoTransfer {
    fn invoke(
        &self,
        operation: boxlite::RunnerCacheOperation,
        uri: &str,
        scope: &str,
        digest: &str,
        path: &std::path::Path,
        generation: i64,
    ) -> BoxliteResult<i64> {
        let string = |s: &[u8]| {
            CString::new(s).map_err(|_| {
                BoxliteError::InvalidArgument("Unexpected NUL in cache transfer".into())
            })
        };
        let (uri, scope, digest, path) = (
            string(uri.as_bytes())?,
            string(scope.as_bytes())?,
            string(digest.as_bytes())?,
            string(path.as_os_str().as_bytes())?,
        );
        let received = (self.call)(
            self.token,
            operation as u8,
            uri.as_ptr(),
            scope.as_ptr(),
            digest.as_ptr(),
            path.as_ptr(),
            generation,
        );
        if received <= 0 {
            return Err(BoxliteError::Storage("Runner GCS transfer failed".into()));
        }
        Ok(received)
    }
}

unsafe fn result(result: BoxliteResult<()>, err: *mut CBoxliteError) -> BoxliteErrorCode {
    match result {
        Ok(()) => BoxliteErrorCode::Ok,
        Err(e) => {
            let code = error_to_code(&e);
            unsafe { write_error(err, e) };
            code
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn boxlite_internal_runner_cache_tier(
    runtime: *mut CBoxliteRuntime,
    prefix: *const c_char,
    token: usize,
    call: Transfer,
    release: Release,
    err: *mut CBoxliteError,
) -> BoxliteErrorCode {
    let transfer = GoTransfer {
        token,
        call,
        release,
    };
    let install = || {
        let runtime = unsafe { runtime.as_ref() }
            .ok_or_else(|| BoxliteError::InvalidArgument("Missing runtime".into()))?;
        let prefix = unsafe { parse_required_string(prefix, "GCS image prefix")? };
        runtime.runtime.set_runner_cache_tier(
            prefix,
            Arc::new(move |op, u, s, d, p, g| transfer.invoke(op, u, s, d, p, g)),
        )
    };
    unsafe { result(install(), err) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn boxlite_internal_runner_trim_cache(
    runtime: *mut CBoxliteRuntime,
    high: u8,
    low: u8,
    bytes: *mut u64,
    err: *mut CBoxliteError,
) -> BoxliteErrorCode {
    let trim = || {
        let runtime = unsafe { runtime.as_ref() }
            .ok_or_else(|| BoxliteError::InvalidArgument("Missing runtime".into()))?;
        let bytes = unsafe { bytes.as_mut() }
            .ok_or_else(|| BoxliteError::InvalidArgument("Missing released bytes".into()))?;
        *bytes = runtime.runtime.trim_runner_cache(high, low)?;
        Ok(())
    };
    unsafe { result(trim(), err) }
}
