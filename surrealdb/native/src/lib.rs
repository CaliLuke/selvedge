//! Minimal synchronous interface to the embedded engine. The Go owner serializes
//! calls, retains no Rust strings, and drops each handle exactly once.
use std::ffi::{c_char, CStr, CString};
use std::panic::{catch_unwind, AssertUnwindSafe};
use surrealdb::{
    engine::local::{Db, SurrealKv},
    Surreal,
};
use tokio::runtime::{Builder, Runtime};

struct Engine {
    db: Surreal<Db>,
    rt: Runtime,
}
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn string(s: String) -> *mut c_char {
    CString::new(s.replace('\0', "\\0")).unwrap().into_raw()
}

fn guard(f: impl FnOnce() -> Result<()>) -> *mut c_char {
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(Ok(())) => std::ptr::null_mut(),
        Ok(Err(e)) => string(e.to_string()),
        Err(_) => string("embedded engine panicked".into()),
    }
}

#[no_mangle]
unsafe extern "C" fn sv_free(p: *mut c_char) {
    drop(CString::from_raw(p))
}

#[no_mangle]
unsafe extern "C" fn sv_open(path: *const c_char, handle: *mut *mut Engine) -> *mut c_char {
    guard(|| {
        let path = CStr::from_ptr(path).to_str()?;
        let rt = Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?;
        let db = rt.block_on(async {
            let db = Surreal::new::<SurrealKv>(path).await?;
            db.use_ns("selvedge").use_db("runtime").await?;
            let version = db.version().await?;
            if version.major != 4 {
                return Err(format!("expected SurrealDB 4, got {version}").into());
            }
            db.query(include_str!("schema.surql")).await?.check()?;
            Ok::<_, Box<dyn std::error::Error>>(db)
        })?;
        *handle = Box::into_raw(Box::new(Engine { db, rt }));
        Ok(())
    })
}

// Each query owns the SDK strings until Go finishes decoding the result.
// Returning slices avoids re-encoding large base64 payloads as JSON strings.
#[repr(C)]
struct Rows {
    values: *mut Vec<String>,
    len: usize,
}

#[repr(C)]
struct Row {
    data: *const u8,
    len: usize,
}

#[no_mangle]
unsafe extern "C" fn sv_row(values: *const Vec<String>, index: usize) -> Row {
    let Some(row) = (&*values).get(index) else {
        return Row {
            data: std::ptr::null(),
            len: 0,
        };
    };
    Row {
        data: row.as_ptr(),
        len: row.len(),
    }
}

#[no_mangle]
unsafe extern "C" fn sv_drop_rows(values: *mut Vec<String>) {
    drop(Box::from_raw(values));
}

#[no_mangle]
unsafe extern "C" fn sv_query(
    engine: *const Engine,
    query: *const c_char,
    input: *const c_char,
    output: *mut Rows,
) -> *mut c_char {
    guard(|| {
        let engine = &*engine;
        let sql = CStr::from_ptr(query).to_str()?;
        let args: serde_json::Value = serde_json::from_slice(CStr::from_ptr(input).to_bytes())?;
        engine.rt.block_on(async {
            let mut response = engine.db.query(sql).bind(("args", args)).await?.check()?;
            if !output.is_null() {
                let rows: Vec<String> = response.take(0)?;
                *output = Rows {
                    len: rows.len(),
                    values: Box::into_raw(Box::new(rows)),
                };
            }
            Ok(())
        })
    })
}

#[no_mangle]
unsafe extern "C" fn sv_close(engine: *mut Engine) -> *mut c_char {
    guard(|| {
        let engine = Box::from_raw(engine);
        engine.rt.block_on(engine.db.shutdown())?;
        Ok(())
    })
}
