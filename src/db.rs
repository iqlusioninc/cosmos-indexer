// Minimal Linux LMDB binding. Values are copied before returning to safe Rust.
use anyhow::{Result, ensure};
use std::{
    ffi::{CStr, CString, c_void},
    marker::PhantomData,
    path::Path,
    ptr::{null, null_mut},
};

type Ptr = *mut c_void;
#[repr(C)]
struct Val(usize, Ptr);
impl From<&[u8]> for Val {
    fn from(b: &[u8]) -> Self {
        Self(b.len(), b.as_ptr().cast_mut().cast())
    }
}
#[link(name = "liblmdb.so.0", kind = "dylib", modifiers = "+verbatim")]
unsafe extern "C" {
    fn mdb_env_create(p: *mut Ptr) -> i32;
    fn mdb_env_set_mapsize(p: Ptr, n: usize) -> i32;
    fn mdb_env_open(p: Ptr, path: *const i8, flags: u32, mode: u32) -> i32;
    fn mdb_env_close(p: Ptr);
    fn mdb_env_copy2(p: Ptr, path: *const i8, flags: u32) -> i32;
    fn mdb_txn_begin(p: Ptr, parent: Ptr, flags: u32, t: *mut Ptr) -> i32;
    fn mdb_dbi_open(t: Ptr, name: *const i8, flags: u32, d: *mut u32) -> i32;
    fn mdb_txn_commit(t: Ptr) -> i32;
    fn mdb_txn_abort(t: Ptr);
    fn mdb_get(t: Ptr, d: u32, k: *mut Val, v: *mut Val) -> i32;
    fn mdb_put(t: Ptr, d: u32, k: *mut Val, v: *mut Val, flags: u32) -> i32;
    fn mdb_strerror(code: i32) -> *const i8;
}
fn check(code: i32) -> Result<()> {
    ensure!(code == 0, "LMDB {:?}", unsafe {
        CStr::from_ptr(mdb_strerror(code))
    });
    Ok(())
}
pub struct Db(Ptr, u32);
// LMDB environments and committed DBIs are shared across threads. Transactions stay thread local.
unsafe impl Send for Db {}
unsafe impl Sync for Db {}
impl Drop for Db {
    fn drop(&mut self) {
        unsafe { mdb_env_close(self.0) }
    }
}
pub struct Tx<'a>(Ptr, u32, PhantomData<&'a Db>);
impl Drop for Tx<'_> {
    fn drop(&mut self) {
        unsafe { mdb_txn_abort(self.0) }
    }
}
impl Db {
    pub fn open(path: &Path) -> Result<Self> {
        std::fs::create_dir_all(path)?;
        let path = CString::new(path.as_os_str().as_encoded_bytes())?;
        unsafe {
            let mut p = null_mut();
            check(mdb_env_create(&mut p))?;
            let mut db = Self(p, 0);
            check(mdb_env_set_mapsize(p, 64 << 30))?;
            check(mdb_env_open(p, path.as_ptr(), 0, 0o600))?;
            let tx = db.begin(true)?;
            let mut id = 0;
            check(mdb_dbi_open(tx.0, null(), 0, &mut id))?;
            tx.commit()?;
            db.1 = id;
            Ok(db)
        }
    }
    pub fn copy(&self, path: &Path) -> Result<()> {
        let path = CString::new(path.as_os_str().as_encoded_bytes())?;
        check(unsafe { mdb_env_copy2(self.0, path.as_ptr(), 1) })
    }
    pub fn begin(&self, write: bool) -> Result<Tx<'_>> {
        let mut t = null_mut();
        check(unsafe {
            mdb_txn_begin(self.0, null_mut(), if write { 0 } else { 0x20000 }, &mut t)
        })?;
        Ok(Tx(t, self.1, PhantomData))
    }
}
impl Tx<'_> {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut v = Val(0, null_mut());
        let rc = unsafe { mdb_get(self.0, self.1, &mut key.into(), &mut v) };
        if rc == -30798 {
            return Ok(None);
        }
        check(rc)?;
        ensure!(v.0 > 0, "empty LMDB record");
        Ok(Some(
            unsafe { std::slice::from_raw_parts(v.1.cast(), v.0) }.to_vec(),
        ))
    }
    pub fn put(&mut self, key: &[u8], value: &[u8]) -> Result<()> {
        ensure!(!value.is_empty());
        check(unsafe { mdb_put(self.0, self.1, &mut key.into(), &mut value.into(), 0) })
    }
    pub fn number(&self, k: &[u8]) -> Result<u64> {
        match self.get(k)? {
            None => Ok(0),
            Some(b) => Ok(u64::from_be_bytes(b[..].try_into()?)),
        }
    }
    pub fn commit(self) -> Result<()> {
        let rc = unsafe { mdb_txn_commit(self.0) };
        std::mem::forget(self);
        check(rc)
    }
}
