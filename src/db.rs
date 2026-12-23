//! Narrow Linux LMDB binding. Read data never escapes its transaction.
//! Numeric constants and ABI follow the LMDB 0.9 lmdb.h header.
use anyhow::{Result, ensure};
use std::{
    ffi::{CStr, CString, c_char, c_void},
    path::Path,
    ptr::{null, null_mut},
};

type Ptr = *mut c_void;
const NOT_FOUND: i32 = -30798;
const READ_ONLY: u32 = 0x20000;
const NO_TLS: u32 = 0x200000;
const CREATE: u32 = 0x40000;
const APPEND: u32 = 0x20000;
const NEXT: u32 = 8;
const SET_RANGE: u32 = 17;
const SCHEMA: u64 = 4;
/// Shared bound for LMDB and both sides of checkpoint transfers. LMDB
/// reserves virtual address space and allocates actual pages on demand.
pub fn map_size() -> Result<usize> {
    let value = match std::env::var("EDGE_MAP_GIB") {
        Err(std::env::VarError::NotPresent) => return Ok(64 << 30),
        Err(error) => return Err(error.into()),
        Ok(value) => value,
    };
    let gib = value.parse::<usize>().unwrap_or_default();
    ensure!(
        (64..=512).contains(&gib) && gib.to_string() == value,
        "EDGE_MAP_GIB must be a decimal integer from 64 to 512"
    );
    Ok(gib << 30)
}

#[repr(C)]
struct Val(usize, Ptr);

impl From<&[u8]> for Val {
    fn from(b: &[u8]) -> Self {
        Self(b.len(), b.as_ptr().cast_mut().cast())
    }
}

impl Val {
    // Caller must hold a live transaction and may not advance or write to it
    // until the borrow ends. Empty values are forbidden at the storage layer.
    unsafe fn bytes(&self) -> Result<&[u8]> {
        ensure!(self.0 != 0 && !self.1.is_null(), "empty LMDB record");
        Ok(unsafe { std::slice::from_raw_parts(self.1.cast(), self.0) })
    }
}

#[link(name = "liblmdb.so.0", kind = "dylib", modifiers = "+verbatim")]
unsafe extern "C" {
    fn mdb_env_create(p: *mut Ptr) -> i32;
    fn mdb_env_set_mapsize(p: Ptr, n: usize) -> i32;
    fn mdb_env_set_maxdbs(p: Ptr, n: u32) -> i32;
    fn mdb_env_set_maxreaders(p: Ptr, n: u32) -> i32;
    fn mdb_env_open(p: Ptr, path: *const c_char, flags: u32, mode: u32) -> i32;
    fn mdb_env_close(p: Ptr);
    fn mdb_env_copy2(p: Ptr, path: *const c_char, flags: u32) -> i32;
    fn mdb_txn_begin(p: Ptr, parent: Ptr, flags: u32, t: *mut Ptr) -> i32;
    fn mdb_dbi_open(t: Ptr, name: *const c_char, flags: u32, d: *mut u32) -> i32;
    fn mdb_txn_commit(t: Ptr) -> i32;
    fn mdb_txn_abort(t: Ptr);
    fn mdb_get(t: Ptr, d: u32, k: *mut Val, v: *mut Val) -> i32;
    fn mdb_put(t: Ptr, d: u32, k: *mut Val, v: *mut Val, flags: u32) -> i32;
    fn mdb_del(t: Ptr, d: u32, k: *mut Val, v: *mut Val) -> i32;
    fn mdb_cursor_open(t: Ptr, d: u32, c: *mut Ptr) -> i32;
    fn mdb_cursor_get(c: Ptr, k: *mut Val, v: *mut Val, op: u32) -> i32;
    fn mdb_cursor_close(c: Ptr);
    fn mdb_strerror(code: i32) -> *const c_char;
}

fn check(code: i32) -> Result<()> {
    ensure!(code == 0, "LMDB {:?}", unsafe {
        CStr::from_ptr(mdb_strerror(code))
    });
    Ok(())
}

#[derive(Clone, Copy)]
pub enum Table {
    Sys,
    Meta,
    Balance,
    Subaccount,
    Staking,
    Rate,
    Journey,
    Head,
    Tip,
    Degraded,
    Origin,
    Recent,
    AccountKeys,
    Controlled,
    KeyHistory,
    Rotations,
    Granted,
    Received,
    Withdrawal,
    AuthorityActions,
    Expiry,
}
const NAMES: [&CStr; 21] = [
    c"sys_meta",
    c"addr_meta",
    c"balances",
    c"subaccounts",
    c"staking",
    c"val_rates",
    c"journeys",
    c"tx_head",
    c"tips",
    c"degraded",
    c"origin",
    c"recent",
    c"account_keys",
    c"controlled_accounts",
    c"account_key_history",
    c"key_rotations",
    c"permissions_granted",
    c"permissions_received",
    c"withdrawal_addresses",
    c"authority_actions",
    c"authority_expiry",
];

pub struct Db(Ptr, [u32; NAMES.len()], std::path::PathBuf, usize, u64);
// LMDB documents that an environment and its committed DBI handles may be
// shared. Tx and Cursor retain raw pointers and are deliberately !Send.
unsafe impl Send for Db {}
unsafe impl Sync for Db {}
impl Drop for Db {
    fn drop(&mut self) {
        unsafe { mdb_env_close(self.0) }
    }
}

pub struct Tx<'a>(Ptr, &'a Db);
impl Drop for Tx<'_> {
    fn drop(&mut self) {
        unsafe { mdb_txn_abort(self.0) }
    }
}
struct Cursor(Ptr);
impl Drop for Cursor {
    fn drop(&mut self) {
        unsafe { mdb_cursor_close(self.0) }
    }
}

impl Db {
    /// Open once per directory in a process. Share the handle by reference.
    pub fn open(path: &Path) -> Result<Self> {
        let limit = map_size()?;
        std::fs::create_dir_all(path)?;
        let file = path.join("data.mdb");
        match std::fs::metadata(&file) {
            Ok(info) => ensure!(
                info.len() <= limit as u64,
                "existing LMDB exceeds EDGE_MAP_GIB"
            ),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
            Err(e) => return Err(e.into()),
        }
        let path = CString::new(path.as_os_str().as_encoded_bytes())?;
        let mut ids = [0; NAMES.len()];
        let mut db = unsafe {
            let mut env = null_mut();
            check(mdb_env_create(&mut env))?;
            let db = Self(env, ids, file, limit, SCHEMA);
            check(mdb_env_set_mapsize(env, limit))?;
            check(mdb_env_set_maxdbs(env, NAMES.len() as u32))?;
            check(mdb_env_set_maxreaders(env, 1024))?;
            check(mdb_env_open(env, path.as_ptr(), NO_TLS, 0o600))?;
            let tx = db.begin(true)?;
            let mut main = 0;
            check(mdb_dbi_open(tx.0, null(), 0, &mut main))?;
            ensure!(
                tx.raw_get(main, b"seq")?.is_none(),
                "v1 database requires a clean bootstrap"
            );
            for (name, id) in NAMES.iter().zip(&mut ids) {
                check(mdb_dbi_open(tx.0, name.as_ptr(), CREATE, id))?;
            }
            tx.commit()?;
            db
        };
        db.1 = ids;
        let mut tx = db.begin(true)?;
        let existing = tx.number(b"schema")?;
        match existing {
            SCHEMA | 3 | 2 => (),
            0 => tx.put(Table::Sys, b"schema", &SCHEMA.to_be_bytes())?,
            _ => anyhow::bail!("unknown LMDB schema"),
        }
        tx.commit()?;
        // Opening or restoring an older database preserves its format.
        if existing != 0 {
            db.4 = existing;
        }
        Ok(db)
    }

    /// File high-water mark. Some of these pages can be reused by LMDB.
    pub fn file_bytes(&self) -> Result<u64> {
        Ok(std::fs::metadata(&self.2)?.len())
    }
    pub fn map_bytes(&self) -> u64 {
        self.3 as u64
    }

    /// Filesystem capacity is independent of the LMDB virtual map. Query the
    /// replica's own mount namespace, which may contain a private tmpfs.
    pub fn volume_bytes(&self) -> Result<Option<(u64, u64)>> {
        #[cfg(target_os = "linux")]
        {
            let fs = rustix::fs::statvfs(&self.2)?;
            Ok(Some((
                fs.f_blocks.saturating_mul(fs.f_frsize),
                fs.f_bavail.saturating_mul(fs.f_frsize),
            )))
        }
        #[cfg(not(target_os = "linux"))]
        Ok(None)
    }
    pub fn copy(&self, path: &Path) -> Result<()> {
        let path = CString::new(path.as_os_str().as_encoded_bytes())?;
        check(unsafe { mdb_env_copy2(self.0, path.as_ptr(), 1) })
    }

    pub fn begin(&self, write: bool) -> Result<Tx<'_>> {
        let mut t = null_mut();
        check(unsafe {
            mdb_txn_begin(
                self.0,
                null_mut(),
                if write { 0 } else { READ_ONLY },
                &mut t,
            )
        })?;
        Ok(Tx(t, self))
    }
}

impl Tx<'_> {
    pub(crate) fn packed_balances(&self) -> bool {
        self.1.4 >= 3
    }

    pub(crate) fn inline_balances(&self) -> bool {
        self.1.4 == SCHEMA
    }

    fn id(&self, table: Table) -> u32 {
        self.1.1[table as usize]
    }

    fn raw_get(&self, id: u32, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut v = Val(0, null_mut());
        let rc = unsafe { mdb_get(self.0, id, &mut key.into(), &mut v) };
        if rc == NOT_FOUND {
            return Ok(None);
        }
        check(rc)?;
        Ok(Some(unsafe { v.bytes()? }.to_vec()))
    }

    pub fn get(&self, table: Table, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.raw_get(self.id(table), key)
    }

    pub fn put(&mut self, table: Table, key: &[u8], value: &[u8]) -> Result<()> {
        self.insert(table, key, value, 0)
    }

    fn insert(&mut self, table: Table, key: &[u8], value: &[u8], flags: u32) -> Result<()> {
        ensure!(!value.is_empty() && !key.is_empty());
        check(unsafe {
            mdb_put(
                self.0,
                self.id(table),
                &mut key.into(),
                &mut value.into(),
                flags,
            )
        })
    }

    /// Export live reader records in key order to fresh pages. MDB_CP_COMPACT
    /// drops freed pages but leaves the space inside split leaves intact.
    /// Unlike writer backup, this never copies private origin pages.
    pub fn export_reader(&self, target: &Path) -> Result<()> {
        use Table::*;
        std::fs::create_dir(target)?;
        let db = Db::open(target)?;
        let mut writer = None;
        let mut size = 0usize;
        // Hold only the source read transaction for the whole copy. Bound
        // dirty pages in this disposable destination, which is never served.
        for table in [
            Sys,
            Meta,
            Balance,
            Subaccount,
            Staking,
            Rate,
            Journey,
            Head,
            Tip,
            Degraded,
            Recent,
            AccountKeys,
            Controlled,
            KeyHistory,
            Rotations,
            Granted,
            Received,
            Withdrawal,
            AuthorityActions,
            Expiry,
        ] {
            self.scan(table, &[], |key, value| {
                if matches!(table, Sys) && key == b"raw_seq" {
                    return Ok(true);
                }
                // Opening a fresh DB has already written the schema row.
                let flags = if matches!(table, Sys) { 0 } else { APPEND };
                if writer.is_none() {
                    writer = Some(db.begin(true)?);
                }
                writer.as_mut().unwrap().insert(table, key, value, flags)?;
                size += key.len() + value.len() + 16;
                if size >= 16 << 20 {
                    writer.take().unwrap().commit()?;
                    size = 0;
                }
                Ok(true)
            })?;
        }
        if let Some(tx) = writer {
            tx.commit()?;
        }
        Ok(())
    }

    pub fn delete(&mut self, table: Table, key: &[u8]) -> Result<()> {
        match unsafe { mdb_del(self.0, self.id(table), &mut key.into(), null_mut()) } {
            NOT_FOUND => Ok(()),
            code => check(code),
        }
    }

    /// Visits sorted records until the prefix changes or the visitor returns false.
    pub fn scan(
        &self,
        table: Table,
        prefix: &[u8],
        visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        self.scan_from(table, prefix, prefix, visit)
    }

    /// Seek directly to an inclusive lower bound in this prefix range.
    pub fn scan_from(
        &self,
        table: Table,
        prefix: &[u8],
        lower: &[u8],
        mut visit: impl FnMut(&[u8], &[u8]) -> Result<bool>,
    ) -> Result<()> {
        ensure!(lower.starts_with(prefix), "cursor outside prefix");
        let mut ptr = null_mut();
        check(unsafe { mdb_cursor_open(self.0, self.id(table), &mut ptr) })?;
        let cursor = Cursor(ptr);
        let mut op = if lower.is_empty() { 0 } else { SET_RANGE };
        let mut k = Val::from(lower);
        let mut v = Val(0, null_mut());
        loop {
            let rc = unsafe { mdb_cursor_get(cursor.0, &mut k, &mut v, op) };
            if rc == NOT_FOUND {
                break;
            }
            check(rc)?;
            let key = unsafe { k.bytes()? };
            if !key.starts_with(prefix) || !visit(key, unsafe { v.bytes()? })? {
                break;
            }
            op = NEXT;
        }
        Ok(())
    }

    pub fn number(&self, k: &[u8]) -> Result<u64> {
        match self.get(Table::Sys, k)? {
            None => Ok(0),
            Some(b) => Ok(u64::from_be_bytes(b[..].try_into()?)),
        }
    }

    pub fn commit(self) -> Result<()> {
        // LMDB consumes the transaction even if commit reports a failure.
        let rc = unsafe { mdb_txn_commit(self.0) };
        std::mem::forget(self);
        check(rc)
    }
}
