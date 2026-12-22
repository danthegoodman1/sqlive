//! Commit events and the streams that deliver them. An event stays in Rust
//! until JavaScript reads its rows, so `ReadSetIndex.affected` and
//! `ReadSet.intersects` take it without converting a value.

use crate::errors::{Result, raise};
use crate::values::{Integers, check, integer, null, owned_to_js, string};
use napi::bindgen_prelude::*;
use napi::sys;
use napi_derive::napi;
use sqlive::{Op, Row};
use std::ptr;
use std::sync::Arc;

/// The net row changes of one committed transaction.
#[napi]
pub struct CommitEvent {
    pub(crate) inner: Arc<sqlive::CommitEvent>,
    pub(crate) integers: Integers,
}

#[napi]
impl CommitEvent {
    #[napi]
    pub fn serialize(&self) -> Buffer {
        self.inner.to_bytes().into()
    }

    #[napi(getter)]
    pub fn version(&self) -> f64 {
        self.inner.version as f64
    }

    #[napi(getter)]
    pub fn schema_changed(&self) -> bool {
        self.inner.schema_changed
    }

    #[napi(getter)]
    pub fn whole_tables(&self) -> Vec<String> {
        self.inner.whole_tables.clone()
    }

    /// The event's row changes as plain objects; `index.js` caches them as
    /// `changes`.
    #[napi]
    pub fn read_changes(&self, env: &Env) -> napi::Result<Raw> {
        let env = env.raw();
        unsafe { changes(env, &self.inner, self.integers) }
            .map(Raw)
            .map_err(|fail| raise(env, fail))
    }
}

#[napi]
pub fn commit_event_deserialize(
    env: &Env,
    bytes: &[u8],
    safe_integers: bool,
) -> napi::Result<CommitEvent> {
    let event = sqlive::CommitEvent::from_bytes(bytes).map_err(|e| raise(env.raw(), e.into()))?;
    Ok(CommitEvent {
        inner: Arc::new(event),
        integers: Integers { big: safe_integers },
    })
}

/// A Node-API value handed back as is.
pub struct Raw(pub(crate) sys::napi_value);

impl ToNapiValue for Raw {
    unsafe fn to_napi_value(_env: sys::napi_env, value: Raw) -> napi::Result<sys::napi_value> {
        Ok(value.0)
    }
}

impl TypeName for Raw {
    fn type_name() -> &'static str {
        "unknown"
    }

    fn value_type() -> ValueType {
        ValueType::Unknown
    }
}

unsafe fn set(
    env: sys::napi_env,
    object: sys::napi_value,
    name: &std::ffi::CStr,
    value: sys::napi_value,
) -> Result<()> {
    check(unsafe { sys::napi_set_named_property(env, object, name.as_ptr(), value) })
}

unsafe fn changes(
    env: sys::napi_env,
    event: &sqlive::CommitEvent,
    integers: Integers,
) -> Result<sys::napi_value> {
    unsafe {
        let mut array = ptr::null_mut();
        check(sys::napi_create_array_with_length(
            env,
            event.changes.len(),
            &mut array,
        ))?;
        let (insert, update, delete) = (
            string(env, "insert")?,
            string(env, "update")?,
            string(env, "delete")?,
        );
        // Every row of a table shares its column names, so their keys are
        // made once for each run of changes to one table.
        let mut keys = Keys::default();
        for (i, change) in event.changes.iter().enumerate() {
            let mut object = ptr::null_mut();
            check(sys::napi_create_object(env, &mut object))?;
            set(env, object, c"table", keys.table(env, &change.table)?)?;
            let op = match change.op {
                Op::Insert => insert,
                Op::Update => update,
                Op::Delete => delete,
            };
            set(env, object, c"op", op)?;
            let rowid = match change.rowid {
                Some(rowid) => integer(env, rowid, integers)?,
                None => null(env)?,
            };
            set(env, object, c"rowid", rowid)?;
            set(
                env,
                object,
                c"old",
                keys.row(env, change.old.as_ref(), integers)?,
            )?;
            set(
                env,
                object,
                c"new",
                keys.row(env, change.new.as_ref(), integers)?,
            )?;
            check(sys::napi_set_element(env, array, i as u32, object))?;
        }
        Ok(array)
    }
}

struct Keys {
    table: Option<(*const u8, usize, sys::napi_value)>,
    columns: *const String,
    keys: Vec<sys::napi_value>,
}

impl Default for Keys {
    fn default() -> Keys {
        Keys {
            table: None,
            columns: ptr::null(),
            keys: Vec::new(),
        }
    }
}

impl Keys {
    unsafe fn table(&mut self, env: sys::napi_env, name: &str) -> Result<sys::napi_value> {
        let ptr = name.as_ptr();
        let len = name.len();
        if let Some((cached_ptr, cached_len, value)) = self.table
            && ptr::eq(cached_ptr, ptr)
            && cached_len == len
        {
            return Ok(value);
        }
        let value = unsafe { string(env, name)? };
        self.table = Some((ptr, len, value));
        Ok(value)
    }

    unsafe fn row(
        &mut self,
        env: sys::napi_env,
        row: Option<&Row>,
        integers: Integers,
    ) -> Result<sys::napi_value> {
        let Some(row) = row else {
            return unsafe { null(env) };
        };
        unsafe {
            if !ptr::eq(self.columns, row.columns().as_ptr()) {
                self.keys = row
                    .columns()
                    .iter()
                    .map(|column| string(env, column))
                    .collect::<Result<_>>()?;
                self.columns = row.columns().as_ptr();
            }
            let mut object = ptr::null_mut();
            check(sys::napi_create_object(env, &mut object))?;
            for ((name, key), value) in row.columns().iter().zip(&self.keys).zip(row.values()) {
                let value = owned_to_js(env, value, integers)?;
                if name == "__proto__" {
                    // Setting it would replace the row's prototype.
                    let field = sys::napi_property_descriptor {
                        utf8name: ptr::null(),
                        name: *key,
                        method: None,
                        getter: None,
                        setter: None,
                        value,
                        attributes: sys::PropertyAttributes::writable
                            | sys::PropertyAttributes::enumerable
                            | sys::PropertyAttributes::configurable,
                        data: ptr::null_mut(),
                    };
                    check(sys::napi_define_properties(env, object, 1, &field))?;
                } else {
                    check(sys::napi_set_property(env, object, *key, value))?;
                }
            }
            Ok(object)
        }
    }
}

/// Commit events in version order.
#[napi]
pub struct ChangeStream {
    pub(crate) inner: sqlive::Changes,
    pub(crate) integers: Integers,
}

#[napi]
impl ChangeStream {
    /// The next event if one has committed. A stream that has fallen behind
    /// the retained log throws `ERR_SQLIVE_LAGGED` once, then ends.
    #[napi]
    pub fn try_next(&mut self, env: &Env) -> napi::Result<Option<CommitEvent>> {
        match self.inner.try_next() {
            None => Ok(None),
            Some(Ok(event)) => Ok(Some(CommitEvent {
                inner: event,
                integers: self.integers,
            })),
            Some(Err(error)) => Err(raise(env.raw(), error.into())),
        }
    }

    #[napi(getter)]
    pub fn next_version(&self) -> f64 {
        self.inner.next_version() as f64
    }
}
