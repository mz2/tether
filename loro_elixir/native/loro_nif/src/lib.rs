//! Rustler NIF bindings for the Loro CRDT library.
//!
//! Provides Elixir access to Loro document operations:
//! - Document lifecycle: create, import, export (snapshot & updates)
//! - Text container: insert, delete, read
//! - Map container: insert, get, delete
//!
//! Documents are held as opaque `ResourceArc` references, safe to pass
//! between Elixir and Rust without copying the full CRDT state.

use loro::ValueOrContainer;
use rustler::{Atom, Binary, Encoder, Env, Error as RustlerError, NifResult, OwnedBinary, ResourceArc};
use std::sync::Mutex;

mod atoms {
    rustler::atoms! {
        ok,
        error,
        nil,
    }
}

// ── Resource ────────────────────────────────────────────────────────────────

/// Opaque wrapper around `LoroDoc` for cross-NIF-call sharing.
pub struct LoroDocResource {
    doc: Mutex<loro::LoroDoc>,
}

#[rustler::resource_impl]
impl rustler::Resource for LoroDocResource {}

// ── Document lifecycle ──────────────────────────────────────────────────────

/// Create a new, empty `LoroDoc`.
#[rustler::nif]
fn new_doc() -> ResourceArc<LoroDocResource> {
    ResourceArc::new(LoroDocResource {
        doc: Mutex::new(loro::LoroDoc::new()),
    })
}

/// Import binary data (update or snapshot) into the document.
#[rustler::nif]
fn doc_import(resource: ResourceArc<LoroDocResource>, data: Binary) -> NifResult<Atom> {
    let doc = resource
        .doc
        .lock()
        .map_err(|_| RustlerError::Term(Box::new("lock_poisoned")))?;
    doc.import(&data)
        .map_err(|e| RustlerError::Term(Box::new(format!("import_failed: {}", e))))?;
    Ok(atoms::ok())
}

/// Export the document as a compact binary snapshot.
#[rustler::nif]
fn doc_export_snapshot(env: Env, resource: ResourceArc<LoroDocResource>) -> NifResult<Binary> {
    let doc = resource
        .doc
        .lock()
        .map_err(|_| RustlerError::Term(Box::new("lock_poisoned")))?;
    let bytes = doc
        .export(loro::ExportMode::Snapshot)
        .unwrap_or_default();
    to_binary(env, &bytes)
}

/// Export all updates (full history) as binary.
#[rustler::nif]
fn doc_export_updates(env: Env, resource: ResourceArc<LoroDocResource>) -> NifResult<Binary> {
    let doc = resource
        .doc
        .lock()
        .map_err(|_| RustlerError::Term(Box::new("lock_poisoned")))?;
    let bytes = doc
        .export(loro::ExportMode::all_updates())
        .unwrap_or_default();
    to_binary(env, &bytes)
}

// ── Text container ──────────────────────────────────────────────────────────

/// Insert `text` at `pos` into the text container identified by `container_name`.
#[rustler::nif]
fn text_insert(
    resource: ResourceArc<LoroDocResource>,
    container_name: String,
    pos: usize,
    text: String,
) -> NifResult<Atom> {
    let doc = resource
        .doc
        .lock()
        .map_err(|_| RustlerError::Term(Box::new("lock_poisoned")))?;
    let text_container = doc.get_text(container_name.as_str());
    text_container
        .insert(pos, &text)
        .map_err(|e| RustlerError::Term(Box::new(format!("text_insert_failed: {}", e))))?;
    Ok(atoms::ok())
}

/// Delete `len` characters starting at `pos` from the named text container.
#[rustler::nif]
fn text_delete(
    resource: ResourceArc<LoroDocResource>,
    container_name: String,
    pos: usize,
    len: usize,
) -> NifResult<Atom> {
    let doc = resource
        .doc
        .lock()
        .map_err(|_| RustlerError::Term(Box::new("lock_poisoned")))?;
    let text_container = doc.get_text(container_name.as_str());
    text_container
        .delete(pos, len)
        .map_err(|e| RustlerError::Term(Box::new(format!("text_delete_failed: {}", e))))?;
    Ok(atoms::ok())
}

/// Read the current value of the named text container.
#[rustler::nif]
fn text_value(resource: ResourceArc<LoroDocResource>, container_name: String) -> NifResult<String> {
    let doc = resource
        .doc
        .lock()
        .map_err(|_| RustlerError::Term(Box::new("lock_poisoned")))?;
    let text_container = doc.get_text(container_name.as_str());
    Ok(text_container.to_string())
}

// ── Map container ───────────────────────────────────────────────────────────

/// Insert a key-value pair into the named map container.
/// Value is a JSON-encoded string that gets decoded on the Rust side.
#[rustler::nif]
fn map_insert(
    resource: ResourceArc<LoroDocResource>,
    container_name: String,
    key: String,
    value_json: String,
) -> NifResult<Atom> {
    let doc = resource
        .doc
        .lock()
        .map_err(|_| RustlerError::Term(Box::new("lock_poisoned")))?;
    let map_container = doc.get_map(container_name.as_str());
    let loro_value = json_to_loro_value(&value_json)?;
    map_container
        .insert(&key, loro_value)
        .map_err(|e| RustlerError::Term(Box::new(format!("map_insert_failed: {}", e))))?;
    Ok(atoms::ok())
}

/// Get the value for `key` from the named map container.
/// Returns a JSON-encoded string, or the atom `:nil` if absent.
#[rustler::nif]
fn map_get<'a>(
    env: Env<'a>,
    resource: ResourceArc<LoroDocResource>,
    container_name: String,
    key: String,
) -> NifResult<rustler::Term<'a>> {
    let doc = resource
        .doc
        .lock()
        .map_err(|_| RustlerError::Term(Box::new("lock_poisoned")))?;
    let map_container = doc.get_map(container_name.as_str());
    match map_container.get(&key) {
        Some(value) => {
            let json = value_or_container_to_json(&value);
            Ok(json.encode(env))
        }
        None => Ok(atoms::nil().encode(env)),
    }
}

/// Delete `key` from the named map container.
#[rustler::nif]
fn map_delete(
    resource: ResourceArc<LoroDocResource>,
    container_name: String,
    key: String,
) -> NifResult<Atom> {
    let doc = resource
        .doc
        .lock()
        .map_err(|_| RustlerError::Term(Box::new("lock_poisoned")))?;
    let map_container = doc.get_map(container_name.as_str());
    map_container
        .delete(&key)
        .map_err(|e| RustlerError::Term(Box::new(format!("map_delete_failed: {}", e))))?;
    Ok(atoms::ok())
}

// ── Helpers ─────────────────────────────────────────────────────────────────

fn to_binary<'a>(env: Env<'a>, data: &[u8]) -> NifResult<Binary<'a>> {
    let mut owned =
        OwnedBinary::new(data.len()).ok_or_else(|| RustlerError::Term(Box::new("alloc_failed")))?;
    owned.as_mut_slice().copy_from_slice(data);
    Ok(owned.release(env))
}

fn json_to_loro_value(json: &str) -> NifResult<loro::LoroValue> {
    let serde_val: serde_json::Value = serde_json::from_str(json)
        .map_err(|e| RustlerError::Term(Box::new(format!("json_parse: {}", e))))?;
    Ok(serde_to_loro(&serde_val))
}

fn serde_to_loro(val: &serde_json::Value) -> loro::LoroValue {
    match val {
        serde_json::Value::Null => loro::LoroValue::Null,
        serde_json::Value::Bool(b) => loro::LoroValue::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                loro::LoroValue::I64(i)
            } else {
                loro::LoroValue::Double(n.as_f64().unwrap_or(0.0))
            }
        }
        serde_json::Value::String(s) => loro::LoroValue::String(s.clone().into()),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            // For complex types, store as JSON string representation
            loro::LoroValue::String(val.to_string().into())
        }
    }
}

fn value_or_container_to_json(val: &ValueOrContainer) -> String {
    match val {
        ValueOrContainer::Value(v) => loro_value_to_json(v),
        ValueOrContainer::Container(_) => "null".to_string(),
    }
}

fn loro_value_to_json(val: &loro::LoroValue) -> String {
    match val {
        loro::LoroValue::Null => "null".to_string(),
        loro::LoroValue::Bool(b) => serde_json::to_string(b).unwrap(),
        loro::LoroValue::I64(i) => serde_json::to_string(i).unwrap(),
        loro::LoroValue::Double(f) => serde_json::to_string(f).unwrap(),
        loro::LoroValue::String(s) => serde_json::to_string(s.as_ref()).unwrap(),
        loro::LoroValue::Binary(b) => {
            // Hex-encode binary for JSON safety (no base64 dep needed)
            let hex: String = b.iter().map(|byte| format!("{:02x}", byte)).collect();
            serde_json::to_string(&hex).unwrap()
        }
        _ => "null".to_string(),
    }
}

rustler::init!("Elixir.Loro.Native");
