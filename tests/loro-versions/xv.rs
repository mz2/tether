//! One program, built against two Loro versions (see the two crates beside
//! this file), so documents and updates can be passed between versions as
//! files. Run by run.sh.
//!
//!   xv write DIR NAME          a document with every kind of content: NAME.snapshot,
//!                              NAME.updates (the whole history as updates), NAME.json
//!   xv read DIR NAME           import both; their contents must equal NAME.json
//!   xv fork DIR BASE NAME N    from BASE.snapshot, concurrent edits (peer N): NAME.delta
//!   xv merge DIR BASE A B OUT  BASE + A.delta + B.delta, in that and the other order:
//!                              both must agree; the result goes to OUT.json
//!   xv mergeable DIR NAME      (1.20 only) mergeable maps, as the tether command writes
//!   xv grow DIR NAME           import NAME.snapshot, edit on, check a snapshot of the
//!                              result round-trips and NAME.json still holds in it

use std::path::PathBuf;

use loro::{ExportMode, LoroDoc, LoroList, LoroMap, LoroMovableList, LoroText, LoroValue};

fn path(dir: &str, file: String) -> PathBuf {
    PathBuf::from(dir).join(file)
}

fn json(doc: &LoroDoc) -> serde_json::Value {
    serde_json::to_value(doc.get_deep_value()).unwrap()
}

fn write_json(dir: &str, name: &str, v: &serde_json::Value) {
    std::fs::write(path(dir, format!("{name}.json")), serde_json::to_string_pretty(v).unwrap()).unwrap();
}

fn read_json(dir: &str, name: &str) -> serde_json::Value {
    serde_json::from_slice(&std::fs::read(path(dir, format!("{name}.json"))).unwrap()).unwrap()
}

fn import(doc: &LoroDoc, dir: &str, file: String) {
    let bytes = std::fs::read(path(dir, file.clone())).unwrap();
    doc.import(&bytes).unwrap_or_else(|e| panic!("{} could not import {file}: {e}", env!("CARGO_PKG_NAME")));
}

/// Every kind of container and value, edited over several commits by two
/// peers (inserts, deletes, overwrites, moves), so the history is not trivial.
fn rich(doc: &LoroDoc) {
    let m = doc.get_map("values");
    m.insert("null", LoroValue::Null).unwrap();
    m.insert("bool", true).unwrap();
    m.insert("int", -42i64).unwrap();
    m.insert("big", i64::MAX).unwrap();
    m.insert("float", 3.25f64).unwrap();
    m.insert("string", "ünïcödé ✓").unwrap();
    m.insert("bytes", LoroValue::Binary(vec![0u8, 1, 2, 255].into())).unwrap();
    m.insert("list", vec![LoroValue::from(1), LoroValue::from("two"), LoroValue::Null]).unwrap();
    m.insert("overwritten", "first").unwrap();
    doc.commit();
    m.insert("overwritten", "second").unwrap();
    m.insert("deleted", 1).unwrap();
    doc.commit();
    m.delete("deleted").unwrap();

    let nested = doc.get_map("nested");
    let child = nested.insert_container("child", LoroMap::new()).unwrap();
    child.insert("depth", 1).unwrap();
    let grandchild = child.insert_container("child", LoroMap::new()).unwrap();
    grandchild.insert("depth", 2).unwrap();

    let list = doc.get_list("list");
    for i in 0..10 {
        list.push(i).unwrap();
    }
    list.delete(2, 3).unwrap();
    list.insert(0, "front").unwrap();
    let in_list = list.insert_container(1, LoroMap::new()).unwrap();
    in_list.insert("in", "list").unwrap();
    let _ = list.insert_container(2, LoroList::new()).unwrap().push("inner").unwrap();

    let ml = doc.get_movable_list("movable");
    for s in ["a", "b", "c", "d"] {
        ml.push(s).unwrap();
    }
    ml.mov(0, 3).unwrap();
    ml.set(1, "B").unwrap();
    let _ = ml.insert_container(0, LoroMovableList::new()).unwrap();

    let text = doc.get_text("text");
    text.insert(0, "Hello world").unwrap();
    text.delete(5, 6).unwrap();
    text.insert(5, ", tether").unwrap();
    let in_map = doc.get_map("texts").insert_container("t", LoroText::new()).unwrap();
    in_map.insert(0, "text in a map").unwrap();

    let tree = doc.get_tree("tree");
    let root = tree.create(None).unwrap();
    let a = tree.create(root).unwrap();
    let b = tree.create(root).unwrap();
    tree.get_meta(a).unwrap().insert("name", "a").unwrap();
    tree.get_meta(b).unwrap().insert("name", "b").unwrap();
    tree.mov(b, a).unwrap();

    let counter = doc.get_counter("counter");
    counter.increment(5.0).unwrap();
    counter.decrement(1.5).unwrap();
    doc.commit();

    // A second peer continues the same document.
    let other = LoroDoc::new();
    other.set_peer_id(2).unwrap();
    other.import(&doc.export(ExportMode::Snapshot).unwrap()).unwrap();
    other.get_map("values").insert("from_peer_2", "yes").unwrap();
    other.get_text("text").insert(0, ">> ").unwrap();
    other.get_counter("counter").increment(10.0).unwrap();
    other.commit();
    doc.import(&other.export(ExportMode::updates(&doc.oplog_vv())).unwrap()).unwrap();
}

/// Concurrent edits from a common base, different per peer, some touching the
/// same keys and text positions so the merge has to decide.
fn concurrent(doc: &LoroDoc, n: u64) {
    let m = doc.get_map("values");
    m.insert(&format!("only_{n}"), n as i64).unwrap();
    m.insert("contested", format!("peer {n}")).unwrap();
    doc.get_text("text").insert(0, &format!("[{n}]")).unwrap();
    doc.get_list("list").push(format!("pushed by {n}")).unwrap();
    doc.get_movable_list("movable").mov(0, 1).unwrap();
    doc.get_counter("counter").increment(n as f64).unwrap();
    let tree = doc.get_tree("tree");
    let roots = tree.roots();
    let node = tree.create(roots[0]).unwrap();
    tree.get_meta(node).unwrap().insert("by", n as i64).unwrap();
    doc.commit();
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let me = env!("CARGO_PKG_NAME");
    match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        ["write", dir, name] => {
            let doc = LoroDoc::new();
            doc.set_peer_id(1).unwrap();
            rich(&doc);
            std::fs::write(path(dir, format!("{name}.snapshot")), doc.export(ExportMode::Snapshot).unwrap()).unwrap();
            std::fs::write(path(dir, format!("{name}.updates")), doc.export(ExportMode::all_updates()).unwrap()).unwrap();
            write_json(dir, name, &json(&doc));
        }
        ["read", dir, name] => {
            let expected = read_json(dir, name);
            for kind in ["snapshot", "updates"] {
                let doc = LoroDoc::new();
                import(&doc, dir, format!("{name}.{kind}"));
                assert_eq!(json(&doc), expected, "{me}: {name}.{kind} reads differently");
            }
        }
        ["fork", dir, base, name, n] => {
            let n: u64 = n.parse().unwrap();
            let doc = LoroDoc::new();
            doc.set_peer_id(100 + n).unwrap();
            import(&doc, dir, format!("{base}.snapshot"));
            let before = doc.oplog_vv();
            concurrent(&doc, n);
            std::fs::write(path(dir, format!("{name}.delta")), doc.export(ExportMode::updates(&before)).unwrap()).unwrap();
        }
        ["merge", dir, base, a, b, out] => {
            let one = LoroDoc::new();
            import(&one, dir, format!("{base}.snapshot"));
            import(&one, dir, format!("{a}.delta"));
            import(&one, dir, format!("{b}.delta"));
            let two = LoroDoc::new();
            import(&two, dir, format!("{base}.snapshot"));
            import(&two, dir, format!("{b}.delta"));
            import(&two, dir, format!("{a}.delta"));
            assert_eq!(json(&one), json(&two), "{me}: merge depends on order");
            write_json(dir, out, &json(&one));
        }
        #[cfg(feature = "mergeable")]
        ["mergeable", dir, name] => {
            let doc = LoroDoc::new();
            doc.set_peer_id(7).unwrap();
            let agents = doc.get_map("agents");
            let host = agents.ensure_mergeable_map("theia").unwrap();
            host.ensure_mergeable_map("t8").unwrap().insert("status", "working").unwrap();
            doc.commit();
            // A second writer creates the same path concurrently.
            let other = LoroDoc::new();
            other.set_peer_id(8).unwrap();
            let h2 = other.get_map("agents").ensure_mergeable_map("theia").unwrap();
            h2.ensure_mergeable_map("t9").unwrap().insert("status", "idle").unwrap();
            other.commit();
            doc.import(&other.export(ExportMode::all_updates()).unwrap()).unwrap();
            std::fs::write(path(dir, format!("{name}.snapshot")), doc.export(ExportMode::Snapshot).unwrap()).unwrap();
            std::fs::write(path(dir, format!("{name}.updates")), doc.export(ExportMode::all_updates()).unwrap()).unwrap();
            write_json(dir, name, &json(&doc));
        }
        ["grow", dir, name] => {
            let doc = LoroDoc::new();
            doc.set_peer_id(9).unwrap();
            import(&doc, dir, format!("{name}.snapshot"));
            let before = json(&doc);
            doc.get_map("grown").insert("by", me).unwrap();
            doc.get_text("text").insert(0, "more ").unwrap();
            doc.commit();
            let again = LoroDoc::new();
            again.import(&doc.export(ExportMode::Snapshot).unwrap()).unwrap();
            assert_eq!(json(&again), json(&doc), "{me}: snapshot of an imported document does not round-trip");
            assert_eq!(before, read_json(dir, name), "{me}: {name}.snapshot reads differently");
        }
        _ => {
            eprintln!("usage: see the top of xv.rs");
            std::process::exit(2);
        }
    }
}
