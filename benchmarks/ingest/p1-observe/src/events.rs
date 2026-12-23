//! The evidence file: one JSON object per line, never overwritten, size-capped.
//!
//! Each line is handed to the OS in one write before the call returns, so a
//! SIGKILL of this process loses nothing already recorded. Only the final line
//! is synced: power loss is not covered.

use serde_json::{Map, Value};
use std::{
    fs::{File, OpenOptions},
    io::{self, Write},
    os::unix::fs::OpenOptionsExt,
    path::Path,
    sync::Mutex,
};

pub const MAX_EVENT_BYTES: u64 = 64 * 1024 * 1024;

pub struct Events {
    out: Mutex<(File, u64)>,
    cap: u64,
}

impl Events {
    /// Create a new evidence file. An existing path is refused.
    pub fn create(path: &Path, cap: u64) -> io::Result<Self> {
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        Ok(Self {
            out: Mutex::new((file, 0)),
            cap,
        })
    }

    /// Append `fields` as one `event` line stamped `t_ns`.
    pub fn emit(&self, event: &str, t_ns: i64, fields: Value) -> io::Result<()> {
        let mut line = Map::new();
        line.insert("event".into(), event.into());
        line.insert("t_ns".into(), t_ns.into());
        if let Value::Object(fields) = fields {
            line.extend(fields);
        }
        let mut bytes = serde_json::to_vec(&line)?;
        bytes.push(b'\n');
        let mut out = self
            .out
            .lock()
            .map_err(|_| io::Error::other("evidence lock poisoned"))?;
        let size = out.1 + bytes.len() as u64;
        if size > self.cap {
            return Err(io::Error::other("evidence file is full"));
        }
        out.0.write_all(&bytes)?;
        out.1 = size;
        Ok(())
    }

    pub fn sync(&self) -> io::Result<()> {
        self.out
            .lock()
            .map_err(|_| io::Error::other("evidence lock poisoned"))?
            .0
            .sync_all()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn lines_are_capped_and_a_file_is_never_overwritten() {
        let dir = std::env::temp_dir().join(format!("p1-observe-events-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("e.jsonl");
        let _ = std::fs::remove_file(&path);
        let events = Events::create(&path, 80).unwrap();
        events.emit("a", 1, json!({"n": 1})).unwrap();
        let first = std::fs::read(&path).unwrap();
        // A line that would cross the cap is refused whole.
        assert!(events.emit("b", 2, json!({"n": "x".repeat(80)})).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), first);
        events.emit("c", 3, Value::Null).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert_eq!(text.lines().count(), 2);
        let line: Value = serde_json::from_str(text.lines().next().unwrap()).unwrap();
        assert_eq!(line, json!({"event": "a", "t_ns": 1, "n": 1}));
        assert!(Events::create(&path, 80).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
