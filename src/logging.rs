use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use chrono::Utc;
use serde_json::{Value, json};
use tokio::fs::{self, File, OpenOptions};
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, AsyncWriteExt, BufReader};
use tokio::sync::Mutex;

struct WriterState {
    file: File,
    bytes: u64,
}

/// Append-only NDJSON logger with size-based file rotation.
pub struct RotatingNdjsonLogger {
    path: PathBuf,
    max_bytes: u64,
    max_files: usize,
    state: Mutex<WriterState>,
}

impl RotatingNdjsonLogger {
    pub async fn open(path: PathBuf, max_bytes: u64, max_files: usize) -> Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .await
                .with_context(|| format!("failed to create log dir: {}", parent.display()))?;
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .await
            .with_context(|| format!("failed to open log file: {}", path.display()))?;
        let bytes = file.metadata().await.map(|m| m.len()).unwrap_or(0);
        Ok(Self {
            path,
            max_bytes: max_bytes.max(1024),
            max_files: max_files.max(1),
            state: Mutex::new(WriterState { file, bytes }),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub async fn append(&self, kind: &str, data: Value) -> Result<()> {
        let entry = json!({
            "ts": Utc::now().to_rfc3339(),
            "kind": kind,
            "data": data,
        });
        let mut line = serde_json::to_vec(&entry)?;
        line.push(b'\n');

        let mut guard = self.state.lock().await;
        if guard.bytes + line.len() as u64 > self.max_bytes && guard.bytes > 0 {
            self.rotate_locked(&mut guard).await?;
        }
        guard.file.write_all(&line).await?;
        guard.file.flush().await?;
        guard.bytes += line.len() as u64;
        Ok(())
    }

    async fn rotate_locked(&self, guard: &mut WriterState) -> Result<()> {
        let _ = guard.file.flush().await;

        for idx in (1..self.max_files).rev() {
            let from = rotated_path(&self.path, idx);
            let to = rotated_path(&self.path, idx + 1);
            if fs::try_exists(&from).await.unwrap_or(false) {
                let _ = fs::rename(&from, &to).await;
            }
        }
        let first = rotated_path(&self.path, 1);
        if fs::try_exists(&self.path).await.unwrap_or(false) {
            fs::rename(&self.path, &first).await?;
        }
        guard.file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.path)
            .await?;
        guard.bytes = 0;
        Ok(())
    }
}

fn rotated_path(base: &Path, index: usize) -> PathBuf {
    let mut name = base.as_os_str().to_os_string();
    name.push(format!(".{index}"));
    PathBuf::from(name)
}

/// Reads the last `tail` JSON records from an NDJSON log file.
pub async fn read_tail_lines(path: &Path, tail: usize, events_only: bool) -> Result<Vec<Value>> {
    let (entries, _) = read_tail_with_offset(path, tail, events_only).await?;
    Ok(entries)
}

/// Reads the last `tail` JSON records along with the current byte offset.
pub async fn read_tail_with_offset(
    path: &Path,
    tail: usize,
    events_only: bool,
) -> Result<(Vec<Value>, u64)> {
    if !fs::try_exists(path).await.unwrap_or(false) {
        return Ok((Vec::new(), 0));
    }
    let file = File::open(path)
        .await
        .with_context(|| format!("failed to read log file: {}", path.display()))?;
    let file_len = file.metadata().await.map(|m| m.len()).unwrap_or(0);
    let mut lines = BufReader::new(file).lines();
    let mut buf = std::collections::VecDeque::with_capacity(tail.max(1));

    while let Some(line) = lines.next_line().await? {
        let Ok(value) = serde_json::from_str::<Value>(&line) else {
            continue;
        };
        if events_only && value.get("kind").and_then(Value::as_str) != Some("bridge_event") {
            continue;
        }
        if tail > 0 {
            if buf.len() >= tail {
                buf.pop_front();
            }
            buf.push_back(value);
        }
    }
    Ok((buf.into_iter().collect(), file_len))
}

/// Reads complete newline-terminated JSON records starting from `offset`.
pub async fn read_from_offset(
    path: &Path,
    offset: u64,
    events_only: bool,
) -> Result<(Vec<Value>, u64)> {
    if !fs::try_exists(path).await.unwrap_or(false) {
        return Ok((Vec::new(), 0));
    }
    let mut file = File::open(path)
        .await
        .with_context(|| format!("failed to read log file: {}", path.display()))?;
    let file_len = file.metadata().await.map(|m| m.len()).unwrap_or(0);
    let start_offset = if file_len < offset { 0 } else { offset };
    file.seek(std::io::SeekFrom::Start(start_offset)).await?;

    let mut reader = BufReader::new(file);
    let mut current_offset = start_offset;
    let mut entries = Vec::new();
    let mut line_buf = Vec::new();

    loop {
        line_buf.clear();
        let bytes = reader.read_until(b'\n', &mut line_buf).await?;
        if bytes == 0 {
            break;
        }
        if !line_buf.ends_with(b"\n") {
            break;
        }
        current_offset += bytes as u64;
        let Ok(value) = serde_json::from_slice::<Value>(&line_buf) else {
            continue;
        };
        if events_only && value.get("kind").and_then(Value::as_str) != Some("bridge_event") {
            continue;
        }
        entries.push(value);
    }
    Ok((entries, current_offset))
}
