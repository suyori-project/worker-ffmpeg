//! Bounded per-runner FFmpeg stderr ring buffer (16 KiB) with sanitized extraction.
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::process::ChildStderr;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use crate::diagnostics::sanitize_reason;

/// Maximum bytes retained per FFmpeg subprocess `stderr`.
pub(crate) const STDERR_RING_CAPACITY: usize = 16 * 1024;

/// Bounded ring buffer capturing the trailing 16 KiB of FFmpeg `stderr`.
pub(crate) struct StderrRing {
    buf: Arc<Mutex<VecDeque<u8>>>,
    reader: Option<JoinHandle<()>>,
}

impl StderrRing {
    /// Start draining a piped `ChildStderr` into a 16 KiB ring buffer.
    pub(crate) fn spawn(stderr: Option<ChildStderr>) -> Self {
        let buf = Arc::new(Mutex::new(VecDeque::new()));
        let reader = stderr.map(|mut pipe| {
            let shared = Arc::clone(&buf);
            tokio::spawn(async move {
                let mut chunk = [0u8; 2048];
                while let Ok(n) = pipe.read(&mut chunk).await {
                    if n == 0 {
                        break;
                    }
                    if let Ok(mut guard) = shared.lock() {
                        append_bounded(&mut guard, &chunk[..n]);
                    }
                }
            })
        });
        Self { buf, reader }
    }

    /// Wait briefly for the reader task to hit EOF, then return sanitized tail text.
    pub(crate) async fn drain_sanitized(&mut self) -> Option<String> {
        if let Some(handle) = self.reader.take() {
            let _ = timeout(Duration::from_millis(150), handle).await;
        }
        self.sanitized_tail()
    }

    /// Return the current sanitized stderr tail without waiting for EOF.
    pub(crate) fn sanitized_tail(&self) -> Option<String> {
        let raw = {
            let guard = self.buf.lock().ok()?;
            if guard.is_empty() {
                return None;
            }
            let bytes: Vec<u8> = guard.iter().copied().collect();
            String::from_utf8_lossy(&bytes).into_owned()
        };
        let meaningful = raw
            .lines()
            .rev()
            .map(str::trim)
            .find(|line| !line.is_empty())?;
        let cleaned = sanitize_reason(Some(meaningful));
        (cleaned != "unspecified error").then_some(cleaned)
    }
}

impl Drop for StderrRing {
    fn drop(&mut self) {
        if let Some(handle) = self.reader.take() {
            handle.abort();
        }
    }
}

fn append_bounded(ring: &mut VecDeque<u8>, bytes: &[u8]) {
    if bytes.len() >= STDERR_RING_CAPACITY {
        ring.clear();
        ring.extend(&bytes[bytes.len() - STDERR_RING_CAPACITY..]);
        return;
    }
    let overflow = ring
        .len()
        .saturating_add(bytes.len())
        .saturating_sub(STDERR_RING_CAPACITY);
    for _ in 0..overflow {
        ring.pop_front();
    }
    ring.extend(bytes);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_caps_at_16kib_and_redacts_urls() {
        let mut q = VecDeque::new();
        append_bounded(&mut q, &vec![b'a'; 20_000]);
        assert_eq!(q.len(), STDERR_RING_CAPACITY);
        let tail = b"\n[in#0] Error opening http://127.0.0.1:4444/input?token=abc: Invalid data\n";
        append_bounded(&mut q, tail);
        assert_eq!(q.len(), STDERR_RING_CAPACITY);
        let ring = StderrRing {
            buf: Arc::new(Mutex::new(q)),
            reader: None,
        };
        let msg = ring.sanitized_tail().unwrap();
        assert!(msg.contains("Invalid data"), "{msg}");
        assert!(!msg.contains("127.0.0.1"), "{msg}");
        assert!(!msg.contains("token=abc"), "{msg}");
        assert!(msg.contains("[redacted-url]"), "{msg}");
    }
}
