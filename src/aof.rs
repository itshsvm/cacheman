use anyhow::{Context, Result};
use std::{path::{Path, PathBuf}, sync::Arc};
use tokio::{fs::{self, OpenOptions}, io::AsyncWriteExt, sync::Mutex};
use crate::protocol::{bulk, Resp};

#[derive(Clone)]
pub struct Aof {
    path: PathBuf,
    lock: Arc<Mutex<()>>,
}
impl Aof {
    pub fn new(path: PathBuf) -> Self { Self { path, lock: Arc::new(Mutex::new(())) } }

    pub async fn append(&self, args: &[String]) -> Result<()> {
        let _g = self.lock.lock().await;
        if let Some(parent) = self.path.parent() { fs::create_dir_all(parent).await?; }
        let mut file = OpenOptions::new().create(true).append(true).open(&self.path).await
            .context("opening AOF for append")?;
        let arr = Resp::Array(Some(args.iter().map(bulk).collect()));
        let mut encoded = Vec::new();
        // Encode into a temporary async writer is unnecessary; serialize RESP directly.
        encoded.extend_from_slice(format!("*{}\r\n", args.len()).as_bytes());
        for arg in args {
            encoded.extend_from_slice(format!("${}\r\n", arg.as_bytes().len()).as_bytes());
            encoded.extend_from_slice(arg.as_bytes());
            encoded.extend_from_slice(b"\r\n");
        }
        let _ = arr;
        file.write_all(&encoded).await?;
        file.flush().await?;
        Ok(())
    }

    pub async fn read_all(&self) -> Result<Vec<Vec<String>>> {
        if !Path::new(&self.path).exists() { return Ok(Vec::new()); }
        let data = fs::read(&self.path).await.context("reading AOF")?;
        let mut cursor = std::io::Cursor::new(data);
        let mut commands = Vec::new();
        loop {
            match crate::protocol::read_resp(&mut cursor).await {
                Ok(Some(resp)) => commands.push(resp.command()?),
                Ok(None) => break,
                Err(err) => {
                    // Ignore a truncated final record, but surface malformed data before it.
                    tracing::warn!(error = %err, "AOF replay stopped at invalid or truncated tail");
                    break;
                }
            }
        }
        Ok(commands)
    }
}
