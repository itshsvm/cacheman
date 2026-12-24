use anyhow::{bail, Result};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resp {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Option<Vec<u8>>),
    Array(Option<Vec<Resp>>),
}

impl Resp {
    pub fn text(&self) -> Option<String> {
        match self {
            Resp::Bulk(Some(v)) => String::from_utf8(v.clone()).ok(),
            Resp::Simple(v) => Some(v.clone()),
            _ => None,
        }
    }
    pub fn command(&self) -> Result<Vec<String>> {
        let items = match self {
            Resp::Array(Some(v)) => v,
            _ => bail!("command must be a RESP array"),
        };
        items.iter().map(|v| v.text().ok_or_else(|| anyhow::anyhow!("command arguments must be UTF-8 bulk strings"))).collect()
    }
}

pub async fn read_resp<R: AsyncRead + Unpin>(r: &mut R) -> Result<Option<Resp>> {
    let mut prefix = [0u8; 1];
    match r.read_exact(&mut prefix).await {
        Ok(_) => {},
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    match prefix[0] {
        b'+' => Ok(Some(Resp::Simple(read_line(r).await?))),
        b'-' => Ok(Some(Resp::Error(read_line(r).await?))),
        b':' => Ok(Some(Resp::Integer(read_line(r).await?.parse()?))),
        b'$' => {
            let n: i64 = read_line(r).await?.parse()?;
            if n == -1 { return Ok(Some(Resp::Bulk(None))); }
            if n < 0 || n as usize > 16 * 1024 * 1024 { bail!("invalid or oversized bulk string"); }
            let mut data = vec![0; n as usize];
            r.read_exact(&mut data).await?;
            expect_crlf(r).await?;
            Ok(Some(Resp::Bulk(Some(data))))
        }
        b'*' => {
            let n: i64 = read_line(r).await?.parse()?;
            if n == -1 { return Ok(Some(Resp::Array(None))); }
            if n < 0 || n > 1024 { bail!("invalid array length"); }
            let mut items = Vec::with_capacity(n as usize);
            for _ in 0..n {
                items.push(Box::pin(read_resp(r)).await?.ok_or_else(|| anyhow::anyhow!("truncated array"))?);
            }
            Ok(Some(Resp::Array(Some(items))))
        }
        _ => bail!("unsupported RESP type"),
    }
}

async fn read_line<R: AsyncRead + Unpin>(r: &mut R) -> Result<String> {
    let mut out = Vec::new();
    loop {
        let b = r.read_u8().await?;
        if b == b'\r' {
            if r.read_u8().await? != b'\n' { bail!("malformed RESP line ending"); }
            break;
        }
        if out.len() >= 1024 * 1024 { bail!("RESP line too long"); }
        out.push(b);
    }
    Ok(String::from_utf8(out)?)
}

async fn expect_crlf<R: AsyncRead + Unpin>(r: &mut R) -> Result<()> {
    if r.read_u8().await? != b'\r' || r.read_u8().await? != b'\n' {
        bail!("malformed bulk string ending");
    }
    Ok(())
}

pub async fn write_resp<W: AsyncWrite + Unpin>(w: &mut W, v: &Resp) -> Result<()> {
    match v {
        Resp::Simple(s) => w.write_all(format!("+{s}\r\n").as_bytes()).await?,
        Resp::Error(s) => w.write_all(format!("-ERR {s}\r\n").as_bytes()).await?,
        Resp::Integer(n) => w.write_all(format!(":{n}\r\n").as_bytes()).await?,
        Resp::Bulk(None) => w.write_all(b"$-1\r\n").await?,
        Resp::Bulk(Some(b)) => {
            w.write_all(format!("${}\r\n", b.len()).as_bytes()).await?;
            w.write_all(b).await?;
            w.write_all(b"\r\n").await?;
        }
        Resp::Array(None) => w.write_all(b"*-1\r\n").await?,
        Resp::Array(Some(items)) => {
            w.write_all(format!("*{}\r\n", items.len()).as_bytes()).await?;
            for item in items { write_resp(w, item).await?; }
        }
    }
    w.flush().await?;
    Ok(())
}

pub fn bulk(s: impl AsRef<[u8]>) -> Resp { Resp::Bulk(Some(s.as_ref().to_vec())) }

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn parses_resp_command_array() {
        let (mut client, mut server) = tokio::io::duplex(256);
        client.write_all(b"*2\r\n$4\r\nPING\r\n$5\r\nhello\r\n").await.unwrap();
        let parsed = read_resp(&mut server).await.unwrap().unwrap();
        assert_eq!(parsed.command().unwrap(), vec!["PING", "hello"]);
    }

    #[tokio::test]
    async fn parses_nested_resp_arrays() {
        let (mut client, mut server) = tokio::io::duplex(256);
        client.write_all(b"*2\r\n:7\r\n*1\r\n+OK\r\n").await.unwrap();
        let parsed = read_resp(&mut server).await.unwrap().unwrap();
        assert_eq!(parsed, Resp::Array(Some(vec![
            Resp::Integer(7), Resp::Array(Some(vec![Resp::Simple("OK".into())]))
        ])));
    }

    #[tokio::test]
    async fn rejects_oversized_bulk_string() {
        let (mut client, mut server) = tokio::io::duplex(64);
        client.write_all(b"$16777217\r\n").await.unwrap();
        assert!(read_resp(&mut server).await.is_err());
    }
}
