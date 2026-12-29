//! Bidirectional JSON-over-stdio RPC compatible with YaJarvis plugin protocol v2.

use serde_json::{json, Map, Value};
use std::{
    collections::HashMap,
    future::Future,
    io,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    sync::{mpsc, oneshot, watch},
    task::JoinSet,
};

pub const PROTOCOL: u64 = 2;
const MAX_FRAME: usize = 4 << 20;
const IN_FLIGHT: usize = 24;

pub type RpcResult = Result<Value, String>;
pub type Response<'a> = Pin<Box<dyn Future<Output = RpcResult> + Send + 'a>>;
pub type Handler =
    Box<dyn Fn(Peer, String, Value) -> Pin<Box<dyn Future<Output = RpcResult> + Send>> + Send + Sync>;

pub struct Init {
    pub settings: Map<String, Value>,
    #[allow(dead_code)]
    pub info: Value,
}

pub trait Plugin: Send + Sync + 'static {
    fn request(&self, method: &str, params: Value) -> Response<'_>;
    fn tools(&self) -> Vec<Value> {
        Vec::new()
    }
    fn configure(&self, _settings: Map<String, Value>) {}
    fn stop(&self) {}
}

pub async fn read_frame(reader: &mut (impl AsyncRead + Unpin)) -> io::Result<Value> {
    let bytes = reader.read_u32_le().await? as usize;
    if bytes == 0 || bytes > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Invalid plugin frame length",
        ));
    }
    let mut data = vec![0; bytes];
    reader.read_exact(&mut data).await?;
    serde_json::from_slice(&data).map_err(io::Error::other)
}

pub async fn write_frame(writer: &mut (impl AsyncWrite + Unpin), value: &Value) -> io::Result<()> {
    let data = serde_json::to_vec(value).map_err(io::Error::other)?;
    if data.len() > MAX_FRAME {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Plugin frame is too large",
        ));
    }
    writer.write_u32_le(data.len() as u32).await?;
    writer.write_all(&data).await?;
    writer.flush().await
}

struct Inner {
    tx: mpsc::Sender<Value>,
    pending: Mutex<HashMap<u64, oneshot::Sender<RpcResult>>>,
    next: AtomicU64,
    closed: watch::Sender<bool>,
}

#[derive(Clone)]
pub struct Peer(Arc<Inner>);

struct Pending(Peer, u64);
impl Drop for Pending {
    fn drop(&mut self) {
        self.0 .0.pending.lock().unwrap().remove(&self.1);
    }
}

impl Peer {
    pub fn open(
        mut reader: impl AsyncRead + Unpin + Send + 'static,
        mut writer: impl AsyncWrite + Unpin + Send + 'static,
        handler: Handler,
    ) -> Self {
        let (tx, mut rx) = mpsc::channel(IN_FLIGHT);
        let (closed, _) = watch::channel(false);
        let peer = Self(Arc::new(Inner {
            tx,
            pending: Mutex::new(HashMap::new()),
            next: AtomicU64::new(1),
            closed,
        }));
        let link = peer.clone();
        tokio::spawn(async move {
            let mut calls = JoinSet::new();
            let read = async {
                loop {
                    let Ok(frame) = read_frame(&mut reader).await else {
                        break;
                    };
                    let Some(id) = frame["id"].as_u64() else {
                        break;
                    };
                    if frame["method"].is_string() {
                        while calls.try_join_next().is_some() {}
                        let mut call = frame;
                        let method = call["method"]
                            .take()
                            .as_str()
                            .unwrap_or_default()
                            .to_owned();
                        let tx = link.0.tx.clone();
                        if calls.len() >= IN_FLIGHT {
                            if tx
                                .try_send(json!({"id": id, "error": "Плагин занят"}))
                                .is_err()
                            {
                                break;
                            }
                            continue;
                        }
                        let future = handler(link.clone(), method, call["params"].take());
                        calls.spawn(async move {
                            let reply = match future.await {
                                Ok(value) => json!({"id": id, "result": value}),
                                Err(error) => json!({"id": id, "error": error}),
                            };
                            let _ = tx.send(reply).await;
                        });
                    } else if let Some(reply) = link.0.pending.lock().unwrap().remove(&id) {
                        let result = match frame["error"].as_str() {
                            Some(error) => Err(error.chars().take(400).collect()),
                            None => Ok(frame["result"].clone()),
                        };
                        let _ = reply.send(result);
                    }
                }
            };
            let write = async {
                while let Some(frame) = rx.recv().await {
                    if write_frame(&mut writer, &frame).await.is_err() {
                        break;
                    }
                }
            };
            tokio::select! {
                _ = link.closed() => {}
                _ = read => {}
                _ = write => {}
            }
            link.close();
            link.0.pending.lock().unwrap().clear();
        });
        peer
    }

    pub async fn call(&self, method: &str, params: Value, timeout: Duration) -> RpcResult {
        let id = self.0.next.fetch_add(1, Ordering::Relaxed);
        let (reply, receiver) = oneshot::channel();
        {
            let mut pending = self.0.pending.lock().unwrap();
            if pending.len() >= IN_FLIGHT {
                return Err("Плагин занят".into());
            }
            pending.insert(id, reply);
        }
        let _pending = Pending(self.clone(), id);
        let request = async {
            self.0
                .tx
                .send(json!({"id": id, "method": method, "params": params}))
                .await
                .map_err(|_| "Процесс плагина завершился".to_string())?;
            receiver
                .await
                .map_err(|_| "Процесс плагина завершился".to_string())?
        };
        tokio::select! {
            _ = self.closed() => Err("Процесс плагина завершился".into()),
            result = tokio::time::timeout(timeout, request) => {
                result.map_err(|_| "Плагин не ответил вовремя".to_string())?
            }
        }
    }

    pub fn close(&self) {
        self.0.closed.send_replace(true);
    }

    pub async fn closed(&self) {
        let _ = self.0.closed.subscribe().wait_for(|closed| *closed).await;
    }
}

#[derive(Clone)]
pub struct HostLink(Peer);

impl HostLink {
    pub async fn call(&self, method: &str, params: Value, timeout: Duration) -> RpcResult {
        self.0.call(method, params, timeout).await
    }

    pub async fn music_pcm(
        &self,
        pcm_b64: &str,
        first: bool,
        independent_volume: bool,
        output_volume: u8,
    ) -> RpcResult {
        let mut params = json!({"pcm": pcm_b64, "first": first});
        if independent_volume {
            params["independent_volume"] = json!(true);
            params["output_volume"] = json!(output_volume.min(100));
        }
        self.call("music.pcm", params, Duration::from_secs(3)).await
    }
}

pub async fn serve_rpc(
    start: impl FnOnce(Init, HostLink) -> Result<Box<dyn Plugin>, String> + Send + 'static,
) -> io::Result<()> {
    type Slot = Arc<Mutex<Option<Arc<dyn Plugin>>>>;
    let slot: Slot = Arc::default();
    let start = Arc::new(Mutex::new(Some(start)));
    let handler_slot = slot.clone();
    let peer = Peer::open(
        tokio::io::stdin(),
        tokio::io::stdout(),
        Box::new(move |peer, method, params| {
            let slot = handler_slot.clone();
            let start = start.clone();
            Box::pin(async move {
                if method == "init" {
                    if params["api"] != PROTOCOL {
                        return Err("Unsupported plugin protocol".into());
                    }
                    let start = start.lock().unwrap().take().ok_or("Плагин уже запущен")?;
                    let init = Init {
                        settings: params["settings"].as_object().cloned().unwrap_or_default(),
                        info: params["info"].clone(),
                    };
                    let plugin: Arc<dyn Plugin> = Arc::from(start(init, HostLink(peer))?);
                    let tools = plugin.tools();
                    *slot.lock().unwrap() = Some(plugin);
                    return Ok(json!({"api": PROTOCOL, "tools": tools}));
                }
                let plugin = slot
                    .lock()
                    .unwrap()
                    .clone()
                    .ok_or("Плагин ещё не запущен")?;
                match method.as_str() {
                    "shutdown" => {
                        plugin.stop();
                        tokio::spawn(async move {
                            tokio::time::sleep(Duration::from_millis(100)).await;
                            peer.close();
                        });
                        Ok(Value::Null)
                    }
                    "configure" => {
                        plugin.configure(params.as_object().cloned().unwrap_or_default());
                        Ok(Value::Null)
                    }
                    _ => plugin.request(&method, params).await,
                }
            })
        }),
    );
    peer.closed().await;
    if let Some(plugin) = slot.lock().unwrap().take() {
        plugin.stop();
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{duplex, split};

    #[tokio::test]
    async fn frame_roundtrip_and_limit() {
        let (mut writer, mut reader) = duplex(256);
        let value = json!({"id": 1, "method": "init", "params": {"api": PROTOCOL}});
        write_frame(&mut writer, &value).await.unwrap();
        assert_eq!(read_frame(&mut reader).await.unwrap(), value);
        writer.write_u32_le((MAX_FRAME + 1) as u32).await.unwrap();
        assert_eq!(
            read_frame(&mut reader).await.unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[tokio::test]
    async fn bidirectional_callback_works() {
        let (a, b) = duplex(8192);
        let (ar, aw) = split(a);
        let (br, bw) = split(b);
        let host = Peer::open(
            ar,
            aw,
            Box::new(|_, _, value| Box::pin(async { Ok(value) })),
        );
        let worker = Peer::open(
            br,
            bw,
            Box::new(|peer, _, value| {
                Box::pin(async move { peer.call("music.pcm", value, Duration::from_secs(1)).await })
            }),
        );
        let payload = json!({"pcm": "AAAA", "first": true});
        assert_eq!(
            host.call("run", payload.clone(), Duration::from_secs(1))
                .await
                .unwrap(),
            payload
        );
        worker.close();
        host.closed().await;
    }
}
