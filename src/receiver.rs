//! Async UDP VBAN receiver feeding YaJarvis core via `music.pcm`.

use crate::{
    config::{VbanConfig, VolumeMode},
    rpc::HostLink,
    vban::{decode_to_pcm16_stereo_48k, parse_packet, upsample_2x_stereo_s16le, TARGET_SAMPLE_RATE},
};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use serde_json::Value;
use std::{
    process::Stdio,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    io::AsyncWriteExt,
    net::UdpSocket,
    process::{Child, ChildStdin, Command},
    sync::watch,
};

const APLAY_BIN: &str = "/usr/bin/aplay";
const APLAY_PERIOD_US: u32 = 20_000; // Matches Station Midi dmix period (1920 @ 96 kHz = 20 ms).

struct AlsaPlayer {
    device: Option<String>,
    rate: u32,
    buffer_us: u32,
    prev_frame: Option<[i16; 2]>,
    child: Option<Child>,
    stdin: Option<ChildStdin>,
}

impl AlsaPlayer {
    fn new() -> Self {
        Self {
            device: None,
            rate: 96_000,
            buffer_us: 60_000,
            prev_frame: None,
            child: None,
            stdin: None,
        }
    }

    async fn ensure_started(
        &mut self,
        device: Option<&str>,
        rate: u32,
        buffer_us: u32,
    ) -> Result<&mut ChildStdin, String> {
        let exited = self
            .child
            .as_mut()
            .and_then(|c| c.try_wait().ok())
            .flatten()
            .is_some();
        if self.stdin.is_none()
            || exited
            || self.device.as_deref() != device
            || self.rate != rate
            || self.buffer_us != buffer_us
        {
            self.stop().await;
            let mut cmd = Command::new(APLAY_BIN);
            cmd.arg("-q")
                .arg("-f")
                .arg("S16_LE")
                .arg("-r")
                .arg(rate.to_string())
                .arg("-c")
                .arg("2")
                .arg("-t")
                .arg("raw")
                .arg(format!("--buffer-time={buffer_us}"))
                .arg(format!("--period-time={APLAY_PERIOD_US}"));
            if let Some(dev) = device.filter(|d| !d.is_empty()) {
                cmd.arg("-D").arg(dev);
            }
            cmd.stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::inherit())
                .kill_on_drop(true);
            let mut child = cmd
                .spawn()
                .map_err(|e| format!("aplay spawn failed ({APLAY_BIN}): {e}"))?;
            let stdin = child
                .stdin
                .take()
                .ok_or_else(|| "aplay stdin unavailable".to_string())?;
            eprintln!(
                "[vban-receiver] started {APLAY_BIN} (device: {}, rate: {}Hz, buffer: {}ms, period: {}ms)",
                device.unwrap_or("default"),
                rate,
                buffer_us / 1000,
                APLAY_PERIOD_US / 1000,
            );
            self.device = device.map(str::to_owned);
            self.rate = rate;
            self.buffer_us = buffer_us;
            self.child = Some(child);
            self.stdin = Some(stdin);
        }
        Ok(self.stdin.as_mut().unwrap())
    }

    async fn write_pcm(
        &mut self,
        device: Option<&str>,
        rate: u32,
        buffer_us: u32,
        pcm_48k: &[u8],
    ) -> Result<(), String> {
        if pcm_48k.is_empty() {
            return Ok(());
        }
        let _ = self.ensure_started(device, rate, buffer_us).await?;
        let out = if rate == 96_000 {
            upsample_2x_stereo_s16le(pcm_48k, &mut self.prev_frame)
        } else {
            self.prev_frame = None;
            pcm_48k.to_vec()
        };
        let stdin = self.stdin.as_mut().unwrap();
        if let Err(err) = stdin.write_all(&out).await {
            self.stop().await;
            return Err(format!("aplay write failed: {err}"));
        }
        Ok(())
    }

    fn stop_sync(&mut self) {
        self.stdin = None;
        self.prev_frame = None;
        if let Some(mut child) = self.child.take() {
            let _ = child.start_kill();
        }
        self.device = None;
    }

    async fn stop(&mut self) {
        self.stdin = None;
        self.prev_frame = None;
        if let Some(mut child) = self.child.take() {
            // Let aplay close ALSA/dmix cleanly before resorting to SIGKILL.
            if tokio::time::timeout(Duration::from_millis(250), child.wait())
                .await
                .is_err()
            {
                let _ = child.kill().await;
            }
        }
        self.device = None;
    }
}

impl Drop for AlsaPlayer {
    fn drop(&mut self) {
        self.stop_sync();
    }
}

/// Decides what raw PCM16 bytes should be sent to local `aplay` from a `music.pcm` response.
/// - `active: true` and non-empty `pcm` -> decoded processed PCM from core (EQ / multiroom).
/// - `active: true` and empty `pcm` -> `None` (core plays via Bluetooth mixer).
/// - `active: false` / missing / null -> original `source` chunk.
fn select_output_pcm(resp: &Value, source: &[u8]) -> Option<Vec<u8>> {
    if resp["active"] == true {
        let b64 = resp["pcm"].as_str().unwrap_or("");
        if b64.is_empty() {
            None
        } else {
            BASE64.decode(b64).ok()
        }
    } else {
        Some(source.to_vec())
    }
}

/// Drops oldest stereo PCM16 frames when `pcm_buf` exceeds `max_bytes`
/// to prevent sticky latency/desync after stalls or underruns.
fn trim_stale_pcm(pcm_buf: &mut Vec<u8>, max_bytes: usize, keep_bytes: usize) -> usize {
    let max_aligned = max_bytes & !3;
    if max_aligned == 0 || pcm_buf.len() <= max_aligned {
        return 0;
    }
    let keep_aligned = (keep_bytes & !3).min(max_aligned);
    let drop_bytes = (pcm_buf.len() - keep_aligned) & !3;
    if drop_bytes > 0 {
        pcm_buf.drain(..drop_bytes);
    }
    drop_bytes
}

fn aplay_buffer_us(alsa_buffer_ms: u16) -> u32 {
    (alsa_buffer_ms as u32).clamp(20, 300) * 1000
}

/// 23_040 raw bytes * 4 / 3 = 30_720 Base64 chars (YaJarvis `music.pcm` limit).
const MAX_PCM_CHUNK_BYTES: usize = 23_040;
/// Preferred chunk size (~10 ms of 48 kHz stereo PCM16 LE = 1_920 bytes).
const PREFERRED_CHUNK_BYTES: usize = 1_920;
const BYTES_PER_MS_48K_STEREO: usize = (TARGET_SAMPLE_RATE as usize * 4) / 1000;

#[derive(Debug, Clone, Default)]
pub struct Stats {
    pub listening: bool,
    pub streaming: bool,
    pub bind_port: u16,
    pub packets_rx: u64,
    pub packets_dropped: u64,
    pub bytes_rx: u64,
    pub chunks_sent: u64,
    pub last_stream: String,
    pub last_sender: String,
    pub last_sample_rate: u32,
    pub last_channels: usize,
    pub last_error: String,
    pub last_frame_counter: Option<u32>,
}

impl Stats {
    pub fn reset_counters(&mut self) {
        self.packets_rx = 0;
        self.packets_dropped = 0;
        self.bytes_rx = 0;
        self.chunks_sent = 0;
        self.last_frame_counter = None;
    }
}

pub struct ReceiverState {
    pub config: Mutex<VbanConfig>,
    pub stats: Mutex<Stats>,
    reload_tx: watch::Sender<u64>,
    reload_rx: watch::Receiver<u64>,
}

impl ReceiverState {
    pub fn new(initial: VbanConfig) -> Arc<Self> {
        let (reload_tx, reload_rx) = watch::channel(0u64);
        Arc::new(Self {
            config: Mutex::new(initial),
            stats: Mutex::new(Stats::default()),
            reload_tx,
            reload_rx,
        })
    }

    pub fn trigger_reload(&self) {
        let next = self.reload_tx.borrow().wrapping_add(1);
        let _ = self.reload_tx.send(next);
    }

    pub fn snapshot_config(&self) -> VbanConfig {
        self.config.lock().unwrap().clone()
    }

    pub fn snapshot_stats(&self) -> Stats {
        self.stats.lock().unwrap().clone()
    }

    pub fn subscribe_reload(&self) -> watch::Receiver<u64> {
        self.reload_rx.clone()
    }
}

pub async fn run_loop(state: Arc<ReceiverState>, host: HostLink) {
    let mut reload_rx = state.subscribe_reload();

    loop {
        let cfg = state.snapshot_config();
        if !cfg.enabled {
            {
                let mut st = state.stats.lock().unwrap();
                st.listening = false;
                st.streaming = false;
                st.bind_port = cfg.listen_port;
                st.last_error.clear();
            }
            if reload_rx.changed().await.is_err() {
                break;
            }
            continue;
        }

        let bind_addr = format!("0.0.0.0:{}", cfg.listen_port);
        let socket = match UdpSocket::bind(&bind_addr).await {
            Ok(sock) => {
                let mut st = state.stats.lock().unwrap();
                st.listening = true;
                st.bind_port = cfg.listen_port;
                st.last_error.clear();
                eprintln!("[vban-receiver] listening on udp://{bind_addr}");
                sock
            }
            Err(err) => {
                let msg = format!("Ошибка bind {bind_addr}: {err}");
                eprintln!("[vban-receiver] {msg}");
                {
                    let mut st = state.stats.lock().unwrap();
                    st.listening = false;
                    st.streaming = false;
                    st.bind_port = cfg.listen_port;
                    st.last_error = msg;
                }
                tokio::select! {
                    res = reload_rx.changed() => {
                        if res.is_err() { break; }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(3)) => {}
                }
                continue;
            }
        };

        let mut buf = vec![0u8; 2048];
        let mut pcm_buf = Vec::<u8>::with_capacity(MAX_PCM_CHUNK_BYTES);
        let mut player = AlsaPlayer::new();
        let mut stream_active = false;
        let mut first_chunk = true;
        let mut last_packet_at: Option<Instant> = None;
        let mut tick = tokio::time::interval(Duration::from_millis(250));

        loop {
            tokio::select! {
                res = reload_rx.changed() => {
                    if res.is_err() {
                        if stream_active {
                            let _ = host.music_pcm("", false, false, 100).await;
                        }
                        player.stop().await;
                        return;
                    }
                    let next_cfg = state.snapshot_config();
                    if next_cfg.needs_socket_rebind(&cfg) {
                        if stream_active {
                            let _ = host.music_pcm("", false, false, 100).await;
                        }
                        player.stop().await;
                        let mut st = state.stats.lock().unwrap();
                        st.streaming = false;
                        break;
                    }
                }
                _ = tick.tick() => {
                    let cur_cfg = state.snapshot_config();
                    if stream_active {
                        if let Some(last) = last_packet_at {
                            if last.elapsed() >= Duration::from_secs(cur_cfg.idle_timeout_s as u64) {
                                eprintln!("[vban-receiver] idle timeout, releasing music.pcm stream");
                                if let Ok(resp) = host.music_pcm("", false, false, 100).await {
                                    if let Some(tail) = select_output_pcm(&resp, &[]) {
                                        let dev = resp["device"].as_str();
                                        let buf_us = aplay_buffer_us(cur_cfg.alsa_buffer_ms);
                                        let _ = player
                                            .write_pcm(dev, cur_cfg.output_rate, buf_us, &tail)
                                            .await;
                                    }
                                }
                                player.stop().await;
                                stream_active = false;
                                first_chunk = true;
                                pcm_buf.clear();
                                state.stats.lock().unwrap().streaming = false;
                            }
                        }
                    }
                }
                recv = socket.recv_from(&mut buf) => {
                    let (len, src) = match recv {
                        Ok(pair) => pair,
                        Err(err) => {
                            state.stats.lock().unwrap().last_error = format!("UDP recv: {err}");
                            continue;
                        }
                    };
                    let cur_cfg = state.snapshot_config();
                    if let Some(allowed) = cur_cfg.allowed_ip {
                        if src.ip() != allowed {
                            state.stats.lock().unwrap().packets_dropped += 1;
                            continue;
                        }
                    }
                    let Some(pkt) = parse_packet(&buf[..len]) else {
                        state.stats.lock().unwrap().packets_dropped += 1;
                        continue;
                    };
                    if !cur_cfg.stream_name.is_empty() && pkt.header.stream_name != cur_cfg.stream_name {
                        state.stats.lock().unwrap().packets_dropped += 1;
                        continue;
                    }

                    last_packet_at = Some(Instant::now());
                    {
                        let mut st = state.stats.lock().unwrap();
                        st.packets_rx += 1;
                        st.bytes_rx += len as u64;
                        if let Some(prev) = st.last_frame_counter {
                            let expected = prev.wrapping_add(1);
                            if pkt.header.frame_counter > expected {
                                st.packets_dropped += (pkt.header.frame_counter - expected) as u64;
                            }
                        }
                        st.last_frame_counter = Some(pkt.header.frame_counter);
                        st.last_stream = pkt.header.stream_name.clone();
                        st.last_sender = src.ip().to_string();
                        st.last_sample_rate = pkt.header.sample_rate;
                        st.last_channels = pkt.header.channels;
                        st.last_error.clear();
                    }

                    let pcm = decode_to_pcm16_stereo_48k(
                        &pkt,
                        cur_cfg.effective_gain_pct(),
                        cur_cfg.auto_resample,
                        cur_cfg.mono_to_stereo,
                    );
                    if pcm.is_empty() {
                        continue;
                    }
                    pcm_buf.extend_from_slice(&pcm);

                    let prebuffer_bytes = (cur_cfg.jitter_ms as usize)
                        .saturating_mul(BYTES_PER_MS_48K_STEREO)
                        .min(MAX_PCM_CHUNK_BYTES);
                    let max_buf_bytes = prebuffer_bytes
                        .max(PREFERRED_CHUNK_BYTES)
                        .saturating_mul(3)
                        .clamp(PREFERRED_CHUNK_BYTES * 2, MAX_PCM_CHUNK_BYTES);
                    let dropped = trim_stale_pcm(
                        &mut pcm_buf,
                        max_buf_bytes,
                        prebuffer_bytes.max(PREFERRED_CHUNK_BYTES),
                    );
                    if dropped > 0 {
                        state.stats.lock().unwrap().packets_dropped += 1;
                    }
                    let threshold = if !stream_active {
                        prebuffer_bytes.max(PREFERRED_CHUNK_BYTES)
                    } else {
                        PREFERRED_CHUNK_BYTES
                    };
                    let buf_us = aplay_buffer_us(cur_cfg.alsa_buffer_ms);

                    while pcm_buf.len() >= threshold || pcm_buf.len() >= MAX_PCM_CHUNK_BYTES {
                        let send_len = (pcm_buf.len().min(MAX_PCM_CHUNK_BYTES)) & !3;
                        if send_len == 0 {
                            break;
                        }
                        let chunk: Vec<u8> = pcm_buf.drain(..send_len).collect();
                        let encoded = BASE64.encode(&chunk);
                        let independent_volume = cur_cfg.volume_mode == VolumeMode::Vban;
                        match host.music_pcm(&encoded, first_chunk, independent_volume, 100).await {
                            Ok(resp) => {
                                if let Some(out_pcm) = select_output_pcm(&resp, &chunk) {
                                    let dev = resp["device"].as_str();
                                    if let Err(err) = player
                                        .write_pcm(dev, cur_cfg.output_rate, buf_us, &out_pcm)
                                        .await
                                    {
                                        let mut st = state.stats.lock().unwrap();
                                        st.last_error = err;
                                    }
                                }
                                stream_active = true;
                                first_chunk = false;
                                let mut st = state.stats.lock().unwrap();
                                st.streaming = true;
                                st.chunks_sent += 1;
                            }
                            Err(err) => {
                                player.stop().await;
                                let mut st = state.stats.lock().unwrap();
                                st.last_error = format!("music.pcm: {err}");
                                st.streaming = false;
                                stream_active = false;
                                first_chunk = true;
                                pcm_buf.clear();
                                break;
                            }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn select_output_pcm_handles_core_routing_modes() {
        let src = vec![1u8, 2, 3, 4];
        // active: false / null -> source PCM
        assert_eq!(select_output_pcm(&json!({"active": false}), &src), Some(src.clone()));
        assert_eq!(select_output_pcm(&Value::Null, &src), Some(src.clone()));
        // active: true + empty pcm -> Bluetooth mixer handles output
        assert_eq!(select_output_pcm(&json!({"active": true, "pcm": ""}), &src), None);
        // active: true + non-empty pcm -> play processed PCM from core
        let processed = vec![9u8, 8, 7, 6];
        let b64 = BASE64.encode(&processed);
        assert_eq!(
            select_output_pcm(&json!({"active": true, "pcm": b64}), &src),
            Some(processed)
        );
    }

    #[test]
    fn trim_stale_pcm_drops_oldest_aligned_frames() {
        let mut buf: Vec<u8> = (0u8..40).collect(); // 10 stereo S16 frames
        assert_eq!(trim_stale_pcm(&mut buf, 40, 16), 0);
        let dropped = trim_stale_pcm(&mut buf, 32, 16);
        assert_eq!(dropped, 24);
        assert_eq!(buf.len(), 16);
        assert_eq!(buf[0], 24);
        assert_eq!(buf.len() % 4, 0);
    }

    #[test]
    fn aplay_buffer_us_clamps_to_safe_bounds() {
        assert_eq!(aplay_buffer_us(5), 20_000);
        assert_eq!(aplay_buffer_us(40), 40_000);
        assert_eq!(aplay_buffer_us(60), 60_000);
        assert_eq!(aplay_buffer_us(120), 120_000);
        assert_eq!(aplay_buffer_us(500), 300_000);
    }
}
