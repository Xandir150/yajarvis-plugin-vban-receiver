//! Ultra-low-latency async UDP VBAN receiver with decoupled audio output thread.
//!
//! Pipeline:
//!   UDP socket (SO_RCVBUF=32KB, 4128B recv buf, batch try_recv)
//!     -> direct local ALSA path (bypassing 100 RPC/s Base64/JSON when no core EQ/BT/multiroom):
//!        - `volume_mode == Vban`: writes 4ch 96 kHz directly to `mixer` (`dmix`), bypassing `softvol`
//!          (true per-stream 100% volume; Jarvis TTS stays at normal station volume!).
//!        - `volume_mode == Station`: writes 2ch 96/48 kHz to `default` (`speakers` `softvol`).
//!     -> core `music.pcm` path (used automatically if core reports `active: true` for EQ/multiroom/BT,
//!        or if `mixer` is unavailable in `Vban` mode and `music.volume` lease is needed).

use crate::{
    alsa_out::{aplay_buffer_us, AlsaSink, OutputSpec},
    config::{VbanConfig, VolumeMode},
    rpc::HostLink,
    vban::{
        decode_to_pcm16_stereo, decode_to_pcm16_stereo_48k, parse_packet, upsample_2x_stereo_s16le,
        TARGET_SAMPLE_RATE,
    },
};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};
use serde_json::Value;
use std::{
    collections::VecDeque,
    sync::{Arc, Condvar, Mutex},
    time::{Duration, Instant},
};
use tokio::{net::UdpSocket, sync::watch};

/// Caps kernel UDP receive buffer to prevent hundreds of ms of stale audio queuing up after stalls.
const UDP_RECV_BUF_BYTES: usize = 32 * 1024;
/// Enough for max VBAN audio packet (28 B header + 256 samples * 4 ch * 4 B = 4124 B).
const UDP_PACKET_BUF_BYTES: usize = 4128;
const MAX_DRAIN_PACKETS: usize = 512;
/// 23_040 raw bytes * 4 / 3 = 30_720 Base64 chars (YaJarvis `music.pcm` limit).
const MAX_PCM_CHUNK_BYTES: usize = 23_040;
/// Bounded queue between UDP ingress and dedicated ALSA writer thread.
const AUDIO_QUEUE_MAX_CHUNKS: usize = 12;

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
    stop_stream_tx: watch::Sender<u64>,
    stop_stream_rx: watch::Receiver<u64>,
}

impl ReceiverState {
    pub fn new(initial: VbanConfig) -> Arc<Self> {
        let (reload_tx, reload_rx) = watch::channel(0u64);
        let (stop_stream_tx, stop_stream_rx) = watch::channel(0u64);
        Arc::new(Self {
            config: Mutex::new(initial),
            stats: Mutex::new(Stats::default()),
            reload_tx,
            reload_rx,
            stop_stream_tx,
            stop_stream_rx,
        })
    }

    pub fn trigger_reload(&self) {
        let next = self.reload_tx.borrow().wrapping_add(1);
        let _ = self.reload_tx.send(next);
    }

    pub fn trigger_stop_stream(&self) {
        let next = self.stop_stream_tx.borrow().wrapping_add(1);
        let _ = self.stop_stream_tx.send(next);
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

    pub fn subscribe_stop_stream(&self) -> watch::Receiver<u64> {
        self.stop_stream_rx.clone()
    }
}

enum AudioCmd {
    Write { spec: OutputSpec, stereo_pcm: Vec<u8> },
    Close,
    Shutdown,
}

struct AudioQueue {
    inner: Mutex<VecDeque<AudioCmd>>,
    cv: Condvar,
}

impl AudioQueue {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(VecDeque::with_capacity(AUDIO_QUEUE_MAX_CHUNKS + 2)),
            cv: Condvar::new(),
        })
    }

    fn push_write(&self, spec: OutputSpec, stereo_pcm: Vec<u8>) -> bool {
        let mut q = self.inner.lock().unwrap();
        let mut dropped = false;
        while q.len() >= AUDIO_QUEUE_MAX_CHUNKS {
            if matches!(q.front(), Some(AudioCmd::Write { .. })) {
                q.pop_front();
                dropped = true;
            } else {
                break;
            }
        }
        q.push_back(AudioCmd::Write { spec, stereo_pcm });
        self.cv.notify_one();
        dropped
    }

    fn push_close(&self) {
        let mut q = self.inner.lock().unwrap();
        q.clear();
        q.push_back(AudioCmd::Close);
        self.cv.notify_one();
    }

    fn push_shutdown(&self) {
        let mut q = self.inner.lock().unwrap();
        q.clear();
        q.push_back(AudioCmd::Shutdown);
        self.cv.notify_one();
    }

    fn pop(&self) -> AudioCmd {
        let mut q = self.inner.lock().unwrap();
        loop {
            if let Some(cmd) = q.pop_front() {
                return cmd;
            }
            q = self.cv.wait(q).unwrap();
        }
    }
}

fn spawn_audio_thread(queue: Arc<AudioQueue>, state: Arc<ReceiverState>) -> std::thread::JoinHandle<()> {
    std::thread::Builder::new()
        .name("vban-alsa".to_string())
        .spawn(move || {
            let mut sink = AlsaSink::new();
            loop {
                match queue.pop() {
                    AudioCmd::Write { spec, stereo_pcm } => {
                        if let Err(err) = sink.write_stereo(&spec, &stereo_pcm) {
                            state.stats.lock().unwrap().last_error = err;
                        }
                    }
                    AudioCmd::Close => {
                        sink.close();
                    }
                    AudioCmd::Shutdown => {
                        sink.close();
                        break;
                    }
                }
            }
        })
        .expect("spawn vban-alsa thread")
}

fn bind_low_latency_udp(port: u16) -> std::io::Result<UdpSocket> {
    let addr: std::net::SocketAddr = ([0, 0, 0, 0], port).into();
    let sock = socket2::Socket::new(
        socket2::Domain::IPV4,
        socket2::Type::DGRAM,
        Some(socket2::Protocol::UDP),
    )?;
    sock.set_reuse_address(true)?;
    sock.set_nonblocking(true)?;
    let _ = sock.set_recv_buffer_size(UDP_RECV_BUF_BYTES);
    sock.bind(&addr.into())?;
    UdpSocket::from_std(sock.into())
}

fn drain_stale_udp(socket: &UdpSocket, buf: &mut [u8]) -> usize {
    let mut drained = 0usize;
    while drained < MAX_DRAIN_PACKETS {
        match socket.try_recv(buf) {
            Ok(_) => drained += 1,
            Err(_) => break,
        }
    }
    drained
}

/// Decides what raw PCM16 bytes should be sent to local ALSA from a `music.pcm` response.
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

/// Drops oldest stereo PCM16 frames when `pcm_buf` exceeds `max_bytes`.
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RouteMode {
    /// Not probed yet for this stream; probe `music.pcm` once on first packet.
    Unknown,
    /// Core has no active multiroom/EQ/BT -> write directly to local ALSA with 0 RPC overhead.
    DirectLocal,
    /// Core has active multiroom/EQ/BT -> route every chunk through `music.pcm` (48 kHz).
    CoreRouted,
}

fn build_local_spec(cfg: &VbanConfig, core_device: Option<&str>) -> OutputSpec {
    let buffer_us = aplay_buffer_us(cfg.alsa_buffer_ms);
    if let Some(dev) = core_device.filter(|d| !d.is_empty()) {
        return OutputSpec {
            device: dev.to_string(),
            rate: cfg.output_rate,
            channels: 2,
            buffer_us,
        };
    }
    match cfg.volume_mode {
        // Direct `mixer` (`dmix` 4ch 96 kHz) bypasses `softvol` Master -> true 100% independent volume!
        VolumeMode::Vban if cfg.output_rate == 96_000 => OutputSpec {
            device: "mixer".to_string(),
            rate: 96_000,
            channels: 4,
            buffer_us,
        },
        _ => OutputSpec {
            device: "default".to_string(),
            rate: cfg.output_rate,
            channels: 2,
            buffer_us,
        },
    }
}

pub async fn run_loop(state: Arc<ReceiverState>, host: HostLink) {
    let mut reload_rx = state.subscribe_reload();
    let mut stop_rx = state.subscribe_stop_stream();
    let audio_q = AudioQueue::new();
    let _audio_thread = spawn_audio_thread(audio_q.clone(), state.clone());

    loop {
        let cfg = state.snapshot_config();
        if !cfg.enabled {
            audio_q.push_close();
            {
                let mut st = state.stats.lock().unwrap();
                st.listening = false;
                st.streaming = false;
                st.bind_port = cfg.listen_port;
                st.last_error.clear();
            }
            if reload_rx.changed().await.is_err() {
                audio_q.push_shutdown();
                return;
            }
            continue;
        }

        let bind_addr = format!("0.0.0.0:{}", cfg.listen_port);
        let socket = match bind_low_latency_udp(cfg.listen_port) {
            Ok(sock) => {
                let mut st = state.stats.lock().unwrap();
                st.listening = true;
                st.bind_port = cfg.listen_port;
                st.last_error.clear();
                eprintln!(
                    "[vban-receiver] listening on udp://{bind_addr} (SO_RCVBUF={UDP_RECV_BUF_BYTES})"
                );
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
                        if res.is_err() {
                            audio_q.push_shutdown();
                            return;
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_secs(3)) => {}
                }
                continue;
            }
        };

        let mut buf = vec![0u8; UDP_PACKET_BUF_BYTES];
        let _ = drain_stale_udp(&socket, &mut buf);
        let mut pcm_buf = Vec::<u8>::with_capacity(MAX_PCM_CHUNK_BYTES);
        let mut up_prev_frame: Option<[i16; 2]> = None;
        let mut stream_active = false;
        let mut first_chunk = true;
        let mut route_mode = RouteMode::Unknown;
        let mut core_device: Option<String> = None;
        let mut last_packet_at: Option<Instant> = None;
        let mut tick = tokio::time::interval(Duration::from_millis(250));

        loop {
            tokio::select! {
                res = reload_rx.changed() => {
                    if res.is_err() {
                        if stream_active && route_mode == RouteMode::CoreRouted {
                            let _ = host.music_pcm("", false, false, 100).await;
                        }
                        audio_q.push_shutdown();
                        return;
                    }
                    let next_cfg = state.snapshot_config();
                    if next_cfg.needs_socket_rebind(&cfg) {
                        if stream_active && route_mode == RouteMode::CoreRouted {
                            let _ = host.music_pcm("", false, false, 100).await;
                        }
                        audio_q.push_close();
                        state.stats.lock().unwrap().streaming = false;
                        break;
                    }
                }
                res = stop_rx.changed() => {
                    if res.is_err() {
                        audio_q.push_shutdown();
                        return;
                    }
                    if stream_active {
                        if route_mode == RouteMode::CoreRouted {
                            let _ = host.music_pcm("", false, false, 100).await;
                        }
                        audio_q.push_close();
                        let _ = drain_stale_udp(&socket, &mut buf);
                        stream_active = false;
                        first_chunk = true;
                        route_mode = RouteMode::Unknown;
                        up_prev_frame = None;
                        pcm_buf.clear();
                        state.stats.lock().unwrap().streaming = false;
                    }
                }
                _ = tick.tick() => {
                    let cur_cfg = state.snapshot_config();
                    if stream_active {
                        if let Some(last) = last_packet_at {
                            if last.elapsed() >= Duration::from_secs(cur_cfg.idle_timeout_s as u64) {
                                eprintln!("[vban-receiver] idle timeout, releasing stream");
                                if route_mode == RouteMode::CoreRouted {
                                    let _ = host.music_pcm("", false, false, 100).await;
                                }
                                audio_q.push_close();
                                let drained = drain_stale_udp(&socket, &mut buf);
                                if drained > 0 {
                                    eprintln!("[vban-receiver] drained {drained} stale UDP packets after idle");
                                }
                                stream_active = false;
                                first_chunk = true;
                                route_mode = RouteMode::Unknown;
                                core_device = None;
                                up_prev_frame = None;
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
                            let diff = pkt.header.frame_counter.wrapping_sub(prev);
                            if diff > 1 && diff < 10_000 {
                                st.packets_dropped += (diff - 1) as u64;
                            }
                        }
                        st.last_frame_counter = Some(pkt.header.frame_counter);
                        st.last_stream = pkt.header.stream_name.clone();
                        st.last_sender = src.ip().to_string();
                        st.last_sample_rate = pkt.header.sample_rate;
                        st.last_channels = pkt.header.channels;
                        st.last_error.clear();
                    }

                    // Probe core routing once at stream start (not 100 times/sec!).
                    if route_mode == RouteMode::Unknown {
                        let pcm_48k = decode_to_pcm16_stereo_48k(
                            &pkt,
                            cur_cfg.effective_gain_pct(),
                            cur_cfg.auto_resample,
                            cur_cfg.mono_to_stereo,
                        );
                        if pcm_48k.is_empty() {
                            continue;
                        }
                        let b64 = BASE64.encode(&pcm_48k);
                        // Do not request global volume_override when we can use direct `mixer` (4ch 96 kHz).
                        let want_core_vol = cur_cfg.volume_mode == VolumeMode::Vban
                            && cur_cfg.output_rate != 96_000;
                        match host.music_pcm(&b64, true, want_core_vol, 100).await {
                            Ok(resp) => {
                                core_device = resp["device"].as_str().map(str::to_owned);
                                if resp["active"] == true {
                                    route_mode = RouteMode::CoreRouted;
                                    eprintln!("[vban-receiver] route: CoreRouted (EQ/multiroom/BT active)");
                                    if let Some(out_48k) = select_output_pcm(&resp, &pcm_48k) {
                                        let out = if cur_cfg.output_rate == 96_000 {
                                            upsample_2x_stereo_s16le(&out_48k, &mut up_prev_frame)
                                        } else {
                                            out_48k
                                        };
                                        let spec = build_local_spec(&cur_cfg, core_device.as_deref());
                                        audio_q.push_write(spec, out);
                                    }
                                    stream_active = true;
                                    first_chunk = false;
                                    let mut st = state.stats.lock().unwrap();
                                    st.streaming = true;
                                    st.chunks_sent += 1;
                                    continue;
                                } else {
                                    route_mode = RouteMode::DirectLocal;
                                    eprintln!(
                                        "[vban-receiver] route: DirectLocal (bypassing per-chunk music.pcm RPC)"
                                    );
                                }
                            }
                            Err(err) => {
                                route_mode = RouteMode::DirectLocal;
                                eprintln!("[vban-receiver] music.pcm probe failed ({err}), using DirectLocal");
                            }
                        }
                    }

                    if route_mode == RouteMode::DirectLocal {
                        // Direct zero-RPC path: decode natively to `output_rate` (no 96k->48k->96k double resample!).
                        let target_rate = if cur_cfg.auto_resample {
                            cur_cfg.output_rate
                        } else {
                            pkt.header.sample_rate
                        };
                        let pcm = if cur_cfg.auto_resample
                            && pkt.header.sample_rate == TARGET_SAMPLE_RATE
                            && cur_cfg.output_rate == 96_000
                        {
                            let p48 = decode_to_pcm16_stereo_48k(
                                &pkt,
                                cur_cfg.effective_gain_pct(),
                                false,
                                cur_cfg.mono_to_stereo,
                            );
                            upsample_2x_stereo_s16le(&p48, &mut up_prev_frame)
                        } else {
                            up_prev_frame = None;
                            decode_to_pcm16_stereo(
                                &pkt,
                                target_rate,
                                cur_cfg.effective_gain_pct(),
                                cur_cfg.auto_resample,
                                cur_cfg.mono_to_stereo,
                            )
                        };
                        if pcm.is_empty() {
                            continue;
                        }
                        let bytes_per_ms = (target_rate as usize * 4) / 1000;
                        let prebuffer_bytes = (cur_cfg.jitter_ms as usize)
                            .saturating_mul(bytes_per_ms)
                            .min(MAX_PCM_CHUNK_BYTES * 2);

                        if !stream_active && prebuffer_bytes > pcm.len() {
                            pcm_buf.extend_from_slice(&pcm);
                            if pcm_buf.len() < prebuffer_bytes {
                                continue;
                            }
                            let chunk = std::mem::take(&mut pcm_buf);
                            let mut spec = build_local_spec(&cur_cfg, core_device.as_deref());
                            spec.rate = target_rate;
                            if audio_q.push_write(spec, chunk) {
                                state.stats.lock().unwrap().packets_dropped += 1;
                            }
                            stream_active = true;
                        } else {
                            let mut spec = build_local_spec(&cur_cfg, core_device.as_deref());
                            spec.rate = target_rate;
                            if audio_q.push_write(spec, pcm) {
                                state.stats.lock().unwrap().packets_dropped += 1;
                            }
                            stream_active = true;
                        }
                        let mut st = state.stats.lock().unwrap();
                        st.streaming = true;
                        st.chunks_sent += 1;
                    } else {
                        // CoreRouted path (multiroom / EQ / BT active): send 48 kHz chunks via music.pcm.
                        let pcm_48k = decode_to_pcm16_stereo_48k(
                            &pkt,
                            cur_cfg.effective_gain_pct(),
                            cur_cfg.auto_resample,
                            cur_cfg.mono_to_stereo,
                        );
                        if pcm_48k.is_empty() {
                            continue;
                        }
                        pcm_buf.extend_from_slice(&pcm_48k);
                        let max_buf = (MAX_PCM_CHUNK_BYTES).min(11_520);
                        let dropped = trim_stale_pcm(&mut pcm_buf, max_buf, 3_840);
                        if dropped > 0 {
                            state.stats.lock().unwrap().packets_dropped += 1;
                        }
                        let send_len = (pcm_buf.len().min(MAX_PCM_CHUNK_BYTES)) & !3;
                        if send_len == 0 {
                            continue;
                        }
                        let chunk: Vec<u8> = pcm_buf.drain(..send_len).collect();
                        let encoded = BASE64.encode(&chunk);
                        let independent_volume = cur_cfg.volume_mode == VolumeMode::Vban;
                        match host
                            .music_pcm(&encoded, first_chunk, independent_volume, 100)
                            .await
                        {
                            Ok(resp) => {
                                core_device = resp["device"].as_str().map(str::to_owned);
                                if let Some(out_48k) = select_output_pcm(&resp, &chunk) {
                                    let out = if cur_cfg.output_rate == 96_000 {
                                        upsample_2x_stereo_s16le(&out_48k, &mut up_prev_frame)
                                    } else {
                                        out_48k
                                    };
                                    let spec = build_local_spec(&cur_cfg, core_device.as_deref());
                                    if audio_q.push_write(spec, out) {
                                        state.stats.lock().unwrap().packets_dropped += 1;
                                    }
                                }
                                stream_active = true;
                                first_chunk = false;
                                let mut st = state.stats.lock().unwrap();
                                st.streaming = true;
                                st.chunks_sent += 1;
                            }
                            Err(err) => {
                                audio_q.push_close();
                                let mut st = state.stats.lock().unwrap();
                                st.last_error = format!("music.pcm: {err}");
                                st.streaming = false;
                                stream_active = false;
                                first_chunk = true;
                                route_mode = RouteMode::Unknown;
                                pcm_buf.clear();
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
        assert_eq!(select_output_pcm(&json!({"active": false}), &src), Some(src.clone()));
        assert_eq!(select_output_pcm(&Value::Null, &src), Some(src.clone()));
        assert_eq!(select_output_pcm(&json!({"active": true, "pcm": ""}), &src), None);
        let processed = vec![9u8, 8, 7, 6];
        let b64 = BASE64.encode(&processed);
        assert_eq!(
            select_output_pcm(&json!({"active": true, "pcm": b64}), &src),
            Some(processed)
        );
    }

    #[test]
    fn trim_stale_pcm_drops_oldest_aligned_frames() {
        let mut buf: Vec<u8> = (0u8..40).collect();
        assert_eq!(trim_stale_pcm(&mut buf, 40, 16), 0);
        let dropped = trim_stale_pcm(&mut buf, 32, 16);
        assert_eq!(dropped, 24);
        assert_eq!(buf.len(), 16);
        assert_eq!(buf[0], 24);
        assert_eq!(buf.len() % 4, 0);
    }

    #[test]
    fn build_local_spec_uses_direct_mixer_for_vban_96k() {
        let mut cfg = VbanConfig::default();
        cfg.volume_mode = VolumeMode::Vban;
        cfg.output_rate = 96_000;
        let spec = build_local_spec(&cfg, None);
        assert_eq!(spec.device, "mixer");
        assert_eq!(spec.channels, 4);
        assert_eq!(spec.rate, 96_000);

        cfg.volume_mode = VolumeMode::Station;
        let spec_st = build_local_spec(&cfg, None);
        assert_eq!(spec_st.device, "default");
        assert_eq!(spec_st.channels, 2);
    }

    #[tokio::test]
    async fn bind_low_latency_udp_and_drain_stale_packets() {
        let rx = bind_low_latency_udp(0).expect("bind rx");
        let port = rx.local_addr().unwrap().port();
        let addr: std::net::SocketAddr = ([127, 0, 0, 1], port).into();
        let tx = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        for i in 0..5u8 {
            tx.send_to(&[i; 32], addr).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut buf = [0u8; 64];
        let drained = drain_stale_udp(&rx, &mut buf);
        assert_eq!(drained, 5);
        assert_eq!(drain_stale_udp(&rx, &mut buf), 0);
    }
}
