# vban-receiver (YaJarvis Plugin)

Rust `api: 2` (`min_core: 0.11.3`) plugin that receives VBAN Audio UDP packets and plays them on a Yandex Station via `music.pcm` (PCM16 LE, stereo, 48 kHz).

## Structure

- `plugin.json` — manifest, web settings card (`settings`), dashboard widget (`widgets`).
- `icon.svg` — monochrome outline icon (`viewBox="0 0 24 24"`).
- `src/rpc.rs` — bidirectional JSON-over-stdio RPC (`u32 LE` length prefix, protocol `2`, up to 24 concurrent calls).
- `src/vban.rs` — VBAN 28-byte header parser, PCM decoding (`BYTE8`, `INT16`, `INT24`, `INT32`, `FLOAT32`), optional linear resample to 48 kHz, mono-to-stereo, gain scaling.
- `src/config.rs` — typed config mapped from web panel `settings`.
- `src/receiver.rs` — async UDP receiver, jitter prebuffer, `music.pcm` chunking (<= 23 040 bytes / 30 720 Base64 chars), idle timeout release.
- `src/main.rs` — plugin handlers (`configure`, `command`, `panel.widget.render`, `panel.widget.action`, `music`, `stop`).
- `scripts/package.ps1` — builds target binary, writes arch-matched `plugin.json`, creates `dist/jarvis-plugin-<arch>.zip`, updates `dist/SHA256SUMS`.

## Web Settings Card (`plugin.json` -> `settings`)

| Key | Type | Default | Section |
| --- | --- | --- | --- |
| `enabled` | `bool` | `true` | Приёмник |
| `listen_port` | `text` (`1024..65535`) | `"6980"` | Приёмник |
| `stream_name` | `text` (max 16 chars) | `"Stream1"` | Приёмник |
| `allowed_ip` | `text` | `""` | Приёмник |
| `volume_mode` | `select` (`station` / `vban`) | `"station"` | Аудио |
| `gain` | `range` (`0..150%`, step `5`) | `100` | Аудио |
| `jitter_ms` | `range` (`10..200 ms`, step `5`) | `40` | Аудио |
| `idle_timeout_s` | `number` (`1..30 s`) | `3` | Аудио |
| `auto_resample` | `bool` | `true` | Совместимость |
| `mono_to_stereo` | `bool` | `true` | Совместимость |

## Voice Commands

- `включи vban` / `выключи vban` / `статус vban`

## Build & Test

```powershell
cargo test
.\scripts\package.ps1 -Arch arm64
```

For `armv7`, install `armv7-unknown-linux-musleabihf` + matching cross-linker, then run:

```powershell
.\scripts\package.ps1 -Arch armv7
```

## Failure Points

- `UDP bind error`: another process uses port `6980` -> change `listen_port` in the web settings card.
- `No audio`: verify sender targets station IP, matching `stream_name`, subprotocol Audio (`0x00`), codec PCM (`0x00`).
- `music.pcm` rejected: ensure station runs YaJarvis `>= 0.11.3`.
