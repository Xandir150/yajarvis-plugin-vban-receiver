//! VBAN protocol parser and PCM16 LE 48 kHz stereo converter.

pub const VBAN_HEADER_SIZE: usize = 28;
pub const VBAN_MAGIC: &[u8; 4] = b"VBAN";
pub const VBAN_PROTOCOL_AUDIO: u8 = 0x00;
pub const TARGET_SAMPLE_RATE: u32 = 48_000;

/// Standard VBAN sample rate table (bits 0..=4 of the SR byte).
pub const VBAN_SR_TABLE: [u32; 21] = [
    6_000, 12_000, 24_000, 48_000, 96_000, 192_000, 384_000,
    8_000, 16_000, 32_000, 64_000, 128_000, 256_000, 512_000,
    11_025, 22_050, 44_100, 88_200, 176_400, 352_800, 705_600,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SampleFormat {
    Byte8,
    Int16,
    Int24,
    Int32,
    Float32,
}

impl SampleFormat {
    pub fn from_code(byte: u8) -> Option<Self> {
        match byte & 0x07 {
            0x00 => Some(Self::Byte8),
            0x01 => Some(Self::Int16),
            0x02 => Some(Self::Int24),
            0x03 => Some(Self::Int32),
            0x04 => Some(Self::Float32),
            _ => None,
        }
    }

    pub fn bytes_per_sample(self) -> usize {
        match self {
            Self::Byte8 => 1,
            Self::Int16 => 2,
            Self::Int24 => 3,
            Self::Int32 | Self::Float32 => 4,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VbanHeader {
    pub sample_rate: u32,
    pub samples_per_frame: usize,
    pub channels: usize,
    pub format: SampleFormat,
    pub stream_name: String,
    pub frame_counter: u32,
}

#[derive(Debug, PartialEq, Eq)]
pub struct VbanPacket<'a> {
    pub header: VbanHeader,
    pub payload: &'a [u8],
}

pub fn parse_packet(buf: &[u8]) -> Option<VbanPacket<'_>> {
    if buf.len() < VBAN_HEADER_SIZE || &buf[0..4] != VBAN_MAGIC {
        return None;
    }
    let sr_byte = buf[4];
    let subprotocol = sr_byte & 0xE0;
    if subprotocol != VBAN_PROTOCOL_AUDIO {
        return None;
    }
    let sr_idx = (sr_byte & 0x1F) as usize;
    let sample_rate = *VBAN_SR_TABLE.get(sr_idx)?;
    let samples_per_frame = (buf[5] as usize) + 1;
    let channels = (buf[6] as usize) + 1;
    let data_format = buf[7];
    // Bit 4..7 = codec; 0x00 = PCM
    if (data_format & 0xF0) != 0x00 {
        return None;
    }
    let format = SampleFormat::from_code(data_format)?;
    let expected_payload = samples_per_frame
        .checked_mul(channels)?
        .checked_mul(format.bytes_per_sample())?;
    let payload = buf.get(VBAN_HEADER_SIZE..VBAN_HEADER_SIZE + expected_payload)?;

    let raw_name = &buf[8..24];
    let end = raw_name.iter().position(|&b| b == 0).unwrap_or(raw_name.len());
    let stream_name = String::from_utf8_lossy(&raw_name[..end]).trim().to_string();
    let frame_counter = u32::from_le_bytes([buf[24], buf[25], buf[26], buf[27]]);

    Some(VbanPacket {
        header: VbanHeader {
            sample_rate,
            samples_per_frame,
            channels,
            format,
            stream_name,
            frame_counter,
        },
        payload,
    })
}

/// Decodes a VBAN audio packet to stereo PCM16 LE at `target_rate` (4 bytes per output frame).
/// Output byte length is always a multiple of 4.
/// When `target_rate == hdr.sample_rate`, performs zero resampling (native passthrough).
pub fn decode_to_pcm16_stereo(
    pkt: &VbanPacket<'_>,
    target_rate: u32,
    gain_pct: u16,
    auto_resample: bool,
    mono_to_stereo: bool,
) -> Vec<u8> {
    let hdr = &pkt.header;
    let bps = hdr.format.bytes_per_sample();
    let ch = hdr.channels;
    let frames_in = hdr.samples_per_frame;
    let gain = (gain_pct as f32) / 100.0;

    // Step 1: decode to interleaved stereo f32 in [-1.0, 1.0].
    let mut stereo_in = Vec::with_capacity(frames_in * 2);
    for i in 0..frames_in {
        let frame_base = i * ch * bps;
        let l = read_sample_f32(&pkt.payload[frame_base..frame_base + bps], hdr.format);
        let r = if ch >= 2 {
            read_sample_f32(
                &pkt.payload[frame_base + bps..frame_base + 2 * bps],
                hdr.format,
            )
        } else if mono_to_stereo {
            l
        } else {
            0.0
        };
        stereo_in.push(l);
        stereo_in.push(r);
    }

    // Step 2: optional linear resample to target_rate.
    let resampled = if auto_resample && hdr.sample_rate != target_rate && frames_in > 0 {
        let out_frames = ((frames_in as u64) * (target_rate as u64)
            + (hdr.sample_rate as u64 / 2))
            / (hdr.sample_rate as u64);
        let out_frames = out_frames.max(1) as usize;
        let ratio = (hdr.sample_rate as f64) / (target_rate as f64);
        let mut out = Vec::with_capacity(out_frames * 2);
        for n in 0..out_frames {
            let pos = (n as f64) * ratio;
            let idx = pos.floor() as usize;
            let frac = (pos - (idx as f64)) as f32;
            let i0 = idx.min(frames_in - 1);
            let i1 = (idx + 1).min(frames_in - 1);
            let l = stereo_in[i0 * 2] * (1.0 - frac) + stereo_in[i1 * 2] * frac;
            let r = stereo_in[i0 * 2 + 1] * (1.0 - frac) + stereo_in[i1 * 2 + 1] * frac;
            out.push(l);
            out.push(r);
        }
        out
    } else {
        stereo_in
    };

    // Step 3: apply gain and pack as PCM16 LE.
    let mut pcm = Vec::with_capacity(resampled.len() * 2);
    for sample in resampled {
        let scaled = (sample * gain).clamp(-1.0, 1.0);
        let i16_val = (scaled * 32767.0).round() as i16;
        pcm.extend_from_slice(&i16_val.to_le_bytes());
    }
    pcm
}

/// Decodes a VBAN audio packet to stereo PCM16 LE at 48 kHz (used for `music.pcm` core routing).
pub fn decode_to_pcm16_stereo_48k(
    pkt: &VbanPacket<'_>,
    gain_pct: u16,
    auto_resample: bool,
    mono_to_stereo: bool,
) -> Vec<u8> {
    decode_to_pcm16_stereo(pkt, TARGET_SAMPLE_RATE, gain_pct, auto_resample, mono_to_stereo)
}

/// Seamless 2x linear upsampler from stereo PCM16 LE 48 kHz to 96 kHz.
/// Avoids ALSA `speexrate_medium` buffering/group delay when Station dmix runs at 96 kHz.
pub fn upsample_2x_stereo_s16le(pcm_48k: &[u8], prev_frame: &mut Option<[i16; 2]>) -> Vec<u8> {
    let frames = pcm_48k.len() / 4;
    if frames == 0 {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(frames * 8);
    for i in 0..frames {
        let base = i * 4;
        let l = i16::from_le_bytes([pcm_48k[base], pcm_48k[base + 1]]);
        let r = i16::from_le_bytes([pcm_48k[base + 2], pcm_48k[base + 3]]);
        let [pl, pr] = prev_frame.unwrap_or([l, r]);
        let ml = ((pl as i32 + l as i32) / 2) as i16;
        let mr = ((pr as i32 + r as i32) / 2) as i16;
        out.extend_from_slice(&ml.to_le_bytes());
        out.extend_from_slice(&mr.to_le_bytes());
        out.extend_from_slice(&l.to_le_bytes());
        out.extend_from_slice(&r.to_le_bytes());
        *prev_frame = Some([l, r]);
    }
    out
}

fn read_sample_f32(bytes: &[u8], format: SampleFormat) -> f32 {
    match format {
        SampleFormat::Byte8 => ((bytes[0] as i32) - 128) as f32 / 128.0,
        SampleFormat::Int16 => i16::from_le_bytes([bytes[0], bytes[1]]) as f32 / 32768.0,
        SampleFormat::Int24 => {
            let raw = (bytes[0] as i32) | ((bytes[1] as i32) << 8) | ((bytes[2] as i32) << 16);
            let signed = if (raw & 0x0080_0000) != 0 {
                raw | !0x00FF_FFFF
            } else {
                raw
            };
            signed as f32 / 8_388_608.0
        }
        SampleFormat::Int32 => {
            i32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as f32 / 2_147_483_648.0
        }
        SampleFormat::Float32 => f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build_packet(sr_idx: u8, nbs: usize, ch: u8, fmt: u8, name: &str, counter: u32, payload: &[u8]) -> Vec<u8> {
        let mut buf = Vec::with_capacity(VBAN_HEADER_SIZE + payload.len());
        buf.extend_from_slice(VBAN_MAGIC);
        buf.push(sr_idx);
        buf.push((nbs.clamp(1, 256) - 1) as u8);
        buf.push(ch.saturating_sub(1));
        buf.push(fmt);
        let mut name_buf = [0u8; 16];
        let nb = name.as_bytes();
        let copy_len = nb.len().min(16);
        name_buf[..copy_len].copy_from_slice(&nb[..copy_len]);
        buf.extend_from_slice(&name_buf);
        buf.extend_from_slice(&counter.to_le_bytes());
        buf.extend_from_slice(payload);
        buf
    }

    #[test]
    fn parses_valid_48k_stereo_int16() {
        let payload: Vec<u8> = [1000i16, -1000i16, 2000i16, -2000i16]
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();
        // sr_idx 3 = 48000 Hz, 2 frames, 2 channels, fmt 1 = INT16
        let raw = build_packet(3, 2, 2, 1, "Stream1", 42, &payload);
        let pkt = parse_packet(&raw).expect("valid packet");
        assert_eq!(pkt.header.sample_rate, 48_000);
        assert_eq!(pkt.header.samples_per_frame, 2);
        assert_eq!(pkt.header.channels, 2);
        assert_eq!(pkt.header.format, SampleFormat::Int16);
        assert_eq!(pkt.header.stream_name, "Stream1");
        assert_eq!(pkt.header.frame_counter, 42);

        let pcm = decode_to_pcm16_stereo_48k(&pkt, 100, true, true);
        assert_eq!(pcm.len(), 8);
        assert_eq!(pcm.len() % 4, 0);
    }

    #[test]
    fn rejects_non_audio_or_bad_magic() {
        let mut raw = build_packet(3, 1, 1, 1, "S1", 0, &[0, 0]);
        raw[4] |= 0x20; // serial subprotocol
        assert!(parse_packet(&raw).is_none());
        let mut bad_magic = build_packet(3, 1, 1, 1, "S1", 0, &[0, 0]);
        bad_magic[0] = b'X';
        assert!(parse_packet(&bad_magic).is_none());
    }

    #[test]
    fn resamples_44100_mono_to_48000_stereo() {
        let frames = 256usize;
        let payload: Vec<u8> = (0..frames)
            .flat_map(|i| ((i as i16) * 20).to_le_bytes())
            .collect();
        // sr_idx 16 = 44100 Hz
        let raw = build_packet(16, frames, 1, 1, "Mic", 1, &payload);
        let pkt = parse_packet(&raw).expect("valid 44.1k mono packet");
        let pcm = decode_to_pcm16_stereo_48k(&pkt, 100, true, true);
        assert_eq!(pcm.len() % 4, 0);
        // 256 * 48000 / 44100 ≈ 279 stereo frames -> ~1116 bytes
        let out_frames = pcm.len() / 4;
        assert!((275..=285).contains(&out_frames));
        // L == R for mono_to_stereo
        let l = i16::from_le_bytes([pcm[40], pcm[41]]);
        let r = i16::from_le_bytes([pcm[42], pcm[43]]);
        assert_eq!(l, r);
    }

    #[test]
    fn upsample_2x_stereo_s16le_is_seamless_across_chunks() {
        let chunk1: Vec<u8> = [0i16, 100, 100, 200]
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();
        let chunk2: Vec<u8> = [200i16, 300]
            .iter()
            .flat_map(|s| s.to_le_bytes())
            .collect();
        let mut prev = None;
        let out1 = upsample_2x_stereo_s16le(&chunk1, &mut prev);
        let out2 = upsample_2x_stereo_s16le(&chunk2, &mut prev);
        let samples = |buf: &[u8]| -> Vec<i16> {
            buf.chunks_exact(2)
                .map(|c| i16::from_le_bytes([c[0], c[1]]))
                .collect()
        };
        assert_eq!(samples(&out1), vec![0, 100, 0, 100, 50, 150, 100, 200]);
        assert_eq!(samples(&out2), vec![150, 250, 200, 300]);
    }
}
