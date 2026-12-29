//! YaJarvis VBAN Receiver plugin (protocol v2).

mod alsa_out;
mod config;
mod receiver;
mod rpc;
mod vban;

use config::{VbanConfig, VolumeMode};
use receiver::ReceiverState;
use rpc::{HostLink, Init, Plugin, Response};
use serde_json::{json, Map, Value};
use std::sync::Arc;

struct VbanPlugin {
    state: Arc<ReceiverState>,
    host: HostLink,
}

impl VbanPlugin {
    fn render_widget(&self) -> Value {
        let cfg = self.state.snapshot_config();
        let st = self.state.snapshot_stats();

        let (state_text, tone) = if !cfg.enabled {
            ("Выключен", "warn")
        } else if !st.last_error.is_empty() {
            ("Ошибка", "bad")
        } else if st.streaming {
            ("В эфире", "ok")
        } else if st.listening {
            ("Ожидание", "acc")
        } else {
            ("Запуск...", "warn")
        };

        let stream_label = if !st.last_stream.is_empty() {
            st.last_stream.clone()
        } else if !cfg.stream_name.is_empty() {
            cfg.stream_name.clone()
        } else {
            "Любой".to_string()
        };

        let fmt_text = if st.last_sample_rate > 0 {
            format!("{} Hz · {} ch", st.last_sample_rate, st.last_channels)
        } else {
            format!("UDP :{}", cfg.listen_port)
        };

        let vol_label = match cfg.volume_mode {
            VolumeMode::Station => "Громкость: станция".to_string(),
            VolumeMode::Vban => format!("Громкость: VBAN {}%", cfg.gain_pct),
        };

        let mut blocks = vec![
            json!({
                "type": "stat",
                "label": "Статус",
                "value": state_text,
                "tone": tone
            }),
            json!({
                "type": "stat",
                "label": "Поток",
                "value": stream_label,
                "hint": fmt_text
            }),
            json!({
                "type": "stat",
                "label": "Пакеты / потери",
                "value": format!("{} / {}", st.packets_rx, st.packets_dropped),
                "hint": if st.last_sender.is_empty() {
                    format!("{vol_label} · Буфер: {}/{} ms", cfg.jitter_ms, cfg.alsa_buffer_ms)
                } else {
                    format!("От: {} · {vol_label} · ALSA {} ms", st.last_sender, cfg.alsa_buffer_ms)
                }
            }),
            json!({
                "type": "toggle",
                "label": "Приём VBAN",
                "checked": cfg.enabled,
                "action": "toggle-enabled"
            }),
            json!({
                "type": "actions",
                "items": [
                    {
                        "label": match cfg.volume_mode {
                            VolumeMode::Station => "Переключить на громкость VBAN",
                            VolumeMode::Vban => "Переключить на громкость станции",
                        },
                        "action": "toggle-volume-mode"
                    },
                    {
                        "label": "Сбросить счётчики",
                        "action": "reset-stats"
                    }
                ]
            }),
        ];

        if !st.last_error.is_empty() {
            blocks.push(json!({
                "type": "text",
                "text": st.last_error,
                "tone": "bad"
            }));
        }

        json!({
            "accent": tone,
            "blocks": blocks
        })
    }

    fn handle_widget_action(&self, params: &Value) -> Result<Value, String> {
        let action = params["action"].as_str().unwrap_or("");
        match action {
            "toggle-enabled" => {
                {
                    let mut cfg = self.state.config.lock().unwrap();
                    cfg.enabled = !cfg.enabled;
                }
                self.state.trigger_reload();
                Ok(self.render_widget())
            }
            "toggle-volume-mode" => {
                {
                    let mut cfg = self.state.config.lock().unwrap();
                    cfg.volume_mode = match cfg.volume_mode {
                        VolumeMode::Station => VolumeMode::Vban,
                        VolumeMode::Vban => VolumeMode::Station,
                    };
                }
                Ok(self.render_widget())
            }
            "reset-stats" => {
                self.state.stats.lock().unwrap().reset_counters();
                Ok(self.render_widget())
            }
            _ => Err(format!("Неизвестное действие виджета: {action}")),
        }
    }

    fn handle_command(&self, text: &str) -> Value {
        let cmd = text.trim().to_lowercase();
        match cmd.as_str() {
            "включи vban" | "включи вбан" => {
                self.state.config.lock().unwrap().enabled = true;
                self.state.trigger_reload();
                json!("VBAN приёмник включён")
            }
            "выключи vban" | "выключи вбан" | "останови vban" => {
                self.state.config.lock().unwrap().enabled = false;
                self.state.trigger_reload();
                json!("VBAN приёмник выключен")
            }
            "статус vban" | "статус вбан" => {
                let st = self.state.snapshot_stats();
                let cfg = self.state.snapshot_config();
                if !cfg.enabled {
                    json!("VBAN приёмник сейчас выключен")
                } else if st.streaming {
                    json!(format!(
                        "VBAN играет поток {}, принято {} пакетов",
                        st.last_stream, st.packets_rx
                    ))
                } else {
                    json!(format!("VBAN ждёт поток на порту {}", cfg.listen_port))
                }
            }
            _ => Value::Null,
        }
    }
}

impl Plugin for VbanPlugin {
    fn request(&self, method: &str, params: Value) -> Response<'_> {
        let method = method.to_owned();
        Box::pin(async move {
            match method.as_str() {
                "command" => {
                    let text = params.as_str().unwrap_or("");
                    Ok(self.handle_command(text))
                }
                "panel.widget.render" => Ok(self.render_widget()),
                "panel.widget.action" => self.handle_widget_action(&params),
                "music" => {
                    let op = params["op"].as_str().unwrap_or("");
                    if op == "stop" || op == "pause" {
                        self.state.trigger_stop_stream();
                        let _ = self.host.music_pcm("", false, false, 100).await;
                        self.state.stats.lock().unwrap().streaming = false;
                    }
                    Ok(json!({ "ok": true }))
                }
                _ => Ok(Value::Null),
            }
        })
    }

    fn configure(&self, settings: Map<String, Value>) {
        let next = VbanConfig::from_settings(&settings);
        {
            let mut cur = self.state.config.lock().unwrap();
            *cur = next;
        }
        self.state.trigger_reload();
        eprintln!("[vban-receiver] settings updated");
    }

    fn stop(&self) {
        self.state.config.lock().unwrap().enabled = false;
        self.state.trigger_reload();
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> std::io::Result<()> {
    rpc::serve_rpc(|init: Init, host: HostLink| {
        let cfg = VbanConfig::from_settings(&init.settings);
        let state = ReceiverState::new(cfg);
        let loop_state = state.clone();
        let loop_host = host.clone();
        tokio::spawn(async move {
            receiver::run_loop(loop_state, loop_host).await;
        });
        Ok(Box::new(VbanPlugin { state, host }))
    })
    .await
}
