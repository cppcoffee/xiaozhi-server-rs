use std::collections::BTreeMap;
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::sync::{Arc, RwLock};

use serde::Deserialize;

use crate::error::ConfigError;

/// Uplink audio fixed by the device firmware: 16 kHz mono, one Opus frame per 60 ms (see weather-esp32/main/voice.c)
pub const INPUT_SAMPLE_RATE: u32 = 16_000;
pub const INPUT_FRAME_MS: u32 = 60;

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    #[serde(default)]
    pub server: ServerCfg,
    #[serde(default)]
    pub log: LogCfg,
    #[serde(default)]
    pub vad: VadCfg,
    pub llm: LlmCfg,
    speech: Option<SpeechCfg>,
    pub asr: AsrCfg,
    pub tts: TtsCfg,
    #[serde(default)]
    pub music: MusicCfg,
}

#[derive(Debug, Clone, Deserialize)]
struct SpeechCfg {
    api_key: String,
}

pub(crate) fn credential_missing(value: &str) -> bool {
    value.trim().is_empty() || value.contains("你的")
}

fn d_ws_port() -> u16 {
    26003
}
fn d_http_port() -> u16 {
    8000
}

#[derive(Debug, Clone, Deserialize)]
pub struct ServerCfg {
    #[serde(default = "d_ws_port", alias = "port")]
    pub ws_port: u16,
    #[serde(default = "d_http_port")]
    pub http_port: u16,
}

impl Default for ServerCfg {
    fn default() -> Self {
        Self {
            ws_port: d_ws_port(),
            http_port: d_http_port(),
        }
    }
}

fn d_level() -> String {
    "info".into()
}
fn d_log_dir() -> String {
    "logs".into()
}
fn d_keep() -> usize {
    2
}
fn d_max_mb() -> u64 {
    50
}

/// Runtime log: level, directory, files to keep, max size per file
#[derive(Debug, Clone, Deserialize)]
pub struct LogCfg {
    #[serde(default = "d_level")]
    pub level: String,
    #[serde(default = "d_log_dir")]
    pub dir: String,
    #[serde(default = "d_keep")]
    pub keep: usize,
    #[serde(default = "d_max_mb")]
    pub max_mb: u64,
}

impl Default for LogCfg {
    fn default() -> Self {
        Self {
            level: d_level(),
            dir: d_log_dir(),
            keep: d_keep(),
            max_mb: d_max_mb(),
        }
    }
}

fn d_rms() -> f64 {
    500.0
}
fn d_start_frames() -> u32 {
    2
}
fn d_end_frames() -> u32 {
    6
}

/// Pure energy-threshold VAD: only decides when to start/stop uploading audio; a turn ends on device listen stop or the 20s cap.
/// Raise rms_threshold for noisy rooms, lower it when speech is missed
#[derive(Debug, Clone, Deserialize)]
pub struct VadCfg {
    #[serde(default = "d_rms")]
    pub rms_threshold: f64,
    #[serde(default = "d_start_frames")]
    pub start_frames: u32,
    #[serde(default = "d_end_frames")]
    pub end_frames: u32,
}

impl Default for VadCfg {
    fn default() -> Self {
        Self {
            rms_threshold: d_rms(),
            start_frames: d_start_frames(),
            end_frames: d_end_frames(),
        }
    }
}

fn d_llm_url() -> String {
    "https://ark.cn-beijing.volces.com/api/v3".into()
}

#[derive(Debug, Clone, Deserialize)]
pub struct LlmCfg {
    #[serde(default = "d_llm_url")]
    pub base_url: String,
    pub api_key: String,
    pub model: String,
    #[serde(default)]
    pub prompt: String,
}

fn d_asr_url() -> String {
    "wss://openspeech.bytedance.com/api/v3/sauc/bigmodel_async".into()
}

fn d_asr_resource() -> String {
    "volc.seedasr.sauc.duration".into()
}

#[derive(Debug, Clone, Deserialize)]
pub struct AsrCfg {
    /// Can point at a local fake ASR for integration testing; Doubao by default
    #[serde(default = "d_asr_url")]
    pub ws_url: String,
    #[serde(skip)]
    pub speech_api_key: Option<Arc<str>>,
    #[serde(default)]
    pub appid: String,
    #[serde(default)]
    pub access_token: String,
    /// Switch to volc.seedasr.sauc.concurrent for the concurrent edition
    #[serde(default = "d_asr_resource")]
    pub resource_id: String,
}

const TTS_V3_URL: &str = "https://openspeech.bytedance.com/api/v3/tts/unidirectional";

fn d_tts_url() -> String {
    "https://openspeech.bytedance.com/api/v1/tts".into()
}

fn d_cluster() -> String {
    "volcano_tts".into()
}

fn d_tts_resource() -> String {
    "seed-tts-2.0".into()
}

#[derive(Debug, Clone, Deserialize)]
pub struct TtsCfg {
    /// Can point at a local fake TTS for integration testing; Doubao by default
    #[serde(default = "d_tts_url")]
    pub api_url: String,
    #[serde(skip)]
    pub speech_api_key: Option<Arc<str>>,
    #[serde(default)]
    pub appid: String,
    #[serde(default)]
    pub access_token: String,
    /// Voice IDs available to this project
    pub voice: String,
    #[serde(default = "d_cluster")]
    pub cluster: String,
    #[serde(default = "d_tts_resource")]
    pub resource_id: String,
}

/// Directory for the recursively scanned, local music library.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct MusicCfg {
    pub dir: std::path::PathBuf,
    pub stations: BTreeMap<String, String>,
}

impl Default for MusicCfg {
    fn default() -> Self {
        Self {
            dir: "./music".into(),
            stations: BTreeMap::new(),
        }
    }
}

impl MusicCfg {
    fn validate_stations(&self) -> Result<(), ConfigError> {
        for (name, url) in &self.stations {
            let valid_name = !name.is_empty()
                && name.len() <= 128
                && name.trim() == name
                && !name.chars().any(char::is_control);
            let valid_url = (url.starts_with("http://") || url.starts_with("https://"))
                && !url.chars().any(|c| c.is_whitespace() || c.is_control())
                && reqwest::Url::parse(url).is_ok_and(|url| {
                    url.host_str().is_some()
                        && url.username().is_empty()
                        && url.password().is_none()
                        && url.fragment().is_none()
                });
            if !valid_name || !valid_url {
                return Err(ConfigError::InvalidRadioStation(name.clone()));
            }
        }
        Ok(())
    }
}

impl Config {
    pub fn parse(text: &str) -> Result<Self, ConfigError> {
        let mut cfg: Self = toml::from_str(text)?;
        cfg.music.validate_stations()?;
        if let Some(speech) = cfg.speech.take() {
            let key: Arc<str> = Arc::from(speech.api_key.trim());
            cfg.asr.speech_api_key = Some(key.clone());
            cfg.tts.speech_api_key = Some(key);
            if cfg.tts.api_url == d_tts_url() {
                cfg.tts.api_url = TTS_V3_URL.into();
            }
        }
        Ok(cfg)
    }

    pub fn load(path: &str) -> Result<Self, ConfigError> {
        Self::parse(&std::fs::read_to_string(path)?)
    }

    /// welcome: protocol constants + audio params declared in device hello + session_id
    pub fn welcome(&self, session_id: &str, hello: &serde_json::Value) -> serde_json::Value {
        let mut w = serde_json::json!({
            "type": "hello",
            "version": 1,
            "transport": "websocket",
            "audio_params": {"format": "opus", "sample_rate": 24000, "channels": 1, "frame_duration": 60}
        });
        if let Some(p) = hello.get("audio_params") {
            w["audio_params"] = p.clone();
        }
        w["session_id"] = serde_json::Value::String(session_id.to_string());
        w
    }
}

/// Detect the local LAN IP: only a fallback when the OTA request has no Host header.
/// `connect` on a UDP socket only picks the route, nothing is sent.
pub fn local_ip() -> String {
    let fallback = || "127.0.0.1".to_string();
    let socket = match std::net::UdpSocket::bind("0.0.0.0:0") {
        Ok(socket) => socket,
        Err(_) => return fallback(),
    };
    socket
        .connect("223.5.5.5:80")
        .ok()
        .and_then(|_| socket.local_addr().ok())
        .map(|addr| addr.ip().to_string())
        .unwrap_or_else(fallback)
}

/// Current config + file path; the web page hot-swaps it, new connections pick it up
pub struct ConfigStore {
    pub path: String,
    cfg: RwLock<Arc<Config>>,
}

impl ConfigStore {
    pub fn new(path: String, cfg: Config) -> Self {
        Self {
            path,
            cfg: RwLock::new(Arc::new(cfg)),
        }
    }

    pub fn current(&self) -> Arc<Config> {
        self.cfg.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Write a temp file first, then rename, so the live config.toml is never corrupted
    pub fn replace(&self, text: &str, mut next: Config) -> Result<(), ConfigError> {
        let tmp = format!("{}.{}.tmp", self.path, uuid::Uuid::new_v4());
        let mut current = self.cfg.write().unwrap_or_else(|e| e.into_inner());
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        let mut file = options.open(&tmp)?;
        let written = file.write_all(text.as_bytes());
        drop(file);
        if let Err(error) = written.and_then(|_| std::fs::rename(&tmp, &self.path)) {
            let _ = std::fs::remove_file(&tmp);
            return Err(error.into());
        }
        // Listeners do not move on reload; OTA must advertise the bound port.
        next.server = current.server.clone();
        *current = Arc::new(next);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MINIMAL: &str = r#"
[llm]
api_key = "test-key"
model = "test-model"
[asr]
appid = "test-asr"
access_token = "test-asr-token"
[tts]
appid = "test-tts"
access_token = "test-tts-token"
voice = "test-voice"
"#;

    #[test]
    fn radio_stations_are_optional_and_require_http_stream_urls() {
        assert!(Config::parse(MINIMAL).unwrap().music.stations.is_empty());
        let cfg = Config::parse(&format!(
            "{MINIMAL}\n[music.stations]\n\"新闻广播\" = \"https://example.com/live.m3u8\"\n"
        ))
        .unwrap();
        assert_eq!(
            cfg.music.stations["新闻广播"],
            "https://example.com/live.m3u8"
        );
        let invalid = format!("{MINIMAL}\n[music.stations]\nNews = \"file:///tmp/audio.mp3\"\n");
        assert!(matches!(
            Config::parse(&invalid),
            Err(ConfigError::InvalidRadioStation(_))
        ));
    }

    #[test]
    fn example_toml_parses() {
        let cfg = Config::parse(include_str!("../config.example.toml")).unwrap();
        assert_eq!(cfg.server.ws_port, 26003);
        assert_eq!(cfg.server.http_port, 8000);
        assert_eq!(cfg.vad.rms_threshold, 500.0);
        assert!(!cfg.llm.prompt.trim().is_empty());
        assert!(cfg.llm.prompt.ends_with('\n'));
        assert!(credential_missing(&cfg.llm.api_key));
        assert!(credential_missing(&cfg.llm.model));
        assert!(credential_missing(
            cfg.asr.speech_api_key.as_deref().unwrap()
        ));
        assert_eq!(cfg.tts.api_url, TTS_V3_URL);
    }

    #[test]
    fn minimal_toml_uses_defaults() {
        let cfg = Config::parse(MINIMAL).unwrap();
        assert_eq!(cfg.server.ws_port, 26003);
        assert_eq!(cfg.server.http_port, 8000);
        assert_eq!(cfg.log.level, "info");
        assert_eq!(cfg.log.keep, 2);
        assert_eq!(cfg.vad.rms_threshold, 500.0);
        assert_eq!(cfg.vad.start_frames, 2);
        assert_eq!(cfg.vad.end_frames, 6);
        assert_eq!(cfg.llm.base_url, d_llm_url());
        assert!(cfg.llm.prompt.is_empty());
        assert_eq!(cfg.asr.ws_url, d_asr_url());
        assert_eq!(cfg.asr.resource_id, d_asr_resource());
        assert_eq!(cfg.tts.api_url, d_tts_url());
        assert_eq!(cfg.tts.cluster, "volcano_tts");
        assert_eq!(cfg.music.dir, std::path::Path::new("./music"));
    }

    #[test]
    fn shared_speech_key_uses_v3_and_preserves_configured_endpoint() {
        let config = |url: &str| {
            Config::parse(&format!(
                "[speech]\napi_key = \" project-key \"\n{MINIMAL}{url}"
            ))
            .unwrap()
        };
        let cfg = config("");
        assert_eq!(cfg.asr.speech_api_key.as_deref(), Some("project-key"));
        assert_eq!(cfg.tts.speech_api_key.as_deref(), Some("project-key"));
        assert_eq!(cfg.tts.api_url, TTS_V3_URL);
        assert_eq!(cfg.tts.resource_id, "seed-tts-2.0");
        let cfg = config("api_url = \"http://127.0.0.1/tts\"");
        assert_eq!(cfg.tts.api_url, "http://127.0.0.1/tts");
    }

    #[test]
    fn explicit_server_ports_are_independent() {
        let cfg = Config::parse(&format!(
            "[server]\nws_port = 9000\nhttp_port = 9003\n{MINIMAL}"
        ))
        .unwrap();
        assert_eq!(cfg.server.ws_port, 9000);
        assert_eq!(cfg.server.http_port, 9003);
    }

    #[test]
    fn legacy_port_name_is_still_accepted() {
        let cfg = Config::parse(&format!("[server]\nport = 9000\n{MINIMAL}")).unwrap();
        assert_eq!(cfg.server.ws_port, 9000);
        assert!(
            Config::parse(&format!("[server]\nport = 9000\nws_port = 9001\n{MINIMAL}")).is_err()
        );
    }

    #[test]
    fn invalid_configs_are_rejected() {
        assert!(Config::parse("[llm").is_err());
        assert!(Config::parse("[server]\nport = 8000").is_err());
        assert!(Config::parse("llm:\n  api_key: test").is_err());
        assert!(Config::parse(&format!("[server]\nport = \"invalid\"\n{MINIMAL}")).is_err());
    }
}
