mod radio;

use std::fs::{self, File, ReadDir};
use std::io::{self, ErrorKind};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use anyhow::{ensure, Context, Result};
use audiopus::coder::Encoder;
use audiopus::{Application, Bitrate, Channels, SampleRate, Signal};
use axum::body::Body;
use axum::extract::{Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use bytes::Bytes;
use futures_util::{stream, StreamExt};
use rubato::{FftFixedInOut, Resampler};
use serde::{Deserialize, Serialize};
use serde_json::json;
use symphonia::core::audio::SampleBuffer;
use symphonia::core::errors::Error as AudioError;
use symphonia::core::formats::FormatOptions;
use symphonia::core::io::MediaSourceStream;
use symphonia::core::probe::Hint;
use tokio::sync::{mpsc, Semaphore};
use tokio::task::spawn_blocking;
use tracing::warn;

use crate::config::{ConfigStore, MusicCfg, INPUT_FRAME_MS, INPUT_SAMPLE_RATE};

// Match the ESP32 decoder and packet buffer without negotiating each song.
const FRAME_SAMPLES: usize = (INPUT_SAMPLE_RATE * INPUT_FRAME_MS / 1000) as usize;
const MAX_PACKET: usize = 1400;
const BUFFERED_FRAMES: usize = 4;
// The device stores song IDs in a 256-byte C string.
pub(crate) const MAX_DEVICE_ID_BYTES: usize = 255;
const MAX_SEARCH_RESULTS: usize = 8;
const RADIO_PREFIX: &str = "radio://";
// A stalled HTTP reader can hold one blocking transcoder. Limit those independently of voice.
static STREAMS: Semaphore = Semaphore::const_new(4);
type Frame = Result<Bytes, StatusCode>;

pub fn routes() -> Router<Arc<ConfigStore>> {
    Router::new()
        .route("/xiaozhi/music/list", get(list))
        .route("/xiaozhi/music/play", get(play))
}

#[derive(Serialize)]
struct Song {
    id: String,
    name: String,
    ext: String,
    size: u64,
}

#[derive(Deserialize)]
struct ListQuery {
    index: Option<usize>,
}

async fn list(State(state): State<Arc<ConfigStore>>, Query(query): Query<ListQuery>) -> Response {
    let dir = state.current().music.dir.clone();
    match spawn_blocking(move || scan(&dir)).await {
        Ok(Ok(mut songs)) => {
            let mut next_index = None;
            if let Some(index) = query.index {
                songs.retain(|song| song.id.len() <= MAX_DEVICE_ID_BYTES);
                if let Some(selected) = index.checked_rem(songs.len()) {
                    next_index = Some((selected + 1) % songs.len());
                    songs.swap(0, selected);
                    songs.truncate(1);
                }
            }
            let mut result = json!({
                "songs": songs,
                "sample_rate": INPUT_SAMPLE_RATE,
                "channels": 1,
                "frame_duration_ms": INPUT_FRAME_MS,
            });
            if query.index.is_some() {
                result["next_index"] = json!(next_index);
            }
            Json(result).into_response()
        }
        Ok(Err(error)) => {
            warn!(%error, "Cannot scan music library");
            error_response(StatusCode::INTERNAL_SERVER_ERROR)
        }
        Err(error) => {
            warn!(%error, "Music scan task failed");
            error_response(StatusCode::INTERNAL_SERVER_ERROR)
        }
    }
}

#[derive(Deserialize)]
struct PlayQuery {
    id: String,
}

async fn play(State(state): State<Arc<ConfigStore>>, Query(query): Query<PlayQuery>) -> Response {
    if query.id.is_empty() {
        return error_response(StatusCode::BAD_REQUEST);
    }
    let Ok(permit) = STREAMS.try_acquire() else {
        return error_response(StatusCode::SERVICE_UNAVAILABLE);
    };
    let cfg = state.current();
    let (tx, mut rx) = mpsc::channel(BUFFERED_FRAMES);
    let first = if let Some(name) = radio_name(&query.id) {
        let Some(url) = cfg.music.stations.get(name) else {
            return error_response(StatusCode::NOT_FOUND);
        };
        let child = match radio::start(url) {
            Ok(child) => child,
            Err(error) => {
                warn!(%error, "Cannot start FFmpeg for radio playback");
                return error_response(StatusCode::SERVICE_UNAVAILABLE);
            }
        };
        tokio::spawn(async move {
            let _permit = permit;
            if let Err(error) = radio::relay(child, &tx).await {
                if !tx.is_closed() {
                    warn!(id = %query.id, "Radio stream stopped: {error:#}");
                    let _ = tx.send(Err(StatusCode::BAD_GATEWAY)).await;
                }
            }
        });
        // Send headers before the station has audio. This lets the device use
        // cancellable short reads even while FFmpeg connects to the station.
        None
    } else {
        let dir = cfg.music.dir.clone();
        spawn_blocking(move || {
            let _permit = permit;
            let result = song_path(&dir, &query.id).and_then(|path| {
                transcode(&path, &tx).map_err(|error| {
                    if !tx.is_closed() {
                        warn!(id = %query.id, "Cannot transcode music: {error:#}");
                    }
                    StatusCode::UNPROCESSABLE_ENTITY
                })
            });
            if let Err(status) = result {
                let _ = tx.blocking_send(Err(status));
            }
        });
        // Keep the existing HTTP error for files with no decodable first frame.
        match rx.recv().await {
            Some(Ok(frame)) => Some(Ok(frame)),
            Some(Err(status)) => return error_response(status),
            None => return error_response(StatusCode::INTERNAL_SERVER_ERROR),
        }
    };
    let rest = stream::unfold(rx, |mut rx| async {
        rx.recv().await.map(|frame| {
            (
                frame.map_err(|status| io::Error::other(status.to_string())),
                rx,
            )
        })
    });
    (
        [
            (
                header::CONTENT_TYPE.as_str(),
                "application/x-opus-frames".into(),
            ),
            ("x-audio-sample-rate", INPUT_SAMPLE_RATE.to_string()),
            ("x-audio-channels", "1".into()),
            ("x-audio-frame-duration-ms", INPUT_FRAME_MS.to_string()),
            (header::CACHE_CONTROL.as_str(), "no-store".into()),
        ],
        Body::from_stream(stream::iter(first).chain(rest)),
    )
        .into_response()
}

fn error_response(status: StatusCode) -> Response {
    (status, Json(json!({ "error": status.canonical_reason() }))).into_response()
}

fn extension(path: &Path) -> Option<String> {
    let ext = path.extension()?.to_str()?.to_ascii_lowercase();
    matches!(ext.as_str(), "mp3" | "wav" | "flac").then_some(ext)
}

fn scan(dir: &Path) -> io::Result<Vec<Song>> {
    let entries = match dir.read_dir() {
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        result => result?,
    };
    let mut songs = Vec::new();
    walk(dir, entries, &mut songs)?;
    songs.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(songs)
}

fn walk(root: &Path, entries: ReadDir, songs: &mut Vec<Song>) -> io::Result<()> {
    for entry in entries {
        let entry = entry?;
        let kind = entry.file_type()?;
        let path = entry.path();
        let Some(relative) = path.strip_prefix(root).ok().and_then(Path::to_str) else {
            continue;
        };
        if kind.is_dir() {
            walk(root, path.read_dir()?, songs)?;
        } else if kind.is_file() {
            if let Some(ext) = extension(&path) {
                songs.push(Song {
                    id: relative.replace(std::path::MAIN_SEPARATOR, "/"),
                    name: path
                        .file_stem()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .into_owned(),
                    ext,
                    size: entry.metadata()?.len(),
                });
            }
        }
    }
    Ok(())
}

pub(crate) fn search_library(
    dir: &Path,
    query: &str,
    random: bool,
) -> io::Result<serde_json::Value> {
    let songs = scan(dir)?
        .into_iter()
        .filter(|song| song.id.len() <= MAX_DEVICE_ID_BYTES)
        .map(|song| Choice {
            id: song.id,
            name: song.name,
        })
        .collect();
    Ok(search_choices(songs, query, random))
}

pub(crate) fn radio_name(id: &str) -> Option<&str> {
    id.strip_prefix(RADIO_PREFIX)
}

pub(crate) fn search_stations(cfg: &MusicCfg, query: &str, random: bool) -> serde_json::Value {
    let stations = cfg
        .stations
        .keys()
        .map(|name| Choice {
            id: format!("{RADIO_PREFIX}{name}"),
            name: name.clone(),
        })
        .collect();
    search_choices(stations, query, random)
}

#[derive(Serialize)]
struct Choice {
    id: String,
    name: String,
}

fn search_choices(mut songs: Vec<Choice>, query: &str, random: bool) -> serde_json::Value {
    let query = query.to_lowercase();
    let exact_match =
        !query.is_empty() && songs.iter().any(|song| song.name.to_lowercase() == query);
    if !query.is_empty() {
        songs.retain(|song| {
            let name = song.name.to_lowercase();
            if exact_match {
                name == query
            } else {
                name.contains(&query)
            }
        });
    }
    let songs = if random && !songs.is_empty() {
        let index = (uuid::Uuid::new_v4().as_u128() % songs.len() as u128) as usize;
        vec![songs.swap_remove(index)]
    } else {
        songs
    };
    let truncated = songs.len() > MAX_SEARCH_RESULTS;
    let songs = &songs[..songs.len().min(MAX_SEARCH_RESULTS)];
    json!({"songs": songs, "truncated": truncated, "exact_match": exact_match})
}

pub(crate) fn song_path(dir: &Path, id: &str) -> Result<PathBuf, StatusCode> {
    let relative = Path::new(id);
    if id.split('/').any(|part| matches!(part, "" | "." | ".."))
        || !relative
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    if extension(relative).is_none() {
        return Err(StatusCode::NOT_FOUND);
    }
    let root = fs::canonicalize(dir).map_err(path_error)?;
    let candidate = root.join(relative);
    let path = fs::canonicalize(&candidate).map_err(path_error)?;
    // The list skips symlinks; play must do the same, even for links inside the library.
    if path != candidate || !path.is_file() {
        return Err(StatusCode::NOT_FOUND);
    }
    Ok(path)
}

fn path_error(error: io::Error) -> StatusCode {
    match error.kind() {
        ErrorKind::NotFound | ErrorKind::NotADirectory => StatusCode::NOT_FOUND,
        _ => {
            warn!(%error, "Cannot open music path");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

fn transcode(path: &Path, tx: &mpsc::Sender<Frame>) -> Result<()> {
    let mss = MediaSourceStream::new(Box::new(File::open(path)?), Default::default());
    let mut format = symphonia::default::get_probe()
        .format(
            &Hint::new(),
            mss,
            &FormatOptions {
                enable_gapless: true,
                ..Default::default()
            },
            &Default::default(),
        )?
        .format;
    let track = format.default_track().context("no audio track")?;
    let track_id = track.id;
    let mut decoder =
        symphonia::default::get_codecs().make(&track.codec_params, &Default::default())?;
    let mut frames = OpusFrames::new(tx)?;
    let mut source_rate = 0;
    let mut resample = None;
    while !tx.is_closed() {
        let packet = match format.next_packet() {
            Ok(packet) => packet,
            Err(AudioError::IoError(error)) if error.kind() == ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(error.into()),
        };
        if packet.track_id() != track_id {
            continue;
        }
        let decoded = decoder.decode(&packet)?;
        let spec = *decoded.spec();
        if source_rate == 0 {
            ensure!(
                (8_000..=192_000).contains(&spec.rate),
                "unsupported sample rate {}",
                spec.rate
            );
            source_rate = spec.rate;
            if source_rate != INPUT_SAMPLE_RATE {
                resample = Some(MonoResampler::new(source_rate)?);
            }
        }
        ensure!(spec.rate == source_rate, "audio sample rate changed");
        let channels = spec.channels.count();
        ensure!(channels != 0, "file has no audio channels");
        let mut samples = SampleBuffer::<f32>::new(decoded.capacity() as u64, spec);
        samples.copy_interleaved_ref(decoded);
        let mono = samples
            .samples()
            .chunks_exact(channels)
            .map(|samples| samples.iter().sum::<f32>() / channels as f32);
        if let Some(resample) = &mut resample {
            resample.push(mono, &mut frames)?;
        } else {
            frames.push(mono)?;
        }
    }
    if !tx.is_closed() {
        if let Some(resample) = &mut resample {
            resample.finish(&mut frames)?;
        }
        frames.finish()?;
    }
    Ok(())
}

struct MonoResampler {
    fft: FftFixedInOut<f32>,
    input: Vec<f32>,
    output: Vec<Vec<f32>>,
    skip: usize,
}

impl MonoResampler {
    fn new(rate: u32) -> Result<Self> {
        let fft = FftFixedInOut::new(rate as usize, INPUT_SAMPLE_RATE as usize, 1024, 1)?;
        Ok(Self {
            input: Vec::with_capacity(fft.input_frames_next()),
            output: fft.output_buffer_allocate(true),
            skip: fft.output_delay(),
            fft,
        })
    }

    fn push(&mut self, mono: impl Iterator<Item = f32>, frames: &mut OpusFrames<'_>) -> Result<()> {
        for sample in mono {
            self.input.push(sample);
            if self.input.len() == self.fft.input_frames_next() {
                self.process(frames, usize::MAX)?;
            }
        }
        Ok(())
    }

    fn process(&mut self, frames: &mut OpusFrames<'_>, limit: usize) -> Result<usize> {
        let (_, count) = self
            .fft
            .process_into_buffer(&[&self.input], &mut self.output, None)?;
        self.input.clear();
        let skip = self.skip.min(count);
        self.skip -= skip;
        let count = (count - skip).min(limit);
        frames.push(self.output[0][skip..skip + count].iter().copied())?;
        Ok(count)
    }

    fn finish(&mut self, frames: &mut OpusFrames<'_>) -> Result<()> {
        let input_size = self.fft.input_frames_next();
        let output_size = self.fft.output_frames_next();
        // Flush the filter delay and the last partial block, not the added zeros.
        let mut left = (self.input.len() * output_size).div_ceil(input_size)
            + self.fft.output_delay()
            - self.skip;
        while left != 0 {
            self.input.resize(input_size, 0.0);
            left -= self.process(frames, left)?;
        }
        Ok(())
    }
}

fn music_encoder() -> Result<Encoder> {
    let mut encoder = Encoder::new(SampleRate::Hz16000, Channels::Mono, Application::Audio)?;
    encoder.set_bitrate(Bitrate::BitsPerSecond(48_000))?;
    encoder.set_signal(Signal::Music)?;
    encoder.set_complexity(7)?;
    Ok(encoder)
}

fn encode_record(encoder: &Encoder, pcm: &[f32]) -> Result<Bytes> {
    let mut record = [0; MAX_PACKET + 2];
    let len = encoder.encode_float(pcm, &mut record[2..])?;
    record[..2].copy_from_slice(&(len as u16).to_be_bytes());
    Ok(Bytes::copy_from_slice(&record[..len + 2]))
}

struct OpusFrames<'a> {
    encoder: Encoder,
    pcm: Vec<f32>,
    tx: &'a mpsc::Sender<Frame>,
    sent: bool,
}

impl<'a> OpusFrames<'a> {
    fn new(tx: &'a mpsc::Sender<Frame>) -> Result<Self> {
        Ok(Self {
            encoder: music_encoder()?,
            pcm: Vec::with_capacity(FRAME_SAMPLES),
            tx,
            sent: false,
        })
    }

    fn push(&mut self, samples: impl Iterator<Item = f32>) -> Result<()> {
        for sample in samples {
            self.pcm.push(sample);
            if self.pcm.len() == FRAME_SAMPLES {
                self.send()?;
            }
        }
        Ok(())
    }

    fn send(&mut self) -> Result<()> {
        let frame = encode_record(&self.encoder, &self.pcm)?;
        self.tx
            .blocking_send(Ok(frame))
            .context("music client disconnected")?;
        self.pcm.clear();
        self.sent = true;
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        if !self.pcm.is_empty() {
            self.pcm.resize(FRAME_SAMPLES, 0.0);
            self.send()?;
        }
        ensure!(self.sent, "no audio decoded");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audio::OpusIn;

    fn temp_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("xrs-music-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        dir
    }

    fn write_wav(path: &Path, rate: u32, samples: u32) {
        let data_len = samples * 2;
        let mut wav = Vec::with_capacity(44 + data_len as usize);
        wav.extend_from_slice(b"RIFF");
        wav.extend_from_slice(&(36 + data_len).to_le_bytes());
        wav.extend_from_slice(b"WAVEfmt ");
        wav.extend_from_slice(&16u32.to_le_bytes());
        wav.extend_from_slice(&1u16.to_le_bytes());
        wav.extend_from_slice(&1u16.to_le_bytes());
        wav.extend_from_slice(&rate.to_le_bytes());
        wav.extend_from_slice(&(rate * 2).to_le_bytes());
        wav.extend_from_slice(&2u16.to_le_bytes());
        wav.extend_from_slice(&16u16.to_le_bytes());
        wav.extend_from_slice(b"data");
        wav.extend_from_slice(&data_len.to_le_bytes());
        for i in 0..samples {
            let value =
                ((i as f32 / rate as f32 * 440.0 * std::f32::consts::TAU).sin() * 8_000.0) as i16;
            wav.extend_from_slice(&value.to_le_bytes());
        }
        std::fs::write(path, wav).unwrap();
    }

    fn test_store(dir: &Path) -> Arc<ConfigStore> {
        let dir = json!(dir);
        let text = format!(
            r#"
[llm]
api_key = "k"
model = "m"
[asr]
appid = "a"
access_token = "t"
[tts]
appid = "a"
access_token = "t"
voice = "v"
[music]
dir = {dir}
"#
        );
        Arc::new(ConfigStore::new(
            String::new(),
            crate::Config::parse(&text).unwrap(),
        ))
    }

    #[test]
    fn search_prefers_exact_names_and_bounds_the_results() {
        let dir = temp_dir();
        fs::create_dir(dir.join("album")).unwrap();
        for path in [
            "album/中秋月.mp3",
            "中秋月.flac",
            "中秋月现场.wav",
            "Blue.MP3",
            "Blue Sky.flac",
            "notes.txt",
        ] {
            fs::write(dir.join(path), b"sample").unwrap();
        }
        for i in 0..10 {
            fs::write(dir.join(format!("tone-{i}.wav")), b"sample").unwrap();
        }
        let long_dir = "a".repeat(220);
        let long_name = format!("{}.mp3", "b".repeat(40));
        fs::create_dir(dir.join(&long_dir)).unwrap();
        fs::write(dir.join(&long_dir).join(long_name), b"sample").unwrap();
        let exact = search_library(&dir, "中秋月", false).unwrap();
        assert_eq!(exact["exact_match"], true);
        assert_eq!(
            exact["songs"],
            json!([
                {"id":"album/中秋月.mp3", "name":"中秋月"},
                {"id":"中秋月.flac", "name":"中秋月"}
            ])
        );
        assert_eq!(
            search_library(&dir, "BLUE", false).unwrap()["songs"][0]["id"],
            "Blue.MP3"
        );
        assert_eq!(
            search_library(&dir, "blue s", false).unwrap()["songs"][0]["id"],
            "Blue Sky.flac"
        );
        assert_eq!(
            search_library(&dir, "不在曲库", false).unwrap()["songs"],
            json!([])
        );
        assert_eq!(
            search_library(&dir, "bbb", false).unwrap()["songs"],
            json!([])
        );
        let browse = search_library(&dir, "", false).unwrap();
        assert_eq!(browse["songs"].as_array().unwrap().len(), 8);
        assert_eq!(browse["truncated"], true);
        for _ in 0..16 {
            let random = search_library(&dir, "", true).unwrap();
            assert_eq!(random["songs"].as_array().unwrap().len(), 1);
            let id = random["songs"][0]["id"].as_str().unwrap();
            assert!(id.len() <= MAX_DEVICE_ID_BYTES && song_path(&dir, id).is_ok());
        }
        assert_eq!(
            search_library(&dir.join("empty"), "", true).unwrap()["songs"],
            json!([])
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn configured_radio_streams_opus_without_entering_the_local_song_list() {
        if std::process::Command::new("ffmpeg")
            .arg("-version")
            .output()
            .is_err()
        {
            eprintln!("Skipping real radio transcode test: FFmpeg is not installed");
            return;
        }
        let dir = temp_dir();
        let wav = dir.join("fixture.wav");
        write_wav(&wav, 16_000, 4_800);
        let bytes = Bytes::from(fs::read(&wav).unwrap());
        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let station_url = format!("http://{}/live.wav", upstream.local_addr().unwrap());
        let stations = Router::new().route("/live.wav", get(move || async move { bytes }));
        let upstream = tokio::spawn(async move { axum::serve(upstream, stations).await.unwrap() });
        let mut cfg = (*test_store(&dir).current()).clone();
        cfg.music.stations.insert("新闻广播".into(), station_url);
        let store = Arc::new(ConfigStore::new(String::new(), cfg));
        let app = crate::build_router(store);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/xiaozhi/music", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .unwrap();
        let list: serde_json::Value = client
            .get(format!("{base}/list"))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        assert_eq!(list["songs"].as_array().unwrap().len(), 1);
        assert_eq!(list["songs"][0]["id"], "fixture.wav");
        let play = format!("{base}/play");
        let absent = client
            .get(&play)
            .query(&[("id", "radio://未知")])
            .send()
            .await
            .unwrap();
        assert_eq!(absent.status(), StatusCode::NOT_FOUND);
        let response = client
            .get(&play)
            .query(&[("id", "radio://新闻广播")])
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/x-opus-frames"
        );
        let body = response.bytes().await.unwrap();
        let mut decoder = OpusIn::new(INPUT_SAMPLE_RATE).unwrap();
        let mut frames = body.as_ref();
        let mut count = 0;
        while !frames.is_empty() {
            let len = u16::from_be_bytes(frames[..2].try_into().unwrap()) as usize;
            assert_eq!(
                decoder.decode(&frames[2..2 + len]).unwrap().len(),
                FRAME_SAMPLES
            );
            frames = &frames[2 + len..];
            count += 1;
        }
        assert_eq!(count, 5);
        upstream.abort();
        server.abort();
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn indexed_list_bounds_large_catalogs_and_wraps() {
        let dir = temp_dir();
        for i in 0..200 {
            fs::write(dir.join(format!("测试歌曲标题_{i:03}.wav")), []).unwrap();
        }
        let subdir = dir.join("a".repeat(240));
        fs::create_dir(&subdir).unwrap();
        fs::write(subdir.join("long-track-id.wav"), []).unwrap();
        let empty = dir.join("empty");
        fs::create_dir(&empty).unwrap();
        let app = crate::build_router(test_store(&dir));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://{}/xiaozhi/music/list",
            listener.local_addr().unwrap()
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(5))
            .build()
            .unwrap();

        let full = client.get(&url).send().await.unwrap().bytes().await.unwrap();
        assert!(full.len() > 16 * 1024);
        let full: serde_json::Value = serde_json::from_slice(&full).unwrap();
        assert_eq!(full["songs"].as_array().unwrap().len(), 201);
        assert!(full.get("next_index").is_none());
        for (index, selected, next) in [(0, 0, 1), (199, 199, 0), (200, 0, 1)] {
            let body = client
                .get(&url)
                .query(&[("index", index)])
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap()
                .bytes()
                .await
                .unwrap();
            assert!(body.len() <= 4 * 1024);
            let result: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(result["songs"].as_array().unwrap().len(), 1);
            assert_eq!(
                result["songs"][0]["id"],
                format!("测试歌曲标题_{selected:03}.wav")
            );
            assert_eq!(result["next_index"], next);
        }
        let response = list(
            State(test_store(&empty)),
            Query(ListQuery { index: Some(1) }),
        )
        .await;
        let body = axum::body::to_bytes(response.into_body(), 4096)
            .await
            .unwrap();
        let result: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(result["songs"], json!([]));
        assert_eq!(result.get("next_index"), Some(&serde_json::Value::Null));
        server.abort();
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn http_lists_ids_and_streams_decodable_opus() {
        let dir = temp_dir();
        fs::create_dir(dir.join("album")).unwrap();
        write_wav(&dir.join("album/乐曲 + test.WAV"), 44_100, 13_250);
        fs::write(dir.join("notes.txt"), b"x").unwrap();
        fs::write(dir.join("broken.flac"), b"not music").unwrap();
        let app = crate::build_router(test_store(&dir));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/xiaozhi/music", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::new();

        let response = client.get(format!("{base}/list")).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let list: serde_json::Value = response.json().await.unwrap();
        let songs = list["songs"].as_array().unwrap();
        assert_eq!(songs.len(), 2);
        let id = songs[0]["id"].as_str().unwrap();
        assert_eq!(id, "album/乐曲 + test.WAV");
        assert_eq!(songs[0]["ext"], "wav");
        assert_eq!(list["sample_rate"], 16_000);
        assert_eq!(list["channels"], 1);
        assert_eq!(list["frame_duration_ms"], 60);

        let url = format!("{base}/play");
        for (id, status) in [
            ("", StatusCode::BAD_REQUEST),
            ("missing.mp3", StatusCode::NOT_FOUND),
            ("notes.txt", StatusCode::NOT_FOUND),
            ("broken.flac", StatusCode::UNPROCESSABLE_ENTITY),
        ] {
            let response = client.get(&url).query(&[("id", id)]).send().await.unwrap();
            assert_eq!(response.status(), status, "{id}");
        }
        let response = client.get(&url).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let response = client.get(&url).query(&[("id", id)]).send().await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/x-opus-frames"
        );
        assert_eq!(response.headers()["x-audio-sample-rate"], "16000");
        assert_eq!(response.headers()["x-audio-channels"], "1");
        assert_eq!(response.headers()["x-audio-frame-duration-ms"], "60");
        let body = response.bytes().await.unwrap();
        let mut body = body.as_ref();
        let mut decoder = OpusIn::new(INPUT_SAMPLE_RATE).unwrap();
        let mut num_frames = 0;
        let mut non_silent = false;
        while !body.is_empty() {
            let len = u16::from_be_bytes(body[..2].try_into().unwrap()) as usize;
            assert!((1..=MAX_PACKET).contains(&len));
            let pcm = decoder.decode(&body[2..2 + len]).unwrap();
            assert_eq!(pcm.len(), FRAME_SAMPLES);
            non_silent |= pcm.iter().any(|value| *value != 0);
            num_frames += 1;
            body = &body[2 + len..];
        }
        assert_eq!(num_frames, 6); // Just over five frames: the small tail must be flushed.
        assert!(non_silent);
        server.abort();
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn path_checks_match_the_list_policy() {
        let dir = temp_dir();
        let missing = dir.join("absent");
        assert!(scan(&missing).unwrap().is_empty());
        let track = dir.join("song.mp3");
        fs::write(&track, b"x").unwrap();
        assert_eq!(
            song_path(&dir, "song.mp3").unwrap(),
            track.canonicalize().unwrap()
        );
        assert_eq!(song_path(&dir, "./song.mp3"), Err(StatusCode::BAD_REQUEST));
        assert_eq!(song_path(&dir, "../song.mp3"), Err(StatusCode::BAD_REQUEST));
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(&track, dir.join("alias.mp3")).unwrap();
            assert_eq!(song_path(&dir, "alias.mp3"), Err(StatusCode::NOT_FOUND));
        }
        assert_eq!(scan(&dir).unwrap().len(), 1);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn transcoder_stops_when_a_slow_reader_disconnects() {
        let dir = temp_dir();
        let track = dir.join("song.wav");
        write_wav(&track, 16_000, 160_000);
        let (tx, mut rx) = mpsc::channel(BUFFERED_FRAMES);
        let worker = spawn_blocking(move || transcode(&track, &tx));
        for _ in 0..BUFFERED_FRAMES {
            assert!(rx.recv().await.unwrap().is_ok());
        }
        assert!(!worker.is_finished());
        drop(rx);
        // The worker may see either a closed channel before reading or a failed send.
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), worker)
            .await
            .unwrap()
            .unwrap();
        fs::remove_dir_all(dir).unwrap();
    }
}
