use std::io::ErrorKind;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{ensure, Context, Result};
use tokio::io::AsyncReadExt;
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tokio::time::timeout;

use super::{encode_record, music_encoder, Frame, FRAME_SAMPLES, INPUT_SAMPLE_RATE};

const AUDIO_IDLE: Duration = Duration::from_secs(12);

pub(super) fn start(url: &str) -> std::io::Result<Child> {
    // URLs only come from the configured stations, never from a tool or HTTP argument.
    let mut cmd = Command::new("ffmpeg");
    if url.starts_with("https://") {
        cmd.args(["-tls_verify", "1"]);
    }
    cmd.args([
        "-nostdin",
        "-hide_banner",
        "-loglevel",
        "error",
        "-protocol_whitelist",
        "http,https,tcp,tls,crypto",
        "-rw_timeout",
        "8000000",
        "-analyzeduration",
        "1000000",
        "-probesize",
        "65536",
        "-i",
        url,
        "-map",
        "0:a:0",
        "-vn",
        "-sn",
        "-dn",
        "-ac",
        "1",
        "-ar",
    ])
    .arg(INPUT_SAMPLE_RATE.to_string())
    .args(["-c:a", "pcm_f32le", "-f", "f32le", "pipe:1"])
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    // FFmpeg errors can include signed URLs; do not log them.
    .stderr(Stdio::null())
    .kill_on_drop(true)
    .spawn()
}

pub(super) async fn relay(mut child: Child, tx: &mpsc::Sender<Frame>) -> Result<()> {
    let mut output = child.stdout.take().context("missing FFmpeg stdout")?;
    let encoder = music_encoder()?;
    let mut input = [0; FRAME_SAMPLES * 4];
    let mut pcm = [0.0; FRAME_SAMPLES];
    let mut played = false;
    loop {
        let read = tokio::select! {
            biased;
            _ = tx.closed() => return Ok(()),
            read = timeout(AUDIO_IDLE, output.read_exact(&mut input)) => read.context("radio input timed out")?,
        };
        match read {
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(error.into()),
        }
        for (sample, bytes) in pcm.iter_mut().zip(input.chunks_exact(4)) {
            *sample = f32::from_le_bytes(bytes.try_into().unwrap());
        }
        if tx.send(Ok(encode_record(&encoder, &pcm)?)).await.is_err() {
            return Ok(());
        }
        played = true;
    }
    let status = tokio::select! {
        biased;
        _ = tx.closed() => return Ok(()),
        status = timeout(AUDIO_IDLE, child.wait()) => status.context("FFmpeg did not exit")??,
    };
    ensure!(
        status.success() && played,
        "radio stream unavailable ({status})"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn radio_client_disconnect_stops_ffmpeg_even_before_upstream_audio() {
        if std::process::Command::new("ffmpeg")
            .arg("-version")
            .output()
            .is_err()
        {
            eprintln!("Skipping radio disconnect test: FFmpeg is not installed");
            return;
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/slow.mp3", listener.local_addr().unwrap());
        let (tx, rx) = mpsc::channel(1);
        let child = start(&url).unwrap();
        let worker = tokio::spawn(async move { relay(child, &tx).await });
        let (mut upstream, _) = timeout(Duration::from_secs(5), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let mut input = [0u8; 512];
        assert!(upstream.read(&mut input).await.unwrap() > 0);
        // The client may interrupt with the upstream still waiting for headers.
        drop(rx);
        timeout(Duration::from_secs(2), worker)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        timeout(Duration::from_secs(2), async {
            loop {
                match upstream.read(&mut input).await {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(error) if error.kind() == ErrorKind::ConnectionReset => break,
                    Err(error) => panic!("upstream read: {error}"),
                }
            }
        })
        .await
        .unwrap();
    }
}
