use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use futures_util::{future::join_all, StreamExt};
use serde_json::{json, Value};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::config::LlmCfg;
use crate::mcp::{DeviceMcp, ToolTurn, MUSIC_PLAY_ALIAS};
use crate::text::split_sentences_streaming;

pub const MAX_TOOL_ROUNDS: usize = 4;
const MAX_CALLS: usize = 3;
const MAX_TEXT: usize = 64 * 1024;

fn shared_http_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(60))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_nodelay(true)
            .build()
            .expect("build LLM HTTP client")
    })
}

fn apply_low_latency_params(base_url: &str, body: &mut Value) {
    let url = base_url.to_ascii_lowercase();
    if url.contains("volces.com")
        || url.contains("deepseek.com")
        || url.contains("bigmodel.cn")
        || url.contains("moonshot.cn")
    {
        body["thinking"] = json!({"type": "disabled"});
    } else if url.contains("dashscope.aliyuncs.com") {
        body["enable_thinking"] = json!(false);
    }
}

#[derive(Default)]
struct ToolCall {
    id: String,
    name: String,
    arguments: String,
}
impl ToolCall {
    fn message(&self) -> Value {
        json!({"id":self.id, "type":"function", "function":{"name":self.name,"arguments":self.arguments}})
    }
}

#[derive(Default)]
struct Completion {
    text: String,
    calls: BTreeMap<usize, ToolCall>,
    finish: Option<String>,
}
impl Completion {
    fn push(&mut self, value: Value) -> Result<()> {
        ensure!(value.get("error").is_none(), "LLM stream returned an error");
        let Some(choice) = value["choices"].as_array().and_then(|v| v.first()) else {
            return Ok(());
        };
        ensure!(
            choice["index"].as_u64().unwrap_or(0) == 0,
            "unexpected LLM choice index"
        );
        let delta = &choice["delta"];
        ensure!(
            delta.get("function_call").is_none_or(Value::is_null),
            "legacy function_call is not supported"
        );
        if let Some(calls) = delta["tool_calls"].as_array() {
            ensure!(self.finish.is_none(), "tool call after finish_reason");
            for delta in calls {
                let index = delta["index"].as_u64().context("missing tool call index")?;
                ensure!(index < MAX_CALLS as u64, "too many tool calls");
                if let Some(kind) = delta["type"].as_str() {
                    ensure!(kind == "function", "unsupported tool call type");
                }
                let call = self.calls.entry(index as usize).or_default();
                if let Some(id) = delta["id"].as_str() {
                    call.id.push_str(id);
                }
                if let Some(name) = delta["function"]["name"].as_str() {
                    call.name.push_str(name);
                }
                if let Some(args) = delta["function"]["arguments"].as_str() {
                    call.arguments.push_str(args);
                }
                ensure!(
                    call.id.len() <= 128 && call.name.len() <= 128 && call.arguments.len() <= 8192,
                    "tool call too large"
                );
            }
        }
        if let Some(text) = delta["content"].as_str() {
            ensure!(self.finish.is_none(), "content after finish_reason");
            self.text.push_str(text);
            ensure!(self.text.len() <= MAX_TEXT, "LLM text too long");
        }
        if let Some(reason) = choice["finish_reason"].as_str() {
            ensure!(self.finish.is_none(), "duplicate finish_reason");
            self.finish = Some(reason.to_owned());
        }
        Ok(())
    }

    fn validate(&self, ids: &mut HashSet<String>) -> Result<()> {
        match self.finish.as_deref() {
            Some("stop") => ensure!(
                self.calls.is_empty(),
                "tool calls without tool_calls finish_reason"
            ),
            Some("tool_calls") => ensure!(!self.calls.is_empty(), "empty tool_calls completion"),
            _ => bail!("LLM stream incomplete, truncated or filtered"),
        }
        for (index, call) in self.calls.values().enumerate() {
            ensure!(
                self.calls.contains_key(&index),
                "non-contiguous tool call indexes"
            );
            ensure!(
                !call.id.is_empty() && !call.name.is_empty() && ids.insert(call.id.clone()),
                "invalid/duplicate tool call ID"
            );
        }
        Ok(())
    }
}

/// Pull one SSE event out of the buffer: `data:` lines joined, comments/other fields ignored.
// shortcut: an event whose block never ends (no blank line) is dropped; `Completion::validate` then fails loudly instead of answering partially
fn take_sse_event(buf: &mut Vec<u8>) -> Option<String> {
    let mut split: Option<(usize, usize)> = None;
    for sep in [b"\r\n\r\n".as_slice(), b"\n\n".as_slice()] {
        if let Some(i) = buf.windows(sep.len()).position(|w| w == sep) {
            if split.is_none_or(|(start, _)| i < start) {
                split = Some((i, sep.len()));
            }
        }
    }
    let (end, sep_len) = split?;
    let event: Vec<u8> = buf.drain(..end + sep_len).collect();
    Some(
        String::from_utf8_lossy(&event[..end])
            .lines()
            .filter_map(|line| line.strip_prefix("data:"))
            .map(|d| d.strip_prefix(' ').unwrap_or(d))
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

/// Next non-empty SSE `data` payload; `None` at end of stream.
async fn next_sse_data<S>(stream: &mut S, pending: &mut Vec<u8>) -> Result<Option<String>>
where
    S: futures_util::Stream<Item = Result<bytes::Bytes>> + Unpin,
{
    loop {
        while let Some(data) = take_sse_event(pending) {
            if !data.trim().is_empty() {
                return Ok(Some(data));
            }
        }
        match stream.next().await {
            Some(chunk) => pending.extend_from_slice(&chunk?),
            None => return Ok(None),
        }
    }
}

async fn completion(
    client: &reqwest::Client,
    cfg: &LlmCfg,
    messages: &[Value],
    tools: &[Value],
    final_round: bool,
    ids: &mut HashSet<String>,
    stream_tx: Option<&mpsc::Sender<String>>,
    mut pre_emit: Option<&'static str>,
) -> Result<Completion> {
    let mut body = json!({"model":cfg.model, "messages":messages, "stream":true, "temperature":0.7, "max_tokens":1000});
    apply_low_latency_params(&cfg.base_url, &mut body);
    if !tools.is_empty() {
        body["tools"] = json!(tools);
        body["tool_choice"] = json!(if final_round { "none" } else { "auto" });
        body["parallel_tool_calls"] = json!(true);
    }
    let resp = client
        .post(format!(
            "{}/chat/completions",
            cfg.base_url.trim_end_matches('/')
        ))
        .bearer_auth(&cfg.api_key)
        .json(&body)
        .send()
        .await?
        .error_for_status()?;
    // Bound the body before it reaches the SSE parser (including unterminated events).
    let mut bytes = 0usize;
    let stream = resp.bytes_stream().map(move |chunk| -> Result<_> {
        let chunk = chunk?;
        bytes += chunk.len();
        ensure!(bytes <= 1024 * 1024, "LLM stream body too large");
        Ok(chunk)
    });
    let mut stream = stream;
    let mut pending: Vec<u8> = Vec::new();
    let mut result = Completion::default();
    let mut stream_buf = String::new();
    let mut is_first_sentence = true;
    while let Some(data) = next_sse_data(&mut stream, &mut pending).await? {
        if data.trim() == "[DONE]" {
            // Drain the trailing chunked EOF briefly so hyper returns the TLS connection to the pool.
            let _ = tokio::time::timeout(Duration::from_millis(20), async {
                while stream.next().await.is_some() {}
            })
            .await;
            break;
        }
        let prev_len = result.text.len();
        result.push(serde_json::from_str(&data).context("invalid LLM stream JSON")?)?;
        if let Some(tx) = stream_tx {
            if result.calls.is_empty() && result.text.len() > prev_len {
                stream_buf.push_str(&result.text[prev_len..]);
                for sentence in
                    split_sentences_streaming(&mut stream_buf, &mut is_first_sentence, false)
                {
                    if let Some(warning) = pre_emit.take() {
                        let _ = tx.send(warning.to_owned()).await;
                    }
                    if tx.send(sentence).await.is_err() {
                        break;
                    }
                }
            }
        }
    }
    result.validate(ids)?;
    if let Some(tx) = stream_tx {
        if result.calls.is_empty() {
            for sentence in split_sentences_streaming(&mut stream_buf, &mut is_first_sentence, true)
            {
                if let Some(warning) = pre_emit.take() {
                    let _ = tx.send(warning.to_owned()).await;
                }
                let _ = tx.send(sentence).await;
            }
        }
    }
    Ok(result)
}

// Music calls share a single pending selection on the device. Dispatch them in
// LLM index order, not in the order in which asynchronous ID checks finish.
async fn run_tool_calls<Fut>(calls: Vec<(&str, Fut)>) -> Vec<Result<Value>>
where
    Fut: std::future::Future<Output = Result<Value>>,
{
    let mut results = Vec::new();
    results.resize_with(calls.len(), || None);
    let mut music = Vec::new();
    let mut other = Vec::new();
    for ((name, call), result) in calls.into_iter().zip(&mut results) {
        let write_result = async move { *result = Some(call.await) };
        if name == MUSIC_PLAY_ALIAS {
            music.push(write_result);
        } else {
            other.push(write_result);
        }
    }
    let ordered = async {
        for call in music {
            call.await;
        }
    };
    tokio::join!(ordered, join_all(other));
    results
        .into_iter()
        .map(|result| result.expect("tool call completed"))
        .collect()
}

/// OpenAI-compatible streaming tool loop.
/// Returns final speech text and the complete assistant/tool history together.
#[allow(dead_code)]
pub async fn chat_stream(
    cfg: &LlmCfg,
    messages: Vec<Value>,
    device: Arc<DeviceMcp>,
    cancel: CancellationToken,
) -> Result<(String, Vec<Value>)> {
    chat_stream_sentences(cfg, messages, device, cancel, None).await
}

/// Streaming chat with tool loop: once it is clear there are no unavailable readings and this is not a tool-call delta, emit sentences to `sentence_tx` while generating.
pub async fn chat_stream_sentences(
    cfg: &LlmCfg,
    mut messages: Vec<Value>,
    device: Arc<DeviceMcp>,
    cancel: CancellationToken,
    sentence_tx: Option<mpsc::Sender<String>>,
) -> Result<(String, Vec<Value>)> {
    let mut turn = ToolTurn::new(&mut messages);
    let initial_len = messages.len();
    let run = async {
        let client = shared_http_client();
        let tools = device.llm_tools(&cancel).await;
        let mut ids = HashSet::new();
        for round in 0..=MAX_TOOL_ROUNDS {
            let can_stream = !turn.has_unavailable();
            let live_tx = if can_stream {
                sentence_tx.as_ref()
            } else {
                None
            };
            let response = completion(
                client,
                cfg,
                &messages,
                &tools,
                round == MAX_TOOL_ROUNDS,
                &mut ids,
                live_tx,
                if can_stream {
                    turn.cache_warning()
                } else {
                    None
                },
            )
            .await?;
            if response.calls.is_empty() {
                ensure!(!response.text.trim().is_empty(), "LLM returned no answer");
                let text = turn.answer(response.text);
                if !can_stream {
                    if let Some(tx) = &sentence_tx {
                        let mut buf = text.clone();
                        let mut is_first = true;
                        for sentence in split_sentences_streaming(&mut buf, &mut is_first, true) {
                            let _ = tx.send(sentence).await;
                        }
                    }
                }
                messages.push(json!({"role":"assistant", "content":text}));
                return Ok((text, messages.split_off(initial_len)));
            }
            ensure!(round < MAX_TOOL_ROUNDS, "LLM tool round limit exceeded");
            messages.push(json!({"role":"assistant", "content":null,
                "tool_calls":response.calls.values().map(ToolCall::message).collect::<Vec<_>>() }));
            let calls = response
                .calls
                .values()
                .map(|call| {
                    (
                        call.name.as_str(),
                        device.call(&call.name, &call.arguments, &cancel),
                    )
                })
                .collect();
            let outcomes = run_tool_calls(calls).await;
            for (call, outcome) in response.calls.into_values().zip(outcomes) {
                let content = turn.record_result(&call.name, outcome);
                messages.push(json!({"role":"tool", "tool_call_id":call.id, "content":content}));
            }
        }
        unreachable!()
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => bail!("turn cancelled"),
        result = run => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn completion_streams_sse_from_one_body() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = socket.read(&mut buf).await.unwrap();
            let body = concat!(
                "data: {\"choices\":[{\"delta\":{\"content\":\"你好\"}}]}\n\n",
                "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n"
            );
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\n\r\n",
                body.len()
            );
            socket.write_all(head.as_bytes()).await.unwrap();
            socket.write_all(body.as_bytes()).await.unwrap();
        });
        let cfg = LlmCfg {
            base_url: format!("http://{addr}"),
            api_key: "k".into(),
            model: "m".into(),
            prompt: String::new(),
        };
        let mut ids = HashSet::new();
        let done = completion(
            shared_http_client(),
            &cfg,
            &[],
            &[],
            false,
            &mut ids,
            None,
            None,
        )
        .await
        .unwrap();
        assert_eq!(done.text, "你好");
    }

    #[tokio::test]
    async fn music_keeps_request_order_without_blocking_other_tools() {
        use std::cell::Cell;
        use tokio::sync::Notify;

        let first_started = &Notify::new();
        let read_finished = &Notify::new();
        let pending = &Cell::new(None);
        let invoke = |id| async move {
            match id {
                "first" => {
                    first_started.notify_one();
                    read_finished.notified().await;
                    assert!(pending.replace(Some("first")).is_none());
                }
                "read" => {
                    first_started.notified().await;
                    assert!(pending.get().is_none());
                    read_finished.notify_one();
                }
                "second" => assert_eq!(pending.replace(Some("second")), Some("first")),
                _ => unreachable!(),
            }
            Ok(json!(id))
        };
        let calls = vec![
            (MUSIC_PLAY_ALIAS, invoke("first")),
            ("get_current_time", invoke("read")),
            (MUSIC_PLAY_ALIAS, invoke("second")),
        ];
        let outcomes = tokio::time::timeout(Duration::from_secs(2), run_tool_calls(calls))
            .await
            .unwrap();
        assert_eq!(pending.get(), Some("second"));
        assert_eq!(
            outcomes.into_iter().collect::<Result<Vec<_>>>().unwrap(),
            [json!("first"), json!("read"), json!("second")],
        );
    }

    #[tokio::test]
    async fn rejected_replacement_keeps_the_last_accepted_song() {
        use std::cell::Cell;

        let pending = &Cell::new(None);
        let play = |id| async move {
            ensure!(id != "missing", "bad ID");
            pending.set(Some(id));
            Ok(json!(id))
        };
        let results = run_tool_calls(vec![
            (MUSIC_PLAY_ALIAS, play("old")),
            (MUSIC_PLAY_ALIAS, play("missing")),
        ])
        .await;
        assert_eq!(pending.get(), Some("old"));
        assert_eq!(results[0].as_ref().unwrap(), &json!("old"));
        assert!(results[1].is_err());
    }

    #[test]
    fn sse_events_fragment_across_chunks() {
        let mut buf: Vec<u8> = Vec::new();
        assert_eq!(take_sse_event(&mut buf), None);
        buf.extend_from_slice(b": ping\n\ndata: {\"a\"");
        assert_eq!(take_sse_event(&mut buf).as_deref(), Some(""));
        assert_eq!(take_sse_event(&mut buf), None);
        buf.extend_from_slice(b":1}\r\n\r\ndata: x\ndata: y\n\n");
        assert_eq!(take_sse_event(&mut buf).as_deref(), Some("{\"a\":1}"));
        assert_eq!(take_sse_event(&mut buf).as_deref(), Some("x\ny"));
        assert_eq!(take_sse_event(&mut buf), None);
    }

    #[test]
    fn fragmented_parallel_calls_and_unicode() {
        let mut c = Completion::default();
        c.push(json!({"choices":[{"delta":{"content":"先别说。", "tool_calls":[
            {"index":1,"id":"b","type":"function","function":{"name":"get_sensor_","arguments":"{"}},
            {"index":0,"id":"a","type":"function","function":{"name":"get_current_time","arguments":"{}"}}
        ]}}]})).unwrap();
        c.push(json!({"choices":[{"delta":{"tool_calls":[{"index":1,"function":{"name":"reading","arguments":"}"}}]},"finish_reason":"tool_calls"}]})).unwrap();
        c.validate(&mut HashSet::new()).unwrap();
        assert_eq!(c.calls[&1].name, "get_sensor_reading");
        assert_eq!(c.calls[&1].arguments, "{}");
    }

    #[test]
    fn null_legacy_field_is_allowed_with_text_and_tool_calls() {
        let mut text = Completion::default();
        text.push(json!({"choices":[{"delta":{"content":"你好", "function_call":null},"finish_reason":"stop"}]})).unwrap();
        text.validate(&mut HashSet::new()).unwrap();
        assert_eq!(text.text, "你好");
        let mut tool = Completion::default();
        tool.push(json!({"choices":[{"delta":{"function_call":null,"tool_calls":[
            {"index":0,"id":"t1","type":"function","function":{"name":"get_current_time","arguments":"{}"}}
        ]},"finish_reason":"tool_calls"}]})).unwrap();
        tool.validate(&mut HashSet::new()).unwrap();
        assert_eq!(tool.calls[&0].name, "get_current_time");
        for legacy in [json!({}), json!("bad"), json!(false)] {
            assert!(Completion::default()
                .push(json!({"choices":[{"delta":{"function_call":legacy}}]}))
                .is_err());
        }
    }

    #[test]
    fn rejects_truncation_duplicate_ids_limits_and_legacy_calls() {
        let mut c = Completion::default();
        assert!(c.validate(&mut HashSet::new()).is_err());
        assert!(c
            .push(json!({"choices":[{"delta":{"function_call":{}}}]}))
            .is_err());
        assert!(c
            .push(json!({"choices":[{"delta":{"tool_calls":[{"index":3}]}}]}))
            .is_err());
        let mut c = Completion::default();
        c.push(json!({"choices":[{"delta":{"tool_calls":[
            {"index":0,"id":"a","function":{"name":"a"}}, {"index":1,"id":"a","function":{"name":"b"}}
        ]},"finish_reason":"tool_calls"}]})).unwrap();
        assert!(c.validate(&mut HashSet::new()).is_err());
    }
}
