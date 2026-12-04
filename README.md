# xiaozhi-server-rs

简体中文 | [English](README.en.md)

小智 ESP32 的 Rust 服务端。ASR / LLM / TTS 全部走云端接口（豆包 + 火山方舟），本地不跑模型，一台机器就能起。

## 1. 开始前装好这些

- Rust 1.88+
- Opus 开发库（`audiopus` 会自己编，编不过再装）
  - Ubuntu/Debian：`sudo apt install libopus-dev cmake build-essential`
  - macOS：`brew install opus cmake`

## 2. 跑起来（三步）

```bash
cp -n config.example.toml config.local.toml   # 1. 复制配置
cargo build --release                          # 2. 编译
./target/release/xiaozhi-server-rs -c config.local.toml   # 3. 启动
```

第 1 步之后先填三个凭证，否则请求会 401：

| 配置项 | 填什么 | 去哪拿 |
|---|---|---|
| `llm.api_key`、`llm.model` | 方舟 API Key + 推理接入点 ID（`ep-xxxx`） | [方舟控制台](https://console.volcengine.com/ark) |
| `speech.api_key` | 豆包语音项目 API Key（ASR 和 TTS 共用一把） | [豆包语音控制台](https://console.volcengine.com/speech/app) |
| `tts.voice` | 音色 ID，示例 `zh_female_xiaohe_uranus_bigtts` | 同上 |

没有 `[speech].api_key` 时，也可以用旧的 `[asr]` / `[tts]` 里的 `appid` + `access_token`。

启动后开两个端口：`8000`（OTA + 配置页）、`26003`（设备音频 WebSocket）。

## 3. 接设备和调参

- **设备**：固件 OTA 地址填 `http://<服务器局域网IP>:8000/xiaozhi/ota/`，设备自己会拿到 `ws://<IP>:26003/xiaozhi/v1/`。
- **网页调参**：本机浏览器打开 `http://127.0.0.1:8000/config`，改完点保存即可校验并热更新（只允许本机访问；改端口要重启）。

常改的几个（其余都有默认值）：

```toml
[server]
http_port = 8000           # OTA + 配置页
ws_port   = 26003          # 设备 WebSocket

[vad]
rms_threshold = 500        # 说话门限：太吵听不清就调高，说话没反应就调低
start_frames  = 2          # 连续几帧有声音算开口（60ms/帧）
end_frames    = 6          # 静音几帧算说完了（约 360ms）

[log]
level = "info"             # trace / debug / info / warn / error
dir   = "logs"
```

## 4. 音乐接口（默认 HTTP 8000）

设备不需要额外的语音会话就能点播本地音乐。服务端扫描 `[music].dir`，把 MP3/WAV/FLAC（源采样率 8–192 kHz）解码成单声道 Opus 流。

```toml
[music]
dir = "./music" # 相对服务端启动目录，递归扫描；目录不存在时返回空列表
```

```bash
curl -s http://127.0.0.1:8000/xiaozhi/music/list
curl -G --data-urlencode 'id=中秋月.mp3' -o song.bin \
  http://127.0.0.1:8000/xiaozhi/music/play
```

列表的 `songs[].id` 是相对曲库的路径，播放时传入该值。音频固定为 **16 kHz、单声道、60 ms/帧**，响应头 `X-Audio-Sample-Rate`、`X-Audio-Channels`、`X-Audio-Frame-Duration-Ms` 也会注明。主体为连续的 `[u16 大端长度][Opus 包]`，与 HTTP chunk 不一一对应，也不是 Ogg。客户端按 I²S 播放速度读取，不需要缓存整首歌；服务端不会在帧之间等待。最多同时转码四首，其他播放请求返回 `503`。音乐接口没有单独鉴权，仅在可信局域网使用。

不传参数的 `/xiaozhi/music/list` 仍返回完整曲库。固件顺序播放用 `?index=0` 开始（从 0 计数）：`songs` 最多包含一首可传给设备的歌曲，`next_index` 是下次请求的位置，到末尾会回到 `0`。没有可选歌曲时返回空数组和 `next_index: null`。请先更新服务端，再更新固件。

支持指定歌曲 ID 的固件会让 AI 同时看到服务端工具 `music_search`：`{"query":"中秋月"}` 按歌名查询（精确匹配优先），`{"random":true}` 从曲库选一首，`{}` 最多列出 8 首。查歌不会播放。需要播放时，AI 把返回的 `id` 传给 `self_audio_speaker_play_music`；无参数仍顺序播放一首。音乐只在用户请求且当前语音回复结束后播放；同一回合改选时，只播放最后一次成功安排的曲目，不会自动连播。检索与 HTTP 播放使用同一 `[music].dir`，不新增公开接口或配置项。

### 网络电台（可选）

在服务端安装 FFmpeg（`ffmpeg` 需在 `PATH` 中），然后在服务器当前使用的 TOML 中加入电台名称和**直连流地址**，例如：

```toml
[music.stations]
"新闻广播" = "https://example.com/live.m3u8" # 示例地址，换成实际电台流
```

更新固件后，可说「播放新闻广播」「随机放个电台」或「有哪些电台」。AI 用 `music_search` 的 `source="radio"` 查找配置中的电台，再用原播放工具提交 `radio://电台名`，例如 `radio://新闻广播`。曲库列表和无参数顺序播放仍只包含本地歌曲。服务端不会返回电台的上游 URL，也不接受 AI 提交任意地址。电台持续播放到用户唤醒打断、断网或上游结束；歌曲和电台共用四路转码上限。没有配置电台时不需要安装 FFmpeg，也不影响本地音乐。

## 5. 出问题先看这里

```bash
cargo test --locked     # 跑测试

# 手测 OTA 接口
curl -s -X POST http://127.0.0.1:8000/xiaozhi/ota/ \
  -H "Host: 192.168.1.100:8000" -H "device-id: aa:bb:cc:dd:ee:ff" \
  -H "client-id: test" -H "device-version: 1.0.0" \
  -d '{"board":{"type":"bread-compact-wifi"}}'
```

| 现象 | 先查什么 |
|---|---|
| LLM `401` | `llm.api_key` 对不对、模型开没开通 |
| LLM `404` / model not found | `llm.model` 要填接入点 ID（`ep-xxxxxxxx`），不是模型名 |
| 语音接口 `401` / `45000010` / `45000001` | `speech.api_key` 和对应 ASR/TTS 资源开通状态 |
| 设备说话没反应 | 调低 `vad.rms_threshold`；确认设备 OTA 指向本机 |

## 6. 代码在哪

| 路径 | 干什么 |
|---|---|
| `src/main.rs`、`src/lib.rs` | 入口和路由（OTA / WebSocket / 配置页） |
| `src/session/` | 连接生命周期、VAD 音频输入、对话回合、TTS 推流 |
| `src/asr/`、`src/tts/`、`src/llm.rs` | 豆包 ASR、TTS 和方舟 LLM 客户端 |
| `src/mcp/` | 设备 MCP 客户端、工具发现、只读数据校验 |
| `src/config.rs`、`src/webcfg.rs` | TOML 配置加载和本机配置页 |
| `src/audio.rs`、`src/vad.rs`、`src/protocol.rs`、`src/ota.rs` | Opus 编解码、能量 VAD、小智协议、OTA |
| `src/music.rs` | 本地曲库扫描、MP3/WAV/FLAC 解码与 Opus 分帧推流 |
