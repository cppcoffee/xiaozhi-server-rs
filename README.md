# xiaozhi-server-rs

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

## 4. 出问题先看这里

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

## 5. 代码在哪

| 路径 | 干什么 |
|---|---|
| `src/main.rs`、`src/lib.rs` | 入口和路由（OTA / WebSocket / 配置页） |
| `src/session/` | 连接生命周期、VAD 音频输入、对话回合、TTS 推流 |
| `src/asr/`、`src/tts/`、`src/llm.rs` | 豆包 ASR、TTS 和方舟 LLM 客户端 |
| `src/mcp/` | 设备 MCP 客户端、工具发现、只读数据校验 |
| `src/config.rs`、`src/webcfg.rs` | TOML 配置加载和本机配置页 |
| `src/audio.rs`、`src/vad.rs`、`src/protocol.rs`、`src/ota.rs` | Opus 编解码、能量 VAD、小智协议、OTA |
