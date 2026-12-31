# Cursor BYOK 架构与执行流程

本文描述仓库分层、模块职责、所有权边界、持久化与主执行链路。

---

## 1. 工作区总览

```text
cursor-byok/
├── Cargo.toml                           # Workspace 根配置（3 个成员，dev/test 开启增量编译）
├── protocols/cursor/                    # Cursor Protobuf 协议定义（3 个）
│   ├── inference_v1.proto               # Cursor 3.35.11 RunInference 双向流协议（local_loop）
│   ├── agent_v1.proto                   # 完整编译为 Rust 类型的 Agent 协议
│   └── aiserver_v1.proto                # 构建期契约校验的 Bidi / Commit / Account 协议
├── crates/
│   └── cursor-proto/                    # 独立 Protobuf 代码生成与契约校验 crate
├── server/                              # 核心代理与 BYOK 执行引擎
│   ├── src/                             # 服务端业务源码与单元测试
│   ├── tests/                           # 集成测试（commit_message/external_api/knowledge_rules）
│   ├── migrations/                      # 有序 SQLx SQLite 迁移（0001–0011）
│   └── prompt/cursor/commit/            # 内置 Commit Message 中英文 Prompt 模板
└── apps/desktop/                        # 桌面控制台与本地壳层
    ├── src/                             # React/Vite 控制台
    └── src-tauri/src/                   # Tauri 壳、托盘、自动更新、内嵌 server 生命周期
```

---

## 2. 服务端模块树（`server/src/`）

```text
server/src/
├── (root: app/config/error/lib/network) # 依赖组装、配置、错误类型与出站 HTTP 客户端池
├── bin/cursor-server.rs                 # 独立服务端入口
├── local_app/                           # MITM 代理、本地 CA 管理、Cursor 配置接管与释放锁
│   ├── proxy.rs                         # RunInference 在此直连/拦截（绕开 hudsucker HTTP/1.1 降级）
│   ├── settings.rs                      # 仅管理 proxyUrl 等必要项（不再强制 disableHttp2）
│   └── ca/                              # 跨平台自签 CA 生成与信任检查
├── api/                                 # HTTP 入口层
│   ├── cursor/                          # Cursor RPC 路由与上游转发
│   │   ├── routes.rs                    # 全仓唯一的 Cursor RPC 路径真相源（handlers 与 MITM 共用）
│   │   ├── handlers.rs                  # Axum 路由装配与 RunInferenceSSE / BidiAppend 桥接
│   │   ├── bidi.rs                      # BidiAppend 请求载荷解包（仅服务 http1_sse 桥）
│   │   └── proxy.rs                     # 上游 Cursor 转发（仅 connect 失败重试 1 次）与 hop-by-hop 清洗
│   └── byok/                            # 对外 OpenAI Chat/Responses & Anthropic 兼容 API + 原生透传
├── control/                             # 桌面控制台 `/__byok-api__/api/*`（CORS 仅限本机回环）
├── cursor/                              # Cursor 3.35+ 协议与服务层
│   ├── state.rs                         # 最小 CursorState（store/provider/web_cache/run_inference）
│   ├── inference/                       # RunInference 核心（codec/translate/service）
│   ├── protocol/                        # Connect 帧编解码与 `cursor-proto` 重导出
│   └── services/                        # 模型目录、账号/配额、Commit、Tab、知识库、观测
├── provider/                            # OpenAI Chat/Responses & Anthropic 适配、路由与 CallRecorder
├── model/                               # 规范消息、投影、定价、token 格式化与配置模型
├── search/                              # 读取已有 WebCache，按修改时间清理 .txt 文件（100 文件 / 32 MB / 7 天）
└── store/                               # SQLite 持久化与 7 天明细自动裁剪
```

> 说明：已移除旧版 `RunSSE` / `BidiAppend` agent-loop 模块（`cursor/{tools,conversation,compile,checkpoint,transport,prompting}`、`src/run/`、`services/{blob_sync,context_sync,compatibility,analytics,server_config,usage}`、`api/cursor/{run_sse,bugbot_fallback}`、未引用的 `search/{catalog,engine,federation,fetch}` 及旧 Prompt 资产），当前仅面向 Cursor 3.35+ `local_loop`（`RunInference`）。

---

## 3. 主执行路径与数据流

```text
Cursor IDE (3.35+ local_loop / managed-local)
   │  (HTTPS HTTP/2 via local CA)
   ▼
local_app/proxy (CursorRelay)
   ├── POST /aiserver.v1.InferenceService/RunInference
   │     ▼  （在 handle_request 内直接处理，避免 hudsucker 将请求降级为 HTTP/1.1）
   │   cursor/inference/service (RunInferenceService)
   │     ├── 仅匹配合成 model_hash ──▶ 命中 BYOK 模型：
   │     │     1) ConnectFrameDecoder 解帧（支持 flags=0 与 gzip flags=1）
   │     │     2) 单 writer 任务保证 ServerMessage.seq 严格递增
   │     │     3) RunReady（关闭 delta/压缩/遥测；prompt_version="latest", persona="anonymous",
   │     │        不回填 effort_level 避免触发客户端提示词注入，6 模式含 triage 与 SwitchMode）
   │     │     4) 回显 InvocationIdInfo（避免客户端随机 UUID 报 mismatch）
   │     │     5) translate::to_model_invocation → provider::router 流式调用
   │     │        (CallRecorder + CancelOnDrop 记录 Token/缓存/耗时；支持 CancelInvocation 立即中断)
   │     │     6) ResponseTranslator 累积流式工具参数并在 ToolCallEnd / Done 完整发出
   │     └── 未命中 BYOK 模型 ──▶ HTTP/2 透传至 api2.cursor.sh（保留缓冲余量与 hop-by-hop 清洗）
   │
   ├── http1_sse 兼容路径（若客户端降级到 HTTP/1.1）
   │     ▼
   │   api/cursor/{handlers, bidi} ──▶ RunInferenceService.{try_start_bidi_append, take_sse_route}
   │     （按 request_id 决定归属，等待超时转官方，活动流保留归属直到关闭）
   │
   └── 其他 Cursor RPC（查 api/cursor/routes 单一真相源）
         ├── model_catalog（AvailableModels / GetUsableModels：上游缓存兜底 + 注入 BYOK model_hash）
         ├── account / entitlement / knowledge / commit_message / tab
         └── 未改写接口（含 BootstrapStatsig / GetServerConfig）直连 api2.cursor.sh
```

---

## 4. 关键不变量与边界

1. **只接管 `local_loop` 推理流**：不再篡改 `BootstrapStatsig`、`GetServerConfig` 或 `cursor.general.disableHttp2`，保持 Cursor 原生 `managed-local` / `local_loop`、HTTP/2 传输与官方账号状态不变。
2. **仅按 `model_hash` 路由 BYOK**：`AvailableModels` / `GetUsableModels` 为 BYOK 模型发布合成 `model_hash`，`RunInferenceService::find_byok_model` 仅匹配 `model_hash`，防止劫持同名的官方模型。
3. **单 writer 严格有序 `seq` 与工具调用完整性**：每个会话由单一 `run_server_writer` 任务分配严格递增 `seq`；`ResponseTranslator` 在 `ToolCallArgumentsDelta` 中保持 `tool_name=""`（供 Cursor 识别为 `tool-call-delta`），在 `ToolCallEnd` 或 `Done` 时输出完整 JSON 参数；`textPart.isFinal: true` 仅在 `FinishReason::Stop` 发送。
4. **数据库 schema**：已应用的 migration 不得改写；`0011_drop_legacy_agent_tables.sql` 删除旧 agent 表并清理孤儿 blob。
5. **存储自动瘦身**：`app.rs` 启动 15 秒后及每 24 小时后台调用 `Store::prune_expired_details(7)` 与 `WebCache::prune()`，保留 `llm_calls` 摘要统计与模型配置。
6. **控制面安全边界**：`/__byok-api__/api/*` 的 CORS 严格限定本机回环来源（`localhost`、`127.0.0.1`、`::1`、`tauri://localhost`）。
7. **防 `AppTranslocation` 自启污染**：桌面端检测到从 macOS `/AppTranslocation/` 运行时自动禁用登录项自启。
