# Cursor BYOK 架构与执行流程

本文按当前工作区实测源码描述仓库分层、模块职责、所有权边界、持久化与主执行链路。统计口径（2026-12-21 实测）：物理行数（`wc -l` 语义），包含空行、注释与模块内测试，排除 `target/`、`dist/`、`node_modules/` 与 `OUT_DIR` 生成代码。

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
│   └── cursor-proto/                    # 3 文件，183 行（.rs/.toml）；独立 Protobuf 代码生成与契约校验 crate
├── server/                              # 核心代理与 BYOK 执行引擎
│   ├── src/                             # 95 文件，24,199 行；服务端业务源码与单元测试
│   ├── tests/                           # 5 文件，1,467 行；集成测试（commit_message/external_api/knowledge_rules）
│   ├── migrations/                      # 10 文件，618 行；有序 SQLx SQLite 迁移（0001–0010）
│   └── prompt/cursor/commit/            # 2 文件，132 行；内置 Commit Message 中英文 Prompt 模板
└── apps/desktop/                        # 桌面控制台与本地壳层
    ├── src/                             # 83 文件，14,492 行（.ts/.tsx/.css/.json）；React/Vite 控制台
    └── src-tauri/src/                   # 10 文件，1,269 行；Tauri 壳、托盘、自动更新、内嵌 server 生命周期
```

---

## 2. 服务端模块树（`server/src/`，95 文件，24,199 行）

```text
server/src/
├── (root: app/config/error/lib/network) # 5 文件，841 行；依赖组装、配置、错误类型与出站 HTTP 客户端池
├── bin/cursor-server.rs                 # 1 文件，23 行；独立服务端入口
├── local_app/                           # 7 文件，1,253 行；MITM 代理、本地 CA 管理、Cursor 配置接管与释放锁
│   ├── proxy.rs                         # RunInference 在此直连/拦截（绕开 hudsucker HTTP/1.1 降级）
│   ├── settings.rs                      # 仅管理 proxyUrl 等必要项（不再强制 disableHttp2）
│   └── ca/                              # 2 文件，321 行；跨平台自签 CA 生成与信任检查
├── api/                                 # 12 文件，2,269 行；HTTP 入口层
│   ├── cursor/                          # 5 文件，699 行；Cursor RPC 路由与上游转发
│   │   ├── routes.rs                    # 全仓唯一的 Cursor RPC 路径真相源（handlers 与 MITM 共用）
│   │   ├── handlers.rs                  # Axum 路由装配与 RunInferenceSSE / BidiAppend 桥接
│   │   ├── bidi.rs                      # BidiAppend 请求载荷解包（仅服务 http1_sse 桥）
│   │   └── proxy.rs                     # 上游 Cursor 转发（仅 connect 失败重试 1 次）与 hop-by-hop 清洗
│   └── byok/                            # 5 文件，1,556 行；对外 OpenAI Chat/Responses & Anthropic 兼容 API + 原生透传
├── control/                             # 7 文件，1,679 行；桌面控制台 `/__byok-api__/api/*`（CORS 仅限本机回环）
├── cursor/                              # 21 文件，6,494 行；Cursor 3.35+ 协议与服务层
│   ├── state.rs                         # 1 文件，46 行；最小 CursorState（store/provider/web_cache/run_inference）
│   ├── inference/                       # 4 文件，2,539 行；RunInference 核心（codec/translate/service）
│   ├── protocol/                        # 3 文件，171 行；Connect 帧编解码与 `cursor-proto` 重导出
│   └── services/                        # 12 文件，3,730 行；模型目录、账号/配额、Commit、Tab、知识库、观测
├── provider/                            # 10 文件，3,708 行；OpenAI Chat/Responses & Anthropic 适配、路由与 CallRecorder
├── model/                               # 11 文件，1,473 行；规范消息、投影、定价、token 格式化与配置模型
├── search/                              # 2 文件，221 行；有上限 LRU WebCache（100 文件 / 32 MB / 7 天）
└── store/                               # 19 文件，6,238 行；SQLite 持久化、CheckpointCache 与 7 天明细自动裁剪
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
   │     │        effort_level 按 Cursor 白名单过滤）
   │     │     4) 回显 InvocationIdInfo（避免客户端随机 UUID 报 mismatch）
   │     │     5) translate::to_model_invocation → provider::router 流式调用
   │     │        (CallRecorder + CancelOnDrop 记录 Token/缓存/耗时；支持 CancelInvocation 立即中断)
   │     │     6) ResponseTranslator 累积流式工具参数并在 ToolCallEnd / Done 完整发出
   │     └── 未命中 BYOK 模型 ──▶ HTTP/2 透传至 api2.cursor.sh（保留缓冲余量与 hop-by-hop 清洗）
   │
   ├── http1_sse 兼容路径（若客户端降级到 HTTP/1.1）
   │     ▼
   │   api/cursor/{handlers, bidi} ──▶ RunInferenceService.{try_start_bidi_append, take_sse_stream}
   │     （SseSession::Upstream 超过 30s 自动清理，防泄漏）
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
4. **数据库 schema 兼容**：删除旧运行时模块时不改动 `server/migrations/` 和 `server/src/store/` 既有表结构，确保历史 `cursor-byok.db` 直接可用。
5. **存储自动瘦身**：`app.rs` 启动 15 秒后及每 24 小时后台调用 `Store::prune_expired_details(7)` 与 `WebCache::prune()`，保留 `llm_calls` 摘要统计与模型配置。
6. **控制面安全边界**：`/__byok-api__/api/*` 的 CORS 严格限定本机回环来源（`localhost`、`127.0.0.1`、`::1`、`tauri://localhost`）。
7. **防 `AppTranslocation` 自启污染**：桌面端检测到从 macOS `/AppTranslocation/` 运行时自动禁用登录项自启。
