# Cursor BYOK 架构与执行流程

本文按当前工作区实测源码描述仓库分层、模块职责、所有权边界、持久化与主执行链路。统计口径（2026-12-18 实测）：物理行数（`wc -l`），包含空行、注释与模块内测试，排除 `target/`、`dist/` 与 `OUT_DIR` 生成代码。

---

## 1. 工作区总览

```text
cursor-byok/
├── Cargo.toml                           # Workspace 根配置（3 个成员，dev/test 开启增量编译）
├── protocols/cursor/                    # Cursor Protobuf 协议定义（仅保留有效 2 个）
│   ├── agent_v1.proto                   # 完整编译为 Rust 类型的 Agent 协议
│   └── aiserver_v1.proto                # 构建期契约校验的 Bidi / ErrorDetails / ConversationSummary 协议
├── crates/
│   └── cursor-proto/                    # 2 文件，170 行；独立 Protobuf 代码生成与契约校验 crate
├── server/                              # 核心代理与 BYOK 执行引擎
│   ├── src/                             # 185 文件，46,668 行；服务端业务源码与单元测试
│   ├── tests/                           # 19 文件，12,234 行；端到端集成测试套件
│   ├── migrations/                      # 10 文件，618 行；有序 SQLx SQLite 迁移（0001–0010）
│   └── prompt/cursor/                   # 内置 Cursor 模式 Prompt 模板与工具 Schema
└── apps/desktop/                        # 桌面控制台与本地壳层
    ├── src/                             # 139 文件，18,018 行；React/Vite 控制台（纯 SVG/Canvas 图表，路由级懒加载）
    └── src-tauri/src/                   # 10 文件，1,258 行；Tauri 壳、托盘、自动更新、内嵌 server 生命周期
```

---

## 2. 服务端模块树（`server/src/`，185 文件，46,668 行）

```text
server/src/
├── (root: app/config/error/lib/network) # 5 文件，846 行；依赖组装、配置、错误类型与可复用出站 HTTP 客户端池
├── bin/cursor-server.rs                 # 1 文件，23 行；独立服务端入口
├── local_app/                           # 7 文件，1,227 行；MITM 代理、本地 CA 管理、Cursor 配置接管与释放锁
│   ├── proxy.rs                         # 按 api/cursor/routes 单一路由表决定本地拦截或直连上游
│   └── ca/                              # 2 文件，321 行；跨平台自签 CA 生成与信任检查
├── api/                                 # 16 文件，4,368 行；HTTP 入口层
│   ├── cursor/                          # 9 文件，2,798 行；Cursor RPC 路由与流处理
│   │   ├── routes.rs                    # 全仓唯一的 Cursor RPC 路径真相源（handlers 与 MITM 共用）
│   │   ├── handlers.rs                  # Axum 路由装配与 Run/Bidi 入口
│   │   ├── run_sse.rs / bidi.rs         # RunSSE 下行流与 BidiAppend 上行帧接入
│   │   └── proxy.rs / bugbot_fallback.rs# 上游 Cursor 转发与 Bugbot 配额回退
│   └── byok/                            # 5 文件，1,556 行；对外 OpenAI Chat/Responses & Anthropic 兼容 API + 原生透传
├── control/                             # 7 文件，1,679 行；桌面控制台 `/__byok-api__/api/*`（CORS 仅限本机回环）
├── cursor/                              # Cursor 协议与会话运行层
│   ├── protocol/                        # 5 文件，584 行；Connect 帧编解码与 `cursor-proto` 重导出
│   ├── transport/                       # 7 文件，1,070 行；单请求传输生命周期与背压控制
│   ├── conversation/                    # 8 文件，2,931 行；会话注册表、Actor 与 RunEvent→Cursor 帧投影
│   ├── compile/                         # 8 文件，2,711 行；上下文/规则/图片/模型编译与 Run 准备
│   ├── checkpoint/                      # 13 文件，2,340 行；追加式树状 Checkpoint 编解码（兼容官方协议）、根稳定与恢复
│   ├── prompting/                       # 5 文件，455 行；内置模式 Prompt 与工具集编译
│   ├── tools/                           # 26 文件，6,708 行；工具编解码、调度、结果门控与并发状态
│   └── services/                        # 18 文件，5,000 行；模型目录、账号/配额、Commit、Tab、知识库、Blob/Context 同步、观测
├── run/                                 # 11 文件，3,198 行；通用 Agent Run 状态机、模型循环、重试与双层上下文压缩
├── provider/                            # 10 文件，3,704 行；OpenAI Chat/Responses & Anthropic 适配、路由与 CallRecorder
├── model/                               # 12 文件，1,858 行；规范消息、投影、定价与配置模型
├── search/                              # 6 文件，1,571 行；WebSearch / WebFetch 与有上限 LRU WebCache（100 文件 / 32 MB / 7 天）
└── store/                               # 19 文件，6,382 行；SQLite 持久化、32 槽位不可变 CheckpointCache 与 7 天明细自动裁剪
```

---

## 3. 主执行路径与数据流

```text
Cursor IDE
   │  (HTTPS via local CA)
   ▼
local_app/proxy (CursorRelay)
   ├── 非改写兼容接口（真实账号）──────────────────────────────▶ 直连 api2.cursor.sh
   └── BYOK 路由（查 api/cursor/routes 单一真相源）
         ▼
   api/cursor/{handlers, run_sse, bidi}
         ▼
   cursor/conversation/{registry, runtime, output}
         │  1) compile::prepare():
         │     - 批量事务落库 PreFetchedBlob（1 次 fsync）
         │     - 并发 try_join_all 拉取缺失消息 Blob
         │     - 同步 RequestContext + 合并本地规则
         │     - import_checkpoint 无锁 state_digest 快路径
         ▼
   run/engine (RunEngine)
         │  2) 抢占会话所有权 + 索引查询 latest_context_usage (0–6ms)
         │  3) 命中 Store::CheckpointCache (32 槽位不可变 LRU，免递归 CTE)
         │  4) 超窗或手动压缩走双层策略（Preflight/手动优先 SamePrefix 复用前缀缓存，Overflow 或异常工具调用回退 StrippedFallback）；正常则发起 provider::router 流式调用
         ▼
   provider/{openai_chat, openai_responses, anthropic} ──▶ 上游模型网关（native-tls 兼容旧 TLS 1.2）
         │  - CallRecorder + CancelOnDrop 保障断开/失败必终结状态
         ▼
   tool_round ──▶ cursor/tools ──▶ Cursor 客户端执行 ──▶ 提交新 Checkpoint ──▶ 继续下一轮 cycle
```

---

## 4. 存储、缓存与生命周期关键不变量

1. **前缀缓存稳定与同前缀压缩**：`cursor/checkpoint/roots.rs` 与 `model/project_messages` 保持追加式只读前缀，不改写历史工具结果与系统根消息，实测多轮工具调用 Prompt 缓存命中率可达 **98%–99%**；预检自动压缩与手动压缩先走 `SamePrefix`（保持与主请求完全一致的 `instructions`、`tools`、`reasoning` 与完整未删改消息前缀，仅在尾部追加临时 `compaction:instruction` 用户消息），拿到摘要后再通过 `partition()` 重置 Checkpoint，仅在超窗触发、超窗报错或异常工具调用时回退到 `StrippedFallback`（且路由器对 `compaction=true` 跳过推理参数回填）。
2. **跨模型 Checkpoint 协议兼容**：`cursor/checkpoint/messages/encode.rs` 与 `summary.rs` 严格对齐 Cursor 官方线格式——`Role::System` 编码为纯字符串 `content` 且不附带合成 `id`（符合 `CoreSystemMessage`），`state.summary` 编码为 `aiserver.v1.ConversationSummary` protobuf，`summary_archive.summary_message` 指向 `runtime:summary:*` 根消息，确保同一会话在 BYOK 与 Cursor 官方模型间切换不触发 `Chat history is corrupted`。
3. **不可变 Checkpoint 缓存**：`store/sqlite.rs::CheckpointCache` 缓存最近 32 个已提交 `CheckpointId` 的完整消息列表；因已提交 Checkpoint 严格不可变，读写零一致性风险。
4. **存储自动瘦身**：`app.rs` 启动 15 秒后及每 24 小时后台调用 `Store::prune_expired_details(7)` 与 `WebCache::prune()`：
   - 仅清理超过 7 天的重型明细（`llm_call_requests`、`llm_call_response_chunks`、`cursor_run_traces` 及仅被过期 trace 引用的 `blobs`）；
   - **完整保留** `llm_calls` 摘要行（Token/成本/延迟统计）与所有对话 Checkpoint/消息 Blob。
5. **控制面安全边界**：`/__byok-api__/api/*` 的 CORS 严格限定本机回环来源（`localhost`、`127.0.0.1`、`::1`、`tauri://localhost`）；前端通过同源 HTTP 通信，不暴露第二前端源。
6. **桌面端架构**：Tauri 内嵌 `cursor-server` 并按需创建主 WebView（关闭即销毁，后台驻留托盘）；前端 5 个路由按需懒加载，首页图表采用纯 SVG/Canvas（无 ECharts/ZRender 依赖）。
