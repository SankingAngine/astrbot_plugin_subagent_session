# SubAgent Session Keeper

让 AstrBot 子代理在同一会话内持续复用工作上下文，而不是每次 `transfer_to_*` 都开全新会话。

## 解决的问题

AstrBot 子代理编排功能默认行为：每次主 Agent 调用 `transfer_to_<name>` 时，子代理都以**全新上下文窗口**启动。这意味着子代理不记得上一轮自己做过什么、查过什么、得出了什么中间结论。

本插件在子代理调用前后注入/捕获对话历史，使子代理能在同一会话内持续复用上下文，直到：

- 上下文超过配置的轮数/token 阈值（自动修剪旧消息）
- 会话空闲超过超时时间（自动过期清除）
- 主会话结束

**v1.2.0 新增**：任务状态机。每次子代理调用都会被追踪（pending→running→completed/failed）。如果会话在子代理未完成时中断，下次调用子代理时会自动注入未完成任务警告，防止任务无声丢失。

## 安装

1. 将 `astrbot_plugin_subagent_session` 目录放入 AstrBot 的 `data/plugins/` 目录
2. 在 WebUI → 插件管理 → 安装插件
3. 启用插件

## 配置

在 WebUI 插件配置面板中调整以下参数：

| 配置项 | 默认值 | 说明 |
|--------|--------|------|
| `enabled` | `true` | 是否启用上下文复用 |
| `max_stored_turns` | `10` | 最多保留多少轮对话。设为 0 不限制轮数 |
| `session_timeout_minutes` | `60` | 无活动后多久自动清除（分钟），默认 1 小时。设为 0 永不超时 |
| `prune_threshold_tokens` | `8000` | 上下文 token 估算超过此值自动修剪。设为 0 不限制 |
| `persist_to_disk` | `true` | 是否持久化到磁盘。启用后重启 AstrBot 不丢失上下文 |
| `task_tracking` | `true` | **v1.2.0 新增**。是否启用任务状态追踪。开启后每次子代理调用记录状态，会话中断后自动检测未完成任务 |
| `compact_on_prune` | `false` | 修剪时是否用 LLM 生成压缩摘要（暂未实现） |
| `debug_log` | `false` | 是否输出详细调试日志 |

## 工作原理

```
主 Agent 调用 transfer_to_writer("写文档")
    ↓
[插件拦截] 查找 (session_123, writer) 的历史上下文
    ↓
[任务追踪 v1.2.0] 创建任务记录 → status: running
    ↓
[未完成任务检测 v1.2.0] 扫描上次会话的 pending 任务 → 如有则警告注入
    ↓ 有历史?
    → 是：注入历史对话 + 未完成任务警告 + 新任务
    → 否：仅新任务（与默认行为一致）
    ↓
子代理执行（带着完整历史上下文）
    ↓
[插件捕获] 保存子代理完整对话历史到磁盘
[任务追踪 v1.2.0] 更新任务状态 → completed / failed
    ↓
返回结果给主 Agent

—— 下次再调 transfer_to_writer ——
    ↓
[插件拦截] 从磁盘加载历史上下文，注入 ✓
```

## 存储说明

### 上下文（v1.1.0）

上下文以 JSON 文件存储在 `data/subagent_sessions/sessions/` 下，目录结构：

```
sessions/
  ├─ {umo_hash_1}/
  │   ├─ {agent_hash_a}.json
  │   └─ {agent_hash_b}.json
  └─ {umo_hash_2}/
      └─ {agent_hash_c}.json
```

### 任务状态（v1.2.0）

任务状态以 JSON 文件存储在 `data/subagent_sessions/tasks/` 下：

```
tasks/
  ├─ {umo_hash_1}.json   → {"tasks": {"task_id": {"status": "completed", ...}}}
  └─ {umo_hash_2}.json
```

- 每个 `(session_id, subagent_name)` 对应一个独立 JSON 文件（上下文）
- 每个 session_id 一个任务文件（任务状态）
- 使用原子写入（先写 `.tmp`，再 `os.replace`），防止写入中断导致数据损坏
- per-UMO 异步锁保护并发访问
- 重启 AstrBot 后自动从磁盘恢复上下文，启动时扫描并告警未完成任务

## 注意事项

- 后台任务（`background_task=true`）不启用上下文复用和任务追踪
- 修剪旧消息时优先保留最近的对话轮次
- Token 估算使用简易算法（~3 chars/token），不是精确计数
- 插件卸载时**不删除**磁盘文件（下次启用后自动恢复），仅清理内存锁
- 上下文不会污染主 Agent——注入仅限于子代理的独立上下文窗口
- **任务状态追踪（v1.2.0）**：子代理执行过程中如果会话异常中断，任务状态保留为 `running`。下次同一会话调用任意子代理时，会自动向子代理上下文注入未完成任务警告消息

## 版本历史

### v1.2.0 (2026-06-13)

- 新增任务状态机（`TaskStateManager`）：追踪每个子代理调用（pending→running→completed/failed）
- 会话中断检测：启动时扫描未完成任务并告警
- 未完成任务注入：下次同一会话调用子代理时自动注入警告消息
- 新增 `task_tracking` 配置项
- 任务存储目录：`data/subagent_sessions/tasks/`

### v1.1.0 (2026-06-12)

- 支持磁盘持久化（重启不丢失）
- per-UMO 异步并发锁保护
- 原子写入防止数据损坏
- 配置项 `session_ttl_seconds` → `session_timeout_minutes`（兼容旧配置）
- 新增 `persist_to_disk` 配置项

### v1.0.0 (2026-06-12)

- 初始版本
- 基于 monkey-patch 的上下文注入与捕获
- 可配置的轮数/Token/TTL 修剪策略
- 支持调试日志
