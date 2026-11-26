# 基于 HotStuff-rs 的真实区块节点建设计划

## 1. 目标

在现有 `hotstuff_block_rs` 库之上，做成可在多台电脑部署的区块节点，支持：

| 能力 | 说明 |
|------|------|
| 多机启动 | 每台机器跑一个（或多个）Replica |
| 指定通信 IP | 配置本机监听地址与对等节点地址 |
| 自动出块 | 共识驱动 `produce_block` / 投票 / 提交 |
| 发交易接口 | HTTP/RPC 接收交易，进入内存池后打包进块 |
| 新节点同步 | 落后/新上线节点通过 Block Sync 追上已提交链 |

**本仓库当前定位：** 共识与 SMR 库（pluggable Network / KV / App），**没有**现成 TCP 网络、HTTP 交易网关、磁盘 KV 默认实现。真实节点 = **库 + 外围工程**。

---

## 2. 库里已有、可直接复用

| 模块 | 作用 | 对本项目的意义 |
|------|------|----------------|
| `Replica` / `ReplicaSpec` | 启动算法线程（HotStuff + Pacemaker + BlockSync） | 节点进程核心 |
| `App` | `produce_block` / `validate_block` / `validate_block_for_sync` | 业务状态机 + 交易打包 |
| `Network` trait | `send` / `broadcast` / `recv` / 验证者集通知 | **需自实现** 真实 P2P |
| `KVStore` | 持久化 block tree | **需自实现** 磁盘存储（测试里是 `MemDB`） |
| `block_sync` | Advertise / Request / Response | 新节点追块 |
| Listener vs Validator | 非验证者也可复制链 | 只同步、不投票的节点 |

参考实现（进程内假网络）：`tests/common/node.rs`、`tests/common/network.rs`、`tests/common/number_app.rs`、`tests/block_sync_test.rs`。

---

## 3. 总体架构

```text
                    ┌─────────────────────────────────────┐
                    │           Node 进程                  │
                    │                                     │
  客户端 ──HTTP──► │  Tx API  ──►  mempool / tx_queue     │
                    │                  │                  │
                    │                  ▼                  │
                    │            App (业务)                │
                    │                  │                  │
                    │            ReplicaSpec.start()      │
                    │         ┌────────┼────────┐         │
                    │         ▼        ▼        ▼         │
                    │     HotStuff  Pacemaker  BlockSync  │
                    │         │        │        │         │
                    │         └────────┼────────┘         │
                    │                  ▼                  │
                    │         Network (TCP/QUIC)           │
                    │                  │                  │
                    │         KVStore (RocksDB/…)         │
                    └─────────────────────────────────────┘
                                   │
                          多机 P2P（指定 IP:Port）
```

建议工程形态（二选一）：

1. **Workspace 新 crate**：如 `hotstuff-node/`，依赖本库 `hotstuff_block_rs`（推荐，不污染库本身）  
2. **examples/bin**：快速 PoC，功能少时可用  

---

## 4. 分阶段计划

### Phase 0 — 范围与约定（约 0.5 天）

- [ ] 确定：验证者数量（如 4 节点，容忍 1 个拜占庭）
- [ ] 确定：`chain_id`、创世 app state、创世验证者公钥列表
- [ ] 确定：交易模型（可先复用/改造 NumberApp：Increment / SetValidator）
- [ ] 确定：API 形态（建议 REST：`POST /tx`、`GET /state`、`GET /height`）

**交付：** 简短规格（创世文件格式、端口约定）。

---

### Phase 1 — 配置与密钥（约 1 天）

- [ ] 节点配置文件（YAML/TOML），示例：

```toml
chain_id = 1
listen = "0.0.0.0:9000"
http_api = "0.0.0.0:8080"
data_dir = "./data/node0"
keypair_path = "./keys/node0.key"

# 对等节点：公钥 -> 地址（启动时或静态配置）
[[peers]]
pubkey = "base64..."
addr = "192.168.1.11:9000"

[[peers]]
pubkey = "base64..."
addr = "192.168.1.12:9000"
```

- [ ] 创世配置：`genesis.json`（初始 app state + 初始 validator set）
- [ ] 密钥生成工具：`hotstuff-node keygen` → ed25519 密钥对
- [ ] 启动参数：`--config path`；校验本机是否在创世验证者集合中

**交付：** 配置 schema + keygen 子命令 + 样例 `config/node{0,1,2,3}.toml`。

---

### Phase 2 — 持久化 KVStore（约 1–2 天）

- [ ] 实现 `KVStore` / `WriteBatch` / `Snapshot`（推荐 RocksDB 或 sled）
- [ ] 数据目录：`data_dir/block_tree/`
- [ ] 启动时：若目录为空则 `Replica::initialize(...)`；若已有数据则直接打开（崩溃恢复）
- [ ] 与测试 `MemDB` 行为对齐，可用单测对照写读路径

**交付：** `DiskDB`（或等价）crate/模块，节点重启后高度与状态可恢复。

---

### Phase 3 — 真实 Network（核心，约 3–5 天）

实现 `Network` trait，基于 TCP（首版即可）或 QUIC：

| 方法 | 行为 |
|------|------|
| `init_validator_set` | 对验证者建立/保持连接 |
| `update_validator_set` | 增删连接 |
| `broadcast` | 发往所有已连接 peer（**含 Listener**，便于同步节点收块） |
| `send` | 发往指定 `VerifyingKey` |
| `recv` | 非阻塞取消息（内部队列 + 读线程） |

要点：

- [ ] 消息序列化：库已用 Borsh 的 `Message`；帧格式建议 `len + bytes`
- [ ] 连接身份：握手时交换/验证 ed25519 公钥，映射 `VerifyingKey ↔ socket`
- [ ] 监听 `listen`；主动拨号 `peers`
- [ ] 断线重连、连接池
- [ ] 静态 peer 表 +（可选）后续 gossip 发现

**交付：** 多机两节点能互发 `HotStuffMessage` / `PacemakerMessage`；单机多进程先跑通。

---

### Phase 4 — App + 交易接口（约 2–3 天）

- [ ] 实现业务 `App`（可基于 `NumberApp` 扩展）：
  - 内存 `tx_queue`（`Arc<Mutex<Vec<Tx>>>`）
  - `produce_block`：取出队列交易打包
  - `validate_block`：校验 hash + 执行确定性状态转移
  - `validate_block_for_sync`：**不要**人为 sleep，保证追块快
- [ ] HTTP API（axum/actix 等）：
  - `POST /tx` — 提交交易（写入本机 mempool）
  - `GET /number` 或 `GET /state/:key` — 查已提交状态
  - `GET /status` — 高度、view、是否验证者、peer 数
- [ ] （可选）交易 Gossip：本机收到 tx 后转发给 peer，提高非 leader 提交命中率

说明：首版可 **只向当前 leader 所在节点 POST /tx**；进阶再做 mempool 广播。

**交付：** curl 提交交易后，多节点 committed 状态一致增长。

---

### Phase 5 — 组装 Replica 启动（约 1 天）

对照 `tests/common/node.rs`：

```text
Replica::initialize(kv, genesis_app, genesis_vs)
ReplicaSpec::builder()
  .app(...)
  .network(...)
  .kv_store(...)
  .configuration(...)
  .on_commit_block(...)   // 日志 / 指标
  .build()
  .start()
```

配置项建议对齐测试里已验证过的：

- `max_view_time`：大于 `produce_block`+`validate_block` 耗时
- `epoch_length`、`block_sync_*` 超时与 limit
- `log_events: true` 便于联调

**交付：** `hotstuff-node run --config ...` 单命令起节点。

---

### Phase 6 — 新节点上线与 Block Sync（约 2–3 天）

库内已有 client/server；节点侧需：

- [ ] 新节点：创世 initialize（或空库 + 同步），**可不在验证者集合**（Listener）
- [ ] Network：`broadcast` 覆盖 Listener；Sync 相关消息可达
- [ ] 配置 sync 触发：落后 view/高度差、超时（见 `Configuration` 中 `block_sync_trigger_*`）
- [ ] 新节点流程：
  1. 启动并连接 peers  
  2. 收 Advertise / 主动 Request  
  3. `validate_block_for_sync` → insert → 追到头  
  4. （可选）再通过治理交易把自己加成验证者  

**交付：** 停掉一节点落伍后重启可追上；或全新第四台机器只同步不投票。

---

### Phase 7 — 多机部署与运维（约 1–2 天）

- [ ] 防火墙开放 P2P 端口与（按需）HTTP 端口
- [ ] 每台机器一份 config（不同 `listen` / `keypair` / `data_dir`）
- [ ] 启动顺序：验证者先起齐，再起 Listener
- [ ] 日志：结构化日志 + 关键 `CommitBlock` / `StartSync` 事件
- [ ] （可选）systemd / docker-compose 样例
- [ ] 文档：`docs/deploy.md`（IP 规划、创世分发、如何发第一笔交易）

**交付：** 2～4 台真机（或云主机）跑通「出块 + 发交易 + 新节点同步」。

---

## 5. 建议里程碑

| 里程碑 | 验收标准 |
|--------|----------|
| M1 单机多进程 | 本机 4 进程 + 本机 TCP，能持续 commit |
| M2 交易 API | `POST /tx` 后状态按预期变化且节点一致 |
| M3 多机 | 不同 IP 的机器组成验证者集合并出块 |
| M4 同步 | 新节点/落后节点 Block Sync 追上 `highest_committed` |
| M5 硬化 | 持久化重启恢复、断线重连、基本监控 |

---

## 6. 目录建议（新 crate）

```text
hotstuff-node/
  Cargo.toml
  src/
    main.rs           # CLI: keygen / run
    config.rs
    network/tcp.rs    # Network trait 实现
    storage/disk_db.rs
    app/mod.rs        # 业务 App + mempool
    api/http.rs       # 交易与查询
  configs/
    genesis.json
    node0.toml
    node1.toml
    ...
  docs/
    deploy.md
```

本计划文档路径：`docs/real_node_plan.md`。

---

## 7. 风险与注意点

1. **Network 正确性最关键**：身份绑定错误会导致投票无法凑齐；`broadcast` 必须能打到 Listener，否则同步困难。  
2. **时间参数**：`max_view_time` 过短会频繁超时；App 校验勿在 sync 路径 sleep。  
3. **交易未上链前无最终性**：HTTP 返回「已接收」≠ 已 commit；查询应以 committed 状态为准。  
4. **验证者变更**：走库内 Prepare→Decide；运维上避免在未 Decide 时强行改网络拓扑。  
5. **安全**：HTTP 发交易需后续加鉴权；P2P 可先内网，公网需防放大与垃圾消息。  
6. **不要改库协议语义**：优先外围实现；确需改 `hotstuff_block_rs` 再单开 PR。

---

## 8. 推荐实施顺序（一句话）

**配置/密钥 → DiskDB → TCP Network（先单机多进程）→ App+HTTP → 多机 → Block Sync 新节点 → 部署文档与加固。**

---

## 9. 下一步可立即开工的任务

1. 新建 `hotstuff-node` crate 与 `configs/` 样例  
2. 实现 `keygen` + 配置加载  
3. 最小 TCP `Network` + 4 本地进程冒烟（不出 HTTP 也能先出块）  

完成 M1 后再接交易 API 与跨机器 IP，路径最短、问题最好定位。
