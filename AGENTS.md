# RaftKV 项目进度 Todolist

> 每完成一项，将对应的 `- [ ]` 改为 `- [x]`。

### Milestone 1：RPC 通信与 Raft 选举骨架
- [ ] 定义 Protobuf 协议（`raft.proto` / `kv.proto`），搭建 gRPC 传输层
- [ ] 实现三种角色状态机转换（Follower / Candidate / Leader）与随机选举超时
- [ ] 实现 `RequestVote` / `AppendEntries` RPC（含心跳）
- [ ] 跑通 3 节点集群选主
- [ ] 搭建可注入延迟/分区的 mock 传输层（测试基建，后续里程碑共用）

### Milestone 2a：日志复制与提交（纯内存，先打通链路）
- [ ] 客户端写操作生成 Log Entry（Propose）
- [ ] Leader 日志复制与一致性检查（`matchIndex[]` / `nextIndex[]` 回溯）
- [ ] 多数派确认后推进 `commitIndex`
- [ ] 新 Leader 上任先提交一条 no-op 空日志（Figure 8 规则，保证提交点安全）
- [ ] `applyCh` 提交通知与状态机应用链路打通（注意 apply 阻塞不能卡死心跳）

### Milestone 2b：崩溃持久化（WAL）
- [ ] `term` / `votedFor` / `log[]` 落地 WAL
- [ ] 回复 AppendEntries 确认前执行 fsync
- [ ] 崩溃恢复测试（重启后回放日志，集群数据不丢）

### Milestone 3：状态机与快照
- [ ] KV 状态机消费 `applyCh`，真正落地键值对
- [ ] 日志达到阈值（如 10,000 条）触发快照（临时文件 + `os.Rename` 原子写）
- [ ] 截断旧日志时与日志复制（nextIndex 回溯）的并发安全处理
- [ ] 实现 `InstallSnapshot` RPC（分块发送，慢节点一次性追平）
- [ ] 去重表 `(ClientID, SequenceNum) → 结果` 纳入快照状态（防止快照恢复后丢去重信息）

### Milestone 4：客户端 SDK 与容错/一致性测试
- [ ] 智能客户端（Leader 探测、失败重试 + 退避）
- [ ] 客户端幂等去重（`session.go`）
- [ ] 线性一致读：实现 ReadIndex（心跳确认 Leader 身份 + 等待 commitIndex 应用后再读）
- [ ] Porcupine 线性一致性验证测试
- [ ] 网络分区 / 脑裂混沌测试（模拟 2-3 分区、掉电恢复）

### Milestone 5（可选进阶）
- [ ] Lease Read 读优化（评估时钟漂移预算）
- [ ] Bitcask 磁盘存储引擎（Append-only 数据文件 + 内存哈希索引）
- [ ] 预留 ConfChange 消息类型，为动态成员变更留好接口

---

这个项目我们可以命名为 **`RaftKV`：一个基于 Raft 共识算法的高可用、强一致性分布式 KV 存储系统**。

下面我为你全方位、自底向上地拆解这个项目的**系统架构、数据读写流程、各核心模块职责、核心难点**以及**具体的落地实现路线**。

---

### 一、 系统整体架构全景图

整个系统由 **$2N + 1$ 个对等节点（如 3 节点或 5 节点集群）** 组成，只要超过半数节点存活，集群就能对外提供强一致性的读写服务。

单节点内部的层次结构如下：

```
       ┌────────────────────────────────────────────────────────┐
       │                 外部客户端 (Client SDK / CLI)           │
       └───────────────────────────┬────────────────────────────┘
                                   │  gRPC (Put / Get / Delete)
                                   ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│  节点 (RaftKV Node)                                                          │
│                                                                              │
│  ┌────────────────────────────────────────────────────────────────────────┐  │
│  │ 1. 外部服务层 (KV Service)                                              │  │
│  │    - 接收客户端请求，识别自己是否为 Leader，非 Leader 则重定向              │  │
│  │    - 维护 ClientID + RequestID（去重表，保证写操作幂等性）                 │  │
│  │    - 监听 applyCh，当日志被提交并应用后，通过 Go channel 唤醒并响应客户端   │  │
│  └───────────────────┬────────────────────────────────▲───────────────────┘  │
│                      │ 1. 提出提案 (Propose)           │ 4. 提交通知 (Apply)  │
│                      ▼                                │                      │
│  ┌────────────────────────────────────────────────────┴───────────────────┐  │
│  │ 2. Raft 共识引擎 (Raft Core Engine)                                    │  │
│  │    - 角色状态机：Follower ───► Candidate ───► Leader                   │  │
│  │    - 逻辑时钟：Term（任期）维护与选举定时器                               │  │
│  │    - 日志管理：AppendEntries RPC / RequestVote RPC                      │  │
│  │    - 多数派确认：追踪 matchIndex[] / nextIndex[]，推进 commitIndex      │  │
│  └──────────┬─────────────────────────────┬───────────────────────────────┘  │
│             │ 持久化                       │ 快照与落后恢复                   │
│             ▼                             ▼                                  │
│  ┌──────────────────────┐    ┌────────────────────────────────────────────┐  │
│  │ 3. 预写日志 (WAL)    │    │ 4. 状态机与存储引擎 (KV State Machine)      │  │
│  │    - 保证 Crash-Safe │    │    - 内存存储（或轻量 Bitcask 引擎）        │  │
│  │    - 记录: term,     │    │    - 产生 Snapshot（压缩历史日志）          │  │
│  │      votedFor, log[] │    │    - 支持 InstallSnapshot RPC 快速追赶      │  │
│  └──────────────────────┘    └────────────────────────────────────────────┘  │
│                                                                              │
└──────────────────────────────────────────────────────────────────────────────┘
            ▲                                               ▲
            │                 节点间内部通信 (gRPC / TCP)     │
            └───────────────────────────────────────────────┘
```

---

### 二、 核心写请求的全流程（生命周期）

理解了一次 `Put("name", "alice")` 的完整旅程，就理解了整个系统的大半：

1. **路由到 Leader**：
   * 客户端随机连接节点 1 发送 `Put("name", "alice")`。
   * 节点 1 发现自己是 Follower，直接返回错误并附带当前 Leader 的地址；客户端转而向 Leader 发送请求。
2. **生成日志项（Propose）**：
   * Leader 收到请求，分配一个全局自增的日志索引（如 `Index = 100`，当前 `Term = 2`），把操作打包成一条日志追加到本地 WAL。
3. **并行广播（AppendEntries）**：
   * Leader 并发调用其他节点的 `AppendEntries` RPC，将日志发送给所有 Follower。
4. **多数派确认（Quorum Replicated）**：
   * 当集群中超过半数节点（例如 3 节点里的 2 个）成功写盘并返回确认后，Leader 判定该日志**已提交（Committed）**。
5. **应用到状态机（Apply to State Machine）**：
   * Leader 将日志推入 `applyCh` channel。
   * KV 存储引擎从 channel 读出该日志，真正执行内存修改：`kvStore["name"] = "alice"`。
6. **响应客户端**：
   * KV 服务层通过提前注册的 channel 收到完成通知，给客户端返回 `Success`。
   * 随着下一次心跳，Leader 会通知 Followers：“日志 100 已提交”，Followers 随后也会将该日志应用到它们各自的状态机中。

---

### 三、 系统的 5 大核心模块设计

#### 1. Raft 核心算法模块（`raft/`）
* **角色转换与计时器**：
  * **随机选举超时（Randomized Election Timeout）**：设置在 150ms ~ 300ms 之间，防止选票瓜分（Split Vote）。
  * **心跳定时器**：Leader 约 50ms 发送一次心跳维持统治。
* **RPC 接口设计**：
  * `RequestVote(args, reply)`：候选人拉票，投票规则需严格检查“谁的日志更完整”。
  * `AppendEntries(args, reply)`：双重职责（既是心跳，又是带数据的日志同步）。
* **日志匹配规则（Log Matching Property）**：
  * 如果两台机器在某个 Index 处的 Term 相同，则之前的日志必然完全相同；如果 Follower 发生冲突，Leader 会自动向前回溯，强制覆盖 Follower 的冲突日志。

#### 2. 状态机与本地存储模块（`engine/`）
* **状态机与 Raft 日志的解耦**：
  * Raft 负责记录**“按顺序执行的一系列动作”**（过程）；
  * 状态机负责呈现**“动作执行后的最终数据视图”**（结果）。
* **存储引擎选型**：
  * **第一阶段**：使用 Go 原生带锁的 `sync.RWMutex + map[string]string`（快速打通链路）。
  * **第二阶段（进阶）**：自己写一个基于 **Bitcask 模型**（Append-only 数据文件 + 内存哈希索引）的本地磁盘引擎，不仅支持崩溃持久化，还能支撑高并发追加写入。

#### 3. 日志压缩与快照模块（`snapshot/`）
* **痛点**：系统运行几个月后，Raft 日志会无限膨胀占满磁盘，且节点重启回放日志耗时过长。
* **解决方案**：
  * 当 Raft 日志达到阈值（如累计 10,000 条），状态机生成一个数据镜像（Snapshot）。
  * 丢弃此前所有旧日志，只保留当前状态。
  * **慢节点同步（`InstallSnapshot` RPC）**：如果某个 Follower 断网很久才上线，Leader 已经没有它落后的那段旧日志了，Leader 会直接通过分块 RPC 把最新的 Snapshot 发送给它，让它一次性追平。

#### 4. 强一致性读优化（Linearizable Read）
* **脑裂陷阱（网络分区）**：假设 Leader 所在的小分区被隔离了，它可能不知道大分区已经选出了新 Leader。如果此时旧 Leader 直接从内存读取数据返回，客户端就会**读到脏数据（Stale Read）**！
* **两种解法**：
  * **走一遍 Raft 日志（低性能）**：读请求也当成一条日志去多数派提交一次。
  * **ReadIndex / Lease Read（工业级做法，如 TiKV/etcd）**：读请求到来时，Leader 仅向多数派发一次心跳确认自己仍然是合法 Leader，如果得到大多数确认，且确认当前的 commitIndex 已经被应用到状态机后，直接从本地内存读并返回，无需写日志磁盘。

#### 5. 客户端幂等性（Client & RPC Deduplication）
* 假设 Leader 已经把数据写入状态机，但在准备返回给客户端时 Leader 宕机了。
* 客户端超时后会向新 Leader **重试该请求**。
* **防重复写入**：客户端每次请求附带 `(ClientID, SequenceNum)`。服务端维护一张历史映射表，如果发现该序列号已经执行过，直接返回之前的结果，避免重复执行造成数据覆盖。

---

### 四、 推荐的工程目录结构

在 Go 中，我们采用标准的云原生项目分层结构：

```text
raftkv/
├── cmd/
│   ├── server/           # 启动单个节点的二进制入口
│   │   └── main.go
│   └── client/           # 命令行客户端工具（CLI）
│       └── main.go
├── proto/                # Protobuf 协议文件与生成的 Go 代码
│   ├── raft.proto        # RequestVote, AppendEntries, InstallSnapshot
│   └── kv.proto          # Put, Get, Delete
├── pkg/
│   ├── raft/             # 【核心 1】纯粹的 Raft 一致性算法实现
│   │   ├── raft.go       # 结构体定义、状态机主循环
│   │   ├── election.go   # 选举逻辑
│   │   ├── replication.go# 日志同步与心跳
│   │   ├── log.go        # 内存与 WAL 日志条目管理
│   │   └── snapshot.go   # 快照截断与安装
│   ├── server/           # 【核心 2】KV 服务端包装层
│   │   ├── server.go     # 处理外部 RPC，协调 Raft 与引擎
│   │   └── session.go    # 客户端幂等去重管理
│   ├── engine/           # 【核心 3】本地底层 KV 存储引擎
│   │   ├── engine.go     # 抽象接口（Put/Get/Delete/Snapshot）
│   │   ├── memory.go     # 内存引擎实现
│   │   └── bitcask/      # （可选进阶）基于磁盘的追加写引擎
│   └── client/           # 客户端 SDK（带重试路由、Leader 探测）
│       └── client.go
├── test/                 # 集成测试与网络混沌测试
│   ├── linearizability_test.go  # 线性一致性验证（Porcupine 库）
│   └── partition_test.go        # 模拟网络分区与掉电恢复
├── go.mod
└── go.sum
```

---

### 五、 项目落地实施路径（Step by Step）

我们可以按节奏分为 **4 个里程碑（Milestone）** 渐进式完成：

1. **Milestone 1：RPC 通信与 Raft 选举骨架**
   * 定义 Protobuf 协议，搭建 gRPC 网络传输层。
   * 实现节点的三种角色转换、随机选举超时、发起选票与投票计数，跑通 3 节点选主。
2. **Milestone 2：日志复制与状态持久化**
   * 实现客户端写操作生成 Log Entry。
   * 实现 Leader 日志复制、一致性检查（MatchIndex / NextIndex 回退机制）。
   * 实现多数派提交确认与应用到 `applyCh`。
   * 实现崩溃恢复的持久化（Term、VotedFor、Log 条目落地）。
3. **Milestone 3：状态机对接与快照截断**
   * 编写 KV 状态机，消费 `applyCh` 真正落地键值对。
   * 实现日志快照逻辑与 `InstallSnapshot` RPC，解决日志膨胀问题。
4. **Milestone 4：客户端 SDK 与容错/一致性测试**
   * 实现智能客户端（自动寻找 Leader、重试退避）。
   * 编写网络分区测试（模拟 2-3 分区脑裂），验证故障时集群的强一致性表现。
