# SuperAgent Engine

一个可嵌入的 Rust 编排库。主会话处理新请求和结果复核，Worker 会话负责具体任务。主会话提交派工决定后立即拿到工单号。Worker 全忙时，宿主仍可接单、查询状态和取消任务。

项目包含独立引擎与 SQLite 存储（P0、P1）。模拟器使用真实的角色工具协议、脚本化决策和虚拟时钟。运行它无需模型凭据、网络服务、Git 工作区或 OpenBitFun。

| 入口 | 内容 |
| --- | --- |
| [superagent-engine](crates/engine/src/lib.rs) | 类型化命令、调度、权限检查、角色工具、存储接口和内存实现 |
| [角色协议](crates/engine/src/roles.rs) | JSON Schema、调用校验、[主会话提示词](crates/engine/prompts/orchestrator.md)和 [Worker 提示词](crates/engine/prompts/worker.md) |
| [superagent-sqlite](crates/sqlite/src/lib.rs) | SQLite 事务、迁移、请求回执和审计 |
| [模拟宿主](examples/simulator/src/main.rs) | 收件、派工、追问、取消、重启、报告和回帖 |
| [一致性测试](tests/conformance/mod.rs) | 对两种存储运行完全相同的宿主交互 |
| [恢复测试](crates/sqlite/tests/recovery.rs) | 独立进程退出、并发领取和决定、事务回滚、旧数据与损坏记录 |

## 运行示例

使用支持 Rust 2024 和 let chains 的稳定工具链。SQLite 由依赖随源码构建，需要本机 C 编译器。仓库根目录下执行以下命令。

```sh
cargo run --locked -p superagent-simulator -- memory
cargo run --locked -p superagent-simulator
```

第一条命令在内存里完成整个场景。第二条使用临时 SQLite 文件并在中途重新打开。也可以让两个不同进程依次接管同一实例。

```sh
dir="$(mktemp -d)"
cargo run --locked -p superagent-simulator -- stage "$dir/demo.sqlite"
cargo run --locked -p superagent-simulator -- resume "$dir/demo.sqlite"
```

1. 模拟 GitHub Issue 请求占用唯一的 Worker。模拟飞书请求仍获工单号，排队期间被取消。
2. Issue 的补充要求进入原工单。宿主退出后，数据库中保留旧轮次和新输入。
3. 新宿主核对执行身份。第一轮完成后，在原 Session 发起下一轮，只提交尚未消费的内容。
4. 注入迟到报告与重复交付。模拟器断言只有两张工单、一个有效完成结果和一次原路回帖。

## 嵌入宿主

核心入口是 `Engine<S: Store>`。仅使用内存实现时只需依赖 `superagent-engine`。启动时按可信可见范围选择实例 ID。每个实例对应一个逻辑主会话，由宿主保存实际会话引用。公开仓库与私有群应分区，只有明确允许共享内容的来源才放在同一个实例。

```rust
use superagent_engine::*;
use superagent_sqlite::SqliteStore;

fn open_instance() -> Result<Engine<SqliteStore>> {
    Engine::open(
        SqliteStore::open("team.sqlite")?,
        "team:internal",
        Policy {
            version: 1,
            targets: vec![], project: Some(ProjectGrant { id: "widgets".into(), actors: vec!["installation:42:alice".into()] }),
            actors: vec!["installation:42:alice".into()],
            workers: 2,
            paused: false,
        },
    )
}
```

实例 ID 决定存储分区、租约和运行身份。宿主根据可信的渠道绑定填写 Incoming.target，匹配 Policy.targets 中的派工授权。无指定目标的请求使用可选的 project 默认授权。未知目标仅能对话。派工需要同时满足实例和目标的成员授权。授权的 Worker 使用统一的执行能力，模型不能选择权限等级。Assignment.project 固定授权 ID，模型不能选取或切换授权。Goal.workspace_name 仅供宿主命名，不能作为路径使用。宿主可提供空目录，Resources.baseline 可为空。

升级时请核对派工成员。旧记录中的 `goal.scope` 和 `allow_write` 不再限制执行能力。只允许聊天的成员应保留在实例成员列表中，并从派工授权的成员列表中移除。

首次创建时写入初始策略。重新打开时保留已存策略。修改策略须由操作员提交版本更高的 `SetPolicy`。时间参数由宿主提供，使用 Unix 毫秒，延迟和租约长度以毫秒计。

### 输入与角色

- 宿主负责认证、绑定与事件过滤。交付 ID、线程 ID 和用户 ID 均应包含来源实例。先用 `Host / Receive` 持久化，再让连接器确认接收并提交 `Confirm`。崩溃后按 `snapshot().staged` 核对连接器收据。已撤销的交付使用 `Revoke`。
- 明确寻址的请求可创建工单。同线程在首次领取前合批。已订阅线程可接收已授权的非 @ 跟进。每个线程只有一个主要工单，一个工单可通过可信的 `Link` 关联多个线程。被停止的工单不会因跟帖自动复活。
- 宿主通过 `check_assignment(&assignment, session)` 校验当前 Worker 是否可继续工作。引擎会核对代次、会话、项目授权和来源。执行结束后仍可查询，停止、撤权或换代后原会话无法继续操作。查询不会授予报告或回帖权限。
- 通过 `roles::main_tools()` 和 `roles::worker_tools()` 获取工具定义，使用 `roles::call` 执行。只向模型传工具参数，宿主根据实际会话和轮次注入 `Authority` 与请求 ID。主会话使用 `OrchestratorContext`、`OrchestratorTasks`、`OrchestratorDecide` 和 `OrchestratorReply`。Worker 使用 `AssignmentContext`、`AssignmentReport` 和 `AssignmentHandBack`。
- 派工时主会话只需提供简短的任务标题 `goal.objective` 。Worker 根据原始输入和项目规范决定实现与验证方式。旧委托的 `acceptance` 字段仍可读取。
- 主会话可派工、追加、澄清、直接回答或忽略。Worker 只能提交本次派工的报告和退回越界补充。所有外部输入与模型输出均视为不可信内容。实际工具权限、审批、目录隔离和模型预算由宿主强制执行。
- `snapshot()`、`attempts(ticket)`、`reply_receipt(effect)`、`audit(after, limit)` 面向可信宿主。操作员可直接停止、回答问题、重试派工或恢复失败动作。回答问题须携带工单修订号，不能用于授予工具权限。

### 可选的协调能力

宿主可以在基础角色协议上增加以下命令。宿主负责提供真实身份和租约，不应允许模型指定操作者。

- `Manage` 由宿主使用 `Operator` 身份提交。引擎验证当前主会话租约、整批请求的所有者、项目授权和工单修订号。支持补充说明、催交遗漏的报告、停止、在原会话继续或新建一代重试、恢复失败动作和重新评估忽略的请求。`history` 与 `ignored_inputs` 同样要求有效的所有者请求。
- `DecideAck` 在派工或追加时一并登记确认回帖。`Acknowledge` 按交付 ID 去重。`ReportTo` 只能选择当前工单已授权的交付，可在进度报告中发出问题。`ReplyTo` 用途为 `result` 时向原始请求发送已就绪的结果。
- `Host / Signal` 把可信宿主观察追加到指定代的工单，使用稳定请求 ID 重放。观察不产生新授权。整批输入均为 `report_only` 时，宿主应仅提供只读与汇报工具。

### 驱动动作

`handle` 和 `claim_due` 只执行同步事务。宿主在事务外执行模型、网络和文件操作。运行 Worker 期间保持独立的收件和控制路径，按新事件或 `next_due()` 返回的时间唤醒调度器。多个宿主连接需要自行通知彼此新事件。领取时为主会话留出实际推理预算。

| 动作 | 宿主职责 | 成功回执 |
| --- | --- | --- |
| `WakeMain` | 向实例主会话提供本批输入或待复核结果，绑定当前租约 | `Decide` 或 `Reply` 本身完成动作 |
| `PrepareAssignment` | 为本代派工分配独立会话和可选工作区，记录基线与资源归属 | `Observe / Prepared` |
| `SubmitInputs` | 保存逻辑轮次和实际执行 ID 的映射，提交输入快照 | `Observe / Started` |
| `CancelExecution` | 核对并终止指定操作，确保迟到的启动请求也被挡住 | `Observe / Cancelled` |
| `SendReply` | 按交付 ID 在连接器中解析原地址，并保存投递结果 | `Observe / Sent` |

Worker 的 `ready` 是待核实的报告。确认实际轮次、后台工作和必要验证均已结束后，宿主提交 `Finish`，携带实际消费到的输入序号。成功时须覆盖该轮全部输入。启动回执之前抵达的报告或终态可以在 `NotStarted` 后重试。执行失败优先于提前报告的成功。正常结束缺少结论时进入 `AwaitingReport`。还有补充输入时继续原会话，不提前发送结论。

正在准备、提交、运行和停止的派工均占用名额。排队任务可直接停止。在途任务须等宿主核对终止。暂停策略阻止新执行，仍允许取消与核对已撤回的回帖。暂停期间已有执行的资源控制由宿主负责。

### 重放与故障

- **请求**。每个实例内使用稳定的 `request_id`，例如会话、轮次和工具调用 ID 的组合。同一身份和载荷重放返回原回执，载荷冲突会被拒绝。迟到的执行事实只留审计记录。
- **外部动作**。使用 `(instance, effect)` 作为外部幂等键。租约代次仅用于拒绝过期持有者。执行前调用 `check_execute` 并在宿主侧再次核对权限和资源归属。外部服务必须能拒绝过期操作或可靠核对既有结果。
- **结果未知**。租约过期或 `Unknown` 后仅允许 `Mode::Inspect`。查询原操作，确认已发生就补录结果，仍然未知就继续延迟核对。只有能确认没有发生且不会迟到执行时才返回 `Absent`，允许相同动作 ID 再次执行。撤回中的回帖只能核对。引擎无法单独保证外部系统恰好执行一次。
- **明确失败**。`Failed` 表示已确认没有遗留执行。失败的主会话和回帖可由操作员 `Requeue`。派工失败通过 `Retry` 创建新一代，旧资源可经 `attempts` 查询。取消失败会保留名额并继续核对。
- **恢复**。先核对 `staged`、`running`、未完成动作和宿主资源，再开放新派工。宿主自行持久化实际会话、轮次、平台回执关联与事件游标。宿主不能从本地记录缺失推断远端没有执行。

## 存储和适用范围

SQLite 适合单机、小型项目。每次变更在同一个立即事务中写实例 JSON 快照、请求回执与追加审计，使用 WAL 和 FULL 同步。数据库包含明文请求、报告和回执，应限制文件访问并妥善备份。快照随实例历史增长，尚无归档、压缩和分布式调度。遇到未知数据库版本、未知记录格式、解码错误或版本冲突会报错并保留原数据。

本仓库没有接入真实模型、OpenBitFun Runtime、Threadport、飞书或 GitHub。模拟测试验证引擎的状态与宿主协议。实际远程执行、平台投递保证和响应时延需在各宿主单独验证。

## 验证

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
```
