# Continuum

[English](./README.md) | **简体中文**

[![CI](https://github.com/Yyeger/Continuum/actions/workflows/ci.yml/badge.svg)](https://github.com/Yyeger/Continuum/actions/workflows/ci.yml)
[![Hex.pm](https://img.shields.io/hexpm/v/continuum.svg)](https://hex.pm/packages/continuum)
[![Documentation](https://img.shields.io/badge/hexdocs-docs-8e44ad.svg)](https://hexdocs.pm/continuum)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](./LICENSE)

**Continuum 是面向 Elixir 的持久化执行引擎。** 你可以用普通的 Elixir 函数编写多步业务流程。
应用崩溃或节点重启后，Continuum 会重放事件日志，复用已提交的结果，从中断处继续执行。

例如，扣款结果已经写入日志，但应用在发货前崩溃。恢复时，工作流会从日志中读取扣款结果，
接着执行发货。如果支付平台已扣款，而本地还没来得及提交结果，活动就可能重试。
请向支付平台传递相同的[幂等键](./guides/idempotency.md)，避免重复扣款。

**准备升级到 v0.12.0？** 请更新依赖版本。已完成 v0.11.x 全部迁移的数据库无需再做[数据库迁移](#数据库升级)。使用 `await_any` 前，请先升级所有工作节点。

## 为什么选择 Continuum

- **用 Elixir 编排工作流。** 通过 `case`、`with` 和推导式表达业务逻辑，用
  `activity/2` 调用外部服务，用 `await signal` 和 `timer` 等待事件或时间到达。
- **确定性重放。** 工作流每次唤醒时都从头执行。如果当前操作与日志中记录的操作不符，
  Continuum 会抛出 `Continuum.ReplayDriftError`。
- **复用现有基础设施。** Continuum 运行在应用的 OTP 监督树中，无需单独部署协调服务。
  PostgreSQL 负责保存日志、租约、定时器和信号。单节点应用也可以使用 [SQLite](./guides/sqlite.md)。

## 快速开始

在仓库根目录运行以下命令，即可用本地 SQLite 文件体验订单审核、发送信号和查询状态。
无需启动数据库服务器。

```bash
mix deps.get
mix run examples/sqlite_quickstart.exs
```

下面的工作流展示了如何组合订单校验、扣款、风控审核和发货。示例中的
`Validation`、`Payments` 和 `Fulfillment` 是由应用提供的活动模块。

```elixir
defmodule MyApp.OrderFlow do
  use Continuum.Workflow, version: 1

  def run(%{order_id: id, items: items}) do
    {:ok, validated} = activity Validation.check(items)

    {:ok, charge} =
      activity Payments.charge(id, validated.total),
        retry: [max_attempts: 5, backoff: :exponential],
        compensate: {Payments, :refund, [id]}

    set_query(:review, :pending)
    decision = await(signal(:fraud_review, timeout: hours(24)))
    set_query(:review, decision)

    case decision do
      :approved -> activity Fulfillment.ship(id)
      :rejected ->
        compensate(charge)
        {:error, :fraud_rejected}

      :timeout -> activity Fulfillment.ship(id)
    end
  end
end
```

```elixir
order = %{order_id: "o1", items: [%{sku: "A1", qty: 1}]}
{:ok, run_id} = Continuum.start(MyApp.OrderFlow, order)

# 审核通过后发送信号，最多等待 30 秒获取结果
:ok = Continuum.signal(run_id, :fraud_review, :approved)
{:ok, %{state: :completed, result: result}} = Continuum.await(run_id, 30_000)
{:ok, :approved} = Continuum.query(run_id, :review)
```

工作流首次执行 `set_query/2` 前，查询会返回 `{:error, :query_not_found}`。
信号写入邮箱后，要等工作流消费信号并再次设置状态，查询结果才会改变。

## 首次安装

Continuum 支持 Elixir 1.19 和 1.20。若已有 Continuum 数据表，请参阅[升级步骤](#数据库升级)。
以 PostgreSQL 为例，在 `mix.exs` 中添加依赖。

```elixir
def deps do
  [
    {:continuum, "~> 0.12.0"},
    {:postgrex, "~> 0.23.1"}
  ]
end
```

在配置中指定 Ecto Repo 和日志适配器。

```elixir
# config/config.exs
config :continuum, repo: MyApp.Repo, journal: Continuum.Runtime.Journal.Postgres
```

**单节点部署**也可以添加 `{:ecto_sqlite3, "~> 0.25"}`，使用
`Ecto.Adapters.SQLite3` 的 Repo，并配置 `journal: Continuum.Runtime.Journal.SQLite`。
具体参数见 [SQLite 指南](./guides/sqlite.md)。

两种数据库都使用以下命令。安装工具会根据适配器在 Repo 的迁移目录中生成初始迁移，
保留现有文件并打印配置示例。

```bash
mix deps.get
mix continuum.install --repo MyApp.Repo
mix ecto.create -r MyApp.Repo  # 仅在数据库尚未创建时执行
mix ecto.migrate -r MyApp.Repo
mix continuum.doctor --repo MyApp.Repo
```

`mix continuum.doctor` 检查默认 Repo、日志适配器、表结构、租约计数器、活动执行器依赖
和运行所需的工作流版本。对于命名实例，可通过
`mix continuum.doctor --named --repo MyApp.BillingRepo` 单独检查数据库和工作流版本。

在应用的监督树中，**先启动 Repo，再启动 Continuum 的运行时子进程**。

```elixir
def start(_type, _args) do
  children =
    [
      MyApp.Repo,
      {Phoenix.PubSub, name: MyApp.PubSub}
    ] ++
      Continuum.children() ++
      [MyAppWeb.Endpoint]

  Supervisor.start_link(children, strategy: :one_for_one, name: MyApp.Supervisor)
end
```

## 数据库升级

**如果已完成 v0.11.0 的全部迁移，只需更新依赖。** 如果直接依赖 Postgrex，请将版本要求改为 `~> 0.23.1`。
使用 LiveView 或 Plug 的应用分别需要 LiveView 1.2.17 或更高版本、Plug 1.21 或更高版本。
请运行 `mix deps.get` 和 `mix hex.audit`，并检查 [Plug 对请求大小默认限制的调整](https://hexdocs.pm/plug/1.21.0/changelog.html)。

**在 PostgreSQL 或 SQLite 上执行数据库迁移前，请先停止所有工作进程和写入操作。**
从 v0.9.x 或 v0.10.0 升级时，请使用当前版本的生成器依次生成并执行两次迁移。以下示例从 v0.9.3 升级，
请把第一条命令中的 `0.9.3` 换成实际的旧版本，并将 `MyApp.Repo` 换成你的 Repo。

```bash
# 先添加日历调度字段，保留已有的 UTC 间隔和调度游标
mix continuum.gen.migration --from 0.9.3 --repo MyApp.Repo
mix ecto.migrate -r MyApp.Repo

# 第二步固定使用 0.11.0，添加运行和活动结果标识，修复可验证的父子关系
mix continuum.gen.migration --from 0.11.0 --repo MyApp.Repo
mix ecto.migrate -r MyApp.Repo
mix continuum.doctor --repo MyApp.Repo
```

首次安装已包含这两项变更。如果只完成了日历迁移，请从第二步开始。更早的版本或已应用部分预发布迁移的数据库，
请按[升级指南](./guides/schedules.md#upgrade-an-existing-installation)核对表结构。
检查通过后再启动新版本，等所有调度器升级完毕后再启用 cron。

## 特性

### 确定性重放

- 工作流中各个活动之间的逻辑必须保持确定性。编译期 AST 扫描会检查
  `DateTime.utc_now/0`、`:rand.uniform/0`、`:ets` 等调用，并给出修复建议。
  辅助模块可使用 `Continuum.Pure`，也可以通过 `config :continuum, trusted_modules: [...]` 显式声明信任。
- 工作流可使用 `Continuum.now/0`、`Continuum.today/0`、`Continuum.uuid4/0` 和
  `Continuum.random/0`。重放时会复用日志中记录的值。有关 `Continuum.side_effect/1`
  的适用场景，请参阅[确定性规则](./guides/determinism-rules.md)。

### 持久化执行

- **租约与恢复。** 节点宕机后，调度器可以在租约过期后接管运行。写入日志时会校验租约令牌，
  防止原进程恢复后覆盖新进程的结果。SQLite 也支持这一机制，集群和事件分区需要 PostgreSQL。
- **活动执行。** 默认使用内置工作进程池，也可以选用 [Oban 执行器](./guides/oban-executor.md)。
  Continuum 负责重试、超时和幂等性，按活动模块和幂等键跨运行复用已提交的结果。
- **活动进度。** 长时间运行的活动可以设置 `context: true` 和 `heartbeat_timeout`，
  并通过 `Continuum.Activity.Context.heartbeat/2` 报告进度。心跳超时后按重试策略处理。
  续租不会重置心跳期限，活动的总超时时间仍然有效。
- **信号与定时器。** `await signal(name, timeout: ms)` 会记录信号和超时的先后顺序。
  `Continuum.await/3` 会跟随后继运行。即使原来的 ID 被复用，等待方也不会收到新工作流的结果。
- **支付回调。** 通过 [`Continuum.Multi.signal/6`](./guides/idempotent-ingress.md#transactional-signals)
  在同一事务中保存支付记录并发送信号。[`await_any/2`](./guides/signal-contracts.md#waiting-for-several-signals)
  可以在同一个截止时间前等待支付成功、取消或失败。其他信号保留在队列中。

### 工作流组合

- **Saga 与补偿。** 为活动设置 `compensate:`，再用 `compensate/1` 执行单项补偿。
  `compensate_all/0` 默认按后进先出的顺序执行全部待处理的补偿，也可用 `compensate_all(mode: :parallel)` 并行执行。
- **父子工作流。** 使用 `await child Mod.run(input)` 等待单个子工作流，或用
  `start_child/3` 启动多个子工作流，再用 `await_child/1` 收集结果。
- **延续运行。** `continue_as_new/1` 会为后继运行建立新的历史记录。即使子工作流已经完成，
  父工作流也可以把 `ChildRef` 传给后继运行。手动重试前会检查所需的子工作流历史，
  如果结果已被清理且没有可重放的记录，就会返回 `:missing_child_history`。
- **工作流版本。** 使用 `Continuum.patched?/1` 记录兼容性分支。运行时根据
  `(workflow, version_hash)` 选择代码，缺少对应版本时会暂停执行。

### 工作流调度

- **在事务中安排任务。** 使用 `Continuum.Multi.schedule_at/6` 可以在同一事务中保存发票并安排付款提醒。
  调度器在事务提交后才能执行提醒。如果事务回滚，发票和提醒都会回滚。
- **补跑错过的周期任务。** `Continuum.Schedules.backfill/4` 默认预览最多 100 个历史执行时间点。
  传入 `execute: true` 后，调度器会按重叠策略处理缺失的任务。重复提交会保留已有的运行 ID 和下一次计划执行时间。

使用 `Continuum.schedule_cron/4` 可以按当地时间调度工作流。下面的示例在每月第一天罗马时间
上午九点开具发票。非 UTC 时区需要在宿主应用中配置 IANA 时区数据库。

```elixir
Continuum.schedule_cron(MyApp.Invoice, %{account: "A123"}, "0 9 1 * *",
  time_zone: "Europe/Rome", overlap: :skip, missed: :catch_up)
```

夏令时切换时，不存在的当地时间会被跳过，重复的时间只在第一次执行。
已有的 UTC 间隔调度保持原有节奏。调度器在提交工作流启动事务时会重新检查任务归属，
避免过期的调度进程启动已取消的任务。更多示例见[调度指南](./guides/schedules.md)。

### 运维与可观测性

- 可选的 [Observer](#observer) 界面可以查看运行时间线、活动进度和调度计划。
  `Continuum.OpenTelemetry` 通过持久化的 W3C `traceparent` 关联工作流和活动的追踪信息。
- 使用 `mix continuum.audit` 进行只读审计。运行 `mix continuum.runs.prune` 默认只预览
  [历史清理](./guides/retention-pruning.md)范围。PostgreSQL 上的手动重试、历史清理和延续链归档
  需要 `READ COMMITTED` 事务隔离级别。

### 多租户与集群

- 使用 `Continuum.children(name: :billing, repo: MyApp.BillingRepo)` 启动命名实例，
  每个实例绑定自己的 Ecto Repo。集群通过 `:pg` 跨节点唤醒工作流，写入时由 PostgreSQL 校验租约。
- 应用负责用户授权。读取运行、发送信号、取消或等待时可传入 `namespace: "tenant-a"`，
  命名空间不匹配时返回 `{:error, :not_found}`。省略该参数时，按 ID 访问运行的操作不受命名空间限制。
- 使用 `attributes:` 或 `Continuum.set_attributes/3` 设置搜索属性，再用
  `Continuum.list_runs/1` 筛选运行。
- [命名查询](./guides/search-and-query.md#named-workflow-queries)通过 `set_query/2` 公开业务状态。
  `Continuum.query(run_id, :review)` 使用有时间和资源限制的只读重放，结果仅对应指定的运行。
  如果工作流已经通过 `continue_as_new/1` 延续，请使用后继运行的 ID 查询最新状态。

### 测试

`Continuum.Test` 提供内存日志、持久化运行测试工具、信号和定时器注入以及历史重放。
运行 `CONTINUUM_PARANOID=1 mix test` 可对已完成的运行再次重放并检查结果。

## 父子工作流示例

```elixir
defmodule MyApp.BatchFlow do
  use Continuum.Workflow, version: 1

  def run(%{orders: orders}) do
    orders
    |> Enum.map(fn %{order_id: id} = order ->
      start_child(MyApp.OrderFlow, order, id: id)
    end)
    |> Enum.map(fn ref -> await_child(ref) end)
  end
end
```

## Observer

在[订单示例](./examples/continuum_example_orders)的 Observer 中选择 **retail** 命名空间，
再点击 **Suspended** 查看等待信号的订单。打开运行详情可查看事件时间线、活动尝试、
父子关系和后继运行。

![Continuum Observer 运行列表](./dev/ui.png)

| 操作 | 只读权限 | 运维权限额外允许的操作 |
| --- | --- | --- |
| 检查运行 | 查看时间线、执行树和重放结果 | 发送信号或取消运行 |
| 排查失败 | 查看活动尝试和进度 | 预览并确认重试 |
| 管理调度 | 查看即将执行的任务、预览补跑 | 暂停或恢复调度 |
| 检查实例健康状况 | 查看全局诊断结果 | 预览并确认修复 |

![Observer 中的订单和周期调度](./dev/observer-schedules.png)

宿主 Phoenix 应用负责身份验证和授权。可以在路由中限制命名空间，也可以用 LiveView 的
`on_mount` 钩子按用户进一步限制访问。只有具备全部命名空间访问权限的用户才能查看全局健康状况。

```elixir
import Continuum.Observer.Router

scope "/admin" do
  pipe_through [:browser, :authenticate_admin]

  continuum_observer "/continuum",
    instance: :myapp_continuum,
    namespaces: ["retail", "enterprise"],
    read_only: true
end
```

在仓库根目录启动只读 Observer，打开 [本地界面](http://localhost:4000/continuum)。

```bash
docker compose up -d
mix continuum.demo --observer
```

保持该终端运行，在另一个终端依次执行 `mix continuum.demo` 和 `mix continuum.demo --resume`。
第一条命令在扣款结果写入日志后终止演示虚拟机，第二条命令启动新的虚拟机并恢复发货。
生产环境的挂载方式见 [Observer 指南](./guides/observer.md)。

## 文档

完整 API 文档见 [HexDocs](https://hexdocs.pm/continuum)。常用指南包括以下主题。

- [第一个工作流](./guides/your-first-workflow.md) · [活动、重试与幂等性](./guides/activities-retries-idempotency.md)
- [确定性规则](./guides/determinism-rules.md) · [重放](./guides/replay.md) · [工作流版本管理](./guides/workflow-versioning.md)
- [Saga 与补偿](./guides/sagas.md) · [子工作流](./guides/child-workflows.md) · [长时间运行的工作流](./guides/long-running-workflows.md)
- [多实例](./guides/multi-instance.md) · [集群](./guides/clustering.md) · [命名空间](./guides/namespaces.md) · [搜索与查询](./guides/search-and-query.md)
- [运维](./guides/operations.md) · [审计](./guides/auditing.md) · [可观测性](./guides/observability.md) · [快照](./guides/snapshots.md)

[`examples/continuum_example_orders`](./examples/continuum_example_orders)
是一个 Phoenix 示例应用，演示了活动执行、信号与超时、补偿、父子工作流批处理、
`continue_as_new`、按工作流的快照、命名空间、Observer 以及 OpenTelemetry。

升级到当前版本请参阅[数据库升级指南](./guides/schedules.md#upgrade-an-existing-installation)。

## 状态

Continuum 当前为 **v0.12.0（1.0 之前）**。API 仍可能调整，建议生产环境固定使用已验证的版本。
发布历史和测试结果见 [更新日志](./CHANGELOG.md)。

## 开发

仓库根目录的 `docker-compose.yml` 会为本地开发与测试启动 Postgres。

```bash
mix deps.get
docker compose up -d                  # Postgres 监听 localhost:5433
mix compile --warnings-as-errors
mix test                              # 单元 + 集成测试套件
mix test.cluster                      # 真实的 :peer 集群测试（需单独运行）
mix format
```

## 许可证

版权所有 2026 The Continuum Authors。(yyeger)

依据 [Apache License, Version 2.0](./LICENSE) 授权。
