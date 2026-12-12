![Agent Telemetry · Capture once. Replay by sequence.](docs/cover.svg)

<p align="center">
  <a href="https://github.com/982945902/agent-telemetry/actions/workflows/compatibility.yml"><img alt="Telemetry compatibility" src="https://github.com/982945902/agent-telemetry/actions/workflows/compatibility.yml/badge.svg"></a>
  <a href="conformance/v1.1.0.json"><img alt="Event schema 1.1.0" src="https://img.shields.io/badge/schema-1.1.0-245996?style=flat-square"></a>
  <a href="sdk/go"><img alt="Go SDK" src="https://img.shields.io/badge/SDK-Go-087e96?style=flat-square"></a>
  <a href="sdk/typescript"><img alt="TypeScript SDK" src="https://img.shields.io/badge/SDK-TypeScript-3267ab?style=flat-square"></a>
  <a href="sdk/python"><img alt="Python SDK" src="https://img.shields.io/badge/SDK-Python-386388?style=flat-square"></a>
</p>

**把一次 Agent 执行记录在本机，按同一个序号反复回放。** Agent Telemetry 将工具调用、模型用量、任务回执和反馈写进 SQLite。改了评测规则之后，直接读取上次的事件就能重新计算，不必再调用模型。

[首次回放](#首次回放) · [接入 SDK](#接入-sdk) · [读取快照](#读取快照) · [接入日常工作流](#接入日常工作流) · [Agent Eval ↗](https://github.com/982945902/agent-eval)

## 首次回放

准备 Go 1.23+、支持 CGO 的 C 编译器、Make 和 Node.js 22+。下面的例子只启动本机接收器，使用独立端口和数据库，无需 Agent 账号或模型密钥。

**终端一**　克隆仓库并启动接收器。请先确认 `17421` 端口空闲。

```bash
git clone https://github.com/982945902/agent-telemetry.git
cd agent-telemetry
make build
./bin/agent-telemetry serve --port 17421 --db "$PWD/bin/demo.sqlite"
```

**终端二**　在同一份仓库根目录执行。Node 直接加载仓库中的 SDK，无需安装 npm 包。

```bash
export AGENT_TELEMETRY_ENDPOINT=http://127.0.0.1:17421/v1/logs
node --input-type=module <<'JS'
import { createTelemetry } from './sdk/typescript/index.mjs'

const client = createTelemetry({ component: 'demo', version: '1.0.0' })
const ctx = { sessionId: 'demo-session', runId: 'run-42' }
client.event('run.started', {}, { ...ctx, eventId: 'start-42' })
client.event('tool.executed', { tool: 'read', ok: true, duration_ms: 12 },
  { ...ctx, eventId: 'read-42' })
client.event('run.finished', { status: 'ended', duration_ms: 230 },
  { ...ctx, eventId: 'end-42' })
await client.close()
if (client.dropped) throw Error(`Dropped ${client.dropped} events`)
JS

./bin/agent-telemetry replay --db "$PWD/bin/demo.sqlite" --run run-42
```

空库第一次会返回三行 NDJSON。装有 `jq` 时，在回放命令末尾加上 `| jq -r '[.seq, .event.run_id, .event.name] | @tsv'`，即可看到执行顺序。

```text
1    run-42    run.started
2    run-42    tool.executed
3    run-42    run.finished
```

**再发一遍试试。** 这段示例特意固定了三个事件 ID。同一来源重试时复用 ID，重复记录只入库一次。下一次独立执行应使用新的 `runId` 和新的事件 ID。SDK 也可以自动分配事件 ID。

## 接入 SDK

三种 SDK 都从[同一份事件规范](spec)生成字段定义。上面演示了 [TypeScript](sdk/typescript/index.d.mts) 的用法。下面两个示例沿用终端二的 `AGENT_TELEMETRY_ENDPOINT`，分别写入一条工具事件。

<details>
<summary><strong>Python 3.10+</strong> · 无第三方运行时依赖</summary>

```bash
PYTHONPATH=sdk/python python3 - <<'PY'
from agent_telemetry import Telemetry

client = Telemetry('demo.python')
client.event('tool.executed', {'tool': 'read', 'ok': True, 'duration_ms': 12},
             run_id='run-python', session_id='demo-session')
if not client.close() or client.dropped:
    raise RuntimeError('Check the local collector')
PY
```

[Python API](sdk/python/agent_telemetry/__init__.py) · [字段定义](sdk/python/agent_telemetry/registry.py)

</details>

<details>
<summary><strong>Go 1.23+</strong> · 用 context 传递执行标识</summary>

在仓库的 Go 模块中运行。示例文件写到已忽略的 `bin/` 目录。

```bash
cat > bin/demo.go <<'GO'
package main

import (
    "context"
    "log"
    "time"

    telemetry "agent-telemetry/sdk/go"
)

func main() {
    client, err := telemetry.New(telemetry.Config{Component: "demo.go"})
    if err != nil { log.Fatal(err) }
    ctx := telemetry.WithRun(context.Background(), "run-go", "demo-session")
    client.Event(ctx, "tool.executed", map[string]any{
        "tool": "read", "ok": true, "duration_ms": 12,
    })
    deadline, cancel := context.WithTimeout(ctx, 3*time.Second)
    defer cancel()
    if err := client.Close(deadline); err != nil { log.Fatal(err) }
    if client.Dropped() != 0 { log.Fatal("event dropped") }
}
GO
go run ./bin/demo.go
```

[Go API](sdk/go/client.go) · [关联上下文](sdk/go/context.go)

</details>

长进程可以复用一个客户端。`event` / `Event` 返回成功表示已进入本机队列。队列满、字段非法或发送失败都可能丢弃事件。短进程退出前应调用 `close` / `Close` 并检查丢弃计数。

## 读取快照

`seq` 是接收器写入时分配的序号。即使后来补入更早发生的事件，它也会获得新序号。要复现一次计算，请记录**同一个库**的 `through`，同时固定消费端的规则版本。

| 目的 | 在仓库根目录执行 |
| --- | --- |
| 查看当前序号和错误计数 | `./bin/agent-telemetry status --port 17421` |
| 重读前三条 | `./bin/agent-telemetry replay --db bin/demo.sqlite --through 3` |
| 从处理完的序号继续 | `./bin/agent-telemetry replay --db bin/demo.sqlite --after 3` |
| 只看接下来发生的事件 | `./bin/agent-telemetry replay --db bin/demo.sqlite --follow --new` |
| 查看当前二进制支持的事件 | `./bin/agent-telemetry schema` |

`--after` 排除起点，`--through` 包含终点。`replay` 直接读文件，停止接收器后仍能使用。在线分页可请求 `GET /v1/events?after=0&through=3&limit=2`，保持 `through` 不变，把响应的 `next` 用作下一页的 `after`。

## 接入日常工作流

在 macOS 上，运行 `make install-macos` 会安装用户级 launchd 服务、`~/.local/bin/agent-telemetry` 和 OMP 扩展。新启动的 OMP 会话会加载扩展。请把 `~/.local/bin` 加入 `PATH`。上面的演示终端若要切回日常端口，请先执行 `unset AGENT_TELEMETRY_ENDPOINT`。

| 来源 | 采集方式 | 可观察的内容 |
| --- | --- | --- |
| [OMP](adapters/omp/index.mjs) | 扩展 | 执行起止、工具结果、模型用量、任务回执与反馈分类 |
| [Jev、Foldport、Magpie](internal/sources/files.go) | 增量读取已有文件 | 判断耗时、压缩、请求结果与用量 |
| [Intercom、Kata](adapters/streams/index.mjs) | 本机事件接口 | 消息状态、工单状态与证据计数 |

安装脚本启用旁路采集。若只使用 SDK，直接运行 `./bin/agent-telemetry serve` 即可。默认接收地址是 `http://127.0.0.1:17321/v1/logs`，数据库位于 `~/.local/share/agent-telemetry/events.sqlite`。用 `bash scripts/install-macos.sh disable` 停用常驻服务和 OMP 扩展，保留数据库与回放命令。

> [!IMPORTANT]
> 接收器支持 OTLP/HTTP JSON Logs 的受限子集。内置适配器只提取白名单字段，反馈只保留分类和规则。标识符仍会落盘，别把密钥、提示词或用户正文当作 ID。回放文件也应按本机业务数据保管。

## 修改事件协议

1. 在 [核心事件](spec/core.json)、[文件来源](spec/files.json) 或 [事件流](spec/streams.json) 中定义字段。临时指标可用 `experimental.*`，其值限数字或布尔值。
2. 运行 `make generate` 更新三种 SDK 的绑定。现有客户端依赖的必填项和字段类型受[历史版本契约](conformance)保护。
3. 运行 `make check` 检查生成结果、跨语言回读、重试和故障恢复。需要 Node.js、Python 和 `tsc`，可用 `make check TSC=/path/to/tsc` 指定编译器。

想看同一批任务换一条评测规则后会发生什么？继续查看 [Agent Eval 的四任务示例](https://github.com/982945902/agent-eval#复现看板)。
