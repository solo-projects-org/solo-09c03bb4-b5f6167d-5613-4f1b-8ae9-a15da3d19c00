# citecheck — 教材引文核对与带出处出稿服务

接收 **OpenAI Chat Completions 单 choice 的 SSE 流**，提供两个接口：

- `POST /verify`：按 `index` 增量还原交错的 `cite` tool_call，把每条引文与
  本地教材原文逐 Unicode 码点核对，回报是否一致、首处不符的 0 起码点下标、
  实际写盘字节数与比较的字符对数。
- `POST /draft`（出稿 API）：在同一条 SSE 流上额外还原 `delta.content`，
  把跨事件的 `[[段号]]` 标记改写为按正文首次引用次序编号的 Markdown 脚注，
  并以 `/verify` 同规则核对每个引用段号的 cite 调用；证据齐全才交付整稿，
  缺证列出段号，截断报待核。

## 约束与对应实现

| 约束 | 实现 |
| --- | --- |
| 单 choice SSE，每个事件最多 4 KiB | `app/sse_parser.py` 增量按字节解析，事件原始字节累计超限即 `413` |
| 按 `index` 增量解析交错的 cite 调用 | `app/collector.py` 用 `dict[index -> CallState]` 维护各自独立的参数解析器与暂存文件，`/verify` 与 `/draft` 共用 |
| arguments 仅含字符串 `sid`、`quote`，顺序不限 | `app/args_parser.py` 手写增量 JSON 状态机，键序任意、拒绝其他形状 |
| 转义 / 多字节字符可跨事件 | 增量 UTF-8 解码器 + `\uXXXX`/代理对状态机，逐字节喂入不依赖完整 JSON |
| 按段号查本地教材原文 | `app/textbook.py`，段号白名单校验防目录穿越，未知段号只退该条 |
| 单条引文内存暂存 ≤ 8 KiB UTF-8 | `app/quote_sink.py` 无缓冲文件 IO，达阈值即 flush，峰值实测 ≤ 上限 |
| 正文 + 待交稿件内存合计暂存 ≤ 8 KiB UTF-8 | `app/draft.py` 的 `DraftStaging` 双缓冲共享 8 KiB 预算，任一字符入缓冲前先刷最满缓冲；长正文边收边落盘 |
| 响应头注明正文+稿件实际写盘总字节 | `X-Staged-Bytes-Written`（总计）及 `X-Staged-Body/Draft-Bytes-Written` 分项 |
| `[[段号]]` 换脚注、标记可跨事件 | `app/draft.py` 的 `MarkerRewriter` 流式状态机，标记可切在任意 content 事件/请求字节边界 |
| 按首次引用次序编号、同段号共用脚注 | `MarkerRewriter.order/numbers`，内联 `[^n]` 复用同一编号，文末 `[^n]: 段号` |
| 其余正文照录 | 每个 content 字符同时原样写入正文暂存文件；非法/未闭合标记候选回退为字面文本 |
| 逐条回报写盘字节数、比较字符对数 | `/verify` 每条含 `bytes_written_to_disk`、`compared_codepoint_pairs` |
| 参数有误 / 段号未知只退该条 | 该条 `status=rejected` 并带 `error`，同批其余条目照常核对 |
| 收到 `tool_calls` 结束原因 **且** `[DONE]` 才确认 | 二者齐备才进入结论；否则整批 `pending`（流截断） |
| 出稿证据门控 | 完整流中每个被引用段号都必须存在 `status=verified && match=true` 的 cite 调用，否则 `missing_evidence` 并列出缺证段号 |
| 任意字节切分结论相同 | 解析器与端到端均有单测，1/2/3/5/7/64/1024 字节切分成稿与拒收结论一致 |
| 一方先结束也算不符 | `app/compare.py` 逐码点配对，任一方先耗尽即在当前下标判不符 |

## 目录结构

```
app/
  config.py       运行配置（4KiB 事件 / 8KiB 引文 / 8KiB 正文稿件预算等，环境变量可覆盖）
  sse_parser.py   增量 SSE 解析（任意字节切分、事件大小核算）
  args_parser.py  增量 JSON arguments 解析（转义/代理对/UTF-8 跨片段）
  quote_sink.py   单条引文受控内存缓冲 + 精确落盘字节统计
  draft.py        [[段号]] 脚注改写状态机 + 正文/稿件双暂存（共享 8 KiB 预算）
  collector.py    cite 调用收集与 /verify 核对规则（两个接口共用）
  textbook.py     段号检索与安全校验
  compare.py      流式逐 Unicode 码点比对
  main.py         FastAPI 路由：/health /segments /verify /draft（含 /api/draft 别名）
data/textbook/    教材原文，文件名即段号（S1.txt、S2.txt）
samples/          可调用样例（流生成器 + 客户端，verify 与 draft 各一套）
tests/            pytest 自测（69 项，含任意切分参数化）
```

## 用 Docker Compose 启动

```bash
docker compose up --build
# 服务监听 http://localhost:8000
```

教材目录以只读卷挂载到容器 `/data/textbook`；引文、正文与稿件暂存写到命名卷
`quote-data`（容器内 `/data/quotes`）。可通过环境变量调整上限：

- `CITECHECK_MAX_EVENT_BYTES`（默认 4096）
- `CITECHECK_MAX_QUOTE_BUFFER_BYTES`（默认 8192，单条引文）
- `CITECHECK_MAX_DRAFT_BUFFER_BYTES`（默认 8192，正文+稿件内存合计）
- `CITECHECK_TEXTBOOK_DIR` / `CITECHECK_QUOTE_DIR`

## 接口一：`POST /verify`

请求体为原始 SSE（`Content-Type: text/event-stream`）。

### 响应语义

- 整批确认：`status="confirmed"`，`items[]` 每条 `verified` 或 `rejected`
- 流截断：`status="pending"`，`reason` 说明缺 `[DONE]` 或结束原因不符，
  该批不出任何比对结论
- 单事件超 4 KiB：HTTP `413`，`status="stream_error"`
- 事件载荷不是合法 JSON：HTTP `400`

每条 `verified` 结果：

```json
{
  "index": 0,
  "status": "verified",
  "sid": "S1",
  "quote_path": "/data/quotes/quote-xxxx.txt",
  "bytes_written_to_disk": 109,
  "compared_codepoint_pairs": 37,
  "match": true,
  "first_mismatch_index": null
}
```

不符时 `match=false`，`first_mismatch_index` 为首个不一致码点的 0 起下标
（一方先结束时等于较短一方的长度），`compared_codepoint_pairs` 为实际配对数。

## 接口二：`POST /draft`（出稿 API）

请求体与 `/verify` 完全相同：OpenAI Chat Completions 单 choice 的原始 SSE。
流中 `delta.content` 是编辑讲解正文（可含 `[[段号]]` 标记），
`delta.tool_calls` 是为各段提供引文的 `cite` 调用。

### 改写规则

1. `delta.content` 中的完整 `[[段号]]`（段号语法同教材白名单
   `[A-Za-z0-9_-]+`，如 `[[S1]]`）替换为脚注引用 `[^n]`。
2. 编号 `n` 按该段号在正文中**首次出现的次序**从 1 开始；同一段号多次出现
   共用同一个脚注号。
3. 成稿文末追加脚注定义，每行写明段号：`[^1]: S1`、`[^2]: S2`。
4. 其余正文逐字照录；标记可跨任意事件/字节片段。非法候选
   （`[[S 1]]`、`[[中文]]`、未闭合的 `[[S1` 等）不作为标记，按原文保留。
5. 正文原文与改写稿件分别落盘暂存，两者内存缓冲合计 ≤
   `CITECHECK_MAX_DRAFT_BUFFER_BYTES`（默认 8192 UTF-8 字节），超限即刷盘；
   单条 cite 引文仍受各自 8 KiB 上限约束。

### 交付门控（三种结论）

| 情形 | HTTP | `status` | 说明 |
| --- | --- | --- | --- |
| 收到 `finish_reason="tool_calls"` + `[DONE]`，且每个引用段号都有核对一致的 cite | 200 | `delivered` | 返回完整 `markdown` 与结构化结果 |
| 流完整但有段号缺证（无 cite、参数错误、未知段号或引文与原文不符） | 200 | `missing_evidence` | `missing_segments` 按首次引用次序列出缺证段号，`markdown=null` |
| 流截断（无 `[DONE]`，或结束原因不是 `tool_calls`） | 200 | `pending` | `reason` 为 `stream_truncated` / `unexpected_finish_reason: ...`，报待核 |
| 单事件超 4 KiB / 事件非法 JSON | 413 / 400 | `stream_error` | 与 `/verify` 一致 |

所有 `/draft` 响应都带暂存写盘字节响应头：

```
X-Staged-Bytes-Written: 402                 # 正文文件 + 稿件文件实际写盘总字节
X-Staged-Total-Bytes-Written: 402           # 同上（别名）
X-Staged-Body-Bytes-Written: 193            # 正文原文写盘字节
X-Staged-Draft-Bytes-Written: 209          # Markdown 稿件写盘字节（含脚注定义）
X-Staged-Memory-Limit: 8192                  # 共享内存暂存上限
```

`delivered` 响应体示例（节选）：

```json
{
  "status": "delivered",
  "finish_reason": "tool_calls",
  "markdown": "《论语·学而》开篇写道：[^1] 这正是为学起点。\n\n[^1]: S1\n",
  "footnotes": [{"number": 1, "sid": "S1"}],
  "referenced_segments": ["S1"],
  "missing_segments": [],
  "citations": [ { "...": "与 /verify items 同构，含 match/first_mismatch_index" } ],
  "staging": {
    "body_path": "/data/quotes/draft-body-xxxx.txt",
    "draft_path": "/data/quotes/draft-markdown-xxxx.txt",
    "body_bytes_written_to_disk": 76,
    "draft_bytes_written_to_disk": 86,
    "total_bytes_written_to_disk": 162
  }
}
```

`missing_evidence` 示例（样例 `missing-evidence` 的真实结论）：

```json
{
  "status": "missing_evidence",
  "reason": "missing_verified_citations",
  "referenced_segments": ["S1", "S2", "S9"],
  "missing_segments": ["S2", "S9"],
  "markdown": null,
  "citations": [
    {"index": 0, "sid": "S1", "status": "verified", "match": true},
    {"index": 1, "sid": "S2", "status": "verified", "match": false,
     "first_mismatch_index": 20}
  ]
}
```

编辑器若希望直接拿 Markdown 原文，可带 `Accept: text/markdown` 请求成功交付；
缺证/待核时仍返回 JSON 结论。`POST /api/draft` 是 `/draft` 的路径别名。

## 可调用样例

### /verify 样例（原有）

```bash
# 两条 cite 调用按 index 交错（键序不同，均完整匹配），默认 1 字节/块
python3 samples/client.py interleave

# 超过 8 KiB 的引文先于 sid 到达（多事件承载，边收边落盘）
python3 samples/client.py big-first

# 转义序列被切在两个事件之间（\n 与 \"）
python3 samples/client.py escape-split

# 流截断：无 finish_reason、无 [DONE]，整批待核
python3 samples/client.py truncate

# 任意切分尺寸；--url 可指向其他部署
python3 samples/client.py interleave --chunk 64
```

### /draft 样例（新增，基于 S1、S2）

五个场景覆盖任务要求的全部关键路径，客户端默认对小场景按 **1 字节/块**
极端切分发送：

> 若按文末方式把依赖装到了 `./.deps`，运行样例前加
> `PYTHONPATH=./.deps`（客户端只额外需要 `httpx`，已在 requirements.txt 中）；
> 依赖装入系统/Python 环境时可直接运行下列命令。

```bash
# 1) 长正文（正文 UTF-8 约 19 KiB，超过 8 KiB 内存预算，边收边刷盘）
python3 samples/draft_client.py long-body

# 2) 标记跨事件：[[S1]] / [[S2]] 被切在多个 content 事件中，请求再按 1 字节切
python3 samples/draft_client.py marker-split

# 3) 调用迟到：全部正文先到，cite 调用最后到达且 arguments 分片交错
python3 samples/draft_client.py late-cite

# 4) 缺证：完整流；S1 核对一致，S2 引文与 S2.txt 不符，S9 无 cite
#    -> status=missing_evidence, missing_segments=["S2","S9"]
python3 samples/draft_client.py missing-evidence

# 5) 截断：无 finish_reason、无 [DONE]，标记未闭合 -> status=pending
python3 samples/draft_client.py truncated

# 其他用法
python3 samples/draft_client.py marker-split --chunk 64
python3 samples/draft_client.py marker-split --accept-markdown     # 直接打印 Markdown
python3 samples/draft_client.py missing-evidence --json           # 完整 JSON
python3 samples/draft_client.py marker-split --url http://localhost:8000/api/draft
```

也可以只看原始 SSE 字节，配合 curl（`-D -` 可同时查看写盘字节响应头）：

```bash
python3 samples/make_draft_stream.py marker-split | \
  curl -sS -D - -X POST http://localhost:8000/draft \
    -H "content-type: text/event-stream" --data-binary @-

python3 samples/make_draft_stream.py missing-evidence | \
  curl -sS -X POST http://localhost:8000/draft \
    -H "content-type: text/event-stream" --data-binary @-
```

## 本地无 Docker 时运行（开发自测）

依赖可安装到独立目录，不污染系统 Python：

```bash
# 运行时依赖（Docker 镜像内同样使用 requirements.txt）
python3 -m pip install --target=./.deps -r requirements.txt
# 本地跑测试再装开发依赖
python3 -m pip install --target=./.deps -r requirements-dev.txt

PYTHONPATH=./.deps:. \
  CITECHECK_TEXTBOOK_DIR=./data/textbook \
  CITECHECK_QUOTE_DIR=/tmp/citecheck-quotes \
  python3 -m uvicorn app.main:app --port 8000

PYTHONPATH=./.deps:. python3 -m pytest tests/ -q
```
