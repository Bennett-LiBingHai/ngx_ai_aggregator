# AI 网关模块设计（v1）

> 配套实现文档：[ai聚合模块架构设计.md](ai聚合模块架构设计.md)（模块结构、数据结构、上游集成、共享区与构建方案）。
>
> **rev.2（2026-11-18）**：本版把"指令集草案"补成可实现的设计。相对 rev.1 的主要变化：
>
> 1. `ai_upstream` 从 main 级移到 **http 级**——nginx 在 `http{}` 解析结束时就完成 server/location 合并（parse → `init_main_conf` → `merge_servers`），main 级块若写在 `http{}` 之后，location 引用不到；写在之前，HTTP 模块又拿不到 http main conf。
> 2. 明确 **`format` 描述的是上游协议格式，不是客户端格式**：客户端始终说 OpenAI 协议；`format=anthropic/azure` 意味着需要请求/响应翻译，v1 不做，延后到 v2。
> 3. 删除 `models_static`（与 `models` 语义重叠），`models_key` 改名 `models_json_path`（它不是凭据）。
> 4. 内建端点统一按绝对 `$uri` 精确匹配；健康检查区分 liveness / readiness。
> 5. 新增：请求生命周期、路由算法、流式规则、客户端鉴权、头策略、错误码、超时/缓冲、资源上限、测试计划。

---

## 一、定位与 v1 范围

`ai_aggregator` 是 location 级 content handler，把 OpenAI 兼容请求按 `model` 路由到一个或多个 `ai_upstream`（逻辑上游），注入凭据、转发并（对 SSE）逐块透传。

**`format` 的语义**：`format` 描述**上游**使用的协议格式，不是客户端格式。客户端始终说 OpenAI 协议；v1 只接受与 OpenAI 同协议的上游（`openai`、`ollama`，后者走自己的 OpenAI 兼容端点）。`format=anthropic/azure` 意味着网关必须做请求/响应翻译，因此 v1 配置阶段直接 EMERG，v2 再开。

**v1 明确不做**（避免范围失控）：

| 不做 | 说明 |
|---|---|
| 协议翻译 | 客户端始终说 OpenAI 协议；上游 `format=anthropic/azure` 需要翻译，v1 配置阶段直接 EMERG，v2 再开 |
| multipart 路由 | `/v1/audio/transcriptions` 等表单请求 v1.5 再做 |
| 请求级重试 | POST 非幂等，v1 不做重试；靠选路时跳过故障上游保证可用性。同请求连接阶段 failover 列为可选里程碑（默认 off） |
| 响应体改写 | 响应里的 `model` 字段 v1 原样透传（上游真实名） |
| 主动健康探测 | v1 只有被动摘除；主动探测 v2 |
| token 配额/计费 | v1 只透传/记录上游返回的 usage，不做配额 |
| CORS 预检 | v1 对 `OPTIONS` 返回 405；浏览器场景请在 nginx 层单独处理 |
| 动态管理面 | v1 `/admin` 只读；增删上游 v3 |

**术语**：

- **逻辑上游 / provider**：一个 `ai_upstream` 块，描述"地址 + 协议 + 凭据 + 模型声明"。
- **连接池**：nginx 原生 `upstream {}` 块，描述物理连接、负载均衡、keepalive。`ai_upstream.addr` 可以引用它（`upstream://name`）。

---

## 二、请求生命周期

### 2.1 端点

`{prefix}` = `ai_aggregator_prefix`（默认 `/v1/`）。**prefix 是 `$uri` 的字符串前缀，不是相对于 location 的**：部署在子路径时要包含子路径（`location /ai/` + `ai_aggregator_prefix /ai/v1/`）。

| 端点（相对 prefix） | 方法 | 路由依据 | 响应 | 版本 |
|---|---|---|---|---|
| `models` | GET / HEAD | — | 模块生成 | v1 |
| `models/{model}` | GET | path | 模块生成 | v1 |
| `chat/completions` | POST | `body.model`, `body.stream` | JSON / SSE | v1 |
| `completions` | POST | `body.model`, `body.stream` | JSON / SSE | v1 |
| `embeddings` | POST | `body.model` | JSON | v1 |
| `images/generations` | POST | `body.model` | JSON | v1 |
| `audio/speech` | POST | `body.model` | 二进制流 | v1 |
| `audio/transcriptions` | POST | multipart | JSON | v1.5 |
| 其他路径 | 任意 | — | 404 JSON | — |

规则：

- 方法不匹配时返回 **405 + `Allow`**；未知路径返回 **404 JSON**。
- 已识别但 v1 不支持的端点（如 `audio/transcriptions`）返回 **501 `unsupported_endpoint`**，不要假装 404。
- 内建端点（`/health`、`/healthz`、`/metrics`、`/admin/*`）按 **绝对 `$uri` 精确匹配**，优先级高于 prefix。
- 模型声明是端点无关的：`embeddings` 模型被拿去调 `chat/completions` 时，v1 不做能力校验，让上游 400 透传。

### 2.2 流水线

1. location 已由 nginx 选定；`r->uri` 不以 prefix 开头且不是内建端点 → 404。
2. 方法/端点白名单校验（§2.1）。
3. nginx 的 access/auth 阶段已执行（`auth_request`、`auth_basic`、`allow/deny`、`limit_req`、`limit_conn` 全部生效）。
4. 需要 `model` 的端点：`ngx_http_read_client_request_body` 读完整 body（内存或 temp file）；`client_max_body_size` 生效。
5. `Content-Encoding` 非空 → **415**（v1 不解压请求体）。
6. 解析顶层 `model`（字符串）和 `stream`（布尔）；非法 JSON → **400**。
7. 路由选上游（§三）。
8. 需要时把 body 中 `model` 的值改写为上游真实名（§2.3）。
9. 构造上游请求（§六）；`stream` 或 `audio/speech` 时 `r->upstream->buffering = 0`。
10. 复用 core upstream：`ngx_http_upstream_create(r)` → 填 `u->create_request` / `u->process_header` → `ngx_http_upstream_init(r)`。
11. 非流式缓冲后下发；流式逐块 flush；最后写指标/日志，释放 request ctx。

### 2.3 请求体与 model 改写

- **必须缓冲完整 body**：路由依赖 `model`，且 v1 不做重试，但缓冲仍用于改写和后续可能的 v2 重试。`client_body_temp_path` 的磁盘占用要写进运维文档。
- **JSON 解析**：自带最小解析器（不引第三方依赖），只处理顶层字段；跳过嵌套对象时限制深度；扫描大小上限 `ai_request_max_json`（默认 8m），超过返回 **413**。
- **model 必填**：需要 `model` 的端点缺字段/空串/非字符串 → **400 `model_required`**。
- **stream 类型**：存在且非布尔 → **400**；缺省为 false。
- **改写方式**：只替换 `model` 字符串值在原始 body 中的**字节区间**，其余字节原样保留（不要重新序列化 JSON，否则会改变转义、字段顺序和数值格式）。长度变化时重建 buffer，更新 `Content-Length`，清掉 `Transfer-Encoding`。
- alias 与真实名相同时跳过改写。
- multipart 端点在 v1 不支持；v1.5 再决定是解析表单还是走"默认上游 + 不改写"。

### 2.4 流式（SSE）

- `stream:true`（以及 `audio/speech`）→ `u->buffering = 0`。core upstream 自带 non-buffered 透传 filter，不需要自己实现过滤器；但要参考 proxy 模块处理"响应头何时下发、每个读事件 flush 一次"。
- **禁用 gzip**：在发起上游请求前清掉 `Accept-Encoding`，并置 `r->gzip_tested = 1; r->gzip_ok = 0;`，否则 gzip filter 会攒包，流式变"憋流"。
- 不生成 `Content-Length`；保留上游 `Content-Type: text/event-stream`。
- `ai_upstream_read_timeout`（默认 300s）是**相邻两块数据之间的空闲超时**，不是总时长；长生成不断流就不会超时。
- 客户端断开 → core upstream cleanup 会 abort 上游；记录 `499` 指标。
- 上游中途断开 → 已发响应头的情况下不能再改状态码：发一条 `data: {"error":{"message":"upstream stream aborted","type":"upstream_error"}}\n\n` 后关闭连接，并记录指标。
- **流一旦发出首字节就不允许重试**；v1 本来也不做请求级重试。
- 记录 usage 需要 `ai_usage_tracking on`（默认 off）。开启后，模块会给 `stream:true` 的请求自动补 `stream_options.include_usage=true`（不存在则插入、已存在则合并；客户端显式写 `false` 也会被改成 `true`），因此上游会多发一条 `choices` 为空的 usage 事件——**客户端可见的 SSE 输出会多一条**。

---

## 三、路由算法

### 3.1 两个集合

- **可路由集合（routable）** = 当前 location 引用到的 provider 的静态 `models` ∪（启用发现时）发现到的真实模型。
- **可见集合（visible，`/v1/models` 返回）** = 静态 `models` ∪（`auto_expose on` 时）发现到的模型。

`auto_expose off`（默认）时，发现到的模型**可以路由但不对外列出**；这样既能防止客户端乱传模型名，又不用在发布新模型时改配置。发现失败时，可路由/可见集合退化为静态 `models`。

### 3.2 选择流程

1. 从请求取 `model`（别名）。
2. 候选集 = 当前 location 的 `ai_aggregator_upstreams` 中**声明了该别名**的 provider，每个候选带 `(provider, real_model)`。
3. 候选集为空 → **404 `model_not_found`**。
4. 在候选集内按 `weight` 做**无状态加权随机抽样**（权重是配置期静态值，所有 worker 共用；每次请求独立抽样），跳过处于摘除期的 provider。
5. 全部候选都在摘除期 → **503 `upstream_unavailable`**，带 `Retry-After`（取候选中最短的剩余摘除时间，秒，向上取整）。
6. 同一别名出现在**不同 `format`** 的 provider 上 → 配置期 EMERG（响应形态不一致）。

`weight` 取值 `1..10000`，默认 100。权重只在"同一别名的候选集内部"有意义，跨别名的权重互不影响。

### 3.3 故障摘除（被动）

- 计数：连接失败、DNS 失败、502/503/504、读超时。
- 不计数：其他 4xx、429（429 原样透传，可能导致上游持续限流，但不摘除）。
- 模块按策略主动终止的请求（如响应超过 `ai_upstream_max_response`）**不归咎上游**：照常记指标/日志，但不改变失败计数和摘除状态。
- 连续失败达到 `ai_upstream_max_fails`（默认 2）→ 摘除 `ai_upstream_fail_timeout`（默认 10s）；到期后放一个试探请求，成功恢复。
- 失败计数和摘除截止时间放在**共享区**里，用原子操作读写；所有 worker 看到同一份状态，不需要选路锁。

### 3.4 失败与重试

- **v1 不做请求级重试**：路由时已经跳过摘除中的 provider；选中的 provider 若连接失败，直接返回 502/504。
- 这样避免"POST 已发到上游但客户端收到 502"导致的重复扣费。
- **同请求 failover 是可选里程碑（未排期，默认关闭）**：如果实现，只允许"连接失败/DNS 失败且请求字节尚未发出"时换一个未尝试的候选；首字节之后一律不重试。拟用 `ai_upstream_retry on|off`（默认 off）和 `ai_upstream_retry_tries`（默认 1）。

### 3.5 响应中的 model

- v1 **不回写**响应里的 `model`：客户端看到的是上游真实名。
- 如果 alias=real，二者一致；如果做了别名映射，文档和 `/v1/models` 已足够说明。v2 再评估是否在非流式响应中回写，流式跨 chunk 改写成本高，不建议。

---

## 四、指令总览

### 4.1 location 级

| 指令 | 默认 | 版本 | 说明 |
|---|---|---|---|
| `ai_aggregator on\|off` | off | v1 | 总开关，接管 content handler，ai_aggregator on 只能写在叶子 location 上 |
| `ai_aggregator_prefix <uri>` | `/v1/` | v1 | `$uri` 前缀，必须以 `/` 开头和结尾，uri包含location的前缀，ai API请求前缀 |
| `ai_aggregator_api on\|off` | on | v1 | 是否处理 `{prefix}*`，必须同时配置ai_aggregator_upstreams |
| `ai_aggregator_health on\|off` | on | v1 | 是否处理绝对路径 `/health`、`/healthz` |
| `ai_aggregator_metrics on\|off` | off | v1 | 是否处理绝对路径 `/metrics` |
| `ai_aggregator_admin on\|off` | off | v1 | 是否处理绝对路径 `/admin/*` |
| `ai_aggregator_upstreams <name...>` | — | v1 | 引用 provider，可重复；重复出现为**追加**，同名去重并 WARN |

### 4.2 http 级

| 指令 | 默认 | 版本 | 说明 |
|---|---|---|---|
| `ai_upstream <name> { ... }` | — | v1 | 逻辑上游块，见 §4.3 |
| `ai_key_file <path>` | — | v1 | 凭据库，见 §5 |
| `ai_upstream_connect_timeout` | 10s | v1 | 连接上游超时 |
| `ai_upstream_send_timeout` | 60s | v1 | 向上游发送请求超时 |
| `ai_upstream_read_timeout` | 300s | v1 | 上游相邻数据块空闲超时（流式同样适用） |
| `ai_upstream_max_fails` | 2 | v1 | 连续失败多少次摘除 provider |
| `ai_upstream_fail_timeout` | 10s | v1 | 摘除时长；到期后试探恢复 |
| `ai_upstream_max_response` | 64m | v1 | 上游非流式响应上限。已知 `Content-Length` 超限直接返回 502；chunked/connection-close 没有长度，在传输中累计超限后中止上游连接（响应头可能已下发，客户端看到截断） |
| `ai_request_max_json` | 8m | v1 | 模块愿意解析的请求体上限；实际还须通过 core 的 `client_max_body_size`（默认 1m），见 §九 |
| `ai_usage_tracking on\|off` | off | v1 | 是否解析响应 usage；开启后自动给流式请求注入 `stream_options.include_usage`（有 CPU 成本） |
| `ai_models_cache_zone <name> [size]` | size=1m | v1.5 | 模型自动发现的共享内存空间，auto 发现必配；省略 size 用默认 1m，显式值不得小于按 provider 数计算的元数据下限 |
| `ai_models_discovery on\|off` | off | v1.5 | 自动发现总开关（全局默认）：on 时各 provider 周期性拉取上游模型列表写入共享区，供选路使用；provider 内的 `models_discovery` 可单独覆盖。开启必须配 `ai_models_cache_zone`，且 provider 地址必须是裸 http(s)（不能是 `upstream://`） |
| `ai_models_refresh_interval` | 300s | v1.5 | 两轮成功拉取之间的间隔；0 = 启动后只拉一次、之后不再刷新。provider 内 `models_refresh_interval` 可覆盖 |
| `ai_models_fetch_timeout` | 5s | v1.5 | 单次拉取中 DNS 解析、建连和读写的空闲超时：某阶段连续这么久没有进展就放弃本轮。provider 内 `models_fetch_timeout` 可覆盖 |
| `ai_models_fetch_retries` | 2 | v1.5 | 一轮拉取失败后的额外重试次数，间隔约 1s（带最多 10% 抖动）；用尽后等下一刷新周期。0 = 不重试。provider 内 `models_fetch_retries` 可覆盖 |
| `ai_models_fetch_max_size` | 4m | v1.5 | 单次发现整个响应的缓冲上限；超过则丢弃本轮结果并走重试逻辑。仅 http 级，provider 不可覆盖 |
| `ai_models_stale_ttl` | 3600s | v1.5 | 某 provider 距上一次成功拉取模型列表超过此时长，其共享快照即视为 stale（继续用旧列表服务，只影响 readiness 和指标）；状态在读取时按 `last_success` 派生；0 = 不判 stale。provider 内 `models_stale_ttl` 可覆盖 |
| `ai_models_auto_expose on\|off` | off | v1.5 | 是否把发现到的模型也列入 `/v1/models`；开启后可见集合 = 静态 alias ∪ 发现模型，按名去重。provider 内 `models_auto_expose` 可覆盖 |
| `ai_client_key_file <path>` | — | v1.5 | 内置客户端鉴权：格式 `<client_id> <key> [scope=api,metrics,admin] [allow_upstreams=...] [allow_models=...]`；配置后对应端点必须带 `Authorization: Bearer <key>`，见 §6.1 |

其中 `ai_upstream_max_response`、`ai_request_max_json`、`ai_usage_tracking` 计划在 v1.5 支持 location 级覆盖（location 值优先，例如对大上传接口单独放宽）；当前实现只有 http 级配置。

> **`ai_request_max_json` 不是接收层上限**。请求体还会先经过 core 的 `client_max_body_size`（默认 **1m**）：超限时 nginx 在进入模块前就返回标准 413（默认 HTML 错误页，不是本模块的 JSON 格式）。因此 AI location 上实际生效的请求体上限是 **min(`client_max_body_size`, `ai_request_max_json`)**；要让 `ai_request_max_json` 真正生效，必须把 `client_max_body_size` 配得 ≥ 它（示例配置里两者同为 25m 正是这个原因）。

所有 http 级 `ai_upstream` 块**顺序不限**：引用关系在 `init_main_conf` 统一校验，因此 `upstream://` 引用的原生 `upstream` 块写在后面也可以。

### 4.3 `ai_upstream` 块

| 字段 | 默认 | 版本 | 说明 |
|---|---|---|---|
| `addr <scheme://host[:port]>` | 必填 | v1 | 上游地址。`http://host[:port]` / `https://host[:port]`（默认端口 80/443），或 `upstream://<pool>` 引用原生 `upstream` 块。不能带路径（路径放 `base_path`）；`upstream://` 只借连接池/负载均衡，不走 TLS，
如果是域名，需要配置resolver |
| `format openai\|ollama` | 必填 | v1 | **上游**协议格式，只接受这两个值，其他值配置报错。当前只用来决定发现接口的默认 `models_path`/`models_json_path`；不改写请求/响应（客户端始终按 OpenAI 协议，v1 不做翻译） |
| `base_path <uri>` | `/v1/` | v1 | 上游 API 基路径，必须 `/` 开头结尾。上游请求行 path = `base_path` + 客户端 prefix 之后的 suffix（含 query） |
| `weight <n>` | 100 | v1 | 同一 alias 的候选集内做加权随机选路的相对权重，1..10000；跨 alias 互不影响 |
| `key_ref <ref>` | — | v1 | 引用 `ai_key_file` 里的逻辑名，配置期解析成实际 key；与 `key` 互斥 |
| `key <literal>` | — | 测试 | 内联明文 key；与 `key_ref` 互斥。设计上仅测试用，**按构建类型禁止（release EMERG）尚未实现** |
| `key_header <name>` | `Authorization` | v1 | 注入凭据的请求头名；openai/ollama 相同 |
| `key_scheme <prefix>` | `Bearer` | v1 | 凭据前缀，注入为 `<key_header>: <scheme> <key>`。代码支持空 scheme（不加前缀），但当前配置解析会把空串重置为默认值，实际配不出 |
| `models <alias[=real]...>` | — | v1 | 静态模型声明，空格分隔，可重复出现（追加）。`alias` 对外、`real` 发给上游；同一 provider 内 alias 不得重复，名字不能含空白/引号/反斜杠 |
| `models_exclude <glob...>` | — | v1.5 | 发现结果的排除 glob（支持 `*`/`?`），在加入可路由集合前过滤；不影响 `models` 静态声明 |
| `models_discovery on\|off` | 继承 | v1.5 | 该 provider 是否自动发现模型，缺省继承全局。开启要求：已配 `ai_models_cache_zone`、addr 是裸 http(s)（不能 `upstream://`）、`models_path` 以 `/` 开头、hostname 时需配 `resolver` |
| `models_path <uri>` | 按 format | v1.5 | 发现接口路径：openai `/v1/models`、ollama `/api/tags`，必须以 `/` 开头 |
| `models_json_path <expr>` | 按 format | v1.5 | 从发现响应提取模型名的表达式：openai `data[].id`、ollama `models[].name`。语法：`.` 分字段，`[]` 表示数组迭代，最后一段须为字符串 |
| `models_refresh_interval` | 继承 | v1.5 | 刷新周期，0 = 只拉一次；语义同全局 `ai_models_refresh_interval` |
| `models_fetch_timeout` | 继承 | v1.5 | 单次拉取的 DNS/建连/读写空闲超时；同全局 `ai_models_fetch_timeout` |
| `models_fetch_retries` | 继承 | v1.5 | 失败后的额外重试次数（约 1s 间隔）；同全局 `ai_models_fetch_retries` |
| `models_stale_ttl` | 继承 | v1.5 | 快照 stale 判定阈值；0 = 该 provider 不判 stale；同全局 `ai_models_stale_ttl` |
| `models_auto_expose on\|off` | 继承 | v1.5 | 该 provider 的发现模型是否进入 `/v1/models`；缺省继承全局。只影响可见集合，不影响路由与 `models_exclude` |
| `ssl_verify on\|off` | on | v1 | 对 `https://` 上游是否校验证书；`upstream://` 不走 TLS，此项无效 |
| `ssl_ca_file <path>` | 系统 CA | v1 | 自定义 CA（PEM）；`ssl_verify on` 且未配时用系统 CA |
| `ssl_server_name <name>` | addr host | v1 | TLS SNI 和证书校验主机名，默认 addr 的 host，支持变量；仅 `https://` 地址生效（`upstream://` 不走 TLS） |
| `host_header <name>` | addr host | v1 | 发往上游的 `Host` 头。裸地址默认 `host[:port]`；`upstream://` 默认是 upstream 块名（池名），一般需显式覆盖成真实域名 |
| `connect_timeout` | 继承 | v1 | 覆盖全局 `ai_upstream_connect_timeout`（TCP 建连） |
| `send_timeout` | 继承 | v1 | 覆盖全局 `ai_upstream_send_timeout`（向上游发送请求） |
| `read_timeout` | 继承 | v1 | 覆盖全局 `ai_upstream_read_timeout`（上游数据块间空闲超时，流式同样适用） |

说明：

- `format=openai` 适用于任何 OpenAI 兼容服务；发现路径可以用 `models_path`/`models_json_path` 覆盖，**不再需要 `custom`**。
- `format=ollama` 是预设：发现默认 `/api/tags` + `models[].name`；请求面走 Ollama 的 OpenAI 兼容端点（`/v1/*`）。
- `addr` 只接受 scheme + host + port，**不允许带路径**；路径用 `base_path`。
- `key` 和 `key_ref` 互斥；两者都缺省表示无鉴权上游（如本地 Ollama）。
- `upstream://name` 用于复用 nginx 原生 `upstream` 块：keepalive、backup、`max_fails`、`least_conn`、DNS 等全部照常生效。v1 的裸 `addr host:port` 不做 keepalive，生产建议用 `upstream://`。
- `key_header`/`key_scheme` 仅为兼容非标准网关保留；v1 的 openai/ollama 默认值即可。

---

## 五、凭据库与自动发现

### 5.1 `ai_key_file`

```nginx
ai_key_file /etc/nginx/ai_keys.conf;
```

格式：`<ref_name> <key>`，一行一条，`#` 注释。

```
openai_prod     sk-xxxxxxxx
openai_east     sk-yyyyyyyy
```

规则：

- **master 在配置解析期读取**，fork 后 worker 继承；worker 不碰文件。
- 权限：文件不得有 group/other 权限（`st_mode & 0077 == 0`），属主应为运行 master 的用户。**不要求必须是 root**——容器/非 root 镜像下 nginx master 通常不是 root。
- **不做 mtime 热加载**：key 轮换走 `nginx -s reload`。worker 读 root:600 文件在权限上就不成立，跨 worker 同步 key 也没有标准机制。（客户端 key 的热加载/动态注册见 §12.2，未排期。）
- 日志、错误信息、`/admin` 响应中**绝不出现 key**；配置解析失败只打印 ref 名和路径。

### 5.2 自动发现（v1.5）

执行模型：

- **每个 worker 都注册 timer**（首次 0..1s jitter，之后按 refresh_interval），共享区的 `inflight` 原子标志用 `ngx_atomic_cmp_set` 决定谁去拉；不用互斥锁。只让"首个 worker"注册 timer 的话，该 worker 退出后就再没人刷新。
- **没有跨 I/O 的锁**：拉取期间只置 `inflight`，完成/失败后释放；写回用 seqlock。
- 拉取使用模块自带的异步 HTTP(S) 客户端（DNS + TLS/SNI + 校验 + 读超时 + abort + 响应上限），响应支持 Content-Length、connection-close 和 chunked。这是一个独立子系统，不要指望复用请求路径的代码；hostname 必须配置 http级`resolver`。
- 共享区按 provider 存"模型列表 + 状态 + 最后成功时间"；固定 slot 数据区，写入用 seqlock，读侧无锁。**不要跨进程存指针**，名字池内联在 slot 里。
- 响应超过 `ai_models_fetch_max_size` 直接丢弃；429 目前按普通失败重试（Retry-After 处理是收尾项）。
- 失败保留上一次成功结果；超过 `stale_ttl` 视为 stale（读取时派生），但**继续服务旧列表**；stale 已计入 `/healthz` readiness，发现指标待做。
- 首次启动尚未成功时，回退到静态 `models`；静态也为空时，请求按"模型不存在"处理（404），直到首轮发现成功。
- reload 时用固定 tag 注册共享区，name/size 相同则复用旧数据；不同则冷启动。

`models_json_path` 语法（当前在每次拉取时解析）：

- `.` 分隔字段名；字段后可跟 `[]` 表示数组迭代；最终字段必须是字符串。
- 支持：`data[].id`、`models[].name`、`result.items[].name`。
- 不支持过滤、下标、通配符。非法表达式会让该轮发现失败（提前到配置期 EMERG 是收尾项）。

`models_exclude` 使用简单 glob（`*` / `?`），只作用于发现结果，且在加入可路由集合之前过滤。

---

## 六、鉴权、健康与超时

### 6.1 客户端鉴权

**v1 必须由 nginx 层完成**，文档强制要求至少一种：

```nginx
location /ai/ {
    auth_request /_ai_auth;     # 推荐：外部 IdP / token introspection
    # 或 auth_basic / allow+deny / mTLS
}
```

模块本身不能假设"能访问 location 的人就是合法用户"，否则任何能连上 80 端口的人都能花掉上游 key 的钱。

**v1.5** 增加内置客户端 key：

```nginx
ai_client_key_file /etc/nginx/ai_clients.conf;
```

格式：`<client_id> <key> [scope=...] [allow_upstreams=...] [allow_models=...]`。内置 key 同样 master 读取、600 语义、日志脱敏；配额/计费仍不在模块内做。

实现约定：

- 配置该指令后，所有走 `ai_aggregator_prefix` 的请求必须带 `Authorization: Bearer <key>`；缺失或无效返回 401 `invalid_api_key`（带 `WWW-Authenticate: Bearer`）。
- `scope` 是逗号分隔的授权范围：`api`、`metrics`、`admin`，`all` 表示三者全开；**默认 `api`**。`/metrics` 要求 `metrics` 位，`/admin/` 要求 `admin` 位；范围不匹配按 401 处理。`/health`、`/healthz` 始终免鉴权（探针不能依赖凭据）。
- `allow_upstreams` / `allow_models` 是逗号分隔的精确名单，省略表示不限制；命中模型但客户端无权使用该 provider 或模型名时返回 403 `permission_denied`。
- `/v1/models` 与 `/v1/models/{model}` 按客户端可见性裁剪，不列出无权使用的模型。
- key 用长度无关比较；日志和 admin 响应中不出现 key。未配置 `ai_client_key_file` 时 `/metrics`、`/admin` 不做内置鉴权，仍应配 `allow/deny` 或独立端口。

### 6.2 健康检查

`ai_aggregator_health on` 同时开启两个绝对路径：

| 路径 | 语义 | 返回 |
|---|---|---|
| `/health` | liveness：worker 还在服务 | 恒 200，`{"status":"ok"}`，不检查上游 |
| `/healthz` | readiness：当前 location 引用的 provider 里至少一个可用 | 可用 200，否则 503；body 给计数摘要 |

- 只读缓存/被动状态，**不做同步主动探测**，避免健康检查本身把请求拖死。
- 可用 = 不在摘除期，且（开启发现时）快照不 stale（`stale_ttl=0` 不判 stale）；发现尚未成功过（INIT/FAIL）不降级，仍按静态 `models` 可用。
- body：`{"status":"ok|unavailable","ready":true|false,"providers":{"total":N,"available":M}}`，HTTP 状态 200/503 与 `ready` 一致。
- 每 provider 的详细状态（地址、模型数、最后成功时间、摘除状态）放 `/admin/status`。
- 没有引用任何 provider 时：`/health` 仍 200，`/healthz` 503。

### 6.3 超时与缓冲

| 项 | 默认 | 说明 |
|---|---|---|
| `ai_upstream_connect_timeout` | 10s | 连接上游 |
| `ai_upstream_send_timeout` | 60s | 把请求体发给上游 |
| `ai_upstream_read_timeout` | 300s | 相邻数据块空闲超时，流式同样适用 |
| `client_body_timeout` / `client_header_timeout` / `send_timeout` | nginx 默认 | 客户端侧，模块不覆盖 |
| `ai_upstream_max_fails` / `ai_upstream_fail_timeout` | 2 / 10s | 共享摘除状态，跨 worker 一致 |
| `u->buffering` | 流式/二进制关，其余开 | 模块按端点自动决定 |
| `ai_upstream_max_response` | 64m | 非流式响应上限（已知长度→502；未知长度→中止） |
| `worker_shutdown_timeout` | 运维值 | 流式请求可能很长，reload/退出时要能 drain |

---

## 七、请求头、响应头与错误

### 7.1 头策略

**发往上游**：

- 删除 hop-by-hop：`Connection`、`Keep-Alive`、`Proxy-Connection`、`TE`、`Trailer`、`Transfer-Encoding`、`Upgrade`。
- 删除客户端凭据：`Authorization`、`Proxy-Authorization`、`api-key`、`x-api-key`、`x-goog-api-key`。**永远不要把客户端的 Authorization 透传给上游。**
- 设置 `Host`（`host_header` 或 addr host；`upstream://` 默认取池中第一个 server 的 host）。
- 设置 `Content-Length`（按改写后的 body）。
- 设置 `X-Request-Id`：客户端值符合 `[A-Za-z0-9._-]{1,128}` 则沿用，否则用 `$request_id`。
- 注入上游凭据（按 `key_header` + `key_scheme`）。
- 其余头透传（`OpenAI-Beta`、`OpenAI-Organization`、`Idempotency-Key` 等）。
- 流式请求清掉 `Accept-Encoding`。

**返回客户端**：

- 上游 4xx/5xx：状态码和 body **原样透传**（上游已经是 OpenAI 格式）；只删 hop-by-hop 头。
- 保留 `Content-Type`、`Retry-After`、`x-ratelimit-*`。
- 增加 `X-Request-Id`、`X-AI-Upstream: <provider>`、`X-AI-Model: <real>`。
- 网关自己生成的错误用 OpenAI 格式 JSON。
- v1 不回写响应 `model`。

### 7.2 错误映射

| 场景 | 状态 | `error.code` |
|---|---|---|
| 未知路径 | 404 | `not_found` |
| 已识别但 v1 不支持 | 501 | `unsupported_endpoint` |
| 方法不允许 | 405 + `Allow` | `method_not_allowed` |
| 缺 `model` / 类型错误 | 400 | `model_required` / `invalid_request_error` |
| JSON 非法 | 400 | `invalid_json` |
| 请求体超过 `ai_request_max_json` | 413 | `request_too_large` |
| 请求体带 `Content-Encoding` | 415 | `unsupported_content_encoding` |
| 模型不在可路由集合 | 404 | `model_not_found` |
| 所有候选被摘除 | 503 | `upstream_unavailable` |
| 连接失败 / DNS 失败 | 502 | `upstream_connect_error` |
| 上游读超时 | 504 | `upstream_timeout` |
| 上游返回 4xx/5xx | 原状态 | 原 body |
| 流中上游断开 | 已发头 | `data: {"error":...}` 后关闭 |
| 客户端中途断开 | 499（仅指标） | — |

错误 body 统一：

```json
{"error":{"message":"...","type":"invalid_request_error","param":null,"code":"model_not_found"}}
```

不要把上游 URL、证书、key、内部 IP 写进错误信息。

> 注：连接失败、DNS 失败、读超时这类由 core upstream 直接终结的错误，v1 默认走 nginx 的错误页（502/504）。要统一成上面的 JSON，需要在 location 里配置 `error_page 502 504 = @ai_error;`，并提供一个返回 JSON 的内部 location；详见架构文档 §8.8。

---

## 八、可观测性

### 8.1 nginx 变量

| 变量 | 说明 |
|---|---|
| `$ai_provider` | 逻辑上游名 |
| `$ai_model` | 客户端请求的别名 |
| `$ai_upstream_model` | 实际转发给上游的模型名 |
| `$ai_stream` | `0/1` |
| `$ai_status` | 最终返回给客户端的状态码 |
| `$ai_ttfb` | 上游首块数据耗时（ms）；流式即首 token 块，非流式等于完整响应耗时 |
| `$ai_client` | 通过内置鉴权的客户端标识（`ai_client_key_file` 的 `client_id`）；未启用鉴权或未通过时为 `-` |
| `$ai_usage_input_tokens` / `$ai_usage_output_tokens` | 仅 `ai_usage_tracking on` 且上游返回 usage 时有值。input 归一化为 `prompt_tokens`（缺省 `input_tokens`），output 归一化为 `completion_tokens`（缺省 `output_tokens`）；例如 embeddings 只有 prompt/total，output 为空（`-`） |
| `$ai_usage_source` | `upstream`（拿到 usage）/ `missing`（开了 tracking 但成功响应没给 usage）；未开启或非代理请求为 `-` |
| `$ai_request_bytes` / `$ai_response_bytes` | 请求体字节数 / 上游响应体字节数（chunked/SSE 按解码后计），供拿不到 usage 时按字节兜底计费 |

非 AI 请求上变量为空（日志里显示 `-`）。建议 access_log 至少包含 `$request_id`、`$ai_client`、`$ai_provider`、`$ai_model`、`$ai_stream`、`$ai_status`、`$ai_ttfb`、`$body_bytes_sent`。流式的 `$ai_ttfb` 只能在 non-buffered 路径上测（响应头到达 ≠ 首 token 到达，不要用 `u->state->header_time` 冒充）。

usage 抓取是流式的：在响应字节流里直接定位 `"usage": {...}` 对象（对象缓冲上限 16KB）并在收齐后立即解析，**与响应体总大小和 usage 字段位置无关**；只有上游确实没返回 usage（或 usage 对象异常巨大）时才会标记 `missing`，由字节数兜底。

### 8.2 指标（`ai_aggregator_metrics on`）

- 当前实现：
  - `ai_requests_total{provider,code,stream,worker}`
  - `ai_request_duration_seconds`（histogram，{provider,worker}，仅代理请求）
  - `ai_upstream_requests_total{provider,code,worker}`
  - `ai_upstream_up{provider}`（被动状态：是否在摘除期）
  - `ai_models_discovered{provider}`、`ai_models_stale{provider}`
  - `ai_models_last_success_timestamp_seconds{provider}`
  - `ai_usage_tokens_total{provider,type,worker}`（`type=input|output`，仅 `ai_usage_tracking on` 且上游返回 usage 时累加）
  - `ai_usage_missing_total{provider,stream,worker}`（开了 tracking 但成功响应没给 usage 的次数，供计费兜底/告警）
- 未做：`model` 标签（等 v2 评估基数）、`ai_ttfb_seconds`。

多 worker：v1 默认每 worker 独立计数，额外加 `worker="N"` 标签，由 Prometheus 聚合；不要为了合并计数引入热路径共享内存锁。`model` 标签在 `auto_expose` 打开后可能变多，v2 再评估基数控制。

---

## 九、资源上限与运维语义

| 限制 | 默认 | 行为 |
|---|---|---|
| `client_max_body_size` | nginx 默认 | 超限 413 |
| `ai_request_max_json` | 8m | 超限 413 |
| `ai_upstream_max_response` | 64m | 超限 502 |
| `ai_models_fetch_max_size` | 4m | 丢弃该轮发现结果 |
| provider 数 / 每 provider 模型数 | 无硬限 | 实现时建议 1024 / 8192，超出 EMERG |
| 并发上游连接 | 受 `worker_connections` 约束 | 文档提示上游连接也占 connection |

> AI location 上实际生效的请求体上限是 **min(`client_max_body_size`, `ai_request_max_json`)**。`client_max_body_size` 在 core 层先检查（默认 1m），超限时在进入模块前就返回标准 413（默认 HTML 错误页，不是本模块的 JSON 格式）；要让 `ai_request_max_json` 真正生效，必须把它配得 ≥ 后者。

**reload / 退出**：

- 配置变更走 `nginx -s reload`；key 变更同样走 reload（见 §5.1）。
- 发现缓存跨 reload 复用（同名同 size + 固定 tag）；否则冷启动。
- 旧 worker drain 流式请求，最长 `worker_shutdown_timeout`；超时会被截断，文档要写明。

**启动行为**：

- 配置解析阶段**不做阻塞式 DNS**。hostname 上游在首次连接时用 `resolver` 解析；未配 `resolver` 的 hostname 在配置期 EMERG，避免 DNS 抖动导致 `nginx -s reload` 失败。
- 字面 IP 在配置期校验。
- 自动发现不在启动时同步拉取，`/v1/models` 在首轮成功前只返回静态模型。

---

## 十、校验表

| 阶段 | 条件 | 处理 |
|---|---|---|
| 解析期 | `ai_aggregator_prefix` 不以 `/` 开头/结尾，或含 `..` | EMERG |
| 解析期 | `base_path` 不以 `/` 开头/结尾 | EMERG |
| 解析期 | `weight` 不在 1..10000 | EMERG |
| 解析期 | `format` 不是 `openai`/`ollama`（v1） | EMERG（v2 预留） |
| 解析期 | `key` 与 `key_ref` 同时出现 | EMERG |
| 解析期 | release 构建使用内联 `key` | EMERG |
| 解析期 | `models_json_path` 语法非法 | EMERG |
| 解析期 | `addr` 语法错误，或 https 但 nginx 未编 SSL | EMERG |
| init_main_conf | `ai_key_file` 不可读，或 group/other 有权限 | EMERG |
| merge_loc_conf | `ai_aggregator on` 所在 location 有子 location | EMERG |
| merge_loc_conf | 同 location 有 `proxy_pass`/`fastcgi_pass`/`uwsgi_pass`/`scgi_pass`/`grpc_pass`/`memcached_pass`/`content_by_lua*`/`dav_methods`/`root`/`alias` | 能检测则 EMERG；跨模块无公开检测 API 时由本模块 handler 优先，文档约束（见架构文档 §16） |
| merge_loc_conf | 同 location 有 `index`/`autoindex` | WARN（会被 content handler 静默跳过） |
| merge_loc_conf | 同 location 有 `try_files` | WARN（precontent 内部跳转可能绕过或落到别处） |
| merge_loc_conf | `ai_aggregator_api on` 且 `ai_aggregator_upstreams` 为空 | EMERG |
| merge_loc_conf | `ai_aggregator_admin on` 与 `api on` 同 location | WARN（建议分离） |
| init_main_conf | `ai_upstream` 重名 | EMERG |
| merge_loc_conf | location 引用未定义的 provider | EMERG |
| init_main_conf | `addr upstream://name` 的 name 未定义 | EMERG |
| init_main_conf | 同一 alias 出现在不同 `format` 的 provider | EMERG |
| init_main_conf | `models_discovery on` 但未配 `ai_models_cache_zone` | EMERG |
| init_main_conf | 发现/域名上游需要 `resolver` 但未配置 | EMERG |
| init_main_conf | `ssl_verify off` | WARN（显式不安全） |
| 运行期 | hostname 解析失败 | provider 标记 down，不阻断其他上游 |
| 运行期 | 发现拉取失败 | 保留上次成功结果，限速日志 |
| 运行期 | 连续失败达到 `max_fails` | 摘除 `fail_timeout` |

阶段说明：`解析期` = 指令 handler；`init_main_conf` = 所有 http 级块解析完之后（此时 `upstream {}` 已完整，可解析 `upstream://`）；`merge_loc_conf` = location 配置合并时（此时 provider 表已就绪，location 可以解析对 provider 的引用）。

**兼容说明**：`auth_request`、`auth_basic`、`access`、`limit_req`、`limit_conn`、`satisfy`、`internal` 都在 content 阶段之前执行，与本模块兼容且推荐使用。

---

## 十一、配置示例

```nginx
http {
    # 自动发现和 hostname 类型的 addr 都需要 resolver（启动期不做阻塞 DNS）
    resolver 127.0.0.53 valid=30s ipv6=off;

    ai_key_file /etc/nginx/ai_keys.conf;

    ai_upstream_connect_timeout 10s;
    ai_upstream_send_timeout    60s;
    ai_upstream_read_timeout    300s;

    # v1.5 自动发现全局默认
    ai_models_cache_zone       ai_models 4m;
    ai_models_discovery        off;
    ai_models_refresh_interval 300s;
    ai_models_fetch_timeout    5s;
    ai_models_fetch_retries    2;
    ai_models_fetch_max_size   4m;
    ai_models_stale_ttl        3600s;

    upstream openai_east_pool {
        server east.api.example.com:443;
        keepalive 32;
        keepalive_requests 1000;
        keepalive_timeout 60s;
    }

    # 逻辑上游：声明顺序不限，引用在 init_main_conf 校验
    ai_upstream openai_prod {
        addr    https://api.openai.com;
        format  openai;
        key_ref openai_prod;
        weight  100;
        models  gpt-4o gpt-4o-mini text-embedding-3-small;

        # v1.5 可选：自动发现（发现到的模型可路由，但默认不在 /v1/models 列出）
        models_discovery on;
        models_exclude   '*-deprecated';
    }

    ai_upstream openai_east {
        addr            upstream://openai_east_pool;
        format          openai;
        key_ref         openai_prod;          # 同 key 多区域
        weight          50;
        host_header     east.api.example.com;
        ssl_server_name east.api.example.com;
        models          gpt-4o;
    }

    ai_upstream ollama_local {
        addr    http://127.0.0.1:11434;
        format  ollama;
        weight  10;
        models  llama3.1:8b qwen2.5:7b;
        models_discovery on;
        models_path      /api/tags;
        models_json_path 'models[].name';
    }

    server {
        listen 80;

        # 对外 OpenAI 兼容面。客户端鉴权必须由 nginx 层完成。
        location /ai/ {
            ai_aggregator            on;
            ai_aggregator_prefix     /ai/v1/;
            ai_aggregator_api        on;
            ai_aggregator_health     off;
            ai_aggregator_metrics    off;
            ai_aggregator_admin      off;
            ai_aggregator_upstreams  openai_prod openai_east ollama_local;

            client_max_body_size  25m;
            ai_request_max_json   25m;

            auth_request /_ai_auth;
        }

        location = /_ai_auth {
            internal;
            proxy_pass http://auth_svc:8080/verify;
        }

        # 内建端点按绝对 URI 匹配，必须单独用 location 覆盖
        location = /health {
            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    on;
            ai_aggregator_upstreams openai_prod;
        }

        location = /healthz {
            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    on;
            ai_aggregator_metrics   off;
            ai_aggregator_admin     off;
            ai_aggregator_upstreams openai_prod openai_east ollama_local;
        }

        location = /metrics {
            allow 10.0.0.0/8;
            deny  all;

            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    off;
            ai_aggregator_metrics   on;
            ai_aggregator_upstreams openai_prod openai_east ollama_local;
        }
    }

    # 管理面：单独端口 + 白名单
    server {
        listen 127.0.0.1:9001;
        allow  10.0.0.0/8;
        deny   all;

        location / {
            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    off;
            ai_aggregator_metrics   on;
            ai_aggregator_admin     on;
            ai_aggregator_upstreams openai_prod openai_east ollama_local;
        }
    }
}
```

`/admin` v1 只读端点：

| 路径 | 内容 |
|---|---|
| `GET /admin/upstreams` | provider 列表、addr、format、模型数、摘除状态（不含 key） |
| `GET /admin/models` | 每个 provider 的静态/发现模型、最后成功时间、stale 标记 |
| `GET /admin/status` | 版本、worker 数、zone 使用量、配置加载时间 |

v1 不允许通过 `/admin` 增删上游或改配置（v3 再设计持久化语义）。

---

## 十二、版本演进

保持指令形状**只增不改**：

| 版本 | 新增 | 不破坏 |
|---|---|---|
| **v1** | OpenAI 同协议网关、静态 `models` + alias、SSE、加权随机路由 + 共享被动摘除、TLS（https + SNI + 证书校验）、超时/缓冲、变量/指标、只读 admin | — |
| **v1.5** | 自动发现（openai/ollama）、`models_exclude`、`auto_expose` 可见集合、`ai_client_key_file`、multipart 端点 | 关闭发现时行为同 v1 |
| **v2** | Anthropic/Azure 协议翻译、租户级 `models_allow`、主动健康探测 | 默认行为不变 |
| **v2.5** | `key_source vault\|kms`（替换 `key_ref` 的解析后端） | `key_ref` 语义不变 |
| **v3** | `/v1/realtime` WS、`/admin` 动态上游增删 | 静态配置路径不变 |
| **可选（未排期）** | 连接阶段安全 failover（`ai_upstream_retry` / `ai_upstream_retry_tries`） | 默认关闭，行为同 v1 |
| **可选（未排期）** | 客户端 key 热加载/动态注册（见 §12.2）；当前变更需 reload | 静态 `ai_client_key_file` 语义不变 |

**关键不变量**：

1. `ai_aggregator on` 默认只暴露 OpenAI 兼容面 + `/health`、`/healthz`；`/metrics`、`/admin` 默认关。
2. 自动发现只解决"上游有哪些模型"，不解决别名映射；别名映射永远是静态配置。
3. 客户端鉴权是部署前提：模块不假设"能连上就是合法用户"。
4. 凭据与上游定义分离（`key_ref` + `ai_key_file`），release 构建禁用内联 `key`。
5. 自动发现默认不对外列出（`auto_expose off`），但发现的模型可用于路由；`auto_expose on` 时列入 `/v1/models` 并去重。
6. `ai_upstream` 只允许出现在 `http` 级；用 `include` 拆文件，在 `init_main_conf` 统一校验。
7. key 轮换与配置变更统一走 `nginx -s reload`；不做 mtime 热加载（客户端 key 热加载见 §12.2，未排期）。

### 12.1 可选里程碑：连接阶段 failover

- 不在 v1/v2 主线，默认不做；需要时再加，默认 off。
- 只在**连接失败/DNS 失败**、请求字节尚未发出时，换一个未尝试的候选重试；最多 `ai_upstream_retry_tries` 次。
- 上游已返回响应头、流式已发出首字节、或请求体已开始发送 → 一律不重试。
- 同一请求内记录已尝试的候选，避免重复选同一个 provider。
- 拟用指令：`ai_upstream_retry on|off`（默认 off）、`ai_upstream_retry_tries <n>`（默认 1）。

### 12.2 可选里程碑：客户端 key 热加载 / 动态注册

**问题**：`ai_client_key_file`（以及 `ai_key_file`）在 master 的 `init_main_conf` 一次性读取，
新增用户或轮换 token 必须改文件并 `nginx -s reload`。reload 本身是平滑的（监听 socket 不断、
旧 worker 处理完存量请求后退出），低频变更没问题；但两类场景不合适：

- **自助注册/频繁轮换**：每次变更都触发 worker churn；长 SSE 连接会把旧 worker 拖到流结束。
- **规模变大**：请求期对 clients 表是线性扫描（常量时间比较），client 数上千后每请求 CPU 线性上涨。

**拟方案（未排期，默认关闭）**：

1. **共享区 + mtime 轮询**：clients 表放进独立 shared zone；worker 周期性 `stat()` key 文件，
   mtime/ino 变化时在 worker 内解析并校验（保留 600 语义），用与发现快照相同的 seqlock
   整体发布，请求路径无锁读取。key 只存 SHA-256，比较改为常量时间哈希比较。
   reload 时按签名复用/重建 zone。
2. **v3 `/admin` 动态接口**：注册/吊销写入同一共享区的写路径；持久化语义（文件与内存一致性）
   届时再设计。

**约束**：

- 指令形状只增不改：静态 `ai_client_key_file` 语义保持，热加载是额外开关（拟名 `ai_client_key_watch on`）。
- 默认仍走 reload 路径；不允许匿名访问的原则不变。
- 需要处理 worker 间一致性、reload 与 zone 签名、吊销延迟（可接受"最多一个轮询周期"）。

---

## 十三、测试计划（最低要求）

- **配置负例**：§十 中每条 EMERG 一个 `nginx -t` 用例；WARN 也必须能看到日志。
- **mock upstream**：支持正常响应、慢首包、SSE 分块、4xx/5xx/429、连接后立即断开、响应体超限。
- **路由**：别名命中、未知模型 404、权重分布（统计校验）、摘除与恢复、跨 format 冲突。
- **流式**：首字节延迟、分块及时到达（不要整包攒齐）、客户端中途断开、上游中途断开、gzip 已关闭。
- **请求体**：缺 model、非法 JSON、超限、带 `Content-Encoding`、alias→real 改写后字节完全一致（除目标区间）、`Content-Length` 正确。
- **安全**：客户端 `Authorization` 不被透传、key 不出现在日志/`/admin`、文件权限校验生效。
- **发现**：成功、失败保留旧值、stale、reload 复用 zone、kill 掉持有 timer 的 worker 后其他 worker 继续刷新。
- **资源/稳定性**：长流式 + `worker_shutdown_timeout`、大量并发、reload 下不断流、内存不增长。
- **Sanitizer**：ASan 跑全量；TSan 跑并发/共享区用例（WSL2 下 TSan 可能需要先 `sudo sysctl vm.mmap_rnd_bits=28`，这是临时调整，不要持久化）。

---

## 十四、一句话总结

v1 是一个"OpenAI 同协议、按模型路由、凭据集中、默认安全"的 AI 网关：`ai_aggregator` 管 location 面，`ai_upstream` 管逻辑上游，物理连接尽量复用 nginx `upstream`；静态声明为主、自动发现可选且默认不对外暴露；所有内建端点和配置校验、超时、流式和鉴权语义都在这份文档里定死，后续版本只做加法。
