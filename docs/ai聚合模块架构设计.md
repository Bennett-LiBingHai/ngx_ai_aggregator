# AI 网关模块架构设计（v1）

> 配套文档：[ai聚合模块设计.md](ai聚合模块设计.md)。
> 行为、指令语义、错误码、版本范围以设计文档为准；本文只回答"在 nginx C 模块里怎么实现"。
>
> 目标环境：nginx 1.30.x，HTTP module，纯 C，无第三方运行时依赖，支持 `--add-module` 与 `--add-dynamic-module`。

---

## 一、架构目标与约束

1. **复用 core upstream**：连接、SSL、chunked 解码、缓冲、超时、cleanup 尽量交给 `ngx_http_upstream_t`，模块只实现"选谁、发什么、怎么读头"。
2. **热路径无锁**：请求处理只做只读查表、无状态加权随机和共享区原子计数；共享内存用于自动发现快照和 provider 摘除状态。
3. **配置期不做阻塞 DNS**：`addr` 里的 hostname 必须走 `resolver`，避免 DNS 抖动导致 `nginx -s reload` 失败。
4. **密钥只在 master 读取**：worker 不打开 `ai_key_file`，fork 继承内存中的 key。
5. **流式是主路径**：SSE 不能整包 buffer，不能因 gzip/过滤器攒包。
6. **v1 只做 OpenAI 同协议**：客户端始终说 OpenAI；`format` 描述上游协议，v1 只接受 `openai`/`ollama`。

---

## 二、分层视图

```
┌─────────────────────────────────────────────────────────────┐
│ 协议层  ngx_ai_aggregator_handler.c                         │
│ URI/方法分发 · 读 body · JSON 提取/改写 · SSE 桥接 · 响应生成 │
├─────────────────────────────────────────────────────────────┤
│ 路由层  ngx_ai_aggregator_router.c                          │
│ alias→候选集 · 权重选择 · 被动摘除 · /v1/models 聚合          │
├─────────────────────────────────────────────────────────────┤
│ 上游层  ngx_ai_aggregator_upstream.c                        │
│ core upstream 集成 · 请求构造 · 响应头解析 · 流式/缓冲         │
├─────────────────────────────────────────────────────────────┤
│ 发现层  ngx_ai_aggregator_discovery.c                       │
│ worker timer · 异步 HTTP(S) 客户端 · 共享区发布/读取          │
├─────────────────────────────────────────────────────────────┤
│ 平台层  ngx_ai_aggregator_config.c / _zone.c / _metrics.c    │
│ 配置装载 · 内存池 · 共享区 · 变量 · 指标 · 内建端点            │
└─────────────────────────────────────────────────────────────┘
```

请求路径只穿过前三层；发现层完全在离线路径（worker timer），只通过共享区快照与请求路径交互。

---

## 三、nginx 挂载点

### 3.1 模块形态

- `ngx_module_t` 类型 `NGX_HTTP_MODULE`。
- 只使用两个 conf：
  - `ngx_ai_aggregator_main_conf_t`：`http` 级，保存所有 provider、key、全局默认、provider 名索引。
  - `ngx_ai_aggregator_loc_conf_t`：location 级，保存开关、prefix、引用的 provider、覆盖项。
- 不注册 filter，不注册 rewrite/access 阶段的业务 handler；靠 content handler 完成分发。

### 3.2 回调表

| nginx 回调 | 实现函数 | 工作内容 |
|---|---|---|
| `preconfiguration` | `ngx_ai_aggregator_add_variables` | 注册 `$ai_*` 变量 |
| `create_main_conf` | `ngx_ai_aggregator_create_main_conf` | 初始化 provider 数组、默认值 |
| `init_main_conf` | `ngx_ai_aggregator_init_main_conf` | 校验 provider、读 key 文件、解析 `upstream://`、建全局别名索引、创建 SSL 上下文、注册共享区 |
| `create_loc_conf` | `ngx_ai_aggregator_create_loc_conf` | 默认值、provider 引用数组 |
| `merge_loc_conf` | `ngx_ai_aggregator_merge_loc_conf` | 继承默认值、解析 provider 引用、**安装 content handler**、构建 per-location 静态路由表 |
| `init_process` | `ngx_ai_aggregator_init_process` | 注册发现 timer；摘除状态在共享 zone 里，由 zone init 挂好指针（选路本身无状态） |
| `exit_process` | `ngx_ai_aggregator_exit_process` | 停止 discovery timer、关闭在途发现连接 |
| `init_module` | `ngx_ai_aggregator_init_module` | 可选的最终一致性检查（共享区签名、构建信息） |

### 3.3 为什么用 `clcf->handler`

在 `merge_loc_conf` 里：

```c
ngx_http_core_loc_conf_t *clcf;
clcf = ngx_http_conf_get_module_loc_conf(cf, ngx_http_core_module);
clcf->handler = ngx_ai_aggregator_handler;
```

`ngx_http_update_location_config()` 会把它赋给 `r->content_handler`，content phase 优先调用它，不再跑 content-phase handler 列表。结果：

- `index`/`autoindex` 被静默跳过（设计文档要求 WARN）。
- `proxy_pass` 等其他 content 模块被本模块覆盖，**不会报错**——这是设计文档"同 location 互斥"约束的实现限制，见 §16。
- `root`/`alias` 不会生效（静态模块的 content handler 不会执行）。
- `auth_request`/`access`/`limit_req`/`limit_conn`/`rewrite` 等更早的阶段照常执行。

选择 content handler 而不是 content-phase 注册，是因为语义上"这个 location 归我"，且不需要和 proxy 等模块争夺 phase 顺序。

---

## 四、源码组织

| 文件 | 职责 |
|---|---|
| `ngx_ai_aggregator.h` | 公共类型、枚举、宏、跨文件函数声明 |
| `ngx_ai_aggregator_module.c` | `ngx_module_t`、指令表、conf create/merge、lifecycle、handler 安装 |
| `ngx_ai_aggregator_config.c` | `ai_upstream` 块解析、`models`/`models_json_path` 解析、key 文件、引用解析、校验 |
| `ngx_ai_aggregator_handler.c` | content handler、端点分发、读 body、生成 `/v1/models`、health/metrics/admin 入口 |
| `ngx_ai_aggregator_router.c` | 静态别名索引、发现模型查询、候选集、无状态加权随机、被动摘除、`/v1/models` 聚合 |
| `ngx_ai_aggregator_upstream.c` | `u->conf` 初始化、请求构造、响应头解析、流式/缓冲、finalize |
| `ngx_ai_aggregator_json.c` | 最小 JSON 扫描器、`model`/`stream` 提取、字节区间改写、`models_json_path` 求值 |
| `ngx_ai_aggregator_discovery.c` | timer、异步 HTTP(S) 客户端状态机、JSON 模型解析、共享区发布 |
| `ngx_ai_aggregator_zone.c` | 共享区布局、seqlock、快照读写、reload 签名 |
| `ngx_ai_aggregator_health.c` | `/health`、`/healthz` |
| `ngx_ai_aggregator_metrics.c` | 计数器、`/metrics` 渲染 |
| `ngx_ai_aggregator_admin.c` | `/admin/upstreams`、`/admin/models`、`/admin/status` |
| `ngx_ai_aggregator_variables.c` | `$ai_*` 变量取值 |
| `ngx_ai_aggregator_util.c` | 字符串、哈希、glob、格式转换等小工具 |

`config` 必须列出全部源文件（见 §14）。纯逻辑文件（json/router 的查表部分/util）尽量不依赖 `ngx_http_request_t`，方便单测。

> 当前已落地的文件：`ngx_ai_aggregator.h`、`ngx_ai_aggregator_module.c`、`ngx_ai_aggregator_config.c`、`ngx_ai_aggregator_handler.c`、`ngx_ai_aggregator_upstream.c`、`ngx_ai_aggregator_variables.c`、`ngx_ai_aggregator_admin.c`。
> M0 + 凭据 + 静态路由 + SSE + 非流式 chunked + 加权随机/被动摘除已实现：
> 非流式透传、`ai_key_file`/`key_ref` 注入、顶层 JSON `model` 解析、
> alias→real 改写、`/v1/models` 生成、端点白名单、流式/非流式两种
> chunked 解码、无状态加权随机选路、共享区被动摘除，以及 https/TLS
> （SNI、证书校验、ssl_verify off），以及自动发现（HTTP/HTTPS 拉取、共享快照、
> 路由接入、`auto_expose` 可见集合、stale readiness、指标、`$ai_*` 变量、
> `/admin` 只读端点、`ai_client_key_file` 客户端鉴权）。剩余 TTFB/usage 指标等。

---

## 五、核心数据结构

### 5.1 配置期（cycle pool，只读）

```c
typedef struct {
    ngx_str_t           name;          /* ai_upstream 名字 */
    ngx_uint_t          index;         /* 全局稳定下标 */

    ngx_ai_format_t     format;        /* v1: OPENAI / OLLAMA */
    ngx_url_t           url;           /* addr 解析结果；no_resolve=1 */
    ngx_str_t           scheme;        /* http / https / upstream */
    ngx_str_t           upstream_name; /* upstream:// 的名字 */
    ngx_http_upstream_srv_conf_t *uscf;/* upstream:// 解析结果 */

    ngx_str_t           base_path;     /* 默认 /v1/ */
    ngx_uint_t          weight;        /* 1..10000 */

    ngx_str_t           key_ref;
    ngx_str_t           key;           /* 解析后的 secret（config pool） */
    ngx_str_t           key_header;    /* 默认 Authorization */
    ngx_str_t           key_scheme;    /* 默认 Bearer */

    ngx_array_t        *models;        /* ngx_ai_model_t[]，静态声明 */
    ngx_array_t        *exclude;       /* glob 字符串数组 */

    ngx_flag_t          discovery;
    ngx_str_t           models_path;
    ngx_ai_json_path_t  json_path;
    ngx_msec_t          refresh_interval;
    ngx_msec_t          fetch_timeout;
    ngx_uint_t          fetch_retries;
    ngx_msec_t          stale_ttl;
    ngx_flag_t          auto_expose;

    ngx_ssl_t          *ssl;           /* https 时的客户端 SSL 上下文 */
    ngx_flag_t          ssl_verify;
    ngx_str_t           ssl_server_name;
    ngx_str_t           host_header;

    ngx_msec_t          connect_timeout;
    ngx_msec_t          send_timeout;
    ngx_msec_t          read_timeout;

    ngx_http_upstream_conf_t  upstream_conf;  /* 给 core upstream 用 */
} ngx_ai_provider_t;

typedef struct {
    ngx_str_t           alias;         /* 对外名 */
    ngx_str_t           real;          /* 上游名；alias==real 时同值 */
    ngx_uint_t          flags;         /* STATIC | DISCOVERED */
    ngx_uint_t          provider;      /* provider index */
} ngx_ai_model_t;
```

> `key` 指向 cycle pool 里的副本；worker fork 后只读。绝不能把 key 放进共享区、日志或 admin 响应。

### 5.2 路由期（配置期构建 + worker 私有状态）

```c
typedef struct {
    ngx_uint_t          provider;      /* provider index */
    ngx_str_t           real;          /* 指向 provider 配置里的字符串 */
    ngx_uint_t          weight;
} ngx_ai_candidate_t;

typedef struct {
    ngx_str_t           alias;
    ngx_array_t        *candidates;    /* ngx_ai_candidate_t[]，权重静态；选择无状态 */
} ngx_ai_route_group_t;

typedef struct {
    ngx_ai_route_group_t  *static_routes;  /* 配置期构建，alias 哈希 */
    ngx_uint_t            *providers;      /* 本 location 引用的 provider 下标 */
    ngx_uint_t             nproviders;
} ngx_ai_route_table_t;
```

每个 location 在 `merge_loc_conf` 构建 `route_table`：从引用的 provider 的静态 `models` 生成 alias → candidates。发现模型不进静态表，请求时再按 provider 查共享区快照。

共享摘除状态：

```c
typedef struct {
    ngx_atomic_t        fails;         /* 连续失败次数 */
    ngx_atomic_t        until;         /* 摘除截止时间（ms） */
} ngx_ai_eject_t;

typedef struct {
    uint32_t            magic;
    uint32_t            version;
    uint64_t            signature;     /* provider 名/顺序签名 */
    uint32_t            nproviders;
    ngx_ai_eject_t      slots[NGX_AI_MAX_PROVIDERS];
} ngx_ai_eject_sh_t;
```

worker 私有状态只保留指标计数：

```c
typedef struct {
    ngx_ai_counters_t  *counters;      /* 每 worker 指标 */
    ngx_pool_t         *pool;          /* init_process 创建 */
} ngx_ai_worker_state_t;
```

摘除状态用固定大小的共享 zone（`ai_aggregator_eject`），`fails/until` 用原子读写，
所有 worker 看到同一份；选路本身无状态，不需要 `current_weight`，也不需要在
请求路径上加锁。reload 时用 provider 名/顺序签名判断复用还是清零。

### 5.3 请求期（request pool）

```c
typedef struct {
    ngx_http_request_t *request;
    ngx_uint_t          provider;
    ngx_str_t           alias;          /* 客户端请求名 */
    ngx_str_t           real;           /* 实际转发名（可能复制自共享区） */
    ngx_str_t           request_id;
    ngx_uint_t          stream:1;
    ngx_uint_t          body_rewritten:1;
    ngx_uint_t          response_started:1;
    ngx_uint_t          status;
    ngx_msec_t          start_ms;
    ngx_msec_t          first_byte_ms;
    ngx_chain_t        *rewritten_body;
    off_t               usage_in;
    off_t               usage_out;
    ngx_ai_route_group_t *route;
} ngx_ai_ctx_t;
```

用 `ngx_http_set_ctx(r, ctx, ngx_ai_aggregator_module)` 挂到请求上；变量、finalize、日志都从这里取。

### 5.4 共享区（发现快照）

```c
typedef struct {
    uint32_t        magic;
    uint32_t        version;
    uint64_t        signature;     /* provider 集合 + 发现配置的哈希 */
    uint32_t        nproviders;
    uint32_t        generation;
    uint32_t        slot_size;     /* 每 provider 固定 slot 大小 */
    uint32_t        reserved;
    ngx_shmtx_sh_t  lock;          /* 共享锁本体；ngx_shmtx_t 放 main conf */
} ngx_ai_zone_hdr_t;

typedef struct {
    ngx_atomic_t  seq;          /* seqlock：奇数=写入中 */
    ngx_atomic_t  state;        /* INIT / OK / STALE / FAIL */
    ngx_msec_t    last_success_ms;
    ngx_msec_t    last_attempt_ms;
    uint32_t      inflight;     /* 0/1，原子 */
    uint32_t      name_count;
    uint32_t      data_len;
    uint32_t      data_off;     /* 相对 slot 起点的偏移 */
} ngx_ai_zone_provider_t;
```

slot 数据区是**扁平只读结构**：`[u32 count][u32 hash_size][hash buckets][name pool]`，字符串按 `u16 len + bytes` 打包。不存指针，不跨进程解引用。

### 5.5 生命周期/归属表

| 数据 | 分配位置 | 生命周期 | 谁写 |
|---|---|---|---|
| provider / model / 静态路由表 | cycle pool | 整个 cycle | master（解析期） |
| key | cycle pool | 整个 cycle | master |
| provider 摘除状态 | `ai_aggregator_eject` shared zone | 跨 reload（签名不变时复用） | 所有 worker 原子更新 |
| 指标计数 | worker state pool | worker 生命周期 | 本 worker |
| 请求 ctx / 改写 body | request pool | 单个请求 | 本请求 |
| 发现快照 | shared zone | 跨 reload（同签名） | 抢到锁的 worker |
| 指标 | worker 状态（原子） | worker 生命周期 | 本 worker |

---

## 六、配置装载流水线

按 nginx 的顺序：**parse → `init_main_conf` → `merge_servers`（含 `merge_loc_conf`）**。

### 6.1 解析期

- `ai_upstream <name> { ... }`：在临时 provider 结构里填字段；重复名先记下来，`init_main_conf` 报 EMERG。
- `addr`：用 `ngx_parse_url(cf->pool, &u)`，设置 `u.no_resolve = 1`，只做语法/字面 IP 校验；hostname 留给运行期 `resolver`。
- `models`：解析 `alias=real`，校验非空、无空白。
- `models_json_path`：编译成操作数组（字段名 + 是否迭代数组）。
- `ai_key_file`：只记路径；文件读取放 `init_main_conf`（此时仍是 master）。
- `ai_aggregator*`：location 级字段直接存 loc conf，不做跨引用校验。

### 6.2 `init_main_conf`

按顺序：

1. 检查 provider 重名、`key`/`key_ref` 互斥、`weight` 范围、`format` 合法性、`models_json_path` 已编译。
2. 读取 `ai_key_file`：按行解析 `<ref> <key>`；校验 `st_mode & 0077 == 0`；把 key 复制进 cycle pool，清空文件缓冲。
3. 解析 `upstream://`：从 `ngx_http_upstream_main_conf_t->upstreams` 里按 `uscf->host` 找到带 `NGX_HTTP_UPSTREAM_CREATE` 的 srv conf；找不到 EMERG。这个阶段所有 `upstream {}` 都已解析完，所以**块顺序无关**。
4. 创建 https 客户端 SSL 上下文：`ngx_ssl_create` + `ngx_ssl_ciphers`/`ngx_ssl_protocols`；`ssl_verify on` 时加载系统 CA 或 `ssl_ca_file`。nginx 未编 SSL 时，遇到 `https` 直接 EMERG。
5. 解析 `resolver`：从 http 级默认 loc conf 取 `ngx_resolver_t`；有 hostname 或启用发现但无 resolver → EMERG。
6. 构建全局 provider 名索引（名字 → provider index），供 `merge_loc_conf` 使用。
7. 校验"同一 alias 出现在不同 format 的 provider"（全局保守检查）。
8. 注册共享 zone：`ngx_shared_memory_add(cf, &name, size, &ngx_ai_aggregator_module)`，`init = ngx_ai_zone_init`，`data = main_conf`。使用固定 tag 以便 reload 复用；size 变化由 nginx core 报错。

### 6.3 `merge_loc_conf`

1. 合并开关和默认值。
2. 把 `ai_aggregator_upstreams` 的名字解析成 provider index；找不到 → EMERG（此时 provider 表已完整）。
3. `api on` 且 provider 为空 → EMERG。
4. 检查 `clcf->locations != NULL`（嵌套 location）→ EMERG。
5. 构建 `route_table`：静态 alias 哈希 + 引用 provider 列表。**发现模型不在此表**。
6. 设置 `clcf->handler`。
7. `index`/`autoindex` 已配置 → WARN；`clcf->handler` 已被其他模块占用 → EMERG（只能覆盖 dav 这类显式设置 handler 的模块，见 §16）。

### 6.4 `init_process`

1. 用 `ngx_create_pool` 创建 worker 状态 pool。
2. 共享摘除 zone 在 zone init 里初始化并把 slot 指针挂到 provider；`init_process` 只分配指标计数。选路本身无状态。
3. 为每个启用发现的 provider 注册 timer：`ngx_event_t` + `ngx_add_timer(ev, jitter)`。**每个 worker 都注册**，共享区 `inflight` + `ngx_shmtx_trylock` 决定谁真正拉取。
4. 记录 `ngx_exiting`，退出时不再发起新拉取。

---

## 七、请求处理状态机

```
              ┌──────────────┐
              │   handler    │
              └──────┬───────┘
                     │
      ┌──────────────┼───────────────────────────┐
      │ 内建端点      │ API 端点                   │ 其他
      ▼              ▼                           ▼
 /health /healthz  method/endpoint 校验        404 JSON
 /metrics /admin/*       │
      │            ┌─────┴─────┐
      │            │ 需要 body? │
      │            └─────┬─────┘
      │              yes │ no
      │                  ▼
      │        read_client_request_body
      │                  │
      │            parse model/stream
      │                  │
      │            route -> rewrite body
      │                  │
      │            upstream_init
      │                  │
      │        process_header -> send_response
      │          (buffered / non-buffered)
      ▼                  ▼
   生成响应          finalize + metrics
```

### 7.1 handler 入口

```c
static ngx_int_t
ngx_ai_aggregator_handler(ngx_http_request_t *r)
{
    ctx = ngx_pcalloc(r->pool, sizeof(ngx_ai_ctx_t));
    ngx_http_set_ctx(r, ctx, ngx_ai_aggregator_module);

    /* 1. 绝对路径内建端点优先 */
    if (health/metrics/admin 命中) { return 生成响应; }

    /* 2. API 前缀与方法/端点校验 */
    if (!api || !uri_has_prefix(r->uri, prefix)) { return 404; }
    if (!endpoint_supported(r)) { return 405/501; }

    /* 3. 不需要 body 的端点：直接生成 */
    if (endpoint_is_models(r)) { return 生成 /v1/models; }

    /* 4. 需要 body：读完后进入回调 */
    rc = ngx_http_read_client_request_body(r, ngx_ai_body_ready);
    if (rc >= NGX_HTTP_SPECIAL_RESPONSE) { return rc; }
    return NGX_DONE;
}
```

`ngx_http_read_client_request_body` 会增加 `r->main->count`；回调里要么调用 `ngx_http_upstream_init(r)`，要么 `ngx_http_finalize_request(r, rc)`，二者都会平衡引用计数。

### 7.2 body 读取与改写

- 设置 `r->request_body_in_single_buf = 1`；如果 body 落到 temp file，在 `ai_request_max_json` 上限内读回内存；超过上限返回 413（当前实现是 body 读完后在 `ngx_ai_read_body` 里检查，不是提前中止读取）。
- 解析只需顶层 `model`/`stream`：`ngx_ai_json` 用流式扫描，跳过嵌套值，限制深度和总大小。
- 改写只替换 `model` 字符串值的字节区间，保留其余字节；长度变化时重建 chain，替换 `r->request_body->bufs`（core upstream 在 `init_request` 里会从 `r->request_body->bufs` 赋值给 `u->request_bufs`）。同时更新 `Content-Length`（在 `create_request` 里按 chain 计算）。
- alias == real 时跳过改写。

### 7.3 内建端点

`/v1/models`、`/health`、`/healthz`、`/metrics`、`/admin/*` 都由模块直接生成，不走 upstream：

- 生成 `r->headers_out`（`Content-Type`、`Content-Length`），`ngx_http_send_header` + `ngx_http_output_filter`。
- `HEAD /v1/models` 只发头。
- `/v1/models` 的可见集合按设计文档 §3.1；发现快照读取见 §10.4。
- `/health` 不查上游；`/healthz` 只读被动状态和快照时间，不做同步探测。

### 7.4 finalize

- 上游成功：由 core upstream 负责 close/finalize；模块在 `u->finalize_request` 回调里记录状态、耗时、usage。
- 路由阶段错误：模块直接发 JSON 并 `ngx_http_finalize_request(r, status)`。
- 客户端断开：core upstream 的 cleanup 会 abort；模块只记 499 计数。

---

## 八、上游集成（core upstream）

### 8.1 复用什么

`ngx_http_upstream_init(r)` 是公开函数，proxy 模块走的就是这条路。复用后自动获得：

- 连接建立、`resolver` 解析、连接超时；
- TLS 握手、SNI、证书校验（`u->conf->ssl*`）；
- chunked 解码、`Content-Length` 处理、缓冲到内存/temp file；
- non-buffered 模式下的逐块下发；
- 请求 cleanup、客户端断开 abort；
- `u->state` 的 header/response 时间。

不能复用/需要自己做的：

- 状态行与响应头解析（`u->process_header`）；
- 请求构造（`u->create_request`）；
- provider 选择、请求体改写、错误 JSON（路由阶段）；
- 发现用的离线 HTTP 客户端。

### 8.2 `u->conf` 初始化

每个 provider 在配置期持有一份 `ngx_http_upstream_conf_t`。请求时：

```c
u = r->upstream;
u->conf = &provider->upstream_conf;
u->conf->connect_timeout = provider->connect_timeout;
u->conf->send_timeout    = provider->send_timeout;
u->conf->read_timeout    = provider->read_timeout;
u->conf->buffering       = 1;   /* 请求时按 stream 覆盖 u->buffering */
u->conf->next_upstream   = 0;   /* 默认不重试；连接阶段 failover 为可选里程碑 */
u->conf->intercept_errors = 0;
```

还需要填的字段（参考 proxy 的默认值）：

- `buffer_size`、`busy_buffers_size`、`max_temp_file_size`、`temp_file_write_size`、`bufs`、`temp_path`；
- `hide_headers` / `pass_headers`，并用 `ngx_http_upstream_hide_headers_hash()` 构建 `hide_headers_hash`（至少隐藏 hop-by-hop 头）；
- `request_buffering = 0`（body 已读完，避免 core 再读客户端 body）；
- `ignore_client_abort = 0`（客户端断开要 abort）；
- `ssl`、`ssl_name`、`ssl_server_name`、`ssl_verify`（见 §8.6）。

### 8.3 两种地址模式

**A. 裸 `addr host:port`**：填 `u->resolved`。

```c
u->resolved = ngx_pcalloc(r->pool, sizeof(ngx_http_upstream_resolved_t));
u->resolved->host = provider->url.host;
u->resolved->port = provider->url.port;
u->resolved->no_port = provider->url.no_port;
/* 字面 IP：直接给 sockaddr；hostname：留给 core 用 resolver */
```

core 会走 `ngx_http_upstream_create_round_robin_peer`，支持 resolver，但**不启用 keepalive**。

**B. `upstream://name`**：填 `u->conf->upstream = provider->uscf`。

core 会使用该 srv conf 的 `peer`，于是 keepalive、backup、`max_fails`、`least_conn`、upstream zone 全部照常工作。这是生产推荐的模式。

### 8.4 回调

| `ngx_http_upstream_t` 字段 | 模块实现 | 说明 |
|---|---|---|
| `create_request` | `ngx_ai_upstream_create_request` | 构造 HTTP/1.1 请求链 |
| `process_header` | `ngx_ai_upstream_process_status_line` → `ngx_ai_upstream_process_header` | 解析状态行和头 |
| `finalize_request` | `ngx_ai_upstream_finalize` | 记录状态/usage/指标 |
| `input_filter_init` / `input_filter` | 不设置 | `u->buffering=0` 时 core 用默认 non-buffered filter |
| `u->buffering` | 请求时按 `stream` / `audio/speech` 置 0/1 | 流式关键 |
| `u->request_bufs` | 由 core 从 `r->request_body->bufs` 赋值 | 改写后要替换 `r->request_body->bufs` |

`u->process_header` 解析要点：

- 状态行用 `ngx_http_parse_status_line`；头用 `ngx_http_parse_header_line`。
- 填 `u->headers_in.status_n`、`status_line`、`content_length_n`、`chunked`、`connection_close`，并把头 push 进 `u->headers_in.headers`。
- 之后 core 的 `ngx_http_upstream_process_headers` 会把头复制到 `r->headers_out`，并处理 chunked/body；模块不需要自己发响应头。
- 解析器参数（buffer/header 上限）沿用 core 的值；遇到非法头返回 `NGX_HTTP_UPSTREAM_INVALID_HEADER`。

### 8.5 请求构造

`create_request` 里按设计文档 §7.1 生成请求：

- 请求行：`method` + `base_path + suffix` + `r->args` + `HTTP/1.1`；
- 删除客户端 `Authorization`/`api-key`/`x-api-key`/hop-by-hop；
- 设置 `Host`、`Content-Length`、`X-Request-Id`、上游凭据；
- body chain 直接复用 `u->request_bufs`（已在 §7.2 改写）；
- 不要手动加 `Connection: close`；keepalive 由 peer 模块和响应头决定。

### 8.6 TLS

- TLS 代码全部在 `#if (NGX_HTTP_SSL)` 下；无 SSL 构建仍能编译，配置 `https://` 时 EMERG。
- `https` provider 在配置期创建 `ngx_ssl_t`；请求时同时设置 `u->ssl = 1`（bit 标志）
  和 `u->conf->ssl = provider->ssl_ctx`（真正的上下文），只设一个不会握手。
- `ssl_verify on`：有 `ssl_ca_file` 时用 `ngx_ssl_trusted_certificate` 加载；
  否则 `SSL_CTX_set_default_verify_paths()` 用系统 CA；再
  `SSL_CTX_set_verify(SSL_VERIFY_PEER)`。`ssl_verify off` 不启用校验。
- SNI：裸 addr 时 core 默认用 `u->resolved->host`；`ssl_server_name` 显式覆盖时
  编译成常量 complex value 放进 `u->conf->ssl_name`，并设 `ssl_server_name = 1`。
- `upstream://` + TLS 暂未支持（池按 HTTP 处理）。
- 校验主机名由 core 的 `ngx_ssl_check_host` 完成；失败按 502 处理。
- **不要调用 `ngx_ssl_client_session_cache`**：它会在 SSL_CTX 上装一个
  new-session 回调，要求 `c->ssl` 是 `ngx_ssl_connection_t`；自动发现用原始
  OpenSSL 连接共享同一个 SSL_CTX，会触发该回调并崩溃。因此
  `ssl_session_reuse = 0`。

### 8.7 流式

- `stream` 或 `audio/speech`：`u->buffering = 0`。core 的默认 non-buffered filter 会逐块送到客户端，不需要自定义 `input_filter`。
- 发起上游请求前清掉 `Accept-Encoding`，并置 `r->gzip_tested = 1; r->gzip_ok = 0;`。
- `read_timeout` 是块间空闲超时；不要用总时长限制长回答。
- 客户端断开由 core cleanup 处理；不要在 finalize 里二次 finalize。
- 首字节时间在 non-buffered 路径上记录到 `ctx->first_byte_ms`；非流式可用 `u->state->response_time`。

### 8.8 错误路径的边界

core upstream 的 `ngx_http_upstream_finalize_request` / `ngx_http_upstream_send_response` 是 **static**，模块无法替换。因此：

- **路由阶段错误**（400/404/405/413/415/501/503）由模块直接生成 OpenAI JSON。
- **上游返回的 4xx/5xx**：core 把状态和头复制给客户端，body 原样透传，已经是 OpenAI JSON。
- **连接失败/DNS 失败/读超时**：core 会用 nginx 的默认 502/504 错误页，模块的 `finalize_request` 回调在响应即将结束时才被调用，**无法安全地替换 body**。
  - v1 推荐在 location 里配置 `error_page 502 504 = @ai_error;`，由运维提供一个返回 OpenAI JSON 的命名 location；模块文档里给出示例。
  - 或者接受 nginx 默认错误页，作为已知边界。
  - v1.5 再评估"模块自管连接层"或"内部错误 location"的方案。

这一点必须写进实现验收标准，避免以为所有错误都已经是 JSON。

---

## 九、路由实现

### 9.1 静态别名索引

- `merge_loc_conf` 里把本 location 引用的 provider 的 `models` 全部展开成 `(alias, provider, real, weight)`。
- 用配置期哈希（`ngx_hash_t` 或自建开放寻址）把 `alias` 映射到 `ngx_ai_route_group_t`；group 里是候选数组。
- 同一 alias 在多个 provider 上出现 → 同一 group 的多个候选；不同 format → `init_main_conf` EMERG。

### 9.2 发现模型查询

- 请求的 `model` 不在静态索引时，遍历本 location 引用的、启用发现的 provider。
- 对每个 provider 读共享区快照（§10.4），做名字查找；命中则把真实名复制进 request pool，生成一个候选。
- 快照读取失败/超时（seqlock 重试上限）→ 当作该 provider 没有这个模型，继续其他 provider；全部失败 → 404。
- `auto_expose` 只影响 `/v1/models` 的可见集合，不影响这里。

### 9.3 无状态加权随机

- 权重是配置期静态值，所有 worker 相同；每次请求独立按权重抽样，不维护每 worker 的 `current_weight`。
- 选择：对可用候选累加 `total`，取 `rnd = ngx_random() % total`，再按候选权重区间落点选中。
- 不引入热路径共享锁，也不会出现每 worker 的 WRR 状态漂移。
- 若未来要求严格平滑轮询，需要把 `current_weight` 放共享区并引入互斥/原子操作；当前不做。
- 权重只在同一 alias 的候选内比较；跨 alias 无意义。

### 9.4 被动摘除（共享状态）

- `ai_aggregator_eject` 是固定大小的 shared zone：header + `NGX_AI_MAX_PROVIDERS` 个 `{fails, until}` slot。
- provider 的 `index` 作为 slot 下标；zone init 把 `p->eject` 指向对应 slot。
- 连续失败阈值/摘除时长来自 `ai_upstream_max_fails` / `ai_upstream_fail_timeout`（默认 2 / 10s）。
- 失败：`ngx_atomic_fetch_add(&slot->fails, 1)`；达到阈值置 `until = now + fail_timeout` 并清零 fails。
- 成功：清空 fails/until。
- 选择时读 `until`，`until == 0 || until <= now` 才可用；到期后允许试探，试探失败立即重摘。
- 原子读写，无锁；多 worker 并发计数存在轻微竞争，但摘除决策是安全的。
- reload：zone 大小固定；header 里的 provider 名/顺序签名不变则复用状态，变化则清零。
- 429 和其他 4xx 不计数；全部候选被摘除 → 503 JSON，带 `Retry-After`。

> **同请求 failover 不在当前范围**：`u->conf->next_upstream = 0`，选中的 provider 失败后
> 只记账/摘除，不换候选。如果以后实现，只允许连接阶段的 failover（请求字节尚未发出），
> 首字节之后不重试；详见设计文档"可选里程碑"。

### 9.5 `/v1/models`

- 可见集合：所有引用 provider 的静态 `models` ∪（`auto_expose on` 时）发现快照。
- 按 alias 去重；按声明顺序或字典序稳定输出；`id` = alias，`owned_by` = `ai-gateway`（避免暴露 provider 细节）。
- 大列表直接在响应 buffer 里拼 JSON，不经过 request body 路径。

---

## 十、自动发现子系统

### 10.1 timer

- 每个 worker 在 `init_process` 为每个启用发现的 provider 注册一个 `ngx_event_t`；首次延迟 = `0..1s` jitter（用 `ngx_random()`）。
- timer 触发：
  1. 若 `ngx_exiting` → 跳过，不再发起新拉取。
  2. 用 `ngx_atomic_cmp_set(&slot->inflight, 0, 1)` 抢拉取权；抢不到 → 按 `refresh_interval` 重排。
  3. 抢到后发起异步拉取；完成/失败时释放 `inflight`，按 `refresh_interval` + 10% jitter 重排。
- 失败最多重试 `ai_models_fetch_retries` 次，间隔 1s；重试仍失败后保留旧快照。
- 不需要共享锁：`inflight` 原子标志保证同一 provider 只有一个 worker 写；发布用 seqlock。
- **已知缺口：worker 中途退出/崩溃时 `inflight` 不释放。** 当前 `inflight`
  只在 `ngx_ai_discovery_succeeded()` / `ngx_ai_discovery_failed()` 里通过
  `ngx_ai_discovery_release()` 清零。若 worker 在拉取途中被 reload 换下、
  收到 TERM/QUIT，或直接崩溃，`exit_process` 只删 timer、关连接
  （`ngx_ai_discovery_exit()`），不会释放 `inflight`；而共享区只在配置签名
  变化时整体清零，相同配置 reload 会复用 zone。结果是 `inflight` 停在 1，
  后续所有 worker 的 claim 都失败，该 provider 的自动发现永久停摆，直到
  master 重启或配置签名变化。
  建议修复：
  1. `ngx_ai_discovery_exit()` 对每个 state 调 `ngx_ai_discovery_release()`
     （覆盖优雅退出/reload）；
  2. 共享 slot 增加 `owner_pid` + `claim_time`，claim 成功者写入；其他 worker
     发现租约超过 `fetch_timeout` + 余量时强制 `inflight = 0` 接管
     （覆盖 SIGKILL/段错误等无法执行清理的退出方式）。

### 10.2 异步 HTTP(S) 客户端

状态机（每个 provider 同一时间最多一个）：

```
RESOLVE → CONNECT → TLS_HANDSHAKE → SEND_REQUEST → RECV_HEADERS
       → RECV_BODY(cap) → PARSE_JSON → PUBLISH → CLOSE
```

- 连接：`ngx_event_connect_peer`；读/写事件驱动，带 `fetch_timeout` 定时器。
- DNS：`ngx_resolve_start` / `ngx_resolve_name`，使用 http 级 `resolver`；hostname + 未配 resolver 配置期 EMERG。
- TLS：直接用 OpenSSL 的 `SSL_connect` / `SSL_read` / `SSL_write`，SNI 用 `SSL_set_tlsext_host_name`，主机名用 `X509_check_host` / `X509_check_ip_asc`。**不复用** nginx 的 `ngx_ssl_create_connection`，避免它的 client session cache 回调要求 `c->ssl` 是 `ngx_ssl_connection_t`。
- HTTP：HTTP/1.1 GET，发 `Connection: close` / `Accept-Encoding: identity`；解析状态行/头；支持 Content-Length、connection-close 和 **chunked**（增量解码，忽略 chunk extensions/trailers）；body 总量超过 `ai_models_fetch_max_size` 直接丢弃。429 Retry-After 暂未处理。
- 退出：`exit_process` 里取消 timer、关闭连接；不要在关闭后回调里访问已释放的 pool。

### 10.3 共享区布局

```
zone
 ├─ ngx_ai_models_hdr_t
 └─ provider slot × N   （N = 配置期 provider 数）
      ├─ ngx_ai_models_slot_t（seq/inflight/last_success/count/data_len/state）
      └─ name pool（[u16 大端长度][bytes]...，线性扫描）
```

- `slot_size = align_down((zone_size - sizeof(hdr)) / N, 16)`；zone 总大小不足 → EMERG。
- 使用固定 slot，不做 `ngx_slab_alloc/free`，避免碎片和跨 reload 的引用失效。
- 发现结果超过 slot 数据区：截断并记录 WARN，不会写坏相邻 slot。
- 单 provider 模型名用线性扫描；数量大时 v2 再换成只读哈希。

### 10.4 发布/读取协议

写（已通过 `inflight` 原子标志保证单写者，不需要锁）：

```c
seq++ (odd);
slot->state = OK;
slot->last_success = now;
write count / data_len / name pool;
seq++ (even);
```

读（请求路径，无锁）：

```c
for (retry = 0; retry < 3; retry++) {
    seq1 = ngx_ai_seq_load(&slot->seq);
    if (seq1 & 1) { cpu_relax(); continue; }
    /* 在 request pool 里复制需要的数据；不要保留共享区指针 */
    seq2 = ngx_ai_seq_load(&slot->seq);
    if (seq1 == seq2) { success; break; }
}
```

- 写者由 `slot->inflight` 的 `ngx_atomic_cmp_set` 选出；读路径完全不取锁。
- `slot->seq` 用 `volatile` 读 + `ngx_memory_barrier()` 构成 seqlock；读到奇数或前后不一致就重试。
- 请求路径只判断"模型名是否存在"，发现的真实名就是请求名，不需要把名字复制出共享区。
- 读取失败时按"该 provider 没有该模型"处理，绝不阻塞请求。
- `generation` 用于调试和 `/admin` 展示，不作为一致性依据。

### 10.5 reload 与签名

- zone 用固定 tag 注册；reload 时若 name/size 相同，nginx 复用旧 zone，发现数据不需要冷启动。
- header 里存 `signature = hash(provider 名 + 顺序 + 发现开关 + models_path + models_json_path)`；zone init 时校验：
  - 相同 → 复用旧快照；
  - 不同 → 清零整个 zone，按新 provider 数组重新挂 slot。
- provider index 可能在 reload 后变化，**slot 指针在 zone init 里按新数组重建**，不能假设下标稳定。
- zone size 变化时 nginx 会拒绝复用（shared zone size changed）；需要运维显式调整。

### 10.6 失败与 stale

- 失败保留上一次成功数据；没有成功过时 `state = FAIL`，有数据则保持旧快照。
- `last_success` 超过 `ai_models_stale_ttl` 视为 stale；请求仍可路由到旧模型列表。状态由 `ngx_ai_discovery_state()` 在读取时派生（0 = 不判 stale）。
- `/healthz` 已按可用 provider 数返回 200/503：可用 = 不在摘除期且（发现开启时）快照不 stale；未引用任何 provider 时 503。
- 发现日志按 provider 限速：60s 内最多一条，被压掉的条数在下一条里汇总；`/metrics` 已输出 discovered/stale/last_success，失败次数指标未做。

---

## 十一、并发与内存

### 11.1 热路径原则

- 请求路径**不加锁**：静态哈希只读；发现快照 seqlock 读取；选路是无状态加权随机；摘除状态在共享区原子读写。
- 共享区只在发现写回时加 `ngx_shmtx`，且不跨 I/O。
- 指标用 `ngx_atomic_fetch_add`；每 worker 独立计数，`/metrics` 带 `worker` 标签。

### 11.2 内存归属

- 配置/密钥：cycle pool，master 读，fork 只读。
- 请求：`r->pool`；不要 malloc；改写 body 从 request pool 分配。
- 发现客户端：worker 状态 pool；连接关闭时释放临时 buffer。
- 共享区：固定 arena；不做动态 slab。
- 清理：request pool 自动释放；上游连接由 core cleanup 关闭；发现连接在 `exit_process` 关闭。

### 11.3 body 与 temp file

- `client_max_body_size` 先挡住过大请求；`ai_request_max_json` 再挡需要解析的 body。
- 需要解析时设置 `r->request_body_in_single_buf = 1`；如果落到 temp file，在上限内读回内存。
- 改写后的 body 是一个 chain，替换 `r->request_body->bufs`；不要修改原 buf 的内容（可能被其他模块引用）。
- 大 body/长响应依赖 `client_body_temp_path` / `u->conf->temp_path`，运维文档要说明磁盘占用。

### 11.4 reload/退出

- reload：新 cycle 解析配置、新 worker 启动；旧 worker drain。发现 zone 按签名复用或重置。
- 流式请求可能持续数分钟；`worker_shutdown_timeout` 是硬上限，超时会被截断。
- `exit_process` 里停止 timer；在途发现连接关闭；不要再向共享区写数据。

---

## 十二、可观测性实现

| 变量 | 取值位置 |
|---|---|
| `$ai_provider` | `ctx->provider` → provider name |
| `$ai_model` | `ctx->alias` |
| `$ai_upstream_model` | `ctx->real` |
| `$ai_stream` | `ctx->stream` |
| `$ai_status` | `ctx->status`（finalize/日志时写） |
| `$ai_ttfb` | 流式在 non-buffered 首块记录；非流式用 `u->state->response_time` |
| `$ai_usage_*` | `ai_usage_tracking on` 时解析非流式响应或流式末块 |
| `$ai_request_id` | `ctx->request_id`（客户端合法值或 `$request_id`） |

- 变量在 `preconfiguration` 注册，用 `ngx_http_get_variable_index` 预取索引；get handler 只读 ctx，不做解析。
- usage 解析在响应完成时做：非流式在 finalize 前扫描 buffer/temp file；流式在 non-buffered filter 缓存最后一段（只保留尾部，避免整包驻留）。
- 指标计数在请求开始/结束各一次；`/metrics` 只读计数器，不做聚合计算。
- 调试日志建议按模块分 category：`ai_config`、`ai_route`、`ai_upstream`、`ai_discovery`、`ai_zone`，默认 ERROR，排障时开 `debug`。

---

## 十三、安全边界

1. **key 隔离**：只在 master 的 cycle pool；worker 不打开文件；不进共享区、日志、admin、core dump（建议文档提示 `worker_rlimit_core` 谨慎）。
2. **客户端凭据**：上游请求构造时无条件删除客户端 `Authorization`/`api-key`/`x-api-key`/`x-goog-api-key`；不要因为"看起来像上游 key"就放行。
3. **客户端鉴权**：v1 由 nginx `auth_request`/`auth_basic`/mTLS/`allow+deny` 负责；模块不提供匿名可用性保证。内置 `ai_client_key_file` 已实现：master 读取、600 语义、日志脱敏、key 长度无关比较、`scope`（api/metrics/admin）授权、401/403 与 `/v1/models` 可见性裁剪；`/health`、`/healthz` 始终免鉴权。
4. **TLS**：`ssl_verify` 默认 on；`ssl_verify off` 配置期 WARN；`upstream://` + https 必须显式 `ssl_server_name`。
5. **admin**：只读、单独端口、`allow/deny`；响应中不出现 key、不出现上游响应体。
6. **错误信息**：不回显上游 URL、内部 IP、证书细节、key。
7. **请求走私/头注入**：请求构造时校验/过滤 `\r\n`；头名/头值使用 nginx 解析后的结构，不拼接原始客户端行。

---

## 十四、构建与打包

原 `config` 有两个问题（骨架里已修正）：

1. `ngx_module_type=` 为空。动态构建时 `auto/module` 会用空变量名拼 `_MODULES`/`_SRCS`，源文件不会进入构建。
2. 静态构建分支写的是 `HTTP_FILTER_MODULES=`（覆盖为空），且没有把模块名加到 `HTTP_MODULES`。

现在统一成标准模板（同时支持静态和动态）：

```sh
ngx_addon_name=ngx_ai_aggregator_module

ngx_module_type=HTTP
ngx_module_name=ngx_ai_aggregator_module
ngx_module_srcs="$ngx_addon_dir/ngx_ai_aggregator_module.c \
                  $ngx_addon_dir/ngx_ai_aggregator_config.c \
                  $ngx_addon_dir/ngx_ai_aggregator_handler.c \
                  $ngx_addon_dir/ngx_ai_aggregator_router.c \
                  $ngx_addon_dir/ngx_ai_aggregator_upstream.c \
                  $ngx_addon_dir/ngx_ai_aggregator_json.c \
                  $ngx_addon_dir/ngx_ai_aggregator_discovery.c \
                  $ngx_addon_dir/ngx_ai_aggregator_zone.c \
                  $ngx_addon_dir/ngx_ai_aggregator_health.c \
                  $ngx_addon_dir/ngx_ai_aggregator_metrics.c \
                  $ngx_addon_dir/ngx_ai_aggregator_admin.c \
                  $ngx_addon_dir/ngx_ai_aggregator_variables.c \
                  $ngx_addon_dir/ngx_ai_aggregator_util.c"

ngx_module_incs=
ngx_module_deps=
ngx_module_libs=

. auto/module
```

构建命令：

```sh
# 静态
./configure --add-module=... && make
# 动态
./configure --with-compat --add-dynamic-module=... && make modules
```

CI 至少覆盖：静态构建、动态构建、`--with-compat`、无 SSL 构建（`https` 配置必须 EMERG）、`nginx -t` 正负例。

---

## 十五、测试策略

### 15.1 可单测的纯逻辑

- `ngx_ai_aggregator_json.c`：合法/非法 JSON、转义、嵌套跳过、`model` 字节区间、长度变化、超限。
- `models_json_path`：`data[].id`、嵌套数组、字段缺失、非字符串、非法表达式。
- 请求构造：头剥离、Host、Content-Length、request id、注入凭据。
- 响应头解析：状态行、重复头、chunked、Content-Length/Transfer-Encoding 冲突、超长头。
- 路由：alias 命中、权重分布、摘除恢复、发现模型复制。

### 15.2 集成测试

- mock upstream：正常、慢首包、SSE 分块、4xx/5xx/429、连接后立即断开、响应超限、非法 JSON。
- 流式 timing：验证每块及时到达（不是整包攒齐）；慢客户端背压；客户端中途断开；上游中途断开。
- reload：发现数据复用、key 轮换、旧 worker drain。
- 配置负例：§6 的每条 EMERG 都对一个 `nginx -t`。
- TLS：自签 CA、错误 CA、SNI 不匹配、`ssl_verify off`。
- 发现：DNS 失败、超时、429、body 超限、worker 崩溃后其他 worker 接管。

### 15.3 工具

- ASan 全量跑；TSan 跑共享区/并发用例（WSL2 下 TSan 可能需要临时 `sudo sysctl vm.mmap_rnd_bits=28`，不要持久化）。
- 故障注入：编译期 `NGX_AI_TEST_*` 宏，强制解析失败、连接失败、慢响应、共享区写冲突。
- fuzz：JSON 扫描器和 `models_json_path` 求值。

---

## 十六、风险与待决问题

| # | 风险 | 影响 | 建议 |
|---|---|---|---|
| 1 | `proxy_pass` 等跨模块 content handler 无法可靠探测 | 设计文档要求的互斥 EMERG 做不到 | `clcf->handler` 保证本模块优先；文档+lint 规避；`clcf->handler` 已被占用时 EMERG |
| 2 | core upstream 部分函数是 static | 不能替换错误响应/主动 abort 路径 | 里程碑 0 做 spike：`create_request`/`process_header`/non-buffered 全链路跑通再展开 |
| 3 | 连接类错误（502/504）不是 OpenAI JSON | 客户端错误处理不一致 | v1 用 `error_page` 兜底或标记已知边界；v1.5 评估内部错误 location |
| 4 | 响应头解析器需要自己写 | 约 200–300 行，易漏边界 | 以 proxy 的 `process_status_line`/`process_header` 为蓝本，测试覆盖重复头/冲突头/超长头 |
| 5 | 发现快照读取一致性 | 读到半写数据/悬空字符串 | seqlock + 复制进 request pool；读失败按未命中处理 |
| 6 | zone reload 后 provider 下标变化 | 数据串位 | header 签名 + 按名字重建；不假设下标稳定 |
| 7 | body 缓冲内存/磁盘 | 大请求打爆 worker | `client_max_body_size` + `ai_request_max_json` + temp file 上限 |
| 8 | 流式 flush/背压 | 首 token 延迟、客户端慢导致内存增长 | `u->buffering=0`；不额外攒包；测试慢客户端 |
| 9 | TTFB 语义 | 指标误导 | 流式测首块，非流式用 `u->state->response_time`；文档写清 |
| 10 | 离线发现客户端的 DNS/TLS | 实现量大、易泄漏连接 | 独立子系统；统一超时/abort/上限；`exit_process` 清理 |
| 11 | 裸 `addr` 无 keepalive | 高 QPS 下连接开销大 | 生产文档推荐 `upstream://`；v2 评估自建连接池 |
| 12 | 构建配置 | 模块不被注册 | 已修（§14）；CI 覆盖静态/动态构建 |
| 13 | `init_main_conf`/`merge_loc_conf` 校验分工 | 报错时机与文档不一致 | provider→provider 引用在 `init_main_conf`；location→provider 引用在 `merge_loc_conf` |
| 14 | 发现 `inflight` 在 worker 中途退出/崩溃时不释放 | 该 provider 的自动发现永久停摆，直到签名变化/master 重启 | `exit_process` 显式 release；`inflight` 增加 owner pid + 超时租约，允许其他 worker 接管（详见 §10.1） |

---

## 十七、附录：关键伪代码

### 17.1 body 回调

```c
static void
ngx_ai_body_ready(ngx_http_request_t *r)
{
    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);

    if (parse_and_route(r, ctx) != NGX_OK) {
        ngx_http_finalize_request(r, ctx->status);
        return;
    }

    if (rewrite_body(r, ctx) != NGX_OK) {
        ngx_http_finalize_request(r, NGX_HTTP_REQUEST_ENTITY_TOO_LARGE);
        return;
    }

    ngx_http_upstream_init(r);
}
```

### 17.2 发现写回

```c
if (ngx_shmtx_trylock(&main_conf->zone_lock)) {
    slot->inflight = 0;
    slot->seq++;                     /* odd */
    /* 写 state/last_success/names/hash */
    slot->seq++;                     /* even */
    ngx_shmtx_unlock(&main_conf->zone_lock);
}
```

### 17.3 请求路径读快照

```c
for (i = 0; i < 3; i++) {
    seq1 = ngx_atomic_load(&slot->seq);
    if (seq1 & 1) continue;
    hit = zone_lookup(slot, &alias, &real_in_zone);
    if (hit) {
        real.data = ngx_pnalloc(r->pool, real_in_zone.len);
        ngx_memcpy(real.data, real_in_zone.data, real_in_zone.len);
        real.len = real_in_zone.len;
    }
    seq2 = ngx_atomic_load(&slot->seq);
    if (seq1 == seq2) break;
    hit = 0;
}
```

---

## 十八、一句话总结

配置期把 `ai_upstream` 编译成只读 provider/路由表，请求期用 `clcf->handler` 做协议分发、用 core upstream 做连接与流式转发、用无状态加权随机选路 + 共享区原子摘除状态；自动发现完全离线，靠 worker timer + 异步 HTTP 客户端把模型快照写进固定布局的共享区，请求路径只做无锁 seqlock 读取。最大的两个实现风险是"跨模块 content handler 无法强校验"和"core upstream 的连接类错误不能替换成 JSON"，需要在里程碑 0 先用 spike 验证。
