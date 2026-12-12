/*
 * ngx_ai_aggregator_module - AI gateway module (skeleton)
 *
 * 行为/配置语义见 docs/ai聚合模块设计.md，
 * 实现结构见 docs/ai聚合模块架构设计.md。
 *
 * 本文件只放跨文件共享的类型、常量和函数声明；具体实现分别在
 *   - ngx_ai_aggregator_module.c  module 定义、指令表、conf 生命周期
 *   - ngx_ai_aggregator_config.c  ai_upstream 块解析
 *   - ngx_ai_aggregator_handler.c content handler 与占位响应
 */

#ifndef _NGX_AI_AGGREGATOR_H_INCLUDED_
#define _NGX_AI_AGGREGATOR_H_INCLUDED_

#include <ngx_config.h> /* nginx 编译期配置与基础类型 */
#include <ngx_core.h>   /* nginx core 类型/工具 */
#include <ngx_http.h>   /* HTTP 模块相关类型/API */

/*
 * ai_upstream { ... } 块内部指令的配置上下文标志。
 *
 * 必须避开 ngx_conf_file.h 已用的位（0x000000ff ~ 0x00010000、
 * 0x01000000、0x02000000 ~ 0x80000000）。0x00020000 当前未被占用。
 * 块解析时把 cf->cmd_type 设成这个值，块外出现的 addr/format/models
 * 等指令就不会误命中。
 */
#define NGX_AI_UPS_CONF 0x00020000

/* format 指令支持的取值；v1 只允许与客户端同为 OpenAI 协议的上游。 */
#define NGX_AI_FORMAT_OPENAI 0 /* OpenAI 兼容上游 */
#define NGX_AI_FORMAT_OLLAMA 1 /* Ollama（走它的 OpenAI 兼容端点） */

/* 共享摘除区最多容纳的 provider 数。 */
#define NGX_AI_MAX_PROVIDERS 1024

/* 单个 provider 的共享摘除状态。 */
typedef struct {
  ngx_atomic_t fails; /* 连续失败次数 */
  ngx_atomic_t until; /* 摘除截止时间（ms），0 表示正常 */
} ngx_ai_eject_t;

/* shared zone 头部 + 固定大小的 provider slot 数组。 */
typedef struct {
  uint32_t magic;   /* 魔数，用于识别首次初始化 */
  uint32_t version; /* 布局版本 */
  uint64_t signature; /* provider 名/顺序的签名，reload 时判断是否复用 */
  uint32_t nproviders; /* 当前 provider 数 */
  uint32_t reserved;
  ngx_ai_eject_t
      slots[NGX_AI_MAX_PROVIDERS]; // 每个provider的eject,下标为provider的index
} ngx_ai_eject_sh_t;

/* 自动发现：单个 provider 的共享模型快照。 */
typedef struct {
  ngx_atomic_t seq; /* seqlock，奇数表示写入中，偶数表示写完 */
  ngx_atomic_t inflight;     /* 1 表示某个 worker 正在拉取 */
  ngx_atomic_t last_success; /* 最近一次成功时间（ms） */
  ngx_atomic_t last_attempt; /* 最近一次尝试时间（ms） */
  ngx_atomic_t count;        /* 模型数量 */
  ngx_atomic_t data_len;     /* 名字池字节数 */
  ngx_atomic_t state; /* 写入侧状态：INIT/OK/FAIL；STALE 由读取侧派生 */
} ngx_ai_models_slot_t;

/* 自动发现共享区头部；后面紧跟 nproviders 个固定大小 slot。 */
typedef struct {
  uint32_t magic;
  uint32_t version;
  uint64_t signature; /* provider 名 + 发现配置签名 */
  uint32_t nproviders;
  uint32_t slot_size; /* 每个 provider slot 的字节数 */
  uint32_t reserved[2];
} ngx_ai_models_hdr_t;

/* 发现快照的派生状态：/healthz、指标、admin 共用。 */
#define NGX_AI_MODELS_INIT  0 /* 尚未成功拉取 */
#define NGX_AI_MODELS_OK    1 /* 最近一次拉取成功且未超过 stale_ttl */
#define NGX_AI_MODELS_STALE 2 /* 有成功快照，但已超过 stale_ttl */
#define NGX_AI_MODELS_FAIL  3 /* 尝试过但从未成功 */

/* 静态模型声明：alias[=real]。 */
typedef struct {
  ngx_str_t alias; /* 对外别名 */
  ngx_str_t real;  /* 上游真实名 */
} ngx_ai_model_t;

/* 逻辑上游：一个 ai_upstream 块在配置期的完整描述。 */
typedef struct ngx_ai_provider_s ngx_ai_provider_t;

struct ngx_ai_provider_s {
  ngx_str_t name; /* ai_upstream 名字，全局唯一 */

  /* ai_upstream { ... } 字段：按指令表的 offset 直接填充 */
  ngx_str_t addr;      /* 原始地址（http/https/upstream://） */
  ngx_uint_t format;   /* 上游协议，取 NGX_AI_FORMAT_* */
  ngx_str_t base_path; /* 上游 API 基路径，默认 /v1/ */
  ngx_int_t weight;    /* 同别名候选集内的权重 1..10000 */

  /* init_main_conf 解析后的地址与 core upstream 配置 */
  ngx_url_t url;                      /* 裸 http 地址的解析结果 */
  ngx_flag_t is_upstream;             /* addr 是否写成 upstream://name */
  ngx_flag_t is_ssl;                  /* 上游是否使用 TLS（https://） */
  ngx_http_upstream_srv_conf_t *uscf; /* upstream:// 找到的连接池；否则 NULL */
  ngx_http_upstream_conf_t upstream_conf; /* 交给 core upstream 的配置 */

#if (NGX_HTTP_SSL)
  ngx_ssl_t *ssl_ctx; /* https 上游的客户端 SSL 上下文 */
#endif

  ngx_str_t key_ref;    /* 引用 ai_key_file 中的逻辑名 */
  ngx_str_t key;        /* 实际注入的 key：内联 key 或 key_ref 解析结果；空表示不注入 */
  ngx_str_t key_header; /* 注入凭据的头名，默认 Authorization */
  ngx_str_t key_scheme; /* 凭据前缀，默认 "Bearer" */

  ngx_array_t *models; /* ngx_str_t[]：原始静态模型（alias[=real]） */
  ngx_array_t *model_list; /* ngx_ai_model_t[]：解析后的静态模型 */
  ngx_array_t *exclude;    /* ngx_str_t[]：自动发现排除 glob */

  ngx_flag_t discovery;       /* 自动发现开关；UNSET 时继承全局 */
  ngx_str_t models_path;      /* 发现接口路径，如 /v1/models */
  ngx_str_t models_json_path; /* 简化 JSONPath，提取模型名 */
  ngx_ai_models_slot_t *models_slot; /* 共享模型快照；zone init 后赋值 */
  ngx_uint_t models_capacity;        /* slot 数据区容量 */
  ngx_msec_t refresh_interval;       /* 发现刷新周期，0 = 只拉一次 */
  ngx_msec_t fetch_timeout;          /* 单次发现请求超时 */
  ngx_int_t fetch_retries;           /* 发现请求重试次数 */
  ngx_msec_t stale_ttl;              /* 多久未成功刷新视为 stale */
  ngx_flag_t auto_expose; /* v2：发现到的模型是否对外列出 */

  ngx_flag_t ssl_verify;     /* https 是否校验证书，默认 on */
  ngx_str_t ssl_ca_file;     /* 自定义 CA 文件路径 */
  ngx_str_t ssl_server_name; /* TLS SNI 主机名 */
  ngx_str_t host_header;     /* 发往上游的 Host 头 */

  ngx_msec_t connect_timeout; /* 连接上游超时（继承全局） */
  ngx_msec_t send_timeout; /* 向上游发送请求超时（继承全局） */
  ngx_msec_t read_timeout; /* 上游响应块间空闲超时（继承全局） */

  ngx_uint_t index; /* 在 providers 数组中的稳定下标 */

  /* 被动摘除：阈值/时长来自 main conf；eject 指向共享 zone 的 slot */
  ngx_uint_t max_fails;    /* 连续失败阈值 */
  ngx_msec_t fail_timeout; /* 摘除时长 */
  ngx_ai_eject_t *eject;   /* 共享摘除状态；zone init 后赋值 */
};

/* ai_key_file 中的一条记录：逻辑名 → 实际 key。 */
typedef struct {
  ngx_str_t name;  /* key_ref 引用的逻辑名 */
  ngx_str_t value; /* 实际 key，仅内存保存 */
} ngx_ai_key_t;

/* 客户端 key 可授权的端点范围；scope 字段是这些位的组合。 */
#define NGX_AI_SCOPE_API     0x1 /* /v1 下的 API 请求 */
#define NGX_AI_SCOPE_METRICS 0x2 /* /metrics */
#define NGX_AI_SCOPE_ADMIN   0x4 /* /admin/ */
#define NGX_AI_SCOPE_ALL     (NGX_AI_SCOPE_API | NGX_AI_SCOPE_METRICS \
                              | NGX_AI_SCOPE_ADMIN)

/* ai_client_key_file 中的一条客户端记录。 */
typedef struct {
  ngx_str_t client_id;          /* 客户端标识，仅用于排障日志 */
  ngx_str_t key;                /* 客户端 key */
  ngx_uint_t scope;             /* NGX_AI_SCOPE_* 位组合，默认 API */
  ngx_array_t *allow_upstreams; /* ngx_str_t[]：允许的 provider；NULL = 不限制 */
  ngx_array_t *allow_models;    /* ngx_str_t[]：允许的模型名；NULL = 不限制 */
} ngx_ai_client_t;

/* http 级主配置：所有 provider 和全局默认值。 */
typedef struct {
  ngx_array_t *providers; /* ngx_ai_provider_t*[]，声明顺序 */

  ngx_str_t key_file;        /* ai_key_file 路径 */
  ngx_array_t *keys;         /* ngx_ai_key_t[]，解析后的凭据 */
  ngx_str_t client_key_file; /* ai_client_key_file 路径；空表示不做客户端鉴权 */
  ngx_array_t *clients;      /* ngx_ai_client_t[]，解析后的客户端 key */

  time_t created; /* /v1/models 返回的 created：配置加载时固定 */

  ngx_str_t zone_name;               /* 发现共享区名字 */
  size_t zone_size;                  /* 发现共享区大小 */
  ngx_shm_zone_t *models_shm;        /* 发现共享区注册句柄 */
  ngx_ai_models_hdr_t *models_state; /* zone init 后指向共享区 */
  ngx_resolver_t *resolver; /* http 级默认 resolver，供 worker 拉取 */

  ngx_msec_t connect_timeout; /* 全局连接上游超时 */
  ngx_msec_t send_timeout;    /* 全局发送上游请求超时 */
  ngx_msec_t read_timeout;    /* 全局上游响应块间空闲超时 */
  size_t max_response;        /* 非流式响应体上限 */
  size_t request_max_json;    /* 需要解析 model 的请求体上限 */
  ngx_flag_t usage_tracking;  /* 是否解析上游返回的 usage */

  ngx_int_t upstream_max_fails;     /* 被动摘除阈值，默认 2 */
  ngx_msec_t upstream_fail_timeout; /* 摘除时长，默认 10s */
  ngx_shm_zone_t *eject_shm;        /* 共享摘除 zone 的注册句柄 */
  ngx_ai_eject_sh_t *eject_state;   /* zone init 后指向共享区 */

  ngx_flag_t models_discovery;        /* 全局自动发现默认开关 */
  ngx_msec_t models_refresh_interval; /* 全局发现刷新周期 */
  ngx_msec_t models_fetch_timeout;    /* 全局发现请求超时 */
  ngx_int_t models_fetch_retries;     /* 全局发现重试次数 */
  size_t models_fetch_max_size;       /* 发现响应体上限 */
  ngx_msec_t models_stale_ttl;        /* 全局 stale 阈值 */
  ngx_flag_t models_auto_expose;      /* v2：全局自动暴露默认值 */
} ngx_ai_aggregator_main_conf_t;

/* location 内的路由项：同一 alias 可以有多条，每条是一个候选。 */
typedef struct {
  ngx_str_t alias;             /* 对外别名 */
  ngx_str_t real;              /* 上游真实名 */
  ngx_ai_provider_t *provider; /* 候选 provider */
  ngx_int_t weight;            /* 加权随机抽样权重 */
} ngx_ai_route_t;

/* location 级配置：开关、prefix 和引用的 provider 列表。 */
typedef struct {
  ngx_flag_t enabled; /* ai_aggregator on|off */
  ngx_str_t prefix;   /* ai_aggregator_prefix，默认 /v1/ */

  ngx_flag_t api;     /* 是否处理 prefix 下的 API 请求 */
  ngx_flag_t health;  /* 是否处理 /health、/healthz */
  ngx_flag_t metrics; /* 是否处理 /metrics */
  ngx_flag_t admin;   /* 是否处理 /admin/ 下的路径 */

  ngx_array_t *upstreams; /* ngx_str_t[]：引用的 provider 名 */

  ngx_array_t *resolved; /* ngx_ai_provider_t*[]：merge 时解析结果 */
  ngx_array_t *routes;   /* ngx_ai_route_t[]：静态 alias 路由表 */
} ngx_ai_aggregator_loc_conf_t;

/*
 * finalize 时的归因：决定是否用本次结果更新 provider 健康状态。
 *
 * 上游行为导致的失败（连接/超时/5xx/流中断）→ UPSTREAM，按既有规则计数；
 * 模块按策略主动终止（响应超限、后续可能加入的限流等）→ LOCAL，只记账、
 * 不改变摘除状态。新增“模块直接失败”的场景只需要设置这一个字段。
 */
#define NGX_AI_OUTCOME_UPSTREAM 0
#define NGX_AI_OUTCOME_LOCAL    1

/*
 * usage 抓取：在响应字节流上增量匹配 `"usage" : { ... }`，与响应体大小和
 * 位置无关；只缓存 usage 对象本身（上限 16KB，正常 usage 只有几百字节）。
 */
#define NGX_AI_USAGE_OBJ_MAX  (16 * 1024)

/* 抓取状态机。 */
#define NGX_AI_USAGE_WAIT     0 /* 匹配 "usage" 字面量 */
#define NGX_AI_USAGE_COLON    1 /* key 之后等 ':' */
#define NGX_AI_USAGE_OBJECT   2 /* 冒号之后等 '{' */
#define NGX_AI_USAGE_CAPTURE  3 /* 抓取整个对象 */
#define NGX_AI_USAGE_DONE     4 /* 已拿到或放弃 */

/*
 * 响应 usage 的原始字段。不同端点形状不同：
 *   chat/completions/embeddings：prompt_tokens/completion_tokens/total_tokens
 *   responses/images 等：input_tokens/output_tokens/total_tokens
 * 未出现的字段对应 has_* = 0（例如 embeddings 没有 completion_tokens）。
 */
typedef struct {
  ngx_int_t prompt_tokens;
  ngx_int_t completion_tokens;
  ngx_int_t total_tokens;
  ngx_int_t input_tokens;
  ngx_int_t output_tokens;
  ngx_uint_t has_prompt;
  ngx_uint_t has_completion;
  ngx_uint_t has_total;
  ngx_uint_t has_input;
  ngx_uint_t has_output;
} ngx_ai_usage_t;

/* usage 归一化：input 优先 prompt_tokens，其次 input_tokens。 */
static ngx_inline ngx_int_t
ngx_ai_usage_input(ngx_ai_usage_t *u, ngx_int_t *out)
{
  if (u->has_prompt) {
    *out = u->prompt_tokens;
    return NGX_OK;
  }

  if (u->has_input) {
    *out = u->input_tokens;
    return NGX_OK;
  }

  return NGX_DECLINED;
}

/* usage 归一化：output 优先 completion_tokens，其次 output_tokens。 */
static ngx_inline ngx_int_t
ngx_ai_usage_output(ngx_ai_usage_t *u, ngx_int_t *out)
{
  if (u->has_completion) {
    *out = u->completion_tokens;
    return NGX_OK;
  }

  if (u->has_output) {
    *out = u->output_tokens;
    return NGX_OK;
  }

  return NGX_DECLINED;
}

/* 单请求上下文：保存选中 provider、状态行解析状态和请求特征。 */
typedef struct {
  ngx_ai_provider_t *provider; /* 本次请求选中的 provider */
  ngx_ai_client_t *client;     /* 通过鉴权的客户端；NULL 表示未启用客户端鉴权 */
  ngx_http_status_t status;    /* 上游状态行解析状态 */
  ngx_http_chunked_t chunked;  /* 非缓冲 chunked 解析状态 */
  ngx_str_t alias;             /* 客户端请求的模型别名（$ai_model） */
  ngx_str_t real;              /* 实际转发给上游的模型名（$ai_upstream_model） */
  size_t max_response;         /* 非流式响应上限；0 = 不限制 */
  size_t upstream_bytes;       /* 已接收的非流式响应字节数（chunked 按解码后计） */
  size_t request_bytes;        /* 客户端请求体字节数（$ai_request_bytes） */
  size_t response_bytes;       /* 上游响应体字节数（$ai_response_bytes） */
  u_char *usage_obj;           /* 抓取中的 usage 对象（含 {}） */
  size_t usage_obj_len;
  ngx_ai_usage_t usage;        /* 解析出的 usage 原始字段 */
  ngx_msec_t ttfb;             /* 首块数据耗时 ms（$ai_ttfb），ttfb_set 为 0 时无值 */
  ngx_uint_t outcome;          /* NGX_AI_OUTCOME_*：本次结束的归因 */
  ngx_uint_t head : 1;         /* 是否 HEAD 请求 */
  ngx_uint_t streaming : 1;    /* 是否流式请求（SSE/二进制流） */
  ngx_uint_t ttfb_set : 1;     /* ttfb 是否已经记录 */
  ngx_uint_t usage_tracking : 1;  /* 本请求是否解析 usage */
  ngx_uint_t usage_set : 1;    /* usage 是否已解析成功 */
  ngx_uint_t usage_state : 3;  /* NGX_AI_USAGE_* 抓取状态 */
  ngx_uint_t usage_match : 3;  /* "usage" 字面量匹配进度 */
  ngx_uint_t usage_depth;      /* 抓取对象的嵌套深度 */
  ngx_uint_t usage_in_str : 1; /* 抓取时在字符串内 */
  ngx_uint_t usage_escape : 1; /* 抓取时上一个字符是反斜杠 */
  ngx_uint_t status_code;      /* 最终返回给客户端的状态码（$ai_status），0 表示无值 */
} ngx_ai_aggregator_ctx_t;

/* 请求体 JSON 的顶层路由字段。 */
typedef struct {
  ngx_str_t model;       /* model 原始字节区间（不含引号） */
  size_t model_start;    /* model 内容在 body 中的起点 */
  size_t model_end;      /* model 内容在 body 中的终点 */
  ngx_uint_t has_model;  /* 是否找到 model */
  ngx_uint_t stream;     /* stream 值，缺省 0 */
  ngx_uint_t has_stream; /* 是否出现 stream */
} ngx_ai_json_req_t;

/* 统一 JSON 扫描器的事件类型。 */
#define NGX_AI_JSON_STRING     0
#define NGX_AI_JSON_NUMBER     1
#define NGX_AI_JSON_TRUE       2
#define NGX_AI_JSON_FALSE      3
#define NGX_AI_JSON_NULL       4
#define NGX_AI_JSON_OBJECT     5
#define NGX_AI_JSON_ARRAY      6
#define NGX_AI_JSON_OBJECT_END 7
#define NGX_AI_JSON_ARRAY_END  8

/*
 * 扫描器事件。key 为成员名（数组元素/容器结束时为空）；
 * depth 为值所在嵌套深度，顶层对象的成员为 1；
 * str 为 STRING 的原始内容区间（不含引号，指向输入缓冲）；
 * num/has_num 为整数值（非整数或超出范围时 has_num = 0）。
 */
typedef struct {
  ngx_str_t  key;
  ngx_str_t  str;
  ngx_int_t  num;
  size_t     raw_start; /* 值的原始区间起点（含引号/括号） */
  size_t     raw_end;   /* 值的原始区间终点（不含） */
  ngx_uint_t type;
  ngx_uint_t depth;
  ngx_uint_t has_num;
} ngx_ai_json_value_t;

/*
 * 扫描回调：返回 NGX_OK 继续；NGX_DONE 提前结束（扫描仍算成功）；
 * NGX_ERROR 中止（调用方拿到 NGX_ERROR）。
 */
typedef ngx_int_t (*ngx_ai_json_handler_pt)(void *ctx,
    ngx_ai_json_value_t *v);

/* 扫描一个完整 JSON 文档；非法文档返回 NGX_ERROR。 */
ngx_int_t ngx_ai_json_scan(u_char *data, size_t len,
    ngx_ai_json_handler_pt handler, void *ctx);

/* 解析请求体顶层的 model/stream；JSON 非法返回 NGX_ERROR。 */
ngx_int_t ngx_ai_json_parse_request(u_char *data, size_t len,
                                    ngx_ai_json_req_t *out);

/*
 * 解析一个独立的 usage 对象（data 形如 {"prompt_tokens":...}）。
 * 找到任一 token 字段返回 NGX_OK；对象里没有这些字段返回 NGX_DECLINED。
 */
ngx_int_t ngx_ai_json_parse_usage_object(u_char *data, size_t len,
                                         ngx_ai_usage_t *out);

/*
 * 返回 provider 发现快照的派生状态（NGX_AI_MODELS_*）。
 * 读时按 last_success 与 stale_ttl 判定 STALE；stale_ttl 为 0 表示不判 stale。
 */
ngx_uint_t ngx_ai_discovery_state(ngx_ai_provider_t *p);

/*
 * 把 provider 快照里的发现模型名复制到 names（名字指向 pool）。
 * 未开启发现或还没成功拉取时 names 不变；返回 NGX_ERROR 仅表示内存不足。
 */
ngx_int_t ngx_ai_discovery_names(ngx_pool_t *pool, ngx_ai_provider_t *p,
    ngx_array_t *names);

/*
 * 指标子系统（ngx_ai_aggregator_metrics.c）。
 * init_process 里分配每 worker 计数区；发送/转发路径记录；/metrics 渲染。
 */
void ngx_ai_metrics_init(ngx_cycle_t *cycle);
void ngx_ai_metrics_request(ngx_ai_provider_t *p, ngx_uint_t code,
    ngx_uint_t stream);
void ngx_ai_metrics_upstream(ngx_ai_provider_t *p, ngx_uint_t code);
void ngx_ai_metrics_duration(ngx_ai_provider_t *p, ngx_msec_t ms);
void ngx_ai_metrics_usage(ngx_ai_provider_t *p, ngx_ai_usage_t *u);
void ngx_ai_metrics_usage_missing(ngx_ai_provider_t *p, ngx_uint_t stream);
ngx_buf_t *ngx_ai_metrics_render(ngx_http_request_t *r);

/* 本模块的 ngx_module_t 定义，见 module.c。 */
extern ngx_module_t ngx_ai_aggregator_module;

/*
 * content handler 入口。
 * r 为当前请求；由 location 的 clcf->handler 调用，负责端点分发；
 * 成功时返回 ngx_http_output_filter 的结果，由 content phase 负责 finalize。
 */
ngx_int_t ngx_ai_aggregator_handler(ngx_http_request_t *r);

/*
 * 注册 $ai_* 变量（preconfiguration 回调）。
 * 取值只读请求 ctx，不做解析；非 AI 请求返回 not_found。
 */
ngx_int_t ngx_ai_aggregator_add_variables(ngx_conf_t *cf);

/*
 * 渲染 /admin 下的只读端点（upstreams/models/status）。
 * suffix 为 "/admin/" 之后的部分；NGX_OK 时 *out 是 JSON 响应体，
 * NGX_DECLINED 表示未知路径。
 */
ngx_int_t ngx_ai_admin_render(ngx_http_request_t *r, ngx_str_t *suffix,
    ngx_buf_t **out);

/*
 * 解析 ai_upstream <name> { ... } 块。
 * cf 为配置上下文，cmd 为当前指令，conf 为 main conf。
 * 只在 http 级调用；解析完成后把 provider 追加到 main conf 的 providers。
 */
char *ngx_ai_upstream_block(ngx_conf_t *cf, ngx_command_t *cmd, void *conf);

/*
 * 通用字符串数组指令处理函数（models / models_exclude）。
 * cf 为配置上下文，cmd 为当前指令，conf 为 ngx_ai_provider_t *。
 * 通过 cmd->offset 找到目标 ngx_array_t * 字段，把参数逐个追加进去。
 */
char *ngx_ai_str_array(ngx_conf_t *cf, ngx_command_t *cmd, void *conf);

/*
 * 为当前请求建立 core upstream 并启动转发。
 * r 为当前请求，p 为选中的 provider；成功后由 core upstream 接管生命周期。
 * 返回 NGX_OK 或 NGX_ERROR（调用方负责 finalize）。
 */
ngx_int_t ngx_ai_upstream_start(ngx_http_request_t *r, ngx_ai_provider_t *p);

/* 被动摘除状态：provider 当前是否可用（不在摘除期）。 */
ngx_int_t ngx_ai_provider_available(ngx_ai_provider_t *p);

/* 记录一次成功：清空失败计数和摘除状态。 */
void ngx_ai_provider_success(ngx_ai_provider_t *p);

/* 记录一次失败：连续失败到阈值后摘除一段时间。 */
void ngx_ai_provider_failure(ngx_ai_provider_t *p);

/* 自动发现：worker 启动时注册 timer，退出时关闭在途连接。 */
ngx_int_t ngx_ai_discovery_init(ngx_cycle_t *cycle);
void ngx_ai_discovery_exit(ngx_cycle_t *cycle);

#endif /* _NGX_AI_AGGREGATOR_H_INCLUDED_ */
