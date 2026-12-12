/*
 * ngx_ai_aggregator_module - AI gateway module (skeleton)
 *
 * v1 目标：OpenAI 同协议网关。当前包含：
 *   - 完整指令表面（location / http / ai_upstream 块）
 *   - 配置创建、合并、基本校验
 *   - provider 地址解析（http:// 与 upstream://）
 *   - M0：选第一个 provider 的非流式透传（见 ngx_ai_aggregator_upstream.c）
 *   - content handler：/health、/healthz、/metrics、/admin 只读端点
 *   - $ai_* 变量：provider/model/stream/status/ttfb
 *
 * TODO：usage 解析 / usage 指标、/v1/realtime、/admin 动态上游（v3）。
 */


#include "ngx_ai_aggregator.h"


/* ai_models_cache_zone 省略容量时的默认共享区大小。 */
#define NGX_AI_MODELS_ZONE_DEFAULT_SIZE  (1024 * 1024)


/* 创建 http 级主配置（provider 数组 + 全局默认值）。 */
static void *ngx_ai_aggregator_create_main_conf(ngx_conf_t *cf);

/* 所有 http 级指令解析完后：填默认值、查重、把全局默认继承到 provider。 */
static char *ngx_ai_aggregator_init_main_conf(ngx_conf_t *cf, void *conf);

/* 创建 location 级配置（开关/prefix/upstreams 数组）。 */
static void *ngx_ai_aggregator_create_loc_conf(ngx_conf_t *cf);

/* 合并 location 配置；enabled 时安装 content handler 并校验引用。 */
static char *ngx_ai_aggregator_merge_loc_conf(ngx_conf_t *cf, void *parent,
    void *child);

/* worker 启动回调：注册自动发现 timer。 */
static ngx_int_t ngx_ai_aggregator_init_process(ngx_cycle_t *cycle);

/* worker 退出回调：关闭自动发现在途连接。 */
static void ngx_ai_aggregator_exit_process(ngx_cycle_t *cycle);

/* 解析 ai_aggregator_upstreams：把参数追加到 loc conf 的 upstreams 数组。 */
static char *ngx_ai_aggregator_upstreams(ngx_conf_t *cf, ngx_command_t *cmd,
    void *conf);

/* 解析 ai_models_cache_zone <name> [size]；省略 size 时用默认容量。 */
static char *ngx_ai_aggregator_models_cache_zone(ngx_conf_t *cf,
    ngx_command_t *cmd, void *conf);

/* 按名字在 main conf 的 providers 里查找 provider；找不到返回 NULL。 */
static ngx_ai_provider_t *ngx_ai_find_provider(
    ngx_ai_aggregator_main_conf_t *amcf, ngx_str_t *name);

/* 解析 provider 的 addr：裸 http 地址或 upstream://name。 */
static char *ngx_ai_parse_addr(ngx_conf_t *cf, ngx_ai_provider_t *p);

#if (NGX_HTTP_SSL)
/* 为 https provider 创建客户端 SSL 上下文并填 upstream_conf。 */
static ngx_int_t ngx_ai_provider_set_ssl(ngx_conf_t *cf,
    ngx_ai_provider_t *p);
#endif

/* 用 provider 的地址/超时初始化交给 core upstream 的 conf。 */
static ngx_int_t ngx_ai_init_upstream_conf(ngx_conf_t *cf,
    ngx_ai_provider_t *p);

/* 读取 ai_key_file，解析 key_ref 并把实际 key 填进 provider。 */
static char *ngx_ai_read_key_file(ngx_conf_t *cf,
    ngx_ai_aggregator_main_conf_t *amcf);

/* 读取 ai_client_key_file，解析内置客户端 key 与 allow 列表。 */
static char *ngx_ai_read_client_key_file(ngx_conf_t *cf,
    ngx_ai_aggregator_main_conf_t *amcf);

/* 解析 allow_upstreams/allow_models 的逗号分隔列表。 */
static ngx_array_t *ngx_ai_parse_client_list(ngx_conf_t *cf,
    ngx_str_t *path, ngx_uint_t lineno, u_char *val, size_t len,
    ngx_uint_t validate_upstreams, ngx_ai_aggregator_main_conf_t *amcf,
    ngx_int_t *ok);

/* 解析 scope=api,metrics,admin（all 表示全部）。 */
static ngx_uint_t ngx_ai_parse_client_scope(ngx_conf_t *cf, ngx_str_t *path,
    ngx_uint_t lineno, u_char *val, size_t len, ngx_int_t *ok);

/* 把 provider 的原始 models 声明解析成 alias/real。 */
static char *ngx_ai_parse_models(ngx_conf_t *cf, ngx_ai_provider_t *p);

/* 初始化共享摘除 zone：首次/签名变化时清零，并把 slot 指针挂到 provider。 */
static ngx_int_t ngx_ai_eject_zone_init(ngx_shm_zone_t *shm_zone, void *data);

/* 计算 provider 名/顺序签名，用于 reload 时判断是否复用共享状态。 */
static uint64_t ngx_ai_eject_signature(
    ngx_ai_aggregator_main_conf_t *amcf);

/* 初始化自动发现共享区：布局 slot、设置 provider 快照指针。 */
static ngx_int_t ngx_ai_models_zone_init(ngx_shm_zone_t *shm_zone,
    void *data);

/* 自动发现共享区签名：provider 名 + 发现路径/表达式。 */
static uint64_t ngx_ai_models_signature(
    ngx_ai_aggregator_main_conf_t *amcf);


/* format 指令的字符串→枚举映射；v1 只开放 openai/ollama。 */
static ngx_conf_enum_t  ngx_ai_format_enum[] = {
    { ngx_string("openai"), NGX_AI_FORMAT_OPENAI },
    { ngx_string("ollama"), NGX_AI_FORMAT_OLLAMA },
    { ngx_null_string, 0 }
};


/*
 * core upstream 复制响应头时默认隐藏的头。
 * 不能留空：hide_headers_hash 为空会让 ngx_hash_find() 对 size=0
 * 取模（SIGFPE）。
 */
static ngx_str_t  ngx_ai_hide_headers[] = {
    ngx_string("Connection"),
    ngx_string("Keep-Alive"),
    ngx_string("Transfer-Encoding"),
    ngx_string("X-Accel-Buffering"),
    ngx_null_string
};


/*
 * 模块的指令表。
 *
 * 每条指令的字段依次为：
 *   name / type / set / conf / offset / post
 * 前两组是 location 级；中间一组是 http 级；最后一组只在
 * ai_upstream { ... } 块内有效（NGX_AI_UPS_CONF + 自定义 cmd_type）。
 */
static ngx_command_t  ngx_ai_aggregator_commands[] = {

    /* location 级 */

    { ngx_string("ai_aggregator"),
      NGX_HTTP_LOC_CONF|NGX_CONF_FLAG,
      ngx_conf_set_flag_slot,
      NGX_HTTP_LOC_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_loc_conf_t, enabled),
      NULL },

    { ngx_string("ai_aggregator_prefix"),
      NGX_HTTP_LOC_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_LOC_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_loc_conf_t, prefix),
      NULL },

    { ngx_string("ai_aggregator_api"),
      NGX_HTTP_LOC_CONF|NGX_CONF_FLAG,
      ngx_conf_set_flag_slot,
      NGX_HTTP_LOC_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_loc_conf_t, api),
      NULL },

    { ngx_string("ai_aggregator_health"),
      NGX_HTTP_LOC_CONF|NGX_CONF_FLAG,
      ngx_conf_set_flag_slot,
      NGX_HTTP_LOC_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_loc_conf_t, health),
      NULL },

    { ngx_string("ai_aggregator_metrics"),
      NGX_HTTP_LOC_CONF|NGX_CONF_FLAG,
      ngx_conf_set_flag_slot,
      NGX_HTTP_LOC_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_loc_conf_t, metrics),
      NULL },

    { ngx_string("ai_aggregator_admin"),
      NGX_HTTP_LOC_CONF|NGX_CONF_FLAG,
      ngx_conf_set_flag_slot,
      NGX_HTTP_LOC_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_loc_conf_t, admin),
      NULL },

    { ngx_string("ai_aggregator_upstreams"),
      NGX_HTTP_LOC_CONF|NGX_CONF_1MORE,
      ngx_ai_aggregator_upstreams,
      NGX_HTTP_LOC_CONF_OFFSET,
      0,
      NULL },


    /* http 级 */

    { ngx_string("ai_upstream"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_BLOCK|NGX_CONF_TAKE1,
      ngx_ai_upstream_block,
      NGX_HTTP_MAIN_CONF_OFFSET,
      0,
      NULL },

    { ngx_string("ai_key_file"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, key_file),
      NULL },

    { ngx_string("ai_client_key_file"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, client_key_file),
      NULL },

    { ngx_string("ai_models_cache_zone"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE12,
      ngx_ai_aggregator_models_cache_zone,
      NGX_HTTP_MAIN_CONF_OFFSET,
      0,
      NULL },

    { ngx_string("ai_models_discovery"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_FLAG,
      ngx_conf_set_flag_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, models_discovery),
      NULL },

    { ngx_string("ai_models_refresh_interval"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, models_refresh_interval),
      NULL },

    { ngx_string("ai_models_fetch_timeout"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, models_fetch_timeout),
      NULL },

    { ngx_string("ai_models_fetch_retries"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_num_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, models_fetch_retries),
      NULL },

    { ngx_string("ai_models_fetch_max_size"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_size_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, models_fetch_max_size),
      NULL },

    { ngx_string("ai_models_stale_ttl"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, models_stale_ttl),
      NULL },

    { ngx_string("ai_models_auto_expose"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_FLAG,
      ngx_conf_set_flag_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, models_auto_expose),
      NULL },

    { ngx_string("ai_upstream_connect_timeout"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, connect_timeout),
      NULL },

    { ngx_string("ai_upstream_send_timeout"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, send_timeout),
      NULL },

    { ngx_string("ai_upstream_read_timeout"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, read_timeout),
      NULL },

    { ngx_string("ai_upstream_max_fails"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_num_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, upstream_max_fails),
      NULL },

    { ngx_string("ai_upstream_fail_timeout"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, upstream_fail_timeout),
      NULL },

    { ngx_string("ai_upstream_max_response"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_size_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, max_response),
      NULL },

    { ngx_string("ai_request_max_json"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_size_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, request_max_json),
      NULL },

    { ngx_string("ai_usage_tracking"),
      NGX_HTTP_MAIN_CONF|NGX_CONF_FLAG,
      ngx_conf_set_flag_slot,
      NGX_HTTP_MAIN_CONF_OFFSET,
      offsetof(ngx_ai_aggregator_main_conf_t, usage_tracking),
      NULL },


    /* ai_upstream { ... } 内部 */

    { ngx_string("addr"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, addr),
      NULL },

    { ngx_string("format"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_enum_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, format),
      ngx_ai_format_enum },

    { ngx_string("base_path"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, base_path),
      NULL },

    { ngx_string("weight"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_num_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, weight),
      NULL },

    { ngx_string("key_ref"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, key_ref),
      NULL },

    { ngx_string("key"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, key),
      NULL },

    { ngx_string("key_header"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, key_header),
      NULL },

    { ngx_string("key_scheme"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, key_scheme),
      NULL },

    { ngx_string("models"),
      NGX_AI_UPS_CONF|NGX_CONF_1MORE,
      ngx_ai_str_array,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, models),
      NULL },

    { ngx_string("models_exclude"),
      NGX_AI_UPS_CONF|NGX_CONF_1MORE,
      ngx_ai_str_array,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, exclude),
      NULL },

    { ngx_string("models_discovery"),
      NGX_AI_UPS_CONF|NGX_CONF_FLAG,
      ngx_conf_set_flag_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, discovery),
      NULL },

    { ngx_string("models_path"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, models_path),
      NULL },

    { ngx_string("models_json_path"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, models_json_path),
      NULL },

    { ngx_string("models_refresh_interval"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, refresh_interval),
      NULL },

    { ngx_string("models_fetch_timeout"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, fetch_timeout),
      NULL },

    { ngx_string("models_fetch_retries"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_num_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, fetch_retries),
      NULL },

    { ngx_string("models_stale_ttl"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, stale_ttl),
      NULL },

    { ngx_string("models_auto_expose"),
      NGX_AI_UPS_CONF|NGX_CONF_FLAG,
      ngx_conf_set_flag_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, auto_expose),
      NULL },

    { ngx_string("ssl_verify"),
      NGX_AI_UPS_CONF|NGX_CONF_FLAG,
      ngx_conf_set_flag_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, ssl_verify),
      NULL },

    { ngx_string("ssl_ca_file"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, ssl_ca_file),
      NULL },

    { ngx_string("ssl_server_name"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, ssl_server_name),
      NULL },

    { ngx_string("host_header"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_str_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, host_header),
      NULL },

    { ngx_string("connect_timeout"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, connect_timeout),
      NULL },

    { ngx_string("send_timeout"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, send_timeout),
      NULL },

    { ngx_string("read_timeout"),
      NGX_AI_UPS_CONF|NGX_CONF_TAKE1,
      ngx_conf_set_msec_slot,
      NGX_HTTP_SRV_CONF_OFFSET,
      offsetof(ngx_ai_provider_t, read_timeout),
      NULL },

      ngx_null_command
};


/* 模块的 HTTP 回调表：main/loc conf 的创建、初始化与合并。 */
static ngx_http_module_t  ngx_ai_aggregator_module_ctx = {
    ngx_ai_aggregator_add_variables,       /* preconfiguration */
    NULL,                                  /* postconfiguration */

    ngx_ai_aggregator_create_main_conf,    /* create main configuration */
    ngx_ai_aggregator_init_main_conf,      /* init main configuration */

    NULL,                                  /* create server configuration */
    NULL,                                  /* merge server configuration */

    ngx_ai_aggregator_create_loc_conf,     /* create location configuration */
    ngx_ai_aggregator_merge_loc_conf       /* merge location configuration */
};


/* 模块本体：HTTP 模块类型 + 指令表 + init_process。 */
ngx_module_t  ngx_ai_aggregator_module = {
    NGX_MODULE_V1,
    &ngx_ai_aggregator_module_ctx,         /* module context */
    ngx_ai_aggregator_commands,            /* module directives */
    NGX_HTTP_MODULE,                       /* module type */
    NULL,                                  /* init master */
    NULL,                                  /* init module */
    ngx_ai_aggregator_init_process,        /* init process */
    NULL,                                  /* init thread */
    NULL,                                  /* exit thread */
    ngx_ai_aggregator_exit_process,        /* exit process */
    NULL,                                  /* exit master */
    NGX_MODULE_V1_PADDING
};


/*
 * 创建 http 级主配置。
 * cf 为配置上下文。分配 provider 数组和所有全局字段，默认值统一用
 * NGX_CONF_UNSET*，留给 init_main_conf 填默认。
 */
static void *
ngx_ai_aggregator_create_main_conf(ngx_conf_t *cf)
{
    ngx_ai_aggregator_main_conf_t  *amcf;  /* 新建的 http 级主配置 */

    amcf = ngx_pcalloc(cf->pool, sizeof(ngx_ai_aggregator_main_conf_t));
    if (amcf == NULL) {
        return NULL;
    }

    /* 所有 ai_upstream 块按解析顺序追加到这里 */
    amcf->providers = ngx_array_create(cf->pool, 4,
                                       sizeof(ngx_ai_provider_t *));
    if (amcf->providers == NULL) {
        return NULL;
    }

    /* ai_key_file 解析后的凭据记录（逻辑名 → key） */
    amcf->keys = ngx_array_create(cf->pool, 8, sizeof(ngx_ai_key_t));
    if (amcf->keys == NULL) {
        return NULL;
    }

    /* ai_client_key_file 解析后的客户端 key */
    amcf->clients = ngx_array_create(cf->pool, 8, sizeof(ngx_ai_client_t));
    if (amcf->clients == NULL) {
        return NULL;
    }

    /* 全局超时/上限：未设置时由 init_main_conf 填默认 */
    amcf->connect_timeout           = NGX_CONF_UNSET_MSEC;
    amcf->send_timeout              = NGX_CONF_UNSET_MSEC;
    amcf->read_timeout              = NGX_CONF_UNSET_MSEC;
    amcf->max_response              = NGX_CONF_UNSET_SIZE;
    amcf->request_max_json          = NGX_CONF_UNSET_SIZE;
    amcf->usage_tracking            = NGX_CONF_UNSET;

    /* 被动摘除参数；zone 句柄在 init_main_conf 注册 */
    amcf->upstream_max_fails        = NGX_CONF_UNSET;
    amcf->upstream_fail_timeout     = NGX_CONF_UNSET_MSEC;
    amcf->eject_shm                 = NULL;
    amcf->eject_state               = NULL;

    /* 自动发现的全局默认值；provider 内可覆盖 */
    amcf->models_discovery          = NGX_CONF_UNSET;
    amcf->models_refresh_interval   = NGX_CONF_UNSET_MSEC;
    amcf->models_fetch_timeout      = NGX_CONF_UNSET_MSEC;
    amcf->models_fetch_retries      = NGX_CONF_UNSET;
    amcf->models_fetch_max_size     = NGX_CONF_UNSET_SIZE;
    amcf->models_stale_ttl          = NGX_CONF_UNSET_MSEC;
    amcf->models_auto_expose        = NGX_CONF_UNSET;

    /* 共享区大小由 ai_models_cache_zone 指令填充 */
    amcf->zone_size                 = NGX_CONF_UNSET_SIZE;
    amcf->models_shm                = NULL;
    amcf->models_state              = NULL;
    amcf->resolver                  = NULL;

    return amcf;
}


/*
 * 初始化 http 级主配置。
 * cf 为配置上下文，conf 为 main conf。
 *
 * 在 http {} 全部解析完之后调用，因此 provider 之间的引用、重名、
 * 全局默认值的继承都可以在这里统一处理。
 */
static char *
ngx_ai_aggregator_init_main_conf(ngx_conf_t *cf, void *conf)
{
    ngx_ai_aggregator_main_conf_t  *amcf = conf;  /* 本模块 main conf */

    ngx_ai_provider_t  *p;   /* 当前遍历到的 provider */
    ngx_ai_provider_t **pp;  /* providers 数组的首元素 */
    ngx_shm_zone_t     *shm_zone; /* 自动发现共享区 */
    ngx_uint_t          i;   /* 当前 provider 下标 */
    ngx_uint_t          j;   /* 重名检查用的前序下标 */
    ngx_uint_t          discovery_enabled; /* 是否有 provider 开启发现 */

    /*
     * /v1/models 里每个 Model 对象都需要 created 字段（OpenAI 规范必填）。
     * 这里用配置加载时间固定下来，避免每次请求列表返回不同的值；
     * reload 后变化是可接受的。
     */
    amcf->created = ngx_time();

    /* ---- 全局默认值 ---- */

    if (amcf->connect_timeout == NGX_CONF_UNSET_MSEC) {
        amcf->connect_timeout = 10000;      /* 10s */
    }

    if (amcf->send_timeout == NGX_CONF_UNSET_MSEC) {
        amcf->send_timeout = 60000;         /* 60s */
    }

    if (amcf->read_timeout == NGX_CONF_UNSET_MSEC) {
        amcf->read_timeout = 300000;        /* 300s，LLM 首包可能很慢 */
    }

    if (amcf->max_response == NGX_CONF_UNSET_SIZE) {
        amcf->max_response = 64 * 1024 * 1024;  /* 64m */
    }

    if (amcf->request_max_json == NGX_CONF_UNSET_SIZE) {
        amcf->request_max_json = 8 * 1024 * 1024;  /* 8m */
    }

    if (amcf->usage_tracking == NGX_CONF_UNSET) {
        amcf->usage_tracking = 0;
    }

    if (amcf->upstream_max_fails == NGX_CONF_UNSET) {
        amcf->upstream_max_fails = 2;
    }

    if (amcf->upstream_fail_timeout == NGX_CONF_UNSET_MSEC) {
        amcf->upstream_fail_timeout = 10000;
    }

    if (amcf->upstream_max_fails < 1) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_upstream_max_fails must be >= 1");
        return NGX_CONF_ERROR;
    }

    /*
     * 自动发现是 worker 离线拉取，需要一个 http 级 resolver 来解析 hostname。
     * resolver 指令存在默认 loc conf 里；这里把它抓进 main conf。
     */
    {
        ngx_http_conf_ctx_t     *http_ctx = cf->ctx;
        ngx_http_core_loc_conf_t *clcf;

        clcf = http_ctx->loc_conf[ngx_http_core_module.ctx_index];
        amcf->resolver = clcf->resolver;
    }

    if (amcf->models_discovery == NGX_CONF_UNSET) {
        amcf->models_discovery = 0;
    }

    if (amcf->models_refresh_interval == NGX_CONF_UNSET_MSEC) {
        amcf->models_refresh_interval = 300000;  /* 300s */
    }

    if (amcf->models_fetch_timeout == NGX_CONF_UNSET_MSEC) {
        amcf->models_fetch_timeout = 5000;       /* 5s */
    }

    if (amcf->models_fetch_retries == NGX_CONF_UNSET) {
        amcf->models_fetch_retries = 2;
    }

    if (amcf->models_fetch_max_size == NGX_CONF_UNSET_SIZE) {
        amcf->models_fetch_max_size = 4 * 1024 * 1024;  /* 4m */
    }

    if (amcf->models_stale_ttl == NGX_CONF_UNSET_MSEC) {
        amcf->models_stale_ttl = 3600000;        /* 1h */
    }

    if (amcf->models_auto_expose == NGX_CONF_UNSET) {
        amcf->models_auto_expose = 0;
    }

    if (amcf->zone_size == NGX_CONF_UNSET_SIZE) {
        amcf->zone_size = 0;
    }

    if (amcf->models_fetch_retries < 0) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_models_fetch_retries must be >= 0");
        return NGX_CONF_ERROR;
    }

    if (amcf->models_discovery && amcf->zone_name.len == 0) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_models_discovery requires "
                           "ai_models_cache_zone");
        return NGX_CONF_ERROR;
    }

    /* ---- 逐个 provider 校验并继承全局默认 ---- */

    if (amcf->providers->nelts > NGX_AI_MAX_PROVIDERS) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "too many ai_upstream blocks (max %d)",
                           NGX_AI_MAX_PROVIDERS);
        return NGX_CONF_ERROR;
    }

    discovery_enabled = 0;
    pp = amcf->providers->elts;

    for (i = 0; i < amcf->providers->nelts; i++) {
        p = pp[i];          /* 当前 provider */
        p->index = i;       /* 记录稳定下标，供 location 引用 */

        /* 被动摘除参数目前是全局的，抄到 provider 上供热路径使用 */
        p->max_fails = (ngx_uint_t) amcf->upstream_max_fails;
        p->fail_timeout = amcf->upstream_fail_timeout;

        /* 名字必须全局唯一 */
        for (j = 0; j < i; j++) {
            if (p->name.len == pp[j]->name.len
                && ngx_strncmp(p->name.data, pp[j]->name.data, p->name.len)
                   == 0)
            {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "duplicate ai_upstream \"%V\"", &p->name);
                return NGX_CONF_ERROR;
            }
        }

        /* 未显式配置的字段继承全局默认 */
        if (p->discovery == NGX_CONF_UNSET) {
            p->discovery = amcf->models_discovery;
        }

        if (p->refresh_interval == NGX_CONF_UNSET_MSEC) {
            p->refresh_interval = amcf->models_refresh_interval;
        }

        if (p->fetch_timeout == NGX_CONF_UNSET_MSEC) {
            p->fetch_timeout = amcf->models_fetch_timeout;
        }

        if (p->fetch_retries == NGX_CONF_UNSET) {
            p->fetch_retries = amcf->models_fetch_retries;
        }

        if (p->stale_ttl == NGX_CONF_UNSET_MSEC) {
            p->stale_ttl = amcf->models_stale_ttl;
        }

        if (p->auto_expose == NGX_CONF_UNSET) {
            p->auto_expose = amcf->models_auto_expose;
        }

        /* 自动发现的默认路径和提取表达式 */
        if (p->models_path.len == 0) {
            if (p->format == NGX_AI_FORMAT_OPENAI) {
                ngx_str_set(&p->models_path, "/v1/models");

            } else if (p->format == NGX_AI_FORMAT_OLLAMA) {
                ngx_str_set(&p->models_path, "/api/tags");
            }
        }

        if (p->models_json_path.len == 0) {
            if (p->format == NGX_AI_FORMAT_OPENAI) {
                ngx_str_set(&p->models_json_path, "data[].id");

            } else if (p->format == NGX_AI_FORMAT_OLLAMA) {
                ngx_str_set(&p->models_json_path, "models[].name");
            }
        }

        if (p->connect_timeout == NGX_CONF_UNSET_MSEC) {
            p->connect_timeout = amcf->connect_timeout;
        }

        if (p->send_timeout == NGX_CONF_UNSET_MSEC) {
            p->send_timeout = amcf->send_timeout;
        }

        if (p->read_timeout == NGX_CONF_UNSET_MSEC) {
            p->read_timeout = amcf->read_timeout;
        }

        /* 地址解析和 core upstream conf 必须在超时继承之后做 */
        if (ngx_ai_parse_addr(cf, p) != NGX_CONF_OK) {
            return NGX_CONF_ERROR;
        }

        if (ngx_ai_init_upstream_conf(cf, p) != NGX_OK) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_upstream \"%V\": failed to build upstream "
                               "conf", &p->name);
            return NGX_CONF_ERROR;
        }

        /* 把 alias[=real] 声明展开成 model_list */
        if (ngx_ai_parse_models(cf, p) != NGX_CONF_OK) {
            return NGX_CONF_ERROR;
        }

        if (p->discovery) {
            if (p->is_upstream) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "ai_upstream \"%V\": models_discovery "
                                   "requires a raw http(s) addr", &p->name);
                return NGX_CONF_ERROR;
            }

            if (p->models_path.len == 0 || p->models_json_path.len == 0) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "ai_upstream \"%V\": models_discovery "
                                   "requires models_path/models_json_path",
                                   &p->name);
                return NGX_CONF_ERROR;
            }

            if (p->models_path.data[0] != '/') {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "ai_upstream \"%V\": models_path must start "
                                   "with \"/\"", &p->name);
                return NGX_CONF_ERROR;
            }

            /*
             * nginx 为 http 级 clcf 造过一个空占位 resolver（connections 为
             * 0 个）以便 server 继承；它不可用，等同于没配置。
             */
            if (p->url.naddrs == 0
                && (amcf->resolver == NULL
                    || amcf->resolver->connections.nelts == 0))
            {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "ai_upstream \"%V\": models_discovery with "
                                   "hostname requires a resolver defined at "
                                   "http level", &p->name);
                return NGX_CONF_ERROR;
            }
        }

#if (NGX_HTTP_SSL)
        if (p->is_ssl && ngx_ai_provider_set_ssl(cf, p) != NGX_OK) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_upstream \"%V\": failed to set up TLS",
                               &p->name);
            return NGX_CONF_ERROR;
        }
#endif

        if (p->fetch_retries < 0) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_upstream \"%V\": models_fetch_retries "
                               "must be >= 0", &p->name);
            return NGX_CONF_ERROR;
        }

        if (p->discovery) {
            discovery_enabled = 1;
        }

        /* 自动发现必须有共享区承载结果 */
        if (p->discovery && amcf->zone_name.len == 0) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_upstream \"%V\": models_discovery requires "
                               "ai_models_cache_zone", &p->name);
            return NGX_CONF_ERROR;
        }
    }

    /* 读取凭据文件，把 provider 的 key_ref 解析成实际 key */
    if (ngx_ai_read_key_file(cf, amcf) != NGX_CONF_OK) {
        return NGX_CONF_ERROR;
    }

    /* 读取内置客户端 key 文件（配置了才启用客户端鉴权） */
    if (ngx_ai_read_client_key_file(cf, amcf) != NGX_CONF_OK) {
        return NGX_CONF_ERROR;
    }

    /* 自动发现共享区：按配置的 ai_models_cache_zone 注册 */
    if (discovery_enabled) {
        size_t  min_size;  /* 至少容纳 slab pool 头部 + slot 元数据 + 少量名字 */

        min_size = ngx_align(sizeof(ngx_slab_pool_t), 16)
                   + sizeof(ngx_ai_models_hdr_t)
                   + amcf->providers->nelts
                     * (sizeof(ngx_ai_models_slot_t) + 128);

        if (amcf->zone_size < min_size) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_models_cache_zone is too small: need at "
                               "least %uz bytes", min_size);
            return NGX_CONF_ERROR;
        }

        shm_zone = ngx_shared_memory_add(cf, &amcf->zone_name,
                                         amcf->zone_size,
                                         &ngx_ai_aggregator_module);
        if (shm_zone == NULL) {
            return NGX_CONF_ERROR;
        }

        shm_zone->init = ngx_ai_models_zone_init;
        shm_zone->data = amcf;
        amcf->models_shm = shm_zone;
    }

    /*
     * 注册共享摘除 zone。
     * 大小固定；reload 时由 zone init 按 provider 名/顺序签名决定复用或重置。
     */
    if (amcf->eject_shm == NULL) {
        ngx_str_t  name = ngx_string("ai_aggregator_eject");

        amcf->eject_shm = ngx_shared_memory_add(cf, &name,
                                                ngx_align(sizeof(ngx_slab_pool_t), 16)
                                                + sizeof(ngx_ai_eject_sh_t),
                                                &ngx_ai_aggregator_module);
        if (amcf->eject_shm == NULL) {
            return NGX_CONF_ERROR;
        }

        amcf->eject_shm->init = ngx_ai_eject_zone_init;
        amcf->eject_shm->data = amcf;
    }

    return NGX_CONF_OK;
}


/*
 * 创建 location 级配置。
 * cf 为配置上下文。所有开关先置 NGX_CONF_UNSET，留给 merge_loc_conf
 * 合并默认值。
 */
static void *
ngx_ai_aggregator_create_loc_conf(ngx_conf_t *cf)
{
    ngx_ai_aggregator_loc_conf_t  *alcf;  /* 新建的 location 配置 */

    alcf = ngx_pcalloc(cf->pool, sizeof(ngx_ai_aggregator_loc_conf_t));
    if (alcf == NULL) {
        return NULL;
    }

    alcf->enabled = NGX_CONF_UNSET;  /* 默认 off */
    alcf->api     = NGX_CONF_UNSET;  /* 默认 on */
    alcf->health  = NGX_CONF_UNSET;  /* 默认 on */
    alcf->metrics = NGX_CONF_UNSET;  /* 默认 off */
    alcf->admin   = NGX_CONF_UNSET;  /* 默认 off */

    return alcf;
}


/*
 * 合并 location 配置。
 * cf 为配置上下文，parent/child 为父/当前 loc conf。
 *
 * 此时 init_main_conf 已经跑完，provider 表完整，因此可以：
 *   - 继承父级默认值；
 *   - 校验 prefix 和 upstreams；
 *   - 检查叶子 location / content handler 冲突；
 *   - 安装 content handler。
 */
static char *
ngx_ai_aggregator_merge_loc_conf(ngx_conf_t *cf, void *parent, void *child)
{
    ngx_ai_aggregator_loc_conf_t  *prev = parent;  /* 父级配置 */
    ngx_ai_aggregator_loc_conf_t  *conf = child;   /* 当前配置 */

    ngx_ai_aggregator_main_conf_t  *amcf;   /* http 级主配置 */
    ngx_ai_provider_t              *p;      /* 名字解析结果 */
    ngx_ai_provider_t             **pp;     /* resolved 数组的新槽位 */
    ngx_ai_provider_t             **providers; /* resolved 数组首元素 */
    ngx_ai_route_t                 *route;  /* 新路由项 */
    ngx_ai_model_t                 *model;  /* provider 的模型项 */
    ngx_http_core_loc_conf_t       *clcf;   /* nginx core location 配置 */
    ngx_str_t                      *names;  /* upstreams 名字数组 */
    ngx_uint_t                      i;      /* upstreams 遍历下标 */
    ngx_uint_t                      j;      /* model 遍历下标 */

    ngx_conf_merge_value(conf->enabled, prev->enabled, 0);
    ngx_conf_merge_str_value(conf->prefix, prev->prefix, "/v1/");

    ngx_conf_merge_value(conf->api, prev->api, 1);
    ngx_conf_merge_value(conf->health, prev->health, 1);
    ngx_conf_merge_value(conf->metrics, prev->metrics, 0);
    ngx_conf_merge_value(conf->admin, prev->admin, 0);

    if (!conf->enabled) {
        return NGX_CONF_OK;
    }

    /* prefix 必须是绝对路径且以 / 结尾 */
    if (conf->prefix.len < 2
        || conf->prefix.data[0] != '/'
        || conf->prefix.data[conf->prefix.len - 1] != '/')
    {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_aggregator_prefix must start and end with "
                           "\"/\"");
        return NGX_CONF_ERROR;
    }

    /* API 面没有上游就没有意义 */
    if (conf->api && (conf->upstreams == NULL || conf->upstreams->nelts == 0))
    {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_aggregator on: ai_aggregator_api is on but "
                           "ai_aggregator_upstreams is empty");
        return NGX_CONF_ERROR;
    }

    amcf = ngx_http_conf_get_module_main_conf(cf, ngx_ai_aggregator_module);

    /*
     * 把每个 upstreams 名字解析成已定义的 provider，并保存到 resolved。
     * M0 只用第一个 provider；M3 在此基础上做 alias/权重选择。
     */
    if (conf->upstreams && conf->upstreams->nelts) {
        conf->resolved = ngx_array_create(cf->pool, conf->upstreams->nelts,
                                          sizeof(ngx_ai_provider_t *));
        if (conf->resolved == NULL) {
            return NGX_CONF_ERROR;
        }

        names = conf->upstreams->elts;

        for (i = 0; i < conf->upstreams->nelts; i++) {
            p = ngx_ai_find_provider(amcf, &names[i]);

            if (p == NULL) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "ai_aggregator_upstreams: unknown "
                                   "ai_upstream \"%V\"", &names[i]);
                return NGX_CONF_ERROR;
            }

            pp = ngx_array_push(conf->resolved);
            if (pp == NULL) {
                return NGX_CONF_ERROR;
            }

            *pp = p;
        }
    }

    /*
     * 构建静态 alias 路由表。
     * 同一 alias 有多条记录就是多候选，请求时由 smooth WRR 选择。
     */
    conf->routes = ngx_array_create(cf->pool, 8, sizeof(ngx_ai_route_t));
    if (conf->routes == NULL) {
        return NGX_CONF_ERROR;
    }

    if (conf->resolved) {
        providers = conf->resolved->elts;

        for (i = 0; i < conf->resolved->nelts; i++) {
            p = providers[i];

            if (p->model_list == NULL || p->model_list->nelts == 0) {
                continue;
            }

            model = p->model_list->elts;

            for (j = 0; j < p->model_list->nelts; j++) {
                route = ngx_array_push(conf->routes);
                if (route == NULL) {
                    return NGX_CONF_ERROR;
                }

                route->alias = model[j].alias;
                route->real = model[j].real;
                route->provider = p;
                route->weight = p->weight;
            }
        }
    }

    clcf = ngx_http_conf_get_module_loc_conf(cf, ngx_http_core_module);//ngx_http_core_loc_conf_t

    /* content handler 不能出现在有子 location 的 location 上 */
    if (clcf->locations != NULL) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_aggregator on is only allowed in a leaf "
                           "location");
        return NGX_CONF_ERROR;
    }

    /* 只能覆盖 dav 这类显式设置 clcf->handler 的模块 */
    if (clcf->handler != NULL && clcf->handler != ngx_ai_aggregator_handler) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_aggregator on conflicts with another content "
                           "handler in the same location");
        return NGX_CONF_ERROR;
    }

    /* 安装 content handler；content phase 会优先调用它 */
    clcf->handler = ngx_ai_aggregator_handler;

    return NGX_CONF_OK;
}


/*
 * 解析 ai_aggregator_upstreams <name...>。
 * cf/cmd/conf 分别为配置上下文、当前指令、loc conf。
 * 可重复出现，每次把参数追加到 loc conf 的 upstreams 数组。
 */
static char *
ngx_ai_aggregator_upstreams(ngx_conf_t *cf, ngx_command_t *cmd, void *conf)
{
    ngx_ai_aggregator_loc_conf_t  *alcf = conf;  /* 当前 location 配置 */

    ngx_str_t   *value;  /* 当前指令的全部参数 */
    ngx_str_t   *name;   /* 新追加的 provider 名 */
    ngx_uint_t   i;      /* 参数下标，从 1 开始 */

    value = cf->args->elts;

    if (alcf->upstreams == NULL) {
        alcf->upstreams = ngx_array_create(cf->pool, 4, sizeof(ngx_str_t));
        if (alcf->upstreams == NULL) {
            return NGX_CONF_ERROR;
        }
    }

    for (i = 1; i < cf->args->nelts; i++) {
        name = ngx_array_push(alcf->upstreams);
        if (name == NULL) {
            return NGX_CONF_ERROR;
        }

        *name = value[i];
    }

    return NGX_CONF_OK;
}


/*
 * 解析 ai_models_cache_zone <name> [size]。
 * cf/cmd/conf 分别为配置上下文、当前指令、main conf。
 * 省略 size 时用 NGX_AI_MODELS_ZONE_DEFAULT_SIZE；显式值仍需校验。
 */
static char *
ngx_ai_aggregator_models_cache_zone(ngx_conf_t *cf, ngx_command_t *cmd,
    void *conf)
{
    ngx_ai_aggregator_main_conf_t  *amcf = conf;  /* http 级主配置 */

    ngx_str_t  *value;  /* 指令参数：value[1]=名字，value[2]=大小（可选） */
    ssize_t     size;   /* ngx_parse_size 的解析结果 */

    value = cf->args->elts;

    if (amcf->zone_name.len) {
        return "is duplicate";
    }

    if (cf->args->nelts == 2) {
        size = NGX_AI_MODELS_ZONE_DEFAULT_SIZE;

    } else {
        size = ngx_parse_size(&value[2]);
        if (size == NGX_ERROR || size <= 0) {
            return "invalid size";
        }
    }

    amcf->zone_name = value[1];
    amcf->zone_size = (size_t) size;

    return NGX_CONF_OK;
}


/*
 * 按名字在 main conf 的 providers 数组里查找 provider。
 * amcf 为 main conf，name 为要查找的 provider 名。
 * 找到返回 provider 指针，找不到返回 NULL。
 */
static ngx_ai_provider_t *
ngx_ai_find_provider(ngx_ai_aggregator_main_conf_t *amcf, ngx_str_t *name)
{
    ngx_ai_provider_t  **pp;  /* providers 数组首元素 */
    ngx_uint_t           i;   /* 遍历下标 */

    pp = amcf->providers->elts;

    for (i = 0; i < amcf->providers->nelts; i++) {
        if (pp[i]->name.len == name->len
            && ngx_strncmp(pp[i]->name.data, name->data, name->len) == 0)
        {
            return pp[i];
        }
    }

    return NULL;
}


/*
 * 解析 provider 的 addr。
 *
 * 支持：
 *   - http://host[:port]      裸地址，交给 core upstream 的 resolved 路径
 *   - upstream://name         引用 nginx 原生 upstream {} 块（保留 keepalive 等）
 *
 * M0 不支持 https（需要额外创建 ngx_ssl_t，留到 TLS 里程碑）。
 * 解析结果写入 p->url / p->uscf / p->is_upstream / p->host_header。
 */
static char *
ngx_ai_parse_addr(ngx_conf_t *cf, ngx_ai_provider_t *p)
{
    ngx_url_t                       u;      /* 裸地址的临时解析结果 */
    ngx_http_upstream_main_conf_t  *umcf;   /* nginx upstream 模块主配置 */
    ngx_http_upstream_srv_conf_t  **uscfp;  /* upstream 块数组 */
    ngx_uint_t                      i;      /* upstream 块遍历下标 */
    ngx_str_t                       rest;   /* 去掉 scheme 后的地址 */
    ngx_str_t                       name;   /* upstream:// 后面的池名 */
    u_char                         *last;   /* ngx_snprintf 的结束位置 */
    size_t                          len;    /* Host 头缓冲区长度 */

    ngx_memzero(&u, sizeof(ngx_url_t));

    if (p->addr.len > 11
        && ngx_strncasecmp(p->addr.data, (u_char *) "upstream://", 11) == 0)
    {
        name.data = p->addr.data + 11;
        name.len = p->addr.len - 11;

        if (name.len == 0) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_upstream \"%V\": upstream:// requires a "
                               "pool name", &p->name);
            return NGX_CONF_ERROR;
        }

        umcf = ngx_http_conf_get_module_main_conf(cf, ngx_http_upstream_module);
        uscfp = umcf->upstreams.elts;

        for (i = 0; i < umcf->upstreams.nelts; i++) {
            if ((uscfp[i]->flags & NGX_HTTP_UPSTREAM_CREATE)
                && uscfp[i]->host.len == name.len
                && ngx_strncmp(uscfp[i]->host.data, name.data, name.len)
                   == 0)
            {
                p->uscf = uscfp[i];
                break;
            }
        }

        if (p->uscf == NULL) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_upstream \"%V\": upstream \"%V\" is not "
                               "defined", &p->name, &name);
            return NGX_CONF_ERROR;
        }

        p->is_upstream = 1;

        /* 池名不一定等于 Host 头，运维可用 host_header 覆盖 */
        if (p->host_header.len == 0) {
            p->host_header = p->uscf->host;
        }

        return NGX_CONF_OK;
    }

    if (p->addr.len > 7
        && ngx_strncasecmp(p->addr.data, (u_char *) "http://", 7) == 0)
    {
        rest.data = p->addr.data + 7;
        rest.len = p->addr.len - 7;
        u.default_port = 80;

    } else if (p->addr.len > 8
               && ngx_strncasecmp(p->addr.data, (u_char *) "https://", 8) == 0)
    {
#if (NGX_HTTP_SSL)
        rest.data = p->addr.data + 8;
        rest.len = p->addr.len - 8;
        u.default_port = 443;
        p->is_ssl = 1;
#else
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_upstream \"%V\": https requires nginx built "
                           "with --with-http_ssl_module", &p->name);
        return NGX_CONF_ERROR;
#endif

    } else {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_upstream \"%V\": addr must start with "
                           "http:// or upstream://", &p->name);
        return NGX_CONF_ERROR;
    }

    /* addr 只允许 scheme + host + port；路径必须放 base_path */
    if (ngx_strlchr(rest.data, rest.data + rest.len, '/') != NULL) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_upstream \"%V\": addr must not include a path; "
                           "use base_path", &p->name);
        return NGX_CONF_ERROR;
    }

    u.url = rest;
    u.no_resolve = 1;

    if (ngx_parse_url(cf->pool, &u) != NGX_OK) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_upstream \"%V\": invalid addr \"%V\": %s",
                           &p->name, &p->addr, u.err ? u.err : "parse error");
        return NGX_CONF_ERROR;
    }

    p->url = u;

    /* 默认 Host 头：host[:port] */
    if (p->host_header.len == 0) {
        len = u.host.len + 1 + NGX_INT_T_LEN;

        p->host_header.data = ngx_pnalloc(cf->pool, len);
        if (p->host_header.data == NULL) {
            return NGX_CONF_ERROR;
        }

        if (u.no_port) {
            ngx_memcpy(p->host_header.data, u.host.data, u.host.len);
            p->host_header.len = u.host.len;

        } else {
            last = ngx_snprintf(p->host_header.data, len, "%V:%d",
                                &u.host, u.port);
            p->host_header.len = last - p->host_header.data;
        }
    }

    return NGX_CONF_OK;
}


/*
 * 用 provider 的地址和超时初始化 ngx_http_upstream_conf_t。
 *
 * 只填 M0 需要的字段；缓冲/临时文件策略先保持在内存里，避免引入
 * temp_path 配置。大响应落盘和更细的 buffer 调优放到后续里程碑。
 */
static ngx_int_t
ngx_ai_init_upstream_conf(ngx_conf_t *cf, ngx_ai_provider_t *p)
{
    ngx_http_upstream_conf_t  *uc = &p->upstream_conf;  /* 目标 conf */
    ngx_http_upstream_conf_t   prev;  /* 空父 conf，供 hide hash 使用 */
    ngx_hash_init_t            hash;  /* hide_headers_hash 初始化参数 */

    ngx_memzero(uc, sizeof(ngx_http_upstream_conf_t));

    /* upstream:// 用 srv conf；裸地址用 per-request resolved 路径 */
    uc->upstream = p->uscf;

    uc->connect_timeout = p->connect_timeout;
    uc->send_timeout    = p->send_timeout;
    uc->read_timeout    = p->read_timeout;

    /* M0 只做非流式：开启响应缓冲 */
    uc->buffering         = 1;
    uc->request_buffering = 0;

    /* 请求头/请求体由模块自己构造，避免 proxy 的默认行为 */
    uc->pass_request_headers = 0;
    uc->pass_request_body    = 1;

    /* 响应头缓冲与事件管道 buffer */
    uc->buffer_size           = 8192;
    uc->busy_buffers_size     = 16384;
    uc->max_temp_file_size    = 0;      /* M0 不落盘 */
    uc->temp_file_write_size  = 16384;
    uc->temp_path             = NULL;
    uc->bufs.num              = 8;
    uc->bufs.size             = 8192;

    /* 不做重试/错误拦截；连接类错误按 core 默认处理 */
    uc->next_upstream       = 0;
    uc->intercept_errors    = 0;
    uc->ignore_client_abort = 0;
    uc->change_buffering    = 0;

    /* 长连接场景打开 TCP keepalive；keepalive 池由 upstream:// 提供 */
    uc->socket_keepalive = 1;

    /*
     * 构建 hide_headers_hash。
     *
     * core 的 ngx_http_upstream_process_headers() 会对每个响应头做
     * ngx_hash_find(&u->conf->hide_headers_hash, ...)；如果 hash.size 为 0，
     * ngx_hash_find() 会按 size 取模并触发 SIGFPE。必须显式初始化。
     *
     * prev 用一个空父 conf：hide_headers/pass_headers 都是 UNSET_PTR，
     * 表示只使用 ngx_ai_hide_headers 里的默认隐藏列表。
     */
    ngx_memzero(&prev, sizeof(ngx_http_upstream_conf_t));
    prev.hide_headers = NGX_CONF_UNSET_PTR;
    prev.pass_headers = NGX_CONF_UNSET_PTR;

    uc->hide_headers = NGX_CONF_UNSET_PTR;
    uc->pass_headers = NGX_CONF_UNSET_PTR;

    ngx_memzero(&hash, sizeof(ngx_hash_init_t));
    hash.max_size = 512;
    hash.bucket_size = ngx_align(64, ngx_cacheline_size);
    hash.name = "ai_aggregator_headers_hash";

    if (ngx_http_upstream_hide_headers_hash(cf, uc, &prev,
                                            ngx_ai_hide_headers, &hash)
        != NGX_OK)
    {
        return NGX_ERROR;
    }

    return NGX_OK;
}


/*
 * 把 provider 的 models 声明解析成 ngx_ai_model_t。
 *
 * 语法：alias 或 alias=real，可重复出现。
 * 校验：alias/real 非空、不含空白/引号/反斜杠、同一 provider 内 alias 唯一。
 */
static char *
ngx_ai_parse_models(ngx_conf_t *cf, ngx_ai_provider_t *p)
{
    ngx_str_t        *tokens;  /* p->models 里的原始 token */
    ngx_str_t        *tok;     /* 当前 token */
    ngx_ai_model_t   *models;  /* 已解析的模型数组 */
    ngx_ai_model_t   *m;       /* 新模型项 */
    u_char           *eq;      /* alias=real 的等号位置 */
    size_t            k;       /* token 字符下标 */
    ngx_uint_t        i;       /* token 下标 */
    ngx_uint_t        j;       /* 已解析模型下标 */

    p->model_list = ngx_array_create(cf->pool,
                                     p->models ? p->models->nelts : 4,
                                     sizeof(ngx_ai_model_t));
    if (p->model_list == NULL) {
        return NGX_CONF_ERROR;
    }

    if (p->models == NULL || p->models->nelts == 0) {
        return NGX_CONF_OK;
    }

    tokens = p->models->elts;

    for (i = 0; i < p->models->nelts; i++) {
        tok = &tokens[i];

        /* 模型名不允许空白/引号/反斜杠，避免 JSON 或配置歧义 */
        for (k = 0; k < tok->len; k++) {
            if (tok->data[k] == ' ' || tok->data[k] == '\t'
                || tok->data[k] == '"' || tok->data[k] == '\\')
            {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "ai_upstream \"%V\": invalid model \"%V\"",
                                   &p->name, tok);
                return NGX_CONF_ERROR;
            }
        }

        eq = ngx_strlchr(tok->data, tok->data + tok->len, '=');

        m = ngx_array_push(p->model_list);
        if (m == NULL) {
            return NGX_CONF_ERROR;
        }

        if (eq == NULL) {
            m->alias = *tok;
            m->real = *tok;

        } else {
            m->alias.data = tok->data;
            m->alias.len = eq - tok->data;
            m->real.data = eq + 1;
            m->real.len = tok->data + tok->len - (eq + 1);
        }

        if (m->alias.len == 0 || m->real.len == 0) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_upstream \"%V\": empty alias/real in "
                               "model \"%V\"", &p->name, tok);
            return NGX_CONF_ERROR;
        }

        /* 同一 provider 内 alias 不允许重复 */
        models = p->model_list->elts;

        for (j = 0; j + 1 < p->model_list->nelts; j++) {
            if (models[j].alias.len == m->alias.len
                && ngx_strncmp(models[j].alias.data, m->alias.data,
                               m->alias.len) == 0)
            {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "ai_upstream \"%V\": duplicate model "
                                   "alias \"%V\"", &p->name, &m->alias);
                return NGX_CONF_ERROR;
            }
        }
    }

    return NGX_CONF_OK;
}


/*
 * 读取 ai_key_file，解析 key_ref。
 *
 * 文件格式：每行 "<ref_name> <key>"，# 开头为注释。
 * 安全要求：
 *   - 必须是普通文件；
 *   - 不允许 group/other 任何权限（st_mode & 0077 == 0）；
 *   - 属主不是当前用户时 WARN（root master + root:600 是允许的）。
 *
 * 解析出的 key 会复制到 cycle pool，文件内容缓冲区随后清零。
 */
static char *
ngx_ai_read_key_file(ngx_conf_t *cf, ngx_ai_aggregator_main_conf_t *amcf)
{
    ngx_file_info_t    fi;      /* key 文件 stat 结果 */
    ngx_file_t         file;    /* ngx_read_file 用的文件对象 */
    ngx_ai_key_t      *k;       /* 当前解析出的 key 记录 */
    ngx_ai_key_t      *keys;    /* 已解析的 key 数组首元素 */
    ngx_ai_provider_t *p;       /* 当前遍历的 provider */
    ngx_ai_provider_t **pp;     /* providers 数组首元素 */

    ngx_fd_t            fd;     /* 文件描述符 */
    ngx_str_t           path;   /* NUL 结尾的路径副本 */
    u_char             *buf;    /* 文件内容缓冲区 */
    u_char             *line;   /* 当前行起点 */
    u_char             *end;    /* 当前行结尾（去 CR/空白后） */
    u_char             *next;   /* 下一行起点 */
    u_char             *nl;     /* 换行符位置 */
    u_char             *sep;    /* ref 名字结束位置 */
    u_char             *val;    /* key 值起点 */
    u_char             *last;   /* 文件内容结尾 */

    ssize_t             n;      /* 实际读取字节数 */
    off_t               size;   /* 文件大小 */
    ngx_uint_t          i;      /* provider 下标 */
    ngx_uint_t          j;      /* key 下标 */
    ngx_uint_t          lineno; /* 行号，用于报错 */
    ngx_uint_t          has_ref;/* 是否有 provider 使用 key_ref */

    //是否需要读key_file
    has_ref = 0;
    pp = amcf->providers->elts;

    for (i = 0; i < amcf->providers->nelts; i++) {
        if (pp[i]->key_ref.len) {
            has_ref = 1;
            break;
        }
    }

    if (amcf->key_file.len == 0) {
        if (has_ref) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_key_file is required when key_ref is used");
            return NGX_CONF_ERROR;
        }

        return NGX_CONF_OK;
    }

    //获取key_file路径
    path.len = amcf->key_file.len;
    path.data = ngx_pnalloc(cf->pool, path.len + 1);
    if (path.data == NULL) {
        return NGX_CONF_ERROR;
    }

    ngx_cpystrn(path.data, amcf->key_file.data, path.len + 1);

    //检查key_file正常
    if (ngx_file_info(path.data, &fi) == NGX_FILE_ERROR) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, ngx_errno,
                           "ai_key_file \"%V\": stat() failed", &path);
        return NGX_CONF_ERROR;
    }

    if (!ngx_is_file(&fi)) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_key_file \"%V\" is not a regular file", &path);
        return NGX_CONF_ERROR;
    }

    if (fi.st_mode & 0077) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_key_file \"%V\": permissions must not allow "
                           "group/other access", &path);
        return NGX_CONF_ERROR;
    }

    if (fi.st_uid != geteuid()) {
        ngx_conf_log_error(NGX_LOG_WARN, cf, 0,
                           "ai_key_file \"%V\" is not owned by the running "
                           "user", &path);
    }

    size = fi.st_size;

    if (size <= 0) {
        if (has_ref) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_key_file \"%V\" is empty but key_ref is "
                               "used", &path);
            return NGX_CONF_ERROR;
        }

        return NGX_CONF_OK;
    }

    //读取文件
    fd = ngx_open_file(path.data, NGX_FILE_RDONLY, NGX_FILE_OPEN, 0);
    if (fd == NGX_INVALID_FILE) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, ngx_errno,
                           "ai_key_file \"%V\": open() failed", &path);
        return NGX_CONF_ERROR;
    }

    buf = ngx_pnalloc(cf->pool, (size_t) size + 1);
    if (buf == NULL) {
        ngx_close_file(fd);
        return NGX_CONF_ERROR;
    }

    ngx_memzero(&file, sizeof(ngx_file_t));
    file.fd = fd;
    file.name = path;
    file.log = cf->log;

    n = ngx_read_file(&file, buf, (size_t) size, 0);

    ngx_close_file(fd);

    if (n == NGX_ERROR || n != (ssize_t) size) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_key_file \"%V\": read failed", &path);
        return NGX_CONF_ERROR;
    }

    buf[size] = '\0';

    /* 逐行解析 */
    line = buf;
    last = buf + size;
    lineno = 0;

    while (line < last) {
        lineno++;

        nl = ngx_strlchr(line, last, '\n');
        next = nl ? nl + 1 : last;
        end = nl ? nl : last;

        /* 去掉行尾 CR/空白 */
        while (end > line
               && (end[-1] == '\r' || end[-1] == ' ' || end[-1] == '\t'))
        {
            end--;
        }

        /* 去掉行首空白 */
        while (line < end && (*line == ' ' || *line == '\t')) {
            line++;
        }

        if (line == end || *line == '#') {
            line = next;
            continue;
        }

        /* ref 名字 */
        sep = line;
        while (sep < end && *sep != ' ' && *sep != '\t') {
            sep++;
        }

        if (sep == end) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_key_file \"%V\" line %ui: missing key value",
                               &path, lineno);
            goto failed;
        }

        /* key 值 */
        val = sep;
        while (val < end && (*val == ' ' || *val == '\t')) {
            val++;
        }

        if (val == end) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_key_file \"%V\" line %ui: missing key value",
                               &path, lineno);
            goto failed;
        }

        /* 重名检查 */
        keys = amcf->keys->elts;

        for (j = 0; j < amcf->keys->nelts; j++) {
            if (keys[j].name.len == (size_t) (sep - line)
                && ngx_strncmp(keys[j].name.data, line, keys[j].name.len)
                   == 0)
            {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "ai_key_file \"%V\" line %ui: duplicate "
                                   "key \"%V\"", &path, lineno, &keys[j].name);
                goto failed;
            }
        }

        /* 名字和值都复制进 cycle pool，后面可以安全清零缓冲区 */
        k = ngx_array_push(amcf->keys);
        if (k == NULL) {
            goto failed;
        }

        k->name.len = sep - line;
        k->name.data = ngx_pnalloc(cf->pool, k->name.len);
        if (k->name.data == NULL) {
            goto failed;
        }

        ngx_memcpy(k->name.data, line, k->name.len);

        k->value.len = end - val;
        k->value.data = ngx_pnalloc(cf->pool, k->value.len);
        if (k->value.data == NULL) {
            goto failed;
        }

        ngx_memcpy(k->value.data, val, k->value.len);

        line = next;
    }

    /* 文件内容副本不再需要，清零 */
    ngx_memzero(buf, (size_t) size);

    /* 把每个 provider 的 key_ref 解析成实际 key */
    for (i = 0; i < amcf->providers->nelts; i++) {
        p = pp[i];

        if (p->key_ref.len == 0) {
            continue;
        }

        keys = amcf->keys->elts;
        k = NULL;

        for (j = 0; j < amcf->keys->nelts; j++) {
            if (keys[j].name.len == p->key_ref.len
                && ngx_strncmp(keys[j].name.data, p->key_ref.data,
                               p->key_ref.len) == 0)
            {
                k = &keys[j];
                break;
            }
        }

        if (k == NULL) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_upstream \"%V\": key_ref \"%V\" not found "
                               "in ai_key_file", &p->name, &p->key_ref);
            return NGX_CONF_ERROR;
        }

        /* provider 只保存指针，实际内容在 cycle pool 的 key 记录里 */
        p->key = k->value;
    }

    return NGX_CONF_OK;

failed:

    ngx_memzero(buf, (size_t) size);

    return NGX_CONF_ERROR;
}


/*
 * 解析 allow_upstreams/allow_models 的值：逗号分隔的名字。
 * ok 置 0 表示出错（已打印日志）。
 */
static ngx_array_t *
ngx_ai_parse_client_list(ngx_conf_t *cf, ngx_str_t *path, ngx_uint_t lineno,
    u_char *val, size_t len, ngx_uint_t validate_upstreams,
    ngx_ai_aggregator_main_conf_t *amcf, ngx_int_t *ok)
{
    ngx_array_t  *list;   /* 解析结果 */
    ngx_str_t    *item;   /* 新加入的项 */
    ngx_str_t     name;   /* 待校验的上游名 */
    u_char       *p;      /* 游标 */
    u_char       *end;    /* 值结尾 */
    u_char       *start;  /* 当前名字起点 */
    u_char       *comma;  /* 下一个逗号 */

    *ok = 1;

    list = ngx_array_create(cf->pool, 4, sizeof(ngx_str_t));
    if (list == NULL) {
        *ok = 0;
        return NULL;
    }

    p = val;
    end = val + len;

    for ( ;; ) {
        comma = ngx_strlchr(p, end, ',');
        start = p;
        p = comma ? comma : end;

        if (p == start) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_client_key_file \"%V\" line %ui: "
                               "empty name in allow list", path, lineno);
            *ok = 0;
            return NULL;
        }

        if (validate_upstreams) {
            name.data = start;
            name.len = p - start;

            if (ngx_ai_find_provider(amcf, &name) == NULL) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "ai_client_key_file \"%V\" line %ui: "
                                   "unknown ai_upstream \"%V\"", path, lineno,
                                   &name);
                *ok = 0;
                return NULL;
            }
        }

        item = ngx_array_push(list);
        if (item == NULL) {
            *ok = 0;
            return NULL;
        }

        item->len = p - start;
        item->data = ngx_pnalloc(cf->pool, item->len);
        if (item->data == NULL) {
            *ok = 0;
            return NULL;
        }

        ngx_memcpy(item->data, start, item->len);

        if (comma == NULL) {
            break;
        }

        p = comma + 1;
    }

    return list;
}


/*
 * 解析 scope 值：api / metrics / admin 的逗号组合，all 表示全部。
 * 值为空或含未知项时 ok 置 0。
 */
static ngx_uint_t
ngx_ai_parse_client_scope(ngx_conf_t *cf, ngx_str_t *path, ngx_uint_t lineno,
    u_char *val, size_t len, ngx_int_t *ok)
{
    ngx_uint_t  scope;  /* 解析出的位组合 */
    u_char     *p;      /* 游标 */
    u_char     *end;    /* 值结尾 */
    u_char     *seg;    /* 当前段起点 */
    u_char     *comma;  /* 下一个逗号 */
    ngx_str_t   name;   /* 未知项，用于报错 */

    *ok = 1;
    scope = 0;

    p = val;
    end = val + len;

    for ( ;; ) {
        comma = ngx_strlchr(p, end, ',');
        seg = p;
        p = comma ? comma : end;

        if (p == seg) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_client_key_file \"%V\" line %ui: "
                               "empty scope", path, lineno);
            *ok = 0;
            return 0;
        }

        if ((size_t) (p - seg) == sizeof("api") - 1
            && ngx_strncmp(seg, "api", sizeof("api") - 1) == 0)
        {
            scope |= NGX_AI_SCOPE_API;

        } else if ((size_t) (p - seg) == sizeof("metrics") - 1
                   && ngx_strncmp(seg, "metrics",
                                  sizeof("metrics") - 1) == 0)
        {
            scope |= NGX_AI_SCOPE_METRICS;

        } else if ((size_t) (p - seg) == sizeof("admin") - 1
                   && ngx_strncmp(seg, "admin", sizeof("admin") - 1) == 0)
        {
            scope |= NGX_AI_SCOPE_ADMIN;

        } else if ((size_t) (p - seg) == sizeof("all") - 1
                   && ngx_strncmp(seg, "all", sizeof("all") - 1) == 0)
        {
            scope |= NGX_AI_SCOPE_ALL;

        } else {
            name.data = seg;
            name.len = p - seg;

            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_client_key_file \"%V\" line %ui: "
                               "unknown scope \"%V\"", path, lineno, &name);
            *ok = 0;
            return 0;
        }

        if (comma == NULL) {
            break;
        }

        p = comma + 1;
    }

    return scope;
}


/*
 * 读取并解析 ai_client_key_file。
 *
 * 格式：<client_id> <key> [allow_upstreams=a,b] [allow_models=x,y]
 * 空行和 # 开头的行忽略。文件含客户端 key，要求 group/other 无权限。
 * 配置了该指令时，所有走 API prefix 的请求都必须带合法 key。
 */
static char *
ngx_ai_read_client_key_file(ngx_conf_t *cf,
    ngx_ai_aggregator_main_conf_t *amcf)
{
    ngx_file_info_t    fi;      /* 文件 stat 结果 */
    ngx_file_t         file;    /* ngx_read_file 用的文件对象 */
    ngx_ai_client_t   *c;       /* 新客户端记录 */
    ngx_ai_client_t   *clients; /* 已解析的客户端数组首元素 */
    ngx_array_t       *list;    /* allow 列表解析结果 */

    ngx_fd_t            fd;     /* 文件描述符 */
    ngx_str_t           path;   /* NUL 结尾的路径副本 */
    u_char             *buf;    /* 文件内容缓冲区 */
    u_char             *line;   /* 当前行起点 */
    u_char             *last;   /* 文件内容结尾 */
    u_char             *end;    /* 当前行结尾（去 CR/空白后） */
    u_char             *next;   /* 下一行起点 */
    u_char             *nl;     /* 换行符位置 */
    u_char             *p;      /* 分词游标 */
    u_char             *tok[8]; /* 当前行各 token 起点 */
    size_t              toklen[8]; /* 当前行各 token 长度 */

    ssize_t             n;      /* 实际读取字节数 */
    off_t               size;   /* 文件大小 */
    ngx_uint_t          i;      /* token 下标 */
    ngx_uint_t          j;      /* 已解析客户端下标 */
    ngx_uint_t          lineno; /* 行号，用于报错 */
    ngx_uint_t          ntok;   /* 当前行 token 数 */
    ngx_uint_t          scope_opt; /* 本行解析出的 scope，0 = 用默认 */
    ngx_int_t           ok;     /* 列表解析结果 */
    ngx_str_t           opt;    /* 未知选项名，用于报错 */

    if (amcf->client_key_file.len == 0) {
        return NGX_CONF_OK;
    }

    path.len = amcf->client_key_file.len;
    path.data = ngx_pnalloc(cf->pool, path.len + 1);
    if (path.data == NULL) {
        return NGX_CONF_ERROR;
    }

    ngx_cpystrn(path.data, amcf->client_key_file.data, path.len + 1);

    if (ngx_file_info(path.data, &fi) == NGX_FILE_ERROR) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, ngx_errno,
                           "ai_client_key_file \"%V\": stat() failed", &path);
        return NGX_CONF_ERROR;
    }

    if (!ngx_is_file(&fi)) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_client_key_file \"%V\" is not a regular file",
                           &path);
        return NGX_CONF_ERROR;
    }

    if (fi.st_mode & 0077) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_client_key_file \"%V\": permissions must not "
                           "allow group/other access", &path);
        return NGX_CONF_ERROR;
    }

    if (fi.st_uid != geteuid()) {
        ngx_conf_log_error(NGX_LOG_WARN, cf, 0,
                           "ai_client_key_file \"%V\" is not owned by the "
                           "running user", &path);
    }

    size = fi.st_size;

    if (size <= 0) {
        ngx_conf_log_error(NGX_LOG_WARN, cf, 0,
                           "ai_client_key_file \"%V\" is empty; all API "
                           "requests will be rejected", &path);
        return NGX_CONF_OK;
    }

    buf = ngx_pnalloc(cf->pool, (size_t) size + 1);
    if (buf == NULL) {
        return NGX_CONF_ERROR;
    }

    fd = ngx_open_file(path.data, NGX_FILE_RDONLY, NGX_FILE_OPEN, 0);
    if (fd == NGX_INVALID_FILE) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, ngx_errno,
                           "ai_client_key_file \"%V\": open() failed", &path);
        return NGX_CONF_ERROR;
    }

    ngx_memzero(&file, sizeof(ngx_file_t));
    file.fd = fd;
    file.name = path;
    file.log = cf->log;

    n = ngx_read_file(&file, buf, (size_t) size, 0);

    ngx_close_file(fd);

    if (n == NGX_ERROR || n != (ssize_t) size) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_client_key_file \"%V\": read failed", &path);
        return NGX_CONF_ERROR;
    }

    buf[size] = '\0';

    line = buf;
    last = buf + size;
    lineno = 0;

    while (line < last) {
        lineno++;

        nl = ngx_strlchr(line, last, '\n');
        next = nl ? nl + 1 : last;
        end = nl ? nl : last;

        while (end > line
               && (end[-1] == '\r' || end[-1] == ' ' || end[-1] == '\t'))
        {
            end--;
        }

        while (line < end && (*line == ' ' || *line == '\t')) {
            line++;
        }

        if (line == end || *line == '#') {
            line = next;
            continue;
        }

        /* 按空白切分，token 数上限 8 */
        ntok = 0;
        p = line;

        while (p < end) {
            while (p < end && (*p == ' ' || *p == '\t')) {
                p++;
            }

            if (p == end || *p == '#') {
                break;
            }

            if (ntok == sizeof(tok) / sizeof(tok[0])) {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "ai_client_key_file \"%V\" line %ui: "
                                   "too many fields", &path, lineno);
                goto failed;
            }

            tok[ntok] = p;
            while (p < end && *p != ' ' && *p != '\t') {
                p++;
            }
            toklen[ntok] = p - tok[ntok];
            ntok++;
        }

        if (ntok == 0) {
            line = next;
            continue;
        }

        if (ntok < 2) {
            ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                               "ai_client_key_file \"%V\" line %ui: expected "
                               "<client_id> <key>", &path, lineno);
            goto failed;
        }

        /* 客户端标识与 key 都不能重复 */
        clients = amcf->clients->elts;

        for (j = 0; j < amcf->clients->nelts; j++) {
            if (clients[j].client_id.len == toklen[0]
                && ngx_strncmp(clients[j].client_id.data, tok[0],
                               toklen[0]) == 0)
            {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "ai_client_key_file \"%V\" line %ui: "
                                   "duplicate client \"%V\"", &path, lineno,
                                   &clients[j].client_id);
                goto failed;
            }

            if (clients[j].key.len == toklen[1]
                && ngx_strncmp(clients[j].key.data, tok[1], toklen[1]) == 0)
            {
                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "ai_client_key_file \"%V\" line %ui: "
                                   "duplicate key", &path, lineno);
                goto failed;
            }
        }

        c = ngx_array_push(amcf->clients);
        if (c == NULL) {
            goto failed;
        }

        ngx_memzero(c, sizeof(ngx_ai_client_t));

        scope_opt = 0;

        c->client_id.len = toklen[0];
        c->client_id.data = ngx_pnalloc(cf->pool, toklen[0]);
        if (c->client_id.data == NULL) {
            goto failed;
        }
        ngx_memcpy(c->client_id.data, tok[0], toklen[0]);

        c->key.len = toklen[1];
        c->key.data = ngx_pnalloc(cf->pool, toklen[1]);
        if (c->key.data == NULL) {
            goto failed;
        }
        ngx_memcpy(c->key.data, tok[1], toklen[1]);

        for (i = 2; i < ntok; i++) {
            static const char  up[] = "allow_upstreams=";
            static const char  mo[] = "allow_models=";
            static const char  sc[] = "scope=";

            if (toklen[i] > sizeof(up) - 1
                && ngx_strncmp(tok[i], up, sizeof(up) - 1) == 0)
            {
                if (c->allow_upstreams != NULL) {
                    ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                       "ai_client_key_file \"%V\" line %ui: "
                                       "duplicate allow_upstreams",
                                       &path, lineno);
                    goto failed;
                }

                list = ngx_ai_parse_client_list(cf, &path, lineno,
                                                tok[i] + sizeof(up) - 1,
                                                toklen[i] - (sizeof(up) - 1),
                                                1, amcf, &ok);
                if (!ok) {
                    goto failed;
                }

                c->allow_upstreams = list;

            } else if (toklen[i] > sizeof(mo) - 1
                       && ngx_strncmp(tok[i], mo, sizeof(mo) - 1) == 0)
            {
                if (c->allow_models != NULL) {
                    ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                       "ai_client_key_file \"%V\" line %ui: "
                                       "duplicate allow_models",
                                       &path, lineno);
                    goto failed;
                }

                list = ngx_ai_parse_client_list(cf, &path, lineno,
                                                tok[i] + sizeof(mo) - 1,
                                                toklen[i] - (sizeof(mo) - 1),
                                                0, amcf, &ok);
                if (!ok) {
                    goto failed;
                }

                c->allow_models = list;

            } else if (toklen[i] > sizeof(sc) - 1
                       && ngx_strncmp(tok[i], sc, sizeof(sc) - 1) == 0)
            {
                if (scope_opt != 0) {
                    ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                       "ai_client_key_file \"%V\" line %ui: "
                                       "duplicate scope", &path, lineno);
                    goto failed;
                }

                scope_opt = ngx_ai_parse_client_scope(
                                cf, &path, lineno, tok[i] + sizeof(sc) - 1,
                                toklen[i] - (sizeof(sc) - 1), &ok);
                if (!ok) {
                    goto failed;
                }

            } else {
                opt.data = tok[i];
                opt.len = toklen[i];

                ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                                   "ai_client_key_file \"%V\" line %ui: "
                                   "unknown option \"%V\"", &path, lineno,
                                   &opt);
                goto failed;
            }
        }

        /* 没写 scope 的客户端只能访问 API 面 */
        c->scope = scope_opt ? scope_opt : NGX_AI_SCOPE_API;

        line = next;
    }

    ngx_memzero(buf, (size_t) size);

    return NGX_CONF_OK;

failed:

    ngx_memzero(buf, (size_t) size);

    return NGX_CONF_ERROR;
}


#if (NGX_HTTP_SSL)

/*
 * 为 https provider 创建客户端 SSL 上下文。
 *
 * ssl_verify 默认 on：有 ssl_ca_file 时加载该 CA，否则加载系统 CA；
 * 显式 ssl_verify off 时不启用证书校验。
 * SNI 默认用 addr 的 host；ssl_server_name 显式覆盖。
 */
static ngx_int_t
ngx_ai_provider_set_ssl(ngx_conf_t *cf, ngx_ai_provider_t *p)
{
    ngx_pool_cleanup_t            *cln;     /* SSL 上下文清理 */
    ngx_ssl_t                     *ssl;     /* 新建的 SSL 上下文 */
    ngx_str_t                      ciphers = ngx_string("DEFAULT");//支持的加密算法(使用OpenSSL默认的算法集)
    ngx_http_complex_value_t      *cv;      /* ssl_name 的常量 complex value */
    ngx_http_compile_complex_value_t ccv;   /* complex value 编译参数 */

    ssl = ngx_pcalloc(cf->pool, sizeof(ngx_ssl_t));
    if (ssl == NULL) {
        return NGX_ERROR;
    }

    ssl->log = cf->log;

    if (ngx_ssl_create(ssl, NGX_SSL_TLSv1_2|NGX_SSL_TLSv1_3, NULL)
        != NGX_OK)
    {
        return NGX_ERROR;
    }

    cln = ngx_pool_cleanup_add(cf->pool, 0);
    if (cln == NULL) {
        ngx_ssl_cleanup_ctx(ssl);
        return NGX_ERROR;
    }

    cln->handler = ngx_ssl_cleanup_ctx;
    cln->data = ssl;

    if (ngx_ssl_ciphers(cf, ssl, &ciphers, 0) != NGX_OK) {
        return NGX_ERROR;
    }

    if (p->ssl_verify) {
        if (p->ssl_ca_file.len) {
            if (ngx_ssl_trusted_certificate(cf, ssl, &p->ssl_ca_file, 2)
                != NGX_OK)
            {
                return NGX_ERROR;
            }

        } else if (SSL_CTX_set_default_verify_paths(ssl->ctx) != 1) {
            ngx_ssl_error(NGX_LOG_EMERG, cf->log, 0,
                          "SSL_CTX_set_default_verify_paths() failed");
            return NGX_ERROR;
        }

        SSL_CTX_set_verify(ssl->ctx, SSL_VERIFY_PEER, NULL);
    }

    /*
     * 不使用 nginx 的 client session cache：它会在 SSL_CTX 上装一个全局
     * new-session 回调，回调要求 c->ssl 是 ngx_ssl_connection_t；自动发现
     * 用原始 OpenSSL 连接共享同一个 SSL_CTX 会触发该回调并崩溃。
     */
    p->upstream_conf.ssl_session_reuse = 0;

    p->ssl_ctx = ssl;
    p->upstream_conf.ssl = ssl;
    p->upstream_conf.ssl_verify = p->ssl_verify;
    p->upstream_conf.ssl_server_name = 1;

    //ssl_server_name可能是运行时变量
    if (p->ssl_server_name.len) {
        cv = ngx_pcalloc(cf->pool, sizeof(ngx_http_complex_value_t));
        if (cv == NULL) {
            return NGX_ERROR;
        }

        ngx_memzero(&ccv, sizeof(ngx_http_compile_complex_value_t));
        ccv.cf = cf;
        ccv.value = &p->ssl_server_name;
        ccv.complex_value = cv;

        if (ngx_http_compile_complex_value(&ccv) != NGX_OK) {
            return NGX_ERROR;
        }

        p->upstream_conf.ssl_name = cv;
    }

    return NGX_OK;
}

#endif


/* 自动发现共享区的魔数和布局版本。 */
#define NGX_AI_MODELS_MAGIC    0x41494D44  /* "AIMD" */
#define NGX_AI_MODELS_VERSION  1


/*
 * 自动发现共享区签名：provider 名 + 发现的路径/表达式。
 * 配置变化时丢弃旧快照，避免把旧模型当成新配置的结果。
 */
static uint64_t
ngx_ai_models_signature(ngx_ai_aggregator_main_conf_t *amcf)
{
    uint64_t            sig = 1469598103934665603ULL;
    ngx_ai_provider_t **pp;
    ngx_uint_t           i;
    size_t               j;
    u_char              *d;

    sig ^= (uint64_t) amcf->providers->nelts;
    sig *= 1099511628211ULL;

    pp = amcf->providers->elts;

    for (i = 0; i < amcf->providers->nelts; i++) {
        d = pp[i]->name.data;

        for (j = 0; j < pp[i]->name.len; j++) {
            sig ^= (uint64_t) d[j];
            sig *= 1099511628211ULL;
        }

        sig ^= (uint64_t) pp[i]->discovery;
        sig *= 1099511628211ULL;

        d = pp[i]->models_path.data;

        for (j = 0; j < pp[i]->models_path.len; j++) {
            sig ^= (uint64_t) d[j];
            sig *= 1099511628211ULL;
        }

        d = pp[i]->models_json_path.data;

        for (j = 0; j < pp[i]->models_json_path.len; j++) {
            sig ^= (uint64_t) d[j];
            sig *= 1099511628211ULL;
        }

        sig ^= 0xff;
        sig *= 1099511628211ULL;
    }

    return sig;
}


/*
 * 初始化自动发现共享区。
 *
 * 布局：header + nproviders 个固定大小 slot；每个 slot 前部是元数据，
 * 后部是名字池。签名不变则保留旧快照，否则清零。
 */
static ngx_int_t
ngx_ai_models_zone_init(ngx_shm_zone_t *shm_zone, void *data)
{
    ngx_ai_aggregator_main_conf_t *amcf;
    ngx_ai_models_hdr_t           *hdr;
    ngx_ai_models_slot_t          *slot;
    ngx_ai_provider_t            **pp;
    u_char                        *base;
    size_t                         avail, slot_size, pool_hdr;
    ngx_uint_t                     i, n;
    uint64_t                       sig;

    amcf = shm_zone->data;

    /*
     * 共享区头部是 nginx 的 ngx_slab_pool_t（含互斥量）。
     * worker 退出时 master 会对每个 zone 的 sp->mutex 做 force_unlock，
     * 这里必须保留它，不能清零。
     */
    pool_hdr = ngx_align(sizeof(ngx_slab_pool_t), 16);
    hdr = (ngx_ai_models_hdr_t *) ((u_char *) shm_zone->shm.addr + pool_hdr);
    n = amcf->providers->nelts;

    if (n == 0) {
        amcf->models_state = hdr;
        return NGX_OK;
    }

    if (shm_zone->shm.size <= pool_hdr + sizeof(ngx_ai_models_hdr_t)) {
        ngx_log_error(NGX_LOG_EMERG, shm_zone->shm.log, 0,
                      "ai_aggregator: models shared zone is too small");
        return NGX_ERROR;
    }

    avail = shm_zone->shm.size - pool_hdr - sizeof(ngx_ai_models_hdr_t);
    slot_size = (avail / n) & ~(size_t) 15;

    if (slot_size < sizeof(ngx_ai_models_slot_t) + 64) {
        ngx_log_error(NGX_LOG_EMERG, shm_zone->shm.log, 0,
                      "ai_aggregator: models shared zone slot is too small");
        return NGX_ERROR;
    }

    sig = ngx_ai_models_signature(amcf);

    if (hdr->magic != NGX_AI_MODELS_MAGIC
        || hdr->version != NGX_AI_MODELS_VERSION
        || hdr->signature != sig)
    {
        ngx_memzero(hdr, shm_zone->shm.size - pool_hdr);
        hdr->magic = NGX_AI_MODELS_MAGIC;
        hdr->version = NGX_AI_MODELS_VERSION;
        hdr->signature = sig;
    }

    hdr->nproviders = (uint32_t) n;
    hdr->slot_size = (uint32_t) slot_size;
    amcf->models_state = hdr;

    base = (u_char *) hdr + sizeof(ngx_ai_models_hdr_t);
    pp = amcf->providers->elts;

    for (i = 0; i < n; i++) {
        slot = (ngx_ai_models_slot_t *) (base + i * slot_size);
        pp[i]->models_slot = slot;
        pp[i]->models_capacity = (ngx_uint_t) (slot_size
                                               - sizeof(ngx_ai_models_slot_t));
    }

    return NGX_OK;
}


/* 共享摘除 zone 的魔数和布局版本。 */
#define NGX_AI_EJECT_MAGIC     0x41494745  /* "AIGE" */
#define NGX_AI_EJECT_VERSION   1


/*
 * 计算 provider 名/顺序签名。
 * reload 时签名不变才复用共享区的失败计数/摘除状态。
 */
static uint64_t
ngx_ai_eject_signature(ngx_ai_aggregator_main_conf_t *amcf)
{
    uint64_t            sig = 1469598103934665603ULL; /* FNV-1a offset */
    ngx_ai_provider_t **pp;  /* providers 数组首元素 */
    ngx_uint_t           i;  /* provider 下标 */
    size_t               j;  /* 名字字节下标 */
    u_char              *d;  /* 当前 provider 名 */

    sig ^= (uint64_t) amcf->providers->nelts;
    sig *= 1099511628211ULL;

    pp = amcf->providers->elts;

    for (i = 0; i < amcf->providers->nelts; i++) {
        d = pp[i]->name.data;

        for (j = 0; j < pp[i]->name.len; j++) {
            sig ^= (uint64_t) d[j];
            sig *= 1099511628211ULL;
        }

        sig ^= 0xff;
        sig *= 1099511628211ULL;
    }

    return sig;
}


/*
 * 初始化共享摘除 zone。
 *
 * 首次分配或 provider 名/顺序签名变化时清零；签名相同则保留失败计数，
 * 这样 reload 不会把已有的摘除状态丢掉。
 * 初始化后把每个 provider 的 eject 指针指向自己的 slot。
 */
static ngx_int_t
ngx_ai_eject_zone_init(ngx_shm_zone_t *shm_zone, void *data)
{
    ngx_ai_aggregator_main_conf_t *amcf;  /* 新 cycle 的 main conf */
    ngx_ai_eject_sh_t             *sh;    /* 共享区首地址 */
    ngx_ai_provider_t            **pp;    /* providers 数组首元素 */
    ngx_uint_t                     i;     /* provider 下标 */
    uint64_t                       sig;   /* provider 签名 */
    size_t                         pool_hdr; /* 保留的 slab pool 头部 */

    amcf = shm_zone->data;

    /* 同 models zone：保留 ngx_slab_pool_t 头部（含互斥量） */
    pool_hdr = ngx_align(sizeof(ngx_slab_pool_t), 16);
    sh = (ngx_ai_eject_sh_t *) ((u_char *) shm_zone->shm.addr + pool_hdr);

    if (shm_zone->shm.size < pool_hdr + sizeof(ngx_ai_eject_sh_t)) {
        ngx_log_error(NGX_LOG_EMERG, shm_zone->shm.log, 0,
                      "ai_aggregator: eject shared zone is too small");
        return NGX_ERROR;
    }

    sig = ngx_ai_eject_signature(amcf);

    if (sh->magic != NGX_AI_EJECT_MAGIC
        || sh->version != NGX_AI_EJECT_VERSION
        || sh->signature != sig)
    {
        ngx_memzero(sh, shm_zone->shm.size - pool_hdr);
        sh->magic = NGX_AI_EJECT_MAGIC;
        sh->version = NGX_AI_EJECT_VERSION;
        sh->signature = sig;
    }

    sh->nproviders = (uint32_t) amcf->providers->nelts;
    amcf->eject_state = sh;

    pp = amcf->providers->elts;

    for (i = 0; i < amcf->providers->nelts; i++) {
        pp[i]->eject = &sh->slots[pp[i]->index];
    }

    return NGX_OK;
}


/*
 * worker 启动回调。
 * cycle 为当前 nginx cycle。
 *
 * 骨架只打一条 NOTICE；自动发现实现后在这里：
 *   - 分配每 worker 的 WRR/摘除状态；
 *   - 为每个启用发现的 provider 注册 timer。
 */
static ngx_int_t
ngx_ai_aggregator_init_process(ngx_cycle_t *cycle)
{
    ngx_ai_metrics_init(cycle);

    if (ngx_ai_discovery_init(cycle) != NGX_OK) {
        return NGX_ERROR;
    }

    return NGX_OK;
}


/*
 * worker 退出回调。
 * 取消发现 timer、关闭在途连接；请求路径的连接由 core upstream 清理。
 */
static void
ngx_ai_aggregator_exit_process(ngx_cycle_t *cycle)
{
    ngx_ai_discovery_exit(cycle);
}
