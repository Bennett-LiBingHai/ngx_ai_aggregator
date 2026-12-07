/*
 * ai_upstream { ... } 配置块解析。
 *
 * 该块只在 http 级使用；内部指令通过自定义上下文位 NGX_AI_UPS_CONF
 * 与其它上下文隔离，conf 通过 NGX_HTTP_SRV_CONF_OFFSET 解析到
 * ngx_ai_provider_t。
 */


#include "ngx_ai_aggregator.h"


/*
 * 通用字符串数组指令处理函数。
 *
 * cf 为配置上下文，cmd 为当前指令，conf 为 ngx_ai_provider_t *。
 * 适用于 models / models_exclude 这类 1MORE 指令：把 cf->args 中
 * 从下标 1 开始的每个参数追加到 cmd->offset 指向的 ngx_array_t *。
 *
 * 返回 NGX_CONF_OK 或 NGX_CONF_ERROR。
 */
char *
ngx_ai_str_array(ngx_conf_t *cf, ngx_command_t *cmd, void *conf)
{
    ngx_array_t **field;   /* 目标数组字段的地址 */
    ngx_str_t    *value;   /* 当前指令的全部参数 */
    ngx_str_t    *item;    /* 新追加到数组里的元素 */
    ngx_uint_t    i;       /* 参数下标；0 是指令名，从 1 开始 */

    /* conf 是 ngx_ai_provider_t *；cmd->offset 给出数组字段的偏移 */
    field = (ngx_array_t **) ((u_char *) conf + cmd->offset);

    if (*field == NULL) {
        /* 首次出现该指令时按需创建数组 */
        *field = ngx_array_create(cf->pool, 4, sizeof(ngx_str_t));
        if (*field == NULL) {
            return NGX_CONF_ERROR;
        }
    }

    value = cf->args->elts;

    for (i = 1; i < cf->args->nelts; i++) {
        item = ngx_array_push(*field);
        if (item == NULL) {
            return NGX_CONF_ERROR;
        }

        *item = value[i];
    }

    return NGX_CONF_OK;
}


/*
 * 解析 ai_upstream <name> { ... } 块。
 *
 * cf 为配置上下文，cmd 为当前指令，conf 为 main conf。
 * 流程：
 *   1. 创建一个临时 ngx_ai_provider_t；
 *   2. 构造只属于本块的 http conf ctx，把 provider 挂到 srv_conf/loc_conf；
 *   3. 设置自定义 cmd_type，递归解析块内指令；
 *   4. 恢复 cf，做字段校验和默认值处理；
 *   5. 把 provider 追加到 main conf 的 providers 数组。
 *
 * 返回 NGX_CONF_OK 或错误字符串/NGX_CONF_ERROR。
 */
char *
ngx_ai_upstream_block(ngx_conf_t *cf, ngx_command_t *cmd, void *conf)
{
    ngx_ai_aggregator_main_conf_t *amcf = conf;  /* http 级主配置 */

    ngx_ai_provider_t    *p;        /* 正在解析的 provider */
    ngx_ai_provider_t   **pp;       /* providers 数组的新槽位 */
    ngx_http_conf_ctx_t  *ctx;      /* 本块内部的 conf ctx */
    ngx_http_conf_ctx_t  *http_ctx; /* 外层 http 级 conf ctx */
    ngx_conf_t            pcf;      /* 保存/恢复 cf 的临时副本 */
    ngx_str_t            *value;    /* 指令参数数组 */
    char                 *rv;       /* ngx_conf_parse 返回值 */

    value = cf->args->elts;

    p = ngx_pcalloc(cf->pool, sizeof(ngx_ai_provider_t));
    if (p == NULL) {
        return NGX_CONF_ERROR;
    }

    /* value[0] 是 "ai_upstream"，value[1] 是块名 */
    p->name = value[1];

    /* 需要继承 http 级默认值的字段先标记为未设置 */
    p->format            = NGX_CONF_UNSET_UINT;  /* 必填 */
    p->weight            = NGX_CONF_UNSET;       /* 默认 100 */
    p->discovery         = NGX_CONF_UNSET;       /* 继承全局 */
    p->auto_expose       = NGX_CONF_UNSET;       /* 继承全局 */
    p->ssl_verify        = NGX_CONF_UNSET;       /* 默认 on */
    p->refresh_interval  = NGX_CONF_UNSET_MSEC;  /* 继承全局 */
    p->fetch_timeout     = NGX_CONF_UNSET_MSEC;  /* 继承全局 */
    p->fetch_retries     = NGX_CONF_UNSET;       /* 继承全局 */
    p->stale_ttl         = NGX_CONF_UNSET_MSEC;  /* 继承全局 */
    p->connect_timeout   = NGX_CONF_UNSET_MSEC;  /* 继承全局 */
    p->send_timeout      = NGX_CONF_UNSET_MSEC;  /* 继承全局 */
    p->read_timeout      = NGX_CONF_UNSET_MSEC;  /* 继承全局 */

    http_ctx = cf->ctx;

    /*
     * 为块内指令准备一个 conf ctx。
     *
     * 块内指令用 NGX_HTTP_SRV_CONF_OFFSET 解析 conf，最终会取
     * ctx->srv_conf[module.ctx_index]；因此这里只需要分配 srv_conf/
     * loc_conf 数组并挂上当前 provider。
     */
    ctx = ngx_pcalloc(cf->pool, sizeof(ngx_http_conf_ctx_t));
    if (ctx == NULL) {
        return NGX_CONF_ERROR;
    }

    ctx->main_conf = http_ctx->main_conf;//main级指令,只有main_conf有分配内存

    ctx->srv_conf = ngx_pcalloc(cf->pool,
                                sizeof(void *) * ngx_http_max_module);
    if (ctx->srv_conf == NULL) {
        return NGX_CONF_ERROR;
    }

    ctx->loc_conf = ngx_pcalloc(cf->pool,
                                sizeof(void *) * ngx_http_max_module);
    if (ctx->loc_conf == NULL) {
        return NGX_CONF_ERROR;
    }

    ctx->srv_conf[ngx_ai_aggregator_module.ctx_index] = p;
    ctx->loc_conf[ngx_ai_aggregator_module.ctx_index] = p;

    /* 保存外层 cf，切换到块内上下文再递归解析 */
    pcf = *cf;
    cf->ctx = ctx;
    cf->cmd_type = NGX_AI_UPS_CONF;

    rv = ngx_conf_parse(cf, NULL);

    *cf = pcf;

    if (rv != NGX_CONF_OK) {
        return rv;
    }

    /* ---- 块内字段校验与默认值 ---- */

    if (p->addr.len == 0) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_upstream \"%V\": addr is required", &p->name);
        return NGX_CONF_ERROR;
    }

    if (p->format == NGX_CONF_UNSET_UINT) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_upstream \"%V\": format is required", &p->name);
        return NGX_CONF_ERROR;
    }

    if (p->key.len && p->key_ref.len) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_upstream \"%V\": key and key_ref are "
                           "mutually exclusive", &p->name);
        return NGX_CONF_ERROR;
    }

    if (p->weight == NGX_CONF_UNSET) {
        p->weight = 100;
    }

    if (p->weight < 1 || p->weight > 10000) {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_upstream \"%V\": weight must be in 1..10000",
                           &p->name);
        return NGX_CONF_ERROR;
    }

    if (p->base_path.len == 0) {
        ngx_str_set(&p->base_path, "/v1/");
    }

    if (p->base_path.data[0] != '/'
        || p->base_path.data[p->base_path.len - 1] != '/')
    {
        ngx_conf_log_error(NGX_LOG_EMERG, cf, 0,
                           "ai_upstream \"%V\": base_path must start and end "
                           "with \"/\"", &p->name);
        return NGX_CONF_ERROR;
    }

    if (p->ssl_verify == NGX_CONF_UNSET) {
        p->ssl_verify = 1;
    }

    if (p->key_header.len == 0) {
        ngx_str_set(&p->key_header, "Authorization");
    }

    if (p->key_scheme.len == 0) {
        ngx_str_set(&p->key_scheme, "Bearer");
    }

    /* 解析成功后把 provider 挂到 main conf 的数组里 */
    pp = ngx_array_push(amcf->providers);
    if (pp == NULL) {
        return NGX_CONF_ERROR;
    }

    *pp = p;

    return NGX_CONF_OK;
}
