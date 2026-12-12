/*
 * core upstream 集成（M0）。
 *
 * 当前目标：把一个 OpenAI 兼容请求非流式地转发到选中的 provider，
 * 原样返回上游响应。不解析 body、不做 model 改写、不支持 SSE；
 * 这些在 M2/M4 继续。
 *
 * 复用的 core upstream 能力：
 *   - 连接/DNS/超时/cleanup
 *   - 响应头解析后的客户端头复制
 *   - 响应体缓冲（event_pipe）
 */


#include "ngx_ai_aggregator.h"


/* 构造发往上游的 HTTP/1.1 请求（请求行 + 头 + body chain）。 */
static ngx_int_t ngx_ai_upstream_create_request(ngx_http_request_t *r);

/* 解析上游状态行，完成后切换到头部解析。 */
static ngx_int_t ngx_ai_upstream_process_status_line(ngx_http_request_t *r);

/* 解析上游响应头，填充 u->headers_in，交给 core 复制给客户端。 */
static ngx_int_t ngx_ai_upstream_process_header(ngx_http_request_t *r);

/* 设置响应体长度/分块模式，供 event_pipe 使用。 */
static ngx_int_t ngx_ai_upstream_input_filter_init(void *data);

/* event_pipe 的输入过滤器：把上游数据复制到输出链。 */
static ngx_int_t ngx_ai_upstream_copy_filter(ngx_event_pipe_t *p,
    ngx_buf_t *buf);

/* event_pipe 的 chunked 解码过滤器（非流式 chunked 响应用）。 */
static ngx_int_t ngx_ai_upstream_chunked_filter(ngx_event_pipe_t *p,
    ngx_buf_t *buf);

/* 非缓冲路径：Content-Length / connection-close 的透传过滤器。 */
static ngx_int_t ngx_ai_upstream_non_buffered_copy_filter(void *data,
    ssize_t bytes);

/* 非缓冲路径：chunked 解码过滤器，用于 SSE。 */
static ngx_int_t ngx_ai_upstream_non_buffered_chunked_filter(void *data,
    ssize_t bytes);

/* 重试/重init 时重置状态行解析状态。 */
static ngx_int_t ngx_ai_upstream_reinit_request(ngx_http_request_t *r);

/* core upstream 结束回调；当前只打 debug 日志。 */
static void ngx_ai_upstream_finalize_request(ngx_http_request_t *r,
    ngx_int_t rc);

/* 判断客户端头是否应跳过（逐跳头/Host/凭据等）。 */
static ngx_int_t ngx_ai_header_skip(ngx_table_elt_t *h);

/* 计算缓冲后的请求体长度（内存 buf + temp file buf）。 */
static off_t ngx_ai_body_length(ngx_http_request_t *r);

/* 在响应字节流上增量抓取 usage 对象并解析。 */
static void ngx_ai_usage_append(ngx_pool_t *pool,
    ngx_ai_aggregator_ctx_t *ctx, u_char *data, size_t len);


/* 不转发给上游的客户端头；以 ngx_null_string 结尾。 */
static ngx_str_t  ngx_ai_skip_headers[] = {
    ngx_string("Host"),
    ngx_string("Content-Length"),
    ngx_string("Transfer-Encoding"),
    ngx_string("Connection"),
    ngx_string("Keep-Alive"),
    ngx_string("Proxy-Connection"),
    ngx_string("TE"),
    ngx_string("Trailer"),
    ngx_string("Upgrade"),
    ngx_string("Expect"),
    ngx_string("Accept-Encoding"),
    ngx_string("Authorization"),
    ngx_string("Proxy-Authorization"),
    ngx_string("api-key"),
    ngx_string("x-api-key"),
    ngx_string("x-goog-api-key"),
    ngx_null_string
};


/*
 * provider 是否可用：不在摘除期。
 * eject 指向共享 zone 的 slot；until 是原子读，不加锁。
 */
ngx_int_t
ngx_ai_provider_available(ngx_ai_provider_t *p)
{
    ngx_msec_t  until;  /* 当前摘除截止时间 */

    if (p->eject == NULL) {
        /* zone 尚未初始化（正常请求路径不会遇到） */
        return 1;
    }

    until = (ngx_msec_t) p->eject->until;

    return until == 0 || until <= ngx_current_msec;
}


/*
 * 记录一次成功：清空共享槽里的失败计数和摘除状态。
 */
void
ngx_ai_provider_success(ngx_ai_provider_t *p)
{
    ngx_ai_eject_t  *e;  /* 共享摘除槽 */

    e = p->eject;

    if (e == NULL) {
        return;
    }

    e->fails = 0;
    e->until = 0;
}


/*
 * 记录一次失败。
 *
 * 连续失败达到 ai_upstream_max_fails 后，摘除 ai_upstream_fail_timeout；
 * 摘除期结束后的第一次试探如果再次失败，立即重新摘除。
 *
 * fails 用原子加；until 是普通原子读写。多个 worker 并发时计数可能
 * 有轻微竞争，但对摘除决策是安全的。
 */
void
ngx_ai_provider_failure(ngx_ai_provider_t *p)
{
    ngx_ai_eject_t  *e;      /* 共享摘除槽 */
    ngx_msec_t       now;    /* 当前时间 */
    ngx_msec_t       until;  /* 当前摘除截止时间 */
    ngx_uint_t       fails;  /* 本次失败后的连续失败次数 */

    e = p->eject;

    if (e == NULL) {
        return;
    }

    now = ngx_current_msec;
    until = (ngx_msec_t) e->until;

    if (until != 0 && until <= now) {
        /* 摘除期后的试探失败，立即重新摘除 */
        e->fails = 0;
        e->until = now + p->fail_timeout;
        return;
    }

    fails = (ngx_uint_t) ngx_atomic_fetch_add(&e->fails, 1) + 1;

    if (fails >= p->max_fails) {
        e->until = now + p->fail_timeout;
        e->fails = 0;
    }
}


/*
 * 为当前请求建立 core upstream 并启动转发。
 *
 * 调用前 r->request_body 已经由 ngx_http_read_client_request_body 读好；
 * 这里只负责配置 u、设置回调，最后调用 ngx_http_upstream_init() 把
 * 生命周期交给 core。
 */
ngx_int_t
ngx_ai_upstream_start(ngx_http_request_t *r, ngx_ai_provider_t *p)
{
    ngx_ai_aggregator_ctx_t       *ctx;       /* 请求上下文 */
    ngx_http_upstream_t           *u;         /* core upstream 对象 */
    ngx_http_upstream_resolved_t  *resolved;  /* 裸地址的解析结果 */

    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);
    if (ctx == NULL) {
        return NGX_ERROR;
    }

    if (ngx_http_upstream_create(r) != NGX_OK) {
        return NGX_ERROR;
    }

    u = r->upstream;  /* ngx_http_upstream_create 已挂到 r->upstream */

    u->conf = &p->upstream_conf;

#if (NGX_HTTP_SSL)
    if (p->is_ssl) {
        u->ssl = 1;
        u->conf->ssl = p->ssl_ctx;
    }
#endif

    u->create_request    = ngx_ai_upstream_create_request;
    u->reinit_request    = ngx_ai_upstream_reinit_request;
    u->process_header    = ngx_ai_upstream_process_status_line;
    u->finalize_request  = ngx_ai_upstream_finalize_request;

    u->input_filter_init = ngx_ai_upstream_input_filter_init;
    u->input_filter_ctx  = r;

    /*
     * 预先设一个非缓冲 filter，避免 core 在 buffering=0 时把
     * ngx_http_upstream_send_response时,input_filter_init之前,
     * 如果input_filter为空并且buffering=0会被替换为默认实现
     */
    u->input_filter = ngx_ai_upstream_non_buffered_copy_filter;

    /* 用于日志/tag 区分，也供 event_pipe 复制 buf 时打标 */
    u->output.tag = (ngx_buf_tag_t) &ngx_ai_aggregator_module;

    /* 流式请求关缓冲；非流式保持原来的 M0 行为 */
    u->buffering = ctx->streaming ? 0 : 1;

    if (ctx->streaming) {
        /* 禁止 gzip filter 攒 SSE 包 */
        r->gzip_tested = 1;
        r->gzip_ok = 0;
    }

    /* event_pipe 的输入过滤器：把上游 buf 复制到输出链 */
    u->pipe = ngx_pcalloc(r->pool, sizeof(ngx_event_pipe_t));
    if (u->pipe == NULL) {
        return NGX_ERROR;
    }

    u->pipe->input_filter = ngx_ai_upstream_copy_filter;
    u->pipe->input_ctx = r;

    if (p->is_upstream) {
        /* upstream://：复用原生连接池的 peer（keepalive/backup 等） */
        u->conf->upstream = p->uscf;
        u->resolved = NULL;

    } else {
        /* 裸 http 地址：走 core 的 resolved 路径 */
        u->conf->upstream = NULL;

        resolved = ngx_pcalloc(r->pool,
                               sizeof(ngx_http_upstream_resolved_t));
        if (resolved == NULL) {
            return NGX_ERROR;
        }

        resolved->host = p->url.host;
        resolved->port = p->url.port;
        resolved->no_port = p->url.no_port;

        /* 字面 IP 在配置期就已经解析出 sockaddr */
        if (p->url.naddrs > 0) {
            resolved->sockaddr = p->url.addrs[0].sockaddr;
            resolved->socklen = p->url.addrs[0].socklen;
            resolved->naddrs = 1;
        }

        u->resolved = resolved;
    }

    /* 交给 core upstream；之后由它的回调驱动 */
    ngx_http_upstream_init(r);

    return NGX_OK;
}


/*
 * 判断客户端头是否应跳过。
 * 返回非 0 表示不转发。
 */
static ngx_int_t
ngx_ai_header_skip(ngx_table_elt_t *h)
{
    ngx_str_t  *s;  /* 跳过列表中的当前项 */

    if (h->hash == 0) {
        return 1;
    }

    for (s = ngx_ai_skip_headers; s->len; s++) {
        if (h->key.len == s->len
            && ngx_strncasecmp(h->key.data, s->data, s->len) == 0)
        {
            return 1;
        }
    }

    return 0;
}


/*
 * 计算缓冲后的请求体长度。
 * 内存 buf 用 last-pos，落盘 buf 用 file_last-file_pos。
 */
static off_t
ngx_ai_body_length(ngx_http_request_t *r)
{
    off_t         len = 0;  /* 累计长度 */
    ngx_chain_t  *cl;       /* 请求体链 */

    if (r->request_body == NULL) {
        return 0;
    }

    for (cl = r->request_body->bufs; cl; cl = cl->next) {
        if (cl->buf->in_file) {
            len += cl->buf->file_last - cl->buf->file_pos;

        } else {
            len += cl->buf->last - cl->buf->pos;
        }
    }

    return len;
}


/*
 * 构造发往上游的 HTTP/1.1 请求。
 *
 * 请求行：<method> <base_path><suffix>[?args] HTTP/1.1
 * 头：Host、Content-Length、注入的凭据、客户端其余非逐跳头。
 * body：直接复制 r->request_body->bufs 的 chain。
 * 要发送的请求放入ngx_http_request_t.ngx_http_upstream_t.request_bufs
 */
static ngx_int_t
ngx_ai_upstream_create_request(ngx_http_request_t *r)
{
    ngx_http_upstream_t          *u;     /* core upstream 对象 */
    ngx_ai_aggregator_ctx_t      *ctx;   /* 请求上下文 */
    ngx_ai_aggregator_loc_conf_t *alcf;  /* location 配置 */
    ngx_ai_provider_t            *p;     /* 选中的 provider */

    ngx_str_t          method;    /* HTTP 方法 */
    ngx_str_t          suffix;    /* prefix 之后的路径 */
    ngx_buf_t         *b;         /* 请求头和请求行的 buffer */
    ngx_chain_t       *cl;        /* 当前 chain 节点 */
    ngx_chain_t       *body;      /* 原始请求体链 */
    ngx_chain_t       *last;      /* 追加 body 时的尾节点 */
    ngx_list_part_t   *part;      /* 客户端头列表的分片 */
    ngx_table_elt_t   *header;    /* 当前客户端头 */

    size_t             len;       /* 请求头总长度 */
    size_t             path_len;  /* base_path + suffix 的长度 */
    size_t             uri_len;   /* path + args 的长度 */
    off_t              body_len;  /* 请求体长度 */
    ngx_uint_t         has_body;  /* 是否需要发送 Content-Length */
    ngx_uint_t         i;         /* 头列表遍历下标 */

    u = r->upstream;
    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);
    alcf = ngx_http_get_module_loc_conf(r, ngx_ai_aggregator_module);

    if (ctx == NULL || ctx->provider == NULL) {
        return NGX_ERROR;
    }

    p = ctx->provider;

    method = r->method_name;

    if (r->uri.len < alcf->prefix.len) {
        return NGX_ERROR;
    }

    /* prefix 是 $uri 的绝对前缀；suffix 不带前导 / */
    suffix.data = r->uri.data + alcf->prefix.len;
    suffix.len = r->uri.len - alcf->prefix.len;

    path_len = p->base_path.len + suffix.len;
    uri_len = path_len + (r->args.len ? 1 + r->args.len : 0);

    body_len = ngx_ai_body_length(r);

    has_body = (body_len > 0
                || r->method == NGX_HTTP_POST
                || r->method == NGX_HTTP_PUT
                || r->method == NGX_HTTP_PATCH);

    /* ---- 计算请求头长度 ---- */

    len = method.len + 1 + uri_len + sizeof(" HTTP/1.1\r\n") - 1;

    len += sizeof("Host: ") - 1 + p->host_header.len
           + sizeof("\r\n") - 1;

    if (has_body) {
        len += sizeof("Content-Length: ") - 1 + NGX_OFF_T_LEN
               + sizeof("\r\n") - 1;
    }

    if (p->key.len) {
        len += p->key_header.len + sizeof(": ") - 1
               + p->key_scheme.len + (p->key_scheme.len ? 1 : 0)
               + p->key.len + sizeof("\r\n") - 1;
    }

    part = &r->headers_in.headers.part;
    header = part->elts;

    for (i = 0; /* void */; i++) {
        if (i >= part->nelts) {
            if (part->next == NULL) {
                break;
            }

            part = part->next;
            header = part->elts;
            i = 0;
        }

        if (ngx_ai_header_skip(&header[i])) {
            continue;
        }

        len += header[i].key.len + sizeof(": ") - 1
               + header[i].value.len + sizeof("\r\n") - 1;
    }

    len += sizeof("\r\n") - 1;

    /* ---- 填充请求头 ---- */

    b = ngx_create_temp_buf(r->pool, len);
    if (b == NULL) {
        return NGX_ERROR;
    }

    cl = ngx_alloc_chain_link(r->pool);
    if (cl == NULL) {
        return NGX_ERROR;
    }

    cl->buf = b;

    /* 请求行 */
    b->last = ngx_cpymem(b->last, method.data, method.len);
    *b->last++ = ' ';

    u->uri.data = b->last;  /* 记录 path，便于日志 */
    u->uri.len = path_len;

    b->last = ngx_cpymem(b->last, p->base_path.data, p->base_path.len);
    b->last = ngx_cpymem(b->last, suffix.data, suffix.len);

    if (r->args.len) {
        *b->last++ = '?';
        b->last = ngx_cpymem(b->last, r->args.data, r->args.len);
    }

    b->last = ngx_cpymem(b->last, " HTTP/1.1\r\n",
                         sizeof(" HTTP/1.1\r\n") - 1);

    /* Host */
    b->last = ngx_cpymem(b->last, "Host: ", sizeof("Host: ") - 1);
    b->last = ngx_cpymem(b->last, p->host_header.data,
                         p->host_header.len);
    *b->last++ = '\r'; *b->last++ = '\n';

    /* Content-Length */
    if (has_body) {
        b->last = ngx_sprintf(b->last, "Content-Length: %O\r\n", body_len);
    }

    /*
     * 注入上游凭据。
     * M0 只支持内联 key；key_ref 的解析在凭据里程碑补。
     */
    if (p->key.len) {
        b->last = ngx_cpymem(b->last, p->key_header.data,
                             p->key_header.len);
        *b->last++ = ':'; *b->last++ = ' ';

        if (p->key_scheme.len) {
            b->last = ngx_cpymem(b->last, p->key_scheme.data,
                                 p->key_scheme.len);
            *b->last++ = ' ';
        }

        b->last = ngx_cpymem(b->last, p->key.data, p->key.len);
        *b->last++ = '\r'; *b->last++ = '\n';
    }

    /* 透传客户端其余头 */
    part = &r->headers_in.headers.part;
    header = part->elts;

    for (i = 0; /* void */; i++) {
        if (i >= part->nelts) {
            if (part->next == NULL) {
                break;
            }

            part = part->next;
            header = part->elts;
            i = 0;
        }

        if (ngx_ai_header_skip(&header[i])) {
            continue;
        }

        b->last = ngx_cpymem(b->last, header[i].key.data,
                             header[i].key.len);
        *b->last++ = ':'; *b->last++ = ' ';
        b->last = ngx_cpymem(b->last, header[i].value.data,
                             header[i].value.len);
        *b->last++ = '\r'; *b->last++ = '\n';
    }

    /* 头结束 */
    *b->last++ = '\r'; *b->last++ = '\n';

    /*
     * 追加请求体。
     * core upstream 在调用 create_request 前把 u->request_bufs 设成了
     * r->request_body->bufs；这里保存原链并替换成"头 + body"的新链。
     * 如果要修改数据，应该分配一块新的内存，写入修改后的数据，并让新的 ngx_buf_t 通过 shadow 字段指向原始 ngx_buf_t
     */
    body = u->request_bufs;
    u->request_bufs = cl;
    last = cl;

    while (body) {
        ngx_buf_t  *bb;  /* body buf 的浅拷贝 */

        bb = ngx_alloc_buf(r->pool);
        if (bb == NULL) {
            return NGX_ERROR;
        }

        ngx_memcpy(bb, body->buf, sizeof(ngx_buf_t));

        last->next = ngx_alloc_chain_link(r->pool);
        if (last->next == NULL) {
            return NGX_ERROR;
        }

        last = last->next;
        last->buf = bb;

        body = body->next;
    }

    last->next = NULL;
    last->buf->flush = 1;

    return NGX_OK;
}


/*
 * 解析上游状态行。
 * 成功后把 u->process_header 换成头部解析函数。
 */
static ngx_int_t
ngx_ai_upstream_process_status_line(ngx_http_request_t *r)
{
    ngx_int_t                   rc;    /* 解析结果 */
    size_t                      len;   /* status_line 长度 */
    ngx_http_upstream_t        *u;     /* core upstream 对象 */
    ngx_ai_aggregator_ctx_t    *ctx;   /* 请求上下文 */

    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);
    if (ctx == NULL) {
        return NGX_ERROR;
    }

    u = r->upstream;

    rc = ngx_http_parse_status_line(r, &u->buffer, &ctx->status);

    if (rc == NGX_AGAIN) {
        return rc;
    }

    if (rc == NGX_ERROR) {
        ngx_log_error(NGX_LOG_ERR, r->connection->log, 0,
                      "ai_aggregator: upstream sent no valid HTTP status line");
        return NGX_HTTP_UPSTREAM_INVALID_HEADER;
    }

    if (u->state && u->state->status == 0) {
        u->state->status = ctx->status.code;
    }

    u->headers_in.status_n = ctx->status.code;

    len = ctx->status.end - ctx->status.start;
    u->headers_in.status_line.len = len;
    u->headers_in.status_line.data = ngx_pnalloc(r->pool, len);
    if (u->headers_in.status_line.data == NULL) {
        return NGX_ERROR;
    }

    ngx_memcpy(u->headers_in.status_line.data, ctx->status.start, len);

    if (ctx->status.http_version < NGX_HTTP_VERSION_11) {
        u->headers_in.connection_close = 1;
    }

    //状态行处理完了,接下来处理头部字段
    u->process_header = ngx_ai_upstream_process_header;

    return ngx_ai_upstream_process_header(r);
}


/*
 * 解析上游响应头。
 *
 * 把每个头放进 u->headers_in.headers，并调用 core 注册的 handler 填
 * content_length_n/chunked/connection_close 等字段。core 的
 * ngx_http_upstream_process_headers() 之后会复制到 r->headers_out。
 */
static ngx_int_t
ngx_ai_upstream_process_header(ngx_http_request_t *r)
{
    ngx_int_t                       rc;     /* 解析结果 */
    ngx_table_elt_t                *h;      /* 当前头 */
    ngx_table_elt_t                *ho;     /* 补 Server/Date 时的空头 */
    ngx_http_upstream_t            *u;      /* core upstream 对象 */
    ngx_ai_aggregator_ctx_t        *ctx;    /* 请求上下文 */
    ngx_http_upstream_header_t     *hh;     /* core 的头处理表项 */
    ngx_http_upstream_main_conf_t  *umcf;   /* core upstream 主配置 */

    u = r->upstream;
    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);
    umcf = ngx_http_get_module_main_conf(r, ngx_http_upstream_module);

    for ( ;; ) {

        rc = ngx_http_parse_header_line(r, &u->buffer, 1);

        if (rc == NGX_OK) {

            if (u->headers_in.status_n == NGX_HTTP_EARLY_HINTS) {
                /* M0 不处理 103 Early Hints */
                continue;
            }

            h = ngx_list_push(&u->headers_in.headers);
            if (h == NULL) {
                return NGX_ERROR;
            }

            h->hash = r->header_hash;

            h->key.len = r->header_name_end - r->header_name_start;
            h->value.len = r->header_end - r->header_start;

            h->key.data = ngx_pnalloc(r->pool,
                               h->key.len + 1 + h->value.len + 1
                               + h->key.len);
            if (h->key.data == NULL) {
                h->hash = 0;
                return NGX_ERROR;
            }

            h->value.data = h->key.data + h->key.len + 1;
            h->lowcase_key = h->key.data + h->key.len + 1
                             + h->value.len + 1;

            ngx_memcpy(h->key.data, r->header_name_start, h->key.len);
            h->key.data[h->key.len] = '\0';
            ngx_memcpy(h->value.data, r->header_start, h->value.len);
            h->value.data[h->value.len] = '\0';

            if (h->key.len == r->lowcase_index) {
                ngx_memcpy(h->lowcase_key, r->lowcase_header, h->key.len);

            } else {
                ngx_strlow(h->lowcase_key, h->key.data, h->key.len);
            }

            /* 让 core 的 handler 填 headers_in 的已知字段 */
            hh = ngx_hash_find(&umcf->headers_in_hash, h->hash,
                               h->lowcase_key, h->key.len);

            if (hh) {
                rc = hh->handler(r, h, hh->offset);

                if (rc != NGX_OK) {
                    return rc;
                }
            }

            continue;
        }

        if (rc == NGX_HTTP_PARSE_HEADER_DONE) {

            /*
             * 上游没给 Server/Date 时补空头；core 在复制阶段会把
             * 空值过滤掉。
             */
            if (u->headers_in.server == NULL) {
                ho = ngx_list_push(&u->headers_in.headers);
                if (ho == NULL) {
                    return NGX_ERROR;
                }

                ho->hash = ngx_hash(ngx_hash(ngx_hash(ngx_hash(
                                        ngx_hash('s', 'e'), 'r'), 'v'),
                                        'e'), 'r');

                ngx_str_set(&ho->key, "Server");
                ngx_str_null(&ho->value);
                ho->lowcase_key = (u_char *) "server";
                ho->next = NULL;
            }

            if (u->headers_in.date == NULL) {
                ho = ngx_list_push(&u->headers_in.headers);
                if (ho == NULL) {
                    return NGX_ERROR;
                }

                ho->hash = ngx_hash(ngx_hash(ngx_hash('d', 'a'), 't'), 'e');

                ngx_str_set(&ho->key, "Date");
                ngx_str_null(&ho->value);
                ho->lowcase_key = (u_char *) "date";
                ho->next = NULL;
            }

            if (u->headers_in.chunked) {
                u->headers_in.content_length_n = -1;
            }

            /*
             * 非流式响应：已知 Content-Length 超限直接按 502 处理。
             * chunked / connection-close 没有长度，在缓冲过滤器里累计拦截。
             */
            if (!ctx->streaming && ctx->max_response > 0
                && u->headers_in.content_length_n > 0
                && (ngx_uint_t) u->headers_in.content_length_n
                   > ctx->max_response)
            {
                ngx_log_error(NGX_LOG_WARN, r->connection->log, 0,
                              "ai_aggregator: upstream response length %O "
                              "exceeds ai_upstream_max_response %uz",
                              u->headers_in.content_length_n,
                              ctx->max_response);
                ctx->outcome = NGX_AI_OUTCOME_LOCAL;
                return NGX_HTTP_UPSTREAM_INVALID_HEADER;
            }

            /* 无 body 的响应可以保持连接 */
            if (u->headers_in.status_n == NGX_HTTP_NO_CONTENT
                || u->headers_in.status_n == NGX_HTTP_NOT_MODIFIED
                || ctx->head
                || (!u->headers_in.chunked
                    && u->headers_in.content_length_n == 0))
            {
                u->keepalive = !u->headers_in.connection_close;
            }

            /* 告诉客户端本次由哪个 provider 服务 */
            h = ngx_list_push(&r->headers_out.headers);
            if (h == NULL) {
                return NGX_ERROR;
            }

            h->hash = 1;
            ngx_str_set(&h->key, "X-AI-Upstream");
            h->value = ctx->provider->name;
            h->lowcase_key = (u_char *) "x-ai-upstream";
            h->next = NULL;

            ctx->status_code = u->headers_in.status_n;

            return NGX_OK;
        }

        if (rc == NGX_AGAIN) {
            return NGX_AGAIN;
        }

        ngx_log_error(NGX_LOG_ERR, r->connection->log, 0,
                      "ai_aggregator: upstream sent invalid header");
        return NGX_HTTP_UPSTREAM_INVALID_HEADER;
    }
}


/*
 * 设置 event_pipe 的 body 长度。
 *
 * M0 只支持 Content-Length / 连接关闭两种非分块响应；chunked 留给
 * 流式里程碑实现。
 */
static ngx_int_t
ngx_ai_upstream_input_filter_init(void *data)
{
    ngx_http_request_t        *r = data;  /* 当前请求 */
    ngx_http_upstream_t       *u;         /* core upstream 对象 */
    ngx_ai_aggregator_ctx_t   *ctx;       /* 请求上下文 */

    u = r->upstream;
    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);

    if (ctx == NULL) {
        return NGX_ERROR;
    }

    if (u->headers_in.status_n == NGX_HTTP_NO_CONTENT
        || u->headers_in.status_n == NGX_HTTP_NOT_MODIFIED
        || ctx->head)
    {
        u->pipe->length = 0;
        u->length = 0;
        u->keepalive = !u->headers_in.connection_close;
        return NGX_OK;
    }

    if (ctx->streaming) {
        /*
         * 非缓冲路径：core 会直接调用 u->input_filter，逐块写客户端。
         * chunked 必须换成解码 filter；否则会把 chunk 框架原样发给客户端。
         */
        if (u->headers_in.chunked) {
            u->input_filter = ngx_ai_upstream_non_buffered_chunked_filter;
            u->length = 1;  /* 结束状态由 chunked 解析器维护 */

        } else {
            u->input_filter = ngx_ai_upstream_non_buffered_copy_filter;
            u->length = u->headers_in.content_length_n;
        }

        /* 非缓冲路径不使用 pipe */
        u->pipe->length = -1;

        return NGX_OK;
    }

    /* 非流式：仍走 event_pipe 缓冲 */
    if (u->headers_in.chunked) {
        /* 换成 chunked 解码 filter；5 = 最小结尾 "0\r\n\r\n" */
        u->pipe->input_filter = ngx_ai_upstream_chunked_filter;
        u->pipe->length = 5;
        u->length = 1;

        return NGX_OK;
    }

    /* Content-Length 或 connection-close（-1） */
    u->pipe->length = u->headers_in.content_length_n;
    u->length = u->headers_in.content_length_n;

    return NGX_OK;
}


/*
 * event_pipe 输入过滤器：把上游 buf 复制到 p->in 链。
 * 参考 ngx_http_proxy_copy_filter，去掉 proxy 特有的处理。
 */
static ngx_int_t
ngx_ai_upstream_copy_filter(ngx_event_pipe_t *p, ngx_buf_t *buf)
{
    ngx_buf_t                *b;   /* 输出 buf */
    ngx_chain_t              *cl;  /* 输出 chain 节点 */
    ngx_http_request_t       *r;   /* 请求，用于更新 keepalive */
    ngx_ai_aggregator_ctx_t  *ctx; /* 请求上下文，累计响应字节 */
    size_t                    len; /* 本块数据长度 */

    if (buf->pos == buf->last) {
        return NGX_OK;
    }

    if (p->upstream_done) {
        return NGX_OK;
    }

    if (p->length == 0) {
        ngx_log_error(NGX_LOG_WARN, p->log, 0,
                      "upstream sent more data than specified in "
                      "\"Content-Length\" header");

        r = p->input_ctx;
        r->upstream->keepalive = 0;
        p->upstream_done = 1;

        return NGX_OK;
    }

    /* ai_upstream_max_response：非流式响应累计上限，超过中止 */
    len = buf->last - buf->pos;

    r = p->input_ctx;

    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);

    if (ctx != NULL && ctx->max_response > 0
        && ctx->upstream_bytes + len > ctx->max_response)
    {
        ngx_log_error(NGX_LOG_WARN, p->log, 0,
                      "ai_aggregator: upstream response exceeds "
                      "ai_upstream_max_response %uz", ctx->max_response);
        ctx->outcome = NGX_AI_OUTCOME_LOCAL;
        return NGX_ERROR;
    }

    if (ctx != NULL) {
        ctx->upstream_bytes += len;
        ctx->response_bytes += len;
        ngx_ai_usage_append(r->pool, ctx, buf->pos, len);
    }

    cl = ngx_chain_get_free_buf(p->pool, &p->free);
    if (cl == NULL) {
        return NGX_ERROR;
    }

    b = cl->buf;

    ngx_memcpy(b, buf, sizeof(ngx_buf_t));
    b->shadow = buf;
    b->tag = p->tag;
    b->last_shadow = 1;
    b->recycled = 1;
    buf->shadow = b;

    if (p->in) {
        *p->last_in = cl;

    } else {
        p->in = cl;
    }

    p->last_in = &cl->next;

    if (p->length == -1) {
        return NGX_OK;
    }

    if (b->last - b->pos > p->length) {
        ngx_log_error(NGX_LOG_WARN, p->log, 0,
                      "upstream sent more data than specified in "
                      "\"Content-Length\" header");

        b->last = b->pos + p->length;
        p->upstream_done = 1;

        return NGX_OK;
    }

    p->length -= b->last - b->pos;

    if (p->length == 0) {
        r = p->input_ctx;
        r->upstream->keepalive = !r->upstream->headers_in.connection_close;
    }

    return NGX_OK;
}


/*
 * event_pipe 的 chunked 解码过滤器（非流式请求）。
 *
 * 参考 ngx_http_proxy_chunked_filter，去掉 trailers 支持。
 * 解析出的每个 chunk 挂到 p->in，由 event_pipe 做缓冲/落盘/下发。
 */
static ngx_int_t
ngx_ai_upstream_chunked_filter(ngx_event_pipe_t *p, ngx_buf_t *buf)
{
    ngx_int_t                 rc;        /* chunked 解析结果 */
    ngx_buf_t                *b, **prev; /* 输出 buf 和 shadow 链尾 */
    ngx_chain_t              *cl;        /* 输出 chain 节点 */
    ngx_http_request_t       *r;         /* 当前请求 */
    ngx_ai_aggregator_ctx_t  *ctx;       /* 请求上下文，保存 chunked 状态 */
    size_t                    avail;     /* 本 buf 可用字节 */
    size_t                    take;      /* 本块计入上限的字节 */

    if (buf->pos == buf->last) {
        return NGX_OK;
    }

    r = p->input_ctx;
    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);

    if (ctx == NULL) {
        return NGX_ERROR;
    }

    if (p->upstream_done) {
        ngx_log_debug0(NGX_LOG_DEBUG_HTTP, p->log, 0,
                       "ai_aggregator: data after close");
        return NGX_OK;
    }

    if (p->length == 0) {
        ngx_log_error(NGX_LOG_WARN, p->log, 0,
                      "upstream sent data after final chunk");

        r->upstream->keepalive = 0;
        p->upstream_done = 1;

        return NGX_OK;
    }

    b = NULL;
    prev = &buf->shadow;

    for ( ;; ) {
        rc = ngx_http_parse_chunked(r, buf, &ctx->chunked, 0);

        if (rc == NGX_OK) {
            /* 解析出一个完整 chunk */
            avail = buf->last - buf->pos;
            take = (avail < (size_t) ctx->chunked.size)
                   ? avail : (size_t) ctx->chunked.size;

            if (ctx->max_response > 0
                && ctx->upstream_bytes + take > ctx->max_response)
            {
                ngx_log_error(NGX_LOG_WARN, p->log, 0,
                              "ai_aggregator: upstream response exceeds "
                              "ai_upstream_max_response %uz",
                              ctx->max_response);
                ctx->outcome = NGX_AI_OUTCOME_LOCAL;
                return NGX_ERROR;
            }

            ctx->upstream_bytes += take;
            ctx->response_bytes += take;
            ngx_ai_usage_append(r->pool, ctx, buf->pos, take);

            cl = ngx_chain_get_free_buf(p->pool, &p->free);
            if (cl == NULL) {
                return NGX_ERROR;
            }

            b = cl->buf;

            ngx_memzero(b, sizeof(ngx_buf_t));

            b->pos = buf->pos;
            b->start = buf->start;
            b->end = buf->end;
            b->tag = p->tag;
            b->temporary = 1;
            b->recycled = 1;

            *prev = b;
            prev = &b->shadow;

            if (p->in) {
                *p->last_in = cl;

            } else {
                p->in = cl;
            }

            p->last_in = &cl->next;

            if (buf->last - buf->pos >= ctx->chunked.size) {
                buf->pos += (size_t) ctx->chunked.size;
                b->last = buf->pos;
                ctx->chunked.size = 0;

                continue;
            }

            ctx->chunked.size -= buf->last - buf->pos;
            buf->pos = buf->last;
            b->last = buf->last;

            continue;
        }

        if (rc == NGX_DONE) {
            /* 最后一个 0-length chunk */
            p->length = 0;
            r->upstream->keepalive = !r->upstream->headers_in.connection_close;

            if (buf->pos != buf->last) {
                ngx_log_error(NGX_LOG_WARN, p->log, 0,
                              "upstream sent data after final chunk");
                r->upstream->keepalive = 0;
            }

            break;
        }

        if (rc == NGX_AGAIN) {
            /* 告诉 event_pipe 还差多少数据才能继续解析 */
            p->length = ctx->chunked.length;
            break;
        }

        ngx_log_error(NGX_LOG_ERR, p->log, 0,
                      "ai_aggregator: upstream sent invalid chunked response");
        return NGX_ERROR;
    }

    if (b) {
        b->shadow = buf;
        b->last_shadow = 1;

        return NGX_OK;
    }

    /* 这个 buf 里没有数据 record，还回 free 链 */
    if (ngx_event_pipe_add_free_buf(p, buf) != NGX_OK) {
        return NGX_ERROR;
    }

    return NGX_OK;
}


/*
 * 把一段响应数据喂给 usage 抓取器。
 *
 * 在字节流上增量匹配 `"usage" : {...}`：与响应体总大小、usage 出现位置
 * 无关，只缓存 usage 对象本身（上限 NGX_AI_USAGE_OBJ_MAX）。抓到完整的
 * 对象后立即解析并设置 ctx->usage / ctx->usage_set。
 *
 * 非流式响应和 SSE 都适用：匹配器是纯字节级的，跳过了 JSON 框架和
 * SSE 的 `data:` 前缀。
 */
static void
ngx_ai_usage_append(ngx_pool_t *pool, ngx_ai_aggregator_ctx_t *ctx,
    u_char *data, size_t len)
{
    static const u_char  key[] = "\"usage\"";

    size_t  i;  /* 字节下标 */
    u_char  c;  /* 当前字节 */

    if (!ctx->usage_tracking || ctx->usage_state == NGX_AI_USAGE_DONE) {
        return;
    }

    for (i = 0; i < len; i++) {
        c = data[i];

        switch (ctx->usage_state) {

        case NGX_AI_USAGE_WAIT:
            if (c == key[ctx->usage_match]) {
                ctx->usage_match++;

                if (ctx->usage_match == sizeof(key) - 1) {
                    ctx->usage_state = NGX_AI_USAGE_COLON;
                    ctx->usage_match = 0;
                }

            } else {
                ctx->usage_match = (c == '"') ? 1 : 0;
            }

            break;

        case NGX_AI_USAGE_COLON:
            if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                break;
            }

            if (c == ':') {
                ctx->usage_state = NGX_AI_USAGE_OBJECT;
                break;
            }

            ctx->usage_state = NGX_AI_USAGE_WAIT;
            ctx->usage_match = (c == '"') ? 1 : 0;
            break;

        case NGX_AI_USAGE_OBJECT:
            if (c == ' ' || c == '\t' || c == '\r' || c == '\n') {
                break;
            }

            if (c != '{') {
                ctx->usage_state = NGX_AI_USAGE_WAIT;
                ctx->usage_match = (c == '"') ? 1 : 0;
                break;
            }

            ctx->usage_obj = ngx_pnalloc(pool, NGX_AI_USAGE_OBJ_MAX);
            if (ctx->usage_obj == NULL) {
                ctx->usage_state = NGX_AI_USAGE_DONE;
                break;
            }

            ctx->usage_obj[0] = '{';
            ctx->usage_obj_len = 1;
            ctx->usage_depth = 1;
            ctx->usage_in_str = 0;
            ctx->usage_escape = 0;
            ctx->usage_state = NGX_AI_USAGE_CAPTURE;
            break;

        default:
            /* NGX_AI_USAGE_CAPTURE：字符串/转义感知地抓取整个对象 */
            if (ctx->usage_obj_len >= NGX_AI_USAGE_OBJ_MAX) {
                ctx->usage_state = NGX_AI_USAGE_DONE;
                break;
            }

            ctx->usage_obj[ctx->usage_obj_len++] = c;

            if (ctx->usage_in_str) {
                if (ctx->usage_escape) {
                    ctx->usage_escape = 0;

                } else if (c == '\\') {
                    ctx->usage_escape = 1;

                } else if (c == '"') {
                    ctx->usage_in_str = 0;
                }

                break;
            }

            if (c == '"') {
                ctx->usage_in_str = 1;

            } else if (c == '{') {
                ctx->usage_depth++;

            } else if (c == '}') {
                ctx->usage_depth--;

                if (ctx->usage_depth == 0) {
                    ctx->usage_state = NGX_AI_USAGE_DONE;

                    if (ngx_ai_json_parse_usage_object(ctx->usage_obj,
                                                       ctx->usage_obj_len,
                                                       &ctx->usage)
                        == NGX_OK)
                    {
                        ctx->usage_set = 1;
                    }
                }
            }

            break;
        }
    }
}


/*
 * 非缓冲路径的 Content-Length / connection-close 过滤器。
 *
 * core 已经在 u->buffer 里读入 bytes，这里把这段数据挂到 u->out_bufs，
 * 由 core 的 non-buffered writer 逐块 flush 给客户端。
 */
static ngx_int_t
ngx_ai_upstream_non_buffered_copy_filter(void *data, ssize_t bytes)
{
    ngx_http_request_t       *r = data;  /* 当前请求 */
    ngx_http_upstream_t      *u;         /* core upstream 对象 */
    ngx_ai_aggregator_ctx_t  *ctx;       /* 请求上下文，记录 TTFB */
    ngx_buf_t                *b;         /* 上游预读 buffer */
    ngx_chain_t              *cl, **ll;  /* 输出链和尾指针 */

    u = r->upstream;

    /* $ai_ttfb：流式请求在首块数据到达时记录 */
    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);
    if (ctx != NULL && !ctx->ttfb_set && bytes > 0) {
        ctx->ttfb = ngx_current_msec - u->start_time;
        ctx->ttfb_set = 1;
    }

    if (u->length == 0) {
        ngx_log_error(NGX_LOG_WARN, r->connection->log, 0,
                      "upstream sent more data than specified in "
                      "\"Content-Length\" header");
        u->keepalive = 0;
        return NGX_OK;
    }

    /* 找到 out_bufs 的尾部 */
    for (cl = u->out_bufs, ll = &u->out_bufs; cl; cl = cl->next) {
        ll = &cl->next;
    }

    cl = ngx_chain_get_free_buf(r->pool, &u->free_bufs);
    if (cl == NULL) {
        return NGX_ERROR;
    }

    *ll = cl;

    cl->buf->flush = 1;
    cl->buf->memory = 1;

    b = &u->buffer;

    cl->buf->pos = b->last;
    b->last += bytes;
    cl->buf->last = b->last;
    cl->buf->tag = u->output.tag;

    if (ctx != NULL) {
        ctx->response_bytes += bytes;
        ngx_ai_usage_append(r->pool, ctx, cl->buf->pos, bytes);
    }

    if (u->length == -1) {
        return NGX_OK;
    }

    if (bytes > u->length) {
        ngx_log_error(NGX_LOG_WARN, r->connection->log, 0,
                      "upstream sent more data than specified in "
                      "\"Content-Length\" header");

        cl->buf->last = cl->buf->pos + u->length;
        u->length = 0;

        return NGX_OK;
    }

    u->length -= bytes;

    if (u->length == 0) {
        u->keepalive = !u->headers_in.connection_close;
    }

    return NGX_OK;
}


/*
 * 非缓冲路径的 chunked 解码过滤器（SSE 用）。
 *
 * 参考 ngx_http_proxy_non_buffered_chunked_filter，去掉 trailers 支持。
 * 每解析出一个完整 chunk，就把 chunk 数据挂到 u->out_bufs；core 负责
 * flush 给客户端。
 */
static ngx_int_t
ngx_ai_upstream_non_buffered_chunked_filter(void *data, ssize_t bytes)
{
    ngx_http_request_t       *r = data;  /* 当前请求 */
    ngx_http_upstream_t      *u;         /* core upstream 对象 */
    ngx_ai_aggregator_ctx_t  *ctx;       /* 请求上下文，保存 chunked 状态 */
    ngx_int_t                 rc;        /* chunked 解析结果 */
    ngx_buf_t                *b, *out;   /* 上游 buffer / 输出 buf */
    ngx_chain_t              *cl, **ll;  /* 输出链和尾指针 */

    u = r->upstream;
    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);

    if (ctx == NULL) {
        return NGX_ERROR;
    }

    /* $ai_ttfb：流式请求在首块数据到达时记录 */
    if (!ctx->ttfb_set && bytes > 0) {
        ctx->ttfb = ngx_current_msec - u->start_time;
        ctx->ttfb_set = 1;
    }

    b = &u->buffer;

    /* core 已经把新数据放在 b->last 之后 */
    b->pos = b->last;
    b->last += bytes;

    ngx_ai_usage_append(r->pool, ctx, b->pos, bytes);

    /* 找到 out_bufs 的尾部 */
    for (cl = u->out_bufs, ll = &u->out_bufs; cl; cl = cl->next) {
        ll = &cl->next;
    }

    for ( ;; ) {
        rc = ngx_http_parse_chunked(r, b, &ctx->chunked, 0);

        if (rc == NGX_OK) {
            /* 解析出一个 chunk，把数据挂到输出链 */
            cl = ngx_chain_get_free_buf(r->pool, &u->free_bufs);
            if (cl == NULL) {
                return NGX_ERROR;
            }

            *ll = cl;
            ll = &cl->next;

            out = cl->buf;

            out->flush = 1;
            out->memory = 1;
            out->pos = b->pos;
            out->tag = u->output.tag;

            if (b->last - b->pos >= ctx->chunked.size) {
                b->pos += (size_t) ctx->chunked.size;
                out->last = b->pos;
                ctx->chunked.size = 0;

            } else {
                ctx->chunked.size -= b->last - b->pos;
                b->pos = b->last;
                out->last = b->last;
            }

            ctx->response_bytes += out->last - out->pos;

            continue;
        }

        if (rc == NGX_DONE) {
            /* 最后一个 0-length chunk，响应结束 */
            u->keepalive = !u->headers_in.connection_close;
            u->length = 0;

            if (b->pos != b->last) {
                ngx_log_error(NGX_LOG_WARN, r->connection->log, 0,
                              "upstream sent data after final chunk");
                u->keepalive = 0;
            }

            break;
        }

        if (rc == NGX_AGAIN) {
            break;
        }

        ngx_log_error(NGX_LOG_ERR, r->connection->log, 0,
                      "ai_aggregator: upstream sent invalid chunked response");
        return NGX_ERROR;
    }

    return NGX_OK;
}


/*
 * 重试/重新初始化时重置状态行解析状态。
 * M0 不启用重试，但 core 在内部重连时可能调用。
 */
static ngx_int_t
ngx_ai_upstream_reinit_request(ngx_http_request_t *r)
{
    ngx_ai_aggregator_ctx_t  *ctx;  /* 请求上下文 */

    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);

    if (ctx != NULL) {
        ctx->status.code = 0;
        ctx->status.count = 0;
        ctx->status.start = NULL;
        ctx->status.end = NULL;

        ctx->chunked.state = 0;
        ctx->chunked.size = 0;
        ctx->chunked.length = 0;
    }

    r->upstream->process_header = ngx_ai_upstream_process_status_line;
    r->state = 0;

    return NGX_OK;
}


/*
 * core upstream 结束回调。
 * 连接关闭、临时文件等由 core 自己清理；这里只记录 debug 日志。
 */
static void
ngx_ai_upstream_finalize_request(ngx_http_request_t *r, ngx_int_t rc)
{
    ngx_ai_aggregator_ctx_t  *ctx;    /* 请求上下文，带选中的 provider */
    ngx_http_upstream_t      *u;      /* core upstream 对象 */
    ngx_int_t                 status; /* 上游响应状态；0 表示没拿到头 */
    ngx_uint_t                code;   /* 指标里记录的最终状态码 */

    ngx_log_debug1(NGX_LOG_DEBUG_HTTP, r->connection->log, 0,
                   "ai_aggregator upstream finalize: %i", rc);

    ctx = ngx_http_get_module_ctx(r, ngx_ai_aggregator_module);

    if (ctx == NULL || ctx->provider == NULL) {
        return;
    }

    u = r->upstream;
    status = (u && u->state) ? (ngx_int_t) u->state->status : 0;

    /* $ai_ttfb：非流式用完整响应耗时；流式已在 non-buffered 首块记录 */
    if (!ctx->streaming && !ctx->ttfb_set && u != NULL && u->state != NULL
        && u->state->response_time != (ngx_msec_t) -1)
    {
        ctx->ttfb = u->state->response_time;
        ctx->ttfb_set = 1;
    }

    /*
     * usage 记账放在所有 early return 之前：客户端中途断开（499）也要
     * 记下已取得的 usage；成功响应但没拿到 usage 时记 missing，
     * 供计费侧按字节兜底/告警。
     */
    if (ctx->usage_tracking) {
        if (ctx->usage_set) {
            ngx_ai_metrics_usage(ctx->provider, &ctx->usage);

        } else if (status >= NGX_HTTP_OK
                   && status < NGX_HTTP_SPECIAL_RESPONSE)
        {
            ngx_ai_metrics_usage_missing(ctx->provider, ctx->streaming);
        }
    }

    /* 客户端主动断开不归咎上游；仍按 499 记一次指标 */
    if (rc == NGX_HTTP_CLIENT_CLOSED_REQUEST || r->connection->error) {
        ctx->status_code = NGX_HTTP_CLIENT_CLOSED_REQUEST;
        ngx_ai_metrics_request(ctx->provider,
                               NGX_HTTP_CLIENT_CLOSED_REQUEST,
                               ctx->streaming);
        return;
    }

    /*
     * 最终返回给客户端的状态码：响应头还没发出时 core 会用 rc 终结请求，
     * 以 rc 为准；已经发出时客户端看到的就是上游状态。
     */
    if (!r->header_sent
        && rc >= NGX_HTTP_SPECIAL_RESPONSE && rc < 600)
    {
        code = (ngx_uint_t) rc;

    } else if (status > 0) {
        code = (ngx_uint_t) status;

    } else if (rc >= 100 && rc < 600) {
        code = (ngx_uint_t) rc;

    } else {
        code = NGX_HTTP_BAD_GATEWAY;
    }

    ctx->status_code = code;  /* $ai_status：最终返回给客户端的状态码 */

    ngx_ai_metrics_request(ctx->provider, code, ctx->streaming);
    ngx_ai_metrics_upstream(ctx->provider, code);

    if (u != NULL && u->state != NULL && u->state->response_time > 0) {
        ngx_ai_metrics_duration(ctx->provider,
                                (ngx_msec_t) u->state->response_time);
    }

    /* 模块按策略主动终止：只记账，不改变 provider 的摘除状态 */
    if (ctx->outcome == NGX_AI_OUTCOME_LOCAL) {
        return;
    }

    /* 上游明确返回 502/503/504 视为失败 */
    if (status == NGX_HTTP_BAD_GATEWAY
        || status == NGX_HTTP_SERVICE_UNAVAILABLE
        || status == NGX_HTTP_GATEWAY_TIME_OUT)
    {
        ngx_ai_provider_failure(ctx->provider);
        return;
    }

    /* 拿到响应头且正常结束（包括上游 4xx/5xx body 透传）视为成功 */
    if (status > 0 && (rc == NGX_OK || rc == 0)) {
        ngx_ai_provider_success(ctx->provider);
        return;
    }

    /* 连接失败、超时、流中途断开等 */
    ngx_ai_provider_failure(ctx->provider);
}
