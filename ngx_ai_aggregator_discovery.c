/*
 * 自动发现：worker timer + 异步 HTTP 客户端 + 共享模型快照。
 *
 * 每个开启 models_discovery 的 provider 在 worker 里有一个 timer；timer
 * 触发后通过共享区的 inflight 原子标志抢到拉取权，异步 GET models_path，
 * 解析 JSON 后把模型名写进共享 slot（seqlock），请求路径无锁读取。
 *
 * 支持 HTTP/HTTPS、DNS 和字面 IP；响应支持 Content-Length、
 * connection-close 和 chunked。
 */


#include "ngx_ai_aggregator.h"

#include <stdarg.h>

#if (NGX_HTTP_SSL)
#include <openssl/x509v3.h>
#endif


/* 同一 provider 的发现日志最小间隔（ms）；更密集的日志计数后丢弃。 */
#define NGX_AI_DISCOVERY_LOG_INTERVAL  60000


/* 单次发现的阶段。 */
typedef enum {
    NGX_AI_DISC_CONNECT = 0,//TCP 连接建立阶段
#if (NGX_HTTP_SSL)
    NGX_AI_DISC_SSL_CONNECT,//TLS 握手推进
#endif
    NGX_AI_DISC_SEND,   //把 build_request() 生成的请求缓冲写到 socket
    NGX_AI_DISC_RECV    //读 HTTP 响应
} ngx_ai_disc_phase_t;


/* chunked 解码状态。 */
typedef enum {
    NGX_AI_DISC_CHUNK_SIZE = 0, /* 读 chunk 大小行 */
    NGX_AI_DISC_CHUNK_DATA,     /* 读 chunk 数据 */
    NGX_AI_DISC_CHUNK_CRLF,     /* 吃掉 chunk 后的 CRLF */
    NGX_AI_DISC_CHUNK_DONE      /* 收到 0 长度 chunk */
} ngx_ai_disc_chunk_t;


/* JSON path 的一段：字段名 + 是否数组迭代。 */
typedef struct {
    ngx_str_t  name;
    ngx_uint_t array;
} ngx_ai_disc_seg_t;


/* 收集模型名并写入临时 buffer。 */
typedef struct {
    u_char    *data;       /* 名字池(2字节len+name紧密排列) */
    size_t     cap;        /* 容量 */
    size_t     len;        /* 已用长度 */
    ngx_uint_t count;      /* 名字数量 */
    ngx_array_t *exclude;  /* glob 排除 */
    ngx_uint_t truncated;  /* 是否因容量截断 */
} ngx_ai_disc_models_t;


/* 每个 provider 的 worker 私有发现状态。 */
typedef struct ngx_ai_discovery_s {
    ngx_ai_provider_t             *provider;   /* 所属 provider：地址/凭据/发现配置/共享 slot */
    ngx_ai_aggregator_main_conf_t *amcf;       /* http 级主配置：全局发现参数、响应上限 */
    ngx_pool_t                    *pool;       /* worker 生命周期池（本结构体所在池） */
    ngx_pool_t                    *tmp_pool;   /* 单次拉取的临时池，每次拉取重建 */
    ngx_log_t                     *log;        /* 日志对象，取 cycle->log */

    ngx_event_t                    timer;      /* 刷新定时器：到点触发一轮拉取/重试 */
    ngx_peer_connection_t          peer;       /* 连接参数：对端地址/超时，供 ngx_event_connect_peer */
    ngx_connection_t              *connection; /* 在途连接；未连接时为 NULL */
    ngx_resolver_ctx_t            *resolve;    /* 域名异步解析上下文；未解析时为 NULL */

    ngx_buf_t                     *request;    /* 构造好的 HTTP 请求（GET + 头，无 body） */
    ngx_buf_t                     *response;   /* 响应接收缓冲：头部 + body 共用一个 temp buf */
    size_t                         response_len;   /* 已接收的响应字节数 */
    size_t                         response_cap;   /* 响应缓冲容量，取自 models_fetch_max_size */
    size_t                         header_end;     /* 响应头结束位置（body 起点）；0 = 头未解析完 */
    off_t                          content_length; /* body 长度；-1 表示未知（读到连接关闭为止） */

    ngx_uint_t                     chunked;       /* 1 = Transfer-Encoding: chunked */
    ngx_uint_t                     chunk_state;   /* ngx_ai_disc_chunk_t */
    size_t                         chunk_size;    /* 当前 chunk 剩余字节 */
    size_t                         chunk_raw;     /* 原始响应里下一个未解码的位置 */
    ngx_buf_t                     *body;         /* chunked 解码后的 body */
    size_t                         body_len;      /* 解码后的 body 长度 */

    ngx_sockaddr_t                 addr_storage;   /* resolver 结果的 sockaddr 副本，脱离 ctx 仍有效 */
    socklen_t                      addr_socklen;   /* addr_storage 的有效字节数 */
    ngx_str_t                      addr_name;      /* 对端名字（IP:port），用于日志/错误信息 */

    ngx_uint_t                     phase;         /* 当前阶段：CONNECT/SSL_CONNECT/SEND/RECV */
    ngx_uint_t                     retries;       /* 本轮已重试次数，与 provider->fetch_retries 比较 */
    ngx_uint_t                     retry_pending; /* 1 = 下次 timer 是失败重试，而非普通刷新 */
    ngx_msec_t                     log_last;      /* 上次输出发现日志的毫秒时间；0 = 尚未输出 */
    ngx_uint_t                     log_suppressed;/* 因限速被压掉的日志条数 */

#if (NGX_HTTP_SSL)
    SSL                           *ssl;        /* 当前 TLS 连接；NULL 表示明文 */
    ngx_str_t                      ssl_host;   /* SNI/证书校验主机名，NUL 结尾（在 tmp_pool 里） */
#endif
} ngx_ai_discovery_t;


/* 每个 worker 一份；init_process 里赋值。 */
static ngx_ai_discovery_t  *ngx_ai_discovery_states;// 每个 provider 一份的发现状态数组
static ngx_uint_t           ngx_ai_discovery_n;// 数组长度（= providers 数量）
static ngx_pool_t          *ngx_ai_discovery_pool;// 这些状态的 worker 级内存池


/* ---- forward declarations ---- */

static void ngx_ai_discovery_timer_handler(ngx_event_t *ev);
static void ngx_ai_discovery_event_handler(ngx_event_t *ev);
static void ngx_ai_discovery_resolve_handler(ngx_resolver_ctx_t *ctx);

static ngx_int_t ngx_ai_discovery_claim(ngx_ai_discovery_t *st);
static void ngx_ai_discovery_release(ngx_ai_discovery_t *st);
static void ngx_ai_discovery_schedule(ngx_ai_discovery_t *st,
    ngx_msec_t delay);
static void ngx_ai_discovery_start(ngx_ai_discovery_t *st);
static void ngx_ai_discovery_continue(ngx_ai_discovery_t *st);
static void ngx_ai_discovery_close(ngx_ai_discovery_t *st);
static void ngx_ai_discovery_failed(ngx_ai_discovery_t *st);
static void ngx_ai_discovery_succeeded(ngx_ai_discovery_t *st);

/* 限速输出发现日志；被压掉的条数在下一条日志里汇总。 */
static void ngx_ai_discovery_log(ngx_ai_discovery_t *st, ngx_uint_t level,
    ngx_err_t err, const char *fmt, ...);
static ngx_int_t ngx_ai_discovery_connect(ngx_ai_discovery_t *st,
    struct sockaddr *sa, socklen_t socklen, ngx_str_t *name);
static ngx_int_t ngx_ai_discovery_build_request(ngx_ai_discovery_t *st);
static ngx_int_t ngx_ai_discovery_parse_headers(ngx_ai_discovery_t *st);
static ngx_int_t ngx_ai_discovery_process_chunked(ngx_ai_discovery_t *st);
static ngx_int_t ngx_ai_disc_hex(u_char c);
static ngx_int_t ngx_ai_discovery_parse_models(ngx_ai_discovery_t *st,
    ngx_ai_disc_models_t *models);
static ngx_int_t ngx_ai_discovery_parse_path(ngx_str_t *path,
    ngx_ai_disc_seg_t *segs, ngx_uint_t *nseg);
static void ngx_ai_discovery_set_timeout(ngx_ai_discovery_t *st);

#if (NGX_HTTP_SSL)
static ngx_int_t ngx_ai_discovery_ssl_start(ngx_ai_discovery_t *st);
static ngx_int_t ngx_ai_discovery_ssl_verify_host(ngx_ai_discovery_t *st);
#endif


/* ---- worker lifecycle ---- */

ngx_int_t
ngx_ai_discovery_init(ngx_cycle_t *cycle)
{
    ngx_ai_aggregator_main_conf_t *amcf;
    ngx_ai_discovery_t            *st;
    ngx_ai_provider_t            **pp;
    ngx_uint_t                     i;
    ngx_msec_t                     delay;

    amcf = ngx_http_cycle_get_module_main_conf(cycle,
                                               ngx_ai_aggregator_module);

    if (amcf == NULL || amcf->models_state == NULL) {
        return NGX_OK;
    }

    //初始化worker私有的成员
    ngx_ai_discovery_pool = ngx_create_pool(4096, cycle->log);
    if (ngx_ai_discovery_pool == NULL) {
        return NGX_ERROR;
    }

    ngx_ai_discovery_n = amcf->providers->nelts;
    ngx_ai_discovery_states = ngx_pcalloc(ngx_ai_discovery_pool,
                                          ngx_ai_discovery_n
                                          * sizeof(ngx_ai_discovery_t));
    if (ngx_ai_discovery_states == NULL) {
        return NGX_ERROR;
    }

    pp = amcf->providers->elts;

    for (i = 0; i < ngx_ai_discovery_n; i++) {
        if (!pp[i]->discovery || pp[i]->models_slot == NULL) {
            continue;
        }

        st = &ngx_ai_discovery_states[i];
        st->provider = pp[i];
        st->amcf = amcf;
        st->pool = ngx_ai_discovery_pool;
        st->log = cycle->log;

        st->timer.data = st;
        st->timer.handler = ngx_ai_discovery_timer_handler;
        st->timer.log = cycle->log;
        /* 周期 timer 不标 cancelable 会让优雅退出的旧 worker 等满一个刷新周期 */
        st->timer.cancelable = 1;

        /* 首次拉取加 0..1s jitter，避免所有 worker 同时打上游 */
        delay = (ngx_msec_t) (ngx_random() % 1000);
        ngx_add_timer(&st->timer, delay);
    }

    return NGX_OK;
}


void
ngx_ai_discovery_exit(ngx_cycle_t *cycle)
{
    ngx_ai_discovery_t  *st;
    ngx_uint_t           i;

    if (ngx_ai_discovery_states == NULL) {
        if (ngx_ai_discovery_pool != NULL) {
            ngx_destroy_pool(ngx_ai_discovery_pool);
            ngx_ai_discovery_pool = NULL;
        }

        return;
    }

    for (i = 0; i < ngx_ai_discovery_n; i++) {
        st = &ngx_ai_discovery_states[i];

        if (st->timer.timer_set) {
            ngx_del_timer(&st->timer);
        }

        ngx_ai_discovery_close(st);
    }

    if (ngx_ai_discovery_pool != NULL) {
        ngx_destroy_pool(ngx_ai_discovery_pool);
        ngx_ai_discovery_pool = NULL;
    }

    ngx_ai_discovery_states = NULL;
    ngx_ai_discovery_n = 0;
}


//定时器回调
static void
ngx_ai_discovery_timer_handler(ngx_event_t *ev)
{
    ngx_ai_discovery_t  *st;

    st = ev->data;

    if (ngx_exiting) {
        return;
    }

    if (!st->retry_pending) {
        st->retries = 0;
    }

    st->retry_pending = 0;

    if (!ngx_ai_discovery_claim(st)) {
        /* 其他 worker 正在拉；等下一轮 */
        if (st->provider->refresh_interval) {
            ngx_ai_discovery_schedule(st, st->provider->refresh_interval);
        }

        return;
    }

    ngx_ai_discovery_start(st);
}

//读写事件处理
static void
ngx_ai_discovery_event_handler(ngx_event_t *ev)
{
    ngx_connection_t    *c;
    ngx_ai_discovery_t  *st;

    c = ev->data;
    st = c->data;

    if (ev->timedout) {
        ngx_ai_discovery_log(st, NGX_LOG_WARN, 0,
                             "ai_aggregator: discovery timeout for \"%V\"",
                             &st->provider->name);
        ngx_ai_discovery_failed(st);
        return;
    }

    /* 连接阶段只认 write 事件，避免 read 事件提前触发误判 SO_ERROR */
    if (st->phase == NGX_AI_DISC_CONNECT && ev == st->connection->read) {
        return;
    }

    ngx_ai_discovery_continue(st);
}

//尝试抢夺模型拉取权
static ngx_int_t
ngx_ai_discovery_claim(ngx_ai_discovery_t *st)
{
    ngx_ai_models_slot_t  *slot;

    slot = st->provider->models_slot;

    if (slot == NULL) {
        return 0;
    }

    return ngx_atomic_cmp_set(&slot->inflight, 0, 1);
}

//释放inflight
static void
ngx_ai_discovery_release(ngx_ai_discovery_t *st)
{
    ngx_ai_models_slot_t  *slot;

    slot = st->provider->models_slot;

    if (slot != NULL) {
        ngx_atomic_cmp_set(&slot->inflight, 1, 0);
    }
}

//挂下一个周期的模型拉取定时器
static void
ngx_ai_discovery_schedule(ngx_ai_discovery_t *st, ngx_msec_t delay)
{
    ngx_msec_t  jitter;

    if (delay == 0 || ngx_exiting) {
        return;
    }

    jitter = (ngx_msec_t) (ngx_random() % (delay / 10 + 1));

    ngx_add_timer(&st->timer, delay + jitter);
}

//开始拉取模型
static void
ngx_ai_discovery_start(ngx_ai_discovery_t *st)
{
    ngx_ai_provider_t          *p;
    ngx_ai_models_slot_t       *slot;
    ngx_ai_aggregator_main_conf_t *amcf;
    ngx_msec_t                  now;

    p = st->provider;
    amcf = st->amcf;
    slot = p->models_slot;

    if (slot == NULL) {
        ngx_ai_discovery_release(st);
        return;
    }

    now = ngx_current_msec;
    slot->last_attempt = now;

    if (st->tmp_pool != NULL) {
        ngx_destroy_pool(st->tmp_pool);
        st->tmp_pool = NULL;
    }

    st->tmp_pool = ngx_create_pool(1024, st->log);
    if (st->tmp_pool == NULL) {
        ngx_ai_discovery_failed(st);
        return;
    }

    st->response_cap = amcf->models_fetch_max_size;
    st->response = ngx_create_temp_buf(st->tmp_pool, st->response_cap);
    if (st->response == NULL) {
        ngx_ai_discovery_failed(st);
        return;
    }

    st->response_len = 0;
    st->header_end = 0;
    st->content_length = -1;

    st->chunked = 0;
    st->chunk_state = NGX_AI_DISC_CHUNK_SIZE;
    st->chunk_size = 0;
    st->chunk_raw = 0;
    st->body = NULL;
    st->body_len = 0;

    st->connection = NULL;
    st->resolve = NULL;

    if (ngx_ai_discovery_build_request(st) != NGX_OK) {
        ngx_ai_discovery_failed(st);
        return;
    }

    /*
     * 连接目标：
     *   - 配置期已经解析出字面 IP：直接用 addrs[0]
     *   - hostname：用 http 级 resolver（配置期已校验）
     */
    if (p->url.naddrs > 0) {
        if (ngx_ai_discovery_connect(st, p->url.addrs[0].sockaddr,
                                     p->url.addrs[0].socklen,
                                     &p->url.addrs[0].name)
            != NGX_OK)
        {
            ngx_ai_discovery_failed(st);
        }

        return;
    }

    if (amcf->resolver == NULL) {
        ngx_ai_discovery_log(st, NGX_LOG_WARN, 0,
                             "ai_aggregator: models_discovery for \"%V\" has "
                             "no http-level resolver", &p->name);
        ngx_ai_discovery_failed(st);
        return;
    }

    st->resolve = ngx_resolve_start(amcf->resolver, NULL);
    if (st->resolve == NULL) {
        ngx_ai_discovery_failed(st);
        return;
    }

    if (st->resolve == NGX_NO_RESOLVER) {
        st->resolve = NULL;
        ngx_ai_discovery_log(st, NGX_LOG_WARN, 0,
                             "ai_aggregator: models_discovery for \"%V\" has "
                             "an unusable resolver (no nameserver configured)",
                             &p->name);
        ngx_ai_discovery_failed(st);
        return;
    }

    st->resolve->name = p->url.host;
    st->resolve->handler = ngx_ai_discovery_resolve_handler;
    st->resolve->data = st;
    st->resolve->timeout = p->fetch_timeout;

    if (ngx_resolve_name(st->resolve) != NGX_OK) {
        st->resolve = NULL;
        ngx_ai_discovery_failed(st);
    }
}

//DNS请求回调
static void
ngx_ai_discovery_resolve_handler(ngx_resolver_ctx_t *ctx)
{
    ngx_ai_discovery_t  *st;

    st = ctx->data;

    st->resolve = NULL;

    if (ctx->state != NGX_OK || ctx->naddrs == 0) {
        ngx_resolve_name_done(ctx);
        ngx_ai_discovery_failed(st);
        return;
    }

    /* 复制第一个地址；ctx 结束后 addrs 会释放 */
    st->addr_socklen = ctx->addrs[0].socklen;
    ngx_memcpy(&st->addr_storage, ctx->addrs[0].sockaddr, st->addr_socklen);

    /* resolver 返回的地址不带端口，补上 provider 配置的端口 */
    if (st->addr_storage.sockaddr.sa_family == AF_INET) {
        st->addr_storage.sockaddr_in.sin_port
            = htons(st->provider->url.port);

    } else if (st->addr_storage.sockaddr.sa_family == AF_INET6) {
        st->addr_storage.sockaddr_in6.sin6_port
            = htons(st->provider->url.port);
    }

    st->addr_name = ctx->addrs[0].name;

    ngx_resolve_name_done(ctx);

    /* name 也要复制，tmp_pool 生命周期覆盖连接建立 */
    {
        u_char  *p;

        p = ngx_pnalloc(st->tmp_pool, st->addr_name.len);
        if (p == NULL) {
            ngx_ai_discovery_failed(st);
            return;
        }

        ngx_memcpy(p, st->addr_name.data, st->addr_name.len);
        st->addr_name.data = p;
    }

    if (ngx_ai_discovery_connect(st, &st->addr_storage.sockaddr,
                                 st->addr_socklen, &st->addr_name)
        != NGX_OK)
    {
        ngx_ai_discovery_failed(st);
    }
}

//建立tcp连接
static ngx_int_t
ngx_ai_discovery_connect(ngx_ai_discovery_t *st, struct sockaddr *sa,
    socklen_t socklen, ngx_str_t *name)
{
    ngx_int_t  rc;

    ngx_memzero(&st->peer, sizeof(ngx_peer_connection_t));

    st->peer.sockaddr = sa;
    st->peer.socklen = socklen;
    st->peer.name = name;
    st->peer.get = ngx_event_get_peer;
    st->peer.log = st->log;
    st->peer.log_error = NGX_ERROR_ERR;
    st->peer.type = SOCK_STREAM;

    rc = ngx_event_connect_peer(&st->peer);

    if (rc == NGX_ERROR || rc == NGX_DECLINED) {
        return NGX_ERROR;
    }

    st->connection = st->peer.connection;
    st->connection->data = st;
    st->connection->pool = st->tmp_pool;

    st->connection->read->handler = ngx_ai_discovery_event_handler;
    st->connection->write->handler = ngx_ai_discovery_event_handler;

    st->connection->read->log = st->log;
    st->connection->write->log = st->log;

    st->phase = NGX_AI_DISC_CONNECT;
    ngx_ai_discovery_set_timeout(st);

    if (rc == NGX_OK) {
        ngx_ai_discovery_continue(st);
    }

    return NGX_OK;
}


#if (NGX_HTTP_SSL)

/*
 * 建立原始 OpenSSL 客户端连接。
 * 不用 nginx 的 ngx_ssl_connection_t，因为这里没有请求/connection ssl 上下文；
 * 直接在 fd 上跑 SSL_connect/SSL_read/SSL_write。
 */
static ngx_int_t
ngx_ai_discovery_ssl_start(ngx_ai_discovery_t *st)
{
    ngx_ai_provider_t  *p;
    ngx_str_t          *host;
    u_char             *name;
    SSL                *ssl;

    p = st->provider;
    host = p->ssl_server_name.len ? &p->ssl_server_name : &p->url.host;

    name = ngx_pnalloc(st->tmp_pool, host->len + 1);
    if (name == NULL) {
        return NGX_ERROR;
    }

    ngx_cpystrn(name, host->data, host->len + 1);

    st->ssl_host.data = name;
    st->ssl_host.len = host->len;

    ssl = SSL_new(p->ssl_ctx->ctx);
    if (ssl == NULL) {
        return NGX_ERROR;
    }

    if (SSL_set_fd(ssl, st->connection->fd) == 0) {
        SSL_free(ssl);
        return NGX_ERROR;
    }

    SSL_set_connect_state(ssl);

    /* 字面 IP 不发 SNI */
    if (ngx_inet_addr(host->data, host->len) == INADDR_NONE) {
        (void) SSL_set_tlsext_host_name(ssl, (char *) name);
    }

    st->ssl = ssl;
    st->phase = NGX_AI_DISC_SSL_CONNECT;

    return NGX_OK;
}

//主机名校验
static ngx_int_t
ngx_ai_discovery_ssl_verify_host(ngx_ai_discovery_t *st)
{
    X509  *cert;
    int    ok;

#if OPENSSL_VERSION_NUMBER >= 0x30000000L
    cert = SSL_get1_peer_certificate(st->ssl);
#else
    cert = SSL_get_peer_certificate(st->ssl);
#endif

    if (cert == NULL) {
        return NGX_ERROR;
    }

    if (ngx_inet_addr(st->ssl_host.data, st->ssl_host.len) != INADDR_NONE) {
        ok = X509_check_ip_asc(cert, (char *) st->ssl_host.data, 0);

    } else {
        ok = X509_check_host(cert, (char *) st->ssl_host.data,
                             st->ssl_host.len, 0, NULL);
    }

    X509_free(cert);

    return ok == 1 ? NGX_OK : NGX_ERROR;
}

#endif

//给读写事件添加超时
static void
ngx_ai_discovery_set_timeout(ngx_ai_discovery_t *st)
{
    ngx_connection_t  *c;

    c = st->connection;

    if (c == NULL) {
        return;
    }

    ngx_add_timer(c->read, st->provider->fetch_timeout);
    ngx_add_timer(c->write, st->provider->fetch_timeout);
}

//状态机流转
static void
ngx_ai_discovery_continue(ngx_ai_discovery_t *st)
{
    ngx_connection_t  *c;
    ngx_int_t          rc;
    int                err;
    socklen_t          len;
    ssize_t            n;
    size_t             size;

    c = st->connection;

    if (c == NULL) {
        return;
    }

    for ( ;; ) {
        switch (st->phase) {

        case NGX_AI_DISC_CONNECT:
            err = 0;
            len = sizeof(int);

            if (getsockopt(c->fd, SOL_SOCKET, SO_ERROR,
                           (void *) &err, &len) == -1 || err != 0)//获取socket异步错误,如果send/recv/connect 等库函数调用本身没有直接返回的错误
            {
                ngx_ai_discovery_failed(st);
                return;
            }

#if (NGX_HTTP_SSL)
            if (st->provider->is_ssl) {
                if (ngx_ai_discovery_ssl_start(st) != NGX_OK) {
                    ngx_ai_discovery_failed(st);
                    return;
                }

                break;
            }
#endif

            st->phase = NGX_AI_DISC_SEND;

            if (c->write->timer_set) {
                ngx_del_timer(c->write);
            }

            break;

#if (NGX_HTTP_SSL)
        case NGX_AI_DISC_SSL_CONNECT:
            rc = SSL_connect(st->ssl);

            if (rc == 1) {
                if (st->provider->ssl_verify
                    && ngx_ai_discovery_ssl_verify_host(st) != NGX_OK)
                {
                    ngx_ai_discovery_log(st, NGX_LOG_ERR, 0,
                                         "ai_aggregator: discovery TLS "
                                         "certificate does not match for "
                                         "\"%V\"", &st->provider->name);
                    ngx_ai_discovery_failed(st);
                    return;
                }

                st->phase = NGX_AI_DISC_SEND;
                break;
            }

            err = SSL_get_error(st->ssl, (int) rc);

            if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE) {
                ngx_ai_discovery_set_timeout(st);
                return;
            }

            {
                char           buf[256];
                unsigned long  e;

                e = ERR_peek_last_error();
                ERR_error_string_n(e, buf, sizeof(buf));

                ngx_ai_discovery_log(st, NGX_LOG_ERR, 0,
                                     "ai_aggregator: discovery TLS handshake "
                                     "failed for \"%V\": ssl_err=%d verify=%ld "
                                     "err=%s", &st->provider->name, err,
                                     SSL_get_verify_result(st->ssl), buf);

                ERR_clear_error();
            }

            ngx_ai_discovery_failed(st);
            return;
#endif

        case NGX_AI_DISC_SEND:
            size = st->request->last - st->request->pos;
            if (size == 0) {
                st->phase = NGX_AI_DISC_RECV;
                break;
            }

#if (NGX_HTTP_SSL)
            if (st->ssl != NULL) {
                rc = SSL_write(st->ssl, st->request->pos, (int) size);

                if (rc <= 0) {
                    err = SSL_get_error(st->ssl, (int) rc);

                    if (err == SSL_ERROR_WANT_READ
                        || err == SSL_ERROR_WANT_WRITE)
                    {
                        ngx_ai_discovery_set_timeout(st);
                        return;
                    }

                    ngx_ai_discovery_failed(st);
                    return;
                }

                n = rc;

            } else {
                n = c->send(c, st->request->pos, size);
            }
#else
            n = c->send(c, st->request->pos, size);
#endif

            if (n == NGX_AGAIN) {
                ngx_ai_discovery_set_timeout(st);
                return;
            }

            if (n == NGX_ERROR || n == 0) {
                ngx_ai_discovery_failed(st);
                return;
            }

            st->request->pos += n;
            ngx_ai_discovery_set_timeout(st);

            if (st->request->pos == st->request->last) {
                st->phase = NGX_AI_DISC_RECV;
            }

            break;

        case NGX_AI_DISC_RECV:
            if (st->response_len >= st->response_cap) {
                ngx_ai_discovery_log(st, NGX_LOG_WARN, 0,
                                     "ai_aggregator: discovery response too "
                                     "large for \"%V\"",
                                     &st->provider->name);
                ngx_ai_discovery_failed(st);
                return;
            }

#if (NGX_HTTP_SSL)
            if (st->ssl != NULL) {
                rc = SSL_read(st->ssl, st->response->last,
                              (int) (st->response->end
                                     - st->response->last));

                if (rc > 0) {
                    n = rc;

                } else {
                    err = SSL_get_error(st->ssl, (int) rc);

                    if (err == SSL_ERROR_WANT_READ
                        || err == SSL_ERROR_WANT_WRITE)
                    {
                        ngx_ai_discovery_set_timeout(st);
                        return;
                    }

                    if (err == SSL_ERROR_ZERO_RETURN) {
                        n = 0;

                    } else {
                        ngx_ai_discovery_failed(st);
                        return;
                    }
                }

            } else {
                n = c->recv(c, st->response->last,
                            st->response->end - st->response->last);
            }
#else
            n = c->recv(c, st->response->last,
                        st->response->end - st->response->last);
#endif

            if (n == NGX_AGAIN) {
                ngx_ai_discovery_set_timeout(st);
                return;
            }

            if (n == NGX_ERROR) {
                ngx_ai_discovery_failed(st);
                return;
            }

            if (n == 0) {
                /* 对端关闭：chunked 必须看到结束块；否则按 Content-Length 校验 */
                if (st->chunked) {
                    if (st->chunk_state == NGX_AI_DISC_CHUNK_DONE) {
                        ngx_ai_discovery_succeeded(st);
                        return;
                    }

                    ngx_ai_discovery_failed(st);
                    return;
                }

                if (st->header_end != 0
                    && (st->content_length < 0
                        || st->response_len - st->header_end
                           >= (size_t) st->content_length))
                {
                    ngx_ai_discovery_succeeded(st);
                    return;
                }

                ngx_ai_discovery_failed(st);
                return;
            }

            st->response->last += n;
            st->response_len += (size_t) n;
            ngx_ai_discovery_set_timeout(st);

            if (st->header_end == 0) {
                rc = ngx_ai_discovery_parse_headers(st);

                if (rc == NGX_ERROR) {
                    ngx_ai_discovery_failed(st);
                    return;
                }

                if (rc == NGX_DECLINED) {
                    /* 头还没收全 */
                    continue;
                }
            }

            if (st->chunked) {
                rc = ngx_ai_discovery_process_chunked(st);

                if (rc == NGX_DONE) {
                    ngx_ai_discovery_succeeded(st);
                    return;
                }

                if (rc == NGX_ERROR) {
                    ngx_ai_discovery_failed(st);
                    return;
                }

                continue;
            }

            if (st->content_length >= 0
                && st->response_len - st->header_end
                   >= (size_t) st->content_length)
            {
                ngx_ai_discovery_succeeded(st);
                return;
            }

            continue;

        default:
            return;
        }
    }
}


//构建模型拉取请求
static ngx_int_t
ngx_ai_discovery_build_request(ngx_ai_discovery_t *st)
{
    ngx_ai_provider_t  *p;
    ngx_str_t          *path;
    ngx_str_t           host;
    u_char             *b, *last;
    size_t              len, auth_len;

    p = st->provider;
    path = &p->models_path;

    host = p->host_header;

    auth_len = 0;

    if (p->key.len) {
        auth_len = p->key_header.len + 2 + p->key_scheme.len
                   + (p->key_scheme.len ? 1 : 0) + p->key.len + 2;
    }

    len = sizeof("GET  HTTP/1.1\r\n") - 1 + path->len
          + sizeof("Host: \r\n") - 1 + host.len
          + sizeof("Accept: application/json\r\n") - 1
          + sizeof("Accept-Encoding: identity\r\n") - 1
          + sizeof("Connection: close\r\n") - 1
          + auth_len
          + sizeof("\r\n") - 1;

    b = ngx_pnalloc(st->tmp_pool, len);
    if (b == NULL) {
        return NGX_ERROR;
    }

    last = b;
    last = ngx_cpymem(last, "GET ", sizeof("GET ") - 1);
    last = ngx_cpymem(last, path->data, path->len);
    last = ngx_cpymem(last, " HTTP/1.1\r\n", sizeof(" HTTP/1.1\r\n") - 1);

    last = ngx_cpymem(last, "Host: ", sizeof("Host: ") - 1);
    last = ngx_cpymem(last, host.data, host.len);
    *last++ = '\r'; *last++ = '\n';

    last = ngx_cpymem(last, "Accept: application/json\r\n",
                      sizeof("Accept: application/json\r\n") - 1);
    last = ngx_cpymem(last, "Accept-Encoding: identity\r\n",
                      sizeof("Accept-Encoding: identity\r\n") - 1);
    last = ngx_cpymem(last, "Connection: close\r\n",
                      sizeof("Connection: close\r\n") - 1);

    if (p->key.len) {
        last = ngx_cpymem(last, p->key_header.data, p->key_header.len);
        *last++ = ':'; *last++ = ' ';

        if (p->key_scheme.len) {
            last = ngx_cpymem(last, p->key_scheme.data, p->key_scheme.len);
            *last++ = ' ';
        }

        last = ngx_cpymem(last, p->key.data, p->key.len);
        *last++ = '\r'; *last++ = '\n';
    }

    *last++ = '\r'; *last++ = '\n';

    st->request = ngx_create_temp_buf(st->tmp_pool, (size_t) (last - b));
    if (st->request == NULL) {
        return NGX_ERROR;
    }

    st->request->last = ngx_cpymem(st->request->last, b, last - b);

    return NGX_OK;
}

//检查是否包含needle
static ngx_int_t
ngx_ai_disc_contains_ci(const u_char *s, size_t len, const char *needle)
{
    size_t  n, i;

    n = ngx_strlen(needle);

    if (n > len) {
        return 0;
    }

    for (i = 0; i + n <= len; i++) {
        if (ngx_strncasecmp((u_char *) (s + i), (u_char *) needle, n) == 0) {
            return 1;
        }
    }

    return 0;
}

//解析响应头
static ngx_int_t
ngx_ai_discovery_parse_headers(ngx_ai_discovery_t *st)
{
    u_char    *data, *p, *line, *next, *last, *v;
    size_t     i, len;
    ngx_int_t  status;
    off_t      cl;

    data = st->response->pos;
    len = st->response_len;

    for (i = 0; i + 3 < len; i++) {
        if (data[i] == '\r' && data[i + 1] == '\n'
            && data[i + 2] == '\r' && data[i + 3] == '\n')
        {
            st->header_end = i + 4;
            break;
        }
    }

    if (st->header_end == 0 || st->header_end > len) {
        return NGX_DECLINED;
    }

    last = data + st->header_end;

    if (last - data < 12 || ngx_strncmp(data, "HTTP/1.", 7) != 0) {
        return NGX_ERROR;
    }

    status = (data[9] - '0') * 100 + (data[10] - '0') * 10 + (data[11] - '0');

    if (status < 200 || status >= 300) {
        ngx_ai_discovery_log(st, NGX_LOG_WARN, 0,
                             "ai_aggregator: discovery \"%V\" returned %i",
                             &st->provider->name, status);
        return NGX_ERROR;
    }

    /* 逐行处理头，只关心 Content-Length / Transfer-Encoding */
    line = data;
    next = ngx_strlchr(line, last, '\n');

    while (next) {
        p = next + 1;

        if (next > line && next[-1] == '\r') {
            next--;
        }

        if (next - line >= 15
            && ngx_strncasecmp(line, (u_char *) "Content-Length:", 15) == 0)
        {
            v = line + 15;

            while (v < next && (*v == ' ' || *v == '\t')) {
                v++;
            }

            if (v < next) {
                cl = ngx_atoof(v, next - v);
                if (cl != NGX_ERROR) {
                    st->content_length = cl;
                }
            }

        } else if (next - line >= 18
                   && ngx_strncasecmp(line, (u_char *) "Transfer-Encoding:",
                                      18)
                      == 0)
        {
            v = line + 18;

            while (v < next && (*v == ' ' || *v == '\t')) {
                v++;
            }

            if (ngx_ai_disc_contains_ci(v, next - v, "chunked")) {
                st->chunked = 1;
                st->content_length = -1;

                st->body = ngx_create_temp_buf(st->tmp_pool,
                                               st->response_cap);
                if (st->body == NULL) {
                    return NGX_ERROR;
                }

                st->body_len = 0;
                st->chunk_state = NGX_AI_DISC_CHUNK_SIZE;
                st->chunk_size = 0;
                st->chunk_raw = st->header_end;
            }
        }

        line = p;
        next = ngx_strlchr(line, last, '\n');
    }

    return NGX_OK;
}

//返回字符对应的16进制数字
static ngx_int_t
ngx_ai_disc_hex(u_char c)
{
    if (c >= '0' && c <= '9') {
        return c - '0';
    }

    if (c >= 'a' && c <= 'f') {
        return c - 'a' + 10;
    }

    if (c >= 'A' && c <= 'F') {
        return c - 'A' + 10;
    }

    return NGX_ERROR;
}


/*
 * 增量解码 chunked body。
 *
 * 原始响应在 response 缓冲里；chunk_raw 记录下一个未解码位置。
 * 解码结果写入 body 缓冲，body_len 是有效长度。
 * 返回 NGX_OK 继续（数据不够）、NGX_DONE 完成、NGX_ERROR 协议错误。
 */
static ngx_int_t
ngx_ai_discovery_process_chunked(ngx_ai_discovery_t *st)
{
    u_char    *data, *nl, c;
    size_t     len, pos, line_len, size, digits, i, n, avail;
    ngx_int_t  v;

    data = st->response->pos;
    len = st->response_len;
    pos = st->chunk_raw;

    for ( ;; ) {
        if (st->chunk_state == NGX_AI_DISC_CHUNK_DONE) {
            st->chunk_raw = pos;
            return NGX_DONE;
        }

        if (pos >= len) {
            st->chunk_raw = pos;
            return NGX_AGAIN;
        }

        switch (st->chunk_state) {

        case NGX_AI_DISC_CHUNK_SIZE:
            nl = ngx_strlchr(data + pos, data + len, '\n');

            if (nl == NULL) {
                st->chunk_raw = pos;
                return NGX_AGAIN;
            }

            line_len = nl - (data + pos);

            if (line_len && data[pos + line_len - 1] == '\r') {
                line_len--;
            }

            size = 0;
            digits = 0;

            for (i = 0; i < line_len; i++) {
                c = data[pos + i];

                if (c == ';') {
                    break;
                }

                if (c == ' ' || c == '\t') {
                    continue;
                }

                v = ngx_ai_disc_hex(c);

                if (v == NGX_ERROR || size > ((size_t) -1 >> 4)) {
                    return NGX_ERROR;
                }

                size = size * 16 + (size_t) v;
                digits++;
            }

            if (digits == 0) {
                return NGX_ERROR;
            }

            pos = (nl - data) + 1;

            if (size == 0) {
                st->chunk_state = NGX_AI_DISC_CHUNK_DONE;
                st->chunk_raw = pos;
                return NGX_DONE;
            }

            st->chunk_size = size;
            st->chunk_state = NGX_AI_DISC_CHUNK_DATA;
            break;

        case NGX_AI_DISC_CHUNK_DATA:
            avail = len - pos;
            n = avail < st->chunk_size ? avail : st->chunk_size;

            if (st->body_len + n > st->response_cap) {
                return NGX_ERROR;
            }

            ngx_memcpy(st->body->last, data + pos, n);
            st->body->last += n;
            st->body_len += n;

            pos += n;
            st->chunk_size -= n;

            if (st->chunk_size == 0) {
                st->chunk_state = NGX_AI_DISC_CHUNK_CRLF;
            }

            break;

        case NGX_AI_DISC_CHUNK_CRLF:
            if (len - pos < 2) {
                st->chunk_raw = pos;
                return NGX_AGAIN;
            }

            if (data[pos] != '\r' || data[pos + 1] != '\n') {
                return NGX_ERROR;
            }

            pos += 2;
            st->chunk_state = NGX_AI_DISC_CHUNK_SIZE;
            break;

        default:
            return NGX_ERROR;
        }
    }
}


/* ---- JSON path 提取 ---- */

typedef struct {
    u_char *data;
    size_t  len;
    size_t  pos;
} ngx_ai_disc_json_t;

//跳过ngx_ai_disc_json_t.pos前的空白字符
static void
ngx_ai_disc_skip_ws(ngx_ai_disc_json_t *j)
{
    while (j->pos < j->len) {
        u_char c = j->data[j->pos];
        if (c != ' ' && c != '\t' && c != '\r' && c != '\n') {
            break;
        }
        j->pos++;
    }
}

//解析json里的字符串值
static ngx_int_t
ngx_ai_disc_parse_string(ngx_ai_disc_json_t *j, ngx_str_t *out)
{
    size_t  start;
    u_char  c;

    if (j->pos >= j->len || j->data[j->pos] != '"') {
        return NGX_ERROR;
    }

    j->pos++;
    start = j->pos;

    while (j->pos < j->len) {
        c = j->data[j->pos];

        if (c == '"') {
            out->data = j->data + start;
            out->len = j->pos - start;
            j->pos++;
            return NGX_OK;
        }

        if (c == '\\') {
            j->pos += 2;
            continue;
        }

        j->pos++;
    }

    return NGX_ERROR;
}

//跳过json的值
static ngx_int_t
ngx_ai_disc_skip_value(ngx_ai_disc_json_t *j)
{
    u_char     c;
    ngx_uint_t level;
    ngx_str_t  tmp;

    ngx_ai_disc_skip_ws(j);

    if (j->pos >= j->len) {
        return NGX_ERROR;
    }

    c = j->data[j->pos];

    if (c == '"') {
        return ngx_ai_disc_parse_string(j, &tmp);
    }

    if (c == '{' || c == '[') {
        level = 1;
        j->pos++;

        while (j->pos < j->len) {
            c = j->data[j->pos];

            if (c == '"') {
                if (ngx_ai_disc_parse_string(j, &tmp) != NGX_OK) {
                    return NGX_ERROR;
                }

                continue;
            }

            if (c == '{' || c == '[') {
                level++;
                j->pos++;
                continue;
            }

            if (c == '}' || c == ']') {
                level--;
                j->pos++;

                if (level == 0) {
                    return NGX_OK;
                }

                continue;
            }

            j->pos++;
        }

        return NGX_ERROR;
    }

    if (j->pos + 4 <= j->len
        && ngx_strncmp(j->data + j->pos, "true", 4) == 0)
    {
        j->pos += 4;
        return NGX_OK;
    }

    if (j->pos + 5 <= j->len
        && ngx_strncmp(j->data + j->pos, "false", 5) == 0)
    {
        j->pos += 5;
        return NGX_OK;
    }

    if (j->pos + 4 <= j->len
        && ngx_strncmp(j->data + j->pos, "null", 4) == 0)
    {
        j->pos += 4;
        return NGX_OK;
    }

    if (c == '-' || (c >= '0' && c <= '9')) {
        j->pos++;

        while (j->pos < j->len) {
            c = j->data[j->pos];

            if ((c >= '0' && c <= '9') || c == '.' || c == 'e' || c == 'E'
                || c == '+' || c == '-')
            {
                j->pos++;
                continue;
            }

            break;
        }

        return NGX_OK;
    }

    return NGX_ERROR;
}


static ngx_int_t ngx_ai_disc_glob(const u_char *pat, size_t plen,
    const u_char *s, size_t slen);

//往models添加的模型名
static ngx_int_t
ngx_ai_discovery_add_model(ngx_ai_disc_models_t *models, ngx_str_t *name)
{
    ngx_str_t  *pattern;
    ngx_uint_t  i;
    size_t      off;

    if (name->len == 0 || name->len > 65535) {
        return NGX_OK;
    }

    if (models->exclude) {
        pattern = models->exclude->elts;

        for (i = 0; i < models->exclude->nelts; i++) {
            if (ngx_ai_disc_glob(pattern[i].data, pattern[i].len,
                                 name->data, name->len))
            {
                return NGX_OK;
            }
        }
    }

    /* 去重 */
    off = 0;
    while (off + 2 <= models->len) {
        size_t n = ((size_t) models->data[off] << 8) | models->data[off + 1];//长度,大端
        off += 2;

        if (n > models->len - off) {
            break;
        }

        if (n == name->len
            && ngx_strncmp(models->data + off, name->data, n) == 0)
        {
            return NGX_OK;
        }

        off += n;
    }

    if (models->len + 2 + name->len > models->cap) {
        models->truncated = 1;
        return NGX_OK;
    }

    models->data[models->len++] = (u_char) ((name->len >> 8) & 0xff);
    models->data[models->len++] = (u_char) (name->len & 0xff);
    ngx_memcpy(models->data + models->len, name->data, name->len);
    models->len += name->len;
    models->count++;

    return NGX_OK;
}


/*
 * 跳过当前对象剩余字段并吃掉 '}'。
 * walk() 匹配到目标 key 并处理完其 value 后，需要把所在对象读到结尾，
 * 这样上层数组迭代才能正确看到 ',' 或 ']'。
 */
static ngx_int_t
ngx_ai_disc_skip_object_rest(ngx_ai_disc_json_t *j)
{
    ngx_str_t  key;
    u_char     c;

    for ( ;; ) {
        ngx_ai_disc_skip_ws(j);

        if (j->pos >= j->len) {
            return NGX_ERROR;
        }

        c = j->data[j->pos++];

        if (c == '}') {
            return NGX_OK;
        }

        if (c != ',') {
            return NGX_ERROR;
        }

        ngx_ai_disc_skip_ws(j);

        if (ngx_ai_disc_parse_string(j, &key) != NGX_OK) {
            return NGX_ERROR;
        }

        ngx_ai_disc_skip_ws(j);

        if (j->pos >= j->len || j->data[j->pos] != ':') {
            return NGX_ERROR;
        }

        j->pos++;
        ngx_ai_disc_skip_ws(j);

        if (ngx_ai_disc_skip_value(j) != NGX_OK) {
            return NGX_ERROR;
        }
    }
}

//解析名字到models
static ngx_int_t
ngx_ai_disc_walk(ngx_ai_disc_json_t *j, ngx_ai_disc_seg_t *segs,
    ngx_uint_t nseg, ngx_uint_t idx, ngx_ai_disc_models_t *models)
{
    ngx_str_t   key, value;
    ngx_int_t   rc;
    u_char      c;

    ngx_ai_disc_skip_ws(j);

    if (idx == nseg) {
        if (ngx_ai_disc_parse_string(j, &value) != NGX_OK) {
            return NGX_ERROR;
        }

        return ngx_ai_discovery_add_model(models, &value);
    }

    if (j->pos >= j->len || j->data[j->pos] != '{') {
        return NGX_ERROR;
    }

    j->pos++;
    ngx_ai_disc_skip_ws(j);

    if (j->pos < j->len && j->data[j->pos] == '}') {
        j->pos++;
        return NGX_OK;
    }

    for ( ;; ) {
        ngx_ai_disc_skip_ws(j);

        if (ngx_ai_disc_parse_string(j, &key) != NGX_OK) {
            return NGX_ERROR;
        }

        ngx_ai_disc_skip_ws(j);

        if (j->pos >= j->len || j->data[j->pos] != ':') {
            return NGX_ERROR;
        }

        j->pos++;
        ngx_ai_disc_skip_ws(j);

        if (key.len == segs[idx].name.len
            && ngx_strncmp(key.data, segs[idx].name.data, key.len) == 0)
        {
            //{}
            if (!segs[idx].array) {
                rc = ngx_ai_disc_walk(j, segs, nseg, idx + 1, models);
                if (rc != NGX_OK) {
                    return rc;
                }

                return ngx_ai_disc_skip_object_rest(j);
            }

            //[]
            if (j->pos >= j->len || j->data[j->pos] != '[') {
                return NGX_ERROR;
            }

            j->pos++;
            ngx_ai_disc_skip_ws(j);

            if (j->pos < j->len && j->data[j->pos] == ']') {
                j->pos++;
                return ngx_ai_disc_skip_object_rest(j);
            }

            for ( ;; ) {
                rc = ngx_ai_disc_walk(j, segs, nseg, idx + 1, models);
                if (rc != NGX_OK) {
                    return rc;
                }

                ngx_ai_disc_skip_ws(j);

                if (j->pos >= j->len) {
                    return NGX_ERROR;
                }

                c = j->data[j->pos++];

                if (c == ']') {
                    return ngx_ai_disc_skip_object_rest(j);
                }

                if (c != ',') {
                    return NGX_ERROR;
                }
            }
        }

        if (ngx_ai_disc_skip_value(j) != NGX_OK) {
            return NGX_ERROR;
        }

        ngx_ai_disc_skip_ws(j);

        if (j->pos >= j->len) {
            return NGX_ERROR;
        }

        c = j->data[j->pos++];

        if (c == '}') {
            return NGX_OK;
        }

        if (c != ',') {
            return NGX_ERROR;
        }
    }
}

//解析models_json_path
static ngx_int_t
ngx_ai_discovery_parse_path(ngx_str_t *path, ngx_ai_disc_seg_t *segs,
    ngx_uint_t *nseg)
{
    u_char    *p, *start, *end;
    ngx_uint_t n;

    n = 0;
    p = path->data;
    end = path->data + path->len;

    while (p < end) {
        start = p;

        while (p < end && *p != '.') {
            p++;
        }

        if (n >= 8) {
            return NGX_ERROR;
        }

        segs[n].name.data = start;
        segs[n].name.len = p - start;
        segs[n].array = 0;

        if (segs[n].name.len >= 2
            && segs[n].name.data[segs[n].name.len - 2] == '['
            && segs[n].name.data[segs[n].name.len - 1] == ']')
        {
            segs[n].array = 1;
            segs[n].name.len -= 2;
        }

        if (segs[n].name.len == 0) {
            return NGX_ERROR;
        }

        n++;

        if (p < end) {
            p++;
        }
    }

    if (n == 0) {
        return NGX_ERROR;
    }

    *nseg = n;

    return NGX_OK;
}

//从响应提取模型名
static ngx_int_t
ngx_ai_discovery_parse_models(ngx_ai_discovery_t *st,
    ngx_ai_disc_models_t *models)
{
    ngx_ai_disc_seg_t  segs[8];
    ngx_ai_disc_json_t j;
    ngx_uint_t         nseg;

    if (ngx_ai_discovery_parse_path(&st->provider->models_json_path,
                                    segs, &nseg)
        != NGX_OK)
    {
        return NGX_ERROR;
    }

    if (st->chunked) {
        j.data = st->body->pos;
        j.len = st->body_len;

    } else {
        j.data = st->response->pos + st->header_end;
        j.len = st->response_len - st->header_end;
    }

    j.pos = 0;

    return ngx_ai_disc_walk(&j, segs, nseg, 0, models);
}


//拉取成功
static void
ngx_ai_discovery_succeeded(ngx_ai_discovery_t *st)
{
    ngx_ai_provider_t     *p;
    ngx_ai_models_slot_t  *slot;
    ngx_ai_disc_models_t   models;
    ngx_msec_t             now;

    p = st->provider;
    slot = p->models_slot;

    if (slot == NULL) {
        ngx_ai_discovery_failed(st);
        return;
    }

    ngx_memzero(&models, sizeof(models));
    models.cap = p->models_capacity;
    models.exclude = p->exclude;

    if (models.cap > 0) {
        models.data = ngx_pnalloc(st->tmp_pool, models.cap);
        if (models.data == NULL) {
            ngx_ai_discovery_failed(st);
            return;
        }

        if (ngx_ai_discovery_parse_models(st, &models) != NGX_OK) {
            ngx_ai_discovery_log(st, NGX_LOG_WARN, 0,
                                 "ai_aggregator: invalid discovery JSON for "
                                 "\"%V\"", &p->name);
            ngx_ai_discovery_failed(st);
            return;
        }
    }

    now = ngx_current_msec;

    /* seqlock 发布；inflight 保证只有一个 worker 写 */
    slot->seq++;
    ngx_memory_barrier();

    if (models.len > 0) {
        ngx_memcpy((u_char *) slot + sizeof(ngx_ai_models_slot_t),
                   models.data, models.len);
    }

    slot->count = models.count;
    slot->data_len = models.len;
    slot->last_success = now;
    slot->last_attempt = now;
    slot->state = NGX_AI_MODELS_OK;

    ngx_memory_barrier();
    slot->seq++;

    if (models.truncated) {
        ngx_ai_discovery_log(st, NGX_LOG_WARN, 0,
                             "ai_aggregator: discovery models truncated for "
                             "\"%V\"", &p->name);
    }

    ngx_ai_discovery_close(st);
    ngx_ai_discovery_release(st);

    ngx_ai_discovery_schedule(st, p->refresh_interval);
}

//拉取失败,关闭ngx_ai_discovery_t并重新添加定时器
static void
ngx_ai_discovery_failed(ngx_ai_discovery_t *st)
{
    ngx_ai_models_slot_t  *slot;

    slot = st->provider->models_slot;

    if (slot != NULL) {
        slot->last_attempt = ngx_current_msec;

        if (slot->last_success == 0) {
            slot->state = NGX_AI_MODELS_FAIL;
        }
    }

    ngx_ai_discovery_close(st);
    ngx_ai_discovery_release(st);

    if (st->retries < (ngx_uint_t) st->provider->fetch_retries) {
        st->retries++;
        st->retry_pending = 1;
        ngx_ai_discovery_schedule(st, 1000);

    } else {
        st->retry_pending = 0;
        ngx_ai_discovery_schedule(st, st->provider->refresh_interval);
    }
}

//关闭ngx_ai_discovery_t
static void
ngx_ai_discovery_close(ngx_ai_discovery_t *st)
{
#if (NGX_HTTP_SSL)
    if (st->ssl != NULL) {
        SSL_shutdown(st->ssl);
        SSL_free(st->ssl);
        st->ssl = NULL;
    }
#endif

    if (st->resolve != NULL) {
        ngx_resolve_name_done(st->resolve);
        st->resolve = NULL;
    }

    if (st->connection != NULL) {
        ngx_close_connection(st->connection);
        st->connection = NULL;
    }

    if (st->tmp_pool != NULL) {
        ngx_destroy_pool(st->tmp_pool);
        st->tmp_pool = NULL;
    }
}


//检查s是否匹配pat,支持 ? 和 * 两种通配符
static ngx_int_t
ngx_ai_disc_glob(const u_char *pat, size_t plen, const u_char *s, size_t slen)
{
    size_t   pi, si, star, ss;

    pi = 0;
    si = 0;
    star = (size_t) -1;
    ss = 0;

    while (si < slen) {
        if (pi < plen && (pat[pi] == '?' || pat[pi] == s[si])) {
            pi++;
            si++;

        } else if (pi < plen && pat[pi] == '*') {
            star = pi++;
            ss = si;

        } else if (star != (size_t) -1) {
            pi = star + 1;
            si = ++ss;

        } else {
            return 0;
        }
    }

    while (pi < plen && pat[pi] == '*') {
        pi++;
    }

    return pi == plen;
}


/*
 * 限速输出发现日志。
 *
 * 同一 provider 每 NGX_AI_DISCOVERY_LOG_INTERVAL 最多输出一条；被压掉的
 * 条数累积到下一次输出时一并汇报。st 是 worker 私有状态，无需加锁。
 */
static void
ngx_ai_discovery_log(ngx_ai_discovery_t *st, ngx_uint_t level,
    ngx_err_t err, const char *fmt, ...)
{
    u_char      msg[1024];  /* 格式化后的消息 */
    u_char     *last;       /* 写指针 */
    va_list     args;       /* 可变参数 */
    ngx_msec_t  now;        /* 当前毫秒时间 */
    ngx_uint_t  suppressed; /* 上次输出后压掉的条数 */

    now = ngx_current_msec;

    if (st->log_last != 0
        && (ngx_msec_int_t) (now - st->log_last)
           < (ngx_msec_int_t) NGX_AI_DISCOVERY_LOG_INTERVAL)
    {
        st->log_suppressed++;
        return;
    }

    suppressed = st->log_suppressed;
    st->log_suppressed = 0;
    st->log_last = now;

    if (suppressed > 0) {
        ngx_log_error(level, st->log, 0,
                      "ai_aggregator: discovery: %ui message(s) suppressed "
                      "for \"%V\"", suppressed, &st->provider->name);
    }

    va_start(args, fmt);
    last = ngx_vslprintf(msg, msg + sizeof(msg) - 1, fmt, args);
    va_end(args);

    *last = '\0';

    ngx_log_error(level, st->log, err, "%s", msg);
}


/*
 * 把 provider 最新发现快照里的模型名复制到 names。
 *
 * 与请求路径的读取方式一致：seqlock 拷贝整段名字池后校验前后 seq，
 * 最多试 3 次；拿不到稳定快照就跳过（names 保持不变），绝不阻塞。
 * 每个名字指向 pool 里的拷贝。返回 NGX_ERROR 仅表示内存不足。
 */
ngx_int_t
ngx_ai_discovery_names(ngx_pool_t *pool, ngx_ai_provider_t *p,
    ngx_array_t *names)
{
    ngx_ai_models_slot_t  *slot;     /* provider 的快照 slot */
    ngx_atomic_t           seq1, seq2; /* 读写前后的 seqlock */
    u_char                *data;     /* 名字池 */
    u_char                *copy;     /* 本次读取的名字池快照 */
    size_t                 data_len; /* 名字池长度 */
    size_t                 off;      /* 名字池偏移 */
    ngx_uint_t             count;    /* 模型数量 */
    ngx_uint_t             name_len; /* 当前名字长度 */
    ngx_uint_t             j;        /* 模型下标 */
    ngx_uint_t             attempt;  /* 重试次数 */
    ngx_str_t             *n;        /* 新加入的名字 */

    slot = p->models_slot;

    if (slot == NULL || slot->last_success == 0) {
        return NGX_OK;
    }

    for (attempt = 0; attempt < 3; attempt++) {
        seq1 = slot->seq;

        if (seq1 & 1) {
            continue;
        }

        ngx_memory_barrier();

        data_len = (size_t) slot->data_len;
        count = (ngx_uint_t) slot->count;

        if (data_len > p->models_capacity) {
            continue;
        }

        if (data_len == 0) {
            return NGX_OK;
        }

        data = (u_char *) slot + sizeof(ngx_ai_models_slot_t);
        copy = ngx_pnalloc(pool, data_len);
        if (copy == NULL) {
            return NGX_ERROR;
        }

        ngx_memcpy(copy, data, data_len);

        ngx_memory_barrier();
        seq2 = slot->seq;

        if (seq1 != seq2) {
            continue;
        }

        /* 拷贝区布局：name_len|name|name_len|name...（u16 大端长度） */
        off = 0;

        for (j = 0; j < count && off + 2 <= data_len; j++) {
            name_len = ((ngx_uint_t) copy[off] << 8) | copy[off + 1];
            off += 2;

            if (name_len > data_len - off) {
                break;
            }

            n = ngx_array_push(names);
            if (n == NULL) {
                return NGX_ERROR;
            }

            n->data = copy + off;
            n->len = name_len;
            off += name_len;
        }

        return NGX_OK;
    }

    return NGX_OK;
}


/*
 * 返回发现快照的派生状态。
 *
 * slot->state 只记录写入侧结论（INIT/OK/FAIL）；STALE 由读取侧按
 * last_success 与 stale_ttl 判定，这样即使 refresh_interval 很长或为 0，
 * 状态也能随时间演进。stale_ttl 为 0 表示不判 stale。
 */
ngx_uint_t
ngx_ai_discovery_state(ngx_ai_provider_t *p)
{
    ngx_ai_models_slot_t  *slot;  /* provider 的快照 slot */
    ngx_msec_t             now;   /* 当前毫秒时间 */

    slot = p->models_slot;

    if (slot == NULL) {
        return NGX_AI_MODELS_INIT;
    }

    if (slot->last_success == 0) {
        return (slot->state == NGX_AI_MODELS_FAIL)
               ? NGX_AI_MODELS_FAIL : NGX_AI_MODELS_INIT;
    }

    if (p->stale_ttl > 0) {
        now = ngx_current_msec;

        if ((ngx_msec_int_t) (now - (ngx_msec_t) slot->last_success)
            > (ngx_msec_int_t) p->stale_ttl)
        {
            return NGX_AI_MODELS_STALE;
        }
    }

    return NGX_AI_MODELS_OK;
}
