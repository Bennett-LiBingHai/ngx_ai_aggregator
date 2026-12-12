#!/usr/bin/env python3
"""
Integration test harness for ngx_ai_aggregator_module.

Only the Python standard library is used.

Default run (skeleton):
    python3 tests/run_tests.py --nginx /path/to/objs/nginx

Enable feature groups as milestones land:
    --features upstream              non-stream passthrough (M0)
    --features upstream,auth         + header stripping / key injection
    --features upstream,routing      + alias routing / unknown model
    --features upstream,models       + /v1/models
    --features upstream,stream       + SSE

If the given nginx binary does not have the module compiled in, pass a
dynamic module instead:
    python3 tests/run_tests.py --nginx /path/to/nginx \
        --module-so /path/to/ngx_ai_aggregator_module.so
"""

import argparse
import http.client
import json
from datetime import datetime, timedelta, timezone
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path


HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

import mock_upstream  # noqa: E402


NGINX_BIN = None
MODULE_SO = None
WORKDIR = None
FEATURES = set()
KEEP = False

MOCK = None
BAD_MOCK = None
TLS_MOCK = None
NGINX_PORT = None
NGINX_PROC = None
CLIENT_PORT = None
CLIENT_NGINX_PROC = None
UPSTREAM_READY = False
TLS_READY = False
NGINX_HAS_SSL = False
TLS_PORT = None
TLS_CA = None
TLS_OTHER_CA = None


# --------------------------------------------------------------------- utils

def _load_module_line():
    return "load_module %s;\n" % MODULE_SO if MODULE_SO else ""


def free_port():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]
    finally:
        s.close()


def tail_log(path, lines=40):
    try:
        text = Path(path).read_text(errors="replace")
    except OSError:
        return "<no log>"
    return "\n".join(text.splitlines()[-lines:])


def http_request(method, path, body=None, headers=None, timeout=10, port=None):
    data = None
    if body is not None:
        data = json.dumps(body).encode() if isinstance(body, (dict, list)) else body

    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)

    conn = http.client.HTTPConnection("127.0.0.1", port or NGINX_PORT,
                                      timeout=timeout)
    try:
        conn.request(method, path, body=data, headers=hdrs)
        resp = conn.getresponse()
        raw = resp.read()
        return resp.status, dict(resp.getheaders()), raw
    finally:
        conn.close()


def open_stream(path, body, headers=None, timeout=30, port=None):
    data = json.dumps(body).encode()
    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)

    conn = http.client.HTTPConnection("127.0.0.1", port or NGINX_PORT,
                                      timeout=timeout)
    conn.request("POST", path, body=data, headers=hdrs)
    resp = conn.getresponse()
    return conn, resp


def mock_requests():
    return MOCK.state.snapshot()


def reset_mock():
    with MOCK.state.lock:
        MOCK.state.requests.clear()


def _mock_header(obj, name):
    headers = obj.get("_mock", {}).get("headers", {})
    for key, value in headers.items():
        if key.lower() == name.lower():
            return value
    return None


def header_value(headers, name):
    """大小写不敏感地取响应头。"""
    for key, value in headers.items():
        if key.lower() == name.lower():
            return value
    return None


def nginx_has_ssl():
    """检查 nginx 是否带 --with-http_ssl_module。"""
    try:
        proc = subprocess.run([NGINX_BIN, "-V"], capture_output=True,
                              text=True, timeout=10)
    except Exception:
        return False

    text = (proc.stdout or "") + (proc.stderr or "")
    return "--with-http_ssl_module" in text


def _openssl(args):
    subprocess.run(["openssl"] + args, check=True, capture_output=True,
                   text=True, timeout=30)


def _make_tls_certs():
    """
    生成测试用 CA、server 证书和一个不相关的 CA。

    用 openssl ca 而不是 req -x509，是为了把 notBefore 放到一天前；
    WSL2 时钟偶尔回跳时，req -x509 的 notBefore=now 会让紧随其后的
    TLS 握手报 CERT_NOT_YET_VALID。
    """
    ca_key = Path(WORKDIR) / "ca.key"
    ca_crt = Path(WORKDIR) / "ca.crt"
    ca_csr = Path(WORKDIR) / "ca.csr"
    srv_key = Path(WORKDIR) / "server.key"
    srv_csr = Path(WORKDIR) / "server.csr"
    srv_crt = Path(WORKDIR) / "server.crt"
    other_key = Path(WORKDIR) / "other_ca.key"
    other_crt = Path(WORKDIR) / "other_ca.crt"

    ca_db = Path(WORKDIR) / "ca_db"
    (ca_db / "newcerts").mkdir(parents=True, exist_ok=True)
    (ca_db / "index.txt").write_text("")
    (ca_db / "serial").write_text("1000\n")

    now = datetime.now(timezone.utc)
    start = (now - timedelta(days=1)).strftime("%y%m%d%H%M%SZ")
    end = (now + timedelta(days=2)).strftime("%y%m%d%H%M%SZ")

    ca_conf = Path(WORKDIR) / "ca.conf"
    ca_conf.write_text(f"""
[ ca ]
default_ca = CA_default

[ CA_default ]
dir = {WORKDIR}
database = $dir/ca_db/index.txt
new_certs_dir = $dir/ca_db/newcerts
serial = $dir/ca_db/serial
default_md = sha256
policy = policy_any

[ policy_any ]
commonName = optional
organizationName = optional

[ v3_ca ]
basicConstraints = critical,CA:true
keyUsage = critical,keyCertSign,cRLSign
subjectKeyIdentifier = hash

[ server_ext ]
basicConstraints = critical,CA:false
keyUsage = critical,digitalSignature,keyEncipherment
extendedKeyUsage = serverAuth
subjectAltName = DNS:localhost,IP:127.0.0.1
""")

    _openssl(["req", "-newkey", "rsa:2048", "-nodes",
              "-keyout", str(ca_key), "-out", str(ca_csr),
              "-subj", "/CN=AI Test CA"])

    _openssl(["ca", "-selfsign", "-batch", "-notext",
              "-config", str(ca_conf), "-keyfile", str(ca_key),
              "-in", str(ca_csr), "-out", str(ca_crt),
              "-startdate", start, "-enddate", end,
              "-extensions", "v3_ca"])

    _openssl(["req", "-newkey", "rsa:2048", "-nodes",
              "-keyout", str(srv_key), "-out", str(srv_csr),
              "-subj", "/CN=localhost"])

    _openssl(["ca", "-batch", "-notext", "-config", str(ca_conf),
              "-cert", str(ca_crt), "-keyfile", str(ca_key),
              "-in", str(srv_csr), "-out", str(srv_crt),
              "-startdate", start, "-enddate", end,
              "-extensions", "server_ext"])

    # 只用于“错误 CA”测试，不需要被信任
    _openssl(["req", "-x509", "-newkey", "rsa:2048", "-nodes",
              "-keyout", str(other_key), "-out", str(other_crt),
              "-days", "2", "-subj", "/CN=Other CA"])

    return str(srv_crt), str(srv_key), str(ca_crt), str(other_crt)


def _main_config(mock_port, bad_port, nginx_port):
    tls_upstreams = ""
    tls_locations = ""

    if TLS_READY:
        tls_upstreams = f"""
    ai_upstream tls_mock {{
        addr            https://127.0.0.1:{TLS_PORT};
        format          openai;
        key_ref         mock_key;
        ssl_verify      on;
        ssl_ca_file     {TLS_CA};
        ssl_server_name localhost;
        models          gpt-4o;

        models_discovery on;
        models_path      /v1/models;
        models_json_path 'data[].id';
    }}

    ai_upstream tls_noverify {{
        addr            https://127.0.0.1:{TLS_PORT};
        format          openai;
        key_ref         mock_key;
        ssl_verify      off;
        ssl_ca_file     {TLS_CA};
        ssl_server_name localhost;
        models          gpt-4o;
    }}

    ai_upstream tls_badca {{
        addr            https://127.0.0.1:{TLS_PORT};
        format          openai;
        key_ref         mock_key;
        ssl_verify      on;
        ssl_ca_file     {TLS_OTHER_CA};
        ssl_server_name localhost;
        models          gpt-4o;
    }}

    ai_upstream tls_badsni {{
        addr            https://127.0.0.1:{TLS_PORT};
        format          openai;
        key_ref         mock_key;
        ssl_verify      on;
        ssl_ca_file     {TLS_CA};
        ssl_server_name wrong.example;
        models          gpt-4o;
    }}
"""

        tls_locations = """
        location /tls/ {
            ai_aggregator           on;
            ai_aggregator_prefix    /tls/v1/;
            ai_aggregator_upstreams tls_mock;
        }

        location /tls-noverify/ {
            ai_aggregator           on;
            ai_aggregator_prefix    /tls-noverify/v1/;
            ai_aggregator_upstreams tls_noverify;
        }

        location /tls-badca/ {
            ai_aggregator           on;
            ai_aggregator_prefix    /tls-badca/v1/;
            ai_aggregator_upstreams tls_badca;
        }

        location /tls-badsni/ {
            ai_aggregator           on;
            ai_aggregator_prefix    /tls-badsni/v1/;
            ai_aggregator_upstreams tls_badsni;
        }
"""

    return _load_module_line() + f"""daemon off;
worker_processes 1;
error_log {WORKDIR}/error.log notice;
pid {WORKDIR}/nginx.pid;

events {{
    worker_connections 128;
}}

http {{
    access_log {WORKDIR}/access.log;
    log_format ai_vars '$ai_provider|$ai_model|$ai_upstream_model'
                       '|$ai_stream|$ai_status|$ai_ttfb'
                       '|$ai_usage_input_tokens|$ai_usage_output_tokens'
                       '|$ai_usage_source|$ai_request_bytes'
                       '|$ai_response_bytes';

    client_body_temp_path {WORKDIR}/client_body_temp;
    proxy_temp_path       {WORKDIR}/proxy_temp;
    fastcgi_temp_path     {WORKDIR}/fastcgi_temp;
    uwsgi_temp_path       {WORKDIR}/uwsgi_temp;
    scgi_temp_path        {WORKDIR}/scgi_temp;

    ai_key_file             {WORKDIR}/ai_keys.conf;
    ai_request_max_json     8m;
    ai_usage_tracking       on;
    ai_upstream_max_response 64k;
    ai_upstream_max_fails   2;
    ai_upstream_fail_timeout 10s;

    ai_models_cache_zone     ai_models;

    ai_upstream mock {{
        addr    http://127.0.0.1:{mock_port};
        format  openai;
        key_ref mock_key;
        weight  2;
        models  gpt-4o gpt-4o-mini gpt-4o-alias=gpt-4o
                short-alias=gpt-4o-2024-08-06;

        models_discovery on;
        models_path      /v1/models;
        models_json_path 'data[].id';
    }}

    ai_upstream mock_b {{
        addr    http://127.0.0.1:{mock_port};
        format  openai;
        key_ref mock_key;
        weight  1;
        models  gpt-4o;
    }}

    ai_upstream bad_mock {{
        addr    http://127.0.0.1:{bad_port};
        format  openai;
        key_ref mock_key;
        weight  1;
        models  gpt-4o;
    }}

    ai_upstream chunked_mock {{
        addr    http://127.0.0.1:{mock_port};
        format  openai;
        key_ref mock_key;
        weight  1;

        models_discovery on;
        models_path      "/v1/models?chunked=1";
        models_json_path 'data[].id';
    }}

    ai_upstream expose_mock {{
        addr    http://127.0.0.1:{mock_port};
        format  openai;
        key_ref mock_key;
        weight  1;
        models  gpt-4o;

        models_discovery on;
        models_path      /v1/models;
        models_json_path 'data[].id';
        models_auto_expose on;
    }}

    ai_upstream stale_mock {{
        addr    http://127.0.0.1:{mock_port};
        format  openai;
        key_ref mock_key;
        weight  1;

        models_discovery on;
        models_path      /v1/models;
        models_json_path 'data[].id';
        models_refresh_interval 0;
        models_stale_ttl 100ms;
    }}
{tls_upstreams}
    server {{
        listen 127.0.0.1:{nginx_port};

        location /ai/ {{
            ai_aggregator           on;
            ai_aggregator_prefix    /ai/v1/;
            ai_aggregator_upstreams mock mock_b;
            client_max_body_size    8m;
        }}

        location /eject/ {{
            ai_aggregator           on;
            ai_aggregator_prefix    /eject/v1/;
            ai_aggregator_upstreams mock bad_mock;
            client_max_body_size    8m;
        }}

        location /dead/ {{
            ai_aggregator           on;
            ai_aggregator_prefix    /dead/v1/;
            ai_aggregator_upstreams bad_mock;
            client_max_body_size    8m;
        }}

        location /chunked/ {{
            ai_aggregator           on;
            ai_aggregator_prefix    /chunked/v1/;
            ai_aggregator_upstreams chunked_mock;
            client_max_body_size    8m;
        }}

        location /expose/ {{
            ai_aggregator           on;
            ai_aggregator_prefix    /expose/v1/;
            ai_aggregator_upstreams expose_mock;
            client_max_body_size    8m;
        }}

        location /stale/ {{
            ai_aggregator           on;
            ai_aggregator_prefix    /stale/v1/;
            ai_aggregator_upstreams stale_mock;
            client_max_body_size    8m;
        }}

        location /vars/ {{
            ai_aggregator           on;
            ai_aggregator_prefix    /vars/v1/;
            ai_aggregator_upstreams mock;
            client_max_body_size    8m;
            access_log              {WORKDIR}/access_vars.log ai_vars;
        }}
{tls_locations}
        location = /health {{
            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    on;
            ai_aggregator_upstreams mock;
        }}

        location = /healthz {{
            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    on;
            ai_aggregator_upstreams mock;
        }}

        location = /metrics {{
            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    off;
            ai_aggregator_metrics   on;
            ai_aggregator_upstreams mock;
        }}

        location /admin/ {{
            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    off;
            ai_aggregator_admin     on;
            ai_aggregator_upstreams mock;
        }}
    }}

    server {{
        listen 127.0.0.1:{nginx_port};
        server_name stale.test;

        location = /healthz {{
            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    on;
            ai_aggregator_upstreams stale_mock;
        }}
    }}

    server {{
        listen 127.0.0.1:{nginx_port};
        server_name lonely.test;

        location = /healthz {{
            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    on;
        }}
    }}

    server {{
        listen 127.0.0.1:{nginx_port};
        server_name eject.test;

        location = /healthz {{
            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    on;
            ai_aggregator_upstreams bad_mock;
        }}
    }}
}}
"""


def _client_auth_config(mock_port, nginx_port):
    """客户端鉴权专用实例：配置 ai_client_key_file，正常 API 面需要 key。"""
    return _load_module_line() + f"""daemon off;
worker_processes 1;
error_log {WORKDIR}/client-error.log notice;
pid {WORKDIR}/client-nginx.pid;

events {{
    worker_connections 64;
}}

http {{
    access_log {WORKDIR}/client-access.log;
    log_format client_vars '$ai_client|$ai_model|$ai_status';

    ai_key_file        {WORKDIR}/ai_keys.conf;
    ai_client_key_file {WORKDIR}/ai_clients.conf;

    ai_upstream mock {{
        addr    http://127.0.0.1:{mock_port};
        format  openai;
        key_ref mock_key;
        models  gpt-4o gpt-4o-mini short-alias=gpt-4o-2024-08-06;
    }}

    ai_upstream other {{
        addr    http://127.0.0.1:{mock_port};
        format  openai;
        key_ref mock_key;
        models  other-only;
    }}

    server {{
        listen 127.0.0.1:{nginx_port};

        location /ai/ {{
            ai_aggregator           on;
            ai_aggregator_prefix    /ai/v1/;
            ai_aggregator_upstreams mock other;
            client_max_body_size    1m;
            access_log              {WORKDIR}/client-ai-access.log client_vars;
        }}

        location = /health {{
            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    on;
            ai_aggregator_upstreams mock;
        }}

        location = /metrics {{
            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    off;
            ai_aggregator_metrics   on;
            ai_aggregator_upstreams mock;
        }}

        location /admin/ {{
            ai_aggregator           on;
            ai_aggregator_api       off;
            ai_aggregator_health    off;
            ai_aggregator_admin     on;
            ai_aggregator_upstreams mock;
        }}
    }}
}}
"""


def _bad_config(body):
    return _load_module_line() + f"""daemon off;
worker_processes 1;
error_log stderr notice;
pid {WORKDIR}/bad.pid;

events {{
    worker_connections 32;
}}

http {{
    ai_key_file {WORKDIR}/ai_keys.conf;

{body}
}}
"""


def run_nginx_test(name, config_text):
    path = Path(WORKDIR) / ("check-%s.conf" % name)
    path.write_text(config_text)
    (Path(WORKDIR) / "logs").mkdir(exist_ok=True)
    return subprocess.run(
        [NGINX_BIN, "-t", "-p", str(WORKDIR) + "/", "-c", str(path)],
        capture_output=True, text=True, timeout=30,
    )


def _wait_ready(timeout=10, proc=None, port=None):
    proc = proc or NGINX_PROC
    deadline = time.monotonic() + timeout
    last = None

    while time.monotonic() < deadline:
        if proc.poll() is not None:
            out = proc.stdout.read() if proc.stdout else ""
            raise RuntimeError(
                "nginx exited with %s\nstdout/stderr:\n%s\nerror.log:\n%s"
                % (proc.returncode, out, tail_log(Path(WORKDIR) / "error.log"))
            )

        try:
            status, _, _ = http_request("GET", "/health", timeout=1, port=port)
            if status == 200:
                return
        except Exception as exc:  # noqa: BLE001
            last = exc

        time.sleep(0.1)

    raise RuntimeError(
        "nginx did not become ready: %r\nerror.log:\n%s"
        % (last, tail_log(Path(WORKDIR) / "error.log"))
    )


def _probe_upstream():
    try:
        status, _, raw = http_request(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o", "messages": [{"role": "user", "content": "hi"}]},
            timeout=10,
        )
    except Exception:  # noqa: BLE001
        return False

    if status == 200:
        return True

    try:
        code = json.loads(raw).get("error", {}).get("code")
    except Exception:  # noqa: BLE001
        code = None

    return status != 501 and code not in ("not_implemented", "not_found")


def default_nginx():
    candidates = [
        os.environ.get("NGINX_BIN"),
        "/tmp/nginx-ai-build/objs/nginx",
        str(HERE.parents[2] / "objs" / "nginx"),
    ]
    for candidate in candidates:
        if candidate and Path(candidate).is_file() and os.access(candidate, os.X_OK):
            return candidate
    raise SystemExit("nginx binary not found; pass --nginx or set NGINX_BIN")


# ------------------------------------------------------------------- fixtures

def setUpModule():
    global MOCK, BAD_MOCK, TLS_MOCK, NGINX_PORT, NGINX_PROC
    global UPSTREAM_READY, TLS_READY, NGINX_HAS_SSL, TLS_PORT, TLS_CA, TLS_OTHER_CA
    global CLIENT_PORT, CLIENT_NGINX_PROC

    if not NGINX_BIN or not Path(NGINX_BIN).is_file():
        raise RuntimeError("nginx binary not found: %r" % NGINX_BIN)

    NGINX_HAS_SSL = nginx_has_ssl()

    key_file = Path(WORKDIR) / "ai_keys.conf"
    key_file.write_text("mock_key test-upstream-secret\n")
    key_file.chmod(0o600)

    MOCK = mock_upstream.start_mock()
    mock_port = MOCK.server_address[1]

    # 固定返回 503 的 mock，用于被动摘除测试
    BAD_MOCK = mock_upstream.start_mock(default_mode="fail")
    bad_port = BAD_MOCK.server_address[1]

    # TLS mock 只在 SSL 构建 + --features tls 时启动
    if "tls" in FEATURES:
        if NGINX_HAS_SSL and shutil.which("openssl"):
            srv_crt, srv_key, TLS_CA, TLS_OTHER_CA = _make_tls_certs()
            TLS_MOCK = mock_upstream.start_tls_mock("127.0.0.1", srv_crt, srv_key)
            TLS_PORT = TLS_MOCK.server_address[1]
            TLS_READY = True
        else:
            TLS_READY = False

    NGINX_PORT = free_port()

    config = Path(WORKDIR) / "nginx.conf"
    config.write_text(_main_config(mock_port, bad_port, NGINX_PORT))

    check = run_nginx_test("main", config.read_text())
    if check.returncode != 0:
        raise RuntimeError(
            "nginx -t failed\n%s\n%s"
            % (check.stdout or "", check.stderr or "")
        )

    NGINX_PROC = subprocess.Popen(
        [NGINX_BIN, "-p", str(WORKDIR) + "/", "-c", str(config)],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
    )

    _wait_ready()
    UPSTREAM_READY = _probe_upstream()

    # 客户端鉴权需要单独的实例：ai_client_key_file 是 http 级指令，
    # 放到主实例上会让所有既有用例都要求 key。
    if "client_auth" in FEATURES:
        clients = Path(WORKDIR) / "ai_clients.conf"
        clients.write_text(
            "alice alice-secret allow_upstreams=mock "
            "allow_models=gpt-4o,gpt-4o-mini,other-only scope=api,metrics\n"
            "bob bob-secret\n"
            "carol carol-secret scope=admin\n"
        )
        clients.chmod(0o600)

        CLIENT_PORT = free_port()
        cconfig = Path(WORKDIR) / "client-nginx.conf"
        cconfig.write_text(_client_auth_config(mock_port, CLIENT_PORT))

        check = run_nginx_test("client", cconfig.read_text())
        if check.returncode != 0:
            raise RuntimeError(
                "nginx -t (client auth) failed\n%s\n%s"
                % (check.stdout or "", check.stderr or "")
            )

        CLIENT_NGINX_PROC = subprocess.Popen(
            [NGINX_BIN, "-p", str(WORKDIR) + "/", "-c", str(cconfig)],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
        )
        _wait_ready(proc=CLIENT_NGINX_PROC, port=CLIENT_PORT)

    print(
        "\nharness: nginx=%s ssl=%s mock=127.0.0.1:%d bad_mock=127.0.0.1:%d "
        "features=%s upstream_ready=%s tls_ready=%s"
        % (NGINX_BIN, NGINX_HAS_SSL, mock_port, bad_port,
           ",".join(sorted(FEATURES)) or "-", UPSTREAM_READY, TLS_READY),
        flush=True,
    )


def tearDownModule():
    global NGINX_PROC, MOCK, BAD_MOCK, TLS_MOCK, CLIENT_NGINX_PROC

    for proc in (NGINX_PROC, CLIENT_NGINX_PROC):
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)

    if MOCK is not None:
        MOCK.shutdown()
        MOCK.server_close()

    if BAD_MOCK is not None:
        BAD_MOCK.shutdown()
        BAD_MOCK.server_close()

    if TLS_MOCK is not None:
        TLS_MOCK.shutdown()
        TLS_MOCK.server_close()


# --------------------------------------------------------------------- tests

class FeatureTest(unittest.TestCase):
    feature = None

    def setUp(self):
        if self.feature and self.feature not in FEATURES:
            self.skipTest("enable with --features %s" % self.feature)
        if self.feature and not UPSTREAM_READY:
            self.skipTest("upstream passthrough not ready")
        if self.feature == "tls" and not TLS_READY:
            self.skipTest("TLS mock/build not ready")


class ConfigValidationTests(unittest.TestCase):
    valid_provider = (
        "ai_upstream p { addr http://127.0.0.1:1; format openai; }"
    )
    server = (
        "server { listen 127.0.0.1:18081; "
        "location / { ai_aggregator on; ai_aggregator_upstreams p; } }"
    )

    def assert_bad(self, name, body, needle):
        result = run_nginx_test(name, _bad_config(body))
        output = (result.stdout or "") + (result.stderr or "")
        self.assertNotEqual(result.returncode, 0, output)
        self.assertIn(needle, output, output)

    def test_unknown_provider(self):
        self.assert_bad(
            "unknown-provider",
            self.valid_provider + (
                "server { listen 127.0.0.1:18081; "
                "location / { ai_aggregator on; "
                "ai_aggregator_upstreams nope; } }"
            ),
            'unknown ai_upstream "nope"',
        )

    def _clients_file(self, name, text, mode=0o600):
        path = Path(WORKDIR) / name
        path.write_text(text)
        path.chmod(mode)
        return path

    def test_client_unknown_upstream(self):
        path = self._clients_file(
            "bad_clients_up.conf", "alice k allow_upstreams=nope\n")
        self.assert_bad(
            "client-unknown-upstream",
            self.valid_provider
            + f"ai_client_key_file {path}; " + self.server,
            'unknown ai_upstream "nope"',
        )

    def test_client_open_permissions(self):
        path = self._clients_file(
            "bad_clients_perm.conf", "alice k\n", mode=0o644)
        self.assert_bad(
            "client-open-permissions",
            self.valid_provider
            + f"ai_client_key_file {path}; " + self.server,
            "permissions must not allow group/other access",
        )

    def test_client_duplicate_key(self):
        path = self._clients_file(
            "bad_clients_dup.conf", "alice k\nbob k\n")
        self.assert_bad(
            "client-duplicate-key",
            self.valid_provider
            + f"ai_client_key_file {path}; " + self.server,
            "duplicate key",
        )

    def test_client_unknown_scope(self):
        path = self._clients_file(
            "bad_clients_scope.conf", "alice k scope=api,bogus\n")
        self.assert_bad(
            "client-unknown-scope",
            self.valid_provider
            + f"ai_client_key_file {path}; " + self.server,
            'unknown scope "bogus"',
        )

    def test_api_requires_upstreams(self):
        self.assert_bad(
            "api-no-upstreams",
            self.valid_provider + (
                "server { listen 127.0.0.1:18081; "
                "location / { ai_aggregator on; } }"
            ),
            "ai_aggregator_upstreams is empty",
        )

    def test_key_and_key_ref(self):
        self.assert_bad(
            "key-and-key-ref",
            "ai_upstream p { addr http://127.0.0.1:1; format openai; "
            "key a; key_ref b; }" + self.server,
            "key and key_ref are mutually exclusive",
        )

    def test_invalid_format(self):
        self.assert_bad(
            "invalid-format",
            "ai_upstream p { addr http://127.0.0.1:1; format anthropic; }"
            + self.server,
            'invalid value "anthropic"',
        )

    def test_nested_location(self):
        self.assert_bad(
            "nested-location",
            self.valid_provider + (
                "server { listen 127.0.0.1:18081; "
                "location / { ai_aggregator on; "
                "ai_aggregator_upstreams p; location /x { } } }"
            ),
            "leaf location",
        )

    def test_duplicate_provider(self):
        self.assert_bad(
            "duplicate-provider",
            "ai_upstream p { addr http://127.0.0.1:1; format openai; }"
            "ai_upstream p { addr http://127.0.0.1:2; format openai; }"
            + self.server,
            'duplicate ai_upstream "p"',
        )

    def test_discovery_requires_zone(self):
        self.assert_bad(
            "discovery-no-zone",
            "ai_models_discovery on;"
            "ai_upstream p { addr http://127.0.0.1:1; format openai; "
            "models_discovery on; }" + self.server,
            "ai_models_cache_zone",
        )

    def test_models_cache_zone_default_size(self):
        result = run_nginx_test(
            "zone-default",
            _bad_config(
                "ai_models_cache_zone z;"
                "ai_upstream p { addr http://127.0.0.1:1; format openai; "
                "models_discovery on; }" + self.server))
        output = (result.stdout or "") + (result.stderr or "")
        self.assertEqual(result.returncode, 0, output)

    def test_models_cache_zone_explicit_size(self):
        result = run_nginx_test(
            "zone-explicit",
            _bad_config(
                "ai_models_cache_zone z 2m;"
                "ai_upstream p { addr http://127.0.0.1:1; format openai; "
                "models_discovery on; }" + self.server))
        output = (result.stdout or "") + (result.stderr or "")
        self.assertEqual(result.returncode, 0, output)

    def test_models_cache_zone_invalid_size(self):
        self.assert_bad(
            "zone-bad-size",
            "ai_models_cache_zone z nope;"
            "ai_upstream p { addr http://127.0.0.1:1; format openai; "
            "models_discovery on; }" + self.server,
            "invalid size",
        )

    def test_bad_prefix(self):
        self.assert_bad(
            "bad-prefix",
            self.valid_provider + (
                "server { listen 127.0.0.1:18081; location / { "
                "ai_aggregator on; ai_aggregator_prefix /v1; "
                "ai_aggregator_upstreams p; } }"
            ),
            "ai_aggregator_prefix must start and end",
        )

    def test_bad_weight(self):
        self.assert_bad(
            "bad-weight",
            "ai_upstream p { addr http://127.0.0.1:1; format openai; "
            "weight 0; }" + self.server,
            "weight must be in 1..10000",
        )

    def test_bad_max_fails(self):
        self.assert_bad(
            "bad-max-fails",
            "ai_upstream_max_fails 0;" + self.valid_provider + self.server,
            "ai_upstream_max_fails must be >= 1",
        )

    def test_https_requires_ssl_build(self):
        if NGINX_HAS_SSL:
            self.skipTest("nginx built with --with-http_ssl_module")

        self.assert_bad(
            "https-no-ssl",
            "ai_upstream p { addr https://127.0.0.1:443; format openai; }"
            + self.server,
            "requires nginx built with --with-http_ssl_module",
        )

    def test_bad_base_path(self):
        self.assert_bad(
            "bad-base-path",
            "ai_upstream p { addr http://127.0.0.1:1; format openai; "
            "base_path v1/; }" + self.server,
            "base_path must start and end",
        )


class KeyFileValidationTests(unittest.TestCase):
    """ai_key_file 的配置期校验（不属于运行时 auth 功能）。"""

    def _key_config(self, key_file, key_ref):
        key_line = "ai_key_file %s;" % key_file if key_file else ""
        return _load_module_line() + f"""daemon off;
worker_processes 1;
error_log stderr notice;
pid {WORKDIR}/bad.pid;
events {{
    worker_connections 32;
}}
http {{
    {key_line}
    ai_upstream p {{
        addr http://127.0.0.1:1;
        format openai;
        key_ref {key_ref};
    }}
    server {{
        listen 127.0.0.1:18081;
        location / {{ ai_aggregator on; ai_aggregator_upstreams p; }}
    }}
}}
"""

    def test_key_file_permissions(self):
        key_file = Path(WORKDIR) / "ai_keys_badperm.conf"
        key_file.write_text("mock_key test-upstream-secret\n")
        key_file.chmod(0o644)

        result = run_nginx_test(
            "key-perms", self._key_config(key_file, "mock_key"))
        output = (result.stdout or "") + (result.stderr or "")

        self.assertNotEqual(result.returncode, 0, output)
        self.assertIn("permissions must not allow", output, output)

    def test_key_ref_not_found(self):
        result = run_nginx_test(
            "key-ref-missing",
            self._key_config(Path(WORKDIR) / "ai_keys.conf", "no_such_key"))
        output = (result.stdout or "") + (result.stderr or "")

        self.assertNotEqual(result.returncode, 0, output)
        self.assertIn('key_ref "no_such_key" not found', output, output)

    def test_key_ref_requires_key_file(self):
        result = run_nginx_test(
            "key-ref-no-file", self._key_config(None, "mock_key"))
        output = (result.stdout or "") + (result.stderr or "")

        self.assertNotEqual(result.returncode, 0, output)
        self.assertIn("ai_key_file is required", output, output)


class SkeletonTests(unittest.TestCase):
    def test_health(self):
        status, headers, raw = http_request("GET", "/health")
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["status"], "ok")
        self.assertEqual(headers.get("Content-Type"), "application/json")

    def test_healthz(self):
        status, _, raw = http_request("GET", "/healthz")
        self.assertEqual(status, 200, raw)

        obj = json.loads(raw)
        self.assertTrue(obj["ready"])
        self.assertGreaterEqual(obj["providers"]["available"], 1)

    def test_healthz_503_without_upstreams(self):
        status, _, raw = http_request(
            "GET", "/healthz", headers={"Host": "lonely.test"})
        self.assertEqual(status, 503, raw)

        obj = json.loads(raw)
        self.assertFalse(obj["ready"])
        self.assertEqual(obj["providers"]["total"], 0)

    def test_head_health(self):
        status, _, raw = http_request("HEAD", "/health")
        self.assertEqual(status, 200)
        self.assertEqual(raw, b"")

    def test_unknown_path(self):
        status, _, raw = http_request("GET", "/ai/nope")
        self.assertEqual(status, 404, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "not_found")

    def test_models_endpoint(self):
        status, _, raw = http_request("GET", "/ai/v1/models")
        if status == 501:
            self.assertEqual(
                json.loads(raw)["error"]["code"], "not_implemented")
        else:
            self.assertEqual(status, 200, raw)
            body = json.loads(raw)
            self.assertIn("data", body)
            for m in body["data"]:
                self.assertIsInstance(m.get("created"), int, m)

    def test_metrics(self):
        status, headers, _ = http_request("GET", "/metrics")
        self.assertEqual(status, 200)
        self.assertTrue(headers.get("Content-Type", "").startswith("text/plain"))

    def test_admin(self):
        status, _, raw = http_request("GET", "/admin/upstreams")
        self.assertEqual(status, 200, raw)
        self.assertIn("upstreams", json.loads(raw))


class AdminTests(unittest.TestCase):
    """只读 /admin 端点：upstreams / models / status。"""

    def test_upstreams(self):
        status, headers, raw = http_request("GET", "/admin/upstreams")
        self.assertEqual(status, 200, raw)
        self.assertEqual(headers.get("Content-Type"), "application/json")

        body = json.loads(raw)
        names = [u["name"] for u in body["upstreams"]]
        self.assertIn("mock", names)
        self.assertIn("bad_mock", names)

        mock = next(u for u in body["upstreams"] if u["name"] == "mock")
        self.assertEqual(mock["format"], "openai")
        self.assertEqual(mock["weight"], 2)
        self.assertGreaterEqual(mock["models"], 1)
        self.assertTrue(mock["discovery"])
        self.assertIsInstance(mock["available"], bool)
        self.assertIsInstance(mock["ejected_for_ms"], int)

        for item in body["upstreams"]:
            self.assertNotIn("key", item)
            self.assertNotIn("key_ref", item)

    def test_models(self):
        status, _, raw = http_request("GET", "/admin/models")
        self.assertEqual(status, 200, raw)

        body = json.loads(raw)
        mock = next(u for u in body["upstreams"] if u["name"] == "mock")
        self.assertIn("gpt-4o-alias", mock["static"])
        self.assertIn("short-alias", mock["static"])
        self.assertIsInstance(mock["discovered"], list)
        self.assertIn(mock["discovered_state"],
                      ("init", "ok", "stale", "fail"))
        self.assertIsInstance(mock["last_success"], int)
        self.assertIsInstance(mock["stale"], bool)

    def test_status(self):
        status, _, raw = http_request("GET", "/admin/status")
        self.assertEqual(status, 200, raw)

        body = json.loads(raw)
        self.assertEqual(body["module"], "ngx_ai_aggregator")
        self.assertIsInstance(body["nginx_version"], str)
        self.assertGreaterEqual(body["worker_processes"], 1)
        self.assertGreater(body["zones"]["models"]["size"], 0)
        self.assertGreater(body["zones"]["models"]["used"], 0)
        self.assertGreater(body["zones"]["eject"]["used"], 0)

    def test_unknown_endpoint(self):
        status, _, raw = http_request("GET", "/admin/nope")
        self.assertEqual(status, 404, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "not_found")

    def test_method_not_allowed(self):
        status, headers, raw = http_request("POST", "/admin/upstreams",
                                            {"name": "x"})
        self.assertEqual(status, 405, raw)
        self.assertEqual(json.loads(raw)["error"]["code"],
                         "method_not_allowed")
        self.assertEqual(header_value(headers, "Allow"), "GET, HEAD")

    def test_head(self):
        status, _, raw = http_request("HEAD", "/admin/upstreams")
        self.assertEqual(status, 200)
        self.assertEqual(raw, b"")


class MaxResponseTests(FeatureTest):
    """ai_upstream_max_response：非流式响应上限。"""
    feature = "upstream"

    def setUp(self):
        super().setUp()
        reset_mock()

    def test_under_limit_ok(self):
        status, _, raw = http_request(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o", "messages": []},
            headers={"X-Mock-Padding": "128"})
        self.assertEqual(status, 200, raw)

    def test_content_length_over_limit_is_502(self):
        status, _, raw = http_request(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o", "messages": []},
            headers={"X-Mock-Padding": "100000"})
        self.assertEqual(status, 502, raw)

    def test_chunked_over_limit_aborts(self):
        # 没有 Content-Length，响应头已下发，只能中止连接
        with self.assertRaises((http.client.HTTPException, OSError)):
            http_request(
                "POST", "/ai/v1/chat/completions",
                {"model": "gpt-4o", "messages": []},
                headers={"X-Mock-Mode": "chunked",
                         "X-Mock-Padding": "100000"})


class UpstreamTests(FeatureTest):
    feature = "upstream"

    def setUp(self):
        super().setUp()
        reset_mock()

    def test_basic_passthrough(self):
        payload = {
            "model": "gpt-4o",
            "messages": [{"role": "user", "content": "hi"}],
        }
        status, _, raw = http_request(
            "POST", "/ai/v1/chat/completions", payload)
        self.assertEqual(status, 200, raw)

        obj = json.loads(raw)
        self.assertIn("_mock", obj, raw)
        forwarded = json.loads(obj["_mock"]["body"])
        self.assertEqual(forwarded["model"], "gpt-4o")
        self.assertEqual(len(mock_requests()), 1)

    def test_upstream_status_passthrough(self):
        for code in (400, 429, 500):
            with self.subTest(code=code):
                status, _, raw = http_request(
                    "POST", "/ai/v1/chat/completions",
                    {"model": "gpt-4o", "messages": []},
                    headers={"X-Mock-Status": str(code)},
                )
                self.assertEqual(status, code, raw)
                self.assertEqual(
                    json.loads(raw)["error"]["code"], "mock_%d" % code)

    def test_non_stream_chunked(self):
        # 非流式请求，但上游用 Transfer-Encoding: chunked 返回 JSON
        status, _, raw = http_request(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o", "messages": []},
            headers={"X-Mock-Mode": "chunked"},
        )
        self.assertEqual(status, 200, raw)

        obj = json.loads(raw)
        self.assertIn("_mock", obj, raw)
        forwarded = json.loads(obj["_mock"]["body"])
        self.assertEqual(forwarded["model"], "gpt-4o")

    def test_upstream_delay(self):
        start = time.monotonic()
        status, _, _ = http_request(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o", "messages": []},
            headers={"X-Mock-Delay": "0.3"},
        )
        elapsed = time.monotonic() - start
        self.assertEqual(status, 200)
        self.assertGreaterEqual(elapsed, 0.25)

    def test_upstream_abort(self):
        try:
            status, _, raw = http_request(
                "POST", "/ai/v1/chat/completions",
                {"model": "gpt-4o", "messages": []},
                headers={"X-Mock-Mode": "abort"},
            )
        except (ConnectionError, OSError, http.client.HTTPException):
            return

        self.assertIn(status, (502, 504), raw)


class AuthTests(FeatureTest):
    feature = "auth"

    def setUp(self):
        super().setUp()
        reset_mock()

    def test_client_auth_is_stripped_and_upstream_key_injected(self):
        status, _, raw = http_request(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o", "messages": []},
            headers={"Authorization": "Bearer client-secret"},
        )
        self.assertEqual(status, 200, raw)

        obj = json.loads(raw)
        auth = _mock_header(obj, "authorization")
        self.assertEqual(auth, "Bearer test-upstream-secret",
                         "upstream saw Authorization=%r" % (auth,))

        pairs = obj.get("_mock", {}).get("header_list", [])
        leaked = [pair for pair in pairs if "client-secret" in pair[1]]
        self.assertEqual(leaked, [], "client credential leaked upstream: %r" % (leaked,))


class RoutingTests(FeatureTest):
    feature = "routing"

    def setUp(self):
        super().setUp()
        reset_mock()

    def test_alias_rewrite(self):
        status, _, raw = http_request(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o-alias", "messages": []},
        )
        self.assertEqual(status, 200, raw)

        obj = json.loads(raw)
        forwarded = json.loads(obj["_mock"]["body"])
        self.assertEqual(forwarded["model"], "gpt-4o")

    def test_alias_rewrite_longer(self):
        # alias 比 real 短：body 需要变长并重建 Content-Length
        status, _, raw = http_request(
            "POST", "/ai/v1/chat/completions",
            {"model": "short-alias", "messages": []},
        )
        self.assertEqual(status, 200, raw)

        obj = json.loads(raw)
        forwarded = json.loads(obj["_mock"]["body"])
        self.assertEqual(forwarded["model"], "gpt-4o-2024-08-06")

    def test_unknown_model(self):
        reset_mock()
        status, _, raw = http_request(
            "POST", "/ai/v1/chat/completions",
            {"model": "definitely-not-a-model", "messages": []},
        )
        self.assertEqual(status, 404, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "model_not_found")
        self.assertEqual(mock_requests(), [])


class RequestValidationTests(FeatureTest):
    """请求体解析和端点分发错误。"""
    feature = "routing"

    def setUp(self):
        super().setUp()
        reset_mock()

    def test_invalid_json(self):
        status, _, raw = http_request(
            "POST", "/ai/v1/chat/completions", b"{not json")
        self.assertEqual(status, 400, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "invalid_json")
        self.assertEqual(mock_requests(), [])

    def test_missing_model(self):
        status, _, raw = http_request(
            "POST", "/ai/v1/chat/completions",
            {"messages": [{"role": "user", "content": "hi"}]},
        )
        self.assertEqual(status, 400, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "model_required")
        self.assertEqual(mock_requests(), [])

    def test_method_not_allowed(self):
        status, headers, raw = http_request("GET", "/ai/v1/chat/completions")
        self.assertEqual(status, 405, raw)
        self.assertEqual(json.loads(raw)["error"]["code"],
                         "method_not_allowed")
        self.assertEqual(header_value(headers, "Allow"), "POST")

    def test_models_method_not_allowed(self):
        status, headers, raw = http_request("POST", "/ai/v1/models")
        self.assertEqual(status, 405, raw)
        self.assertEqual(header_value(headers, "Allow"), "GET, HEAD")

    def test_unknown_endpoint(self):
        status, _, raw = http_request(
            "POST", "/ai/v1/does-not-exist",
            {"model": "gpt-4o", "messages": []},
        )
        self.assertEqual(status, 404, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "not_found")
        self.assertEqual(mock_requests(), [])


class ModelsTests(FeatureTest):
    feature = "models"

    def test_models_list(self):
        status, _, raw = http_request("GET", "/ai/v1/models")
        self.assertEqual(status, 200, raw)

        data = json.loads(raw)["data"]
        ids = [m["id"] for m in data]
        self.assertIn("gpt-4o", ids)
        self.assertIn("gpt-4o-mini", ids)
        self.assertIn("gpt-4o-alias", ids)
        self.assertIn("short-alias", ids)
        self.assertNotIn("definitely-not-a-model", ids)

        # OpenAI Model 对象：id/object/created/owned_by 均为必填
        for m in data:
            self.assertEqual(m.get("object"), "model", m)
            self.assertIsInstance(m.get("created"), int, m)
            self.assertIn("owned_by", m)

        # created 是配置加载时间，同一份列表里必须一致
        self.assertEqual(len({m["created"] for m in data}), 1, data)

    def test_model_retrieve(self):
        status, _, raw = http_request("GET", "/ai/v1/models/gpt-4o-mini")
        self.assertEqual(status, 200, raw)

        obj = json.loads(raw)
        self.assertEqual(obj["id"], "gpt-4o-mini")
        self.assertEqual(obj["object"], "model")
        self.assertIsInstance(obj["created"], int)
        self.assertIn("owned_by", obj)

        # 与列表的一致性：同一 alias 的 created 必须相同，且 id 是 alias
        _, _, raw_list = http_request("GET", "/ai/v1/models")
        listed = {m["id"]: m for m in json.loads(raw_list)["data"]}
        self.assertEqual(obj["created"], listed["gpt-4o-mini"]["created"])

    def test_model_retrieve_alias_returns_alias_id(self):
        # gpt-4o-alias=gpt-4o：对外 id 是 alias，不是上游真实名
        status, _, raw = http_request("GET", "/ai/v1/models/gpt-4o-alias")
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], "gpt-4o-alias")

    def test_model_retrieve_unknown(self):
        status, _, raw = http_request("GET", "/ai/v1/models/definitely-not-a-model")
        self.assertEqual(status, 404, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "model_not_found")

    def test_model_retrieve_method_not_allowed(self):
        status, headers, raw = http_request("POST", "/ai/v1/models/gpt-4o")
        self.assertEqual(status, 405, raw)
        self.assertEqual(json.loads(raw)["error"]["code"],
                         "method_not_allowed")
        self.assertEqual(header_value(headers, "Allow"), "GET, HEAD")

    def test_model_retrieve_head(self):
        status, headers, raw = http_request("HEAD", "/ai/v1/models/gpt-4o")
        self.assertEqual(status, 200, raw)
        self.assertEqual(raw, b"")
        self.assertGreater(int(headers.get("Content-Length", "0")), 0)


class WeightTests(FeatureTest):
    """同 alias 多 provider 的加权随机分布。"""
    feature = "weights"

    def test_weighted_distribution(self):
        seen = {}

        for _ in range(120):
            status, headers, raw = http_request(
                "POST", "/ai/v1/chat/completions",
                {"model": "gpt-4o", "messages": []},
            )
            self.assertEqual(status, 200, raw)

            provider = header_value(headers, "X-AI-Upstream")
            seen[provider] = seen.get(provider, 0) + 1

        # 权重 2:1，两边都应该出现
        self.assertIn("mock", seen)
        self.assertIn("mock_b", seen)


class EjectionTests(FeatureTest):
    """失败 provider 被摘除后，请求转给健康 provider。"""
    feature = "ejection"

    def test_failing_provider_ejected(self):
        failures = 0

        # 先打满候选，bad_mock 连续失败 2 次后应被摘除
        for _ in range(60):
            status, _, _ = http_request(
                "POST", "/eject/v1/chat/completions",
                {"model": "gpt-4o", "messages": []},
            )
            if status == 503:
                failures += 1

        self.assertLessEqual(failures, 2)

        # 摘除期内所有请求都应该由 mock 服务
        for _ in range(10):
            status, headers, raw = http_request(
                "POST", "/eject/v1/chat/completions",
                {"model": "gpt-4o", "messages": []},
            )
            self.assertEqual(status, 200, raw)
            self.assertEqual(header_value(headers, "X-AI-Upstream"), "mock")

        # 唯一的 provider 处于摘除期 → readiness 应为 503
        status, _, raw = http_request(
            "GET", "/healthz", headers={"Host": "eject.test"})
        self.assertEqual(status, 503, raw)
        self.assertFalse(json.loads(raw)["ready"])

    def test_all_ejected_503_retry_after(self):
        # bad_mock 是唯一候选；连续失败 2 次后摘除，之后的请求由模块直接 503
        for _ in range(6):
            status, headers, raw = http_request(
                "POST", "/dead/v1/chat/completions",
                {"model": "gpt-4o", "messages": []},
            )

        self.assertEqual(status, 503, raw)
        self.assertEqual(json.loads(raw)["error"]["code"],
                         "upstream_unavailable")

        retry = header_value(headers, "Retry-After")
        self.assertIsNotNone(retry, headers)
        self.assertGreaterEqual(int(retry), 1)


class MetricsTests(FeatureTest):
    """指标：请求/上游计数、耗时直方图、up 与发现 gauge。"""
    feature = "metrics"

    def _scrape(self):
        status, _, raw = http_request("GET", "/metrics")
        self.assertEqual(status, 200, raw)
        return raw.decode()

    def test_request_metrics(self):
        status, _, raw = http_request(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o", "messages": []},
        )
        self.assertEqual(status, 200, raw)

        text = self._scrape()

        self.assertIn("# TYPE ai_requests_total counter", text)
        self.assertIn(
            'ai_requests_total{provider="mock",code="200",stream="0"', text)
        self.assertIn(
            'ai_upstream_requests_total{provider="mock",code="200"', text)
        self.assertIn(
            'ai_request_duration_seconds_count{provider="mock"', text)
        self.assertIn('ai_upstream_up{provider="mock"} 1', text)

    def test_usage_metrics(self):
        # /vars/ 只引用 mock，避免加权随机落到 mock_b
        status, _, raw = http_request(
            "POST", "/vars/v1/chat/completions",
            {"model": "gpt-4o", "messages": []},
        )
        self.assertEqual(status, 200, raw)

        text = self._scrape()

        self.assertIn(
            'ai_usage_tokens_total{provider="mock",type="input"', text)
        self.assertIn(
            'ai_usage_tokens_total{provider="mock",type="output"', text)

    def test_usage_missing_metric(self):
        status, _, raw = http_request(
            "POST", "/vars/v1/chat/completions",
            {"model": "gpt-4o", "messages": []},
            headers={"X-Mock-Usage-Style": "none"},
        )
        self.assertEqual(status, 200, raw)

        text = self._scrape()

        self.assertIn(
            'ai_usage_missing_total{provider="mock",stream="0"', text)

    def test_models_gauges(self):
        deadline = time.monotonic() + 10
        raw = b""

        while time.monotonic() < deadline:
            status, _, raw = http_request(
                "POST", "/ai/v1/chat/completions",
                {"model": "discovered-model", "messages": []},
            )
            if status == 200:
                break
            time.sleep(0.2)
        else:
            self.fail("discovery did not populate: %r" % raw)

        text = self._scrape()

        self.assertIn('ai_models_discovered{provider="mock"} 3', text)
        self.assertIn('ai_models_stale{provider="mock"} 0', text)
        self.assertIn(
            'ai_models_last_success_timestamp_seconds{provider="mock"}', text)


class DiscoveryTests(FeatureTest):
    """自动发现：共享快照填充后，发现模型可路由但默认不对外列出。"""
    feature = "discovery"

    def _wait_discovered(self, timeout=10):
        deadline = time.monotonic() + timeout
        raw = b""

        while time.monotonic() < deadline:
            status, _, raw = http_request(
                "POST", "/ai/v1/chat/completions",
                {"model": "discovered-model", "messages": []},
            )
            if status == 200:
                return

            time.sleep(0.2)

        self.fail("discovery did not populate: %r" % raw)

    def test_discovered_model_routable(self):
        self._wait_discovered()

        status, _, raw = http_request(
            "POST", "/ai/v1/chat/completions",
            {"model": "discovered-model", "messages": []},
        )
        self.assertEqual(status, 200, raw)

        obj = json.loads(raw)
        self.assertEqual(json.loads(obj["_mock"]["body"])["model"],
                         "discovered-model")

    def test_discovered_not_listed_when_auto_expose_off(self):
        self._wait_discovered()

        status, _, raw = http_request("GET", "/ai/v1/models")
        self.assertEqual(status, 200, raw)

        ids = [m["id"] for m in json.loads(raw)["data"]]
        self.assertNotIn("discovered-model", ids)
        self.assertIn("gpt-4o", ids)

    def _wait_expose_discovered(self, timeout=10):
        deadline = time.monotonic() + timeout
        raw = b""

        while time.monotonic() < deadline:
            status, _, raw = http_request(
                "POST", "/expose/v1/chat/completions",
                {"model": "discovered-model", "messages": []},
            )
            if status == 200:
                return

            time.sleep(0.2)

        self.fail("discovery did not populate expose_mock: %r" % raw)

    def test_auto_expose_lists_discovered_models(self):
        self._wait_expose_discovered()

        status, _, raw = http_request("GET", "/expose/v1/models")
        self.assertEqual(status, 200, raw)

        ids = [m["id"] for m in json.loads(raw)["data"]]

        # 发现的模型进入可见集合；与静态 alias 同名时只列一次
        self.assertIn("discovered-model", ids)
        self.assertIn("gpt-4o-mini", ids)
        self.assertEqual(ids.count("gpt-4o"), 1)

    def test_auto_expose_single_model(self):
        self._wait_expose_discovered()

        status, _, raw = http_request(
            "GET", "/expose/v1/models/discovered-model")
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["id"], "discovered-model")

    def _wait_stale_discovered(self, timeout=10):
        deadline = time.monotonic() + timeout
        raw = b""

        while time.monotonic() < deadline:
            status, _, raw = http_request(
                "POST", "/stale/v1/chat/completions",
                {"model": "discovered-model", "messages": []},
            )
            if status == 200:
                return

            time.sleep(0.2)

        self.fail("discovery did not populate stale_mock: %r" % raw)

    def test_healthz_503_when_snapshot_stale(self):
        self._wait_stale_discovered()

        # stale_mock 的 stale_ttl=100ms 且 refresh_interval=0，不会再有新拉取
        time.sleep(0.5)

        status, _, raw = http_request(
            "GET", "/healthz", headers={"Host": "stale.test"})
        self.assertEqual(status, 503, raw)

        obj = json.loads(raw)
        self.assertFalse(obj["ready"])
        self.assertEqual(obj["providers"]["total"], 1)
        self.assertEqual(obj["providers"]["available"], 0)

    def test_chunked_discovery(self):
        # chunked_mock 的 /v1/models 用 Transfer-Encoding: chunked 返回
        deadline = time.monotonic() + 10
        raw = b""

        while time.monotonic() < deadline:
            status, _, raw = http_request(
                "POST", "/chunked/v1/chat/completions",
                {"model": "discovered-model", "messages": []},
            )

            if status == 200:
                return

            time.sleep(0.2)

        self.fail("chunked discovery did not populate: %r" % raw)


class TLSTests(FeatureTest):
    """https 上游：证书校验、verify off、错误 CA/SNI。"""
    feature = "tls"

    def _post(self, path):
        return http_request(
            "POST", path, {"model": "gpt-4o", "messages": []})

    def test_tls_verify_ok(self):
        status, _, raw = self._post("/tls/v1/chat/completions")
        self.assertEqual(status, 200, raw)

        obj = json.loads(raw)
        self.assertEqual(json.loads(obj["_mock"]["body"])["model"], "gpt-4o")

    def test_tls_verify_off(self):
        status, _, raw = self._post("/tls-noverify/v1/chat/completions")
        self.assertEqual(status, 200, raw)

    def test_tls_bad_ca(self):
        status, _, raw = self._post("/tls-badca/v1/chat/completions")
        self.assertIn(status, (502, 504), raw)

    def test_tls_bad_sni(self):
        status, _, raw = self._post("/tls-badsni/v1/chat/completions")
        self.assertIn(status, (502, 504), raw)

    def test_tls_discovery(self):
        # tls_mock 开启了自动发现，等它把 discovered-model 写进共享区
        deadline = time.monotonic() + 10
        raw = b""

        while time.monotonic() < deadline:
            status, _, raw = http_request(
                "POST", "/tls/v1/chat/completions",
                {"model": "discovered-model", "messages": []},
            )

            if status == 200:
                return

            time.sleep(0.2)

        self.fail("TLS discovery did not populate: %r" % raw)


class StreamTests(FeatureTest):
    feature = "stream"

    def test_sse_incremental(self):
        conn, resp = open_stream(
            "/ai/v1/chat/completions",
            {
                "model": "gpt-4o",
                "stream": True,
                "messages": [{"role": "user", "content": "hi"}],
            },
            headers={"X-Mock-Chunk-Delay": "0.2"},
        )

        try:
            content_type = resp.getheader("Content-Type", "")
            self.assertTrue(content_type.startswith("text/event-stream"),
                            content_type)

            times = []
            data_lines = []

            while True:
                line = resp.readline()
                if not line:
                    break
                text = line.decode("utf-8", "replace")
                if text.startswith("data:"):
                    times.append(time.monotonic())
                    data_lines.append(text)
                    if "[DONE]" in text:
                        break

            self.assertGreaterEqual(len(data_lines), 3, data_lines)
            self.assertTrue(any("[DONE]" in line for line in data_lines))

            # If the gateway buffers the whole stream, all lines arrive in a
            # burst and this gap collapses.
            self.assertGreater(times[-1] - times[0], 0.15,
                               "SSE chunks did not arrive incrementally")

        finally:
            conn.close()


class VariablesTests(FeatureTest):
    """$ai_* 变量：access_log 里的 provider/model/stream/status/ttfb。"""
    feature = "variables"

    def setUp(self):
        super().setUp()
        reset_mock()
        self.log_path = Path(WORKDIR) / "access_vars.log"

    def _log_lines(self):
        try:
            return self.log_path.read_text().splitlines()
        except FileNotFoundError:
            return []

    def _wait_new_line(self, before):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            lines = self._log_lines()
            if len(lines) > before:
                return lines[-1]
            time.sleep(0.05)
        self.fail("access_vars.log was not written")

    def _request(self, method, path, body=None, headers=None):
        before = len(self._log_lines())
        status, resp_headers, raw = http_request(
            method, path, body=body, headers=headers)
        line = self._wait_new_line(before)
        return status, resp_headers, raw, line

    def test_non_stream_variables(self):
        payload = {"model": "gpt-4o-alias", "messages": []}
        status, _, raw, line = self._request(
            "POST", "/vars/v1/chat/completions", payload)
        self.assertEqual(status, 200, raw)

        f = line.split("|")
        self.assertEqual(len(f), 11, line)
        self.assertEqual(f[0], "mock")
        self.assertEqual(f[1], "gpt-4o-alias")
        self.assertEqual(f[2], "gpt-4o")
        self.assertEqual(f[3], "0")
        self.assertEqual(f[4], "200")
        self.assertGreaterEqual(int(f[5]), 0)
        self.assertEqual(f[6], "1")
        self.assertEqual(f[7], "2")
        self.assertEqual(f[8], "upstream")
        self.assertEqual(int(f[9]), len(json.dumps(payload).encode()))
        self.assertGreater(int(f[10]), 0)

    def test_stream_injects_include_usage(self):
        before = len(self._log_lines())

        payload = {"model": "gpt-4o", "stream": True, "messages": []}

        conn, resp = open_stream(
            "/vars/v1/chat/completions", payload,
            headers={"X-Mock-Chunk-Delay": "0.05"})

        try:
            while resp.readline():
                pass
        finally:
            conn.close()

        line = self._wait_new_line(before)
        f = line.split("|")
        self.assertEqual(f[3], "1")
        self.assertEqual(f[4], "200")
        # 客户端没写 stream_options，模块应自动补 include_usage
        self.assertEqual(f[6], "1")
        self.assertEqual(f[7], "2")
        self.assertEqual(f[8], "upstream")

        forwarded = json.loads(mock_requests()[-1]["body"])
        self.assertIs(forwarded["stream_options"]["include_usage"], True)

    def test_stream_merges_stream_options(self):
        before = len(self._log_lines())

        payload = {
            "model": "gpt-4o", "stream": True, "messages": [],
            "stream_options": {"foo": 1},
        }

        conn, resp = open_stream("/vars/v1/chat/completions", payload)
        try:
            while resp.readline():
                pass
        finally:
            conn.close()

        self._wait_new_line(before)

        forwarded = json.loads(mock_requests()[-1]["body"])
        self.assertEqual(forwarded["stream_options"]["foo"], 1)
        self.assertIs(forwarded["stream_options"]["include_usage"], True)

    def test_stream_forces_include_usage(self):
        before = len(self._log_lines())

        payload = {
            "model": "gpt-4o", "stream": True, "messages": [],
            "stream_options": {"include_usage": False},
        }

        conn, resp = open_stream("/vars/v1/chat/completions", payload)
        try:
            while resp.readline():
                pass
        finally:
            conn.close()

        line = self._wait_new_line(before)
        self.assertEqual(line.split("|")[6], "1")

        forwarded = json.loads(mock_requests()[-1]["body"])
        self.assertIs(forwarded["stream_options"]["include_usage"], True)

    def test_usage_shapes(self):
        # embeddings 只有 prompt/total；响应侧没有 output
        status, _, raw, line = self._request(
            "POST", "/vars/v1/embeddings",
            {"model": "gpt-4o", "input": "hi"},
            headers={"X-Mock-Usage-Style": "embeddings"})
        self.assertEqual(status, 200, raw)
        f = line.split("|")
        self.assertEqual(f[6], "7")
        self.assertEqual(f[7], "-")
        self.assertEqual(f[8], "upstream")

        # responses 风格只有 input/output
        status, _, raw, line = self._request(
            "POST", "/vars/v1/chat/completions",
            {"model": "gpt-4o", "messages": []},
            headers={"X-Mock-Usage-Style": "responses"})
        self.assertEqual(status, 200, raw)
        f = line.split("|")
        self.assertEqual(f[6], "4")
        self.assertEqual(f[7], "5")

    def test_missing_usage_fallback(self):
        payload = {"model": "gpt-4o", "messages": []}
        status, _, raw, line = self._request(
            "POST", "/vars/v1/chat/completions", payload,
            headers={"X-Mock-Usage-Style": "none"})
        self.assertEqual(status, 200, raw)

        f = line.split("|")
        self.assertEqual(f[6], "-")
        self.assertEqual(f[7], "-")
        self.assertEqual(f[8], "missing")
        # 字节兜底值仍然可用
        self.assertEqual(int(f[9]), len(json.dumps(payload).encode()))
        self.assertGreater(int(f[10]), 0)

    def test_long_body_usage_any_position(self):
        # 48KB 响应体，usage 在末尾；抓取器与总长度/位置无关
        headers = {"X-Mock-Padding": "48000",
                   "X-Mock-Usage-Style": "tail"}
        status, _, raw, line = self._request(
            "POST", "/vars/v1/chat/completions",
            {"model": "gpt-4o", "messages": []}, headers=headers)
        self.assertEqual(status, 200, raw)
        self.assertGreater(len(raw), 48000, "response too small for the test")

        f = line.split("|")
        self.assertEqual(f[6], "1")
        self.assertEqual(f[7], "2")
        self.assertEqual(f[8], "upstream")

    def test_unknown_model_variables(self):
        status, _, raw, line = self._request(
            "POST", "/vars/v1/chat/completions",
            {"model": "definitely-not-a-model", "messages": []})
        self.assertEqual(status, 404, raw)

        f = line.split("|")
        self.assertEqual(f[0], "-")
        self.assertEqual(f[1], "definitely-not-a-model")
        self.assertEqual(f[2], "-")
        self.assertEqual(f[3], "0")
        self.assertEqual(f[4], "404")
        self.assertEqual(f[5], "-")
        self.assertEqual(f[6], "-")
        self.assertEqual(f[7], "-")
        self.assertEqual(f[8], "-")
        self.assertGreater(int(f[9]), 0)
        self.assertEqual(f[10], "0")

    def test_no_ctx_variables_are_empty(self):
        status, _, raw, line = self._request("GET", "/vars/v1/models")
        self.assertEqual(status, 200, raw)
        self.assertEqual(line, "-|-|-|-|-|-|-|-|-|-|-")


class ClientAuthTests(FeatureTest):
    """ai_client_key_file：内置客户端鉴权与 allow 列表。"""
    feature = "client_auth"

    def setUp(self):
        super().setUp()
        reset_mock()

    def req(self, method, path, body=None, headers=None):
        return http_request(method, path, body=body, headers=headers,
                            port=CLIENT_PORT)

    def test_missing_key(self):
        status, headers, raw = self.req(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o", "messages": []})
        self.assertEqual(status, 401, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "invalid_api_key")
        self.assertEqual(header_value(headers, "WWW-Authenticate"), "Bearer")
        self.assertEqual(mock_requests(), [])

    def test_wrong_key(self):
        status, _, raw = self.req(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o", "messages": []},
            headers={"Authorization": "Bearer wrong"})
        self.assertEqual(status, 401, raw)

    def test_valid_key_and_no_leak(self):
        status, _, raw = self.req(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o", "messages": []},
            headers={"Authorization": "Bearer bob-secret"})
        self.assertEqual(status, 200, raw)

        obj = json.loads(raw)
        self.assertEqual(json.loads(obj["_mock"]["body"])["model"], "gpt-4o")
        self.assertEqual(_mock_header(obj, "Authorization"),
                         "Bearer test-upstream-secret")

    def test_allow_models(self):
        status, _, raw = self.req(
            "POST", "/ai/v1/chat/completions",
            {"model": "short-alias", "messages": []},
            headers={"Authorization": "Bearer alice-secret"})
        self.assertEqual(status, 403, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "permission_denied")
        self.assertEqual(mock_requests(), [])

    def test_allow_upstreams(self):
        status, _, raw = self.req(
            "POST", "/ai/v1/chat/completions",
            {"model": "other-only", "messages": []},
            headers={"Authorization": "Bearer alice-secret"})
        self.assertEqual(status, 403, raw)
        self.assertEqual(json.loads(raw)["error"]["code"], "permission_denied")

    def test_models_listing_filtered(self):
        status, _, raw = self.req(
            "GET", "/ai/v1/models",
            headers={"Authorization": "Bearer alice-secret"})
        self.assertEqual(status, 200, raw)
        ids = {m["id"] for m in json.loads(raw)["data"]}
        self.assertEqual(ids, {"gpt-4o", "gpt-4o-mini"})

    def test_models_listing_unrestricted(self):
        status, _, raw = self.req(
            "GET", "/ai/v1/models",
            headers={"Authorization": "Bearer bob-secret"})
        self.assertEqual(status, 200, raw)
        ids = {m["id"] for m in json.loads(raw)["data"]}
        self.assertEqual(
            ids, {"gpt-4o", "gpt-4o-mini", "short-alias", "other-only"})

    def test_health_needs_no_key(self):
        status, _, raw = http_request("GET", "/health", port=CLIENT_PORT)
        self.assertEqual(status, 200, raw)

    def test_metrics_requires_scoped_key(self):
        status, _, raw = self.req("GET", "/metrics")
        self.assertEqual(status, 401, raw)

        status, _, raw = self.req(
            "GET", "/metrics",
            headers={"Authorization": "Bearer bob-secret"})
        self.assertEqual(status, 401, raw)

        status, headers, raw = self.req(
            "GET", "/metrics",
            headers={"Authorization": "Bearer alice-secret"})
        self.assertEqual(status, 200, raw)
        self.assertTrue(headers.get("Content-Type", "").startswith("text/plain"))

    def test_admin_requires_scoped_key(self):
        status, _, raw = self.req("GET", "/admin/status")
        self.assertEqual(status, 401, raw)

        status, _, raw = self.req(
            "GET", "/admin/status",
            headers={"Authorization": "Bearer bob-secret"})
        self.assertEqual(status, 401, raw)

        status, _, raw = self.req(
            "GET", "/admin/status",
            headers={"Authorization": "Bearer carol-secret"})
        self.assertEqual(status, 200, raw)
        self.assertEqual(json.loads(raw)["module"], "ngx_ai_aggregator")

    def test_scopes_are_separate(self):
        # carol 只有 admin scope，不能调 API
        status, _, raw = self.req(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o", "messages": []},
            headers={"Authorization": "Bearer carol-secret"})
        self.assertEqual(status, 401, raw)

    def _log_lines(self):
        path = Path(WORKDIR) / "client-ai-access.log"
        try:
            return path.read_text().splitlines()
        except FileNotFoundError:
            return []

    def _wait_new_line(self, before):
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            lines = self._log_lines()
            if len(lines) > before:
                return lines[-1]
            time.sleep(0.05)
        self.fail("client ai access log was not written")

    def test_ai_client_variable(self):
        before = len(self._log_lines())
        status, _, raw = self.req(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o", "messages": []},
            headers={"Authorization": "Bearer bob-secret"})
        self.assertEqual(status, 200, raw)
        self.assertEqual(self._wait_new_line(before), "bob|gpt-4o|200")

        # 鉴权失败时还没有 ctx，变量全部为空
        before = len(self._log_lines())
        status, _, raw = self.req(
            "POST", "/ai/v1/chat/completions",
            {"model": "gpt-4o", "messages": []})
        self.assertEqual(status, 401, raw)
        self.assertEqual(self._wait_new_line(before), "-|-|-")


# ---------------------------------------------------------------------- main

def main():
    global NGINX_BIN, MODULE_SO, WORKDIR, FEATURES, KEEP

    parser = argparse.ArgumentParser()
    parser.add_argument("--nginx", default=os.environ.get("NGINX_BIN"))
    parser.add_argument("--module-so", default=None)
    parser.add_argument("--features", default="",
                        help="comma separated: "
                             "upstream,auth,routing,models,stream,weights,"
                             "ejection,discovery,metrics,variables,"
                             "client_auth,tls")
    parser.add_argument("--keep", action="store_true",
                        help="keep the temporary workdir even on success")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args()

    NGINX_BIN = args.nginx or default_nginx()
    MODULE_SO = args.module_so
    FEATURES = {f.strip() for f in args.features.split(",") if f.strip()}
    KEEP = args.keep
    WORKDIR = tempfile.mkdtemp(prefix="ai-aggregator-test-")

    loader = unittest.TestLoader()
    suite = loader.loadTestsFromModule(sys.modules[__name__])
    runner = unittest.TextTestRunner(verbosity=2 if args.verbose else 1)
    result = runner.run(suite)

    if not result.wasSuccessful():
        print("\n--- nginx error.log (tail) ---")
        print(tail_log(Path(WORKDIR) / "error.log"))

        if MOCK is not None:
            print("\n--- mock requests ---")
            print(json.dumps(mock_requests(), indent=2)[:8000])

    if KEEP or not result.wasSuccessful():
        print("\nworkdir kept: %s" % WORKDIR)
    else:
        shutil.rmtree(WORKDIR, ignore_errors=True)

    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
