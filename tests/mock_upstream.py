#!/usr/bin/env python3
"""
Mock OpenAI-compatible upstream for ngx_ai_aggregator_module tests.

Only the Python standard library is used.

Behaviour knobs (per request headers):
  X-Mock-Status: <int>          return that status with an OpenAI-style error
  X-Mock-Mode: abort            close the connection without a response
  X-Mock-Mode: invalid-json     return malformed JSON
  X-Mock-Mode: sse              force an SSE response
  X-Mock-Mode: chunked          non-SSE JSON, but with Transfer-Encoding: chunked
  X-Mock-Delay: <seconds>       sleep before responding
  X-Mock-Padding: <bytes>       pad the JSON response body with N bytes
  X-Mock-Usage-Style: <style>   embeddings / responses / none / tail（usage 移到末尾）
  X-Mock-First-Delay: <sec>     sleep before the first SSE chunk
  X-Mock-Chunk-Delay: <sec>     sleep between SSE chunks

The non-stream response includes a `_mock` object with the headers and body
that actually reached the upstream, which lets tests verify header stripping
and model rewriting without out-of-band inspection.

Standalone:
  python3 mock_upstream.py --port 0
  -> prints "mock upstream listening on 127.0.0.1:<port>"
"""

import argparse
import json
import socket
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


DEFAULT_MODELS = ["gpt-4o", "gpt-4o-mini", "discovered-model"]


def _as_float(value, default=0.0):
    try:
        return float(value) if value is not None else default
    except (TypeError, ValueError):
        return default


class MockState:
    def __init__(self):
        self.lock = threading.Lock()
        self.requests = []

    def add(self, entry):
        with self.lock:
            self.requests.append(entry)

    def snapshot(self):
        with self.lock:
            return list(self.requests)


class MockServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, address, handler_cls, default_mode=None):
        super().__init__(address, handler_cls)
        self.state = MockState()
        # 整个 server 的默认行为，例如 "fail" 用于摘除测试
        self.default_mode = default_mode

    def handle_error(self, request, client_address):
        # Abort/slow-client tests intentionally break connections.
        pass


class MockHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "MockOpenAI/1.0"

    def log_message(self, fmt, *args):
        pass

    # ---------------------------------------------------------------- helpers

    def _header_dict(self):
        return {k: v for k, v in self.headers.items()}

    def _header_list(self):
        # Keep duplicates: a buggy gateway may forward the client's
        # Authorization *and* append the upstream key.
        return [[k, v] for k, v in self.headers.items()]

    def _read_body(self):
        te = (self.headers.get("Transfer-Encoding") or "").lower()
        if "chunked" in te:
            chunks = []
            while True:
                line = self.rfile.readline(65536).strip()
                if not line:
                    break
                try:
                    size = int(line.split(b";")[0], 16)
                except ValueError:
                    break
                if size == 0:
                    self.rfile.readline(65536)
                    break
                chunks.append(self.rfile.read(size))
                self.rfile.read(2)
            return b"".join(chunks)

        try:
            n = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            n = 0
        return self.rfile.read(n) if n > 0 else b""

    def _record(self, body):
        self.server.state.add({
            "method": self.command,
            "path": self.path,
            "headers": self._header_dict(),
            "header_list": self._header_list(),
            "body": body.decode("utf-8", "replace"),
        })

    def _send_json(self, status, obj):
        data = json.dumps(obj, separators=(",", ":")).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)
        self.wfile.flush()

    def _send_json_chunked(self, status, obj, chunk_delay=0.0):
        """非 SSE，但用 Transfer-Encoding: chunked 返回 JSON。"""
        data = json.dumps(obj, separators=(",", ":")).encode()

        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()

        size = max(1, len(data) // 3)
        parts = [data[i:i + size] for i in range(0, len(data), size)]

        for i, part in enumerate(parts):
            self._write_chunk(part)
            if chunk_delay > 0 and i < len(parts) - 1:
                time.sleep(chunk_delay)

        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()

    def _send_error_json(self, status):
        self._send_json(status, {
            "error": {
                "message": "mock error %d" % status,
                "type": "mock_error",
                "param": None,
                "code": "mock_%d" % status,
            }
        })

    def _abort(self):
        self.close_connection = True
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.connection.close()
        except OSError:
            pass

    def _write_chunk(self, data):
        self.wfile.write(("%X\r\n" % len(data)).encode() + data + b"\r\n")
        self.wfile.flush()

    def _completion(self, model, raw_body, padding=0):
        obj = {
            "id": "chatcmpl-mock",
            "object": "chat.completion",
            "created": int(time.time()),
            "model": model,
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "content": "mock reply"},
                "finish_reason": "stop",
            }],
            "usage": {
                "prompt_tokens": 1,
                "completion_tokens": 2,
                "total_tokens": 3,
            },
            "_mock": {
                "headers": self._header_dict(),
                "header_list": self._header_list(),
                "body": raw_body.decode("utf-8", "replace"),
            },
        }

        if padding > 0:
            obj["padding"] = "x" * padding

        style = (self.headers.get("X-Mock-Usage-Style") or "").lower()

        if style == "embeddings":
            obj["usage"] = {"prompt_tokens": 7, "total_tokens": 7}

        elif style == "responses":
            obj["usage"] = {"input_tokens": 4, "output_tokens": 5,
                            "total_tokens": 9}

        elif style == "none":
            obj.pop("usage", None)

        elif style == "tail":
            # 把 usage 移到响应末尾，验证与位置无关的抓取
            usage = obj.pop("usage", None)
            if usage is not None:
                obj["usage"] = usage

        return obj

    def _send_sse(self, model, req, first_delay, chunk_delay):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-cache")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()

        if first_delay > 0:
            time.sleep(first_delay)

        chunks = [
            {
                "id": "chatcmpl-mock",
                "object": "chat.completion.chunk",
                "created": int(time.time()),
                "model": model,
                "choices": [{
                    "index": 0,
                    "delta": {"role": "assistant", "content": "Hel"},
                    "finish_reason": None,
                }],
            },
            {
                "id": "chatcmpl-mock",
                "object": "chat.completion.chunk",
                "created": int(time.time()),
                "model": model,
                "choices": [{
                    "index": 0,
                    "delta": {"content": "lo"},
                    "finish_reason": None,
                }],
            },
            {
                "id": "chatcmpl-mock",
                "object": "chat.completion.chunk",
                "created": int(time.time()),
                "model": model,
                "choices": [{
                    "index": 0,
                    "delta": {},
                    "finish_reason": "stop",
                }],
            },
        ]

        include_usage = bool((req.get("stream_options") or {}).get("include_usage"))

        for i, chunk in enumerate(chunks):
            self._write_chunk(("data: " + json.dumps(chunk, separators=(",", ":")) + "\n\n").encode())
            if chunk_delay > 0 and i < len(chunks) - 1:
                time.sleep(chunk_delay)

        if include_usage:
            usage = {
                "id": "chatcmpl-mock",
                "object": "chat.completion.chunk",
                "created": int(time.time()),
                "model": model,
                "choices": [],
                "usage": {
                    "prompt_tokens": 1,
                    "completion_tokens": 2,
                    "total_tokens": 3,
                },
            }
            self._write_chunk(("data: " + json.dumps(usage, separators=(",", ":")) + "\n\n").encode())

        self._write_chunk(b"data: [DONE]\n\n")
        self.wfile.write(b"0\r\n\r\n")
        self.wfile.flush()

    # ------------------------------------------------------------------ verbs

    def do_GET(self):
        path = self.path.split("?", 1)[0]

        if path == "/v1/models":
            models = {
                "object": "list",
                "data": [{"id": m, "object": "model", "owned_by": "mock"}
                         for m in DEFAULT_MODELS],
            }

            if "chunked=1" in self.path:
                self._send_json_chunked(200, models)
            else:
                self._send_json(200, models)

            return

        if path == "/_health":
            self._send_json(200, {"status": "ok"})
            return

        if path == "/_requests":
            self._send_json(200, {"requests": self.server.state.snapshot()})
            return

        self._send_json(404, {
            "error": {"message": "not found", "type": "invalid_request_error",
                      "param": None, "code": "not_found"},
        })

    def do_POST(self):
        try:
            self._handle_post()
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def _handle_post(self):
        body = self._read_body()
        self._record(body)

        path = self.path.split("?", 1)[0]

        if path == "/_reset":
            with self.server.state.lock:
                self.server.state.requests.clear()
            self._send_json(200, {"ok": True})
            return

        if path not in ("/v1/chat/completions", "/v1/completions",
                        "/v1/embeddings", "/v1/audio/speech"):
            self._send_json(404, {
                "error": {"message": "mock: unknown path",
                          "type": "invalid_request_error",
                          "param": None, "code": "not_found"},
            })
            return

        if self.server.default_mode == "fail":
            self._send_error_json(503)
            return

        if (self.headers.get("X-Mock-Mode") or "") == "abort":
            self._abort()
            return

        status_header = self.headers.get("X-Mock-Status")
        if status_header:
            try:
                self._send_error_json(int(status_header))
                return
            except ValueError:
                pass

        if (self.headers.get("X-Mock-Mode") or "") == "invalid-json":
            data = b"{not json"
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
            self.wfile.flush()
            return

        delay = _as_float(self.headers.get("X-Mock-Delay"))
        if delay > 0:
            time.sleep(delay)

        try:
            req = json.loads(body) if body else {}
        except Exception:
            req = {}

        if not isinstance(req, dict):
            req = {}

        model = req.get("model") or "mock"
        if not isinstance(model, str):
            model = "mock"

        mode = (self.headers.get("X-Mock-Mode") or "").lower()
        stream = bool(req.get("stream")) or mode == "sse"

        try:
            padding = int(self.headers.get("X-Mock-Padding") or 0)
        except ValueError:
            padding = 0

        if mode == "chunked":
            self._send_json_chunked(
                200,
                self._completion(model, body, padding),
                _as_float(self.headers.get("X-Mock-Chunk-Delay")),
            )
            return

        if stream:
            self._send_sse(
                model,
                req,
                _as_float(self.headers.get("X-Mock-First-Delay")),
                _as_float(self.headers.get("X-Mock-Chunk-Delay")),
            )
            return

        self._send_json(200, self._completion(model, body, padding))


def start_mock(host="127.0.0.1", port=0, default_mode=None):
    """Start the mock in a daemon thread; returns the server object."""
    server = MockServer((host, port), MockHandler, default_mode=default_mode)
    thread = threading.Thread(target=server.serve_forever,
                              name="mock-upstream", daemon=True)
    thread.start()
    return server


def start_tls_mock(host, certfile, keyfile, default_mode=None):
    """Start a TLS-wrapped mock; returns the server object."""
    server = MockServer((host, 0), MockHandler, default_mode=default_mode)

    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(certfile, keyfile)

    server.socket = context.wrap_socket(server.socket, server_side=True)

    thread = threading.Thread(target=server.serve_forever,
                              name="tls-mock-upstream", daemon=True)
    thread.start()
    return server


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0)
    args = parser.parse_args()

    server = MockServer((args.host, args.port), MockHandler)
    print("mock upstream listening on %s:%d"
          % (args.host, server.server_address[1]), flush=True)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
