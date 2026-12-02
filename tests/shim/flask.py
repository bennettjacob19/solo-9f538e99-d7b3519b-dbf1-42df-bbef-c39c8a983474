"""迷你 Flask/Jinja 子集实现，仅覆盖本项目用到的 API。

本机没有 pip/docker 可用，无法安装真 Flask。该垫片用标准库 wsgiref 提供
被测代码实际使用到的 Flask 子集（路由、请求对象、jsonify、模板渲染、
redirect/abort、before_request），让 app.web / app.worker 可以在本机
端到端跑通。容器内使用 requirements.txt 中的真 Flask，本目录通过
.dockerignore 排除，不参与生产运行。
"""
from __future__ import annotations

import json as _json
import os
import re
import sys
import threading
import urllib.parse
import wsgiref.simple_server

_TOKEN_RE = re.compile(r"(\{\{.*?\}\}|\{%.*?%\})", re.S)
_BUILTINS = __builtins__ if isinstance(__builtins__, dict) else __builtins__.__dict__
_ALLOWED_BUILTINS = {
    name: _BUILTINS[name]
    for name in ("len", "str", "format", "range", "enumerate", "dict",
                 "list", "sorted", "int", "float", "bool", "round", "min", "max")
}
_EVAL_SAFE = {"__builtins__": _ALLOWED_BUILTINS}
_local = threading.local()
_current_app = None


class _JinjaWrapper:
    """模拟 Jinja 的属性/下标回退：foo.bar 先找属性，再找键，再当空串。"""

    def __init__(self, value):
        object.__setattr__(self, "_v", value)

    def __getattr__(self, name):
        value = object.__getattribute__(self, "_v")
        if hasattr(value, name):
            return _wrap(getattr(value, name))
        try:
            if name in value:
                return _wrap(value[name])
        except TypeError:
            pass
        raise AttributeError(name)

    def __getitem__(self, key):
        value = object.__getattribute__(self, "_v")
        try:
            return _wrap(value[key])
        except (KeyError, IndexError, TypeError):
            return _wrap("")

    def __str__(self):
        return str(object.__getattribute__(self, "_v"))

    def __bool__(self):
        return bool(object.__getattribute__(self, "_v"))

    def __iter__(self):
        return (_wrap(i) for i in object.__getattribute__(self, "_v"))

    def __eq__(self, other):
        other_v = object.__getattribute__(other, "_v") \
            if isinstance(other, _JinjaWrapper) else other
        return object.__getattribute__(self, "_v") == other_v

    def __ne__(self, other):
        return not self.__eq__(other)

    def __hash__(self):
        return hash(str(object.__getattribute__(self, "_v")))


def _wrap(value):
    if isinstance(value, _JinjaWrapper):
        return value
    if isinstance(value, (dict, list, tuple)):
        return _JinjaWrapper(value)
    return value


# ------------------------------------------------------------ 迷你 Jinja

class _Template:
    def __init__(self, source: str, globals_: dict):
        self.globals = globals_
        tokens = [t for t in _TOKEN_RE.split(source)]
        nodes, _ = self._parse(tokens, 0, stop=None)
        self.code = compile(
            "def _render():\n"
            "    out=[]\n" + self._emit(nodes, 1) + "    return ''.join(out)\n",
            "<shim-template>",
            "exec",
        )

    def _parse(self, parts, i, stop):
        """递归解析节点。

        约定：遇到与 stop（"if"/"for"）配套的控制标签（else/elif/endif/endfor）
        时，返回 ``(nodes, control_index)``，其中 control_index 指向该控制标签
        本身（不消费），由 ``_parse_block`` 统一消费；stop=None 时遇到
        endif/endfor/else/elif 即报错，走到结尾正常返回。
        """
        nodes = []
        while i < len(parts):
            part = parts[i]
            if part.startswith("{{"):
                nodes.append(("var", part[2:-2].strip()))
                i += 1
            elif part.startswith("{%"):
                stmt = part[2:-2].strip()
                head = stmt.split()[0] if stmt else ""
                if head in ("if", "for"):
                    block, else_block, i = self._parse_block(parts, i + 1, head)
                    nodes.append((head, stmt, block, else_block))
                elif head in ("endif", "endfor", "else", "elif"):
                    if stop in ("if", "for"):
                        return nodes, i  # 控制标签留给 _parse_block
                    raise SyntaxError(f"unexpected {head}")
                else:
                    nodes.append(("stmt", stmt))
                    i += 1
            else:
                nodes.append(("text", part))
                i += 1
        if stop is not None:
            raise SyntaxError(f"unclosed {stop}")
        return nodes, i

    def _parse_block(self, parts, i, kind):
        """解析一个 ``{% if %}``/``{% for %}`` 块到闭合标签之后。

        返回 ``(body, else_block, next_i)``；``else_block`` 是节点列表或 None，
        支持 ``{% else %}`` 与 ``{% elif %}`` 链（elif 折叠为 else 内的嵌套 if）。
        """
        body, j = self._parse(parts, i, stop=kind)
        else_block, next_i = self._parse_chain_tail(parts, j, kind)
        return body, else_block, next_i

    def _parse_chain_tail(self, parts, j, kind):
        """j 指向主 body 之后遇到的第一个控制标签（elif/else/闭合）。

        返回 ``(else_block, next_i)``：else_block 是挂到当前块节点 else 分支的
        节点列表（无 else 时为 None）；next_i 为闭合标签之后的索引。
        """
        end_head = "endif" if kind == "if" else "endfor"
        stmt = parts[j][2:-2].strip()
        head = stmt.split()[0] if stmt else ""
        if head == end_head:
            return None, j + 1
        if head == "else":
            else_body, k = self._parse(parts, j + 1, stop=kind)
            end_stmt = parts[k][2:-2].strip()
            if end_stmt.split()[0] != end_head:
                raise SyntaxError(f"expected {end_head}, got {end_stmt}")
            return else_body, k + 1
        if head == "elif":
            elif_stmt = stmt
            elif_body, k = self._parse(parts, j + 1, stop=kind)
            # 剩余链作为该 elif 嵌套 if 的 else 分支
            rest_else, next_i = self._parse_chain_tail(parts, k, kind)
            nested = ("if", elif_stmt, elif_body, rest_else)
            return [nested], next_i
        raise SyntaxError(f"unexpected block tag {head}")

    def _emit(self, nodes, indent):
        pad = "    " * indent
        out = []
        for node in nodes:
            kind = node[0]
            if kind == "text":
                out.append(f"{pad}out.append({node[1]!r})\n")
            elif kind == "var":
                out.append(f"{pad}out.append(str({self._expr(node[1])}))\n")
            elif kind == "stmt":
                out.append(f"{pad}{node[1]}\n")
            elif kind == "if":
                # 节点 stmt 可能是 "if cond"（原始 if）或折叠进来的 "elif cond"
                cond = re.sub(r"^(?:if|elif)\s+", "", node[1].strip())
                out.append(f"{pad}if {self._expr(cond)}:\n")
                body = self._emit(node[2], indent + 1)
                out.append(body or f"{'    ' * (indent + 1)}pass\n")
                if node[3] is not None:
                    out.append(f"{pad}else:\n")
                    eb = self._emit(node[3], indent + 1)
                    out.append(eb or f"{'    ' * (indent + 1)}pass\n")
            elif kind == "for":
                m = re.match(r"for\s+(.+?)\s+in\s+(.+)", node[1])
                targets, iterable = m.group(1).strip(), m.group(2).strip()
                out.append(f"{pad}for {targets} in {self._expr(iterable)}:\n")
                body = self._emit(node[2], indent + 1)
                out.append(body or f"{'    ' * (indent + 1)}pass\n")
                if node[3] is not None:
                    # Jinja for-else：迭代为空时执行 else 块
                    out.append(f"{pad}else:\n")
                    eb = self._emit(node[3], indent + 1)
                    out.append(eb or f"{'    ' * (indent + 1)}pass\n")
        return "".join(out)

    @staticmethod
    def _expr(expr: str) -> str:
        # 过滤器 a|b 或 a|b(arg) 转函数调用（从右向左折叠）
        while "|" in expr:
            left, _, filt = expr.rpartition("|")
            filt = filt.strip()
            if "(" in filt:
                name, args = filt.split("(", 1)
                name = name.strip()
                args = args.rstrip(")")
                if name == "format":
                    # Jinja format 过滤器等价于 printf 风格的 % 运算
                    expr = f"(({left.strip()}) % ({args}))"
                else:
                    expr = f"{name}({left.strip()}, {args})"
            else:
                name = filt
                if name == "format":
                    expr = f"({left.strip()} % ())"
                else:
                    expr = f"{name}({left.strip()})"
        return expr

    def render(self, **ctx):
        merged = dict(_EVAL_SAFE)
        # Jinja 风格包装：dict/list 支持属性回退
        for k, v in self.globals.items():
            merged[k] = _wrap(v)
        for k, v in ctx.items():
            merged[k] = _wrap(v)
        exec(self.code, merged)
        return merged["_render"]()


class _Environment:
    def __init__(self):
        self.globals: dict = {}


# ------------------------------------------------------------ 请求/响应

class _Request:
    def __init__(self, environ):
        self.environ = environ
        self.method = environ["REQUEST_METHOD"]
        self.path = environ["PATH_INFO"]
        self.endpoint = None
        length = int(environ.get("CONTENT_LENGTH") or 0)
        self._raw = environ["wsgi.input"].read(length) if length else b""
        parsed = urllib.parse.parse_qs(self._raw.decode())
        self.form = {k: v[0] for k, v in parsed.items()}

    def get_json(self, force=False, silent=False):
        try:
            return _json.loads(self._raw.decode())
        except (_json.JSONDecodeError, UnicodeDecodeError):
            if silent:
                return None
            raise


class _RequestProxy:
    def __getattr__(self, name):
        return getattr(_local.request, name)


request = _RequestProxy()


class _Response(Exception):
    def __init__(self, body=b"", status=200, headers=None, mimetype="text/html"):
        super().__init__(status)
        if isinstance(body, str):
            body = body.encode()
        self.body = body
        self.status = status
        self.headers = {"Content-Type": mimetype}
        if headers:
            self.headers.update(headers)


def _abort(code, description=""):
    raise _Response((description or str(code)).encode(), code)


# 与真 Flask 同名导出
Response = _Response


# ------------------------------------------------------------ Flask 应用

class Flask:
    def __init__(self, name):
        self.name = name
        self.jinja_env = _Environment()
        self._routes = []
        self._before = []
        self._template_dir = None
        global _current_app
        _current_app = self

    def _find_template_dir(self):
        if self._template_dir:
            return self._template_dir
        # Flask 约定：使用本 app 的模块（import 名为 web 所在包）同级 templates
        import sys as _sys
        module = _sys.modules.get("app.web") or _sys.modules.get("__main__")
        base = os.path.dirname(os.path.abspath(module.__file__))
        self._template_dir = os.path.join(base, "templates")
        return self._template_dir

    def route(self, rule, methods=("GET",)):
        def deco(fn):
            pattern, names = self._compile_rule(rule)
            # 同一路径可能注册多个方法（Flask 允许分开用 @get/@post），合并处理
            for entry in self._routes:
                if entry[0] == rule:
                    entry[2].update({m: fn for m in methods})
                    return fn
            self._routes.append(
                (rule, pattern, {m: fn for m in methods}, names)
            )
            return fn
        return deco

    def get(self, rule):
        return self.route(rule, ("GET",))

    def post(self, rule):
        return self.route(rule, ("POST",))

    @staticmethod
    def _compile_rule(rule):
        names = re.findall(r"<(\w+)>", rule)
        pattern = "^" + re.sub(r"<\w+>", r"([^/]+)", rule) + "$"
        return re.compile(pattern), names

    def before_request(self, fn):
        self._before.append(fn)
        return fn

    def render_template(self, name, **ctx):
        with open(os.path.join(self._find_template_dir(), name), encoding="utf-8") as f:
            return _Template(f.read(), self.jinja_env.globals).render(**ctx)

    def run(self, host="127.0.0.1", port=5000, **options):
        import socketserver

        # 垫片默认即多线程服务器；真实 Flask 中由 threaded=True 开启，
        # 长轮询挂起时心跳/页面/metrics 才能并发。其余选项（如 debug）忽略。
        class ThreadingWSGIServer(socketserver.ThreadingMixIn,
                                 wsgiref.simple_server.WSGIServer):
            daemon_threads = True

        # make_server 负责完整初始化（含 self.application），再换多线程类
        server = wsgiref.simple_server.make_server(
            host, port, self.wsgi_app,
            server_class=ThreadingWSGIServer,
        )
        print(f" * shimflask serving on http://{host}:{port}", flush=True)
        server.serve_forever()

    def wsgi_app(self, environ, start_response):
        req = _Request(environ)
        _local.request = req
        try:
            handler, kwargs = self._match(req)
            req.endpoint = getattr(handler, "__name__", None)
            for fn in self._before:
                fn()
            result = handler(**kwargs)
            resp = self._to_response(result)
        except _Response as r:
            resp = r
        except Exception as exc:
            import traceback
            traceback.print_exc()
            resp = _Response(f"500 {type(exc).__name__}: {exc}", 500)
        reason = wsgiref.simple_server.BaseHTTPRequestHandler.responses.get(
            resp.status, ("OK", ""))[0]
        start_response(
            f"{resp.status} {reason}",
            list(resp.headers.items()) + [("Content-Length", str(len(resp.body)))],
        )
        return [resp.body]

    @staticmethod
    def _to_response(result):
        """支持 Flask 视图返回 (response, status) / (body, status, headers) 元组。"""
        if isinstance(result, _Response):
            return result
        if isinstance(result, tuple):
            body, *rest = result
            status = rest[0] if rest else 200
            headers = rest[1] if len(rest) > 1 else None
            if isinstance(body, _Response):
                body.status = status
                if headers:
                    body.headers.update(headers)
                return body
            if not isinstance(body, (bytes, str)):
                body = _json.dumps(body, ensure_ascii=False).encode()
            return _Response(body, status, headers)
        return _Response(result)

    def _match(self, req):
        for _rule, pattern, handlers, names in self._routes:
            m = pattern.match(req.path)
            if not m:
                continue
            handler = handlers.get(req.method)
            if handler is None:
                _abort(405)
            return handler, dict(zip(names, m.groups()))
        _abort(404)


def jsonify(obj):
    return _Response(_json.dumps(obj, ensure_ascii=False).encode(),
                     mimetype="application/json")


def redirect(location, code=302):
    return _Response(b"", code, {"Location": location})


def abort(code, description=""):
    _abort(code, description)


def url_for(endpoint, **kwargs):
    # 本项目仅 url_for("index")
    return "/" if endpoint == "index" else "/" + endpoint


def render_template(name, **ctx):
    if _current_app is None:
        raise RuntimeError("no Flask app")
    return _current_app.render_template(name, **ctx)
