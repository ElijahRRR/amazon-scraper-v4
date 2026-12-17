"""Amazon 质询页 / 拦截页识别 —— 纯函数，零第三方依赖。

为什么有这个模块（2026-12-16 复盘）
====================================
线上连续几波「采到降级页」，失败明细里是成片的 ``parse_error / 标题为空``，
但人工打开同一个商品页一切正常。抓到原始响应后才看清，worker 拿到的根本不是
商品页，而是 Amazon 的**人机质询页**，而当时的拦截判断
（``AmazonSession.is_blocked`` / ``is_captcha``）只认识 403/503、
``validateCaptcha``、``Robot Check`` 和 API 封锁页，这两种新页面一个都不认识：

1. **checkpoint 页**（「Continue shopping」）
   ``/dp/<asin>`` 被 302 到 ``/checkpoint/continue?token=...``，HTTP 200，
   约 270–295 KB —— 带**完整的导航栏**，所以配送邮编挂件、页脚都在，
   体积也和正常商品页一个量级；正文只有一个
   ``<form action="/checkpoint/validate" id="checkpointForm">`` 和一颗按钮。
   页面里没有 ``captcha`` 字样、没有 ``<title>``、没有 ``#productTitle``。
   于是它一路穿过拦截判断进了解析器，解析器理所当然抽不到标题，
   最后被记成「标题为空」——一个听起来像解析器问题的拦截。

2. **AWS WAF 质询页**
   HTTP **202**，响应头 ``x-amzn-waf-action: challenge``，正文约 2 KB，
   只有一段加载 ``challenge.js`` 的脚本（``window.gokuProps`` /
   ``window.awsWafCookieDomainList``），需要执行 JavaScript 才能换到令牌。
   202 不在「>= 300 才算失败」的判断里，于是首页被质询时 session 初始化
   照常往下走：没有 cookie → 切邮编 POST 返回 200 空正文 → 被当成成功。

这里只做**识别**，不做任何自动通过质询的事情：识别出来之后按「被拦截」处理
（换 session、如实上报），不提交质询表单、不求解令牌。

为什么是独立模块而不是写进 session.py
======================================
``worker/session.py`` 在模块级 ``import curl_cffi``，测试环境不一定装得上；
而解析器（``worker/parser.py``）也要用同一套特征做纵深防御。判定只有一份真源，
两边都从这里 import —— 与 ``worker/ziputil.py`` 是同一个思路。
"""
from typing import Mapping, Optional
from urllib.parse import urlsplit

# ── 质询页类型标签（会出现在 error_detail 里，给人和日志看）──────────────
CHECKPOINT = "checkpoint"   # /checkpoint/continue「Continue shopping」人机验证页
WAF = "waf"                 # AWS WAF 质询（x-amzn-waf-action / challenge.js 壳页）
HTTP_202 = "http202"        # 202 但没有可识别的 WAF 特征（同样不是可解析的页面）

#: checkpoint 页的正文特征。任意命中一条即可（配合下面的「没有商品标题」护栏）。
#: 三条都来自同一张真实样本（tests/fixtures/blockpage/README.md），互为备份：
#: Amazon 改掉其中一个 id 时另外两条还在。
_CHECKPOINT_BODY_MARKERS = (
    'action="/checkpoint/validate"',
    'id="checkpointForm"',
    'id="tmms-challenge"',
)

#: AWS WAF 质询壳页的正文特征。
_WAF_BODY_MARKERS = (
    "awsWafCookieDomainList",
    "gokuProps",
)

#: 正常商品页一定有、质询页一定没有的锚点。只用于给**正文特征**兜底：
#: 万一哪天正常商品页里内嵌了同名表单/脚本（比如浮层形式的验证），
#: 有商品标题的页面仍然交给解析器，而不是整页丢弃。
_PRODUCT_TITLE_MARKER = 'id="productTitle"'

#: WAF 壳页的体积上限（字符）。实测样本约 2 KB；正常页面可能为了预取令牌
#: 也引用 challenge.js，所以正文特征只在「小页面」上才算数。
#: 取值与 API 封锁页的既有阈值（session.is_blocked / parser._check_block）一致。
_WAF_MAX_LEN = 20000

_WAF_HEADER = "x-amzn-waf-action"


def is_checkpoint_url(url: Optional[str]) -> bool:
    """最终 URL 是否落在 Amazon 的 checkpoint 路径下。

    只看 path 的**第一段**，并排除带 ``/dp/`` / ``/gp/`` 的路径：商品 URL 的
    slug 是任意文本，``/Checkpoint/dp/B0...`` 这种（书名就叫 Checkpoint）
    不能被当成质询页。
    """
    if not url:
        return False
    try:
        path = urlsplit(str(url)).path or ""
    except ValueError:
        return False
    if not path.startswith("/checkpoint/"):
        return False
    return "/dp/" not in path and "/gp/" not in path


def _header_get(headers, name: str) -> str:
    """大小写不敏感地取一个响应头；任何形态的 headers（或没有）都不抛。"""
    if not headers:
        return ""
    try:
        val = headers.get(name)
        if val is None and isinstance(headers, Mapping):
            lname = name.lower()
            for k, v in headers.items():
                if str(k).lower() == lname:
                    val = v
                    break
    except Exception:
        return ""
    return str(val).strip() if val else ""


def detect_challenge(status_code, url, headers, text) -> Optional[str]:
    """判断一个响应是不是 Amazon 的质询页。是则返回类型标签，否则返回 None。

    参数全部允许缺失（None / 空串）：调用方可能只有正文（解析器），
    也可能只有状态码和头（切邮编的 POST）。

    判定顺序按「证据强度」从高到低：
      1. ``x-amzn-waf-action`` 响应头 —— WAF 自己声明的动作，最硬；
      2. 最终 URL 在 ``/checkpoint/`` 下 —— 重定向目标本身就是答案；
      3. 正文特征（checkpoint 表单 / WAF 壳页脚本）—— 带护栏；
      4. 裸 202 —— 对商品页 GET 来说永远不是一张可解析的页面。
    """
    if _header_get(headers, _WAF_HEADER):
        return WAF

    if is_checkpoint_url(url):
        return CHECKPOINT

    body = text or ""
    if body:
        has_product = _PRODUCT_TITLE_MARKER in body
        if not has_product and any(m in body for m in _CHECKPOINT_BODY_MARKERS):
            return CHECKPOINT
        if (len(body) < _WAF_MAX_LEN and not has_product
                and any(m in body for m in _WAF_BODY_MARKERS)):
            return WAF

    if status_code == 202:
        return HTTP_202

    return None


#: 诊断文本里路径的长度上限（商品 slug 可以很长）。
_PATH_MAX = 80


def describe_response(status_code, reason, body_len, url, *, expect_in_path=None) -> str:
    """把一个响应压成一行诊断文本，恒以 ``HTTP <状态码>`` 开头。

        HTTP 200 checkpoint len=295324 path=/checkpoint/continue
        HTTP 202 waf len=2007
        HTTP 503 len=2671

    组成：状态码 → 拦截类型（``reason``，空则省略）→ 正文字节数（None 则省略）
    → 最终 URL 的**路径**。

    失败明细以前只有 ``HTTP 200`` 或者干脆只有「标题为空」，看不出拿到的是
    2 KB 的壳页、280 KB 的质询页，还是一张 2 MB 的正常页面；也看不出请求有没有
    被重定向走。这三样（状态码、正文长度、最终路径）正是 2026-12-16 那次排查里
    缺的东西。

    - 路径**不带 query**：质询 token、搜索关键词都在 query 里，不该进失败明细。
    - 路径只在「有信息量」时才写：首页 ``/`` 不写；落在了本来就该去的地方
      也不写。写出来的路径 = 请求被带去了别处。「本来该去哪」由调用方用
      ``expect_in_path`` 说明（大小写不敏感），两种写法：

        * 以 ``/`` 开头 —— 一条完整路径，须**相等**（列表页 ``/s``、
          切邮编接口）。不用「包含」：``/s`` 是 ``/ap/signin`` 的子串。
        * 其它 —— 路径片段，**包含**即可（商品页的 ASIN，前面的 slug 不固定）。
    - 这里是唯一一处拼这个格式的地方（session 与 engine 都调它）；
      前端 ``tasks.html`` 的 ``describeResponse`` 按同一格式解析。
    """
    parts = [f"HTTP {status_code if status_code is not None else '?'}"]
    if reason:
        parts.append(str(reason))
    if body_len is not None:
        parts.append(f"len={body_len}")
    try:
        path = urlsplit(str(url or "")).path or ""
    except ValueError:
        path = ""
    if path and path != "/" and not _is_expected_path(path, expect_in_path):
        parts.append(f"path={path[:_PATH_MAX]}")
    return " ".join(parts)


def _is_expected_path(path: str, expect) -> bool:
    if not expect:
        return False
    want, got = str(expect).upper(), path.upper()
    if want.startswith("/"):
        return got.rstrip("/") == want.rstrip("/")
    return want in got


__all__ = [
    "CHECKPOINT", "WAF", "HTTP_202",
    "detect_challenge", "is_checkpoint_url", "describe_response",
]
