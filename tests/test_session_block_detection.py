"""AmazonSession：质询页**只贴标签**，初始化 / 切邮编的判定保持原样（PR #27 的重做版）。

背景
====
PR #27 一次做了两件事：
  1. 认出 Amazon 的质询页（checkpoint「Continue shopping」、AWS WAF 202 壳页），
     把失败原因如实写进明细；
  2. 顺手把判定改严了 —— 首页 202 / WAF 壳页算初始化失败、邮编 POST 回
     200 + 非 JSON 算失败、``is_blocked`` 认质询页。
合并后线上采集速度从每分钟几千条掉到几百条（session 一个个建不起来），#28 整体回退。

重做的规则：**判定一律回到 #27 之前（98d4190）的样子，只保留第 1 件事里的标签。**
本文件把这条规则钉住。凡是 #27 曾经改过判定的地方，这里都有一条「回到旧行为」的
用例，docstring 里写着为什么；标签相关的用例照旧在。

这里用的是**真的** ``worker.session.AmazonSession``（需要 curl_cffi；装不上就整体跳过，
纯识别规则另有 tests/test_blockpage.py 兜着）。不发任何网络请求：
``AsyncSession`` 换成按脚本回放的假对象，``asyncio.sleep`` 换成只记录时长的空操作
（记下来的时长本身也是被钉住的流程的一部分）。

五组：
  A. is_blocked 只认旧规则；challenge_kind / block_reason / describe_response 只贴标签
  B. _set_zip_code：旧判定（200 + 非 JSON / 非对象 JSON 算「请求已发送」）+ 失败原因
  C. initialize()：只有首页 >= 300 才放弃这一轮；202 / WAF 壳页照常往下走
  D. change_zip_code：旧的回滚（尽力而为、结果不看）；验证没通过的原因不被回滚抹掉
  E. 标签函数自己出错时，上面三样的流程一步都不变（最重要的一条性质）
"""
import asyncio
import contextlib
import gzip
import json
import logging
import os
import sys
import types
import unittest
from unittest import mock

_REPO_ROOT = os.environ.get("REPO_ROOT") or os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))
)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

try:
    import curl_cffi  # noqa: F401
    _HAVE_CURL = True
except ImportError:  # pragma: no cover
    _HAVE_CURL = False

if _HAVE_CURL:
    # 别的测试文件可能在 sys.modules 里留了一个 worker.session 的桩
    # （AmazonSession=object）。这里要的是真模块。
    _mod = sys.modules.get("worker.session")
    if _mod is not None and not hasattr(_mod, "AsyncSession"):
        del sys.modules["worker.session"]
    from worker import blockpage
    from worker import session as session_mod
    from worker.session import AmazonSession

FIXTURES = os.path.join(_REPO_ROOT, "tests", "fixtures", "blockpage")

DP_URL = "https://www.amazon.com/dp/B0GGBC1MFS?th=1&psc=1"
CHECKPOINT_URL = "https://www.amazon.com/checkpoint/continue?token=v1.SECRET-TOKEN-VALUE"
HOME_URL = "https://www.amazon.com/"

_saved_log_level = 0


def setUpModule():
    # 在这里读「之前的级别」，不在 import 时读：两种 runner 都是先 import 完所有
    # 测试文件再开跑，import 时读到的是别的文件还没来得及设的值，恢复时就会把
    # 它们的设置冲掉。
    global _saved_log_level
    _saved_log_level = logging.root.manager.disable
    logging.disable(logging.CRITICAL)


def tearDownModule():
    logging.disable(_saved_log_level)


def load(name: str) -> str:
    with open(os.path.join(FIXTURES, name), "rb") as f:
        raw = f.read()
    if name.endswith(".gz"):
        raw = gzip.decompress(raw)
    return raw.decode("utf-8")


def run(coro):
    """自持事件循环（不要用 asyncio.get_event_loop()，见 tests/conftest.py）。"""
    loop = asyncio.new_event_loop()
    try:
        return loop.run_until_complete(coro)
    finally:
        loop.close()


class Resp:
    """最小响应对象：只有 AmazonSession 实际读的那几个属性。"""

    def __init__(self, status=200, text="", url=DP_URL, headers=None):
        self.status_code = status
        self.text = text
        self.content = text.encode("utf-8")
        self.url = url
        self.headers = headers or {}

    def json(self):
        return json.loads(self.text)


def home_page(zip_code="10001"):
    """一张正常首页：有 cookie 可种（由 FakeHttp 负责），配送挂件显示目标邮编。"""
    return Resp(200, (
        "<html><head><title>Amazon.com</title></head><body>"
        '<span id="glow-ingress-line2">New York %s‌</span>' % zip_code
        + "<p>filler</p>" * 200 + "</body></html>"), url=HOME_URL)


def zip_ok():
    return Resp(200, json.dumps({"isValidAddress": 1, "successful": 1,
                                 "address": {"zipCode": "10001"}}),
                url=AmazonSession.ZIP_CHANGE_URL if _HAVE_CURL else "")


def zip_resp(status=200, text="", **kw):
    """切邮编接口自己回的响应（最终 URL 就是接口本身）。"""
    kw.setdefault("url", AmazonSession.ZIP_CHANGE_URL if _HAVE_CURL else "")
    return Resp(status, text, **kw)


def waf_resp(url=HOME_URL):
    return Resp(202, load("waf_challenge_202.html"), url=url,
                headers={"x-amzn-waf-action": "challenge"})


class _Jar:
    def __init__(self, cookies):
        self.jar = [types.SimpleNamespace(name=k, value=v) for k, v in cookies.items()]
        self._d = dict(cookies)

    def get(self, name, default=None):
        return self._d.get(name, default)


class FakeHttp:
    """按脚本回放的 AsyncSession 替身。记录每一次 get / post。"""

    def __init__(self, gets=(), posts=(), cookies=None):
        self._gets = list(gets)
        self._posts = list(posts)
        self.calls = []                 # [("GET", url) | ("POST", url)]
        self.cookies = _Jar(cookies if cookies is not None else {"session-id": "000"})
        self.closed = False

    async def get(self, url, **kw):
        self.calls.append(("GET", url))
        if not self._gets:
            raise AssertionError(f"脚本外的 GET: {url}")
        return self._gets.pop(0)

    async def post(self, url, **kw):
        self.calls.append(("POST", url))
        if not self._posts:
            raise AssertionError(f"脚本外的 POST: {url}")
        return self._posts.pop(0)

    async def close(self):
        self.closed = True

    def count(self, method):
        return sum(1 for m, _ in self.calls if m == method)

    def methods(self):
        return [m for m, _ in self.calls]


class FakeProxy:
    def __init__(self):
        self.blocked = 0

    async def get_proxy(self):
        return None

    async def report_blocked(self):
        self.blocked += 1


def make_session(zip_code="10001"):
    return AmazonSession(FakeProxy(), zip_code=zip_code)


def ready_session(http, zip_code="10001"):
    """一个「已初始化」的 session，底层换成 FakeHttp。"""
    s = make_session(zip_code)
    s._session = http
    s._initialized = True
    return s


@contextlib.contextmanager
def recorded_sleeps():
    """把 asyncio.sleep 换成只记录时长的空操作；产出那个记录列表。"""
    sleeps = []

    async def rec(delay, *_a, **_k):
        sleeps.append(delay)

    with mock.patch.object(session_mod.asyncio, "sleep", rec):
        yield sleeps


@contextlib.contextmanager
def broken_label_helpers():
    """让两个「只贴标签」的纯函数一调用就抛异常。

    AmazonSession 上所有标签方法（challenge_kind / block_reason / describe_response /
    _diag）最终都落到这两个函数上。它们出错时，标签可以变差，流程不能变。"""
    def boom(*_a, **_k):
        raise RuntimeError("label helper exploded")

    with mock.patch.object(blockpage, "detect_challenge", boom), \
            mock.patch.object(blockpage, "describe_response", boom):
        yield


# ══════════════════════════════════════════════════════════════════════
# A. 拦截判断：is_blocked 只认旧规则，质询页只贴标签
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class BlockDetectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.checkpoint = load("checkpoint_continue.html.gz")
        cls.waf = load("waf_challenge_202.html")
        cls.interstitial = load("continue_interstitial.html")
        cls.s = make_session()

    def test_checkpoint_page_is_labelled_but_not_blocked(self):
        """线上那三个请求的样子：HTTP 200、最终 URL 在 /checkpoint/continue。

        **不算被封**（is_blocked 为假）——与 #27 之前一致。#27 让 is_blocked 认它，
        于是商品页上它改走「被封」分支（计入封锁率、立即冷轮换、不再本地重试），
        合并后采集速度大幅下降，#28 回退。现在它只得到一个标签，
        流程照旧走「标题为空」（见 tests/test_engine_block_pages.py）。"""
        r = Resp(200, self.checkpoint, url=CHECKPOINT_URL)
        self.assertFalse(self.s.is_blocked(r))
        # 也不是 captcha：否则会去走图片 OCR 那条路，而这张页面没有图片。
        self.assertFalse(self.s.is_captcha(r))
        self.assertEqual(self.s.challenge_kind(r), blockpage.CHECKPOINT)
        self.assertEqual(self.s.block_reason(r), "checkpoint")

    def test_checkpoint_page_is_labelled_even_if_the_url_did_not_change(self):
        """只凭正文也认得出（重定向信息丢失 / Amazon 改成原地返回）——仍然只是标签。"""
        r = Resp(200, self.checkpoint, url=DP_URL)
        self.assertFalse(self.s.is_blocked(r))
        self.assertEqual(self.s.challenge_kind(r), blockpage.CHECKPOINT)
        self.assertEqual(self.s.block_reason(r), "checkpoint")

    def test_control_is_blocked_does_not_consult_the_challenge_rules_at_all(self):
        """对照：质询识别不管怎么变（全认 / 全不认 / 自己抛异常），is_blocked 的
        结论都不动 —— 证明它没有接回 blockpage（#27 接过，#28 回退）。"""
        normal = Resp(200, '<span id="productTitle">Widget</span>' + "<p>x</p>" * 500)
        ckpt = Resp(200, self.checkpoint, url=CHECKPOINT_URL)
        captcha = Resp(200, self.interstitial)
        expected = {id(normal): False, id(ckpt): False, id(captcha): True}

        def boom(*_a, **_k):
            raise RuntimeError("boom")

        for fake in (mock.Mock(return_value=blockpage.CHECKPOINT),
                     mock.Mock(return_value=None), boom):
            with mock.patch.object(blockpage, "detect_challenge", fake):
                for r in (normal, ckpt, captcha):
                    self.assertIs(self.s.is_blocked(r), expected[id(r)], (fake, r.text[:30]))

    def test_waf_202_is_labelled_but_not_blocked(self):
        """WAF 质询壳页（HTTP 202）：旧规则只认 403/503，202 不算被封。"""
        r = Resp(202, self.waf, url=HOME_URL, headers={"x-amzn-waf-action": "challenge"})
        self.assertFalse(self.s.is_blocked(r))
        self.assertFalse(self.s.is_captcha(r))
        self.assertEqual(self.s.challenge_kind(r), blockpage.WAF)
        self.assertEqual(self.s.block_reason(r), "waf")

    def test_bare_202_is_labelled_but_not_blocked(self):
        r = Resp(202, "<html></html>", url=DP_URL)
        self.assertFalse(self.s.is_blocked(r))
        self.assertEqual(self.s.challenge_kind(r), blockpage.HTTP_202)
        self.assertEqual(self.s.block_reason(r), "http202")

    def test_small_interstitial_is_still_a_captcha(self):
        """既有行为不变：这张页面一直由 is_captcha 认，照旧算被封。"""
        r = Resp(200, self.interstitial, url=DP_URL)
        self.assertTrue(self.s.is_captcha(r))
        self.assertTrue(self.s.is_blocked(r))
        self.assertIsNone(self.s.challenge_kind(r))
        self.assertEqual(self.s.block_reason(r), "captcha")

    def test_existing_rules_are_untouched(self):
        self.assertTrue(self.s.is_blocked(Resp(403, "")))
        self.assertTrue(self.s.is_blocked(Resp(503, "")))
        self.assertEqual(self.s.block_reason(Resp(503, "x")), "")   # 状态码本身就是原因
        api = Resp(200, "<html>contact api-services-support@amazon.com</html>")
        self.assertTrue(self.s.is_blocked(api))
        self.assertEqual(self.s.block_reason(api), "api_block")
        # API 封锁页的阈值仍是 20000 字符：大页面里出现这个邮箱不算
        big = Resp(200, "api-services-support@amazon.com" + "x" * 20000)
        self.assertFalse(self.s.is_blocked(big))
        self.assertTrue(self.s.is_blocked(Resp(200, "x", url="https://www.amazon.com/captcha/x")))

    def test_a_real_503_page_is_not_relabelled_as_an_api_block(self):
        """Amazon 的 503「Sorry! Something went wrong」页，正文里也有
        api-services-support 那行注释（和小号拦截页是同一行）。状态码已经说明了
        原因，不能因为这行注释把每一个普通的 503 都说成「API 封锁页」。"""
        body = ("<html><head><title>Sorry! Something went wrong!</title></head><body>"
                "<!-- To discuss automated access to Amazon data please contact "
                "api-services-support@amazon.com. -->" + "<p>x</p>" * 300 + "</body></html>")
        self.assertLess(len(body), 20000)
        for status in (503, 403):
            r = Resp(status, body)
            self.assertTrue(self.s.is_blocked(r))
            self.assertEqual(self.s.block_reason(r), "", status)
            self.assertEqual(self.s.describe_response(r, expect_in_path="B0GGBC1MFS"),
                             f"HTTP {status} len={len(body.encode())}")
        # 对照：同一份正文配 200，才是「API 封锁页」
        self.assertEqual(self.s.block_reason(Resp(200, body)), "api_block")

    def test_a_challenge_on_a_503_is_still_named(self):
        """比状态码更具体的信息不丢：403/503 上的质询头、验证码页照常贴标签。"""
        r = Resp(403, "x", headers={"x-amzn-waf-action": "captcha"})
        self.assertEqual(self.s.block_reason(r), blockpage.WAF)
        self.assertEqual(self.s.block_reason(Resp(503, self.interstitial)), "captcha")

    def test_404_is_never_a_block_even_with_a_challenge_body(self):
        """404 = 商品不存在，优先级最高（engine 的 404 分支依赖这一点）。"""
        self.assertFalse(self.s.is_blocked(Resp(404, self.checkpoint, url=DP_URL)))
        self.assertFalse(self.s.is_blocked(Resp(404, self.waf)))
        self.assertFalse(self.s.is_blocked(Resp(404, self.interstitial)))

    def test_normal_product_page_is_not_blocked(self):
        page = ("<html><head><title>Widget</title></head><body>"
                '<span id="productTitle">Widget</span>' + "<p>x</p>" * 500 + "</body></html>")
        r = Resp(200, page, url=DP_URL)
        self.assertFalse(self.s.is_blocked(r))
        self.assertIsNone(self.s.challenge_kind(r))
        self.assertEqual(self.s.block_reason(r), "")

    def test_none_and_stub_responses_never_raise(self):
        self.assertFalse(self.s.is_blocked(None))
        self.assertIsNone(self.s.challenge_kind(None))
        self.assertEqual(self.s.block_reason(None), "")
        self.assertEqual(self.s.describe_response(None), "无响应")

        class Bare:                    # 没有 url / headers / content 的测试桩
            status_code = 200
            text = "<html></html>"

        self.assertIsNone(self.s.challenge_kind(Bare()))
        self.assertEqual(self.s.block_reason(Bare()), "")
        self.assertEqual(self.s.describe_response(Bare()), "HTTP 200")
        self.assertEqual(self.s._diag(Bare()), "HTTP 200")

    def test_responses_whose_body_cannot_be_read_never_raise_in_label_helpers(self):
        """text / content 一读就抛（解码失败、连接已断）：标签函数照样返回。"""
        class Hostile:
            status_code = 202
            url = HOME_URL
            headers = {"x-amzn-waf-action": "challenge"}

            @property
            def text(self):
                raise UnicodeDecodeError("utf-8", b"\xff", 0, 1, "bad")

            @property
            def content(self):
                raise ConnectionError("gone")

        r = Hostile()
        self.assertEqual(self.s.challenge_kind(r), blockpage.WAF)     # 响应头就够了
        self.assertEqual(self.s.block_reason(r), "waf")
        self.assertEqual(self.s.describe_response(r), "HTTP 202 waf")
        self.assertEqual(self.s._diag(r), "HTTP 202 waf")

    def test_label_helpers_survive_the_pure_functions_raising(self):
        """blockpage 里的纯函数自己抛异常：challenge_kind / block_reason / _diag 吞掉。

        注意 describe_response（公开方法）**不**吞 blockpage.describe_response 抛出的
        异常 —— 它只对「响应缺属性」容错；session 内部所有调用点用的都是
        绝不抛的 _diag，engine 用的是同样绝不抛的 _response_diag。"""
        r = Resp(200, self.checkpoint, url=CHECKPOINT_URL)
        with broken_label_helpers():
            self.assertIsNone(self.s.challenge_kind(r))
            self.assertEqual(self.s.block_reason(r), "")
            self.assertEqual(self.s._diag(r), "HTTP 200")
            self.assertEqual(self.s._diag(Resp(503, "busy")), "HTTP 503")
            with self.assertRaises(RuntimeError):
                self.s.describe_response(r)
            # 判定本身不受影响
            self.assertFalse(self.s.is_blocked(r))
            self.assertTrue(self.s.is_blocked(Resp(200, self.interstitial)))


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class DescribeResponseTests(unittest.TestCase):
    def setUp(self):
        self.s = make_session()

    def test_checkpoint(self):
        html = load("checkpoint_continue.html.gz")
        r = Resp(200, html, url=CHECKPOINT_URL)
        self.assertEqual(
            self.s.describe_response(r),
            f"HTTP 200 checkpoint len={len(html.encode('utf-8'))} path=/checkpoint/continue")

    def test_query_string_never_leaks_into_the_description(self):
        """checkpoint 的 token、搜索关键词都在 query 里，不能进失败明细。"""
        r = Resp(200, load("checkpoint_continue.html.gz"), url=CHECKPOINT_URL)
        d = self.s.describe_response(r)
        self.assertNotIn("SECRET-TOKEN-VALUE", d)
        self.assertNotIn("token=", d)
        self.assertNotIn("?", d)

    def test_waf_on_the_home_page_has_no_path_noise(self):
        html = load("waf_challenge_202.html")
        r = Resp(202, html, url=HOME_URL, headers={"x-amzn-waf-action": "challenge"})
        self.assertEqual(self.s.describe_response(r), f"HTTP 202 waf len={len(html.encode())}")

    def test_plain_status(self):
        self.assertEqual(self.s.describe_response(Resp(503, "busy", url=DP_URL)),
                         "HTTP 503 len=4 path=/dp/B0GGBC1MFS")
        self.assertEqual(
            self.s.describe_response(Resp(503, "busy", url=DP_URL), expect_in_path="b0ggbc1mfs"),
            "HTTP 503 len=4")

    def test_very_long_paths_are_clipped(self):
        r = Resp(200, "x", url="https://www.amazon.com/" + "a" * 500)
        self.assertLessEqual(len(self.s.describe_response(r)), len("HTTP 200 len=1 path=") + 80)


# ══════════════════════════════════════════════════════════════════════
# B. _set_zip_code：旧判定 + 失败原因
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class SetZipCodeTests(unittest.TestCase):
    def _post(self, resp):
        if resp.url == DP_URL:              # 没特意指定 ⇒ 就是接口自己回的
            resp.url = AmazonSession.ZIP_CHANGE_URL
        http = FakeHttp(posts=[resp])
        s = ready_session(http)
        ok = run(s._set_zip_code())
        self.assertEqual(http.calls, [("POST", AmazonSession.ZIP_CHANGE_URL)])   # 一次，不在里面重试
        return s, ok

    def test_valid_json_answer_is_success(self):
        s, ok = self._post(zip_ok())
        self.assertTrue(ok)
        self.assertEqual(s.last_zip_error, "")

    def test_empty_body_with_200_counts_as_sent(self):
        """200 + 空正文：旧规则记作「邮编设置请求已发送 (200)」，返回 True。

        #27 把它改判为失败（理由：cookie 失效时接口就回这个），线上建 session 的
        成功率随即塌掉、采集速度大幅下降，#28 回退。邮编到底生效没有，由随后的
        验证 GET（初始化时）或商品页的配送挂件（on_fetch）去兜。"""
        s, ok = self._post(Resp(200, ""))
        self.assertTrue(ok)
        self.assertEqual(s.last_zip_error, "")

    def test_html_body_with_200_counts_as_sent(self):
        """POST 被质询页顶替（200 + HTML）：旧规则同样当「已发送」。#27 改过，已回退。"""
        s, ok = self._post(Resp(200, load("waf_challenge_202.html")))
        self.assertTrue(ok)
        self.assertEqual(s.last_zip_error, "")

    def test_a_post_that_was_sent_to_the_checkpoint_still_counts_as_sent(self):
        """POST 被重定向到 checkpoint（200 + HTML）：旧规则不看最终 URL。#27 改过，已回退。"""
        s, ok = self._post(Resp(200, load("checkpoint_continue.html.gz"), url=CHECKPOINT_URL))
        self.assertTrue(ok)
        self.assertEqual(s.last_zip_error, "")

    def test_json_that_is_not_an_object_counts_as_sent(self):
        """旧实现对 ``resp.json()`` 的结果直接 ``.get``：列表 / null / 数字 / 字符串
        没有 .get，抛 AttributeError，落进「请求已发送 (200)」那条 except ⇒ True。
        #27 把它们改判为失败，已回退 —— 这里钉住的是那条 except 的覆盖面。"""
        for body in ("[]", "[1, 2]", "null", "1", '"ok"', "true"):
            s, ok = self._post(Resp(200, body))
            self.assertTrue(ok, body)
            self.assertEqual(s.last_zip_error, "", body)

    def test_json_saying_the_address_is_invalid_is_a_failure(self):
        s, ok = self._post(Resp(200, json.dumps({"isValidAddress": 0})))
        self.assertFalse(ok)
        self.assertEqual(s.last_zip_error, "POST 200 isValidAddress!=1")

    def test_any_json_object_without_isValidAddress_equal_to_one_is_a_failure(self):
        for obj in ({}, {"isValidAddress": "1"}, {"isValidAddress": "yes"},
                    {"isValidAddress": None}, {"isValidAddress": 2}, {"successful": 1}):
            s, ok = self._post(Resp(200, json.dumps(obj)))
            self.assertFalse(ok, obj)
            self.assertEqual(s.last_zip_error, "POST 200 isValidAddress!=1", obj)

    def test_the_comparison_is_python_equality_with_one(self):
        """旧比较是 ``== 1``：JSON 的 true、1.0 在 Python 里都等于 1，算成功 —— 原样保留。"""
        for obj in ({"isValidAddress": True}, {"isValidAddress": 1.0}):
            s, ok = self._post(Resp(200, json.dumps(obj)))
            self.assertTrue(ok, obj)

    def test_non_200_is_a_failure_with_the_status_recorded(self):
        s, ok = self._post(Resp(503, "busy"))
        self.assertFalse(ok)
        self.assertEqual(s.last_zip_error, "POST HTTP 503 len=4")

    def test_any_non_200_is_a_failure_including_2xx_and_challenges(self):
        """``== 200`` 才进成功判定（旧规则）：202 WAF / 204 / 429 都是失败，原因里带标签。"""
        waf = load("waf_challenge_202.html")
        cases = (
            (Resp(202, waf, headers={"x-amzn-waf-action": "challenge"}),
             f"POST HTTP 202 waf len={len(waf.encode())}"),
            (Resp(204, ""), "POST HTTP 204 len=0"),
            (Resp(429, "slow down"), "POST HTTP 429 len=9"),
            (Resp(302, "", url=CHECKPOINT_URL), "POST HTTP 302 checkpoint len=0 path=/checkpoint/continue"),
        )
        for resp, why in cases:
            s, ok = self._post(resp)
            self.assertFalse(ok, resp.status_code)
            self.assertEqual(s.last_zip_error, why)
            self.assertNotIn("SECRET-TOKEN-VALUE", s.last_zip_error)

    def test_exception_is_a_failure_with_the_reason_recorded(self):
        class Boom(FakeHttp):
            async def post(self, url, **kw):
                raise TimeoutError("read timeout")

        s = ready_session(Boom())
        self.assertFalse(run(s._set_zip_code()))
        self.assertEqual(s.last_zip_error, "POST TimeoutError: read timeout")

    def test_no_underlying_session_is_a_failure_without_a_request(self):
        s = make_session()
        self.assertIsNone(s._session)
        self.assertFalse(run(s._set_zip_code()))

    def test_success_clears_a_previous_error(self):
        for second in (zip_ok(), zip_resp(200, "")):      # 两种成功都清
            http = FakeHttp(posts=[zip_resp(503, "busy"), second])
            s = ready_session(http)
            self.assertFalse(run(s._set_zip_code()))
            self.assertEqual(s.last_zip_error, "POST HTTP 503 len=4")
            self.assertTrue(run(s._set_zip_code()))
            self.assertEqual(s.last_zip_error, "")

    def test_there_is_no_session_suspect_flag_any_more(self):
        """#27 加过 ``zip_session_suspect``（POST 回 200 却不是裁决 ⇒ engine 强制换
        session）。连同它驱动的强制轮换一起回退了：切邮编失败从不因此换 session。"""
        self.assertFalse(hasattr(make_session(), "zip_session_suspect"))
        s, _ = self._post(Resp(200, ""))
        self.assertFalse(hasattr(s, "zip_session_suspect"))
        s, _ = self._post(Resp(503, "busy"))
        self.assertFalse(hasattr(s, "zip_session_suspect"))


# ══════════════════════════════════════════════════════════════════════
# C. initialize()
# ══════════════════════════════════════════════════════════════════════
def _init(rounds, zip_code="10001"):
    """跑一次 initialize()。每一轮 new 一个 AsyncSession；这里按轮给脚本。

    返回 (session, ok, 每轮的 FakeHttp, sleep 时长列表)。"""
    https = [FakeHttp(**r) for r in rounds]
    made = []

    def factory(*a, **kw):
        if not https:
            raise AssertionError("初始化轮数超出脚本")
        h = https.pop(0)
        made.append(h)
        return h

    s = make_session(zip_code)
    with mock.patch.object(session_mod, "AsyncSession", factory), recorded_sleeps() as sleeps:
        ok = run(s.initialize())
    return s, ok, made, sleeps


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class InitializeTests(unittest.TestCase):
    HOME = HOME_URL.rstrip("/")
    ZIP = AmazonSession.ZIP_CHANGE_URL if _HAVE_CURL else ""

    def test_happy_path(self):
        s, ok, made, sleeps = _init([dict(gets=[home_page(), home_page()], posts=[zip_ok()])])
        self.assertTrue(ok)
        self.assertTrue(s.is_ready())
        self.assertEqual(s.last_init_error, "")
        self.assertEqual(made[0].calls, [("GET", self.HOME), ("POST", self.ZIP), ("GET", self.HOME)])
        self.assertEqual(sleeps, [])

    def test_waf_challenged_home_page_goes_on_to_the_zip_post(self):
        """首页是 WAF 壳页（HTTP 202）⇒ 照常发邮编 POST、验证 GET（旧规则：>= 300 才放弃）。

        #27 让这一轮在首页就放弃（sleep 3 秒重来）。首页被质询的比例很高时几乎每次
        初始化都卡在这一步，协程大部分时间在排队等 session，采集速度从每分钟几千条
        掉到几百条，#28 回退。照旧放行时 session 能建起来。"""
        s, ok, made, sleeps = _init([dict(gets=[waf_resp(), home_page()], posts=[zip_ok()])])
        self.assertTrue(ok)
        self.assertTrue(s.is_ready())
        self.assertEqual(len(made), 1)
        self.assertEqual(made[0].calls, [("GET", self.HOME), ("POST", self.ZIP), ("GET", self.HOME)])
        self.assertEqual(s.last_init_error, "")
        self.assertEqual(sleeps, [])

    def test_waf_home_and_an_empty_zip_answer_are_left_to_the_verification(self):
        """线上那种组合（首页 202 → 邮编 POST 200 空正文）：旧规则下两步都放行，
        由验证 GET 拍板。验证页显示目标邮编 ⇒ 初始化成功。"""
        s, ok, made, sleeps = _init([dict(gets=[waf_resp(), home_page()],
                                          posts=[zip_resp(200, "")])])
        self.assertTrue(ok)
        self.assertEqual(made[0].methods(), ["GET", "POST", "GET"])
        self.assertEqual(sleeps, [])

    def test_a_challenged_verification_page_fails_the_round_and_says_why(self):
        """同一种组合，但验证页也是 WAF 壳页 ⇒ 这一轮在验证这步失败（旧流程：
        关 session、report_blocked、sleep 2）。新增的只是原因。"""
        waf = load("waf_challenge_202.html")
        one_round = lambda: dict(gets=[waf_resp(), waf_resp()], posts=[zip_resp(200, "")])  # noqa: E731
        s, ok, made, sleeps = _init([one_round() for _ in range(3)])
        self.assertFalse(ok)
        self.assertFalse(s.is_ready())
        self.assertEqual(len(made), 3)
        for h in made:
            self.assertEqual(h.methods(), ["GET", "POST", "GET"])
            self.assertTrue(h.closed)
        self.assertEqual(s.proxy_manager.blocked, 3)
        self.assertEqual(sleeps, [2, 2, 2])
        self.assertEqual(s.last_init_error,
                         f"邮编验证未通过: 验证页 HTTP 202 waf len={len(waf.encode())}")

    def test_waf_shell_served_with_200_also_goes_on(self):
        """状态码被中间层改成 200、头也没了：旧规则只看状态码，照常往下走。"""
        shell = Resp(200, load("waf_challenge_202.html"), url=HOME_URL)
        s, ok, made, _ = _init([dict(gets=[shell, home_page()], posts=[zip_ok()])])
        self.assertTrue(ok)
        self.assertEqual(made[0].count("POST"), 1)

    def test_only_300_and_above_abort_the_round(self):
        """旧判断原样：``status >= 300`` 才放弃这一轮（关 session、sleep 3、不发 POST）。
        #27 把 202 / 204 这类「2xx 但不是 200」也判成失败，已回退。"""
        for status in (202, 204, 299):
            bare = Resp(status, "<html><body>accepted</body></html>", url=HOME_URL)
            s, ok, made, sleeps = _init([dict(gets=[bare, home_page()], posts=[zip_ok()])])
            self.assertTrue(ok, status)
            self.assertEqual(made[0].methods(), ["GET", "POST", "GET"], status)
            self.assertEqual(sleeps, [], status)
        for status in (300, 403, 429, 503):
            bad = lambda: Resp(status, "busy", url=HOME_URL)  # noqa: E731
            s, ok, made, sleeps = _init([dict(gets=[bad()]) for _ in range(3)])
            self.assertFalse(ok, status)
            self.assertEqual([h.methods() for h in made], [["GET"]] * 3, status)
            self.assertTrue(all(h.closed for h in made), status)
            self.assertEqual(sleeps, [3, 3, 3], status)
            self.assertEqual(s.proxy_manager.blocked, 0, status)     # 首页失败不 report_blocked
            self.assertEqual(s.last_init_error, f"首页 HTTP {status} len=4", status)

    def test_recovers_when_a_later_round_gets_a_usable_home_page(self):
        s, ok, made, sleeps = _init([
            dict(gets=[Resp(503, "busy", url=HOME_URL)]),
            dict(gets=[home_page(), home_page()], posts=[zip_ok()]),
        ])
        self.assertTrue(ok)
        self.assertEqual(len(made), 2)
        self.assertEqual(sleeps, [3])
        self.assertEqual(s.last_init_error, "")     # 成功后不留旧原因

    def test_checkpoint_home_page_is_left_to_the_zip_post_to_decide(self):
        """checkpoint 页是 200：session 能不能用，由紧接着的邮编 POST 与验证裁决。"""
        ckpt = Resp(200, load("checkpoint_continue.html.gz"), url=CHECKPOINT_URL)
        s, ok, made, _ = _init([dict(gets=[ckpt, home_page()], posts=[zip_ok()])])
        self.assertTrue(ok)
        self.assertEqual(made[0].count("POST"), 1)

    def test_an_empty_zip_answer_counts_as_sent(self):
        """首页正常、邮编 POST 回 200 空正文 ⇒ 当作已发送，**只发一次** POST，
        接着验证（旧规则；#27 会把它重试三次、整轮判失败，已回退）。"""
        s, ok, made, sleeps = _init([dict(gets=[home_page(), home_page()],
                                          posts=[zip_resp(200, "")])])
        self.assertTrue(ok)
        self.assertEqual(made[0].methods(), ["GET", "POST", "GET"])
        self.assertEqual(sleeps, [])

    def test_zip_post_failing_three_times_fails_the_round_and_says_why(self):
        one_round = lambda: dict(gets=[home_page()], posts=[zip_resp(503, "busy")] * 3)  # noqa: E731
        s, ok, made, sleeps = _init([one_round() for _ in range(3)])
        self.assertFalse(ok)
        for h in made:
            self.assertEqual(h.methods(), ["GET", "POST", "POST", "POST"])    # 没有验证 GET
            self.assertTrue(h.closed)
        self.assertEqual(s.last_init_error, "邮编设置失败: POST HTTP 503 len=4")
        self.assertEqual(s.proxy_manager.blocked, 3)
        self.assertEqual(sleeps, [1, 1, 1, 2] * 3)

    def test_a_rejected_zip_fails_the_round_and_says_why(self):
        rej = lambda: zip_resp(200, json.dumps({"isValidAddress": 0}))  # noqa: E731
        s, ok, made, _ = _init([dict(gets=[home_page()], posts=[rej(), rej(), rej()])
                                for _ in range(3)])
        self.assertFalse(ok)
        self.assertEqual(s.last_init_error, "邮编设置失败: POST 200 isValidAddress!=1")

    def test_a_later_zip_attempt_can_still_succeed_within_the_round(self):
        s, ok, made, sleeps = _init([dict(gets=[home_page(), home_page()],
                                          posts=[zip_resp(503, "busy"), zip_ok()])])
        self.assertTrue(ok)
        self.assertEqual(made[0].methods(), ["GET", "POST", "POST", "GET"])
        self.assertEqual(sleeps, [1])
        self.assertEqual(s.last_init_error, "")

    def test_verification_mismatch_is_reported(self):
        one_round = lambda: dict(gets=[home_page(), home_page("90210")], posts=[zip_ok()])  # noqa: E731
        s, ok, _, sleeps = _init([one_round() for _ in range(3)])
        self.assertFalse(ok)
        self.assertEqual(s.last_init_error, "邮编验证未通过: 验证页显示的不是 10001")
        self.assertEqual(sleeps, [2, 2, 2])
        self.assertEqual(s.proxy_manager.blocked, 3)

    def test_exception_reason_is_recorded(self):
        class Boom(FakeHttp):
            async def get(self, url, **kw):
                raise ConnectionError("proxy CONNECT 429")

        made = []

        def factory(*a, **kw):
            made.append(Boom())
            return made[-1]

        s = make_session()
        with mock.patch.object(session_mod, "AsyncSession", factory), recorded_sleeps() as sleeps:
            ok = run(s.initialize())
        self.assertFalse(ok)
        self.assertEqual(len(made), 3)
        self.assertTrue(all(h.closed for h in made))
        self.assertEqual(sleeps, [3, 3])               # 最后一轮之后不再 sleep（旧流程）
        self.assertEqual(s.last_init_error, "ConnectionError: proxy CONNECT 429")

    def test_an_initialized_session_does_not_initialize_again(self):
        s = ready_session(FakeHttp())
        self.assertTrue(run(s.initialize()))


# ══════════════════════════════════════════════════════════════════════
# D. change_zip_code
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class ChangeZipCodeTests(unittest.TestCase):
    def test_empty_answer_switches_in_on_fetch_mode(self):
        """on_fetch 模式（verify=False）：200 空正文 = 已发送 ⇒ 切换成功（旧规则）。

        #27 把它判成失败并回滚，已回退。新邮编有没有真的生效，由下一张商品页的
        配送挂件判定（engine 的 Tier 2a）。"""
        http = FakeHttp(posts=[zip_resp(200, "")])
        s = ready_session(http, zip_code="10001")
        self.assertTrue(run(s.change_zip_code("90210", verify=False)))
        self.assertEqual(s.zip_code, "90210")
        self.assertEqual(s.last_zip_error, "")
        self.assertEqual(http.methods(), ["POST"])

    def test_a_refused_post_fails_and_rolls_back_in_memory_only(self):
        """POST 阶段就失败：只把内存里的邮编改回去，不发回滚 POST（Amazon 那边没动过）。"""
        for verify in (False, True):
            http = FakeHttp(posts=[zip_resp(503, "busy")])
            s = ready_session(http, zip_code="10001")
            self.assertFalse(run(s.change_zip_code("90210", verify=verify)))
            self.assertEqual(s.zip_code, "10001")
            self.assertEqual(http.methods(), ["POST"])
            self.assertEqual(s.last_zip_error, "POST HTTP 503 len=4")

    def test_valid_answer_switches(self):
        http = FakeHttp(posts=[zip_ok()])
        s = ready_session(http, zip_code="10001")
        self.assertTrue(run(s.change_zip_code("90210", verify=False)))
        self.assertEqual(s.zip_code, "90210")

    def test_same_or_empty_target_is_a_no_op(self):
        http = FakeHttp()
        s = ready_session(http, zip_code="10001")
        self.assertTrue(run(s.change_zip_code("10001")))
        self.assertTrue(run(s.change_zip_code("")))
        self.assertEqual(http.calls, [])

    def test_a_session_that_is_not_ready_only_remembers_the_target(self):
        s = make_session("10001")
        self.assertTrue(run(s.change_zip_code("90210")))
        self.assertEqual(s.zip_code, "90210")

    def test_resend_reports_the_old_outcome(self):
        """resend_zip_code 的返回值被 engine 用来决定「原地重采」还是「冷轮换」。
        旧规则下 200 空正文 = 已发送 ⇒ True；非 200 ⇒ False。"""
        s = ready_session(FakeHttp(posts=[zip_resp(200, "")]))
        self.assertTrue(run(s.resend_zip_code()))
        s = ready_session(FakeHttp(posts=[zip_ok()]))
        self.assertTrue(run(s.resend_zip_code()))
        s = ready_session(FakeHttp(posts=[zip_resp(503, "busy")]))
        self.assertFalse(run(s.resend_zip_code()))
        self.assertFalse(run(make_session().resend_zip_code()))    # 没就绪：不发

    # ── verify=True（ZIP_VERIFY_MODE=standalone）：POST 被接受，验证没通过 ──
    def _switch_with_verify(self, gets, rollback, http_cls=FakeHttp):
        http = http_cls(gets=gets, posts=[zip_ok(), rollback])
        s = ready_session(http, zip_code="10001")
        with recorded_sleeps() as sleeps:
            ok = run(s.change_zip_code("90210", verify=True))
        return s, ok, http, sleeps

    def test_verification_failure_reason_survives_a_successful_rollback(self):
        """回滚用的也是 _set_zip_code，成功时它会清空 last_zip_error ——
        不保护的话，engine 读到的是空串，明细里就只剩 `current=… target=…`。"""
        n = session_mod._ZIP_VERIFY_ATTEMPTS
        s, ok, http, sleeps = self._switch_with_verify(
            gets=[home_page("10001") for _ in range(n)], rollback=zip_ok())
        self.assertFalse(ok)
        self.assertEqual(s.zip_code, "10001")
        self.assertEqual(http.methods(), ["POST"] + ["GET"] * n + ["POST"])
        self.assertEqual(sleeps, [session_mod._ZIP_VERIFY_RETRY_DELAY] * (n - 1))
        self.assertEqual(s.last_zip_error, "验证页显示的不是 90210")

    def test_verification_failure_reason_is_not_replaced_by_a_failed_rollback(self):
        """回滚失败时 last_zip_error 会变成回滚那次 POST 的回应 —— 那不是
        「这次切换为什么失败」的答案（切换的 POST 是成功的）。"""
        n = session_mod._ZIP_VERIFY_ATTEMPTS
        s, ok, _, _ = self._switch_with_verify(
            gets=[home_page("10001") for _ in range(n)], rollback=zip_resp(503, "busy"))
        self.assertFalse(ok)
        self.assertEqual(s.last_zip_error, "验证页显示的不是 90210")

    def test_the_rollback_is_best_effort_and_its_outcome_is_ignored(self):
        """旧流程：回滚 POST 不管成败（503 / 429 / 拒绝 / 空正文 / 网络异常），
        结果都一样 —— 返回 False、内存里回到 10001、session 不做任何标记。

        #27 在回滚没成功时把 session 标成「可疑」并让 engine 强制换掉，已回退。"""
        class Boom:
            pass

        class RollbackRaises(FakeHttp):
            async def post(self_, url, **kw):
                if any(m == "GET" for m, _ in self_.calls):     # 验证之后的那次 = 回滚
                    self_.calls.append(("POST", url))
                    raise ConnectionError("reset by peer")
                return await super().post(url, **kw)

        n = session_mod._ZIP_VERIFY_ATTEMPTS
        rollbacks = (
            zip_ok(),
            zip_resp(503, "busy"),
            zip_resp(429, "slow down"),
            zip_resp(200, ""),
            zip_resp(200, json.dumps({"isValidAddress": 0})),
            Boom,
        )
        outcomes = []
        for rollback in rollbacks:
            if rollback is Boom:
                s, ok, http, sleeps = self._switch_with_verify(
                    gets=[home_page("10001") for _ in range(n)], rollback=zip_ok(),
                    http_cls=RollbackRaises)
                label = "exception"
            else:
                s, ok, http, sleeps = self._switch_with_verify(
                    gets=[home_page("10001") for _ in range(n)], rollback=rollback)
                label = (rollback.status_code, rollback.text[:20])
            self.assertFalse(hasattr(s, "zip_session_suspect"), label)
            outcomes.append((ok, s.zip_code, http.methods(), s.last_zip_error, sleeps,
                             s.is_ready()))
        expected = (False, "10001", ["POST"] + ["GET"] * n + ["POST"],
                    "验证页显示的不是 90210",
                    [session_mod._ZIP_VERIFY_RETRY_DELAY] * (n - 1), True)
        self.assertEqual(outcomes, [expected] * len(rollbacks))

    def test_a_challenged_verification_page_is_the_reported_reason(self):
        n = session_mod._ZIP_VERIFY_ATTEMPTS
        waf = load("waf_challenge_202.html")
        s, ok, _, _ = self._switch_with_verify(
            gets=[waf_resp() for _ in range(n)], rollback=zip_ok())
        self.assertFalse(ok)
        self.assertEqual(s.last_zip_error, f"验证页 HTTP 202 waf len={len(waf.encode())}")

    def test_a_verification_that_blows_up_still_leaves_a_reason(self):
        """验证步骤自己抛了异常（没来得及写原因）：明细里至少要说是验证没通过，
        不能因为切换的 POST 成功过就留一个空串。"""
        async def boom():
            raise RuntimeError("unexpected")

        http = FakeHttp(posts=[zip_ok(), zip_ok()])
        s = ready_session(http, zip_code="10001")
        s._verify_zip_code = boom
        with recorded_sleeps():
            self.assertFalse(run(s.change_zip_code("90210", verify=True)))
        self.assertEqual(s.zip_code, "10001")
        self.assertEqual(s.last_zip_error, "验证未通过")
        self.assertEqual(http.methods(), ["POST", "POST"])

    def test_successful_verification_switches_and_leaves_no_error(self):
        http = FakeHttp(gets=[home_page("90210")], posts=[zip_ok()])
        s = ready_session(http, zip_code="10001")
        with recorded_sleeps() as sleeps:
            self.assertTrue(run(s.change_zip_code("90210", verify=True)))
        self.assertEqual(s.zip_code, "90210")
        self.assertEqual(s.last_zip_error, "")
        self.assertEqual(sleeps, [])

    def test_verification_that_passes_on_a_later_attempt_switches(self):
        http = FakeHttp(gets=[home_page("10001"), home_page("90210")], posts=[zip_ok()])
        s = ready_session(http, zip_code="10001")
        with recorded_sleeps() as sleeps:
            self.assertTrue(run(s.change_zip_code("90210", verify=True)))
        self.assertEqual(http.methods(), ["POST", "GET", "GET"])
        self.assertEqual(sleeps, [session_mod._ZIP_VERIFY_RETRY_DELAY])
        self.assertEqual(s.last_zip_error, "")


# ══════════════════════════════════════════════════════════════════════
# E. 标签函数出错 ≠ 流程改变
#
# 重做版的全部意义在于「只加标签、不改流程」。标签函数被包了好几层 try，
# 这一组直接验证结果：让 blockpage 的两个纯函数一调就抛，同一份脚本跑两遍，
# 返回值、发出的每一个请求、每一次 sleep、report_blocked 次数必须完全相同。
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class LabelHelpersCannotSteerTests(unittest.TestCase):
    def _twice(self, fn):
        """fn() -> 可比较的流程快照；正常跑一遍、标签函数坏掉再跑一遍。"""
        normal = fn()
        with broken_label_helpers():
            broken = fn()
        return normal, broken

    def test_the_patch_really_breaks_the_helpers(self):
        """自检：否则下面的「两遍一样」可能只是因为补丁没打上。"""
        s = make_session()
        r = waf_resp()
        self.assertEqual(s.challenge_kind(r), blockpage.WAF)
        with broken_label_helpers():
            with self.assertRaises(RuntimeError):
                blockpage.detect_challenge(202, HOME_URL, {}, "")
            with self.assertRaises(RuntimeError):
                blockpage.describe_response(202, "", 0, HOME_URL)
            self.assertIsNone(s.challenge_kind(r))
            self.assertEqual(s._diag(r), "HTTP 202")

    def test_initialize(self):
        waf = lambda: waf_resp()  # noqa: E731
        scenarios = {
            "happy": lambda: [dict(gets=[home_page(), home_page()], posts=[zip_ok()])],
            "waf home, ok": lambda: [dict(gets=[waf(), home_page()], posts=[zip_ok()])],
            "waf home, empty zip, waf verify": lambda: [
                dict(gets=[waf(), waf()], posts=[zip_resp(200, "")]) for _ in range(3)],
            "checkpoint home": lambda: [dict(
                gets=[Resp(200, load("checkpoint_continue.html.gz"), url=CHECKPOINT_URL),
                      home_page()], posts=[zip_ok()])],
            "503 home": lambda: [dict(gets=[Resp(503, "busy", url=HOME_URL)]) for _ in range(3)],
            "503 then ok": lambda: [dict(gets=[Resp(503, "busy", url=HOME_URL)]),
                                    dict(gets=[home_page(), home_page()], posts=[zip_ok()])],
            "zip 503 x3": lambda: [dict(gets=[home_page()], posts=[zip_resp(503, "busy")] * 3)
                                   for _ in range(3)],
            "zip non-json": lambda: [dict(gets=[home_page(), home_page()],
                                          posts=[zip_resp(200, "<html>x</html>")])],
            "verify mismatch": lambda: [dict(gets=[home_page(), home_page("90210")],
                                             posts=[zip_ok()]) for _ in range(3)],
        }
        for name, rounds in scenarios.items():
            def flow():
                s, ok, made, sleeps = _init(rounds())
                return (ok, s.is_ready(), [h.calls for h in made], [h.closed for h in made],
                        sleeps, s.proxy_manager.blocked)
            normal, broken = self._twice(flow)
            self.assertEqual(normal, broken, name)

    def test_initialize_labels_degrade_gracefully(self):
        with broken_label_helpers():
            s, ok, _, _ = _init([dict(gets=[Resp(503, "busy", url=HOME_URL)]) for _ in range(3)])
        self.assertFalse(ok)
        self.assertEqual(s.last_init_error, "首页 HTTP 503")

    def test_set_zip_code(self):
        waf = load("waf_challenge_202.html")
        answers = {
            "json ok": zip_ok,
            "empty 200": lambda: zip_resp(200, ""),
            "html 200": lambda: zip_resp(200, waf),
            "checkpoint 200": lambda: Resp(200, load("checkpoint_continue.html.gz"),
                                           url=CHECKPOINT_URL),
            "list json": lambda: zip_resp(200, "[]"),
            "rejected": lambda: zip_resp(200, json.dumps({"isValidAddress": 0})),
            "503": lambda: zip_resp(503, "busy"),
            "waf 202": lambda: zip_resp(202, waf, headers={"x-amzn-waf-action": "challenge"}),
        }
        for name, answer in answers.items():
            def flow():
                http = FakeHttp(posts=[answer()])
                s = ready_session(http)
                return run(s._set_zip_code()), http.calls
            normal, broken = self._twice(flow)
            self.assertEqual(normal, broken, name)

    def test_set_zip_code_labels_degrade_gracefully(self):
        with broken_label_helpers():
            s = ready_session(FakeHttp(posts=[zip_resp(503, "busy")]))
            self.assertFalse(run(s._set_zip_code()))
        self.assertEqual(s.last_zip_error, "POST HTTP 503")

    def test_change_zip_code(self):
        n = session_mod._ZIP_VERIFY_ATTEMPTS
        waf = lambda: waf_resp()  # noqa: E731
        scenarios = {
            "on_fetch empty": (False, lambda: dict(posts=[zip_resp(200, "")])),
            "on_fetch 503": (False, lambda: dict(posts=[zip_resp(503, "busy")])),
            "verify ok": (True, lambda: dict(gets=[home_page("90210")], posts=[zip_ok()])),
            "verify waf": (True, lambda: dict(gets=[waf() for _ in range(n)],
                                              posts=[zip_ok(), zip_resp(503, "busy")])),
            "verify mismatch": (True, lambda: dict(gets=[home_page("10001") for _ in range(n)],
                                                   posts=[zip_ok(), zip_ok()])),
        }
        for name, (verify, script) in scenarios.items():
            def flow():
                http = FakeHttp(**script())
                s = ready_session(http, zip_code="10001")
                with recorded_sleeps() as sleeps:
                    ok = run(s.change_zip_code("90210", verify=verify))
                return ok, s.zip_code, http.calls, sleeps
            normal, broken = self._twice(flow)
            self.assertEqual(normal, broken, name)


if __name__ == "__main__":
    unittest.main()
