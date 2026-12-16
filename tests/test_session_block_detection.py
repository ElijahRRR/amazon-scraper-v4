"""AmazonSession：质询页识别、切邮编 POST 的成功判定、首页被质询时的初始化。

背景见 worker/blockpage.py 头注与 tests/fixtures/blockpage/README.md。

这里用的是**真的** ``worker.session.AmazonSession``（需要 curl_cffi；装不上就整体跳过，
纯识别规则另有 tests/test_blockpage.py 兜着）。不发任何网络请求：
``AsyncSession`` 换成按脚本回放的假对象，``asyncio.sleep`` 换成空操作。

四组：
  A. is_blocked / is_captcha / block_reason / describe_response 对三张真实样本
  B. _set_zip_code：只有「200 + JSON + isValidAddress == 1」算成功
  C. initialize()：首页是 WAF 壳页时立刻放弃这一轮，不再往下烧请求
  D. change_zip_code：POST 没设上就如实失败并回滚；验证没通过时原因不被回滚抹掉
"""
import asyncio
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


# ══════════════════════════════════════════════════════════════════════
# A. 拦截判断
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class BlockDetectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.checkpoint = load("checkpoint_continue.html.gz")
        cls.waf = load("waf_challenge_202.html")
        cls.interstitial = load("continue_interstitial.html")
        cls.s = make_session()

    def test_checkpoint_page_is_blocked_but_not_a_captcha(self):
        """线上那三个请求的样子：HTTP 200、最终 URL 在 /checkpoint/continue。"""
        r = Resp(200, self.checkpoint, url=CHECKPOINT_URL)
        self.assertTrue(self.s.is_blocked(r))
        # 不是 captcha：否则会去走图片 OCR 那条路，而这张页面没有图片。
        self.assertFalse(self.s.is_captcha(r))
        self.assertEqual(self.s.challenge_kind(r), blockpage.CHECKPOINT)
        self.assertEqual(self.s.block_reason(r), "checkpoint")

    def test_checkpoint_page_is_blocked_even_if_the_url_did_not_change(self):
        """只凭正文也拦得住（重定向信息丢失 / Amazon 改成原地返回）。"""
        r = Resp(200, self.checkpoint, url=DP_URL)
        self.assertTrue(self.s.is_blocked(r))
        self.assertEqual(self.s.block_reason(r), "checkpoint")

    def test_control_without_the_new_rule_the_checkpoint_page_sails_through(self):
        """配对对照：关掉新规则，同一个响应就不算被拦截 ——
        也就是改动前的行为，证明上面两条断言测的确实是这次加的东西。"""
        r = Resp(200, self.checkpoint, url=CHECKPOINT_URL)
        with mock.patch.object(blockpage, "detect_challenge", return_value=None):
            self.assertFalse(self.s.is_blocked(r))

    def test_waf_202_is_blocked(self):
        r = Resp(202, self.waf, url=HOME_URL, headers={"x-amzn-waf-action": "challenge"})
        self.assertTrue(self.s.is_blocked(r))
        self.assertFalse(self.s.is_captcha(r))
        self.assertEqual(self.s.block_reason(r), "waf")

    def test_bare_202_is_blocked(self):
        r = Resp(202, "<html></html>", url=DP_URL)
        self.assertTrue(self.s.is_blocked(r))
        self.assertEqual(self.s.block_reason(r), "http202")

    def test_small_interstitial_is_still_a_captcha(self):
        """既有行为不变：这张页面一直由 is_captcha 认。"""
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
        self.assertEqual(self.s.describe_response(Bare()), "HTTP 200")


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
# B. _set_zip_code
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class SetZipCodeTests(unittest.TestCase):
    def _post(self, resp):
        if resp.url == DP_URL:              # 没特意指定 ⇒ 就是接口自己回的
            resp.url = AmazonSession.ZIP_CHANGE_URL
        http = FakeHttp(posts=[resp])
        s = ready_session(http)
        return s, run(s._set_zip_code())

    def test_valid_json_answer_is_success(self):
        s, ok = self._post(zip_ok())
        self.assertTrue(ok)
        self.assertEqual(s.last_zip_error, "")

    def test_empty_body_with_200_is_a_failure(self):
        """实测：session 没有有效 cookie 时，这个接口返回的就是 200 + 空正文，
        邮编并没有设上。旧实现把它记成「邮编设置请求已发送」并返回 True。"""
        s, ok = self._post(Resp(200, ""))
        self.assertFalse(ok)
        self.assertEqual(s.last_zip_error, "POST HTTP 200 len=0 非JSON")

    def test_html_body_with_200_is_a_failure(self):
        """POST 被质询页顶替：200 + HTML。"""
        html = load("waf_challenge_202.html")
        s, ok = self._post(Resp(200, html))
        self.assertFalse(ok)
        self.assertEqual(s.last_zip_error, f"POST HTTP 200 waf len={len(html.encode())} 非JSON")

    def test_a_post_that_was_sent_elsewhere_says_where(self):
        """POST 被重定向到 checkpoint：明细里要看得到去了哪。"""
        html = load("checkpoint_continue.html.gz")
        s, ok = self._post(Resp(200, html, url=CHECKPOINT_URL))
        self.assertFalse(ok)
        self.assertEqual(
            s.last_zip_error,
            f"POST HTTP 200 checkpoint len={len(html.encode())} path=/checkpoint/continue 非JSON")
        self.assertNotIn("SECRET-TOKEN-VALUE", s.last_zip_error)

    def test_json_that_is_not_an_object_is_a_failure(self):
        for body in ("[]", "null", "1", '"ok"'):
            s, ok = self._post(Resp(200, body))
            self.assertFalse(ok, body)

    def test_json_saying_the_address_is_invalid_is_a_failure(self):
        s, ok = self._post(Resp(200, json.dumps({"isValidAddress": 0})))
        self.assertFalse(ok)
        self.assertEqual(s.last_zip_error, "POST 200 isValidAddress!=1")

    def test_truthy_but_not_one_is_a_failure(self):
        """只认整数 1：不把 "1"/true 之外的东西猜成成功。"""
        s, ok = self._post(Resp(200, json.dumps({"isValidAddress": "yes"})))
        self.assertFalse(ok)

    def test_non_200_is_a_failure_with_the_status_recorded(self):
        s, ok = self._post(Resp(503, "busy"))
        self.assertFalse(ok)
        self.assertEqual(s.last_zip_error, "POST HTTP 503 len=4")

    def test_exception_is_a_failure_with_the_reason_recorded(self):
        class Boom(FakeHttp):
            async def post(self, url, **kw):
                raise TimeoutError("read timeout")

        s = ready_session(Boom())
        self.assertFalse(run(s._set_zip_code()))
        self.assertIn("TimeoutError", s.last_zip_error)

    def test_success_clears_a_previous_error(self):
        http = FakeHttp(posts=[Resp(200, ""), zip_ok()])
        s = ready_session(http)
        self.assertFalse(run(s._set_zip_code()))
        self.assertTrue(s.last_zip_error)
        self.assertTrue(run(s._set_zip_code()))
        self.assertEqual(s.last_zip_error, "")

    # ── zip_session_suspect：这次失败是不是说明 session 本身不能用了 ──
    # engine 据此决定换不换 session（tests/test_engine_block_pages.py 守那一半）。
    def test_a_200_that_is_not_a_verdict_makes_the_session_suspect(self):
        """接口回了 200，却不是对这个邮编的裁决 ⇒ cookie 失效了，session 有问题。"""
        for resp in (Resp(200, ""),                              # cookie 失效时的样子
                     Resp(200, "<html>not json</html>"),
                     Resp(200, "[]")):
            s, ok = self._post(resp)
            self.assertFalse(ok)
            self.assertIs(s.zip_session_suspect, True, (resp.status_code, resp.text[:20]))

    def test_a_request_that_was_refused_outright_does_not(self):
        """非 200 是这一次请求（这一个出口 IP）被拒，说明不了 cookie 的好坏。

        换掉这样的 session 是亏的：它多半还能照常采当前邮编的商品，而建新
        session 也要过同一个接口 —— 接口这会儿不通，旧的关了、新的又建不起来。"""
        for resp in (Resp(503, "busy"),
                     Resp(429, "slow down"),
                     Resp(202, load("waf_challenge_202.html"),
                          headers={"x-amzn-waf-action": "challenge"})):
            s, ok = self._post(resp)
            self.assertFalse(ok)
            self.assertIs(s.zip_session_suspect, False, resp.status_code)
            self.assertTrue(s.last_zip_error.startswith(f"POST HTTP {resp.status_code}"),
                            s.last_zip_error)

    def test_an_explicit_rejection_of_the_zip_does_not(self):
        """session 在正常对话，是邮编本身不被接受：换 session 也没用。"""
        s, ok = self._post(Resp(200, json.dumps({"isValidAddress": 0})))
        self.assertFalse(ok)
        self.assertIs(s.zip_session_suspect, False)

    def test_a_network_error_does_not(self):
        """没拿到回应，说明不了 session 的好坏（和抓页超时不换 IP 是同一个道理）。"""
        class Boom(FakeHttp):
            async def post(self, url, **kw):
                raise TimeoutError("read timeout")

        s = ready_session(Boom())
        self.assertFalse(run(s._set_zip_code()))
        self.assertIs(s.zip_session_suspect, False)

    def test_the_flag_does_not_outlive_the_failure_that_set_it(self):
        s = ready_session(FakeHttp(posts=[Resp(200, ""), zip_ok(),
                                          Resp(200, ""), Resp(200, '{"isValidAddress": 0}')]))
        self.assertFalse(run(s._set_zip_code()))
        self.assertTrue(s.zip_session_suspect)
        self.assertTrue(run(s._set_zip_code()))
        self.assertFalse(s.zip_session_suspect)          # 成功后清掉
        self.assertFalse(run(s._set_zip_code()))
        self.assertTrue(s.zip_session_suspect)
        self.assertFalse(run(s._set_zip_code()))
        self.assertFalse(s.zip_session_suspect)          # 换了一种失败，也清掉

    def test_a_refusal_right_after_a_suspect_answer_clears_the_flag(self):
        s = ready_session(FakeHttp(posts=[Resp(200, ""), Resp(503, "busy")]))
        self.assertFalse(run(s._set_zip_code()))
        self.assertTrue(s.zip_session_suspect)
        self.assertFalse(run(s._set_zip_code()))
        self.assertFalse(s.zip_session_suspect)

    def test_a_fresh_session_is_not_suspect(self):
        self.assertIs(make_session().zip_session_suspect, False)


# ══════════════════════════════════════════════════════════════════════
# C. initialize()
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class InitializeTests(unittest.TestCase):
    """每一轮初始化 new 一个 AsyncSession；这里按轮给脚本。"""

    def _init(self, rounds, zip_code="10001"):
        https = [FakeHttp(**r) for r in rounds]
        made = []

        def factory(*a, **kw):
            if not https:
                raise AssertionError("初始化轮数超出脚本")
            h = https.pop(0)
            made.append(h)
            return h

        async def no_sleep(*_a, **_k):
            return None

        s = make_session(zip_code)
        with mock.patch.object(session_mod, "AsyncSession", factory), \
                mock.patch.object(session_mod.asyncio, "sleep", no_sleep):
            ok = run(s.initialize())
        return s, ok, made

    def waf_home(self):
        return Resp(202, load("waf_challenge_202.html"), url=HOME_URL,
                    headers={"x-amzn-waf-action": "challenge"})

    def test_happy_path(self):
        s, ok, made = self._init([dict(gets=[home_page(), home_page()], posts=[zip_ok()])])
        self.assertTrue(ok)
        self.assertTrue(s.is_ready())
        self.assertEqual(s.last_init_error, "")
        self.assertEqual(made[0].calls, [
            ("GET", HOME_URL.rstrip("/")),
            ("POST", AmazonSession.ZIP_CHANGE_URL),
            ("GET", HOME_URL.rstrip("/")),
        ])

    def test_waf_challenged_home_page_aborts_the_round_before_any_post(self):
        """首页是 WAF 壳页（202、不种 cookie）⇒ 这一轮到此为止。

        旧行为：202 不算失败 → 发邮编 POST（200 空正文，被当成功）→ 发验证 GET
        → 才失败。每轮多烧两个请求，三轮就是六个。"""
        s, ok, made = self._init([dict(gets=[self.waf_home()])] * 3)
        self.assertFalse(ok)
        self.assertFalse(s.is_ready())
        self.assertEqual(len(made), 3)
        for h in made:
            self.assertEqual(h.count("POST"), 0)
            self.assertEqual(h.count("GET"), 1)
            self.assertTrue(h.closed)
        self.assertTrue(s.last_init_error.startswith("首页 HTTP 202 waf len="), s.last_init_error)

    def test_waf_shell_served_with_200_also_aborts_the_round(self):
        """状态码被中间层改成 200、头也没了：凭正文仍然认得出壳页。"""
        shell = Resp(200, load("waf_challenge_202.html"), url=HOME_URL)
        s, ok, made = self._init([dict(gets=[shell])] * 3)
        self.assertFalse(ok)
        self.assertEqual([h.count("POST") for h in made], [0, 0, 0])
        self.assertIn("waf", s.last_init_error)

    def test_recovers_when_a_later_round_gets_a_real_home_page(self):
        s, ok, made = self._init([
            dict(gets=[self.waf_home()]),
            dict(gets=[home_page(), home_page()], posts=[zip_ok()]),
        ])
        self.assertTrue(ok)
        self.assertEqual(len(made), 2)
        self.assertEqual(s.last_init_error, "")     # 成功后不留旧原因

    def test_non_200_home_page_aborts_the_round(self):
        s, ok, made = self._init([dict(gets=[Resp(503, "busy", url=HOME_URL)])] * 3)
        self.assertFalse(ok)
        self.assertEqual([h.count("POST") for h in made], [0, 0, 0])
        self.assertTrue(s.last_init_error.startswith("首页 HTTP 503"), s.last_init_error)

    def test_any_2xx_home_page_other_than_200_aborts_the_round(self):
        """旧判断是 `>= 300` 才放弃：202 / 204 这类「成功但不是一张页面」的回应
        会被当成首页拿去设邮编。不靠 WAF 特征兜 —— 这里的 202 没有头也没有壳页脚本。"""
        for status in (202, 204):
            bare = Resp(status, "<html><body>accepted</body></html>", url=HOME_URL)
            self.assertIsNone(blockpage.detect_challenge(200, HOME_URL, {}, bare.text))
            s, ok, made = self._init([dict(gets=[bare])] * 3)
            self.assertFalse(ok, status)
            self.assertEqual([h.count("POST") for h in made], [0, 0, 0], status)
            self.assertTrue(s.last_init_error.startswith(f"首页 HTTP {status}"), s.last_init_error)

    def test_checkpoint_home_page_is_left_to_the_zip_post_to_decide(self):
        """checkpoint 页是 200 且照常种 cookie：session 能不能用，由紧接着的邮编
        POST 与验证裁决（与改动前一致）。这里只拦不种 cookie 的 WAF 壳页。"""
        ckpt = Resp(200, load("checkpoint_continue.html.gz"), url=CHECKPOINT_URL)
        s, ok, made = self._init([dict(gets=[ckpt, home_page()], posts=[zip_ok()])])
        self.assertTrue(ok)
        self.assertEqual(made[0].count("POST"), 1)

    def test_empty_zip_answers_fail_the_round_and_say_why(self):
        """首页正常，但邮编 POST 三次都是 200 空正文 ⇒ 这一轮失败，
        不再拿一个没设上的邮编去发验证 GET。"""
        empty = Resp(200, "", url=AmazonSession.ZIP_CHANGE_URL)
        one_round = dict(gets=[home_page()], posts=[empty] * 3)
        s, ok, made = self._init([one_round] * 3)
        self.assertFalse(ok)
        for h in made:
            self.assertEqual(h.count("POST"), 3)
            self.assertEqual(h.count("GET"), 1)     # 没有验证 GET
        self.assertEqual(s.last_init_error, "邮编设置失败: POST HTTP 200 len=0 非JSON")
        self.assertEqual(s.proxy_manager.blocked, 3)

    def test_verification_mismatch_is_reported(self):
        one_round = dict(gets=[home_page(), home_page("90210")], posts=[zip_ok()])
        s, ok, _ = self._init([one_round] * 3)
        self.assertFalse(ok)
        self.assertTrue(s.last_init_error.startswith("邮编验证未通过: "), s.last_init_error)
        self.assertIn("10001", s.last_init_error)

    def test_exception_reason_is_recorded(self):
        class Boom(FakeHttp):
            async def get(self, url, **kw):
                raise ConnectionError("proxy CONNECT 429")

        made = []

        def factory(*a, **kw):
            made.append(Boom())
            return made[-1]

        async def no_sleep(*_a, **_k):
            return None

        s = make_session()
        with mock.patch.object(session_mod, "AsyncSession", factory), \
                mock.patch.object(session_mod.asyncio, "sleep", no_sleep):
            ok = run(s.initialize())
        self.assertFalse(ok)
        self.assertEqual(len(made), 3)
        self.assertIn("ConnectionError", s.last_init_error)
        self.assertIn("429", s.last_init_error)


# ══════════════════════════════════════════════════════════════════════
# D. change_zip_code
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class ChangeZipCodeTests(unittest.TestCase):
    def test_empty_answer_fails_and_rolls_back(self):
        """on_fetch 模式（verify=False）下，旧实现会把 200 空正文当成功，
        于是 session 自认为已经在新邮编上，拿着旧邮编的页面继续采。"""
        http = FakeHttp(posts=[Resp(200, "", url=AmazonSession.ZIP_CHANGE_URL)])
        s = ready_session(http, zip_code="10001")
        ok = run(s.change_zip_code("90210", verify=False))
        self.assertFalse(ok)
        self.assertEqual(s.zip_code, "10001")           # 已回滚
        self.assertEqual(s.last_zip_error, "POST HTTP 200 len=0 非JSON")
        self.assertEqual(http.count("POST"), 1)

    def test_valid_answer_switches(self):
        http = FakeHttp(posts=[zip_ok()])
        s = ready_session(http, zip_code="10001")
        self.assertTrue(run(s.change_zip_code("90210", verify=False)))
        self.assertEqual(s.zip_code, "90210")

    def test_resend_reports_the_real_outcome(self):
        """resend_zip_code 的返回值被 engine 用来决定「原地重采」还是「冷轮换」。"""
        s = ready_session(FakeHttp(posts=[Resp(200, "")]))
        self.assertFalse(run(s.resend_zip_code()))
        s = ready_session(FakeHttp(posts=[zip_ok()]))
        self.assertTrue(run(s.resend_zip_code()))

    # ── verify=True（ZIP_VERIFY_MODE=standalone）：POST 被接受，验证没通过 ──
    def _switch_with_verify(self, gets, rollback):
        async def no_sleep(*_a, **_k):
            return None

        http = FakeHttp(gets=gets, posts=[zip_ok(), rollback])
        s = ready_session(http, zip_code="10001")
        with mock.patch.object(session_mod.asyncio, "sleep", no_sleep):
            ok = run(s.change_zip_code("90210", verify=True))
        return s, ok, http

    def test_verification_failure_reason_survives_a_successful_rollback(self):
        """回滚用的也是 _set_zip_code，成功时它会清空 last_zip_error ——
        不保护的话，engine 读到的是空串，明细里就只剩 `current=… target=…`。"""
        n = session_mod._ZIP_VERIFY_ATTEMPTS
        s, ok, http = self._switch_with_verify(
            gets=[home_page("10001") for _ in range(n)], rollback=zip_ok())
        self.assertFalse(ok)
        self.assertEqual(s.zip_code, "10001")
        self.assertEqual([m for m, _ in http.calls], ["POST"] + ["GET"] * n + ["POST"])
        self.assertEqual(s.last_zip_error, "验证页显示的不是 90210")
        # 回滚成功：Amazon 那边也回到了 10001，session 没问题，不用换
        self.assertIs(s.zip_session_suspect, False)

    def test_verification_failure_reason_is_not_replaced_by_a_failed_rollback(self):
        """回滚失败时 last_zip_error 会变成回滚那次 POST 的回应 —— 那不是
        「这次切换为什么失败」的答案（切换的 POST 是成功的）。"""
        n = session_mod._ZIP_VERIFY_ATTEMPTS
        s, ok, _ = self._switch_with_verify(
            gets=[home_page("10001") for _ in range(n)],
            rollback=Resp(503, "busy", url=AmazonSession.ZIP_CHANGE_URL))
        self.assertFalse(ok)
        self.assertEqual(s.last_zip_error, "验证页显示的不是 90210")

    def test_a_rollback_that_did_not_succeed_makes_the_session_suspect(self):
        """切换的 POST 被 Amazon 接受、验证没过、往回改的那次 POST 又没成功 ——
        不论它是怎么没成功的，session 都得换。

        这时内存里已经改回 10001，Amazon 那边却可能停在 90210：留着它，后面
        10001 的任务不需要切换、直接抓页，交上去的是 90210 的数据。
        （单看那次 POST，503 / 网络异常本来不算 session 的问题 —— 见上面
        SetZipCodeTests；这里换的理由不是 cookie，是两边的邮编对不上了。）"""
        class Boom:
            pass

        n = session_mod._ZIP_VERIFY_ATTEMPTS
        rollbacks = (
            Resp(503, "busy", url=AmazonSession.ZIP_CHANGE_URL),
            Resp(429, "slow down", url=AmazonSession.ZIP_CHANGE_URL),
            Resp(200, "", url=AmazonSession.ZIP_CHANGE_URL),
            Resp(200, json.dumps({"isValidAddress": 0}), url=AmazonSession.ZIP_CHANGE_URL),
            Boom,
        )
        for rollback in rollbacks:
            if rollback is Boom:
                async def no_sleep(*_a, **_k):
                    return None

                class Http(FakeHttp):
                    async def post(self_, url, **kw):
                        if any(m == "GET" for m, _ in self_.calls):     # 验证之后的那次 = 回滚
                            self_.calls.append(("POST", url))
                            raise ConnectionError("reset by peer")
                        return await super().post(url, **kw)

                http = Http(gets=[home_page("10001") for _ in range(n)], posts=[zip_ok()])
                s = ready_session(http, zip_code="10001")
                with mock.patch.object(session_mod.asyncio, "sleep", no_sleep):
                    ok = run(s.change_zip_code("90210", verify=True))
                label = "exception"
            else:
                s, ok, http = self._switch_with_verify(
                    gets=[home_page("10001") for _ in range(n)], rollback=rollback)
                label = (rollback.status_code, rollback.text[:20])
            self.assertFalse(ok, label)
            self.assertEqual(s.zip_code, "10001", label)
            self.assertEqual([m for m, _ in http.calls], ["POST"] + ["GET"] * n + ["POST"], label)
            self.assertEqual(s.last_zip_error, "验证页显示的不是 90210", label)
            self.assertIs(s.zip_session_suspect, True, label)

    def test_a_switch_refused_before_any_verification_is_not_suspect(self):
        """对照：切换的 POST 自己就被 503 回绝 —— Amazon 那边没动过，没有回滚，
        session 还停在原来的邮编上，不换。"""
        http = FakeHttp(posts=[Resp(503, "busy", url=AmazonSession.ZIP_CHANGE_URL)])
        s = ready_session(http, zip_code="10001")
        self.assertFalse(run(s.change_zip_code("90210", verify=True)))
        self.assertEqual(s.zip_code, "10001")
        self.assertEqual([m for m, _ in http.calls], ["POST"])
        self.assertIs(s.zip_session_suspect, False)

    def test_a_challenged_verification_page_is_the_reported_reason(self):
        n = session_mod._ZIP_VERIFY_ATTEMPTS
        waf = load("waf_challenge_202.html")

        def challenged():
            return Resp(202, waf, url=HOME_URL, headers={"x-amzn-waf-action": "challenge"})

        s, ok, _ = self._switch_with_verify(
            gets=[challenged() for _ in range(n)], rollback=zip_ok())
        self.assertFalse(ok)
        self.assertEqual(s.last_zip_error, f"验证页 HTTP 202 waf len={len(waf.encode())}")

    def test_a_verification_that_blows_up_still_leaves_a_reason(self):
        """验证步骤自己抛了异常（没来得及写原因）：明细里至少要说是验证没通过，
        不能因为切换的 POST 成功过就留一个空串。"""
        async def no_sleep(*_a, **_k):
            return None

        async def boom():
            raise RuntimeError("unexpected")

        http = FakeHttp(posts=[zip_ok(), zip_ok()])
        s = ready_session(http, zip_code="10001")
        s._verify_zip_code = boom
        with mock.patch.object(session_mod.asyncio, "sleep", no_sleep):
            self.assertFalse(run(s.change_zip_code("90210", verify=True)))
        self.assertEqual(s.zip_code, "10001")
        self.assertEqual(s.last_zip_error, "验证未通过")

    def test_successful_verification_switches_and_leaves_no_error(self):
        async def no_sleep(*_a, **_k):
            return None

        http = FakeHttp(gets=[home_page("90210")], posts=[zip_ok()])
        s = ready_session(http, zip_code="10001")
        with mock.patch.object(session_mod.asyncio, "sleep", no_sleep):
            self.assertTrue(run(s.change_zip_code("90210", verify=True)))
        self.assertEqual(s.zip_code, "90210")
        self.assertEqual(s.last_zip_error, "")


if __name__ == "__main__":
    unittest.main()
