"""worker/blockpage.py —— 质询页识别（纯函数）。

三张真实样本见 tests/fixtures/blockpage/README.md。本文件不依赖 curl_cffi /
selectolax / lxml：识别规则是纯字符串判断，任何环境都必须能跑。

用例分四组：
  A. 夹具自检 —— 样本确实具备「当时为什么漏掉」的那些性质。夹具被裁过头、
     或被换成一张不相干的页面时，这一组先红，而不是让后面的用例悄悄变空。
  B. checkpoint 页：URL 规则、正文规则、以及防误伤的护栏。
  C. AWS WAF 质询：响应头、正文、裸 202。
  D. 不该认成质询页的东西。
  E. describe_response：失败明细里那一行诊断文本的格式。

注意：这里的识别结果**只用于标签**（失败明细、运行指标），不参与任何判定。
PR #27 曾让 is_blocked / 解析器 / 初始化按它改流程，合并后采集速度大幅下降，
#28 回退；重做版只保留标签。「识别结果不改流程」由
tests/test_session_block_detection.py 与 tests/test_engine_block_pages.py 守着。
"""
import gzip
import os
import sys
import unittest

_REPO_ROOT = os.environ.get("REPO_ROOT") or os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))
)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from worker import blockpage  # noqa: E402
from worker.blockpage import (  # noqa: E402
    CHECKPOINT, HTTP_202, WAF, describe_response, detect_challenge, is_checkpoint_url,
)
from worker.ziputil import zip_effective_in_html  # noqa: E402

FIXTURES = os.path.join(_REPO_ROOT, "tests", "fixtures", "blockpage")

DP_URL = "https://www.amazon.com/dp/B0GGBC1MFS?th=1&psc=1"
CHECKPOINT_URL = "https://www.amazon.com/checkpoint/continue?token=v1.TOKEN-REDACTED"


def load(name: str) -> str:
    path = os.path.join(FIXTURES, name)
    with open(path, "rb") as f:
        raw = f.read()
    if name.endswith(".gz"):
        raw = gzip.decompress(raw)
    return raw.decode("utf-8")


CHECKPOINT_HTML = load("checkpoint_continue.html.gz")
WAF_HTML = load("waf_challenge_202.html")
INTERSTITIAL_HTML = load("continue_interstitial.html")

#: checkpoint 页的三条正文特征。**在这里写死**，不从 blockpage 读：
#: 用例若照着被测模块的常量循环，那个常量被删掉一条时用例也跟着少跑一条，
#: 全绿地放过去（变异测试实测过这个洞）。
CHECKPOINT_MARKERS = (
    'action="/checkpoint/validate"',
    'id="checkpointForm"',
    'id="tmms-challenge"',
)

#: 一张最小的「正常商品页」：有商品标题锚点。
PRODUCT_HTML = (
    "<html><head><title>Amazon.com: Widget</title></head><body>"
    '<div id="dp"><span id="productTitle">Widget</span>'
    '<div id="availability"><span>In Stock</span></div></div>'
    + "<p>filler</p>" * 400 +
    "</body></html>"
)


# ══════════════════════════════════════════════════════════════════════
# A. 夹具自检
# ══════════════════════════════════════════════════════════════════════
class FixtureSanityTests(unittest.TestCase):
    def test_checkpoint_sample_has_nothing_the_old_checks_looked_for(self):
        """旧判断只认这几样；样本里一样都没有 —— 这正是它当时漏网的原因。"""
        for needle in ("validateCaptcha", "Robot Check", "captcha", "Captcha",
                       "api-services-support@amazon.com"):
            self.assertNotIn(needle, CHECKPOINT_HTML, needle)

    def test_checkpoint_sample_looks_like_a_real_page_not_a_stub(self):
        """带完整导航栏、体积远超「小页面」阈值、有配送地址挂件、没有标题。"""
        self.assertGreater(len(CHECKPOINT_HTML), 2 * blockpage._WAF_MAX_LEN)
        self.assertIn('id="glow-ingress-line2"', CHECKPOINT_HTML)
        self.assertIn('id="navbar-main"', CHECKPOINT_HTML)
        self.assertIn('id="navFooter"', CHECKPOINT_HTML)
        self.assertNotIn("<title", CHECKPOINT_HTML)
        self.assertNotIn('id="productTitle"', CHECKPOINT_HTML)

    def test_checkpoint_sample_carries_the_challenge_form(self):
        self.assertIn('<form method="POST" action="/checkpoint/validate" id="checkpointForm">',
                      CHECKPOINT_HTML)
        self.assertIn('name="continueClick"', CHECKPOINT_HTML)
        self.assertIn("Continue shopping", CHECKPOINT_HTML)

    def test_checkpoint_sample_is_sanitized(self):
        self.assertIn('name="token" value="v1.TOKEN-REDACTED"', CHECKPOINT_HTML)
        self.assertNotIn("<meta", CHECKPOINT_HTML)
        self.assertNotIn("bearer", CHECKPOINT_HTML.lower())

    def test_waf_sample_is_a_two_kilobyte_script_shell(self):
        self.assertLess(len(WAF_HTML), 3000)
        self.assertIn("window.gokuProps", WAF_HTML)
        self.assertIn("window.awsWafCookieDomainList", WAF_HTML)
        self.assertIn("token.awswaf.com", WAF_HTML)
        self.assertIn("<title></title>", WAF_HTML)
        self.assertIn("KEY-REDACTED", WAF_HTML)

    def test_interstitial_sample_is_the_one_the_old_checks_already_caught(self):
        self.assertIn('action="/errors_page/validateCaptcha"', INTERSTITIAL_HTML)
        self.assertLess(len(INTERSTITIAL_HTML), 5000)
        self.assertNotIn("<img", INTERSTITIAL_HTML)   # 没有验证码图片可识别

    def test_each_checkpoint_marker_appears_exactly_once_in_the_sample(self):
        """三条正文特征各自独立成立，才谈得上「互为备份」。"""
        for marker in CHECKPOINT_MARKERS:
            self.assertEqual(CHECKPOINT_HTML.count(marker), 1, marker)

    def test_the_module_still_knows_all_three_markers(self):
        self.assertEqual(set(blockpage._CHECKPOINT_BODY_MARKERS), set(CHECKPOINT_MARKERS))


# ══════════════════════════════════════════════════════════════════════
# B. checkpoint 页
# ══════════════════════════════════════════════════════════════════════
class CheckpointDetectionTests(unittest.TestCase):
    def test_real_sample_is_detected_from_the_body_alone(self):
        """最弱的输入：只有正文，状态码 200，URL 还是商品页，没有响应头。"""
        self.assertEqual(detect_challenge(200, DP_URL, None, CHECKPOINT_HTML), CHECKPOINT)

    def test_real_sample_is_detected_with_nothing_but_the_body(self):
        """解析器的调用方式：状态码 / URL / 头全是 None。"""
        self.assertEqual(detect_challenge(None, None, None, CHECKPOINT_HTML), CHECKPOINT)

    def test_final_url_alone_is_enough(self):
        """正文拿不到（或被 Amazon 改版）时，重定向目标本身就是答案。"""
        self.assertEqual(detect_challenge(200, CHECKPOINT_URL, None, ""), CHECKPOINT)
        self.assertEqual(detect_challenge(200, CHECKPOINT_URL, None, PRODUCT_HTML), CHECKPOINT)

    def test_each_body_marker_is_sufficient_on_its_own(self):
        """抹掉另外两条，剩下的任意一条仍然认得出来。"""
        markers = CHECKPOINT_MARKERS
        for keep in markers:
            html = CHECKPOINT_HTML
            for other in markers:
                if other != keep:
                    html = html.replace(other, 'data-x="gone"')
            for other in markers:
                if other != keep:
                    self.assertNotIn(other, html)
            self.assertEqual(detect_challenge(200, DP_URL, None, html), CHECKPOINT, keep)

    def test_without_any_marker_the_same_page_is_not_a_checkpoint(self):
        """对照：把三条特征全抹掉，同一张页面就不再被认出来 —— 证明上面
        认出来靠的是这三条，而不是别的什么恰好成立的条件。"""
        html = CHECKPOINT_HTML
        for marker in CHECKPOINT_MARKERS:
            html = html.replace(marker, 'data-x="gone"')
        self.assertIsNone(detect_challenge(200, DP_URL, None, html))

    def test_a_page_with_a_product_title_is_never_discarded_on_body_markers(self):
        """护栏：正文特征只在「没有商品标题」时算数。

        万一正常商品页里内嵌了同名表单（比如浮层形式的验证），整页丢弃的
        代价是这个商品永远采不到；交给解析器的代价只是和今天一样。"""
        html = CHECKPOINT_HTML.replace(
            '<div id="tmms-challenge"',
            '<span id="productTitle">Widget</span><div id="tmms-challenge"', 1)
        self.assertIn('id="productTitle"', html)
        self.assertIsNone(detect_challenge(200, DP_URL, None, html))

    def test_zip_widget_matching_does_not_make_it_a_product_page(self):
        """线上复现时这张页面的配送挂件显示的就是目标邮编 —— 邮编校验通过，
        但拿到的仍然是质询页。两个判断必须各管各的。"""
        html = CHECKPOINT_HTML.replace("Update location", "New York 10001‌", 1)
        self.assertIs(zip_effective_in_html("10001", html), True)
        self.assertEqual(detect_challenge(200, DP_URL, None, html), CHECKPOINT)


class CheckpointUrlTests(unittest.TestCase):
    def test_checkpoint_paths(self):
        for url in (
            "https://www.amazon.com/checkpoint/continue?token=abc",
            "https://www.amazon.com/checkpoint/validate",
            "https://www.amazon.ca/checkpoint/continue",
            "/checkpoint/continue?token=abc",
        ):
            self.assertTrue(is_checkpoint_url(url), url)

    def test_product_slugs_that_merely_say_checkpoint_are_not_matched(self):
        """商品 URL 的 slug 是任意文本。书名就叫 Checkpoint 的商品不能被当成质询页。"""
        for url in (
            "https://www.amazon.com/checkpoint/dp/B000000001",
            "https://www.amazon.com/Checkpoint/dp/B000000001",
            "https://www.amazon.com/Checkpoint-Friendly-Laptop-Bag/dp/B000000001",
            "https://www.amazon.com/dp/B000000001?ref=checkpoint/continue",
            "https://www.amazon.com/s?k=/checkpoint/continue",
            "https://www.amazon.com/gp/checkpoint/thing",
            "https://www.amazon.com/checkpoint/gp/product/B000000001",
            "https://www.amazon.com/checkpoint",
            "https://www.amazon.com/help/checkpoint/continue",
            "https://www.amazon.com/",
        ):
            self.assertFalse(is_checkpoint_url(url), url)

    def test_garbage_never_raises(self):
        for url in (None, "", 0, "http://[::1", "not a url", b"bytes"):
            self.assertFalse(is_checkpoint_url(url), repr(url))


# ══════════════════════════════════════════════════════════════════════
# C. AWS WAF 质询
# ══════════════════════════════════════════════════════════════════════
class _CaseInsensitiveHeaders:
    """模拟 curl_cffi / httpx 的 Headers：get 大小写不敏感。"""

    def __init__(self, d):
        self._d = {k.lower(): v for k, v in d.items()}

    def get(self, name, default=None):
        return self._d.get(name.lower(), default)


class WafDetectionTests(unittest.TestCase):
    def test_real_sample_as_it_arrived(self):
        """实测：HTTP 202 + x-amzn-waf-action: challenge + 2 KB 壳页。"""
        headers = _CaseInsensitiveHeaders({"x-amzn-waf-action": "challenge"})
        self.assertEqual(
            detect_challenge(202, "https://www.amazon.com/", headers, WAF_HTML), WAF)

    def test_header_alone_is_enough_whatever_the_status(self):
        """WAF 自己声明的动作最硬：不看状态码、不看正文。
        （captcha 动作实际返回 405，这里一并覆盖。）"""
        for status, action in ((202, "challenge"), (405, "captcha"), (200, "challenge")):
            self.assertEqual(
                detect_challenge(status, DP_URL, {"x-amzn-waf-action": action}, ""), WAF,
                (status, action))

    def test_header_lookup_is_case_insensitive_for_plain_dicts(self):
        """普通 dict 的键大小写不定；curl 给的是小写，代理可能改写。"""
        for key in ("x-amzn-waf-action", "X-Amzn-Waf-Action", "X-AMZN-WAF-ACTION"):
            self.assertEqual(detect_challenge(200, DP_URL, {key: "challenge"}, ""), WAF, key)

    def test_body_alone_is_enough_for_a_small_page(self):
        """响应头被中间层吃掉时，2 KB 的壳页凭正文也认得出来。"""
        self.assertEqual(detect_challenge(200, DP_URL, None, WAF_HTML), WAF)
        self.assertEqual(detect_challenge(None, None, None, WAF_HTML), WAF)

    def test_waf_script_inside_a_large_page_is_not_a_challenge(self):
        """正常页面为了预取令牌也可能引用 challenge.js。只有小页面才算壳页。"""
        big = WAF_HTML + "<p>filler</p>" * 3000
        self.assertGreater(len(big), blockpage._WAF_MAX_LEN)
        self.assertIsNone(detect_challenge(200, DP_URL, None, big))

    def test_waf_script_next_to_a_product_title_is_not_a_challenge(self):
        small = WAF_HTML.replace(
            "<body>", '<body><span id="productTitle">Widget</span>', 1)
        self.assertLess(len(small), blockpage._WAF_MAX_LEN)
        self.assertIsNone(detect_challenge(200, DP_URL, None, small))

    def test_bare_202_is_reported_but_distinguishable(self):
        """202 而认不出 WAF 特征：仍然不是一张可解析的页面，但标签不同，
        日志里能看出「这是一种我们还没见过的 202」。"""
        self.assertEqual(detect_challenge(202, DP_URL, None, ""), HTTP_202)
        self.assertEqual(detect_challenge(202, DP_URL, {}, "<html>hello</html>"), HTTP_202)

    def test_empty_header_value_is_not_a_challenge(self):
        self.assertIsNone(detect_challenge(200, DP_URL, {"x-amzn-waf-action": ""}, PRODUCT_HTML))

    def test_headers_objects_that_misbehave_never_raise(self):
        class Boom:
            def get(self, *_):
                raise RuntimeError("boom")

        self.assertIsNone(detect_challenge(200, DP_URL, Boom(), PRODUCT_HTML))
        self.assertIsNone(detect_challenge(200, DP_URL, object(), PRODUCT_HTML))


# ══════════════════════════════════════════════════════════════════════
# D. 不该认成质询页的东西
# ══════════════════════════════════════════════════════════════════════
class NegativeTests(unittest.TestCase):
    def test_normal_product_page(self):
        self.assertIsNone(detect_challenge(200, DP_URL, {"content-type": "text/html"}, PRODUCT_HTML))

    def test_the_small_interstitial_stays_with_is_captcha(self):
        """这张页面由 AmazonSession.is_captcha 认（正文有 validateCaptcha），
        不归这里管 —— 否则它会丢掉「先试一次验证码识别」那条既有路径。"""
        self.assertIsNone(detect_challenge(200, DP_URL, None, INTERSTITIAL_HTML))

    def test_other_statuses_are_not_this_modules_business(self):
        """403 / 503 / 404 各有各的既有分支，这里一律不出声。"""
        for status in (200, 301, 403, 404, 500, 503):
            self.assertIsNone(detect_challenge(status, DP_URL, None, "<html></html>"), status)

    def test_all_inputs_missing(self):
        self.assertIsNone(detect_challenge(None, None, None, None))
        self.assertIsNone(detect_challenge(None, "", {}, ""))


# ══════════════════════════════════════════════════════════════════════
# E. describe_response
# ══════════════════════════════════════════════════════════════════════
class DescribeResponseTests(unittest.TestCase):
    def test_the_three_shapes_from_the_incident(self):
        self.assertEqual(
            describe_response(200, CHECKPOINT, 295324, CHECKPOINT_URL, expect_in_path="B0GGBC1MFS"),
            "HTTP 200 checkpoint len=295324 path=/checkpoint/continue")
        self.assertEqual(describe_response(202, WAF, 2007, "https://www.amazon.com/"),
                         "HTTP 202 waf len=2007")
        self.assertEqual(
            describe_response(503, "", 2671, DP_URL, expect_in_path="B0GGBC1MFS"),
            "HTTP 503 len=2671")

    def test_always_starts_with_http_and_the_status(self):
        """旧明细就是 ``HTTP 503`` 这么几个字；新格式只在后面追加。"""
        for status in (200, 202, 403, 503):
            self.assertTrue(describe_response(status, "", None, "").startswith(f"HTTP {status}"))
        self.assertEqual(describe_response(503, "", None, ""), "HTTP 503")
        self.assertEqual(describe_response(None, None, None, None), "HTTP ?")

    def test_query_string_is_never_included(self):
        """质询 token 与搜索关键词都在 query 里。"""
        d = describe_response(200, CHECKPOINT, 1, CHECKPOINT_URL)
        self.assertEqual(d, "HTTP 200 checkpoint len=1 path=/checkpoint/continue")
        d = describe_response(503, "", 1, "https://www.amazon.com/s?k=secret+keyword&page=2")
        self.assertEqual(d, "HTTP 503 len=1 path=/s")
        self.assertNotIn("secret", d)

    def test_path_is_written_only_when_the_request_ended_up_elsewhere(self):
        # 首页
        self.assertEqual(describe_response(200, "", 5, "https://www.amazon.com/"), "HTTP 200 len=5")
        self.assertEqual(describe_response(200, "", 5, "https://www.amazon.com"), "HTTP 200 len=5")
        # 落在本来就该去的页面（大小写不敏感，带 slug 也算）
        for url in ("https://www.amazon.com/dp/B0GGBC1MFS?th=1",
                    "https://www.amazon.com/Some-Slug/dp/b0ggbc1mfs/ref=x"):
            self.assertEqual(describe_response(200, "", 5, url, expect_in_path="B0GGBC1MFS"),
                             "HTTP 200 len=5", url)
        # 被带去了别的商品 / 别的页面
        self.assertEqual(
            describe_response(200, "", 5, "https://www.amazon.com/dp/B000000002",
                              expect_in_path="B0GGBC1MFS"),
            "HTTP 200 len=5 path=/dp/B000000002")
        # 没说期望在哪 ⇒ 照写
        self.assertEqual(describe_response(200, "", 5, "https://www.amazon.com/dp/B000000002"),
                         "HTTP 200 len=5 path=/dp/B000000002")

    def test_an_expectation_starting_with_a_slash_is_a_whole_path(self):
        """列表页（卖家 / 搜索）的路径就是 `/s`。按「包含」比的话，`/s` 是
        `/ap/signin`、`/stores/…` 的子串 —— 被带去登录页反而看不出来。"""
        base = "https://www.amazon.com"
        for url in (f"{base}/s?k=usb+cable&page=2", f"{base}/s?me=A1B2C3", f"{base}/s/",
                    f"{base}/S?k=x"):
            self.assertEqual(describe_response(503, "", 5, url, expect_in_path="/s"),
                             "HTTP 503 len=5", url)
        for url, path in ((f"{base}/ap/signin?openid=1", "/ap/signin"),
                          (f"{base}/stores/page/X", "/stores/page/X"),
                          (f"{base}/s/ref=nb_sb_noss", "/s/ref=nb_sb_noss"),
                          (f"{base}/checkpoint/continue?token=t", "/checkpoint/continue")):
            self.assertEqual(describe_response(200, "", 5, url, expect_in_path="/s"),
                             f"HTTP 200 len=5 path={path}", url)
        # 切邮编接口：同一条规则
        zip_path = "/gp/delivery/ajax/address-change.html"
        self.assertEqual(
            describe_response(200, "", 0, base + zip_path, expect_in_path=zip_path),
            "HTTP 200 len=0")
        self.assertEqual(
            describe_response(200, "", 0, base + "/errors/validateCaptcha", expect_in_path=zip_path),
            "HTTP 200 len=0 path=/errors/validateCaptcha")

    def test_zero_length_is_written_and_missing_length_is_not(self):
        """len=0 本身就是信息（空正文）；不知道长度则不写。"""
        self.assertEqual(describe_response(200, "", 0, ""), "HTTP 200 len=0")
        self.assertEqual(describe_response(200, "", None, ""), "HTTP 200")

    def test_long_paths_are_clipped(self):
        d = describe_response(200, "", 1, "https://www.amazon.com/" + "a" * 500)
        self.assertEqual(d, "HTTP 200 len=1 path=/" + "a" * (blockpage._PATH_MAX - 1))

    def test_garbage_urls_never_raise(self):
        for url in (None, "", 0, "http://[::1", b"bytes", object()):
            self.assertTrue(describe_response(200, "", 1, url).startswith("HTTP 200 len=1"))


if __name__ == "__main__":
    unittest.main()
