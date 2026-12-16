"""解析器：质询页兜底识别 + 图书版式缺货页。

两件事，都走 ``parse_product``、**两条引擎各跑一遍**（selectolax 是生产引擎，
lxml 是回退引擎；只测一条等于另一条无人看守）：

  A. 质询页（checkpoint「Continue shopping」/ AWS WAF 壳页）直接交给解析器时，
     产出的是拦截哨兵标题，而不是一条「标题为空、其余字段是导航栏噪声」的记录。
     采集主流程里这些页面在进解析器之前就被 AmazonSession.is_blocked 拦下了
     （tests/test_engine_block_pages.py），这里是给离线工具和直接调解析器的人兜底。

  B. 图书版式（div#dp.book）缺货页没有 #availability，「Currently unavailable.」
     在购买框的 #outOfStock 里。以前只读 #availability ⇒ 价格/库存/品牌全是 N/A
     ⇒ engine 判「核心字段全部缺失」⇒ 每一轮都重试到失败。

夹具来源见 tests/fixtures/blockpage/README.md、tests/fixtures/book_oos/README.md。
"""
import gzip
import logging
import os
import sys
import unittest

_REPO_ROOT = os.environ.get("REPO_ROOT") or os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))
)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import worker.parser as parser_mod  # noqa: E402
from worker.parser import AmazonParser  # noqa: E402

try:
    import selectolax  # noqa: F401
    _HAVE_SLX = True
except ImportError:  # pragma: no cover
    _HAVE_SLX = False
try:
    import lxml  # noqa: F401
    _HAVE_LXML = True
except ImportError:  # pragma: no cover
    _HAVE_LXML = False

_FIX = os.path.join(_REPO_ROOT, "tests", "fixtures")
_ZIP = "10001"
BOOK_ASIN = "B0GYQQG19B"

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


def _load(rel: str) -> str:
    with open(os.path.join(_FIX, rel), "rb") as f:
        raw = f.read()
    if rel.endswith(".gz"):
        raw = gzip.decompress(raw)
    return raw.decode("utf-8")


class _Engine:
    """把模块级引擎开关临时拨到指定一侧，用完还原。"""

    def __init__(self, slx: bool):
        self.slx = slx

    def __enter__(self):
        self.saved = parser_mod._USE_SELECTOLAX
        parser_mod._USE_SELECTOLAX = self.slx
        return self

    def __exit__(self, *exc):
        parser_mod._USE_SELECTOLAX = self.saved


def _engines():
    out = []
    if _HAVE_SLX:
        out.append(("selectolax", True))
    if _HAVE_LXML:
        out.append(("lxml", False))
    return out


def _parse(html: str, slx: bool, asin: str = BOOK_ASIN) -> dict:
    with _Engine(slx):
        return AmazonParser().parse_product(html, asin, _ZIP)


def _page(buybox: str, *, availability=None) -> str:
    """一张最小的商品页：标题 + 可选的 #availability + 购买框内容。"""
    avail = "" if availability is None else f'<div id="availability">{availability}</div>'
    return (
        "<!doctype html><html><head><title>t</title></head><body>"
        '<div id="dp" class="book en_US"><div id="dp-container">'
        '<div id="centerCol"><div id="title_feature_div">'
        '<h1 id="title"><span id="productTitle">A Perfectly Ordinary Calendar</span></h1>'
        f"</div>{avail}</div>"
        f'<div id="rightCol"><div id="buybox">{buybox}</div></div>'
        "</div></div>" + "<p>filler</p>" * 100 + "</body></html>"
    )


_OOS_BOX = (
    '<div id="outOfStockBuyBox_feature_div"><form id="addToCart">'
    '<div id="outOfStock" class="a-box"><div class="a-box-inner">'
    '<span class="a-color-base a-text-bold">{text}</span><br>{rest}'
    "</div></div></form></div>"
)


@unittest.skipUnless(_engines(), "需要 selectolax 或 lxml")
class ChallengePagesTests(unittest.TestCase):
    def test_checkpoint_page_yields_the_block_sentinel(self):
        html = _load("blockpage/checkpoint_continue.html.gz")
        for name, slx in _engines():
            with self.subTest(engine=name):
                r = _parse(html, slx)
                self.assertEqual(r["title"], "[API封锁]")
                # 拦截判定在质量信号与字段抽取**之前**：页面上的导航栏不能
                # 被读成「有货 / 免运费」之类的字段。
                self.assertEqual(r["stock_status"], "N/A")
                self.assertEqual(r["current_price"], "N/A")
                self.assertEqual(r["_completeness"], 0)

    def test_waf_shell_yields_the_block_sentinel(self):
        html = _load("blockpage/waf_challenge_202.html")
        for name, slx in _engines():
            with self.subTest(engine=name):
                self.assertEqual(_parse(html, slx)["title"], "[API封锁]")

    def test_small_interstitial_is_still_the_captcha_sentinel(self):
        """既有行为钉住：这张页面一直是 [验证码拦截]，不能被新规则改掉。"""
        html = _load("blockpage/continue_interstitial.html")
        for name, slx in _engines():
            with self.subTest(engine=name):
                self.assertEqual(_parse(html, slx)["title"], "[验证码拦截]")

    def test_sentinel_is_one_the_server_already_knows(self):
        """哨兵集合在服务端有两份镜像（全等匹配）。解析器对质询页发出的标题
        必须已经在这两份里 —— 新旧版本混跑期间，服务端不认识的哨兵会被当成
        一个真标题写进商品库。"""
        from common.slowhash import SENTINELS
        from common.pgdb import relay
        for fx in ("blockpage/checkpoint_continue.html.gz", "blockpage/waf_challenge_202.html"):
            for name, slx in _engines():
                with self.subTest(fixture=fx, engine=name):
                    title = _parse(_load(fx), slx)["title"]
                    self.assertIn(title, SENTINELS)
                    self.assertIn(title, relay._PARSE_FAIL_TITLES)

    def test_a_product_page_that_embeds_the_challenge_form_is_still_parsed(self):
        """护栏：有商品标题的页面不因为正文里出现质询表单而被整页丢弃。"""
        html = _page('<form method="POST" action="/checkpoint/validate" '
                     'id="checkpointForm"></form>',
                     availability="<span>In Stock</span>")
        for name, slx in _engines():
            with self.subTest(engine=name):
                self.assertEqual(_parse(html, slx)["title"], "A Perfectly Ordinary Calendar")


@unittest.skipUnless(_engines(), "需要 selectolax 或 lxml")
class BookOutOfStockTests(unittest.TestCase):
    def test_real_page_is_unavailable_on_both_engines(self):
        html = _load("book_oos/dp_us_B0GYQQG19B_book_out_of_stock.html.gz")
        self.assertNotIn('id="availability"', html)      # 这类页面的定义性特征
        self.assertIn('id="outOfStock"', html)
        for name, slx in _engines():
            with self.subTest(engine=name):
                r = _parse(html, slx)
                self.assertTrue(r["title"].startswith("70th Birthday Gifts"))
                self.assertEqual(r["current_price"], "不可售")
                self.assertEqual(r["buybox_price"], "N/A")
                self.assertEqual(r["stock_status"], "Currently unavailable")
                self.assertEqual(r["stock_count"], "0")
                # 不可售 ⇒ 没有发货方、没有运费、没有配送日期。
                # 修复前这里是 FBA / FREE / 999（lxml 上还有 In Stock）——
                # 一个缺货商品带着一整套「有货」字段。
                self.assertEqual(r["is_fba"], "N/A")
                self.assertEqual(r["buybox_shipping"], "N/A")
                self.assertEqual(r["delivery_date"], "N/A")
                self.assertEqual(r["_page_asin"], BOOK_ASIN)

    def test_control_without_the_box_the_page_is_not_unavailable(self):
        """对照：抹掉 #outOfStock 这个 id，同一张页面就不再是「不可售」。"""
        html = _load("book_oos/dp_us_B0GYQQG19B_book_out_of_stock.html.gz").replace(
            'id="outOfStock"', 'id="somethingElse"')
        for name, slx in _engines():
            with self.subTest(engine=name):
                self.assertNotEqual(_parse(html, slx)["current_price"], "不可售")

    def test_minimal_page_without_availability(self):
        html = _page(_OOS_BOX.format(
            text="Currently unavailable.",
            rest="We don't know when or if this item will be back in stock."))
        for name, slx in _engines():
            with self.subTest(engine=name):
                r = _parse(html, slx)
                self.assertEqual(r["current_price"], "不可售")
                self.assertEqual(r["stock_status"], "Currently unavailable")

    def test_empty_availability_block_also_falls_back(self):
        """#availability 存在但没有任何文案（实测 B0HHSYDM96 就是空的）⇒ 同样看购买框。"""
        html = _page(_OOS_BOX.format(text="Currently unavailable.", rest=""),
                     availability="<span> </span>")
        for name, slx in _engines():
            with self.subTest(engine=name):
                self.assertEqual(_parse(html, slx)["current_price"], "不可售")

    def test_availability_text_wins_over_the_box(self):
        """#availability 有明确文案时以它为准：页面上同时躺着一个 #outOfStock
        （模板把备用块一起下发）不能把有货商品翻成不可售。"""
        html = _page(_OOS_BOX.format(text="Currently unavailable.", rest=""),
                     availability='<span class="a-color-success">In Stock</span>')
        for name, slx in _engines():
            with self.subTest(engine=name):
                self.assertNotEqual(_parse(html, slx)["current_price"], "不可售")

    def test_the_box_must_actually_say_currently_unavailable(self):
        """「Temporarily out of stock」是可下单的缺货，不是不可售 —— 不能因为
        节点叫 outOfStock 就一概判成不可售。"""
        html = _page(_OOS_BOX.format(
            text="Temporarily out of stock.",
            rest="Order now and we'll deliver when available."))
        for name, slx in _engines():
            with self.subTest(engine=name):
                self.assertNotEqual(_parse(html, slx)["current_price"], "不可售")

    def test_existing_availability_path_is_unchanged(self):
        """普通版式：#availability 里写 Currently unavailable —— 一直能认，继续能认。"""
        html = _page("", availability='<span class="a-color-price">Currently unavailable.</span>')
        for name, slx in _engines():
            with self.subTest(engine=name):
                r = _parse(html, slx)
                self.assertEqual(r["current_price"], "不可售")
                self.assertEqual(r["stock_status"], "Currently unavailable")


if __name__ == "__main__":
    unittest.main()
