"""engine._process_task：质询页 / 建不起 session / 切不了邮编 —— 流程照旧，明细如实。

背景见 worker/blockpage.py 头注。2026-12 那几波失败在明细里长这样：

    parse_error   标题为空            ← 实际是 checkpoint「Continue shopping」页
    network       （空）              ← 实际是 session 初始化失败（首页被质询）
    blocked       HTTP 200            ← 看不出是哪一种拦截

PR #27 修了明细，但同时改了流程（质询页改走「被封」分支：计入封锁率、立即冷轮换、
不再本地重试；切邮编失败强制换 session）。合并后采集速度大幅下降，#28 整体回退。
重做版只保留明细，流程一律回到 #27 之前（98d4190）。本文件守的就是这两半：

    流程   质询页照旧走「标题为空」：record_result(…, False, False, …)、
           rotate_on_empty、本地重试到上限；切邮编失败照旧直接放弃、从不换 session
    明细   blocked            HTTP 200 checkpoint len=295324 path=/checkpoint/continue
           session_not_ready  首页 HTTP 202 waf len=2007
           blocked            HTTP 200 captcha len=3781

用**真的** AmazonSession 做判定（只把发请求那一下换成回放），所以这里同时是
session ↔ engine 的集成测试；需要 curl_cffi，装不上就跳过。

每个关键断言都配一个**对照组**：把标签规则关掉（或让标签函数直接抛异常），
同一个输入必须走出一模一样的流程，只有明细不同。对照组不成立，说明标签在左右流程。
"""
import asyncio
import gzip
import inspect
import json
import logging
import os
import sys
import tempfile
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

from common import config  # noqa: E402
from common.core import error_types  # noqa: E402

if _HAVE_CURL:
    _mod = sys.modules.get("worker.session")
    if _mod is not None and not hasattr(_mod, "AsyncSession"):
        # 别的测试文件留下的桩（AmazonSession=object）：这里要真模块，
        # 而 worker.engine 可能已经绑定了那个桩，得一起重载。
        del sys.modules["worker.session"]
        sys.modules.pop("worker.engine", None)
    from worker import blockpage
    from worker import engine as eng
    from worker.engine import Worker, _clip_detail, _response_diag
    from worker.session import AmazonSession

FIXTURES = os.path.join(_REPO_ROOT, "tests", "fixtures")
ASIN = "B0GGBC1MFS"
BOOK_ASIN = "B0GYQQG19B"
DP_URL = f"https://www.amazon.com/dp/{ASIN}?th=1&psc=1"
CHECKPOINT_URL = "https://www.amazon.com/checkpoint/continue?token=v1.SECRET-TOKEN-VALUE"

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


def load(rel: str) -> str:
    with open(os.path.join(FIXTURES, rel), "rb") as f:
        raw = f.read()
    if rel.endswith(".gz"):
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
    def __init__(self, status=200, text="", url=DP_URL, headers=None):
        self.status_code = status
        self.text = text
        self.content = text.encode("utf-8")
        self.url = url
        self.headers = headers or {}


class FakeProxy:
    async def get_proxy(self):
        return None

    async def report_blocked(self):
        pass


if _HAVE_CURL:
    class ScriptedSession(AmazonSession):
        """真的 AmazonSession（is_blocked / is_captcha / block_reason 都是真的），
        只有 fetch 是回放：脚本放完后重复最后一个响应。"""

        def __init__(self, responses, zip_code="10001"):
            super().__init__(FakeProxy(), zip_code=zip_code)
            self._script = list(responses)
            self._last = self._script[-1] if self._script else None
            self.fetch_calls = 0
            self.solve_calls = 0

        def is_ready(self):
            return True

        async def fetch_product_page(self, asin, max_recv_speed=0):
            self.fetch_calls += 1
            return self._script.pop(0) if self._script else self._last

        async def solve_captcha(self, response):
            self.solve_calls += 1
            return False


class FakeSlot:
    """SessionSlot 的替身。rotations 里分清两种轮换：

        ("rotate", reason)    —— slot.rotate()：立即冷轮换（「被封」分支用的那种）
        ("on_empty", reason)  —— slot.rotate_on_empty()：「标题为空」分支用的那种

    ``rotate`` 的签名与真 SessionSlot 一致（没有 force 参数）：engine 要是又开始
    传 force，这里会 TypeError，而不是被悄悄吞掉。"""

    def __init__(self, session, ready=None, zip_ok=True, init_error=""):
        self.session = session
        self.rotations = []
        self._ready = list(ready) if ready is not None else None
        self._zip_ok = zip_ok
        self.last_init_error = init_error
        self.ensure_ready_calls = 0
        self.ensure_zip_calls = 0

    async def ensure_ready(self):
        self.ensure_ready_calls += 1
        if self._ready is None:
            return True
        return self._ready.pop(0) if self._ready else True

    async def ensure_zip(self, target_zip):
        self.ensure_zip_calls += 1
        return self._zip_ok

    async def repost_zip(self, target_zip):
        return False

    async def rotate(self, reason="轮换"):
        self.rotations.append(("rotate", reason))

    async def rotate_on_empty(self, asin, reason=""):
        self.rotations.append(("on_empty", reason))

    def note_success(self):
        pass

    def should_rotate_proactive(self):
        return False


async def _no_sleep(*_a, **_k):
    return None


_REAL_WAIT_FOR = asyncio.wait_for


async def _no_wait(aw, timeout=None):
    """`wait_for(event.wait(), timeout=delay)` 是建 session 重试之间的等待
    （可被关停打断的 sleep）。测试里不真等：立刻按超时处理。"""
    return await _REAL_WAIT_FOR(aw, timeout=0)


def _new_worker():
    w = Worker("http://server.invalid", worker_id="w-test", zip_code="10001",
               enable_screenshot=False)
    w._result_queue = asyncio.Queue()
    w._rate_limiter = None
    # 环境里设了 DUMP_DEGRADED_HTML=1 也不往仓库的 worker/degraded_dump 里写；
    # 要测落盘的用例自己打开、指到临时目录。
    w._dump_degraded = False
    # 记下每一次 controller.record_result 的 (success, blocked, bytes)：
    # 「计入封锁率」与否就是这里的 blocked。
    w.recorded = []
    orig = w._controller.record_result

    def record(latency_s, success, blocked, resp_bytes=0, channel_id=None):
        w.recorded.append((success, blocked, resp_bytes))
        return orig(latency_s, success, blocked, resp_bytes, channel_id)

    w._controller.record_result = record
    # engine 自己的 sleep（重试间隔等）。_apply_jitter 的微抖动（≤ 0.3 s、随机）不记。
    w.sleeps = []
    return w


def _sleep_recorder(w):
    async def rec(delay, *_a, **_k):
        if delay >= 1:
            w.sleeps.append(delay)
    return rec


def drive(responses, *, asin=ASIN, task_zip="10001", slot_kw=None, worker_hook=None,
          session_cls=None):
    """跑一次 _process_task，返回 (worker, session, slot, out, 提交队列里的 payload)。"""
    async def go():
        w = _new_worker()
        if worker_hook:
            worker_hook(w)
        sess = (session_cls or ScriptedSession)(responses, zip_code="10001")
        slot = FakeSlot(sess, **(slot_kw or {}))
        task = {"id": 7, "asin": asin, "zip_code": task_zip, "batch_id": 3,
                "batch_name": "wave", "lease_epoch": 2, "needs_screenshot": False}
        with mock.patch.object(eng.asyncio, "sleep", _sleep_recorder(w)):
            out = await w._process_task(task, slot)
        submitted = []
        while not w._result_queue.empty():
            submitted.append(w._result_queue.get_nowait())
        return w, sess, slot, out, submitted
    return run(go())


def flow_of(w, sess, slot, out, submitted):
    """一次 _process_task 的**流程**快照（不含明细文字）：抓了几次页、给 controller
    报了什么、怎么轮换的、sleep 了什么、交了几份结果、成没成、计数器。"""
    return {
        "fetches": sess.fetch_calls,
        "solves": sess.solve_calls,
        "out": out,
        "recorded": list(w.recorded),
        "rotations": list(slot.rotations),
        "sleeps": list(w.sleeps),
        "submitted": [(p.get("success", True), p.get("task_id")) for p in submitted],
        "stats": {k: w._stats.get(k, 0) for k in ("blocked", "failed", "success", "total")},
    }


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class _Base(unittest.TestCase):
    """几张页面的公共夹具 + 「旧的标题为空流程」的断言。"""

    @classmethod
    def setUpClass(cls):
        cls.ckpt_html = load("blockpage/checkpoint_continue.html.gz")
        cls.waf_html = load("blockpage/waf_challenge_202.html")
        cls.interstitial = load("blockpage/continue_interstitial.html")

    def setUp(self):
        # PRODUCT_HTML 是一张没有配送区的最小可售页：「可售但无配送区 ⇒ 换 IP 重采」
        # 与这里要测的无关，关掉。
        p = mock.patch.object(config, "DELIVERY_RETRY_MAX", 0)
        p.start()
        self.addCleanup(p.stop)

    def assertOldEmptyTitleFlow(self, w, sess, slot, out, submitted, nbytes):
        """#27 之前「标题为空」那条路的样子：每次都 record_result(…, False, False, …)
        （**不**计入封锁率）、每次都 rotate_on_empty、本地重试到上限、
        不立即提交、不 sleep、不走 OCR，最后只交一份失败。"""
        n = config.MAX_RETRIES
        self.assertEqual(sess.fetch_calls, n)
        self.assertEqual(sess.solve_calls, 0)
        self.assertEqual(out, (False, False, nbytes))
        self.assertEqual(w.recorded, [(False, False, nbytes)] * n)
        self.assertEqual(slot.rotations, [("on_empty", "标题为空")] * n)
        self.assertNotIn(("rotate", "被封锁"), slot.rotations)
        self.assertEqual(w.sleeps, [])
        self.assertEqual(len(submitted), 1)
        self.assertIs(submitted[0]["success"], False)
        self.assertEqual((submitted[0]["task_id"], submitted[0]["batch_id"],
                          submitted[0]["lease_epoch"]), (7, 3, 2))
        self.assertEqual(w._stats["blocked"], 0)
        self.assertEqual(w._stats["failed"], 1)
        self.assertEqual(w._stats["total"], 1)


def blank_page(n=400):
    """一张「不认识」的页面：够长（不触发响应体过短），没有标题，也没有任何已知拦截特征。"""
    return "<html><head></head><body>" + "<p>nothing here</p>" * n + "</body></html>"


PRODUCT_HTML = (
    "<html><head><title>Widget</title></head><body>"
    '<span id="glow-ingress-line2">New York %(zip)s</span>'
    '<span id="productTitle">Acme Widget, 2 Pack</span>'
    '<a id="bylineInfo">Brand: Acme</a>'
    '<div id="corePrice_feature_div"><span class="a-price">'
    '<span class="a-offscreen">$19.99</span></span></div>'
    '<div id="availability"><span>In Stock</span></div>'
    + "<p>filler</p>" * 300 + "</body></html>")


# ══════════════════════════════════════════════════════════════════════
# A. checkpoint 页：旧流程，新标签
# ══════════════════════════════════════════════════════════════════════
class CheckpointPageTests(_Base):
    def resp(self, url=CHECKPOINT_URL):
        return Resp(200, self.ckpt_html, url=url)

    @property
    def nbytes(self):
        return len(self.ckpt_html.encode("utf-8"))

    def test_goes_through_the_old_empty_title_flow_with_a_blocked_label(self):
        """checkpoint 页照旧走「标题为空」：本地重试到上限、每次 rotate_on_empty、
        不计入封锁率；只有上报的类型和明细是新的（blocked + 一行诊断）。

        #27 让它改走「被封」分支（record_result 记 blocked=True、立即
        rotate("被封锁")、抓一次就提交失败），合并后采集速度大幅下降，#28 回退。"""
        w, sess, slot, out, submitted = drive([self.resp()])
        self.assertOldEmptyTitleFlow(w, sess, slot, out, submitted, self.nbytes)
        p = submitted[0]
        self.assertEqual(p["error_type"], error_types.BLOCKED)
        self.assertEqual(
            p["error_detail"],
            f"HTTP 200 checkpoint len={self.nbytes} path=/checkpoint/continue")

    def test_token_never_reaches_the_failure_detail(self):
        _, _, _, _, submitted = drive([self.resp()])
        self.assertNotIn("SECRET-TOKEN-VALUE", submitted[0]["error_detail"])
        self.assertNotIn("token", submitted[0]["error_detail"])

    def test_labelled_even_when_the_final_url_is_still_the_product_url(self):
        w, sess, slot, out, submitted = drive([self.resp(url=DP_URL)])
        self.assertOldEmptyTitleFlow(w, sess, slot, out, submitted, self.nbytes)
        self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED)
        # 最终路径就是本次请求的商品页 ⇒ 不重复写 path
        self.assertEqual(submitted[0]["error_detail"], f"HTTP 200 checkpoint len={self.nbytes}")

    def test_control_without_the_label_rule_only_the_label_changes(self):
        """对照：关掉质询识别，同一个响应走出**一模一样**的流程，只有明细回到
        parse_error / 标题为空。证明标签没有在左右流程。

        同时守住另一半改动：即使是**认不出来**的页面，明细里现在也有
        状态码、正文长度和被重定向到的路径，不再只有四个字。"""
        labelled = drive([self.resp()])
        with mock.patch.object(blockpage, "detect_challenge", return_value=None):
            plain = drive([self.resp()])
        self.assertEqual(flow_of(*plain), flow_of(*labelled))
        submitted = plain[4]
        self.assertEqual(submitted[0]["error_type"], error_types.PARSE_ERROR)
        self.assertEqual(
            submitted[0]["error_detail"],
            f"标题为空 (HTTP 200 len={self.nbytes} path=/checkpoint/continue)")

    def test_a_later_good_page_still_succeeds_in_the_same_task(self):
        """本地重试是旧流程的要点：第一次撞上 checkpoint，第二次拿到正常页 ⇒ 任务成功。
        （#27 下抓一次就提交失败，这一单要等 server 回收后重派。）"""
        good = Resp(200, PRODUCT_HTML % {"zip": "10001"})
        w, sess, slot, out, submitted = drive([self.resp(), good])
        self.assertEqual(sess.fetch_calls, 2)
        self.assertEqual(out[:2], (True, False))
        self.assertEqual(slot.rotations, [("on_empty", "标题为空")])
        self.assertEqual(len(submitted), 1)
        self.assertNotIn("error_type", submitted[0])
        self.assertEqual(w.recorded, [(False, False, self.nbytes),
                                      (True, False, len(good.content))])


# ══════════════════════════════════════════════════════════════════════
# B. WAF 质询 / 裸 202 / 小号拦截页 / 403 / 503
# ══════════════════════════════════════════════════════════════════════
class OtherBlockPageTests(_Base):
    def waf(self):
        return Resp(202, self.waf_html, headers={"x-amzn-waf-action": "challenge"})

    def test_waf_202_goes_through_the_old_empty_title_flow_with_a_blocked_label(self):
        """WAF 壳页（HTTP 202）在商品页上：旧流程（标题为空），新标签。
        #27 让它走「被封」分支，已回退。"""
        w, sess, slot, out, submitted = drive([self.waf()])
        self.assertOldEmptyTitleFlow(w, sess, slot, out, submitted, len(self.waf_html.encode()))
        self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED)
        self.assertEqual(submitted[0]["error_detail"],
                         f"HTTP 202 waf len={len(self.waf_html.encode())}")

    def test_control_waf_202_without_the_label_rule_only_the_label_changes(self):
        labelled = drive([self.waf()])
        with mock.patch.object(blockpage, "detect_challenge", return_value=None):
            plain = drive([self.waf()])
        self.assertEqual(flow_of(*plain), flow_of(*labelled))
        submitted = plain[4]
        self.assertEqual(submitted[0]["error_type"], error_types.PARSE_ERROR)
        self.assertEqual(submitted[0]["error_detail"],
                         f"标题为空 (HTTP 202 len={len(self.waf_html.encode())})")

    def test_bare_202_is_handled_exactly_like_an_unrecognised_200_page(self):
        """没有 WAF 特征的 202：流程与一张认不出来的 200 页完全相同，只有标签不同。"""
        html = blank_page()
        bare = drive([Resp(202, html)])
        unknown = drive([Resp(200, html)])
        self.assertEqual(flow_of(*bare), flow_of(*unknown))
        self.assertOldEmptyTitleFlow(*bare, len(html.encode()))
        self.assertEqual(bare[4][0]["error_type"], error_types.BLOCKED)
        self.assertEqual(bare[4][0]["error_detail"], f"HTTP 202 http202 len={len(html.encode())}")
        self.assertEqual(unknown[4][0]["error_type"], error_types.PARSE_ERROR)

    def test_small_interstitial_keeps_its_path_and_gains_a_label(self):
        """既有行为：先试一次验证码识别，不成则走「被封」分支（计入封锁率、
        立即冷轮换、提交失败）。新增的只是明细里的标签。"""
        html = self.interstitial
        nbytes = len(html.encode())
        w, sess, slot, out, submitted = drive([Resp(200, html)])
        self.assertEqual(sess.fetch_calls, 1)
        self.assertEqual(sess.solve_calls, 1)
        self.assertEqual(out, (False, True, nbytes))
        self.assertEqual(w.recorded, [(False, True, nbytes)])
        self.assertEqual(slot.rotations, [("rotate", "被封锁")])
        self.assertEqual(w._stats["blocked"], 1)
        self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED)
        self.assertEqual(submitted[0]["error_detail"], f"HTTP 200 captcha len={nbytes}")

    def test_plain_503_keeps_the_blocked_branch_and_the_status_prefix(self):
        w, sess, slot, out, submitted = drive([Resp(503, "x" * 2000)])
        self.assertEqual(sess.fetch_calls, 1)
        self.assertEqual(out, (False, True, 2000))
        self.assertEqual(w.recorded, [(False, True, 2000)])
        self.assertEqual(slot.rotations, [("rotate", "被封锁")])
        self.assertEqual(w.sleeps, [])
        self.assertEqual(len(submitted), 1)
        self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED)
        self.assertEqual(submitted[0]["error_detail"], "HTTP 503 len=2000")

    def test_a_waf_header_on_a_403_is_named_in_the_blocked_detail(self):
        _, _, slot, _, submitted = drive(
            [Resp(403, "x", headers={"x-amzn-waf-action": "captcha"})])
        self.assertEqual(slot.rotations, [("rotate", "被封锁")])
        self.assertEqual(submitted[0]["error_detail"], "HTTP 403 waf len=1")

    def test_a_real_503_page_is_not_called_an_api_block(self):
        """Amazon 的 503 页正文里带着 api-services-support 那行注释。
        它是一个普通的 503，明细里不该多出 `api_block`。"""
        body = ("<html><body><!-- To discuss automated access to Amazon data please contact "
                "api-services-support@amazon.com. -->" + "<p>x</p>" * 300 + "</body></html>")
        _, _, _, _, submitted = drive([Resp(503, body)])
        self.assertEqual(submitted[0]["error_detail"], f"HTTP 503 len={len(body.encode())}")

    def test_no_response_is_a_network_failure_with_a_label(self):
        w, sess, slot, out, submitted = drive([None])
        n = config.MAX_RETRIES
        self.assertEqual(sess.fetch_calls, n)
        self.assertEqual(w.recorded, [(False, False, 0)] * n)
        self.assertEqual(slot.rotations, [])                    # 不换 IP
        self.assertEqual(w.sleeps, [2] * n)
        self.assertEqual(submitted[0]["error_type"], error_types.NETWORK)
        self.assertEqual(submitted[0]["error_detail"], "请求无响应（超时 / 网络异常 / 响应体过短）")


# ══════════════════════════════════════════════════════════════════════
# C. 认不出来的页面：明细里要有可排查的信息
# ══════════════════════════════════════════════════════════════════════
class UnknownPageDiagnosticsTests(_Base):
    def test_empty_title_detail_carries_status_and_length(self):
        html = blank_page()
        w, sess, slot, out, submitted = drive([Resp(200, html)])
        self.assertOldEmptyTitleFlow(w, sess, slot, out, submitted, len(html.encode()))
        self.assertEqual(submitted[0]["error_type"], error_types.PARSE_ERROR)
        self.assertEqual(submitted[0]["error_detail"],
                         f"标题为空 (HTTP 200 len={len(html.encode())})")

    def test_empty_title_detail_names_where_the_request_ended_up(self):
        """下一种还没见过的拦截页，多半也是把请求重定向走。路径要进明细。"""
        html = blank_page()
        r = Resp(200, html, url="https://www.amazon.com/some/new/gate?secret=1")
        _, _, _, _, submitted = drive([r])
        self.assertEqual(submitted[0]["error_detail"],
                         f"标题为空 (HTTP 200 len={len(html.encode())} path=/some/new/gate)")

    def test_detail_keeps_the_old_prefix(self):
        """旧明细恰好是「标题为空」四个字。保留为前缀，按前缀统计的人不受影响。"""
        _, _, _, _, submitted = drive([Resp(200, blank_page())])
        self.assertTrue(submitted[0]["error_detail"].startswith("标题为空"))

    def test_degraded_dump_covers_empty_title_pages_when_enabled(self):
        """DUMP_DEGRADED_HTML 打开时，「标题为空」的原始 HTML 也落盘 ——
        这样下次出现不认识的页面，样本当场就有。默认关，关着时不写任何东西。"""
        html = blank_page()
        with tempfile.TemporaryDirectory() as d:
            def enable(w):
                w._dump_degraded = True
                w._degraded_dump_max = 300      # 不随环境里的 DEGRADED_DUMP_MAX 变
                w._degraded_dump_dir = os.path.join(d, "dump")
            _, sess, _, _, _ = drive([Resp(200, html)], worker_hook=enable)
            files = os.listdir(os.path.join(d, "dump"))
            # 三次重试拿到的是同一种页面：只存第一张，不拿重复样本去占上限
            # （同一个 ASIN + 邮编只存一次，见下面 test_..._requeued_...）
            self.assertEqual(sess.fetch_calls, config.MAX_RETRIES)
            self.assertEqual(len(files), 1)
            self.assertRegex(files[0], rf"^{ASIN}_10001_\d{{8}}_\d{{6}}_0_notitle\.html$")
            with open(os.path.join(d, "dump", files[0]), encoding="utf-8") as f:
                self.assertEqual(f.read(), html)

        with tempfile.TemporaryDirectory() as d:
            def disabled(w):
                w._dump_degraded = False
                w._degraded_dump_dir = os.path.join(d, "dump")
            drive([Resp(200, html)], worker_hook=disabled)
            self.assertFalse(os.path.exists(os.path.join(d, "dump")))

    def test_recognised_challenge_pages_are_not_dumped(self):
        """_notitle 样本只存「认不出来」的页面：质询页已经有名字了，存它只会占上限。"""
        pages = (Resp(200, self.ckpt_html, url=CHECKPOINT_URL),
                 Resp(202, self.waf_html, headers={"x-amzn-waf-action": "challenge"}),
                 Resp(202, blank_page()))
        for page in pages:
            with tempfile.TemporaryDirectory() as d:
                def enable(w):
                    w._dump_degraded = True
                    w._degraded_dump_max = 300
                    w._degraded_dump_dir = os.path.join(d, "dump")
                w, _, _, _, submitted = drive([page], worker_hook=enable)
                self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED)
                self.assertFalse(os.path.exists(os.path.join(d, "dump")), page.status_code)
                self.assertEqual(w._degraded_dump_count, 0)

    def test_degraded_dump_covers_core_missing_pages_and_says_which_kind(self):
        """有标题但价格 / 库存 / 品牌全缺的页面同样存一张，文件名后缀不同。"""
        html = load("book_oos/dp_us_B0GYQQG19B_book_out_of_stock.html.gz").replace(
            'id="outOfStock"', 'id="somethingElse"')
        url = f"https://www.amazon.com/dp/{BOOK_ASIN}?th=1&psc=1"
        with tempfile.TemporaryDirectory() as d:
            def enable(w):
                w._dump_degraded = True
                w._degraded_dump_max = 300      # 不随环境里的 DEGRADED_DUMP_MAX 变
                w._degraded_dump_dir = os.path.join(d, "dump")
            _, sess, _, _, submitted = drive(
                [Resp(200, html, url=url)], asin=BOOK_ASIN, worker_hook=enable)
            self.assertEqual(sess.fetch_calls, config.MAX_RETRIES)
            self.assertTrue(submitted[0]["error_detail"].startswith("解析不完整"))
            files = os.listdir(os.path.join(d, "dump"))
            self.assertEqual(len(files), 1)
            self.assertTrue(files[0].endswith("_nocore.html"), files)
            self.assertTrue(files[0].startswith(f"{BOOK_ASIN}_10001_"), files)

    def test_a_requeued_task_is_not_dumped_again(self):
        """任务失败后 server 会把它重新派回来（同一个 ASIN + 邮编，最多 9 轮）。
        再来几轮也只有第一张：否则一波同样的未知页面里，三十几个任务就能
        把 300 张的上限占满。换一个邮编 / 换一个 ASIN 才是新的样本。"""
        html = blank_page()
        with tempfile.TemporaryDirectory() as d:
            async def go():
                w = _new_worker()
                w._dump_degraded = True
                w._degraded_dump_max = 300      # 不随环境里的 DEGRADED_DUMP_MAX 变
                w._degraded_dump_dir = d
                fetches = 0
                with mock.patch.object(eng.asyncio, "sleep", _no_sleep):
                    for epoch, (asin, zip_code) in enumerate(
                            [(ASIN, "10001")] * 3 + [(ASIN, "90210"), (BOOK_ASIN, "10001")]):
                        sess = ScriptedSession([Resp(200, html)], zip_code=zip_code)
                        task = {"id": 7, "asin": asin, "zip_code": zip_code, "batch_id": 3,
                                "lease_epoch": epoch, "needs_screenshot": False}
                        await w._process_task(task, FakeSlot(sess))
                        fetches += sess.fetch_calls
                return w, fetches
            w, fetches = run(go())
            self.assertEqual(fetches, 5 * config.MAX_RETRIES)
            names = sorted(os.listdir(d))
            self.assertEqual(len(names), 3, names)
            self.assertEqual(
                sorted(n.split("_")[0] + "_" + n.split("_")[1] for n in names),
                sorted([f"{ASIN}_10001", f"{ASIN}_90210", f"{BOOK_ASIN}_10001"]))
            self.assertEqual(w._degraded_dump_count, 3)
            self.assertEqual(len(w._unparsed_dump_seen), 3)

    def test_a_dump_that_could_not_be_written_is_tried_again_next_time(self):
        """写盘失败（目录建不出来）不算「存过」：下次同一个 ASIN + 邮编再来还要存。
        也因此「存过」的记录只在写成功时留下，不会比上限多。"""
        with tempfile.TemporaryDirectory() as d:
            blocker = os.path.join(d, "not-a-dir")
            with open(blocker, "w") as f:
                f.write("x")

            async def go():
                w = _new_worker()
                w._dump_degraded = True
                w._degraded_dump_max = 300      # 不随环境里的 DEGRADED_DUMP_MAX 变
                w._degraded_dump_dir = os.path.join(blocker, "dump")     # 建不出来
                await w._dump_degraded_html(ASIN, "10001", "<html>1</html>", kind="notitle")
                seen_after_failure = set(w._unparsed_dump_seen)
                w._degraded_dump_dir = os.path.join(d, "dump")
                await w._dump_degraded_html(ASIN, "10001", "<html>2</html>", kind="nocore")
                await w._dump_degraded_html(ASIN, "10001", "<html>3</html>", kind="notitle")
                return w, seen_after_failure
            w, seen_after_failure = run(go())
            self.assertEqual(seen_after_failure, set())
            names = os.listdir(os.path.join(d, "dump"))
            self.assertEqual(len(names), 1, names)
            self.assertTrue(names[0].endswith("_0_nocore.html"), names)
            self.assertEqual(w._unparsed_dump_seen, {(ASIN, "10001")})

    def test_concurrent_dumps_of_the_same_page_write_one_file(self):
        """两批任务里有同一个 ASIN + 邮编、同时在跑：占位在写文件之前，
        所以只有一个写得进去（先写后占位的话，几个协程都会各写一张）。"""
        with tempfile.TemporaryDirectory() as d:
            async def go():
                w = _new_worker()
                w._dump_degraded = True
                w._degraded_dump_max = 300      # 不随环境里的 DEGRADED_DUMP_MAX 变
                w._degraded_dump_dir = d
                await asyncio.gather(*[
                    w._dump_degraded_html(ASIN, "10001", "<html/>", kind="notitle")
                    for _ in range(4)])
                return w
            w = run(go())
            self.assertEqual(len(os.listdir(d)), 1)
            self.assertEqual(w._degraded_dump_count, 1)

    def test_the_cap_still_applies_and_capped_pages_are_not_remembered(self):
        with tempfile.TemporaryDirectory() as d:
            async def go():
                w = _new_worker()
                w._dump_degraded = True
                w._degraded_dump_dir = d
                w._degraded_dump_max = 2
                for i in range(5):
                    await w._dump_degraded_html(f"B0000000{i:02d}", "10001", "<html/>",
                                                kind="notitle")
                return w
            w = run(go())
            self.assertEqual(len(os.listdir(d)), 2)
            self.assertEqual(len(w._unparsed_dump_seen), 2)

    def test_delivery_degraded_pages_keep_the_old_file_name_and_are_not_deduplicated(self):
        """最初的用途（可售但无配送区，重采用尽）：走真的 _process_task 分支，
        文件名不带后缀；同一个 ASIN + 邮编再来一次照旧再存一张（和改动前一样）。"""
        html = PRODUCT_HTML % {"zip": "10001"}
        with tempfile.TemporaryDirectory() as d:
            async def go():
                w = _new_worker()
                w._dump_degraded = True
                w._degraded_dump_max = 300      # 不随环境里的 DEGRADED_DUMP_MAX 变
                w._degraded_dump_dir = d
                outs = []
                with mock.patch.object(eng.asyncio, "sleep", _no_sleep):
                    for epoch in range(2):
                        sess = ScriptedSession([Resp(200, html)], zip_code="10001")
                        task = {"id": 7, "asin": ASIN, "zip_code": "10001", "batch_id": 3,
                                "lease_epoch": epoch, "needs_screenshot": False}
                        outs.append(await w._process_task(task, FakeSlot(sess)))
                return outs
            outs = run(go())
            self.assertEqual([o[:2] for o in outs], [(True, False), (True, False)])
            names = sorted(os.listdir(d))
            self.assertEqual(len(names), 2, names)
            self.assertRegex(names[0], rf"^{ASIN}_10001_\d{{8}}_\d{{6}}_0\.html$")
            self.assertRegex(names[1], rf"^{ASIN}_10001_\d{{8}}_\d{{6}}_1\.html$")

    def test_degraded_dump_file_name_is_unchanged_for_the_original_use(self):
        """最初的用途（可售但无配送区）不带后缀：文件名和改动前一样。"""
        with tempfile.TemporaryDirectory() as d:
            async def go():
                w = _new_worker()
                w._dump_degraded = True
                w._degraded_dump_max = 300      # 不随环境里的 DEGRADED_DUMP_MAX 变
                w._degraded_dump_dir = d
                await w._dump_degraded_html(ASIN, "10001", "<html>x</html>")
                await w._dump_degraded_html(ASIN, None, "<html>y</html>", kind="notitle")
            run(go())
            names = sorted(os.listdir(d))
            self.assertEqual(len(names), 2)
            self.assertRegex(names[0], rf"^{ASIN}_10001_\d{{8}}_\d{{6}}_0\.html$")
            self.assertRegex(names[1], rf"^{ASIN}_na_\d{{8}}_\d{{6}}_1_notitle\.html$")


# ══════════════════════════════════════════════════════════════════════
# D. session 建不起来 / 邮编切不了
# ══════════════════════════════════════════════════════════════════════
class SessionNotReadyTests(_Base):
    def test_reported_as_session_not_ready_with_the_reason(self):
        """旧行为：三次都没建起来 ⇒ `network` + 空明细。流程不变（每次 sleep 2、
        重试到上限），只有明细是新的。"""
        reason = "首页 HTTP 202 waf len=2007"
        n = config.MAX_RETRIES
        w, sess, slot, out, submitted = drive(
            [], slot_kw=dict(ready=[False] * n, init_error=reason))
        self.assertEqual(sess.fetch_calls, 0)
        self.assertEqual(slot.ensure_ready_calls, n)
        self.assertEqual(w.sleeps, [2] * n)
        self.assertEqual(out, (False, False, 0))
        self.assertEqual(len(submitted), 1)
        self.assertIs(submitted[0]["success"], False)
        self.assertEqual(submitted[0]["error_type"], error_types.SESSION_NOT_READY)
        self.assertEqual(submitted[0]["error_detail"], reason)

    def test_without_a_recorded_reason_the_detail_is_still_not_empty(self):
        n = config.MAX_RETRIES
        _, _, _, _, submitted = drive([], slot_kw=dict(ready=[False] * n, init_error=""))
        self.assertEqual(submitted[0]["error_type"], error_types.SESSION_NOT_READY)
        self.assertEqual(submitted[0]["error_detail"], "session 初始化失败")

    def test_a_very_long_reason_is_clipped(self):
        n = config.MAX_RETRIES
        _, _, _, _, submitted = drive([], slot_kw=dict(ready=[False] * n, init_error="x" * 999))
        self.assertEqual(len(submitted[0]["error_detail"]), eng._DETAIL_MAX)

    def test_a_slot_without_the_attribute_does_not_break_the_task(self):
        """老的测试桩 / 外部实现没有 last_init_error：照常上报，不抛。"""
        n = config.MAX_RETRIES

        async def go():
            w = _new_worker()
            slot = FakeSlot(ScriptedSession([]), ready=[False] * n)
            del slot.last_init_error
            task = {"id": 1, "asin": ASIN, "zip_code": "10001", "lease_epoch": 0}
            with mock.patch.object(eng.asyncio, "sleep", _no_sleep):
                await w._process_task(task, slot)
            return w._result_queue.get_nowait()

        p = run(go())
        self.assertEqual(p["error_type"], error_types.SESSION_NOT_READY)
        self.assertEqual(p["error_detail"], "session 初始化失败")

    def test_a_later_not_ready_attempt_replaces_an_earlier_page_failure(self):
        """第 1 次拿到一张解析不了的页面，之后 session 一直建不起来（worker 没在
        关停）：最后一次失败是 session 未就绪，标签跟着最后一次走。"""
        n = config.MAX_RETRIES
        reason = "邮编设置失败: POST HTTP 503 len=4"
        w, sess, slot, out, submitted = drive(
            [Resp(200, blank_page())],
            slot_kw=dict(ready=[True] + [False] * (n - 1), init_error=reason))
        self.assertEqual(sess.fetch_calls, 1)
        self.assertEqual(submitted[0]["error_type"], error_types.SESSION_NOT_READY)
        self.assertEqual(submitted[0]["error_detail"], reason)

    def test_later_no_response_attempts_are_not_mislabelled(self):
        """第 1 次 session 没建起来、之后请求无响应 ⇒ 最后一次失败是网络问题，
        不能沿用第 1 次留下的 session_not_ready。"""
        n = config.MAX_RETRIES
        ready = [False] + [True] * (n - 1)
        w, sess, slot, out, submitted = drive(
            [None], slot_kw=dict(ready=ready, init_error="首页 HTTP 202 waf len=2007"))
        self.assertEqual(sess.fetch_calls, n - 1)
        self.assertEqual(submitted[0]["error_type"], error_types.NETWORK)
        self.assertEqual(submitted[0]["error_detail"], "请求无响应（超时 / 网络异常 / 响应体过短）")
        self.assertNotIn("waf", submitted[0]["error_detail"])


class ZipSwitchFailedTests(_Base):
    def _drive(self, zip_error, **session_attrs):
        async def go():
            w = _new_worker()
            sess = ScriptedSession([], zip_code="10001")
            sess.last_zip_error = zip_error
            for k, v in session_attrs.items():
                setattr(sess, k, v)
            slot = FakeSlot(sess, zip_ok=False)
            task = {"id": 1, "asin": ASIN, "zip_code": "90210", "lease_epoch": 0}
            with mock.patch.object(eng.asyncio, "sleep", _sleep_recorder(w)):
                out = await w._process_task(task, slot)
            submitted = [w._result_queue.get_nowait() for _ in range(w._result_queue.qsize())]
            return w, sess, slot, out, submitted
        return run(go())

    def test_the_task_gives_up_and_the_session_is_never_rotated(self):
        """切邮编失败：任务直接放弃（不抓页、不本地重试、不 sleep），session 留着 ——
        不管失败原因是什么（旧行为）。

        #27 会在「POST 回 200 却不是裁决」「回滚没成功」时强制换掉 session
        （绕过 5 秒防抖），已回退。"""
        for why in ("POST HTTP 503 len=4", "POST 200 isValidAddress!=1",
                    "POST TimeoutError: read timeout", "验证页显示的不是 90210",
                    "验证页 HTTP 202 waf len=2007", "验证未通过"):
            w, sess, slot, out, submitted = self._drive(why)
            self.assertEqual(slot.rotations, [], why)
            self.assertEqual(sess.fetch_calls, 0, why)
            self.assertEqual(slot.ensure_ready_calls, 1, why)
            self.assertEqual(slot.ensure_zip_calls, 1, why)
            self.assertEqual(w.sleeps, [], why)
            self.assertEqual(w.recorded, [], why)
            self.assertEqual(out, (False, False, 0), why)
            self.assertEqual(len(submitted), 1, why)
            self.assertEqual(submitted[0]["error_type"], error_types.ZIP_SWITCH_FAILED, why)
            self.assertEqual(submitted[0]["error_detail"], f"current=10001 target=90210 | {why}")

    def test_a_leftover_suspect_flag_is_ignored(self):
        """engine 不再读 #27 的 ``zip_session_suspect``：就算哪个 session 对象上还挂着
        它（老版本、外部实现），也不会因此换 session。"""
        _, _, slot, _, submitted = self._drive("POST HTTP 503 len=4", zip_session_suspect=True)
        self.assertEqual(slot.rotations, [])
        self.assertEqual(submitted[0]["error_type"], error_types.ZIP_SWITCH_FAILED)

    def test_slot_rotate_has_no_force_parameter(self):
        """#27 给 SessionSlot.rotate 加过 ``force``（绕过 5 秒防抖），已回退：
        防抖对所有轮换一律生效。"""
        params = list(inspect.signature(eng.SessionSlot.rotate).parameters)
        self.assertEqual(params, ["self", "reason"])

    def test_a_session_object_without_the_attribute_keeps_the_old_detail(self):
        """老的测试桩 / 外部实现没有 last_zip_error：行为和改动前一样。"""
        async def go():
            w = _new_worker()
            slot = FakeSlot(types.SimpleNamespace(zip_code="10001"), zip_ok=False)
            task = {"id": 1, "asin": ASIN, "zip_code": "90210", "lease_epoch": 0}
            with mock.patch.object(eng.asyncio, "sleep", _no_sleep):
                await w._process_task(task, slot)
            return slot, w._result_queue.get_nowait()
        slot, p = run(go())
        self.assertEqual(slot.rotations, [])
        self.assertEqual(p["error_detail"], "current=10001 target=90210")

    def test_reason_is_appended_after_the_stable_prefix(self):
        _, sess, _, _, submitted = self._drive("POST HTTP 503 len=4")
        self.assertEqual(sess.fetch_calls, 0)
        self.assertEqual(submitted[0]["error_detail"],
                         "current=10001 target=90210 | POST HTTP 503 len=4")

    def test_without_a_reason_the_detail_is_exactly_the_old_format(self):
        """前端按 `^current=(\\S*)\\s+target=(\\S+)$` 匹配旧格式。"""
        _, _, _, _, submitted = self._drive("")
        self.assertEqual(submitted[0]["error_detail"], "current=10001 target=90210")

    def test_a_long_reason_is_clipped_but_keeps_the_prefix(self):
        _, _, _, _, submitted = self._drive("POST " + "x" * 999)
        d = submitted[0]["error_detail"]
        self.assertEqual(len(d), eng._DETAIL_MAX)
        self.assertTrue(d.startswith("current=10001 target=90210 | POST xxx"))
        self.assertTrue(d.endswith("…"))


# ══════════════════════════════════════════════════════════════════════
# E. 图书版式缺货页：是「不可售」，不是「核心字段全部缺失」（#27 里保留下来的修复）
# ══════════════════════════════════════════════════════════════════════
class BookOutOfStockTests(_Base):
    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.html = load("book_oos/dp_us_B0GYQQG19B_book_out_of_stock.html.gz")
        cls.url = f"https://www.amazon.com/dp/{BOOK_ASIN}?th=1&psc=1"

    def test_submitted_as_a_successful_unavailable_result(self):
        w, sess, slot, out, submitted = drive(
            [Resp(200, self.html, url=self.url)], asin=BOOK_ASIN)
        self.assertEqual(sess.fetch_calls, 1)
        self.assertEqual(out[:2], (True, False))
        self.assertEqual(len(submitted), 1)
        p = submitted[0]
        self.assertNotIn("error_type", p)
        self.assertEqual(p["asin"], BOOK_ASIN)
        self.assertEqual(p["current_price"], "不可售")
        self.assertEqual(p["stock_status"], "Currently unavailable")
        self.assertEqual(p["stock_count"], "0")
        self.assertTrue(p["title"].startswith("70th Birthday Gifts"))
        self.assertEqual(slot.rotations, [])
        self.assertEqual(w._stats["success"], 1)

    def test_control_without_the_out_of_stock_box_it_is_the_old_failure(self):
        """对照：把 #outOfStock 这个 id 抹掉，同一张页面回到改动前 ——
        核心字段全部缺失，重试到上限后失败（线上每一轮都在重复的那个失败）。"""
        html = self.html.replace('id="outOfStock"', 'id="somethingElse"')
        self.assertNotEqual(html, self.html)
        w, sess, slot, out, submitted = drive(
            [Resp(200, html, url=self.url)], asin=BOOK_ASIN)
        self.assertEqual(sess.fetch_calls, config.MAX_RETRIES)
        self.assertEqual(slot.rotations, [("on_empty", "核心字段缺失")] * config.MAX_RETRIES)
        self.assertEqual(submitted[0]["error_type"], error_types.PARSE_ERROR)
        self.assertEqual(
            submitted[0]["error_detail"],
            f"解析不完整（核心字段全部缺失） (HTTP 200 len={len(html.encode())})")


# ══════════════════════════════════════════════════════════════════════
# F. 真的 SessionSlot + 真的 Worker._create_session_with_retry
#
# 上面各组用 FakeSlot 把「slot 说了什么」直接喂给 _process_task。这一组把桩
# 往下挪一层：slot、建 session 的重试链、AmazonSession 的切邮编逻辑都是真的，
# 只有 HTTP 是回放。守的是那几行「把原因从 session 一路递到失败明细」的接线，
# 以及「切邮编失败从不换 session」「质询页走 rotate_on_empty」这两条旧流程。
# ══════════════════════════════════════════════════════════════════════
ZIP_URL = "https://www.amazon.com/gp/delivery/ajax/address-change.html"


class _Json(Resp):
    def json(self):
        return json.loads(self.text)


def _zip_answer(text, status=200, **kw):
    return _Json(status, text, url=ZIP_URL, **kw)


class _Http:
    """AmazonSession._session 的替身：POST 按脚本回放（放完重复最后一个）；
    GET 只有 standalone 模式的邮编验证会用到，回一张显示 session 当前邮编的首页
    （即「POST 被接受的邮编总会生效」）。"""

    def __init__(self, posts, owner=None, home_zip=None):
        self._posts = list(posts)
        self._last = self._posts[-1] if self._posts else None
        self._owner = owner
        self._home_zip = home_zip       # 给了就一直显示它（切换没有反映到页面上）
        self.posts = 0
        self.gets = 0
        self.closed = False
        self.cookies = types.SimpleNamespace(
            jar=[types.SimpleNamespace(name="session-id", value="000")],
            get=lambda name, default=None: default)

    async def post(self, url, **kw):
        self.posts += 1
        return self._posts.pop(0) if self._posts else self._last

    async def get(self, url, **kw):
        self.gets += 1
        return Resp(200, PRODUCT_HTML % {"zip": self._home_zip or self._owner.zip_code},
                    url="https://www.amazon.com/")

    async def close(self):
        self.closed = True


if _HAVE_CURL:
    class BuiltSession(AmazonSession):
        """由 Worker._create_session_with_retry 造出来的 session：
        initialize() 不联网，按类上的脚本决定成败；切邮编走真的 change_zip_code。"""

        #: 每造一个 session 取一项：{"init": 失败原因 | None, "posts": [...], "pages": [...]}
        plans = []
        built = []

        def __init__(self, proxy_manager, zip_code=None):
            super().__init__(FakeProxy(), zip_code=zip_code)
            cls = type(self)
            self.plan = cls.plans.pop(0) if cls.plans else {"init": "脚本用完"}
            self.fetches = 0
            cls.built.append(self)

        async def initialize(self):
            why = self.plan.get("init")
            if why:
                self.last_init_error = why
                return False
            self._session = _Http(self.plan.get("posts", []), owner=self,
                                  home_zip=self.plan.get("home_zip"))
            self._initialized = True
            return True

        async def fetch_product_page(self, asin, max_recv_speed=0):
            self.fetches += 1
            pages = self.plan.get("pages") or []
            page = pages[min(self.fetches - 1, len(pages) - 1)] if pages else None
            return page(self) if callable(page) else page

        async def fetch_seller_listing_page(self, seller_id, page=1, max_recv_speed=0):
            return await self.fetch_product_page(seller_id)

        async def fetch_search_page(self, keyword, page=1, search_params=None,
                                    max_recv_speed=0):
            return await self.fetch_product_page(keyword)


def _real_worker():
    w = _new_worker()
    w.proxy_manager = FakeProxy()
    return w


def _drain(w):
    out = []
    while not w._result_queue.empty():
        out.append(w._result_queue.get_nowait())
    return out


def _task(i, zip_code="10001"):
    return {"id": i, "asin": ASIN, "zip_code": zip_code, "batch_id": 3,
            "lease_epoch": 0, "needs_screenshot": False}


def _good(sess):
    return Resp(200, PRODUCT_HTML % {"zip": sess.zip_code})


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class RealSlotTests(unittest.TestCase):
    def setUp(self):
        BuiltSession.plans = []
        BuiltSession.built = []
        for p in (
            mock.patch.object(eng, "AmazonSession", BuiltSession),
            mock.patch.object(eng.asyncio, "sleep", _no_sleep),
            mock.patch.object(eng.asyncio, "wait_for", _no_wait),
            # PRODUCT_HTML 是一张最小的可售页，没有配送区；「可售但无配送区 ⇒
            # 换 IP 重采」那条规则与这里要测的东西无关，关掉。
            mock.patch.object(config, "DELIVERY_RETRY_MAX", 0),
            # config 在 import 时读环境变量 / .env：部署机上回滚到 standalone 的
            # 设置不该改变这组测试的结果。要测 standalone 的用例自己再 patch。
            mock.patch.object(config, "ZIP_VERIFY_MODE", "on_fetch"),
        ):
            p.start()
            self.addCleanup(p.stop)

    def _run(self, plans, tasks, before=None, method="_process_task", reset_debounce=True):
        BuiltSession.plans = list(plans)

        async def go():
            w = _real_worker()
            slot = eng.SessionSlot(w)
            if before:
                await before(w, slot)
            outs = []
            for t in tasks:
                if reset_debounce:
                    # rotate() 有 5 秒防抖：多数用例不测它，把上一次轮换挪到很久以前。
                    # 测试里不真等，不挪的话每个任务都落在上一次轮换的 5 秒之内。
                    slot._last_rotate_time = 0.0
                    slot._grace_until = 0.0
                outs.append(await getattr(w, method)(t, slot))
            return w, slot, outs, _drain(w)
        return run(go())

    # ── 建不起来的原因一路递到明细 ──
    def test_init_failure_reason_reaches_the_failure_detail(self):
        reason = "首页 HTTP 503 len=4"
        w, slot, outs, submitted = self._run([{"init": reason}] * 50, [_task(1)])
        self.assertEqual(len(submitted), 1)
        self.assertEqual(submitted[0]["error_type"], error_types.SESSION_NOT_READY)
        self.assertEqual(submitted[0]["error_detail"], reason)
        self.assertEqual(slot.last_init_error, reason)
        self.assertGreaterEqual(len(BuiltSession.built), config.MAX_RETRIES)
        self.assertEqual(sum(b.fetches for b in BuiltSession.built), 0)

    def test_the_reason_is_the_latest_one(self):
        """同一次建 session 里换过几种失败：记最后那一种。"""
        plans = [{"init": "首页 HTTP 503 len=4"}] * 2 + \
                [{"init": "邮编设置失败: POST HTTP 503 len=4"}] * 50
        _, _, _, submitted = self._run(plans, [_task(1)])
        self.assertEqual(submitted[0]["error_detail"], "邮编设置失败: POST HTTP 503 len=4")

    def test_a_slot_that_recovers_forgets_the_reason(self):
        ok_page = Resp(200, PRODUCT_HTML % {"zip": "10001"})
        plans = [{"init": "首页 HTTP 503 len=4"}] * 3 + [{"pages": [ok_page]}]
        w, slot, outs, submitted = self._run(plans, [_task(1)])
        self.assertEqual(outs[0][:2], (True, False))
        self.assertNotIn("error_type", submitted[0])
        self.assertEqual(slot.last_init_error, "")

    # ── worker 关停途中 ──
    def test_shutdown_is_named_instead_of_a_stale_reason(self):
        """很久以前某次建 session 失败留下的原因，不能在关停时被翻出来当成这次的。"""
        async def before(w, slot):
            w._last_session_init_error = "首页 HTTP 503 len=4"   # 几小时前留下的
            w._shutdown_event.set()

        w, slot, outs, submitted = self._run([], [_task(1)], before=before)
        self.assertEqual(BuiltSession.built, [])                 # 关停中不再建 session
        self.assertEqual(submitted[0]["error_type"], error_types.SESSION_NOT_READY)
        self.assertEqual(submitted[0]["error_detail"], "worker 正在关停")

    def test_every_way_of_giving_up_on_shutdown_leaves_that_reason(self):
        """_create_session_with_retry 有三处因关停而返回 None：进循环前、
        等到并发闸门之后、两次尝试之间的等待被打断。三处都要留下原因 ——
        SessionSlot 紧接着读它，读到旧的就是张冠李戴。"""
        stale = "首页 HTTP 503 len=4"

        async def at_loop_top():
            w = _real_worker()
            w._last_session_init_error = stale
            w._shutdown_event.set()
            return w, await w._create_session_with_retry(delay=0)

        async def after_the_gate():
            w = _real_worker()
            w._last_session_init_error = stale

            class Gate:
                async def __aenter__(self_):
                    w._shutdown_event.set()         # 排队等闸门的时候 worker 开始关停

                async def __aexit__(self_, *exc):
                    return False

            w._session_init_sem = Gate()
            return w, await w._create_session_with_retry(delay=0)

        async def during_the_wait():
            w = _real_worker()
            BuiltSession.plans = [{"init": stale}]

            async def interrupted(aw, timeout=None):
                aw.close()
                w._shutdown_event.set()             # 等待被关停事件打断：wait_for 正常返回
                return True

            with mock.patch.object(eng.asyncio, "wait_for", interrupted):
                return w, await w._create_session_with_retry(delay=5)

        for case in (at_loop_top, after_the_gate, during_the_wait):
            BuiltSession.built = []
            w, session = run(case())
            self.assertIsNone(session, case.__name__)
            self.assertEqual(w._last_session_init_error, "worker 正在关停", case.__name__)
        # 第三种情况里确实先失败过一次（原因被「正在关停」取代，而不是没走到）
        self.assertEqual(len(BuiltSession.built), 1)

    def test_shutdown_does_not_overwrite_the_real_failure_of_the_task(self):
        """任务已经拿到过一张解析不了的页面，随后 worker 关停、轮换出来的 session
        建不起来：上报的仍是那次真实的失败，不是「正在关停」。"""
        html = blank_page()

        def page_then_shutdown(sess):
            sess_worker[0]._shutdown_event.set()
            return Resp(200, html)

        sess_worker = [None]

        async def before(w, slot):
            sess_worker[0] = w

        w, slot, outs, submitted = self._run(
            [{"pages": [page_then_shutdown]}], [_task(1)], before=before)
        self.assertEqual(len(BuiltSession.built), 1)
        self.assertEqual(submitted[0]["error_type"], error_types.PARSE_ERROR)
        self.assertEqual(submitted[0]["error_detail"],
                         f"标题为空 (HTTP 200 len={len(html.encode())})")

    def test_shutdown_does_not_overwrite_the_real_failure_of_a_discovery_task(self):
        """发现类任务同一条规则：第 1 页被封，随后 worker 关停、换不出新 session ——
        上报的仍是「第 1 页被封」，不是 session_not_ready / 正在关停。"""
        the_worker = [None]

        async def before(w, slot):
            the_worker[0] = w

        def blocked_then_shutdown(sess):
            the_worker[0]._shutdown_event.set()
            return Resp(503, "x" * 2671, url=LISTING_URL)

        for method, subject in DiscoveryDetailTests.KINDS:
            BuiltSession.built = []
            task = {"id": 9, "asin": subject, "batch_id": 3, "lease_epoch": 0,
                    "task_meta": json.dumps({"search": {"max_pages": 2}})}
            w, slot, outs, submitted = self._run(
                [{"pages": [blocked_then_shutdown]}], [task], before=before, method=method)
            self.assertEqual(len(BuiltSession.built), 1, method)     # 关停中没再建
            self.assertEqual(slot.last_init_error, "worker 正在关停", method)
            self.assertEqual(len(submitted), 1, method)
            self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED, method)
            self.assertEqual(submitted[0]["error_detail"], "page=1 HTTP 503 len=2671", method)

    def test_control_a_discovery_task_that_never_got_a_session_during_shutdown(self):
        """对照：一页都没抓过（没有真实的失败可保留）就关停了 ⇒ 如实报正在关停。"""
        async def before(w, slot):
            w._shutdown_event.set()

        for method, subject in DiscoveryDetailTests.KINDS:
            task = {"id": 9, "asin": subject, "batch_id": 3, "lease_epoch": 0,
                    "task_meta": json.dumps({"search": {"max_pages": 2}})}
            w, slot, outs, submitted = self._run([], [task], before=before, method=method)
            self.assertEqual(submitted[0]["error_type"], error_types.SESSION_NOT_READY, method)
            self.assertEqual(submitted[0]["error_detail"], "worker 正在关停", method)

    # ── 质询页：真的 slot 上也是 rotate_on_empty + 本地重试 ──
    def test_checkpoint_pages_rotate_on_empty_and_retry_locally(self):
        """真的 SessionSlot：第一次撞上 checkpoint ⇒ rotate_on_empty 换出一个新
        session（宽限期 3 秒），之后两次在新 session 上重试（宽限期内不再换）。
        一共抓 MAX_RETRIES 次、只建了两个 session、最后交一份带标签的失败。

        #27 下是：抓一次 ⇒ rotate("被封锁") ⇒ 立即提交失败。"""
        ckpt = Resp(200, load("blockpage/checkpoint_continue.html.gz"), url=CHECKPOINT_URL)
        plans = [{"pages": [ckpt]}, {"pages": [ckpt]}, {"pages": [ckpt]}]
        w, slot, outs, submitted = self._run(plans, [_task(1)])
        self.assertEqual(sum(b.fetches for b in BuiltSession.built), config.MAX_RETRIES)
        self.assertEqual(len(BuiltSession.built), 2)
        self.assertEqual(outs[0][:2], (False, False))
        self.assertEqual(len(submitted), 1)
        self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED)
        self.assertTrue(submitted[0]["error_detail"].startswith("HTTP 200 checkpoint len="))
        self.assertEqual(w._stats["blocked"], 0)

    # ── 切邮编：旧规则下的各种回应，session 一律留着 ──
    def test_a_zip_post_that_was_refused_outright_keeps_the_session(self):
        """切邮编的接口回了 503（或 WAF 202）：这个任务照旧直接失败，session 不换。

        同一个 session 接着把「当前邮编」的任务采成功；等接口恢复，
        「别的邮编」的任务也在它上面切过去。"""
        waf = load("blockpage/waf_challenge_202.html")
        refusals = (
            ("POST HTTP 503 len=4", _zip_answer("busy", status=503)),
            (f"POST HTTP 202 waf len={len(waf.encode())}",
             _zip_answer(waf, status=202, headers={"x-amzn-waf-action": "challenge"})),
        )
        for why, refusal in refusals:
            BuiltSession.built = []
            plans = [{"posts": [refusal, _zip_answer('{"isValidAddress": 1}')],
                      "pages": [_good]}]
            w, slot, outs, submitted = self._run(
                plans, [_task(1, "90210"), _task(2, "10001"), _task(3, "90210")])
            self.assertEqual(len(BuiltSession.built), 1, why)        # 没有轮换
            only = BuiltSession.built[0]
            self.assertIs(slot.session, only, why)
            self.assertFalse(only._session.closed, why)

            self.assertEqual(submitted[0]["error_type"], error_types.ZIP_SWITCH_FAILED, why)
            self.assertEqual(submitted[0]["error_detail"],
                             f"current=10001 target=90210 | {why}")
            # 同邮编的任务不需要切换，在这个 session 上照常成功；接口恢复后切过去也成功
            self.assertEqual([o[:2] for o in outs[1:]], [(True, False), (True, False)], why)
            self.assertEqual([p.get("error_type") for p in submitted[1:]], [None, None], why)
            self.assertEqual(only.fetches, 2, why)
            self.assertEqual(only._session.posts, 2, why)
            self.assertEqual(only.zip_code, "90210", why)

    def test_an_empty_zip_answer_switches_and_the_task_succeeds(self):
        """切邮编的 POST 回 200 + 空正文：旧规则当「已发送」，切换成功，任务照常采。

        #27 把它判成失败、还强制换掉 session（「cookie 失效了」），已回退。
        on_fetch 模式下邮编有没有真的生效，由商品页的配送挂件判定。"""
        plans = [{"posts": [_zip_answer("")], "pages": [_good]}]
        w, slot, outs, submitted = self._run(plans, [_task(1, "90210"), _task(2, "90210")])
        self.assertEqual(len(BuiltSession.built), 1)
        only = BuiltSession.built[0]
        self.assertIs(slot.session, only)
        self.assertEqual([o[:2] for o in outs], [(True, False), (True, False)])
        self.assertEqual([p.get("error_type") for p in submitted], [None, None])
        self.assertEqual(only.zip_code, "90210")
        self.assertEqual(only._session.posts, 1)          # 第二个任务不需要再切

    def test_the_same_holds_with_standalone_zip_verification(self):
        """ZIP_VERIFY_MODE=standalone（README 里的回滚设置）：切邮编多一次验证 GET，
        结论一样 —— 空正文的 POST 当已发送，验证页显示新邮编，切换成功。"""
        plans = [{"posts": [_zip_answer("")], "pages": [_good]}]
        with mock.patch.object(config, "ZIP_VERIFY_MODE", "standalone"):
            w, slot, outs, submitted = self._run(plans, [_task(1, "90210"), _task(2, "90210")])
        only, = BuiltSession.built
        self.assertEqual([o[:2] for o in outs], [(True, False), (True, False)])
        self.assertEqual(only._session.gets, 1)
        self.assertEqual(only.zip_code, "90210")

    def test_a_failed_rollback_keeps_the_session(self):
        """standalone：切换的 POST 被接受、验证页一直显示 10001、往回改的 POST 又被
        503 回绝。旧流程：任务放弃，session **留着**，后面 10001 的任务在它上面采。

        （#27 在这里强制换 session：内存里是 10001，Amazon 那边可能停在 90210。
        那是一个真实的顾虑，但换 session 的代价在线上已经看到了；重做版不改流程，
        这条旧行为在此钉住，要改须单独评估。）"""
        ok_json = _zip_answer('{"isValidAddress": 1}')
        plans = [
            {"posts": [ok_json, _zip_answer("busy", status=503)], "home_zip": "10001",
             "pages": [_good]},
            {"posts": [ok_json], "pages": [_good]},
        ]
        with mock.patch.object(config, "ZIP_VERIFY_MODE", "standalone"):
            w, slot, outs, submitted = self._run(
                plans, [_task(1, "90210"), _task(2, "10001"), _task(3, "10001")])
        self.assertEqual(len(BuiltSession.built), 1)
        first = BuiltSession.built[0]
        self.assertIs(slot.session, first)
        self.assertEqual(submitted[0]["error_type"], error_types.ZIP_SWITCH_FAILED)
        self.assertEqual(submitted[0]["error_detail"],
                         "current=10001 target=90210 | 验证页显示的不是 90210")
        self.assertEqual([o[:2] for o in outs[1:]], [(True, False), (True, False)])
        self.assertEqual(first.fetches, 2)
        self.assertEqual(first.zip_code, "10001")

    def test_repeated_zip_failures_right_after_a_rotation_never_rotate(self):
        """不挪防抖时钟、连续几个切邮编失败的任务：一个新 session 都不建。"""
        plans = [{"posts": [_zip_answer("busy", status=503)], "pages": [_good]}]
        w, slot, outs, submitted = self._run(
            plans, [_task(1, "90210"), _task(2, "90210"), _task(3, "10001")],
            reset_debounce=False)
        self.assertEqual(len(BuiltSession.built), 1)
        self.assertEqual([p.get("error_type") for p in submitted],
                         [error_types.ZIP_SWITCH_FAILED, error_types.ZIP_SWITCH_FAILED, None])

    def test_the_debounce_applies_to_every_rotation(self):
        """5 秒防抖对所有轮换一律生效（#27 曾给「邮编切换失败」开过 force 绕过它）。"""
        BuiltSession.plans = [{}, {}, {}]

        async def go():
            w = _real_worker()
            slot = eng.SessionSlot(w)
            await slot.ensure_ready()
            await slot.rotate(reason="被封锁")
            after_first = slot.session
            await slot.rotate(reason="被封锁")              # 5 秒内：不换
            kept = slot.session is after_first
            await slot.rotate(reason="邮编切换失败")        # 5 秒内：同样不换
            still = slot.session is after_first
            with self.assertRaises(TypeError):
                await slot.rotate(reason="邮编切换失败", force=True)
            return kept, still
        kept, still = run(go())
        self.assertTrue(kept)
        self.assertTrue(still)
        self.assertEqual(len(BuiltSession.built), 2)

    def test_control_a_rollback_that_worked_keeps_the_session(self):
        """对照：同样的经过，往回改成功了 —— session 留着（与回滚失败时一样）。"""
        ok_json = _zip_answer('{"isValidAddress": 1}')
        plans = [{"posts": [ok_json, ok_json], "home_zip": "10001", "pages": [_good]}]
        with mock.patch.object(config, "ZIP_VERIFY_MODE", "standalone"):
            w, slot, outs, submitted = self._run(
                plans, [_task(1, "90210"), _task(2, "10001"), _task(3, "10001")])
        self.assertEqual(len(BuiltSession.built), 1)
        only = BuiltSession.built[0]
        self.assertIs(slot.session, only)
        self.assertEqual(only._session.posts, 2)                 # 切换 + 回滚
        self.assertEqual(submitted[0]["error_detail"],
                         "current=10001 target=90210 | 验证页显示的不是 90210")
        self.assertEqual([o[:2] for o in outs[1:]], [(True, False), (True, False)])
        self.assertEqual(only.fetches, 2)

    def test_control_a_rejected_zip_keeps_the_session(self):
        """Amazon 明确说这个邮编无效。三个任务都失败，但都在同一个 session 上，
        没有任何轮换。"""
        plans = [{"posts": [_zip_answer('{"isValidAddress": 0}')]}]
        w, slot, outs, submitted = self._run(plans, [_task(1, "00000"), _task(2, "00000"),
                                                     _task(3, "00000")])
        self.assertEqual(len(BuiltSession.built), 1)
        self.assertIs(slot.session, BuiltSession.built[0])
        self.assertEqual(BuiltSession.built[0]._session.posts, 3)
        self.assertEqual({p["error_type"] for p in submitted}, {error_types.ZIP_SWITCH_FAILED})
        self.assertEqual(submitted[0]["error_detail"],
                         "current=10001 target=00000 | POST 200 isValidAddress!=1")


# ══════════════════════════════════════════════════════════════════════
# G. 发现类任务（卖家店铺 / 关键词搜索）：同一套明细，旧流程
# ══════════════════════════════════════════════════════════════════════
LISTING_URL = "https://www.amazon.com/s?k=usb+cable&page=1"

if _HAVE_CURL:
    class ListingSession(ScriptedSession):
        async def fetch_seller_listing_page(self, seller_id, page=1, max_recv_speed=0):
            return await self.fetch_product_page(seller_id)

        async def fetch_search_page(self, keyword, page=1, search_params=None,
                                    max_recv_speed=0):
            return await self.fetch_product_page(keyword)


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class DiscoveryDetailTests(unittest.TestCase):
    KINDS = (("_process_seller_task", "A1B2C3D4E5F6G7"),
             ("_process_search_task", "usb cable"))

    def _drive(self, method, subject, responses, slot_kw=None):
        async def go():
            w = _real_worker()
            # 成功路径直接 POST 到 server：换成记录调用的假实现，不发任何请求。
            w.discovery_submits = []

            async def fake_submit(**kw):
                w.discovery_submits.append(kw)
                return True

            w._submit_seller_result = fake_submit
            w._submit_search_result = fake_submit
            sess = ListingSession(responses, zip_code="10001")
            slot = FakeSlot(sess, **(slot_kw or {}))
            task = {"id": 9, "asin": subject, "batch_id": 3, "lease_epoch": 0,
                    "task_meta": json.dumps({"search": {"max_pages": 2}})}
            with mock.patch.object(eng.asyncio, "sleep", _no_sleep):
                await getattr(w, method)(task, slot)
            return w, sess, slot, _drain(w)
        return run(go())

    def test_blocked_listing_page_has_status_and_length_but_no_path_noise(self):
        """列表页自己的路径就是 /s：没被带去别处，不写 path。"""
        reasons = {"_process_seller_task": "卖家列表被封",
                   "_process_search_task": "搜索页被封"}
        for method, subject in self.KINDS:
            w, sess, slot, submitted = self._drive(
                method, subject, [Resp(503, "x" * 2671, url=LISTING_URL)])
            self.assertEqual(sess.fetch_calls, config.MAX_RETRIES, method)
            self.assertEqual(slot.rotations, [("rotate", reasons[method])] * config.MAX_RETRIES,
                             method)
            self.assertEqual(len(submitted), 1, method)
            self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED, method)
            self.assertEqual(submitted[0]["error_detail"], "page=1 HTTP 503 len=2671", method)

    def test_a_listing_request_sent_to_the_checkpoint_is_a_zero_item_success(self):
        """**已知的既有局限，刻意保留。**

        列表页请求落在 checkpoint 上：is_blocked 不认它（旧规则），列表解析器
        在这张页面上找不到任何商品、也不认为它是拦截页（page_info=no_results），
        于是这一页算「扫描成功、0 个商品」，任务以 0 条结果成功提交 ——
        和 #27 之前完全一样。

        #27 让 is_blocked 认 checkpoint，这里随之变成「被封、重试、失败」。
        那确实更对，但它连带改了商品页的流程，整体回退了；重做版的原则是
        「只加标签、不改流程」，所以这条旧行为在此照原样钉住。要修它，得作为
        一个单独的、只动发现类任务的改动去做，并单独观察采集速度。"""
        html = load("blockpage/checkpoint_continue.html.gz")
        for method, subject in self.KINDS:
            w, sess, slot, submitted = self._drive(
                method, subject, [Resp(200, html, url=CHECKPOINT_URL)])
            self.assertEqual(sess.fetch_calls, 1, method)
            self.assertEqual(submitted, [], method)               # 没有失败结果
            self.assertEqual(len(w.discovery_submits), 1, method)
            sub = w.discovery_submits[0]
            self.assertEqual(sub["items"], [], method)
            self.assertEqual(sub["meta"]["pages_scanned"], 1, method)
            self.assertEqual(slot.rotations, [], method)
            self.assertEqual(w._stats["blocked"], 0, method)
            self.assertEqual(w._stats["success"], 1, method)

    def test_a_listing_request_sent_to_another_page_is_not_mistaken_for_the_listing(self):
        """`/s` 是 `/ap/signin` 的子串：按「包含」比的话，被带去登录页反而不写 path。"""
        for method, subject in self.KINDS:
            _, _, _, submitted = self._drive(
                method, subject,
                [Resp(503, "x" * 100, url="https://www.amazon.com/ap/signin?openid.return_to=x")])
            self.assertEqual(submitted[0]["error_detail"],
                             "page=1 HTTP 503 len=100 path=/ap/signin", method)

    def test_session_not_ready_carries_the_reason(self):
        reason = "首页 HTTP 503 len=4"
        n = config.MAX_RETRIES
        for method, subject in self.KINDS:
            _, sess, slot, submitted = self._drive(
                method, subject, [], slot_kw=dict(ready=[False] * n, init_error=reason))
            self.assertEqual(sess.fetch_calls, 0, method)
            self.assertEqual(slot.ensure_ready_calls, n, method)
            self.assertEqual(submitted[0]["error_type"], error_types.SESSION_NOT_READY, method)
            self.assertEqual(submitted[0]["error_detail"], reason, method)

    def test_session_not_ready_does_not_inherit_an_earlier_blocked_detail(self):
        """先被封一次、之后 session 一直建不起来：类型是 session_not_ready，
        明细也得是它的，不能挂着上一次被封留下的那句。"""
        reason = "邮编设置失败: POST HTTP 503 len=4"
        n = config.MAX_RETRIES
        for method, subject in self.KINDS:
            _, sess, slot, submitted = self._drive(
                method, subject, [Resp(503, "x" * 100, url=LISTING_URL)],
                slot_kw=dict(ready=[True] + [False] * n, init_error=reason))
            self.assertEqual(sess.fetch_calls, 1, method)
            self.assertEqual(submitted[0]["error_type"], error_types.SESSION_NOT_READY, method)
            self.assertEqual(submitted[0]["error_detail"], reason, method)


# ══════════════════════════════════════════════════════════════════════
# H. _response_diag / _clip_detail
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class ResponseDiagTests(unittest.TestCase):
    def setUp(self):
        self.sess = ScriptedSession([])

    def test_always_starts_with_the_status(self):
        for status in (200, 202, 403, 503):
            self.assertTrue(
                _response_diag(self.sess, Resp(status, "x")).startswith(f"HTTP {status}"))

    def test_path_is_omitted_for_the_requested_product_and_for_the_home_page(self):
        self.assertEqual(_response_diag(self.sess, Resp(200, "abc"), 3, expect_in_path=ASIN),
                         "HTTP 200 len=3")
        self.assertEqual(
            _response_diag(self.sess, Resp(200, "abc", url="https://www.amazon.com/"), 3),
            "HTTP 200 len=3")
        # 大小写不同也算同一个商品
        r = Resp(200, "abc", url=f"https://www.amazon.com/Some-Slug/dp/{ASIN.lower()}/ref=x")
        self.assertEqual(_response_diag(self.sess, r, 3, expect_in_path=ASIN), "HTTP 200 len=3")

    def test_path_is_kept_when_the_request_was_sent_elsewhere(self):
        r = Resp(200, "abc", url="https://www.amazon.com/dp/B000000002?th=1")
        self.assertEqual(_response_diag(self.sess, r, 3, expect_in_path=ASIN),
                         "HTTP 200 len=3 path=/dp/B000000002")

    def test_length_falls_back_to_the_body_when_not_given(self):
        self.assertEqual(_response_diag(self.sess, Resp(503, "12345", url="")), "HTTP 503 len=5")

    def test_stubs_missing_every_optional_attribute_do_not_raise(self):
        """失败明细的生成不能自己抛异常 —— 否则一次被封会被记成 NETWORK。"""
        class BareResp:
            status_code = 200

        class BareSession:      # 没有 block_reason（老的测试桩）
            pass

        self.assertEqual(_response_diag(BareSession(), BareResp()), "HTTP 200")
        self.assertEqual(_response_diag(None, BareResp(), 10), "HTTP 200 len=10")
        self.assertEqual(_response_diag(self.sess, object()), "HTTP ?")

    def test_the_pure_functions_raising_do_not_escape(self):
        r = Resp(200, load("blockpage/checkpoint_continue.html.gz"), url=CHECKPOINT_URL)

        def boom(*_a, **_k):
            raise RuntimeError("boom")

        with mock.patch.object(blockpage, "describe_response", boom):
            self.assertEqual(_response_diag(self.sess, r, 5), "HTTP 200")
        with mock.patch.object(blockpage, "detect_challenge", boom):
            self.assertEqual(_response_diag(self.sess, r, 5, expect_in_path=ASIN),
                             "HTTP 200 len=5 path=/checkpoint/continue")

        class RaisingReason(ScriptedSession):
            def block_reason(self, response):
                raise RuntimeError("boom")

        self.assertEqual(_response_diag(RaisingReason([]), Resp(503, "x"), 1, expect_in_path=ASIN),
                         "HTTP 503 len=1")

    def test_clip(self):
        self.assertEqual(_clip_detail("short"), "short")
        self.assertEqual(_clip_detail(None), "")
        long = "x" * 1000
        clipped = _clip_detail(long)
        self.assertEqual(len(clipped), eng._DETAIL_MAX)
        self.assertTrue(clipped.endswith("…"))


# ══════════════════════════════════════════════════════════════════════
# I. 标签函数出错 ≠ 流程改变（「标题为空」分支）
#
# 与 tests/test_session_block_detection.py 的 E 组是同一条性质：让 blockpage 的
# 两个纯函数一调就抛，同一份脚本跑两遍，流程快照（抓页次数、record_result、
# 轮换、sleep、提交、计数器）必须完全相同。
# ══════════════════════════════════════════════════════════════════════
def _broken_label_helpers():
    def boom(*_a, **_k):
        raise RuntimeError("label helper exploded")
    return (mock.patch.object(blockpage, "detect_challenge", boom),
            mock.patch.object(blockpage, "describe_response", boom))


class LabelHelpersCannotSteerTests(_Base):
    def _pages(self):
        return {
            "checkpoint": lambda: Resp(200, self.ckpt_html, url=CHECKPOINT_URL),
            "checkpoint, same url": lambda: Resp(200, self.ckpt_html, url=DP_URL),
            "waf 202": lambda: Resp(202, self.waf_html,
                                    headers={"x-amzn-waf-action": "challenge"}),
            "bare 202": lambda: Resp(202, blank_page()),
            "unknown 200": lambda: Resp(200, blank_page()),
            "503": lambda: Resp(503, "x" * 2000),
            "interstitial": lambda: Resp(200, self.interstitial),
            "good page": lambda: Resp(200, PRODUCT_HTML % {"zip": "10001"}),
            "checkpoint then good": None,
        }

    def _drive_case(self, name, factory):
        if factory is None:     # 先质询页、后正常页
            return drive([Resp(200, self.ckpt_html, url=CHECKPOINT_URL),
                          Resp(200, PRODUCT_HTML % {"zip": "10001"})])
        return drive([factory()])

    def test_the_flow_is_identical_when_the_label_helpers_raise(self):
        for name, factory in self._pages().items():
            normal = flow_of(*self._drive_case(name, factory))
            p1, p2 = _broken_label_helpers()
            with p1, p2:
                broken = flow_of(*self._drive_case(name, factory))
            self.assertEqual(normal, broken, name)

    def test_with_broken_helpers_the_label_degrades_but_is_never_network(self):
        """标签坏了，退回到「认不出来」的那一档：parse_error / 标题为空 (HTTP 200)。
        绝不能变成 NETWORK（那说明异常漏进了 _process_task 的 except）。"""
        p1, p2 = _broken_label_helpers()
        with p1, p2:
            _, _, _, _, submitted = drive([Resp(200, self.ckpt_html, url=CHECKPOINT_URL)])
        self.assertEqual(submitted[0]["error_type"], error_types.PARSE_ERROR)
        self.assertEqual(submitted[0]["error_detail"], "标题为空 (HTTP 200)")

    def test_a_session_whose_block_reason_raises_keeps_the_flow(self):
        class RaisingReason(ScriptedSession):
            def block_reason(self, response):
                raise RuntimeError("boom")

        page = lambda: Resp(200, self.ckpt_html, url=CHECKPOINT_URL)  # noqa: E731
        normal = drive([page()])
        broken = drive([page()], session_cls=RaisingReason)
        self.assertEqual(flow_of(*broken), flow_of(*normal))
        self.assertEqual(broken[4][0]["error_type"], error_types.BLOCKED)

    # 以前（已修）：「标题为空」分支里 ``if session.challenge_kind(resp):`` 没有保护，
    # 它一抛（或 session 对象没有这个方法），异常就落进 _process_task 的
    # ``except Exception``：记成 NETWORK、sleep 2、不再 rotate_on_empty，attempt 还被
    # 加两次 ⇒ 只抓 2 次。现在走模块里的 _challenge_of：绝不抛，缺方法当「认不出」。
    def test_a_session_whose_challenge_kind_raises_keeps_the_flow(self):
        class RaisingKind(ScriptedSession):
            def challenge_kind(self, response):
                raise RuntimeError("boom")

        page = lambda: Resp(200, self.ckpt_html, url=CHECKPOINT_URL)  # noqa: E731
        normal = drive([page()])
        broken = drive([page()], session_cls=RaisingKind)
        self.assertEqual(flow_of(*broken), flow_of(*normal))
        self.assertOldEmptyTitleFlow(*broken, nbytes=len(self.ckpt_html.encode("utf-8")))
        # 标签退回「认不出」那一档（block_reason 也靠 challenge_kind，同样认不出），
        # 但绝不是 NETWORK
        self.assertEqual(broken[4][0]["error_type"], error_types.PARSE_ERROR)
        self.assertTrue(broken[4][0]["error_detail"].startswith("标题为空 (HTTP 200"),
                        broken[4][0]["error_detail"])

    def test_a_session_without_challenge_kind_keeps_the_flow(self):
        class NoKind(ScriptedSession):
            @property
            def challenge_kind(self):                    # 读这个属性就 AttributeError
                raise AttributeError("challenge_kind")

        class NoneKind(ScriptedSession):
            challenge_kind = None                        # 有这个名字，但不是方法

        page = lambda: Resp(200, self.ckpt_html, url=CHECKPOINT_URL)  # noqa: E731
        normal = drive([page()])
        for cls in (NoKind, NoneKind):
            with self.subTest(session=cls.__name__):
                broken = drive([page()], session_cls=cls)
                self.assertEqual(flow_of(*broken), flow_of(*normal))
                self.assertNotEqual(broken[4][0]["error_type"], error_types.NETWORK)

    def test_challenge_of_never_raises(self):
        resp = Resp(200, self.ckpt_html, url=CHECKPOINT_URL)

        class Raises:
            def challenge_kind(self, r):
                raise ValueError("boom")

        class Base:
            def challenge_kind(self, r):
                raise BaseException("not an Exception")  # 只吞 Exception，这个照旧往外走

        self.assertEqual(eng._challenge_of(ScriptedSession([]), resp), "checkpoint")
        self.assertIsNone(eng._challenge_of(ScriptedSession([]), Resp(200, blank_page())))
        self.assertIsNone(eng._challenge_of(Raises(), resp))
        self.assertIsNone(eng._challenge_of(object(), resp))          # 没有这个方法
        self.assertIsNone(eng._challenge_of(None, resp))
        self.assertIsNone(eng._challenge_of(types.SimpleNamespace(challenge_kind=None), resp))
        self.assertIsNone(eng._challenge_of(types.SimpleNamespace(challenge_kind=5), resp))
        with self.assertRaises(BaseException):
            eng._challenge_of(Base(), resp)


if __name__ == "__main__":
    unittest.main()
