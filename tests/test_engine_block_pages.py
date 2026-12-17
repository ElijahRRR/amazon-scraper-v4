"""engine._process_task：拿到质询页 / 建不起 session / 切不了邮编时，如实上报。

背景见 worker/blockpage.py 头注。2026-12 那几波失败在明细里长这样：

    parse_error   标题为空            ← 实际是 checkpoint「Continue shopping」页
    network       （空）              ← 实际是 session 初始化失败（首页被质询）
    blocked       HTTP 200            ← 看不出是哪一种拦截

本文件守的是改完之后的样子：

    blocked            HTTP 200 checkpoint len=295324 path=/checkpoint/continue
    session_not_ready  首页 HTTP 202 waf len=2007
    blocked            HTTP 200 captcha len=3781

用**真的** AmazonSession 做判定（只把发请求那一下换成回放），所以这里同时是
session ↔ engine 的集成测试；需要 curl_cffi，装不上就跳过。

每个关键断言都配一个**对照组**：把新规则关掉（或把页面上被读的那个节点抹掉），
同一个输入必须回到改动前的结果。对照组不成立，说明断言是空的。
"""
import asyncio
import gzip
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
    def __init__(self, session, ready=None, zip_ok=True, init_error=""):
        self.session = session
        self.rotations = []
        self.forced = []                # 与 rotations 一一对应：这次轮换是否带 force
        self._ready = list(ready) if ready is not None else None
        self._zip_ok = zip_ok
        self.last_init_error = init_error
        self.ensure_ready_calls = 0

    async def ensure_ready(self):
        self.ensure_ready_calls += 1
        if self._ready is None:
            return True
        return self._ready.pop(0) if self._ready else True

    async def ensure_zip(self, target_zip):
        return self._zip_ok

    async def repost_zip(self, target_zip):
        return False

    async def rotate(self, reason="轮换", force=False):
        self.rotations.append(reason)
        self.forced.append(force)

    async def rotate_on_empty(self, asin, reason=""):
        self.rotations.append(reason)
        self.forced.append(False)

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


def drive(responses, *, asin=ASIN, task_zip="10001", slot_kw=None, worker_hook=None):
    """跑一次 _process_task，返回 (worker, session, slot, out, 提交队列里的 payload)。"""
    async def go():
        w = Worker("http://server.invalid", worker_id="w-test", zip_code="10001",
                   enable_screenshot=False)
        w._result_queue = asyncio.Queue()
        w._rate_limiter = None
        # 环境里设了 DUMP_DEGRADED_HTML=1 也不往仓库的 worker/degraded_dump 里写；
        # 要测落盘的用例自己用 worker_hook 打开、指到临时目录。
        w._dump_degraded = False
        if worker_hook:
            worker_hook(w)
        sess = ScriptedSession(responses, zip_code="10001")
        slot = FakeSlot(sess, **(slot_kw or {}))
        task = {"id": 7, "asin": asin, "zip_code": task_zip, "batch_id": 3,
                "batch_name": "wave", "lease_epoch": 2, "needs_screenshot": False}
        with mock.patch.object(eng.asyncio, "sleep", _no_sleep):
            out = await w._process_task(task, slot)
        submitted = []
        while not w._result_queue.empty():
            submitted.append(w._result_queue.get_nowait())
        return w, sess, slot, out, submitted
    return run(go())


def blank_page(n=400):
    """一张「不认识」的页面：够长（不触发响应体过短），没有标题，也没有任何已知拦截特征。"""
    return "<html><head></head><body>" + "<p>nothing here</p>" * n + "</body></html>"


# ══════════════════════════════════════════════════════════════════════
# A. checkpoint 页
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class CheckpointPageTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.html = load("blockpage/checkpoint_continue.html.gz")
        cls.nbytes = len(cls.html.encode("utf-8"))

    def resp(self):
        return Resp(200, self.html, url=CHECKPOINT_URL)

    def test_reported_as_blocked_after_a_single_fetch(self):
        w, sess, slot, out, submitted = drive([self.resp()])
        self.assertEqual(sess.fetch_calls, 1)                 # fail fast：不在本地反复撞
        self.assertEqual(out, (False, True, self.nbytes))
        self.assertEqual(len(submitted), 1)
        p = submitted[0]
        self.assertIs(p["success"], False)
        self.assertEqual(p["error_type"], error_types.BLOCKED)
        self.assertEqual(
            p["error_detail"],
            f"HTTP 200 checkpoint len={self.nbytes} path=/checkpoint/continue")
        self.assertEqual((p["task_id"], p["batch_id"], p["lease_epoch"]), (7, 3, 2))
        self.assertEqual(slot.rotations, ["被封锁"])
        self.assertEqual(w._stats["blocked"], 1)
        self.assertEqual(w._stats["failed"], 1)
        self.assertEqual(sess.solve_calls, 0)                 # 不是验证码，不走 OCR

    def test_token_never_reaches_the_failure_detail(self):
        _, _, _, _, submitted = drive([self.resp()])
        self.assertNotIn("SECRET-TOKEN-VALUE", submitted[0]["error_detail"])
        self.assertNotIn("token", submitted[0]["error_detail"])

    def test_detected_even_when_the_final_url_is_still_the_product_url(self):
        _, sess, _, _, submitted = drive([Resp(200, self.html, url=DP_URL)])
        self.assertEqual(sess.fetch_calls, 1)
        self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED)
        # 最终路径就是本次请求的商品页 ⇒ 不重复写 path
        self.assertEqual(submitted[0]["error_detail"],
                         f"HTTP 200 checkpoint len={self.nbytes}")

    def test_control_without_the_rule_it_is_the_old_empty_title_failure(self):
        """对照：关掉新规则，同一个响应回到改动前的样子 ——
        parse_error / 标题为空，本地重试到上限。

        同时守住另一半改动：即使是**认不出来**的页面，明细里现在也有
        状态码、正文长度和被重定向到的路径，不再只有四个字。"""
        with mock.patch.object(blockpage, "detect_challenge", return_value=None):
            w, sess, slot, out, submitted = drive([self.resp()])
        self.assertEqual(sess.fetch_calls, config.MAX_RETRIES)
        self.assertEqual(out[:2], (False, False))
        self.assertEqual(len(submitted), 1)
        self.assertEqual(submitted[0]["error_type"], error_types.PARSE_ERROR)
        self.assertEqual(
            submitted[0]["error_detail"],
            f"标题为空 (HTTP 200 len={self.nbytes} path=/checkpoint/continue)")
        self.assertEqual(w._stats["blocked"], 0)


# ══════════════════════════════════════════════════════════════════════
# B. WAF 质询 / 小号拦截页
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class OtherBlockPageTests(unittest.TestCase):
    def test_waf_202_is_blocked(self):
        html = load("blockpage/waf_challenge_202.html")
        r = Resp(202, html, headers={"x-amzn-waf-action": "challenge"})
        w, sess, slot, out, submitted = drive([r])
        self.assertEqual(sess.fetch_calls, 1)
        self.assertEqual(out[:2], (False, True))
        self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED)
        self.assertEqual(submitted[0]["error_detail"],
                         f"HTTP 202 waf len={len(html.encode())}")

    def test_control_waf_202_used_to_be_parsed_as_a_page(self):
        html = load("blockpage/waf_challenge_202.html")
        r = Resp(202, html, headers={"x-amzn-waf-action": "challenge"})
        with mock.patch.object(blockpage, "detect_challenge", return_value=None):
            _, sess, _, _, submitted = drive([r])
        self.assertEqual(sess.fetch_calls, config.MAX_RETRIES)
        self.assertEqual(submitted[0]["error_type"], error_types.PARSE_ERROR)
        self.assertTrue(submitted[0]["error_detail"].startswith("标题为空 (HTTP 202 len="))

    def test_small_interstitial_keeps_its_path_and_gains_a_label(self):
        """既有行为：先试一次验证码识别，不成则按被封上报。新增的只是明细里的标签。"""
        html = load("blockpage/continue_interstitial.html")
        w, sess, slot, out, submitted = drive([Resp(200, html)])
        self.assertEqual(sess.fetch_calls, 1)
        self.assertEqual(sess.solve_calls, 1)
        self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED)
        self.assertEqual(submitted[0]["error_detail"],
                         f"HTTP 200 captcha len={len(html.encode())}")

    def test_plain_503_detail_still_starts_with_the_status(self):
        _, _, _, _, submitted = drive([Resp(503, "x" * 2000)])
        self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED)
        self.assertEqual(submitted[0]["error_detail"], "HTTP 503 len=2000")

    def test_a_real_503_page_is_not_called_an_api_block(self):
        """Amazon 的 503 页正文里带着 api-services-support 那行注释。
        它是一个普通的 503，明细里不该多出 `api_block`。"""
        body = ("<html><body><!-- To discuss automated access to Amazon data please contact "
                "api-services-support@amazon.com. -->" + "<p>x</p>" * 300 + "</body></html>")
        _, _, _, _, submitted = drive([Resp(503, body)])
        self.assertEqual(submitted[0]["error_detail"], f"HTTP 503 len={len(body.encode())}")


# ══════════════════════════════════════════════════════════════════════
# C. 认不出来的页面：明细里要有可排查的信息
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class UnknownPageDiagnosticsTests(unittest.TestCase):
    def test_empty_title_detail_carries_status_and_length(self):
        html = blank_page()
        w, sess, slot, out, submitted = drive([Resp(200, html)])
        self.assertEqual(sess.fetch_calls, config.MAX_RETRIES)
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
                w = Worker("http://server.invalid", worker_id="w-test", zip_code="10001",
                           enable_screenshot=False)
                w._result_queue = asyncio.Queue()
                w._rate_limiter = None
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
                w = Worker("http://server.invalid", worker_id="w-test", zip_code="10001",
                           enable_screenshot=False)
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
                w = Worker("http://server.invalid", worker_id="w-test", zip_code="10001",
                           enable_screenshot=False)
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
                w = Worker("http://server.invalid", worker_id="w-test", zip_code="10001",
                           enable_screenshot=False)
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
                w = Worker("http://server.invalid", worker_id="w-test", zip_code="10001",
                           enable_screenshot=False)
                w._result_queue = asyncio.Queue()
                w._rate_limiter = None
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
            with mock.patch.object(config, "DELIVERY_RETRY_MAX", 0):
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
                w = Worker("http://server.invalid", worker_id="w-test", zip_code="10001",
                           enable_screenshot=False)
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
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class SessionNotReadyTests(unittest.TestCase):
    def test_reported_as_session_not_ready_with_the_reason(self):
        """旧行为：三次都没建起来 ⇒ `network` + 空明细。"""
        reason = "首页 HTTP 202 waf len=2007"
        n = config.MAX_RETRIES
        w, sess, slot, out, submitted = drive(
            [], slot_kw=dict(ready=[False] * n, init_error=reason))
        self.assertEqual(sess.fetch_calls, 0)
        self.assertEqual(slot.ensure_ready_calls, n)
        self.assertEqual(len(submitted), 1)
        self.assertIs(submitted[0]["success"], False)
        self.assertEqual(submitted[0]["error_type"], error_types.SESSION_NOT_READY)
        self.assertEqual(submitted[0]["error_detail"], reason)

    def test_without_a_recorded_reason_the_detail_is_still_not_empty(self):
        n = config.MAX_RETRIES
        _, _, _, _, submitted = drive([], slot_kw=dict(ready=[False] * n, init_error=""))
        self.assertEqual(submitted[0]["error_type"], error_types.SESSION_NOT_READY)
        self.assertEqual(submitted[0]["error_detail"], "session 初始化失败")

    def test_a_slot_without_the_attribute_does_not_break_the_task(self):
        """老的测试桩 / 外部实现没有 last_init_error：照常上报，不抛。"""
        n = config.MAX_RETRIES

        async def go():
            w = Worker("http://server.invalid", worker_id="w-test", zip_code="10001",
                       enable_screenshot=False)
            w._result_queue = asyncio.Queue()
            w._rate_limiter = None
            slot = FakeSlot(ScriptedSession([]), ready=[False] * n)
            del slot.last_init_error
            task = {"id": 1, "asin": ASIN, "zip_code": "10001", "lease_epoch": 0}
            with mock.patch.object(eng.asyncio, "sleep", _no_sleep):
                await w._process_task(task, slot)
            return w._result_queue.get_nowait()

        p = run(go())
        self.assertEqual(p["error_type"], error_types.SESSION_NOT_READY)

    def test_a_later_not_ready_attempt_replaces_an_earlier_page_failure(self):
        """第 1 次拿到一张解析不了的页面，之后 session 一直建不起来（worker 没在
        关停）：最后一次失败是 session 未就绪，标签跟着最后一次走。"""
        n = config.MAX_RETRIES
        reason = "邮编设置失败: POST HTTP 200 len=0 非JSON"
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
        self.assertTrue(submitted[0]["error_detail"])
        self.assertNotIn("waf", submitted[0]["error_detail"])


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class ZipSwitchFailedTests(unittest.TestCase):
    def _drive(self, zip_error, suspect=None):
        async def go():
            w = Worker("http://server.invalid", worker_id="w-test", zip_code="10001",
                       enable_screenshot=False)
            w._result_queue = asyncio.Queue()
            w._rate_limiter = None
            sess = ScriptedSession([], zip_code="10001")
            sess.last_zip_error = zip_error
            if suspect is not None:
                sess.zip_session_suspect = suspect
            slot = FakeSlot(sess, zip_ok=False)
            self.slot = slot
            task = {"id": 1, "asin": ASIN, "zip_code": "90210", "lease_epoch": 0}
            with mock.patch.object(eng.asyncio, "sleep", _no_sleep):
                await w._process_task(task, slot)
            return sess, w._result_queue.get_nowait()
        return run(go())

    def test_a_suspect_session_is_rotated_out(self):
        """session 说自己不能用了（接口回了 200 却没给裁决 = cookie 失效）⇒ 换掉。
        任务本身照旧直接放弃（不抓页、不本地重试）。"""
        sess, p = self._drive("POST HTTP 200 len=0 非JSON", suspect=True)
        self.assertEqual(self.slot.rotations, ["邮编切换失败"])
        self.assertEqual(self.slot.forced, [True])       # 不受 5 秒防抖影响，见 RealSlotTests
        self.assertEqual(sess.fetch_calls, 0)
        self.assertEqual(p["error_type"], error_types.ZIP_SWITCH_FAILED)

    def test_a_healthy_session_is_kept(self):
        """Amazon 明确拒绝了这个邮编 / 网络异常：不是 session 的问题，不换。"""
        self._drive("POST 200 isValidAddress!=1", suspect=False)
        self.assertEqual(self.slot.rotations, [])
        self._drive("POST TimeoutError: read timeout", suspect=False)
        self.assertEqual(self.slot.rotations, [])

    def test_a_session_object_without_the_flag_is_kept(self):
        """老的测试桩 / 外部实现没有这个属性：行为和改动前一样（不换）。"""
        async def go():
            w = Worker("http://server.invalid", worker_id="w-test", zip_code="10001",
                       enable_screenshot=False)
            w._result_queue = asyncio.Queue()
            w._rate_limiter = None
            slot = FakeSlot(types.SimpleNamespace(zip_code="10001"), zip_ok=False)
            task = {"id": 1, "asin": ASIN, "zip_code": "90210", "lease_epoch": 0}
            with mock.patch.object(eng.asyncio, "sleep", _no_sleep):
                await w._process_task(task, slot)
            return slot, w._result_queue.get_nowait()
        slot, p = run(go())
        self.assertEqual(slot.rotations, [])
        self.assertEqual(p["error_detail"], "current=10001 target=90210")

    def test_reason_is_appended_after_the_stable_prefix(self):
        sess, p = self._drive("POST HTTP 200 len=0 非JSON")
        self.assertEqual(sess.fetch_calls, 0)
        self.assertEqual(p["error_type"], error_types.ZIP_SWITCH_FAILED)
        self.assertEqual(p["error_detail"],
                         "current=10001 target=90210 | POST HTTP 200 len=0 非JSON")

    def test_without_a_reason_the_detail_is_exactly_the_old_format(self):
        """前端按 `^current=(\\S*)\\s+target=(\\S+)$` 匹配旧格式。"""
        _, p = self._drive("")
        self.assertEqual(p["error_detail"], "current=10001 target=90210")


# ══════════════════════════════════════════════════════════════════════
# E. 图书版式缺货页：是「不可售」，不是「核心字段全部缺失」
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class BookOutOfStockTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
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
# 以及「坏掉的 session 会被换掉」。
# ══════════════════════════════════════════════════════════════════════
ZIP_URL = "https://www.amazon.com/gp/delivery/ajax/address-change.html"
PRODUCT_HTML = (
    "<html><head><title>Widget</title></head><body>"
    '<span id="glow-ingress-line2">New York %(zip)s</span>'
    '<span id="productTitle">Acme Widget, 2 Pack</span>'
    '<a id="bylineInfo">Brand: Acme</a>'
    '<div id="corePrice_feature_div"><span class="a-price">'
    '<span class="a-offscreen">$19.99</span></span></div>'
    '<div id="availability"><span>In Stock</span></div>'
    + "<p>filler</p>" * 300 + "</body></html>")


class _Json(Resp):
    def json(self):
        return json.loads(self.text)


def _zip_answer(text):
    return _Json(200, text, url=ZIP_URL)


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
    w = Worker("http://server.invalid", worker_id="w-test", zip_code="10001",
               enable_screenshot=False)
    w._result_queue = asyncio.Queue()
    w._rate_limiter = None
    w._dump_degraded = False            # 同 drive()：不受环境变量影响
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
        reason = "首页 HTTP 202 waf len=2007"
        w, slot, outs, submitted = self._run([{"init": reason}] * 50, [_task(1)])
        self.assertEqual(len(submitted), 1)
        self.assertEqual(submitted[0]["error_type"], error_types.SESSION_NOT_READY)
        self.assertEqual(submitted[0]["error_detail"], reason)
        self.assertEqual(slot.last_init_error, reason)
        self.assertGreaterEqual(len(BuiltSession.built), config.MAX_RETRIES)
        self.assertEqual(sum(b.fetches for b in BuiltSession.built), 0)

    def test_the_reason_is_the_latest_one(self):
        """同一次建 session 里换过几种失败：记最后那一种。"""
        plans = [{"init": "首页 HTTP 202 waf len=2007"}] * 2 + \
                [{"init": "邮编设置失败: POST HTTP 200 len=0 非JSON"}] * 50
        _, _, _, submitted = self._run(plans, [_task(1)])
        self.assertEqual(submitted[0]["error_detail"],
                         "邮编设置失败: POST HTTP 200 len=0 非JSON")

    def test_a_slot_that_recovers_forgets_the_reason(self):
        ok_page = Resp(200, PRODUCT_HTML % {"zip": "10001"})
        plans = [{"init": "首页 HTTP 202 waf len=2007"}] * 3 + [{"pages": [ok_page]}]
        w, slot, outs, submitted = self._run(plans, [_task(1)])
        self.assertEqual(outs[0][:2], (True, False))
        self.assertNotIn("error_type", submitted[0])
        self.assertEqual(slot.last_init_error, "")

    # ── worker 关停途中 ──
    def test_shutdown_is_named_instead_of_a_stale_reason(self):
        """很久以前某次建 session 失败留下的原因，不能在关停时被翻出来当成这次的。"""
        async def before(w, slot):
            w._last_session_init_error = "首页 HTTP 202 waf len=2007"   # 几小时前留下的
            w._shutdown_event.set()

        w, slot, outs, submitted = self._run([], [_task(1)], before=before)
        self.assertEqual(BuiltSession.built, [])                 # 关停中不再建 session
        self.assertEqual(submitted[0]["error_type"], error_types.SESSION_NOT_READY)
        self.assertEqual(submitted[0]["error_detail"], "worker 正在关停")

    def test_every_way_of_giving_up_on_shutdown_leaves_that_reason(self):
        """_create_session_with_retry 有三处因关停而返回 None：进循环前、
        等到并发闸门之后、两次尝试之间的等待被打断。三处都要留下原因 ——
        SessionSlot 紧接着读它，读到旧的就是张冠李戴。"""
        stale = "首页 HTTP 202 waf len=2007"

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

    # ── 切邮编的 POST 被一口回绝（503 / WAF 202）：session 没坏，留着 ──
    def test_a_zip_post_that_was_refused_outright_keeps_the_session(self):
        """切邮编的接口回了 503（或 WAF 202）：这个任务照旧直接失败，但 session
        不换 —— 被拒的是这一次请求，cookie 没问题。

        同一个 session 接着把「当前邮编」的任务采成功；等接口恢复，
        「别的邮编」的任务也在它上面切过去。换掉的话正相反：建新 session
        也要过同一个接口，接口不通时这个槽位连同邮编的任务都做不了。"""
        good = lambda sess: Resp(200, PRODUCT_HTML % {"zip": sess.zip_code})  # noqa: E731
        waf = load("blockpage/waf_challenge_202.html")
        refusals = (
            ("POST HTTP 503 len=4", Resp(503, "busy", url=ZIP_URL)),
            (f"POST HTTP 202 waf len={len(waf.encode())}",
             Resp(202, waf, url=ZIP_URL, headers={"x-amzn-waf-action": "challenge"})),
        )
        for why, refusal in refusals:
            BuiltSession.built = []
            plans = [{"posts": [refusal, _zip_answer('{"isValidAddress": 1}')],
                      "pages": [good]}]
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

    # ── 切邮编的 POST 回了空正文：坏 session 要被换掉 ──
    def test_a_session_whose_zip_post_comes_back_empty_is_replaced(self):
        """第一个 session 的 cookie 已经失效：切邮编的 POST 回 200 + 空正文。

        第一个任务照旧直接失败（不抓页）；但 session 必须被换掉 ——
        否则后面每一个「别的邮编」的任务都会在同一个坏 session 上、
        用一次 POST 的时间失败一遍。"""
        self._zip_post_empty_then_replaced()

    def test_the_same_holds_with_standalone_zip_verification(self):
        """ZIP_VERIFY_MODE=standalone（README 里的回滚设置）：切邮编多一次验证 GET，
        结论一样 —— 坏 session 被换掉，后面的任务在新 session 上成功。"""
        with mock.patch.object(config, "ZIP_VERIFY_MODE", "standalone"):
            second = self._zip_post_empty_then_replaced()
        self.assertEqual(second._session.gets, 1)        # 新 session 上切邮编时验证了一次

    def _zip_post_empty_then_replaced(self):
        good = lambda sess: Resp(200, PRODUCT_HTML % {"zip": sess.zip_code})  # noqa: E731
        plans = [
            {"posts": [_zip_answer("")]},                                       # 坏的
            {"posts": [_zip_answer('{"isValidAddress": 1}')], "pages": [good]},  # 换上来的
        ]
        w, slot, outs, submitted = self._run(plans, [_task(1, "90210"), _task(2, "90210"),
                                                     _task(3, "90210")])
        first, second = BuiltSession.built
        self.assertTrue(first._session is None or first._session.closed)   # 已关闭
        self.assertEqual(first.fetches, 0)
        self.assertIs(slot.session, second)
        self.assertEqual(len(BuiltSession.built), 2)

        self.assertEqual(submitted[0]["error_type"], error_types.ZIP_SWITCH_FAILED)
        self.assertEqual(submitted[0]["error_detail"],
                         "current=10001 target=90210 | POST HTTP 200 len=0 非JSON")
        # 后两个任务在新 session 上成功
        self.assertEqual([o[:2] for o in outs[1:]], [(True, False), (True, False)])
        self.assertEqual([p.get("error_type") for p in submitted[1:]], [None, None])
        self.assertEqual(second.zip_code, "90210")
        self.assertEqual(second.fetches, 2)
        return second

    # ── standalone：切换被接受、验证没过、往回改又没成功 ──
    def test_a_failed_rollback_gets_the_session_replaced(self):
        """ZIP_VERIFY_MODE=standalone。session 在 10001，任务要 90210：切换的 POST
        被接受，验证页却一直显示 10001，于是往回改 —— 这次 POST 被 503 回绝。

        内存里是 10001，Amazon 那边可能是 90210。不换的话，后面 10001 的任务
        不需要切换、直接抓页，这种模式下又不按页面上的邮编拦结果，交上去的就是
        另一个邮编的数据。所以这个 session 要换掉，后面的任务在新 session 上做。"""
        ok_json = _zip_answer('{"isValidAddress": 1}')
        good = lambda sess: Resp(200, PRODUCT_HTML % {"zip": sess.zip_code})  # noqa: E731
        plans = [
            {"posts": [ok_json, Resp(503, "busy", url=ZIP_URL)], "home_zip": "10001",
             "pages": [good]},
            {"posts": [ok_json], "pages": [good]},
        ]
        with mock.patch.object(config, "ZIP_VERIFY_MODE", "standalone"):
            w, slot, outs, submitted = self._run(
                plans, [_task(1, "90210"), _task(2, "10001"), _task(3, "10001")])
        first, second = BuiltSession.built
        self.assertEqual(first.fetches, 0)                       # 没在说不清的 session 上抓页
        self.assertIs(slot.session, second)
        self.assertEqual(submitted[0]["error_type"], error_types.ZIP_SWITCH_FAILED)
        self.assertEqual(submitted[0]["error_detail"],
                         "current=10001 target=90210 | 验证页显示的不是 90210")
        self.assertEqual([o[:2] for o in outs[1:]], [(True, False), (True, False)])
        self.assertEqual(second.fetches, 2)
        self.assertEqual(second.zip_code, "10001")

    def test_a_suspect_session_is_replaced_even_right_after_a_rotation(self):
        """rotate() 有 5 秒防抖，而「刚换上新 session → 马上切邮编 → 又失败」正好
        落在这 5 秒里（新 session 总是建在默认邮编上）。可疑的 session 不能因为
        「刚换过」就留下：standalone 模式下，下一个同邮编的任务会直接用它抓页，
        交上去另一个邮编的数据。

        这里不挪防抖的时钟：三个任务都发生在第一次轮换后的 5 秒之内。"""
        ok_json = _zip_answer('{"isValidAddress": 1}')
        good = lambda sess: Resp(200, PRODUCT_HTML % {"zip": sess.zip_code})  # noqa: E731
        bad = {"posts": [ok_json, Resp(503, "busy", url=ZIP_URL)], "home_zip": "10001",
               "pages": [good]}
        plans = [dict(bad), dict(bad), {"posts": [ok_json], "pages": [good]}]
        with mock.patch.object(config, "ZIP_VERIFY_MODE", "standalone"):
            w, slot, outs, submitted = self._run(
                plans, [_task(1, "90210"), _task(2, "90210"), _task(3, "10001"),
                        _task(4, "10001")],
                reset_debounce=False)
        first, second, third = BuiltSession.built
        self.assertEqual((first.fetches, second.fetches), (0, 0))   # 两个可疑的都没再抓页
        self.assertIs(slot.session, third)
        self.assertEqual([p.get("error_type") for p in submitted],
                         [error_types.ZIP_SWITCH_FAILED, error_types.ZIP_SWITCH_FAILED,
                          None, None])
        self.assertEqual(third.fetches, 2)
        self.assertEqual(third.zip_code, "10001")

    def test_the_same_right_after_a_rotation_with_dead_cookies(self):
        """默认的 on_fetch 模式、cookie 失效（POST 回 200 空正文）的同一种先后顺序：
        换上来的 session 也是坏的，同样要再换，不被防抖留下。"""
        good = lambda sess: Resp(200, PRODUCT_HTML % {"zip": sess.zip_code})  # noqa: E731
        plans = [
            {"posts": [_zip_answer("")]},
            {"posts": [_zip_answer("")]},
            {"posts": [_zip_answer('{"isValidAddress": 1}')], "pages": [good]},
        ]
        w, slot, outs, submitted = self._run(
            plans, [_task(1, "90210"), _task(2, "90210"), _task(3, "90210")],
            reset_debounce=False)
        self.assertEqual(len(BuiltSession.built), 3)
        self.assertIs(slot.session, BuiltSession.built[2])
        self.assertEqual([p.get("error_type") for p in submitted],
                         [error_types.ZIP_SWITCH_FAILED, error_types.ZIP_SWITCH_FAILED, None])

    def test_control_other_rotations_are_still_debounced(self):
        """对照：防抖对别的轮换照旧生效 —— 5 秒内的第二次普通轮换不换 session。"""
        BuiltSession.plans = [{}, {}, {}]

        async def go():
            w = _real_worker()
            slot = eng.SessionSlot(w)
            await slot.ensure_ready()
            await slot.rotate(reason="被封锁")
            after_first = slot.session
            await slot.rotate(reason="被封锁")              # 5 秒内：不换
            kept = slot.session is after_first
            await slot.rotate(reason="邮编切换失败", force=True)
            return kept, slot.session is after_first
        kept, still_same = run(go())
        self.assertTrue(kept)
        self.assertFalse(still_same)
        self.assertEqual(len(BuiltSession.built), 3)

    def test_control_a_rollback_that_worked_keeps_the_session(self):
        """对照：同样的经过，往回改成功了 —— Amazon 那边也回到 10001，session 留着。"""
        ok_json = _zip_answer('{"isValidAddress": 1}')
        good = lambda sess: Resp(200, PRODUCT_HTML % {"zip": sess.zip_code})  # noqa: E731
        plans = [{"posts": [ok_json, ok_json], "home_zip": "10001", "pages": [good]}]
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
        """对照：Amazon 明确说这个邮编无效。session 没问题，三个任务都失败，
        但都在同一个 session 上，没有任何轮换。"""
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
# G. 发现类任务（卖家店铺 / 关键词搜索）：同一套明细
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
            sess = ListingSession(responses, zip_code="10001")
            slot = FakeSlot(sess, **(slot_kw or {}))
            task = {"id": 9, "asin": subject, "batch_id": 3, "lease_epoch": 0,
                    "task_meta": json.dumps({"search": {"max_pages": 2}})}
            with mock.patch.object(eng.asyncio, "sleep", _no_sleep):
                await getattr(w, method)(task, slot)
            return sess, slot, _drain(w)
        return run(go())

    def test_blocked_listing_page_has_status_and_length_but_no_path_noise(self):
        """列表页自己的路径就是 /s：没被带去别处，不写 path。"""
        for method, subject in self.KINDS:
            sess, slot, submitted = self._drive(
                method, subject, [Resp(503, "x" * 2671, url=LISTING_URL)])
            self.assertEqual(len(submitted), 1, method)
            self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED, method)
            self.assertEqual(submitted[0]["error_detail"], "page=1 HTTP 503 len=2671", method)

    def test_a_listing_request_sent_to_the_checkpoint_says_so(self):
        html = load("blockpage/checkpoint_continue.html.gz")
        for method, subject in self.KINDS:
            sess, slot, submitted = self._drive(
                method, subject, [Resp(200, html, url=CHECKPOINT_URL)])
            self.assertEqual(submitted[0]["error_type"], error_types.BLOCKED, method)
            self.assertEqual(
                submitted[0]["error_detail"],
                f"page=1 HTTP 200 checkpoint len={len(html.encode())} path=/checkpoint/continue",
                method)
            self.assertNotIn("SECRET-TOKEN-VALUE", submitted[0]["error_detail"])
            self.assertEqual(sess.fetch_calls, config.MAX_RETRIES, method)

    def test_a_listing_request_sent_to_another_page_is_not_mistaken_for_the_listing(self):
        """`/s` 是 `/ap/signin` 的子串：按「包含」比的话，被带去登录页反而不写 path。"""
        for method, subject in self.KINDS:
            _, _, submitted = self._drive(
                method, subject,
                [Resp(503, "x" * 100, url="https://www.amazon.com/ap/signin?openid.return_to=x")])
            self.assertEqual(submitted[0]["error_detail"],
                             "page=1 HTTP 503 len=100 path=/ap/signin", method)

    def test_session_not_ready_carries_the_reason(self):
        reason = "首页 HTTP 202 waf len=2007"
        n = config.MAX_RETRIES
        for method, subject in self.KINDS:
            sess, slot, submitted = self._drive(
                method, subject, [], slot_kw=dict(ready=[False] * n, init_error=reason))
            self.assertEqual(sess.fetch_calls, 0, method)
            self.assertEqual(submitted[0]["error_type"], error_types.SESSION_NOT_READY, method)
            self.assertEqual(submitted[0]["error_detail"], reason, method)

    def test_session_not_ready_does_not_inherit_an_earlier_blocked_detail(self):
        """先被封一次、之后 session 一直建不起来：类型是 session_not_ready，
        明细也得是它的，不能挂着上一次被封留下的那句。"""
        reason = "邮编设置失败: POST HTTP 200 len=0 非JSON"
        n = config.MAX_RETRIES
        for method, subject in self.KINDS:
            sess, slot, submitted = self._drive(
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

    def test_clip(self):
        self.assertEqual(_clip_detail("short"), "short")
        self.assertEqual(_clip_detail(None), "")
        long = "x" * 1000
        clipped = _clip_detail(long)
        self.assertEqual(len(clipped), eng._DETAIL_MAX)
        self.assertTrue(clipped.endswith("…"))


if __name__ == "__main__":
    unittest.main()
