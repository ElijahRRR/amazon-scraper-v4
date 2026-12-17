"""运行指标（worker/runstats.py）：计数对不对、上报到不到得了 /api/workers、页面画不画得出来。

为什么有这些指标见 worker/runstats.py 头注：PR #27 让采集速度塌掉时，现有指标只看
商品页，看不见「session 建不起来」那一段。这里守三件事：

  A. RunStats 本身：窗口选择（最近一个 ≥55 秒前的快照）、折算每分钟（另算一个
     dp_other）、比例 pct（用原始次数算，不受每分钟数四舍五入影响）、平均耗时、
     协程占用 occ（建会话三项 building / init_gate / init 来自三个瞬时量的时间积分，
     init_backoff = building − 排队 − 初始化；切邮编与商品页三段是 Δ耗时 ÷ 窗口秒数）、
     没有样本时为 None、历史最多 12 个快照（t, 计数, 积分）、累计值、三个建 session
     的瞬时数（属性，支持 +=，写的时候推进积分；时钟倒退时安全地忽略）；
     format_report 排成三行、任何输入都不抛。
  B. 采集路径上的计数点：session 初始化的每一步（首页状态 / 每次尝试卡在哪 /
     邮编 POST 结果 / 验证结果 / 耗时；收尾的 close / report_blocked 抛异常时同一次
     尝试不重复计）、engine 的建 session（在建数 building 在 ensure_ready / rotate 的
     成功 / 失败 / 异常 / 取消后都回到 0；闸门的排队数、初始化数同样配平；两次尝试
     之间的退避耗时）、商品页请求的各个出口（含解析层认出的验证码 / API 封锁、
     session 没建起来而落空的尝试）与三段耗时、入库数、切邮编（含抛异常 / 被取消）。
  C. 上报链路：Worker._run_report → 心跳 payload["metrics"]["run"] →
     /api/workers 的 "run"（server/api/fleet.py 的 _sane_run 按白名单重建：只留
     win_s 与 rate / pct / avg / occ / gauge 五节，每节前 120 项里「ASCII 短键 →
     有限数字或 None」的那些；旧 worker 不报、不是 dict、没有 dict 的 rate 时为 None。
     一个 worker 送来 NaN / Infinity / 超深嵌套 / 怪字符，/api/workers 也照样 200）→
     workers.html 的 renderRunStats / runItems / 机群合计 updateFleetRun。

计数器是进程级单例 ``STATS``，session.py / engine.py 在 import 时各自绑了一份引用。
每个用例换一个全新的 RunStats 装进这些模块，用完换回去，用例之间互不串数。

不发任何网络请求：httpx.AsyncClient / AsyncSession 一律换成回放的假对象。
"""
import asyncio
import copy
import decimal
import gzip
import html as _html
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import time as _real_time
import types
import unittest
from unittest import mock

_REPO_ROOT = os.environ.get("REPO_ROOT") or os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))
)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from worker import runstats  # noqa: E402
from worker.runstats import COUNTERS, GAUGES, RunStats, format_report  # noqa: E402

try:
    import curl_cffi  # noqa: F401
    _HAVE_CURL = True
except ImportError:  # pragma: no cover
    _HAVE_CURL = False

from common import config  # noqa: E402

if _HAVE_CURL:
    _mod = sys.modules.get("worker.session")
    if _mod is not None and not hasattr(_mod, "AsyncSession"):
        # 别的测试文件留下的桩（AmazonSession=object）：这里要真模块。
        del sys.modules["worker.session"]
        sys.modules.pop("worker.engine", None)
    from worker import blockpage  # noqa: F401
    from worker import engine as eng
    from worker import session as session_mod
    from worker.session import AmazonSession

FIXTURES = os.path.join(_REPO_ROOT, "tests", "fixtures")
ASIN = "B0GGBC1MFS"
DP_URL = f"https://www.amazon.com/dp/{ASIN}?th=1&psc=1"
HOME_URL = "https://www.amazon.com/"
CHECKPOINT_URL = "https://www.amazon.com/checkpoint/continue?token=v1.SECRET"
ZIP_URL = "https://www.amazon.com/gp/delivery/ajax/address-change.html"

_saved_log_level = 0


def setUpModule():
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


def install_fresh_stats(tc) -> RunStats:
    """换一个全新的 RunStats 进所有持有 ``STATS`` 引用的模块；用例结束时换回。

    按函数的 ``__globals__`` 找模块，而不是按 sys.modules 的名字：别的测试文件
    可能重载过 worker.session / worker.engine，那时 sys.modules 里的不一定是
    这里拿到的类所在的那个模块对象。"""
    st = RunStats()
    targets = [runstats.__dict__]
    if _HAVE_CURL:
        targets += [session_mod.__dict__, eng.__dict__,
                    session_mod.AmazonSession.initialize.__globals__,
                    eng.AmazonSession.initialize.__globals__,
                    eng.Worker._run_report.__globals__,
                    eng.SessionSlot.ensure_zip.__globals__]
    seen = set()
    for g in targets:
        if id(g) in seen or "STATS" not in g:
            continue
        seen.add(id(g))
        old = g["STATS"]
        g["STATS"] = st
        tc.addCleanup(g.__setitem__, "STATS", old)
    return st


class FakeClock:
    """``time`` 模块的替身：time() / monotonic() 读同一个手拨的钟，
    其余属性照用真的 time 模块。装进 worker.engine（量各段耗时）和
    worker.runstats（三个瞬时量的时间积分）。"""

    def __init__(self, t=5000.0):
        self.t = t

    def advance(self, dt):
        self.t += dt

    def time(self):
        return self.t

    def monotonic(self):
        return self.t

    def __getattr__(self, name):
        return getattr(_real_time, name)


def use_clock(tc, clock, *modules):
    """把 clock 装成这些模块里的 ``time``，用例结束时换回。"""
    for mod in modules:
        p = mock.patch.object(mod, "time", clock)
        p.start()
        tc.addCleanup(p.stop)
    return clock


# ══════════════════════════════════════════════════════════════════════
# A. RunStats / format_report
# ══════════════════════════════════════════════════════════════════════
class RunStatsTests(unittest.TestCase):
    def fresh(self, t0=1000.0):
        """一个从 t0 开始的 RunStats；runstats 模块的钟换成停在 t0 的手拨钟，
        所以 ``st.building = …`` 这种不带 now 的写入也落在确定的时刻上。"""
        self.clock = use_clock(self, FakeClock(t0), runstats)
        st = RunStats()
        self.assertEqual((st._t0, st._gt), (t0, t0))
        return st

    def test_counters_start_at_zero_and_the_key_set_is_fixed(self):
        st = self.fresh()
        self.assertEqual(set(st.c), set(COUNTERS))
        self.assertEqual(len(COUNTERS), len(set(COUNTERS)))       # 没有重名
        self.assertTrue(all(v == 0 for v in st.c.values()))
        self.assertEqual((st.building, st.init_waiting, st.init_running), (0, 0, 0))
        self.assertIsInstance(runstats.STATS, RunStats)
        # 三个瞬时量：导出的 GAUGES、属性、背后的 _gv / _area；都不是计数器
        self.assertEqual(GAUGES, ("building", "init_waiting", "init_running"))
        self.assertIn("GAUGES", runstats.__all__)
        self.assertFalse(set(GAUGES) & set(COUNTERS))
        for name in GAUGES:
            self.assertIsInstance(getattr(RunStats, name), property, name)
        self.assertEqual(st._gv, dict.fromkeys(GAUGES, 0))
        self.assertEqual(st._area, dict.fromkeys(GAUGES, 0.0))
        for k in ("init_backoff_secs", "dp_notready",
                  "dp_token_secs", "dp_sem_secs", "dp_http_secs"):
            self.assertIn(k, COUNTERS)
        self.assertNotIn("dp_other", COUNTERS)                   # 那是 report 里算出来的

    def test_inc_adds_and_never_raises_or_grows(self):
        st = self.fresh()
        st.inc("dp_req")
        st.inc("dp_req", 2)
        st.inc("init_secs", 0.25)
        self.assertEqual(st.c["dp_req"], 3)
        self.assertEqual(st.c["init_secs"], 0.25)
        for bad in (("no_such_counter",), (None,), ("dp_req", "x"), ("dp_req", None),
                    (["list"],)):
            st.inc(*bad)                                         # 不抛
        self.assertEqual(st.c["dp_req"], 3)
        self.assertEqual(set(st.c), set(COUNTERS))               # 不长新键：内存固定

    def test_home_classifies_the_status_and_the_challenge(self):
        st = self.fresh()
        st.home(200)
        st.home(200, "checkpoint")
        st.home(202, "waf")
        st.home(202, "http202")
        st.home(202)
        st.home(503)
        st.home(None)
        st.home(object(), "waf")
        c = st.c
        self.assertEqual(c["home_total"], 8)
        self.assertEqual((c["home_200"], c["home_200_challenge"]), (2, 1))
        self.assertEqual((c["home_202"], c["home_202_waf"]), (3, 1))
        self.assertEqual(c["home_other"], 3)
        self.assertEqual(c["home_exc"], 0)                       # 那是 session 自己记的

    def test_the_first_window_runs_from_start(self):
        st = self.fresh()
        st.inc("dp_req", 10)
        rep = st.report(now=1030.0)
        self.assertEqual(rep["win_s"], 30.0)
        self.assertEqual(rep["rate"]["dp_req"], 20.0)            # 10 次 / 30 秒 = 20 次/分钟
        self.assertEqual(rep["total"]["dp_req"], 10)

    def test_the_window_is_the_most_recent_snapshot_at_least_55_seconds_old(self):
        st = self.fresh()
        st.inc("dp_req", 10)
        st.report(now=1030.0)                                    # 快照 @1030: 10
        st.inc("dp_req", 10)
        rep = st.report(now=1060.0)                              # @1030 才 30 秒 ⇒ 仍从启动算
        self.assertEqual((rep["win_s"], rep["rate"]["dp_req"]), (60.0, 20.0))
        st.inc("dp_req", 30)
        rep = st.report(now=1090.0)                              # @1030 = 60 秒 ⇒ 基准；@1060 太新
        self.assertEqual(rep["win_s"], 60.0)
        self.assertEqual(rep["rate"]["dp_req"], 40.0)            # (50 - 10) / 60 秒
        self.assertEqual(rep["total"]["dp_req"], 50)

    def test_the_55_second_boundary_is_inclusive_and_newer_qualifying_snapshots_win(self):
        st = self.fresh()
        st.report(now=1010.0)
        st.inc("dp_ok", 6)
        st.report(now=1020.0)
        st.inc("dp_ok", 11)
        rep = st.report(now=1075.0)          # @1010 = 65 s、@1020 = 55 s：都够格，取较新的
        self.assertEqual(rep["win_s"], 55.0)
        self.assertEqual(rep["rate"]["dp_ok"], 12.0)             # 11 / 55 s * 60

    def test_per_minute_scaling(self):
        st = self.fresh()
        st.inc("stored", 30)
        rep = st.report(now=1120.0)
        self.assertEqual(rep["rate"]["stored"], 15.0)
        st2 = self.fresh()
        st2.inc("stored", 1)
        self.assertEqual(st2.report(now=1007.0)["rate"]["stored"], round(60 / 7, 1))

    def test_rates_exclude_seconds_and_averages_use_the_window(self):
        st = self.fresh()
        st.inc("init_calls", 4)
        st.inc("init_secs", 12.0)
        st.inc("init_gate_waits", 2)
        st.inc("init_gate_secs", 1.0)
        st.inc("zip_post", 3)
        st.inc("zip_secs", 1.85)
        st.inc("zsw_total", 2)
        st.inc("zsw_secs", 5.0)
        st.inc("dp_req", 4)
        st.inc("dp_token_secs", 2.0)
        st.inc("dp_sem_secs", 1.0)
        st.inc("dp_http_secs", 10.0)
        rep = st.report(now=1060.0)
        self.assertEqual(set(rep["rate"]),
                         {k for k in COUNTERS if not k.endswith("_secs")} | {"dp_other"})
        self.assertEqual(rep["avg"], {"init_s": 3.0, "init_gate_s": 0.5,
                                      "zip_post_s": 0.62, "zip_switch_s": 2.5,
                                      # 商品页三段：按每个商品请求平均
                                      "dp_token_s": 0.5, "dp_sem_s": 0.25, "dp_http_s": 2.5})

    def test_averages_are_none_without_samples_in_the_window(self):
        st = self.fresh()
        none = {"init_s": None, "init_gate_s": None, "zip_post_s": None,
                "zip_switch_s": None, "dp_token_s": None, "dp_sem_s": None, "dp_http_s": None}
        self.assertEqual(st.report(now=1030.0)["avg"], none)
        # 有耗时、没有商品请求（真 worker 不会这样，但分母是 dp_req）：仍是「没有样本」
        st.inc("dp_http_secs", 3.0)
        self.assertIsNone(st.report(now=1031.0)["avg"]["dp_http_s"])
        st.inc("init_calls", 1)
        st.inc("init_secs", 4.0)
        self.assertEqual(st.report(now=1060.0)["avg"]["init_s"], 4.0)
        # 下一个窗口里没有新的初始化：平均耗时是「没有样本」，不是 0、也不是旧值
        rep = st.report(now=1130.0)
        self.assertIsNone(rep["avg"]["init_s"])
        self.assertEqual(rep["rate"]["init_calls"], 0.0)
        self.assertEqual(rep["total"]["init_calls"], 1)          # 累计值不受窗口影响

    def test_totals_round_seconds_and_keep_counts_integral(self):
        st = self.fresh()
        st.inc("zip_secs", 1.26)
        st.inc("zip_post", 2)
        tot = st.report(now=1010.0)["total"]
        self.assertEqual(set(tot), set(COUNTERS))
        self.assertEqual(tot["zip_secs"], 1.3)
        self.assertEqual(tot["zip_post"], 2)
        self.assertIsInstance(tot["zip_post"], int)

    def test_history_is_bounded_at_twelve_snapshots(self):
        st = self.fresh()
        for i in range(40):
            st.inc("dp_req")
            st.report(now=1000.0 + 30 * (i + 1))
        self.assertEqual(len(st._hist), 12)
        self.assertEqual(st._hist.maxlen, 12)
        # 最老的那个快照是 12 次之前的
        self.assertEqual(st._hist[0][0], 1000.0 + 30 * 29)

    def test_snapshots_are_copies(self):
        st = self.fresh()
        st.inc("dp_req", 5)
        st.report(now=1060.0)
        st.inc("dp_req", 5)                                      # 不能改到已存的快照
        rep = st.report(now=1120.0)                              # 基准 = @1060 的 5
        self.assertEqual(rep["rate"]["dp_req"], 5.0)

    def test_gauges_are_copied_and_the_three_session_gauges_are_added(self):
        st = self.fresh()
        st.building, st.init_waiting, st.init_running = 7, 4, 2
        g = {"slots": 3, "slots_ready": 1}
        rep = st.report(gauges=g, now=1030.0)
        self.assertEqual(g, {"slots": 3, "slots_ready": 1})      # 调用方的 dict 不被改
        self.assertEqual(rep["gauge"], {"slots": 3, "slots_ready": 1, "building": 7,
                                        "init_waiting": 4, "init_running": 2})
        self.assertEqual(st.report(now=1031.0)["gauge"],
                         {"building": 7, "init_waiting": 4, "init_running": 2})
        # 调用方传了同名的键：以 RunStats 自己的瞬时数为准
        rep = st.report(gauges={"building": 99}, now=1032.0)
        self.assertEqual(rep["gauge"]["building"], 7)

    def test_report_shape_and_degenerate_spans(self):
        rep = RunStats().report()                                # 默认读真的 monotonic
        self.assertGreaterEqual(rep["win_s"], 0.0)
        json.dumps(rep, allow_nan=False)                         # 能直接进心跳 JSON
        st = self.fresh()
        st.inc("dp_http_secs", 0.0)
        st._gauge_set("building", 3, now=1000.0)
        rep = st.report(now=1000.0)                              # 零跨度：不除零
        self.assertEqual(set(rep), {"win_s", "rate", "pct", "avg", "occ", "total", "gauge"})
        self.assertEqual(rep["win_s"], 0.0)
        self.assertEqual(set(rep["pct"]), {"init_ok", "home_202", "zip_ok", "vfy_pass", "zsw_ok"})
        self.assertEqual(set(rep["occ"]), {"building", "init_gate", "init", "init_backoff",
                                           "zip_switch", "dp_token", "dp_sem", "dp_http"})
        self.assertTrue(all(v == 0.0 for v in rep["occ"].values()))
        json.dumps(rep, allow_nan=False)

    # —— dp_other：发出了请求、却不属于任何一个已知出口的 ——
    def test_dp_other_is_the_requests_not_accounted_for_by_any_known_exit(self):
        st = self.fresh()
        for k, v in (("dp_req", 20), ("dp_ok", 10), ("dp_none", 2), ("dp_blocked", 3),
                     ("dp_challenge", 1),
                     ("dp_notready", 5)):    # 没发请求的落空不算请求，也不从里面减
            st.inc(k, v)
        rep = st.report(now=1060.0)
        self.assertEqual(rep["rate"]["dp_other"], 4.0)           # 20 - 10 - 2 - 3 - 1
        self.assertNotIn("dp_other", rep["total"])               # 只有窗口里的，没有累计
        # 同样的数放在 30 秒的窗口里：折算每分钟翻倍
        st2 = self.fresh()
        for k, v in (("dp_req", 20), ("dp_ok", 10), ("dp_none", 2), ("dp_blocked", 3),
                     ("dp_challenge", 1)):
            st2.inc(k, v)
        self.assertEqual(st2.report(now=1030.0)["rate"]["dp_other"], 8.0)

    def test_dp_other_uses_window_deltas_and_is_never_negative(self):
        st = self.fresh()
        st.inc("dp_req", 3)
        st.inc("dp_ok", 3)
        st.report(now=1060.0)
        # 下一个窗口：两个请求在上一个窗口发出、这个窗口才记成功（跨窗口），
        # 出口之和比请求多 —— 算出来是负的，按 0 报
        st.inc("dp_req", 1)
        st.inc("dp_ok", 3)
        rep = st.report(now=1120.0)
        self.assertEqual(rep["rate"]["dp_other"], 0.0)
        st.inc("dp_req", 6)
        st.inc("dp_none", 1)
        rep = st.report(now=1180.0)                              # 基准 = @1120
        self.assertEqual(rep["rate"]["dp_other"], 5.0)

    # —— pct：用原始次数算的比例 ——
    def test_pct_uses_raw_counts_not_the_rounded_per_minute_rates(self):
        """7 次邮编 POST 全部成功，窗口 62 秒：每分钟数四舍五入后
        (4.8 + 1.9) / 6.8 = 98.5%，用原始次数算才是 7/7 = 100%。"""
        st = self.fresh()
        st.inc("zip_post", 7)
        st.inc("zip_ok_json", 5)
        st.inc("zip_ok_nonjson", 2)
        rep = st.report(now=1062.0)
        r = rep["rate"]
        self.assertEqual((r["zip_post"], r["zip_ok_json"], r["zip_ok_nonjson"]), (6.8, 4.8, 1.9))
        self.assertNotEqual(round((r["zip_ok_json"] + r["zip_ok_nonjson"]) / r["zip_post"], 3), 1.0)
        self.assertEqual(rep["pct"]["zip_ok"], 1.0)

    def test_pct_values_rounding_and_none_without_samples(self):
        st = self.fresh()
        for k, v in (("init_calls", 3), ("init_ok", 1),
                     ("home_total", 3), ("home_202", 2),
                     ("vfy_total", 4), ("vfy_pass", 1), ("vfy_nowidget", 1),   # 两者都算通过
                     ("vfy_mismatch", 2)):
            st.inc(k, v)
        pc = st.report(now=1062.0)["pct"]
        self.assertEqual(pc, {"init_ok": 0.333, "home_202": 0.667, "zip_ok": None,
                              "vfy_pass": 0.5, "zsw_ok": None})
        st.inc("zsw_total", 4)
        st.inc("zsw_ok", 3)
        self.assertEqual(st.report(now=1063.0)["pct"]["zsw_ok"], 0.75)

    def test_pct_covers_only_the_window(self):
        st = self.fresh()
        st.inc("init_calls", 10)
        st.inc("init_ok", 10)
        st.report(now=1060.0)
        st.inc("init_calls", 4)
        st.inc("init_ok", 1)
        pc = st.report(now=1120.0)["pct"]
        self.assertEqual(pc["init_ok"], 0.25)                    # 不是累计的 11/14
        self.assertIsNone(st.report(now=1180.0)["pct"]["init_ok"])  # 窗口里没有新的初始化

    # —— occ：切邮编与商品页三段 = Δ该段耗时 ÷ 窗口秒数 ——
    def test_occ_for_zip_switch_and_product_requests_is_seconds_spent_over_the_window(self):
        st = self.fresh()
        for k, v in (("init_gate_secs", 30.0), ("init_secs", 120.0),
                     ("init_backoff_secs", 10.0), ("zsw_secs", 6.0),
                     ("dp_token_secs", 3.0), ("dp_sem_secs", 90.0), ("dp_http_secs", 240.0)):
            st.inc(k, v)
        occ = st.report(now=1060.0)["occ"]
        # 建会话那几项不再由 init_*_secs 推出来（那些只给平均耗时用），而是瞬时量的
        # 积分 —— 这里瞬时量一直是 0，所以是 0，不是 0.5 / 2.0 / 0.17
        self.assertEqual(occ, {"building": 0.0, "init_gate": 0.0, "init": 0.0,
                               "init_backoff": 0.0,
                               "zip_switch": 0.1, "dp_token": 0.05,
                               "dp_sem": 1.5, "dp_http": 4.0})
        # 下一个窗口只看增量
        st.inc("dp_sem_secs", 60.0)
        occ = st.report(now=1120.0)["occ"]
        self.assertEqual(occ["dp_sem"], 1.0)
        self.assertEqual(occ["dp_http"], 0.0)
        # 窗口不是 60 秒时照样按实际秒数除
        st.inc("dp_http_secs", 45.0)
        self.assertEqual(st.report(now=1150.0)["occ"]["dp_http"], 0.5)  # 基准 @1060：45 / 90


class GaugeIntegralTests(unittest.TestCase):
    """三个瞬时量（building / init_waiting / init_running）的时间积分 → occ 的
    building / init_gate / init / init_backoff。全部用显式的 now。"""

    def setUp(self):
        self.clock = use_clock(self, FakeClock(1000.0), runstats)
        self.st = RunStats()                     # _t0 = _gt = 1000

    def occ(self, now):
        o = self.st.report(now=now)["occ"]
        return {k: o[k] for k in ("building", "init_gate", "init", "init_backoff")}

    def test_a_constant_gauge_over_the_whole_window(self):
        self.st._gauge_set("building", 4, now=1000.0)
        self.assertEqual(self.occ(1060.0), {"building": 4.0, "init_gate": 0.0, "init": 0.0,
                                            "init_backoff": 4.0})
        self.assertEqual(self.st._area["building"], 240.0)       # 4 × 60 s
        self.assertEqual(self.st._gt, 1060.0)                    # report 先推进积分

    def test_building_is_split_into_gate_init_and_backoff(self):
        st = self.st
        st._gauge_set("building", 4, now=1000.0)
        st._gauge_set("init_waiting", 2, now=1000.0)
        st._gauge_set("init_running", 1, now=1000.0)
        st._gauge_set("init_waiting", 0, now=1030.0)             # 排了 30 秒
        # 60 秒里：平均 4 个在建；排队 2×30/60 = 1；初始化 1；剩下的 2 是退避
        self.assertEqual(self.occ(1060.0), {"building": 4.0, "init_gate": 1.0, "init": 1.0,
                                            "init_backoff": 2.0})

    def test_a_gauge_that_changes_mid_window_is_time_weighted(self):
        st = self.st
        st._gauge_set("building", 2, now=1000.0)
        st._gauge_set("building", 6, now=1045.0)
        rep = st.report(now=1060.0)
        self.assertEqual(rep["occ"]["building"], 3.0)            # (2×45 + 6×15) / 60
        self.assertEqual(rep["gauge"]["building"], 6)            # 瞬时值是现在的
        # 下一个窗口只看积分的增量
        st._gauge_set("building", 0, now=1090.0)
        self.assertEqual(st.report(now=1120.0)["occ"]["building"], 3.0)   # 6×30 / 60
        self.assertEqual(st.report(now=1180.0)["occ"]["building"], 0.0)

    def test_a_long_in_progress_state_is_counted_before_it_ends(self):
        """一次卡了几分钟的初始化：卡着的每个窗口都算进去，而不是结束时
        一次性砸进某一个窗口（那是「Δ耗时 ÷ 窗口」的做法）。"""
        st = self.st
        st._gauge_set("building", 1, now=1000.0)
        st._gauge_set("init_running", 1, now=1000.0)
        for now in (1060.0, 1120.0, 1180.0):                     # 还没结束
            self.assertEqual(self.occ(now), {"building": 1.0, "init_gate": 0.0, "init": 1.0,
                                             "init_backoff": 0.0}, now)
            self.assertEqual(st.c["init_secs"], 0)               # 计数器要等结束才记
        st._gauge_set("init_running", 0, now=1210.0)
        st._gauge_set("building", 0, now=1210.0)
        self.assertEqual(self.occ(1240.0)["init"], 0.5)          # 基准 @1180：30 / 60

    def test_non_monotonic_now_is_ignored_safely(self):
        st = self.st
        st._gauge_set("building", 3, now=1000.0)
        st._settle(1060.0)
        self.assertEqual((st._area["building"], st._gt), (180.0, 1060.0))
        st._gauge_set("building", 5, now=1030.0)                 # 钟往回走了
        self.assertEqual(st.building, 5)                         # 值照样更新
        self.assertEqual((st._area["building"], st._gt), (180.0, 1060.0))  # 积分不倒退
        st._settle(1000.0)
        st._settle(float("nan"))
        self.assertEqual((st._area["building"], st._gt), (180.0, 1060.0))
        rep = st.report(now=1050.0)                              # report 拿到更早的 now：不抛
        self.assertTrue(all(v >= 0.0 for v in rep["occ"].values()), rep["occ"])
        json.dumps(rep, allow_nan=False)
        # 钟恢复以后，从 1060 接着积，不是从 1030 / 1050
        st._settle(1120.0)
        self.assertEqual(st._area["building"], 180.0 + 5 * 60)

    def test_occupancy_is_never_negative(self):
        st = self.st
        st._gauge_set("building", -1, now=1000.0)                # 配不平的 -=（不该发生）
        st._gauge_set("init_waiting", 3, now=1000.0)             # 部分比整体大
        occ = self.occ(1060.0)
        self.assertEqual(occ["building"], 0.0)
        self.assertEqual(occ["init_gate"], 3.0)
        self.assertEqual(occ["init_backoff"], 0.0)               # building − 排队 − 初始化 < 0 ⇒ 0

    def test_properties_support_augmented_assignment_and_advance_the_integral(self):
        st = self.st
        st.building += 1                                         # @1000
        st.init_waiting += 1
        self.clock.t = 1030.0
        st.building += 1                                         # @1030：2 个
        st.init_waiting -= 1
        st.init_running += 1
        self.assertEqual((st.building, st.init_waiting, st.init_running), (2, 0, 1))
        self.assertEqual(st._gv, {"building": 2, "init_waiting": 0, "init_running": 1})
        self.assertEqual(st._area, {"building": 30.0, "init_waiting": 30.0, "init_running": 0.0})
        self.clock.t = 1060.0
        st.building -= 2
        st.init_running -= 1
        self.assertEqual(st._area, {"building": 90.0, "init_waiting": 30.0, "init_running": 30.0})
        rep = st.report()                                        # 不带 now：读（手拨的）钟
        self.assertEqual(rep["win_s"], 60.0)
        self.assertEqual({k: rep["occ"][k] for k in ("building", "init_gate", "init",
                                                      "init_backoff")},
                         {"building": 1.5, "init_gate": 0.5, "init": 0.5, "init_backoff": 0.5})
        self.assertEqual({k: rep["gauge"][k] for k in GAUGES}, dict.fromkeys(GAUGES, 0))

    def test_snapshots_carry_the_time_the_counters_and_a_copy_of_the_areas(self):
        st = self.st
        st._gauge_set("init_running", 1, now=1000.0)
        st.inc("dp_req", 2)
        st.report(now=1060.0)
        t, counters, areas = st._hist[-1]
        self.assertEqual(t, 1060.0)
        self.assertEqual(counters["dp_req"], 2)
        self.assertEqual(areas, {"building": 0.0, "init_waiting": 0.0, "init_running": 60.0})
        st._settle(1120.0)                                       # 之后的积分不改到已存的快照
        st.inc("dp_req")
        self.assertEqual(st._hist[-1][2]["init_running"], 60.0)
        self.assertEqual(st._hist[-1][1]["dp_req"], 2)
        self.assertIsNot(areas, st._area)

    def test_the_gauge_section_reflects_the_current_values(self):
        st = self.st
        st._gauge_set("building", 3, now=1000.0)
        st._gauge_set("init_waiting", 1, now=1000.0)
        g = st.report(gauges={"slots": 4}, now=1010.0)["gauge"]
        self.assertEqual(g, {"slots": 4, "building": 3, "init_waiting": 1, "init_running": 0})
        st._gauge_set("building", 1, now=1020.0)
        st._gauge_set("init_waiting", 0, now=1020.0)
        st._gauge_set("init_running", 1, now=1020.0)
        g = st.report(now=1030.0)["gauge"]
        self.assertEqual(g, {"building": 1, "init_waiting": 0, "init_running": 1})


class FormatReportTests(unittest.TestCase):
    def sample(self):
        clock = FakeClock(1000.0)
        with mock.patch.object(runstats, "time", clock):
            st = RunStats()
            st.building, st.init_waiting, st.init_running = 6, 2, 3     # @1000
            clock.t = 1030.0
            st.building -= 1                                           # @1030：建好一个
        # 积分：在建 (6×30 + 5×30) / 60 = 5.5，排队 2，初始化 3，退避 0.5
        for k, v in (("init_calls", 4), ("init_ok", 3), ("init_secs", 8.0),
                     ("init_gate_waits", 4), ("init_gate_secs", 30.0),
                     ("init_backoff_secs", 12.0),
                     ("init_try_home", 1), ("init_try_zip", 2),
                     ("home_total", 4), ("home_200", 2), ("home_202", 2), ("home_exc", 1),
                     ("zip_post", 4), ("zip_ok_json", 2), ("zip_ok_nonjson", 1),
                     ("zip_rejected", 1), ("zip_secs", 2.0),
                     ("vfy_total", 4), ("vfy_pass", 3), ("vfy_exc", 1),
                     ("zsw_total", 2), ("zsw_ok", 1), ("zsw_fail", 1), ("zsw_secs", 6.0),
                     ("dp_req", 100), ("dp_ok", 90), ("stored", 88), ("dp_challenge", 5),
                     ("dp_none", 2), ("dp_blocked", 1), ("dp_notready", 7),
                     ("dp_token_secs", 50.0), ("dp_sem_secs", 20.0), ("dp_http_secs", 250.0)):
            st.inc(k, v)
        return st.report(gauges={"slots": 8, "slots_ready": 6, "concurrency": 8,
                                 "inflight": 5}, now=1060.0)

    def test_three_lines_for_a_real_report(self):
        lines = format_report(self.sample())
        self.assertEqual(len(lines), 3)
        a, b, c = lines
        self.assertTrue(a.startswith(
            "运行·会话 | 有效 6/8 建会话中 5(排队 2 初始化 3) | 每分钟(近60s): "), a)
        self.assertIn("建会话 4 成功 75% 均 2.0s 排队均 7.5s", a)
        self.assertIn("首页 4: 200 2 · 202 2 (50%) · 其他 0，另异常 1", a)
        self.assertIn("邮编POST 4: 成功 75% (其中非JSON 1) 拒 1", a)
        self.assertIn("均 0.5s", a)
        self.assertIn("验证 4: 过 75% 不符 0 非200 0(202 0) 异常 1 | ", a)
        self.assertIn("卡在 首页 1 邮编 2 验证 0 异常 0", a)
        self.assertTrue(b.startswith(
            "运行·吞吐 | 每分钟(近60s): 商品请求 100 成功 90 入库 88 | "), b)
        # 其他 = 100 - 90 - 2 - 1 - 5 = 2；无会话不是请求，单列
        self.assertIn("无响应 2 被封 1 质询页 5 其他 2 无会话 7", b)
        self.assertIn("单请求 等令牌 0.5s 等并发 0.2s HTTP 2.5s", b)
        self.assertIn("切邮编 2 成功 50% 均 3.0s", b)
        self.assertTrue(b.endswith("并发 8 在飞 5"), b)
        # 建会话那段来自瞬时量的积分（不是 init_gate_secs 30 s / init_backoff_secs 12 s
        # 那样按耗时累计算出来的 0.5 / 0.2）
        self.assertEqual(c, "运行·协程去向 | 平均有几个协程在(近60s): "
                            "建会话 5.5(排队 2.0 初始化 3.0 退避 0.5) · 切邮编 0.1 · "
                            "等令牌 0.8 · 等并发 0.3 · 商品页HTTP 4.2")

    def test_pct_is_taken_from_the_report_not_recomputed_from_rates(self):
        rep = self.sample()
        rep["pct"] = dict(rep["pct"], zip_ok=1.0, init_ok=None)
        a = format_report(rep)[0]
        self.assertIn("邮编POST 4: 成功 100%", a)
        self.assertIn("建会话 4 成功 - ", a)                      # 没有样本 ⇒ "-"

    def test_missing_gauges_show_placeholders(self):
        rep = self.sample()
        rep["gauge"] = {}
        lines = format_report(rep)
        self.assertEqual(len(lines), 3)
        self.assertIn("有效 ?/? 建会话中 0(排队 0 初始化 0)", lines[0])
        self.assertIn("并发 ? 在飞 ?", lines[1])

    def test_garbage_never_raises(self):
        good = self.sample()
        # 结构不对：退成一行「格式化失败」
        structural = [None, {}, [], "x", 42, object(),
                      {"rate": {}, "avg": {}, "gauge": {}},
                      {"rate": None, "avg": None, "gauge": None, "pct": None, "occ": None},
                      {k: v for k, v in good.items() if k not in ("pct", "occ")},  # 旧形状
                      dict(good, pct=None),
                      dict(good, occ={}),
                      dict(good, rate={}),
                      dict(good, win_s=None),
                      dict(good, win_s="60"),
                      dict(good, gauge=None),
                      dict(good, gauge=[])]
        for rep in structural:
            lines = format_report(rep)
            self.assertIsInstance(lines, list, repr(rep)[:60])
            self.assertEqual(len(lines), 1, repr(rep)[:60])
            self.assertTrue(lines[0].startswith("运行 | 指标格式化失败: "), lines[0])
        # 结构对、值不对：照样三行，坏的值显示成 "?"
        valuewise = [dict(good, rate={k: "x" for k in good["rate"]}),
                     dict(good, avg={k: "slow" for k in good["avg"]}),
                     dict(good, pct={k: "high" for k in good["pct"]}),
                     dict(good, occ={k: None for k in good["occ"]}),
                     dict(good, gauge={"slots": object(), "building": "<b>"})]
        for rep in valuewise:
            lines = format_report(rep)
            self.assertEqual(len(lines), 3, repr(rep)[:60])
            self.assertTrue(all(isinstance(x, str) for x in lines))
            self.assertIn("?", "".join(lines))

    def test_number_helpers(self):
        self.assertFalse(hasattr(runstats, "_pct"))              # 旧的 _pct 已经没有了
        self.assertEqual(runstats._p(None), "-")
        self.assertEqual(runstats._p(0.75), "75%")
        self.assertEqual(runstats._p(1.0), "100%")
        self.assertEqual(runstats._p(0.333), "33%")
        self.assertEqual(runstats._p("x"), "?")
        self.assertEqual(runstats._n(3.0), "3")
        self.assertEqual(runstats._n(2.5), "2.5")
        self.assertEqual(runstats._n(12.4), "12")
        self.assertEqual(runstats._n(None), "?")
        self.assertEqual(runstats._n("x"), "?")
        self.assertEqual(runstats._s(None), "-")
        self.assertEqual(runstats._s(1.25), "1.2s")
        self.assertEqual(runstats._s("x"), "?")
        self.assertEqual(runstats._o(1.26), "1.3")
        self.assertEqual(runstats._o(0), "0.0")
        self.assertEqual(runstats._o(None), "?")
        self.assertEqual(runstats._o("x"), "?")


# ══════════════════════════════════════════════════════════════════════
# B1. session 里的计数点
# ══════════════════════════════════════════════════════════════════════
class Resp:
    def __init__(self, status=200, text="", url=DP_URL, headers=None):
        self.status_code = status
        self.text = text
        self.content = text.encode("utf-8")
        self.url = url
        self.headers = headers or {}

    def json(self):
        return json.loads(self.text)


def home_page(zip_code="10001"):
    return Resp(200, (
        "<html><head><title>Amazon.com</title></head><body>"
        '<span id="glow-ingress-line2">New York %s‌</span>' % zip_code
        + "<p>filler</p>" * 200 + "</body></html>"), url=HOME_URL)


def zip_resp(status=200, text="", **kw):
    kw.setdefault("url", ZIP_URL)
    return Resp(status, text, **kw)


def zip_ok():
    return zip_resp(200, json.dumps({"isValidAddress": 1}))


class _Jar:
    jar = [types.SimpleNamespace(name="session-id", value="000")]

    def get(self, name, default=None):
        return default


class FakeHttp:
    def __init__(self, gets=(), posts=(), clock=None, post_cost=0.0):
        self._gets = list(gets)
        self._posts = list(posts)
        self.cookies = _Jar()
        self.calls = []
        self.closed = False
        self._clock = clock
        self._post_cost = post_cost

    async def get(self, url, **kw):
        self.calls.append("GET")
        item = self._gets.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item

    async def post(self, url, **kw):
        self.calls.append("POST")
        if self._clock is not None:
            self._clock[0] += self._post_cost
        item = self._posts.pop(0)
        if isinstance(item, BaseException):
            raise item
        return item

    async def close(self):
        self.closed = True


class FakeProxy:
    def __init__(self, fail=False):
        self.fail = fail

    async def get_proxy(self):
        if self.fail:
            raise ConnectionError("no proxy")
        return None

    async def report_blocked(self):
        pass


async def _no_sleep(*_a, **_k):
    return None


def _init(rounds, proxy=None, prepare=None):
    """跑一次 initialize()。rounds 的每一项是一轮尝试用的底层 session：
    FakeHttp 的关键字参数（dict），或者现成的 FakeHttp（子类）实例。"""
    https = [r if isinstance(r, FakeHttp) else FakeHttp(**r) for r in rounds]

    def factory(*a, **kw):
        return https.pop(0)

    s = AmazonSession(proxy or FakeProxy(), zip_code="10001")
    if prepare is not None:
        prepare(s)
    with mock.patch.object(session_mod, "AsyncSession", factory), \
            mock.patch.object(session_mod.asyncio, "sleep", _no_sleep):
        ok = run(s.initialize())
    return s, ok


class CloseFailsOnce(FakeHttp):
    """close() 第一次抛异常（之后正常）。"""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.close_calls = 0

    async def close(self):
        self.close_calls += 1
        if self.close_calls == 1:
            raise RuntimeError("close failed")
        self.closed = True


class ReportBlockedFailsOnce(FakeProxy):
    def __init__(self):
        super().__init__()
        self.report_calls = 0

    async def report_blocked(self):
        self.report_calls += 1
        if self.report_calls == 1:
            raise RuntimeError("report_blocked failed")


_FUNNEL = ("init_try_ok", "init_try_home", "init_try_zip", "init_try_verify", "init_try_exc")


def _ready(http, zip_code="10001"):
    s = AmazonSession(FakeProxy(), zip_code=zip_code)
    s._session = http
    s._initialized = True
    return s


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class SessionInstrumentationTests(unittest.TestCase):
    def setUp(self):
        self.st = install_fresh_stats(self)

    def nonzero(self):
        return {k: v for k, v in self.st.c.items() if v and not k.endswith("_secs")}

    def test_homepage_200_is_counted(self):
        _, ok = _init([dict(gets=[home_page(), home_page()], posts=[zip_ok()])])
        self.assertTrue(ok)
        self.assertEqual(self.nonzero(), {
            "init_try": 1, "init_try_ok": 1, "home_total": 1, "home_200": 1,
            "zip_post": 1, "zip_ok_json": 1, "vfy_total": 1, "vfy_pass": 1})

    def test_a_challenge_served_with_200_is_counted_separately(self):
        ckpt = Resp(200, load("blockpage/checkpoint_continue.html.gz"), url=CHECKPOINT_URL)
        _init([dict(gets=[ckpt, home_page()], posts=[zip_ok()])])
        self.assertEqual((self.st.c["home_200"], self.st.c["home_200_challenge"]), (1, 1))

    def test_homepage_202_is_counted_and_waf_is_recognised(self):
        waf = Resp(202, load("blockpage/waf_challenge_202.html"), url=HOME_URL,
                   headers={"x-amzn-waf-action": "challenge"})
        _, ok = _init([dict(gets=[waf, home_page()], posts=[zip_resp(200, "")])])
        self.assertTrue(ok)                                     # 旧规则：202 照常往下走
        c = self.st.c
        self.assertEqual((c["home_total"], c["home_202"], c["home_202_waf"]), (1, 1, 1))
        self.assertEqual((c["zip_post"], c["zip_ok_nonjson"]), (1, 1))

    def test_a_bare_202_is_not_counted_as_waf(self):
        _init([dict(gets=[Resp(202, "<html></html>", url=HOME_URL), home_page()],
                    posts=[zip_ok()])])
        self.assertEqual((self.st.c["home_202"], self.st.c["home_202_waf"]), (1, 0))

    def test_other_homepage_statuses_are_counted_per_attempt(self):
        _, ok = _init([dict(gets=[Resp(503, "busy", url=HOME_URL)]) for _ in range(3)])
        self.assertFalse(ok)
        self.assertEqual(self.nonzero(), {
            "init_try": 3, "init_try_home": 3, "home_total": 3, "home_other": 3})

    def test_an_exception_on_the_homepage_get_is_counted(self):
        _, ok = _init([dict(gets=[ConnectionError("CONNECT 429")]) for _ in range(3)])
        self.assertFalse(ok)
        self.assertEqual(self.nonzero(), {"init_try": 3, "init_try_exc": 3, "home_exc": 3})

    def test_an_exception_before_the_homepage_is_not_a_homepage_exception(self):
        _, ok = _init([], proxy=FakeProxy(fail=True))
        self.assertFalse(ok)
        self.assertEqual(self.nonzero(), {"init_try": 3, "init_try_exc": 3})

    def test_init_try_funnel_names_the_step_each_attempt_stopped_at(self):
        _, ok = _init([
            dict(gets=[Resp(503, "busy", url=HOME_URL)]),                         # 首页
            dict(gets=[home_page()], posts=[zip_resp(503, "busy")] * 3),          # 邮编
            dict(gets=[home_page(), home_page("90210")], posts=[zip_ok()]),       # 验证
        ])
        self.assertFalse(ok)
        c = self.st.c
        self.assertEqual(c["init_try"], 3)
        self.assertEqual((c["init_try_home"], c["init_try_zip"], c["init_try_verify"],
                          c["init_try_exc"], c["init_try_ok"]), (1, 1, 1, 0, 0))
        self.assertEqual((c["zip_post"], c["zip_non200"], c["zip_ok_json"]), (4, 3, 1))
        self.assertEqual((c["vfy_total"], c["vfy_mismatch"]), (1, 1))

    def test_the_funnel_adds_up(self):
        _init([dict(gets=[Resp(503, "busy", url=HOME_URL)]),
               dict(gets=[ConnectionError("reset")]),
               dict(gets=[home_page(), home_page()], posts=[zip_ok()])])
        c = self.st.c
        parts = sum(c[k] for k in ("init_try_ok", "init_try_home", "init_try_zip",
                                   "init_try_verify", "init_try_exc"))
        self.assertEqual(c["init_try"], 3)
        self.assertEqual(parts, 3)
        self.assertEqual(c["init_try_ok"], 1)

    def funnel(self):
        c = self.st.c
        return {k: c[k] for k in ("init_try",) + _FUNNEL + ("home_exc",) if c[k]}

    # —— 收尾（close / report_blocked）抛异常：这一次尝试已经记过，不再记成异常 ——
    # 以前（已修）：结果记进 init_try_home / zip / verify 之后，紧接着的 close() 或
    # report_blocked() 一抛，同一次尝试又被记一次 init_try_exc，首页那步还会多记
    # 一次 home_exc（首页 GET 其实拿到了响应）。现在记过的尝试 stage = "counted"。
    def test_close_failing_after_a_bad_homepage_does_not_count_the_attempt_twice(self):
        https = [CloseFailsOnce(gets=[Resp(503, "busy", url=HOME_URL)]) for _ in range(3)]
        _, ok = _init(https)
        self.assertFalse(ok)
        self.assertEqual(self.funnel(), {"init_try": 3, "init_try_home": 3})
        self.assertEqual(self.st.c["home_other"], 3)
        self.assertEqual([h.close_calls for h in https], [2, 2, 2])  # 流程照旧：except 里再关一次

    def test_close_failing_after_a_failed_zip_step_does_not_count_the_attempt_twice(self):
        _, ok = _init([CloseFailsOnce(gets=[home_page()], posts=[zip_resp(503, "busy")] * 3),
                       dict(gets=[home_page(), home_page()], posts=[zip_ok()])])
        self.assertTrue(ok)
        self.assertEqual(self.funnel(), {"init_try": 2, "init_try_zip": 1, "init_try_ok": 1})

    def test_report_blocked_failing_after_a_failed_zip_step_does_not_count_twice(self):
        proxy = ReportBlockedFailsOnce()
        _, ok = _init([dict(gets=[home_page()], posts=[zip_resp(503, "busy")] * 3),
                       dict(gets=[home_page(), home_page()], posts=[zip_ok()])], proxy=proxy)
        self.assertTrue(ok)
        self.assertEqual(proxy.report_calls, 1)
        self.assertEqual(self.funnel(), {"init_try": 2, "init_try_zip": 1, "init_try_ok": 1})

    def test_report_blocked_failing_after_a_failed_verification_does_not_count_twice(self):
        proxy = ReportBlockedFailsOnce()
        _, ok = _init([dict(gets=[home_page(), home_page("90210")], posts=[zip_ok()]),
                       dict(gets=[home_page(), home_page()], posts=[zip_ok()])], proxy=proxy)
        self.assertTrue(ok)
        self.assertEqual(self.funnel(), {"init_try": 2, "init_try_verify": 1, "init_try_ok": 1})

    def test_the_funnel_always_adds_up_to_the_number_of_attempts(self):
        """各种收尾失败混在一起：每一次尝试恰好落进一个 init_try_* 桶。"""
        _, ok = _init([CloseFailsOnce(gets=[Resp(503, "busy", url=HOME_URL)]),
                       CloseFailsOnce(gets=[home_page()], posts=[zip_resp(503, "x")] * 3),
                       dict(gets=[home_page(), home_page("90210")], posts=[zip_ok()])],
                      proxy=ReportBlockedFailsOnce())
        self.assertFalse(ok)
        c = self.st.c
        self.assertEqual(c["init_try"], 3)
        self.assertEqual(sum(c[k] for k in _FUNNEL), 3)
        self.assertEqual(c["home_exc"], 0)

    # —— home_exc 只算「首页 GET 本身抛了异常」——
    def test_an_exception_after_the_homepage_answered_is_not_a_homepage_exception(self):
        """首页 GET 拿到了响应（stage "home" → "home_done"），之后的判断才出错：
        是 init_try_exc，不是 home_exc。这里用一个状态码不能比较大小的响应。"""
        _, ok = _init([dict(gets=[Resp(None, "<html></html>", url=HOME_URL)]) for _ in range(3)])
        self.assertFalse(ok)
        self.assertEqual(self.funnel(), {"init_try": 3, "init_try_exc": 3})
        self.assertEqual((self.st.c["home_total"], self.st.c["home_other"]), (3, 3))

    def test_an_exception_in_the_zip_step_is_not_a_homepage_exception(self):
        async def boom():
            raise RuntimeError("zip step exploded")

        _, ok = _init([dict(gets=[home_page()]) for _ in range(3)],
                      prepare=lambda s: setattr(s, "_set_zip_code", boom))
        self.assertFalse(ok)
        self.assertEqual(self.funnel(), {"init_try": 3, "init_try_exc": 3})
        self.assertEqual(self.st.c["home_200"], 3)

    def test_an_exception_in_the_verification_step_is_not_a_homepage_exception(self):
        async def boom(timeout=8.0):
            raise RuntimeError("verify step exploded")

        _, ok = _init([dict(gets=[home_page()], posts=[zip_ok()]) for _ in range(3)],
                      prepare=lambda s: setattr(s, "_verify_zip_code", boom))
        self.assertFalse(ok)
        self.assertEqual(self.funnel(), {"init_try": 3, "init_try_exc": 3})

    def test_zip_outcome_classes(self):
        """邮编 POST 的结果分布。200 + 非 JSON（含空正文、HTML、非对象 JSON）
        按旧规则算成功，单独记在 zip_ok_nonjson 里。"""
        answers = [
            (zip_ok(), True, "zip_ok_json"),
            (zip_resp(200, ""), True, "zip_ok_nonjson"),
            (zip_resp(200, "<html>x</html>"), True, "zip_ok_nonjson"),
            (zip_resp(200, "[]"), True, "zip_ok_nonjson"),
            (zip_resp(200, json.dumps({"isValidAddress": 0})), False, "zip_rejected"),
            (zip_resp(503, "busy"), False, "zip_non200"),
            (zip_resp(202, "", headers={"x-amzn-waf-action": "challenge"}), False, "zip_non200"),
            (TimeoutError("read timeout"), False, "zip_exc"),
        ]
        for answer, expected_ok, counter in answers:
            before = dict(self.st.c)
            ok = run(_ready(FakeHttp(posts=[answer]))._set_zip_code())
            self.assertIs(ok, expected_ok, counter)
            delta = {k: self.st.c[k] - before[k] for k in COUNTERS
                     if self.st.c[k] != before[k] and not k.endswith("_secs")}
            self.assertEqual(delta, {"zip_post": 1, counter: 1}, counter)
        c = self.st.c
        self.assertEqual(c["zip_post"], len(answers))
        self.assertEqual(c["zip_ok_json"] + c["zip_ok_nonjson"],
                         sum(1 for _, ok, _ in answers if ok))

    def test_no_post_no_count(self):
        """底层 session 还没建：不发 POST，也不记任何邮编计数。"""
        s = AmazonSession(FakeProxy(), zip_code="10001")
        self.assertFalse(run(s._set_zip_code()))
        self.assertEqual(self.nonzero(), {})

    def test_zip_secs_accumulates_the_time_spent_in_the_post(self):
        clock = [500.0]
        fake_time = types.SimpleNamespace(monotonic=lambda: clock[0])
        with mock.patch.object(session_mod, "time", fake_time):
            http = FakeHttp(posts=[zip_ok(), zip_resp(503, "x"), TimeoutError("slow")],
                            clock=clock, post_cost=1.5)
            s = _ready(http)
            for _ in range(3):
                run(s._set_zip_code())
        self.assertEqual(self.st.c["zip_post"], 3)
        self.assertAlmostEqual(self.st.c["zip_secs"], 4.5)       # 抛异常的那次也算进去
        self.assertEqual(self.st.report()["avg"]["zip_post_s"], 1.5)

    def test_verification_classes(self):
        cases = [
            (home_page("10001"), True, {"vfy_pass": 1}),
            (home_page("90210"), False, {"vfy_mismatch": 1}),
            (Resp(200, "<html><body>no widget</body></html>", url=HOME_URL), True,
             {"vfy_nowidget": 1}),
            (Resp(503, "busy", url=HOME_URL), False, {"vfy_non200": 1}),
            (Resp(202, load("blockpage/waf_challenge_202.html"), url=HOME_URL,
                  headers={"x-amzn-waf-action": "challenge"}), False,
             {"vfy_non200": 1, "vfy_202": 1}),
            (TimeoutError("verify timeout"), False, {"vfy_exc": 1}),
        ]
        for page, expected_ok, counters in cases:
            before = dict(self.st.c)
            ok = run(_ready(FakeHttp(gets=[page]))._verify_zip_code())
            self.assertIs(ok, expected_ok, counters)
            delta = {k: self.st.c[k] - before[k] for k in COUNTERS if self.st.c[k] != before[k]}
            self.assertEqual(delta, dict(counters, vfy_total=1), counters)


# ══════════════════════════════════════════════════════════════════════
# B2. engine 里的计数点
# ══════════════════════════════════════════════════════════════════════
_REAL_WAIT_FOR = asyncio.wait_for


async def _no_wait(aw, timeout=None):
    return await _REAL_WAIT_FOR(aw, timeout=0)


class GateSession:
    """替身：Worker._create_session_with_retry 每 new 一个就从 plan 里取一个行为。"""
    plan = []
    built = []

    def __init__(self, proxy_manager, zip_code=None):
        self.zip_code = zip_code
        self.last_init_error = ""
        self.closed = False
        self._b = GateSession.plan.pop(0)
        GateSession.built.append(self)

    async def initialize(self):
        return await self._b(self)

    async def close(self):
        self.closed = True

    def is_ready(self):
        return True


def _worker():
    w = eng.Worker("http://server.invalid", worker_id="w-test", zip_code="10001",
                   enable_screenshot=False)
    w._result_queue = asyncio.Queue()
    w._rate_limiter = None
    w._dump_degraded = False
    w.proxy_manager = FakeProxy()
    return w


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class SessionGateGaugeTests(unittest.TestCase):
    """建 session 的闸门：排队数 / 在建数在任何退出路径上都回到 0。"""

    def setUp(self):
        self.st = install_fresh_stats(self)
        GateSession.plan = []
        GateSession.built = []
        for p in (mock.patch.object(eng, "AmazonSession", GateSession),
                  mock.patch.object(eng.asyncio, "wait_for", _no_wait)):
            p.start()
            self.addCleanup(p.stop)

    def gauges(self):
        return (self.st.init_waiting, self.st.init_running)

    def _behaviour(self, result):
        seen = []

        async def b(sess):
            seen.append(self.gauges())
            if isinstance(result, BaseException):
                raise result
            return result
        return b, seen

    def test_success(self):
        b, seen = self._behaviour(True)
        GateSession.plan = [b]
        s = run(_worker()._create_session_with_retry(delay=0))
        self.assertIs(s, GateSession.built[0])
        self.assertEqual(seen, [(0, 1)])                         # 初始化期间：在建 1
        self.assertEqual(self.gauges(), (0, 0))
        c = self.st.c
        self.assertEqual((c["init_calls"], c["init_ok"], c["init_fail"], c["init_gate_waits"]),
                         (1, 1, 0, 1))

    def test_failure_on_every_attempt(self):
        GateSession.plan = [self._behaviour(False)[0] for _ in range(3)]
        w = _worker()
        self.assertIsNone(run(w._create_session_with_retry(max_attempts=3, delay=0)))
        self.assertEqual(self.gauges(), (0, 0))
        c = self.st.c
        self.assertEqual((c["init_calls"], c["init_ok"], c["init_fail"], c["init_gate_waits"]),
                         (3, 0, 3, 3))
        self.assertTrue(all(s.closed for s in GateSession.built))

    def test_ok_after_failures(self):
        GateSession.plan = [self._behaviour(False)[0], self._behaviour(False)[0],
                            self._behaviour(True)[0]]
        s = run(_worker()._create_session_with_retry(max_attempts=3, delay=0))
        self.assertIs(s, GateSession.built[2])
        c = self.st.c
        self.assertEqual((c["init_calls"], c["init_ok"], c["init_fail"]), (3, 1, 2))
        self.assertGreaterEqual(c["init_secs"], 0.0)
        self.assertIsNotNone(self.st.report()["avg"]["init_s"])

    def test_an_exception_inside_initialize_still_balances_the_gauges(self):
        GateSession.plan = [self._behaviour(RuntimeError("boom"))[0]]
        with self.assertRaises(RuntimeError):                    # 流程不变：照旧往外抛
            run(_worker()._create_session_with_retry(delay=0))
        self.assertEqual(self.gauges(), (0, 0))
        c = self.st.c
        self.assertEqual((c["init_calls"], c["init_ok"], c["init_fail"]), (1, 0, 1))

    def test_cancellation_inside_initialize_still_balances_the_gauges(self):
        seen = []

        async def hang(sess):
            seen.append(self.gauges())
            await asyncio.Event().wait()

        GateSession.plan = [hang]

        async def go():
            t = asyncio.ensure_future(_worker()._create_session_with_retry(delay=0))
            while not seen:
                await asyncio.sleep(0)
            t.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t

        run(go())
        self.assertEqual(seen, [(0, 1)])
        self.assertEqual(self.gauges(), (0, 0))
        self.assertEqual((self.st.c["init_calls"], self.st.c["init_fail"]), (1, 1))

    def test_coroutines_queued_at_the_gate_are_counted_and_cancellation_there_balances(self):
        state = {}

        async def held(sess):
            state["in_a"] = True
            await state["release"].wait()
            return True

        GateSession.plan = [held, self._behaviour(True)[0]]

        async def go():
            state["release"] = asyncio.Event()
            w = _worker()
            w._session_init_sem = asyncio.Semaphore(1)
            a = asyncio.ensure_future(w._create_session_with_retry(delay=0))
            while not state.get("in_a"):
                await asyncio.sleep(0)
            b = asyncio.ensure_future(w._create_session_with_retry(delay=0))
            for _ in range(5):
                await asyncio.sleep(0)
            during = self.gauges()                               # A 在建、B 在闸门外排队
            b.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await b
            after_cancel = self.gauges()
            state["release"].set()
            sess = await a
            return during, after_cancel, sess

        during, after_cancel, sess = run(go())
        self.assertEqual(during, (1, 1))
        self.assertEqual(after_cancel, (0, 1))
        self.assertIs(sess, GateSession.built[0])
        self.assertEqual(self.gauges(), (0, 0))
        self.assertEqual(self.st.c["init_gate_waits"], 1)        # B 没进过闸门
        self.assertEqual(self.st.c["init_calls"], 1)


class _ReadySession:
    zip_code = "10001"

    def is_ready(self):
        return True

    async def close(self):
        pass


def _returns(result, clock=None, cost=0.0):
    """GateSession 的一种行为：（拨钟 cost 秒后）initialize() 返回 result。"""
    async def b(sess):
        if clock is not None:
            clock.advance(cost)
        return result
    return b


_ENTRIES = (("ensure_ready", lambda slot: slot.ensure_ready()),
            ("rotate", lambda slot: slot.rotate("测试")))


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.engine")
class BuildingGaugeTests(unittest.TestCase):
    """RunStats.building：此刻在建 session 的协程数。两个入口（SessionSlot.ensure_ready
    与 rotate）各自 += / -= 包住 _create_session_with_retry，任何退出路径都要回到 0。"""

    def setUp(self):
        self.st = install_fresh_stats(self)

    def _slot(self, create):
        w = _worker()
        w._create_session_with_retry = create
        slot = eng.SessionSlot(w)
        slot._last_rotate_time = -1e9                # rotate 的 5 秒防抖不挡路
        return slot

    def _create(self, outcome, seen):
        async def create(max_attempts=3, delay=5):
            seen.append(self.st.building)
            if isinstance(outcome, BaseException):
                raise outcome
            return outcome
        return create

    def test_building_returns_to_zero_after_success_failure_and_exception(self):
        for entry_name, entry in _ENTRIES:
            for outcome_name, outcome in (("success", _ReadySession()), ("failure", None),
                                          ("exception", RuntimeError("boom"))):
                with self.subTest(entry=entry_name, outcome=outcome_name):
                    seen = []
                    slot = self._slot(self._create(outcome, seen))
                    if isinstance(outcome, BaseException):
                        with self.assertRaises(RuntimeError):    # 流程不变：照旧往外抛
                            run(entry(slot))
                    else:
                        out = run(entry(slot))
                        if entry_name == "ensure_ready":
                            self.assertIs(out, outcome is not None)
                        self.assertIs(slot.session, outcome)
                    self.assertEqual(seen, [1])                  # 建的时候：1
                    self.assertEqual(self.st.building, 0)        # 出来以后：0

    def test_building_returns_to_zero_when_the_build_is_cancelled(self):
        for entry_name, entry in _ENTRIES:
            with self.subTest(entry=entry_name):
                seen = []

                async def hang(max_attempts=3, delay=5):
                    seen.append(self.st.building)
                    await asyncio.Event().wait()

                slot = self._slot(hang)

                async def go():
                    t = asyncio.ensure_future(entry(slot))
                    while not seen:
                        await asyncio.sleep(0)
                    during = self.st.building
                    t.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await t
                    return during

                self.assertEqual(run(go()), 1)
                self.assertEqual(self.st.building, 0)

    def test_concurrent_builds_count_one_per_coroutine(self):
        state = {"n": 0}

        async def held(max_attempts=3, delay=5):
            state["n"] += 1
            await state["release"].wait()
            return _ReadySession()

        async def go():
            state["release"] = asyncio.Event()
            slots = [self._slot(held) for _ in range(3)]
            tasks = [asyncio.ensure_future(slots[0].ensure_ready()),
                     asyncio.ensure_future(slots[1].ensure_ready()),
                     asyncio.ensure_future(slots[2].rotate("测试"))]
            while state["n"] < 3:
                await asyncio.sleep(0)
            peak = self.st.building
            state["release"].set()
            await asyncio.gather(*tasks)
            return peak

        self.assertEqual(run(go()), 3)
        self.assertEqual(self.st.building, 0)

    def test_no_build_no_count(self):
        seen = []
        slot = self._slot(self._create(_ReadySession(), seen))
        slot.session = _ReadySession()
        self.assertTrue(run(slot.ensure_ready()))                # 手里的 session 还能用：不建
        slot._last_rotate_time = _real_time.monotonic()
        run(slot.rotate("测试"))                                  # 5 秒防抖内：不建
        self.assertEqual(seen, [])
        self.assertEqual(self.st.building, 0)

    def test_building_covers_the_gate_the_initialization_and_the_backoff(self):
        """真的 _create_session_with_retry：初始化时 building = 1、init_running = 1；
        两次尝试之间退避时 init_waiting / init_running 都是 0，building 仍是 1。"""
        obs = []

        def snap(tag):
            obs.append((tag, self.st.building, self.st.init_waiting, self.st.init_running))

        async def failing(sess):
            snap("init")
            return False

        async def ok(sess):
            snap("init")
            return True

        async def fake_wait_for(aw, timeout=None):
            aw.close()
            snap("backoff")
            raise asyncio.TimeoutError

        GateSession.plan, GateSession.built = [failing, ok], []
        with mock.patch.object(eng, "AmazonSession", GateSession), \
                mock.patch.object(eng.asyncio, "wait_for", fake_wait_for):
            slot = eng.SessionSlot(_worker())
            self.assertTrue(run(slot.ensure_ready()))
        self.assertEqual(obs, [("init", 1, 0, 1), ("backoff", 1, 0, 0), ("init", 1, 0, 1)])
        self.assertEqual((self.st.building, self.st.init_waiting, self.st.init_running), (0, 0, 0))


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.engine")
class InitBackoffTests(unittest.TestCase):
    """init_backoff_secs：_create_session_with_retry 两次尝试之间等的秒数（含被关停打断的那次）；
    以及同一条路径上三个瞬时量的时间积分（occ 的 building / init_gate / init / init_backoff）。

    engine 和 runstats 用同一个手拨的钟：前者量各段耗时，后者给瞬时量积分。"""

    def setUp(self):
        self.clock = use_clock(self, FakeClock(), eng, runstats)
        self.st = install_fresh_stats(self)      # 在换钟之后建：_t0 = _gt = 5000
        self.assertEqual((self.st._t0, self.st._gt), (5000.0, 5000.0))
        self.waits = []
        self.shutdown_after = None
        GateSession.plan, GateSession.built = [], []

        async def fake_wait_for(aw, timeout=None):
            aw.close()                                   # shutdown_event.wait()：不真等
            self.waits.append(timeout)
            if self.shutdown_after is not None:          # 关停事件在等待中途触发
                self.clock.advance(self.shutdown_after)
                return None
            self.clock.advance(timeout)
            raise asyncio.TimeoutError

        for p in (mock.patch.object(eng, "AmazonSession", GateSession),
                  mock.patch.object(eng.asyncio, "wait_for", fake_wait_for)):
            p.start()
            self.addCleanup(p.stop)

    def occ(self, rep):
        return {k: rep["occ"][k] for k in ("building", "init_gate", "init", "init_backoff")}

    def test_the_delay_between_attempts_is_accumulated(self):
        GateSession.plan = [_returns(False, self.clock, 2.0) for _ in range(3)]
        self.assertIsNone(run(_worker()._create_session_with_retry(max_attempts=3, delay=3)))
        self.assertEqual(self.waits, [3, 3])                     # 最后一次失败之后不再等
        c = self.st.c
        self.assertAlmostEqual(c["init_backoff_secs"], 6.0)
        self.assertAlmostEqual(c["init_secs"], 6.0)              # 两种耗时分开记
        rep = self.st.report(now=self.st._t0 + 60.0)
        # 初始化 3 × 2 s 来自 init_running 的积分；直接调 _create_session_with_retry
        # 不经过 SessionSlot，building 没有加 ⇒ 退避这一项（building − 排队 − 初始化）是 0
        self.assertEqual(self.occ(rep), {"building": 0.0, "init_gate": 0.0, "init": 0.1,
                                         "init_backoff": 0.0})

    def test_occupancy_of_a_slot_build_with_backoff(self):
        """经过 SessionSlot.ensure_ready：失败、退避 3 s、失败、退避 3 s、成功，
        每次初始化 2 s ⇒ 在建 12 s，其中初始化 6 s、退避 6 s。"""
        GateSession.plan = [_returns(False, self.clock, 2.0), _returns(False, self.clock, 2.0),
                            _returns(True, self.clock, 2.0)]
        slot = eng.SessionSlot(_worker())
        self.assertTrue(run(slot.ensure_ready()))
        self.assertEqual(self.waits, [3, 3])
        self.assertEqual(self.clock.t, 5012.0)
        self.assertEqual(self.st._area, {"building": 12.0, "init_waiting": 0.0,
                                         "init_running": 6.0})
        rep = self.st.report(now=5060.0)
        self.assertEqual(self.occ(rep), {"building": 0.2, "init_gate": 0.0, "init": 0.1,
                                         "init_backoff": 0.1})
        self.assertEqual((rep["rate"]["init_calls"], rep["avg"]["init_s"]), (3.0, 2.0))
        self.assertEqual({k: rep["gauge"][k] for k in GAUGES}, dict.fromkeys(GAUGES, 0))

    def test_occupancy_of_coroutines_queued_at_the_gate(self):
        """闸门只放 1 个：A 初始化 10 s，B 在门外排这 10 s，再自己初始化 10 s。"""
        state = {}

        async def held(sess):
            state["in_a"] = True
            await state["release"].wait()
            self.clock.advance(10.0)
            return True

        GateSession.plan = [held, _returns(True, self.clock, 10.0)]

        async def go():
            state["release"] = asyncio.Event()
            w = _worker()
            w._session_init_sem = asyncio.Semaphore(1)
            a = asyncio.ensure_future(eng.SessionSlot(w).ensure_ready())
            while not state.get("in_a"):
                await asyncio.sleep(0)
            b = asyncio.ensure_future(eng.SessionSlot(w).ensure_ready())
            for _ in range(5):
                await asyncio.sleep(0)
            during = (self.st.building, self.st.init_waiting, self.st.init_running)
            state["release"].set()
            return during, await asyncio.gather(a, b)

        during, results = run(go())
        self.assertEqual(during, (2, 1, 1))
        self.assertEqual(results, [True, True])
        self.assertEqual(self.clock.t, 5020.0)
        # 在建：A 10 s + B 20 s；排队：B 10 s；初始化：A 10 s + B 10 s
        self.assertEqual(self.st._area, {"building": 30.0, "init_waiting": 10.0,
                                         "init_running": 20.0})
        self.assertEqual(self.occ(self.st.report(now=5060.0)),
                         {"building": 0.5, "init_gate": 0.17, "init": 0.33, "init_backoff": 0.0})

    def test_a_build_still_in_progress_is_counted_before_it_ends(self):
        """卡在 initialize() 里 60 s 还没出来：这 60 s 已经算进 occ，
        而「次数 / 平均耗时」要等它结束才有。"""
        entered = []

        async def hang(sess):
            entered.append(1)
            await asyncio.Event().wait()

        GateSession.plan = [hang]

        async def go():
            t = asyncio.ensure_future(eng.SessionSlot(_worker()).ensure_ready())
            while not entered:
                await asyncio.sleep(0)
            self.clock.advance(60.0)
            rep = self.st.report()                               # 读（手拨的）钟：5060
            t.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t
            return rep

        rep = run(go())
        self.assertEqual(rep["win_s"], 60.0)
        self.assertEqual(self.occ(rep), {"building": 1.0, "init_gate": 0.0, "init": 1.0,
                                         "init_backoff": 0.0})
        self.assertEqual({k: rep["gauge"][k] for k in GAUGES},
                         {"building": 1, "init_waiting": 0, "init_running": 1})
        self.assertEqual(rep["rate"]["init_calls"], 0.0)
        self.assertIsNone(rep["avg"]["init_s"])
        self.assertEqual((self.st.building, self.st.init_waiting, self.st.init_running),
                         (0, 0, 0))                              # 取消以后配平

    def test_no_backoff_when_the_first_attempt_succeeds(self):
        GateSession.plan = [_returns(True)]
        self.assertIsNotNone(run(_worker()._create_session_with_retry(delay=3)))
        self.assertEqual(self.waits, [])
        self.assertEqual(self.st.c["init_backoff_secs"], 0)

    def test_backoff_before_a_later_success(self):
        GateSession.plan = [_returns(False), _returns(True)]
        self.assertIsNotNone(run(_worker()._create_session_with_retry(delay=1)))
        self.assertEqual(self.waits, [1])
        self.assertAlmostEqual(self.st.c["init_backoff_secs"], 1.0)

    def test_a_backoff_cut_short_by_shutdown_counts_what_was_waited(self):
        self.shutdown_after = 1.25
        GateSession.plan = [_returns(False), _returns(True)]
        w = _worker()
        self.assertIsNone(run(w._create_session_with_retry(delay=3)))
        self.assertEqual(w._last_session_init_error, eng._SHUTTING_DOWN)
        self.assertEqual(len(GateSession.built), 1)              # 没有第二次尝试
        self.assertAlmostEqual(self.st.c["init_backoff_secs"], 1.25)
        self.assertEqual((self.st.init_waiting, self.st.init_running), (0, 0))


if _HAVE_CURL:
    class ScriptedSession(AmazonSession):
        """真的 AmazonSession，只有 fetch / solve_captcha 是回放。

        ``clock`` + ``fetch_cost``：每次 fetch 把钟拨过这么多秒（量 HTTP 耗时用）。
        ``solves``：solve_captcha 依次返回的结果，放完后一律 False。"""

        def __init__(self, responses, zip_code="10001", clock=None, fetch_cost=0.0,
                     solves=()):
            super().__init__(FakeProxy(), zip_code=zip_code)
            self._script = list(responses)
            self._last = self._script[-1] if self._script else None
            self._clock = clock
            self._fetch_cost = fetch_cost
            self._solves = list(solves)
            self.fetch_calls = 0

        def is_ready(self):
            return True

        async def fetch_product_page(self, asin, max_recv_speed=0):
            self.fetch_calls += 1
            if self._clock is not None:
                self._clock.advance(self._fetch_cost)
            return self._script.pop(0) if self._script else self._last

        async def solve_captcha(self, response):
            return self._solves.pop(0) if self._solves else False

    class NotBlockedSession(ScriptedSession):
        """is_blocked 一律说「没被封」：让页面落到解析层那两个拦截分支
        （「[验证码拦截]」/「[API封锁]」）。"""

        def is_blocked(self, response):
            return False


class FakeSlot:
    """ready：True / False，或者一串依次返回的结果（放完后 True）。"""

    def __init__(self, session, ready=True, zip_ok=True):
        self.session = session
        self._ready = list(ready) if isinstance(ready, (list, tuple)) else ready
        self._zip_ok = zip_ok
        self.last_init_error = ""
        self.rotations = []

    async def ensure_ready(self):
        if isinstance(self._ready, list):
            return self._ready.pop(0) if self._ready else True
        return self._ready

    async def ensure_zip(self, target_zip):
        return self._zip_ok

    async def repost_zip(self, target_zip):
        return False

    async def rotate(self, reason="轮换"):
        self.rotations.append(reason)

    async def rotate_on_empty(self, asin, reason=""):
        pass

    def note_success(self):
        pass

    def should_rotate_proactive(self):
        return False


PRODUCT_HTML = (
    "<html><head><title>Widget</title></head><body>"
    '<span id="glow-ingress-line2">New York 10001</span>'
    '<span id="productTitle">Acme Widget, 2 Pack</span>'
    '<a id="bylineInfo">Brand: Acme</a>'
    '<div id="corePrice_feature_div"><span class="a-price">'
    '<span class="a-offscreen">$19.99</span></span></div>'
    '<div id="availability"><span>In Stock</span></div>'
    + "<p>filler</p>" * 300 + "</body></html>")


def blank_page():
    return "<html><head></head><body>" + "<p>nothing here</p>" * 400 + "</body></html>"


#: 解析层认得出、但（被 NotBlockedSession 放过的）两种拦截页。
CAPTCHA_PAGE = ("<html><head><title>Robot Check</title></head><body>"
                '<form action="/errors/validateCaptcha"></form>'
                + "<p>filler</p>" * 300 + "</body></html>")
API_BLOCK_PAGE = ("<html><body><!-- To discuss automated access to Amazon data please "
                  "contact api-services-support@amazon.com. --><p>x</p></body></html>")


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.session")
class ProductPageCounterTests(unittest.TestCase):
    def setUp(self):
        self.st = install_fresh_stats(self)
        p = mock.patch.object(config, "DELIVERY_RETRY_MAX", 0)
        p.start()
        self.addCleanup(p.stop)

    def drive(self, responses, session_cls=None, worker_hook=None, session_kw=None,
              **slot_kw):
        async def go():
            w = _worker()
            if worker_hook:
                worker_hook(w)
            sess = (session_cls or ScriptedSession)(responses, **(session_kw or {}))
            slot = FakeSlot(sess, **slot_kw)
            task = {"id": 1, "asin": ASIN, "zip_code": "10001", "lease_epoch": 0,
                    "needs_screenshot": False}
            with mock.patch.object(eng.asyncio, "sleep", _no_sleep):
                out = await w._process_task(task, slot)
            return out, sess, slot
        return run(go())

    def dp(self):
        """商品页的次数计数器（不含 *_secs 耗时累计）。"""
        return {k: v for k, v in self.st.c.items()
                if k.startswith("dp_") and not k.endswith("_secs") and v}

    def test_each_exit_of_a_product_request(self):
        n = config.MAX_RETRIES
        ckpt = load("blockpage/checkpoint_continue.html.gz")
        waf = load("blockpage/waf_challenge_202.html")
        cases = [
            ("checkpoint", [Resp(200, ckpt, url=CHECKPOINT_URL)], {"dp_req": n, "dp_challenge": n}),
            ("waf 202", [Resp(202, waf, headers={"x-amzn-waf-action": "challenge"})],
             {"dp_req": n, "dp_challenge": n}),
            ("bare 202", [Resp(202, blank_page())], {"dp_req": n, "dp_challenge": n}),
            ("unknown page", [Resp(200, blank_page())], {"dp_req": n}),     # ⇒ dp_other
            ("503", [Resp(503, "x" * 2000)], {"dp_req": 1, "dp_blocked": 1}),
            ("captcha", [Resp(200, load("blockpage/continue_interstitial.html"))],
             {"dp_req": 1, "dp_blocked": 1}),
            ("no response", [None], {"dp_req": n, "dp_none": n}),
            ("good page", [Resp(200, PRODUCT_HTML)], {"dp_req": 1, "dp_ok": 1}),
            ("404", [Resp(404, "<html>gone</html>" * 100)], {"dp_req": 1, "dp_ok": 1}),
            ("checkpoint then good", [Resp(200, ckpt, url=CHECKPOINT_URL), Resp(200, PRODUCT_HTML)],
             {"dp_req": 2, "dp_challenge": 1, "dp_ok": 1}),
        ]
        for name, responses, expected in cases:
            self.st.c = dict.fromkeys(COUNTERS, 0)
            self.drive(responses)
            self.assertEqual(self.dp(), expected, name)

    def test_parser_detected_blocks_count_as_blocked(self):
        """session.is_blocked 放过、解析层认出来的验证码页 / API 封锁页：
        走「[验证码拦截]」/「[API封锁]」分支，每次都记 dp_blocked。"""
        n = config.MAX_RETRIES
        for name, page in (("captcha", CAPTCHA_PAGE), ("api block", API_BLOCK_PAGE)):
            with self.subTest(page=name):
                self.st.c = dict.fromkeys(COUNTERS, 0)
                out, sess, slot = self.drive([Resp(200, page)], session_cls=NotBlockedSession)
                self.assertEqual(sess.fetch_calls, n)
                self.assertEqual(slot.rotations, ["页面拦截"] * n)   # 确实走的是解析层分支
                self.assertEqual(self.dp(), {"dp_req": n, "dp_blocked": n})

    def test_a_captcha_solved_by_ocr_is_a_request_without_a_known_exit(self):
        """OCR 解开验证码后原地重采：那一次请求不记任何出口 ⇒ 落进 dp_other。"""
        n = config.MAX_RETRIES
        self.drive([Resp(200, CAPTCHA_PAGE)], session_cls=NotBlockedSession,
                   session_kw={"solves": [True]})
        self.assertEqual(self.dp(), {"dp_req": n + 1, "dp_blocked": n})
        rep = self.st.report(now=self.st._t0 + 60.0)
        self.assertEqual(rep["rate"]["dp_other"], 1.0)

    def test_not_ready_attempts_are_counted_and_send_no_request(self):
        n = config.MAX_RETRIES
        self.drive([], ready=False)
        self.assertEqual(self.dp(), {"dp_notready": n})
        self.st.c = dict.fromkeys(COUNTERS, 0)
        self.drive([Resp(200, PRODUCT_HTML)], ready=[False, True])
        self.assertEqual(self.dp(), {"dp_notready": 1, "dp_req": 1, "dp_ok": 1})
        # dp_notready 不是请求：不影响 dp_other
        rep = self.st.report(now=self.st._t0 + 60.0)
        self.assertEqual(rep["rate"]["dp_other"], 0.0)

    def test_a_failed_zip_switch_sends_no_request(self):
        self.drive([], zip_ok=False)
        self.assertEqual(self.dp(), {})

    def test_time_spent_waiting_for_a_token_for_the_semaphore_and_in_http(self):
        clock = FakeClock()

        class Bucket:
            rate = 5.0

            async def acquire(self):
                clock.advance(0.5)

        def hook(w):
            w._rate_limiter = Bucket()
            real_acquire = w._controller.acquire

            async def acquire(*a, **kw):
                clock.advance(0.25)
                return await real_acquire(*a, **kw)
            w._controller.acquire = acquire

        n = config.MAX_RETRIES
        with mock.patch.object(eng, "time", clock):
            self.drive([None], worker_hook=hook,
                       session_kw={"clock": clock, "fetch_cost": 2.0})
        c = self.st.c
        self.assertEqual(c["dp_req"], n)
        self.assertAlmostEqual(c["dp_token_secs"], 0.5 * n)
        self.assertAlmostEqual(c["dp_sem_secs"], 0.25 * n)
        self.assertAlmostEqual(c["dp_http_secs"], 2.0 * n)
        rep = self.st.report(now=self.st._t0 + 60.0)
        self.assertEqual((rep["avg"]["dp_token_s"], rep["avg"]["dp_sem_s"], rep["avg"]["dp_http_s"]),
                         (0.5, 0.25, 2.0))
        self.assertEqual(rep["occ"]["dp_http"], round(2.0 * n / 60, 2))

    def test_a_clock_that_steps_backwards_never_makes_the_times_negative(self):
        """三段耗时是 time.time() 的差值，墙钟可能被往回拨（NTP 校时）：
        记的是 max(0.0, 差值)，平均耗时与协程占用不会出现负数。"""
        clock = FakeClock()

        class Bucket:
            rate = 5.0

            async def acquire(self):
                clock.advance(-5.0)

        def hook(w):
            w._rate_limiter = Bucket()
            real_acquire = w._controller.acquire

            async def acquire(*a, **kw):
                clock.advance(-1.0)
                return await real_acquire(*a, **kw)
            w._controller.acquire = acquire

        n = config.MAX_RETRIES
        with mock.patch.object(eng, "time", clock):
            self.drive([None], worker_hook=hook,
                       session_kw={"clock": clock, "fetch_cost": -2.0})
        c = self.st.c
        self.assertEqual(c["dp_req"], n)
        self.assertEqual((c["dp_token_secs"], c["dp_sem_secs"], c["dp_http_secs"]),
                         (0.0, 0.0, 0.0))
        rep = self.st.report(now=self.st._t0 + 60.0)
        self.assertEqual((rep["avg"]["dp_token_s"], rep["avg"]["dp_sem_s"], rep["avg"]["dp_http_s"]),
                         (0.0, 0.0, 0.0))
        self.assertEqual((rep["occ"]["dp_token"], rep["occ"]["dp_sem"], rep["occ"]["dp_http"]),
                         (0.0, 0.0, 0.0))

    def test_without_a_rate_limiter_the_token_wait_is_zero_not_missing(self):
        clock = FakeClock()
        with mock.patch.object(eng, "time", clock):
            self.drive([Resp(200, PRODUCT_HTML)],
                       session_kw={"clock": clock, "fetch_cost": 1.5})
        rep = self.st.report(now=self.st._t0 + 60.0)
        self.assertEqual(rep["avg"]["dp_token_s"], 0.0)
        self.assertEqual(rep["avg"]["dp_http_s"], 1.5)


class _FakeHttpxResponse:
    def __init__(self, status, data):
        self.status_code = status
        self._data = data

    def json(self):
        return self._data


def fake_httpx_client(handler, calls):
    """httpx.AsyncClient 的替身：每次 post/get 交给 handler(method, url, json) 决定回应。"""
    class Client:
        def __init__(self, *a, **kw):
            pass

        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            return False

        async def post(self, url, json=None, **kw):
            calls.append(("POST", url, json))
            return handler("POST", url, json)

        async def get(self, url, **kw):
            calls.append(("GET", url, None))
            return handler("GET", url, None)
    return Client


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.engine")
class StoredCounterTests(unittest.TestCase):
    def setUp(self):
        self.st = install_fresh_stats(self)
        p = mock.patch.object(eng.asyncio, "sleep", _no_sleep)
        p.start()
        self.addCleanup(p.stop)

    def _submit(self, handler, batch):
        calls = []
        w = _worker()
        with mock.patch.object(eng.httpx, "AsyncClient", fake_httpx_client(handler, calls)):
            run(w._submit_batch(batch))
        return w, calls

    def test_stored_is_what_the_server_accepted(self):
        w, calls = self._submit(lambda m, u, j: _FakeHttpxResponse(200, {"accepted": 3, "stale": 1}),
                                [{"task_id": i} for i in range(4)])
        self.assertEqual(len(calls), 1)
        self.assertEqual(self.st.c["stored"], 3)
        self.assertEqual(w._stats["accepted"], 3)
        w, _ = self._submit(lambda m, u, j: _FakeHttpxResponse(200, {"accepted": 0, "stale": 2}),
                            [{"task_id": 1}, {"task_id": 2}])
        self.assertEqual(self.st.c["stored"], 3)

    def test_the_per_item_fallback_counts_only_successful_results(self):
        def handler(method, url, body):
            if url.endswith("/api/tasks/result/batch"):
                return _FakeHttpxResponse(500, {})
            if body.get("task_id") == 4:
                return _FakeHttpxResponse(200, {"ok": False, "stale": True})
            return _FakeHttpxResponse(200, {"ok": True})

        batch = [{"task_id": 1, "asin": "A"}, {"task_id": 2, "asin": "B"},
                 {"task_id": 3, "success": False, "error_type": "blocked"},
                 {"task_id": 4, "asin": "D"}]
        w, calls = self._submit(handler, batch)
        self.assertEqual(sum(1 for c in calls if c[1].endswith("/batch")), 3)
        self.assertEqual(self.st.c["stored"], 2)                 # 失败结果、过期结果都不算
        self.assertEqual(w._stats["accepted"], 3)                # 旧计数照旧（失败结果也算 accepted）
        self.assertEqual(w._stats["stale"], 1)


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.engine")
class ZipSwitchCounterTests(unittest.TestCase):
    def setUp(self):
        self.st = install_fresh_stats(self)

    def _slot(self, ok=True, cost=0.0, clock=None):
        w = _worker()
        slot = eng.SessionSlot(w)

        class Sess:
            zip_code = "10001"
            calls = []

            async def change_zip_code(self_, target, verify=True):
                self_.calls.append((target, verify))
                if clock is not None:
                    clock[0] += cost
                if ok:
                    self_.zip_code = target
                return ok

        slot.session = Sess()
        return slot

    def test_only_real_switches_are_counted(self):
        slot = self._slot()
        self.assertTrue(run(slot.ensure_zip("10001")))           # 同邮编：不切
        self.assertTrue(run(slot.ensure_zip("")))                # 没有目标
        slot.session = None
        self.assertTrue(run(slot.ensure_zip("90210")))           # 没有 session
        self.assertEqual({k: v for k, v in self.st.c.items() if v}, {})

    def test_success_failure_and_time(self):
        clock = [100.0]
        fake_time = types.SimpleNamespace(monotonic=lambda: clock[0])
        with mock.patch.object(eng, "time", fake_time):
            self.assertTrue(run(self._slot(ok=True, cost=2.0, clock=clock).ensure_zip("90210")))
            self.assertFalse(run(self._slot(ok=False, cost=1.0, clock=clock).ensure_zip("90210")))
        c = self.st.c
        self.assertEqual((c["zsw_total"], c["zsw_ok"], c["zsw_fail"]), (2, 1, 1))
        self.assertAlmostEqual(c["zsw_secs"], 3.0)
        self.assertEqual(self.st.report()["avg"]["zip_switch_s"], 1.5)

    # 以前（已修）：change_zip_code 抛异常或协程被取消时 zsw_ok / zsw_fail / zsw_secs
    # 都不记，「切邮编成功率」的分母比分子多出一截。现在三者都在 finally 里记，
    # 异常 / 取消算一次失败。异常本身照旧往外抛（流程不变）。
    def test_a_switch_that_raises_is_a_failure_and_its_time_is_counted(self):
        clock = FakeClock()
        slot = self._slot()

        async def boom(target, verify=True):
            clock.advance(1.5)
            raise RuntimeError("boom")

        slot.session.change_zip_code = boom
        with mock.patch.object(eng, "time", clock):
            with self.assertRaises(RuntimeError):
                run(slot.ensure_zip("90210"))
        c = self.st.c
        self.assertEqual((c["zsw_total"], c["zsw_ok"], c["zsw_fail"]), (1, 0, 1))
        self.assertAlmostEqual(c["zsw_secs"], 1.5)
        self.assertEqual(self.st.report()["pct"]["zsw_ok"], 0.0)

    def test_a_cancelled_switch_is_a_failure_and_its_time_is_counted(self):
        clock = FakeClock()
        slot = self._slot()
        entered = []

        async def hang(target, verify=True):
            entered.append(1)
            clock.advance(4.0)
            await asyncio.Event().wait()

        slot.session.change_zip_code = hang

        async def go():
            t = asyncio.ensure_future(slot.ensure_zip("90210"))
            while not entered:
                await asyncio.sleep(0)
            t.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await t

        with mock.patch.object(eng, "time", clock):
            run(go())
        c = self.st.c
        self.assertEqual((c["zsw_total"], c["zsw_ok"], c["zsw_fail"]), (1, 0, 1))
        self.assertAlmostEqual(c["zsw_secs"], 4.0)

    def test_switch_counters_always_balance(self):
        outcomes = [True, False, RuntimeError("boom"), True]
        for outcome in outcomes:
            slot = self._slot()

            async def change(target, verify=True, _o=outcome):
                if isinstance(_o, BaseException):
                    raise _o
                return _o

            slot.session.change_zip_code = change
            try:
                run(slot.ensure_zip("90210"))
            except RuntimeError:
                pass
        c = self.st.c
        self.assertEqual((c["zsw_total"], c["zsw_ok"], c["zsw_fail"]), (4, 2, 2))

    def test_the_verify_flag_still_follows_the_zip_verify_mode(self):
        for mode, verify in (("on_fetch", False), ("standalone", True)):
            with mock.patch.object(config, "ZIP_VERIFY_MODE", mode):
                slot = self._slot()
                type(slot.session).calls = []
                run(slot.ensure_zip("90210"))
                self.assertEqual(slot.session.calls, [("90210", verify)], mode)


# ══════════════════════════════════════════════════════════════════════
# C. 上报链路：_run_report → 心跳 → /api/workers → workers.html
# ══════════════════════════════════════════════════════════════════════
@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.engine")
class RunReportTests(unittest.TestCase):
    def setUp(self):
        self.st = install_fresh_stats(self)

    def _slot_with(self, w, session):
        slot = eng.SessionSlot(w)
        slot.session = session
        return slot

    def test_shape_and_ready_slot_count(self):
        w = _worker()
        ready = types.SimpleNamespace(is_ready=lambda: True)
        not_ready = types.SimpleNamespace(is_ready=lambda: False)
        w._slots = {self._slot_with(w, ready), self._slot_with(w, ready),
                    self._slot_with(w, not_ready), self._slot_with(w, None)}
        self.st.inc("dp_req", 7)
        self.st.building, self.st.init_waiting = 3, 2
        lines = []
        with mock.patch.object(eng, "format_report",
                               lambda rep: lines.append(rep) or ["a", "b", "c"]):
            rep = w._run_report()
        self.assertEqual(set(rep), {"win_s", "rate", "pct", "avg", "occ", "gauge"})
        self.assertNotIn("total", rep)                           # 不上报累计值
        self.assertEqual(rep["gauge"], {
            "slots": 4, "slots_ready": 2,
            "concurrency": w._controller.current_concurrency,
            "inflight": w._metrics.inflight,
            "building": 3, "init_waiting": 2, "init_running": 0})
        self.assertGreater(rep["rate"]["dp_req"], 0)
        self.assertIn("dp_other", rep["rate"])
        self.assertEqual(len(lines), 1)                          # 日志行用的是同一份报告
        for k in rep:
            self.assertEqual(rep[k], lines[0][k], k)
        json.dumps(rep, allow_nan=False)

    def test_the_report_carries_pct_and_occ_for_the_page(self):
        """以前（已修）：Worker._run_report 只挑了 ``("win_s", "rate", "avg", "gauge")``
        四块上报，``pct`` 与 ``occ`` 没带上 —— workers.html 的 pctText 只能退回「每分钟数
        四舍五入后相除」（7/7 次邮编 POST 在 62 秒窗口里显示成 99%），「协程·建会话」
        「协程·请求」两项永远是 "-"。现在六块都报，且和日志行用的是同一份报告。"""
        self.st._gauge_set("init_running", 1)
        self.st.inc("zip_post", 7)
        self.st.inc("zip_ok_json", 7)
        rep = _worker()._run_report()
        self.assertEqual(set(rep), {"win_s", "rate", "pct", "avg", "occ", "gauge"})
        self.assertEqual(set(rep["pct"]), {"init_ok", "home_202", "zip_ok", "vfy_pass", "zsw_ok"})
        self.assertEqual(rep["pct"]["zip_ok"], 1.0)
        self.assertEqual(set(rep["occ"]), {"building", "init_gate", "init", "init_backoff",
                                           "zip_switch", "dp_token", "dp_sem", "dp_http"})
        self.assertEqual(rep["gauge"]["init_running"], 1)
        json.dumps(rep, allow_nan=False)

    def test_three_log_lines_are_written_per_report(self):
        w = _worker()
        with mock.patch.object(eng.logger, "info") as info:
            self.assertIsNotNone(w._run_report())
        logged = [c.args[0] for c in info.call_args_list]
        self.assertEqual(len(logged), 3, logged)
        self.assertTrue(logged[0].startswith("运行·会话 | "), logged[0])
        self.assertTrue(logged[1].startswith("运行·吞吐 | "), logged[1])
        self.assertTrue(logged[2].startswith("运行·协程去向 | "), logged[2])

    def test_a_fresh_worker_reports_zero_slots(self):
        rep = _worker()._run_report()
        self.assertEqual((rep["gauge"]["slots"], rep["gauge"]["slots_ready"]), (0, 0))

    def test_any_failure_inside_returns_none_instead_of_raising(self):
        w = _worker()

        def boom():
            raise RuntimeError("boom")

        w._slots = {self._slot_with(w, types.SimpleNamespace(is_ready=boom))}
        self.assertIsNone(w._run_report())

        w2 = _worker()
        with mock.patch.object(self.st, "report", side_effect=RuntimeError("boom")):
            self.assertIsNone(w2._run_report())
        with mock.patch.object(eng, "format_report", side_effect=RuntimeError("boom")):
            self.assertIsNone(w2._run_report())

    def test_the_worker_loop_registers_its_slot_only_while_it_runs(self):
        seen = []

        async def go():
            w = _worker()
            w._running = True
            w._task_queue = asyncio.PriorityQueue()

            async def fake_process(task, slot):
                seen.append((slot in w._slots, len(w._slots), type(slot).__name__))

            w._process_task = fake_process
            await w._task_queue.put((0, 0, {"id": 1, "asin": ASIN, "task_type": "asin"}))
            await w._task_queue.put((1, 1, None))                # 哨兵：退出
            await w._worker_loop(0)
            return w

        w = run(go())
        self.assertEqual(seen, [(True, 1, "SessionSlot")])
        self.assertEqual(w._slots, set())


@unittest.skipUnless(_HAVE_CURL, "需要 curl_cffi 才能 import worker.engine")
class SyncPayloadTests(unittest.TestCase):
    def setUp(self):
        self.st = install_fresh_stats(self)

    def _one_sync(self, w):
        calls = []

        def handler(method, url, body):
            w._running = False                                   # 跑完这一轮就停
            return _FakeHttpxResponse(200, {"settings_version": 0, "settings": {}})

        w._running = True
        with mock.patch.object(eng.httpx, "AsyncClient", fake_httpx_client(handler, calls)), \
                mock.patch.object(eng.asyncio, "wait_for", _no_wait):
            run(w._settings_sync())
        posts = [c for c in calls if c[0] == "POST"]
        self.assertEqual(len(posts), 1)
        self.assertTrue(posts[0][1].endswith("/api/worker/sync"))
        return posts[0][2]

    def test_the_heartbeat_carries_metrics_run(self):
        w = _worker()
        self.st.inc("stored", 3)
        payload = self._one_sync(w)
        m = payload["metrics"]
        for k in ("total", "success_rate", "block_rate", "latency_p50", "inflight",
                  "accepted", "stale"):
            self.assertIn(k, m)                                  # 旧键一个不少
        self.assertEqual(set(m["run"]), {"win_s", "rate", "pct", "avg", "occ", "gauge"})
        self.assertNotIn("total", m["run"])
        self.assertEqual((m["run"]["gauge"]["slots"], m["run"]["gauge"]["building"]), (0, 0))
        self.assertGreater(m["run"]["rate"]["stored"], 0)
        json.dumps(payload, allow_nan=False)
        # 真实上报的一块过 server 的白名单（server/api/fleet.py 的 _sane_run）一项不丢
        from server.api import fleet
        self.assertEqual(fleet._sane_run(m["run"]), m["run"])

    def test_without_a_report_the_payload_has_the_old_shape(self):
        w = _worker()
        w._run_report = lambda: None
        payload = self._one_sync(w)
        self.assertNotIn("run", payload["metrics"])


RUN_SAMPLE = {
    "win_s": 60.0,
    "rate": dict({k: 0.0 for k in COUNTERS if not k.endswith("_secs")}, dp_other=2.0,
                 init_calls=4.0, init_ok=3.0, home_total=4.0, home_202=2.0, vfy_202=1.0,
                 zip_post=4.0, zip_ok_json=2.0, zip_ok_nonjson=1.0,
                 dp_req=120.0, dp_ok=110.0, stored=100.0, dp_challenge=3.0,
                 dp_blocked=1.0, dp_none=4.0),
    "pct": {"init_ok": 0.75, "home_202": 0.5, "zip_ok": 0.75, "vfy_pass": 1.0, "zsw_ok": None},
    "avg": {"init_s": 2.5, "init_gate_s": None, "zip_post_s": 0.4, "zip_switch_s": None,
            "dp_token_s": 0.1, "dp_sem_s": 0.0, "dp_http_s": 2.2},
    "occ": {"building": 2.8, "init_gate": 0.5, "init": 2.0, "init_backoff": 0.3,
            "zip_switch": 0.0, "dp_token": 0.2, "dp_sem": 1.5, "dp_http": 4.0},
    "gauge": {"slots": 8, "slots_ready": 6, "concurrency": 8, "inflight": 5,
              "building": 3, "init_waiting": 1, "init_running": 2},
}


class RunSampleTests(unittest.TestCase):
    def test_the_sample_has_the_shape_of_a_real_report(self):
        """下面 server / 页面的用例都用 RUN_SAMPLE：它的形状必须和真的 report() 一致。"""
        st = RunStats()
        real = st.report(gauges={"slots": 1, "slots_ready": 1, "concurrency": 1, "inflight": 0})
        self.assertEqual(set(RUN_SAMPLE), set(real) - {"total"})
        for k in RUN_SAMPLE:
            if isinstance(real[k], dict):
                self.assertEqual(set(RUN_SAMPLE[k]), set(real[k]), k)


_SYNC_METRICS = {"success_rate": 0.98, "block_rate": 0.01, "inflight": 5, "accepted": 3,
                 "stale": 0}


def _post_sync(client, worker_id, run_=None, include_run=True):
    metrics = dict(_SYNC_METRICS)
    if include_run:
        metrics["run"] = run_
    r = client.post("/api/worker/sync", json={
        "worker_id": worker_id, "enable_screenshot": False, "metrics": metrics})
    assert r.status_code == 200, r.text


def _post_raw_sync(client, worker_id, run_text):
    """心跳请求体按原文发：``run_text`` 是 run 那一块的 JSON **原文**，可以含
    NaN / Infinity / 1e999 / 孤立代理项转义 / 超深嵌套 —— 这些 httpx 的 ``json=``
    编不出来（它用 allow_nan=False），而 server 用 Python 的 json 解析，照收不误。"""
    body = ('{"worker_id": %s, "enable_screenshot": false, "metrics": %s}'
            % (json.dumps(worker_id), json.dumps(_SYNC_METRICS)[:-1] + ', "run": ' + run_text + "}"))
    r = client.post("/api/worker/sync", content=body.encode("utf-8"),
                    headers={"content-type": "application/json"})
    assert r.status_code == 200, r.text


def _strict_json(text):
    """严格解析：NaN / Infinity / -Infinity 一律算错（浏览器的 JSON.parse 也不认）。"""
    def refuse(name):
        raise ValueError(f"非标准 JSON 常量 {name}")
    return json.loads(text, parse_constant=refuse)


_DEEP = 3000
_HUGE = str(10 ** 400)                    # 转 float 溢出的整数


def _deep_list():
    return "[" * _DEEP + "]" * _DEEP


def _deep_dict():
    return '{"a": ' * _DEEP + "1" + "}" * _DEEP


#: 心跳里的 run 原文 → /api/workers 里该 worker 的 "run" 应当是什么。
#: 坏值从所在的那一节里单独丢掉；整块不像样（不是 dict / 没有 dict 的 rate）才是 None。
POISON_RUNS = {
    "w-nan": ('{"win_s": NaN, "rate": {"dp_req": NaN, "dp_ok": 5.0}}',
              {"win_s": None, "rate": {"dp_ok": 5.0}}),
    "w-inf": ('{"win_s": 60, "rate": {"dp_req": Infinity, "dp_ok": -Infinity, "stored": 1},'
              ' "occ": {"init": Infinity, "dp_http": 1.5}}',
              {"win_s": 60, "rate": {"stored": 1}, "occ": {"dp_http": 1.5}}),
    "w-1e999": ('{"win_s": 1e999, "rate": {"dp_req": 1e999, "dp_ok": -1e999, "stored": 2}}',
                {"win_s": None, "rate": {"stored": 2}}),
    "w-surrogate": (r'{"win_s": 60.0, "rate": {"\ud800": 1, "dp_req": "\udfff", "ok\udc00": 2,'
                    r' "dp_ok": 3}, "gauge": {"slots": 1, "\ud83d": 4},'
                    r' "\ud800junk": {"dp_ok": 1}}',
                    {"win_s": 60.0, "rate": {"dp_ok": 3}, "gauge": {"slots": 1}}),
    "w-deep": ('{"win_s": 60, "rate": {"dp_req": %s, "nest": %s, "dp_ok": 1}, "pct": %s,'
               ' "deep": %s}' % (_deep_list(), _deep_dict(), _deep_dict(), _deep_list()),
               {"win_s": 60, "rate": {"dp_ok": 1}, "pct": {}}),
    "w-deep-list": (_deep_list(), None),
    "w-deep-dict": (_deep_dict(), None),
    "w-bigint": ('{"win_s": %s, "rate": {"dp_req": %s, "dp_none": -%s, "dp_ok": 7}}'
                 % (_HUGE, _HUGE, _HUGE),
                 {"win_s": None, "rate": {"dp_ok": 7}}),
    "w-bool": ('{"win_s": true, "rate": {"dp_req": true, "dp_ok": false, "stored": 4}}',
               {"win_s": None, "rate": {"stored": 4}}),
    "w-str": ('{"win_s": "60", "rate": {"dp_req": "12", "dp_ok": "<script>alert(1)</script>",'
              ' "stored": 4.5}, "avg": {"init_s": "slow", "dp_http_s": null}}',
              {"win_s": None, "rate": {"stored": 4.5}, "avg": {"dp_http_s": None}}),
    "w-unknown": (json.dumps(dict(RUN_SAMPLE, total={"dp_req": 1}, junk={"x": [1, 2]},
                                  __proto__={"polluted": 1}, constructor="x")),
                  RUN_SAMPLE),
    "w-everything": (r'{"win_s": NaN, "rate": {"dp_req": Infinity, "a": 1e999, "\ud800": 1,'
                     r' "b": "\udfff", "c": true, "d": %s, "e": %s, "f": %s, "dp_ok": 9},'
                     r' "occ": -Infinity, "junk": %s}' % (_HUGE, _deep_list(), _deep_dict(),
                                                          _deep_dict()),
                     {"win_s": None, "rate": {"dp_ok": 9}}),
    "w-no-rate": ('{"win_s": 60, "pct": {"init_ok": 1.0}}', None),
    "w-rate-list": ('{"rate": [1, 2, 3]}', None),
    "w-run-nan": ("NaN", None),
    "w-run-surrogate": (r'"\ud800"', None),
}


class FleetApiTests(unittest.TestCase):
    """server/api/fleet.py：/api/workers 的每一行多一个 "run"，由 _sane_run 按白名单重建
    （正常的一块重建出来和原来一样）；旧 worker 不报、或者报的东西不成样子，都是 None。
    心跳接口不鉴权：任何一个 worker 送来什么，/api/workers 都得照样 200，别的 worker 照常显示。"""

    def test_run_is_passed_through_and_none_for_old_workers(self):
        from tests.golden.harness import isolated_server

        with isolated_server() as (client, _ctx):
            _post_sync(client, "w-new", RUN_SAMPLE)
            _post_sync(client, "w-old", include_run=False)
            r = client.get("/api/workers")
            self.assertEqual(r.status_code, 200, r.text)
            rows = {row["worker_id"]: row for row in r.json()["workers"]}
        self.assertEqual(rows["w-new"]["run"], RUN_SAMPLE)
        self.assertIn("run", rows["w-old"])
        self.assertIsNone(rows["w-old"]["run"])
        # 旧字段不受影响
        self.assertEqual(rows["w-new"]["success_rate"], 0.98)
        self.assertEqual(rows["w-old"]["accepted"], 3)

    def test_a_run_block_that_does_not_look_right_is_dropped(self):
        from tests.golden.harness import isolated_server

        bad = {"w-list": [RUN_SAMPLE], "w-str": "<script>alert(1)</script>", "w-num": 5,
               "w-null": None, "w-empty": {}, "w-no-rate": {"win_s": 60, "gauge": {"slots": 1}},
               "w-rate-str": dict(RUN_SAMPLE, rate="x")}
        with isolated_server() as (client, _ctx):
            for wid, run_ in bad.items():
                _post_sync(client, wid, run_)
            # 以前按序列化后的大小（8192 字节）整块拒收；现在多出来的未知分节直接丢掉
            _post_sync(client, "w-big", dict(RUN_SAMPLE, junk="x" * 9000))
            _post_sync(client, "w-ok", RUN_SAMPLE)
            r = client.get("/api/workers")
            self.assertEqual(r.status_code, 200, r.text)
            rows = {row["worker_id"]: row for row in r.json()["workers"]}
        for wid in bad:
            self.assertIsNone(rows[wid]["run"], wid)
            self.assertEqual(rows[wid]["success_rate"], 0.98, wid)   # 别的字段照旧
        self.assertEqual(rows["w-big"]["run"], RUN_SAMPLE)
        self.assertEqual(rows["w-ok"]["run"], RUN_SAMPLE)

    def test_poisoned_heartbeats_never_break_the_worker_list(self):
        """NaN / Infinity / 1e999 / 孤立代理项（键和值）/ 3000 层嵌套 / 10**400 /
        布尔 / 字符串 / 未知分节：心跳照收，GET /api/workers 照样 200、响应是严格 JSON，
        有毒的那一块只丢坏的那几项，别的 worker 原样不动。"""
        from tests.golden.harness import isolated_server

        with isolated_server() as (client, _ctx):
            _post_sync(client, "w-ok", RUN_SAMPLE)
            _post_sync(client, "w-old", include_run=False)
            for wid, (text, _) in POISON_RUNS.items():
                _post_raw_sync(client, wid, text)
            r = client.get("/api/workers")
            self.assertEqual(r.status_code, 200, r.text[:500])
            r.content.decode("utf-8")                            # 严格 UTF-8（没有孤立代理项）
            rows = {row["worker_id"]: row for row in _strict_json(r.text)["workers"]}
            again = client.get("/api/workers")                   # 不是只有第一次能过
            self.assertEqual(again.status_code, 200)
        self.assertEqual(set(rows), {"w-ok", "w-old"} | set(POISON_RUNS))
        self.assertEqual(rows["w-ok"]["run"], RUN_SAMPLE)
        self.assertIsNone(rows["w-old"]["run"])
        for wid, (_, expected) in POISON_RUNS.items():
            self.assertEqual(rows[wid]["run"], expected, wid)
            self.assertEqual(rows[wid]["success_rate"], 0.98, wid)   # 别的字段照旧
            self.assertTrue(rows[wid]["online"], wid)

    def test_each_poison_alone_next_to_a_healthy_worker(self):
        """一次只放一种毒：每一种单独都不能让 /api/workers 出错（不靠别的用例碰巧挡住）。"""
        from tests.golden.harness import isolated_server

        with isolated_server() as (client, _ctx):
            for wid, (text, expected) in POISON_RUNS.items():
                with self.subTest(worker=wid):
                    for row in client.get("/api/workers").json()["workers"]:   # 上一轮的
                        client.delete(f"/api/workers/{row['worker_id']}")
                    _post_sync(client, "w-ok", RUN_SAMPLE)
                    _post_raw_sync(client, wid, text)
                    r = client.get("/api/workers")
                    self.assertEqual(r.status_code, 200, r.text[:300])
                    rows = {row["worker_id"]: row for row in _strict_json(r.text)["workers"]}
                    self.assertEqual(set(rows), {"w-ok", wid})
                    self.assertEqual(rows["w-ok"]["run"], RUN_SAMPLE)
                    self.assertEqual(rows[wid]["run"], expected)

    def test_an_exception_inside_the_sanitiser_still_leaves_the_list_working(self):
        """_sane_run 里面任何一步抛异常 ⇒ 那一块是 None，/api/workers 照样 200。"""
        from tests.golden.harness import isolated_server
        import server.app as srv

        def boom(v):
            raise RuntimeError("boom")

        with isolated_server() as (client, _ctx):
            _post_sync(client, "w-ok", RUN_SAMPLE)
            fleet_mod = srv._fleet_api                          # app 真正挂上的那个模块
            route = [rt for rt in fleet_mod.router.routes
                     if getattr(rt, "path", None) == "/api/workers"
                     and "GET" in getattr(rt, "methods", ())]
            self.assertEqual(len(route), 1)
            self.assertIs(route[0].endpoint.__globals__, fleet_mod.__dict__)
            with mock.patch.object(fleet_mod, "_finite_number", boom):
                r = client.get("/api/workers")
            self.assertEqual(r.status_code, 200, r.text)
            self.assertIsNone(r.json()["workers"][0]["run"])
            self.assertEqual(r.json()["workers"][0]["success_rate"], 0.98)
            self.assertEqual(client.get("/api/workers").json()["workers"][0]["run"], RUN_SAMPLE)


class SaneRunTests(unittest.TestCase):
    """server/api/fleet.py 的 _sane_run 本身：不原样转，按白名单重建。

    * 顶层只留 ``win_s``（有限的数，否则 None）和 rate / pct / avg / occ / gauge 五节；
    * 每节只看前 120 项，只留「ASCII 字符串键、长度 ≤ 40」→「None 或有限的、非布尔的
      int / float」（转 float 会溢出的超大整数也丢）；不是 dict 的节整个不要；
    * 不是 dict、或者没有 dict 的 rate ⇒ None；里面任何一步抛异常 ⇒ None。"""

    @classmethod
    def setUpClass(cls):
        from server.api import fleet
        cls.fleet = fleet

    def sane(self, v):
        return self.fleet._sane_run(v)

    def test_the_whitelist(self):
        self.assertEqual(self.fleet._RUN_SECTIONS, ("rate", "pct", "avg", "occ", "gauge"))
        self.assertEqual(self.fleet._RUN_MAX_KEYS, 120)
        self.assertEqual(self.fleet._RUN_MAX_KEY_LEN, 40)
        self.assertFalse(hasattr(self.fleet, "_RUN_MAX_BYTES"))  # 不再按序列化大小判

    def test_a_normal_block_is_rebuilt_equal_but_not_shared(self):
        before = copy.deepcopy(RUN_SAMPLE)
        out = self.sane(RUN_SAMPLE)
        self.assertEqual(out, RUN_SAMPLE)
        self.assertEqual(list(out), ["win_s", "rate", "pct", "avg", "occ", "gauge"])
        self.assertIsNot(out, RUN_SAMPLE)
        for sec in self.fleet._RUN_SECTIONS:
            self.assertIsNot(out[sec], RUN_SAMPLE[sec], sec)
            self.assertEqual(list(out[sec]), list(RUN_SAMPLE[sec]), sec)   # 顺序也不变
        self.assertEqual(RUN_SAMPLE, before)                     # 输入没被改

    def test_a_real_report_survives_whole(self):
        """真的 RunStats.report() 在白名单里一项不丢（键数、键长都在限制以内）。"""
        st = RunStats()
        st._t0 = st._gt = 1000.0
        for i, k in enumerate(COUNTERS):
            st.inc(k, i + 1)
        for name in GAUGES:
            st._gauge_set(name, 2, now=1000.0)
        rep = st.report(gauges={"slots": 8, "slots_ready": 6, "concurrency": 8,
                                "inflight": 5}, now=1060.0)
        block = {k: rep[k] for k in ("win_s", "rate", "pct", "avg", "occ", "gauge")}
        self.assertEqual(self.sane(block), block)
        self.assertEqual(self.sane(rep), block)                  # total 不在白名单里
        for sec in self.fleet._RUN_SECTIONS:
            self.assertLessEqual(len(rep[sec]), self.fleet._RUN_MAX_KEYS, sec)
            self.assertTrue(all(len(k) <= self.fleet._RUN_MAX_KEY_LEN for k in rep[sec]), sec)

    def test_anything_but_a_dict_is_none(self):
        for v in (None, [], [RUN_SAMPLE], (1,), "x", "", 0, 5, 1.5, True, b"{}", {1, 2},
                  float("nan"), object()):
            self.assertIsNone(self.sane(v), repr(v))

    def test_a_dict_rate_section_is_required(self):
        for v in ({}, {"win_s": 60}, {"rate": None}, {"rate": [1]}, {"rate": "x"},
                  {"rate": 5}, {"rate": float("nan")},
                  {"pct": {"init_ok": 1.0}, "occ": {"init": 1.0}, "gauge": {"slots": 1}}):
            self.assertIsNone(self.sane(v), repr(v))
        self.assertEqual(self.sane({"rate": {}}), {"win_s": None, "rate": {}})

    def test_win_s_is_a_finite_number_or_none(self):
        for good in (60, 60.5, 0, 0.0, -1, 1e308):
            out = self.sane({"win_s": good, "rate": {}})
            self.assertEqual(out["win_s"], good, repr(good))
            self.assertIs(type(out["win_s"]), type(good))
        for bad in (None, float("nan"), float("inf"), float("-inf"), True, False, "60",
                    [60], {"s": 60}, 10 ** 400, -10 ** 400, decimal.Decimal("60"), 1j):
            self.assertIsNone(self.sane({"win_s": bad, "rate": {}})["win_s"], repr(bad))
        self.assertIsNone(self.sane({"rate": {}})["win_s"])       # 没有也是 None

    def test_unknown_sections_and_top_level_keys_are_dropped(self):
        v = {"win_s": 30, "rate": {"dp_req": 1}, "total": {"dp_req": 9}, "junk": "x",
             "__proto__": {"polluted": 1}, "constructor": {"x": 1}, 7: {"x": 1},
             "Rate": {"dp_req": 2}}
        self.assertEqual(self.sane(v), {"win_s": 30, "rate": {"dp_req": 1}})

    def test_sections_that_are_not_dicts_are_left_out(self):
        v = {"rate": {}, "pct": [1], "avg": "x", "occ": None, "gauge": 5}
        self.assertEqual(self.sane(v), {"win_s": None, "rate": {}})
        v = {"rate": {}, "pct": {}, "gauge": {"slots": 1}}
        self.assertEqual(self.sane(v), {"win_s": None, "rate": {}, "pct": {}, "gauge": {"slots": 1}})

    def test_which_values_are_kept(self):
        nested = 1
        for _ in range(_DEEP):
            nested = {"a": nested}
        src = {"int": 3, "float": 2.5, "zero": 0, "neg": -1.5, "none": None,
               "big": 1e308, "bigint": 10 ** 300,
               "true": True, "false": False, "str": "1", "empty": "",
               "nan": float("nan"), "inf": float("inf"), "ninf": float("-inf"),
               "huge": 10 ** 400, "nhuge": -10 ** 400,
               "list": [1], "dict": {"a": 1}, "nested": nested, "tuple": (1,),
               "complex": 1j, "decimal": decimal.Decimal("1"), "bytes": b"1"}
        out = self.sane({"rate": src})["rate"]
        self.assertEqual(out, {"int": 3, "float": 2.5, "zero": 0, "neg": -1.5, "none": None,
                               "big": 1e308, "bigint": 10 ** 300})
        self.assertIs(type(out["int"]), int)                     # 原值，不转成 float
        self.assertIs(type(out["bigint"]), int)

    def test_which_keys_are_kept(self):
        src = {"ok": 1, "k" * 40: 2, "k" * 41: 3, 1: 4, None: 5, (1, 2): 6, 1.5: 7,
               "运行": 8, "caf\u00e9": 9, "\ud800": 10, "a\udfffb": 11, "dp_req": 12}
        out = self.sane({"rate": src, "gauge": dict(src)})
        expected = {"ok": 1, "k" * 40: 2, "dp_req": 12}
        self.assertEqual(out["rate"], expected)
        self.assertEqual(out["gauge"], expected)

    def test_only_the_first_120_items_of_each_section_are_looked_at(self):
        # 前 10 项是坏的：也占名额，于是第 111 个好键以后都看不到
        src = dict({f"bad{i}": "x" for i in range(10)}, **{f"k{i}": i for i in range(150)})
        out = self.sane({"rate": src, "occ": {f"o{i}": 0.5 for i in range(200)},
                         "gauge": {f"g{i}": i for i in range(120)}})
        self.assertEqual(list(out["rate"]), [f"k{i}" for i in range(110)])
        self.assertEqual(list(out["occ"]), [f"o{i}" for i in range(120)])
        self.assertEqual(len(out["gauge"]), 120)                 # 正好 120 项：一项不少
        self.assertEqual(self.sane({"rate": {f"k{i}": i for i in range(121)}})["rate"],
                         {f"k{i}": i for i in range(120)})

    def test_nan_and_infinity_are_rejected(self):
        """以前（已修）：_sane_run 只用 ``json.dumps``（默认 allow_nan=True）量大小，
        NaN / Infinity 原样通过；/api/workers 的响应编码（allow_nan=False）一碰就抛
        ⇒ 整个 /api/workers 500，看板上所有 worker 都看不到。现在坏值从所在的节里
        单独丢掉（win_s 变成 None），其余照旧 —— 要紧的是 GET /api/workers 永远不出错
        （端到端见 FleetApiTests.test_poisoned_heartbeats_never_break_the_worker_list）。"""
        nan, inf = float("nan"), float("inf")
        cases = [
            ({"win_s": nan, "rate": {}}, {"win_s": None, "rate": {}}),
            ({"rate": {"dp_req": inf, "dp_ok": 3.0}}, {"win_s": None, "rate": {"dp_ok": 3.0}}),
            ({"win_s": 60, "rate": {"dp_req": 1}, "occ": {"init": -inf, "dp_http": 1.0}},
             {"win_s": 60, "rate": {"dp_req": 1}, "occ": {"dp_http": 1.0}}),
            ({"rate": {"a": nan, "b": inf, "c": -inf}, "gauge": {"slots": nan}},
             {"win_s": None, "rate": {}, "gauge": {}}),
        ]
        for v, expected in cases:
            out = self.sane(v)
            self.assertEqual(out, expected, repr(v))
            json.dumps(out, allow_nan=False)
        # 只有 NaN / Infinity、没有 rate 的块：仍是「不成样子」⇒ None
        for v in ({"win_s": nan}, {"occ": {"init": -inf}}):
            self.assertIsNone(self.sane(v), repr(v))

    def test_any_exception_inside_gives_none(self):
        class BadItems(dict):
            def items(self):
                raise RuntimeError("boom")

        class BadGet(dict):
            def get(self, *a, **kw):
                raise RuntimeError("boom")

        class BadKey(str):
            def isascii(self):
                raise RuntimeError("boom")

        class BadFloat(int):
            def __float__(self):
                raise TypeError("boom")

        for v in ({"rate": BadItems(a=1)}, BadGet(rate={}),
                  {"rate": {BadKey("k"): 1}}, {"rate": {"k": BadFloat(1)}},
                  {"rate": {}, "win_s": BadFloat(1)}):
            self.assertIsNone(self.sane(v), type(v).__name__)

    def test_the_output_always_survives_the_strict_encoder(self):
        """不管进来什么，出去的要么是 None，要么是 allow_nan=False、UTF-8 都编得出的东西
        （Starlette 的 JSONResponse 正是这么编的）。"""
        nested = []
        for _ in range(_DEEP):
            nested = [nested]
        weird = [float("nan"), float("inf"), float("-inf"), 10 ** 400, True, "\ud800", "x",
                 nested, {"a": nested}, None, 1, 2.5, b"x", object()]
        inputs = [{"win_s": w, "rate": {"k": w, "\ud800": w}, "pct": w, "avg": {"k": w},
                   "occ": {"k": w}, "gauge": {"k": w}, "junk": w} for w in weird]
        inputs += [{"rate": {f"k{i}": w for i, w in enumerate(weird)}}, nested, {"rate": nested}]
        for v in inputs:
            out = self.sane(v)
            if out is None:
                continue
            self.assertLessEqual(set(out), {"win_s"} | set(self.fleet._RUN_SECTIONS))
            json.dumps(out, allow_nan=False, ensure_ascii=False).encode("utf-8")

    def test_the_input_is_not_modified(self):
        v = {"win_s": float("inf"), "rate": {"dp_req": float("nan"), "dp_ok": 1, "x": "y"},
             "junk": {"a": 1}}
        keys = {k: list(s) if isinstance(s, dict) else s for k, s in v.items()}
        self.sane(v)
        self.assertEqual({k: list(s) if isinstance(s, dict) else s for k, s in v.items()}, keys)
        self.assertEqual(v["rate"]["dp_ok"], 1)
        self.assertEqual(v["rate"]["x"], "y")
        self.assertEqual(v["junk"], {"a": 1})


_WORKERS_HTML = os.path.join(_REPO_ROOT, "server", "templates", "workers.html")

_FUNC_RE = re.compile(r"(?:async\s+)?function\s+(\w+)\s*\(")


def _js_functions(src):
    """模板脚本里所有**顶层**具名函数：{name: 源码}（按花括号配对截取）。

    全部取出来再交给 Node：函数声明只定义不执行，renderRunStats 以后多调一个
    小工具函数也不用改这里。嵌套在别的函数里的具名函数随外层一起带上。"""
    out = {}
    pos = 0
    while True:
        m = _FUNC_RE.search(src, pos)
        if not m:
            return out
        i = src.index("{", m.end())
        depth = 0
        for j in range(i, len(src)):
            if src[j] == "{":
                depth += 1
            elif src[j] == "}":
                depth -= 1
                if depth == 0:
                    break
        else:
            raise AssertionError(f"function {m.group(1)} 的花括号不配对")
        out[m.group(1)] = src[m.start():j + 1]
        pos = j + 1


#: Node 里跑模板函数时补上的全局：base.html 里的 epochToCST、模板 IIFE 里的
#: _workerSpeedState，以及一个够用的 document（只有 getElementById）。
_JS_PRELUDE = r"""
const _workerSpeedState = {};
function epochToCST(n) { return 'T'; }
const _els = {};
function _el(id) {
    if (!_els[id]) {
        const cls = new Set(['d-none']);
        _els[id] = {id: id, innerHTML: '', textContent: '',
                    classList: {add: c => cls.add(c), remove: c => cls.delete(c),
                                contains: c => cls.has(c)}};
    }
    return _els[id];
}
const document = {getElementById: _el};
function _fleet(workers) {
    updateFleetRun(workers);
    return {hidden: _el('fleet-run').classList.contains('d-none'),
            title: _el('fleet-run-title').textContent,
            body: _el('fleet-run-body').innerHTML};
}
"""

_ITEM_RE = re.compile(
    r'<div class="wm-item" title="([^"]*)"><span class="wm-label">([^<]*)</span>'
    r'<span class="wm-value">([^<]*)</span></div>')

RUN_ITEM_LABELS = ["有效会话", "建会话中", "建会话", "首页 202", "邮编成功",
                   "协程·建会话", "协程·请求", "商品请求", "成功入库", "质询页"]


def _items(html_text):
    """{标签: (值, 悬停说明)}，外加按出现顺序的标签列表。"""
    found = _ITEM_RE.findall(html_text)
    return ({label: (value, _html.unescape(title)) for title, label, value in found},
            [label for _, label, _ in found])


class WorkersPageRenderRunStatsTests(unittest.TestCase):
    """workers.html 的 renderRunStats / runItems / updateFleetRun：用 Node 直接跑模板里的
    函数（没装 Node 就跳过）。

    钉「契约」：没有 run（旧 worker）或 worker 离线 ⇒ 整块不显示；有 run ⇒ 十项按顺序、
    数字按 perMin / pctText / secs / coros 的格式出现；比例优先用 run.pct；字段缺失、
    类型不对都不抛、不出 undefined / NaN；任何字符串值都不会变成标记。"""

    @classmethod
    def setUpClass(cls):
        with open(_WORKERS_HTML, encoding="utf-8") as f:
            cls.src = f.read()
        cls.funcs = _js_functions(cls.src)

    def _node_eval(self, expr_by_name):
        node = shutil.which("node")
        if not node:
            self.skipTest("没装 Node")
        body = "const out = {};\n" + "".join(
            f"out[{json.dumps(k)}] = {v};\n" for k, v in expr_by_name.items())
        script = _JS_PRELUDE + "\n".join(self.funcs.values()) + "\n" + body + \
            "process.stdout.write(JSON.stringify(out));"
        proc = subprocess.run([node, "-e", script], capture_output=True, text=True, timeout=60)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return json.loads(proc.stdout)

    def assertClean(self, text):
        self.assertNotIn("undefined", text)
        self.assertNotIn("NaN", text)
        self.assertNotIn("[object", text)

    def test_the_functions_exist(self):
        for name in ("renderRunStats", "runItems", "pctText", "updateFleetRun", "renderWorkerCard"):
            self.assertIn(name, self.funcs)

    def test_no_run_no_block(self):
        out = self._node_eval({
            "null": "renderRunStats(null)",
            "undef": "renderRunStats(undefined)",
            "no_rate": "renderRunStats({win_s: 60})",
            "str": "renderRunStats('x')",
        })
        self.assertEqual(out, {"null": "", "undef": "", "no_rate": "", "str": ""})

    def test_the_ten_items_of_a_full_report(self):
        full = self._node_eval({"full": f"renderRunStats({json.dumps(RUN_SAMPLE)})"})["full"]
        self.assertIn("运行指标（近 60s；次数按每分钟计）", full)
        items, order = _items(full)
        self.assertEqual(order, RUN_ITEM_LABELS)
        values = {k: v for k, (v, _) in items.items()}
        self.assertEqual(values, {
            "有效会话": "6 / 8",
            "建会话中": "3",
            "建会话": "4.0/min 75%",
            "首页 202": "50%",
            "邮编成功": "75% · 0.4s",
            "协程·建会话": "2.8",                # 排队 0.5 + 初始化 2.0 + 退避 0.3
            "协程·请求": "5.7",                  # 令牌 0.2 + 并发 1.5 + HTTP 4.0
            "商品请求": "120/min",
            "成功入库": "100/min",
            "质询页": "3.0/min",
        })
        titles = {k: t for k, (_, t) in items.items()}
        self.assertIn("含排队 1、初始化中 2", titles["建会话中"])
        self.assertIn("平均耗时 2.5s，平均排队 -", titles["建会话"])
        self.assertIn("首页请求 4.0/min；验证页 202 1.0/min", titles["首页 202"])
        self.assertIn("排队 0.5 · 初始化 2.0 · 退避 0.3", titles["协程·建会话"])
        self.assertIn("等令牌 0.2 · 等并发 1.5 · HTTP 4.0", titles["协程·请求"])
        self.assertIn("单次 HTTP 平均 2.2s", titles["商品请求"])
        self.assertIn("被封 1.0/min，无响应 4.0/min，其他失败 2.0/min", titles["质询页"])
        self.assertClean(full)

    def test_pct_is_preferred_over_the_rounded_rates(self):
        """7/7 次邮编 POST、62 秒窗口：每分钟数是 4.8 + 1.9 / 6.8（相除 98.5%）。
        有 pct 就用 pct（100%）；旧 worker 没有 pct、或那一项没有样本（null）才用每分钟数。"""
        rate = {"zip_post": 6.8, "zip_ok_json": 4.8, "zip_ok_nonjson": 1.9,
                "init_calls": 4, "init_ok": 3}
        out = self._node_eval({
            "with_pct": "renderRunStats(%s)" % json.dumps(
                {"rate": rate, "pct": {"zip_ok": 1.0, "init_ok": None}}),
            "without_pct": "renderRunStats(%s)" % json.dumps({"rate": rate}),
            "pct_garbage": "renderRunStats(%s)" % json.dumps(
                {"rate": rate, "pct": {"zip_ok": "lots"}}),
            "nothing": "renderRunStats({rate: {init_calls: 0}})",
        })
        with_pct = {k: v for k, (v, _) in _items(out["with_pct"])[0].items()}
        self.assertEqual(with_pct["邮编成功"], "100%")
        self.assertEqual(with_pct["建会话"], "4.0/min 75%")      # null ⇒ 退回每分钟数
        without = {k: v for k, (v, _) in _items(out["without_pct"])[0].items()}
        self.assertEqual(without["邮编成功"], "99%")
        garbage = {k: v for k, (v, _) in _items(out["pct_garbage"])[0].items()}
        self.assertEqual(garbage["邮编成功"], "99%")             # 不是数 ⇒ 当作没有
        nothing = {k: v for k, (v, _) in _items(out["nothing"])[0].items()}
        self.assertEqual(nothing["建会话"], "0.0/min -")          # 分母 0 ⇒ "-"
        for k in out:
            self.assertClean(out[k])

    def test_missing_sections_show_placeholders(self):
        out = self._node_eval({
            "sparse": "renderRunStats({rate: {}})",
            "no_occ": "renderRunStats(%s)" % json.dumps(
                {k: v for k, v in RUN_SAMPLE.items() if k != "occ"}),
            "part_occ": "renderRunStats(%s)" % json.dumps(dict(RUN_SAMPLE, occ={"init": 1.0})),
            "garbage": "renderRunStats({rate: {init_calls: 'x'}, avg: 'y', gauge: 5, pct: 7, occ: 'z'})",
        })
        sparse = {k: v for k, (v, _) in _items(out["sparse"])[0].items()}
        self.assertEqual(sparse["有效会话"], "- / -")
        self.assertEqual(sparse["建会话中"], "-")
        self.assertEqual(sparse["协程·建会话"], "-")
        no_occ = {k: v for k, (v, _) in _items(out["no_occ"])[0].items()}
        self.assertEqual((no_occ["协程·建会话"], no_occ["协程·请求"]), ("-", "-"))
        part = {k: v for k, (v, _) in _items(out["part_occ"])[0].items()}
        self.assertEqual((part["协程·建会话"], part["协程·请求"]), ("1.0", "-"))
        self.assertEqual(_items(out["garbage"])[1], RUN_ITEM_LABELS)
        for k in out:
            self.assertClean(out[k])

    def test_coroutines_building_prefers_occ_building_over_the_sum_of_its_parts(self):
        """「协程·建会话」先用 occ.building（瞬时量的积分）；没有（null / 缺）才退回
        init_gate + init + init_backoff 之和。悬停说明照旧列出三段。"""
        parts = {"init_gate": 0.5, "init": 2.0, "init_backoff": 0.3}
        cases = {
            "building": (dict(parts, building=3.0), "3.0"),      # 用 building，不是 2.8
            "zero": (dict(parts, building=0), "0.0"),            # 0 也是一个值，不退回
            "missing": (parts, "2.8"),
            "null": (dict(parts, building=None), "2.8"),
            "only_building": ({"building": 1.5}, "1.5"),
            "only_parts": ({"init": 1.0}, "1.0"),
            "nothing": ({}, "-"),
        }
        out = self._node_eval({
            name: "renderRunStats(%s)" % json.dumps({"rate": {}, "occ": occ})
            for name, (occ, _) in cases.items()})
        for name, (_, expected) in cases.items():
            items = _items(out[name])[0]
            self.assertEqual(items["协程·建会话"][0], expected, name)
            self.assertClean(out[name])
        self.assertIn("排队 0.5 · 初始化 2.0 · 退避 0.3", _items(out["building"])[0]["协程·建会话"][1])
        # 机群合计：各台的 building 相加
        fleet = self._node_eval({"f": "_fleet(%s)" % json.dumps([
            {"worker_id": "a", "online": True, "run": {"rate": {}, "occ": dict(parts, building=2.0)}},
            {"worker_id": "b", "online": True, "run": {"rate": {}, "occ": {"building": 1.0}}},
        ])})["f"]
        self.assertEqual(_items(fleet["body"])[0]["协程·建会话"][0], "3.0")

    def test_no_markup_injection_from_any_value(self):
        evil = "\"'><img src=x onerror=alert(1)><script>alert(2)</script>"
        run_ = {
            "win_s": evil,
            "rate": {k: evil for k in RUN_SAMPLE["rate"]},
            "pct": {k: evil for k in RUN_SAMPLE["pct"]},
            "avg": {k: evil for k in RUN_SAMPLE["avg"]},
            "occ": {k: evil for k in RUN_SAMPLE["occ"]},
            "gauge": {k: evil for k in RUN_SAMPLE["gauge"]},
        }
        out = self._node_eval({
            "card": "renderRunStats(%s)" % json.dumps(run_),
            "fleet": "_fleet(%s).body" % json.dumps([{"online": True, "run": run_}]),
        })
        for name, text in out.items():
            low = text.lower()
            for needle in ("<img", "<script", "<b>"):
                self.assertNotIn(needle, low, name)
            # 只有模板自己的 div / span，属性只有 class / title / style
            for tag, attrs in re.findall(r"<\s*/?\s*([a-zA-Z0-9]+)([^>]*)>", text):
                self.assertIn(tag, ("div", "span"), (name, tag))
                names = set(re.findall(r'([a-zA-Z-]+)\s*=\s*"', attrs))
                self.assertLessEqual(names, {"class", "title", "style"}, (name, attrs))
            self.assertEqual(_items(text)[1], RUN_ITEM_LABELS, name)
            self.assertClean(text)

    def test_offline_workers_do_not_render_the_block(self):
        card = {"worker_id": "w-1", "ip": "10.0.0.1", "uptime": 60, "last_seen": 0,
                "run": RUN_SAMPLE}
        out = self._node_eval({
            "online": "renderWorkerCard(%s)" % json.dumps(dict(card, online=True)),
            "offline": "renderWorkerCard(%s)" % json.dumps(dict(card, online=False)),
            "online_old": "renderWorkerCard(%s)" % json.dumps(dict(card, online=True, run=None)),
        })
        self.assertIn("运行指标（近 60s", out["online"])
        self.assertEqual(_items(out["online"])[1][-len(RUN_ITEM_LABELS):], RUN_ITEM_LABELS)
        self.assertNotIn("运行指标", out["offline"])
        self.assertNotIn("协程·建会话", out["offline"])
        self.assertNotIn("运行指标", out["online_old"])

    def test_fleet_summary_sums_online_workers_only(self):
        a = {"worker_id": "a", "online": True, "run": {
            "rate": {"dp_req": 100, "stored": 80, "init_calls": 2, "init_ok": 1,
                     "zip_post": 4, "zip_ok_json": 3, "zip_ok_nonjson": 1,
                     "home_total": 2, "home_202": 1, "dp_challenge": 2},
            "pct": {"init_ok": 0.9, "zip_ok": 0.1},        # 合计不用各台的比例……
            "avg": {"zip_post_s": 9.9},                    # ……也不用各台的平均耗时
            "gauge": {"slots": 8, "slots_ready": 6, "building": 2,
                      "init_waiting": 1, "init_running": 1},
            "occ": {"init": 1.0, "dp_http": 3.0}}}
        b = {"worker_id": "b", "online": True, "run": {
            "rate": {"dp_req": 50, "stored": 40, "init_calls": 2, "init_ok": 2,
                     "home_total": 2, "home_202": 0, "dp_challenge": "<b>x</b>"},
            "gauge": {"slots": 4, "slots_ready": 4, "building": 0},
            "occ": {"init": 0.5, "dp_http": 1.0}}}
        offline = {"worker_id": "c", "online": False, "run": {
            "rate": {"dp_req": 1000, "stored": 1000}, "gauge": {"slots": 100, "slots_ready": 100}}}
        old = {"worker_id": "d", "online": True, "run": None}
        no_rate = {"worker_id": "e", "online": True, "run": {"win_s": 60}}
        out = self._node_eval({
            "sum": "_fleet(%s)" % json.dumps([a, b, offline, old, no_rate]),
            "only_offline": "_fleet(%s)" % json.dumps([offline, old, no_rate]),
            "then_empty": "_fleet([])",
        })
        s = out["sum"]
        self.assertFalse(s["hidden"])
        self.assertIn("2 台上报", s["title"])
        values = {k: v for k, (v, _) in _items(s["body"])[0].items()}
        self.assertEqual(values, {
            "有效会话": "10 / 12",
            "建会话中": "2",
            "建会话": "4.0/min 75%",             # 3 / 4，从合计的次数算
            "首页 202": "25%",
            "邮编成功": "100%",                  # 不带平均耗时
            "协程·建会话": "1.5",
            "协程·请求": "4.0",
            "商品请求": "150/min",
            "成功入库": "120/min",
            "质询页": "2.0/min",                 # 不是数的那一个不算
        })
        self.assertClean(s["body"])
        self.assertTrue(out["only_offline"]["hidden"])
        self.assertTrue(out["then_empty"]["hidden"])

    def test_the_grid_update_renders_cards_and_the_fleet_summary(self):
        a = {"worker_id": "a", "online": True, "run": RUN_SAMPLE}
        c = {"worker_id": "c", "online": False, "run": RUN_SAMPLE}
        out = self._node_eval({
            "grid": "(updateWorkers(%s), {grid: _el('worker-grid').innerHTML, "
                    "fleet: _el('fleet-run').classList.contains('d-none'), "
                    "title: _el('fleet-run-title').textContent})" % json.dumps([a, c]),
            "empty": "(updateWorkers([]), _el('fleet-run').classList.contains('d-none'))",
        })
        self.assertEqual(out["grid"]["grid"].count("运行指标（近"), 1)   # 只有在线的那张卡
        self.assertFalse(out["grid"]["fleet"])
        self.assertIn("1 台上报", out["grid"]["title"])
        self.assertTrue(out["empty"])


if __name__ == "__main__":
    unittest.main()
