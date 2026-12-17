"""运行指标：建会话、首页、切邮编、有效会话、商品请求与入库 —— 只计数，不参与任何判定。

为什么有这个模块（2026-12-17）
==============================
PR 27 合并后采集速度从每分钟几千条掉到几百条，排查时手里只有两种数据：

* ``指标 |`` 那一行（``worker/metrics.py``）—— 只看**商品页**请求：在飞数、成功率、
  封锁率、延迟。它看不到建 session 的那几步；
* ``/api/workers`` —— 同一组数字再加上任务队列长度。

而那次变慢恰恰慢在商品页之前：首页被 AWS WAF 质询（HTTP 202）、邮编 POST 的回应
被改判成失败，session 一个个建不起来，协程大部分时间在排队等建 session。商品页
本身一切正常（p50 2–3 秒、几乎没有封锁），所以现有指标全部显示「健康」，只有
在飞数低得反常。这里补上缺的那一段：

* 会话初始化（``AmazonSession.initialize``）的次数、成功率、平均耗时，以及每一次
  内部尝试卡在哪一步（首页 / 邮编 POST / 邮编验证 / 异常）；
* 首页 GET 的状态分布（200 / 202 / 其他 / 异常）—— 202 就是 AWS WAF 质询；
* 邮编 POST 的结果分布（JSON 确认 / 200 但非 JSON / Amazon 拒绝 / 非 200 / 异常）
  与平均耗时；验证 GET 的结果分布；采集中途切邮编的成功率与耗时；
* 此刻有多少协程手里有可用 session、多少正在建 session（其中排队的、初始化中的）；
* 每分钟商品页请求数、每分钟入库数（server 确认写入的成功结果），以及没拿到
  session 而落空的尝试次数；
* 协程的时间花在哪：平均有几个协程在排队建会话 / 初始化 / 初始化退避 / 切邮编 /
  等令牌 / 等并发 / 商品页 HTTP（某一段耗时累计 ÷ 窗口秒数）。

约束（都是硬性的）
==================
* **纯被动**：只做加法和读时钟，不 await、不 sleep、不消耗随机数、不抛异常，
  不改变任何请求、重试、轮换、限速的行为。采集路径上每个调用点都只是
  ``STATS.inc(...)`` 这种一行。
* **内存固定**：计数器是固定键的 dict；滑动窗口只存最近 12 次快照（每 30 秒一次，
  约 6 分钟），每个快照就是同一组计数器的拷贝。与采集量无关，不随时间增长。
* **进程级单例** ``STATS``：session.py 不认识 Worker，从这里拿同一个对象。
  一个 worker 进程只跑一个 Worker（run_worker.py），所以单例就是本 worker 的数。
"""
import time
from collections import deque
from typing import Dict, Optional

#: 全部计数器（固定键）。名字按「哪一步_什么结果」组织。
#: *_secs 是耗时累计（秒），平均耗时 = Δsecs / Δ次数。
COUNTERS = (
    # —— 建 session（engine._create_session_with_retry 里每调一次 initialize() 记一笔）——
    "init_calls", "init_ok", "init_fail", "init_secs",
    # 排队等初始化闸门（_session_init_sem）的耗时累计
    "init_gate_waits", "init_gate_secs",
    # 两次初始化之间的退避等待（_create_session_with_retry 的 delay）耗时累计
    "init_backoff_secs",
    # —— initialize() 内部每一次尝试（最多 3 次）停在哪一步 ——
    "init_try", "init_try_ok", "init_try_home", "init_try_zip", "init_try_verify", "init_try_exc",
    # —— 首页 GET（initialize 的第 1 步）——
    "home_total", "home_200", "home_202", "home_other", "home_exc",
    # 202 里能认出 AWS WAF 质询特征的；200 里其实是质询 / 验证码页的
    "home_202_waf", "home_200_challenge",
    # —— 邮编 POST（初始化、切邮编、重发、回滚都算）——
    "zip_post", "zip_ok_json", "zip_ok_nonjson", "zip_rejected", "zip_non200", "zip_exc", "zip_secs",
    # —— 邮编验证 GET（初始化第 3 步；standalone 模式的切邮编也会走）——
    "vfy_total", "vfy_pass", "vfy_nowidget", "vfy_mismatch", "vfy_non200", "vfy_202", "vfy_exc",
    # —— 采集中途切邮编（SessionSlot.ensure_zip 真的需要切换时）——
    "zsw_total", "zsw_ok", "zsw_fail", "zsw_secs",
    # —— 商品页 ——
    "dp_req",        # 发出的商品页请求
    "dp_none",       # 无响应（超时 / 网络异常 / 响应体过短）
    "dp_blocked",    # 403 / 503 / 验证码 / API 封锁（session 判的和解析器判的都算）
    "dp_challenge",  # 标题为空、且认出是质询页（checkpoint / WAF）的
    "dp_ok",         # 成功交给提交队列的结果
    "dp_notready",   # 商品任务的一次尝试因为 session 没建起来而落空（没发请求）
    # 每个商品页请求在三段上的耗时累计：等令牌桶 / 等并发闸门 / HTTP 往返
    "dp_token_secs", "dp_sem_secs", "dp_http_secs",
    # —— 入库：server 回执里 accepted 的条数（= 成功结果真正写进库的条数）——
    "stored",
)

#: 窗口快照的保留个数（每 30 秒一次 → 约 6 分钟）。
_HISTORY = 12
#: 「最近 1 分钟」至少要隔这么久的两个快照才算（同步周期 30 秒，留点抖动余量）。
_MIN_SPAN = 55.0

#: 瞬时量（gauge）：
#:   building     —— 此刻正在为采集 slot「建 session」的协程数（SessionSlot.ensure_ready /
#:                   rotate 里调 _create_session_with_retry 的整段：排队、初始化、两次尝试
#:                   之间的退避都算；启动自检那一次不算）；
#:   init_waiting —— 在初始化闸门外排队的协程数；
#:   init_running —— 正在 initialize() 里的协程数。
#: 除了瞬时值，还按时间积分（值 × 持续秒数），窗口内的积分 ÷ 窗口秒数 = 这段时间里
#: 平均有几个协程处在这个状态。积分随时累加，所以一次卡了几分钟的初始化，
#: 卡着的时候就算进去了，而不是结束时一次性砸进某个窗口。
GAUGES = ("building", "init_waiting", "init_running")


def _gauge_property(name):
    def fget(self):
        return self._gv[name]

    def fset(self, value):
        self._gauge_set(name, value)
    return property(fget, fset)


class RunStats:
    def __init__(self):
        self.c: Dict[str, float] = dict.fromkeys(COUNTERS, 0)
        self._gv: Dict[str, int] = dict.fromkeys(GAUGES, 0)
        self._area: Dict[str, float] = dict.fromkeys(GAUGES, 0.0)
        self._gt = time.monotonic()        # 积分推进到的时刻
        self._hist = deque(maxlen=_HISTORY)
        self._t0 = self._gt

    # 读写方式与普通属性一样（STATS.building += 1），写的时候顺便推进积分。
    building = _gauge_property("building")
    init_waiting = _gauge_property("init_waiting")
    init_running = _gauge_property("init_running")

    def _settle(self, now: float) -> None:
        dt = now - self._gt
        if dt > 0:
            for k in GAUGES:
                self._area[k] += self._gv[k] * dt
            self._gt = now

    def _gauge_set(self, name: str, value, now: Optional[float] = None) -> None:
        try:
            self._settle(time.monotonic() if now is None else now)
            self._gv[name] = value
        except Exception:
            pass

    # ── 采集路径上的调用点：一律不抛 ─────────────────────────────
    def inc(self, key: str, n: float = 1) -> None:
        try:
            self.c[key] += n
        except Exception:
            pass

    def home(self, status_code, challenge: Optional[str] = None) -> None:
        """首页 GET 拿到了响应。challenge = blockpage.detect_challenge 的结果。"""
        try:
            self.c["home_total"] += 1
            if status_code == 200:
                self.c["home_200"] += 1
                if challenge:
                    self.c["home_200_challenge"] += 1
            elif status_code == 202:
                self.c["home_202"] += 1
                if challenge == "waf":
                    self.c["home_202_waf"] += 1
            else:
                self.c["home_other"] += 1
        except Exception:
            pass

    # ── 读数 ─────────────────────────────────────────────────────
    def report(self, gauges: Optional[dict] = None, now: Optional[float] = None) -> dict:
        """生成一份上报用的汇总，并把当前计数存成一个窗口快照。

        每次同步（30 秒）调一次。返回值里：
          * ``win_s``：「最近窗口」实际覆盖的秒数（通常 60 左右；刚启动时更短）；
          * ``rate``：最近窗口内各计数器的增量**折算成每分钟**（另加一个算出来的
            ``dp_other``：发出了请求、但既不是成功也不是无响应 / 被封 / 质询页的，
            如变体偏移、降级页、邮编未生效、CAPTCHA 自动通过后重采）；
          * ``pct``：最近窗口内的几个成功率 / 占比（0–1，用原始次数算，不受上面
            四舍五入影响），没有样本时为 None；
          * ``avg``：最近窗口内的平均耗时（秒），没有样本时为 None；
          * ``occ``：最近窗口内**平均有几个协程**处在各个阶段。建 session 的三项
            （building / init_gate / init）来自瞬时量的时间积分，卡着的时候就算进去；
            init_backoff = building − 排队 − 初始化（主要是两次尝试之间的退避）；
            商品页三项（dp_token / dp_sem / dp_http）和切邮编是「该段耗时累计 ÷ 窗口
            秒数」，在请求结束时记入（单次只有几秒，误差可以忽略）。
            速度掉下来时，它直接说明协程的时间花到哪去了；
          * ``total``：启动以来的累计；
          * ``gauge``：调用方传进来的瞬时量（有效会话数等）+ 三个建 session 的瞬时数。
        """
        now = time.monotonic() if now is None else now
        self._settle(now)
        cur = dict(self.c)
        area = dict(self._area)
        zero_area = dict.fromkeys(GAUGES, 0.0)
        base_t, base, base_area = self._t0, dict.fromkeys(COUNTERS, 0), zero_area
        for t, snap, snap_area in self._hist:   # 从旧到新：找最近一个隔了 ≥55 秒的快照
            if now - t >= _MIN_SPAN:
                base_t, base, base_area = t, snap, snap_area
        self._hist.append((now, cur, area))
        span = max(now - base_t, 1e-6)
        d = {k: cur[k] - base.get(k, 0) for k in COUNTERS}
        per_min = 60.0 / span

        def gocc(name):
            return round(max(0.0, area[name] - base_area.get(name, 0.0)) / span, 2)

        def avg(secs_key, n_key):
            n = d[n_key]
            return round(d[secs_key] / n, 2) if n > 0 else None

        def pct(part, whole):
            return round(part / whole, 3) if whole > 0 else None

        def occ(secs_key):
            return round(d[secs_key] / span, 2)

        rate = {k: round(v * per_min, 1) for k, v in d.items() if not k.endswith("_secs")}
        other = d["dp_req"] - d["dp_ok"] - d["dp_none"] - d["dp_blocked"] - d["dp_challenge"]
        rate["dp_other"] = round(max(0, other) * per_min, 1)
        g = dict(gauges or {})
        for k in GAUGES:
            g[k] = self._gv[k]
        return {
            "win_s": round(span, 1),
            "rate": rate,
            "pct": {
                "init_ok": pct(d["init_ok"], d["init_calls"]),
                "home_202": pct(d["home_202"], d["home_total"]),
                "zip_ok": pct(d["zip_ok_json"] + d["zip_ok_nonjson"], d["zip_post"]),
                "vfy_pass": pct(d["vfy_pass"] + d["vfy_nowidget"], d["vfy_total"]),
                "zsw_ok": pct(d["zsw_ok"], d["zsw_total"]),
            },
            "avg": {
                "init_s": avg("init_secs", "init_calls"),
                "init_gate_s": avg("init_gate_secs", "init_gate_waits"),
                "zip_post_s": avg("zip_secs", "zip_post"),
                "zip_switch_s": avg("zsw_secs", "zsw_total"),
                "dp_token_s": avg("dp_token_secs", "dp_req"),
                "dp_sem_s": avg("dp_sem_secs", "dp_req"),
                "dp_http_s": avg("dp_http_secs", "dp_req"),
            },
            "occ": {
                "building": gocc("building"),
                "init_gate": gocc("init_waiting"),
                "init": gocc("init_running"),
                "init_backoff": round(max(0.0, gocc("building") - gocc("init_waiting")
                                          - gocc("init_running")), 2),
                "zip_switch": occ("zsw_secs"),
                "dp_token": occ("dp_token_secs"),
                "dp_sem": occ("dp_sem_secs"),
                "dp_http": occ("dp_http_secs"),
            },
            "total": {k: (round(v, 1) if k.endswith("_secs") else int(v)) for k, v in cur.items()},
            "gauge": g,
        }


def _p(v) -> str:
    """0–1 的比例 → 百分比文本；None（没有样本）→ "-"。"""
    try:
        return "-" if v is None else f"{v:.0%}"
    except Exception:
        return "?"


def _n(v) -> str:
    """每分钟次数的显示：整数就不带小数。"""
    try:
        return f"{v:.0f}" if abs(v - round(v)) < 0.05 or v >= 10 else f"{v:.1f}"
    except Exception:
        return "?"


def _s(v) -> str:
    try:
        return "-" if v is None else f"{v:.1f}s"
    except Exception:
        return "?"


def _o(v) -> str:
    """平均协程数。"""
    try:
        return f"{v:.1f}"
    except Exception:
        return "?"


def format_report(rep: dict) -> list:
    """把 report() 的结果排成三行日志（给人看的；格式不是接口，可随时调整）。"""
    try:
        r, a, g = rep["rate"], rep["avg"], rep["gauge"]
        pc, oc = rep["pct"], rep["occ"]
        win = rep.get("win_s", 0)
        line1 = (
            f"运行·会话 | 有效 {g.get('slots_ready', '?')}/{g.get('slots', '?')} "
            f"建会话中 {g.get('building', 0)}(排队 {g.get('init_waiting', 0)} 初始化 {g.get('init_running', 0)}) | "
            f"每分钟(近{win:.0f}s): 建会话 {_n(r['init_calls'])} 成功 {_p(pc['init_ok'])} "
            f"均 {_s(a['init_s'])} 排队均 {_s(a['init_gate_s'])} | "
            f"首页 {_n(r['home_total'])}: 200 {_n(r['home_200'])} · 202 {_n(r['home_202'])} "
            f"({_p(pc['home_202'])}) · 其他 {_n(r['home_other'])}，另异常 {_n(r['home_exc'])} | "
            f"邮编POST {_n(r['zip_post'])}: 成功 {_p(pc['zip_ok'])} "
            f"(其中非JSON {_n(r['zip_ok_nonjson'])}) 拒 {_n(r['zip_rejected'])} 非200 {_n(r['zip_non200'])} "
            f"异常 {_n(r['zip_exc'])} 均 {_s(a['zip_post_s'])} | "
            f"验证 {_n(r['vfy_total'])}: 过 {_p(pc['vfy_pass'])} 不符 {_n(r['vfy_mismatch'])} "
            f"非200 {_n(r['vfy_non200'])}(202 {_n(r['vfy_202'])}) 异常 {_n(r['vfy_exc'])} | "
            f"卡在 首页 {_n(r['init_try_home'])} 邮编 {_n(r['init_try_zip'])} "
            f"验证 {_n(r['init_try_verify'])} 异常 {_n(r['init_try_exc'])}"
        )
        line2 = (
            f"运行·吞吐 | 每分钟(近{win:.0f}s): 商品请求 {_n(r['dp_req'])} 成功 {_n(r['dp_ok'])} "
            f"入库 {_n(r['stored'])} | 无响应 {_n(r['dp_none'])} 被封 {_n(r['dp_blocked'])} "
            f"质询页 {_n(r['dp_challenge'])} 其他 {_n(r['dp_other'])} 无会话 {_n(r['dp_notready'])} | "
            f"单请求 等令牌 {_s(a['dp_token_s'])} 等并发 {_s(a['dp_sem_s'])} HTTP {_s(a['dp_http_s'])} | "
            f"切邮编 {_n(r['zsw_total'])} 成功 {_p(pc['zsw_ok'])} 均 {_s(a['zip_switch_s'])} | "
            f"并发 {g.get('concurrency', '?')} 在飞 {g.get('inflight', '?')}"
        )
        line3 = (
            f"运行·协程去向 | 平均有几个协程在(近{win:.0f}s): "
            f"建会话 {_o(oc['building'])}(排队 {_o(oc['init_gate'])} 初始化 {_o(oc['init'])} "
            f"退避 {_o(oc['init_backoff'])}) · "
            f"切邮编 {_o(oc['zip_switch'])} · 等令牌 {_o(oc['dp_token'])} · 等并发 {_o(oc['dp_sem'])} · "
            f"商品页HTTP {_o(oc['dp_http'])}"
        )
        return [line1, line2, line3]
    except Exception as e:                       # 日志格式出错绝不影响采集
        return [f"运行 | 指标格式化失败: {type(e).__name__}: {e}"]


#: 进程级单例（见模块说明）。
STATS = RunStats()

__all__ = ["COUNTERS", "GAUGES", "RunStats", "STATS", "format_report"]
