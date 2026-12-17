"""
Amazon 产品采集系统 v4 - Session 管理模块
使用 curl_cffi 模拟浏览器 TLS 指纹
正确实现邮编设置（POST 到 address-change.html）
Cookie jar 管理

TPS 模式：单个 AmazonSession，全局共享，每次请求自动换 IP
"""
import asyncio
import random
import re
import logging
import time
from typing import Optional, Dict, Any, List

from curl_cffi import CurlHttpVersion
from curl_cffi.requests import AsyncSession, Response

from common import config
from common.core.searchurl import build_search_url
from worker import blockpage
from worker.proxy import ProxyManager
from worker.ziputil import zip_effective_in_html
from worker.runstats import STATS

# CAPTCHA 自动识别（可选依赖）
try:
    from amazoncaptcha import AmazonCaptcha
    _CAPTCHA_AVAILABLE = True
except ImportError:
    _CAPTCHA_AVAILABLE = False

logger = logging.getLogger(__name__)

# 切换邮编后的验证重试：TPS 模式每请求换 IP，POST 设置地址后，验证 GET 走的是
# 另一个出口 IP，Amazon 的收货地址常有传播延迟 → 首次验证易“看到旧邮编”而误判失败。
# 带几次重试吸收该延迟，把本可成功的切换从误判里救回来。
_ZIP_VERIFY_ATTEMPTS = 3         # 验证最大尝试次数
_ZIP_VERIFY_RETRY_DELAY = 1.2    # 每次验证之间等待（秒）

# 切邮编接口的路径（AmazonSession.ZIP_CHANGE_URL 的 path 部分）。
_ZIP_CHANGE_PATH = "/gp/delivery/ajax/address-change.html"


class AmazonSession:
    """
    Amazon 会话管理器
    每个实例维护独立的 cookie jar 和 session
    """

    AMAZON_BASE = "https://www.amazon.com"
    ZIP_CHANGE_URL = "https://www.amazon.com/gp/delivery/ajax/address-change.html"

    def __init__(self, proxy_manager: ProxyManager, zip_code: str = None,
                 max_clients: int = None):
        """
        Args:
            proxy_manager: 代理管理器
            zip_code: 配送邮编
            max_clients: 连接池大小（HTTP/1.1 下为最大 TCP 连接数）
        """
        self.proxy_manager = proxy_manager
        self.zip_code = zip_code or config.DEFAULT_ZIP_CODE
        self._max_clients = max_clients or config.MAX_CLIENTS
        self._session: Optional[AsyncSession] = None
        self._initialized = False
        self._init_lock = asyncio.Lock()
        self._request_count = 0
        self._last_url: Optional[str] = None
        # 最近一次初始化 / 切邮编失败的原因（短文本，给失败明细用；成功后清空）。
        # 以前 session 建不起来时任务只会被记成 `network` + 空详情，
        # 分不清是代理不通、首页被质询还是邮编设不上。
        # 只写不读：不参与任何判定。
        self.last_init_error: str = ""
        self.last_zip_error: str = ""
        # 智能指纹轮换：随机选择浏览器 profile（UA + impersonate + sec-ch-ua 三者匹配）
        profile = random.choice(config.BROWSER_PROFILES)
        self._impersonate = profile["impersonate"]
        self._sec_ch_ua = profile["sec_ch_ua"]
        self._user_agent = random.choice(profile["user_agents"])
        # 根据 UA 选择平台
        if "Windows" in self._user_agent:
            self._platform = '"Windows"'
        elif "Macintosh" in self._user_agent:
            self._platform = '"macOS"'
        else:
            self._platform = '"Linux"'

    async def initialize(self) -> bool:
        """
        初始化 session：
        1. 创建 curl_cffi 会话
        2. 访问 Amazon 首页获取 cookies（带重试）
        3. POST 设置邮编

        带锁保护：多个协程同时调用时，只有第一个执行初始化，其余等待并复用结果
        """
        async with self._init_lock:
            if self._initialized:
                return True

            for init_attempt in range(3):
                # 这一次尝试走到了哪一步：只给运行指标用，不参与判定。
                # 结果已经记进某个 init_try_* 之后置为 "counted"，免得后面
                # close() / report_blocked() 万一抛异常时同一轮又被记成异常。
                stage = "proxy"
                STATS.inc("init_try")
                try:
                    proxy = await self.proxy_manager.get_proxy()

                    self._session = AsyncSession(
                        impersonate=self._impersonate,
                        timeout=config.REQUEST_TIMEOUT,
                        proxy=proxy,
                        max_clients=self._max_clients,
                        # 必须显式指定 V1_1，否则 impersonate 通过 ALPN 协商 HTTP/2
                        # HTTP/1.1: 每请求独立 TCP 连接，丢包隔离
                        # 注意：CurlHttpVersion.V1_1 的整数值 = 2 (CURL_HTTP_VERSION_1_1)
                        http_version=CurlHttpVersion.V1_1,
                    )

                    # 1. 访问首页获取初始 cookies
                    headers = self._build_headers()
                    stage = "home"
                    resp = await self._session.get(
                        self.AMAZON_BASE,
                        headers=headers,
                    )
                    stage = "home_done"
                    STATS.home(resp.status_code, self.challenge_kind(resp))

                    # 只有 >= 300 才算首页失败 —— **刻意保持原样，不要收紧**。
                    #
                    # AWS WAF 质询（HTTP 202）在这里照常放行，往下走邮编 POST。
                    # 2026-12-17 试过把 202 / WAF 壳页也判成失败（PR #27），线上
                    # 建 session 的成功率随即塌掉：首页被质询的比例很高时，几乎
                    # 每次初始化都在这一步失败、sleep 3 秒重来，协程大部分时间在
                    # 排队等 session，采集速度从每分钟几千条掉到几百条，只能回退
                    # （#28）。照旧放行时 session 能建起来、采集正常 —— 原因没有
                    # 完全查清，在查清之前不要改这条规则。
                    # 202 出现得多不多，看运行指标里的「首页 202 占比」。
                    if resp.status_code >= 300:
                        self.last_init_error = f"首页 {self._diag(resp)}"
                        logger.warning(f"首页返回 {self._diag(resp)}，重试 ({init_attempt+1}/3)")
                        STATS.inc("init_try_home")
                        stage = "counted"
                        await self._session.close()
                        self._session = None
                        await asyncio.sleep(3)
                        continue
                    if resp.status_code != 200 and logger.isEnabledFor(logging.DEBUG):
                        logger.debug(f"首页 {self._diag(resp)}，按原规则继续设置邮编")

                    # 2. 设置邮编（带重试）
                    stage = "zip"
                    zip_ok = False
                    for zip_attempt in range(3):
                        if await self._set_zip_code():
                            zip_ok = True
                            break
                        logger.warning(f"📍 邮编设置失败 (尝试 {zip_attempt+1}/3)")
                        await asyncio.sleep(1)

                    if not zip_ok:
                        self.last_init_error = f"邮编设置失败: {self.last_zip_error or '未知'}"
                        logger.warning(f"⚠️ 邮编设置 3 次全失败，放弃当前代理 (初始化 {init_attempt+1}/3)")
                        STATS.inc("init_try_zip")
                        stage = "counted"
                        await self._session.close()
                        self._session = None
                        await self.proxy_manager.report_blocked()
                        await asyncio.sleep(2)
                        continue

                    # 3. 验证邮编是否生效
                    stage = "verify"
                    verified = await self._verify_zip_code()
                    if not verified:
                        self.last_init_error = f"邮编验证未通过: {self.last_zip_error or '未知'}"
                        logger.warning(f"⚠️ 邮编验证失败（页面未反映 {self.zip_code}），放弃当前代理 (初始化 {init_attempt+1}/3)")
                        STATS.inc("init_try_verify")
                        stage = "counted"
                        await self._session.close()
                        self._session = None
                        await self.proxy_manager.report_blocked()
                        await asyncio.sleep(2)
                        continue

                    self._initialized = True
                    self.last_init_error = ""
                    STATS.inc("init_try_ok")
                    stage = "counted"
                    logger.info(f"✅ Session 初始化成功 (邮编: {self.zip_code})")
                    return True

                except Exception as e:
                    self.last_init_error = f"{type(e).__name__}: {str(e)[:120]}"
                    if stage != "counted":
                        STATS.inc("init_try_exc")
                    if stage == "home":
                        STATS.inc("home_exc")
                    logger.error(f"❌ Session 初始化失败 (尝试 {init_attempt+1}/3): {e}")
                    if self._session:
                        await self._session.close()
                        self._session = None
                    if init_attempt < 2:
                        await asyncio.sleep(3)
                        continue

            logger.error("❌ Session 初始化失败，已重试 3 次")
            return False

    async def _set_zip_code(self) -> bool:
        """通过 POST 请求设置配送邮编"""
        posted = False
        try:
            if self._session is None:
                return False
            cookies = self._session.cookies
            session_id = None
            for cookie in cookies.jar:
                if cookie.name == "session-id":
                    session_id = cookie.value
                    break

            headers = self._build_headers()
            headers.update({
                "Content-Type": "application/x-www-form-urlencoded;charset=UTF-8",
                "X-Requested-With": "XMLHttpRequest",
                "Referer": "https://www.amazon.com/",
                "Origin": "https://www.amazon.com",
                "Sec-Fetch-Dest": "empty",
                "Sec-Fetch-Mode": "cors",
                "Sec-Fetch-Site": "same-origin",
                "anti-csrftoken-a2z": cookies.get("csm-hit", ""),
            })

            data = {
                "locationType": "LOCATION_INPUT",
                "zipCode": self.zip_code,
                "storeContext": "generic",
                "deviceType": "web",
                "pageType": "Gateway",
                "actionSource": "glow",
            }

            STATS.inc("zip_post")
            posted = True
            t_post = time.monotonic()
            try:
                resp = await self._session.post(
                    self.ZIP_CHANGE_URL,
                    headers=headers,
                    data=data,
                )
            finally:
                STATS.inc("zip_secs", time.monotonic() - t_post)

            if resp.status_code == 200:
                # 判定规则**刻意保持原样**：200 但正文不是 JSON（含空正文）也算成功。
                # PR #27 曾把它改判为失败，线上建 session 的成功率随即塌掉
                # （见 initialize 里首页那段注释），已回退。邮编到底有没有生效，
                # 由随后的验证 GET（初始化时）或商品页的 glow 挂件（on_fetch）兜底。
                # 这种回应出现得多不多，看运行指标里的「邮编POST 非JSON」。
                try:
                    result = resp.json()
                    if result.get("isValidAddress") == 1:
                        STATS.inc("zip_ok_json")
                        self.last_zip_error = ""
                        logger.info(f"📍 邮编设置成功: {self.zip_code}")
                        return True
                    else:
                        STATS.inc("zip_rejected")
                        self.last_zip_error = "POST 200 isValidAddress!=1"
                        logger.warning(f"📍 邮编设置响应: {result}")
                        return False
                except Exception:
                    STATS.inc("zip_ok_nonjson")
                    self.last_zip_error = ""
                    logger.info(f"📍 邮编设置请求已发送 (200，正文不是 JSON：{self._diag(resp, _ZIP_CHANGE_PATH)})")
                    return True
            else:
                STATS.inc("zip_non200")
                # 诊断文本里不重复写接口自己的路径；写出来的 path 表示 POST 被带去了别处。
                diag = self._diag(resp, _ZIP_CHANGE_PATH)
                self.last_zip_error = f"POST {diag}"
                logger.warning(f"📍 邮编设置返回 {diag}")
                return False

        except Exception as e:
            if posted:
                STATS.inc("zip_exc")
            self.last_zip_error = f"POST {type(e).__name__}: {str(e)[:120]}"
            logger.error(f"📍 邮编设置异常: {e}")
            return False

    async def _verify_zip_code(self, timeout: float = 8.0) -> bool:
        """验证邮编是否实际生效（用较短超时，避免验证 GET 空耗到 20s）"""
        STATS.inc("vfy_total")
        try:
            headers = self._build_headers(referer="https://www.amazon.com/")
            resp = await self._session.get(
                self.AMAZON_BASE,
                headers=headers,
                timeout=timeout,
            )
            if resp.status_code != 200:
                STATS.inc("vfy_non200")
                if resp.status_code == 202:
                    STATS.inc("vfy_202")
                self.last_zip_error = f"验证页 {self._diag(resp)}"
                logger.warning(f"📍 邮编验证页不可用: {self._diag(resp)}")
                return False

            # 复用与 Tier 2a on_fetch 相同的判定逻辑（单一事实源），
            # 仅在此处补充首页语境下的日志。
            eff = zip_effective_in_html(self.zip_code, resp.text)
            if eff is True:
                STATS.inc("vfy_pass")
                self.last_zip_error = ""
                logger.info(f"📍 邮编验证通过: {self.zip_code}")
                return True
            if eff is False:
                STATS.inc("vfy_mismatch")
                self.last_zip_error = f"验证页显示的不是 {self.zip_code}"
                logger.warning(f"📍 邮编验证不匹配/非美国区: 期望 {self.zip_code}")
                return False
            STATS.inc("vfy_nowidget")
            logger.info(f"📍 邮编验证: 未找到 location widget，但无异常货币标识")
            return True

        except Exception as e:
            STATS.inc("vfy_exc")
            self.last_zip_error = f"验证 {type(e).__name__}: {str(e)[:120]}"
            logger.error(f"📍 邮编验证异常: {e}")
            return False

    async def change_zip_code(self, new_zip: str, verify: bool = True) -> bool:
        """在已初始化的 session 上原地切换邮编（保留代理 IP + cookies）。

        相比重建整个 session（约 5-10s），换 zip 只是一次 POST + 一次 GET 验证（~1-2s）。
        失败时回滚 self.zip_code 到原值，并返回 False；调用方可决定是否换 session。

        Args:
            new_zip: 目标邮编（5 位数字字符串）。
            verify:  是否做页面级验证（默认 True；快速链路场景可设为 False）。
        Returns:
            True 切换成功，False 切换失败（已回滚）。
        """
        if not new_zip or new_zip == self.zip_code:
            return True
        if not self._initialized or self._session is None:
            # session 还没就绪 → 只更新内存属性，等 initialize() 时使用新值
            self.zip_code = new_zip
            return True
        old_zip = self.zip_code
        self.zip_code = new_zip
        # 1) POST 设置邮编
        if not await self._set_zip_code():
            logger.warning(f"📍 切换邮编失败（POST 阶段）: {old_zip} → {new_zip}，已回滚")
            self.zip_code = old_zip
            return False
        # 2) 可选：验证页面是否生效（带重试吸收 TPS 换 IP 的地址传播延迟）
        if verify:
            ok = False
            for vattempt in range(_ZIP_VERIFY_ATTEMPTS):
                try:
                    ok = await self._verify_zip_code()
                except Exception as e:
                    logger.warning(f"📍 切换邮编验证异常: {e}")
                    ok = False
                if ok:
                    break
                # POST 已被 Amazon 接受；换 IP 场景下地址有传播延迟，
                # 短暂等待后重验即可，无需重发 POST。
                if vattempt < _ZIP_VERIFY_ATTEMPTS - 1:
                    await asyncio.sleep(_ZIP_VERIFY_RETRY_DELAY)
            if not ok:
                logger.warning(f"📍 切换邮编未通过验证（{_ZIP_VERIFY_ATTEMPTS} 次）: {old_zip} → {new_zip}，已回滚")
                # 尽力把邮编改回去（best-effort）。回滚用的也是 _set_zip_code，
                # 它会改写 last_zip_error —— 回滚成功就清空、回滚失败就换成回滚
                # 那次 POST 的回应。两种都不是「这次切换为什么失败」的答案
                # （答案是验证没通过），所以先存下来，回滚完再放回去。
                why = self.last_zip_error or "验证未通过"
                self.zip_code = old_zip
                try:
                    await self._set_zip_code()
                except Exception:
                    pass
                self.last_zip_error = why
                return False
        logger.info(f"📍 邮编切换成功: {old_zip} → {new_zip}")
        return True

    async def resend_zip_code(self) -> bool:
        """在同一 session 上重发一次当前邮编的 POST（不换 session、不重建、不验证）。

        on_fetch 模式下商品页 glow 显示邮编未生效时使用：TPS 代理下未生效多因设置
        POST 落的 IP 与后续抓页 IP 不一致，重发一次 POST（配合下一次抓页换新 IP）
        通常即可让 glow 命中，代价远小于冷轮换（关 session + report_blocked，喂给
        代理 429/被封计数）。返回 True 表示 POST 已成功发出、可原地重采。
        """
        if not self._initialized or self._session is None:
            return False
        try:
            return await self._set_zip_code()
        except Exception as e:
            logger.warning(f"📍 邮编重发异常: {e}")
            return False

    def _build_headers(self, referer: str = None) -> Dict[str, str]:
        """构建反指纹请求头"""
        headers = {
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8",
            "Accept-Language": "en-US,en;q=0.9",
            "Accept-Encoding": "gzip, deflate, br",
            "User-Agent": self._user_agent,
            "Upgrade-Insecure-Requests": "1",
            "sec-ch-ua": self._sec_ch_ua,
            "sec-ch-ua-mobile": "?0",
            "sec-ch-ua-platform": self._platform,
            "Sec-Fetch-Dest": "document",
            "Sec-Fetch-Mode": "navigate",
            "Sec-Fetch-Site": "none",
            "Sec-Fetch-User": "?1",
        }

        if referer:
            headers["Referer"] = referer
            headers["Sec-Fetch-Site"] = "same-origin"
        elif self._last_url:
            headers["Referer"] = self._last_url
            headers["Sec-Fetch-Site"] = "same-origin"

        return headers

    async def fetch_product_page(self, asin: str, max_recv_speed: int = 0) -> Optional[Response]:
        """采集 Amazon 商品页面"""
        if not self._initialized:
            await self.initialize()

        if self._session is None:
            logger.warning(f"⚠️ Session 未就绪，跳过 ASIN={asin}")
            return None

        # v3: 加 ?th=1&psc=1 获取具体变体价格（而非价格区间）
        url = f"{self.AMAZON_BASE}/dp/{asin}?th=1&psc=1"
        referer = self._last_url or f"{self.AMAZON_BASE}/"
        headers = self._build_headers(referer=referer)

        try:
            resp = await self._session.get(
                url,
                headers=headers,
                max_recv_speed=max_recv_speed,
            )

            self._last_url = url
            self._request_count += 1

            if resp.status_code == 200 and len(resp.content) < 1000:
                logger.warning(f"⚠️ ASIN={asin} 响应体过短 ({len(resp.content)} bytes)，视为空页面")
                return None

            return resp
        except Exception as e:
            logger.error(f"❌ 请求失败 ASIN={asin}: {e}")
            return None

    async def fetch_product_page_by_url(self, url: str) -> Optional[Response]:
        """请求任意 Amazon URL（用于 AOD AJAX 等辅助请求）"""
        if not self._initialized or self._session is None:
            return None
        try:
            headers = self._build_headers(referer=self._last_url or f"{self.AMAZON_BASE}/")
            resp = await self._session.get(url, headers=headers)
            return resp
        except Exception as e:
            logger.debug(f"辅助请求失败: {e}")
            return None

    async def fetch_seller_listing_page(self, seller_id: str, page: int = 1,
                                         max_recv_speed: int = 0) -> Optional[Response]:
        """采集 Amazon 三方卖家店内列表页（F-009）。

        URL 形如 /s?me={seller_id}&page=N，每页约 16 商品。
        """
        if not self._initialized:
            await self.initialize()

        if self._session is None:
            logger.warning(f"⚠️ Session 未就绪，跳过 seller={seller_id} page={page}")
            return None

        url = f"{self.AMAZON_BASE}/s?me={seller_id}&page={page}"
        referer = self._last_url or f"{self.AMAZON_BASE}/"
        headers = self._build_headers(referer=referer)

        try:
            resp = await self._session.get(
                url,
                headers=headers,
                max_recv_speed=max_recv_speed,
            )
            self._last_url = url
            self._request_count += 1

            if resp.status_code == 200 and len(resp.content) < 1000:
                logger.warning(f"⚠️ seller={seller_id} page={page} 响应体过短 ({len(resp.content)} bytes)，视为空页")
                return None
            return resp
        except Exception as e:
            logger.error(f"❌ 卖家列表请求失败 seller={seller_id} page={page}: {e}")
            return None

    async def fetch_search_page(self, keyword: str, page: int = 1,
                                search_params: Optional[dict] = None,
                                max_recv_speed: int = 0) -> Optional[Response]:
        """采集 Amazon 关键词搜索结果页（F-010）。

        URL 由 `common.core.searchurl.build_search_url` 构造 —— **不在这里拼**。
        理由见那个模块的头注：server 校验筛选参数、worker 拼 URL，两件事必须
        由同一份规则驱动，否则会出现"server 收下了 delivery=prime、worker 拼
        URL 时把它丢了"这种静默失效（批次名、进度、发现数全部正常，只有数据是错的）。

        ⚠ 这里**不用** `self.AMAZON_BASE`：搜索支持跨站点（`params['domain']`），
        而 AMAZON_BASE 是 session 建立时钉死的单一站点。build_search_url 返回
        绝对 URL，站点信息在参数里。
        """
        if not self._initialized:
            await self.initialize()

        if self._session is None:
            logger.warning(f"⚠️ Session 未就绪，跳过 search={keyword!r} page={page}")
            return None

        url = build_search_url(keyword, page, search_params or {})
        referer = self._last_url or f"{self.AMAZON_BASE}/"
        headers = self._build_headers(referer=referer)

        try:
            resp = await self._session.get(
                url,
                headers=headers,
                max_recv_speed=max_recv_speed,
            )
            self._last_url = url
            self._request_count += 1

            # 与 fetch_seller_listing_page 同一条兜底：200 但体积过小 = 空壳页，
            # 当作失败让上层重试，而不是当成"这个关键词没有结果"。
            if resp.status_code == 200 and len(resp.content) < 1000:
                logger.warning(
                    f"⚠️ search={keyword!r} page={page} 响应体过短 ({len(resp.content)} bytes)，视为空页")
                return None
            return resp
        except Exception as e:
            logger.error(f"❌ 搜索页请求失败 keyword={keyword!r} page={page}: {e}")
            return None

    def is_ready(self) -> bool:
        """检查 session 是否已初始化并可用"""
        return self._initialized and self._session is not None

    def is_captcha(self, response: Response) -> bool:
        """检测响应是否为 CAPTCHA 验证码页面"""
        if response is None:
            return False
        text = response.text
        if "captcha" in response.url.lower():
            return True
        if "validateCaptcha" in text or "Robot Check" in text:
            return True
        return False

    def challenge_kind(self, response: Response) -> Optional[str]:
        """响应是否为 Amazon 质询页（checkpoint「Continue shopping」/ AWS WAF）。

        是则返回类型标签（``blockpage.CHECKPOINT`` / ``WAF`` / ``HTTP_202``），
        否则返回 None。判定规则只有一份，在 ``worker/blockpage.py``。

        **只用于失败原因的标签和运行指标，不参与任何判定**：采集流程里质询页
        照旧走它原来的分支（商品页上是「标题为空」那条：记一次失败、
        rotate_on_empty、本地重试），只是上报的 error_type / error_detail 说清楚
        它是什么。PR #27 曾让 ``is_blocked`` 也认质询页（改走「被封」分支：
        计入封锁率、立即冷轮换、不再本地重试），合并后采集速度大幅下降、已回退，
        所以这里不要再接回 ``is_blocked``。

        注意它也**不属于** ``is_captcha``：``is_captcha`` 为真会触发
        ``solve_captcha``（图片 OCR），而这两种质询页没有图片可识别。
        这里只识别，不尝试自动通过。

        任何异常都吞掉返回 None（调用点在采集主流程里，不能因为贴标签出错而
        改变流程）。
        """
        if response is None:
            return None
        try:
            try:
                text = response.text
            except Exception:
                text = ""
            return blockpage.detect_challenge(
                getattr(response, "status_code", None),
                getattr(response, "url", "") or "",
                getattr(response, "headers", None),
                text,
            )
        except Exception:
            return None

    def is_blocked(self, response: Response) -> bool:
        """检测是否被 Amazon 封锁（403/503、验证码、API 封锁短页）。

        质询页（checkpoint / WAF）**不在**这里 —— 见 ``challenge_kind`` 的说明。
        """
        if response is None:
            return False

        if response.status_code == 404:
            return False

        if response.status_code in (403, 503):
            return True

        if self.is_captcha(response):
            return True

        text = response.text
        if "api-services-support@amazon.com" in text and len(text) < 20000:
            return True

        return False

    def block_reason(self, response: Response) -> str:
        """这个响应是**哪一种**拦截页的短标签；说不出来返回空串。

        取值：``checkpoint`` / ``waf`` / ``http202`` / ``captcha`` / ``api_block``。
        只用于失败明细和日志，不参与任何判定。

        403/503 不贴 ``api_block``：状态码本身就是原因（调用方已经会写
        ``HTTP 503``），而 Amazon 的 503 错误页正文里恰好也带着
        api-services-support 那行注释 —— 不排除的话，每一个普通的 503 都会被
        说成「API 封锁页」。质询页和验证码页不受此限（那是比状态码更具体的信息）。
        """
        if response is None:
            return ""
        try:
            kind = self.challenge_kind(response)
            if kind:
                return kind
            if self.is_captcha(response):
                return "captcha"
            if getattr(response, "status_code", None) in (403, 503):
                return ""
            text = response.text
            if "api-services-support@amazon.com" in text and len(text) < 20000:
                return "api_block"
        except Exception:
            pass
        return ""

    def describe_response(self, response: Response, expect_in_path: str = None) -> str:
        """一个响应的一行诊断文本：``HTTP 200 checkpoint len=295324 path=/checkpoint/continue``。

        格式只有一份，在 ``blockpage.describe_response``（那里说明了每一段的含义）。
        ``expect_in_path``：本次请求本来该落在哪里，最终落在那里就不写 path。
        以 ``/`` 开头的是整条路径，要相等才算（不分大小写、不计结尾的 ``/``）；
        否则是路径片段（如 ASIN），含有即可。
        任何属性缺失都不抛（测试桩、异常响应）。
        """
        if response is None:
            return "无响应"
        try:
            body_len = len(response.content)
        except Exception:
            body_len = None
        return blockpage.describe_response(
            getattr(response, "status_code", None),
            self.block_reason(response),
            body_len,
            getattr(response, "url", "") or "",
            expect_in_path=expect_in_path,
        )

    def _diag(self, response: Response, expect_in_path: str = None) -> str:
        """``describe_response`` 的绝不抛异常版本，给 session 内部的日志与失败原因用。

        调用点都在初始化 / 切邮编的 try 块里：诊断文本自己出错时如果抛出去，
        会被当成「这一步失败」而改变流程（多 sleep 一轮、换代理）。
        """
        try:
            return self.describe_response(response, expect_in_path=expect_in_path)
        except Exception:
            try:
                return f"HTTP {getattr(response, 'status_code', '?')}"
            except Exception:
                return "HTTP ?"

    async def solve_captcha(self, response: Response) -> bool:
        """
        尝试自动解决 CAPTCHA 验证码。

        流程：
        1. 从 CAPTCHA 页面 HTML 提取图片 URL 和表单字段
        2. 使用 amazoncaptcha 库本地 OCR 识别
        3. 提交解决方案到 Amazon 验证端点
        4. 验证是否成功（返回非验证码页面）

        Returns:
            True: 验证码解决成功，session 可继续使用
            False: 解决失败（库不可用 / 提取失败 / 识别失败 / 验证失败）
        """
        if not _CAPTCHA_AVAILABLE:
            return False

        if response is None or self._session is None:
            return False

        try:
            text = response.text

            # 提取 CAPTCHA 图片 URL
            img_match = re.search(
                r'<img[^>]+src=["\']([^"\']*captcha[^"\']*)["\']',
                text, re.IGNORECASE
            )
            if not img_match:
                logger.debug("CAPTCHA: 未找到验证码图片 URL")
                return False

            img_url = img_match.group(1)
            if img_url.startswith("//"):
                img_url = "https:" + img_url

            # 提取表单隐藏字段 (amzn, amzn-r)
            amzn_match = re.search(r'name=["\']amzn["\'][^>]+value=["\']([^"\']*)["\']', text)
            amzn_r_match = re.search(r'name=["\']amzn-r["\'][^>]+value=["\']([^"\']*)["\']', text)

            amzn_val = amzn_match.group(1) if amzn_match else ""
            amzn_r_val = amzn_r_match.group(1) if amzn_r_match else ""

            # 使用 amazoncaptcha 本地 OCR 解决
            captcha = AmazonCaptcha.fromlink(img_url)
            solution = captcha.solve()

            if solution == "Not solved" or not solution:
                logger.warning(f"CAPTCHA: OCR 识别失败 (img: {img_url[:80]})")
                return False

            logger.info(f"CAPTCHA: OCR 识别结果 = '{solution}'")

            # 提交验证码解决方案
            validate_url = f"{self.AMAZON_BASE}/errors/validateCaptcha"
            params = {
                "amzn": amzn_val,
                "amzn-r": amzn_r_val,
                "field-keywords": solution,
            }

            headers = self._build_headers(referer=response.url)
            verify_resp = await self._session.get(
                validate_url,
                params=params,
                headers=headers,
            )

            # 验证是否成功：返回页面不再包含 CAPTCHA
            if verify_resp.status_code == 200 and not self.is_captcha(verify_resp):
                logger.info("CAPTCHA: 验证码解决成功，session 可继续使用")
                return True
            else:
                logger.warning(f"CAPTCHA: 验证提交后仍被拦截 (HTTP {verify_resp.status_code})")
                return False

        except Exception as e:
            logger.warning(f"CAPTCHA: 解决过程异常: {e}")
            return False

    def is_404(self, response: Response) -> bool:
        """检测商品是否不存在"""
        return response.status_code == 404

    async def close(self):
        """关闭会话"""
        if self._session:
            await self._session.close()
            self._session = None
            self._initialized = False

    @property
    def stats(self) -> Dict:
        """获取会话统计"""
        return {
            "initialized": self._initialized,
            "zip_code": self.zip_code,
            "request_count": self._request_count,
            "user_agent": self._user_agent[:50] + "...",
        }


