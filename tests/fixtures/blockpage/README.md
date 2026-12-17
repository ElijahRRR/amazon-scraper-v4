# tests/fixtures/blockpage —— Amazon 质询页 / 拦截页的真实样本

给 `tests/test_blockpage.py`、`tests/test_session_block_detection.py`、
`tests/test_engine_block_pages.py`、`tests/test_parser_block_and_oos.py` 用。

守的是一件事：**worker 拿到质询页时，必须认出它是什么，并如实上报**（`error_type=blocked`，
明细写明页面类型），而不是笼统记成「标题为空」。2026-12 连续几波「标题为空」的失败，
就是因为下面前两种页面当时一个都不认识。

注意：认出来**只用于贴标签，不改变处理流程** —— 质询页照旧按「标题为空」那条流程
处理（记一次失败、轮换、本地重试），建 session 时首页的 202 也照旧放行。PR #27 曾把
这些页面改走「被封」流程、把首页 202 判成失败，合并后采集速度大幅下降，已回退（#28）。
下表「当时为什么漏掉」一栏描述的是识别上的缺口，不是要改的流程。

## 三张样本

| 夹具 | 是什么 | 当时为什么漏掉 |
|---|---|---|
| `checkpoint_continue.html.gz` | 「Continue shopping」人机验证页。请求 `/dp/<asin>` 被重定向到 `/checkpoint/continue?token=...`，**HTTP 200**。正文是 `div#tmms-challenge` 里的一张 `form#checkpointForm`（`POST /checkpoint/validate`，隐藏字段 `token` + 按钮 `continueClick`） | 不是 403/503；全页没有 `captcha` / `validateCaptcha` / `Robot Check`；带**完整导航栏**（配送地址挂件 `#glow-ingress-line2` 也在），原始体积约 295 KB，和正常商品页一个量级；没有 `<title>`、没有 `#productTitle` ⇒ 被交给解析器，最后记成 `parse_error / 标题为空` |
| `waf_challenge_202.html` | AWS WAF 质询壳页。**HTTP 202**，响应头 `x-amzn-waf-action: challenge`，正文只有加载 `challenge.js` 的脚本（`window.gokuProps`、`window.awsWafCookieDomainList`），不种任何 cookie | 202 不在旧判断「`status >= 300` 才算失败」里；首页拿到它时 session 初始化照常往下走，没有 cookie → 切邮编 POST 返回 200 空正文 → 被当成功 |
| `continue_interstitial.html` | 小号拦截页（3.7 KB，HTTP 200）：「Click the button below to continue shopping」，`form[action="/errors_page/validateCaptcha"]`，没有验证码图片 | **没有漏**：正文里有 `validateCaptcha`，`is_captcha` 一直认得它。放在这里是做对照 —— 它该继续归 `is_captcha` 管，而不是被新规则抢走 |

## 来源

* `checkpoint_continue`：2026-12-16 07:5x (UTC)，用本仓库自己的 `AmazonSession`
  请求 `https://www.amazon.com/dp/B0GGBC1MFS?th=1&psc=1` 得到；最终 URL 是
  `https://www.amazon.com/checkpoint/continue?token=...`，重定向一跳。
  同一天线上机器经生产代理独立复现了同一张页面（三个请求、约 270 KB、
  最终都落在 `/checkpoint/continue`）。
* `waf_challenge_202`：2026-12-16，无 cookie 请求 `https://www.amazon.com/`，
  35 分钟内 46 次探测有 39 次得到它。
* `continue_interstitial`：2026-12-16，同一 session 连续请求商品页，
  第 4 张起开始出现（请求的是 `/dp/B07P1G8MHJ`，URL 不变，没有重定向）。

响应头和最终 URL 不在 HTML 里，用例里按上面的实测值**现给**（状态码、
`x-amzn-waf-action`、`/checkpoint/continue`）。

## 做过的改动

样本是抓到什么存什么，只做了两类处理，都不碰被测特征：

1. **脱敏**（换成占位符，长度与格式不保证）
   * checkpoint：表单 `token` 与登录链接里的同一个 token → `v1.TOKEN-REDACTED`；
     session-id 形态的数字 → `000-0000000-0000000`；请求 ID → `REQUESTID0REDACTED00`；
     CSRF 值（`anti-csrftoken-a2z`、`glow-validation-token`）→ `CSRF-REDACTED`；
     全部 `<meta>` 删除（里面有 `encrypted-slate-token`、`bidi-bearer-token` 等令牌）；
     配送挂件第一行（`#glow-ingress-line1`）里按出口 IP 定位出来的城市与邮编
     → `Somewhere 00000`。
   * WAF：`gokuProps` 的 `key` / `iv` / `context` → `*-REDACTED`；
     `challenge.js` 所在的 `token.awswaf.com` 子域与路径段 → 全 0。
   * interstitial：隐藏字段 `amzn` → `AMZN-REDACTED==`，`field-keywords` → `REDACT`。
2. **瘦身**（只对 checkpoint）：剥掉 `<script>` / `<style>` / `<noscript>` / `<svg>` /
   `<iframe>` / `<link>` / 注释，`data:image/...` 换成 `data:,`，gzip -9。
   295 KB → 58 KB（gzip 后 11 KB）。导航栏、页脚、质询表单的标签与属性原样保留，
   所以「体积远大于 20 KB 的小页面阈值」「带配送地址挂件」这两条性质还在
   （`tests/test_blockpage.py` 里有用例盯着，夹具被裁过头会先红）。

抓样本时没有设邮编，配送挂件显示的是抓取机器出口 IP 的默认地区（已换成上面的占位符，
它不是任何用户的地址，但也没有理由进仓库）。线上那次复现里挂件显示的是目标邮编 ——
用例在夹具上现改 `#glow-ingress-line2` 来表达「邮编校验通过也不代表拿到了商品页」。

## 没有做的事

这些样本只用于**识别**。仓库里没有、也不打算有自动提交质询表单或求解 WAF 令牌的代码。

## 会过期

Amazon 随时改版。识别规则有三条互为备份的正文特征加一条 URL 规则
（`worker/blockpage.py`），其中任意一条还在就认得出来；用例红了先抓一张新样本，
确认是页面变了还是规则退化了。
