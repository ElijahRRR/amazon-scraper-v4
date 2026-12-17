# tests/fixtures/book_oos —— 图书版式的缺货页（美国站）

给 `tests/test_parser_block_and_oos.py`、`tests/test_engine_block_pages.py` 用。

## 守什么

图书版式（`div#dp.book`，不只是书：日历、手账、贺卡类目也用它）的缺货页
**没有 `div#availability`**。「Currently unavailable.」写在购买框里：

    #buybox > #outOfStockBuyBox_feature_div > form#addToCart > div#outOfStock

解析器原来只读 `#availability`，于是这类页面价格 / 库存 / 品牌全是 `N/A`，
engine 判成「解析不完整（核心字段全部缺失）」，重试到上限后失败 ——
8 天里 170 条这种失败有 135 条集中在 8 个这样的 ASIN 上，每一轮采集都重复一遍。
实际上它是一个确定的结果：**不可售**。

## 来源

`dp_us_B0GYQQG19B_book_out_of_stock.html.gz`：2026-12-16 抓的
`https://www.amazon.com/dp/B0GYQQG19B?th=1&psc=1`，邮编 10001。
同批抓的 B0GYQP6141、B0GYQQ8XWV 是同一种结构。

## 裁剪做了什么

1. 剥掉 `<script>` / `<style>` / `<noscript>` / `<svg>` / `<iframe>` / `<link>` / 注释；
2. 只留三块，套回 `div#dp.book > #dp-container` 的外壳（class 原样）：
   标题块、署名块、`#buybox` 整棵子树（经 selectolax 序列化，标签与属性原样）；
3. 脱敏：三处 `anti-csrftoken-a2z` → `CSRF-REDACTED`，session-id 形态的数字 → 全 0；
4. gzip -9，2.5 KB。

裁剪后核对过：现价 / buybox 价 / 库存状态 / 库存数 / 发货方 / 运费 / 页面 ASIN
在两条解析引擎上与完整页面逐字段相同（修复前后都是）。
配送日期不在此列：修复前 lxml 引擎在完整页面上从购买框**之外**读到过一个
`Dec 21`（缺货页上的假数据），片段里没有那一块。

## 会过期

这是 2026-12 的结构。用例红了先抓一张新页面确认是页面变了还是解析器退化了。
