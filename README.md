# Market News Radar（币圈 / 美股 / 宏观 实时热点飞书推送系统）

面向交易者开仓前方向判断的 **0 服务器成本、24/7 自动运行** 突发新闻雷达。持续抓取 **宏观政策、美股财报/监管、币圈一手快讯与交易所公告**，经三层去重与 **DeepSeek AI** 翻译分级后，以色彩分级互动卡片推送到你的飞书群。

---

## 核心特性

- **三线精选信源 & 故障隔离**：通过 [`config/sources.yaml`](config/sources.yaml) 声明式管理 Federal Reserve、CNBC、MarketWatch、Seeking Alpha、Yahoo Finance、PANews 实时快讯、Odaily 星球日报快讯、Binance 官方公告、CoinDesk、The Block、Cointelegraph、Decrypt（以及可选 Finnhub）；并发抓取，单源超时/失败不阻塞其余信源。
- **高信噪比与三层去重**：
  - 严格时效过滤（默认仅处理最近 **90 分钟** 内的热点，支持冷启动防刷屏保护：首次运行最多推最近 60 分钟内最重要的 3 条）。
  - 三层去重：规范化 URL / 原生 ID 精确去重 + 标题相似度（24 小时窗口）近似去重 + LLM 同批次跨源事件聚类与 `event_key` 跨轮去重。
  - 规则初筛提前拦截广告、软文、价格预测、周报复盘等低质内容，节省 Token。
- **DeepSeek 智能研判 + 规则兜底**：默认调用 OpenAI 兼容接口（`deepseek-flash`），完成英文一手源地道中文翻译、影响标的识别、S/A/B/C 四级打分与一句话盘面逻辑；若 API 欠费、限流或未配置 Key，自动降级为 **S 级硬催化规则兜底**，确保重磅突发不漏推。
- **飞书色彩分级互动卡片**：
  - 🔴 **S 级突发（红卡）**：每条独立推送。
  - 🟠 **A 级催化（橙卡）**：单轮最多独立推送 5 张，超出部分自动合并为 1 张 🩵 **本轮 A 级汇总卡**，杜绝极端行情刷屏。
  - 🔵 **规则兜底（蓝卡）**：LLM 不可用时命中的 S 级硬催化。
  - ⚪ **运维告警（灰卡）**：DeepSeek 401/402 欠费或连续故障、核心信源长时间失联时低频提醒（同类告警 24 小时内最多 1 次）。
  - 所有卡片均展示 **北京时间（UTC+8）**，并附带 `仅供参考，不构成投资建议` 免责声明，支持飞书 **HMAC-SHA256 签名校验**。
- **GitHub Public 仓库 0 成本 24/7 云跑**：每 10 分钟定时触发，所有密钥存放于 GitHub Secrets；状态保存在单提交孤儿 `state` 分支（不膨胀历史），内置 **45 天 `main` 分支自动保活**，避免满 **60 天** 无提交被 GitHub 停用定时任务。

---

## 快速开始：先在本地验证真实信源质量（暂不配置飞书）

环境要求：**Python 3.11+**。

### 1. 安装依赖与准备本地环境变量

在项目根目录（例如 `D:\market-news-radar`）创建虚拟环境并安装（使用 `--no-cache-dir` 避免占用系统盘缓存）：

```powershell
# Windows PowerShell 示例
python -m venv .venv
.\.venv\Scripts\pip.exe install --no-cache-dir -e ".[dev]"

# 复制环境变量模板（.env 已被 .gitignore 忽略，切勿提交到仓库）
Copy-Item .env.example .env
```

Linux / macOS：

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --no-cache-dir -e ".[dev]"
cp .env.example .env
```

### 2. 检查全部信源连通性

```powershell
.\.venv\Scripts\python.exe -m market_news_radar check-sources
```

该命令会并发实测 `config/sources.yaml` 中每个已启用信源的 HTTP 状态、耗时、抓到条目数和最新文章时间，方便直观确认信源是否畅通。

### 3. 本地 `--dry-run` 干跑预览（不发飞书、不改写状态）

```powershell
.\.venv\Scripts\python.exe -m market_news_radar run --dry-run
```

- 未填 `LLM_API_KEY` 时，会自动以规则兜底模式运行并打印抓到的新鲜条目与卡片预览。
- 如果你想先建立本地去重基线但不推送任何历史新闻，可运行：

```powershell
.\.venv\Scripts\python.exe -m market_news_radar run --init-state
```

---

## 5 分钟上线指南（DeepSeek + 飞书 + GitHub Actions）

### 第一步：获取并验证 DeepSeek API Key

1. 访问 [DeepSeek 开放平台](https://platform.deepseek.com/) 注册/登录，建议先少量预充值（例如 ¥10；默认 `deepseek-flash` 模型日均消耗仅几分钱，足够运行数月）。
2. 在「API Keys」页面创建一个新密钥，复制到本地 `.env`：

```dotenv
LLM_API_KEY=sk-你的DeepSeek密钥
LLM_BASE_URL=https://api.deepseek.com
LLM_MODEL=deepseek-flash
```

3. 再运行一次本地预览，检查中文翻译、影响标的、S/A 分级与多空逻辑质量：

```powershell
.\.venv\Scripts\python.exe -m market_news_radar run --dry-run
```

> 底层采用标准 OpenAI 兼容协议，如需切换其他兼容模型（如 Qwen、Gemini OpenAI 兼容端点等），只需修改 `LLM_BASE_URL` 和 `LLM_MODEL`。

---

### 第二步：3 步接入飞书群自定义机器人并实测发卡

1. **添加自定义机器人**：打开你的自用飞书群（可新建内部群/个人测试群）→ 点击右上角 **群设置** → **群机器人** → **添加机器人** → 选择 **「自定义机器人」**，填写名称（如 `市场热点雷达`）。
2. **开启签名校验（强烈推荐）**：在机器人安全设置中勾选 **「签名校验」**，分别复制生成的 **Webhook 地址** 与 **签名密钥（Secret）**。
3. **填入 `.env` 并发送测试卡片**：

```dotenv
FEISHU_WEBHOOK_URL=https://open.feishu.cn/open-apis/bot/v2/hook/xxxxxxxx
FEISHU_WEBHOOK_SECRET=你的签名校验密钥
```

运行测试命令：

```powershell
.\.venv\Scripts\python.exe -m market_news_radar test-feishu
```

确认飞书群成功收到测试互动卡片，即代表 Webhook 地址与 HMAC-SHA256 签名校验配置无误。

---

### 第三步：部署到 GitHub Public 仓库实现 24/7 云端自动运行

> **为什么选 Public（公开）仓库？** GitHub 对 **Public** 仓库的 GitHub Actions 提供 **永久免费且不限分钟数** 额度。本项目将所有敏感凭证统一存放在加密的 GitHub Secrets 中，程序日志内置 `SecretRedactor` 自动脱敏，代码和 `state` 分支均不包含任何密钥。

1. **创建公开仓库并推送代码**：
   - 在 GitHub 新建一个 **Public** 仓库（默认分支 `main`）。
   - 确认 `git status` 中没有 `.env` 或 `data/`，然后将代码推送至 `origin main`。
2. **配置 Repository Secrets（必填密钥）**：
   - 进入仓库 `Settings → Secrets and variables → Actions → Secrets` → 点击 **New repository secret**，依次添加：
     - `LLM_API_KEY`：DeepSeek API Key（推荐必填；留空将自动降级为规则兜底）
     - `FEISHU_WEBHOOK_URL`：飞书自定义机器人 Webhook 地址（必填）
     - `FEISHU_WEBHOOK_SECRET`：飞书签名校验密钥（推荐必填）
     - `FINNHUB_API_KEY`：可选 Finnhub 免费 Key，不填自动跳过
   - 如需调整非敏感参数，可在同一页面的 **Variables**（Repository variables）中添加 `MIN_PUSH_GRADE`、`MAX_AGE_MINUTES`、`LLM_BASE_URL`、`LLM_MODEL`。
3. **确认 Actions 写入权限**：
   - 工作流文件 [`.github/workflows/news-radar.yml`](.github/workflows/news-radar.yml) 已声明 `permissions: { contents: write }`，用于推送孤儿 `state` 分支与 `main` 保活提交。
   - 请确保仓库 `Settings → Actions → General` 已启用 Actions，且不要对 `main` 分支开启会拦截 `github-actions[bot]` 提交的保护规则。
4. **手动测试工作流（Manual Run）**：
   - 打开仓库顶部 **Actions** 标签页 → 左侧选择 **Market News Radar** → 点击右侧 **Run workflow**：
     1. 先勾选 `dry_run`（`true`）运行一次，在日志中确认抓取、分析与卡片预览均正常（此时不会发送飞书消息，也不会写入 `state` 分支）。
     2. 再取消勾选 `dry_run`（`false`）运行一次，确认飞书群收到实时卡片，且仓库自动生成了仅含 `radar_state.json` 的 `state` 分支。
   - 验证通过后无需人工干预，系统将按 `*/10 * * * *` 每 10 分钟自动巡检一次（GitHub Actions 定时调度存在约 1–5 分钟自然抖动）。

---

## 自定义配置

### 1. 调整推送门槛与运行参数

| 环境变量 / Variable | 存放位置 | 必填 | 默认值 | 说明 |
|---|---|---|---|---|
| `LLM_API_KEY` | Secret / `.env` | 推荐 | 空 | DeepSeek API Key，留空时仅触发 S 级规则兜底 |
| `FEISHU_WEBHOOK_URL` | Secret / `.env` | 上线必填 | 空 | 飞书自定义机器人 Webhook 地址 |
| `FEISHU_WEBHOOK_SECRET` | Secret / `.env` | 推荐 | 空 | 飞书安全设置「签名校验」密钥 |
| `LLM_BASE_URL` | Variable / `.env` | 否 | `https://api.deepseek.com` | OpenAI 兼容 API 基地址 |
| `LLM_MODEL` | Variable / `.env` | 否 | `deepseek-flash` | 研判与翻译模型名 |
| `MIN_PUSH_GRADE` | Variable / `.env` | 否 | `A` | 推送最低等级：`A`（推 S+A 级）或 `S`（仅推重磅 S 级，极低噪音） |
| `MAX_AGE_MINUTES` | Variable / `.env` | 否 | `90` | 最大新闻时效窗口（分钟），超过自动丢弃 |
| `FINNHUB_API_KEY` | Secret / `.env` | 否 | 空 | 可选 Finnhub 免费新闻源 Key |

- **只看最重磅 S 级突发**：在 `.env` 或 GitHub Repository Variables 中设置 `MIN_PUSH_GRADE=S`。
- **修改运行频率**：编辑 [`.github/workflows/news-radar.yml`](.github/workflows/news-radar.yml) 中的 `cron: "*/10 * * * *"`（例如改为 `"*/5 * * * *"`）。

### 2. 增删或开关信息源（`config/sources.yaml`）

打开 [`config/sources.yaml`](config/sources.yaml)，每个信源的配置结构如下：

```yaml
  - id: custom_rss_source        # 唯一英文标识
    name: 我的自定义一手源         # 飞书卡片上展示的来源名称
    adapter: rss                 # 支持 rss / binance_cms / finnhub
    url: https://example.com/rss # RSS 或接口地址
    category: crypto             # macro / us_stock / crypto
    language: zh                 # zh / en
    tier: 1                      # 1（核心优先）/ 2（补充源）
    is_flash: true               # true 表示快讯源（允许无发布时间时按当前时间处理）
    enabled: true                # 设为 false 即可临时停用，无需删除
```

修改完 `config/sources.yaml` 后，建议立即运行一次 `python -m market_news_radar check-sources` 验证新信源是否能正常解析，再推送到 GitHub。

---

## 状态持久化、45 天保活与告警机制说明

1. **单提交孤儿 `state` 分支**：
   - 云端每次运行前从 `state` 分支拉取 `radar_state.json`（保留最近 7 天、上限 5,000 条去重记录与健康计数，不含任何密钥）；仅在状态发生变化时，在临时目录创建单提交孤儿 `state` 分支并以 `git push --force origin state` 覆盖，防止每 10 分钟产生数万条无效历史提交导致仓库体积膨胀。
   - 状态保存步骤配置了 `if: always()`（且在 `dry_run` 时跳过），即使某轮出现系统级错误，已成功推送的新闻与健康计数也会先持久化，避免下轮重复推送。
2. **45 天 `main` 分支自动保活（防 60 天休眠）**：
   - GitHub 公开仓库若默认分支超过 **60 天** 无新提交，平台会自动停用定时工作流。工作流末尾内置检查：当 `main` 最新提交距今满 **45 天**（`3888000` 秒）时，自动向 `main` 推送 1 次带 `[skip ci]` 标记的 `.github/keepalive.txt` 更新（全年约 8 次极简提交）。
3. **运维告警与退出码分层**：
   - 单个 RSS 偶发超时或 LLM 瞬态异常时，程序自动隔离或降级并返回退出码 `0`（不轰炸 GitHub 失败邮件）；若遇到 DeepSeek 401/402 余额不足、连续异常或核心信源持续失联，会向飞书群发送 1 张灰色运维告警卡（24 小时内不重复刷屏）。
   - 仅当 **飞书 Webhook 投递失败**、**100% 启用信源全部失败** 或发生未捕获崩溃时，在状态持久化完成后返回退出码 `1`，触发 GitHub Actions 邮件告警提醒你及时介入。

---

## 常用 CLI 命令速查

```powershell
# 实时测试全部已启用信源
python -m market_news_radar check-sources

# 本地干跑预览（不发飞书、不改写状态）
python -m market_news_radar run --dry-run

# 仅初始化去重状态库，不发消息（避免首次上线推送历史条目）
python -m market_news_radar run --init-state

# 正常运行一轮并读写指定状态文件
python -m market_news_radar run --state-file data/radar_state.json

# 发送飞书测试卡片，验证 Webhook 与签名校验
python -m market_news_radar test-feishu
```
