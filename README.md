# Hanabi 🎆

<p align="center">
  <img src="docs/cover.png" alt="cover" width="400">
  <br>
  <sub>Illustration: <a href="https://www.pixiv.net/artworks/141191404">pixiv #141191404</a></sub>
</p>

带**人工审批**的二次元插画收集机器人。定时从 Pixiv（关注画师新作 / 排行榜）、X（List）和抖音作者主页抓取新作品，在 Telegram 私聊里逐条审批，通过的作品连同原图和标签写入自托管图库 [Vitrine](https://github.com/Furinelle/vitrine)。

当前版本 **v0.18.1**（[更新日志](CHANGELOG.md)）· Rust 单个二进制 + SQLite · Docker 部署，已在自己的服务器上长期运行。

## 概览

### 解决什么问题

关注的画师分散在 Pixiv、X、抖音三个平台，每天手动翻既费时间又容易漏；全自动收集又会混进不想要的内容，比如纯色空白图、被切成几段的长图、同一作品在不同平台的重复发布。Hanabi 把抓取、过滤和图片预处理自动化，只把“收不收”这一步留给人。

### 架构

```mermaid
flowchart LR
    P[Pixiv] -->|gallery-dl| F
    X[X List] -->|gallery-dl| F
    D[抖音作者主页] -->|douyin-downloader 桥接| F
    F["抓取循环<br/>过滤 · 下载 · 拼图 · 去重"] -->|审批卡片| R["审批循环<br/>Telegram 私聊"]
    R -->|批准入库| V[("Vitrine 图库<br/>Cloudflare R2 + D1")]
    F --- DB[("SQLite<br/>hanabi.db")]
    R --- DB
    O[图库补偿任务] -->|重试失败的入库| V
    O --- DB
```

一个 Rust 进程里用 tokio 跑三个并发任务：

- **抓取循环**：按时间槽从各来源拉元数据，过滤后只下载通过的作品，做完图片预处理再发审批卡片。
- **审批循环**：长轮询 Telegram 更新，处理审批按钮和 `/run`、`/approve`、`/undo` 等命令。
- **图库补偿任务**：只消费 SQLite 里的 `gallery_outbox`，按指数退避重试失败的入库，不调用 Telegram。

### 技术栈

| 方面 | 用到的 |
|---|---|
| 语言与运行时 | Rust、tokio |
| Telegram | teloxide |
| 存储 | SQLite（rusqlite） |
| 图片处理 | image、rayon（并行计算指纹）、jpegtran（JPEG 无损拼接） |
| 抓取 | gallery-dl（Pixiv、X）、douyin-downloader（抖音，Python 桥接） |
| 部署 | Docker Compose（只读根文件系统，在目标机原生构建镜像）、systemd、launchd |
| CI | GitHub Actions：rustfmt、clippy（警告即失败）、cargo test |

### 设计要点

- **审批幂等**：每条审批记录先用条件更新原子标记为“处理中”，连点按钮或重复回调时只会处理一次；处理失败自动恢复为待审，可以再点一次。
- **入库失败可重试**：审批已经处理、但图库入库失败时，作品信息和独立的图片副本写进 `gallery_outbox`，后台从 5 分钟起按指数退避重试（最长间隔 6 小时），已经完成的步骤不会重做。
- **可撤销**：`/undo` 撤回最近一次审批，调用 Vitrine 的 `retract` 接口下线刚写入的图库记录，再重新生成审批卡片。
- **图片预处理**：过滤纯色和近黑的空白图；把被切开的长图按边缘像素无损拼回整图；用 16×16 缩略图指纹（[`src/image_dedup.rs`](src/image_dedup.rs)）识别跨来源的重复作品，只保留画质更高的一份。
- **故障排查与修复**：一次 Telegram 接口故障恢复后，机器人对命令和按钮都没有反应。查明原因是 teloxide-core 0.10 没有把长轮询的超时用到 HTTP 请求上，请求挂在无响应的连接上时，审批循环要等 300 秒的客户端总超时才放弃。v0.16.3 起每次拉取都有 40 秒截止时间（[`src/sink/telegram.rs`](src/sink/telegram.rs) 的 `poll_updates`），并用一个只接受连接、从不回应的 TCP 服务写测试复现。
- **状态可迁移**：数据库、待审图片、补偿队列和配置放在同一个状态目录，挂到容器内固定路径 `/opt/hanabi`，SQLite 里存的绝对路径换机器后仍然有效；迁移前先做 WAL checkpoint，再整体复制。

### 测试

约 170 个 Rust 测试（`cargo test --all-targets`），另有抖音桥接的 Python 回归测试（只连回环地址，不需要真实 Cookie）。CI 在每次推送和打 tag 时运行。

## 文档目录

[特性](#特性) · [前置依赖](#前置依赖) · [认证](#认证gallery-dlconf) · [配置](#配置configtoml) · [运行](#运行) · [命令](#命令私聊-bot-发送) · [图库](#图库可选--vitrine) · [审批流程](#审批流程) · [部署](#部署) · [实现细节](#实现细节)

## 特性

- 🔍 **多源抓取**：Pixiv 关注画师新作 + Pixiv 周榜（按标签）+ X List + 抖音作者图文作品
- 🖼️ **人工审批**：作品先发审批私聊（单图直发 / 多图整组 + 控制消息），附 `✅ 发送到频道` / `📦 发送并入库`（配置 Vitrine 时）/ `❌ 丢弃` / `🚫 排除作者`；同一按钮连点只会执行一次，第二次会显示「已在发布中」；点击后整组消息自动删除
- 📦 **图库入库**：可选对接 Cloudflare 图库 [Vitrine](https://github.com/Furinelle/vitrine)：审批「发送并入库」或手动单图链接直发频道成功后，用帖子自带标签写入图库
- 🗑 **按编号删图**：多图作品的审批卡片有 `🗑 删除部分图片`，点开后按编号多选要删的图，删完回到审批按钮；发布、评论区原图和入库都只用剩下的图
- ✅ **一键批准剩余项**：先逐条点 `❌ 丢弃` 排除不想推送的作品，再点命令菜单中的 `/approve`（仅发布）或 `/approve_archive`（发布并入库），按审批顺序处理所有剩余待审项；重复执行不会重复发布
- 🪄 **原画质进评论区**：审批预览和频道帖复用 9.5 MB 内最高可上传质量的展示副本（透明 PNG 保留 alpha），**R2/本地原画质图不改写并作为文件自动投递到该帖评论区**（需频道绑定讨论组、bot 为管理员）；未绑定时自动降级，120s 兜底清理
- 🎨 **空白图片过滤**：送审、直发和图库入库前跳过纯黑、纯白及其他纯色图片（容忍 RGB 通道 5 级以内的压缩噪声），以及近乎不可见的近黑填充大图（至少 256×256、完全不透明、平均最大 RGB 通道值不超过 1，且至少 99.95% 像素的最大 RGB 通道值不超过 16）；保留同帖其余图片，小图、透明形状仍用原纯色规则；空白指纹不参与图库匹配。
- 🧩 **切片拼回整图**：送审前把切开的局部图按边缘像素无损拼回完整图，审批卡片、频道帖、评论区原图和图库都用整图（JPEG 用 `jpegtran`，否则送审用无损 PNG、图库入库时用无损 WebP）；切片边长差 1 像素（分别缩放的舍入误差）时裁齐再拼；同帖已有同一张完整图时保留画质更高的那张（先比像素数，再比切片原文件与完整图的大小），切口缺列、认不出接缝的切片只要都能在完整图里找到，也只留完整图；拼出来长宽比超过 20（Telegram 照片上限）时照旧发切片。非 Docker 部署需安装 `jpegtran`/`djpeg`（libjpeg-turbo），缺少时改输出无损 PNG/WebP
- 👯 **重复作品排除**：不论来源，除画质外完全相同的作品（页数相同、逐页同图）只保留画质较高的一份（像素数、文件大小依次比较，相同则保留先到的）。画质不更高的那份不再送审；更高画质的后到时，另一份还没审批就撤掉它的审批卡片，已经发布就直接发布高画质版，再删掉旧的频道帖（超过 48 小时删不掉的保留）并撤回它的图库记录，是否入库沿用原来的选择；旧帖的图比作品少（审批时删过图，或当时没发全）时不直接替换，改为送审。丢弃过的作品，之后抓到的重复也不再送审。只比对 30 天内的作品；`/undo` 恢复的卡片和手动发送的单作品链接不受影响
- ♻️ **图库自动去重**：Hanabi 只在送审前拦截上面这种整件重复的作品，其余重复图不拦截；入库时随原图上传图片指纹；Vitrine 发现跨作品的严格同图后只保留画质最高的一份（像素数、文件大小依次比较，相同则保留先入库的），并删除其余副本的频道消息。相似图在图库 admin 人工审批。
- 🔞 **R18 处理**：敏感内容（Pixiv `x_restrict` / X `sensitive`）进审批标 🔞 由你人工决定；发布到频道时图片加**剧透遮罩**（spoiler，点开才显示），审批私聊不打码便于审
- 🤖 **AI 生成标签**：Pixiv `illust_ai_type==2` 的作品 caption 标签首位自动加 `#AI生成`
- 🎯 **分源过滤**：R18 / 收藏数 / 点赞数 / 标签白名单 / 只插画 / 页数上限 / 排除 Pixiv AI 生成作品（`exclude_ai`）
- 🚦 **每轮送审配额**：`max_per_poll = N` 让该源每轮最多送审 N 条，超出部分按收藏/点赞数从低到高暂缓；下一轮刷新分数后仍落在配额外就彻底舍弃（不影响手动发链接）。无分数的抖音作品排在最后
- 🧯 **失败可见**：手动链接抓取/发布失败时，「抓取中」提示会改写成具体原因（解析为空、下载 0 张、部分批次失败、队列已满），不静默装成功；超 10 张的作品审批与发布自动按 10 分批
- 💾 **待审图片跨重启保留**：下载文件默认保存在工作目录的 `pending/`，不再依赖会被系统重启清空的 `/tmp`；可用 `HANABI_PENDING_ROOT` 指向单独的持久卷
- ↩️ **上一步可撤销**：`/undo` 撤回最近一次审批动作（发送到频道 / 发送并入库 / 丢弃），删掉刚发的频道帖和图库记录，并重新生成审批卡片；无本地文件的旧发布记录仍不可撤
- ⌨️ **命令控制**：`/run` 手动抓一轮、`/approve` 一键批准发布、`/approve_archive` 一键批准并入库（配置 Vitrine 时）、`/douyin` 管理抖音作者监控、`/blocked` 管理已排除作者、`/undo`、`/status`、`/ping`、`/help`
- ⏰ **定时轮询**：`poll_interval_secs` 可配（如一天三次 = 28800），`tz_offset_hours` 可配时区（默认 +8）
- 🐳 **多种部署**：systemd / launchd / Docker（含 gallery-dl）；Docker 镜像在实际部署主机上原生构建，只生成该主机对应的平台

## 前置依赖

- Rust（`cargo build --release`）
- gallery-dl：`pipx install gallery-dl`
- `douyin_user` 来源：Python 3.9+ 与固定版本的 [`jiji262/douyin-downloader`](https://github.com/jiji262/douyin-downloader)（Docker 镜像已内置）
- 一个 Telegram bot（@BotFather 创建，拿 token）

## 认证（`gallery-dl.conf`）

复制 `gallery-dl.conf.example` 为 `gallery-dl.conf`（`chmod 600`，已 gitignore），填入：

- **Pixiv** `extractor.pixiv.refresh-token`：OAuth PKCE 流程获取（浏览器登录授权 → 从回调 URL 的 `code=` 换取 refresh_token）
- **X** `extractor.twitter.cookies`：浏览器（建议小号）登录后从 DevTools → Cookies 复制 `auth_token` 和 `ct0`

> X 还设了 `"videos": false`、`"retweets": false`（只要图片原作）和 `"size": "orig"`（4K 原画质）。

抖音作者源的登录态不进 TOML。支持通过扫码登录或手动导入获取完整 Cookie（必须包含 `sessionid` 才能拉取受限作者/小号主页）：

```bash
# 1. 交互式扫码登录（类似 MediaCrawler 模式，自动打开浏览器弹窗扫码并保存）
.venv/bin/python tools/douyin_login.py

# 2. 手动导入（粘贴浏览器 F12 Network 复制的 Cookie 字符串或 Cookie-Editor 导出的 JSON）
.venv/bin/python tools/douyin_login.py --manual

# 3. 检查当前 Cookie 登录态与有效性
.venv/bin/python tools/douyin_login.py --check

# 也支持直接通过环境变量注入：
export HANABI_DOUYIN_COOKIE='sessionid=...; ttwid=...; msToken=...'
# 或指定 Cookie 文件路径（默认 .douyin-cookies.json，权限自动设为 600）：
export HANABI_DOUYIN_COOKIE_FILE=/root/hanabi/.douyin-cookies.json
# 可选：复用内网 CDP 浏览器；作者主页优先走网页 SDK，详情解析失败时兜底（禁止暴露到公网）
export HANABI_DOUYIN_CDP_URL='ws://browser:3000'   # Docker Compose 部署时为 deploy/compose.yaml 里的 browser 服务
```

非 Docker 安装桥接依赖：

```bash
python3 -m venv .venv
.venv/bin/pip install aiohttp pyyaml gmssl==3.2.2
.venv/bin/pip install --no-deps \
  'git+https://github.com/jiji262/douyin-downloader.git@ad7338fdc474c14e2063370540a362cd8a953b43'
```

抖音详情的 HTML fast-path 只携带会话 Cookie 请求受信 `douyin.com` / `iesdouyin.com` 域及其子域的 HTTPS 默认端口（443），拒绝 userinfo 与其他端口。该路径不自动跟随重定向；30x 或不可信目标交回现有签名详情 API / 浏览器兜底，不修改 Cookie 文件或共享 session。短链展开仍使用独立匿名客户端。HTML 请求错误仅记录异常类型，避免凭据进入诊断。

本地边界回归使用已安装的 `aiohttp`、`openssl` 和临时 TLS 证书，所有连接均限制在回环地址，不需要真实 Cookie：

```bash
.venv/bin/python -m unittest discover -s tests -p 'test_*.py'
```

## 配置（`config.toml`）

复制 `config.example.toml` 为 `config.toml`（已 gitignore），关键字段：

```toml
poll_interval_secs = 28800   # 一天三次
tz_offset_hours = 8          # 整点时间槽所用时区（默认 +8，可选）

[telegram]
channel_id = "<你的私聊 chat_id>"     # 审批私聊（作品先发这里）
publish_channel = "@your_channel"   # 批准后发布的频道（绑定讨论组后，原图自动进帖子评论区）

[gallery_dl]
config_path = "gallery-dl.conf"  # 必填：gallery-dl 认证配置路径
probe_range = "1-50"

[douyin]
python_command = ".venv/bin/python"
helper_path = "tools/douyin_user_feed.py"
max_pages = 3                 # 每页 20 条
cookie_file = ".douyin-cookies.json" # 仅路径；Cookie 文件 chmod 600 且不提交
browser_fallback = false      # 作者 feed 翻页受限时可启用本机 Playwright 兜底
browser_headless = false
author_interval_secs = 180     # 定时抓取时每抓完一个作者等这么久再抓下一个

# 可选：X 图片下载画质。download 阶段以 -o extractor.twitter.size=orig 追加；
# 与 gallery-dl.conf 里的 "size" 各管一段（probe 用 conf、download 用这里），两处都设才稳。
[x_image]
size = "orig"

# 关注画师新作（不筛标签，全进审批）
[[source]]
name = "following_new"
kind = "pixiv_user"
targets = ["https://www.pixiv.net/bookmark_new_illust.php"]
filters = { r18 = true, illust_only = true, max_pages = 5 }

# 周榜（按标签白名单筛选）
[[source]]
name = "pixiv_ranking_tagged"
kind = "pixiv_ranking"
targets = ["https://www.pixiv.net/ranking.php?mode=weekly&content=illust"]
filters = { r18 = true, illust_only = true, max_pages = 5, min_bookmarks = 2000, exclude_ai = true, tags = ["フリーナ", "原神", "..."] }

# X List
[[source]]
name = "x_artists_list"
kind = "x_list"
targets = ["https://x.com/i/lists/<id>"]
probe_range = "1-400"           # 可选：覆盖全局窗口，需覆盖两轮间全部更新（按文件计数）
filters = { r18 = true, max_per_poll = 30 }   # 每轮按点赞取前 30 条，不设固定门槛

# 抖音作者主页/作者短链；纯视频跳过，图集和 Live Photo 的静态图片进入审批。
[[source]]
name = "douyin_artist"
kind = "douyin_user"
targets = ["https://www.douyin.com/user/<sec_user_id>"]
filters = { r18 = false, require_media = true }
```

手动把抖音作者主页或作者名片短链发给 bot 时，会自动加入持久订阅，先让你选抓取最新 20 个还是全部（最多 100 个）图文作品，再按发布时间从新到旧送审（置顶作品不插队）；之后跟随 Pixiv/X 在同一时间槽定时抓取。选了最新 20 个时，定时抓取窗口里更早的作品不会再送审，要发布它们可单独发作品链接。已在订阅中的作者不再手动抓取，新作品等定时抓取。订阅保存在 `hanabi.db`，每轮重读，无需重启；同一作者的网页主页、移动端名片和不同短链按作者 ID 去重。即使本次没有图文作品或抓取暂时失败，已识别的作者仍保留订阅供下轮重试。

主动发送同一抖音作者的 **10 个及以上不同作品链接**也会自动订阅作者，第 10 个链接处理后显示加入监控的提示。计数按作品 ID 去重，短链、长链和重复发送只计一次；同一消息中的多个链接也会分别处理。计数跨重启保存，只累计主动发送且成功确认作者身份的作品，定时抓取、名片批量抓取和历史图库作品不计入。已经发布过的作品仍能累计一次，可按作品 ID 从图库读取其作者身份，不重复发布；视频有作者身份时也计数，但只发布图文图片。单个抖音图文链接仍按单作品链接处理：单图直发频道，多图进审批。

> `bot_token` **不进**配置文件，走环境变量 `HANABI_BOT_TOKEN`。

## 运行

```bash
export HANABI_BOT_TOKEN="<bot token>"
cargo run --release
```

bot 启动后：抓取循环按 `poll_interval_secs` 定时跑，审批回调任务并发监听按钮/命令。

CPU 密集的图片指纹计算（含区域内指纹）和 Telegram 展示副本准备会自动使用容器/进程可见的 CPU 核数；可选环境变量 `RAYON_NUM_THREADS` 可覆盖该线程数。Telegram 发布顺序与数据库状态转换仍按原有顺序串行执行，不会随 CPU 并行而重排。

上传给图库的图片指纹只在入库时计算并随清单上传，Hanabi 不保存也不同步这份指纹。送审、直发时另算一份 16×16 缩略图指纹存进 `hanabi.db` 的 `work_prints`，只用于送审前的重复作品排除，保留 30 天；除此之外不在送审、直发前过滤重复图。

历史频道帖的 Telegram mapping 只能按精确来源链接回填。先用已登录的 Telegram 客户端导出发布频道（`tdl chat export --all --with-content --raw`）；必须包含 raw 字段，默认最小导出缺少媒体组和 chat ID，会被工具拒绝。再对照 Vitrine catalog JSON：

```bash
python3 tools/backfill_telegram_publications.py \
  --export channel-export.json \
  --catalog catalog.json
```

默认 dry-run，只输出 matched / ambiguous / missing 的数量和 work ID，不写 D1。`--apply` 只提交唯一精确匹配，且要求 `HANABI_GALLERY_TOKEN`；任一当前作品 ambiguous 时拒绝 apply。不要用标题、作者或时间做模糊删除。

待审原图和 Telegram 发送文件默认保存在当前工作目录的 `pending/`。生产环境必须让该目录与 `hanabi.db` 一样落在持久磁盘；也可以显式指定绝对路径：

```bash
export HANABI_PENDING_ROOT=/var/lib/hanabi/pending
```

如果旧版本因重启清空 `/tmp/hanabi_*`，先停止 Hanabi，再用数据库内保存的作品元数据重新下载 Pixiv/X 待审图片：

```bash
cargo run --release --bin restore_pending --            # 恢复全部待审项
cargo run --release --bin restore_pending -- 306 310    # 只恢复指定 token
```

恢复工具复用 `config.toml` 与 gallery-dl 登录态，并原子更新 pending 文件路径；当前不支持恢复抖音待审项。需要按已确认的审批记录定向发布并入库时，可在单次启动前设置 `HANABI_PUBLISH_PENDING_TOKENS=306,310`，处理完成后必须立即移除该环境变量，避免后续重启重复触发。

频道已经发布、但 Vitrine 入库失败时，Hanabi 会把 `item_meta` 与独立图片副本登记到同一个 `hanabi.db` 的 `gallery_outbox`，默认副本目录为数据库旁的 `gallery-outbox/`（可用 `HANABI_GALLERY_OUTBOX_ROOT` 覆盖）。后台每分钟检查，首次等待 5 分钟后按指数退避重试（最长 6 小时）；成功前不会删除队列和副本，也不会重发 Telegram 或改写 `pushed`。

`staging` 表示尚未确认 Telegram 发布，重启后保留供人工核对，不会自动入库；不能只凭 `pushed` 或图片指纹将其改成可重试状态。

单独修复一条抖音作品时，先 dry-run，再执行补图库；此工具同样不会发布 Telegram 或修改 `pushed`。可重试的上传失败会由后台继续，永久错误转入 dead-letter；两者都保留 outbox 副本：

```bash
cargo run --release --bin gallery_repair -- --dry-run douyin 7671195794388553011
cargo run --release --bin gallery_repair -- douyin 7671195794388553011
```

## 命令（私聊 bot 发送）

| 命令 | 作用 |
|------|------|
| `/run` | 立即手动抓取一轮 |
| `/approve` | 批准并发布全部剩余待审项 |
| `/approve_archive` | 批准、发布并入库全部剩余待审项（需配置 Vitrine） |
| `/undo` | 撤销最近一次审批动作，重新生成该作品的审批卡片（保留 7 天） |
| `/douyin` | 分页查看、删除抖音作者监控；仅审批人的私聊可操作 |
| `/blocked` | 分页查看、解除已排除的作者；仅审批人的私聊可操作 |
| `/status` | 待审数 + 运行状态 |
| `/ping` | 存活测试 |
| `/help` | 命令列表 |

> 💡 **直接发链接**给 bot（host 精确识别 Pixiv/X/抖音，防伪装域名）：
> - **单作品链接**（`artworks/<id>`、`status/<id>`）→ 单图跳过审批**直发频道**（手动=已选定）；多图**进审批私聊**，可先用 `🗑 删除部分图片` 挑图，再选发送到频道或发送并入库。张数按拼图、滤掉空白图之后算；与已有作品重复时也照常出卡片。
> - **多作品链接**（画师主页 / 榜单 / list）→ 逐个**进审批私聊**过按钮，不直发。
> - **画师主页**（Pixiv `users/<id>`、X `x.com/<user>`，可带 `/artworks`、`/media` 等作品子页）→ 先弹出选项：抓取最新 20 个，或全部（最多 100 个）；按作品计数，多图作品只算一个。10 分钟没选按最新 20 个。榜单和 list 仍按 `probe_range` 抓取。
> - **抖音图文**（短链 `v.douyin.com`，或「复制打开抖音…」整段分享文本）→ 解析下载**无水印原图**，单图直发频道、多图进审批私聊，`From 抖音 By 作者`；单张失败会轮换备用 CDN 并重试，仍不完整则整条不处理、可重新发送链接重试。

在机器人私聊发送 `/douyin`（也可从命令菜单选择），分页查看抖音作者监控清单。点昵称打开主页，点旁边的 `❌ 删除` 停止监控，配置中的作者也可删除。删除跨重启保留，累计作品链接不会自动恢复；重新发送作者名片可恢复。已有待审和已发布作品保留，已开始抓取的作者本轮可能继续，下轮停止。昵称来自已抓取作品，尚无记录时显示作者 ID 尾部。

审批卡片上点 `🚫 排除作者`，该作者（按来源和作者主页区分，Pixiv 按用户 ID，X 按 @handle，抖音按 sec_uid）会记入 `hanabi.db`，之后定时抓取不再送审他的作品；当前所有该作者的待审卡片会一并丢弃。点中的那条最后丢弃，误点可用 `/undo` 恢复这张卡片，但作者仍在排除列表，需要到 `/blocked` 点 `✅ 解除`。解除后，排除期间被跳过、仍在抓取窗口内的作品会在下一轮重新送审；排除时已丢弃的不会回来。手动发送的作品链接、作者主页和抖音名片不受排除影响。

排除后 Hanabi 还会在后台到来源处移除该作者，结果发到审批私聊（作者本来就不在关注或 List 里时不提示）：

- **Pixiv**：用 `gallery-dl.conf` 的 refresh-token 取消关注。
- **X**：把作者移出所有 `x_list` 源的 List，避免他继续占用 `probe_range` 的抓取窗口。X 只允许 List 所有者修改 List，抓取用的小号通常不是所有者，所以要单独给一份所有者账号的 gallery-dl 配置（只填 `extractor.twitter.cookies` 的 `auth_token` 和 `ct0`，`chmod 600`，已 gitignore），并在 `[gallery_dl]` 设置 `x_list_owner_config`。这份 cookie 只在排除作者时使用，抓取仍用原来的账号。未设置时不动 X List。
- **抖音**：停止该作者的监控，与在 `/douyin` 删除相同。

移除通过 `tools/remove_author.py` 调用 gallery-dl 的 API 客户端完成，`[gallery_dl] python_command`（默认 `python3`，Docker 镜像可直接用）必须能 `import gallery_dl`。移除失败时作者仍在排除列表里，私聊会给出原因，需要手动处理。在 `/blocked` 解除排除或用 `/undo` 恢复卡片，都不会重新关注、加回 List 或恢复抖音监控，需要时手动操作（抖音重新发送作者名片即可）。

```toml
[gallery_dl]
config_path = "gallery-dl.conf"
python_command = "python3"
x_list_owner_config = "gallery-dl-x-owner.conf"   # List 所有者的 cookie，可选
```

## 图库（可选 · Vitrine）

```toml
[gallery]
endpoint = "https://vitrine.<subdomain>.workers.dev"
# token 推荐环境变量 HANABI_GALLERY_TOKEN，与 Worker secret INGEST_TOKEN 一致
token = ""
```

| 操作 | 频道 | 图库 |
|---|---|---|
| ✅ 发送到频道 | ✓ | |
| 📦 发送并入库 | ✓ | ✓（帖子自带 tags） |
| `/approve` 一键批准 | ✓ | |
| `/approve_archive` 一键批准并入库 | ✓ | ✓（帖子自带 tags） |
| `/undo` 撤销上一步 | 撤回频道帖并恢复审批卡片 | 若刚入库则同时下线图库，恢复后由新选择决定 |
| 手动单图作品链接直发 | ✓ | ✓（已配置 gallery） |
| 手动多图作品链接 | 进审批，由按钮决定 | 进审批，由按钮决定 |

## 审批流程

```
抓取 → 过滤 → 下载 → 发审批私聊（图 + caption + 按钮）
                                    │
              ┌─────────────────────┼─────────────────────┐
         ✅ 发送到频道         📦 发送并入库           ❌ 丢弃
              │                     │                     │
        发布到频道            发布到频道+图库          （不发布）
              └─────────────────────┬─────────────────────┘
                                    │
                           删除私聊审批消息
                                    │
                         发送/入库/丢弃后 7 天内可用 /undo
```

Hanabi 只按来源作品 ID 去重，同一张图出现在不同作品里时照常送审和发布；跨作品的严格同图由 Vitrine 在入库时处理，保留画质最高的一份并删除其余副本的频道消息。相似图和局部图在图库 admin 人工审批。

历史相似图候选转回普通内容审批，已丢弃的候选不再发送；旧图片按钮失效，历史撤销记录仍用于恢复。图库管理页的去重不会触发 Hanabi 频道清理。

> 误点发送、入库或丢弃后发送 `/undo`，bot 会撤回刚产生的频道帖（入库的还会从 Vitrine 下线），保留原文件并重新生成一张可审批卡片。只撤销最近一步；更早的动作不会被误恢复。新的审批动作会替换旧的撤销记录并清理旧文件，最多保留 7 天。无本地文件的旧发布记录无法撤回。

> 同一帖子只想要其中几张时，点 `🗑 删除部分图片`（单图作品没有这个按钮），按编号点选不要的图，选中的编号前显示 ❌，再点一次取消；`🗑 删除所选` 立即删除并回到审批按钮，`↩️ 返回` 放弃选择。编号按审批消息里图片的顺序，删除后重新从 1 编号。删掉的图不能用 `/undo` 找回；只选中、没点 `🗑 删除所选` 的图仍会随 `/approve` 发布。

> 推荐批量审批流程：先给不想推送的作品逐条点 `❌ 丢弃`，再从 Telegram 命令菜单点 `/approve`（仅发布）或 `/approve_archive`（发布并入库，仅在配置 Vitrine 时显示）。命令会一次性原子抢占当时所有剩余待审项并按顺序处理；正在丢弃、单独批准或已被另一条批量命令抢占的记录不会重复发布。单条发送失败会自动恢复为待审，可再次执行对应命令重试。

> 同一审批记录会先被原子标记为「发布中」：手滑连点或连续收到同一 callback 时，只有第一次会上传到频道；若发送失败，记录自动恢复为待审，可直接再点一次。

caption 格式：
```
🔞 R18                       （仅敏感内容，发频道时图片打剧透遮罩）
Title: 标题
Tag: #AI生成 #标签 #标签       （#AI生成 仅 Pixiv illust_ai_type==2 时首位添加）
From <Pixiv|X|抖音>(作品链接) By 作者名(作者链接)
```

## 部署

### Linux（systemd，VPS）

见 `deploy/hanabi.service`。将仓库 clone 到 VPS，装 rust + gallery-dl，传入 `gallery-dl.conf` / `config.toml`，配置 systemd service（`HANABI_BOT_TOKEN` 经 service 环境变量注入），`systemctl enable --now hanabi`。`WorkingDirectory` 必须位于持久磁盘；默认会在其下创建 `pending/`。

### macOS（launchd）

`deploy/ai.hanabi.plist` → `~/Library/LaunchAgents/`，改占位后 `launchctl load`。

### Docker Compose（推荐用于 VPS）

镜像内含固定版本的 gallery-dl、`gallery_repair` 与 `restore_pending`。发布时用已创建 tag 的干净源码在实际部署主机原生构建，不经 QEMU 构建其他平台：

```bash
./tools/build_on_target.sh <SSH 主机> vX.Y.Z
```

脚本会将该 tag 归档传到目标机的临时目录，用目标 Docker daemon 的原生架构构建 `ghcr.io/furinelle/hanabi:vX.Y.Z`，核对镜像架构与源码 revision，然后清理临时源码。GitHub Actions 只运行格式、测试和 Clippy，不再构建或发布容器。

生产必须固定不可变版本，不能使用 `latest`。把 DB、pending、outbox 和配置作为一个状态目录挂到容器内固定的 `/opt/hanabi`，这样 SQLite 中已有的绝对图片路径在换 VPS 或重建容器后仍然有效：

```bash
install -d -m 0700 /var/lib/hanabi /opt/hanabi-container
cp deploy/compose.yaml /opt/hanabi-container/compose.yaml

# /opt/hanabi-container/.env（不入库）
HANABI_IMAGE=ghcr.io/furinelle/hanabi:<固定版本>
HANABI_UID=<宿主机状态目录属主 UID>
HANABI_GID=<宿主机状态目录属组 GID>
HANABI_STATE_DIR=/var/lib/hanabi

# /opt/hanabi-container/hanabi.env（chmod 600，不入库）
HANABI_BOT_TOKEN=<bot token>
HANABI_GALLERY_TOKEN=<gallery token>
# 可选：覆盖图片 CPU 并行线程数；默认使用容器可见核数
# RAYON_NUM_THREADS=4

cd /opt/hanabi-container
docker compose config --quiet
docker compose up -d --pull never
```

`/var/lib/hanabi` 内至少包含 `config.toml`、`gallery-dl.conf`、`hanabi.db`、`pending/` 与 `gallery-outbox/`，目录及文件应只允许运行 UID 读取。迁移时先停旧实例并执行 SQLite WAL checkpoint，再整体复制该目录；目标验证完成前不能启动第二个 Telegram polling 实例。Compose 使用只读根文件系统、空 capabilities、`no-new-privileges` 和有界日志轮转。

## 实现细节

单 Rust 二进制 + 三个并发任务：

- **抓取循环**（`main` loop）：`Source`（Pixiv/X 使用 gallery-dl；抖音作者使用 douyin-downloader JSON 桥）→ `FilterChain` → `TelegramSink`（发审批消息），sqlite 去重（`mark_pushed` 在发审批后执行 = 审过即去重）
- **审批回调任务**（`run_review_loop`）：长轮询 `get_updates`（Telegram 端最多挂起 25 秒，本地每次请求 40 秒截止，超时丢弃连接重拉），处理按钮回调（批准→发频道+删私聊）和 `/` 命令；`pending.state` 通过条件更新原子抢占，保证同一审批只会启动一次上传；`/run` 经 mpsc 通道触发抓取循环立即跑一轮
- **图库补偿任务**：只消费持久 `gallery_outbox` 并重试 Vitrine；不调用 Telegram，也不读写 `pushed`

两阶段抓取：`probe`（`gallery-dl -j` 拉元数据过滤）→ `download`（只下通过的作品）。设计/计划见 `docs/superpowers/`。
