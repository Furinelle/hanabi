use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use rayon::prelude::*;
use rusqlite::OptionalExtension;
use teloxide::prelude::*;
use teloxide::types::{
    AllowedUpdate, BotCommand, CallbackQuery, ChatId, InlineKeyboardButton, InlineKeyboardMarkup,
    InputFile, InputMedia, InputMediaDocument, InputMediaPhoto, MessageId, MessageOrigin,
    ParseMode, Recipient, ReplyParameters, UpdateKind,
};
use tokio::sync::Mutex;

mod blocked_authors;
mod douyin_monitor;

pub use blocked_authors::AuthorRemoval;
mod image_review;
mod page_picker;
mod same_work;

use crate::gallery::{GalleryClient, GalleryIngestError, GalleryPublication, GalleryPublishState};
use crate::gallery_outbox::{GalleryOutbox, QueuedGalleryWork};
use crate::image_dedup::inspect_image;
use crate::model::MediaItem;
use crate::similar_review::{
    init_schema as init_similar_review_schema, remove_pending_candidate_reviews,
};
use crate::sink::{
    needs_downscale, render_caption, Sink, PHOTO_TARGET_BYTES, PHOTO_TARGET_DIMENSION_SUM,
};

/// pending 保留时长上限(秒);超期未审批自动清理(删消息+文件+记录)。
const PENDING_TTL_SECS: i64 = 7 * 24 * 3600;
/// 最近一次审批动作可撤销的保留时间。与 pending 一致，避免撤回文件永久占盘。
const UNDO_TTL_SECS: i64 = PENDING_TTL_SECS;

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// 作者主页链接的两档作品数:最新 20 个 / 全部(最多 100 个)。
pub const PROFILE_FEW: usize = 20;
pub const PROFILE_ALL: usize = 100;
/// 等待选择的时长;超时按 PROFILE_FEW 抓取。
const PROFILE_CHOICE_WAIT: std::time::Duration = std::time::Duration::from_secs(600);

/// 手动链接任务:URL + 用户链接消息 id + "抓取中"提示消息 id。
/// 发布成功后删这两条,保持审批私聊干净。
pub struct LinkJob {
    pub url: String,
    pub user_msg_id: i32,
    pub notice_msg_id: i32,
}

/// 直发结果:Full=全部批次发出;Partial=部分批次发出后失败(频道帖已存在但缺图,
/// 重发会重复,调用方须 mark_pushed 并提示人工补图);Review=多图,已改发审批卡片。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublishOutcome {
    Full,
    Partial,
    Skipped,
    Review,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PublicationState {
    Full,
    Partial,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TelegramPublication {
    pub chat_id: i64,
    pub message_ids: Vec<i32>,
    pub publish_state: PublicationState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishResult {
    pub outcome: PublishOutcome,
    pub publication: TelegramPublication,
}

impl PartialEq<PublishOutcome> for PublishResult {
    fn eq(&self, other: &PublishOutcome) -> bool {
        self.outcome == *other
    }
}

fn empty_publication() -> TelegramPublication {
    TelegramPublication {
        chat_id: 0,
        message_ids: Vec::new(),
        publish_state: PublicationState::Full,
    }
}

#[derive(Debug, Clone, Default)]
pub struct TelegramPublicationBuilder {
    chat_id: Option<i64>,
    message_ids: Vec<i32>,
}

impl TelegramPublicationBuilder {
    pub fn record(&mut self, chat_id: i64, ids: impl IntoIterator<Item = i32>) -> Result<()> {
        if chat_id == 0 {
            anyhow::bail!("invalid telegram chat id");
        }
        if let Some(existing) = self.chat_id {
            if existing != chat_id {
                anyhow::bail!("mixed telegram chats");
            }
        }
        let mut incoming = Vec::new();
        for id in ids {
            if id <= 0 {
                anyhow::bail!("invalid telegram message id");
            }
            if self.message_ids.contains(&id) || incoming.contains(&id) {
                anyhow::bail!("duplicate telegram message id");
            }
            incoming.push(id);
        }
        if incoming.is_empty() {
            anyhow::bail!("empty telegram message ids");
        }
        self.chat_id = Some(chat_id);
        self.message_ids.extend(incoming);
        Ok(())
    }

    pub fn finish(self, full: bool) -> Result<TelegramPublication> {
        let chat_id = self.chat_id.context("no telegram chat captured")?;
        if self.message_ids.is_empty() {
            anyhow::bail!("no telegram messages captured");
        }
        Ok(TelegramPublication {
            chat_id,
            message_ids: self.message_ids,
            publish_state: if full {
                PublicationState::Full
            } else {
                PublicationState::Partial
            },
        })
    }
}

/// 待投递评论区的原图任务:发布到频道后登记,等讨论组 auto-forward 到来时
/// 把原画质 document reply 进该帖评论区。temp_dir 在投递完成或超时后清理。
struct CommentJob {
    originals: Vec<PathBuf>,
    temp_dir: PathBuf,
    created_at: i64,
    retain_dir: bool,
    /// 正在上传：任务留在 map 里，被替换的审批动作会把目录清理权移交给它。
    delivering: bool,
}

/// 评论区原图任务的兜底保留时长:超时仍未等到 auto-forward 则清临时目录,避免泄漏。
const COMMENT_TTL_SECS: i64 = 120;
/// 孤儿目录最小年龄:比它新的 hanabi_* 目录可能是在途下载/发送(pending 行要等
/// 审批消息全部发出后才写入,窗口可达数分钟),清理时按修改时间避让。
const ORPHAN_MIN_AGE_SECS: u64 = 3600;

/// 审批状态:由 `TelegramSink`(发审批消息)与 callback 轮询任务共享。
/// pending 持久化到 sqlite,bot 重启后旧审批消息的按钮仍有效。
pub struct ReviewState {
    bot: Bot,
    review_chat: Recipient,     // 审批私聊
    owner: i64,                 // 审批私聊数字 id;仅响应本人的命令/链接
    publish_channel: Recipient, // 批准后发布频道
    db: Mutex<rusqlite::Connection>,
    store: Mutex<crate::store::Store>,
    // ponytail: serialize review mutations; use per-session locks if review throughput matters.
    review_gate: Arc<Mutex<()>>,
    counter: AtomicU64,
    // 频道帖首条 msg_id → 待投递评论区的原图任务。
    pending_comments: Mutex<std::collections::HashMap<i32, CommentJob>>,
    // "抓取中"提示 msg_id → 等待作者主页作品数选择的链接任务。
    profile_limits:
        std::sync::Mutex<std::collections::HashMap<i32, tokio::sync::oneshot::Sender<usize>>>,
    // 审批 token → 「删除部分图片」菜单里已选中的图片消息 id。重启后清空,重选即可。
    picked_pages: std::sync::Mutex<std::collections::HashMap<i64, HashSet<i32>>>,
    /// 可选图库入库客户端(Vitrine)。None 时不显示「发送并入库」。
    gallery: Option<GalleryClient>,
    /// 图库失败补偿队列。与 gallery 同时启用，副本独立于 pending/评论目录。
    gallery_outbox: Option<GalleryOutbox>,
    /// 排除作者时在 Pixiv/X 账号侧移除。None 时只在 Hanabi 内排除（抖音监控仍会停掉）。
    author_removal: Option<AuthorRemoval>,
}

impl ReviewState {
    fn next_token(&self) -> u64 {
        self.counter.fetch_add(1, Ordering::Relaxed)
    }
}

pub struct TelegramSink {
    state: Arc<ReviewState>,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct PublishPendingSummary {
    pub requested: usize,
    pub succeeded: usize,
    pub failed: usize,
    pub missing: usize,
    pub busy: usize,
    pub archive_failed: usize,
}

impl TelegramSink {
    pub fn new(
        token: String,
        review_chat_id: String,
        publish_channel_id: String,
        db_path: &str,
        gallery: Option<GalleryClient>,
    ) -> Result<Self> {
        let owner: i64 = match parse_owner(&review_chat_id) {
            Some(n) => n,
            None => {
                tracing::error!(
                    channel_id = %review_chat_id,
                    "channel_id 非数字 id, 命令/链接功能将无法响应(owner 校验恒不匹配); 请改用数字私聊 id"
                );
                0
            }
        };
        if publish_channel_id.is_empty() {
            tracing::error!(
                "telegram.publish_channel 未配置,批准/直发将无法发布到频道;请在 config.toml 填写"
            );
        }
        let conn = rusqlite::Connection::open(db_path).context("打开 pending 数据库失败")?;
        // busy_timeout 与 store.rs 对齐:抓取循环 Store 连接、handle_link 自开连接与
        // 本连接并发写同一 hanabi.db,SQLite 默认无 busy handler,写-写竞争会立即
        // 报 SQLITE_BUSY(WAL 只解决读写并发,解决不了写写)。
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA busy_timeout=5000;
             CREATE TABLE IF NOT EXISTS pending(
                token      INTEGER PRIMARY KEY,
                files      TEXT NOT NULL,
                caption    TEXT NOT NULL,
                msg_ids    TEXT NOT NULL,
                originals  TEXT NOT NULL DEFAULT '[]',
                created_at INTEGER NOT NULL DEFAULT 0,
                state      TEXT NOT NULL DEFAULT 'pending',
                is_r18     INTEGER NOT NULL DEFAULT 0,
                item_meta  TEXT NOT NULL DEFAULT '{}'
             );
             CREATE TABLE IF NOT EXISTS review_actions(
                id           INTEGER PRIMARY KEY AUTOINCREMENT,
                action       TEXT NOT NULL,
                token        INTEGER NOT NULL,
                files        TEXT NOT NULL DEFAULT '[]',
                caption      TEXT NOT NULL DEFAULT '',
                originals    TEXT NOT NULL DEFAULT '[]',
                is_r18       INTEGER NOT NULL DEFAULT 0,
                item_meta    TEXT NOT NULL DEFAULT '{}',
                acted_at     INTEGER NOT NULL,
                state        TEXT NOT NULL DEFAULT 'available',
                publication  TEXT NOT NULL DEFAULT ''
             );",
        )
        .context("初始化 pending 表失败")?;
        init_similar_review_schema(&conn).context("初始化相似图审批表失败")?;
        image_review::init_schema(&conn)?;
        same_work::init_schema(&conn).context("初始化同作品指纹表失败")?;
        // 兼容旧库:补列,已存在则忽略报错。
        let _ = conn.execute(
            "ALTER TABLE pending ADD COLUMN created_at INTEGER NOT NULL DEFAULT 0",
            [],
        );
        // originals: 原始(缩放前)文件路径, 审批通过后把原图发进频道帖评论区。
        let _ = conn.execute(
            "ALTER TABLE pending ADD COLUMN originals TEXT NOT NULL DEFAULT '[]'",
            [],
        );
        // state: pending → publishing。用条件 UPDATE 原子抢占,防止同一审批按钮被连点后
        // 并发发送多次。旧库新增列后默认都是 pending。
        let _ = conn.execute(
            "ALTER TABLE pending ADD COLUMN state TEXT NOT NULL DEFAULT 'pending'",
            [],
        );
        // is_r18: 结构化存 R18 标记,发布时据此打剧透遮罩。此前从 caption 文本
        // contains("🔞 R18") 反推,与渲染格式隐式耦合且标题含该字样会误判。
        // 回填仅在列刚补建时执行一次(ALTER 成功=旧库):新写入的行自带准确值,
        // 每次启动都回填会把"标题恰含该字样"的非 R18 行重新误标。
        if conn
            .execute(
                "ALTER TABLE pending ADD COLUMN is_r18 INTEGER NOT NULL DEFAULT 0",
                [],
            )
            .is_ok()
        {
            let _ = conn.execute(
                "UPDATE pending SET is_r18=1 WHERE caption LIKE '%🔞 R18%'",
                [],
            );
        }
        // item_meta: MediaItem JSON,审批「发送并入库」时带标签/来源入库。
        let _ = conn.execute(
            "ALTER TABLE pending ADD COLUMN item_meta TEXT NOT NULL DEFAULT '{}'",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE review_actions ADD COLUMN publication TEXT NOT NULL DEFAULT ''",
            [],
        );
        // 进程崩溃时未完成的发布没有活着的发送任务,启动后恢复为原审批状态。
        conn.execute(
            "UPDATE pending SET state='pending' WHERE state='publishing'",
            [],
        )
        .context("恢复中断的审批发布失败")?;
        conn.execute(
            "UPDATE pending SET state='similar' WHERE state='similar_publishing'",
            [],
        )
        .context("恢复中断的相似图审批发布失败")?;
        conn.execute(
            "UPDATE review_actions SET state='available' WHERE state='restoring'",
            [],
        )
        .context("恢复中断的撤销操作失败")?;
        // counter 从已有最大 token 续上,避免重启后 token 与旧记录冲突。
        let max_token: i64 = conn
            .query_row("SELECT COALESCE(MAX(token), 0) FROM (SELECT token FROM pending UNION ALL SELECT token FROM image_review_sessions UNION ALL SELECT token FROM review_actions UNION ALL SELECT token FROM similar_reviews)", [], |r| {
                r.get(0)
            })
            .unwrap_or(0);
        // 自定义 client:
        // - timeout(300):整体超时。orig 4K 大图(几 MB)单张需数十秒、多图一次
        //   sendMediaGroup 可达 2-3 分钟,给足 5 分钟避免超时。
        // - connect_timeout(15):连接阶段超时,短一些好快速失败重试。
        // - dns_resolver:纯 Rust DNS(见 crate::dns),避开 musl 静态二进制 getaddrinfo 解析失败。
        // - http1_only():审批一条挨一条点、不等上一条上传完就点下一条时,多张大图
        //   会在同一条 h2 连接上并发多路复用,踩中 h2 0.3.x 的内部状态机 bug(报
        //   "http2 error: stream error sent by user: unexpected internal error
        //   encountered",实际不是 Telegram 限流)。强制 HTTP/1.1 后并发请求走独立
        //   连接,规避这个 bug。
        let client = teloxide::net::default_reqwest_settings()
            .timeout(std::time::Duration::from_secs(300))
            .connect_timeout(std::time::Duration::from_secs(15))
            .dns_resolver(crate::dns::resolver()?)
            .http1_only()
            .build()
            .context("构造 reqwest client 失败")?;
        let gallery_outbox = if gallery.is_some() {
            Some(GalleryOutbox::for_database(db_path)?)
        } else {
            None
        };
        Ok(Self {
            state: Arc::new(ReviewState {
                bot: Bot::with_client(token, client),
                review_chat: to_recipient(review_chat_id),
                owner,
                publish_channel: to_recipient(publish_channel_id),
                db: Mutex::new(conn),
                store: Mutex::new(crate::store::Store::open(db_path)?),
                review_gate: Arc::new(Mutex::new(())),
                counter: AtomicU64::new((max_token as u64 + 1).max(now_secs() as u64 * 1_000_000)),
                pending_comments: Mutex::new(std::collections::HashMap::new()),
                profile_limits: std::sync::Mutex::new(std::collections::HashMap::new()),
                picked_pages: std::sync::Mutex::new(std::collections::HashMap::new()),
                gallery,
                gallery_outbox,
                author_removal: None,
            }),
        })
    }

    /// 启用排除作者时的账号侧移除。须在共享 state 之前调用。
    pub fn with_author_removal(mut self, removal: AuthorRemoval) -> Self {
        Arc::get_mut(&mut self.state)
            .expect("with_author_removal 须在共享 state 之前调用")
            .author_removal = Some(removal);
        self
    }

    /// 供 main 启动 callback 轮询任务(与抓取循环并发)。
    pub fn state(&self) -> Arc<ReviewState> {
        self.state.clone()
    }

    /// 手动发来的单作品链接:单图直接发布到频道(跳过审批);多图发审批卡片,由用户挑图后
    /// 决定去向。张数按拼图、滤掉纯色页之后算。用户点名要的作品,两种情况都不做同作品排除。
    ///
    /// 返回 [`PublishResult`]:`Partial` 表示部分批次已进频道后失败——频道帖已存在,
    /// 整条重发会重复,调用方应与完整成功一样 mark_pushed 并提示人工补图
    /// (与 finish_claimed 对部分成功"按已发布收尾"的策略一致)。
    pub async fn deliver_link(&self, item: &MediaItem, files: &[PathBuf]) -> Result<PublishResult> {
        if files.is_empty() {
            anyhow::bail!("无图片可发: {}", item.source_id);
        }
        let (kept_files, prints) = non_solid_images(files).await?;
        if kept_files.is_empty() {
            cleanup(files);
            return Ok(PublishResult {
                outcome: PublishOutcome::Skipped,
                publication: empty_publication(),
            });
        }
        if kept_files.len() > 1 {
            self.send_review_card(item, &kept_files, &prints).await?;
            return Ok(PublishResult {
                outcome: PublishOutcome::Review,
                publication: empty_publication(),
            });
        }
        self.publish_kept(item, &kept_files, &prints, true, None)
            .await
    }

    /// 发布已滤掉纯色页的文件。`archive=false` 时只发频道,不入库。
    /// `replaced` 是被这次发布顶替的低画质重复作品。
    async fn publish_kept(
        &self,
        item: &MediaItem,
        files: &[PathBuf],
        prints: &[same_work::PagePrint],
        archive: bool,
        replaced: Option<&same_work::Twin>,
    ) -> Result<PublishResult> {
        let archive = archive && self.state.gallery.is_some();
        let caption = render_caption(item);
        let files_owned: Vec<PathBuf> = files.to_vec();
        let prepared = tokio::task::spawn_blocking(move || prepare_all(&files_owned)).await??;
        // 在任何频道副作用前准备独立图库副本，避免 auto-forward 评论任务先清理原目录。
        let gallery_staged = if archive {
            self.stage_gallery(item, files)
        } else {
            None
        };
        let mut sent: Vec<MessageId> = Vec::new();
        let mut publication_builder = TelegramPublicationBuilder::default();
        let mut activate_on_first = || {
            if gallery_staged.is_some() {
                activate_gallery_staging(
                    self.state.gallery_outbox.as_ref(),
                    item.source.as_str(),
                    &item.source_id,
                );
            }
        };
        let send_result = send_group(
            &self.state.bot,
            &self.state.publish_channel,
            &prepared,
            &caption,
            item.is_r18, // R18 → 频道帖打剧透遮罩
            &mut sent,
            &mut publication_builder,
            &mut activate_on_first,
        )
        .await;
        let mut send_error = send_result.err();
        if sent.is_empty() {
            if gallery_staged.is_some() {
                resolve_gallery_staging(
                    self.state.gallery_outbox.as_ref(),
                    item.source.as_str(),
                    &item.source_id,
                );
            }
            cleanup(files);
            if let Some(error) = send_error.take() {
                return Err(error);
            }
        }
        // 登记原图评论任务,等讨论组 auto-forward 到来再投递;登记则延后清理临时目录。
        // 部分批次已发出时同样登记(频道帖已存在,评论区原图仍有意义)。
        if let Some(mid) = sent.first() {
            register_comment(&self.state, mid.0, files, false).await;
        }
        // 新帖已进频道,这时才撤掉被它顶替的低画质版本(须在入库之前)。
        if let Some(twin) = replaced {
            self.retire_twin(twin).await;
        }
        if let Some(e) = send_error {
            // 部分成功:整条重发会造成频道重复内容,按已发布收尾,转人工检查。
            tracing::warn!(error = %e, id = %item.source_id, "直发部分成功,后续批次失败");
            let publication = publication_builder.finish(false)?;
            let gallery_publication = to_gallery_publication(&publication);
            self.record_published(item, prints, &gallery_publication, archive)
                .await;
            // 部分成功也尝试入库(已有文件仍有意义)
            if archive {
                self.maybe_ingest(
                    item,
                    files,
                    gallery_staged.as_ref(),
                    Some(&gallery_publication),
                )
                .await;
            }
            return Ok(PublishResult {
                outcome: PublishOutcome::Partial,
                publication,
            });
        }
        let publication = publication_builder.finish(true)?;
        let gallery_publication = to_gallery_publication(&publication);
        self.record_published(item, prints, &gallery_publication, archive)
            .await;
        // 手动链接直发成功:同步入库(帖子自带标签)
        if archive {
            self.maybe_ingest(
                item,
                files,
                gallery_staged.as_ref(),
                Some(&gallery_publication),
            )
            .await;
        }
        Ok(PublishResult {
            outcome: PublishOutcome::Full,
            publication,
        })
    }

    /// 直发的作品也登记指纹,之后抓到重复的作品才能比对。
    async fn record_published(
        &self,
        item: &MediaItem,
        prints: &[same_work::PagePrint],
        publication: &GalleryPublication,
        archived: bool,
    ) {
        let db = self.state.db.lock().await;
        if let Err(error) = same_work::record(&db, item, prints, Some(publication), archived) {
            tracing::warn!(id = %item.source_id, %error, "登记同作品指纹失败");
        }
    }

    /// 送审前处理重复作品(不论来源):已有的画质不低就跳过新的;新的画质更高则
    /// 撤掉旧的审批卡片(未审批),或直接发布新的并删掉旧的频道帖(已发布)。
    async fn settle_twin(
        &self,
        item: &MediaItem,
        prints: &[same_work::PagePrint],
    ) -> Result<TwinAction> {
        let state = &self.state;
        let twin = {
            let db = state.db.lock().await;
            same_work::find_twin(&db, item, prints)?
        };
        let Some(twin) = twin else {
            return Ok(TwinAction::Review);
        };
        tracing::info!(
            source = item.source.as_str(),
            id = %item.source_id,
            twin_source = %twin.source_kind,
            twin_id = %twin.source_id,
            verdict = ?twin.verdict,
            status = ?twin.status,
            "抓到重复作品"
        );
        if twin.verdict == same_work::Verdict::KeepOld {
            return Ok(TwinAction::Skip);
        }
        match twin.status {
            // 那份已被丢弃:同一作品不再送审第二次。
            same_work::TwinStatus::Discarded => Ok(TwinAction::Skip),
            same_work::TwinStatus::Pending(token) => {
                if !drop_pending_card(state, token).await? {
                    anyhow::bail!("重复的另一份作品正在发布,下轮再处理");
                }
                Ok(TwinAction::Review)
            }
            // 旧帖的图比作品少:审批时删过图(或没发全)。直接换成整套会把删掉的图发出去,改为送审。
            same_work::TwinStatus::Published {
                ref publication, ..
            } if publication.message_ids.len() < prints.len() => Ok(TwinAction::Review),
            // 旧帖等新帖发出后再撤(retire_twin),发送失败不会丢掉已过审的帖子。
            same_work::TwinStatus::Published { .. } => Ok(TwinAction::Replace(twin)),
        }
    }

    /// 撤掉被高画质版本顶替的已发布作品:删频道帖、撤回图库记录、删指纹。
    async fn retire_twin(&self, twin: &same_work::Twin) {
        let state = &self.state;
        let same_work::TwinStatus::Published {
            publication,
            archived,
        } = &twin.status
        else {
            return;
        };
        // 超过 48 小时的频道消息 bot 删不掉,保留即可。
        for id in &publication.message_ids {
            let chat = ChatId(publication.chat_id);
            if let Err(error) = tg_retry(|| state.bot.delete_message(chat, MessageId(*id))).await {
                tracing::debug!(%error, message_id = id, "低画质版本的频道消息未删除");
            }
        }
        // 先撤回图库里的低画质作品再入库新的,图库就不会把两份列为相似图。
        if *archived {
            if let Some(outbox) = state.gallery_outbox.as_ref() {
                let _ = outbox.cancel_retries(&twin.source_kind, &twin.source_id);
            }
            if let Some(gallery) = state.gallery.as_ref() {
                let work_id = format!("{}:{}", twin.source_kind, twin.source_id);
                let decision = format!("hanabi-twin-{}-{}", twin.source_kind, twin.source_id);
                if let Err(error) = gallery.retract_work(&decision, &work_id).await {
                    tracing::warn!(%error, work_id, "撤回图库里的低画质版本失败,交给图库去重");
                }
            }
        }
        let db = state.db.lock().await;
        if let Err(error) = same_work::forget(&db, &twin.source_kind, &twin.source_id) {
            tracing::warn!(%error, id = %twin.source_id, "删除被顶替作品的指纹失败");
        }
    }

    /// 预处理后送审。
    /// `dedupe=false` 用于 /undo 恢复卡片:用户明确要回这一条,不做同作品排除。
    async fn deliver_for_review(
        &self,
        item: &MediaItem,
        files: &[PathBuf],
        dedupe: bool,
    ) -> Result<()> {
        if files.is_empty() {
            anyhow::bail!("无图片可发: {}", item.source_id);
        }
        let (kept_files, prints) = non_solid_images(files).await?;
        if kept_files.is_empty() {
            cleanup(files);
            return Ok(());
        }
        if dedupe {
            // 与审批、/undo 串行:取舍依据的是另一份此刻的审批状态。
            let _guard = self.state.review_gate.lock().await;
            match self.settle_twin(item, &prints).await? {
                TwinAction::Review => {}
                TwinAction::Skip => {
                    cleanup(files);
                    return Ok(());
                }
                TwinAction::Replace(twin) => {
                    let archive = matches!(
                        twin.status,
                        same_work::TwinStatus::Published { archived: true, .. }
                    );
                    let result = self
                        .publish_kept(item, &kept_files, &prints, archive, Some(&twin))
                        .await?;
                    if result == PublishOutcome::Partial {
                        let _ = self
                            .state
                            .bot
                            .send_message(
                                self.state.review_chat.clone(),
                                "⚠️ 替换低画质版本时仅部分图片发布成功(后续批次失败),已按已发布处理;请检查频道帖,必要时手动补发缺图",
                            )
                            .await;
                    }
                    return Ok(());
                }
            }
        }
        self.send_review_card(item, &kept_files, &prints).await
    }

    /// 发到审批私聊:**全套图**(单图=sendPhoto+按钮;多图=图组+一条带按钮的控制消息)。
    /// 发送成功后把 pending 持久化到 sqlite;文件保留到审批结束才清理。
    /// `files` 须已滤掉纯色页,与 `prints` 逐张对应。
    async fn send_review_card(
        &self,
        item: &MediaItem,
        files: &[PathBuf],
        prints: &[same_work::PagePrint],
    ) -> Result<()> {
        let originals = files.to_vec();
        let effective_item = item.clone();
        let caption = render_caption(&effective_item);
        let files_owned = originals.clone();
        // 原始(缩放前)路径:审批通过后发原画质 document 进频道帖评论区(发 photo 用缩放版)。
        // 全套图缩放(CPU 阻塞,放 blocking 线程);审批需要看到全部,批准后直接复用。
        let prepared = tokio::task::spawn_blocking(move || prepare_all(&files_owned)).await??;

        let token = self.state.next_token();
        let n = prepared.len();
        let keyboard = review_keyboard(token as i64, n > 1, self.state.gallery.is_some());

        let bot = &self.state.bot;
        let chat = self.state.review_chat.clone();
        let mut review_ids: Vec<MessageId> = Vec::new();
        // 缩放后仍超 Telegram photo 硬上限:审批消息也退化为 document,否则 sendPhoto 直接
        // 报错、投递卡死重试(批准后 send_group 复用同一批 prepared 文件,同样会退化,一致)。
        let oversized = any_oversized_for_photo(&prepared);

        let send_result: Result<()> = async {
            if n == 1 {
                let msg = if oversized {
                    tg_retry(|| {
                        bot.send_document(chat.clone(), InputFile::file(&prepared[0]))
                            .caption(format!("【待审】\n{caption}"))
                            .parse_mode(ParseMode::Html)
                            .reply_markup(keyboard.clone())
                    })
                    .await?
                } else {
                    tg_retry(|| {
                        bot.send_photo(chat.clone(), InputFile::file(&prepared[0]))
                            .caption(format!("【待审】\n{caption}"))
                            .parse_mode(ParseMode::Html)
                            .reply_markup(keyboard.clone())
                    })
                    .await?
                };
                review_ids.push(msg.id);
            } else {
                // 与发布侧同一套分批逻辑:sendMediaGroup 硬限 10,超 10 张的作品不分批
                // 必收 400 → 不入库 → 每轮重下重发的死循环。
                let first_cap = album_caption(n, &caption);
                let mode = if oversized {
                    MediaMode::Document
                } else {
                    MediaMode::Photo { spoiler: false }
                };
                let mut review_publication = TelegramPublicationBuilder::default();
                send_batches(
                    bot,
                    &chat,
                    &prepared,
                    &first_cap,
                    &mode,
                    &mut review_ids,
                    &mut review_publication,
                    &mut || {},
                )
                .await?;
                let ctrl = tg_retry(|| {
                    bot.send_message(chat.clone(), control_text(n))
                        .reply_markup(keyboard.clone())
                })
                .await?;
                review_ids.push(ctrl.id);
            }
            Ok(())
        }
        .await;

        // 持久化 pending(发送成功后才写,保证按钮一定对得上)。
        let insert_result: Result<()> = if send_result.is_ok() {
            async {
                let files_str: Vec<String> = prepared
                    .iter()
                    .map(|p| p.to_string_lossy().into_owned())
                    .collect();
                let msg_ids: Vec<i32> = review_ids.iter().map(|m| m.0).collect();
                let originals_str: Vec<String> = originals
                    .iter()
                    .map(|p| p.to_string_lossy().into_owned())
                    .collect();
                let files_json = serde_json::to_string(&files_str)?;
                let msg_json = serde_json::to_string(&msg_ids)?;
                let originals_json = serde_json::to_string(&originals_str)?;
                let item_meta = serde_json::to_string(&effective_item)?;
                let db = self.state.db.lock().await;
                let tx = db.unchecked_transaction()?;
                tx.execute(
                    "INSERT OR REPLACE INTO pending(token, files, caption, msg_ids, originals, created_at, state, is_r18, item_meta) VALUES(?1,?2,?3,?4,?5,?6,'pending',?7,?8)",
                    rusqlite::params![token as i64, files_json, caption, msg_json, originals_json, now_secs(), effective_item.is_r18, item_meta],
                )?;
                same_work::record(&tx, &effective_item, prints, None, false)?;
                tx.commit()?;
                Ok(())
            }
            .await
        } else {
            Ok(())
        };

        // 发送或写库任一步失败:补偿删除已发出的消息,否则留下无 pending 记录的
        // 孤儿审批组(按钮永远"该条已失效"),且 pipeline 不 mark_pushed、下轮重投
        // 同一作品,私聊出现重复。
        if let Err(e) = send_result.and(insert_result) {
            // 补偿也带限流重试:触发补偿的最常见原因正是严重限流(tg_retry 5 次耗尽),
            // 裸调用几乎必然再吃 429,补偿等于没做。
            for mid in &review_ids {
                let _ = tg_retry(|| bot.delete_message(chat.clone(), *mid)).await;
            }
            return Err(e);
        }
        Ok(())
    }

    /// 维护入口：只处理显式指定的待审 token，复用正常审批的原子抢占、频道发布、
    /// 图库入库、评论区原图和审批消息清理流程。不会触碰未列出的 pending。
    pub async fn publish_pending_tokens(
        &self,
        tokens: &[i64],
        archive: bool,
    ) -> PublishPendingSummary {
        let mut summary = PublishPendingSummary {
            requested: tokens.len(),
            ..PublishPendingSummary::default()
        };
        for &token in tokens {
            let claim = {
                let db = self.state.db.lock().await;
                claim_pending(&db, token)
            };
            let row = match claim {
                Ok(PendingClaim::Claimed(row)) => row,
                Ok(PendingClaim::Missing) => {
                    summary.missing += 1;
                    continue;
                }
                Ok(PendingClaim::Publishing) => {
                    summary.busy += 1;
                    continue;
                }
                Err(e) => {
                    summary.failed += 1;
                    tracing::warn!(error = %e, token, "维护任务抢占审批失败");
                    continue;
                }
            };
            match finish_claimed(&self.state, token, row, true, archive, true).await {
                Ok(outcome) => {
                    summary.succeeded += 1;
                    if outcome.archive_failed {
                        summary.archive_failed += 1;
                    }
                }
                Err(e) => {
                    summary.failed += 1;
                    tracing::warn!(error = %e, token, "维护任务发布审批失败");
                }
            }
        }
        let text = if archive {
            format!(
                "✅ 恢复审批处理完成：请求 {} 条，发布成功 {} 条，发布失败 {} 条，图库失败 {} 条，已失效 {} 条，处理中 {} 条",
                summary.requested,
                summary.succeeded,
                summary.failed,
                summary.archive_failed,
                summary.missing,
                summary.busy
            )
        } else {
            format!(
                "✅ 恢复审批处理完成：请求 {} 条，发布成功 {} 条，发布失败 {} 条，已失效 {} 条，处理中 {} 条",
                summary.requested,
                summary.succeeded,
                summary.failed,
                summary.missing,
                summary.busy
            )
        };
        let _ = self
            .state
            .bot
            .send_message(self.state.review_chat.clone(), text)
            .await;
        summary
    }

    fn stage_gallery(&self, item: &MediaItem, files: &[PathBuf]) -> Option<QueuedGalleryWork> {
        self.state.gallery.as_ref()?;
        stage_gallery_work(self.state.gallery_outbox.as_ref(), item, files)
    }

    async fn maybe_ingest(
        &self,
        item: &MediaItem,
        files: &[PathBuf],
        staged: Option<&QueuedGalleryWork>,
        publication: Option<&GalleryPublication>,
    ) {
        let Some(gallery) = self.state.gallery.as_ref() else {
            return;
        };
        persist_gallery_publication(
            self.state.gallery_outbox.as_ref(),
            item.source.as_str(),
            &item.source_id,
            publication,
        );
        // 预备份成功后立即改用持久副本，避免评论任务并发清理原图。
        let ingest_files = staged.map_or(files, |queued| queued.files.as_slice());
        match gallery.ingest(item, ingest_files, publication).await {
            Ok(()) => {
                if staged.is_some() {
                    resolve_gallery_staging(
                        self.state.gallery_outbox.as_ref(),
                        item.source.as_str(),
                        &item.source_id,
                    );
                }
            }
            Err(e) => {
                let queued = enqueue_gallery_failure(
                    self.state.gallery_outbox.as_ref(),
                    item,
                    files,
                    &e,
                    publication.cloned(),
                );
                tracing::warn!(
                    id = %item.source_id,
                    error = %e,
                    queued,
                    "直发后图库入库失败"
                );
                let suffix = if queued && e.is_retryable() {
                    "；已加入自动补偿队列"
                } else if queued {
                    "；已保留持久副本并停止自动重试，请人工检查"
                } else {
                    "；补偿队列登记失败，请人工处理"
                };
                let _ = self
                    .state
                    .bot
                    .send_message(
                        self.state.review_chat.clone(),
                        format!("⚠️ 频道已发,但图库入库失败: {e}{suffix}"),
                    )
                    .await;
            }
        }
    }

    /// 从图库读取已入库作品的作者身份。
    pub async fn known_douyin_author(&self, source_id: &str) -> Result<Option<String>> {
        match &self.state.gallery {
            Some(gallery) => gallery.douyin_author(source_id).await,
            None => Ok(None),
        }
    }

    /// 删审批私聊里的若干消息(手动链接发布后清理:用户链接 + "抓取中"提示)。
    pub async fn delete_review_messages(&self, msg_ids: &[i32]) {
        for id in msg_ids {
            let _ = self
                .state
                .bot
                .delete_message(self.state.review_chat.clone(), MessageId(*id))
                .await;
        }
    }

    /// 把"抓取中"提示换成作品数选项并等待点击;超时或提示发不出时按 PROFILE_FEW。
    pub async fn ask_profile_limit(&self, notice_msg_id: i32) -> usize {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.state
            .profile_limits
            .lock()
            .unwrap()
            .insert(notice_msg_id, tx);
        let choice = |label: &str, limit: usize| {
            InlineKeyboardButton::callback(label, format!("lim:{notice_msg_id}:{limit}"))
        };
        let asked = self
            .state
            .bot
            .edit_message_text(
                self.state.review_chat.clone(),
                MessageId(notice_msg_id),
                "👤 作者主页:抓取最新的多少个作品?",
            )
            .reply_markup(InlineKeyboardMarkup::new(vec![vec![
                choice(&format!("最新 {PROFILE_FEW} 个"), PROFILE_FEW),
                choice(&format!("全部(最多 {PROFILE_ALL} 个)"), PROFILE_ALL),
            ]]))
            .await;
        let limit = match asked {
            Ok(_) => tokio::time::timeout(PROFILE_CHOICE_WAIT, rx).await.ok(),
            Err(e) => {
                tracing::warn!(error = %e, "作者主页作品数选项发送失败");
                None
            }
        };
        let (limit, note) = match limit {
            Some(Ok(limit)) => (limit, ""),
            _ => {
                self.state
                    .profile_limits
                    .lock()
                    .unwrap()
                    .remove(&notice_msg_id);
                (PROFILE_FEW, "(未选择,按默认)")
            }
        };
        self.edit_review_text(
            notice_msg_id,
            &format!("🔗 抓取最新 {limit} 个作品中…{note}"),
        )
        .await;
        limit
    }

    /// 编辑审批私聊里某条消息文本(把"抓取中"改成结果提示)。
    pub async fn edit_review_text(&self, msg_id: i32, text: &str) {
        let _ = self
            .state
            .bot
            .edit_message_text(
                self.state.review_chat.clone(),
                MessageId(msg_id),
                text.to_string(),
            )
            .await;
    }
}

/// 距上次清理是否已超 interval(秒)。
fn cleanup_due(last_secs: i64, now_secs: i64, interval_secs: i64) -> bool {
    now_secs - last_secs >= interval_secs
}

/// 解析审批私聊数字 id。非数字(如 @username)返回 None —— 命令/链接功能要求数字 id。
fn parse_owner(review_chat_id: &str) -> Option<i64> {
    review_chat_id.parse::<i64>().ok()
}

fn to_recipient(id: String) -> Recipient {
    match id.parse::<i64>() {
        Ok(n) => Recipient::Id(ChatId(n)),
        Err(_) => Recipient::ChannelUsername(id),
    }
}

type PendingRow = (String, String, String, String, bool, String);

/// 审批记录的原子抢占结果。只有从 pending 成功切到 publishing 的回调能真正发图。
enum PendingClaim {
    Claimed(PendingRow),
    Missing,
    Publishing,
}

struct UndoAction {
    id: i64,
    action: String,
    row: PendingRow,
    publication: String,
}

enum UndoClaim {
    Claimed(UndoAction),
    Empty,
    Irreversible(String),
}

fn has_undo_payload(files: &str, originals: &str) -> bool {
    let nonempty = |raw: &str| {
        let trimmed = raw.trim();
        !trimmed.is_empty() && trimmed != "[]" && trimmed != "null"
    };
    nonempty(files) || nonempty(originals)
}

fn encode_undo_publication(publication: Option<&GalleryPublication>) -> String {
    publication
        .and_then(|value| serde_json::to_string(value).ok())
        .unwrap_or_default()
}

fn decode_undo_publication(raw: &str) -> Option<GalleryPublication> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "{}" {
        return None;
    }
    serde_json::from_str(trimmed).ok()
}

/// 原子完成一条审批并登记为“最近一次动作”。只保留最新 available 动作；旧动作
/// 若仍持有本地文件，返回这些路径供事务提交后清理。正在 restoring 的旧动作由
/// 对应 /undo 任务持有，不能在这里删除或清文件。
fn complete_and_record_action(
    db: &mut rusqlite::Connection,
    token: i64,
    action: &str,
    row: Option<&PendingRow>,
    publication: Option<&GalleryPublication>,
) -> rusqlite::Result<Vec<Vec<PathBuf>>> {
    let tx = db.transaction()?;
    let changed = tx.execute(
        "DELETE FROM pending WHERE token=?1 AND state IN ('publishing','similar_publishing')",
        [token],
    )?;
    if changed != 1 {
        return Err(rusqlite::Error::QueryReturnedNoRows);
    }

    let (files, caption, originals, is_r18, item_meta) = match row {
        Some((files, caption, _, originals, is_r18, item_meta)) => (
            files.as_str(),
            caption.as_str(),
            originals.as_str(),
            *is_r18,
            item_meta.as_str(),
        ),
        None => ("[]", "", "[]", false, "{}"),
    };
    let publication_json = encode_undo_publication(publication);
    if image_review::complete(&tx, token, &publication_json)? {
        tx.commit()?;
        return Ok(Vec::new());
    }
    tx.execute(
        "INSERT INTO review_actions(action,token,files,caption,originals,is_r18,item_meta,acted_at,state,publication)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,'available',?9)",
        rusqlite::params![
            action,
            token,
            files,
            caption,
            originals,
            is_r18,
            item_meta,
            now_secs(),
            publication_json
        ],
    )?;
    let new_id = tx.last_insert_rowid();

    let old_held: Vec<(String, String)> = {
        let mut stmt = tx.prepare(
            "SELECT files, originals FROM review_actions
             WHERE id<>?1 AND state='available'",
        )?;
        let rows = stmt
            .query_map([new_id], |r| Ok((r.get(0)?, r.get(1)?)))?
            .collect::<rusqlite::Result<_>>()?;
        rows
    };
    tx.execute(
        "DELETE FROM review_actions WHERE id<>?1 AND state='available'",
        [new_id],
    )?;
    tx.commit()?;

    Ok(old_held
        .into_iter()
        .filter_map(|(files, originals)| {
            let raw = serde_json::from_str::<Vec<String>>(&originals)
                .ok()
                .filter(|v| !v.is_empty())
                .or_else(|| serde_json::from_str::<Vec<String>>(&files).ok())?;
            Some(raw.into_iter().map(PathBuf::from).collect())
        })
        .collect())
}

/// 抢占调用时的最近一次动作。丢弃、发送、发送并入库只要仍持有本地文件即可恢复。
/// 旧版只登记了类型、没有文件的发布记录保持不可撤销，避免误恢复更早的丢弃。
fn claim_latest_undo(db: &mut rusqlite::Connection) -> rusqlite::Result<UndoClaim> {
    let tx = db.transaction()?;
    let action = tx
        .query_row(
            "SELECT id,action,token,files,caption,originals,is_r18,item_meta,COALESCE(publication,'')
             FROM review_actions WHERE state='available' ORDER BY id DESC LIMIT 1",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, bool>(6)?,
                    r.get::<_, String>(7)?,
                    r.get::<_, String>(8)?,
                ))
            },
        )
        .optional()?;
    let Some((id, action, _token, files, caption, originals, is_r18, item_meta, publication)) =
        action
    else {
        tx.commit()?;
        return Ok(UndoClaim::Empty);
    };
    if action != "discard" && !has_undo_payload(&files, &originals) {
        tx.commit()?;
        return Ok(UndoClaim::Irreversible(action));
    }
    let changed = tx.execute(
        "UPDATE review_actions SET state='restoring' WHERE id=?1 AND state='available'",
        [id],
    )?;
    if changed != 1 {
        tx.commit()?;
        return Ok(UndoClaim::Empty);
    }
    tx.commit()?;
    Ok(UndoClaim::Claimed(UndoAction {
        id,
        action,
        row: (files, caption, "[]".into(), originals, is_r18, item_meta),
        publication,
    }))
}

fn finish_undo(db: &rusqlite::Connection, id: i64) -> rusqlite::Result<usize> {
    db.execute(
        "DELETE FROM review_actions WHERE id=?1 AND state='restoring'",
        [id],
    )
}

fn restore_undo(db: &rusqlite::Connection, id: i64) -> rusqlite::Result<usize> {
    db.execute(
        "UPDATE review_actions SET state='available' WHERE id=?1 AND state='restoring'",
        [id],
    )
}

/// 原子把待审记录抢为发布中，并取出其发送数据。
///
/// 两次 callback 都可能同时到达；条件 UPDATE 让数据库只允许一个回调从 pending
/// 转为 publishing，另一个回调只会拿到 Publishing，绝不会再启动第二次上传。
fn claim_pending_in_state(
    db: &rusqlite::Connection,
    token: i64,
    from_state: &str,
    publishing_state: &str,
) -> rusqlite::Result<PendingClaim> {
    let changed = db.execute(
        "UPDATE pending SET state=?3 WHERE token=?1 AND state=?2",
        rusqlite::params![token, from_state, publishing_state],
    )?;
    if changed == 0 {
        let exists = db
            .query_row("SELECT 1 FROM pending WHERE token=?1", [token], |_| Ok(()))
            .optional()?
            .is_some();
        return Ok(if exists {
            PendingClaim::Publishing
        } else {
            PendingClaim::Missing
        });
    }
    let row = db.query_row(
        "SELECT files, caption, msg_ids, originals, is_r18, COALESCE(item_meta, '{}') FROM pending WHERE token=?1",
        [token],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
    )?;
    Ok(PendingClaim::Claimed(row))
}

fn claim_pending(db: &rusqlite::Connection, token: i64) -> rusqlite::Result<PendingClaim> {
    claim_pending_in_state(db, token, "pending", "publishing")
}

/// 发布失败时放弃抢占，让原审批按钮可以重试。
fn restore_pending(db: &rusqlite::Connection, token: i64) -> rusqlite::Result<usize> {
    db.execute(
        "UPDATE pending SET state='pending' WHERE token=?1 AND state='publishing'",
        [token],
    )
}

fn restore_claimed_pending(db: &rusqlite::Connection, token: i64) -> rusqlite::Result<usize> {
    db.execute(
        "UPDATE pending
         SET state=CASE state
            WHEN 'publishing' THEN 'pending'
            WHEN 'similar_publishing' THEN 'similar'
         END
         WHERE token=?1 AND state IN ('publishing','similar_publishing')",
        [token],
    )
}

/// 原子抢占当前所有仍为 pending 的审批记录，按进入审批的先后顺序返回。
///
/// 已点丢弃/单独批准的记录会先进入 publishing，因此不会被 `/approve` 再次选中；
/// 重复发送 `/approve` 也只会由第一次命令拿到这些记录。
fn claim_all_pending(db: &mut rusqlite::Connection) -> rusqlite::Result<Vec<(i64, PendingRow)>> {
    let tx = db.transaction()?;
    let tokens: Vec<i64> = {
        let mut stmt = tx.prepare(
            "SELECT token FROM pending WHERE state='pending' ORDER BY created_at, token",
        )?;
        let rows = stmt
            .query_map([], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        rows
    };
    let mut claimed = Vec::with_capacity(tokens.len());
    for token in tokens {
        let changed = tx.execute(
            "UPDATE pending SET state='publishing' WHERE token=?1 AND state='pending'",
            [token],
        )?;
        if changed == 1 {
            let row = tx.query_row(
                "SELECT files, caption, msg_ids, originals, is_r18, COALESCE(item_meta, '{}') FROM pending WHERE token=?1",
                [token],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?)),
            )?;
            claimed.push((token, row));
        }
    }
    tx.commit()?;
    Ok(claimed)
}

fn command_menu(gallery_enabled: bool) -> Vec<BotCommand> {
    let mut commands = vec![
        BotCommand::new("run", "立即抓取一轮"),
        BotCommand::new("approve", "批准并发布全部剩余待审"),
    ];
    if gallery_enabled {
        commands.push(BotCommand::new(
            "approve_archive",
            "批准、发布并入库全部剩余待审",
        ));
    }
    commands.extend([
        BotCommand::new("undo", "撤销最近一次审批动作"),
        BotCommand::new("status", "查看待审数和运行状态"),
        BotCommand::new("douyin", "查看和删除抖音作者监控"),
        BotCommand::new("blocked", "查看和解除已排除的作者"),
        BotCommand::new("ping", "存活测试"),
        BotCommand::new("help", "查看命令列表"),
    ]);
    commands
}

/// 若 msg 是 `publish_channel` 帖子自动转发到讨论组的那条(评论锚点),返回被转发的
/// 频道帖 msg_id。频道来源为 `MessageOrigin::Channel`(便捷访问器 forward_from_chat
/// 只认 Chat 变体、对 Channel 返回 None,故此处直接 match Channel 取 .chat)。
fn match_auto_forward(msg: &Message, publish_channel: &Recipient) -> Option<i32> {
    if !msg.is_automatic_forward() {
        return None;
    }
    let (from_chat, msg_id) = match msg.forward_origin()? {
        MessageOrigin::Channel {
            chat, message_id, ..
        } => (chat, message_id),
        _ => return None,
    };
    let matches_channel = match publish_channel {
        Recipient::Id(id) => from_chat.id == *id,
        Recipient::ChannelUsername(name) => {
            from_chat.username().map(|u| format!("@{u}")).as_deref() == Some(name.as_str())
        }
    };
    if matches_channel {
        Some(msg_id.0)
    } else {
        None
    }
}

/// 登记原图评论任务:发布到频道后调用,等讨论组 auto-forward 到来再投递。
/// `retain_dir=true` 时目录由 review_actions 持有，投递后不能删，留给 /undo。
async fn register_comment(
    state: &Arc<ReviewState>,
    first_msg_id: i32,
    originals: &[PathBuf],
    retain_dir: bool,
) {
    let temp_dir = match originals.first().and_then(|p| p.parent()) {
        Some(d) => d.to_path_buf(),
        None => return,
    };
    state.pending_comments.lock().await.insert(
        first_msg_id,
        CommentJob {
            originals: originals.to_vec(),
            temp_dir,
            created_at: now_secs(),
            retain_dir,
            delivering: false,
        },
    );
}

/// 构造 document 图组(原画质,不压缩)。
fn build_documents(files: &[PathBuf]) -> Vec<InputMedia> {
    files
        .iter()
        .map(|p| InputMedia::Document(InputMediaDocument::new(InputFile::file(p))))
        .collect()
}

/// 构造 document 图组并挂 caption(第一张挂,其余无)。用于超限退化发送场景,
/// 需要保留原 caption 但不再走 sendPhoto。
fn build_documents_with_caption(files: &[PathBuf], caption: &str) -> Vec<InputMedia> {
    files
        .iter()
        .enumerate()
        .map(|(i, p)| {
            let mut doc = InputMediaDocument::new(InputFile::file(p));
            if i == 0 && !caption.is_empty() {
                doc = doc.caption(caption.to_string()).parse_mode(ParseMode::Html);
            }
            InputMedia::Document(doc)
        })
        .collect()
}

/// 组内是否有文件超过 Telegram photo 硬上限。缩放(prepare)后仍可能超限的高细节图,
/// sendPhoto 必定被拒,需整组退化为 sendDocument(album 不允许 photo/document 混投)。
fn any_oversized_for_photo(files: &[PathBuf]) -> bool {
    files.iter().any(|p| {
        std::fs::metadata(p)
            .map(|m| m.len() > crate::sink::PHOTO_HARD_LIMIT_BYTES)
            .unwrap_or(false)
    })
}

/// 把原图作为 document 组 reply 到讨论组那条 auto-forward 上(即帖子评论区)。
/// sendMediaGroup 限 10,超出按 10 分批,每批都 reply 到锚点。
async fn send_documents_reply(
    bot: &Bot,
    chat: &Recipient,
    files: &[PathBuf],
    reply_to: MessageId,
) -> Result<()> {
    for chunk in files.chunks(10) {
        if chunk.len() == 1 {
            tg_retry(|| {
                bot.send_document(chat.clone(), InputFile::file(&chunk[0]))
                    .reply_parameters(ReplyParameters::new(reply_to))
            })
            .await?;
        } else {
            tg_retry(|| {
                bot.send_media_group(chat.clone(), build_documents(chunk))
                    .reply_parameters(ReplyParameters::new(reply_to))
            })
            .await?;
        }
    }
    Ok(())
}

/// 收到匹配的 auto-forward 后投递原图到评论区。取出任务、发送、清临时目录。
/// 失败也清目录(频道帖 photo 已发出,评论区只是增益,不重试以免泄漏)。
async fn deliver_comment(state: &Arc<ReviewState>, anchor: &Message, chan_msg_id: i32) {
    let originals = {
        let mut map = state.pending_comments.lock().await;
        match map.get_mut(&chan_msg_id) {
            Some(job) if !job.delivering => {
                job.delivering = true;
                job.originals.clone()
            }
            _ => return,
        }
    };
    let chat = Recipient::Id(anchor.chat.id);
    if let Err(e) = send_documents_reply(&state.bot, &chat, &originals, anchor.id).await {
        tracing::warn!(error = %e, chan_msg_id, "原图投递评论区失败");
    } else {
        tracing::info!(chan_msg_id, n = originals.len(), "原图已投递到帖子评论区");
    }
    // 上传期间 retain_dir 可能被 cleanup_unreferenced 改成 false；/undo 取走任务时不删。
    let job = state.pending_comments.lock().await.remove(&chan_msg_id);
    if let Some(job) = job.filter(|job| !job.retain_dir) {
        remove_dir_all_bg(job.temp_dir);
    }
}

/// 兜底:清理超时仍未等到 auto-forward 的评论任务(频道没绑讨论组/转发丢失)。
async fn sweep_expired_comments(state: &Arc<ReviewState>) {
    let now = now_secs();
    let expired: Vec<CommentJob> = {
        let mut map = state.pending_comments.lock().await;
        let keys: Vec<i32> = map
            .iter()
            .filter(|(_, j)| !j.delivering && now - j.created_at > COMMENT_TTL_SECS)
            .map(|(k, _)| *k)
            .collect();
        keys.iter().filter_map(|k| map.remove(k)).collect()
    };
    for job in &expired {
        if !job.retain_dir {
            remove_dir_all_bg(job.temp_dir.clone());
        }
    }
    if !expired.is_empty() {
        tracing::info!(count = expired.len(), "清理超时未投递的评论任务临时目录");
    }
}

/// 包装 Telegram 请求:遇限流 `RetryAfter` 自动等待后重试(最多 5 次)。
/// Long poll (25s) plus slack. teloxide-core (still in 0.13) ignores the long-poll timeout hint, so
/// without this only the client's 300s upload timeout bounds a getUpdates stuck on a dead
/// connection, and the review loop goes deaf for five minutes.
const GET_UPDATES_DEADLINE: std::time::Duration = std::time::Duration::from_secs(40);

/// One getUpdates call; `None` when it outlived `deadline` (dropping it closes the connection).
async fn poll_updates(
    bot: &Bot,
    offset: i32,
    deadline: std::time::Duration,
) -> Option<std::result::Result<Vec<teloxide::types::Update>, teloxide::RequestError>> {
    let request = bot
        .get_updates()
        .offset(offset)
        .timeout(25)
        .allowed_updates(vec![AllowedUpdate::CallbackQuery, AllowedUpdate::Message]);
    tokio::time::timeout(deadline, request.send()).await.ok()
}

async fn tg_retry<F, R, T>(f: F) -> std::result::Result<T, teloxide::RequestError>
where
    F: Fn() -> R,
    R: std::future::IntoFuture<Output = std::result::Result<T, teloxide::RequestError>>,
{
    let mut tries = 0u32;
    loop {
        match f().await {
            Ok(v) => return Ok(v),
            Err(teloxide::RequestError::RetryAfter(after)) if tries < 5 => {
                tries += 1;
                let wait = after.duration() + std::time::Duration::from_secs(1);
                tracing::warn!(?wait, "Telegram 限流,等待后重试");
                tokio::time::sleep(wait).await;
            }
            Err(e) => return Err(e),
        }
    }
}

fn encode_highest_fitting_quality<F>(
    max_bytes: usize,
    mut encode: F,
) -> Result<Option<(u8, Vec<u8>)>>
where
    F: FnMut(u8) -> Result<Vec<u8>>,
{
    let mut lower = 1_u8;
    let mut upper = 100_u8;
    let mut best = None;
    while lower <= upper {
        let quality = lower + (upper - lower) / 2;
        let encoded = encode(quality)?;
        if encoded.len() <= max_bytes {
            best = Some((quality, encoded));
            if quality == 100 {
                break;
            }
            lower = quality + 1;
        } else {
            if quality == 1 {
                break;
            }
            upper = quality - 1;
        }
    }
    Ok(best)
}

fn fit_dimension_sum(image: image::DynamicImage, max_dimension_sum: u32) -> image::DynamicImage {
    let sum = image.width().saturating_add(image.height());
    if sum <= max_dimension_sum || sum == 0 {
        return image;
    }
    let scale = f64::from(max_dimension_sum) / f64::from(sum);
    let width = (f64::from(image.width()) * scale).floor().max(1.0) as u32;
    let height = (f64::from(image.height()) * scale).floor().max(1.0) as u32;
    image.resize_exact(width, height, image::imageops::FilterType::Lanczos3)
}

fn shrink_once(image: &image::DynamicImage) -> image::DynamicImage {
    let width = (image.width() * 85 / 100).max(1);
    let height = (image.height() * 85 / 100).max(1);
    image.resize_exact(width, height, image::imageops::FilterType::Lanczos3)
}

fn encode_png(image: &image::DynamicImage) -> Result<Vec<u8>> {
    let mut cursor = std::io::Cursor::new(Vec::new());
    image
        .write_to(&mut cursor, image::ImageFormat::Png)
        .context("编码 Telegram PNG 失败")?;
    Ok(cursor.into_inner())
}

fn prepare_with_limits(path: &Path, max_bytes: usize, max_dimension_sum: u32) -> Result<PathBuf> {
    let bytes = std::fs::metadata(path)?.len();
    let (w, h) = image::image_dimensions(path).unwrap_or((0, 0));
    if bytes <= max_bytes as u64 && w.saturating_add(h) <= max_dimension_sum {
        return Ok(path.to_path_buf());
    }
    let mut image = fit_dimension_sum(
        image::open(path).context("打开图片失败")?,
        max_dimension_sum,
    );
    if image.color().has_alpha() {
        loop {
            let encoded = encode_png(&image)?;
            if encoded.len() <= max_bytes {
                let out = path.with_extension("telegram.png");
                std::fs::write(&out, encoded).context("保存 Telegram PNG 失败")?;
                return Ok(out);
            }
            if image.width() == 1 && image.height() == 1 {
                anyhow::bail!("透明 PNG 无法压缩到 Telegram photo 限制内");
            }
            image = shrink_once(&image);
        }
    }

    loop {
        let rgb = image.to_rgb8();
        if let Some((_quality, encoded)) = encode_highest_fitting_quality(max_bytes, |quality| {
            let mut encoded = Vec::new();
            rgb.write_with_encoder(image::codecs::jpeg::JpegEncoder::new_with_quality(
                &mut encoded,
                quality,
            ))
            .context("编码 Telegram JPEG 失败")?;
            Ok(encoded)
        })? {
            let out = path.with_extension("telegram.jpg");
            std::fs::write(&out, encoded).context("保存 Telegram JPEG 失败")?;
            return Ok(out);
        }
        if image.width() == 1 && image.height() == 1 {
            anyhow::bail!("图片无法压缩到 Telegram photo 限制内");
        }
        image = shrink_once(&image);
    }
}

/// 生成审批与频道共同复用的 Telegram 展示副本；原图保留给评论区 document。
fn prepare(path: &Path) -> Result<PathBuf> {
    let bytes = std::fs::metadata(path)?.len();
    let (width, height) = image::image_dimensions(path).unwrap_or((0, 0));
    if !needs_downscale(bytes, width, height) {
        return Ok(path.to_path_buf());
    }
    prepare_with_limits(
        path,
        PHOTO_TARGET_BYTES as usize,
        PHOTO_TARGET_DIMENSION_SUM,
    )
}

/// 供维护工具在恢复待审原图后重建与正常审批一致的发送文件。
pub fn prepare_all(files: &[PathBuf]) -> Result<Vec<PathBuf>> {
    files.par_iter().map(|p| prepare(p)).collect()
}

/// 构造图组:第一张挂 caption,其余无。spoiler=true 时整组打剧透遮罩(R18)。
fn build_media(prepared: &[PathBuf], caption: &str, spoiler: bool) -> Vec<InputMedia> {
    prepared
        .iter()
        .enumerate()
        .map(|(i, p)| {
            let mut photo = InputMediaPhoto::new(InputFile::file(p));
            if spoiler {
                photo = photo.spoiler();
            }
            if i == 0 && !caption.is_empty() {
                photo = photo
                    .caption(caption.to_string())
                    .parse_mode(ParseMode::Html);
            }
            InputMedia::Photo(photo)
        })
        .collect()
}

/// 发送模式:photo(可带 R18 剧透遮罩)或 document(原画质/超限退化)。
enum MediaMode {
    Photo { spoiler: bool },
    Document,
}

/// 发一组图到指定 chat(用于发布到频道)。组内任一文件超 Telegram photo 硬上限时,
/// 整组退化为 document 发送(album 不允许 photo/document 混投,故不能只降级单张;
/// R18 剧透遮罩仅 photo 支持,随退化自然丢失)。
#[allow(clippy::too_many_arguments)]
async fn send_group(
    bot: &Bot,
    chat: &Recipient,
    prepared: &[PathBuf],
    caption: &str,
    spoiler: bool,
    sent: &mut Vec<MessageId>,
    publication: &mut TelegramPublicationBuilder,
    on_first_sent: &mut impl FnMut(),
) -> Result<()> {
    if prepared.is_empty() {
        anyhow::bail!("无图可发");
    }
    let mode = if any_oversized_for_photo(prepared) {
        MediaMode::Document
    } else {
        MediaMode::Photo { spoiler }
    };
    send_batches(
        bot,
        chat,
        prepared,
        caption,
        &mode,
        sent,
        publication,
        on_first_sent,
    )
    .await
}

fn record_sent(
    sent: &mut Vec<MessageId>,
    ids: impl IntoIterator<Item = MessageId>,
    on_first_sent: &mut impl FnMut(),
) {
    let was_empty = sent.is_empty();
    sent.extend(ids);
    if was_empty && !sent.is_empty() {
        on_first_sent();
    }
}

/// 分批发送核心:sendMediaGroup 限 2–10,按 10 分批,余数 1 张退化为单发。
/// caption 仅挂第一批第一张。每个请求带限流重试。已发出的消息 id 实时推入 `sent`
/// (首元素即频道帖锚点),中途失败时调用方据 `sent` 是否非空判断"部分批次已进
/// 频道"——此时盲目恢复重试会造成频道重复内容。
#[allow(clippy::too_many_arguments)]
async fn send_batches(
    bot: &Bot,
    chat: &Recipient,
    prepared: &[PathBuf],
    caption: &str,
    mode: &MediaMode,
    sent: &mut Vec<MessageId>,
    publication: &mut TelegramPublicationBuilder,
    on_first_sent: &mut impl FnMut(),
) -> Result<()> {
    for (ci, chunk) in prepared.chunks(10).enumerate() {
        let cap = if ci == 0 { caption } else { "" };
        if chunk.len() == 1 {
            let m = match mode {
                MediaMode::Photo { spoiler } => {
                    tg_retry(|| {
                        let req = bot
                            .send_photo(chat.clone(), InputFile::file(&chunk[0]))
                            .has_spoiler(*spoiler);
                        if cap.is_empty() {
                            req
                        } else {
                            req.caption(cap.to_string()).parse_mode(ParseMode::Html)
                        }
                    })
                    .await?
                }
                MediaMode::Document => {
                    tg_retry(|| {
                        let req = bot.send_document(chat.clone(), InputFile::file(&chunk[0]));
                        if cap.is_empty() {
                            req
                        } else {
                            req.caption(cap.to_string()).parse_mode(ParseMode::Html)
                        }
                    })
                    .await?
                }
            };
            record_sent(sent, [m.id], on_first_sent);
            publication.record(m.chat.id.0, [m.id.0])?;
        } else {
            let msgs = tg_retry(|| {
                let media = match mode {
                    MediaMode::Photo { spoiler } => build_media(chunk, cap, *spoiler),
                    MediaMode::Document => build_documents_with_caption(chunk, cap),
                };
                bot.send_media_group(chat.clone(), media)
            })
            .await?;
            record_sent(sent, msgs.iter().map(|m| m.id), on_first_sent);
            for message in &msgs {
                publication.record(message.chat.id.0, [message.id.0])?;
            }
        }
    }
    Ok(())
}

/// 后台删除目录:同步 remove_dir_all 移到 blocking 线程,不占用 async 任务
/// (慢盘上删含多张几 MB 图片的目录会卡顿轮询)。先原子改名再删:目录名是确定性的
/// (hanabi_<源>_<id>),失败后立即重发会对同名目录重新写入,与在途删除并发会误删
/// 新文件;改名后删的是"退役"目录,新下载互不相干。fire-and-forget,失败仅意味着
/// 目录残留,由孤儿清理兜底(改名保留 hanabi_ 前缀,仍在其扫描范围内)。
fn remove_dir_all_bg(dir: PathBuf) {
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let doomed = dir.with_file_name(format!(
        "{}.del{ts}",
        dir.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("hanabi_tmp")
    ));
    let target = if std::fs::rename(&dir, &doomed).is_ok() {
        doomed
    } else {
        dir
    };
    tokio::task::spawn_blocking(move || {
        let _ = std::fs::remove_dir_all(&target);
    });
}

/// 清理某作品的临时目录(原图 + 缩放图同处一目录)。
fn cleanup(files: &[PathBuf]) {
    if let Some(parent) = files.first().and_then(|p| p.parent()) {
        remove_dir_all_bg(parent.to_path_buf());
    }
}

async fn cleanup_review_messages(state: &Arc<ReviewState>, message_ids: &[MessageId]) {
    // 逐条删除：teloxide-core 0.10 把 deleteMessages 的 message_ids 序列化成 [{"message_id":n}]，
    // Telegram 会拒绝整个请求。0.13 已修，以后可改成批量删除。
    for message_id in message_ids {
        if let Err(error) = tg_retry(|| {
            state
                .bot
                .delete_message(state.review_chat.clone(), *message_id)
        })
        .await
        {
            if !is_idempotent_delete_error(&error.to_string()) {
                tracing::warn!(error = %error, message_id = message_id.0, "删除审批消息失败");
            }
        }
    }
}

/// 启动清理:① 删超期未审 pending(消息+文件+记录);② 删持久待审目录中
/// 不被任何 pending 引用的孤儿目录(多为旧版本/重启遗留)。
async fn cleanup_stale(state: &Arc<ReviewState>) {
    let Ok(_guard) = state.review_gate.try_lock() else {
        return;
    };
    // 先转换历史图片审批，再清理过期文件；失败时保留数据供下次重试。
    if let Err(error) = image_review::retire_pending(state).await {
        tracing::warn!(%error, "转换历史图片审批待重试");
        return;
    }
    // ⓪ 僵尸 publishing 兜底:DELETE/restore 因 DB 写失败未完成时,记录会永远停在
    // publishing(按钮恒回"已在发布中",TTL 清理又只认 pending)。超过 TTL+24h 的
    // publishing 不可能仍在途,恢复为原审批状态交给下面的正常清理/重试。
    {
        let db = state.db.lock().await;
        let zombie_cutoff = now_secs() - PENDING_TTL_SECS - 24 * 3600;
        let _ = db.execute(
            "UPDATE pending SET state='pending' WHERE state='publishing' AND created_at > 0 AND created_at < ?1",
            [zombie_cutoff],
        );
        let _ = db.execute(
            "UPDATE pending SET state='similar' WHERE state='similar_publishing' AND created_at > 0 AND created_at < ?1",
            [zombie_cutoff],
        );
    }
    // ⓪-b 只保留最近一个 available 动作，并让过期丢弃释放文件。restoring 由正在
    // 执行的 /undo 持有，不能在此清理。
    let undo_cutoff = now_secs() - UNDO_TTL_SECS;
    let stale_undo_files: Vec<String> = {
        let db = state.db.lock().await;
        let newest: Option<i64> = db
            .query_row(
                "SELECT MAX(id) FROM review_actions WHERE state='available'",
                [],
                |r| r.get(0),
            )
            .unwrap_or(None);
        let mut out = Vec::new();
        if let Ok(mut stmt) = db.prepare(
            "SELECT files FROM review_actions
             WHERE state='available'
               AND (acted_at < ?1 OR id <> COALESCE(?2, -1))",
        ) {
            if let Ok(rows) = stmt.query_map(rusqlite::params![undo_cutoff, newest], |r| {
                r.get::<_, String>(0)
            }) {
                out.extend(rows.flatten());
            }
        }
        let _ = db.execute(
            "DELETE FROM review_actions
             WHERE state='available' AND (acted_at < ?1 OR id <> COALESCE(?2, -1))",
            rusqlite::params![undo_cutoff, newest],
        );
        out
    };
    for files_json in stale_undo_files {
        if let Ok(files) = serde_json::from_str::<Vec<String>>(&files_json) {
            let paths: Vec<PathBuf> = files.into_iter().map(PathBuf::from).collect();
            image_review::cleanup_unreferenced(state, &paths).await;
        }
    }
    // ① 超期 pending。
    let cutoff = now_secs() - PENDING_TTL_SECS;
    let expired: Vec<(i64, String, String)> = {
        let db = state.db.lock().await;
        let mut out = Vec::new();
        if let Ok(mut stmt) = db.prepare(
            // 只清未在发布中的审批：publishing 表示有发布任务在途,清了会与其互踩
            // (删其正在上传的文件、DELETE 其记录,失败后的 restore 变成空操作)。
            "SELECT token, files, msg_ids FROM pending
             WHERE created_at > 0 AND created_at < ?1 AND state IN ('pending','similar')",
        ) {
            if let Ok(rows) = stmt.query_map([cutoff], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                ))
            }) {
                out.extend(rows.flatten());
            }
        }
        out
    };
    for (token, files_json, msg_json) in &expired {
        if let Ok(ids) = serde_json::from_str::<Vec<i32>>(msg_json) {
            for mid in ids {
                let _ = state
                    .bot
                    .delete_message(state.review_chat.clone(), MessageId(mid))
                    .await;
            }
        }
        if let Ok(files) = serde_json::from_str::<Vec<String>>(files_json) {
            let paths: Vec<PathBuf> = files.into_iter().map(PathBuf::from).collect();
            cleanup(&paths);
        }
        let db = state.db.lock().await;
        // 没审批就过期的作品不算处理过,之后抓到的重复作品照常送审。
        // 指纹没删掉就留着 pending 行下次再清,否则这件作品会被当成丢弃过。
        if same_work::forget_pending(&db, *token).is_err() {
            continue;
        }
        let _ = db.execute("DELETE FROM pending WHERE token=?1", [*token]);
        let _ = remove_pending_candidate_reviews(&db, *token);
    }
    let _ = same_work::prune(&*state.db.lock().await);
    if !expired.is_empty() {
        tracing::info!(count = expired.len(), "清理超期 pending");
    }
    image_review::collect_retired(state).await;

    // ② 孤儿临时目录。先把 files JSON 收集成 owned(释放 db 锁),再在锁外解析。
    let file_jsons: Vec<String> = {
        let db = state.db.lock().await;
        let mut out = Vec::new();
        if let Ok(mut stmt) = db.prepare("SELECT files FROM pending") {
            if let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
                out.extend(rows.flatten());
            }
        }
        if let Ok(mut stmt) = db.prepare("SELECT files FROM review_actions") {
            if let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
                out.extend(rows.flatten());
            }
        }
        // Historical image undo may own originals after its pending row is retired.
        let session_paths = (|| -> rusqlite::Result<Vec<String>> {
            let mut stmt = db.prepare(
                "SELECT json_group_array(value) FROM image_review_sessions, json_each(payload, '$.originals')
                 UNION ALL SELECT json_group_array(value) FROM image_review_sessions, json_each(payload, '$.prepared')
                 UNION ALL SELECT json_group_array(json_extract(value, '$.path')) FROM image_review_sessions, json_each(payload, '$.old')",
            )?;
            let rows = stmt.query_map([], |r| r.get(0))?.collect();
            rows
        })();
        match session_paths {
            Ok(paths) => out.extend(paths),
            Err(error) => {
                tracing::warn!(%error, "无法确认历史图片恢复文件，跳过孤儿清理");
                return;
            }
        }
        out
    };
    let mut referenced: HashSet<PathBuf> = HashSet::new();
    for fj in file_jsons {
        if let Ok(files) = serde_json::from_str::<Vec<String>>(&fj) {
            for f in files {
                if let Some(parent) = PathBuf::from(&f).parent() {
                    referenced.insert(parent.to_path_buf());
                }
            }
        }
    }
    // 评论任务的目录也在用(其 pending 行已删,仅存于内存 map),同样不能清。
    {
        let comments = state.pending_comments.lock().await;
        for job in comments.values() {
            referenced.insert(job.temp_dir.clone());
        }
    }
    // 扫描/删除是同步 IO,整体移到 blocking 线程。
    let _ = tokio::task::spawn_blocking(move || {
        let Ok(rd) = std::fs::read_dir(crate::util::pending_root()) else {
            return;
        };
        let mut orphans = 0;
        for e in rd.flatten() {
            let p = e.path();
            let is_hanabi = p
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("hanabi_"));
            if !(is_hanabi && p.is_dir()) || referenced.contains(&p) {
                continue;
            }
            // 新目录避让:正在下载/正在发审批消息的作品目录此刻还没有 pending 记录
            // (记录要等消息全部发出后才 INSERT,大图组上传可达数分钟),按修改时间
            // 跳过近一小时内活跃的目录,防止误删在用文件。
            let fresh = e
                .metadata()
                .and_then(|m| m.modified())
                .ok()
                .and_then(|t| t.elapsed().ok())
                .is_some_and(|d| d.as_secs() < ORPHAN_MIN_AGE_SECS);
            if fresh {
                continue;
            }
            let _ = std::fs::remove_dir_all(&p);
            orphans += 1;
        }
        if orphans > 0 {
            tracing::info!(orphans, "清理孤儿临时目录");
        }
    })
    .await;
}

/// Join strips back into the picture, then drop solid-color and near-black filler pages;
/// duplicates are Vitrine's job. 同时返回保留页的指纹,供重复作品比对。
/// Vitrine 单文件上限(wrangler.jsonc 的 MAX_FILE_BYTES)。超过的图进不了图库,
/// 直接丢弃,不送审也不发频道。
const GALLERY_MAX_FILE_BYTES: u64 = 50 * 1024 * 1024;

fn within_gallery_file_limit(path: &std::path::Path) -> bool {
    // 读不到大小时放行,交给后面的解码报错。
    let bytes = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
    if bytes > GALLERY_MAX_FILE_BYTES {
        tracing::info!(path = %path.display(), bytes, "丢弃超过图库单文件上限的图片");
        return false;
    }
    true
}

async fn non_solid_images(files: &[PathBuf]) -> Result<(Vec<PathBuf>, Vec<same_work::PagePrint>)> {
    let files = files.to_vec();
    tokio::task::spawn_blocking(move || {
        let (files, posted): (Vec<_>, Vec<_>) = crate::stitch::stitch_files(&files)
            .into_iter()
            .filter(|(path, _)| within_gallery_file_limit(path))
            .unzip();
        let fingerprints = files
            .par_iter()
            .zip(&posted)
            .map(|(path, posted)| {
                let mut fingerprint = inspect_image(path)?;
                // 拼接图按切片原文件计字节,与另一平台的整图比画质时不因无损重编码虚高。
                fingerprint.bytes = posted.unwrap_or(fingerprint.bytes);
                Ok(fingerprint)
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(files
            .into_iter()
            .zip(fingerprints)
            .filter_map(|(file, fingerprint)| {
                if fingerprint.solid_color {
                    tracing::info!(path = %file.display(), "跳过纯色图片");
                    return None;
                }
                Some((file, same_work::PagePrint::from(&fingerprint)))
            })
            .unzip())
    })
    .await?
}

enum TwinAction {
    Review,
    Skip,
    /// 另一份已发布且画质更低:直接发布新的并撤掉它。
    Replace(same_work::Twin),
}

/// 撤掉一条仍待审的审批:删卡片、文件和记录,不记入 /undo。已在发布中的返回 false。
async fn drop_pending_card(state: &Arc<ReviewState>, token: i64) -> Result<bool> {
    let row: Option<(String, String)> = {
        let db = state.db.lock().await;
        let tx = db.unchecked_transaction()?;
        let row = tx
            .query_row(
                "SELECT files, msg_ids FROM pending WHERE token=?1 AND state='pending'",
                [token],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if row.is_some() {
            same_work::forget_pending(&tx, token)?;
            tx.execute("DELETE FROM pending WHERE token=?1", [token])?;
            remove_pending_candidate_reviews(&tx, token)?;
        }
        tx.commit()?;
        row
    };
    let Some((files_json, msg_json)) = row else {
        return Ok(false);
    };
    let ids: Vec<MessageId> = serde_json::from_str::<Vec<i32>>(&msg_json)
        .unwrap_or_default()
        .into_iter()
        .map(MessageId)
        .collect();
    cleanup_review_messages(state, &ids).await;
    let files: Vec<PathBuf> = serde_json::from_str::<Vec<String>>(&files_json)
        .unwrap_or_default()
        .into_iter()
        .map(PathBuf::from)
        .collect();
    cleanup(&files);
    Ok(true)
}

fn album_caption(n: usize, caption: &str) -> String {
    format!("【待审 · 共 {n} 张】\n{caption}")
}

fn control_text(n: usize) -> String {
    format!("👆 上面 {n} 张,请审批")
}

/// `pickable`:多图作品才显示「删除部分图片」。
fn review_keyboard(token: i64, pickable: bool, has_gallery: bool) -> InlineKeyboardMarkup {
    let mut publish = vec![InlineKeyboardButton::callback(
        "✅ 发送到频道",
        format!("ok:{token}"),
    )];
    if has_gallery {
        publish.push(InlineKeyboardButton::callback(
            "📦 发送并入库",
            format!("ok_lib:{token}"),
        ));
    }
    let mut rows = vec![
        publish,
        vec![
            InlineKeyboardButton::callback("❌ 丢弃", format!("no:{token}")),
            InlineKeyboardButton::callback("🚫 排除作者", format!("block:{token}")),
        ],
    ];
    if pickable {
        rows.push(vec![InlineKeyboardButton::callback(
            "🗑 删除部分图片",
            format!("pg:open:{token}"),
        )]);
    }
    InlineKeyboardMarkup::new(rows)
}

#[async_trait]
impl Sink for TelegramSink {
    async fn deliver(&self, item: &MediaItem, files: &[PathBuf]) -> Result<()> {
        self.deliver_for_review(item, files, true).await
    }
}

struct PendingWork {
    files: Vec<PathBuf>,
    caption: String,
    msg_ids: Vec<i32>,
    originals: Vec<PathBuf>,
    is_r18: bool,
    item_meta: String,
}

struct FinishOutcome {
    archive_failed: bool,
}

fn decode_pending(row: PendingRow) -> Result<PendingWork> {
    let (files_json, caption, msg_json, originals_json, is_r18, item_meta) = row;
    let files = serde_json::from_str::<Vec<String>>(&files_json)?
        .into_iter()
        .map(PathBuf::from)
        .collect();
    let originals = serde_json::from_str::<Vec<String>>(&originals_json)
        .unwrap_or_default()
        .into_iter()
        .map(PathBuf::from)
        .collect();
    let msg_ids = serde_json::from_str(&msg_json)?;
    Ok(PendingWork {
        files,
        caption,
        msg_ids,
        originals,
        is_r18,
        item_meta,
    })
}

/// 完成一条已抢占的审批。发布/解析失败会恢复为 pending，供按钮或下一次
/// `/approve` 重试；成功后删除 pending 记录并接续原图评论任务。
/// `archive=true` 时在发布成功后额外入库 Vitrine。相似图组由外层统一清理消息。
async fn finish_claimed(
    state: &Arc<ReviewState>,
    token: i64,
    row: PendingRow,
    publish: bool,
    archive: bool,
    delete_review_messages: bool,
) -> Result<FinishOutcome> {
    let action_row = row.clone();
    let work = match decode_pending(row) {
        Ok(work) => work,
        Err(e) => {
            let db = state.db.lock().await;
            let _ = restore_claimed_pending(&db, token);
            return Err(e);
        }
    };
    let archive_staged = if publish && archive {
        stage_pending_archive(state, &work)
    } else {
        None
    };
    let mut sent: Vec<MessageId> = Vec::new();
    let mut publication_builder = TelegramPublicationBuilder::default();
    let mut activate_on_first = || {
        if archive_staged.is_some() {
            activate_pending_archive(state, &work);
        }
    };
    let send_result = if publish {
        send_group(
            &state.bot,
            &state.publish_channel,
            &work.files,
            &work.caption,
            work.is_r18, // 结构化字段决定剧透遮罩,不再从 caption 文本反推
            &mut sent,
            &mut publication_builder,
            &mut activate_on_first,
        )
        .await
    } else {
        Ok(())
    };
    let publication = if sent.is_empty() {
        None
    } else {
        Some(publication_builder.finish(send_result.is_ok())?)
    };
    let first_id = publication
        .as_ref()
        .and_then(|captured| captured.message_ids.first().copied())
        .map(MessageId);
    if let Some(captured) = &publication {
        tracing::debug!(
            chat_id = captured.chat_id,
            messages = captured.message_ids.len(),
            publish_state = ?captured.publish_state,
            "captured channel publication"
        );
    }
    if let Err(e) = send_result {
        if first_id.is_none() {
            if archive_staged.is_some() {
                resolve_pending_archive(state, &work);
            }
            // 一张都没发出:恢复 pending,原审批按钮/下次 /approve 可安全重试。
            let restore = {
                let db = state.db.lock().await;
                restore_claimed_pending(&db, token)
            };
            if let Err(restore_error) = restore {
                tracing::error!(error = %restore_error, token, "审批发布失败后恢复待审状态失败");
            }
            return Err(e);
        }
        // 部分批次已进频道:恢复重试会从第一批重发造成频道重复,按已发布收尾并转人工。
        tracing::warn!(error = %e, token, "发布部分成功,后续批次失败,按已发布收尾");
        let _ = state
            .bot
            .send_message(
                state.review_chat.clone(),
                "⚠️ 该条仅部分图片发布成功(后续批次失败),已按已发布处理;请检查频道帖,必要时手动补发缺图",
            )
        .await;
    }

    // 频道帖已发出就删审批卡，不等入库和登记；丢弃仍在登记成功后删。
    let review_ids: Vec<MessageId> = work.msg_ids.iter().copied().map(MessageId).collect();
    if delete_review_messages && publish {
        cleanup_review_messages(state, &review_ids).await;
    }

    // 频道帖发出后立即登记评论任务。Telegram 通常会在约 1 秒内把频道帖
    // auto-forward 到讨论组。审批发布的原目录由 review_actions 持有，评论任务不得删除。
    if publish {
        if let Some(mid) = first_id {
            if !work.originals.is_empty() {
                register_comment(state, mid.0, &work.originals, true).await;
            }
        }
    }

    // 发布成功(或至少部分成功)且需要入库
    let mut archive_failed = false;
    let gallery_publication = publication.as_ref().map(to_gallery_publication);
    if publish && first_id.is_some() && archive {
        match archive_pending_work(
            state,
            &work,
            archive_staged.as_ref(),
            gallery_publication.as_ref(),
        )
        .await
        {
            Ok(()) => {
                if archive_staged.is_some() {
                    resolve_pending_archive(state, &work);
                }
            }
            Err(e) => {
                archive_failed = true;
                let queued = queue_pending_archive(state, &work, &e, gallery_publication.clone());
                tracing::warn!(error = %e, token, queued, "审批发布后图库入库失败");
                let suffix = if queued && e.is_retryable() {
                    "；已加入自动补偿队列"
                } else if queued {
                    "；已保留持久副本并停止自动重试，请人工检查"
                } else {
                    "；补偿队列登记失败，请人工处理"
                };
                let _ = state
                    .bot
                    .send_message(
                        state.review_chat.clone(),
                        format!("⚠️ 频道已发,但图库入库失败: {e}{suffix}"),
                    )
                    .await;
            }
        }
    }

    // 记下审批结果,之后抓到重复的作品时据此取舍。须在删 pending 行之前:
    // 两者之间若无待审行也无发布记录,同作品会被当成已丢弃。
    if let Ok(item) = serde_json::from_str::<MediaItem>(&work.item_meta) {
        let db = state.db.lock().await;
        if let Err(error) =
            same_work::set_outcome(&db, &item, gallery_publication.as_ref(), publish && archive)
        {
            tracing::warn!(%error, token, "记录同作品审批结果失败");
        }
    }
    // pending 删除与“最近一次动作”登记放在同一事务。丢弃和发布都保留完整行与文件，
    // 让 /undo 能撤回上一步并重新生成审批卡片。
    let action = if !publish {
        "discard"
    } else if archive && !archive_failed {
        "publish_archive"
    } else {
        "publish"
    };
    let replaced_files = {
        let mut db = state.db.lock().await;
        complete_and_record_action(
            &mut db,
            token,
            action,
            Some(&action_row),
            gallery_publication.as_ref(),
        )
    };
    let replaced_files = match replaced_files {
        Ok(paths) => paths,
        Err(e) => {
            if !publish {
                let db = state.db.lock().await;
                let _ = restore_claimed_pending(&db, token);
            }
            return Err(e).context("登记最近审批动作失败");
        }
    };
    if delete_review_messages && !publish {
        cleanup_review_messages(state, &review_ids).await;
    }
    // 新动作覆盖旧的可撤销记录后，旧文件不再有恢复价值；事务提交后再清理。
    for paths in replaced_files {
        image_review::cleanup_unreferenced(state, &paths).await;
    }
    // 当前动作的文件由 review_actions 持有，评论任务不得删掉可撤回目录。
    Ok(FinishOutcome { archive_failed })
}

async fn archive_pending_work(
    state: &Arc<ReviewState>,
    work: &PendingWork,
    staged: Option<&QueuedGalleryWork>,
    publication: Option<&GalleryPublication>,
) -> std::result::Result<(), GalleryIngestError> {
    let gallery = state
        .gallery
        .as_ref()
        .ok_or_else(|| GalleryIngestError::permanent("图库未配置"))?;
    let item: MediaItem = serde_json::from_str(&work.item_meta).map_err(|error| {
        GalleryIngestError::permanent(format!(
            "pending item_meta 无法解析为 MediaItem(旧审批请丢弃重抓): {error}"
        ))
    })?;
    persist_gallery_publication(
        state.gallery_outbox.as_ref(),
        item.source.as_str(),
        &item.source_id,
        publication,
    );
    // staging 是独立持久副本，不受 pending/评论临时目录清理影响。
    let paths = staged.map_or_else(
        || {
            if !work.originals.is_empty() {
                work.originals.as_slice()
            } else {
                work.files.as_slice()
            }
        },
        |queued| queued.files.as_slice(),
    );
    gallery.ingest(&item, paths, publication).await
}

fn pending_archive_item_paths(work: &PendingWork) -> Option<(MediaItem, &[PathBuf])> {
    let item = serde_json::from_str::<MediaItem>(&work.item_meta).ok()?;
    let paths = if !work.originals.is_empty() {
        work.originals.as_slice()
    } else {
        work.files.as_slice()
    };
    Some((item, paths))
}

fn stage_pending_archive(state: &ReviewState, work: &PendingWork) -> Option<QueuedGalleryWork> {
    let (item, paths) = pending_archive_item_paths(work)?;
    stage_gallery_work(state.gallery_outbox.as_ref(), &item, paths)
}

fn queue_pending_archive(
    state: &ReviewState,
    work: &PendingWork,
    error: &GalleryIngestError,
    publication: Option<GalleryPublication>,
) -> bool {
    let (Some(outbox), Ok(item)) = (
        state.gallery_outbox.as_ref(),
        serde_json::from_str::<MediaItem>(&work.item_meta),
    ) else {
        return false;
    };
    let paths = if !work.originals.is_empty() {
        work.originals.as_slice()
    } else {
        work.files.as_slice()
    };
    enqueue_gallery_failure(Some(outbox), &item, paths, error, publication)
}

fn activate_pending_archive(state: &ReviewState, work: &PendingWork) {
    let Ok(item) = serde_json::from_str::<MediaItem>(&work.item_meta) else {
        return;
    };
    activate_gallery_staging(
        state.gallery_outbox.as_ref(),
        item.source.as_str(),
        &item.source_id,
    );
}

fn resolve_pending_archive(state: &ReviewState, work: &PendingWork) {
    let Ok(item) = serde_json::from_str::<MediaItem>(&work.item_meta) else {
        return;
    };
    resolve_gallery_staging(
        state.gallery_outbox.as_ref(),
        item.source.as_str(),
        &item.source_id,
    );
}

fn persist_gallery_publication(
    outbox: Option<&GalleryOutbox>,
    source_kind: &str,
    source_id: &str,
    publication: Option<&GalleryPublication>,
) {
    let (Some(outbox), Some(publication)) = (outbox, publication) else {
        return;
    };
    if let Err(error) = outbox.set_publication(source_kind, source_id, publication) {
        tracing::warn!(
            source = source_kind,
            id = source_id,
            error = %error,
            "保存图库 publication 映射失败"
        );
    }
}

async fn delete_undo_telegram_messages(bot: &Bot, publication: &GalleryPublication) -> Result<()> {
    let chat = ChatId(publication.chat_id);
    for message_id in &publication.message_ids {
        match tg_retry(|| bot.delete_message(chat, MessageId(*message_id))).await {
            Ok(_) => {}
            Err(error) if is_idempotent_delete_error(&error.to_string()) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn cancel_undone_gallery_outbox(state: &ReviewState, item: &MediaItem) {
    let Some(outbox) = state.gallery_outbox.as_ref() else {
        return;
    };
    match outbox.cancel_retries(item.source.as_str(), &item.source_id) {
        Ok(true) => tracing::info!(
            source = item.source.as_str(),
            id = %item.source_id,
            "已停止该作品的图库补偿队列"
        ),
        Ok(false) => {}
        Err(error) => tracing::warn!(
            source = item.source.as_str(),
            id = %item.source_id,
            error = %error,
            "停止图库补偿队列失败"
        ),
    }
}

async fn retract_undone_gallery(
    state: &ReviewState,
    action_id: i64,
    item: &MediaItem,
) -> Result<()> {
    let Some(gallery) = state.gallery.as_ref() else {
        tracing::warn!(action_id, "图库未配置，跳过撤回入库");
        return Ok(());
    };
    let work_id = format!("{}:{}", item.source.as_str(), item.source_id);
    gallery
        .retract_work(&format!("hanabi-undo-{action_id}"), &work_id)
        .await
        .map_err(anyhow::Error::from)
}

fn to_gallery_publication(publication: &TelegramPublication) -> GalleryPublication {
    GalleryPublication {
        chat_id: publication.chat_id,
        message_ids: publication.message_ids.clone(),
        publish_state: match publication.publish_state {
            PublicationState::Full => GalleryPublishState::Full,
            PublicationState::Partial => GalleryPublishState::Partial,
        },
    }
}

fn enqueue_gallery_failure(
    outbox: Option<&GalleryOutbox>,
    item: &MediaItem,
    paths: &[PathBuf],
    error: &GalleryIngestError,
    publication: Option<GalleryPublication>,
) -> bool {
    let Some(outbox) = outbox else {
        return false;
    };
    match outbox.enqueue_classified(
        item,
        paths,
        &error.to_string(),
        error.is_retryable(),
        publication,
    ) {
        Ok(_) => true,
        Err(queue_error) => {
            tracing::error!(
                source = item.source.as_str(),
                id = %item.source_id,
                error = %queue_error,
                "图库补偿队列登记失败"
            );
            false
        }
    }
}

fn stage_gallery_work(
    outbox: Option<&GalleryOutbox>,
    item: &MediaItem,
    paths: &[PathBuf],
) -> Option<QueuedGalleryWork> {
    let outbox = outbox?;
    match outbox.stage(item, paths) {
        Ok(queued) => Some(queued),
        Err(error) => {
            tracing::error!(
                source = item.source.as_str(),
                id = %item.source_id,
                error = %error,
                "图库补偿 staging 登记失败"
            );
            None
        }
    }
}

fn activate_gallery_staging(outbox: Option<&GalleryOutbox>, source_kind: &str, source_id: &str) {
    let Some(outbox) = outbox else {
        return;
    };
    match outbox.activate(source_kind, source_id) {
        Ok(true) => {}
        Ok(false) => tracing::warn!(
            source = source_kind,
            id = source_id,
            "频道已发布但图库补偿 staging 未激活"
        ),
        Err(error) => tracing::error!(
            source = source_kind,
            id = source_id,
            error = %error,
            "频道已发布但激活图库补偿 staging 失败"
        ),
    }
}

fn resolve_gallery_staging(outbox: Option<&GalleryOutbox>, source_kind: &str, source_id: &str) {
    let Some(outbox) = outbox else {
        return;
    };
    if let Err(error) = outbox.resolve_without_retry(source_kind, source_id) {
        tracing::warn!(
            source = source_kind,
            id = source_id,
            error = %error,
            "初次图库入库成功但清理补偿 staging 失败"
        );
    }
}

/// 顺序处理 `/approve` 或 `/approve_archive` 原子抢占到的全部记录。顺序发送避免
/// 瞬间把大量图组并发压给 Telegram；单条失败不阻断后续项，失败记录恢复为 pending。
async fn publish_all_claimed(
    state: Arc<ReviewState>,
    claimed: Vec<(i64, PendingRow)>,
    archive: bool,
) {
    let _guard = state.review_gate.lock().await;
    let total = claimed.len();
    let mut succeeded = 0usize;
    let mut archive_failed = 0usize;
    for (token, row) in claimed {
        match finish_claimed(&state, token, row, true, archive, true).await {
            Ok(outcome) => {
                succeeded += 1;
                if outcome.archive_failed {
                    archive_failed += 1;
                }
            }
            Err(e) => tracing::warn!(error = %e, token, "一键批准中的单条发布失败"),
        }
    }
    let failed = total - succeeded;
    let summary = if archive && failed == 0 && archive_failed == 0 {
        format!("✅ 一键批准并入库完成：已发布并入库 {succeeded} 条")
    } else if archive {
        format!(
            "⚠️ 一键批准并入库完成：发布成功 {succeeded} 条，发布失败 {failed} 条，入库失败 {archive_failed} 条；发布失败项仍保留待审，可再次 /approve_archive"
        )
    } else if failed == 0 {
        format!("✅ 一键批准完成：已发布 {succeeded} 条")
    } else {
        format!("⚠️ 一键批准完成：成功 {succeeded} 条，失败 {failed} 条；失败项仍保留待审，可再次 /approve")
    };
    let _ = state
        .bot
        .send_message(state.review_chat.clone(), summary)
        .await;
}

/// callback 轮询:监听按钮点击与 `/` 命令/链接。批准 → 发频道 + 删私聊整组;
/// 拒绝 → 删私聊整组。失败(如限流)保留 pending 供重点。与抓取循环并发运行。
///
/// 长轮询(timeout=25):get_updates 挂起等待事件,有按钮/命令立即返回 → 即时响应,
/// 没有空轮询的固定延迟。直连 Telegram 时用此;经代理若被掐断会走 Err 分支重试。
pub async fn run_review_loop(
    state: Arc<ReviewState>,
    trigger: tokio::sync::mpsc::Sender<()>,
    link: tokio::sync::mpsc::Sender<LinkJob>,
) {
    // 补偿线程只消费 gallery_outbox，不触碰 Telegram 发布和 pushed 去重。
    if let (Some(outbox), Some(gallery)) = (state.gallery_outbox.clone(), state.gallery.clone()) {
        tokio::spawn(crate::gallery_outbox::run_retry_loop(outbox, gallery));
    }
    // 启动先清一次超期/孤儿(顺手清掉旧版本遗留的临时图)。
    cleanup_stale(&state).await;
    if let Err(e) = state
        .bot
        .set_my_commands(command_menu(state.gallery.is_some()))
        .await
    {
        tracing::warn!(error = %e, "注册 Telegram 命令菜单失败");
    }
    let mut last_cleanup = now_secs();
    const CLEANUP_INTERVAL_SECS: i64 = 6 * 3600;

    let mut offset: i32 = 0;
    loop {
        // 周期清理:常驻不重启实例也能清过期 pending 与孤儿临时目录。
        if cleanup_due(last_cleanup, now_secs(), CLEANUP_INTERVAL_SECS) {
            cleanup_stale(&state).await;
            last_cleanup = now_secs();
        }
        // 兜底:清理超时仍未等到 auto-forward 的评论任务(频道没绑讨论组/转发丢失)。
        sweep_expired_comments(&state).await;
        let updates = match poll_updates(&state.bot, offset, GET_UPDATES_DEADLINE).await {
            Some(updates) => updates,
            None => {
                tracing::warn!("get_updates 超过 40 秒无响应,放弃该连接后重新拉取");
                continue;
            }
        };
        match updates {
            Ok(list) => {
                for u in list {
                    offset = u.id.0 as i32 + 1;
                    match u.kind {
                        UpdateKind::CallbackQuery(q) => {
                            if let Err(e) = handle_callback(&state, q).await {
                                tracing::warn!(error = %e, "处理审批回调失败");
                            }
                        }
                        UpdateKind::Message(msg) => {
                            // 讨论组里的频道帖 auto-forward → 投递原图到评论区,不当命令处理。
                            if let Some(chan_msg_id) =
                                match_auto_forward(&msg, &state.publish_channel)
                            {
                                // 原图上传(几十 MB、分批、限流可再等数十秒)移出轮询
                                // 循环:内联 await 会让按钮 3 秒内无法应答,阻塞超
                                // 120s 时 sweep 还会把未消费的评论任务清掉。
                                let st = state.clone();
                                tokio::spawn(async move {
                                    deliver_comment(&st, &msg, chan_msg_id).await;
                                });
                            } else if let Err(e) =
                                handle_command(&state, &msg, &trigger, &link).await
                            {
                                tracing::warn!(error = %e, "处理命令失败");
                            }
                        }
                        _ => {}
                    }
                }
            }
            Err(e) => {
                let s = e.to_string();
                if s.contains("Conflict") || s.contains("terminated by other") {
                    tracing::error!("检测到另一个 bot 实例在抢 getUpdates,请确保只运行一个 hanabi");
                } else {
                    tracing::warn!(error = %e, "get_updates 失败");
                }
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
            }
        }
    }
}

/// 处理 `/` 命令(仅文本消息)。**仅响应审批私聊本人**(owner),陌生人忽略。
/// /run 触发抓取；/approve 批准全部剩余待审；/approve_archive 批准并入库；
/// /undo 撤销最近一次审批动作并重新生成审批卡片；
/// /status /ping /help 即时回复；
/// 非命令的 Pixiv/X/抖音链接交链接任务处理(单图直发频道,多图送审)。
async fn handle_command(
    state: &Arc<ReviewState>,
    msg: &Message,
    trigger: &tokio::sync::mpsc::Sender<()>,
    link: &tokio::sync::mpsc::Sender<LinkJob>,
) -> Result<()> {
    // 权限校验:只有审批私聊本人能发命令/链接,其他人一律忽略。
    if msg.chat.id.0 != state.owner {
        return Ok(());
    }

    let text = msg.text().unwrap_or("").trim();
    // 非命令:识别 Pixiv/X/抖音作品链接 → 交链接任务处理(单图直发频道,多图送审)。
    // 记下用户链接消息 id 与"抓取中"提示 id,处理成功后一并删除,保持私聊干净。
    if !text.starts_with('/') {
        for url in extract_supported_urls(text) {
            let notice = state
                .bot
                .send_message(msg.chat.id, "🔗 收到链接,抓取中…")
                .await?;
            // try_send:与 /run 同理,抓取执行期间主循环不消费 link_rx(容量 16),
            // 阻塞式 send 在通道满时会把整个 review loop 挂死。
            if let Err(rejected) = link.try_send(LinkJob {
                url,
                user_msg_id: msg.id.0,
                notice_msg_id: notice.id.0,
            }) {
                let job = rejected.into_inner();
                let _ = state
                    .bot
                    .edit_message_text(
                        msg.chat.id,
                        notice.id,
                        format!("⏳ 链接队列已满,请稍后重发这个链接\n原链接: {}", job.url),
                    )
                    .await;
            }
        }
        return Ok(());
    }
    let cmd = text.split_whitespace().next().unwrap_or("");
    let cmd = cmd.split('@').next().unwrap_or(cmd);
    if cmd == "/douyin" && state.owner > 0 {
        return douyin_monitor::send(state).await;
    }
    if cmd == "/blocked" && state.owner > 0 {
        return blocked_authors::send(state).await;
    }
    if cmd == "/undo" {
        let publishing = {
            let db = state.db.lock().await;
            db.query_row("SELECT EXISTS(SELECT 1 FROM pending WHERE state IN ('publishing','similar_publishing'))",[],|r|r.get::<_,bool>(0))?
        };
        if publishing {
            state
                .bot
                .send_message(msg.chat.id, "⏳ 已接收的审批正在处理，完成后再发 /undo")
                .await?;
            return Ok(());
        }
        let Ok(_guard) = state.review_gate.try_lock() else {
            state
                .bot
                .send_message(msg.chat.id, "⏳ 审批操作正在处理，完成后再发 /undo")
                .await?;
            return Ok(());
        };
        let claim = {
            let mut db = state.db.lock().await;
            claim_latest_undo(&mut db)?
        };
        match claim {
            UndoClaim::Empty => {
                state
                    .bot
                    .send_message(msg.chat.id, "ℹ️ 当前没有可撤销的审批动作")
                    .await?;
            }
            UndoClaim::Irreversible(action) => {
                let label = match action.as_str() {
                    "publish_archive" => "发送并入库",
                    "publish" => "发送到频道",
                    _ => "已完成操作",
                };
                state
                    .bot
                    .send_message(
                        msg.chat.id,
                        format!(
                            "ℹ️ 最近一次动作是“{label}”，没有可恢复的本地文件；无法撤回这次操作"
                        ),
                    )
                    .await?;
            }
            UndoClaim::Claimed(action) => {
                if action.action == "image_review" || action.action == "image_delete" {
                    let result = if action.action == "image_delete" {
                        image_review::undo_delete(state, &action).await
                    } else {
                        image_review::undo(state, &action).await
                    };
                    let db = state.db.lock().await;
                    let reply = match result {
                        Ok(()) => {
                            finish_undo(&db, action.id)?;
                            "↩️ 已撤销最近一次图片操作，审批状态已恢复".to_string()
                        }
                        Err(error) => {
                            restore_undo(&db, action.id)?;
                            format!("⚠️ 撤销未完成，记录已保留，可重试 /undo：{error}")
                        }
                    };
                    drop(db);
                    state.bot.send_message(msg.chat.id, reply).await?;
                    return Ok(());
                }
                let action_id = action.id;
                let action_kind = action.action.clone();
                let publication = decode_undo_publication(&action.publication);
                let decoded = decode_pending(action.row);
                let result: Result<()> = async {
                    let work = decoded?;
                    let item: MediaItem = serde_json::from_str(&work.item_meta)
                        .context("最近审批记录的作品元数据无效")?;
                    let originals = if work.originals.is_empty() {
                        work.files
                    } else {
                        work.originals
                    };
                    if originals.is_empty() || originals.iter().any(|p| !p.is_file()) {
                        anyhow::bail!("最近审批记录的图片文件已过期");
                    }
                    if let Some(publication) = &publication {
                        if let Some(first) = publication.message_ids.first() {
                            let _ = state.pending_comments.lock().await.remove(first);
                        }
                        delete_undo_telegram_messages(&state.bot, publication).await?;
                    }
                    if action_kind != "discard" {
                        cancel_undone_gallery_outbox(state, &item);
                        retract_undone_gallery(state, action_id, &item).await?;
                    }
                    TelegramSink {
                        state: state.clone(),
                    }
                    .deliver_for_review(&item, &originals, false)
                    .await
                }
                .await;
                match result {
                    Ok(()) => {
                        let removed = {
                            let db = state.db.lock().await;
                            finish_undo(&db, action_id)?
                        };
                        if removed != 1 {
                            tracing::error!(action_id, "撤销成功后清理动作记录失败");
                        }
                        let done = match action_kind.as_str() {
                            "publish_archive" => "已撤回最近一次发送并入库，审批卡片已恢复",
                            "publish" => "已撤回最近一次发送到频道，审批卡片已恢复",
                            _ => "已撤销最近一次丢弃，审批卡片已恢复",
                        };
                        state
                            .bot
                            .send_message(msg.chat.id, format!("↩️ {done}"))
                            .await?;
                    }
                    Err(e) => {
                        let db = state.db.lock().await;
                        let _ = restore_undo(&db, action_id);
                        drop(db);
                        tracing::warn!(error = %e, action_id, "撤销最近审批动作失败");
                        state
                            .bot
                            .send_message(
                                msg.chat.id,
                                format!("⚠️ 撤销失败，记录已保留可重试：{e}"),
                            )
                            .await?;
                    }
                }
            }
        }
        return Ok(());
    }
    if cmd == "/approve" || cmd == "/approve_archive" {
        let needs_recovery = {
            let db = state.db.lock().await;
            image_review::needs_recovery(&db)?
        };
        if needs_recovery {
            state
                .bot
                .send_message(
                    msg.chat.id,
                    "上一张旧图尚未恢复，请先 /undo；恢复记录已保留",
                )
                .await?;
            return Ok(());
        }
        let archive = cmd == "/approve_archive";
        if archive && state.gallery.is_none() {
            state
                .bot
                .send_message(msg.chat.id, "⚠️ 图库未配置，未执行一键批准并入库")
                .await?;
            return Ok(());
        }
        let claimed = {
            let mut db = state.db.lock().await;
            claim_all_pending(&mut db)?
        };
        if claimed.is_empty() {
            state
                .bot
                .send_message(msg.chat.id, "✅ 当前没有剩余待审项")
                .await?;
        } else {
            let count = claimed.len();
            let tokens: Vec<i64> = claimed.iter().map(|(t, _)| *t).collect();
            let task_state = state.clone();
            tokio::spawn(async move {
                // JoinError 兜底:批量任务 panic 时把仍卡在 publishing 的记录恢复为
                // pending(restore 的条件 UPDATE 保证已完成/已恢复的不受影响)。
                let inner = tokio::spawn(publish_all_claimed(task_state.clone(), claimed, archive));
                if let Err(join_err) = inner.await {
                    tracing::error!(error = %join_err, "一键批准任务异常退出,恢复未完成项为待审");
                    let db = task_state.db.lock().await;
                    for t in tokens {
                        let _ = restore_pending(&db, t);
                    }
                }
            });
            state
                .bot
                .send_message(
                    msg.chat.id,
                    if archive {
                        format!("⏳ 正在一键批准、发布并入库 {count} 条…")
                    } else {
                        format!("⏳ 正在一键批准并发布 {count} 条…")
                    },
                )
                .await?;
        }
        return Ok(());
    }
    let reply: String = match cmd {
        // try_send:通道满(容量 8)时阻塞式 send 会把整个 review loop 挂死在这里
        // (抓取执行期间主循环不消费 trigger),按钮/命令全部无响应。
        "/run" => match trigger.try_send(()) {
            Ok(()) => "🚀 开始手动抓取一轮,有命中会发审批消息过来".to_string(),
            Err(_) => "⏳ 抓取已在排队/进行中,请稍候".to_string(),
        },
        "/status" => {
            let count: i64 = {
                let db = state.db.lock().await;
                db.query_row("SELECT COUNT(*) FROM pending", [], |r| r.get(0))
                    .unwrap_or(0)
            };
            format!("✅ 运行中\n待审: {count} 条")
        }
        "/ping" => "pong 🏓".to_string(),
        "/help" => {
            let archive_help = if state.gallery.is_some() {
                "\n/approve_archive — 批准、发布并入库全部剩余待审"
            } else {
                ""
            };
            format!(
                "命令列表:\n/run — 立即抓取一轮\n/approve — 批准并发布全部剩余待审(仅频道,不入库){archive_help}\n/undo — 撤销最近一次审批动作并恢复审批卡片\n/douyin — 查看和删除抖音作者监控\n/blocked — 查看和解除已排除的作者\n/status — 待审数+运行状态\n/ping — 存活测试\n/help — 本帮助\n\n💡 审批按钮:✅ 发送到频道 / 📦 发送并入库 / ❌ 丢弃 / 🚫 排除作者(丢弃该作者全部待审，之后定时抓取不再送审)\n💡 多图作品可点 🗑 删除部分图片，按编号多选删掉不要的，再选发送或入库(删掉的图不能用 /undo 找回)\n💡 误点发送、入库或丢弃后立即发 /undo 可撤回上一步并恢复审批卡片\n💡 先逐条点 ❌ 丢弃不想推送的图片，再发 /approve 或 /approve_archive 一键处理其余图片\n💡 直接发 Pixiv/X/抖音作品链接 → 单图自动发布到频道(配置图库后同步入库)，多图先发审批卡片\n💡 发 Pixiv/X/抖音作者主页 → 先选抓取最新 20 个还是全部(最多 100 个)，再逐个送审\n💡 抖音作者名片还会自动订阅，之后随 Pixiv/X 定时抓取"
            )
        }
        _ => return Ok(()),
    };
    state.bot.send_message(msg.chat.id, reply).await?;
    Ok(())
}

/// 链接粒度:单作品(单图直发频道,多图送审) / 多作品(主页/榜单/list,逐个送审)。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LinkKind {
    Single,
    Multi,
}

/// 取 http(s) URL 的 host(小写)。无 scheme 或畸形返回 None。
fn url_host(url: &str) -> Option<String> {
    let rest = url
        .strip_prefix("https://")
        .or_else(|| url.strip_prefix("http://"))?;
    let host = rest.split(['/', '?', '#']).next().unwrap_or("");
    let host = host.split('@').next_back().unwrap_or(host); // 去掉 userinfo
    let host = host.split(':').next().unwrap_or(host); // 去掉端口
    if host.is_empty() {
        None
    } else {
        Some(host.to_lowercase())
    }
}

/// host 是否属于受支持站点(精确后缀匹配, 防 evil.com/pixiv.net 子串伪装)。
fn supported_host(url: &str) -> bool {
    matches!(url_host(url), Some(h)
        if h == "pixiv.net" || h.ends_with(".pixiv.net")
        || h == "x.com" || h.ends_with(".x.com")
        || h == "twitter.com" || h.ends_with(".twitter.com"))
}

/// 受支持站点的单/多作品分类;非受支持站点返回 None。
pub fn classify_link(url: &str) -> Option<LinkKind> {
    if !supported_host(url) {
        return None;
    }
    let is_single = url.contains("/artworks/") // pixiv 单作品
        || url.contains("/status/") // x/twitter 单推
        || url.contains("pixiv.net/i/"); // pixiv 短链单作品
    Some(if is_single {
        LinkKind::Single
    } else {
        LinkKind::Multi
    })
}

/// 从消息文本中提取受支持的不同作品链接(host 精确判定)。pixiv/x/抖音。
fn extract_supported_urls(text: &str) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    text.split_whitespace()
        .filter(|w| {
            w.starts_with("http")
                && (classify_link(w).is_some() || crate::source::douyin::is_douyin_url(w))
        })
        .filter(|w| seen.insert(*w))
        .map(|s| s.to_string())
        .collect()
}

async fn handle_callback(state: &Arc<ReviewState>, q: CallbackQuery) -> Result<()> {
    if q.data
        .as_deref()
        .is_some_and(|data| data.starts_with("dy:"))
    {
        return douyin_monitor::callback(state, q).await;
    }
    if q.data
        .as_deref()
        .is_some_and(|data| data.starts_with("bl:"))
    {
        return blocked_authors::callback(state, q).await;
    }
    // 权限校验:仅审批人本人可操作按钮(纵深防御,防 review_chat 被误配成可多人
    // 触达的会话时他人代批直发频道)。只在 owner 为正(私聊形态,chat_id==user_id,
    // 二者同值可比)时启用;owner 为负(群组 id)或 0(非数字降级形态)时用户 id
    // 与 owner 不可比,跳过以维持旧行为——群组形态的权限语义由部署者自担。
    if state.owner > 0 && q.from.id.0 as i64 != state.owner {
        let _ = state.bot.answer_callback_query(q.id).text("无权限").await;
        return Ok(());
    }
    let data = q.data.clone().unwrap_or_default();
    if let Some(rest) = data.strip_prefix("lim:") {
        let waiting = rest
            .split_once(':')
            .and_then(|(notice, limit)| Some((notice.parse::<i32>().ok()?, limit.parse().ok()?)))
            .filter(|(_, limit)| matches!(*limit, PROFILE_FEW | PROFILE_ALL))
            .and_then(|(notice, limit)| {
                Some((state.profile_limits.lock().unwrap().remove(&notice)?, limit))
            });
        let answer = if waiting.is_some_and(|(tx, limit)| tx.send(limit).is_ok()) {
            "开始抓取"
        } else {
            "该选项已失效,请重发链接"
        };
        let _ = state.bot.answer_callback_query(q.id).text(answer).await;
        return Ok(());
    }
    if data.starts_with("pg:") {
        return page_picker::callback(state, q).await;
    }
    let card = q.message.as_ref().map(|message| message.id());
    if data.starts_with("image:") || data.starts_with("similar:") {
        state
            .bot
            .answer_callback_query(q.id)
            .text("图片去重已移至图库 admin，请使用普通内容审批")
            .await?;
        return Ok(());
    }
    let (action, token_str) = data.split_once(':').unwrap_or(("", ""));
    let token: i64 = token_str.parse().unwrap_or(-1);

    if !matches!(action, "ok" | "ok_lib" | "no" | "block") {
        let _ = state
            .bot
            .answer_callback_query(q.id)
            .text("无效审批操作")
            .await;
        return Ok(());
    }

    // 先以条件 UPDATE 原子抢占 pending→publishing。同一 token 的第二次点击只能看到
    // Publishing，不会再启动一个 send_group。
    let claim = {
        let db = state.db.lock().await;
        claim_pending(&db, token)?
    };
    let row = match claim {
        PendingClaim::Claimed(row) => row,
        PendingClaim::Missing => {
            let _ = state
                .bot
                .answer_callback_query(q.id)
                .text("该条已失效")
                .await;
            return Ok(());
        }
        PendingClaim::Publishing => {
            let _ = state
                .bot
                .answer_callback_query(q.id)
                .text("⏳ 已在发布中…")
                .await;
            return Ok(());
        }
    };
    let publish = action == "ok" || action == "ok_lib";
    let archive = action == "ok_lib";
    let blocking = action == "block";
    // 排除作者 = 记入排除表 + 丢弃该作者全部待审。点中的这条按普通丢弃最后处理，/undo 能恢复它。
    let mut same_author = Vec::new();
    let mut answer = if archive {
        "⏳ 发布并入库中…".to_string()
    } else if publish {
        "⏳ 发布中…".to_string()
    } else {
        "❌ 已丢弃".to_string()
    };
    if blocking {
        match blocked_authors::block(state, &row.5, token).await {
            Ok(Some((item, tokens))) => {
                answer = format!(
                    "🚫 已排除 {}，丢弃 {} 条待审",
                    item.author.name,
                    tokens.len() + 1
                );
                same_author = tokens;
                tokio::spawn(blocked_authors::remove_from_source(state.clone(), item));
            }
            outcome => {
                {
                    let db = state.db.lock().await;
                    let _ = restore_pending(&db, token);
                }
                let _ = state
                    .bot
                    .answer_callback_query(q.id)
                    .text(if outcome.is_ok() {
                        "该作品缺少作者信息，无法排除"
                    } else {
                        "排除作者失败，请重试"
                    })
                    .await;
                return outcome.map(|_| ());
            }
        }
    }

    // 立即应答,停止按钮转圈(必须 3 秒内,否则 callback query 过期)。
    // 发图/删消息这些耗时操作放后台,不让你盯着转圈等上传。
    let _ = state.bot.answer_callback_query(q.id).text(answer).await;

    // 后台执行:批准→发频道(+可选入库);然后删私聊整组 + 清文件 + 删 pending。
    // 失败(如限流)恢复 pending,发提示可重试。内层再包一个 task 检查 JoinError:
    // finish_claimed panic 时该 token 会卡死在 publishing(按钮只回"已在发布中"、
    // /approve 也不选它,直到重启),此处兜底恢复为 pending。
    let state = state.clone();
    tokio::spawn(async move {
        // 审批串行执行，排队可能要等前面几条发完：先把按钮换成状态，点击立刻有反应。
        // 按钮保留原 callback，再点只会得到"已在发布中"。
        if let Some(card) = card {
            let busy = if archive {
                "⏳ 排队发布并入库…"
            } else if publish {
                "⏳ 排队发布…"
            } else if blocking {
                "⏳ 排除中…"
            } else {
                "⏳ 丢弃中…"
            };
            let _ = state
                .bot
                .edit_message_reply_markup(state.review_chat.clone(), card)
                .reply_markup(InlineKeyboardMarkup::new(vec![vec![
                    InlineKeyboardButton::callback(busy, data),
                ]]))
                .await;
        }
        let _guard = state.review_gate.lock().await;
        {
            let db = state.db.lock().await;
            if image_review::needs_recovery(&db).unwrap_or(true) {
                let _ = restore_pending(&db, token);
                drop(db);
                restore_review_card(&state, card, token).await;
                let _ = state
                    .bot
                    .send_message(
                        state.review_chat.clone(),
                        "上一张旧图尚未恢复，请先 /undo；这条待审已保留",
                    )
                    .await;
                return;
            }
        }
        let inner = tokio::spawn({
            let state = state.clone();
            async move {
                for other in same_author {
                    let claim = {
                        let db = state.db.lock().await;
                        claim_pending(&db, other)
                    };
                    // 失败的那条由 finish_claimed 恢复为待审，卡片原样保留，可再点。
                    if let Ok(PendingClaim::Claimed(other_row)) = claim {
                        if let Err(e) =
                            finish_claimed(&state, other, other_row, false, false, true).await
                        {
                            tracing::warn!(error = %e, token = other, "排除作者时丢弃同作者待审失败");
                        }
                    }
                }
                finish_claimed(&state, token, row, publish, archive, true).await
            }
        });
        match inner.await {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                tracing::warn!(error = %e, token, "审批操作失败,pending 保留可重试");
                restore_review_card(&state, card, token).await;
                if publish {
                    let _ = state
                        .bot
                        .send_message(
                            state.review_chat.clone(),
                            "⚠️ 发布未完成，这条审批已保留，可以直接重试",
                        )
                        .await;
                }
            }
            Err(join_err) => {
                tracing::error!(error = %join_err, token, "审批任务异常退出,恢复待审状态");
                {
                    let db = state.db.lock().await;
                    let _ = restore_pending(&db, token);
                }
                restore_review_card(&state, card, token).await;
            }
        }
    });
    Ok(())
}

/// 审批失败、记录已恢复为 pending 时把原按钮放回去，让这张卡可以直接重试。
async fn restore_review_card(state: &ReviewState, card: Option<MessageId>, token: i64) {
    let Some(card) = card else {
        return;
    };
    let (pending, pickable) = {
        let db = state.db.lock().await;
        let pending = db
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM pending WHERE token=?1 AND state='pending')",
                [token],
                |row| row.get::<_, bool>(0),
            )
            .unwrap_or(false);
        (pending, page_picker::available(&db, token))
    };
    if pending {
        let _ = state
            .bot
            .edit_message_reply_markup(state.review_chat.clone(), card)
            .reply_markup(review_keyboard(token, pickable, state.gallery.is_some()))
            .await;
    }
}

fn is_idempotent_delete_error(message: &str) -> bool {
    message
        .to_ascii_lowercase()
        .contains("message to delete not found")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn get_updates_on_a_silent_connection_gives_up_at_the_deadline() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/", listener.local_addr().unwrap());
        // Accept and hold connections without ever answering, like a dead upstream.
        std::thread::spawn(move || {
            let mut held = Vec::new();
            for stream in listener.incoming() {
                held.push(stream);
            }
        });
        let bot = Bot::new("123:test").set_api_url(reqwest::Url::parse(&base).unwrap());
        let started = std::time::Instant::now();
        let result = poll_updates(&bot, 0, std::time::Duration::from_millis(300)).await;
        assert!(result.is_none());
        assert!(started.elapsed() < std::time::Duration::from_secs(5));
    }

    fn read_mock_request(socket: &mut std::net::TcpStream) -> (String, Vec<u8>) {
        use std::io::Read;

        socket.set_nonblocking(false).unwrap();
        socket
            .set_read_timeout(Some(std::time::Duration::from_secs(5)))
            .unwrap();
        let mut raw = Vec::new();
        let mut buf = [0; 8192];
        let end = loop {
            let count = socket.read(&mut buf).unwrap();
            assert!(count > 0);
            raw.extend_from_slice(&buf[..count]);
            if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                break end + 4;
            }
        };
        let header = String::from_utf8_lossy(&raw[..end]);
        let route = header.lines().next().unwrap().to_string();
        let length = header
            .lines()
            .find_map(|line| {
                line.to_lowercase()
                    .strip_prefix("content-length:")
                    .and_then(|value| value.trim().parse::<usize>().ok())
            })
            .unwrap_or(0);
        let chunked = header.to_lowercase().contains("transfer-encoding: chunked");
        while raw.len() < end + length || (chunked && !raw[end..].ends_with(b"0\r\n\r\n")) {
            let count = socket.read(&mut buf).unwrap_or_else(|error| {
                panic!(
                    "mock request {route}: {error}; received={} header={end} content={length} chunked={chunked}",
                    raw.len()
                )
            });
            if count == 0 {
                break;
            }
            raw.extend_from_slice(&buf[..count]);
        }
        let mut body = raw[end..].to_vec();
        if chunked {
            body.clear();
            let mut chunks = &raw[end..];
            loop {
                let end = chunks.windows(2).position(|w| w == b"\r\n").unwrap();
                let length =
                    usize::from_str_radix(std::str::from_utf8(&chunks[..end]).unwrap(), 16)
                        .unwrap();
                if length == 0 {
                    break;
                }
                chunks = &chunks[end + 2..];
                body.extend_from_slice(&chunks[..length]);
                chunks = &chunks[length + 2..];
            }
        }
        (route, body)
    }

    type ReviewMockCalls = Arc<std::sync::Mutex<Vec<(String, Vec<u8>)>>>;

    fn review_mock() -> (
        String,
        Arc<std::sync::atomic::AtomicBool>,
        ReviewMockCalls,
        std::thread::JoinHandle<()>,
    ) {
        use std::io::Write;
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let calls = Arc::new(std::sync::Mutex::new(Vec::<(String, Vec<u8>)>::new()));
        let server_stop = stop.clone();
        let server_calls = calls.clone();
        let server = std::thread::spawn(move || {
            while !server_stop.load(Ordering::SeqCst) {
                let (mut socket, _) = match listener.accept() {
                    Ok(value) => value,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(std::time::Duration::from_millis(5));
                        continue;
                    }
                    Err(error) => panic!("{error}"),
                };
                let (request_line, body) = read_mock_request(&mut socket);
                let route = request_line
                    .lines()
                    .next()
                    .unwrap()
                    .split_whitespace()
                    .nth(1)
                    .unwrap()
                    .to_string();
                server_calls.lock().unwrap().push((route.clone(), body));
                let result = if route.starts_with("/api/catalog?") {
                    serde_json::json!({"ok":true,"images":[]})
                } else if route.starts_with("/api/") {
                    serde_json::json!({"ok":true})
                } else if route.ends_with("DeleteMessage")
                    || route.ends_with("deleteMessage")
                    || route.to_lowercase().ends_with("answercallbackquery")
                {
                    serde_json::json!({"ok":true,"result":true})
                } else if route.to_lowercase().ends_with("sendmediagroup") {
                    // 两张图的图组。
                    let message = |id: i32| serde_json::json!({"message_id":id,"date":1,"chat":{"id":-100123,"type":"channel"},"text":"test"});
                    serde_json::json!({"ok":true,"result":[message(201),message(202)]})
                } else {
                    serde_json::json!({"ok":true,"result":{"message_id":101,"date":1,"chat":{"id":-100123,"type":"channel"},"text":"test"}})
                };
                let body = result.to_string();
                write!(socket,"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).unwrap();
            }
        });
        (base, stop, calls, server)
    }

    #[tokio::test]
    async fn douyin_menu_and_delete_are_owner_only_and_idempotent() {
        let (base, stop, calls, server) = review_mock();
        let dir = tempfile::tempdir().unwrap();
        let mut sink = TelegramSink::new(
            "123:test".into(),
            "42".into(),
            "-100123".into(),
            dir.path().join("test.db").to_str().unwrap(),
            None,
        )
        .unwrap();
        Arc::get_mut(&mut sink.state).unwrap().bot =
            Bot::new("123:test").set_api_url(reqwest::Url::parse(&base).unwrap());
        let id = {
            let store = sink.state.store.lock().await;
            store
                .subscribe_douyin(
                    "https://www.douyin.com/user/MS4wTEST",
                    "https://v.douyin.com/test/",
                )
                .unwrap();
            store
                .remember_douyin_author("https://www.douyin.com/user/MS4wTEST", "测试作者")
                .unwrap();
            store.list_douyin_monitors().unwrap()[0].id
        };
        let message = |owner: i64| {
            serde_json::from_value::<Message>(serde_json::json!({
            "message_id": 101, "date": 1, "chat": {"id": owner,"type": "private","first_name": "Owner"},
            "from": {"id": owner,"is_bot": false,"first_name": "Owner"}, "text": "/douyin"
        })).unwrap()
        };
        let (trigger, _) = tokio::sync::mpsc::channel(1);
        let (link, _) = tokio::sync::mpsc::channel(1);
        handle_command(&sink.state, &message(7), &trigger, &link)
            .await
            .unwrap();
        assert!(calls.lock().unwrap().is_empty());
        handle_command(&sink.state, &message(42), &trigger, &link)
            .await
            .unwrap();
        let callback = |sender: i64, chat: i64, data: String| {
            serde_json::from_value::<CallbackQuery>(serde_json::json!({
                "id": "query", "from": {"id":sender,"is_bot":false,"first_name":"User"},
                "chat_instance":"test", "message":message(chat), "data":data
            }))
            .unwrap()
        };
        for (sender, chat) in [(7, 42), (42, 7)] {
            handle_callback(
                &sink.state,
                callback(sender, chat, format!("dy:remove:{id}:0")),
            )
            .await
            .unwrap();
            assert_eq!(
                sink.state
                    .store
                    .lock()
                    .await
                    .list_douyin_monitors()
                    .unwrap()
                    .len(),
                1
            );
        }
        handle_callback(&sink.state, callback(42, 42, format!("dy:remove:{id}:bad")))
            .await
            .unwrap();
        assert_eq!(
            sink.state
                .store
                .lock()
                .await
                .list_douyin_monitors()
                .unwrap()
                .len(),
            1
        );
        for _ in 0..2 {
            handle_callback(&sink.state, callback(42, 42, format!("dy:remove:{id}:0")))
                .await
                .unwrap();
        }
        assert!(sink
            .state
            .store
            .lock()
            .await
            .list_douyin_monitors()
            .unwrap()
            .is_empty());
        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
        let calls = calls.lock().unwrap();
        let (_, body) = calls
            .iter()
            .find(|(route, _)| route.to_lowercase().ends_with("sendmessage"))
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(body).unwrap();
        assert!(body["text"].as_str().unwrap().contains("1 位"));
        assert_eq!(
            body["reply_markup"]["inline_keyboard"][0][0]["text"],
            "测试作者"
        );
        assert!(command_menu(false)
            .iter()
            .any(|cmd| cmd.command == "douyin"));
    }

    #[tokio::test]
    async fn block_author_discards_their_pending_cards_and_keeps_others() {
        let (base, stop, calls, server) = review_mock();
        let dir = tempfile::tempdir().unwrap();
        let mut sink = TelegramSink::new(
            "123:test".into(),
            "42".into(),
            "-100123".into(),
            dir.path().join("test.db").to_str().unwrap(),
            None,
        )
        .unwrap();
        Arc::get_mut(&mut sink.state).unwrap().bot =
            Bot::new("123:test").set_api_url(reqwest::Url::parse(&base).unwrap());
        let item = |id: &str, author: &str| crate::model::MediaItem {
            source: crate::model::SourceKind::X,
            source_id: id.into(),
            author: crate::model::Author {
                name: "高产画师".into(),
                url: author.into(),
            },
            title: None,
            url: format!("{author}/status/{id}"),
            tags: vec![],
            bookmark_count: None,
            is_r18: false,
            pixiv_type: None,
            page_count: 1,
            images: vec![],
            origin: "test".into(),
        };
        {
            let db = sink.state.db.lock().await;
            for (token, meta) in [
                (
                    1,
                    serde_json::to_string(&item("1", "https://x.com/a")).unwrap(),
                ),
                (
                    2,
                    serde_json::to_string(&item("2", "https://x.com/a")).unwrap(),
                ),
                (
                    3,
                    serde_json::to_string(&item("3", "https://x.com/b")).unwrap(),
                ),
                (4, "{}".to_string()),
            ] {
                db.execute(
                    "INSERT INTO pending(token,files,caption,msg_ids,originals,created_at,state,is_r18,item_meta)
                     VALUES(?1,'[]','c',?2,'[]',1,'pending',0,?3)",
                    rusqlite::params![token, format!("[{token}]"), meta],
                )
                .unwrap();
            }
        }
        let callback = |data: &str| {
            serde_json::from_value::<CallbackQuery>(serde_json::json!({
                "id": "query", "from": {"id":42,"is_bot":false,"first_name":"Owner"},
                "chat_instance":"test", "data":data,
                "message": {"message_id": 9, "date": 1,
                    "chat": {"id": 42,"type": "private","first_name": "Owner"}, "text": "card"}
            }))
            .unwrap()
        };
        let pending = |state: Arc<ReviewState>| async move {
            let db = state.db.lock().await;
            let mut statement = db
                .prepare("SELECT token FROM pending ORDER BY token")
                .unwrap();
            statement
                .query_map([], |row| row.get::<_, i64>(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        };

        // 缺作者信息的旧记录不能排除，保持待审。
        handle_callback(&sink.state, callback("block:4"))
            .await
            .unwrap();
        assert_eq!(pending(sink.state.clone()).await, vec![1, 2, 3, 4]);

        handle_callback(&sink.state, callback("block:2"))
            .await
            .unwrap();
        for _ in 0..200 {
            if pending(sink.state.clone()).await == vec![3, 4] {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(pending(sink.state.clone()).await, vec![3, 4]);
        let unsettled: i64 = sink
            .state
            .db
            .lock()
            .await
            .query_row(
                "SELECT COUNT(*) FROM pending WHERE state<>'pending'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(unsettled, 0);
        assert!(sink
            .state
            .store
            .lock()
            .await
            .is_author_blocked(&item("9", "https://x.com/a"))
            .unwrap());
        // 点中的那条最后丢弃，/undo 恢复的是它。
        let undo_token: i64 = sink
            .state
            .db
            .lock()
            .await
            .query_row(
                "SELECT token FROM review_actions WHERE state='available' ORDER BY id DESC LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(undo_token, 2);
        // 卡片删除在登记之后才发：等两张卡都删完再停 mock，否则阻塞的 join 会卡住还没写完请求的后台任务。
        let deleted = || {
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(route, _)| route.to_lowercase().ends_with("deletemessage"))
                .count()
        };
        for _ in 0..500 {
            if deleted() >= 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(deleted(), 2);

        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
        let answers: Vec<String> = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(route, _)| route.to_lowercase().ends_with("answercallbackquery"))
            .map(|(_, body)| {
                serde_json::from_slice::<serde_json::Value>(body).unwrap()["text"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        assert_eq!(
            answers,
            vec![
                "该作品缺少作者信息，无法排除".to_string(),
                "🚫 已排除 高产画师，丢弃 2 条待审".to_string()
            ]
        );
        assert!(command_menu(false)
            .iter()
            .any(|cmd| cmd.command == "blocked"));
    }

    #[tokio::test]
    async fn picked_pages_are_deleted_and_the_card_returns_to_review() {
        let (base, stop, calls, server) = review_mock();
        let dir = tempfile::tempdir().unwrap();
        let mut sink = TelegramSink::new(
            "123:test".into(),
            "42".into(),
            "-100123".into(),
            dir.path().join("test.db").to_str().unwrap(),
            None,
        )
        .unwrap();
        Arc::get_mut(&mut sink.state).unwrap().bot =
            Bot::new("123:test").set_api_url(reqwest::Url::parse(&base).unwrap());
        sink.state
            .db
            .lock()
            .await
            .execute(
                r#"INSERT INTO pending(token,files,caption,msg_ids,originals,created_at,state,is_r18,item_meta)
                 VALUES(7,'["a.jpg","b.jpg","c.jpg","d.jpg"]','cap','[11,12,13,14,15]','["a.png","b.png","c.png","d.png"]',1,'pending',0,'{}')"#,
                [],
            )
            .unwrap();
        let press = |sender: i64, data: &str| {
            let query = serde_json::from_value::<CallbackQuery>(serde_json::json!({
                "id": "query", "from": {"id":sender,"is_bot":false,"first_name":"Owner"},
                "chat_instance":"test", "data":data,
                "message": {"message_id": 15, "date": 1,
                    "chat": {"id": 42,"type": "private","first_name": "Owner"}, "text": "card"}
            }))
            .unwrap();
            let state = sink.state();
            async move { handle_callback(&state, query).await.unwrap() }
        };
        let row = |state: Arc<ReviewState>| async move {
            state
                .db
                .lock()
                .await
                .query_row(
                    "SELECT files, originals, msg_ids, state FROM pending WHERE token=7",
                    [],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, String>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                        ))
                    },
                )
                .unwrap()
        };
        let bodies = |suffix: &str| -> Vec<serde_json::Value> {
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(route, _)| route.to_lowercase().ends_with(suffix))
                .map(|(_, body)| serde_json::from_slice(body).unwrap())
                .collect()
        };
        let untouched = row(sink.state()).await;

        press(42, "pg:open:7").await;
        let menu = bodies("editmessagetext").pop().unwrap();
        let rows = &menu["reply_markup"]["inline_keyboard"];
        assert_eq!(rows[0].as_array().unwrap().len(), 4);
        assert_eq!(rows[0][3]["text"], "4");
        assert_eq!(rows[0][3]["callback_data"], "pg:pick:7:14");

        // 没选、全选、别人点、正在发布时都不能删。
        press(42, "pg:del:7").await;
        for id in [11, 12, 13, 14] {
            press(42, &format!("pg:pick:7:{id}")).await;
        }
        press(42, "pg:del:7").await;
        press(1, "pg:del:7").await;
        assert_eq!(row(sink.state()).await, untouched);
        // 再点一次取消选择:留下第 2、4 张。
        press(42, "pg:pick:7:12").await;
        press(42, "pg:pick:7:14").await;
        let menu = bodies("editmessagetext").pop().unwrap();
        let labels: Vec<_> = menu["reply_markup"]["inline_keyboard"][0]
            .as_array()
            .unwrap()
            .iter()
            .map(|button| button["text"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(labels, ["❌ 1", "2", "❌ 3", "4"]);
        let PendingClaim::Claimed(_) = claim_pending(&*sink.state.db.lock().await, 7).unwrap()
        else {
            panic!("pending should be claimable")
        };
        press(42, "pg:del:7").await;
        restore_pending(&*sink.state.db.lock().await, 7).unwrap();
        assert_eq!(row(sink.state()).await, untouched);

        press(42, "pg:del:7").await;
        assert_eq!(
            row(sink.state()).await,
            (
                r#"["b.jpg","d.jpg"]"#.to_string(),
                r#"["b.png","d.png"]"#.to_string(),
                "[12,14,15]".to_string(),
                "pending".to_string()
            )
        );
        // 后台依次改说明、删消息、恢复审批按钮,等最后一步。
        let restored = |body: &serde_json::Value| {
            body["reply_markup"]["inline_keyboard"][0][0]["callback_data"] == "ok:7"
        };
        for _ in 0..500 {
            if bodies("editmessagetext").last().is_some_and(restored) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let card = bodies("editmessagetext").pop().unwrap();
        assert!(restored(&card));
        assert_eq!(card["message_id"], 15);
        assert_eq!(card["text"], "👆 上面 2 张,请审批");
        assert_eq!(
            card["reply_markup"]["inline_keyboard"][2][0]["callback_data"],
            "pg:open:7"
        );
        // 第 1 张带着说明被删,说明移到剩下的首图。
        let caption = bodies("editmessagecaption").pop().unwrap();
        assert_eq!(caption["message_id"], 12);
        assert_eq!(caption["caption"], "【待审 · 共 2 张】\ncap");
        let mut deleted: Vec<_> = bodies("deletemessage")
            .iter()
            .map(|body| body["message_id"].as_i64().unwrap())
            .collect();
        deleted.sort_unstable();
        assert_eq!(deleted, [11, 13]);

        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
    }

    #[tokio::test]
    async fn a_trimmed_published_work_is_not_replaced_without_review() {
        let (base, stop, calls, server) = review_mock();
        let dir = tempfile::tempdir().unwrap();
        let mut sink = TelegramSink::new(
            "123:test".into(),
            "42".into(),
            "-100123".into(),
            dir.path().join("test.db").to_str().unwrap(),
            None,
        )
        .unwrap();
        Arc::get_mut(&mut sink.state).unwrap().bot =
            Bot::new("123:test").set_api_url(reqwest::Url::parse(&base).unwrap());
        let item = |id: &str| crate::model::MediaItem {
            source: crate::model::SourceKind::X,
            source_id: id.into(),
            author: crate::model::Author {
                name: "画师".into(),
                url: "https://x.com/a".into(),
            },
            title: None,
            url: format!("https://x.com/a/status/{id}"),
            tags: vec![],
            bookmark_count: None,
            is_r18: false,
            pixiv_type: None,
            page_count: 2,
            images: vec![],
            origin: "test".into(),
        };
        let album = |name: &str, side: u32| -> Vec<PathBuf> {
            let path = dir.path().join(name);
            std::fs::create_dir_all(&path).unwrap();
            [80u8, 200]
                .into_iter()
                .map(|blue| {
                    let file = path.join(format!("{blue}.png"));
                    image::RgbImage::from_fn(side, side, |x, y| {
                        image::Rgb([(x * 255 / side) as u8, (y * 255 / side) as u8, blue])
                    })
                    .save(&file)
                    .unwrap();
                    file
                })
                .collect()
        };
        // 两张图的作品审批时删掉一张,频道帖只有一条消息。
        let (_, prints) = non_solid_images(&album("old", 64)).await.unwrap();
        assert_eq!(prints.len(), 2);
        let publication = GalleryPublication {
            chat_id: -100123,
            message_ids: vec![500],
            publish_state: GalleryPublishState::Full,
        };
        same_work::record(
            &*sink.state.db.lock().await,
            &item("1"),
            &prints,
            Some(&publication),
            false,
        )
        .unwrap();

        sink.deliver(&item("2"), &album("new", 128)).await.unwrap();
        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
        let pending: i64 = sink
            .state
            .db
            .lock()
            .await
            .query_row("SELECT COUNT(*) FROM pending", [], |r| r.get(0))
            .unwrap();
        assert_eq!(pending, 1);
        assert!(!calls
            .lock()
            .unwrap()
            .iter()
            .any(|(route, _)| route.to_lowercase().ends_with("deletemessage")));
    }

    #[tokio::test]
    async fn author_removal_reports_success_and_failure_per_list() {
        let (base, stop, calls, server) = review_mock();
        let dir = tempfile::tempdir().unwrap();
        let helper = dir.path().join("remove_author.py");
        std::fs::write(
            &helper,
            "import json, sys\nif sys.argv[3] == '2':\n    print('RuntimeError: boom', file=sys.stderr)\n    sys.exit(1)\nprint(json.dumps({'removed': sys.argv[3] == '1'}))\n",
        )
        .unwrap();
        let mut sink = TelegramSink::new(
            "123:test".into(),
            "42".into(),
            "-100123".into(),
            dir.path().join("test.db").to_str().unwrap(),
            None,
        )
        .unwrap()
        .with_author_removal(AuthorRemoval {
            python_command: "python3".into(),
            helper_path: helper.to_string_lossy().into_owned(),
            pixiv_config: "unused.conf".into(),
            x_owner_config: "owner.conf".into(),
            x_lists: vec!["1".into(), "2".into(), "3".into()],
        });
        Arc::get_mut(&mut sink.state).unwrap().bot =
            Bot::new("123:test").set_api_url(reqwest::Url::parse(&base).unwrap());
        let item = crate::model::MediaItem {
            source: crate::model::SourceKind::X,
            source_id: "1".into(),
            author: crate::model::Author {
                name: "高产画师".into(),
                url: "https://x.com/a".into(),
            },
            title: None,
            url: String::new(),
            tags: vec![],
            bookmark_count: None,
            is_r18: false,
            pixiv_type: None,
            page_count: 1,
            images: vec![],
            origin: "test".into(),
        };
        blocked_authors::remove_from_source(sink.state.clone(), item).await;

        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
        let calls = calls.lock().unwrap();
        let sent: Vec<String> = calls
            .iter()
            .filter(|(route, _)| route.to_lowercase().ends_with("sendmessage"))
            .map(|(_, body)| {
                serde_json::from_slice::<serde_json::Value>(body).unwrap()["text"]
                    .as_str()
                    .unwrap()
                    .to_string()
            })
            .collect();
        // 列表 3 不含该作者（removed=false），不出现在通知里。
        assert_eq!(
            sent,
            vec!["🚫 已把 @a 移出 X List 1\n⚠️ 把 @a 移出 X List 2失败：RuntimeError: boom\n作者仍在 Hanabi 排除列表，不会再送审".to_string()]
        );
    }

    #[tokio::test]
    async fn review_cards_are_deleted_with_plain_message_ids() {
        let (base, stop, calls, server) = review_mock();
        let dir = tempfile::tempdir().unwrap();
        let mut sink = TelegramSink::new(
            "123:test".into(),
            "42".into(),
            "-100123".into(),
            dir.path().join("test.db").to_str().unwrap(),
            None,
        )
        .unwrap();
        Arc::get_mut(&mut sink.state).unwrap().bot =
            Bot::new("123:test").set_api_url(reqwest::Url::parse(&base).unwrap());

        cleanup_review_messages(&sink.state, &[MessageId(5), MessageId(6)]).await;

        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
        let deleted: Vec<serde_json::Value> = calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(route, _)| route.ends_with("DeleteMessage"))
            .map(|(_, body)| serde_json::from_slice(body).unwrap())
            .collect();
        let ids: Vec<_> = deleted
            .iter()
            .map(|body| body["message_id"].clone())
            .collect();
        assert_eq!(ids, [serde_json::json!(5), serde_json::json!(6)]);
    }

    #[tokio::test]
    async fn superseded_files_wait_for_an_unfinished_comment_upload() {
        let dir = tempfile::tempdir().unwrap();
        let sink = TelegramSink::new(
            "123:test".into(),
            "42".into(),
            "-100123".into(),
            dir.path().join("test.db").to_str().unwrap(),
            None,
        )
        .unwrap();
        let work = dir.path().join("hanabi_x_1");
        std::fs::create_dir(&work).unwrap();
        let original = work.join("00.jpg");
        std::fs::write(&original, b"x").unwrap();
        register_comment(&sink.state, 7, std::slice::from_ref(&original), true).await;

        image_review::cleanup_unreferenced(&sink.state, std::slice::from_ref(&original)).await;

        assert!(original.is_file());
        let comments = sink.state.pending_comments.lock().await;
        assert!(!comments[&7].retain_dir);
    }

    #[tokio::test]
    async fn an_exact_duplicate_is_reviewed_only_once() {
        let (base, stop, calls, server) = review_mock();
        let dir = tempfile::tempdir().unwrap();
        let mut sink = TelegramSink::new(
            "123:fake".into(),
            "123".into(),
            "-100123".into(),
            dir.path().join("hanabi.db").to_str().unwrap(),
            Some(GalleryClient::new(base.clone(), "fake".into()).unwrap()),
        )
        .unwrap();
        let inner = Arc::get_mut(&mut sink.state).unwrap();
        inner.bot = inner
            .bot
            .clone()
            .set_api_url(reqwest::Url::parse(&base).unwrap());
        let item = |id: &str| crate::model::MediaItem {
            source: crate::model::SourceKind::X,
            source_id: id.into(),
            author: crate::model::Author {
                name: "画师".into(),
                url: "https://x.com/a".into(),
            },
            title: Some("同图".into()),
            url: format!("https://x.com/a/status/{id}"),
            tags: vec![],
            bookmark_count: None,
            is_r18: false,
            pixiv_type: None,
            page_count: 1,
            images: vec![],
            origin: "test".into(),
        };
        let image = image::RgbImage::from_fn(32, 32, |x, y| {
            image::Rgb([(x * 7) as u8, (y * 7) as u8, 80])
        });
        // Each attempt owns a separate download directory, as in production.
        let copy = |name: &str| {
            let path = dir.path().join(name);
            std::fs::create_dir_all(&path).unwrap();
            let file = path.join("same.png");
            image.save(&file).unwrap();
            file
        };
        // 第二件与第一件除作品 ID 外完全相同:不再送审。手动直发不做排除。
        for id in ["1", "2"] {
            sink.deliver(&item(id), &[copy(id)]).await.unwrap();
        }
        assert_eq!(
            sink.deliver_link(&item("3"), &[copy("3")])
                .await
                .unwrap()
                .outcome,
            PublishOutcome::Full
        );
        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
        let db = sink.state.db.lock().await;
        let pending: Vec<String> = db
            .prepare("SELECT files FROM pending WHERE state='pending' ORDER BY token")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(pending.len(), 1);
        let calls = calls.lock().unwrap();
        assert_eq!(
            calls
                .iter()
                .filter(|(route, _)| route == "/api/ingest/prepare")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn a_linked_post_with_several_images_waits_for_review() {
        let (base, stop, calls, server) = review_mock();
        let dir = tempfile::tempdir().unwrap();
        let mut sink = TelegramSink::new(
            "123:fake".into(),
            "123".into(),
            "-100123".into(),
            dir.path().join("hanabi.db").to_str().unwrap(),
            Some(GalleryClient::new(base.clone(), "fake".into()).unwrap()),
        )
        .unwrap();
        let inner = Arc::get_mut(&mut sink.state).unwrap();
        inner.bot = inner
            .bot
            .clone()
            .set_api_url(reqwest::Url::parse(&base).unwrap());
        let item = |id: &str| crate::model::MediaItem {
            source: crate::model::SourceKind::X,
            source_id: id.into(),
            author: crate::model::Author {
                name: "画师".into(),
                url: "https://x.com/a".into(),
            },
            title: None,
            url: format!("https://x.com/a/status/{id}"),
            tags: vec![],
            bookmark_count: None,
            is_r18: false,
            pixiv_type: None,
            page_count: 2,
            images: vec![],
            origin: "manual".into(),
        };
        // 尺寸不同,不会被当成切片拼接;`blank` 时第二张是纯白页。
        let post = |id: &str, blank: bool| {
            let path = dir.path().join(id);
            std::fs::create_dir_all(&path).unwrap();
            let files = [path.join("0.png"), path.join("1.png")];
            image::RgbImage::from_fn(32, 32, |x, y| {
                image::Rgb([(x * 7) as u8, (y * 7) as u8, 80])
            })
            .save(&files[0])
            .unwrap();
            image::RgbImage::from_fn(48, 40, |x, y| {
                if blank {
                    image::Rgb([255, 255, 255])
                } else {
                    image::Rgb([200, (x * 5) as u8, (y * 6) as u8])
                }
            })
            .save(&files[1])
            .unwrap();
            files
        };

        // "2" 与 "1" 完全相同:定时抓取会跳过,但链接是用户点名要的,仍要出卡片。
        for id in ["1", "2"] {
            let result = sink.deliver_link(&item(id), &post(id, false)).await;
            assert_eq!(result.unwrap().outcome, PublishOutcome::Review);
        }
        let count = |suffix: &str| {
            let calls = calls.lock().unwrap();
            calls
                .iter()
                .filter(|(route, _)| route.to_lowercase().ends_with(suffix))
                .count()
        };
        assert_eq!(count("/api/ingest/prepare"), 0);
        assert_eq!((count("sendmediagroup"), count("sendmessage")), (2, 2));
        assert!(
            !calls
                .lock()
                .unwrap()
                .iter()
                .any(|(_, body)| String::from_utf8_lossy(body).contains("-100123")),
            "审批前不能发到频道"
        );

        // 滤掉空白页后只剩一张,没有可挑的,照旧直发频道。
        let result = sink.deliver_link(&item("3"), &post("3", true)).await;
        assert_eq!(result.unwrap().outcome, PublishOutcome::Full);
        assert_eq!(count("/api/ingest/prepare"), 1);

        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
        let db = sink.state.db.lock().await;
        let pending: Vec<(String, i64)> = db
            .prepare("SELECT json_extract(item_meta, '$.source_id'), json_array_length(files) FROM pending WHERE state='pending' ORDER BY token")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(pending, [("1".to_string(), 2), ("2".to_string(), 2)]);
    }

    #[tokio::test]
    async fn duplicate_works_keep_only_the_higher_quality_copy() {
        let (base, stop, calls, server) = review_mock();
        let dir = tempfile::tempdir().unwrap();
        let mut sink = TelegramSink::new(
            "123:fake".into(),
            "123".into(),
            "-100123".into(),
            dir.path().join("hanabi.db").to_str().unwrap(),
            Some(GalleryClient::new(base.clone(), "fake".into()).unwrap()),
        )
        .unwrap();
        let inner = Arc::get_mut(&mut sink.state).unwrap();
        inner.bot = inner
            .bot
            .clone()
            .set_api_url(reqwest::Url::parse(&base).unwrap());
        let item = |source, id: &str| crate::model::MediaItem {
            source,
            source_id: id.into(),
            author: crate::model::Author {
                name: "画师".into(),
                url: "https://example.test/a".into(),
            },
            title: Some("同一作品".into()),
            url: format!("https://example.test/{id}"),
            tags: vec![],
            bookmark_count: None,
            is_r18: false,
            pixiv_type: None,
            page_count: 1,
            images: vec![],
            origin: "test".into(),
        };
        // 同一张图的不同分辨率版本,各自放在独立下载目录。
        let copy = |name: &str, side: u32, blue: u8| {
            let path = dir.path().join(name);
            std::fs::create_dir_all(&path).unwrap();
            let file = path.join("page.png");
            image::RgbImage::from_fn(side, side, |x, y| {
                image::Rgb([(x * 255 / side) as u8, (y * 255 / side) as u8, blue])
            })
            .save(&file)
            .unwrap();
            file
        };
        let count = |suffix: &str| {
            calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(route, _)| route.to_lowercase().ends_with(suffix))
                .count()
        };
        let pending = |state: Arc<ReviewState>| async move {
            let db = state.db.lock().await;
            let rows: Vec<(i64, String)> = db
                .prepare("SELECT token, json_extract(item_meta, '$.source') || ':' || json_extract(item_meta, '$.source_id') FROM pending ORDER BY token")
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            rows
        };
        let prints = |state: Arc<ReviewState>| async move {
            let db = state.db.lock().await;
            let rows: Vec<(String, bool, bool)> = db
                .prepare("SELECT source_kind || ':' || source_id, publication <> '', archived FROM work_prints ORDER BY 1")
                .unwrap()
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            rows
        };
        use crate::model::SourceKind::{Pixiv, X};

        // 未审批:X 低画质版先到,Pixiv 高画质版到达后顶掉它的审批卡片。
        sink.deliver(&item(X, "1"), &[copy("x1", 64, 80)])
            .await
            .unwrap();
        sink.deliver(&item(Pixiv, "10"), &[copy("p10", 128, 80)])
            .await
            .unwrap();
        let rows = pending(sink.state()).await;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].1, "pixiv:10");
        assert_eq!((count("sendphoto"), count("deletemessage")), (2, 1));
        assert!(!dir.path().join("x1").exists(), "被顶掉的待审文件应清理");

        // 批准并入库后,再抓到的低画质版直接跳过,不再送审。
        let token = rows[0].0;
        let PendingClaim::Claimed(row) =
            claim_pending(&*sink.state.db.lock().await, token).unwrap()
        else {
            panic!("pending should be claimable")
        };
        finish_claimed(&sink.state, token, row, true, true, true)
            .await
            .unwrap();
        assert_eq!(
            prints(sink.state()).await,
            vec![("pixiv:10".to_string(), true, true)]
        );
        let sent = count("sendphoto");
        sink.deliver(&item(X, "2"), &[copy("x2", 64, 80)])
            .await
            .unwrap();
        assert!(pending(sink.state()).await.is_empty());
        assert_eq!(count("sendphoto"), sent);

        // 已发布:更高画质的版本到达后删旧频道帖、撤回旧入库,直接发布并入库。
        let deleted = count("deletemessage");
        sink.deliver(&item(X, "3"), &[copy("x3", 256, 80)])
            .await
            .unwrap();
        assert!(pending(sink.state()).await.is_empty());
        assert_eq!(count("sendphoto"), sent + 1);
        assert_eq!(count("deletemessage"), deleted + 1);
        assert_eq!(count("/api/catalog/retract"), 1);
        assert_eq!(
            prints(sink.state()).await,
            vec![("x:3".to_string(), true, true)]
        );

        // 丢弃过的作品,之后抓到的重复不再送审,不论来源。
        sink.deliver(&item(X, "4"), &[copy("x4", 64, 200)])
            .await
            .unwrap();
        let token = pending(sink.state()).await[0].0;
        let PendingClaim::Claimed(row) =
            claim_pending(&*sink.state.db.lock().await, token).unwrap()
        else {
            panic!("pending should be claimable")
        };
        finish_claimed(&sink.state, token, row, false, false, true)
            .await
            .unwrap();
        sink.deliver(&item(Pixiv, "40"), &[copy("p40", 128, 200)])
            .await
            .unwrap();
        assert!(pending(sink.state()).await.is_empty());
        sink.deliver(&item(X, "5"), &[copy("x5", 64, 200)])
            .await
            .unwrap();
        assert!(pending(sink.state()).await.is_empty());
        stop.store(true, Ordering::SeqCst);
        server.join().unwrap();
    }

    #[tokio::test]
    async fn solid_filter_preserves_order_and_handles_an_all_solid_work() {
        let dir = tempfile::tempdir().unwrap();
        let black = dir.path().join("black.png");
        let detail = dir.path().join("detail.png");
        let mut image = image::RgbImage::new(20, 20);
        image.save(&black).unwrap();
        image.put_pixel(10, 10, image::Rgb([200, 100, 50]));
        image.save(&detail).unwrap();
        let (files, prints) = non_solid_images(&[black.clone(), detail.clone()])
            .await
            .unwrap();
        assert_eq!(files, vec![detail]);
        assert_eq!(prints.len(), 1);
        assert!(non_solid_images(&[black]).await.unwrap().0.is_empty());
    }

    #[tokio::test]
    async fn images_over_the_gallery_limit_are_dropped_before_review() {
        let dir = tempfile::tempdir().unwrap();
        let huge = dir.path().join("huge.png");
        std::fs::File::create(&huge)
            .unwrap()
            .set_len(GALLERY_MAX_FILE_BYTES + 1)
            .unwrap();
        let detail = dir.path().join("detail.png");
        let mut image = image::RgbImage::new(20, 20);
        image.put_pixel(10, 10, image::Rgb([200, 100, 50]));
        image.save(&detail).unwrap();
        let (files, _) = non_solid_images(&[huge.clone(), detail.clone()])
            .await
            .unwrap();
        assert_eq!(files, vec![detail]);
        assert!(non_solid_images(&[huge]).await.unwrap().0.is_empty());
    }

    #[test]
    fn publication_capture_records_batches_and_rejects_mixed_chats() {
        let mut builder = TelegramPublicationBuilder::default();
        builder.record(-100123, [41, 42]).unwrap();
        builder.record(-100123, [43]).unwrap();
        assert_eq!(
            builder.clone().finish(true).unwrap().message_ids,
            vec![41, 42, 43]
        );
        assert!(builder.record(-100999, [44]).is_err());
    }

    #[test]
    fn cleanup_due_after_interval() {
        assert!(!cleanup_due(1000, 1000 + 6 * 3600 - 1, 6 * 3600));
        assert!(cleanup_due(1000, 1000 + 6 * 3600, 6 * 3600));
    }

    #[test]
    fn any_oversized_detects_file_over_photo_hard_limit() {
        let dir = tempfile::tempdir().unwrap();
        let small = dir.path().join("small.bin");
        let big = dir.path().join("big.bin");
        std::fs::write(&small, vec![0u8; 1024]).unwrap();
        std::fs::write(
            &big,
            vec![0u8; crate::sink::PHOTO_HARD_LIMIT_BYTES as usize + 1],
        )
        .unwrap();

        assert!(!any_oversized_for_photo(std::slice::from_ref(&small)));
        assert!(any_oversized_for_photo(&[small, big]));
    }

    #[test]
    fn build_documents_with_caption_only_tags_first() {
        let files = vec![PathBuf::from("a.png"), PathBuf::from("b.png")];
        let media = build_documents_with_caption(&files, "hello");
        assert_eq!(media.len(), 2);
        let InputMedia::Document(first) = &media[0] else {
            panic!("expected document")
        };
        let InputMedia::Document(second) = &media[1] else {
            panic!("expected document")
        };
        assert_eq!(first.caption.as_deref(), Some("hello"));
        assert_eq!(second.caption, None);
    }

    #[test]
    fn build_documents_with_caption_skips_empty_caption() {
        let files = vec![PathBuf::from("a.png")];
        let media = build_documents_with_caption(&files, "");
        let InputMedia::Document(first) = &media[0] else {
            panic!("expected document")
        };
        assert_eq!(first.caption, None);
    }

    #[test]
    fn parallel_prepare_all_preserves_input_order() {
        let dir = tempfile::tempdir().unwrap();
        let pass = dir.path().join("a_pass.png");
        let wide = dir.path().join("c_wide.png");
        let tall = dir.path().join("b_tall.png");
        image::RgbImage::from_pixel(64, 64, image::Rgb([10, 20, 30]))
            .save(&pass)
            .unwrap();
        image::RgbImage::from_pixel(9001, 500, image::Rgb([40, 50, 60]))
            .save(&wide)
            .unwrap();
        image::RgbImage::from_pixel(500, 9001, image::Rgb([70, 80, 90]))
            .save(&tall)
            .unwrap();

        let inputs = vec![pass.clone(), wide.clone(), tall.clone()];
        let outputs = prepare_all(&inputs).unwrap();

        assert_eq!(outputs.len(), inputs.len());
        assert_eq!(outputs[0], pass, "small image should pass through in place");
        assert_eq!(outputs[1], wide.with_extension("telegram.jpg"));
        assert_eq!(outputs[2], tall.with_extension("telegram.jpg"));

        for output in &outputs {
            let bytes = std::fs::metadata(output).unwrap().len();
            let (width, height) = image::image_dimensions(output).unwrap();
            assert!(
                bytes <= crate::sink::PHOTO_HARD_LIMIT_BYTES,
                "{} exceeds photo hard limit",
                output.display()
            );
            assert!(
                !needs_downscale(bytes, width, height),
                "{} still exceeds Telegram display limits",
                output.display()
            );
        }
    }

    #[test]
    fn prepare_preserves_png_alpha_when_downscaling() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("big.png");
        // 9000x2000 RGBA(宽+高>10000 触发缩放), 半透明像素。
        let mut img = image::RgbaImage::new(9000, 2000);
        for p in img.pixels_mut() {
            *p = image::Rgba([10, 20, 30, 128]);
        }
        img.save(&src).unwrap();

        let out = prepare(&src).unwrap();
        assert_ne!(out, src, "应产出缩放副本");
        assert_eq!(out.extension().unwrap(), "png", "应保留 png 而非转 jpg");
        let reloaded = image::open(&out).unwrap();
        assert!(reloaded.color().has_alpha(), "应保留 alpha 通道");
    }

    #[test]
    fn quality_search_chooses_the_highest_fitting_jpeg_quality() {
        let (quality, encoded) =
            encode_highest_fitting_quality(250, |quality| Ok(vec![0_u8; usize::from(quality) * 3]))
                .unwrap()
                .expect("quality 1 should fit");

        assert_eq!(quality, 83);
        assert_eq!(encoded.len(), 249);
    }

    #[test]
    fn opaque_preview_uses_maximum_quality_before_reducing_dimensions() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("detailed.png");
        let image = image::RgbImage::from_fn(1200, 1200, |x, y| {
            let value = ((x.wrapping_mul(37) ^ y.wrapping_mul(91) ^ (x * y)) & 0xff) as u8;
            image::Rgb([value, value.wrapping_mul(3), value.wrapping_add(71)])
        });
        image.save(&src).unwrap();
        let original = std::fs::read(&src).unwrap();

        let out = prepare_with_limits(&src, 250_000, 9_500).unwrap();

        assert_ne!(out, src);
        assert_eq!(out.extension().unwrap(), "jpg");
        assert!(std::fs::metadata(&out).unwrap().len() <= 250_000);
        assert_eq!(image::image_dimensions(&out).unwrap(), (1200, 1200));
        assert_eq!(std::fs::read(&src).unwrap(), original, "原图不得改写");
    }

    #[test]
    fn parse_owner_numeric_only() {
        assert_eq!(parse_owner("-1001234567890"), Some(-1001234567890));
        assert_eq!(parse_owner("@my_channel"), None);
        assert_eq!(parse_owner(""), None);
    }

    #[test]
    fn extract_url_recognizes_pixiv_and_x() {
        assert_eq!(
            extract_supported_urls("https://www.pixiv.net/artworks/123")
                .first()
                .map(String::as_str),
            Some("https://www.pixiv.net/artworks/123")
        );
        assert_eq!(
            extract_supported_urls("看这张 https://x.com/u/status/9 不错")
                .first()
                .map(String::as_str),
            Some("https://x.com/u/status/9")
        );
        assert_eq!(
            extract_supported_urls("https://twitter.com/u/status/7")
                .first()
                .map(String::as_str),
            Some("https://twitter.com/u/status/7")
        );
    }

    #[test]
    fn extract_url_ignores_commands_and_other_links() {
        assert!(extract_supported_urls("/run").is_empty());
        assert!(extract_supported_urls("https://example.com/a").is_empty());
        assert!(extract_supported_urls("随便聊聊").is_empty());
    }

    #[test]
    fn extract_urls_keeps_multiple_douyin_links_in_order_without_duplicates() {
        assert_eq!(
            extract_supported_urls("分享 https://v.douyin.com/one/ https://www.douyin.com/note/123\nhttps://v.douyin.com/one/ https://evil.example/note/456"),
            vec!["https://v.douyin.com/one/", "https://www.douyin.com/note/123"]
        );
    }

    #[test]
    fn pending_table_has_originals_column() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p.db");
        // 模拟升级前仅有 created_at 的旧 pending 表，启动时必须无损补齐两列。
        let legacy = rusqlite::Connection::open(&path).unwrap();
        legacy
            .execute_batch(
                "CREATE TABLE pending(
                    token INTEGER PRIMARY KEY,
                    files TEXT NOT NULL,
                    caption TEXT NOT NULL,
                    msg_ids TEXT NOT NULL,
                    created_at INTEGER NOT NULL DEFAULT 0
                );
                INSERT INTO pending(token, files, caption, msg_ids, created_at)
                VALUES(1, '[]', 'legacy', '[]', 1);
                INSERT INTO pending(token, files, caption, msg_ids, created_at)
                VALUES(2, '[]', '🔞 R18' || char(10) || 'Title: t', '[]', 1);",
            )
            .unwrap();
        drop(legacy);
        let _sink = TelegramSink::new(
            "123:abc".into(),
            "-1001234567890".into(),
            "@chan".into(),
            path.to_str().unwrap(),
            None,
        )
        .unwrap();
        let conn = rusqlite::Connection::open(&path).unwrap();
        let cols: Vec<String> = conn
            .prepare("SELECT name FROM pragma_table_info('pending')")
            .unwrap()
            .query_map([], |r| r.get::<_, String>(0))
            .unwrap()
            .flatten()
            .collect();
        assert!(cols.contains(&"originals".to_string()));
        assert!(cols.contains(&"state".to_string()));
        assert!(cols.contains(&"is_r18".to_string()));
        assert!(cols.contains(&"item_meta".to_string()));
        let state: String = conn
            .query_row("SELECT state FROM pending WHERE token=1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(state, "pending");
        // 旧库回填:caption 含旧版 R18 标记的行 is_r18 置 1,普通行保持 0。
        let r18: i64 = conn
            .query_row("SELECT is_r18 FROM pending WHERE token=2", [], |r| r.get(0))
            .unwrap();
        assert_eq!(r18, 1);
        let plain: i64 = conn
            .query_row("SELECT is_r18 FROM pending WHERE token=1", [], |r| r.get(0))
            .unwrap();
        assert_eq!(plain, 0);
    }

    #[test]
    fn pending_claim_is_single_winner_and_failed_publish_can_be_retried() {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE pending(
                token INTEGER PRIMARY KEY,
                files TEXT NOT NULL,
                caption TEXT NOT NULL,
                msg_ids TEXT NOT NULL,
                originals TEXT NOT NULL DEFAULT '[]',
                created_at INTEGER NOT NULL DEFAULT 0,
                state TEXT NOT NULL DEFAULT 'pending',
                is_r18 INTEGER NOT NULL DEFAULT 0,
                item_meta TEXT NOT NULL DEFAULT '{}'
            );",
        )
        .unwrap();
        db.execute(
            "INSERT INTO pending(token, files, caption, msg_ids, originals, created_at)
             VALUES(1, '[]', 'caption', '[]', '[]', 1)",
            [],
        )
        .unwrap();

        assert!(matches!(
            claim_pending(&db, 1).unwrap(),
            PendingClaim::Claimed((_, caption, _, _, _, _)) if caption == "caption"
        ));
        assert!(matches!(
            claim_pending(&db, 1).unwrap(),
            PendingClaim::Publishing
        ));
        assert_eq!(restore_pending(&db, 1).unwrap(), 1);
        assert!(matches!(
            claim_pending(&db, 1).unwrap(),
            PendingClaim::Claimed(_)
        ));
    }

    #[test]
    fn claim_all_only_takes_remaining_pending_in_order() {
        let mut db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE pending(
                token INTEGER PRIMARY KEY,
                files TEXT NOT NULL,
                caption TEXT NOT NULL,
                msg_ids TEXT NOT NULL,
                originals TEXT NOT NULL DEFAULT '[]',
                created_at INTEGER NOT NULL DEFAULT 0,
                state TEXT NOT NULL DEFAULT 'pending',
                is_r18 INTEGER NOT NULL DEFAULT 0,
                item_meta TEXT NOT NULL DEFAULT '{}'
            );
            INSERT INTO pending VALUES(1, '[]', 'first', '[]', '[]', 20, 'pending', 0, '{}');
            INSERT INTO pending VALUES(2, '[]', 'cancelled', '[]', '[]', 10, 'publishing', 0, '{}');
            INSERT INTO pending VALUES(3, '[]', 'oldest', '[]', '[]', 10, 'pending', 1, '{}');",
        )
        .unwrap();

        let claimed = claim_all_pending(&mut db).unwrap();
        let tokens: Vec<i64> = claimed.iter().map(|(token, _)| *token).collect();
        assert_eq!(tokens, vec![3, 1]);
        assert!(claimed
            .iter()
            .all(|(_, (_, caption, _, _, _, _))| { caption == "oldest" || caption == "first" }));
        // is_r18 随行读出,发布时据此打剧透遮罩。
        assert!(claimed
            .iter()
            .any(|(t, (_, _, _, _, r18, _))| *t == 3 && *r18));
        assert!(claim_all_pending(&mut db).unwrap().is_empty());
        let cancelled_state: String = db
            .query_row("SELECT state FROM pending WHERE token=2", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cancelled_state, "publishing");
    }

    #[test]
    fn decode_pending_roundtrip_and_bad_json() {
        // 正常行:JSON 数组解码为路径/消息 id,is_r18 透传。
        let work = decode_pending((
            r#"["/tmp/a.jpg","/tmp/b.jpg"]"#.into(),
            "cap".into(),
            "[10,11]".into(),
            r#"["/tmp/a.jpg"]"#.into(),
            true,
            "{}".into(),
        ))
        .unwrap();
        assert_eq!(work.files.len(), 2);
        assert_eq!(work.msg_ids, vec![10, 11]);
        assert_eq!(work.originals, vec![PathBuf::from("/tmp/a.jpg")]);
        assert!(work.is_r18);

        // originals 坏 JSON(旧版本残留/手改库)降级为空,不报错。
        let work = decode_pending((
            "[]".into(),
            "cap".into(),
            "[]".into(),
            "not-json".into(),
            false,
            "{}".into(),
        ))
        .unwrap();
        assert!(work.originals.is_empty());

        // files/msg_ids 坏 JSON 必须报错(缺了它们无法完成审批动作)。
        assert!(decode_pending((
            "not-json".into(),
            "cap".into(),
            "[]".into(),
            "[]".into(),
            false,
            "{}".into(),
        ))
        .is_err());
        assert!(decode_pending((
            "[]".into(),
            "cap".into(),
            "not-json".into(),
            "[]".into(),
            false,
            "{}".into(),
        ))
        .is_err());
    }

    #[test]
    fn command_menu_contains_one_click_approve() {
        let menu = command_menu(true);
        assert!(menu.iter().any(|cmd| cmd.command == "approve"));
        assert!(menu.iter().any(|cmd| cmd.command == "approve_archive"));
        assert!(menu.iter().any(|cmd| cmd.command == "undo"));

        let menu_without_gallery = command_menu(false);
        assert!(menu_without_gallery
            .iter()
            .all(|cmd| cmd.command != "approve_archive"));
    }

    #[test]
    fn discarded_action_can_be_claimed_once_and_retried() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p.db");
        let _sink = TelegramSink::new(
            "123:abc".into(),
            "-1001234567890".into(),
            "@chan".into(),
            path.to_str().unwrap(),
            None,
        )
        .unwrap();
        let mut db = rusqlite::Connection::open(&path).unwrap();
        db.execute(
            "INSERT INTO pending(token,files,caption,msg_ids,originals,created_at,state,is_r18,item_meta)
             VALUES(1,'[\"/tmp/a.jpg\"]','cap','[9]','[\"/tmp/a.jpg\"]',1,'publishing',0,'{\"source\":\"x\"}')",
            [],
        )
        .unwrap();
        let row: PendingRow = (
            "[\"/tmp/a.jpg\"]".into(),
            "cap".into(),
            "[9]".into(),
            "[\"/tmp/a.jpg\"]".into(),
            false,
            "{\"source\":\"x\"}".into(),
        );
        assert!(
            complete_and_record_action(&mut db, 1, "discard", Some(&row), None)
                .unwrap()
                .is_empty()
        );
        let pending: i64 = db
            .query_row("SELECT COUNT(*) FROM pending", [], |r| r.get(0))
            .unwrap();
        assert_eq!(pending, 0);

        let UndoClaim::Claimed(first) = claim_latest_undo(&mut db).unwrap() else {
            panic!("discard should be undoable")
        };
        assert_eq!(first.action, "discard");
        assert_eq!(first.row.1, "cap");
        assert!(matches!(
            claim_latest_undo(&mut db).unwrap(),
            UndoClaim::Empty
        ));
        assert_eq!(restore_undo(&db, first.id).unwrap(), 1);
        assert!(matches!(
            claim_latest_undo(&mut db).unwrap(),
            UndoClaim::Claimed(_)
        ));
    }

    #[test]
    fn newer_publish_blocks_undo_of_older_discard_and_releases_its_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p.db");
        let _sink = TelegramSink::new(
            "123:abc".into(),
            "-1001234567890".into(),
            "@chan".into(),
            path.to_str().unwrap(),
            None,
        )
        .unwrap();
        let mut db = rusqlite::Connection::open(&path).unwrap();
        for token in [1, 2] {
            db.execute(
                "INSERT INTO pending(token,files,caption,msg_ids,originals,created_at,state,is_r18,item_meta)
                 VALUES(?1,'[\"/tmp/a.jpg\"]','cap','[9]','[\"/tmp/a.jpg\"]',1,'publishing',0,'{}')",
                [token],
            )
            .unwrap();
        }
        let row: PendingRow = (
            "[\"/tmp/a.jpg\"]".into(),
            "cap".into(),
            "[9]".into(),
            "[\"/tmp/a.jpg\"]".into(),
            false,
            "{}".into(),
        );
        complete_and_record_action(&mut db, 1, "discard", Some(&row), None).unwrap();
        let released = complete_and_record_action(&mut db, 2, "publish", None, None).unwrap();
        assert_eq!(released, vec![vec![PathBuf::from("/tmp/a.jpg")]]);
        assert!(matches!(
            claim_latest_undo(&mut db).unwrap(),
            UndoClaim::Irreversible(action) if action == "publish"
        ));
    }

    #[test]
    fn publish_with_files_is_undoable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p.db");
        let _sink = TelegramSink::new(
            "123:abc".into(),
            "-1001234567890".into(),
            "@chan".into(),
            path.to_str().unwrap(),
            None,
        )
        .unwrap();
        let mut db = rusqlite::Connection::open(&path).unwrap();
        db.execute(
            "INSERT INTO pending(token,files,caption,msg_ids,originals,created_at,state,is_r18,item_meta)
             VALUES(1,'[\"/tmp/a.jpg\"]','cap','[9]','[\"/tmp/a.jpg\"]',1,'publishing',0,'{\"source\":\"x\"}')",
            [],
        )
        .unwrap();
        let row: PendingRow = (
            "[\"/tmp/a.jpg\"]".into(),
            "cap".into(),
            "[9]".into(),
            "[\"/tmp/a.jpg\"]".into(),
            false,
            "{\"source\":\"x\"}".into(),
        );
        complete_and_record_action(&mut db, 1, "publish", Some(&row), None).unwrap();
        let UndoClaim::Claimed(claimed) = claim_latest_undo(&mut db).unwrap() else {
            panic!("publish with files should be undoable")
        };
        assert_eq!(claimed.action, "publish");
        assert_eq!(claimed.row.1, "cap");
    }

    #[test]
    fn publish_archive_with_files_is_undoable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p.db");
        let _sink = TelegramSink::new(
            "123:abc".into(),
            "-1001234567890".into(),
            "@chan".into(),
            path.to_str().unwrap(),
            None,
        )
        .unwrap();
        let mut db = rusqlite::Connection::open(&path).unwrap();
        db.execute(
            "INSERT INTO pending(token,files,caption,msg_ids,originals,created_at,state,is_r18,item_meta)
             VALUES(1,'[\"/tmp/a.jpg\"]','cap','[9]','[\"/tmp/a.jpg\"]',1,'publishing',0,'{\"source\":\"douyin\"}')",
            [],
        )
        .unwrap();
        let row: PendingRow = (
            "[\"/tmp/a.jpg\"]".into(),
            "cap".into(),
            "[9]".into(),
            "[\"/tmp/a.jpg\"]".into(),
            false,
            "{\"source\":\"douyin\"}".into(),
        );
        complete_and_record_action(&mut db, 1, "publish_archive", Some(&row), None).unwrap();
        let UndoClaim::Claimed(claimed) = claim_latest_undo(&mut db).unwrap() else {
            panic!("publish_archive with files should be undoable")
        };
        assert_eq!(claimed.action, "publish_archive");
    }

    #[test]
    fn stored_publication_is_returned_on_undo_claim() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("p.db");
        let _sink = TelegramSink::new(
            "123:abc".into(),
            "-1001234567890".into(),
            "@chan".into(),
            path.to_str().unwrap(),
            None,
        )
        .unwrap();
        let mut db = rusqlite::Connection::open(&path).unwrap();
        db.execute(
            "INSERT INTO pending(token,files,caption,msg_ids,originals,created_at,state,is_r18,item_meta)
             VALUES(1,'[\"/tmp/a.jpg\"]','cap','[9]','[\"/tmp/a.jpg\"]',1,'publishing',0,'{\"source\":\"x\"}')",
            [],
        )
        .unwrap();
        let row: PendingRow = (
            "[\"/tmp/a.jpg\"]".into(),
            "cap".into(),
            "[9]".into(),
            "[\"/tmp/a.jpg\"]".into(),
            false,
            "{\"source\":\"x\"}".into(),
        );
        let publication = GalleryPublication {
            chat_id: -1009876543210,
            message_ids: vec![7118, 7119],
            publish_state: GalleryPublishState::Full,
        };
        complete_and_record_action(&mut db, 1, "publish", Some(&row), Some(&publication)).unwrap();
        let UndoClaim::Claimed(claimed) = claim_latest_undo(&mut db).unwrap() else {
            panic!("publish with publication should be undoable")
        };
        let stored = decode_undo_publication(&claimed.publication).expect("publication json");
        assert_eq!(stored.chat_id, -1009876543210);
        assert_eq!(stored.message_ids, vec![7118, 7119]);
    }

    #[test]
    fn empty_publish_payload_stays_irreversible() {
        assert!(!has_undo_payload("[]", "[]"));
        assert!(has_undo_payload("[\"/tmp/a.jpg\"]", "[]"));
        assert!(has_undo_payload("[]", "[\"/tmp/a.jpg\"]"));
    }

    #[test]
    fn match_auto_forward_extracts_channel_msg_id() {
        let raw = include_str!("../../tests/fixtures/auto_forward_channel.json");
        let msg: teloxide::types::Message = serde_json::from_str(raw).unwrap();
        // 源频道用户名匹配 → 返回被转发的频道帖 msg_id(789)。
        let chan = to_recipient("@example_channel".into());
        assert_eq!(match_auto_forward(&msg, &chan), Some(789));
        // 用数字 id 匹配同一频道。
        let chan_id = to_recipient("-1002222222222".into());
        assert_eq!(match_auto_forward(&msg, &chan_id), Some(789));
        // 不匹配的频道 → None。
        let other = to_recipient("@SomeoneElse".into());
        assert_eq!(match_auto_forward(&msg, &other), None);
    }

    #[test]
    fn classify_single_vs_multi() {
        assert_eq!(
            classify_link("https://www.pixiv.net/artworks/123"),
            Some(LinkKind::Single)
        );
        assert_eq!(
            classify_link("https://www.pixiv.net/i/123"),
            Some(LinkKind::Single)
        );
        assert_eq!(
            classify_link("https://x.com/user/status/9"),
            Some(LinkKind::Single)
        );
        assert_eq!(
            classify_link("https://twitter.com/u/status/7"),
            Some(LinkKind::Single)
        );
        assert_eq!(
            classify_link("https://www.pixiv.net/users/555"),
            Some(LinkKind::Multi)
        );
        assert_eq!(
            classify_link("https://www.pixiv.net/ranking.php?mode=weekly"),
            Some(LinkKind::Multi)
        );
        assert_eq!(
            classify_link("https://x.com/i/lists/42"),
            Some(LinkKind::Multi)
        );
        // 子串伪装域名被 host 判定挡掉。
        assert_eq!(classify_link("https://evil.com/pixiv.net/artworks/1"), None);
        assert_eq!(classify_link("https://example.com/a"), None);
    }

    #[test]
    fn first_successful_telegram_batch_activates_exactly_once() {
        let mut sent = Vec::new();
        let mut activations = 0;
        let mut activate = || activations += 1;

        record_sent(&mut sent, [MessageId(10), MessageId(11)], &mut activate);
        record_sent(&mut sent, [MessageId(12)], &mut activate);

        assert_eq!(sent, vec![MessageId(10), MessageId(11), MessageId(12)]);
        assert_eq!(activations, 1);
    }
}
