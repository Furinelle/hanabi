//! 审批卡片的「删除部分图片」次级菜单:按编号多选,删掉同帖里不要的图,再回到审批按钮。
use super::*;

/// shortcut: Telegram 一个键盘最多约 100 个按钮,只列前 96 张;真有更长的作品要挑图时再分页。
const MAX_LISTED: usize = 96;

/// 一条多图待审记录,三个列表逐张对应。
struct Pages {
    files: Vec<String>,
    originals: Vec<String>,
    /// 每张图在审批私聊里的消息 id。选择按它记,删除后重新编号也不会错位。
    photos: Vec<i32>,
    control: i32,
    caption: String,
}

/// 单图、不在待审状态,或图片与消息对不上的历史记录返回 None。
fn load(db: &rusqlite::Connection, token: i64) -> Result<Option<Pages>> {
    let row: Option<(String, String, String, String)> = db
        .query_row(
            "SELECT files, originals, msg_ids, caption FROM pending WHERE token=?1 AND state='pending'",
            [token],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let Some((files, originals, msg_ids, caption)) = row else {
        return Ok(None);
    };
    let files: Vec<String> = serde_json::from_str(&files)?;
    let originals: Vec<String> = serde_json::from_str(&originals)?;
    let mut photos: Vec<i32> = serde_json::from_str(&msg_ids)?;
    let control = photos.pop().unwrap_or(0);
    let aligned = photos.len() == files.len() && originals.len() == files.len();
    Ok((files.len() > 1 && aligned).then_some(Pages {
        files,
        originals,
        photos,
        control,
        caption,
    }))
}

pub(super) fn available(db: &rusqlite::Connection, token: i64) -> bool {
    matches!(load(db, token), Ok(Some(_)))
}

/// 从待审记录里去掉选中的图,返回剩下的。发布、入库和 /undo 都只读这条记录。
fn remove(
    db: &rusqlite::Connection,
    token: i64,
    mut pages: Pages,
    picked: &HashSet<i32>,
) -> Result<Pages> {
    let keep: Vec<bool> = pages.photos.iter().map(|id| !picked.contains(id)).collect();
    let mut kept = keep.iter();
    pages.files.retain(|_| *kept.next().unwrap());
    let mut kept = keep.iter();
    pages.originals.retain(|_| *kept.next().unwrap());
    pages.photos.retain(|id| !picked.contains(id));
    let msg_ids: Vec<i32> = pages
        .photos
        .iter()
        .copied()
        .chain([pages.control])
        .collect();
    db.execute(
        "UPDATE pending SET files=?2, originals=?3, msg_ids=?4 WHERE token=?1 AND state='pending'",
        rusqlite::params![
            token,
            serde_json::to_string(&pages.files)?,
            serde_json::to_string(&pages.originals)?,
            serde_json::to_string(&msg_ids)?,
        ],
    )?;
    Ok(pages)
}

fn picker(token: i64, pages: &Pages, picked: &HashSet<i32>) -> (String, InlineKeyboardMarkup) {
    let numbers: Vec<InlineKeyboardButton> = pages
        .photos
        .iter()
        .take(MAX_LISTED)
        .enumerate()
        .map(|(i, id)| {
            let mark = if picked.contains(id) { "❌ " } else { "" };
            InlineKeyboardButton::callback(
                format!("{mark}{}", i + 1),
                format!("pg:pick:{token}:{id}"),
            )
        })
        .collect();
    let mut rows: Vec<Vec<InlineKeyboardButton>> = numbers.chunks(5).map(<[_]>::to_vec).collect();
    rows.push(vec![
        InlineKeyboardButton::callback(
            format!("🗑 删除所选（{} 张）", picked.len()),
            format!("pg:del:{token}"),
        ),
        InlineKeyboardButton::callback("↩️ 返回", format!("pg:back:{token}")),
    ]);
    (
        format!(
            "🗑 点编号选择要删除的图片（可多选），编号按上面 {} 张图的顺序",
            pages.photos.len()
        ),
        InlineKeyboardMarkup::new(rows),
    )
}

/// 调用方已校验操作者是审批人本人。
pub(super) async fn callback(state: &Arc<ReviewState>, q: CallbackQuery) -> Result<()> {
    let data = q.data.as_deref().unwrap_or("");
    let mut parts = data.split(':').skip(1);
    let action = parts.next().unwrap_or("");
    let token: i64 = parts.next().and_then(|t| t.parse().ok()).unwrap_or(-1);
    let photo: Option<i32> = parts.next().and_then(|id| id.parse().ok());
    let has_gallery = state.gallery.is_some();

    let mut answer = String::new();
    let mut removed: Vec<MessageId> = Vec::new();
    let (pages, (text, keyboard)) = {
        // 读取和改写在同一次加锁内完成,不会与 /approve 的抢占交错。
        let db = state.db.lock().await;
        let Some(mut pages) = load(&db, token)? else {
            drop(db);
            let _ = state
                .bot
                .answer_callback_query(q.id)
                .text("该条已失效或正在发布")
                .await;
            return Ok(());
        };
        let mut selections = state.picked_pages.lock().unwrap();
        let picked = selections.entry(token).or_default();
        let mut done = action == "back";
        match action {
            "open" => picked.clear(),
            "pick" => {
                if let Some(id) = photo.filter(|id| pages.photos.contains(id)) {
                    if !picked.remove(&id) {
                        picked.insert(id);
                    }
                }
            }
            "del" if picked.is_empty() => answer = "请先点编号选择要删除的图片".into(),
            "del" if picked.len() == pages.photos.len() => {
                answer = "不能全部删除；整条都不要请返回后点「❌ 丢弃」".into();
            }
            "del" => {
                pages = remove(&db, token, pages, picked)?;
                removed = picked.iter().copied().map(MessageId).collect();
                answer = format!(
                    "🗑 已删除 {} 张，剩 {} 张",
                    removed.len(),
                    pages.photos.len()
                );
                done = true;
            }
            _ => {}
        }
        let view = if done {
            selections.remove(&token);
            (
                control_text(pages.photos.len()),
                review_keyboard(token, pages.photos.len() > 1, has_gallery),
            )
        } else {
            picker(token, &pages, picked)
        };
        (pages, view)
    };
    let _ = state.bot.answer_callback_query(q.id).text(answer).await;

    let control = MessageId(pages.control);
    if removed.is_empty() {
        if let Err(error) = state
            .bot
            .edit_message_text(state.review_chat.clone(), control, text)
            .reply_markup(keyboard)
            .await
        {
            if !error.to_string().contains("message is not modified") {
                return Err(error.into());
            }
        }
        return Ok(());
    }
    // 逐条删消息可能遇到限流等待,放后台,不阻塞轮询。
    let state = state.clone();
    tokio::spawn(async move {
        // 作品说明挂在第一张图上:先写到剩下的首图,再删图,说明不会随图消失。
        let caption = album_caption(pages.photos.len(), &pages.caption);
        if let Err(error) = tg_retry(|| {
            state
                .bot
                .edit_message_caption(state.review_chat.clone(), MessageId(pages.photos[0]))
                .caption(caption.clone())
                .parse_mode(ParseMode::Html)
        })
        .await
        {
            tracing::warn!(%error, token, "删图后更新审批说明失败");
        }
        cleanup_review_messages(&state, &removed).await;
        if let Err(error) = tg_retry(|| {
            state
                .bot
                .edit_message_text(state.review_chat.clone(), control, text.clone())
                .reply_markup(keyboard.clone())
        })
        .await
        {
            tracing::warn!(%error, token, "删图后恢复审批按钮失败");
        }
    });
    Ok(())
}
