use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::Command;

use anyhow::{Context, Result};
use serde_json::Value;

use crate::model::{Author, ImageRef, MediaItem, PixivType, SourceKind};

const PIXIV_REFERER: &str = "https://www.pixiv.net/";

fn pixiv_type(s: &str) -> Option<PixivType> {
    match s {
        "illust" => Some(PixivType::Illust),
        "manga" => Some(PixivType::Manga),
        "ugoira" => Some(PixivType::Ugoira),
        _ => None,
    }
}

fn str_field(meta: &Value, key: &str) -> Option<String> {
    meta.get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.to_string())
}

fn u32_field(meta: &Value, key: &str) -> Option<u32> {
    meta.get(key).and_then(|v| v.as_u64()).map(|n| n as u32)
}

fn tags_field(meta: &Value) -> Vec<String> {
    meta.get("tags")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|t| t.as_str().map(|s| s.to_string()))
                .collect()
        })
        .unwrap_or_default()
}

/// 解析 gallery-dl `-j` 的 pixiv 输出，按作品 id 分组成 MediaItem。
pub fn parse_pixiv(root: &Value, origin: &str) -> Vec<MediaItem> {
    let mut order: Vec<String> = Vec::new();
    let mut by_id: BTreeMap<String, MediaItem> = BTreeMap::new();

    let arr = match root.as_array() {
        Some(a) => a,
        None => return Vec::new(),
    };

    for elem in arr {
        let tuple = match elem.as_array() {
            Some(t) if t.len() >= 3 => t,
            _ => continue,
        };
        if tuple[0].as_u64() != Some(3) {
            continue;
        }
        let url = match tuple[1].as_str() {
            Some(u) => u.to_string(),
            None => continue,
        };
        let meta = &tuple[2];
        let id = match meta.get("id").and_then(|v| v.as_u64()) {
            Some(n) => n.to_string(),
            None => continue,
        };

        let image = ImageRef {
            url,
            referer: Some(PIXIV_REFERER.to_string()),
            fallback_urls: vec![],
        };

        if let Some(existing) = by_id.get_mut(&id) {
            existing.images.push(image);
            continue;
        }

        let user = meta.get("user");
        let author_name = user
            .and_then(|u| u.get("name"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let author_id = user.and_then(|u| u.get("id")).and_then(|v| v.as_u64());
        let author_url = match author_id {
            Some(uid) => format!("https://www.pixiv.net/users/{uid}"),
            None => String::new(),
        };

        // AI 生成作品(pixiv illust_ai_type==2)打标:置于 tag 首位,渲染为 #AI生成
        // (放最前避免被 caption 的 take(6) 截掉)。
        let mut tags = tags_field(meta);
        if u32_field(meta, "illust_ai_type") == Some(2) {
            tags.insert(0, "AI生成".to_string());
        }
        let item = MediaItem {
            source: SourceKind::Pixiv,
            source_id: id.clone(),
            author: Author {
                name: author_name,
                url: author_url,
            },
            title: str_field(meta, "title"),
            url: format!("https://www.pixiv.net/artworks/{id}"),
            tags,
            bookmark_count: u32_field(meta, "total_bookmarks"),
            is_r18: u32_field(meta, "x_restrict").is_some_and(|x| x > 0),
            pixiv_type: str_field(meta, "type").and_then(|s| pixiv_type(&s)),
            page_count: u32_field(meta, "page_count").unwrap_or(1),
            images: vec![image],
            origin: origin.to_string(),
        };
        order.push(id.clone());
        by_id.insert(id, item);
    }

    let mut items: Vec<MediaItem> = order
        .into_iter()
        .filter_map(|id| by_id.remove(&id))
        .collect();
    // page_count 字段缺失或低于实际抓到的图片数时,以实际图片数为准,
    // 避免多图作品因字段不准绕过 PageCountFilter。
    for it in &mut items {
        let n = it.images.len() as u32;
        if it.page_count < n {
            it.page_count = n;
        }
    }
    items
}

pub struct GalleryDl {
    pub config_path: String,
    pub probe_range: String,
}

impl GalleryDl {
    /// `-j` 拉元数据(不下载),返回顶层 JSON。`range` 为空时用全局 `probe_range`。
    pub fn probe(&self, target: &str, range: Option<&str>) -> Result<Value> {
        self.probe_by("--range", range.unwrap_or(&self.probe_range), target)
    }

    /// 只取最新的前 `posts` 个作品;按作品计数,多图作品只占一个名额。
    pub fn probe_posts(&self, target: &str, posts: usize) -> Result<Value> {
        self.probe_by("--post-range", &format!("1-{posts}"), target)
    }

    fn probe_by(&self, flag: &str, range: &str, target: &str) -> Result<Value> {
        let out = Command::new("gallery-dl")
            .args(["--config", &self.config_path, "-j", flag, range, target])
            .output()
            .context("启动 gallery-dl 失败,确认已安装并在 PATH")?;
        if !out.status.success() {
            anyhow::bail!(
                "gallery-dl probe 失败 ({}): {}",
                out.status,
                String::from_utf8_lossy(&out.stderr)
            );
        }
        let val: Value =
            serde_json::from_slice(&out.stdout).context("解析 gallery-dl JSON 失败")?;
        reject_error_only(val)
    }

    /// 下载指定作品到 dir,返回该次落地的文件路径。
    pub fn download(
        &self,
        work_url: &str,
        dir: &std::path::Path,
        extra: &[String],
    ) -> Result<Vec<PathBuf>> {
        let before = list_files(dir);
        let mut cmd = Command::new("gallery-dl");
        cmd.args(["--config", &self.config_path, "-D"])
            .arg(dir)
            .args(extra)
            .arg(work_url);
        let out = cmd.output().context("启动 gallery-dl 下载失败")?;
        if !out.status.success() {
            anyhow::bail!(
                "gallery-dl download 失败 ({}): {}",
                out.status,
                String::from_utf8_lossy(&out.stderr)
            );
        }
        let after = list_files(dir);
        let mut files: Vec<PathBuf> = after.into_iter().filter(|p| !before.contains(p)).collect();
        // Directory order is arbitrary; pages go in their numbered order.
        files.sort_by_cached_key(|path| page_order(path));
        Ok(files)
    }
}

/// The file name with every number zero-padded, so page 2 sorts before page 10.
fn page_order(path: &std::path::Path) -> String {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let mut key = String::with_capacity(name.len() + 40);
    let mut rest = &*name;
    while let Some(start) = rest.find(|c: char| c.is_ascii_digit()) {
        key.push_str(&rest[..start]);
        let digits = rest[start..]
            .find(|c: char| !c.is_ascii_digit())
            .map_or(rest.len(), |len| start + len);
        key.push_str(&format!("{:0>20}", &rest[start..digits]));
        rest = &rest[digits..];
    }
    key.push_str(rest);
    key
}

/// gallery-dl 认证失败(含 Pixiv 维护期 token 接口 503,被报成 Invalid refresh token)时仍以 0 退出,
/// 只在 JSON 里留 `[-1, {error, message}]`;
/// 不拦下会被当成"没有新作",整个源静默停摆。取到部分作品时保留结果,只告警。
fn reject_error_only(val: Value) -> Result<Value> {
    let entries = val.as_array().map(Vec::as_slice).unwrap_or_default();
    let kind = |e: &Value| e.get(0).and_then(Value::as_i64);
    if let Some(err) = entries.iter().find(|e| kind(e) == Some(-1)) {
        let detail = err.get(1).map(Value::to_string).unwrap_or_default();
        if !entries.iter().any(|e| kind(e) == Some(3)) {
            anyhow::bail!("gallery-dl 报错: {detail}");
        }
        tracing::warn!(error = %detail, "gallery-dl 部分失败,保留已取到的作品");
    }
    Ok(val)
}

fn list_files(dir: &std::path::Path) -> Vec<PathBuf> {
    std::fs::read_dir(dir)
        .map(|rd| rd.filter_map(|e| e.ok().map(|e| e.path())).collect())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{PixivType, SourceKind};

    #[test]
    fn downloaded_pages_sort_by_page_number() {
        let mut files: Vec<PathBuf> = [
            "2124426457439175078_4.jpg",
            "123_p10.png",
            "2124426457439175078_1.jpg",
            "123_p2.png",
            "123_p0.png",
            "2124426457439175078_2.png",
        ]
        .map(|name| PathBuf::from("/d").join(name))
        .into();
        files.sort_by_cached_key(|path| page_order(path));
        let names: Vec<_> = files
            .iter()
            .map(|p| p.file_name().unwrap().to_str().unwrap())
            .collect();
        assert_eq!(
            names,
            [
                "123_p0.png",
                "123_p2.png",
                "123_p10.png",
                "2124426457439175078_1.jpg",
                "2124426457439175078_2.png",
                "2124426457439175078_4.jpg",
            ]
        );
    }

    #[test]
    fn parse_pixiv_groups_by_id() {
        let raw = include_str!("../tests/fixtures/pixiv_dump.json");
        let val: serde_json::Value = serde_json::from_str(raw).unwrap();
        let items = parse_pixiv(&val, "fav_artists");

        assert_eq!(items.len(), 2);

        let a = items.iter().find(|i| i.source_id == "123").unwrap();
        assert_eq!(a.source, SourceKind::Pixiv);
        assert_eq!(a.title.as_deref(), Some("湖と少女"));
        assert_eq!(a.pixiv_type, Some(PixivType::Illust));
        assert_eq!(a.page_count, 2);
        assert_eq!(a.bookmark_count, Some(800));
        assert!(!a.is_r18);
        assert_eq!(a.tags, vec!["原神".to_string(), "風景".to_string()]);
        assert_eq!(a.images.len(), 2);
        assert_eq!(a.author.name, "画师A");
        assert_eq!(a.author.url, "https://www.pixiv.net/users/555");
        assert_eq!(a.url, "https://www.pixiv.net/artworks/123");
        assert_eq!(
            a.images[0].referer.as_deref(),
            Some("https://www.pixiv.net/")
        );

        let b = items.iter().find(|i| i.source_id == "124").unwrap();
        assert_eq!(b.pixiv_type, Some(PixivType::Manga));
        assert!(b.is_r18);
    }

    #[test]
    fn error_only_output_is_a_failure() {
        let auth = serde_json::json!([[-1, {"error": "AuthenticationError", "message": "Invalid refresh token"}]]);
        let err = reject_error_only(auth).unwrap_err().to_string();
        assert!(err.contains("Invalid refresh token"), "{err}");

        let partial = serde_json::json!([[3, "https://i.pximg.net/a.png", {"id": 1}], [-1, {"error": "HttpError"}]]);
        assert!(reject_error_only(partial).is_ok());
        assert!(reject_error_only(serde_json::json!([])).is_ok());
    }

    #[test]
    fn parse_pixiv_tags_ai_generated() {
        // illust_ai_type==2 → tag 首位插入 AI生成;==1 不插。
        let ai = serde_json::json!([[3, "https://i.pximg.net/a.png", {
            "id": 999, "title": "t", "type": "illust",
            "tags": ["原神"], "illust_ai_type": 2,
            "user": {"id": 1, "name": "a"}
        }]]);
        let items = parse_pixiv(&ai, "test");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].tags.first().map(String::as_str), Some("AI生成"));

        let not_ai = serde_json::json!([[3, "https://i.pximg.net/b.png", {
            "id": 1000, "title": "t", "type": "illust",
            "tags": ["原神"], "illust_ai_type": 1,
            "user": {"id": 1, "name": "a"}
        }]]);
        let items = parse_pixiv(&not_ai, "test");
        assert_eq!(items[0].tags, vec!["原神".to_string()]);
    }
}
