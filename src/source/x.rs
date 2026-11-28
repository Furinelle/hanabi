use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use serde_json::Value;

use crate::config::{SourceCfg, SourceFilterCfg};
use crate::gallerydl::GalleryDl;
use crate::model::{Author, ImageRef, MediaItem, SourceKind};
use crate::source::Source;
use crate::store::Store;

/// X 画师主页(`x.com/<user>`,可带 `/media`)→ media 时间线;其它链接返回 None。
/// gallery-dl 对裸主页只回一个 Queue(type 6,指向 /timeline),`-j` 不递归 → 解析出 0 张图;
/// `/media` 子页直接给 type-3 文件项。
pub fn profile_works_url(url: &str) -> Option<String> {
    let rest = url.split_once("://")?.1;
    // 去掉 query/fragment,再按 / 切。
    let path_part = rest.split(['?', '#']).next().unwrap_or(rest);
    let mut segs = path_part.split('/');
    let host = segs.next().unwrap_or("").to_lowercase();
    let is_x = host == "x.com"
        || host.ends_with(".x.com")
        || host == "twitter.com"
        || host.ends_with(".twitter.com");
    if !is_x {
        return None;
    }
    let path_segs: Vec<&str> = segs.filter(|s| !s.is_empty()).collect();
    // 保留子页/特殊路径,不当用户名处理。
    const RESERVED: &[&str] = &[
        "i",
        "status",
        "media",
        "likes",
        "with_replies",
        "home",
        "search",
        "explore",
        "notifications",
        "messages",
        "settings",
        "hashtag",
    ];
    match path_segs[..] {
        [user] | [user, "media"] if !RESERVED.contains(&user) => {
            Some(format!("https://x.com/{user}/media"))
        }
        _ => None,
    }
}

/// 下载时把图片尺寸设为最高画质(size=orig)。
pub fn download_extra(size: Option<&str>) -> Vec<String> {
    match size {
        Some(s) => vec!["-o".into(), format!("extractor.twitter.size={s}")],
        None => vec![],
    }
}

pub fn parse_twitter(root: &Value, origin: &str) -> Vec<MediaItem> {
    let arr = match root.as_array() {
        Some(a) => a,
        None => return Vec::new(),
    };
    let mut by_id: std::collections::BTreeMap<String, MediaItem> =
        std::collections::BTreeMap::new();
    let mut order: Vec<String> = Vec::new();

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
        let id = match meta.get("tweet_id").and_then(|v| v.as_u64()) {
            Some(n) => n.to_string(),
            None => continue,
        };
        let image = ImageRef {
            url,
            referer: None,
            fallback_urls: vec![],
        };
        if let Some(existing) = by_id.get_mut(&id) {
            existing.images.push(image);
            continue;
        }
        let author = meta.get("author");
        // gallery-dl twitter 提取器的字段语义与直觉相反(twitter.py _transform_user):
        // name = screen_name(@handle)、nick = 显示名。展示用 nick,拼链接用 name。
        let author_name = author
            .and_then(|a| a.get("nick"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let handle = author
            .and_then(|a| a.get("name"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let tags = meta
            .get("hashtags")
            .and_then(|v| v.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|t| t.as_str().map(String::from))
                    .collect()
            })
            .unwrap_or_default();
        let item = MediaItem {
            source: SourceKind::X,
            source_id: id.clone(),
            author: Author {
                name: author_name,
                url: format!("https://x.com/{handle}"),
            },
            title: meta
                .get("content")
                .and_then(|v| v.as_str())
                .map(String::from),
            url: format!("https://x.com/i/status/{id}"),
            tags,
            bookmark_count: meta
                .get("favorite_count")
                .and_then(|v| v.as_u64())
                .map(|n| n as u32),
            // X 的 sensitive=true 即敏感/R18 内容;此前写死 false 会让敏感推文漏过滤。
            is_r18: meta
                .get("sensitive")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
            pixiv_type: None,
            page_count: 1,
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
    for it in &mut items {
        it.page_count = it.images.len() as u32;
    }
    items
}

pub struct XSource {
    cfg: SourceCfg,
    gdl: Arc<GalleryDl>,
}

impl XSource {
    pub fn new(cfg: SourceCfg, gdl: Arc<GalleryDl>) -> Self {
        Self { cfg, gdl }
    }
}

#[async_trait]
impl Source for XSource {
    fn name(&self) -> &str {
        &self.cfg.name
    }
    fn filter_cfg(&self) -> &SourceFilterCfg {
        &self.cfg.filters
    }
    async fn fetch(&self, _store: &Store) -> Result<Vec<MediaItem>> {
        let mut out = Vec::new();
        for target in self.cfg.targets.clone() {
            let gdl = self.gdl.clone();
            let origin = self.cfg.name.clone();
            let range = self.cfg.probe_range.clone();
            let val =
                tokio::task::spawn_blocking(move || gdl.probe(&target, range.as_deref())).await??;
            out.extend(parse_twitter(&val, &origin));
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::profile_works_url;

    #[test]
    fn profile_links_become_media() {
        for (url, media) in [
            (
                "https://x.com/misonyeo_s2_?s=21",
                "https://x.com/misonyeo_s2_/media",
            ),
            ("https://x.com/chiyuran", "https://x.com/chiyuran/media"),
            (
                "https://x.com/chiyuran/media",
                "https://x.com/chiyuran/media",
            ),
            ("https://twitter.com/someone", "https://x.com/someone/media"),
        ] {
            assert_eq!(profile_works_url(url).as_deref(), Some(media), "{url}");
        }
    }

    #[test]
    fn other_links_are_not_profiles() {
        // 单作品 / list / 搜索 / 非 X 一律不是主页。
        for u in [
            "https://x.com/user/status/123",
            "https://x.com/user/likes",
            "https://x.com/i/lists/42",
            "https://x.com/search?q=a",
            "https://www.pixiv.net/users/555",
            "https://example.com/foo",
        ] {
            assert_eq!(profile_works_url(u), None, "{u}");
        }
    }
}
