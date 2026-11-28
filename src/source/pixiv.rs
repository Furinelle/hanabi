use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;

use crate::config::{SourceCfg, SourceFilterCfg};
use crate::gallerydl::{parse_pixiv, GalleryDl};
use crate::model::MediaItem;
use crate::source::Source;
use crate::store::Store;

/// Pixiv 三类源 target 直接透传配置 URL(user/bookmarks/ranking 均为完整 URL)。
pub fn targets_for(_kind: &str, targets: &[String]) -> Vec<String> {
    targets.to_vec()
}

/// Pixiv 画师主页(`pixiv.net/users/<id>`,可带 `/artworks`、`/illustrations`、`/manga`)
/// → 可直接出作品的子页;其它链接返回 None。gallery-dl 对裸主页 `-j` 只回一个 type-6
/// Queue、不递归,解析出 0 张,所以裸主页改走 `/artworks`。
pub fn profile_works_url(url: &str) -> Option<String> {
    let rest = url.split_once("://")?.1;
    let path_part = rest.split(['?', '#']).next().unwrap_or(rest);
    let mut segs = path_part.split('/');
    let host = segs.next().unwrap_or("").to_lowercase();
    if !(host == "pixiv.net" || host.ends_with(".pixiv.net")) {
        return None;
    }
    let path: Vec<&str> = segs.filter(|s| !s.is_empty()).collect();
    let path = path.strip_prefix(&["en"]).unwrap_or(&path);
    match path {
        ["users", id] | ["users", id, "artworks"] if id.bytes().all(|b| b.is_ascii_digit()) => {
            Some(format!("https://www.pixiv.net/users/{id}/artworks"))
        }
        ["users", id, sub @ ("illustrations" | "manga")]
            if id.bytes().all(|b| b.is_ascii_digit()) =>
        {
            Some(format!("https://www.pixiv.net/users/{id}/{sub}"))
        }
        _ => None,
    }
}

pub struct PixivSource {
    cfg: SourceCfg,
    gdl: Arc<GalleryDl>,
}

impl PixivSource {
    pub fn new(cfg: SourceCfg, gdl: Arc<GalleryDl>) -> Self {
        Self { cfg, gdl }
    }
}

#[async_trait]
impl Source for PixivSource {
    fn name(&self) -> &str {
        &self.cfg.name
    }
    fn filter_cfg(&self) -> &SourceFilterCfg {
        &self.cfg.filters
    }
    async fn fetch(&self, _store: &Store) -> Result<Vec<MediaItem>> {
        let mut out = Vec::new();
        for target in targets_for(&self.cfg.kind, &self.cfg.targets) {
            let gdl = self.gdl.clone();
            let origin = self.cfg.name.clone();
            let range = self.cfg.probe_range.clone();
            let val =
                tokio::task::spawn_blocking(move || gdl.probe(&target, range.as_deref())).await??;
            out.extend(parse_pixiv(&val, &origin));
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::profile_works_url;

    #[test]
    fn profile_links_become_works_pages() {
        for (url, works) in [
            (
                "https://www.pixiv.net/users/1499614",
                "https://www.pixiv.net/users/1499614/artworks",
            ),
            (
                "https://www.pixiv.net/users/1499614?lang=zh",
                "https://www.pixiv.net/users/1499614/artworks",
            ),
            (
                "https://www.pixiv.net/en/users/1499614",
                "https://www.pixiv.net/users/1499614/artworks",
            ),
            (
                "https://www.pixiv.net/users/1499614/artworks",
                "https://www.pixiv.net/users/1499614/artworks",
            ),
            (
                "https://www.pixiv.net/users/1499614/manga",
                "https://www.pixiv.net/users/1499614/manga",
            ),
        ] {
            assert_eq!(profile_works_url(url).as_deref(), Some(works), "{url}");
        }
    }

    #[test]
    fn other_links_are_not_profiles() {
        for u in [
            "https://www.pixiv.net/users/123/bookmarks/artworks",
            "https://www.pixiv.net/artworks/141191404",
            "https://www.pixiv.net/bookmark_new_illust.php",
            "https://www.pixiv.net/users/abc",
            "https://x.com/someone",
        ] {
            assert_eq!(profile_works_url(u), None, "{u}");
        }
    }
}
