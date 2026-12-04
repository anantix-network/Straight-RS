//! Types for common Lavalink plugins (LavaLyrics, SponsorBlock, LavaSrc).
//!
//! Distinct from NodeLink built-ins in [`crate::nodelink`].

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Common LavaSrc search prefixes (pass any as `identifier` to `load`).
pub const LAVASRC_SEARCH_PREFIXES: &[&str] = &[
    "spsearch", "sprec", "amsearch", "dzsearch", "dzisrc", "ymsearch", "ftts", "ymrec", "scsearch",
    "screc",
];

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginLyricsLine {
    #[serde(default)]
    pub timestamp: Option<u64>,
    #[serde(default)]
    pub duration: Option<u64>,
    /// Timed line text (`line` in LavaLyrics payloads).
    #[serde(default, alias = "text")]
    pub line: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginLyrics {
    #[serde(default)]
    pub source_name: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub text: Option<String>,
    #[serde(default)]
    pub lines: Vec<PluginLyricsLine>,
    #[serde(default)]
    pub plugin: Value,
}

/// Lavalink SponsorBlock plugin segment (simpler than NodeLink's full segment).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginSponsorSegment {
    pub category: String,
    pub start: i64,
    pub end: i64,
}

/// Chapter from the Lavalink SponsorBlock / chapter plugin events.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginChapter {
    pub name: String,
    pub start: i64,
    #[serde(default)]
    pub end: Option<i64>,
    #[serde(default)]
    pub private: bool,
}
