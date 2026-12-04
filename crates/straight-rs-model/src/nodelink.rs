//! NodeLink-specific protocol types (lyrics, chapters, mixer, SponsorBlock).

use crate::{Exception, Track};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::Arc;

/// Search prefixes required for official NodeLink client compatibility.
pub const SEARCH_PREFIXES: &[&str] = &[
    "admsearch",
    "amsearch",
    "audiomack",
    "bcsearch",
    "bilibili",
    "dzsearch",
    "flowery",
    "ftts",
    "gaanasearch",
    "gdsearch",
    "gtts",
    "jssearch",
    "lfsearch",
    "mcsearch",
    "ncsearch",
    "nicovideo",
    "pdsearch",
    "shsearch",
    "speak",
    "spsearch",
    "szsearch",
    "tdsearch",
    "vksearch",
];

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LyricsLine {
    pub text: String,
    #[serde(default)]
    pub time: Option<f64>,
    #[serde(default)]
    pub duration: Option<f64>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Lyrics {
    pub synced: bool,
    #[serde(default)]
    pub lang: Option<String>,
    pub source: String,
    #[serde(default)]
    pub lines: Vec<LyricsLine>,
    /// Plain-text body when the provider does not return timed lines.
    #[serde(default)]
    pub text: Option<String>,
}

/// Result of `GET /v4/loadlyrics`.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(tag = "loadType", content = "data", rename_all = "camelCase")]
pub enum LyricsLoadResult {
    #[serde(rename = "lyrics")]
    Lyrics(Lyrics),
    #[serde(rename = "empty")]
    Empty(Value),
    #[serde(rename = "error")]
    Error(Exception),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChapterThumbnail {
    pub url: String,
    #[serde(default)]
    pub width: Option<u32>,
    #[serde(default)]
    pub height: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Chapter {
    pub title: String,
    pub start_time: u64,
    #[serde(default)]
    pub end_time: Option<u64>,
    #[serde(default)]
    pub duration: Option<u64>,
    #[serde(default)]
    pub thumbnails: Vec<ChapterThumbnail>,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MixTrack {
    pub encoded: Arc<str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_data: Option<Value>,
}

/// Body of `POST .../mix`.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AddMix {
    pub track: MixTrack,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub volume: Option<f64>,
}

/// Body of `PATCH .../mix/{mixId}`.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateMix {
    pub volume: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MixLayer {
    pub mix_id: String,
    pub track: Track,
    pub volume: f64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MixEndReason {
    Finished,
    Removed,
    Error,
    MainEnded,
    #[serde(other)]
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SponsorBlockSegment {
    pub uuid: String,
    pub start: f64,
    pub end: f64,
    pub category: String,
    pub action_type: String,
    #[serde(default)]
    pub votes: i64,
    #[serde(default)]
    pub locked: bool,
    #[serde(default)]
    pub video_duration: f64,
    #[serde(default)]
    pub description: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlayerSponsorBlockState {
    pub enabled: bool,
    pub categories: Vec<String>,
    pub action_types: Vec<String>,
    pub segments: Vec<SponsorBlockSegment>,
    #[serde(default)]
    pub last_skipped_uuid: Option<String>,
    pub skip_margin_ms: u64,
}

/// Body of `PATCH .../sponsorblock`.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateSponsorBlock {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub categories: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub action_types: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skip_margin_ms: Option<u64>,
}

/// Body of `POST .../sponsorblock`.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SetSponsorBlockSegments {
    pub segments: Vec<SponsorBlockSegment>,
}

/// `GET /v4/connection` speed sample.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionSpeed {
    pub bps: f64,
    pub kbps: f64,
    pub mbps: f64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionMetrics {
    pub speed: ConnectionSpeed,
    pub downloaded_bytes: u64,
    pub duration_seconds: f64,
    pub timestamp: u64,
}

/// `GET /v4/connection` response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConnectionStatus {
    pub status: String,
    pub metrics: ConnectionMetrics,
}

/// Payload inside `loadType: "meaning"`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MeaningData {
    pub title: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub paragraphs: Vec<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default, rename = "type")]
    pub kind: Option<String>,
}

/// `GET /v4/meaning` result.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(tag = "loadType", content = "data", rename_all = "camelCase")]
pub enum MeaningLoadResult {
    #[serde(rename = "meaning")]
    Meaning(MeaningData),
    #[serde(rename = "empty")]
    Empty(Value),
    #[serde(rename = "error")]
    Error(Exception),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TrackStreamFormat {
    #[serde(default)]
    pub itag: Option<u32>,
    #[serde(default)]
    pub mime_type: Option<String>,
    #[serde(default)]
    pub bitrate: Option<u64>,
    #[serde(default)]
    pub audio_quality: Option<String>,
}

/// `GET /v4/trackstream` JSON body.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TrackStream {
    pub url: String,
    #[serde(default)]
    pub protocol: Option<String>,
    #[serde(default)]
    pub format: Option<String>,
    #[serde(default)]
    pub formats: Vec<TrackStreamFormat>,
}
