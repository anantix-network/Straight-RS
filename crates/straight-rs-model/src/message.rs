use crate::nodelink::{MixEndReason, SponsorBlockSegment};
use crate::plugins::{PluginChapter, PluginLyrics, PluginLyricsLine, PluginSponsorSegment};
use crate::{Exception, GuildId, PlayerState, Stats, Track};
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Ready {
    pub resumed: bool,
    pub session_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlayerUpdate {
    pub guild_id: GuildId,
    pub state: PlayerState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum TrackEndReason {
    Finished,
    LoadFailed,
    Stopped,
    Replaced,
    Cleanup,
}

impl TrackEndReason {
    /// Whether the next track in a queue may be started.
    pub fn may_start_next(self) -> bool {
        matches!(self, Self::Finished | Self::LoadFailed)
    }
}

#[derive(Clone, Debug, PartialEq, Deserialize)]
#[serde(tag = "type")]
pub enum Event {
    #[serde(rename = "TrackStartEvent", rename_all = "camelCase")]
    TrackStart { guild_id: GuildId, track: Track },
    #[serde(rename = "TrackEndEvent", rename_all = "camelCase")]
    TrackEnd {
        guild_id: GuildId,
        track: Track,
        reason: TrackEndReason,
    },
    #[serde(rename = "TrackExceptionEvent", rename_all = "camelCase")]
    TrackException {
        guild_id: GuildId,
        track: Track,
        exception: Exception,
    },
    #[serde(rename = "TrackStuckEvent", rename_all = "camelCase")]
    TrackStuck {
        guild_id: GuildId,
        track: Track,
        threshold_ms: u64,
    },
    #[serde(rename = "WebSocketClosedEvent", rename_all = "camelCase")]
    WebSocketClosed {
        guild_id: GuildId,
        code: u16,
        reason: String,
        by_remote: bool,
    },
    #[serde(rename = "MixStartedEvent", rename_all = "camelCase")]
    MixStarted {
        guild_id: GuildId,
        mix_id: String,
        track: Track,
        volume: f64,
    },
    #[serde(rename = "MixEndedEvent", rename_all = "camelCase")]
    MixEnded {
        guild_id: GuildId,
        mix_id: String,
        reason: MixEndReason,
    },
    #[serde(rename = "SponsorBlockSegmentsLoadedEvent", rename_all = "camelCase")]
    SponsorBlockSegmentsLoaded {
        guild_id: GuildId,
        segments: Vec<SponsorBlockSegment>,
    },
    #[serde(rename = "SponsorBlockSegmentSkippedEvent", rename_all = "camelCase")]
    SponsorBlockSegmentSkipped {
        guild_id: GuildId,
        segment: SponsorBlockSegment,
    },
    /// LavaLyrics: lyrics resolved for the subscribed player.
    #[serde(rename = "LyricsFoundEvent", rename_all = "camelCase")]
    LyricsFound {
        guild_id: GuildId,
        lyrics: PluginLyrics,
    },
    /// LavaLyrics: no lyrics for the subscribed player.
    #[serde(rename = "LyricsNotFoundEvent", rename_all = "camelCase")]
    LyricsNotFound { guild_id: GuildId },
    /// LavaLyrics timed line (`LineUpdateEvent`).
    #[serde(rename = "LineUpdateEvent", rename_all = "camelCase")]
    LyricsLine {
        guild_id: GuildId,
        line: PluginLyricsLine,
    },
    /// Lavalink SponsorBlock plugin (not NodeLink's richer segment event).
    #[serde(rename = "SegmentsLoaded", rename_all = "camelCase")]
    SegmentsLoaded {
        guild_id: GuildId,
        segments: Vec<PluginSponsorSegment>,
    },
    #[serde(rename = "SegmentSkipped", rename_all = "camelCase")]
    SegmentSkipped {
        guild_id: GuildId,
        segment: PluginSponsorSegment,
    },
    #[serde(rename = "ChaptersLoaded", rename_all = "camelCase")]
    ChaptersLoaded {
        guild_id: GuildId,
        chapters: Vec<PluginChapter>,
    },
    #[serde(rename = "ChapterStarted", rename_all = "camelCase")]
    ChapterStarted {
        guild_id: GuildId,
        chapter: PluginChapter,
    },
}

impl Event {
    pub fn guild_id(&self) -> GuildId {
        match self {
            Self::TrackStart { guild_id, .. }
            | Self::TrackEnd { guild_id, .. }
            | Self::TrackException { guild_id, .. }
            | Self::TrackStuck { guild_id, .. }
            | Self::WebSocketClosed { guild_id, .. }
            | Self::MixStarted { guild_id, .. }
            | Self::MixEnded { guild_id, .. }
            | Self::SponsorBlockSegmentsLoaded { guild_id, .. }
            | Self::SponsorBlockSegmentSkipped { guild_id, .. }
            | Self::LyricsFound { guild_id, .. }
            | Self::LyricsNotFound { guild_id, .. }
            | Self::LyricsLine { guild_id, .. }
            | Self::SegmentsLoaded { guild_id, .. }
            | Self::SegmentSkipped { guild_id, .. }
            | Self::ChaptersLoaded { guild_id, .. }
            | Self::ChapterStarted { guild_id, .. } => *guild_id,
        }
    }
}

// Boxing would make the public enum awkward to match on; messages are short-lived and parsed once.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq)]
pub enum WsMessage {
    Ready(Ready),
    PlayerUpdate(PlayerUpdate),
    Stats(Stats),
    Event(Event),
    /// Unknown op / unknown event type / malformed known message (plugins).
    Unknown {
        op: String,
        payload: Value,
    },
}

// Private mirror of `WsMessage`; same trade-off, boxing would only add allocations.
#[allow(clippy::large_enum_variant)]
#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "camelCase")]
enum Known {
    Ready(Ready),
    PlayerUpdate(PlayerUpdate),
    Stats(Stats),
    Event(Event),
}

impl WsMessage {
    /// Errors only when `text` is not valid JSON.
    pub fn parse(text: &str) -> Result<Self, serde_json::Error> {
        if let Ok(known) = serde_json::from_str::<Known>(text) {
            return Ok(match known {
                Known::Ready(v) => Self::Ready(v),
                Known::PlayerUpdate(v) => Self::PlayerUpdate(v),
                Known::Stats(v) => Self::Stats(v),
                Known::Event(v) => Self::Event(v),
            });
        }
        let payload: Value = serde_json::from_str(text)?;
        let op = payload
            .get("op")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        Ok(Self::Unknown { op, payload })
    }
}

/// Lavalink REST error body.
#[derive(Clone, Debug, PartialEq, Deserialize)]
pub struct RestError {
    #[serde(default)]
    pub status: u16,
    #[serde(default)]
    pub error: String,
    #[serde(default)]
    pub message: String,
    #[serde(default)]
    pub path: String,
}
