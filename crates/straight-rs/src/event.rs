use crate::TrackEndReason;

/// Voice close code meaning "this voice server requires DAVE (E2EE)".
pub const DAVE_REQUIRED_CLOSE_CODE: u16 = 4017;
use serde_json::Value;
use std::sync::Arc;
use straight_rs_model::{
    self as model, Exception, GuildId, MixEndReason, PlayerState, PluginChapter, PluginLyrics,
    PluginLyricsLine, PluginSponsorSegment, SponsorBlockSegment, Stats, Track,
};

#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Event {
    NodeConnected {
        node: usize,
    },
    NodeDisconnected {
        node: usize,
    },
    Ready {
        node: usize,
        resumed: bool,
        session_id: Arc<str>,
    },
    Stats {
        node: usize,
        stats: Arc<Stats>,
    },
    PlayerUpdate {
        node: usize,
        guild: GuildId,
        state: PlayerState,
    },
    TrackStart {
        node: usize,
        guild: GuildId,
        track: Arc<Track>,
    },
    TrackEnd {
        node: usize,
        guild: GuildId,
        track: Arc<Track>,
        reason: TrackEndReason,
    },
    TrackException {
        node: usize,
        guild: GuildId,
        track: Arc<Track>,
        exception: Arc<Exception>,
    },
    TrackStuck {
        node: usize,
        guild: GuildId,
        track: Arc<Track>,
        threshold_ms: u64,
    },
    WebSocketClosed {
        node: usize,
        guild: GuildId,
        code: u16,
        reason: String,
        by_remote: bool,
    },
    MixStarted {
        node: usize,
        guild: GuildId,
        mix_id: Arc<str>,
        track: Arc<Track>,
        volume: f64,
    },
    MixEnded {
        node: usize,
        guild: GuildId,
        mix_id: Arc<str>,
        reason: MixEndReason,
    },
    SponsorBlockSegmentsLoaded {
        node: usize,
        guild: GuildId,
        segments: Arc<[SponsorBlockSegment]>,
    },
    SponsorBlockSegmentSkipped {
        node: usize,
        guild: GuildId,
        segment: Arc<SponsorBlockSegment>,
    },
    LyricsFound {
        node: usize,
        guild: GuildId,
        lyrics: Arc<PluginLyrics>,
    },
    LyricsNotFound {
        node: usize,
        guild: GuildId,
    },
    LyricsLine {
        node: usize,
        guild: GuildId,
        line: Arc<PluginLyricsLine>,
    },
    /// Lavalink SponsorBlock plugin event (see also NodeLink `SponsorBlock*`).
    SegmentsLoaded {
        node: usize,
        guild: GuildId,
        segments: Arc<[PluginSponsorSegment]>,
    },
    SegmentSkipped {
        node: usize,
        guild: GuildId,
        segment: Arc<PluginSponsorSegment>,
    },
    ChaptersLoaded {
        node: usize,
        guild: GuildId,
        chapters: Arc<[PluginChapter]>,
    },
    ChapterStarted {
        node: usize,
        guild: GuildId,
        chapter: Arc<PluginChapter>,
    },
    PlayerMigrated {
        guild: GuildId,
        from: usize,
        to: usize,
    },
    Unknown {
        node: usize,
        op: String,
        payload: Value,
    },
}

impl Event {
    pub fn guild(&self) -> Option<GuildId> {
        match self {
            Self::PlayerUpdate { guild, .. }
            | Self::TrackStart { guild, .. }
            | Self::TrackEnd { guild, .. }
            | Self::TrackException { guild, .. }
            | Self::TrackStuck { guild, .. }
            | Self::WebSocketClosed { guild, .. }
            | Self::MixStarted { guild, .. }
            | Self::MixEnded { guild, .. }
            | Self::SponsorBlockSegmentsLoaded { guild, .. }
            | Self::SponsorBlockSegmentSkipped { guild, .. }
            | Self::LyricsFound { guild, .. }
            | Self::LyricsNotFound { guild, .. }
            | Self::LyricsLine { guild, .. }
            | Self::SegmentsLoaded { guild, .. }
            | Self::SegmentSkipped { guild, .. }
            | Self::ChaptersLoaded { guild, .. }
            | Self::ChapterStarted { guild, .. }
            | Self::PlayerMigrated { guild, .. } => Some(*guild),
            _ => None,
        }
    }

    /// True when Discord closed the voice connection with code 4017: the voice server
    /// requires DAVE (end-to-end encrypted voice) and the audio server did not speak it.
    /// Upgrade Lavalink to 4.2.0+ or use NodeLink.
    pub fn is_dave_required(&self) -> bool {
        matches!(self, Self::WebSocketClosed { code, .. } if *code == DAVE_REQUIRED_CLOSE_CODE)
    }

    /// True for `TrackEnd` events after which a queue may start the next track.
    pub fn may_start_next(&self) -> bool {
        matches!(self, Self::TrackEnd { reason, .. } if reason.may_start_next())
    }

    pub(crate) fn from_model(node: usize, ev: model::Event) -> Self {
        match ev {
            model::Event::TrackStart { guild_id, track } => Self::TrackStart {
                node,
                guild: guild_id,
                track: Arc::new(track),
            },
            model::Event::TrackEnd {
                guild_id,
                track,
                reason,
            } => Self::TrackEnd {
                node,
                guild: guild_id,
                track: Arc::new(track),
                reason,
            },
            model::Event::TrackException {
                guild_id,
                track,
                exception,
            } => Self::TrackException {
                node,
                guild: guild_id,
                track: Arc::new(track),
                exception: Arc::new(exception),
            },
            model::Event::TrackStuck {
                guild_id,
                track,
                threshold_ms,
            } => Self::TrackStuck {
                node,
                guild: guild_id,
                track: Arc::new(track),
                threshold_ms,
            },
            model::Event::WebSocketClosed {
                guild_id,
                code,
                reason,
                by_remote,
            } => Self::WebSocketClosed {
                node,
                guild: guild_id,
                code,
                reason,
                by_remote,
            },
            model::Event::MixStarted {
                guild_id,
                mix_id,
                track,
                volume,
            } => Self::MixStarted {
                node,
                guild: guild_id,
                mix_id: mix_id.into(),
                track: Arc::new(track),
                volume,
            },
            model::Event::MixEnded {
                guild_id,
                mix_id,
                reason,
            } => Self::MixEnded {
                node,
                guild: guild_id,
                mix_id: mix_id.into(),
                reason,
            },
            model::Event::SponsorBlockSegmentsLoaded { guild_id, segments } => {
                Self::SponsorBlockSegmentsLoaded {
                    node,
                    guild: guild_id,
                    segments: segments.into(),
                }
            }
            model::Event::SponsorBlockSegmentSkipped { guild_id, segment } => {
                Self::SponsorBlockSegmentSkipped {
                    node,
                    guild: guild_id,
                    segment: Arc::new(segment),
                }
            }
            model::Event::LyricsFound { guild_id, lyrics } => Self::LyricsFound {
                node,
                guild: guild_id,
                lyrics: Arc::new(lyrics),
            },
            model::Event::LyricsNotFound { guild_id } => Self::LyricsNotFound {
                node,
                guild: guild_id,
            },
            model::Event::LyricsLine { guild_id, line } => Self::LyricsLine {
                node,
                guild: guild_id,
                line: Arc::new(line),
            },
            model::Event::SegmentsLoaded { guild_id, segments } => Self::SegmentsLoaded {
                node,
                guild: guild_id,
                segments: segments.into(),
            },
            model::Event::SegmentSkipped { guild_id, segment } => Self::SegmentSkipped {
                node,
                guild: guild_id,
                segment: Arc::new(segment),
            },
            model::Event::ChaptersLoaded { guild_id, chapters } => Self::ChaptersLoaded {
                node,
                guild: guild_id,
                chapters: chapters.into(),
            },
            model::Event::ChapterStarted { guild_id, chapter } => Self::ChapterStarted {
                node,
                guild: guild_id,
                chapter: Arc::new(chapter),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TrackEndReason;
    use straight_rs_model::GuildId;
    #[test]
    fn from_model_maps_fields() {
        let track: straight_rs_model::Track = serde_json::from_str(r#"{"encoded":"E","info":{"identifier":"i","isSeekable":true,"author":"a","length":1,"isStream":false,"position":0,"title":"t","uri":null,"artworkUrl":null,"isrc":null,"sourceName":"s"}}"#).unwrap();
        let e = Event::from_model(
            3,
            straight_rs_model::Event::TrackEnd {
                guild_id: GuildId(7),
                track,
                reason: TrackEndReason::Finished,
            },
        );
        assert_eq!(e.guild(), Some(GuildId(7)));
        assert!(e.may_start_next());
        assert!(matches!(e, Event::TrackEnd { node: 3, .. }));
        assert_eq!(Event::NodeDisconnected { node: 0 }.guild(), None);
    }
}
