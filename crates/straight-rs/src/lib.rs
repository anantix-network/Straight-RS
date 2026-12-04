//! Straight-RS — a fast, complete Lavalink v4 client with NodeLink support.
pub(crate) mod backoff;
pub mod balancer;
mod config;
mod error;
pub mod position;
pub mod rest;

pub use balancer::{NodeView, Strategy};
pub use config::NodeConfig;
pub use error::{Error, Result};
pub use rest::RestClient;
pub use straight_rs_model as model;
pub use straight_rs_model::{
    ChannelId, Exception, Fading, Filters, GuildId, Info, LoadResult, Severity, Stats, Track,
    TrackEndReason, TrackInfo, UpdatePlayer, UpdateTrack, UserId, VoiceState,
};

mod event;
mod gateway;
pub(crate) mod state;
mod voice;
mod voice_receive;

pub use event::{DAVE_REQUIRED_CLOSE_CODE, Event};
pub use gateway::{BoxFuture, VoiceGateway};
pub use state::PlayerSnapshot;
pub use voice::{VoiceOutcome, VoiceServerUpdate, VoiceStateUpdate};
pub use voice_receive::{
    VoiceReceive, VoiceReceiveFormat, VoiceReceiveFrame, VoiceReceiveOp, encode_frame, parse_frame,
};

/// NodeLink helpers (search prefixes and related constants).
pub mod nodelink {
    pub use straight_rs_model::{
        AddMix, Chapter, ChapterThumbnail, ConnectionMetrics, ConnectionSpeed, ConnectionStatus,
        FadeCurve, FadeSetting, Fading, Lyrics, LyricsLine, LyricsLoadResult, MeaningData,
        MeaningLoadResult, MixEndReason, MixLayer, MixTrack, PlayerSponsorBlockState,
        SEARCH_PREFIXES, SetSponsorBlockSegments, SponsorBlockSegment, TrackStream,
        TrackStreamFormat, UpdateMix, UpdateSponsorBlock,
    };
}

/// LavaSrc / LavaLyrics / Lavalink SponsorBlock plugin helpers.
pub mod lavasrc {
    pub use straight_rs_model::{
        LAVASRC_SEARCH_PREFIXES as SEARCH_PREFIXES, PluginChapter, PluginLyrics, PluginLyricsLine,
        PluginSponsorSegment,
    };
}

mod client;
mod hub;
pub mod metrics;
mod node;

pub use client::{ClientBuilder, LavalinkClient, MAX_EVENT_CAPACITY};
#[cfg(feature = "prometheus")]
pub use metrics::update_prometheus;
pub use metrics::{ClientMetrics, MetricsSnapshot};
pub use node::{Node, NodeStatus};

mod player;

pub use player::{Player, PlayerEvents};
pub mod adapters;

/// Benchmark support; not part of the public API and may change at any time.
#[doc(hidden)]
pub mod __bench {
    use crate::model::{Player, PlayerState};
    use crate::state::PlayerInner;

    /// The per-player state cell behind `Player`, for benchmarking the
    /// `playerUpdate` hot path.
    pub struct PlayerCell(PlayerInner);

    impl PlayerCell {
        pub fn new(p: &Player) -> Self {
            let inner = PlayerInner::new(p.guild_id);
            inner.apply_player(p.clone());
            Self(inner)
        }
        /// What a `playerUpdate` frame does to the player.
        pub fn apply_update(&self, st: &PlayerState) {
            self.0.apply_update(st);
        }
        pub fn position(&self) -> u64 {
            self.0.load().position_now()
        }
    }
}
