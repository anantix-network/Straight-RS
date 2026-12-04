//! Thin worker-plugin wrapper around [`straight_rs_queue`].
//!
//! The queue logic lives in the `straight-rs-queue` crate. This example shows how
//! to register a [`WorkerPlugin`] that drives that queue from worker events.
//!
//! ```ignore
//! let plugin = QueuePlugin::new();
//! let queues = plugin.queues();
//! let worker = WorkerBuilder::new(config, gateway)
//!     .optional_plugin(plugin)
//!     .build()
//!     .await?;
//! queues.enqueue(guild, track)?;
//! ```

use std::sync::Arc;
use straight_rs::model::Track;
use straight_rs_model::GuildId;
use straight_rs_queue::{QueueError, QueueManager};
use straight_rs_worker::{
    PluginError, PluginFuture, PluginTrack, WorkerContext, WorkerEvent, WorkerPlugin,
};

/// Worker plugin that advances [`QueueManager`] on `TrackEnd`.
pub struct QueuePlugin {
    queues: QueueManager,
}

impl QueuePlugin {
    pub fn new() -> Self {
        Self {
            queues: QueueManager::new(),
        }
    }

    pub fn with_manager(queues: QueueManager) -> Self {
        Self { queues }
    }

    pub fn queues(&self) -> QueueManager {
        self.queues.clone()
    }

    /// Enqueue a [`PluginTrack`] (worker HTTP / plugin shape).
    pub fn enqueue_plugin_track(
        &self,
        guild: GuildId,
        track: PluginTrack,
    ) -> Result<(), QueueError> {
        self.queues.enqueue(guild, plugin_to_track(track))
    }
}

impl Default for QueuePlugin {
    fn default() -> Self {
        Self::new()
    }
}

impl WorkerPlugin for QueuePlugin {
    fn name(&self) -> &'static str {
        "queue"
    }

    fn on_start(&self, _context: WorkerContext) -> PluginFuture<'_> {
        Box::pin(async { Ok(()) })
    }

    fn on_event(&self, context: WorkerContext, event: WorkerEvent) -> PluginFuture<'_> {
        Box::pin(async move {
            let WorkerEvent::TrackEnd {
                guild,
                may_start_next,
                track,
                ..
            } = event
            else {
                return Ok(());
            };
            if !may_start_next {
                return Ok(());
            }
            let finished = plugin_to_track(track);
            let Some(next) = self.queues.next_after_end(guild, &finished, true) else {
                return Ok(());
            };
            context
                .player(guild)
                .play_encoded(&next.encoded)
                .await
                .map_err(|_| PluginError::new("failed to start next queued track"))
        })
    }

    fn on_shutdown(&self, _context: WorkerContext) -> PluginFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

fn plugin_to_track(t: PluginTrack) -> Track {
    use serde_json::json;
    use straight_rs_model::TrackInfo;
    Track {
        encoded: t.encoded.clone(),
        info: TrackInfo {
            identifier: t.title.to_string(),
            is_seekable: !t.is_stream,
            author: t.author.to_string(),
            length: t.length_ms,
            is_stream: t.is_stream,
            position: 0,
            title: t.title.to_string(),
            uri: None,
            artwork_url: None,
            isrc: None,
            source_name: t.source_name.to_string(),
        },
        plugin_info: json!({}),
        user_data: json!({}),
    }
}

fn main() {
    let plugin = QueuePlugin::new();
    println!(
        "constructed plugin `{}`; register with WorkerBuilder::plugin(..) or \
         optional_plugin(..). Queue logic: straight-rs-queue.",
        plugin.name()
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pt(encoded: &str) -> PluginTrack {
        PluginTrack {
            encoded: Arc::<str>::from(encoded),
            title: Arc::<str>::from("t"),
            author: Arc::<str>::from("a"),
            length_ms: 1,
            is_stream: false,
            source_name: Arc::<str>::from("s"),
        }
    }

    #[test]
    fn enqueue_via_plugin_handle() {
        let p = QueuePlugin::new();
        p.enqueue_plugin_track(GuildId(1), pt("a")).unwrap();
        assert_eq!(p.queues().len(GuildId(1)), 1);
    }
}
