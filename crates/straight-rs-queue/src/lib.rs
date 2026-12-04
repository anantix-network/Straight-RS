//! Per-guild playback queue for Straight-RS.
//!
//! Owns only track order and loop mode. Does not touch Discord voice or the
//! Gateway — [`QueueDriver`] calls [`Player::play`] / [`Player::stop`] on
//! `TrackEnd { may_start_next }` events.
//!
//! ```ignore
//! let queues = QueueManager::new();
//! let driver = QueueDriver::spawn(client.clone(), queues.clone());
//! queues.enqueue(guild, track)?;
//! ```

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
};

use straight_rs::{Event, LavalinkClient, Player, Result as LavalinkResult};
use straight_rs_model::{GuildId, Track};
use thiserror::Error;
use tokio::sync::broadcast;
use tracing::{debug, warn};

/// Default max tracks queued per guild.
pub const DEFAULT_MAX_QUEUE_LEN: usize = 100;

/// How the queue behaves after a track ends.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum LoopMode {
    #[default]
    Off,
    Track,
    Queue,
}

#[derive(Clone, Debug, Error)]
pub enum QueueError {
    #[error("guild queue is full (max {0})")]
    Full(usize),
}

/// In-memory FIFO for one guild.
#[derive(Clone, Debug)]
pub struct GuildQueue {
    tracks: VecDeque<Track>,
    /// Track currently playing for this guild (for Track / Queue loop).
    current: Option<Track>,
    loop_mode: LoopMode,
    max_len: usize,
}

impl GuildQueue {
    pub fn new(max_len: usize) -> Self {
        Self {
            tracks: VecDeque::new(),
            current: None,
            loop_mode: LoopMode::Off,
            max_len: max_len.max(1),
        }
    }

    pub fn len(&self) -> usize {
        self.tracks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.tracks.is_empty()
    }

    pub fn max_len(&self) -> usize {
        self.max_len
    }

    pub fn loop_mode(&self) -> LoopMode {
        self.loop_mode
    }

    pub fn set_loop_mode(&mut self, mode: LoopMode) {
        self.loop_mode = mode;
    }

    pub fn current(&self) -> Option<&Track> {
        self.current.as_ref()
    }

    pub fn tracks(&self) -> &VecDeque<Track> {
        &self.tracks
    }

    /// Push to the end. Returns [`QueueError::Full`] when at capacity.
    pub fn enqueue(&mut self, track: Track) -> Result<(), QueueError> {
        if self.tracks.len() >= self.max_len {
            return Err(QueueError::Full(self.max_len));
        }
        self.tracks.push_back(track);
        Ok(())
    }

    pub fn clear(&mut self) {
        self.tracks.clear();
    }

    pub fn shuffle(&mut self) {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        // Fisher–Yates with a cheap seed (no rand dep in this crate).
        let mut seed = {
            let mut h = DefaultHasher::new();
            self.tracks.len().hash(&mut h);
            if let Some(t) = self.tracks.front() {
                t.encoded.hash(&mut h);
            }
            h.finish()
        };
        for i in (1..self.tracks.len()).rev() {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let j = (seed as usize) % (i + 1);
            self.tracks.swap(i, j);
        }
    }

    /// Drop the front track (skip without playing).
    pub fn skip_queued(&mut self) -> Option<Track> {
        self.tracks.pop_front()
    }

    /// Mark `track` as currently playing (call when you start playback).
    pub fn set_current(&mut self, track: Option<Track>) {
        self.current = track;
    }

    /// Next track after a finished one, honoring loop mode.
    ///
    /// Called when `may_start_next` is true. For [`LoopMode::Track`], requeues
    /// the finished track. For [`LoopMode::Queue`], appends it to the end then
    /// pops the next.
    pub fn next_after_end(&mut self, finished: &Track, may_start_next: bool) -> Option<Track> {
        if !may_start_next {
            return None;
        }
        match self.loop_mode {
            LoopMode::Track => {
                let again = self.current.clone().unwrap_or_else(|| finished.clone());
                self.current = Some(again.clone());
                Some(again)
            }
            LoopMode::Queue => {
                let recycled = self.current.clone().unwrap_or_else(|| finished.clone());
                // Ignore capacity for recycle so loop never stalls.
                self.tracks.push_back(recycled);
                let next = self.tracks.pop_front()?;
                self.current = Some(next.clone());
                Some(next)
            }
            LoopMode::Off => {
                let next = self.tracks.pop_front()?;
                self.current = Some(next.clone());
                Some(next)
            }
        }
    }

    /// Pop next queued track and set it current (e.g. after skip of playing track).
    pub fn take_next(&mut self) -> Option<Track> {
        let next = self.tracks.pop_front()?;
        self.current = Some(next.clone());
        Some(next)
    }
}

struct ManagerInner {
    queues: HashMap<GuildId, GuildQueue>,
    default_max: usize,
}

/// Shared map of per-guild queues.
#[derive(Clone)]
pub struct QueueManager {
    inner: Arc<Mutex<ManagerInner>>,
}

impl Default for QueueManager {
    fn default() -> Self {
        Self::new()
    }
}

impl QueueManager {
    pub fn new() -> Self {
        Self::with_max_len(DEFAULT_MAX_QUEUE_LEN)
    }

    pub fn with_max_len(default_max: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(ManagerInner {
                queues: HashMap::new(),
                default_max: default_max.max(1),
            })),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, ManagerInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn enqueue(&self, guild: GuildId, track: Track) -> Result<(), QueueError> {
        let mut g = self.lock();
        let max = g.default_max;
        g.queues
            .entry(guild)
            .or_insert_with(|| GuildQueue::new(max))
            .enqueue(track)
    }

    pub fn clear(&self, guild: GuildId) {
        let mut g = self.lock();
        if let Some(q) = g.queues.get_mut(&guild) {
            q.clear();
            q.current = None;
        }
    }

    pub fn shuffle(&self, guild: GuildId) {
        let mut g = self.lock();
        if let Some(q) = g.queues.get_mut(&guild) {
            q.shuffle();
        }
    }

    pub fn set_loop_mode(&self, guild: GuildId, mode: LoopMode) {
        let mut g = self.lock();
        let max = g.default_max;
        g.queues
            .entry(guild)
            .or_insert_with(|| GuildQueue::new(max))
            .set_loop_mode(mode);
    }

    pub fn loop_mode(&self, guild: GuildId) -> LoopMode {
        self.lock()
            .queues
            .get(&guild)
            .map(|q| q.loop_mode())
            .unwrap_or_default()
    }

    pub fn len(&self, guild: GuildId) -> usize {
        self.lock().queues.get(&guild).map(|q| q.len()).unwrap_or(0)
    }

    pub fn list(&self, guild: GuildId) -> Vec<Track> {
        self.lock()
            .queues
            .get(&guild)
            .map(|q| q.tracks().iter().cloned().collect())
            .unwrap_or_default()
    }

    pub fn set_current(&self, guild: GuildId, track: Option<Track>) {
        let mut g = self.lock();
        let max = g.default_max;
        g.queues
            .entry(guild)
            .or_insert_with(|| GuildQueue::new(max))
            .set_current(track);
    }

    /// Skip: stop current and play next if any. Returns the track to play, if any.
    pub fn skip(&self, guild: GuildId) -> Option<Track> {
        let mut g = self.lock();
        let q = g.queues.get_mut(&guild)?;
        q.take_next()
    }

    pub fn next_after_end(
        &self,
        guild: GuildId,
        finished: &Track,
        may_start_next: bool,
    ) -> Option<Track> {
        let mut g = self.lock();
        let max = g.default_max;
        g.queues
            .entry(guild)
            .or_insert_with(|| GuildQueue::new(max))
            .next_after_end(finished, may_start_next)
    }
}

/// Background task: subscribe to client events and auto-advance the queue.
pub struct QueueDriver {
    _abort: tokio::task::AbortHandle,
}

impl QueueDriver {
    /// Spawn the driver. Dropping the returned handle aborts the task.
    pub fn spawn(client: LavalinkClient, queues: QueueManager) -> Self {
        let mut rx = client.events();
        let handle = tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(event) => {
                        if let Err(e) = handle_event(&client, &queues, event).await {
                            warn!(error = %e, "queue driver play failed");
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        debug!(skipped = n, "queue driver lagged");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
        Self {
            _abort: handle.abort_handle(),
        }
    }
}

async fn handle_event(
    client: &LavalinkClient,
    queues: &QueueManager,
    event: Event,
) -> LavalinkResult<()> {
    let Event::TrackEnd {
        guild,
        track,
        reason,
        ..
    } = event
    else {
        return Ok(());
    };
    if !reason.may_start_next() {
        return Ok(());
    }
    let Some(next) = queues.next_after_end(guild, &track, true) else {
        return Ok(());
    };
    let player: Player = client.player(guild);
    player.play(&next).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use straight_rs_model::TrackInfo;

    fn track(encoded: &str) -> Track {
        Track {
            encoded: encoded.into(),
            info: TrackInfo {
                identifier: encoded.into(),
                is_seekable: true,
                author: "a".into(),
                length: 1,
                is_stream: false,
                position: 0,
                title: "t".into(),
                uri: None,
                artwork_url: None,
                isrc: None,
                source_name: "s".into(),
            },
            plugin_info: json!({}),
            user_data: json!({}),
        }
    }

    #[test]
    fn enqueue_skip_clear() {
        let m = QueueManager::with_max_len(2);
        let g = GuildId(1);
        m.enqueue(g, track("a")).unwrap();
        m.enqueue(g, track("b")).unwrap();
        assert!(m.enqueue(g, track("c")).is_err());
        assert_eq!(m.len(g), 2);
        assert_eq!(&*m.skip(g).unwrap().encoded, "a");
        m.clear(g);
        assert_eq!(m.len(g), 0);
    }

    #[test]
    fn loop_track_replays_current() {
        let mut q = GuildQueue::new(10);
        q.set_loop_mode(LoopMode::Track);
        q.set_current(Some(track("now")));
        let next = q.next_after_end(&track("now"), true).unwrap();
        assert_eq!(&*next.encoded, "now");
        assert!(q.is_empty());
    }

    #[test]
    fn loop_queue_rotates() {
        let mut q = GuildQueue::new(10);
        q.set_loop_mode(LoopMode::Queue);
        q.set_current(Some(track("a")));
        q.enqueue(track("b")).unwrap();
        let next = q.next_after_end(&track("a"), true).unwrap();
        assert_eq!(&*next.encoded, "b");
        assert_eq!(q.len(), 1);
        assert_eq!(&*q.tracks().front().unwrap().encoded, "a");
    }

    #[test]
    fn off_advances_fifo() {
        let mut q = GuildQueue::new(10);
        q.enqueue(track("1")).unwrap();
        q.enqueue(track("2")).unwrap();
        assert_eq!(&*q.next_after_end(&track("x"), true).unwrap().encoded, "1");
        assert_eq!(&*q.next_after_end(&track("1"), true).unwrap().encoded, "2");
        assert!(q.next_after_end(&track("2"), true).is_none());
    }

    #[test]
    fn ignores_when_may_not_start_next() {
        let mut q = GuildQueue::new(10);
        q.enqueue(track("1")).unwrap();
        assert!(q.next_after_end(&track("x"), false).is_none());
        assert_eq!(q.len(), 1);
    }
}
