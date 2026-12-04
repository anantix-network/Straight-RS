use crate::{
    auth::{self, AuthState},
    state::{VoiceStateStore, WorkerStatus},
};
use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, patch, post},
};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};
use straight_rs::{GuildId, LavalinkClient, LoadResult};
#[cfg(feature = "queue")]
use straight_rs_queue::QueueManager;

#[derive(Clone)]
pub struct WorkerApiState {
    pub client: LavalinkClient,
    pub voice: VoiceStateStore,
    pub gateway: Arc<dyn straight_rs::VoiceGateway>,
    pub status: Arc<dyn Fn() -> WorkerStatus + Send + Sync>,
    pub plugins: Arc<dyn Fn() -> Vec<crate::plugin::PluginHealth> + Send + Sync>,
    pub body_limit: usize,
    pub deadline: Duration,
    #[cfg(feature = "queue")]
    pub queues: QueueManager,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PlayerView {
    guild_id: String,
    track: Option<TrackView>,
    paused: bool,
    volume: u16,
    position_ms: u64,
    connected: bool,
    ping: i64,
    voice_channel_id: Option<String>,
    node_index: Option<usize>,
    ready: bool,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TrackView {
    identifier: String,
    title: String,
    author: String,
    length_ms: u64,
    is_stream: bool,
    uri: Option<String>,
    source_name: String,
}
impl PlayerView {
    fn make(g: GuildId, s: &WorkerApiState, p: straight_rs::Player) -> Self {
        let snap = p.snapshot();
        let track = snap.track.as_ref().map(|t| TrackView {
            identifier: t.info.identifier.clone(),
            title: t.info.title.clone(),
            author: t.info.author.clone(),
            length_ms: t.info.length,
            is_stream: t.info.is_stream,
            uri: t.info.uri.clone(),
            source_name: t.info.source_name.clone(),
        });
        Self {
            guild_id: g.0.to_string(),
            track,
            paused: snap.paused,
            volume: snap.volume,
            position_ms: snap.position_now(),
            connected: snap.connected,
            ping: snap.ping,
            voice_channel_id: s.voice.channel(g).map(|c| c.0.to_string()),
            node_index: p.node_index(),
            ready: (s.status)().ready,
        }
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Join {
    channel_id: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Play {
    identifier: String,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pause {
    paused: bool,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Seek {
    position_ms: u64,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Volume {
    volume: u16,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PluginHealthView {
    name: &'static str,
    required: bool,
    status: crate::plugin::PluginStatus,
    dropped_events: u64,
}
#[derive(Serialize)]
struct HealthWithPlugins {
    status: &'static str,
    plugins: Vec<PluginHealthView>,
}
#[derive(Serialize)]
struct Health {
    status: &'static str,
}
fn err(status: StatusCode, code: &'static str, message: &'static str) -> axum::response::Response {
    auth::error_response(status, code, message)
}
fn parse<T: std::str::FromStr>(s: &str) -> Option<T> {
    if s.is_empty() || s.len() > 20 || !s.bytes().all(|b| b.is_ascii_digit()) || s.starts_with('0')
    {
        None
    } else {
        s.parse().ok()
    }
}
fn invalid() -> axum::response::Response {
    err(
        StatusCode::BAD_REQUEST,
        "invalid_request",
        "Request is invalid.",
    )
}
fn not_ready() -> axum::response::Response {
    err(
        StatusCode::SERVICE_UNAVAILABLE,
        "unavailable",
        "Playback service is unavailable.",
    )
}
async fn health(State(s): State<Arc<WorkerApiState>>) -> Json<HealthWithPlugins> {
    Json(HealthWithPlugins {
        status: "ok",
        plugins: (s.plugins)()
            .into_iter()
            .map(|p| PluginHealthView {
                name: p.name,
                required: p.required,
                status: p.status,
                dropped_events: p.dropped_events,
            })
            .collect(),
    })
}
async fn ready(State(s): State<Arc<WorkerApiState>>) -> axum::response::Response {
    if (s.status)().ready {
        Json(Health { status: "ready" }).into_response()
    } else {
        err(
            StatusCode::SERVICE_UNAVAILABLE,
            "not_ready",
            "Worker is not ready.",
        )
    }
}
async fn get_player(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    match s.client.get_player(g) {
        Some(p) => Json(PlayerView::make(g, &s, p)).into_response(),
        None => err(StatusCode::NOT_FOUND, "not_found", "Player not found."),
    }
}
async fn act(
    s: Arc<WorkerApiState>,
    f: impl std::future::Future<Output = straight_rs::Result<()>>,
) -> axum::response::Response {
    match tokio::time::timeout(s.deadline, f).await {
        Err(_) => err(
            StatusCode::GATEWAY_TIMEOUT,
            "deadline",
            "Operation deadline elapsed.",
        ),
        Ok(Ok(())) => StatusCode::NO_CONTENT.into_response(),
        Ok(Err(straight_rs::Error::NoNode)) => not_ready(),
        Ok(Err(_)) => err(
            StatusCode::BAD_GATEWAY,
            "operation_failed",
            "Playback operation failed.",
        ),
    }
}
async fn join(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
    Json(b): Json<Join>,
) -> axum::response::Response {
    let (Some(g), Some(c)) = (
        parse::<u64>(&id).map(GuildId),
        parse::<u64>(&b.channel_id).map(straight_rs::ChannelId),
    ) else {
        return invalid();
    };
    let g2 = s.gateway.clone();
    act(s.clone(), async move { g2.join(g, c).await }).await
}
fn no_player() -> axum::response::Response {
    err(StatusCode::NOT_FOUND, "not_found", "Player not found.")
}
async fn play(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
    Json(b): Json<Play>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    if b.identifier.trim().is_empty() {
        return invalid();
    }
    if !(s.status)().lavalink_ready {
        return not_ready();
    }
    if s.client.get_player(g).is_none() && s.voice.channel(g).is_none() {
        return err(
            StatusCode::NOT_FOUND,
            "not_found",
            "No active voice session for this guild.",
        );
    }
    let c = s.client.clone();
    let deadline = s.deadline;
    match tokio::time::timeout(deadline, async move {
        match c.load(&b.identifier).await {
            Err(straight_rs::Error::NoNode) => Err((
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "Playback service is unavailable.",
            )),
            Err(_) => Err((
                StatusCode::BAD_GATEWAY,
                "load_failed",
                "Playback request failed.",
            )),
            Ok(LoadResult::Error(_)) => Err((
                StatusCode::BAD_GATEWAY,
                "load_failed",
                "Playback request failed.",
            )),
            Ok(LoadResult::Empty(_)) => Err((
                StatusCode::NOT_FOUND,
                "not_found",
                "No playable track was found.",
            )),
            Ok(LoadResult::Track(t)) => c.player(g).play(&t).await.map_err(play_error),
            Ok(LoadResult::Search(ts)) => match ts.first() {
                Some(t) => c.player(g).play(t).await.map_err(play_error),
                None => Err((
                    StatusCode::NOT_FOUND,
                    "not_found",
                    "No playable track was found.",
                )),
            },
            Ok(LoadResult::Playlist(p)) => {
                let idx = usize::try_from(p.info.selected_track)
                    .ok()
                    .filter(|i| *i < p.tracks.len())
                    .unwrap_or(0);
                match p.tracks.get(idx) {
                    Some(t) => c.player(g).play(t).await.map_err(play_error),
                    None => Err((
                        StatusCode::NOT_FOUND,
                        "not_found",
                        "No playable track was found.",
                    )),
                }
            }
        }
    })
    .await
    {
        Err(_) => err(
            StatusCode::GATEWAY_TIMEOUT,
            "deadline",
            "Operation deadline elapsed.",
        ),
        Ok(Ok(())) => StatusCode::NO_CONTENT.into_response(),
        Ok(Err((st, code, msg))) => err(st, code, msg),
    }
}
async fn pause(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
    Json(b): Json<Pause>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    let Some(p) = s.client.get_player(g) else {
        return no_player();
    };
    act(s.clone(), async move { p.pause(b.paused).await }).await
}
async fn resume(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    let Some(p) = s.client.get_player(g) else {
        return no_player();
    };
    act(s.clone(), async move { p.pause(false).await }).await
}
async fn seek(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
    Json(b): Json<Seek>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    if b.position_ms > 86_400_000 {
        return invalid();
    }
    let Some(p) = s.client.get_player(g) else {
        return no_player();
    };
    act(s.clone(), async move { p.seek(b.position_ms).await }).await
}
async fn volume(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
    Json(b): Json<Volume>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    if b.volume > 1000 {
        return invalid();
    }
    let Some(p) = s.client.get_player(g) else {
        return no_player();
    };
    act(s.clone(), async move { p.set_volume(b.volume).await }).await
}
async fn stop(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    let Some(p) = s.client.get_player(g) else {
        return no_player();
    };
    act(s.clone(), async move { p.stop().await }).await
}
async fn leave(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    let g2 = s.gateway.clone();
    act(s.clone(), async move { g2.leave(g).await }).await
}
fn play_error(error: straight_rs::Error) -> (StatusCode, &'static str, &'static str) {
    if matches!(error, straight_rs::Error::NoNode) {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "Playback service is unavailable.",
        )
    } else {
        (
            StatusCode::BAD_GATEWAY,
            "playback_failed",
            "Playback request failed.",
        )
    }
}
pub fn router(state: Arc<WorkerApiState>, auth_state: AuthState) -> Router {
    let limit = state.body_limit;
    #[allow(unused_mut)] // mutated when `queue` feature is enabled
    let mut r = Router::new()
        .route("/healthz", get(health))
        .route("/readyz", get(ready))
        .route("/v1/guilds/{guild_id}/player", get(get_player))
        .route("/v1/guilds/{guild_id}/join", post(join))
        .route("/v1/guilds/{guild_id}/play", post(play))
        .route("/v1/guilds/{guild_id}/pause", post(pause))
        .route("/v1/guilds/{guild_id}/resume", post(resume))
        .route("/v1/guilds/{guild_id}/seek", post(seek))
        .route("/v1/guilds/{guild_id}/volume", post(volume))
        .route("/v1/guilds/{guild_id}/stop", post(stop))
        .route("/v1/guilds/{guild_id}/leave", post(leave))
        .route("/v1/guilds/{guild_id}/lyrics", get(lyrics))
        .route("/v1/guilds/{guild_id}/chapters", get(chapters))
        .route("/v1/guilds/{guild_id}/mix", post(add_mix).get(list_mixes))
        .route(
            "/v1/guilds/{guild_id}/mix/{mix_id}",
            patch(patch_mix).delete(delete_mix),
        )
        .route(
            "/v1/guilds/{guild_id}/sponsorblock",
            get(get_sponsorblock)
                .patch(patch_sponsorblock)
                .post(post_sponsorblock)
                .delete(delete_sponsorblock),
        );
    #[cfg(feature = "queue")]
    {
        r = r
            .route(
                "/v1/guilds/{guild_id}/queue",
                get(queue_list).post(queue_enqueue).delete(queue_clear),
            )
            .route("/v1/guilds/{guild_id}/queue/skip", post(queue_skip));
    }
    let r = r
        .with_state(state.clone())
        .layer(axum::extract::DefaultBodyLimit::max(limit))
        .layer(axum::middleware::from_fn_with_state(state, deadline_layer));
    auth::secure(r, auth_state)
}

#[derive(Deserialize)]
struct LyricsQuery {
    #[serde(default)]
    encoded: Option<String>,
    #[serde(default)]
    lang: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LyricsView {
    synced: bool,
    lang: Option<String>,
    source: String,
    lines: Vec<LyricsLineView>,
    text: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LyricsLineView {
    text: String,
    time: Option<f64>,
    duration: Option<f64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ChapterView {
    title: String,
    start_time: u64,
    end_time: Option<u64>,
    duration: Option<u64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct MixView {
    mix_id: String,
    volume: f64,
    track: TrackView,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AddMixBody {
    encoded: String,
    #[serde(default)]
    volume: Option<f64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchMixBody {
    volume: f64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SponsorBlockBody {
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    categories: Option<Vec<String>>,
    #[serde(default)]
    action_types: Option<Vec<String>>,
    #[serde(default)]
    skip_margin_ms: Option<u64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct SponsorBlockView {
    enabled: bool,
    categories: Vec<String>,
    action_types: Vec<String>,
    skip_margin_ms: u64,
    segment_count: usize,
}

fn gateway_err(e: straight_rs::Error) -> axum::response::Response {
    match e {
        straight_rs::Error::NoNode => not_ready(),
        _ => err(
            StatusCode::BAD_GATEWAY,
            "operation_failed",
            "Playback operation failed.",
        ),
    }
}

async fn lyrics(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
    Query(q): Query<LyricsQuery>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    let encoded = match q.encoded.filter(|e| !e.is_empty()) {
        Some(e) => e,
        None => {
            let Some(p) = s.client.get_player(g) else {
                return no_player();
            };
            match p.snapshot().track.as_ref() {
                Some(t) => t.encoded.to_string(),
                None => {
                    return err(
                        StatusCode::NOT_FOUND,
                        "not_found",
                        "No current track for lyrics.",
                    );
                }
            }
        }
    };
    let c = s.client.clone();
    let lang = q.lang;
    match tokio::time::timeout(s.deadline, c.load_lyrics(&encoded, lang.as_deref())).await {
        Err(_) => err(
            StatusCode::GATEWAY_TIMEOUT,
            "deadline",
            "Operation deadline elapsed.",
        ),
        Ok(Err(e)) => gateway_err(e),
        Ok(Ok(straight_rs::model::LyricsLoadResult::Lyrics(l))) => Json(LyricsView {
            synced: l.synced,
            lang: l.lang,
            source: l.source,
            lines: l
                .lines
                .into_iter()
                .map(|line| LyricsLineView {
                    text: line.text,
                    time: line.time,
                    duration: line.duration,
                })
                .collect(),
            text: l.text,
        })
        .into_response(),
        Ok(Ok(straight_rs::model::LyricsLoadResult::Empty(_))) => {
            err(StatusCode::NOT_FOUND, "not_found", "No lyrics found.")
        }
        Ok(Ok(straight_rs::model::LyricsLoadResult::Error(_))) => err(
            StatusCode::BAD_GATEWAY,
            "lyrics_failed",
            "Lyrics request failed.",
        ),
    }
}

async fn chapters(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
    Query(q): Query<LyricsQuery>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    let encoded = match q.encoded.filter(|e| !e.is_empty()) {
        Some(e) => e,
        None => {
            let Some(p) = s.client.get_player(g) else {
                return no_player();
            };
            match p.snapshot().track.as_ref() {
                Some(t) => t.encoded.to_string(),
                None => {
                    return err(
                        StatusCode::NOT_FOUND,
                        "not_found",
                        "No current track for chapters.",
                    );
                }
            }
        }
    };
    let c = s.client.clone();
    match tokio::time::timeout(s.deadline, c.load_chapters(&encoded)).await {
        Err(_) => err(
            StatusCode::GATEWAY_TIMEOUT,
            "deadline",
            "Operation deadline elapsed.",
        ),
        Ok(Err(e)) => gateway_err(e),
        Ok(Ok(chapters)) => Json(
            chapters
                .into_iter()
                .map(|ch| ChapterView {
                    title: ch.title,
                    start_time: ch.start_time,
                    end_time: ch.end_time,
                    duration: ch.duration,
                })
                .collect::<Vec<_>>(),
        )
        .into_response(),
    }
}

async fn add_mix(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
    Json(b): Json<AddMixBody>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    if b.encoded.trim().is_empty() {
        return invalid();
    }
    let Some(p) = s.client.get_player(g) else {
        return no_player();
    };
    match tokio::time::timeout(s.deadline, p.add_mix(b.encoded.as_str(), b.volume)).await {
        Err(_) => err(
            StatusCode::GATEWAY_TIMEOUT,
            "deadline",
            "Operation deadline elapsed.",
        ),
        Ok(Err(e)) => gateway_err(e),
        Ok(Ok(layer)) => Json(MixView {
            mix_id: layer.mix_id,
            volume: layer.volume,
            track: TrackView {
                identifier: layer.track.info.identifier,
                title: layer.track.info.title,
                author: layer.track.info.author,
                length_ms: layer.track.info.length,
                is_stream: layer.track.info.is_stream,
                uri: layer.track.info.uri,
                source_name: layer.track.info.source_name,
            },
        })
        .into_response(),
    }
}

async fn list_mixes(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    let Some(p) = s.client.get_player(g) else {
        return no_player();
    };
    match tokio::time::timeout(s.deadline, p.mixes()).await {
        Err(_) => err(
            StatusCode::GATEWAY_TIMEOUT,
            "deadline",
            "Operation deadline elapsed.",
        ),
        Ok(Err(e)) => gateway_err(e),
        Ok(Ok(layers)) => Json(
            layers
                .into_iter()
                .map(|layer| MixView {
                    mix_id: layer.mix_id,
                    volume: layer.volume,
                    track: TrackView {
                        identifier: layer.track.info.identifier,
                        title: layer.track.info.title,
                        author: layer.track.info.author,
                        length_ms: layer.track.info.length,
                        is_stream: layer.track.info.is_stream,
                        uri: layer.track.info.uri,
                        source_name: layer.track.info.source_name,
                    },
                })
                .collect::<Vec<_>>(),
        )
        .into_response(),
    }
}

async fn patch_mix(
    State(s): State<Arc<WorkerApiState>>,
    Path((id, mix_id)): Path<(String, String)>,
    Json(b): Json<PatchMixBody>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    let Some(p) = s.client.get_player(g) else {
        return no_player();
    };
    match tokio::time::timeout(s.deadline, p.set_mix_volume(&mix_id, b.volume)).await {
        Err(_) => err(
            StatusCode::GATEWAY_TIMEOUT,
            "deadline",
            "Operation deadline elapsed.",
        ),
        Ok(Err(e)) => gateway_err(e),
        Ok(Ok(layer)) => Json(MixView {
            mix_id: layer.mix_id,
            volume: layer.volume,
            track: TrackView {
                identifier: layer.track.info.identifier,
                title: layer.track.info.title,
                author: layer.track.info.author,
                length_ms: layer.track.info.length,
                is_stream: layer.track.info.is_stream,
                uri: layer.track.info.uri,
                source_name: layer.track.info.source_name,
            },
        })
        .into_response(),
    }
}

async fn delete_mix(
    State(s): State<Arc<WorkerApiState>>,
    Path((id, mix_id)): Path<(String, String)>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    let Some(p) = s.client.get_player(g) else {
        return no_player();
    };
    act(s.clone(), async move { p.remove_mix(&mix_id).await }).await
}

fn sponsorblock_view(state: straight_rs::model::PlayerSponsorBlockState) -> SponsorBlockView {
    SponsorBlockView {
        enabled: state.enabled,
        categories: state.categories,
        action_types: state.action_types,
        skip_margin_ms: state.skip_margin_ms,
        segment_count: state.segments.len(),
    }
}

async fn get_sponsorblock(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    let Some(p) = s.client.get_player(g) else {
        return no_player();
    };
    match tokio::time::timeout(s.deadline, p.sponsorblock()).await {
        Err(_) => err(
            StatusCode::GATEWAY_TIMEOUT,
            "deadline",
            "Operation deadline elapsed.",
        ),
        Ok(Err(e)) => gateway_err(e),
        Ok(Ok(st)) => Json(sponsorblock_view(st)).into_response(),
    }
}

async fn patch_sponsorblock(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
    Json(b): Json<SponsorBlockBody>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    let Some(p) = s.client.get_player(g) else {
        return no_player();
    };
    let upd = straight_rs::model::UpdateSponsorBlock {
        enabled: b.enabled,
        categories: b.categories,
        action_types: b.action_types,
        skip_margin_ms: b.skip_margin_ms,
    };
    match tokio::time::timeout(s.deadline, p.update_sponsorblock(upd)).await {
        Err(_) => err(
            StatusCode::GATEWAY_TIMEOUT,
            "deadline",
            "Operation deadline elapsed.",
        ),
        Ok(Err(e)) => gateway_err(e),
        Ok(Ok(st)) => Json(sponsorblock_view(st)).into_response(),
    }
}

async fn post_sponsorblock(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
    Json(b): Json<SponsorBlockBody>,
) -> axum::response::Response {
    // POST maps to the same update path for worker HTTP (sanitized categories).
    patch_sponsorblock(State(s), Path(id), Json(b)).await
}

async fn delete_sponsorblock(
    State(s): State<Arc<WorkerApiState>>,
    Path(id): Path<String>,
) -> axum::response::Response {
    let Some(g) = parse::<u64>(&id).map(GuildId) else {
        return invalid();
    };
    let Some(p) = s.client.get_player(g) else {
        return no_player();
    };
    act(s.clone(), async move { p.clear_sponsorblock().await }).await
}

#[cfg(feature = "queue")]
mod queue_routes {
    use super::*;
    use straight_rs::model::{Track, TrackInfo};
    use straight_rs_queue::QueueError;

    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    pub struct EnqueueBody {
        encoded: String,
        #[serde(default)]
        title: Option<String>,
        #[serde(default)]
        author: Option<String>,
        #[serde(default)]
        length_ms: Option<u64>,
        #[serde(default)]
        source_name: Option<String>,
    }

    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct QueueTrackView {
        encoded: String,
        title: String,
        author: String,
        length_ms: u64,
        source_name: String,
    }

    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    pub struct QueueView {
        tracks: Vec<QueueTrackView>,
        loop_mode: &'static str,
    }

    fn track_from_body(b: EnqueueBody) -> Track {
        let title = b.title.unwrap_or_default();
        Track {
            encoded: b.encoded.into(),
            info: TrackInfo {
                identifier: title.clone(),
                is_seekable: true,
                author: b.author.unwrap_or_default(),
                length: b.length_ms.unwrap_or(0),
                is_stream: false,
                position: 0,
                title,
                uri: None,
                artwork_url: None,
                isrc: None,
                source_name: b.source_name.unwrap_or_else(|| "unknown".into()),
            },
            plugin_info: serde_json::json!({}),
            user_data: serde_json::json!({}),
        }
    }

    fn view_track(t: &Track) -> QueueTrackView {
        QueueTrackView {
            encoded: t.encoded.to_string(),
            title: t.info.title.clone(),
            author: t.info.author.clone(),
            length_ms: t.info.length,
            source_name: t.info.source_name.clone(),
        }
    }

    pub async fn queue_list(
        State(s): State<Arc<WorkerApiState>>,
        Path(id): Path<String>,
    ) -> axum::response::Response {
        let Some(g) = parse::<u64>(&id).map(GuildId) else {
            return invalid();
        };
        let tracks = s.queues.list(g);
        let mode = match s.queues.loop_mode(g) {
            straight_rs_queue::LoopMode::Off => "off",
            straight_rs_queue::LoopMode::Track => "track",
            straight_rs_queue::LoopMode::Queue => "queue",
        };
        Json(QueueView {
            tracks: tracks.iter().map(view_track).collect(),
            loop_mode: mode,
        })
        .into_response()
    }

    pub async fn queue_enqueue(
        State(s): State<Arc<WorkerApiState>>,
        Path(id): Path<String>,
        Json(b): Json<EnqueueBody>,
    ) -> axum::response::Response {
        let Some(g) = parse::<u64>(&id).map(GuildId) else {
            return invalid();
        };
        if b.encoded.trim().is_empty() {
            return invalid();
        }
        match s.queues.enqueue(g, track_from_body(b)) {
            Ok(()) => StatusCode::NO_CONTENT.into_response(),
            Err(QueueError::Full(_)) => {
                err(StatusCode::CONFLICT, "queue_full", "Guild queue is full.")
            }
        }
    }

    pub async fn queue_clear(
        State(s): State<Arc<WorkerApiState>>,
        Path(id): Path<String>,
    ) -> axum::response::Response {
        let Some(g) = parse::<u64>(&id).map(GuildId) else {
            return invalid();
        };
        s.queues.clear(g);
        StatusCode::NO_CONTENT.into_response()
    }

    pub async fn queue_skip(
        State(s): State<Arc<WorkerApiState>>,
        Path(id): Path<String>,
    ) -> axum::response::Response {
        let Some(g) = parse::<u64>(&id).map(GuildId) else {
            return invalid();
        };
        let Some(next) = s.queues.skip(g) else {
            let Some(p) = s.client.get_player(g) else {
                return no_player();
            };
            return act(s.clone(), async move { p.stop().await }).await;
        };
        let Some(p) = s.client.get_player(g) else {
            return no_player();
        };
        act(s.clone(), async move { p.play(&next).await }).await
    }
}

#[cfg(feature = "queue")]
use queue_routes::{queue_clear, queue_enqueue, queue_list, queue_skip};
async fn deadline_layer(
    State(s): State<Arc<WorkerApiState>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    match tokio::time::timeout(s.deadline, next.run(req)).await {
        Ok(response) => response,
        Err(_) => err(
            StatusCode::GATEWAY_TIMEOUT,
            "deadline",
            "Operation deadline elapsed.",
        ),
    }
}
