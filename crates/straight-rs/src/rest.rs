use crate::metrics::ClientMetrics;
use crate::{Error, NodeConfig, Result};
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};
use hyper_util::client::legacy::Client;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioExecutor;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use serde::de::DeserializeOwned;
use std::sync::Arc;
use std::time::Duration;
use straight_rs_model::{
    AddMix, Chapter, ConnectionStatus, GuildId, Info, LoadResult, LyricsLoadResult,
    MeaningLoadResult, MixLayer, Player, PlayerSponsorBlockState, PluginLyrics, RestError,
    RoutePlannerStatus, Session, SessionUpdate, SetSponsorBlockSegments, Stats, Track, TrackStream,
    UpdateMix, UpdatePlayer, UpdateSponsorBlock,
};

#[cfg(feature = "tls")]
type Conn = hyper_rustls::HttpsConnector<HttpConnector>;
#[cfg(not(feature = "tls"))]
type Conn = HttpConnector;

const RETRIES: u32 = 2;

/// NON_ALPHANUMERIC minus the RFC 3986 unreserved marks, so ids like `mock-session` stay readable.
const ENC: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

#[derive(Clone)]
pub struct RestClient {
    client: Client<Conn, Full<Bytes>>,
    origin: String,
    password: String,
    user_agent: String,
    timeout: Duration,
    metrics: Arc<ClientMetrics>,
}

fn enc(s: &str) -> String {
    utf8_percent_encode(s, ENC).to_string()
}

impl RestClient {
    pub fn new(cfg: &NodeConfig, client_name: &str, metrics: Arc<ClientMetrics>) -> Self {
        #[allow(unused_mut)]
        let mut http = HttpConnector::new();
        http.set_nodelay(true);
        #[cfg(feature = "tls")]
        let conn = {
            http.enforce_http(false);
            hyper_rustls::HttpsConnectorBuilder::new()
                .with_webpki_roots()
                .https_or_http()
                .enable_http1()
                .wrap_connector(http)
        };
        #[cfg(not(feature = "tls"))]
        let conn = http;
        Self {
            client: Client::builder(TokioExecutor::new()).build(conn),
            origin: format!(
                "{}://{}",
                if cfg.secure { "https" } else { "http" },
                cfg.host
            ),
            password: cfg.password.clone(),
            user_agent: client_name.to_owned(),
            timeout: cfg.request_timeout,
            metrics,
        }
    }

    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Option<Vec<u8>>,
    ) -> Result<(StatusCode, Bytes)> {
        let b = Request::builder()
            .method(method)
            .uri(format!("{}{}", self.origin, path))
            .header("Authorization", &self.password)
            .header("User-Agent", &self.user_agent);
        let req = match body {
            Some(v) => b
                .header("Content-Type", "application/json")
                .body(Full::new(Bytes::from(v))),
            None => b.body(Full::new(Bytes::new())),
        }
        .map_err(|e| Error::Config(e.to_string()))?;
        let fut = async {
            let resp = self.client.request(req).await?;
            let status = resp.status();
            let bytes = resp.into_body().collect().await?.to_bytes();
            Ok::<_, Error>((status, bytes))
        };
        tokio::time::timeout(self.timeout, fut)
            .await
            .map_err(|_| Error::Timeout)?
    }

    fn check(&self, status: StatusCode, path: &str, body: &[u8]) -> Result<()> {
        if status.is_success() {
            return Ok(());
        }
        let err = match serde_json::from_slice::<RestError>(body) {
            Ok(e) => Error::Lavalink {
                status: if e.status == 0 {
                    status.as_u16()
                } else {
                    e.status
                },
                error: e.error,
                message: e.message,
                path: e.path,
            },
            Err(_) => Error::Lavalink {
                status: status.as_u16(),
                error: status.canonical_reason().unwrap_or("").to_owned(),
                message: String::from_utf8_lossy(body).chars().take(200).collect(),
                path: path.to_owned(),
            },
        };
        if let Error::Lavalink { status, .. } = &err {
            self.metrics.rest_error(*status);
        }
        Err(err)
    }

    /// Idempotent GET with retries on transient failures.
    async fn get(&self, path: &str) -> Result<Bytes> {
        let mut attempt = 0;
        loop {
            let res = self.send(Method::GET, path, None).await;
            let transient = match &res {
                Ok((s, _)) => matches!(s.as_u16(), 502..=504),
                Err(Error::Http(_) | Error::HttpClient(_) | Error::Timeout) => true,
                Err(_) => false,
            };
            if transient && attempt < RETRIES {
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(100 * u64::from(attempt))).await;
                continue;
            }
            let (status, body) = res?;
            self.check(status, path, &body)?;
            return Ok(body);
        }
    }

    async fn get_json<T: DeserializeOwned>(&self, path: &str) -> Result<T> {
        Ok(serde_json::from_slice(&self.get(path).await?)?)
    }

    async fn write(&self, method: Method, path: &str, body: Option<Vec<u8>>) -> Result<Bytes> {
        let (status, bytes) = self.send(method, path, body).await?;
        self.check(status, path, &bytes)?;
        Ok(bytes)
    }

    pub async fn load_tracks(&self, identifier: &str) -> Result<LoadResult> {
        self.get_json(&format!("/v4/loadtracks?identifier={}", enc(identifier)))
            .await
    }

    pub async fn decode_track(&self, encoded: &str) -> Result<Track> {
        self.get_json(&format!("/v4/decodetrack?encodedTrack={}", enc(encoded)))
            .await
    }

    pub async fn decode_tracks(&self, encoded: &[String]) -> Result<Vec<Track>> {
        let body = serde_json::to_vec(encoded)?;
        let out = self
            .write(Method::POST, "/v4/decodetracks", Some(body))
            .await?;
        Ok(serde_json::from_slice(&out)?)
    }

    pub async fn get_players(&self, session: &str) -> Result<Vec<Player>> {
        self.get_json(&format!("/v4/sessions/{}/players", enc(session)))
            .await
    }

    /// `GET /v4/sessions/{session}/players/{guild}`: the server's view of one player.
    pub async fn get_player(&self, session: &str, guild: GuildId) -> Result<Player> {
        self.get_json(&format!("/v4/sessions/{}/players/{}", enc(session), guild))
            .await
    }

    pub async fn update_player(
        &self,
        session: &str,
        guild: GuildId,
        upd: &UpdatePlayer,
        no_replace: bool,
    ) -> Result<Player> {
        let path = format!(
            "/v4/sessions/{}/players/{}?noReplace={}",
            enc(session),
            guild,
            no_replace
        );
        let out = self
            .write(Method::PATCH, &path, Some(serde_json::to_vec(upd)?))
            .await?;
        Ok(serde_json::from_slice(&out)?)
    }

    pub async fn destroy_player(&self, session: &str, guild: GuildId) -> Result<()> {
        let path = format!("/v4/sessions/{}/players/{}", enc(session), guild);
        self.write(Method::DELETE, &path, None).await.map(|_| ())
    }

    pub async fn update_session(&self, session: &str, upd: &SessionUpdate) -> Result<Session> {
        let path = format!("/v4/sessions/{}", enc(session));
        let out = self
            .write(Method::PATCH, &path, Some(serde_json::to_vec(upd)?))
            .await?;
        Ok(serde_json::from_slice(&out)?)
    }

    pub async fn info(&self) -> Result<Info> {
        self.get_json("/v4/info").await
    }

    pub async fn version(&self) -> Result<String> {
        Ok(String::from_utf8_lossy(&self.get("/version").await?)
            .trim()
            .to_owned())
    }

    pub async fn stats(&self) -> Result<Stats> {
        self.get_json("/v4/stats").await
    }

    pub async fn route_planner_status(&self) -> Result<RoutePlannerStatus> {
        let body = self.get("/v4/routeplanner/status").await?;
        if body.iter().all(u8::is_ascii_whitespace) {
            return Ok(RoutePlannerStatus::default());
        }
        Ok(serde_json::from_slice(&body)?)
    }

    pub async fn free_address(&self, address: &str) -> Result<()> {
        let body = serde_json::to_vec(&serde_json::json!({ "address": address }))?;
        self.write(Method::POST, "/v4/routeplanner/free/address", Some(body))
            .await
            .map(|_| ())
    }

    pub async fn free_all(&self) -> Result<()> {
        self.write(Method::POST, "/v4/routeplanner/free/all", None)
            .await
            .map(|_| ())
    }

    /// `GET /v4/loadlyrics` (NodeLink).
    pub async fn load_lyrics(&self, encoded: &str, lang: Option<&str>) -> Result<LyricsLoadResult> {
        let mut path = format!("/v4/loadlyrics?encodedTrack={}", enc(encoded));
        if let Some(lang) = lang {
            path.push_str("&lang=");
            path.push_str(&enc(lang));
        }
        self.get_json(&path).await
    }

    /// `GET /v4/loadchapters` (NodeLink; YouTube chapters).
    pub async fn load_chapters(&self, encoded: &str) -> Result<Vec<Chapter>> {
        self.get_json(&format!("/v4/loadchapters?encodedTrack={}", enc(encoded)))
            .await
    }

    pub async fn add_mix(&self, session: &str, guild: GuildId, body: &AddMix) -> Result<MixLayer> {
        let path = format!("/v4/sessions/{}/players/{}/mix", enc(session), guild);
        let out = self
            .write(Method::POST, &path, Some(serde_json::to_vec(body)?))
            .await?;
        Ok(serde_json::from_slice(&out)?)
    }

    pub async fn get_mixes(&self, session: &str, guild: GuildId) -> Result<Vec<MixLayer>> {
        self.get_json(&format!(
            "/v4/sessions/{}/players/{}/mix",
            enc(session),
            guild
        ))
        .await
    }

    pub async fn update_mix(
        &self,
        session: &str,
        guild: GuildId,
        mix_id: &str,
        body: &UpdateMix,
    ) -> Result<MixLayer> {
        let path = format!(
            "/v4/sessions/{}/players/{}/mix/{}",
            enc(session),
            guild,
            enc(mix_id)
        );
        let out = self
            .write(Method::PATCH, &path, Some(serde_json::to_vec(body)?))
            .await?;
        Ok(serde_json::from_slice(&out)?)
    }

    pub async fn remove_mix(&self, session: &str, guild: GuildId, mix_id: &str) -> Result<()> {
        let path = format!(
            "/v4/sessions/{}/players/{}/mix/{}",
            enc(session),
            guild,
            enc(mix_id)
        );
        self.write(Method::DELETE, &path, None).await.map(|_| ())
    }

    pub async fn get_sponsorblock(
        &self,
        session: &str,
        guild: GuildId,
    ) -> Result<PlayerSponsorBlockState> {
        self.get_json(&format!(
            "/v4/sessions/{}/players/{}/sponsorblock",
            enc(session),
            guild
        ))
        .await
    }

    pub async fn update_sponsorblock(
        &self,
        session: &str,
        guild: GuildId,
        body: &UpdateSponsorBlock,
    ) -> Result<PlayerSponsorBlockState> {
        let path = format!(
            "/v4/sessions/{}/players/{}/sponsorblock",
            enc(session),
            guild
        );
        let out = self
            .write(Method::PATCH, &path, Some(serde_json::to_vec(body)?))
            .await?;
        Ok(serde_json::from_slice(&out)?)
    }

    pub async fn set_sponsorblock_segments(
        &self,
        session: &str,
        guild: GuildId,
        body: &SetSponsorBlockSegments,
    ) -> Result<PlayerSponsorBlockState> {
        let path = format!(
            "/v4/sessions/{}/players/{}/sponsorblock",
            enc(session),
            guild
        );
        let out = self
            .write(Method::POST, &path, Some(serde_json::to_vec(body)?))
            .await?;
        Ok(serde_json::from_slice(&out)?)
    }

    pub async fn clear_sponsorblock(&self, session: &str, guild: GuildId) -> Result<()> {
        let path = format!(
            "/v4/sessions/{}/players/{}/sponsorblock",
            enc(session),
            guild
        );
        self.write(Method::DELETE, &path, None).await.map(|_| ())
    }

    /// LavaLyrics: lyrics for the player's current track.
    pub async fn current_track_lyrics(
        &self,
        session: &str,
        guild: GuildId,
    ) -> Result<PluginLyrics> {
        self.get_json(&format!(
            "/v4/sessions/{}/players/{}/track/lyrics",
            enc(session),
            guild
        ))
        .await
    }

    /// LavaLyrics: lyrics for an encoded track.
    pub async fn lyrics_for_encoded(&self, encoded: &str) -> Result<PluginLyrics> {
        self.get_json(&format!("/v4/lyrics?track={}", enc(encoded)))
            .await
    }

    /// LavaLyrics: subscribe to timed lyric line events for a player.
    pub async fn subscribe_lyrics(&self, session: &str, guild: GuildId) -> Result<()> {
        let path = format!(
            "/v4/sessions/{}/players/{}/lyrics/subscribe",
            enc(session),
            guild
        );
        self.write(Method::POST, &path, None).await.map(|_| ())
    }

    /// LavaLyrics: unsubscribe from lyric line events.
    pub async fn unsubscribe_lyrics(&self, session: &str, guild: GuildId) -> Result<()> {
        let path = format!(
            "/v4/sessions/{}/players/{}/lyrics/subscribe",
            enc(session),
            guild
        );
        self.write(Method::DELETE, &path, None).await.map(|_| ())
    }

    /// Lavalink SponsorBlock plugin: get skip categories.
    pub async fn get_sponsorblock_categories(
        &self,
        session: &str,
        guild: GuildId,
    ) -> Result<Vec<String>> {
        self.get_json(&format!(
            "/v4/sessions/{}/players/{}/sponsorblock/categories",
            enc(session),
            guild
        ))
        .await
    }

    /// Lavalink SponsorBlock plugin: set skip categories.
    pub async fn set_sponsorblock_categories(
        &self,
        session: &str,
        guild: GuildId,
        categories: &[String],
    ) -> Result<()> {
        let path = format!(
            "/v4/sessions/{}/players/{}/sponsorblock/categories",
            enc(session),
            guild
        );
        self.write(Method::PUT, &path, Some(serde_json::to_vec(categories)?))
            .await
            .map(|_| ())
    }

    /// Lavalink SponsorBlock plugin: clear skip categories.
    pub async fn clear_sponsorblock_categories(&self, session: &str, guild: GuildId) -> Result<()> {
        let path = format!(
            "/v4/sessions/{}/players/{}/sponsorblock/categories",
            enc(session),
            guild
        );
        self.write(Method::DELETE, &path, None).await.map(|_| ())
    }

    /// NodeLink `GET /v4/connection`.
    pub async fn connection(&self) -> Result<ConnectionStatus> {
        self.get_json("/v4/connection").await
    }

    /// NodeLink `GET /v4/meaning`.
    pub async fn meaning(&self, encoded: &str, lang: Option<&str>) -> Result<MeaningLoadResult> {
        let mut path = format!("/v4/meaning?encodedTrack={}", enc(encoded));
        if let Some(lang) = lang {
            path.push_str("&lang=");
            path.push_str(&enc(lang));
        }
        self.get_json(&path).await
    }

    /// NodeLink `GET /v4/trackstream` (JSON URL + formats).
    pub async fn trackstream(&self, encoded: &str, itag: Option<u32>) -> Result<TrackStream> {
        let mut path = format!("/v4/trackstream?encodedTrack={}", enc(encoded));
        if let Some(itag) = itag {
            path.push_str(&format!("&itag={itag}"));
        }
        self.get_json(&path).await
    }

    /// NodeLink `GET /v4/loadstream` — raw stream bytes.
    pub async fn loadstream(
        &self,
        encoded: &str,
        position_ms: Option<u64>,
        volume: Option<u16>,
    ) -> Result<Bytes> {
        let mut path = format!("/v4/loadstream?encodedTrack={}", enc(encoded));
        if let Some(pos) = position_ms {
            path.push_str(&format!("&position={pos}"));
        }
        if let Some(vol) = volume {
            path.push_str(&format!("&volume={vol}"));
        }
        self.get(&path).await
    }
}
