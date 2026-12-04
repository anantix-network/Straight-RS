use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Info {
    pub version: Version,
    #[serde(default)]
    pub build_time: Option<u64>,
    #[serde(default)]
    pub git: Option<Git>,
    #[serde(default)]
    pub jvm: Option<String>,
    #[serde(default)]
    pub lavaplayer: Option<String>,
    /// Node.js runtime version when the server is NodeLink.
    #[serde(default)]
    pub node: Option<String>,
    /// Present and `true` when connected to NodeLink.
    #[serde(default)]
    pub is_nodelink: Option<bool>,
    #[serde(default)]
    pub voice: Option<VoiceMeta>,
    pub source_managers: Vec<String>,
    pub filters: Vec<String>,
    #[serde(default)]
    pub plugins: Vec<PluginMeta>,
}

impl Info {
    /// Whether this payload identifies a NodeLink server.
    pub fn is_nodelink(&self) -> bool {
        self.is_nodelink == Some(true)
    }

    /// Feature flags derived from this `/v4/info` payload.
    pub fn capabilities(&self) -> NodeCapabilities<'_> {
        NodeCapabilities { info: self }
    }

    pub fn has_filter(&self, name: &str) -> bool {
        self.filters.iter().any(|f| f == name)
    }

    pub fn has_source(&self, name: &str) -> bool {
        self.source_managers.iter().any(|s| s == name)
    }

    pub fn has_plugin(&self, name: &str) -> bool {
        self.plugins.iter().any(|p| p.name == name)
    }

    /// DAVE: NodeLink, or Lavalink 4.2.0+.
    pub fn supports_dave(&self) -> bool {
        self.is_nodelink() || (self.version.major, self.version.minor) >= (4, 2)
    }
}

/// Read-only view of what a node advertised on `/v4/info`.
#[derive(Clone, Copy, Debug)]
pub struct NodeCapabilities<'a> {
    info: &'a Info,
}

impl<'a> NodeCapabilities<'a> {
    pub fn is_nodelink(self) -> bool {
        self.info.is_nodelink()
    }
    pub fn supports_dave(self) -> bool {
        self.info.supports_dave()
    }
    pub fn has_filter(self, name: &str) -> bool {
        self.info.has_filter(name)
    }
    pub fn has_source(self, name: &str) -> bool {
        self.info.has_source(name)
    }
    pub fn has_plugin(self, name: &str) -> bool {
        self.info.has_plugin(name)
    }
    /// NodeLink built-in lyrics REST, or a LavaLyrics-style plugin.
    pub fn supports_lyrics_rest(self) -> bool {
        self.is_nodelink() || self.has_plugin("lavalyrics-plugin") || self.has_plugin("lyrics")
    }
    /// NodeLink audio mixer (mix REST + events).
    pub fn supports_mixer(self) -> bool {
        self.is_nodelink()
    }
    pub fn version(self) -> &'a Version {
        &self.info.version
    }
    pub fn filters(self) -> &'a [String] {
        &self.info.filters
    }
    pub fn sources(self) -> &'a [String] {
        &self.info.source_managers
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Version {
    pub semver: String,
    pub major: u32,
    pub minor: u32,
    pub patch: u32,
    pub pre_release: Option<String>,
    pub build: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Git {
    pub branch: String,
    pub commit: String,
    pub commit_time: u64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PluginMeta {
    pub name: String,
    pub version: String,
}

/// Optional voice-stack metadata advertised by some NodeLink builds.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VoiceMeta {
    pub name: String,
    pub version: String,
}
