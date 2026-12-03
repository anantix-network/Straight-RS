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
