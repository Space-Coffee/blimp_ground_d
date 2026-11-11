use serde;
use serde_json;
use tokio;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct RemoteEndpoint {
    pub addr: String,
    pub port: u16,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct ConfigFile {
    pub remote_endpoints: Vec<RemoteEndpoint>,
    pub ws_server_address: String,
}

pub async fn read_config() -> Result<ConfigFile, String> {
    tokio::fs::read_to_string("config.json")
        .await
        .map_err(|err| err.to_string())
        .and_then(|config_str| {
            serde_json::from_str::<ConfigFile>(&config_str).map_err(|err| err.to_string())
        })
}
