// =============================================================================
// Configuration & Constants for Wallet Searcher
// =============================================================================
use std::path::PathBuf;

pub struct AppConfig {
    pub default_data_dir: PathBuf,
    pub default_eth_rpc: &'static str,
    pub default_mempool_api: &'static str,
}

pub const CONFIG: AppConfig = AppConfig {
    // Default location pointing to namedox DuckDB datasets
    default_data_dir: PathBuf::new(), // Evaluated dynamically or via fallback
    default_eth_rpc: "https://ethereum.publicnode.com",
    default_mempool_api: "https://mempool.space/api",
};

// Standard Derivation Paths
pub const ETH_DERIVATION_PATH: &str = "m/44'/60'/0'/0/0";
pub const BTC_SEGWIT_PATH: &str = "m/84'/0'/0'/0/0";
pub const BTC_LEGACY_PATH: &str = "m/44'/0'/0'/0/0";
pub const BTC_TAPROOT_PATH: &str = "m/86'/0'/0'/0/0";

pub fn now_iso() -> String {
    chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
}

/// Load key=value pairs from `.env` in the current working directory or binary parent if not already set.
pub fn load_dotenv_if_present() {
    let candidates = [
        PathBuf::from(".env"),
        std::env::current_exe()
            .ok()
            .and_then(|p| p.parent().map(|d| d.join(".env")))
            .unwrap_or_default(),
    ];

    for path in candidates {
        if path.as_os_str().is_empty() || !path.exists() {
            continue;
        }
        if let Ok(contents) = std::fs::read_to_string(&path) {
            for line in contents.lines() {
                let trimmed = line.trim();
                if trimmed.is_empty() || trimmed.starts_with('#') {
                    continue;
                }
                if let Some((k, v)) = trimmed.split_once('=') {
                    let key = k.trim();
                    let val = v.trim().trim_matches('"').trim_matches('\'');
                    if !key.is_empty() && std::env::var_os(key).is_none() {
                        std::env::set_var(key, val);
                    }
                }
            }
            break;
        }
    }
}


