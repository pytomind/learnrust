// =============================================================================
// Database Record Models for DuckDB & Match Vault
// =============================================================================
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveWalletRecord {
    pub address: String,
    pub chain: Option<String>,
    pub balance: Option<String>,
    pub tx_count: Option<i64>,
    pub source: Option<String>,
    pub last_seen: Option<String>,
    pub block_height: Option<i64>,
    pub tx_hash: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WalletHit {
    pub phrase: String,
    #[serde(alias = "matched_address")]
    pub matched_address: String,
    #[serde(alias = "matched_type")]
    pub matched_type: String, // "ETH", "BTC_SEGWIT", "BTC_LEGACY", "BTC_TAPROOT"
    #[serde(alias = "derivation_index")]
    pub derivation_index: u32,
    #[serde(alias = "database_source")]
    pub database_source: String, // e.g., "active_wallets.duckdb" or "2020-08.duckdb"
    #[serde(alias = "recorded_balance")]
    pub recorded_balance: Option<String>,
    #[serde(alias = "recorded_tx_count")]
    pub recorded_tx_count: Option<i64>,
    #[serde(alias = "live_balance")]
    pub live_balance: Option<String>,
    #[serde(alias = "live_tx_count")]
    pub live_tx_count: Option<u64>,
    #[serde(alias = "found_timestamp")]
    pub found_timestamp: String,
}
