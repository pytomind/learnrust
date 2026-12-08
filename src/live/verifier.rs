// =============================================================================
// Live On-Chain Verifier (Ethereum Public RPCs & Bitcoin Mempool API)
// =============================================================================
use anyhow::{anyhow, Result};
use serde_json::{json, Value};
use std::time::Duration;

const DEFAULT_ETH_RPCS: &[&str] = &[
    "https://eth.llamarpc.com",
    "https://ethereum-rpc.publicnode.com",
    "https://1rpc.io/eth",
    "https://ethereum.publicnode.com",
];

pub struct LiveVerifier {
    client: reqwest::Client,
    eth_rpcs: Vec<String>,
    mempool_api: String,
}

impl LiveVerifier {
    pub fn new(eth_rpc: Option<String>, mempool_api: Option<String>) -> Self {
        let eth_rpcs = match eth_rpc {
            Some(custom) => vec![custom],
            None => DEFAULT_ETH_RPCS.iter().map(|s| s.to_string()).collect(),
        };

        Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(15))
                .user_agent("learnrust-wallet-checker/0.1.0")
                .build()
                .unwrap(),
            eth_rpcs,
            mempool_api: mempool_api.unwrap_or_else(|| "https://mempool.space/api".to_string()),
        }
    }

    async fn query_eth_rpc(&self, rpc_url: &str, address: &str) -> Result<(f64, u64)> {
        let bal_req = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "eth_getBalance",
            "params": [address, "latest"]
        });
        let tx_req = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "eth_getTransactionCount",
            "params": [address, "latest"]
        });

        let (bal_res, tx_res) = tokio::join!(
            self.client.post(rpc_url).json(&bal_req).send(),
            self.client.post(rpc_url).json(&tx_req).send()
        );

        let resp: Value = bal_res?.json().await?;
        let bal_hex = resp["result"]
            .as_str()
            .ok_or_else(|| anyhow!("Missing eth_getBalance result from {}", rpc_url))?;
        let wei = u128::from_str_radix(bal_hex.trim_start_matches("0x"), 16).unwrap_or(0);
        let balance_eth = (wei as f64) / 1e18;

        let tx_resp: Value = tx_res?.json().await?;
        let tx_hex = tx_resp["result"].as_str().unwrap_or("0x0");
        let tx_count = u64::from_str_radix(tx_hex.trim_start_matches("0x"), 16).unwrap_or(0);

        Ok((balance_eth, tx_count))
    }

    /// Query Ethereum mainnet balance (in ETH) and transaction count with RPC fallback
    pub async fn check_ethereum(&self, address: &str) -> Result<(f64, u64)> {
        let mut last_err = anyhow!("No Ethereum RPC endpoints configured");
        for rpc_url in &self.eth_rpcs {
            match self.query_eth_rpc(rpc_url, address).await {
                Ok(res) => return Ok(res),
                Err(e) => {
                    last_err = e;
                }
            }
        }
        Err(last_err)
    }

    /// Query Bitcoin balance (in BTC) and transaction count via mempool.space
    pub async fn check_bitcoin(&self, address: &str) -> Result<(f64, u64)> {
        let url = format!("{}/address/{}", self.mempool_api, address);
        let resp: Value = self.client.get(&url).send().await?.json().await?;

        let chain_stats = &resp["chain_stats"];
        let funded = chain_stats["funded_txo_sum"].as_u64().unwrap_or(0);
        let spent = chain_stats["spent_txo_sum"].as_u64().unwrap_or(0);
        let tx_count = chain_stats["tx_count"].as_u64().unwrap_or(0);

        let balance_sats = funded.saturating_sub(spent);
        let balance_btc = (balance_sats as f64) / 1e8;

        Ok((balance_btc, tx_count))
    }
}
