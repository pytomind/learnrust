// =============================================================================
// Rust Web API Server for Namedox Angular Frontend (Axum on Port 3030)
// =============================================================================
use axum::{
    extract::State,
    http::Method,
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use colored::Colorize;
use serde::Deserialize;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tower_http::cors::{AllowHeaders, AllowOrigin, CorsLayer};

use crate::crypto::{BrainwalletEngine, DerivationEngine};
use crate::database::{DuckDbWalletIndex, WalletHit};
use crate::importer::SnapshotEra;
use crate::live::LiveVerifier;
use crate::recovery::{
    parse_bip39_pool, parse_template_slots, MissingWordSolver, VerticalMatrixScanner,
    WordPoolLiveSample, WordPoolMode, WordPoolScanner,
};
use crate::scanner::daemon::append_hit_to_json;

pub struct AppState {
    pub engine: Arc<DerivationEngine>,
    pub brainwallet: Arc<BrainwalletEngine>,
    pub index: Arc<RwLock<Arc<DuckDbWalletIndex>>>,
    pub verifier: Arc<LiveVerifier>,
    pub data_dir: PathBuf,
    pub start_time: Instant,
    // Daemon state
    pub daemon_running: Arc<AtomicBool>,
    pub daemon_phrases: Arc<AtomicU64>,
    pub daemon_addrs: Arc<AtomicU64>,
    pub daemon_hits: Arc<AtomicU64>,
    pub daemon_speed: Arc<AtomicU64>,
    pub daemon_started_at: Arc<tokio::sync::RwLock<Option<String>>>,
    pub daemon_start_instant: Arc<tokio::sync::RwLock<Option<Instant>>>,
    pub recent_hits: Arc<tokio::sync::RwLock<Vec<WalletHit>>>,
    pub daemon_last_sample: Arc<tokio::sync::RwLock<Option<WordPoolLiveSample>>>,
    // 24/7 Satoshi Brainwallet Daemon state
    pub bw_daemon_running: Arc<AtomicBool>,
    pub bw_daemon_phrases: Arc<AtomicU64>,
    pub bw_daemon_addrs: Arc<AtomicU64>,
    pub bw_daemon_hits: Arc<AtomicU64>,
    pub bw_daemon_speed: Arc<AtomicU64>,
    pub bw_daemon_started_at: Arc<tokio::sync::RwLock<Option<String>>>,
    pub bw_daemon_start_instant: Arc<tokio::sync::RwLock<Option<Instant>>>,
    pub bw_daemon_recent_hits: Arc<tokio::sync::RwLock<Vec<WalletHit>>>,
    pub bw_daemon_last_sample: Arc<tokio::sync::RwLock<Option<WordPoolLiveSample>>>,
    // 24/7 Custom Two-Side Word-Pool Daemon & Scan Cancel state
    pub wp_scan_cancel: Arc<AtomicBool>,
    pub wp_daemon_running: Arc<AtomicBool>,
    pub wp_daemon_raw_checked: Arc<AtomicU64>,
    pub wp_daemon_valid_checked: Arc<AtomicU64>,
    pub wp_daemon_addrs: Arc<AtomicU64>,
    pub wp_daemon_hits: Arc<AtomicU64>,
    pub wp_daemon_speed: Arc<AtomicU64>,
    pub wp_daemon_side1_count: Arc<AtomicU64>,
    pub wp_daemon_side2_count: Arc<AtomicU64>,
    pub wp_daemon_started_at: Arc<tokio::sync::RwLock<Option<String>>>,
    pub wp_daemon_start_instant: Arc<tokio::sync::RwLock<Option<Instant>>>,
    pub wp_daemon_recent_hits: Arc<tokio::sync::RwLock<Vec<WalletHit>>>,
    pub wp_daemon_last_sample: Arc<tokio::sync::RwLock<Option<WordPoolLiveSample>>>,
    // Importer state
    pub import_running: Arc<AtomicBool>,
    pub import_cancel: Arc<AtomicBool>,
    pub import_bytes: Arc<AtomicU64>,
    pub import_total_bytes: Arc<AtomicU64>,
    pub import_rows: Arc<AtomicU64>,
    pub import_speed: Arc<AtomicU64>,
    pub import_chain: Arc<tokio::sync::RwLock<Option<String>>>,
    pub import_era: Arc<tokio::sync::RwLock<Option<String>>>,
    pub import_error: Arc<tokio::sync::RwLock<Option<String>>>,
}

impl AppState {
    fn current_index(&self) -> Arc<DuckDbWalletIndex> {
        self.index.read().unwrap().clone()
    }
}

pub struct ApiServer;

impl ApiServer {
    pub async fn run(
        port: u16,
        engine: Arc<DerivationEngine>,
        index: Arc<DuckDbWalletIndex>,
        data_dir: PathBuf,
    ) -> anyhow::Result<()> {
        let verifier = Arc::new(LiveVerifier::new(None, None));
        let db_files_count = index.db_files_indexed;
        let indexed_addrs = index.total_addresses();

        let state = Arc::new(AppState {
            engine,
            brainwallet: Arc::new(BrainwalletEngine::new()),
            index: Arc::new(RwLock::new(index)),
            verifier,
            data_dir,
            start_time: Instant::now(),
            daemon_running: Arc::new(AtomicBool::new(false)),
            daemon_phrases: Arc::new(AtomicU64::new(0)),
            daemon_addrs: Arc::new(AtomicU64::new(0)),
            daemon_hits: Arc::new(AtomicU64::new(0)),
            daemon_speed: Arc::new(AtomicU64::new(0)),
            daemon_started_at: Arc::new(tokio::sync::RwLock::new(None)),
            daemon_start_instant: Arc::new(tokio::sync::RwLock::new(None)),
            recent_hits: Arc::new(tokio::sync::RwLock::new(Vec::new())),
            daemon_last_sample: Arc::new(tokio::sync::RwLock::new(None)),
            bw_daemon_running: Arc::new(AtomicBool::new(false)),
            bw_daemon_phrases: Arc::new(AtomicU64::new(0)),
            bw_daemon_addrs: Arc::new(AtomicU64::new(0)),
            bw_daemon_hits: Arc::new(AtomicU64::new(0)),
            bw_daemon_speed: Arc::new(AtomicU64::new(0)),
            bw_daemon_started_at: Arc::new(tokio::sync::RwLock::new(None)),
            bw_daemon_start_instant: Arc::new(tokio::sync::RwLock::new(None)),
            bw_daemon_recent_hits: Arc::new(tokio::sync::RwLock::new(Vec::new())),
            bw_daemon_last_sample: Arc::new(tokio::sync::RwLock::new(None)),
            wp_scan_cancel: Arc::new(AtomicBool::new(false)),
            wp_daemon_running: Arc::new(AtomicBool::new(false)),
            wp_daemon_raw_checked: Arc::new(AtomicU64::new(0)),
            wp_daemon_valid_checked: Arc::new(AtomicU64::new(0)),
            wp_daemon_addrs: Arc::new(AtomicU64::new(0)),
            wp_daemon_hits: Arc::new(AtomicU64::new(0)),
            wp_daemon_speed: Arc::new(AtomicU64::new(0)),
            wp_daemon_side1_count: Arc::new(AtomicU64::new(0)),
            wp_daemon_side2_count: Arc::new(AtomicU64::new(0)),
            wp_daemon_started_at: Arc::new(tokio::sync::RwLock::new(None)),
            wp_daemon_start_instant: Arc::new(tokio::sync::RwLock::new(None)),
            wp_daemon_recent_hits: Arc::new(tokio::sync::RwLock::new(Vec::new())),
            wp_daemon_last_sample: Arc::new(tokio::sync::RwLock::new(None)),
            import_running: Arc::new(AtomicBool::new(false)),
            import_cancel: Arc::new(AtomicBool::new(false)),
            import_bytes: Arc::new(AtomicU64::new(0)),
            import_total_bytes: Arc::new(AtomicU64::new(0)),
            import_rows: Arc::new(AtomicU64::new(0)),
            import_speed: Arc::new(AtomicU64::new(0)),
            import_chain: Arc::new(tokio::sync::RwLock::new(None)),
            import_era: Arc::new(tokio::sync::RwLock::new(None)),
            import_error: Arc::new(tokio::sync::RwLock::new(None)),
        });

        let cors = CorsLayer::new()
            .allow_origin(AllowOrigin::mirror_request())
            .allow_methods([
                Method::GET,
                Method::POST,
                Method::OPTIONS,
                Method::PUT,
                Method::DELETE,
                Method::PATCH,
            ])
            .allow_headers(AllowHeaders::mirror_request())
            .allow_credentials(true)
            .allow_private_network(true);

        let app = Router::new()
            .route("/health", get(handle_status))
            .route("/api/status", get(handle_status))
            .route("/api/check-phrase", post(handle_check_phrase))
            .route("/api/solve-missing", post(handle_solve_missing))
            .route("/api/vertical-matrix", post(handle_vertical_matrix))
            .route("/api/daemon/stats", get(handle_daemon_stats))
            .route("/api/daemon/start", post(handle_daemon_start))
            .route("/api/daemon/stop", post(handle_daemon_stop))
            .route("/api/import/start", post(handle_import_start))
            .route("/api/import/status", get(handle_import_status))
            .route("/api/import/cancel", post(handle_import_cancel))
            .route("/api/found-wallets", get(handle_found_wallets))
            .route("/api/brainwallet/check-batch", post(handle_brainwallet_check_batch))
            .route("/api/brainwallet/generate-scan", post(handle_brainwallet_generate_scan))
            .route("/api/brainwallet/daemon/stats", get(handle_bw_daemon_stats))
            .route("/api/brainwallet/daemon/start", post(handle_bw_daemon_start))
            .route("/api/brainwallet/daemon/stop", post(handle_bw_daemon_stop))
            .route("/api/word-pool/scan", post(handle_word_pool_scan))
            .route("/api/word-pool/cancel", post(handle_word_pool_cancel))
            .route("/api/word-pool/daemon/stats", get(handle_wp_daemon_stats))
            .route("/api/word-pool/daemon/start", post(handle_wp_daemon_start))
            .route("/api/word-pool/daemon/stop", post(handle_wp_daemon_stop))
            .layer(cors)
            .with_state(state);

        let addr = SocketAddr::from(([0, 0, 0, 0], port));
        println!("\n{}", "═══════════════════════════════════════════════════════════".dimmed());
        println!(
            "🦀 RUST HIGH-SPEED API SERVER LISTENING ON: http://localhost:{}",
            port
        );
        println!(
            "   Indexed {} addresses across {} DuckDB file(s)",
            indexed_addrs, db_files_count
        );
        println!("   CORS & PNA Enabled for https://namedox.com & http://localhost:4200");
        println!("{}", "═══════════════════════════════════════════════════════════\n".dimmed());

        let listener = tokio::net::TcpListener::bind(addr).await?;
        axum::serve(listener, app).await?;

        Ok(())
    }
}

async fn persist_hits(
    recent_hits: &tokio::sync::RwLock<Vec<WalletHit>>,
    index: &DuckDbWalletIndex,
    data_dir: &PathBuf,
    hits: &[WalletHit],
) {
    if hits.is_empty() {
        return;
    }

    let json_path = data_dir.join("found_wallets.json");
    let mut guard = recent_hits.write().await;

    for h in hits {
        if !guard.iter().any(|x| x.phrase == h.phrase && x.matched_address == h.matched_address) {
            guard.insert(0, h.clone());
            if guard.len() > 200 {
                guard.pop();
            }
        }

        let eth_opt = h.matched_type.starts_with("ETH").then_some(h.matched_address.as_str());
        let btc_sw_opt = h.matched_type.starts_with("BTC_SEGWIT").then_some(h.matched_address.as_str());
        let btc_leg_opt = h.matched_type.starts_with("BTC_LEGACY").then_some(h.matched_address.as_str());

        if let Err(e) = index.save_found_wallet(
            &h.phrase,
            &h.matched_address,
            &h.matched_type,
            h.recorded_balance.as_deref(),
            h.recorded_tx_count,
            &h.database_source,
            eth_opt,
            btc_sw_opt,
            btc_leg_opt,
        ) {
            eprintln!("⚠️ Failed to persist hit {} to DuckDB: {}", h.matched_address, e);
        }

        append_hit_to_json(&json_path, h);
    }
}

// -----------------------------------------------------------------------------
// Route Handlers
// -----------------------------------------------------------------------------

async fn handle_status(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let uptime = state.start_time.elapsed().as_secs();
    let idx = state.current_index();
    Json(serde_json::json!({
        "online": true,
        "version": "0.1.0",
        "totalAddressesIndexed": idx.total_addresses(),
        "dbFilesCount": idx.db_files_indexed,
        "dataDir": state.data_dir.to_string_lossy(),
        "uptimeSeconds": uptime
    }))
}

#[derive(Deserialize)]
struct CheckPhraseReq {
    phrase: String,
    #[serde(default = "default_one", alias = "accountDepth")]
    account_depth: u32,
    #[serde(default)]
    live: bool,
}
fn default_one() -> u32 { 1 }

async fn handle_check_phrase(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<CheckPhraseReq>,
) -> impl IntoResponse {
    let t0 = Instant::now();
    let engine = state.engine.clone();
    let index = state.current_index();
    let phrase = payload.phrase.clone();
    let depth = payload.account_depth.max(1);

    let derived_res = tokio::task::spawn_blocking(move || {
        let derived = engine.derive_phrase(&phrase, depth)?;
        let mut db_hits = Vec::new();
        let mut is_in_db = false;

        for acc in &derived.additional_accounts {
            let checks = [
                (&acc.eth_address, "ETH"),
                (&acc.btc_segwit, "BTC_SEGWIT"),
                (&acc.btc_legacy, "BTC_LEGACY"),
            ];
            for (addr, chain_type) in checks {
                if let Some((origin, record)) = index.find_and_fetch(addr) {
                    is_in_db = true;
                    let file_name = origin.file_name().unwrap_or_default().to_string_lossy().to_string();
                    db_hits.push(WalletHit {
                        phrase: phrase.clone(),
                        matched_address: addr.clone(),
                        matched_type: chain_type.to_string(),
                        derivation_index: acc.index,
                        database_source: file_name,
                        recorded_balance: record.balance,
                        recorded_tx_count: record.tx_count,
                        live_balance: None,
                        live_tx_count: None,
                        found_timestamp: crate::config::now_iso(),
                    });
                }
            }
        }
        Ok::<_, anyhow::Error>((derived, is_in_db, db_hits))
    })
    .await;

    let (derived, mut is_available, mut matches) = match derived_res {
        Ok(Ok(tuple)) => tuple,
        Ok(Err(err)) => {
            return Json(serde_json::json!({
                "success": false,
                "error": err.to_string(),
                "durationMs": t0.elapsed().as_millis()
            }));
        }
        Err(join_err) => {
            return Json(serde_json::json!({
                "success": false,
                "error": format!("Worker failed: {}", join_err),
                "durationMs": t0.elapsed().as_millis()
            }));
        }
    };

    if payload.live {
        for acc in &derived.additional_accounts {
            if let Ok((b, t)) = state.verifier.check_ethereum(&acc.eth_address).await {
                let bal_str = format!("{:.6} ETH", b);
                if let Some(m) = matches.iter_mut().find(|m| m.matched_address == acc.eth_address) {
                    m.live_balance = Some(bal_str);
                    m.live_tx_count = Some(t);
                } else if b > 0.0 || t > 0 {
                    matches.push(WalletHit {
                        phrase: payload.phrase.clone(),
                        matched_address: acc.eth_address.clone(),
                        matched_type: "ETH (Live RPC Verified)".to_string(),
                        derivation_index: acc.index,
                        database_source: "Live Blockchain RPC".to_string(),
                        recorded_balance: None,
                        recorded_tx_count: None,
                        live_balance: Some(bal_str),
                        live_tx_count: Some(t),
                        found_timestamp: crate::config::now_iso(),
                    });
                }
            }

            if let Ok((b, t)) = state.verifier.check_bitcoin(&acc.btc_segwit).await {
                let bal_str = format!("{:.8} BTC", b);
                if let Some(m) = matches.iter_mut().find(|m| m.matched_address == acc.btc_segwit) {
                    m.live_balance = Some(bal_str);
                    m.live_tx_count = Some(t);
                } else if b > 0.0 || t > 0 {
                    matches.push(WalletHit {
                        phrase: payload.phrase.clone(),
                        matched_address: acc.btc_segwit.clone(),
                        matched_type: "BTC_SEGWIT (Live Mempool Verified)".to_string(),
                        derivation_index: acc.index,
                        database_source: "Live Mempool API".to_string(),
                        recorded_balance: None,
                        recorded_tx_count: None,
                        live_balance: Some(bal_str),
                        live_tx_count: Some(t),
                        found_timestamp: crate::config::now_iso(),
                    });
                }
            }
        }
        if !matches.is_empty() && !is_available {
            is_available = false; // Keep DuckDB availability distinct from live balance hits
        }
    }

    if !matches.is_empty() {
        let idx = state.current_index();
        persist_hits(&state.recent_hits, &idx, &state.data_dir, &matches).await;
    }

    Json(serde_json::json!({
        "success": true,
        "phrase": payload.phrase,
        "wallets": {
            "phrase": derived.phrase,
            "ethAddress": derived.primary_eth,
            "btcSegwit": derived.primary_btc_segwit,
            "btcLegacy": derived.primary_btc_legacy,
            "btcTaproot": derived.primary_btc_taproot
        },
        "isAvailableInDuckdb": is_available,
        "matches": matches,
        "durationMs": t0.elapsed().as_millis()
    }))
}

#[derive(Deserialize)]
struct SolveMissingReq {
    template: String,
    #[serde(default = "default_one", alias = "accountDepth")]
    account_depth: u32,
    #[serde(default, alias = "targetAddress")]
    target_address: Option<String>,
}

async fn handle_solve_missing(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<SolveMissingReq>,
) -> impl IntoResponse {
    let t0 = Instant::now();
    let word_count = payload.template.split_whitespace().filter(|&w| w == "?" || w == "*").count();
    let tested_count = if word_count == 2 { 4_194_304 } else { 2048 };

    let engine = state.engine.clone();
    let index = state.current_index();
    let template = payload.template.clone();
    let depth = payload.account_depth.max(1);
    let target = payload.target_address.clone();

    let res = tokio::task::spawn_blocking(move || {
        MissingWordSolver::solve_with_target(&template, &engine, &index, depth, target.as_deref())
    })
    .await;

    match res {
        Ok(Ok(hits)) => {
            if !hits.is_empty() {
                let idx = state.current_index();
                persist_hits(&state.recent_hits, &idx, &state.data_dir, &hits).await;
            }
            Json(serde_json::json!({
                "success": true,
                "templateOrPhrase": payload.template,
                "testedCount": tested_count,
                "durationMs": t0.elapsed().as_millis(),
                "hits": hits
            }))
        }
        Ok(Err(err)) => Json(serde_json::json!({
            "success": false,
            "error": err.to_string(),
            "durationMs": t0.elapsed().as_millis()
        })),
        Err(join_err) => Json(serde_json::json!({
            "success": false,
            "error": format!("Solver task failed: {}", join_err),
            "durationMs": t0.elapsed().as_millis()
        })),
    }
}

#[derive(Deserialize)]
struct VerticalReq {
    phrase: String,
    #[serde(default = "default_one_usize")]
    position: usize,
    #[serde(default = "default_one", alias = "accountDepth")]
    account_depth: u32,
}
fn default_one_usize() -> usize { 1 }

async fn handle_vertical_matrix(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<VerticalReq>,
) -> impl IntoResponse {
    let t0 = Instant::now();
    let engine = state.engine.clone();
    let index = state.current_index();
    let phrase = payload.phrase.clone();
    let pos = payload.position;
    let depth = payload.account_depth.max(1);

    let res = tokio::task::spawn_blocking(move || {
        VerticalMatrixScanner::scan_position(&phrase, pos, &engine, &index, depth)
    })
    .await;

    match res {
        Ok(Ok((hits, tested))) => {
            if !hits.is_empty() {
                let idx = state.current_index();
                persist_hits(&state.recent_hits, &idx, &state.data_dir, &hits).await;
            }
            Json(serde_json::json!({
                "success": true,
                "templateOrPhrase": payload.phrase,
                "testedCount": tested,
                "durationMs": t0.elapsed().as_millis(),
                "hits": hits
            }))
        }
        Ok(Err(err)) => Json(serde_json::json!({
            "success": false,
            "error": err.to_string(),
            "durationMs": t0.elapsed().as_millis()
        })),
        Err(join_err) => Json(serde_json::json!({
            "success": false,
            "error": format!("Matrix task failed: {}", join_err),
            "durationMs": t0.elapsed().as_millis()
        })),
    }
}

// -----------------------------------------------------------------------------
// Daemon Handlers
// -----------------------------------------------------------------------------

async fn handle_daemon_stats(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let is_running = state.daemon_running.load(Ordering::SeqCst);
    let phrases = state.daemon_phrases.load(Ordering::SeqCst);
    let addrs = state.daemon_addrs.load(Ordering::SeqCst);
    let hits = state.daemon_hits.load(Ordering::SeqCst);
    let speed = state.daemon_speed.load(Ordering::SeqCst);
    let started_at = state.daemon_started_at.read().await.clone();
    let recent = state.recent_hits.read().await.clone();
    let last_sample = state.daemon_last_sample.read().await.clone();
    let uptime_seconds = if is_running {
        state.daemon_start_instant.read().await.map(|t| t.elapsed().as_secs()).unwrap_or(0)
    } else {
        0
    };

    Json(serde_json::json!({
        "isRunning": is_running,
        "startedAt": started_at,
        "phrasesScanned": phrases,
        "addressesChecked": addrs,
        "speedAddrsPerSec": speed,
        "hitsFound": hits,
        "uptimeSeconds": uptime_seconds,
        "lastSample": last_sample,
        "recentHits": recent
    }))
}

#[derive(Deserialize)]
struct DaemonStartReq {
    #[serde(default = "default_batch", alias = "batchSize")]
    batch_size: Option<usize>,
    #[serde(default, alias = "intervalMs")]
    interval_ms: Option<u64>,
    #[serde(default = "default_word_count", alias = "wordCount")]
    word_count: Option<usize>,
}
fn default_batch() -> Option<usize> { Some(500) }
fn default_word_count() -> Option<usize> { Some(12) }

async fn handle_daemon_start(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<DaemonStartReq>,
) -> impl IntoResponse {
    if state.daemon_running.swap(true, Ordering::SeqCst) {
        return Json(serde_json::json!({
            "success": false,
            "message": "Daemon is already running."
        }));
    }

    *state.daemon_started_at.write().await = Some(crate::config::now_iso());
    *state.daemon_start_instant.write().await = Some(Instant::now());
    *state.daemon_last_sample.write().await = None;

    let b_size = payload.batch_size.unwrap_or(500).max(1);
    let interval = payload.interval_ms.unwrap_or(0);
    let w_count = if payload.word_count.unwrap_or(12) == 24 { 24 } else { 12 };

    let running_flag = state.daemon_running.clone();
    let phrases_counter = state.daemon_phrases.clone();
    let addrs_counter = state.daemon_addrs.clone();
    let hits_counter = state.daemon_hits.clone();
    let speed_counter = state.daemon_speed.clone();
    let recent_hits = state.recent_hits.clone();
    let daemon_last_sample = state.daemon_last_sample.clone();
    let engine = state.engine.clone();
    let index_lock = state.index.clone();
    let data_dir = state.data_dir.clone();

    tokio::spawn(async move {
        use bip39::Mnemonic;
        use rand::Rng;
        use rayon::prelude::*;
        use std::sync::Mutex;

        let mut last_speed_check = Instant::now();
        let mut last_phrases = phrases_counter.load(Ordering::SeqCst);

        while running_flag.load(Ordering::SeqCst) {
            let tick_start = Instant::now();
            let engine_ref = engine.clone();
            let index_ref = index_lock.read().unwrap().clone();

            let (hits_this_tick, sample_opt) = tokio::task::spawn_blocking(move || {
                let sample_claimed = AtomicBool::new(false);
                let sample_box: Mutex<Option<WordPoolLiveSample>> = Mutex::new(None);

                let hits: Vec<WalletHit> = (0..b_size)
                    .into_par_iter()
                    .flat_map(|_| {
                        let mut rng = rand::thread_rng();
                        let phrase = if w_count == 24 {
                            let mut entropy = [0u8; 32];
                            rng.fill(&mut entropy);
                            Mnemonic::from_entropy(&entropy).unwrap().to_string()
                        } else {
                            let mut entropy = [0u8; 16];
                            rng.fill(&mut entropy);
                            Mnemonic::from_entropy(&entropy).unwrap().to_string()
                        };

                        let mut hits = Vec::new();
                        if let Ok((eth, btc_sw, btc_leg)) = engine_ref.derive_phrase_fast_daemon(&phrase) {
                            if sample_claimed
                                .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
                                .is_ok()
                            {
                                if let Ok(mut guard) = sample_box.lock() {
                                    *guard = Some(WordPoolLiveSample {
                                        phrase: phrase.clone(),
                                        eth_address: eth.clone(),
                                        btc_segwit: btc_sw.clone(),
                                        btc_legacy: btc_leg.clone(),
                                        btc_legacy_uncompressed: None,
                                    });
                                }
                            }
                            let checks = [
                                (eth, "ETH"),
                                (btc_sw, "BTC_SEGWIT"),
                                (btc_leg, "BTC_LEGACY"),
                            ];
                            for (addr, chain_type) in checks {
                                if let Some((orig, rec)) = index_ref.find_and_fetch(&addr) {
                                    hits.push(WalletHit {
                                        phrase: phrase.clone(),
                                        matched_address: addr,
                                        matched_type: chain_type.to_string(),
                                        derivation_index: 0,
                                        database_source: orig.file_name().unwrap_or_default().to_string_lossy().to_string(),
                                        recorded_balance: rec.balance,
                                        recorded_tx_count: rec.tx_count,
                                        live_balance: None,
                                        live_tx_count: None,
                                        found_timestamp: crate::config::now_iso(),
                                    });
                                }
                            }
                        }
                        hits
                    })
                    .collect();

                (hits, sample_box.into_inner().unwrap_or(None))
            })
            .await
            .unwrap_or_default();

            if let Some(sample) = sample_opt {
                *daemon_last_sample.write().await = Some(sample);
            }

            if !hits_this_tick.is_empty() {
                hits_counter.fetch_add(hits_this_tick.len() as u64, Ordering::SeqCst);
                let idx_snapshot = index_lock.read().unwrap().clone();
                persist_hits(&recent_hits, &idx_snapshot, &data_dir, &hits_this_tick).await;

                for h in &hits_this_tick {
                    crate::scanner::daemon::send_telegram_goat_alert(
                        &h.matched_address,
                        &h.matched_type,
                        h.recorded_balance.as_deref(),
                        &h.database_source,
                        "24/7 Autonomous Daemon",
                    )
                    .await;
                }
            }

            let phrases_count = b_size as u64;
            phrases_counter.fetch_add(phrases_count, Ordering::SeqCst);
            addrs_counter.fetch_add(phrases_count * 3, Ordering::SeqCst);

            let elapsed_sec = last_speed_check.elapsed().as_secs_f64();
            if elapsed_sec >= 1.0 {
                let current_p = phrases_counter.load(Ordering::SeqCst);
                let diff = current_p.saturating_sub(last_phrases);
                let sp = ((diff * 3) as f64 / elapsed_sec).round() as u64;
                speed_counter.store(sp, Ordering::SeqCst);
                last_phrases = current_p;
                last_speed_check = Instant::now();
            }

            if interval > 0 {
                let elapsed_ms = tick_start.elapsed().as_millis() as u64;
                if elapsed_ms < interval {
                    tokio::time::sleep(Duration::from_millis(interval - elapsed_ms)).await;
                }
            } else {
                tokio::task::yield_now().await;
            }
        }
    });

    Json(serde_json::json!({
        "success": true,
        "message": format!("24/7 Autonomous Scanner Daemon started (batchSize={}, intervalMs={}, wordCount={}).", b_size, interval, w_count)
    }))
}

async fn handle_daemon_stop(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    state.daemon_running.store(false, Ordering::SeqCst);
    *state.daemon_start_instant.write().await = None;
    state.daemon_speed.store(0, Ordering::SeqCst);
    Json(serde_json::json!({
        "success": true,
        "message": "Daemon stop signaled."
    }))
}

// -----------------------------------------------------------------------------
// Importer Handlers
// -----------------------------------------------------------------------------

async fn handle_import_status(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let running = state.import_running.load(Ordering::SeqCst);
    let bytes = state.import_bytes.load(Ordering::SeqCst);
    let total = state.import_total_bytes.load(Ordering::SeqCst);
    let rows = state.import_rows.load(Ordering::SeqCst);
    let speed = state.import_speed.load(Ordering::SeqCst);
    let chain = state.import_chain.read().await.clone();
    let era = state.import_era.read().await.clone();
    let error = state.import_error.read().await.clone();

    let percent = if total > 0 {
        ((bytes as f64 / total as f64) * 100.0).min(100.0).round() as u8
    } else {
        0
    };

    Json(serde_json::json!({
        "isRunning": running,
        "chain": chain,
        "era": era,
        "bytesDownloaded": bytes,
        "totalBytes": total,
        "percent": percent,
        "rowsImported": rows,
        "speedRowsPerSec": speed,
        "error": error
    }))
}

#[derive(Deserialize)]
struct ImportStartReq {
    chain: Option<String>,
    era: Option<String>,
    limit: Option<usize>,
    #[serde(default, alias = "customUrl")]
    custom_url: Option<String>,
}

async fn handle_import_start(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<ImportStartReq>,
) -> impl IntoResponse {
    if state.import_running.swap(true, Ordering::SeqCst) {
        return Json(serde_json::json!({
            "success": false,
            "message": "An import is already running."
        }));
    }

    let chain_str = payload.chain.unwrap_or_else(|| "both".to_string());
    let era_str = payload.era.unwrap_or_else(|| "all".to_string());
    let era_enum = match era_str.to_lowercase().as_str() {
        "satoshi" => SnapshotEra::Satoshi,
        "early" => SnapshotEra::Early,
        "modern" => SnapshotEra::Modern,
        "present" => SnapshotEra::Present,
        _ => SnapshotEra::All,
    };

    *state.import_chain.write().await = Some(chain_str.clone());
    *state.import_era.write().await = Some(era_str);
    *state.import_error.write().await = None;
    state.import_cancel.store(false, Ordering::SeqCst);
    state.import_rows.store(0, Ordering::SeqCst);
    state.import_bytes.store(0, Ordering::SeqCst);
    state.import_total_bytes.store(0, Ordering::SeqCst);
    state.import_speed.store(0, Ordering::SeqCst);

    let data_dir = state.data_dir.clone();
    let running_flag = state.import_running.clone();
    let cancel_flag = state.import_cancel.clone();
    let bytes_counter = state.import_bytes.clone();
    let total_bytes_counter = state.import_total_bytes.clone();
    let rows_counter = state.import_rows.clone();
    let speed_counter = state.import_speed.clone();
    let err_holder = state.import_error.clone();
    let index_lock = state.index.clone();

    tokio::spawn(async move {
        match crate::importer::SnapshotImporter::run_pipeline(
            &chain_str,
            era_enum,
            payload.limit,
            payload.custom_url.as_deref(),
            &data_dir,
            Some(bytes_counter),
            Some(total_bytes_counter),
            Some(rows_counter.clone()),
            Some(speed_counter),
            Some(cancel_flag),
        )
        .await
        {
            Ok(count) => {
                println!("Snapshot import completed ({} rows). Refreshing index...", count);
                rows_counter.store(count as u64, Ordering::SeqCst);
                let reload_dir = data_dir.clone();
                if let Ok(Ok(new_idx)) = tokio::task::spawn_blocking(move || DuckDbWalletIndex::load_from_dir(&reload_dir)).await {
                    *index_lock.write().unwrap() = Arc::new(new_idx);
                    println!("✅ In-memory address index refreshed after import.");
                }
            }
            Err(e) => {
                eprintln!("Snapshot import error: {}", e);
                *err_holder.write().await = Some(e.to_string());
            }
        }
        running_flag.store(false, Ordering::SeqCst);
    });

    Json(serde_json::json!({
        "success": true,
        "message": "Snapshot import initiated."
    }))
}

async fn handle_import_cancel(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    state.import_cancel.store(true, Ordering::SeqCst);
    Json(serde_json::json!({
        "success": true,
        "message": "Snapshot import cancellation requested."
    }))
}

async fn handle_found_wallets(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let idx = state.current_index();
    let mut combined = tokio::task::spawn_blocking(move || idx.load_found_wallets(200).unwrap_or_default())
        .await
        .unwrap_or_default();

    let recent = state.recent_hits.read().await.clone();
    let mut seen: HashSet<(String, String)> = combined
        .iter()
        .map(|h| (h.phrase.clone(), h.matched_address.clone()))
        .collect();

    for r in recent {
        if seen.insert((r.phrase.clone(), r.matched_address.clone())) {
            combined.insert(0, r);
        }
    }

    Json(combined)
}

// -----------------------------------------------------------------------------
// Satoshi-Era Brainwallet Handlers (No BIP-39)
// -----------------------------------------------------------------------------

#[derive(Deserialize)]
struct BrainwalletBatchReq {
    phrases: Vec<String>,
}

async fn handle_brainwallet_check_batch(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<BrainwalletBatchReq>,
) -> impl IntoResponse {
    let t0 = Instant::now();
    let bw = state.brainwallet.clone();
    let idx = state.current_index();
    let phrases = payload.phrases;

    let res = tokio::task::spawn_blocking(move || bw.check_batch(&phrases, &idx)).await;

    match res {
        Ok((hits, samples, checked)) => {
            if !hits.is_empty() {
                let idx_now = state.current_index();
                persist_hits(&state.recent_hits, &idx_now, &state.data_dir, &hits).await;
            }
            let elapsed_ms = t0.elapsed().as_millis().max(1) as u64;
            let addrs_checked = checked * 5;
            let speed = ((addrs_checked as f64) / (elapsed_ms as f64 / 1000.0)).round() as u64;

            Json(serde_json::json!({
                "success": true,
                "checkedCount": checked,
                "addressesChecked": addrs_checked,
                "speedAddrsPerSec": speed,
                "durationMs": elapsed_ms,
                "hits": hits,
                "samples": samples
            }))
        }
        Err(e) => Json(serde_json::json!({
            "success": false,
            "error": format!("Brainwallet batch task failed: {}", e),
            "durationMs": t0.elapsed().as_millis()
        })),
    }
}

#[derive(Deserialize)]
struct BrainwalletGenerateReq {
    #[serde(default = "default_bw_count")]
    count: usize,
    #[serde(default = "default_bw_lengths", alias = "wordLengths")]
    word_lengths: Vec<usize>,
    #[serde(default = "default_bw_sep")]
    separator: String,
    #[serde(default, alias = "seedWords")]
    seed_words: Vec<String>,
}
fn default_bw_count() -> usize { 10_000 }
fn default_bw_lengths() -> Vec<usize> { vec![5] }
fn default_bw_sep() -> String { " ".to_string() }

async fn handle_brainwallet_generate_scan(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<BrainwalletGenerateReq>,
) -> impl IntoResponse {
    let t0 = Instant::now();
    let bw = state.brainwallet.clone();
    let idx = state.current_index();
    let count = payload.count;
    let lengths = payload.word_lengths;
    let separator = payload.separator;
    let seed_words = payload.seed_words;

    let res = tokio::task::spawn_blocking(move || {
        bw.generate_and_scan(count, &lengths, &separator, &seed_words, &idx)
    })
    .await;

    match res {
        Ok((hits, samples, checked)) => {
            if !hits.is_empty() {
                let idx_now = state.current_index();
                persist_hits(&state.recent_hits, &idx_now, &state.data_dir, &hits).await;
            }
            let elapsed_ms = t0.elapsed().as_millis().max(1) as u64;
            let addrs_checked = checked * 5;
            let speed = ((addrs_checked as f64) / (elapsed_ms as f64 / 1000.0)).round() as u64;

            Json(serde_json::json!({
                "success": true,
                "checkedCount": checked,
                "addressesChecked": addrs_checked,
                "speedAddrsPerSec": speed,
                "durationMs": elapsed_ms,
                "hits": hits,
                "samples": samples
            }))
        }
        Err(e) => Json(serde_json::json!({
            "success": false,
            "error": format!("Brainwallet generator task failed: {}", e),
            "durationMs": t0.elapsed().as_millis()
        })),
    }
}

// -----------------------------------------------------------------------------
// 24/7 Autonomous Satoshi Brainwallet Daemon Handlers
// -----------------------------------------------------------------------------

async fn handle_bw_daemon_stats(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let is_running = state.bw_daemon_running.load(Ordering::SeqCst);
    let phrases = state.bw_daemon_phrases.load(Ordering::SeqCst);
    let addrs = state.bw_daemon_addrs.load(Ordering::SeqCst);
    let hits = state.bw_daemon_hits.load(Ordering::SeqCst);
    let speed = state.bw_daemon_speed.load(Ordering::SeqCst);
    let started_at = state.bw_daemon_started_at.read().await.clone();
    let recent = state.bw_daemon_recent_hits.read().await.clone();
    let last_sample = state.bw_daemon_last_sample.read().await.clone();
    let uptime_seconds = if is_running {
        state
            .bw_daemon_start_instant
            .read()
            .await
            .map(|t| t.elapsed().as_secs())
            .unwrap_or(0)
    } else {
        0
    };

    Json(serde_json::json!({
        "isRunning": is_running,
        "startedAt": started_at,
        "phrasesScanned": phrases,
        "addressesChecked": addrs,
        "speedAddrsPerSec": speed,
        "hitsFound": hits,
        "uptimeSeconds": uptime_seconds,
        "lastSample": last_sample,
        "recentHits": recent
    }))
}

#[derive(Deserialize)]
struct BwDaemonStartReq {
    #[serde(default = "default_bw_daemon_batch", alias = "batchSize")]
    batch_size: Option<usize>,
    #[serde(default, alias = "intervalMs")]
    interval_ms: Option<u64>,
    #[serde(default = "default_min_words", alias = "minWords")]
    min_words: Option<usize>,
    #[serde(default = "default_max_words", alias = "maxWords")]
    max_words: Option<usize>,
    #[serde(default = "default_min_len", alias = "minLen")]
    min_len: Option<usize>,
    #[serde(default = "default_max_len", alias = "maxLen")]
    max_len: Option<usize>,
    #[serde(default)]
    separator: Option<String>,
    #[serde(default, alias = "seedWords")]
    seed_words: Vec<String>,
}
fn default_bw_daemon_batch() -> Option<usize> { Some(10_000) }
fn default_min_words() -> Option<usize> { Some(2) }
fn default_max_words() -> Option<usize> { Some(3) }
fn default_min_len() -> Option<usize> { Some(2) }
fn default_max_len() -> Option<usize> { Some(7) }

async fn handle_bw_daemon_start(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<BwDaemonStartReq>,
) -> impl IntoResponse {
    if state.bw_daemon_running.swap(true, Ordering::SeqCst) {
        return Json(serde_json::json!({
            "success": false,
            "message": "24/7 Satoshi Brainwallet Daemon is already running."
        }));
    }

    *state.bw_daemon_started_at.write().await = Some(crate::config::now_iso());
    *state.bw_daemon_start_instant.write().await = Some(Instant::now());
    *state.bw_daemon_last_sample.write().await = None;

    let b_size = payload.batch_size.unwrap_or(10_000).clamp(100, 500_000);
    let interval = payload.interval_ms.unwrap_or(0);
    let min_words = payload.min_words.unwrap_or(2).clamp(1, 12);
    let max_words = payload.max_words.unwrap_or(3).clamp(min_words, 12);
    let min_len = payload.min_len.unwrap_or(2).clamp(2, 24);
    let max_len = payload.max_len.unwrap_or(7).clamp(min_len, 24);
    let separator = payload.separator.unwrap_or_else(|| " ".to_string());
    let seed_words = Arc::new(payload.seed_words);

    let running_flag = state.bw_daemon_running.clone();
    let phrases_counter = state.bw_daemon_phrases.clone();
    let addrs_counter = state.bw_daemon_addrs.clone();
    let hits_counter = state.bw_daemon_hits.clone();
    let speed_counter = state.bw_daemon_speed.clone();
    let bw_recent_hits = state.bw_daemon_recent_hits.clone();
    let bw_last_sample = state.bw_daemon_last_sample.clone();
    let global_recent_hits = state.recent_hits.clone();
    let bw = state.brainwallet.clone();
    let index_lock = state.index.clone();
    let data_dir = state.data_dir.clone();

    tokio::spawn(async move {
        let mut last_speed_check = Instant::now();
        let mut last_phrases = phrases_counter.load(Ordering::SeqCst);

        while running_flag.load(Ordering::SeqCst) {
            let tick_start = Instant::now();
            let bw_ref = bw.clone();
            let index_ref = index_lock.read().unwrap().clone();
            let sep_ref = separator.clone();
            let seeds_ref = seed_words.clone();

            let (hits_this_tick, checked, sample_opt) = tokio::task::spawn_blocking(move || {
                bw_ref.generate_and_scan_range(
                    b_size,
                    min_words,
                    max_words,
                    min_len,
                    max_len,
                    &sep_ref,
                    &seeds_ref,
                    &index_ref,
                )
            })
            .await
            .unwrap_or_default();

            if let Some(d) = sample_opt {
                *bw_last_sample.write().await = Some(WordPoolLiveSample {
                    phrase: d.passphrase,
                    eth_address: d.eth_address,
                    btc_segwit: d.btc_segwit,
                    btc_legacy: d.btc_legacy,
                    btc_legacy_uncompressed: Some(d.btc_legacy_uncompressed),
                });
            }

            if !hits_this_tick.is_empty() {
                hits_counter.fetch_add(hits_this_tick.len() as u64, Ordering::SeqCst);
                let idx_snapshot = index_lock.read().unwrap().clone();
                persist_hits(&global_recent_hits, &idx_snapshot, &data_dir, &hits_this_tick).await;

                {
                    let mut guard = bw_recent_hits.write().await;
                    for h in &hits_this_tick {
                        if !guard.iter().any(|x| x.phrase == h.phrase && x.matched_address == h.matched_address) {
                            guard.insert(0, h.clone());
                            if guard.len() > 100 {
                                guard.pop();
                            }
                        }
                    }
                }

                for h in &hits_this_tick {
                    crate::scanner::daemon::send_telegram_goat_alert(
                        &h.matched_address,
                        &h.matched_type,
                        h.recorded_balance.as_deref(),
                        &h.database_source,
                        "24/7 Satoshi Brainwallet Daemon",
                    )
                    .await;
                }
            }

            let phrases_count = checked as u64;
            phrases_counter.fetch_add(phrases_count, Ordering::SeqCst);
            addrs_counter.fetch_add(phrases_count * 5, Ordering::SeqCst);

            let elapsed_sec = last_speed_check.elapsed().as_secs_f64();
            if elapsed_sec >= 1.0 {
                let current_p = phrases_counter.load(Ordering::SeqCst);
                let diff = current_p.saturating_sub(last_phrases);
                let sp = ((diff * 5) as f64 / elapsed_sec).round() as u64;
                speed_counter.store(sp, Ordering::SeqCst);
                last_phrases = current_p;
                last_speed_check = Instant::now();
            }

            if interval > 0 {
                let elapsed_ms = tick_start.elapsed().as_millis() as u64;
                if elapsed_ms < interval {
                    tokio::time::sleep(Duration::from_millis(interval - elapsed_ms)).await;
                }
            } else {
                tokio::task::yield_now().await;
            }
        }
    });

    Json(serde_json::json!({
        "success": true,
        "message": format!(
            "24/7 Satoshi Brainwallet Daemon started (words={}..{}, chars={}..{}, batchSize={}).",
            min_words, max_words, min_len, max_len, b_size
        )
    }))
}

async fn handle_bw_daemon_stop(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    state.bw_daemon_running.store(false, Ordering::SeqCst);
    *state.bw_daemon_start_instant.write().await = None;
    state.bw_daemon_speed.store(0, Ordering::SeqCst);
    Json(serde_json::json!({
        "success": true,
        "message": "24/7 Satoshi Brainwallet Daemon stop signaled."
    }))
}

// -----------------------------------------------------------------------------
// Custom Two-Side Word-Pool Recovery & 24/7 Word-Pool Daemon Handlers
// -----------------------------------------------------------------------------

#[derive(Deserialize)]
struct WordPoolScanReq {
    words: Vec<String>,
    #[serde(default, alias = "endWords")]
    end_words: Vec<String>,
    #[serde(default = "default_wp_mode")]
    mode: String,
    #[serde(default = "default_wp_word_count", alias = "targetWordCount")]
    target_word_count: usize,
    #[serde(default, alias = "allowRepeats")]
    allow_repeats: bool,
    #[serde(default)]
    template: Option<String>,
    #[serde(default, alias = "targetAddress")]
    target_address: Option<String>,
    #[serde(default = "default_one", alias = "accountDepth")]
    account_depth: u32,
}
fn default_wp_mode() -> String { "grid".to_string() }
fn default_wp_word_count() -> usize { 12 }

async fn handle_word_pool_scan(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<WordPoolScanReq>,
) -> impl IntoResponse {
    let t0 = Instant::now();
    let mode = match WordPoolMode::from_str(&payload.mode) {
        Ok(m) => m,
        Err(e) => {
            return Json(serde_json::json!({
                "success": false,
                "error": e.to_string(),
                "durationMs": t0.elapsed().as_millis()
            }));
        }
    };

    state.wp_scan_cancel.store(false, Ordering::SeqCst);
    let cancel_flag = state.wp_scan_cancel.clone();

    let engine = state.engine.clone();
    let index = state.current_index();
    let words = payload.words;
    let end_words = payload.end_words;
    let target_word_count = payload.target_word_count;
    let allow_repeats = payload.allow_repeats;
    let template = payload.template;
    let target_address = payload.target_address;
    let depth = payload.account_depth.max(1);

    let res = tokio::task::spawn_blocking(move || {
        WordPoolScanner::scan(
            &words,
            &end_words,
            mode,
            target_word_count,
            allow_repeats,
            template.as_deref(),
            target_address.as_deref(),
            &engine,
            &index,
            depth,
            Some(&cancel_flag),
        )
    })
    .await;

    match res {
        Ok(Ok(out)) => {
            if !out.hits.is_empty() {
                let idx = state.current_index();
                persist_hits(&state.recent_hits, &idx, &state.data_dir, &out.hits).await;
            }
            Json(serde_json::json!({
                "success": true,
                "mode": out.mode,
                "poolSize": out.pool_size,
                "uniquePoolSize": out.unique_pool_size,
                "endPoolSize": out.end_pool_size,
                "targetWordCount": out.target_word_count,
                "rawTested": out.raw_tested,
                "validBip39Tested": out.valid_bip39_tested,
                "invalidWords": out.invalid_words,
                "durationMs": t0.elapsed().as_millis(),
                "hits": out.hits
            }))
        }
        Ok(Err(err)) => Json(serde_json::json!({
            "success": false,
            "error": err.to_string(),
            "durationMs": t0.elapsed().as_millis()
        })),
        Err(join_err) => Json(serde_json::json!({
            "success": false,
            "error": format!("Word-pool scan task failed: {}", join_err),
            "durationMs": t0.elapsed().as_millis()
        })),
    }
}

async fn handle_word_pool_cancel(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    state.wp_scan_cancel.store(true, Ordering::SeqCst);
    Json(serde_json::json!({
        "success": true,
        "message": "Word-pool scan cancel signaled."
    }))
}

async fn handle_wp_daemon_stats(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    let is_running = state.wp_daemon_running.load(Ordering::SeqCst);
    let raw_checked = state.wp_daemon_raw_checked.load(Ordering::SeqCst);
    let valid_checked = state.wp_daemon_valid_checked.load(Ordering::SeqCst);
    let addrs = state.wp_daemon_addrs.load(Ordering::SeqCst);
    let hits = state.wp_daemon_hits.load(Ordering::SeqCst);
    let speed = state.wp_daemon_speed.load(Ordering::SeqCst);
    let side1_count = state.wp_daemon_side1_count.load(Ordering::SeqCst);
    let side2_count = state.wp_daemon_side2_count.load(Ordering::SeqCst);
    let started_at = state.wp_daemon_started_at.read().await.clone();
    let recent = state.wp_daemon_recent_hits.read().await.clone();
    let last_sample = state.wp_daemon_last_sample.read().await.clone();
    let uptime_seconds = if is_running {
        state
            .wp_daemon_start_instant
            .read()
            .await
            .map(|t| t.elapsed().as_secs())
            .unwrap_or(0)
    } else {
        0
    };

    Json(serde_json::json!({
        "isRunning": is_running,
        "startedAt": started_at,
        "rawChecked": raw_checked,
        "phrasesScanned": valid_checked,
        "addressesChecked": addrs,
        "speedAddrsPerSec": speed,
        "hitsFound": hits,
        "uptimeSeconds": uptime_seconds,
        "side1Count": side1_count,
        "side2Count": side2_count,
        "lastSample": last_sample,
        "recentHits": recent
    }))
}

#[derive(Deserialize)]
struct WpDaemonStartReq {
    words: Vec<String>,
    #[serde(default, alias = "endWords")]
    end_words: Vec<String>,
    #[serde(default = "default_wp_word_count", alias = "targetWordCount")]
    target_word_count: usize,
    #[serde(default, alias = "allowRepeats")]
    allow_repeats: bool,
    #[serde(default)]
    template: Option<String>,
    #[serde(default, alias = "targetAddress")]
    target_address: Option<String>,
    #[serde(default = "default_wp_batch", alias = "batchSize")]
    batch_size: Option<usize>,
    #[serde(default, alias = "intervalMs")]
    interval_ms: Option<u64>,
}
fn default_wp_batch() -> Option<usize> { Some(4_000) }

async fn handle_wp_daemon_start(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<WpDaemonStartReq>,
) -> impl IntoResponse {
    if state.wp_daemon_running.load(Ordering::SeqCst) {
        return Json(serde_json::json!({
            "success": false,
            "message": "24/7 Word-Pool Daemon is already running."
        }));
    }

    let w_count = if payload.target_word_count == 24 { 24 } else { 12 };
    let parsed_body = parse_bip39_pool(&payload.words);
    let parsed_end = parse_bip39_pool(&payload.end_words);
    let has_end_input = !payload.end_words.is_empty()
        && payload.end_words.iter().any(|s| !s.trim().is_empty());

    if has_end_input && parsed_end.unique_indices.is_empty() {
        return Json(serde_json::json!({
            "success": false,
            "message": "Side 2 (End Keywords) has no valid BIP-39 English words."
        }));
    }

    let use_two_side = !parsed_end.unique_indices.is_empty();
    let tpl_opt = payload.template.as_deref().map(|s| s.trim()).filter(|s| !s.is_empty());
    let min_body_needed = if use_two_side { w_count - 1 } else { w_count };

    if tpl_opt.is_none() {
        if parsed_body.ordered_indices.is_empty() {
            return Json(serde_json::json!({
                "success": false,
                "message": "No valid BIP-39 English words found in Side 1 pool."
            }));
        }
        if !payload.allow_repeats && parsed_body.ordered_indices.len() < min_body_needed {
            return Json(serde_json::json!({
                "success": false,
                "message": format!(
                    "Need at least {} valid BIP-39 words in Side 1 when repeats are disabled (found {}).",
                    min_body_needed,
                    parsed_body.ordered_indices.len()
                )
            }));
        }
    }

    let wordlist = bip39::Language::English.word_list();
    let slot_candidates = if let Some(tpl) = tpl_opt {
        let end_ref = if use_two_side {
            Some(parsed_end.unique_indices.as_slice())
        } else {
            None
        };
        match parse_template_slots(tpl, &parsed_body.unique_indices, end_ref, w_count, wordlist) {
            Ok(slots) => Some(Arc::new(slots)),
            Err(e) => {
                return Json(serde_json::json!({
                    "success": false,
                    "message": e.to_string()
                }));
            }
        }
    } else {
        None
    };

    if state.wp_daemon_running.swap(true, Ordering::SeqCst) {
        return Json(serde_json::json!({
            "success": false,
            "message": "24/7 Word-Pool Daemon is already running."
        }));
    }

    *state.wp_daemon_started_at.write().await = Some(crate::config::now_iso());
    *state.wp_daemon_start_instant.write().await = Some(Instant::now());
    *state.wp_daemon_last_sample.write().await = None;

    let b_size = payload.batch_size.unwrap_or(4_000).clamp(500, 500_000);
    let interval = payload.interval_ms.unwrap_or(0);
    let allow_repeats = payload.allow_repeats;
    let body_pool = Arc::new(parsed_body.ordered_indices);
    let end_pool = Arc::new(parsed_end.unique_indices);
    let end_pool_len = end_pool.len();
    state.wp_daemon_side1_count.store(body_pool.len() as u64, Ordering::SeqCst);
    state.wp_daemon_side2_count.store(end_pool_len as u64, Ordering::SeqCst);
    let target_addr = payload.target_address.map(|s| s.trim().to_string()).filter(|s| !s.is_empty());

    let mut invalid_words = parsed_body.invalid_words;
    for w in parsed_end.invalid_words {
        invalid_words.push(format!("end:{}", w));
    }

    let running_flag = state.wp_daemon_running.clone();
    let raw_counter = state.wp_daemon_raw_checked.clone();
    let valid_counter = state.wp_daemon_valid_checked.clone();
    let addrs_counter = state.wp_daemon_addrs.clone();
    let hits_counter = state.wp_daemon_hits.clone();
    let speed_counter = state.wp_daemon_speed.clone();
    let wp_recent_hits = state.wp_daemon_recent_hits.clone();
    let wp_last_sample = state.wp_daemon_last_sample.clone();
    let global_recent_hits = state.recent_hits.clone();
    let engine = state.engine.clone();
    let index_lock = state.index.clone();
    let data_dir = state.data_dir.clone();

    tokio::spawn(async move {
        let mut last_speed_check = Instant::now();
        let mut last_valid = valid_counter.load(Ordering::SeqCst);

        while running_flag.load(Ordering::SeqCst) {
            let tick_start = Instant::now();
            let engine_ref = engine.clone();
            let index_ref = index_lock.read().unwrap().clone();
            let pool_ref = body_pool.clone();
            let end_ref = end_pool.clone();
            let slots_ref = slot_candidates.clone();
            let target_ref = target_addr.clone();
            let raw_ref = raw_counter.clone();
            let valid_ref = valid_counter.clone();
            let addrs_ref = addrs_counter.clone();

            let (hits_this_tick, sample_opt) = tokio::task::spawn_blocking(move || {
                WordPoolScanner::sample_daemon_batch(
                    &pool_ref,
                    &end_ref,
                    slots_ref.as_deref().map(|v| v.as_slice()),
                    w_count,
                    allow_repeats,
                    b_size,
                    target_ref.as_deref(),
                    &engine_ref,
                    &index_ref,
                    &raw_ref,
                    &valid_ref,
                    &addrs_ref,
                )
            })
            .await
            .unwrap_or_default();

            if let Some(sample) = sample_opt {
                *wp_last_sample.write().await = Some(sample);
            }

            if !hits_this_tick.is_empty() {
                hits_counter.fetch_add(hits_this_tick.len() as u64, Ordering::SeqCst);
                let idx_snapshot = index_lock.read().unwrap().clone();
                persist_hits(&global_recent_hits, &idx_snapshot, &data_dir, &hits_this_tick).await;

                {
                    let mut guard = wp_recent_hits.write().await;
                    for h in &hits_this_tick {
                        if !guard.iter().any(|x| x.phrase == h.phrase && x.matched_address == h.matched_address) {
                            guard.insert(0, h.clone());
                            if guard.len() > 100 {
                                guard.pop();
                            }
                        }
                    }
                }

                for h in &hits_this_tick {
                    crate::scanner::daemon::send_telegram_goat_alert(
                        &h.matched_address,
                        &h.matched_type,
                        h.recorded_balance.as_deref(),
                        &h.database_source,
                        "24/7 Word-Pool Daemon",
                    )
                    .await;
                }
            }

            let elapsed_sec = last_speed_check.elapsed().as_secs_f64();
            if elapsed_sec >= 1.0 {
                let current_v = valid_counter.load(Ordering::SeqCst);
                let diff = current_v.saturating_sub(last_valid);
                let sp = ((diff * 3) as f64 / elapsed_sec).round() as u64;
                speed_counter.store(sp, Ordering::SeqCst);
                last_valid = current_v;
                last_speed_check = Instant::now();
            }

            if interval > 0 {
                let elapsed_ms = tick_start.elapsed().as_millis() as u64;
                if elapsed_ms < interval {
                    tokio::time::sleep(Duration::from_millis(interval - elapsed_ms)).await;
                }
            } else {
                tokio::task::yield_now().await;
            }
        }
    });

    Json(serde_json::json!({
        "success": true,
        "message": format!(
            "24/7 Two-Side Word-Pool Daemon started ({}-word phrases, endWords={}, repeats={}, batchSize={}).",
            w_count, end_pool_len, allow_repeats, b_size
        ),
        "invalidWords": invalid_words
    }))
}

async fn handle_wp_daemon_stop(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    state.wp_daemon_running.store(false, Ordering::SeqCst);
    *state.wp_daemon_start_instant.write().await = None;
    state.wp_daemon_speed.store(0, Ordering::SeqCst);
    Json(serde_json::json!({
        "success": true,
        "message": "24/7 Word-Pool Daemon stop signaled."
    }))
}
