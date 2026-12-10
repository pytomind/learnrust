// =============================================================================
// Custom Two-Side Word-Pool Recovery Engine
// Supports Side 1 (Body Pool: 1..11 or 1..23) + Side 2 (End Keywords: #12 or #24)
// Modes: Grid/Vertical, Ordered Subsequence, Template/Locked, Permutations, 24/7 Daemon
// =============================================================================
use anyhow::{anyhow, Result};
use rand::Rng;
use rayon::prelude::*;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Mutex;

use crate::crypto::DerivationEngine;
use crate::database::{DuckDbWalletIndex, WalletHit};

const MAX_SYNC_SUBSEQUENCE_RAW: u128 = 2_000_000;
const MAX_SYNC_TEMPLATE_RAW: u128 = 2_000_000;
const MAX_SYNC_PERMUTATION_RAW: u128 = 2_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WordPoolMode {
    Grid,
    Subsequence,
    Template,
    Permutations,
}

impl WordPoolMode {
    pub fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_lowercase().as_str() {
            "grid" | "vertical" | "vertical_grid" => Ok(Self::Grid),
            "subsequence" | "ordered" | "subset" => Ok(Self::Subsequence),
            "template" | "locked" | "slots" => Ok(Self::Template),
            "permutations" | "permute" | "all" => Ok(Self::Permutations),
            other => Err(anyhow!(
                "Unknown word pool mode '{}'. Expected: grid, subsequence, template, or permutations.",
                other
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ParsedPool {
    /// Preserves order as entered (duplicates kept)
    pub ordered_indices: Vec<u16>,
    /// Deduplicated pool indices (preserving first-seen order)
    pub unique_indices: Vec<u16>,
    /// Words from user input that are not in the BIP-39 English wordlist
    pub invalid_words: Vec<String>,
}

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct WordPoolLiveSample {
    pub phrase: String,
    pub eth_address: String,
    pub btc_segwit: String,
    pub btc_legacy: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub btc_legacy_uncompressed: Option<String>,
}

#[derive(Debug, Clone)]
pub struct WordPoolScanOutput {
    pub mode: String,
    pub pool_size: usize,
    pub unique_pool_size: usize,
    pub end_pool_size: usize,
    pub target_word_count: usize,
    pub raw_tested: u64,
    pub valid_bip39_tested: u64,
    pub invalid_words: Vec<String>,
    pub hits: Vec<WalletHit>,
}

/// Parses raw user words (separated by whitespace, commas, or semicolons) into BIP-39 English indices.
pub fn parse_bip39_pool(words: &[String]) -> ParsedPool {
    let wordlist = bip39::Language::English.word_list();
    let mut ordered_indices = Vec::new();
    let mut unique_indices = Vec::new();
    let mut seen = HashSet::new();
    let mut invalid_words = Vec::new();

    for raw in words {
        for token in raw.split(|c: char| c.is_whitespace() || c == ',' || c == ';') {
            let clean = token.trim().to_lowercase();
            if clean.is_empty() {
                continue;
            }
            match wordlist.binary_search(&clean.as_str()) {
                Ok(idx) => {
                    let idx_u16 = idx as u16;
                    ordered_indices.push(idx_u16);
                    if seen.insert(idx_u16) {
                        unique_indices.push(idx_u16);
                    }
                }
                Err(_) => {
                    invalid_words.push(clean);
                }
            }
        }
    }

    ParsedPool {
        ordered_indices,
        unique_indices,
        invalid_words,
    }
}

struct PackedPrefix {
    entropy: [u8; 32],
    acc: u32,
    entropy_len: usize,
    is_12_word: bool,
}

#[inline]
fn pack_prefix(prefix: &[u16]) -> Option<PackedPrefix> {
    let plen = prefix.len();
    if plen != 11 && plen != 23 {
        return None;
    }
    let entropy_len = if plen == 11 { 16 } else { 32 };
    let mut entropy = [0u8; 32];
    let mut out_idx = 0usize;
    let mut acc: u32 = 0;
    let mut bits: u32 = 0;

    for &idx in prefix {
        if idx >= 2048 {
            return None;
        }
        acc = (acc << 11) | (idx as u32);
        bits += 11;
        while bits >= 8 {
            bits -= 8;
            entropy[out_idx] = (acc >> bits) as u8;
            out_idx += 1;
            acc &= (1u32 << bits) - 1;
        }
    }

    Some(PackedPrefix {
        entropy,
        acc,
        entropy_len,
        is_12_word: plen == 11,
    })
}

/// Fast zero-allocation BIP-39 checksum validator on 11-bit word indices (12 or 24 words).
#[allow(dead_code)]
#[inline]
pub fn extract_valid_entropy(indices: &[u16]) -> Option<([u8; 32], usize)> {
    let count = indices.len();
    if count != 12 && count != 24 {
        return None;
    }
    let prefix = pack_prefix(&indices[..count - 1])?;
    check_packed_with_end(&prefix, indices[count - 1])
}

#[inline]
fn check_packed_with_end(prefix: &PackedPrefix, end_idx: u16) -> Option<([u8; 32], usize)> {
    if end_idx >= 2048 {
        return None;
    }
    let mut entropy = prefix.entropy;
    let combined = (prefix.acc << 11) | (end_idx as u32);

    let (cs, expected_shift) = if prefix.is_12_word {
        // 1 leftover bit + 11 bits = 12 bits: top 8 bits -> entropy[15], low 4 bits -> cs
        entropy[15] = (combined >> 4) as u8;
        ((combined & 0x0F) as u8, 4u8)
    } else {
        // 5 leftover bits + 11 bits = 16 bits: top 8 bits -> entropy[31], low 8 bits -> cs
        entropy[31] = (combined >> 8) as u8;
        ((combined & 0xFF) as u8, 0u8)
    };

    let hash = Sha256::digest(&entropy[..prefix.entropy_len]);
    if cs == (hash[0] >> expected_shift) {
        Some((entropy, prefix.entropy_len))
    } else {
        None
    }
}

#[inline]
pub fn indices_to_phrase(indices: &[u16], wordlist: &[&'static str; 2048]) -> String {
    let mut phrase = String::with_capacity(indices.len() * 7);
    for (i, &idx) in indices.iter().enumerate() {
        if i > 0 {
            phrase.push(' ');
        }
        phrase.push_str(wordlist[idx as usize]);
    }
    phrase
}

/// Evaluates a `(k - 1)`-word prefix paired with each candidate end word in `end_indices`.
fn evaluate_prefix_with_ends(
    prefix: &[u16],
    end_indices: &[u16],
    allow_repeats: bool,
    wordlist: &[&'static str; 2048],
    engine: &DerivationEngine,
    index: &DuckDbWalletIndex,
    account_depth: u32,
    norm_target: Option<&str>,
    raw_count_out: &mut u64,
    valid_counter: &AtomicU64,
    sample_slot: Option<(&AtomicBool, &Mutex<Option<WordPoolLiveSample>>)>,
    hits: &mut Vec<WalletHit>,
) {
    let Some(packed) = pack_prefix(prefix) else {
        return;
    };

    let mut full_buf = [0u16; 24];
    let plen = prefix.len();
    full_buf[..plen].copy_from_slice(prefix);
    let total_len = plen + 1;

    for &end_idx in end_indices {
        if !allow_repeats && prefix.contains(&end_idx) {
            continue;
        }
        *raw_count_out += 1;

        let Some((entropy, ent_len)) = check_packed_with_end(&packed, end_idx) else {
            continue;
        };
        valid_counter.fetch_add(1, Ordering::Relaxed);
        full_buf[plen] = end_idx;

        derive_and_match(
            &full_buf[..total_len],
            &entropy[..ent_len],
            wordlist,
            engine,
            index,
            account_depth,
            norm_target,
            sample_slot,
            hits,
        );
    }
}

fn derive_and_match(
    indices: &[u16],
    entropy: &[u8],
    wordlist: &[&'static str; 2048],
    engine: &DerivationEngine,
    index: &DuckDbWalletIndex,
    account_depth: u32,
    norm_target: Option<&str>,
    sample_slot: Option<(&AtomicBool, &Mutex<Option<WordPoolLiveSample>>)>,
    hits: &mut Vec<WalletHit>,
) {
    let target_needs_taproot = norm_target.map(|t| t.starts_with("bc1p")).unwrap_or(false);
    if account_depth <= 1 && !target_needs_taproot {
        if let Ok((eth, btc_sw, btc_leg)) = engine.derive_fast_from_entropy(entropy) {
            if let Some((claimed, slot)) = sample_slot {
                if claimed
                    .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
                    .is_ok()
                {
                    if let Ok(mut guard) = slot.lock() {
                        *guard = Some(WordPoolLiveSample {
                            phrase: indices_to_phrase(indices, wordlist),
                            eth_address: eth.clone(),
                            btc_segwit: btc_sw.clone(),
                            btc_legacy: btc_leg.clone(),
                            btc_legacy_uncompressed: None,
                        });
                    }
                }
            }
            check_fast_triplet(
                indices,
                wordlist,
                &eth,
                &btc_sw,
                &btc_leg,
                index,
                norm_target,
                hits,
            );
        }
    } else {
        let phrase = indices_to_phrase(indices, wordlist);
        if let Ok(derived) = engine.derive_phrase(&phrase, account_depth) {
            for acc in &derived.additional_accounts {
                let checks = [
                    (&acc.eth_address, "ETH"),
                    (&acc.btc_segwit, "BTC_SEGWIT"),
                    (&acc.btc_legacy, "BTC_LEGACY"),
                    (&acc.btc_taproot, "BTC_TAPROOT"),
                ];
                for (addr, chain_type) in checks {
                    if let Some(target) = norm_target {
                        if addr.to_lowercase() == target {
                            hits.push(WalletHit {
                                phrase: phrase.clone(),
                                matched_address: addr.clone(),
                                matched_type: format!("{} (Target Match)", chain_type),
                                derivation_index: acc.index,
                                database_source: "Exact Target Match".to_string(),
                                recorded_balance: None,
                                recorded_tx_count: None,
                                live_balance: None,
                                live_tx_count: None,
                                found_timestamp: crate::config::now_iso(),
                            });
                            continue;
                        }
                    }
                    if let Some((origin, rec)) = index.find_and_fetch(addr) {
                        hits.push(WalletHit {
                            phrase: phrase.clone(),
                            matched_address: addr.clone(),
                            matched_type: chain_type.to_string(),
                            derivation_index: acc.index,
                            database_source: origin
                                .file_name()
                                .unwrap_or_default()
                                .to_string_lossy()
                                .to_string(),
                            recorded_balance: rec.balance,
                            recorded_tx_count: rec.tx_count,
                            live_balance: None,
                            live_tx_count: None,
                            found_timestamp: crate::config::now_iso(),
                        });
                    }
                }
            }
        }
    }
}

fn check_fast_triplet(
    indices: &[u16],
    wordlist: &[&'static str; 2048],
    eth: &str,
    btc_sw: &str,
    btc_leg: &str,
    index: &DuckDbWalletIndex,
    norm_target: Option<&str>,
    hits: &mut Vec<WalletHit>,
) {
    let checks = [
        (eth, "ETH"),
        (btc_sw, "BTC_SEGWIT"),
        (btc_leg, "BTC_LEGACY"),
    ];
    let mut cached_phrase: Option<String> = None;

    for (addr, chain_type) in checks {
        if let Some(target) = norm_target {
            if addr.to_lowercase() == target {
                let phrase = cached_phrase
                    .get_or_insert_with(|| indices_to_phrase(indices, wordlist))
                    .clone();
                hits.push(WalletHit {
                    phrase,
                    matched_address: addr.to_string(),
                    matched_type: format!("{} (Target Match)", chain_type),
                    derivation_index: 0,
                    database_source: "Exact Target Match".to_string(),
                    recorded_balance: None,
                    recorded_tx_count: None,
                    live_balance: None,
                    live_tx_count: None,
                    found_timestamp: crate::config::now_iso(),
                });
                continue;
            }
        }
        if let Some((origin, rec)) = index.find_and_fetch(addr) {
            let phrase = cached_phrase
                .get_or_insert_with(|| indices_to_phrase(indices, wordlist))
                .clone();
            hits.push(WalletHit {
                phrase,
                matched_address: addr.to_string(),
                matched_type: chain_type.to_string(),
                derivation_index: 0,
                database_source: origin
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .to_string(),
                recorded_balance: rec.balance,
                recorded_tx_count: rec.tx_count,
                live_balance: None,
                live_tx_count: None,
                found_timestamp: crate::config::now_iso(),
            });
        }
    }
}

pub struct WordPoolScanner;

impl WordPoolScanner {
    /// Runs a synchronous parallel scan in Grid, Subsequence, Template, or Permutations mode.
    /// When `end_words` is non-empty, Side 1 (`words`) fills positions `1..(k-1)` and Side 2
    /// (`end_words`) fills the final checksum position `#k`.
    pub fn scan(
        words: &[String],
        end_words: &[String],
        mode: WordPoolMode,
        target_word_count: usize,
        allow_repeats: bool,
        template: Option<&str>,
        target_address: Option<&str>,
        engine: &DerivationEngine,
        index: &DuckDbWalletIndex,
        account_depth: u32,
        cancel_flag: Option<&AtomicBool>,
    ) -> Result<WordPoolScanOutput> {
        if target_word_count != 12 && target_word_count != 24 {
            return Err(anyhow!(
                "targetWordCount must be 12 or 24. Got {}.",
                target_word_count
            ));
        }

        let parsed_body = parse_bip39_pool(words);
        let parsed_end = parse_bip39_pool(end_words);
        let has_end_side = !end_words.is_empty()
            && end_words.iter().any(|s| !s.trim().is_empty());

        if has_end_side && parsed_end.unique_indices.is_empty() {
            return Err(anyhow!(
                "Side 2 (End Keywords) has no valid BIP-39 English words. Invalid: {}",
                parsed_end.invalid_words.join(", ")
            ));
        }

        let mut invalid_words = parsed_body.invalid_words.clone();
        for w in &parsed_end.invalid_words {
            invalid_words.push(format!("end:{}", w));
        }

        let wordlist = bip39::Language::English.word_list();
        let norm_target = target_address
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty());

        let valid_counter = AtomicU64::new(0);
        let raw_counter = AtomicU64::new(0);
        let hits: Vec<WalletHit>;

        let use_two_side = !parsed_end.unique_indices.is_empty();
        let body_len = if use_two_side {
            target_word_count - 1
        } else {
            target_word_count
        };

        match mode {
            WordPoolMode::Grid => {
                if parsed_body.ordered_indices.len() < body_len {
                    return Err(anyhow!(
                        "Grid mode requires at least {} valid BIP-39 words in Side 1. Found {}.",
                        body_len,
                        parsed_body.ordered_indices.len()
                    ));
                }
                let body_candidates =
                    build_grid_candidates(&parsed_body.ordered_indices, body_len);

                if use_two_side {
                    let end_pool = &parsed_end.unique_indices;
                    hits = body_candidates
                        .par_iter()
                        .flat_map(|body| {
                            if cancel_flag.map(|f| f.load(Ordering::Relaxed)).unwrap_or(false) {
                                return Vec::new();
                            }
                            let mut local_hits = Vec::new();
                            let mut local_raw: u64 = 0;
                            evaluate_prefix_with_ends(
                                body,
                                end_pool,
                                true,
                                wordlist,
                                engine,
                                index,
                                account_depth,
                                norm_target.as_deref(),
                                &mut local_raw,
                                &valid_counter,
                                None,
                                &mut local_hits,
                            );
                            raw_counter.fetch_add(local_raw, Ordering::Relaxed);
                            local_hits
                        })
                        .collect();
                } else {
                    hits = body_candidates
                        .par_iter()
                        .flat_map(|seq| {
                            if cancel_flag.map(|f| f.load(Ordering::Relaxed)).unwrap_or(false) {
                                return Vec::new();
                            }
                            let mut local_hits = Vec::new();
                            let mut local_raw: u64 = 0;
                            let k = seq.len();
                            evaluate_prefix_with_ends(
                                &seq[..k - 1],
                                &[seq[k - 1]],
                                true, // repeats already filtered inside build_grid_candidates
                                wordlist,
                                engine,
                                index,
                                account_depth,
                                norm_target.as_deref(),
                                &mut local_raw,
                                &valid_counter,
                                None,
                                &mut local_hits,
                            );
                            raw_counter.fetch_add(local_raw, Ordering::Relaxed);
                            local_hits
                        })
                        .collect();
                }
            }
            WordPoolMode::Subsequence => {
                let pool = &parsed_body.ordered_indices;
                let n = pool.len();
                if n < body_len {
                    return Err(anyhow!(
                        "Subsequence mode requires at least {} valid BIP-39 words in Side 1. Found {}.",
                        body_len,
                        n
                    ));
                }
                let body_comb = n_choose_k(n, body_len);
                let end_mult = if use_two_side {
                    parsed_end.unique_indices.len() as u128
                } else {
                    1
                };
                let total = body_comb.saturating_mul(end_mult);
                if total > MAX_SYNC_SUBSEQUENCE_RAW {
                    return Err(anyhow!(
                        "Ordered subsequence space ({}) exceeds the {} synchronous scan limit. Add template locks or use the 24/7 Word-Pool Daemon.",
                        total,
                        MAX_SYNC_SUBSEQUENCE_RAW
                    ));
                }
                let end_slice: Option<&[u16]> = if use_two_side {
                    Some(&parsed_end.unique_indices)
                } else {
                    None
                };
                hits = scan_subsequences_parallel(
                    pool,
                    body_len,
                    end_slice,
                    wordlist,
                    engine,
                    index,
                    account_depth,
                    norm_target.as_deref(),
                    &raw_counter,
                    &valid_counter,
                    cancel_flag,
                );
            }
            WordPoolMode::Template => {
                let tpl_str = template
                    .map(|s| s.trim())
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        anyhow!(
                            "Template mode requires a space-separated template of {} (or {}) slots (use '?' for pool slots, 'a|b|c' for vertical slot choices).",
                            target_word_count,
                            target_word_count - 1
                        )
                    })?;

                let slot_candidates = parse_template_slots(
                    tpl_str,
                    &parsed_body.unique_indices,
                    if use_two_side {
                        Some(&parsed_end.unique_indices)
                    } else {
                        None
                    },
                    target_word_count,
                    wordlist,
                )?;
                let est = estimate_template_space(&slot_candidates);
                if est > MAX_SYNC_TEMPLATE_RAW {
                    return Err(anyhow!(
                        "Template search space (~{}) exceeds the {} synchronous scan limit. Lock another position, narrow vertical slot choices, or use the 24/7 Word-Pool Daemon.",
                        est,
                        MAX_SYNC_TEMPLATE_RAW
                    ));
                }
                let pool_counts = count_pool_occurrences(&parsed_body.ordered_indices);
                hits = scan_template_parallel(
                    &slot_candidates,
                    allow_repeats,
                    Some(&pool_counts),
                    wordlist,
                    engine,
                    index,
                    account_depth,
                    norm_target.as_deref(),
                    &raw_counter,
                    &valid_counter,
                    cancel_flag,
                );
            }
            WordPoolMode::Permutations => {
                let unique_pool = &parsed_body.unique_indices;
                let ordered_pool = &parsed_body.ordered_indices;
                let n_items = ordered_pool.len();
                if !allow_repeats && n_items < body_len {
                    return Err(anyhow!(
                        "Need at least {} valid BIP-39 words in Side 1 when repeats are disabled. Found {}.",
                        body_len,
                        n_items
                    ));
                }
                if unique_pool.is_empty() {
                    return Err(anyhow!("Side 1 word pool has no valid BIP-39 words."));
                }
                let body_space = if allow_repeats {
                    pow_u128(unique_pool.len() as u128, body_len as u32)
                } else {
                    n_perm_k(n_items, body_len)
                };
                let end_mult = if use_two_side {
                    parsed_end.unique_indices.len() as u128
                } else {
                    1
                };
                let total = body_space.saturating_mul(end_mult);
                if total > MAX_SYNC_PERMUTATION_RAW {
                    return Err(anyhow!(
                        "Full permutation space ({}) exceeds the {} synchronous limit. Use Grid/Subsequence/Template mode or start the 24/7 Two-Side Pool Daemon.",
                        total,
                        MAX_SYNC_PERMUTATION_RAW
                    ));
                }

                let mut slot_candidates = vec![unique_pool.clone(); body_len];
                if use_two_side {
                    slot_candidates.push(parsed_end.unique_indices.clone());
                }
                let pool_counts = count_pool_occurrences(ordered_pool);
                hits = scan_template_parallel(
                    &slot_candidates,
                    allow_repeats,
                    Some(&pool_counts),
                    wordlist,
                    engine,
                    index,
                    account_depth,
                    norm_target.as_deref(),
                    &raw_counter,
                    &valid_counter,
                    cancel_flag,
                );
            }
        }

        let raw_tested = raw_counter.load(Ordering::Relaxed);
        let valid_tested = valid_counter.load(Ordering::Relaxed);
        Ok(WordPoolScanOutput {
            mode: format!("{:?}", mode).to_lowercase(),
            pool_size: parsed_body.ordered_indices.len(),
            unique_pool_size: parsed_body.unique_indices.len(),
            end_pool_size: parsed_end.unique_indices.len(),
            target_word_count,
            raw_tested,
            valid_bip39_tested: valid_tested,
            invalid_words,
            hits,
        })
    }

    /// Runs one parallel batch for the 24/7 Two-Side Word-Pool Daemon.
    /// Draws from `body_pool` (which preserves exact Side 1 multiplicities so repeated words
    /// in Side 1 can appear up to that many times), updates counters atomically, and returns
    /// `(hits, latest_valid_sample)`.
    pub fn sample_daemon_batch(
        body_pool: &[u16],
        end_pool: &[u16],
        slot_candidates: Option<&[Vec<u16>]>,
        target_word_count: usize,
        allow_repeats: bool,
        raw_budget: usize,
        target_address: Option<&str>,
        engine: &DerivationEngine,
        index: &DuckDbWalletIndex,
        raw_counter: &AtomicU64,
        valid_counter: &AtomicU64,
        addrs_counter: &AtomicU64,
    ) -> (Vec<WalletHit>, Option<WordPoolLiveSample>) {
        let wordlist = bip39::Language::English.word_list();
        let norm_target = target_address
            .map(|s| s.trim().to_lowercase())
            .filter(|s| !s.is_empty());

        let use_two_side = !end_pool.is_empty() && slot_candidates.is_none();
        let body_len = target_word_count - 1;
        let pool_counts = count_pool_occurrences(body_pool);

        if slot_candidates.is_none() {
            if body_pool.is_empty() {
                return (Vec::new(), None);
            }
            let min_needed = if use_two_side { body_len } else { target_word_count };
            if !allow_repeats && body_pool.len() < min_needed {
                return (Vec::new(), None);
            }
        }

        // Scale body draws so total (body * end) work per tick stays bounded
        let end_fanout = if let Some(slots) = slot_candidates {
            slots[target_word_count - 1].len().max(1)
        } else if use_two_side {
            end_pool.len().max(1)
        } else {
            1
        };
        let body_draws = (raw_budget / end_fanout).max(1);
        let sample_claimed = AtomicBool::new(false);
        let sample_box: Mutex<Option<WordPoolLiveSample>> = Mutex::new(None);
        let sample_slot = Some((&sample_claimed, &sample_box));

        let hits: Vec<WalletHit> = (0..body_draws)
            .into_par_iter()
            .flat_map(|_| {
                let mut rng = rand::thread_rng();
                let mut picked = [0u16; 24];
                let mut ok = true;
                let mut local_hits = Vec::new();
                let mut local_raw: u64 = 0;
                let local_valid = AtomicU64::new(0);

                if let Some(slots) = slot_candidates {
                    for (pos, cands) in slots[..body_len].iter().enumerate() {
                        if cands.is_empty() {
                            ok = false;
                            break;
                        }
                        if allow_repeats || cands.len() == 1 {
                            let choice = cands[rng.gen_range(0..cands.len())];
                            if !allow_repeats
                                && cands.len() > 1
                                && !can_use_word(&picked[..pos], choice, Some(&pool_counts))
                            {
                                ok = false;
                                break;
                            }
                            picked[pos] = choice;
                        } else {
                            let start = rng.gen_range(0..cands.len());
                            let mut found = None;
                            for offset in 0..cands.len() {
                                let cand = cands[(start + offset) % cands.len()];
                                if can_use_word(&picked[..pos], cand, Some(&pool_counts)) {
                                    found = Some(cand);
                                    break;
                                }
                            }
                            if let Some(choice) = found {
                                picked[pos] = choice;
                            } else {
                                ok = false;
                                break;
                            }
                        }
                    }

                    if ok {
                        let last_cands = &slots[body_len];
                        evaluate_prefix_with_ends(
                            &picked[..body_len],
                            last_cands,
                            true,
                            wordlist,
                            engine,
                            index,
                            1,
                            norm_target.as_deref(),
                            &mut local_raw,
                            &local_valid,
                            sample_slot,
                            &mut local_hits,
                        );
                    }
                } else if use_two_side {
                    if allow_repeats {
                        let len = body_pool.len();
                        for item in &mut picked[..body_len] {
                            *item = body_pool[rng.gen_range(0..len)];
                        }
                    } else {
                        let mut scratch: Vec<u16> = body_pool.to_vec();
                        let n = scratch.len();
                        for i in 0..body_len {
                            let j = rng.gen_range(i..n);
                            scratch.swap(i, j);
                            picked[i] = scratch[i];
                        }
                    }
                    evaluate_prefix_with_ends(
                        &picked[..body_len],
                        end_pool,
                        true,
                        wordlist,
                        engine,
                        index,
                        1,
                        norm_target.as_deref(),
                        &mut local_raw,
                        &local_valid,
                        sample_slot,
                        &mut local_hits,
                    );
                } else {
                    if allow_repeats {
                        let len = body_pool.len();
                        for item in &mut picked[..target_word_count] {
                            *item = body_pool[rng.gen_range(0..len)];
                        }
                    } else {
                        let mut scratch: Vec<u16> = body_pool.to_vec();
                        let n = scratch.len();
                        for i in 0..target_word_count {
                            let j = rng.gen_range(i..n);
                            scratch.swap(i, j);
                            picked[i] = scratch[i];
                        }
                    }
                    evaluate_prefix_with_ends(
                        &picked[..body_len],
                        &[picked[body_len]],
                        true,
                        wordlist,
                        engine,
                        index,
                        1,
                        norm_target.as_deref(),
                        &mut local_raw,
                        &local_valid,
                        sample_slot,
                        &mut local_hits,
                    );
                }

                let lv = local_valid.load(Ordering::Relaxed);
                raw_counter.fetch_add(local_raw, Ordering::Relaxed);
                if lv > 0 {
                    valid_counter.fetch_add(lv, Ordering::Relaxed);
                    addrs_counter.fetch_add(lv * 3, Ordering::Relaxed);
                }
                local_hits
            })
            .collect();

        let sample = sample_box.into_inner().unwrap_or(None);
        (hits, sample)
    }
}

/// Parses template tokens (`word`, `?`, `*`, or `a|b|c`) into per-position BIP-39 index lists.
/// Accepts either `target_word_count` tokens, or `target_word_count - 1` body tokens when
/// `end_pool` (Side 2) is supplied.
pub fn parse_template_slots(
    template: &str,
    pool_unique: &[u16],
    end_pool: Option<&[u16]>,
    target_word_count: usize,
    wordlist: &[&'static str; 2048],
) -> Result<Vec<Vec<u16>>> {
    let tokens: Vec<&str> = template.split_whitespace().collect();
    let allow_short = end_pool.map(|e| !e.is_empty()).unwrap_or(false)
        && tokens.len() == target_word_count - 1;

    if tokens.len() != target_word_count && !allow_short {
        return Err(anyhow!(
            "Template must have {} slots (or {} body slots when Side 2 End Keywords are set). Found {}.",
            target_word_count,
            target_word_count - 1,
            tokens.len()
        ));
    }

    let mut slots = Vec::with_capacity(target_word_count);
    for (pos, raw_tok) in tokens.iter().enumerate() {
        let tok = raw_tok.trim();
        let is_last_slot = pos == target_word_count - 1;
        if tok == "?" || tok == "*" {
            if is_last_slot {
                if let Some(ep) = end_pool.filter(|e| !e.is_empty()) {
                    slots.push(ep.to_vec());
                    continue;
                }
            }
            if pool_unique.is_empty() {
                return Err(anyhow!(
                    "Template has '?' at position {}, but Side 1 word pool has no valid BIP-39 words.",
                    pos + 1
                ));
            }
            slots.push(pool_unique.to_vec());
        } else if tok.contains('|') {
            let mut choices = Vec::new();
            let mut seen = HashSet::new();
            for part in tok.split('|') {
                let clean = part.trim().to_lowercase();
                if clean.is_empty() {
                    continue;
                }
                let idx = wordlist.binary_search(&clean.as_str()).map_err(|_| {
                    anyhow!(
                        "Invalid BIP-39 word '{}' in template slot #{}.",
                        clean,
                        pos + 1
                    )
                })? as u16;
                if seen.insert(idx) {
                    choices.push(idx);
                }
            }
            if choices.is_empty() {
                return Err(anyhow!("Empty choice list at template slot #{}.", pos + 1));
            }
            slots.push(choices);
        } else {
            let clean = tok.to_lowercase();
            let idx = wordlist.binary_search(&clean.as_str()).map_err(|_| {
                anyhow!(
                    "Invalid BIP-39 word '{}' at template slot #{}. Use '?' for a pool wildcard.",
                    clean,
                    pos + 1
                )
            })? as u16;
            slots.push(vec![idx]);
        }
    }

    if allow_short {
        slots.push(end_pool.unwrap().to_vec());
    }

    Ok(slots)
}

/// Builds deduplicated k-word candidates from vertical/grid transpositions & sliding windows.
fn build_grid_candidates(ordered: &[u16], k: usize) -> Vec<Vec<u16>> {
    let n = ordered.len();
    let mut sequences: Vec<Vec<u16>> = Vec::new();

    // 1. Direct and reversed linear readings
    sequences.push(ordered.to_vec());
    let mut rev = ordered.to_vec();
    rev.reverse();
    sequences.push(rev);

    // 2. Pairwise swapped & split-half swapped
    let mut pair_swap = ordered.to_vec();
    for chunk in pair_swap.chunks_exact_mut(2) {
        chunk.swap(0, 1);
    }
    sequences.push(pair_swap);

    let mid = n / 2;
    if mid > 0 {
        let mut half_swap = Vec::with_capacity(n);
        half_swap.extend_from_slice(&ordered[mid..]);
        half_swap.extend_from_slice(&ordered[..mid]);
        sequences.push(half_swap);
    }

    // 3. Rectangular grid column-major readings (exact divisors + common column widths 2..=8)
    let mut col_widths: Vec<usize> = (2..=8).collect();
    for c in 2..n {
        if n % c == 0 && !col_widths.contains(&c) {
            col_widths.push(c);
        }
    }

    for cols in col_widths {
        if cols >= n {
            continue;
        }
        let rows = (n + cols - 1) / cols;
        if rows < 2 {
            continue;
        }

        for right_to_left in [false, true] {
            for bottom_to_top in [false, true] {
                let mut seq = Vec::with_capacity(n);
                let col_iter: Vec<usize> = if right_to_left {
                    (0..cols).rev().collect()
                } else {
                    (0..cols).collect()
                };
                for c in col_iter {
                    let row_iter: Vec<usize> = if bottom_to_top {
                        (0..rows).rev().collect()
                    } else {
                        (0..rows).collect()
                    };
                    for r in row_iter {
                        let idx = r * cols + c;
                        if idx < n {
                            seq.push(ordered[idx]);
                        }
                    }
                }
                sequences.push(seq);
            }

            // Snake / zigzag columns
            let mut snake = Vec::with_capacity(n);
            let col_iter: Vec<usize> = if right_to_left {
                (0..cols).rev().collect()
            } else {
                (0..cols).collect()
            };
            for (step, c) in col_iter.into_iter().enumerate() {
                let row_iter: Vec<usize> = if step % 2 == 1 {
                    (0..rows).rev().collect()
                } else {
                    (0..rows).collect()
                };
                for r in row_iter {
                    let idx = r * cols + c;
                    if idx < n {
                        snake.push(ordered[idx]);
                    }
                }
            }
            sequences.push(snake);
        }

        // Also treat input as already written column-major and read row-major
        let mut row_from_col = Vec::with_capacity(n);
        for r in 0..rows {
            for c in 0..cols {
                let idx = c * rows + r;
                if idx < n {
                    row_from_col.push(ordered[idx]);
                }
            }
        }
        sequences.push(row_from_col);
    }

    let mut seen = HashSet::new();
    let mut unique_candidates = Vec::new();
    for seq in sequences {
        if seq.len() < k {
            continue;
        }
        for start in 0..=(seq.len() - k) {
            let slice = &seq[start..start + k];
            if seen.insert(slice.to_vec()) {
                unique_candidates.push(slice.to_vec());
            }
        }
    }

    unique_candidates
}

#[inline]
fn count_pool_occurrences(pool: &[u16]) -> HashMap<u16, usize> {
    let mut counts = HashMap::new();
    for &idx in pool {
        *counts.entry(idx).or_insert(0) += 1;
    }
    counts
}

#[inline]
fn can_use_word(
    used: &[u16],
    cand: u16,
    pool_counts: Option<&HashMap<u16, usize>>,
) -> bool {
    let used_count = used.iter().filter(|&&w| w == cand).count();
    let max_allowed = pool_counts
        .and_then(|m| m.get(&cand).copied())
        .unwrap_or(1)
        .max(1);
    used_count < max_allowed
}

fn scan_subsequences_parallel(
    pool: &[u16],
    body_len: usize,
    end_slice: Option<&[u16]>,
    wordlist: &[&'static str; 2048],
    engine: &DerivationEngine,
    index: &DuckDbWalletIndex,
    account_depth: u32,
    norm_target: Option<&str>,
    raw_counter: &AtomicU64,
    valid_counter: &AtomicU64,
    cancel_flag: Option<&AtomicBool>,
) -> Vec<WalletHit> {
    let n = pool.len();
    let mut pairs = Vec::new();
    for i0 in 0..=(n - body_len) {
        for i1 in (i0 + 1)..=(n - body_len + 1) {
            pairs.push((i0, i1));
        }
    }

    pairs
        .into_par_iter()
        .flat_map(|(i0, i1)| {
            if cancel_flag.map(|f| f.load(Ordering::Relaxed)).unwrap_or(false) {
                return Vec::new();
            }
            let mut local_hits = Vec::new();
            let mut local_raw: u64 = 0;
            let mut buf = [0u16; 24];
            buf[0] = pool[i0];
            buf[1] = pool[i1];

            fn recurse(
                pool: &[u16],
                body_len: usize,
                end_slice: Option<&[u16]>,
                pos: usize,
                start_idx: usize,
                buf: &mut [u16; 24],
                wordlist: &[&'static str; 2048],
                engine: &DerivationEngine,
                index: &DuckDbWalletIndex,
                account_depth: u32,
                norm_target: Option<&str>,
                local_raw: &mut u64,
                valid_counter: &AtomicU64,
                cancel_flag: Option<&AtomicBool>,
                local_hits: &mut Vec<WalletHit>,
            ) {
                if cancel_flag.map(|f| f.load(Ordering::Relaxed)).unwrap_or(false) {
                    return;
                }
                if pos == body_len {
                    if let Some(ends) = end_slice {
                        evaluate_prefix_with_ends(
                            &buf[..body_len],
                            ends,
                            true,
                            wordlist,
                            engine,
                            index,
                            account_depth,
                            norm_target,
                            local_raw,
                            valid_counter,
                            None,
                            local_hits,
                        );
                    } else {
                        evaluate_prefix_with_ends(
                            &buf[..body_len - 1],
                            &[buf[body_len - 1]],
                            true,
                            wordlist,
                            engine,
                            index,
                            account_depth,
                            norm_target,
                            local_raw,
                            valid_counter,
                            None,
                            local_hits,
                        );
                    }
                    return;
                }
                let remaining = body_len - pos;
                let max_idx = pool.len() - remaining;
                for i in start_idx..=max_idx {
                    if cancel_flag.map(|f| f.load(Ordering::Relaxed)).unwrap_or(false) {
                        return;
                    }
                    buf[pos] = pool[i];
                    recurse(
                        pool,
                        body_len,
                        end_slice,
                        pos + 1,
                        i + 1,
                        buf,
                        wordlist,
                        engine,
                        index,
                        account_depth,
                        norm_target,
                        local_raw,
                        valid_counter,
                        cancel_flag,
                        local_hits,
                    );
                }
            }

            recurse(
                pool,
                body_len,
                end_slice,
                2,
                i1 + 1,
                &mut buf,
                wordlist,
                engine,
                index,
                account_depth,
                norm_target,
                &mut local_raw,
                valid_counter,
                cancel_flag,
                &mut local_hits,
            );
            raw_counter.fetch_add(local_raw, Ordering::Relaxed);
            local_hits
        })
        .collect()
}

fn scan_template_parallel(
    slots: &[Vec<u16>],
    allow_repeats: bool,
    pool_counts: Option<&HashMap<u16, usize>>,
    wordlist: &[&'static str; 2048],
    engine: &DerivationEngine,
    index: &DuckDbWalletIndex,
    account_depth: u32,
    norm_target: Option<&str>,
    raw_counter: &AtomicU64,
    valid_counter: &AtomicU64,
    cancel_flag: Option<&AtomicBool>,
) -> Vec<WalletHit> {
    let k = slots.len();
    let body_len = k - 1;
    let last_cands = &slots[body_len];

    // Branch across up to the first 2 branching slots inside the prefix (0..body_len)
    let branch_positions: Vec<usize> = slots[..body_len]
        .iter()
        .enumerate()
        .filter(|(_, c)| c.len() > 1)
        .map(|(i, _)| i)
        .take(2)
        .collect();

    if branch_positions.is_empty() {
        let mut buf = [0u16; 24];
        for (i, c) in slots[..body_len].iter().enumerate() {
            buf[i] = c[0];
        }
        let mut hits = Vec::new();
        let mut local_raw: u64 = 0;
        evaluate_prefix_with_ends(
            &buf[..body_len],
            last_cands,
            true,
            wordlist,
            engine,
            index,
            account_depth,
            norm_target,
            &mut local_raw,
            valid_counter,
            None,
            &mut hits,
        );
        raw_counter.fetch_add(local_raw, Ordering::Relaxed);
        return hits;
    }

    let split_depth = *branch_positions.last().unwrap() + 1;
    let mut prefixes: Vec<Vec<u16>> = vec![Vec::new()];
    for slot in &slots[..split_depth] {
        let mut next_prefixes = Vec::new();
        for p in &prefixes {
            for &cand in slot {
                if !allow_repeats && slot.len() > 1 && !can_use_word(p, cand, pool_counts) {
                    continue;
                }
                let mut np = p.clone();
                np.push(cand);
                next_prefixes.push(np);
            }
        }
        prefixes = next_prefixes;
    }

    prefixes
        .into_par_iter()
        .flat_map(|prefix| {
            if cancel_flag.map(|f| f.load(Ordering::Relaxed)).unwrap_or(false) {
                return Vec::new();
            }
            let mut local_hits = Vec::new();
            let mut local_raw: u64 = 0;
            let mut buf = [0u16; 24];
            for (i, &w) in prefix.iter().enumerate() {
                buf[i] = w;
            }

            fn recurse(
                slots: &[Vec<u16>],
                body_len: usize,
                last_cands: &[u16],
                pos: usize,
                allow_repeats: bool,
                pool_counts: Option<&HashMap<u16, usize>>,
                buf: &mut [u16; 24],
                wordlist: &[&'static str; 2048],
                engine: &DerivationEngine,
                index: &DuckDbWalletIndex,
                account_depth: u32,
                norm_target: Option<&str>,
                local_raw: &mut u64,
                valid_counter: &AtomicU64,
                cancel_flag: Option<&AtomicBool>,
                local_hits: &mut Vec<WalletHit>,
            ) {
                if cancel_flag.map(|f| f.load(Ordering::Relaxed)).unwrap_or(false) {
                    return;
                }
                if pos == body_len {
                    evaluate_prefix_with_ends(
                        &buf[..body_len],
                        last_cands,
                        true,
                        wordlist,
                        engine,
                        index,
                        account_depth,
                        norm_target,
                        local_raw,
                        valid_counter,
                        None,
                        local_hits,
                    );
                    return;
                }
                for &cand in &slots[pos] {
                    if !allow_repeats
                        && slots[pos].len() > 1
                        && !can_use_word(&buf[..pos], cand, pool_counts)
                    {
                        continue;
                    }
                    buf[pos] = cand;
                    recurse(
                        slots,
                        body_len,
                        last_cands,
                        pos + 1,
                        allow_repeats,
                        pool_counts,
                        buf,
                        wordlist,
                        engine,
                        index,
                        account_depth,
                        norm_target,
                        local_raw,
                        valid_counter,
                        cancel_flag,
                        local_hits,
                    );
                }
            }

            recurse(
                slots,
                body_len,
                last_cands,
                split_depth,
                allow_repeats,
                pool_counts,
                &mut buf,
                wordlist,
                engine,
                index,
                account_depth,
                norm_target,
                &mut local_raw,
                valid_counter,
                cancel_flag,
                &mut local_hits,
            );
            raw_counter.fetch_add(local_raw, Ordering::Relaxed);
            local_hits
        })
        .collect()
}

fn estimate_template_space(slots: &[Vec<u16>]) -> u128 {
    let mut prod: u128 = 1;
    for s in slots {
        prod = prod.saturating_mul(s.len().max(1) as u128);
    }
    prod
}

fn n_choose_k(n: usize, k: usize) -> u128 {
    if k > n {
        return 0;
    }
    let k = k.min(n - k);
    let mut res: u128 = 1;
    for i in 0..k {
        res = res.saturating_mul((n - i) as u128) / ((i + 1) as u128);
    }
    res
}

fn n_perm_k(n: usize, k: usize) -> u128 {
    if k > n {
        return 0;
    }
    let mut res: u128 = 1;
    for i in 0..k {
        res = res.saturating_mul((n - i) as u128);
    }
    res
}

fn pow_u128(base: u128, exp: u32) -> u128 {
    let mut res: u128 = 1;
    for _ in 0..exp {
        res = res.saturating_mul(base);
    }
    res
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checksum_matches_bip39_12_and_24() {
        let wordlist = bip39::Language::English.word_list();

        let p12 = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon about";
        let idx12: Vec<u16> = p12
            .split_whitespace()
            .map(|w| wordlist.binary_search(&w).unwrap() as u16)
            .collect();
        assert!(extract_valid_entropy(&idx12).is_some());

        let mut bad12 = idx12.clone();
        bad12[11] = 0;
        assert!(extract_valid_entropy(&bad12).is_none());

        let p24 = "abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon abandon art";
        let idx24: Vec<u16> = p24
            .split_whitespace()
            .map(|w| wordlist.binary_search(&w).unwrap() as u16)
            .collect();
        assert!(extract_valid_entropy(&idx24).is_some());

        let mut bad24 = idx24.clone();
        bad24[23] = 0;
        assert!(extract_valid_entropy(&bad24).is_none());
    }

    #[test]
    fn grid_mode_finds_vertical_column_order() {
        let target = [
            "abandon", "abandon", "abandon", "abandon",
            "abandon", "abandon", "abandon", "abandon",
            "abandon", "abandon", "abandon", "about",
        ];
        let mut row_major = Vec::new();
        for r in 0..4 {
            for c in 0..3 {
                row_major.push(target[c * 4 + r].to_string());
            }
        }
        let parsed = parse_bip39_pool(&row_major);
        let cands = build_grid_candidates(&parsed.ordered_indices, 12);
        let wordlist = bip39::Language::English.word_list();
        let target_idx: Vec<u16> = target
            .iter()
            .map(|w| wordlist.binary_search(w).unwrap() as u16)
            .collect();
        assert!(cands.contains(&target_idx));
    }

    #[test]
    fn multiset_bag_allows_exact_side1_duplicates() {
        let input = vec![
            "gym, language, sugar, three, sail, attend, address, thought, trophy, gym, language, sugar, three, sail, attend".to_string()
        ];
        let parsed = parse_bip39_pool(&input);
        assert_eq!(parsed.ordered_indices.len(), 15);
        assert_eq!(parsed.unique_indices.len(), 9);
        let counts = count_pool_occurrences(&parsed.ordered_indices);
        let wordlist = bip39::Language::English.word_list();
        let gym_idx = wordlist.binary_search(&"gym").unwrap() as u16;
        let addr_idx = wordlist.binary_search(&"address").unwrap() as u16;
        assert_eq!(counts.get(&gym_idx), Some(&2));
        assert_eq!(counts.get(&addr_idx), Some(&1));
        assert!(can_use_word(&[gym_idx], gym_idx, Some(&counts)));
        assert!(!can_use_word(&[gym_idx, gym_idx], gym_idx, Some(&counts)));
        assert!(!can_use_word(&[addr_idx], addr_idx, Some(&counts)));
    }

    #[test]
    fn two_side_prefix_and_end_words_validate_correctly() {
        let wordlist = bip39::Language::English.word_list();
        let body_words = vec!["abandon".to_string(); 11];
        let end_words = vec!["about, abandon, zoo".to_string()];

        let parsed_body = parse_bip39_pool(&body_words);
        let parsed_end = parse_bip39_pool(&end_words);
        assert_eq!(parsed_body.ordered_indices.len(), 11);
        assert_eq!(parsed_end.unique_indices.len(), 3);

        let packed = pack_prefix(&parsed_body.ordered_indices).unwrap();
        let about_idx = wordlist.binary_search(&"about").unwrap() as u16;
        let abandon_idx = wordlist.binary_search(&"abandon").unwrap() as u16;
        assert!(check_packed_with_end(&packed, about_idx).is_some());
        assert!(check_packed_with_end(&packed, abandon_idx).is_none());
    }

    #[test]
    fn template_accepts_short_body_slots_when_end_pool_present() {
        let wordlist = bip39::Language::English.word_list();
        let pool = parse_bip39_pool(&["abandon, ability, able".to_string()]);
        let ends = parse_bip39_pool(&["about, zoo".to_string()]);

        let slots = parse_template_slots(
            "abandon ? ? abandon abandon abandon abandon abandon abandon abandon abandon",
            &pool.unique_indices,
            Some(&ends.unique_indices),
            12,
            wordlist,
        )
        .unwrap();
        assert_eq!(slots.len(), 12);
        assert_eq!(slots[11], ends.unique_indices);
    }
}
