// =============================================================================
// Vertical Combination Matrix Scanner (Namedox Matrix Replica)
// =============================================================================
use anyhow::{anyhow, Result};
use colored::*;
use rayon::prelude::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use crate::crypto::DerivationEngine;
use crate::database::{DuckDbWalletIndex, WalletHit};

pub struct VerticalMatrixScanner;

impl VerticalMatrixScanner {
    /// Test vertical substitutions across a phrase position, repairing the BIP-39
    /// checksum word (word #12) when substituting positions 1..11.
    /// Returns `(hits, valid_phrases_tested)`.
    pub fn scan_position(
        phrase: &str,
        target_position: usize, // 1 to 12
        engine: &DerivationEngine,
        index: &DuckDbWalletIndex,
        account_depth: u32,
    ) -> Result<(Vec<WalletHit>, usize)> {
        let words: Vec<&str> = phrase.split_whitespace().collect();
        if words.len() != 12 {
            return Err(anyhow!(
                "Vertical matrix requires a 12-word phrase. Got {} words.",
                words.len()
            ));
        }

        if !(1..=12).contains(&target_position) {
            return Err(anyhow!(
                "target_position must be between 1 and 12. Got {}.",
                target_position
            ));
        }

        let pos_idx = target_position - 1;
        println!(
            "{}",
            format!(
                "🧬 Running Vertical Matrix on Position #{} (original word: \"{}\")",
                target_position, words[pos_idx]
            )
            .cyan()
        );

        let wordlist = bip39::Language::English.word_list();
        let t0 = Instant::now();
        let tested_counter = AtomicUsize::new(0);

        let hits: Vec<WalletHit> = wordlist
            .par_iter()
            .flat_map(|&substitute_word| {
                let mut candidate_words = words.clone();
                candidate_words[pos_idx] = substitute_word;

                let mut local_hits = Vec::new();

                if target_position < 12 {
                    // Substituting positions 1..11 invalidates most checksums; keep original word 12
                    // if valid, and also scan valid checksum completions at word 12.
                    let direct_phrase = candidate_words.join(" ");
                    if bip39::Mnemonic::parse_normalized(&direct_phrase).is_ok() {
                        tested_counter.fetch_add(1, Ordering::Relaxed);
                        if let Ok(derived) = engine.derive_phrase(&direct_phrase, account_depth) {
                            Self::check_derived(&direct_phrase, &derived, index, &mut local_hits);
                        }
                    } else {
                        for &w12 in wordlist {
                            candidate_words[11] = w12;
                            let candidate_phrase = candidate_words.join(" ");
                            if bip39::Mnemonic::parse_normalized(&candidate_phrase).is_err() {
                                continue;
                            }
                            tested_counter.fetch_add(1, Ordering::Relaxed);
                            if let Ok(derived) = engine.derive_phrase(&candidate_phrase, account_depth) {
                                Self::check_derived(&candidate_phrase, &derived, index, &mut local_hits);
                            }
                            // Only the first valid checksum match or all 128? Keep first valid completion
                            // to stay interactive (~2,048 derivations instead of 262,144).
                            break;
                        }
                    }
                } else {
                    // Position 12: direct checksum validation (~128 valid words)
                    let candidate_phrase = candidate_words.join(" ");
                    if bip39::Mnemonic::parse_normalized(&candidate_phrase).is_ok() {
                        tested_counter.fetch_add(1, Ordering::Relaxed);
                        if let Ok(derived) = engine.derive_phrase(&candidate_phrase, account_depth) {
                            Self::check_derived(&candidate_phrase, &derived, index, &mut local_hits);
                        }
                    }
                }

                local_hits
            })
            .collect();

        let tested = tested_counter.load(Ordering::Relaxed);
        println!(
            "{}",
            format!(
                "⚡ Vertical Matrix scan completed in {:.2?} ({} valid checksum phrases tested). Total matches: {}",
                t0.elapsed(),
                tested,
                hits.len()
            )
            .yellow()
        );

        Ok((hits, tested))
    }

    fn check_derived(
        phrase: &str,
        derived: &crate::crypto::DerivedWallets,
        index: &DuckDbWalletIndex,
        hits: &mut Vec<WalletHit>,
    ) {
        for acc in &derived.additional_accounts {
            let checks = [
                (&acc.eth_address, "ETH"),
                (&acc.btc_segwit, "BTC_SEGWIT"),
                (&acc.btc_legacy, "BTC_LEGACY"),
            ];
            for (addr, chain_type) in checks {
                if let Some((origin, rec)) = index.find_and_fetch(addr) {
                    hits.push(WalletHit {
                        phrase: phrase.to_string(),
                        matched_address: addr.clone(),
                        matched_type: chain_type.to_string(),
                        derivation_index: acc.index,
                        database_source: origin.file_name().unwrap_or_default().to_string_lossy().to_string(),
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
