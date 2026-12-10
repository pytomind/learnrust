// =============================================================================
// Satoshi-Era Brainwallet Derivation & Parallel Generator (No BIP-39)
// Derives private key via SHA-256(passphrase) -> Uncompressed & Compressed P2PKH,
// P2SH, Native SegWit, and Ethereum addresses.
// =============================================================================
use anyhow::{anyhow, Result};
use rand::Rng;
use rayon::prelude::*;
use secp256k1::{PublicKey, Secp256k1, SecretKey};
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Mutex;

use super::bitcoin::{
    pubkey_to_legacy_p2pkh, pubkey_to_legacy_p2pkh_uncompressed, pubkey_to_p2sh_p2pk,
    pubkey_to_segwit_p2wpkh,
};
use super::ethereum::pubkey_to_eth_address;
use crate::database::{DuckDbWalletIndex, WalletHit};

const CONSONANTS: &[u8] = b"bcdfghjklmnprstvwxyz";
const VOWELS: &[u8] = b"aeiou";

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrainwalletDerived {
    pub passphrase: String,
    pub btc_legacy_uncompressed: String,
    pub btc_legacy: String,
    pub btc_p2sh: String,
    pub btc_segwit: String,
    pub eth_address: String,
}

pub struct BrainwalletEngine {
    secp: Secp256k1<secp256k1::All>,
}

impl BrainwalletEngine {
    pub fn new() -> Self {
        Self {
            secp: Secp256k1::new(),
        }
    }

    /// Derive Satoshi-era and modern addresses from SHA-256(passphrase)
    pub fn derive(&self, passphrase: &str) -> Result<BrainwalletDerived> {
        let clean = passphrase.trim();
        if clean.is_empty() {
            return Err(anyhow!("Passphrase cannot be empty"));
        }

        let priv_bytes = Sha256::digest(clean.as_bytes());
        let sk = SecretKey::from_slice(&priv_bytes)
            .map_err(|e| anyhow!("Invalid private key from SHA-256: {}", e))?;
        let pk = PublicKey::from_secret_key(&self.secp, &sk);

        Ok(BrainwalletDerived {
            passphrase: clean.to_string(),
            btc_legacy_uncompressed: pubkey_to_legacy_p2pkh_uncompressed(&pk),
            btc_legacy: pubkey_to_legacy_p2pkh(&pk),
            btc_p2sh: pubkey_to_p2sh_p2pk(&pk),
            btc_segwit: pubkey_to_segwit_p2wpkh(&pk)?,
            eth_address: pubkey_to_eth_address(&pk),
        })
    }

    /// Check a single derived brainwallet against the full-DB compact index + DuckDB partitions
    pub fn check_against_index(
        &self,
        passphrase: &str,
        index: &DuckDbWalletIndex,
        hits: &mut Vec<WalletHit>,
    ) -> Option<BrainwalletDerived> {
        let derived = self.derive(passphrase).ok()?;

        let checks = [
            (&derived.btc_legacy_uncompressed, "BRAIN_BTC_UNCOMP"),
            (&derived.btc_legacy, "BRAIN_BTC_LEGACY"),
            (&derived.btc_p2sh, "BRAIN_BTC_P2SH"),
            (&derived.btc_segwit, "BRAIN_BTC_SEGWIT"),
            (&derived.eth_address, "BRAIN_ETH"),
        ];

        for (addr, chain_type) in checks {
            if let Some((origin, rec)) = index.find_and_fetch(addr) {
                hits.push(WalletHit {
                    phrase: derived.passphrase.clone(),
                    matched_address: addr.clone(),
                    matched_type: chain_type.to_string(),
                    derivation_index: 0,
                    database_source: origin.file_name().unwrap_or_default().to_string_lossy().to_string(),
                    recorded_balance: rec.balance,
                    recorded_tx_count: rec.tx_count,
                    live_balance: None,
                    live_tx_count: None,
                    found_timestamp: crate::config::now_iso(),
                });
            }
        }

        Some(derived)
    }

    /// Parallel check of a supplied list of passphrases / pronounceable names / word combinations
    pub fn check_batch(
        &self,
        phrases: &[String],
        index: &DuckDbWalletIndex,
    ) -> (Vec<WalletHit>, Vec<BrainwalletDerived>, usize) {
        let results: Vec<(Option<BrainwalletDerived>, Vec<WalletHit>)> = phrases
            .par_iter()
            .map(|p| {
                let mut local_hits = Vec::new();
                let d = self.check_against_index(p, index, &mut local_hits);
                (d, local_hits)
            })
            .collect();

        let mut all_hits = Vec::new();
        let mut samples = Vec::new();
        let mut checked = 0usize;

        for (d_opt, h) in results {
            if let Some(d) = d_opt {
                checked += 1;
                if samples.len() < 15 {
                    samples.push(d);
                }
            }
            all_hits.extend(h);
        }

        (all_hits, samples, checked)
    }

    /// Generate a random pronounceable word of exact character length (CV/CVC alternation)
    pub fn random_pronounceable_word<R: Rng>(rng: &mut R, len: usize) -> String {
        let len = len.clamp(2, 24);
        let mut out = Vec::with_capacity(len);
        let mut use_consonant = rng.gen_bool(0.75);

        for _ in 0..len {
            if use_consonant {
                let idx = rng.gen_range(0..CONSONANTS.len());
                out.push(CONSONANTS[idx]);
            } else {
                let idx = rng.gen_range(0..VOWELS.len());
                out.push(VOWELS[idx]);
            }
            use_consonant = !use_consonant;
        }

        String::from_utf8(out).unwrap_or_default()
    }

    /// Generate & scan pronounceable words or word-combinations directly in Rust (Rayon parallel)
    pub fn generate_and_scan(
        &self,
        count: usize,
        word_lengths: &[usize],
        separator: &str,
        seed_words: &[String],
        index: &DuckDbWalletIndex,
    ) -> (Vec<WalletHit>, Vec<BrainwalletDerived>, usize) {
        let safe_count = count.clamp(1, 500_000);
        let lengths: Vec<usize> = if word_lengths.is_empty() {
            vec![5]
        } else {
            word_lengths.iter().map(|&l| l.clamp(2, 24)).collect()
        };

        let results: Vec<(Option<BrainwalletDerived>, Vec<WalletHit>)> = (0..safe_count)
            .into_par_iter()
            .map(|_| {
                let mut rng = rand::thread_rng();
                let passphrase = if seed_words.len() >= 2 && lengths.len() > 1 {
                    // Combine random words from the supplied list (e.g., from /pronounceable-names or custom words)
                    let mut parts = Vec::with_capacity(lengths.len());
                    for _ in 0..lengths.len() {
                        let pick = rng.gen_range(0..seed_words.len());
                        parts.push(seed_words[pick].as_str());
                    }
                    parts.join(separator)
                } else {
                    let mut parts = Vec::with_capacity(lengths.len());
                    for &l in &lengths {
                        parts.push(Self::random_pronounceable_word(&mut rng, l));
                    }
                    parts.join(separator)
                };

                let mut local_hits = Vec::new();
                let d = self.check_against_index(&passphrase, index, &mut local_hits);
                (d, local_hits)
            })
            .collect();

        let mut all_hits = Vec::new();
        let mut samples = Vec::new();
        let mut checked = 0usize;

        for (d_opt, h) in results {
            if let Some(d) = d_opt {
                checked += 1;
                if samples.len() < 12 {
                    samples.push(d);
                }
            }
            all_hits.extend(h);
        }

        (all_hits, samples, checked)
    }

    /// Generate & scan pronounceable words or word-combinations with randomized
    /// word count (`min_words..=max_words`) and char lengths (`min_len..=max_len`).
    /// Used by the 24/7 autonomous Satoshi brainwallet daemon.
    pub fn generate_and_scan_range(
        &self,
        count: usize,
        min_words: usize,
        max_words: usize,
        min_len: usize,
        max_len: usize,
        separator: &str,
        seed_words: &[String],
        index: &DuckDbWalletIndex,
    ) -> (Vec<WalletHit>, usize, Option<BrainwalletDerived>) {
        let safe_count = count.clamp(1, 500_000);
        let w_min = min_words.clamp(1, 12);
        let w_max = max_words.clamp(w_min, 12);
        let l_min = min_len.clamp(2, 24);
        let l_max = max_len.clamp(l_min, 24);
        let sample_claimed = AtomicBool::new(false);
        let sample_box: Mutex<Option<BrainwalletDerived>> = Mutex::new(None);

        let hits: Vec<WalletHit> = (0..safe_count)
            .into_par_iter()
            .flat_map(|_| {
                let mut rng = rand::thread_rng();
                let num_words = if w_min == w_max {
                    w_min
                } else {
                    rng.gen_range(w_min..=w_max)
                };

                let passphrase = if seed_words.len() >= 2 {
                    let mut parts = Vec::with_capacity(num_words);
                    for _ in 0..num_words {
                        let pick = rng.gen_range(0..seed_words.len());
                        parts.push(seed_words[pick].as_str());
                    }
                    parts.join(separator)
                } else {
                    let mut parts = Vec::with_capacity(num_words);
                    for _ in 0..num_words {
                        let len = if l_min == l_max {
                            l_min
                        } else {
                            rng.gen_range(l_min..=l_max)
                        };
                        parts.push(Self::random_pronounceable_word(&mut rng, len));
                    }
                    parts.join(separator)
                };

                let mut local_hits = Vec::new();
                if let Some(derived) = self.check_against_index(&passphrase, index, &mut local_hits) {
                    if sample_claimed
                        .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
                        .is_ok()
                    {
                        if let Ok(mut guard) = sample_box.lock() {
                            *guard = Some(derived);
                        }
                    }
                }
                local_hits
            })
            .collect();

        let sample = sample_box.into_inner().unwrap_or(None);
        (hits, safe_count, sample)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_brainwallet_satoshi_correct_horse() {
        let engine = BrainwalletEngine::new();
        // Known brainwallet vector: SHA256("correct horse battery staple")
        let d = engine.derive("correct horse battery staple").unwrap();
        assert_eq!(d.btc_legacy_uncompressed, "1JwSSubhmg6iPtRjtyqhUYYH7bZg3Lfy1T");
        assert_eq!(d.btc_legacy, "1C7zdTfnkzmr13HfA2vNm5SJYRK6nEKyq8");
        assert!(d.btc_segwit.starts_with("bc1q"));
        assert!(d.eth_address.starts_with("0x"));
    }

    #[test]
    fn test_pronounceable_word_length() {
        let mut rng = rand::thread_rng();
        let w = BrainwalletEngine::random_pronounceable_word(&mut rng, 6);
        assert_eq!(w.len(), 6);
        assert!(w.chars().all(|c| c.is_ascii_lowercase()));
    }
}
