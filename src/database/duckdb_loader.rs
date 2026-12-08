// =============================================================================
// DuckDB Database Loader & Full-Dataset Compact In-Memory Indexer
// =============================================================================
use anyhow::{anyhow, Result};
use colored::*;
use duckdb::Connection;
use rayon::prelude::*;
use std::fs::{self, File};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use walkdir::WalkDir;

use super::models::{ActiveWalletRecord, WalletHit};

const INDEX_FILE_NAME: &str = "address_index.bin";
const INDEX_MAGIC: &[u8; 8] = b"LRIDX001";
const BUCKET_COUNT: usize = 65_536;

/// Deterministic 64-bit hash over trimmed, ASCII-lowercased address bytes.
/// Uses two independent 64-bit mixing accumulators (128-bit state) before
/// SplitMix64 finalization for minimal collision rate across 200M+ addresses.
#[inline]
pub fn hash_address_64(address: &str) -> u64 {
    let trimmed = address.trim();
    let mut h1: u64 = 0xcbf29ce484222325;
    let mut h2: u64 = 0x9e3779b97f4a7c15;

    for &b in trimmed.as_bytes() {
        let lb = b.to_ascii_lowercase() as u64;
        h1 ^= lb;
        h1 = h1.wrapping_mul(0x100000001b3);
        h2 = h2.wrapping_add(lb.wrapping_mul(0x9e3779b185ebca87));
        h2 = h2.rotate_left(27).wrapping_mul(0xc2b2ae3d27d4eb4f);
    }

    let mut z = h1 ^ h2.rotate_left(31) ^ (trimmed.len() as u64).wrapping_mul(0x517cc1b727220a95);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}

fn build_bucket_offsets(hashes: &[u64]) -> Vec<u64> {
    let mut offsets = vec![0u64; BUCKET_COUNT + 1];
    let mut cursor = 0usize;
    for bucket in 0..BUCKET_COUNT {
        offsets[bucket] = cursor as u64;
        while cursor < hashes.len() && ((hashes[cursor] >> 48) as usize) == bucket {
            cursor += 1;
        }
    }
    offsets[BUCKET_COUNT] = hashes.len() as u64;
    offsets
}

pub struct DuckDbWalletIndex {
    /// Sorted unique 64-bit hashes of all normalized addresses across all partitions
    hashes: Vec<u64>,
    /// Prefix bucket offsets (top 16 bits) for O(1) range narrowing before binary search
    bucket_offsets: Vec<u64>,
    pub master_db_path: Option<PathBuf>,
    pub db_files_indexed: usize,
    pub partition_files: Vec<PathBuf>,
    #[allow(dead_code)]
    pub data_dir: PathBuf,
}

impl DuckDbWalletIndex {
    /// Discovers and indexes all DuckDB databases in the target directory.
    /// Uses a persistent binary index cache (`address_index.bin`) so subsequent startups take ~1s.
    pub fn load_from_dir<P: AsRef<Path>>(target_dir: P) -> Result<Self> {
        let resolved_dir = target_dir.as_ref().to_path_buf();

        if !resolved_dir.exists() {
            fs::create_dir_all(&resolved_dir)?;
        }

        println!(
            "{}",
            format!("📂 Reading DuckDB databases from: {}", resolved_dir.display()).cyan()
        );

        let mut db_files: Vec<PathBuf> = Vec::new();
        let mut partition_only_files: Vec<PathBuf> = Vec::new();

        // 1. Master active_wallets.duckdb (auto-created on demand for found_duckdb_wallets)
        let master_db = resolved_dir.join("active_wallets.duckdb");
        if master_db.exists() {
            db_files.push(master_db.clone());
        }

        // 2. Partition folder (active-wallets/*.duckdb)
        let partitions_dir = resolved_dir.join("active-wallets");
        if partitions_dir.exists() {
            for entry in WalkDir::new(&partitions_dir).into_iter().filter_map(|e| e.ok()) {
                let path = entry.path();
                if path.is_file() && path.extension().map_or(false, |ext| ext == "duckdb") {
                    partition_only_files.push(path.to_path_buf());
                }
            }
        }

        partition_only_files.sort();
        db_files.extend(partition_only_files.iter().cloned());

        if db_files.is_empty() {
            return Err(anyhow!(
                "No .duckdb files found in {}",
                resolved_dir.display()
            ));
        }

        let total_files = db_files.len();
        let fingerprint = Self::compute_partitions_fingerprint(&partition_only_files);
        let index_cache_path = resolved_dir.join(INDEX_FILE_NAME);

        // Try fast load from persistent binary index cache
        let hashes = if let Some(cached) = Self::try_load_cached_index(&index_cache_path, fingerprint, partition_only_files.len()) {
            println!(
                "{}",
                format!(
                    "⚡ Loaded full-DB compact index from {} ({} unique addresses across {} partitions).",
                    INDEX_FILE_NAME,
                    cached.len(),
                    total_files
                )
                .green()
                .bold()
            );
            cached
        } else {
            println!(
                "{}",
                format!(
                    "⚡ Building full-DB compact index across {} DuckDB file(s) (one-time scan, cached to {})...",
                    total_files, INDEX_FILE_NAME
                )
                .yellow()
            );

            let built = Self::build_full_index(&db_files)?;
            if let Err(e) = Self::save_cached_index(&index_cache_path, fingerprint, partition_only_files.len(), &built) {
                eprintln!("⚠️ Failed to write {}: {}", INDEX_FILE_NAME, e);
            } else {
                println!(
                    "{}",
                    format!("💾 Saved compact index cache to {}", index_cache_path.display()).cyan()
                );
            }
            built
        };

        let bucket_offsets = build_bucket_offsets(&hashes);

        println!(
            "{}",
            format!(
                "✅ Index ready: {} unique addresses indexed in RAM (~{:.1} MB); {} DuckDB file(s) ready.",
                hashes.len(),
                (hashes.len() * std::mem::size_of::<u64>()) as f64 / (1024.0 * 1024.0),
                total_files
            )
            .green()
            .bold()
        );

        Ok(Self {
            hashes,
            bucket_offsets,
            master_db_path: Some(master_db),
            db_files_indexed: total_files,
            partition_files: db_files,
            data_dir: resolved_dir,
        })
    }

    fn compute_partitions_fingerprint(partition_files: &[PathBuf]) -> u64 {
        let mut h: u64 = 0xcbf29ce484222325;
        for p in partition_files {
            let name = p.file_name().unwrap_or_default().to_string_lossy();
            let len = fs::metadata(p).map(|m| m.len()).unwrap_or(0);
            for b in name.as_bytes() {
                h ^= *b as u64;
                h = h.wrapping_mul(0x100000001b3);
            }
            for b in len.to_le_bytes() {
                h ^= b as u64;
                h = h.wrapping_mul(0x100000001b3);
            }
        }
        h
    }

    fn try_load_cached_index(path: &Path, expected_fp: u64, expected_files: usize) -> Option<Vec<u64>> {
        let file = File::open(path).ok()?;
        let mut reader = BufReader::with_capacity(8 * 1024 * 1024, file);

        let mut magic = [0u8; 8];
        reader.read_exact(&mut magic).ok()?;
        if &magic != INDEX_MAGIC {
            return None;
        }

        let mut buf8 = [0u8; 8];
        reader.read_exact(&mut buf8).ok()?;
        let fp = u64::from_le_bytes(buf8);
        if fp != expected_fp {
            return None;
        }

        reader.read_exact(&mut buf8).ok()?;
        let file_count = u64::from_le_bytes(buf8) as usize;
        if file_count != expected_files {
            return None;
        }

        reader.read_exact(&mut buf8).ok()?;
        let hash_count = u64::from_le_bytes(buf8) as usize;

        let mut hashes = Vec::with_capacity(hash_count);
        let mut chunk = vec![0u8; 1024 * 1024]; // 1 MB chunk (131,072 u64s)
        let mut remaining_bytes = hash_count.checked_mul(8)?;

        while remaining_bytes > 0 {
            let to_read = remaining_bytes.min(chunk.len());
            reader.read_exact(&mut chunk[..to_read]).ok()?;
            for bytes in chunk[..to_read].chunks_exact(8) {
                hashes.push(u64::from_le_bytes(bytes.try_into().ok()?));
            }
            remaining_bytes -= to_read;
        }

        Some(hashes)
    }

    fn save_cached_index(path: &Path, fingerprint: u64, file_count: usize, hashes: &[u64]) -> Result<()> {
        let tmp_path = path.with_extension("bin.tmp");
        {
            let file = File::create(&tmp_path)?;
            let mut writer = BufWriter::with_capacity(8 * 1024 * 1024, file);
            writer.write_all(INDEX_MAGIC)?;
            writer.write_all(&fingerprint.to_le_bytes())?;
            writer.write_all(&(file_count as u64).to_le_bytes())?;
            writer.write_all(&(hashes.len() as u64).to_le_bytes())?;

            for &h in hashes {
                writer.write_all(&h.to_le_bytes())?;
            }
            writer.flush()?;
        }
        fs::rename(&tmp_path, path)?;
        Ok(())
    }

    fn build_full_index(db_files: &[PathBuf]) -> Result<Vec<u64>> {
        let total_files = db_files.len();
        let mut all_hashes: Vec<u64> = Vec::new();

        for (idx, db_path) in db_files.iter().enumerate() {
            let file_name = db_path.file_name().unwrap_or_default().to_string_lossy();
            let config = duckdb::Config::default()
                .access_mode(duckdb::AccessMode::ReadOnly)
                .unwrap_or_default();

            match Connection::open_with_flags(db_path, config) {
                Ok(conn) => {
                    let query = "SELECT address FROM active_wallets WHERE address IS NOT NULL";
                    if let Ok(mut stmt) = conn.prepare(query) {
                        if let Ok(mut rows) = stmt.query([]) {
                            let mut count = 0usize;
                            while let Ok(Some(row)) = rows.next() {
                                if let Ok(addr) = row.get::<_, String>(0) {
                                    all_hashes.push(hash_address_64(&addr));
                                    count += 1;
                                }
                            }
                            print!(
                                "\r  [{:>3}/{}] Scanned {:>9} addresses from {:<22} (Total: {})",
                                idx + 1,
                                total_files,
                                count,
                                file_name,
                                all_hashes.len()
                            );
                            let _ = std::io::stdout().flush();
                        }
                    }
                }
                Err(err) => {
                    eprintln!("\n⚠️ Could not read {}: {}", file_name, err);
                }
            }
        }

        println!("\n⚡ Sorting and deduplicating {} address hashes...", all_hashes.len());
        all_hashes.par_sort_unstable();
        all_hashes.dedup();

        Ok(all_hashes)
    }

    /// Fast O(1) bucket + binary-search membership check in RAM (~25 ns, zero allocations)
    #[inline]
    pub fn contains_address(&self, address: &str) -> bool {
        if self.hashes.is_empty() {
            return false;
        }
        let h = hash_address_64(address);
        let bucket = (h >> 48) as usize;
        let start = self.bucket_offsets[bucket] as usize;
        let end = self.bucket_offsets[bucket + 1] as usize;
        self.hashes[start..end].binary_search(&h).is_ok()
    }

    /// Checks full RAM index first (~25 ns); only hits disk partitions on a positive match.
    #[allow(dead_code)]
    #[inline]
    pub fn find_in_cache(&self, address: &str) -> Option<PathBuf> {
        if !self.contains_address(address) {
            return None;
        }
        self.find_and_fetch_on_disk(address).map(|(p, _)| p)
    }

    /// Checks full RAM index first (~25 ns); only hits disk partitions on a positive match.
    #[allow(dead_code)]
    #[inline]
    pub fn find_origin(&self, address: &str) -> Option<PathBuf> {
        self.find_in_cache(address)
    }

    /// Read single record from a specific DuckDB partition (read-only, index-friendly)
    pub fn fetch_record_from_path<P: AsRef<Path>>(&self, db_path: P, address: &str) -> Option<ActiveWalletRecord> {
        let config = duckdb::Config::default()
            .access_mode(duckdb::AccessMode::ReadOnly)
            .unwrap_or_default();
        let conn = Connection::open_with_flags(db_path.as_ref(), config).ok()?;
        let orig = address.trim();
        let norm = orig.to_lowercase();

        // Try exact / lowercase equality first so DuckDB can use its PRIMARY KEY ART index
        let sql_exact = "SELECT address, chain, balance, tx_count, source, CAST(last_seen AS VARCHAR), block_height, tx_hash
                         FROM active_wallets
                         WHERE address = ? OR address = ?
                         LIMIT 1";
        if let Ok(mut stmt) = conn.prepare(sql_exact) {
            if let Ok(mut rows) = stmt.query_map([orig, norm.as_str()], Self::map_wallet_row) {
                if let Some(Ok(rec)) = rows.next() {
                    return Some(rec);
                }
            }
        }

        // Fallback for mixed-case records stored with arbitrary casing
        let sql_lower = "SELECT address, chain, balance, tx_count, source, CAST(last_seen AS VARCHAR), block_height, tx_hash
                         FROM active_wallets
                         WHERE LOWER(address) = ?
                         LIMIT 1";
        let mut stmt = conn.prepare(sql_lower).ok()?;
        let mut rows = stmt.query_map([norm], Self::map_wallet_row).ok()?;
        rows.next()?.ok()
    }

    fn map_wallet_row(row: &duckdb::Row<'_>) -> duckdb::Result<ActiveWalletRecord> {
        Ok(ActiveWalletRecord {
            address: row.get(0)?,
            chain: row.get(1)?,
            balance: row.get(2)?,
            tx_count: row.get(3)?,
            source: row.get(4)?,
            last_seen: row.get(5)?,
            block_height: row.get(6)?,
            tx_hash: row.get(7)?,
        })
    }

    fn find_and_fetch_on_disk(&self, address: &str) -> Option<(PathBuf, ActiveWalletRecord)> {
        let orig = address.trim();
        self.partition_files.par_iter().find_map_any(|db_path| {
            self.fetch_record_from_path(db_path, orig)
                .map(|rec| (db_path.clone(), rec))
        })
    }

    /// Two-tier lookup: ~25 ns RAM index check across all partitions; disk confirmation only on match.
    pub fn find_and_fetch(&self, address: &str) -> Option<(PathBuf, ActiveWalletRecord)> {
        if !self.hashes.is_empty() && !self.contains_address(address) {
            return None;
        }
        self.find_and_fetch_on_disk(address)
    }

    /// Pull full row record (balance, tx count, block height) from the matching DuckDB partition
    pub fn fetch_wallet_record(&self, address: &str) -> Option<ActiveWalletRecord> {
        self.find_and_fetch(address).map(|(_, rec)| rec)
    }

    fn ensure_found_table(conn: &Connection) -> Result<()> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS found_duckdb_wallets (
                id VARCHAR PRIMARY KEY,
                phrase VARCHAR,
                address VARCHAR,
                chain VARCHAR,
                balance VARCHAR,
                tx_count BIGINT,
                source VARCHAR,
                matched_via VARCHAR,
                btc_address VARCHAR,
                btc_legacy_address VARCHAR,
                eth_address VARCHAR,
                found_at TIMESTAMP,
                metadata VARCHAR
            );"
        )?;
        Ok(())
    }

    /// Persist a matched wallet to the `found_duckdb_wallets` table in master `active_wallets.duckdb`
    pub fn save_found_wallet(
        &self,
        phrase: &str,
        matched_addr: &str,
        matched_via: &str,
        balance: Option<&str>,
        tx_count: Option<i64>,
        source: &str,
        eth_addr: Option<&str>,
        btc_addr: Option<&str>,
        btc_legacy_addr: Option<&str>,
    ) -> Result<()> {
        let master_path = self
            .master_db_path
            .as_ref()
            .ok_or_else(|| anyhow!("Master active_wallets.duckdb path not configured"))?;

        let conn = Connection::open(master_path)?;
        Self::ensure_found_table(&conn)?;

        use sha2::{Digest, Sha256};
        let hash_input = format!("{}_{}", phrase, matched_addr);
        let id = hex::encode(&Sha256::digest(hash_input.as_bytes())[..16]);
        let chain = if matched_addr.starts_with("0x") { "eth" } else { "btc" };
        let bal_str = balance.unwrap_or("0.0000");
        let tx_c = tx_count.unwrap_or(0);
        let metadata = serde_json::json!({
            "matched_via": matched_via,
            "engine": "learnrust-wallet-engine",
            "source": source
        })
        .to_string();

        let sql = "INSERT OR REPLACE INTO found_duckdb_wallets (
            id, phrase, address, chain, balance, tx_count, source, matched_via,
            btc_address, btc_legacy_address, eth_address, found_at, metadata
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, ?);";

        conn.execute(
            sql,
            duckdb::params![
                id,
                phrase,
                matched_addr,
                chain,
                bal_str,
                tx_c,
                source,
                matched_via,
                btc_addr.unwrap_or(""),
                btc_legacy_addr.unwrap_or(""),
                eth_addr.unwrap_or(""),
                metadata
            ],
        )?;

        Ok(())
    }

    /// Load persisted wallet hits from master `active_wallets.duckdb`
    pub fn load_found_wallets(&self, limit: usize) -> Result<Vec<WalletHit>> {
        let Some(master_path) = self.master_db_path.as_ref() else {
            return Ok(Vec::new());
        };
        if !master_path.exists() {
            return Ok(Vec::new());
        }

        let config = duckdb::Config::default()
            .access_mode(duckdb::AccessMode::ReadOnly)
            .unwrap_or_default();
        let conn = Connection::open_with_flags(master_path, config)?;

        let sql = "SELECT phrase, address, matched_via, source, balance, tx_count, CAST(found_at AS VARCHAR)
                   FROM found_duckdb_wallets
                   ORDER BY found_at DESC
                   LIMIT ?";
        let mut stmt = match conn.prepare(sql) {
            Ok(s) => s,
            Err(_) => return Ok(Vec::new()),
        };

        let rows = stmt.query_map([limit as i64], |row| {
            Ok(WalletHit {
                phrase: row.get(0)?,
                matched_address: row.get(1)?,
                matched_type: row.get::<_, String>(2)?.to_uppercase(),
                derivation_index: 0,
                database_source: row.get(3)?,
                recorded_balance: row.get(4)?,
                recorded_tx_count: row.get(5)?,
                live_balance: None,
                live_tx_count: None,
                found_timestamp: row.get::<_, Option<String>>(6)?.unwrap_or_default(),
            })
        })?;

        Ok(rows.filter_map(|r| r.ok()).collect())
    }

    pub fn total_addresses(&self) -> usize {
        self.hashes.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hash_address_normalization() {
        let a = hash_address_64("0x9858EfFD232B4033E47d90003D41EC34EcaEda94");
        let b = hash_address_64("  0x9858effd232b4033e47d90003d41ec34ecaeda94 \n");
        assert_eq!(a, b);
        assert_ne!(a, hash_address_64("0x9858EfFD232B4033E47d90003D41EC34EcaEda95"));
    }

    #[test]
    fn test_bucket_offsets_and_lookup() {
        let mut hashes = vec![
            hash_address_64("0x9858EfFD232B4033E47d90003D41EC34EcaEda94"),
            hash_address_64("bc1qcr8te4kr609gcawutmrza0j4xv80jy8z306fyu"),
            hash_address_64("1LqBGSKuX5yYUonjxT5qGfpUsXKYYWeabA"),
        ];
        hashes.sort_unstable();
        hashes.dedup();
        let offsets = build_bucket_offsets(&hashes);

        let idx = DuckDbWalletIndex {
            hashes,
            bucket_offsets: offsets,
            master_db_path: None,
            db_files_indexed: 0,
            partition_files: Vec::new(),
            data_dir: PathBuf::new(),
        };

        assert!(idx.contains_address("0x9858effd232b4033e47d90003d41ec34ecaeda94"));
        assert!(idx.contains_address("bc1qcr8te4kr609gcawutmrza0j4xv80jy8z306fyu"));
        assert!(!idx.contains_address("0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266"));
    }
}
