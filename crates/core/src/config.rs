use std::collections::HashMap;
use std::env;

#[derive(Debug, Clone)]
pub struct Config {
    pub net_mode: String,
    pub loaded_settings_files: Vec<String>,
    pub database_url: Option<String>,
    pub db_max_connections: u32,
    pub db_statement_timeout_ms: u64,
    pub redis_url: Option<String>,
    pub port: u16,
    pub ckb_node_url: String,
    pub ckb_ws_url: String,
    pub das_indexer_url: String,
    pub cota_aggregator_url: Option<String>,
    pub bitcoin_node_url: Option<String>,
    pub bitcoin_signet_node_url: Option<String>,
    pub bitcoin_signet_user: Option<String>,
    pub bitcoin_signet_pass: Option<String>,
    pub bitcoin_vout_spent_min_id: i64,
    pub fiber_node_url: Option<String>,
    pub ssri_url: Option<String>,
    pub homepage_block_records_count: i64,
    pub homepage_transactions_records_count: i64,
    pub query_default_limit: i64,
    pub special_addresses: HashMap<String, String>,
    pub multisig_code_hash: Option<String>,
    pub secp_multisig_cell_type_hash: Option<String>,
    pub fiber_funding_code_hash: Option<String>,
    pub btc_time_code_hash: Vec<String>,
    pub rgbpp_code_hash: Vec<String>,
    pub cota_registry_code_hash: String,
    pub cota_regular_code_hash: String,
    pub token_class_script_code_hash: String,
    pub issuer_script_code_hash: String,
    pub token_script_code_hash: String,
    pub dao_code_hash: String,
    pub dao_type_hash: String,
    pub sudt_cell_type_hash: String,
    pub sudt1_cell_type_hash: String,
    pub spore_cluster_code_hashes: Vec<String>,
    pub spore_cell_code_hashes: Vec<String>,
    pub did_cell_code_hash: String,
    pub omiga_inscription_info_code_hash: String,
    pub xudt_code_hash: Option<String>,
    pub xudt_data_hash: String,
    pub xudt_compatible_code_hashes: Vec<String>,
    pub unique_cell_code_hash: String,
    pub stablepp_pool_code_hash: Option<String>,
    pub nrc_721_factory_output_data_header: String,
    pub nrc_721_token_output_data_header: String,
    pub single_use_lock_code_hash: String,
    pub proposal_window: u64,
    pub block_offset: u64,
    pub hash_rate_statistical_interval: i64,
    pub average_block_time_interval: i64,
}

fn unquote(v: &str) -> String {
    let s = v.trim();
    if let Some(first) = s.chars().next() {
        if first == '"' || first == '\'' {
            let rest = &s[first.len_utf8()..];
            let mut out = String::with_capacity(rest.len());
            let mut escaped = false;
            for ch in rest.chars() {
                if first == '"' && escaped {
                    out.push(ch);
                    escaped = false;
                    continue;
                }
                if first == '"' && ch == '\\' {
                    escaped = true;
                    continue;
                }
                if ch == first {
                    return out;
                }
                out.push(ch);
            }
            return out;
        }
    }
    // Unquoted YAML scalar: strip inline `#` comment (at start or preceded by whitespace).
    let mut prev_ws = true;
    for (idx, ch) in s.char_indices() {
        if ch == '#' && prev_ws {
            return s[..idx].trim_end().to_string();
        }
        prev_ws = ch.is_whitespace();
    }
    s.to_string()
}

/// Minimal YAML subset parser for the legacy settings files:
/// top-level scalars, `special_addresses:` map, and list values (`key:\n  - "x"`).
pub fn parse_settings(text: &str, cfg: &mut Config) {
    let mut section = "";
    let mut list_key = "";
    for raw in text.lines() {
        let line = raw.trim_end();
        if line.trim().is_empty() || line.trim_start().starts_with('#') {
            continue;
        }
        let indented = line.starts_with(' ') || line.starts_with('\t');
        if !indented {
            list_key = "";
            if let Some((k, v)) = line.split_once(':') {
                let k = k.trim();
                let v = v.trim();
                section = k;
                match k {
                    "multisig_code_hash" if !v.is_empty() => {
                        cfg.multisig_code_hash = Some(unquote(v))
                    }
                    "secp_multisig_cell_type_hash" if !v.is_empty() => {
                        cfg.secp_multisig_cell_type_hash = Some(unquote(v))
                    }
                    "fiber_funding_code_hash" if !v.is_empty() => {
                        let u = unquote(v);
                        if !u.is_empty() {
                            cfg.fiber_funding_code_hash = Some(u);
                        }
                    }
                    "mainnet_cota_registry_code_hash" if !v.is_empty() && cfg.net_mode == "mainnet" => {
                        cfg.cota_registry_code_hash = unquote(v);
                    }
                    "testnet_cota_registry_code_hash" if !v.is_empty() && cfg.net_mode != "mainnet" => {
                        cfg.cota_registry_code_hash = unquote(v);
                    }
                    "mainnet_cota_regular_code_hash" if !v.is_empty() && cfg.net_mode == "mainnet" => {
                        cfg.cota_regular_code_hash = unquote(v);
                    }
                    "testnet_cota_regular_code_hash" if !v.is_empty() && cfg.net_mode != "mainnet" => {
                        cfg.cota_regular_code_hash = unquote(v);
                    }
                    "mainnet_token_class_script_code_hash" if !v.is_empty() && cfg.net_mode == "mainnet" => {
                        cfg.token_class_script_code_hash = unquote(v);
                    }
                    "testnet_token_class_script_code_hash" if !v.is_empty() && cfg.net_mode != "mainnet" => {
                        cfg.token_class_script_code_hash = unquote(v);
                    }
                    "mainnet_issuer_script_code_hash" if !v.is_empty() && cfg.net_mode == "mainnet" => {
                        cfg.issuer_script_code_hash = unquote(v);
                    }
                    "testnet_issuer_script_code_hash" if !v.is_empty() && cfg.net_mode != "mainnet" => {
                        cfg.issuer_script_code_hash = unquote(v);
                    }
                    "mainnet_token_script_code_hash" if !v.is_empty() && cfg.net_mode == "mainnet" => {
                        cfg.token_script_code_hash = unquote(v);
                    }
                    "testnet_token_script_code_hash" if !v.is_empty() && cfg.net_mode != "mainnet" => {
                        cfg.token_script_code_hash = unquote(v);
                    }
                    "dao_code_hash" if !v.is_empty() => cfg.dao_code_hash = unquote(v),
                    "dao_type_hash" if !v.is_empty() => cfg.dao_type_hash = unquote(v),
                    "sudt_cell_type_hash" if !v.is_empty() => cfg.sudt_cell_type_hash = unquote(v),
                    "sudt1_cell_type_hash" => cfg.sudt1_cell_type_hash = unquote(v),
                    "spore_cluster1_code_hash" | "spore_cluster2_code_hash" if !v.is_empty() => {
                        let val = unquote(v);
                        if !val.is_empty() && !cfg.spore_cluster_code_hashes.contains(&val) {
                            cfg.spore_cluster_code_hashes.push(val);
                        }
                    }
                    "spore_cell1_code_hash" | "spore_cell2_code_hash" if !v.is_empty() => {
                        let val = unquote(v);
                        if !val.is_empty() && !cfg.spore_cell_code_hashes.contains(&val) {
                            cfg.spore_cell_code_hashes.push(val);
                        }
                    }
                    "did_cell_code_hash" if !v.is_empty() => cfg.did_cell_code_hash = unquote(v),
                    "omiga_inscription_info_code_hash" if !v.is_empty() => {
                        cfg.omiga_inscription_info_code_hash = unquote(v);
                    }
                    "xudt_code_hash" if !v.is_empty() => {
                        let u = unquote(v);
                        if !u.is_empty() {
                            cfg.xudt_code_hash = Some(u);
                        }
                    }
                    "xudt_data_hash" if !v.is_empty() => cfg.xudt_data_hash = unquote(v),
                    "unique_cell_code_hash" if !v.is_empty() => {
                        cfg.unique_cell_code_hash = unquote(v);
                    }
                    "stablepp_pool_code_hash" if !v.is_empty() => {
                        let u = unquote(v);
                        if !u.is_empty() {
                            cfg.stablepp_pool_code_hash = Some(u);
                        }
                    }
                    "nrc_721_factory_output_data_header" if !v.is_empty() => {
                        cfg.nrc_721_factory_output_data_header = unquote(v);
                    }
                    "nrc_721_token_output_data_header" if !v.is_empty() => {
                        cfg.nrc_721_token_output_data_header = unquote(v);
                    }
                    "single_use_lock_code_hash" if !v.is_empty() => {
                        cfg.single_use_lock_code_hash = unquote(v);
                    }
                    "proposal_window" if !v.is_empty() => {
                        if let Ok(n) = unquote(v).parse::<u64>() {
                            cfg.proposal_window = n;
                        }
                    }
                    "hash_rate_statistical_interval" if !v.is_empty() => {
                        if let Ok(n) = unquote(v).parse::<i64>() {
                            if n > 0 {
                                cfg.hash_rate_statistical_interval = n;
                            }
                        }
                    }
                    "average_block_time_interval" if !v.is_empty() => {
                        if let Ok(n) = unquote(v).parse::<i64>() {
                            if n > 0 {
                                cfg.average_block_time_interval = n;
                            }
                        }
                    }
                    "homepage_block_records_count" if !v.is_empty() => {
                        if let Ok(n) = unquote(v).parse::<i64>() {
                            if n > 0 {
                                cfg.homepage_block_records_count = n;
                            }
                        }
                    }
                    "homepage_transactions_records_count" if !v.is_empty() => {
                        if let Ok(n) = unquote(v).parse::<i64>() {
                            if n > 0 {
                                cfg.homepage_transactions_records_count = n;
                            }
                        }
                    }
                    "query_default_limit" if !v.is_empty() => {
                        if let Ok(n) = unquote(v).parse::<i64>() {
                            if n > 0 {
                                cfg.query_default_limit = n;
                            }
                        }
                    }
                    "rgbpp_code_hash" | "btc_time_code_hash" | "xudt_compatible_code_hashes" => {
                        list_key = k
                    }
                    _ => {}
                }
                if (k == "rgbpp_code_hash" || k == "btc_time_code_hash")
                    && !v.is_empty()
                    && v != "[]"
                {
                    let val = unquote(v.trim_start_matches('[').trim_end_matches(']'));
                    if k == "rgbpp_code_hash" {
                        if !cfg.rgbpp_code_hash.contains(&val) {
                            cfg.rgbpp_code_hash.push(val);
                        }
                    } else if !cfg.btc_time_code_hash.contains(&val) {
                        cfg.btc_time_code_hash.push(val);
                    }
                }
            }
            continue;
        }
        let t = line.trim();
        if section == "special_addresses" {
            if let Some((k, v)) = t.split_once(':') {
                cfg.special_addresses
                    .insert(k.trim().to_string(), unquote(v.trim()));
            }
        } else if !list_key.is_empty() && t.starts_with('-') {
            let val = unquote(t.trim_start_matches('-').trim());
            let target = match list_key {
                "rgbpp_code_hash" => Some(&mut cfg.rgbpp_code_hash),
                "btc_time_code_hash" => Some(&mut cfg.btc_time_code_hash),
                "xudt_compatible_code_hashes" => Some(&mut cfg.xudt_compatible_code_hashes),
                _ => None,
            };
            if let Some(vec_ref) = target {
                if !val.is_empty() && !vec_ref.contains(&val) {
                    vec_ref.push(val);
                }
            }
        }
    }
}

fn load_settings_files(cfg: &mut Config) {
    let mode = cfg.net_mode.clone();
    let rails_env = env::var("RAILS_ENV").unwrap_or_else(|_| "development".into());
    let candidates = [
        "config/settings.yml".to_string(),
        format!("config/settings/{rails_env}.yml"),
        format!("config/settings.{mode}.yml"),
        "../ckb-explorer/config/settings.yml".to_string(),
        format!("../ckb-explorer/config/settings/{rails_env}.yml"),
        format!("../ckb-explorer/config/settings.{mode}.yml"),
    ];
    for path in candidates {
        if let Ok(text) = std::fs::read_to_string(&path) {
            parse_settings(&text, cfg);
            cfg.loaded_settings_files.push(path);
        }
    }
}

impl Default for Config {
    fn default() -> Self {
        let net_mode = env::var("CKB_NET_MODE").unwrap_or_else(|_| "mainnet".into());
        let is_mainnet = net_mode == "mainnet";
        let mut cfg = Self {
            net_mode,
            loaded_settings_files: Vec::new(),
            database_url: env::var("DATABASE_URL").ok(),
            db_max_connections: env::var("DB_MAX_CONNECTIONS")
                .ok()
                .and_then(|v| v.parse().ok())
                .filter(|&n| n > 0)
                .unwrap_or(10),
            db_statement_timeout_ms: env::var("DB_STATEMENT_TIMEOUT_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(15_000),
            redis_url: env::var("REDIS_URL").ok(),
            port: env::var("PORT")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(3000),
            ckb_node_url: env::var("CKB_NODE_URL")
                .unwrap_or_else(|_| "http://localhost:8114".to_string()),
            ckb_ws_url: env::var("CKB_WS_URL")
                .unwrap_or_else(|_| "http://localhost:28114".to_string()),
            das_indexer_url: env::var("DAS_INDEXER_URL")
                .unwrap_or_else(|_| "https://indexer-basic.da.systems/v1/".to_string()),
            cota_aggregator_url: env::var("COTA_AGGREGATOR_URL").ok(),
            bitcoin_node_url: env::var("BITCOIN_NODE_URL").ok(),
            bitcoin_signet_node_url: env::var("BITCOIN_SIGNET_NODE_URL").ok(),
            bitcoin_signet_user: env::var("BITCOIN_SIGNET_USER").ok(),
            bitcoin_signet_pass: env::var("BITCOIN_SIGNET_PASS").ok(),
            bitcoin_vout_spent_min_id: env::var("BITCOIN_VOUT_SPENT_MIN_ID")
                .ok()
                .and_then(|v| v.trim().parse::<i64>().ok())
                .filter(|&n| n >= 0)
                .unwrap_or(0),
            fiber_node_url: env::var("FIBER_NODE_URL").ok(),
            ssri_url: env::var("SSRI_URL").ok(),
            homepage_block_records_count: 15,
            homepage_transactions_records_count: 15,
            query_default_limit: 500,
            special_addresses: HashMap::new(),
            multisig_code_hash: Some(
                "0x36c971b8d41fbd94aabca77dc75e826729ac98447b46f91e00796155dddb0d29".into(),
            ),
            secp_multisig_cell_type_hash: Some(
                "0x5c5069eb0857efc65e1bca0c07df34c31663b3622fd3876c876320fc9634e2a8".into(),
            ),
            fiber_funding_code_hash: if is_mainnet {
                None
            } else {
                Some("0x6c67887fe201ee0c7853f1682c0b77c0e6214044c156c7558269390a8afa6d7c".into())
            },
            btc_time_code_hash: if is_mainnet {
                vec!["0x70d64497a075bd651e98ac030455ea200637ee325a12ad08aff03f1a117e5a62".into()]
            } else {
                vec![
                    "0x00cdf8fab0f8ac638758ebf5ea5e4052b1d71e8a77b9f43139718621f6849326".into(),
                    "0x80a09eca26d77cea1f5a69471c59481be7404febf40ee90f886c36a948385b55".into(),
                ]
            },
            rgbpp_code_hash: if is_mainnet {
                vec!["0xbc6c568a1a0d0a09f6844dc9d74ddb4343c32143ff25f727c59edf4fb72d6936".into()]
            } else {
                vec![
                    "0x61ca7a4796a4eb19ca4f0d065cb9b10ddcf002f10f7cbb810c706cb6bb5c3248".into(),
                    "0xd07598deec7ce7b5665310386b4abd06a6d48843e953c5cc2112ad0d5a220364".into(),
                ]
            },
            cota_registry_code_hash: if is_mainnet {
                "0x90ca618be6c15f5857d3cbd09f9f24ca6770af047ba9ee70989ec3b229419ac7".into()
            } else {
                "0x9302db6cc1344b81a5efee06962abcb40427ecfcbe69d471b01b2658ed948075".into()
            },
            cota_regular_code_hash: if is_mainnet {
                "0x1122a4fb54697cf2e6e3a96c9d80fd398a936559b90954c6e88eb7ba0cf652df".into()
            } else {
                "0x89cd8003a0eaf8e65e0c31525b7d1d5c1becefd2ea75bb4cff87810ae37764d8".into()
            },
            token_class_script_code_hash: if is_mainnet {
                "0xd51e6eaf48124c601f41abe173f1da550b4cbca9c6a166781906a287abbb3d9a".into()
            } else {
                "0x095b8c0b4e51a45f953acd1fcd1e39489f2675b4bc94e7af27bb38958790e3fc".into()
            },
            issuer_script_code_hash: if is_mainnet {
                "0x24b04faf80ded836efc05247778eec4ec02548dab6e2012c0107374aa3f68b81".into()
            } else {
                "0xb59879b6ea6fff985223117fa499ce84f8cfb028c4ffdfdf5d3ec19e905a11ed".into()
            },
            token_script_code_hash: if is_mainnet {
                "0x2b24f0d644ccbdd77bbf86b27c8cca02efa0ad051e447c212636d9ee7acaaec9".into()
            } else {
                "0xb1837b5ad01a88558731953062d1f5cb547adf89ece01e8934a9f0aeed2d959f".into()
            },
            dao_code_hash: "0x516be0333273bbe12a723f3be583c524f0b6089326f89c49fc61e24d1f56be21".into(),
            dao_type_hash: "0x82d76d1b75fe2fd9a27dfbaa65a039221a380d76c926f378d3f81cf3e7e13f2e".into(),
            sudt_cell_type_hash: if is_mainnet {
                "0x5e7a36a77e68eecc013dfa2fe6a23f3b6c344b04005808694ae6dd45eea4cfd5".into()
            } else {
                "0x48dbf59b4c7ee1547238021b4869bceedf4eea6b43772e5d66ef8865b6ae7212".into()
            },
            sudt1_cell_type_hash: if is_mainnet {
                String::new()
            } else {
                "0xc5e5dcf215925f7ef4dfaf5f4b4f105bc321c02776d6e7d52a1db3fcd9d011a4".into()
            },
            spore_cluster_code_hashes: if is_mainnet {
                vec!["0x7366a61534fa7c7e6225ecc0d828ea3b5366adec2b58206f2ee84995fe030075".into()]
            } else {
                vec![
                    "0x0bbe768b519d8ea7b96d58f1182eb7e6ef96c541fbd9526975077ee09f049058".into(),
                    "0x598d793defef36e2eeba54a9b45130e4ca92822e1d193671f490950c3b856080".into(),
                ]
            },
            spore_cell_code_hashes: if is_mainnet {
                vec!["0x4a4dce1df3dffff7f8b2cd7dff7303df3b6150c9788cb75dcf6747247132b9f5".into()]
            } else {
                vec![
                    "0x685a60219309029d01310311dba953d67029170ca4848a4ff638e57002130a0d".into(),
                    "0xbbad126377d45f90a8ee120da988a2d7332c78ba8fd679aab478a19d6c133494".into(),
                ]
            },
            did_cell_code_hash: if is_mainnet {
                "0xcfba73b58b6f30e70caed8a999748781b164ef9a1e218424a6fb55ebf641cb33".into()
            } else {
                "0x0b1f412fbae26853ff7d082d422c2bdd9e2ff94ee8aaec11240a5b34cc6e890f".into()
            },
            omiga_inscription_info_code_hash: if is_mainnet {
                "0x5c33fc69bd72e895a63176147c6ab0bb5758d1c7a32e0914f99f9ec1bed90d41".into()
            } else {
                "0x50fdea2d0030a8d0b3d69f883b471cab2a29cae6f01923f19cecac0f27fdaaa6".into()
            },
            xudt_code_hash: if is_mainnet {
                None
            } else {
                Some("0x25c29dc317811a6f6f3985a7a9ebc4838bd388d19d0feeecf0bcd60f6c0975bb".into())
            },
            xudt_data_hash: "0x50bd8d6680b8b9cf98b73f3c08faf8b2a21914311954118ad6609be6e78a1b95".into(),
            xudt_compatible_code_hashes: if is_mainnet {
                vec![
                    "0x092c2c4a26ea475a8e860c29cf00502103add677705e2ccd8d6fe5af3caa5ae3".into(),
                    "0x26a33e0815888a4a0614a0b7d09fa951e0993ff21e55905510104a0b1312032b".into(),
                    "0x42a0b2aacc836c0fc2bbd421a9020de42b8411584190f30be547fdf54214acc3".into(),
                    "0xbfa35a9c38a676682b65ade8f02be164d48632281477e36f8dc2f41f79e56bfc".into(),
                ]
            } else {
                vec![
                    "0x98701eaf939113606a8a70013fd2e8f27b8f1e234acdc329f3d71f9e9d3d3233".into(),
                    "0x1142755a044bf2ee358cba9f2da187ce928c91cd4dc8692ded0337efa677d21a".into(),
                    "0xcc9dc33ef234e14bc788c43a4848556a5fb16401a04662fc55db9bb201987037".into(),
                ]
            },
            unique_cell_code_hash: if is_mainnet {
                "0x2c8c11c985da60b0a330c61a85507416d6382c130ba67f0c47ab071e00aec628".into()
            } else {
                "0x8e341bcfec6393dcd41e635733ff2dca00a6af546949f70c57a706c0f344df8b".into()
            },
            stablepp_pool_code_hash: if is_mainnet {
                Some("0x26622198b66240e437e323e0fecf1c26ba3c8c28a45f03ed3ebb9f7f2bdc0055".into())
            } else {
                None
            },
            nrc_721_factory_output_data_header: "0x24ff5a9ab8c38d195ce2b4ea75ca8987".into(),
            nrc_721_token_output_data_header: "0x0ddeff3e8ee03cbf6a2c6920d05c381e".into(),
            single_use_lock_code_hash:
                "0x8290467a512e5b9a6b816469b0edabba1f4ac474e28ffdd604c2a7c76446bbaf".into(),
            proposal_window: 10,
            block_offset: env::var("BLOCK_OFFSET")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            hash_rate_statistical_interval: 900,
            average_block_time_interval: 100,
        };
        load_settings_files(&mut cfg);
        // Legacy Rails allows overriding homepage block count via env.
        if let Ok(v) = env::var("HOMEPAGE_BLOCK_RECORDS_COUNT") {
            if let Ok(n) = v.parse::<i64>() {
                if n > 0 {
                    cfg.homepage_block_records_count = n;
                }
            }
        }
        if let Ok(v) = env::var("QUERY_DEFAULT_LIMIT") {
            if let Ok(n) = v.parse::<i64>() {
                if n > 0 {
                    cfg.query_default_limit = n;
                }
            }
        }
        cfg
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn base() -> Config {
        Config {
            net_mode: "mainnet".into(),
            loaded_settings_files: Vec::new(),
            database_url: None,
            db_max_connections: 10,
            db_statement_timeout_ms: 15_000,
            redis_url: None,
            port: 3000,
            ckb_node_url: String::new(),
            ckb_ws_url: String::new(),
            das_indexer_url: String::new(),
            cota_aggregator_url: None,
            bitcoin_node_url: None,
            bitcoin_signet_node_url: None,
            bitcoin_signet_user: None,
            bitcoin_signet_pass: None,
            bitcoin_vout_spent_min_id: 0,
            fiber_node_url: None,
            ssri_url: None,
            homepage_block_records_count: 15,
            homepage_transactions_records_count: 15,
            query_default_limit: 500,
            special_addresses: HashMap::new(),
            multisig_code_hash: None,
            secp_multisig_cell_type_hash: None,
            fiber_funding_code_hash: None,
            btc_time_code_hash: Vec::new(),
            rgbpp_code_hash: Vec::new(),
            cota_registry_code_hash: String::new(),
            cota_regular_code_hash: String::new(),
            token_class_script_code_hash: String::new(),
            issuer_script_code_hash: String::new(),
            token_script_code_hash: String::new(),
            dao_code_hash: String::new(),
            dao_type_hash: String::new(),
            sudt_cell_type_hash: String::new(),
            sudt1_cell_type_hash: String::new(),
            spore_cluster_code_hashes: Vec::new(),
            spore_cell_code_hashes: Vec::new(),
            did_cell_code_hash: String::new(),
            omiga_inscription_info_code_hash: String::new(),
            xudt_code_hash: None,
            xudt_data_hash: String::new(),
            xudt_compatible_code_hashes: Vec::new(),
            unique_cell_code_hash: String::new(),
            stablepp_pool_code_hash: None,
            nrc_721_factory_output_data_header: String::new(),
            nrc_721_token_output_data_header: String::new(),
            single_use_lock_code_hash: String::new(),
            proposal_window: 10,
            block_offset: 0,
            hash_rate_statistical_interval: 900,
            average_block_time_interval: 100,
        }
    }
    #[test]
    fn parses_special_and_lists() {
        let mut cfg = base();
        parse_settings("special_addresses:\n  ckb1abc: \"ckb1xyz\"\nother: 1\nrgbpp_code_hash:\n  - \"0xaaa\"\n  - \"0xbbb\"\nbtc_time_code_hash:\n  - \"0xccc\"\nmultisig_code_hash: \"0xddd\"\nhomepage_block_records_count: 20\nquery_default_limit: 500\n", &mut cfg);
        assert_eq!(
            cfg.special_addresses.get("ckb1abc").map(|s| s.as_str()),
            Some("ckb1xyz")
        );
        assert_eq!(cfg.rgbpp_code_hash, vec!["0xaaa", "0xbbb"]);
        assert_eq!(cfg.btc_time_code_hash, vec!["0xccc"]);
        assert_eq!(cfg.multisig_code_hash.as_deref(), Some("0xddd"));
        assert_eq!(cfg.homepage_block_records_count, 20);
        assert_eq!(cfg.query_default_limit, 500);
    }

    #[test]
    fn strips_inline_yaml_comments_in_scalars_and_lists() {
        let mut cfg = Config {
            net_mode: "testnet".into(),
            ..Default::default()
        };
        cfg.spore_cluster_code_hashes.clear();
        cfg.spore_cell_code_hashes.clear();
        cfg.xudt_compatible_code_hashes.clear();
        let yaml = r#"
spore_cluster1_code_hash: "0x0bbe709b7a6950424a314cffd79056c4789c716255250c21559922c6a12687c7" # tag: v2 preview
spore_cell1_code_hash: '0x685a60219309029d01310311dba953d67029170ca4848a4ff638e57002130a0d' # tag: v2 preview
proposal_window: 10 # blocks
xudt_compatible_code_hashes:
  - "0xcc9dc33ef234e14bc788c43a4848556a5fb16401a04662fc55db9bb201987037" # stable coin
"#;
        parse_settings(yaml, &mut cfg);
        assert_eq!(
            cfg.spore_cluster_code_hashes,
            vec!["0x0bbe709b7a6950424a314cffd79056c4789c716255250c21559922c6a12687c7"]
        );
        assert_eq!(
            cfg.spore_cell_code_hashes,
            vec!["0x685a60219309029d01310311dba953d67029170ca4848a4ff638e57002130a0d"]
        );
        assert_eq!(
            cfg.xudt_compatible_code_hashes,
            vec!["0xcc9dc33ef234e14bc788c43a4848556a5fb16401a04662fc55db9bb201987037"]
        );
        assert_eq!(cfg.proposal_window, 10);
    }
}
