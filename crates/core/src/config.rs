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
}

fn unquote(v: &str) -> String {
    v.trim().trim_matches('"').trim_matches('\'').to_string()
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
                    "rgbpp_code_hash" | "btc_time_code_hash" => list_key = k,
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
            if list_key == "rgbpp_code_hash" {
                if !cfg.rgbpp_code_hash.contains(&val) {
                    cfg.rgbpp_code_hash.push(val);
                }
            } else if !cfg.btc_time_code_hash.contains(&val) {
                cfg.btc_time_code_hash.push(val);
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
}
