use crate::tx_parser::{hash_type_byte, parse_script, ParsedScript};
use bigdecimal::BigDecimal;
use ckb_explorer_core::external::{bech32_decode, ckb2021_address, payload_script_for_hrp};
use ckb_explorer_core::Config;
use ckb_jsonrpc_types::{BlockView, Script, ScriptHashType};
use ckb_types::{packed, prelude::*};

pub const DEFAULT_EPOCH_REWARD: u64 = 191_780_821_917_808;
pub const HALVING_EPOCH: u64 = 8_760;

/// Strip invalid UTF-8 sequences (without emitting U+FFFD), control chars,
/// Unicode line/paragraph separators, zero-width spaces, and leading/trailing whitespace,
/// matching `CkbUtils.sanitize_string`.
pub fn sanitize_bytes(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        for c in chunk.valid().chars() {
            if !c.is_control() && !matches!(c, '\u{2028}' | '\u{2029}' | '\u{200B}') {
                out.push(c);
            }
        }
    }
    out.trim().to_string()
}

/// Sanitize a UTF-8 string matching `CkbUtils.sanitize_string`.
pub fn sanitize_string(s: &str) -> String {
    s.chars()
        .filter(|&c| {
            !c.is_control() && !matches!(c, '\u{2028}' | '\u{2029}' | '\u{200B}' | '\u{FFFD}')
        })
        .collect::<String>()
        .trim()
        .to_string()
}

/// Safely decode a `bytea` 32-byte hash column that may store either 66-byte ASCII `"0x..."`
/// or raw 32-byte binary. Requires exact 66-byte `"0x"` + 64 ASCII hex digits before treating
/// as ASCII so raw 32-byte hashes starting with `0x30 0x78` are never misdecoded.
pub fn decode_hex_bytea(b: &[u8]) -> String {
    if b.len() == 66
        && b.starts_with(b"0x")
        && b[2..].iter().all(|c| c.is_ascii_hexdigit())
    {
        if let Ok(s) = std::str::from_utf8(b) {
            return s.to_string();
        }
    }
    format!("0x{}", hex::encode(b))
}

/// Encode Rails `CkbArrayHashType` for 32-byte hashes (e.g., `uncle_block_hashes`):
/// returns `None` (SQL `NULL`) when `items` is empty (matching Ruby `[].all?(&:nil?) == true`),
/// otherwise 2-byte LE count (`S!`) followed by concatenated 32-byte items.
pub fn encode_ckb_array_hash(items: &[&[u8]]) -> Option<Vec<u8>> {
    if items.is_empty() {
        return None;
    }
    let count = u16::try_from(items.len()).unwrap_or(u16::MAX);
    let total_bytes: usize = 2 + items.iter().map(|i| i.len()).sum::<usize>();
    let mut out = Vec::with_capacity(total_bytes);
    out.extend_from_slice(&count.to_le_bytes());
    for item in items.iter().take(count as usize) {
        out.extend_from_slice(item);
    }
    Some(out)
}

/// Encode Rails `CkbArrayHashType#serialize` for `proposals`:
/// returns `None` (SQL `NULL`) when empty; for non-empty arrays, Ruby packs each 10-byte
/// `ProposalShortId` with `"H64"` (`Settings.default_hash_length`), right-padding with 22 zero
/// bytes to 32 bytes per item (`2 + 32 * count` bytes total).
pub fn encode_ckb_proposals(items: &[&[u8]]) -> Option<Vec<u8>> {
    if items.is_empty() {
        return None;
    }
    let count = u16::try_from(items.len()).unwrap_or(u16::MAX);
    let mut out = Vec::with_capacity(2 + (count as usize) * 32);
    out.extend_from_slice(&count.to_le_bytes());
    for item in items.iter().take(count as usize) {
        let len = item.len().min(32);
        out.extend_from_slice(&item[..len]);
        if len < 32 {
            out.resize(out.len() + (32 - len), 0u8);
        }
    }
    Some(out)
}

/// Decode CKB header `epoch` u64 into `(epoch_number, epoch_index, epoch_length)`.
pub fn parse_epoch_u64(epoch: u64) -> (u64, u64, u64) {
    let length = (epoch >> 40) & 0xFFFF;
    let index = (epoch >> 24) & 0xFFFF;
    let number = epoch & 0xFF_FFFF;
    (number, index, length)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DaoHeader {
    pub c_i: u64,
    pub ar_i: u64,
    pub s_i: u64,
    pub u_i: u64,
}

/// Parse 32-byte CKB block `dao` hex string into 4 little-endian `u64` fields (`c_i, ar_i, s_i, u_i`).
pub fn parse_dao_header(dao_hex: &str) -> Option<DaoHeader> {
    let raw = hex::decode(dao_hex.trim_start_matches("0x")).ok()?;
    if raw.len() != 32 {
        return None;
    }
    Some(DaoHeader {
        c_i: u64::from_le_bytes(raw[0..8].try_into().ok()?),
        ar_i: u64::from_le_bytes(raw[8..16].try_into().ok()?),
        s_i: u64::from_le_bytes(raw[16..24].try_into().ok()?),
        u_i: u64::from_le_bytes(raw[24..32].try_into().ok()?),
    })
}

/// Exact NervosDAO compensation math matching `DaoCompensationCalculator#call`:
/// `floor((capacity - occupied_capacity) * withdraw_ar_i / deposit_ar_i) - (capacity - occupied_capacity)`.
pub fn calc_dao_interest(
    capacity: i64,
    occupied_capacity: i64,
    deposit_ar_i: u64,
    withdraw_ar_i: u64,
) -> i64 {
    if deposit_ar_i == 0 || capacity <= occupied_capacity {
        return 0;
    }
    let comp_cap = (capacity - occupied_capacity) as u128;
    let max_withdraw = comp_cap.saturating_mul(withdraw_ar_i as u128) / (deposit_ar_i as u128);
    max_withdraw.saturating_sub(comp_cap) as i64
}

/// Exact `CkbUtils.compact_to_difficulty(compact_target)` matching CKB consensus & Ruby
/// using official `ckb_types::utilities::compact_to_difficulty` (exact integer floor division).
pub fn compact_to_difficulty(compact_target: u32) -> BigDecimal {
    let diff = ckb_types::utilities::compact_to_difficulty(compact_target);
    let bytes = diff.to_be_bytes();
    let mut acc = BigDecimal::from(0u8);
    let base_256 = BigDecimal::from(256u16);
    for &byte in &bytes {
        acc = acc * &base_256 + BigDecimal::from(byte);
    }
    acc
}

/// Exact `CkbUtils.base_reward(block_number, epoch_number, epoch_start_number, epoch_length)`.
pub fn base_reward(
    block_number: u64,
    epoch_number: u64,
    epoch_start_number: u64,
    epoch_length: u64,
) -> i64 {
    if block_number < 12 || epoch_length == 0 {
        return 0;
    }
    let halvings = (epoch_number / HALVING_EPOCH).min(63);
    let epoch_reward = DEFAULT_EPOCH_REWARD >> halvings;
    let base = epoch_reward / epoch_length;
    let rem = epoch_reward % epoch_length;
    if block_number >= epoch_start_number && block_number < epoch_start_number + rem {
        (base + 1) as i64
    } else {
        base as i64
    }
}

/// Exact CKB consensus `Block::serialized_size_without_uncle_proposals` via `ckb-types`.
pub fn block_serialized_size_without_uncle_proposals(block: &BlockView) -> i64 {
    let raw_block = ckb_jsonrpc_types::Block {
        header: block.header.inner.clone(),
        uncles: block
            .uncles
            .iter()
            .map(|u| ckb_jsonrpc_types::UncleBlock {
                header: u.header.inner.clone(),
                proposals: u.proposals.clone(),
            })
            .collect(),
        transactions: block
            .transactions
            .iter()
            .map(|t| t.inner.clone())
            .collect(),
        proposals: block.proposals.clone(),
        extension: block.extension.clone(),
    };
    let packed_block: packed::Block = raw_block.into();
    let core_block = packed_block.into_view();
    core_block
        .data()
        .serialized_size_without_uncle_proposals() as i64
}

/// Parsed cellbase witness[0] (`lock` + `message`), matching `CkbUtils.parse_cellbase_witness`.
#[derive(Debug, Clone)]
pub struct CellbaseWitnessInfo {
    pub lock_script: ParsedScript,
    pub miner_address: String,
    pub miner_lock_hash: String,
    pub miner_message: String,
}

pub fn parse_cellbase_witness(witness_bytes: &[u8], is_mainnet: bool) -> Option<CellbaseWitnessInfo> {
    if witness_bytes.is_empty() {
        return None;
    }
    let cw = packed::CellbaseWitness::from_slice(witness_bytes).ok()?;
    let lock_packed = cw.lock();
    let lock_json: Script = lock_packed.into();
    let parsed = parse_script(&lock_json);
    let code_hash_arr: [u8; 32] = parsed.code_hash_bytes.as_slice().try_into().ok()?;
    let miner_address = ckb2021_address(
        &code_hash_arr,
        hash_type_byte(&lock_json.hash_type),
        lock_json.args.as_bytes(),
        is_mainnet,
    );
    let miner_lock_hash = parsed.script_hash_hex.clone();
    let msg_bytes = cw.message().raw_data();
    let miner_message = format!("0x{}", hex::encode(&msg_bytes));
    Some(CellbaseWitnessInfo {
        lock_script: parsed,
        miner_address,
        miner_lock_hash,
        miner_message,
    })
}

/// Extract CKB node version from cellbase witness[0] raw bytes matching Ruby `/\d\.\d+\.\d/`.
pub fn parse_ckb_node_version(witness_bytes: &[u8]) -> Option<String> {
    // Find first pattern: ASCII digit, '.', 1+ ASCII digits, '.', ASCII digit
    let b = witness_bytes;
    let n = b.len();
    for i in 0..n {
        if !b[i].is_ascii_digit() {
            continue;
        }
        if i + 4 >= n || b[i + 1] != b'.' || !b[i + 2].is_ascii_digit() {
            continue;
        }
        let mut j = i + 2;
        while j < n && b[j].is_ascii_digit() {
            j += 1;
        }
        if j + 1 < n && b[j] == b'.' && b[j + 1].is_ascii_digit() {
            return String::from_utf8(b[i..=j + 1].to_vec()).ok();
        }
    }
    None
}

/// Decode CKB Molecule `OutPointVec` from a `dep_group` cell's binary data.
/// Returns `Vec<(tx_hash_32bytes, tx_hash_hex, index)>`.
pub fn parse_dep_group_out_points(data: &[u8]) -> Vec<(Vec<u8>, String, i32)> {
    if data.len() < 4 {
        return Vec::new();
    }
    let count = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
    let mut out = Vec::with_capacity(count.min(256));
    for i in 0..count {
        let start = 4 + i * 36;
        if start + 36 > data.len() {
            break;
        }
        let tx_hash_bytes = data[start..start + 32].to_vec();
        let tx_hash_hex = format!("0x{}", hex::encode(&tx_hash_bytes));
        let idx = u32::from_le_bytes([
            data[start + 32],
            data[start + 33],
            data[start + 34],
            data[start + 35],
        ]) as i32;
        out.push((tx_hash_bytes, tx_hash_hex, idx));
    }
    out
}

// ---------------------------------------------------------------------------
// Token / UDT / Omiga / Spore / mNFT / NRC-721 binary parsers
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OmigaInscriptionInfoData {
    pub decimal: u8,
    pub name: Option<String>,
    pub symbol: Option<String>,
    pub udt_hash: String,
    pub expected_supply: u128,
    pub mint_limit: u128,
    pub mint_status: i32,
}

/// Parse `omiga_inscription_info` output data matching `CkbUtils.parse_omiga_inscription_info`.
pub fn parse_omiga_inscription_info(data: &[u8]) -> Option<OmigaInscriptionInfoData> {
    if data.len() < 2 {
        return None;
    }
    let decimal = data[0];
    let name_len = data[1] as usize;
    let mut pos = 2;
    if pos + name_len + 1 > data.len() {
        return None;
    }
    let name = if name_len == 0 {
        None
    } else {
        Some(sanitize_bytes(&data[pos..pos + name_len]))
    };
    pos += name_len;

    let symbol_len = data[pos] as usize;
    pos += 1;
    if pos + symbol_len + 32 + 16 + 16 + 1 > data.len() {
        return None;
    }
    let symbol = if symbol_len == 0 {
        None
    } else {
        Some(sanitize_bytes(&data[pos..pos + symbol_len]))
    };
    pos += symbol_len;

    let udt_hash = format!("0x{}", hex::encode(&data[pos..pos + 32]));
    pos += 32;

    let expected_supply = u128::from_le_bytes(data[pos..pos + 16].try_into().ok()?);
    pos += 16;

    let mint_limit = u128::from_le_bytes(data[pos..pos + 16].try_into().ok()?);
    pos += 16;

    let mint_status = data[pos] as i32;

    Some(OmigaInscriptionInfoData {
        decimal,
        name,
        symbol,
        udt_hash,
        expected_supply,
        mint_limit,
        mint_status,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueCellData {
    pub decimal: i32,
    pub name: String,
    pub symbol: String,
}

/// Parse `unique_cell` output data matching `CkbUtils.parse_unique_cell`.
pub fn parse_unique_cell(data: &[u8]) -> Option<UniqueCellData> {
    if data.len() < 2 {
        return None;
    }
    let decimal = data[0] as i32;
    let name_len = data[1] as usize;
    let mut pos = 2;
    if pos + name_len + 1 > data.len() {
        return None;
    }
    let name = sanitize_bytes(&data[pos..pos + name_len]);
    pos += name_len;
    let symbol_len = data[pos] as usize;
    pos += 1;
    if pos + symbol_len > data.len() {
        return None;
    }
    let symbol = sanitize_bytes(&data[pos..pos + symbol_len]);
    Some(UniqueCellData {
        decimal,
        name,
        symbol,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenClassData {
    pub version: u8,
    pub total: u32,
    pub issued: u32,
    pub configure: u8,
    pub name: String,
    pub description: String,
    pub renderer: String,
}

/// Parse `m_nft_class` output data matching `CkbUtils.parse_token_class_data`.
pub fn parse_token_class_data(data: &[u8]) -> Option<TokenClassData> {
    if data.len() < 12 {
        return None;
    }
    let version = data[0];
    let total = u32::from_be_bytes(data[1..5].try_into().ok()?);
    let issued = u32::from_be_bytes(data[5..9].try_into().ok()?);
    let configure = data[9];
    let name_size = u16::from_be_bytes(data[10..12].try_into().ok()?) as usize;
    let mut pos = 12;
    if pos + name_size + 2 > data.len() {
        return None;
    }
    let name = sanitize_bytes(&data[pos..pos + name_size]);
    pos += name_size;

    let desc_size = u16::from_be_bytes(data[pos..pos + 2].try_into().ok()?) as usize;
    pos += 2;
    if pos + desc_size + 2 > data.len() {
        return None;
    }
    let description = sanitize_bytes(&data[pos..pos + desc_size]);
    pos += desc_size;

    let renderer_size = u16::from_be_bytes(data[pos..pos + 2].try_into().ok()?) as usize;
    pos += 2;
    let renderer_end = (pos + renderer_size).min(data.len());
    let renderer = sanitize_bytes(&data[pos..renderer_end]);

    Some(TokenClassData {
        version,
        total,
        issued,
        configure,
        name,
        description,
        renderer,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Nrc721FactoryData {
    pub name: String,
    pub symbol: String,
    pub base_token_uri: String,
    pub extra_data: String,
}

/// Parse `nrc_721_factory` output data matching `CkbUtils.parse_nrc_721_factory_data`.
pub fn parse_nrc_721_factory_data(data: &[u8], header_prefix_hex: &str) -> Option<Nrc721FactoryData> {
    let prefix = hex::decode(header_prefix_hex.trim_start_matches("0x")).ok()?;
    let rest = data.strip_prefix(prefix.as_slice())?;
    if rest.len() < 2 {
        return None;
    }
    let name_len = u16::from_be_bytes(rest[0..2].try_into().ok()?) as usize;
    let mut pos = 2;
    if pos + name_len + 2 > rest.len() {
        return None;
    }
    let name = sanitize_bytes(&rest[pos..pos + name_len]);
    pos += name_len;

    let symbol_len = u16::from_be_bytes(rest[pos..pos + 2].try_into().ok()?) as usize;
    pos += 2;
    if pos + symbol_len + 2 > rest.len() {
        return None;
    }
    let symbol = sanitize_bytes(&rest[pos..pos + symbol_len]);
    pos += symbol_len;

    let uri_len = u16::from_be_bytes(rest[pos..pos + 2].try_into().ok()?) as usize;
    pos += 2;
    if pos + uri_len > rest.len() {
        return None;
    }
    let base_token_uri = sanitize_bytes(&rest[pos..pos + uri_len]);
    pos += uri_len;

    let extra_data = hex::encode(&rest[pos..]);
    Some(Nrc721FactoryData {
        name,
        symbol,
        base_token_uri,
        extra_data,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Nrc721ArgsData {
    pub code_hash: String,
    pub hash_type: String,
    pub args: String,
    pub token_id_hex: String,
}

/// Parse `nrc_721_token` `type_script.args` matching `CkbUtils.parse_nrc_721_args`.
pub fn parse_nrc_721_args(args_hex: &str) -> Option<Nrc721ArgsData> {
    let raw = args_hex.strip_prefix("0x").unwrap_or(args_hex);
    if raw.len() < 130 {
        return None;
    }
    let code_hash = format!("0x{}", &raw[0..64]);
    let hash_type = if &raw[64..66] == "01" { "type" } else { "data" }.to_string();
    let args = format!("0x{}", &raw[66..130]);
    let token_id_hex = raw[130..].to_string();
    Some(Nrc721ArgsData {
        code_hash,
        hash_type,
        args,
        token_id_hex,
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SporeClusterData {
    pub name: Option<String>,
    pub description: Option<String>,
}

/// Parse Molecule `ClusterData` table matching `CkbUtils.parse_spore_cluster_data`.
pub fn parse_spore_cluster_data(data: &[u8]) -> Option<SporeClusterData> {
    if data.len() < 12 {
        return None;
    }
    let name_off = u32::from_le_bytes(data[4..8].try_into().ok()?) as usize;
    let desc_off = u32::from_le_bytes(data[8..12].try_into().ok()?) as usize;
    if name_off + 4 > desc_off || desc_off + 4 > data.len() {
        return None;
    }
    let mut name = sanitize_bytes(&data[name_off + 4..desc_off]);
    if name.chars().count() > 100 {
        let truncated: String = name.chars().take(97).collect();
        name = format!("{truncated}...");
    }
    let description = sanitize_bytes(&data[desc_off + 4..]);
    Some(SporeClusterData {
        name: Some(name),
        description: Some(description),
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SporeCellData {
    pub content_type: Option<String>,
    pub content_hex: Option<String>,
    pub cluster_id: Option<String>,
}

/// Parse Molecule `SporeData` table matching `CkbUtils.parse_spore_cell_data`.
pub fn parse_spore_cell_data(data: &[u8]) -> Option<SporeCellData> {
    if data.len() < 16 {
        return None;
    }
    let ct_off = u32::from_le_bytes(data[4..8].try_into().ok()?) as usize;
    let content_off = u32::from_le_bytes(data[8..12].try_into().ok()?) as usize;
    let cluster_off = u32::from_le_bytes(data[12..16].try_into().ok()?) as usize;
    if ct_off + 4 > content_off || content_off + 4 > cluster_off || cluster_off > data.len() {
        return None;
    }
    let content_type = sanitize_bytes(&data[ct_off + 4..content_off]);
    let content_hex = hex::encode(&data[content_off + 4..cluster_off]);
    let cluster_id = if cluster_off + 4 <= data.len() {
        let cid_bytes = &data[cluster_off + 4..];
        if cid_bytes.is_empty() {
            None
        } else {
            Some(format!("0x{}", hex::encode(cid_bytes)))
        }
    } else {
        None
    };
    Some(SporeCellData {
        content_type: Some(content_type),
        content_hex: Some(content_hex),
        cluster_id,
    })
}

/// Convert arbitrary-length big-endian hex string (optional `0x` prefix) to decimal `BigDecimal`.
pub fn hex_to_bigdecimal(hex_str: &str) -> Option<BigDecimal> {
    let raw = hex_str.trim_start_matches("0x");
    if raw.is_empty() {
        return Some(BigDecimal::from(0u8));
    }
    let padded = if raw.len() % 2 == 1 {
        format!("0{raw}")
    } else {
        raw.to_string()
    };
    let bytes = hex::decode(&padded).ok()?;
    let mut acc = BigDecimal::from(0u8);
    let base = BigDecimal::from(256u16);
    for b in bytes {
        acc = acc * &base + BigDecimal::from(b);
    }
    Some(acc)
}

/// Compute `xudt_tags.tags` matching `XudtTagWorker#mark_tags`.
pub fn compute_xudt_tags(
    symbol: Option<&str>,
    args: &str,
    issuer_address: Option<&str>,
    is_xudt: bool,
    cfg: &Config,
) -> Vec<String> {
    let sym = symbol.unwrap_or("");
    let sym_present = !sym.trim().is_empty();
    let mut tags: Vec<String> = if sym_present && !sym.is_ascii() {
        vec!["invalid".to_string()]
    } else if sym_present && !is_valid_xudt_symbol_visible(sym) {
        vec!["suspicious".to_string()]
    } else if sym_present && sym.len() > 60 {
        vec!["out-of-length-range".to_string()]
    } else if args.len() == 74 {
        vec!["utility".to_string()]
    } else if let Some((code_hash, hash_type)) = issuer_address.and_then(decode_addr_code_and_type)
    {
        if code_hash == cfg.single_use_lock_code_hash && hash_type == "data1" {
            vec!["supply-limited".to_string()]
        } else if cfg.rgbpp_code_hash.iter().any(|h| h == &code_hash) {
            vec![
                "rgb++".to_string(),
                "layer-1-asset".to_string(),
                "supply-limited".to_string(),
            ]
        } else {
            vec![
                "rgb++".to_string(),
                "layer-2-asset".to_string(),
                "supply-unlimited".to_string(),
            ]
        }
    } else {
        vec![
            "rgb++".to_string(),
            "layer-2-asset".to_string(),
            "supply-unlimited".to_string(),
        ]
    };

    if is_xudt && !tags.iter().any(|t| t == "rgb++") {
        tags.push("rgb++".to_string());
    }
    tags
}

/// Match Ruby `/^[\x21-\x7E]+(?:\s[\x21-\x7E]+)?$/`.
fn is_valid_xudt_symbol_visible(s: &str) -> bool {
    let mut parts = s.split(|c: char| c.is_ascii_whitespace());
    let Some(first) = parts.next() else {
        return false;
    };
    if first.is_empty() || !first.bytes().all(|b| (0x21..=0x7E).contains(&b)) {
        return false;
    }
    match parts.next() {
        None => true,
        Some(second) => {
            !second.is_empty()
                && second.bytes().all(|b| (0x21..=0x7E).contains(&b))
                && parts.next().is_none()
        }
    }
}

/// Compute `token_collections.tags` matching `TokenCollectionTagWorker#mark_tags`.
pub fn compute_token_collection_tags(
    name: &str,
    creator_address: Option<&str>,
    cfg: &Config,
) -> Vec<String> {
    let is_cjk_only = !name.is_empty() && name.chars().all(|c| ('\u{4E00}'..='\u{9FFF}').contains(&c));
    if !name.is_ascii() && !is_cjk_only {
        return vec!["invalid".to_string()];
    }
    if !is_valid_collection_name_visible(name) {
        return vec!["suspicious".to_string()];
    }
    if name.chars().count() > 60 {
        return vec!["out-of-length-range".to_string()];
    }
    if let Some((code_hash, hash_type)) = creator_address.and_then(decode_addr_code_and_type) {
        if code_hash == cfg.single_use_lock_code_hash && hash_type == "data1" {
            return vec!["supply-limited".to_string()];
        }
        if cfg.rgbpp_code_hash.iter().any(|h| h == &code_hash) {
            return vec!["rgb++".to_string(), "layer-1-asset".to_string()];
        }
    }
    vec!["rgb++".to_string(), "layer-2-asset".to_string()]
}

/// Match Ruby `/^[\x21-\x7E\u4E00-\u9FFF]+(?:\s[\x21-\x7E\u4E00-\u9FFF]+)*$/`.
fn is_valid_collection_name_visible(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    let is_word_char = |c: char| {
        ('\x21'..='\x7E').contains(&c) || ('\u{4E00}'..='\u{9FFF}').contains(&c)
    };
    let mut prev_was_space = true; // disallow leading whitespace
    for c in s.chars() {
        if is_word_char(c) {
            prev_was_space = false;
        } else if c.is_ascii_whitespace() {
            if prev_was_space {
                return false;
            }
            prev_was_space = true;
        } else {
            return false;
        }
    }
    !prev_was_space // disallow trailing whitespace
}

fn decode_addr_code_and_type(addr: &str) -> Option<(String, String)> {
    let hrp = addr.split_once('1').map(|(h, _)| h).unwrap_or("ckb");
    let payload = bech32_decode(addr)?;
    let (code_hash, hash_type, _args) = payload_script_for_hrp(hrp, &payload)?;
    let ht = match hash_type {
        0 => "data",
        1 => "type",
        2 => "data1",
        4 => "data2",
        _ => "type",
    };
    Some((format!("0x{}", hex::encode(code_hash)), ht.to_string()))
}

pub fn script_hash_type_from_str(s: &str) -> ScriptHashType {
    match s {
        "data" => ScriptHashType::Data,
        "data1" => ScriptHashType::Data1,
        "data2" => ScriptHashType::Data2,
        _ => ScriptHashType::Type,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encodes_ckb_array_hash_like_rails() {
        let empty: Vec<&[u8]> = vec![];
        assert_eq!(encode_ckb_array_hash(&empty), None);
        assert_eq!(encode_ckb_proposals(&empty), None);

        let h1 = [0xabu8; 32];
        let h2 = [0xcdu8; 32];
        let enc = encode_ckb_array_hash(&[&h1, &h2]).unwrap();
        assert_eq!(enc.len(), 2 + 64);
        assert_eq!(&enc[0..2], &[2u8, 0u8]);
        assert_eq!(&enc[2..34], &h1);
        assert_eq!(&enc[34..66], &h2);

        // Proposals: 10-byte ProposalShortId right-padded with 22 zero bytes to 32 bytes each
        let p1 = [0x11u8; 10];
        let p2 = [0x22u8; 10];
        let penc = encode_ckb_proposals(&[&p1, &p2]).unwrap();
        assert_eq!(penc.len(), 2 + 64);
        assert_eq!(&penc[0..2], &[2u8, 0u8]);
        assert_eq!(&penc[2..12], &p1);
        assert_eq!(&penc[12..34], &[0u8; 22]);
        assert_eq!(&penc[34..44], &p2);
        assert_eq!(&penc[44..66], &[0u8; 22]);
    }

    #[test]
    fn parses_epoch_and_dao_and_interest() {
        // Epoch 0x0007_0800_2900_0001 => length=1800, index=41, number=1
        assert_eq!(parse_epoch_u64(0x0007_0800_2900_0001), (1, 41, 1800));

        // DAO compensation: capacity=1000 CKB, occupied=102 CKB => comp_cap=898 CKB
        // deposit_ar=10^16, withdraw_ar=1.05 * 10^16 => 5% of 898 CKB = 44.9 CKB
        let interest = calc_dao_interest(
            100_000_000_000,
            10_200_000_000,
            10_000_000_000_000_000,
            10_500_000_000_000_000,
        );
        assert_eq!(interest, 4_490_000_000);
    }

    #[test]
    fn computes_compact_to_difficulty_exact() {
        // Dev chain compact_target 0x20010000 -> exp=32, mant=0x010000 -> target = 0x010000 << (8*29) = 2^248
        // difficulty = 2^256 / 2^248 = 256
        assert_eq!(compact_to_difficulty(0x2001_0000), BigDecimal::from(256u32));
        // compact_target 0x1e010000 -> target = 2^232 -> difficulty = 2^24 = 16777216
        assert_eq!(
            compact_to_difficulty(0x1e01_0000),
            BigDecimal::from(16_777_216u32)
        );
        // Non-power-of-2 compact_target where exact quotient has fractional part > 0.5:
        // 0x2001_0003 => mant=0x010003 = 65539, target = 65539 * 2^232
        // 2^256 / target = 2^24 / 65539 = 16777216 / 65539 = 255.98828...
        // Floor division MUST yield 255 (HalfEven rounding would wrongly yield 256!).
        assert_eq!(compact_to_difficulty(0x2001_0003), BigDecimal::from(255u32));
    }

    #[test]
    fn sanitizes_bytes_and_decodes_hex_bytea_safely() {
        // Invalid UTF-8 bytes (0xff, 0xfe) stripped without U+FFFD, control chars & zero-width space removed, trimmed
        let raw = b" \x00\x07Hello\xff\xfe\xe2\x80\x8bWorld\x1f \n";
        assert_eq!(sanitize_bytes(raw), "HelloWorld");
        assert_eq!(sanitize_string(" \u{FFFD}Hi\u{2028}\u{2029}\u{200B}\0 "), "Hi");

        // 66-byte ASCII "0x..." decoded as-is
        let ascii66 = format!("0x{}", "ab".repeat(32));
        assert_eq!(decode_hex_bytea(ascii66.as_bytes()), ascii66);

        // Raw 32-byte hash starting with 0x30 0x78 ("0x") MUST NOT be misdecoded as ASCII!
        let mut raw32 = [0x11u8; 32];
        raw32[0] = b'0';
        raw32[1] = b'x';
        assert_eq!(decode_hex_bytea(&raw32), format!("0x{}", hex::encode(raw32)));

        // Whitespace-only symbol must be treated as blank (not "suspicious") in compute_xudt_tags
        let cfg = Config::default();
        let args74 = format!("0x{}", "aa".repeat(36)); // 74 chars -> "utility"
        let tags = compute_xudt_tags(Some("   "), &args74, None, true, &cfg);
        assert_eq!(tags, vec!["utility".to_string(), "rgb++".to_string()]);
    }

    #[test]
    fn parses_ckb_node_version_from_witness() {
        assert_eq!(
            parse_ckb_node_version(b"\x00\x11ckb/0.119.0-rc1").as_deref(),
            Some("0.119.0")
        );
        assert_eq!(parse_ckb_node_version(b"no version here"), None);
    }

    #[test]
    fn parses_omiga_inscription_info_and_unique_cell() {
        let mut buf = Vec::new();
        buf.push(8u8); // decimal
        buf.push(4u8); // name_len
        buf.extend_from_slice(b"CKBI");
        buf.push(3u8); // symbol_len
        buf.extend_from_slice(b"INS");
        buf.extend_from_slice(&[0x11u8; 32]); // udt_hash
        buf.extend_from_slice(&21_000_000u128.to_le_bytes()); // expected_supply
        buf.extend_from_slice(&1_000u128.to_le_bytes()); // mint_limit
        buf.push(0u8); // minting

        let parsed = parse_omiga_inscription_info(&buf).unwrap();
        assert_eq!(parsed.decimal, 8);
        assert_eq!(parsed.name.as_deref(), Some("CKBI"));
        assert_eq!(parsed.symbol.as_deref(), Some("INS"));
        assert_eq!(parsed.expected_supply, 21_000_000);
        assert_eq!(parsed.mint_limit, 1_000);
        assert_eq!(parsed.mint_status, 0);

        let unique_buf = [8u8, 4u8, b'T', b'e', b's', b't', 3u8, b'T', b'S', b'T'];
        let u = parse_unique_cell(&unique_buf).unwrap();
        assert_eq!(u.decimal, 8);
        assert_eq!(u.name, "Test");
        assert_eq!(u.symbol, "TST");
    }

    #[test]
    fn computes_xudt_and_collection_tags() {
        let cfg = Config {
            net_mode: "mainnet".into(),
            ..Default::default()
        };
        assert_eq!(
            compute_xudt_tags(Some("USDI"), "0x1234", None, true, &cfg),
            vec!["rgb++", "layer-2-asset", "supply-unlimited"]
        );
        assert_eq!(
            compute_xudt_tags(Some("中文"), "0x1234", None, true, &cfg),
            vec!["invalid", "rgb++"]
        );
        assert_eq!(
            compute_token_collection_tags("Spore Club", None, &cfg),
            vec!["rgb++", "layer-2-asset"]
        );
        assert_eq!(
            compute_token_collection_tags("中文名字", None, &cfg),
            vec!["rgb++", "layer-2-asset"]
        );
        assert_eq!(
            compute_token_collection_tags("Mixed中文", None, &cfg),
            vec!["invalid"]
        );
    }
}
