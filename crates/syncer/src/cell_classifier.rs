use ckb_explorer_core::Config;
use std::collections::HashSet;

/// Integer values matching `CellOutput.cell_types` / `CellInput.cell_types` in Rails.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum CellType {
    Normal = 0,
    NervosDaoDeposit = 1,
    NervosDaoWithdrawing = 2,
    Udt = 3,
    MNftIssuer = 4,
    MNftClass = 5,
    MNftToken = 6,
    Nrc721Token = 7,
    Nrc721Factory = 8,
    CotaRegistry = 9,
    CotaRegular = 10,
    SporeCluster = 11,
    SporeCell = 12,
    OmigaInscriptionInfo = 13,
    OmigaInscription = 14,
    Xudt = 15,
    UniqueCell = 16,
    XudtCompatible = 17,
    DidCell = 18,
    StableppPool = 19,
    Ssri = 20,
}

impl CellType {
    pub fn as_i32(self) -> i32 {
        self as i32
    }

    pub fn from_i32(v: i32) -> Self {
        match v {
            1 => Self::NervosDaoDeposit,
            2 => Self::NervosDaoWithdrawing,
            3 => Self::Udt,
            4 => Self::MNftIssuer,
            5 => Self::MNftClass,
            6 => Self::MNftToken,
            7 => Self::Nrc721Token,
            8 => Self::Nrc721Factory,
            9 => Self::CotaRegistry,
            10 => Self::CotaRegular,
            11 => Self::SporeCluster,
            12 => Self::SporeCell,
            13 => Self::OmigaInscriptionInfo,
            14 => Self::OmigaInscription,
            15 => Self::Xudt,
            16 => Self::UniqueCell,
            17 => Self::XudtCompatible,
            18 => Self::DidCell,
            19 => Self::StableppPool,
            20 => Self::Ssri,
            _ => Self::Normal,
        }
    }

    /// Map `CellType` to `udts.udt_type` / `udt_accounts.udt_type` integer enum.
    pub fn udt_type_i32(self) -> Option<i32> {
        match self {
            Self::Udt => Some(0),                  // sudt
            Self::MNftToken => Some(1),            // m_nft_token
            Self::Nrc721Token => Some(2),          // nrc_721_token
            Self::SporeCell => Some(3),            // spore_cell
            Self::OmigaInscription => Some(4),     // omiga_inscription
            Self::OmigaInscriptionInfo => Some(4), // omiga_inscription (info creates udts row)
            Self::Xudt => Some(5),                 // xudt
            Self::XudtCompatible => Some(6),       // xudt_compatible
            Self::DidCell => Some(7),              // did_cell
            Self::Ssri => Some(8),                 // ssri
            _ => None,
        }
    }

    /// Cell types that participate in `udt_accounts` tracking (`UDT_CELL_TYPES` in Ruby).
    pub fn is_udt_account_type(self) -> bool {
        matches!(
            self,
            Self::Udt
                | Self::MNftToken
                | Self::Nrc721Token
                | Self::SporeCell
                | Self::DidCell
                | Self::OmigaInscription
                | Self::Xudt
                | Self::XudtCompatible
        )
    }

    /// Cell types that represent NFTs (`NFT_UDT_TYPES` in Ruby).
    pub fn is_nft_type(self) -> bool {
        matches!(
            self,
            Self::MNftToken | Self::Nrc721Token | Self::SporeCell | Self::DidCell
        )
    }

    /// Cell types that represent fungible UDTs synced by blocksyncer.
    pub fn is_fungible_udt_type(self) -> bool {
        matches!(
            self,
            Self::Udt | Self::OmigaInscription | Self::Xudt | Self::XudtCompatible
        )
    }

    /// Cell types that create `udts` rows during block ingestion.
    pub fn creates_udt_row(self) -> bool {
        self.is_udt_account_type() || matches!(self, Self::OmigaInscriptionInfo)
    }

    /// Cell types that populate `udt_transactions`, `address_udt_transactions`, and tx `tags` on outputs.
    pub fn output_tx_tag(self) -> Option<&'static str> {
        match self {
            Self::NervosDaoDeposit | Self::NervosDaoWithdrawing => Some("dao"),
            Self::Udt => Some("udt"),
            Self::Ssri => Some("ssri"),
            Self::OmigaInscription => Some("omiga_inscription"),
            Self::Xudt => Some("xudt"),
            Self::XudtCompatible => Some("xudt_compatible"),
            _ => None,
        }
    }

    /// Cell types that populate `ckb_transactions.tags` on inputs (legacy includes `nrc_721_token`).
    pub fn input_tx_tag(self) -> Option<&'static str> {
        match self {
            Self::NervosDaoWithdrawing => Some("dao"),
            Self::Udt => Some("udt"),
            Self::Ssri => Some("ssri"),
            Self::OmigaInscription => Some("omiga_inscription"),
            Self::Xudt => Some("xudt"),
            Self::XudtCompatible => Some("xudt_compatible"),
            Self::Nrc721Token => Some("nrc_721_token"),
            _ => None,
        }
    }
}

/// Minimum byte length of an sUDT cell's data (uint128 LE = 16 bytes).
const MIN_SUDT_AMOUNT_BYTESIZE: usize = 16;

/// Runtime lookup context for `classify_cell_type` (matches `CkbUtils.cell_type`).
#[derive(Debug, Clone)]
pub struct CellClassifier {
    cfg: Config,
    /// `(code_hash, hash_type)` pairs registered in `ssri_contracts` as UDT contracts.
    ssri_udt_code_hashes: HashSet<(String, String)>,
}

impl CellClassifier {
    pub fn new(cfg: Config) -> Self {
        Self {
            cfg,
            ssri_udt_code_hashes: HashSet::new(),
        }
    }

    pub fn set_ssri_udt_code_hashes(&mut self, pairs: HashSet<(String, String)>) {
        self.ssri_udt_code_hashes = pairs;
    }

    pub fn is_mainnet(&self) -> bool {
        self.cfg.net_mode == "mainnet"
    }

    /// Classify a cell output's `cell_type`, mirroring `CkbUtils.cell_type`.
    /// `is_omiga_inscription` is called lazily only for xUDT code_hash/data_hash cells
    /// to check whether `omiga_inscription_infos` contains `type_script_hash`.
    pub fn classify<F>(
        &self,
        type_code_hash: Option<&str>,
        type_hash_type: Option<&str>,
        type_script_hash: Option<&str>,
        output_data_hex: &str,
        output_data_bytes: &[u8],
        is_omiga_inscription: F,
    ) -> CellType
    where
        F: FnOnce(&str) -> bool,
    {
        let (Some(code_hash), Some(hash_type)) = (type_code_hash, type_hash_type) else {
            return CellType::Normal;
        };

        if !self.cfg.nrc_721_token_output_data_header.is_empty()
            && output_data_hex.starts_with(&self.cfg.nrc_721_token_output_data_header)
        {
            return CellType::Nrc721Token;
        }
        if !self.cfg.nrc_721_factory_output_data_header.is_empty()
            && output_data_hex.starts_with(&self.cfg.nrc_721_factory_output_data_header)
        {
            return CellType::Nrc721Factory;
        }

        if hash_type == "type"
            && (code_hash == self.cfg.dao_code_hash || code_hash == self.cfg.dao_type_hash)
        {
            return if output_data_bytes == [0u8; 8] {
                CellType::NervosDaoDeposit
            } else {
                CellType::NervosDaoWithdrawing
            };
        }

        if hash_type == "type"
            && ((!self.cfg.sudt_cell_type_hash.is_empty()
                && code_hash == self.cfg.sudt_cell_type_hash)
                || (!self.cfg.sudt1_cell_type_hash.is_empty()
                    && code_hash == self.cfg.sudt1_cell_type_hash))
        {
            return if output_data_bytes.len() >= MIN_SUDT_AMOUNT_BYTESIZE {
                CellType::Udt
            } else {
                CellType::Normal
            };
        }

        if hash_type == "type" && code_hash == self.cfg.issuer_script_code_hash {
            return CellType::MNftIssuer;
        }
        if hash_type == "type" && code_hash == self.cfg.token_class_script_code_hash {
            return CellType::MNftClass;
        }
        if hash_type == "type" && code_hash == self.cfg.token_script_code_hash {
            return CellType::MNftToken;
        }
        if hash_type == "type" && code_hash == self.cfg.cota_registry_code_hash {
            return CellType::CotaRegistry;
        }
        if hash_type == "type" && code_hash == self.cfg.cota_regular_code_hash {
            return CellType::CotaRegular;
        }
        if hash_type == "data1"
            && self
                .cfg
                .spore_cluster_code_hashes
                .iter()
                .any(|h| h == code_hash)
        {
            return CellType::SporeCluster;
        }
        if hash_type == "data1"
            && self
                .cfg
                .spore_cell_code_hashes
                .iter()
                .any(|h| h == code_hash)
        {
            return CellType::SporeCell;
        }
        if hash_type == "type" && code_hash == self.cfg.did_cell_code_hash {
            return CellType::DidCell;
        }
        if hash_type == "type" && code_hash == self.cfg.omiga_inscription_info_code_hash {
            return CellType::OmigaInscriptionInfo;
        }
        if hash_type == "type"
            && self
                .cfg
                .xudt_compatible_code_hashes
                .iter()
                .any(|h| h == code_hash)
        {
            return CellType::XudtCompatible;
        }

        let is_xudt_script = (hash_type == "type"
            && self.cfg.xudt_code_hash.as_deref() == Some(code_hash))
            || (hash_type == "data1"
                && !self.cfg.xudt_data_hash.is_empty()
                && code_hash == self.cfg.xudt_data_hash);
        if is_xudt_script {
            if let Some(th) = type_script_hash {
                if is_omiga_inscription(th) {
                    return CellType::OmigaInscription;
                }
            }
            return CellType::Xudt;
        }

        if hash_type == "data1" && code_hash == self.cfg.unique_cell_code_hash {
            return CellType::UniqueCell;
        }
        if hash_type == "type" && self.cfg.stablepp_pool_code_hash.as_deref() == Some(code_hash) {
            return CellType::StableppPool;
        }
        if self
            .ssri_udt_code_hashes
            .contains(&(code_hash.to_string(), hash_type.to_string()))
        {
            return CellType::Ssri;
        }

        CellType::Normal
    }
}

/// Calculate cell minimum occupied capacity in shannons:
/// `(8 + data.len() + lock.bytesize + type.bytesize) * 10^8`
/// where `script.bytesize = 32 (code_hash) + 1 (hash_type) + args.len()`.
/// Matches `CkbUtils.cal_cell_min_capacity`.
pub fn cal_cell_min_capacity(
    lock_args_len: usize,
    type_args_len: Option<usize>,
    data_len: usize,
) -> i64 {
    let lock_bytes = 32 + 1 + lock_args_len;
    let type_bytes = type_args_len.map(|n| 32 + 1 + n).unwrap_or(0);
    let total_bytes = (8 + data_len + lock_bytes + type_bytes) as i64;
    total_bytes * 100_000_000
}

/// Extract `udt_amount` (as decimal string for `numeric(40,0)`) matching
/// `CkbSync::TransactionParser#udt_amount`.
pub fn parse_udt_amount(
    cell_type: CellType,
    output_data_bytes: &[u8],
    type_args_hex: Option<&str>,
) -> Option<String> {
    match cell_type {
        CellType::Udt | CellType::Xudt | CellType::XudtCompatible => {
            if output_data_bytes.is_empty() {
                return None;
            }
            if output_data_bytes.len() < 16 {
                return Some("0".to_string());
            }
            let mut buf = [0u8; 16];
            buf.copy_from_slice(&output_data_bytes[..16]);
            Some(u128::from_le_bytes(buf).to_string())
        }
        CellType::OmigaInscription => {
            if output_data_bytes.is_empty() {
                return Some("0".to_string());
            }
            // Mirrors CkbUtils.parse_omiga_inscription_data: reverse all bytes and interpret big-endian.
            let mut acc = bigdecimal::BigDecimal::from(0u8);
            let base = bigdecimal::BigDecimal::from(256u16);
            for &b in output_data_bytes.iter().rev() {
                acc = acc * &base + bigdecimal::BigDecimal::from(b);
            }
            Some(acc.to_plain_string())
        }
        CellType::MNftToken => {
            let args = type_args_hex?.strip_prefix("0x").unwrap_or(type_args_hex?);
            if args.len() < 8 {
                return None;
            }
            let tail = &args[args.len() - 8..];
            u32::from_str_radix(tail, 16).ok().map(|v| v.to_string())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn calculates_cell_min_capacity_like_ckb_utils() {
        // Standard secp256k1-blake160 lock (20-byte args), no type, empty data:
        // 8 + 0 + (32 + 1 + 20) + 0 = 61 bytes = 61_0000_0000 shannons.
        assert_eq!(cal_cell_min_capacity(20, None, 0), 6_100_000_000);
        // With 16-byte sUDT data + 32-byte type args:
        // 8 + 16 + 53 + 65 = 142 bytes = 142 CKB.
        assert_eq!(cal_cell_min_capacity(20, Some(32), 16), 14_200_000_000);
    }

    #[test]
    fn classifies_dao_sudt_xudt_and_spore_cells() {
        let cfg = Config {
            net_mode: "mainnet".into(),
            ..Default::default()
        };
        let c = CellClassifier::new(cfg.clone());

        assert_eq!(
            c.classify(
                Some(&cfg.dao_type_hash),
                Some("type"),
                None,
                "0x0000000000000000",
                &[0u8; 8],
                |_| false
            ),
            CellType::NervosDaoDeposit
        );
        assert_eq!(
            c.classify(
                Some(&cfg.dao_type_hash),
                Some("type"),
                None,
                "0x0100000000000000",
                &[1, 0, 0, 0, 0, 0, 0, 0],
                |_| false
            ),
            CellType::NervosDaoWithdrawing
        );
        assert_eq!(
            c.classify(
                Some(&cfg.sudt_cell_type_hash),
                Some("type"),
                None,
                "0x01000000000000000000000000000000",
                &[1u8; 16],
                |_| false
            ),
            CellType::Udt
        );
        assert_eq!(
            c.classify(
                Some(&cfg.xudt_data_hash),
                Some("data1"),
                Some("0xabcd"),
                "0x01000000000000000000000000000000",
                &[1u8; 16],
                |_| false
            ),
            CellType::Xudt
        );
        assert_eq!(
            c.classify(
                Some(&cfg.xudt_data_hash),
                Some("data1"),
                Some("0xabcd"),
                "0x01000000000000000000000000000000",
                &[1u8; 16],
                |h| h == "0xabcd"
            ),
            CellType::OmigaInscription
        );
    }

    #[test]
    fn parses_udt_and_mnft_amounts() {
        let mut bytes = [0u8; 16];
        bytes[..8].copy_from_slice(&1_000_000u64.to_le_bytes());
        assert_eq!(
            parse_udt_amount(CellType::Udt, &bytes, None).as_deref(),
            Some("1000000")
        );
        assert_eq!(
            parse_udt_amount(CellType::MNftToken, &[], Some("0x112233440000000a")).as_deref(),
            Some("10")
        );
    }
}
