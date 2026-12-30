use crate::cell_classifier::CellType;
use crate::tx_parser::ParsedScript;
use bigdecimal::BigDecimal;
use std::collections::{HashMap, HashSet};

pub const TX_STATUS_PENDING: i32 = 0;
pub const TX_STATUS_PROPOSED: i32 = 1;
pub const TX_STATUS_COMMITTED: i32 = 2;
pub const TX_STATUS_REJECTED: i32 = 3;

pub const CELL_STATUS_LIVE: i16 = 0;
pub const CELL_STATUS_DEAD: i16 = 1;
pub const CELL_STATUS_PENDING: i16 = 2;
pub const CELL_STATUS_REJECTED: i16 = 3;

pub const MINING_STATUS_MINED: i16 = 0;
pub const MINING_STATUS_REVERTED: i16 = 2;

pub const REWARD_STATUS_PENDING: i32 = 0;
pub const REWARD_STATUS_ISSUED: i32 = 1;

pub const RECEIVED_TX_FEE_PENDING: i32 = 0;
pub const RECEIVED_TX_FEE_CALCULATED: i32 = 1;

pub const DAO_EVENT_DEPOSIT: i16 = 0;
pub const DAO_EVENT_WITHDRAW: i16 = 2;
pub const DAO_EVENT_ISSUE_INTEREST: i16 = 3;

pub const DAO_STATUS_PROCESSED: i16 = 1;
pub const DAO_STATUS_REVERTED: i16 = 2;

pub const TOKEN_ITEM_BURNT: i32 = 0;
pub const TOKEN_ITEM_NORMAL: i32 = 1;

pub const TOKEN_TRANSFER_NORMAL: i32 = 0;
pub const TOKEN_TRANSFER_MINT: i32 = 1;
pub const TOKEN_TRANSFER_DESTRUCTION: i32 = 2;

/// Direction of state projection for symmetric Apply / Revert operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    Forward,
    Backward,
}

impl Direction {
    pub fn sign(self) -> i64 {
        match self {
            Self::Forward => 1,
            Self::Backward => -1,
        }
    }

    pub fn sign_i128(self) -> i128 {
        match self {
            Self::Forward => 1,
            Self::Backward => -1,
        }
    }
}

/// Summary of the current local tip block read from PostgreSQL.
#[derive(Debug, Clone)]
pub struct LocalBlockTip {
    pub id: i64,
    pub number: i64,
    pub block_hash_bytes: Vec<u8>,
    pub block_hash_hex: String,
    pub parent_hash_bytes: Vec<u8>,
    pub parent_hash_hex: String,
    pub timestamp: i64,
    pub epoch: i64,
    pub start_number: i64,
    pub length: i64,
    pub dao: String,
    pub miner_lock_hash: Option<String>,
    pub ckb_transactions_count: i64,
}

/// Symmetric delta applied to an `addresses` row (`+delta` on Apply, `-delta` on Revert).
#[derive(Debug, Clone, Default)]
pub struct AddressDelta {
    pub balance: i128,
    pub balance_occupied: i128,
    pub live_cells_count: i64,
    pub ckb_transactions_count: i64,
    pub dao_deposit: i128,
    pub interest: i128,
    pub mined_blocks_count: i64,
}

impl AddressDelta {
    pub fn is_zero(&self) -> bool {
        self.balance == 0
            && self.balance_occupied == 0
            && self.live_cells_count == 0
            && self.ckb_transactions_count == 0
            && self.dao_deposit == 0
            && self.interest == 0
            && self.mined_blocks_count == 0
    }
}

/// A created cell output inside a block (with assigned DB IDs).
#[derive(Debug, Clone)]
pub struct CreatedCellInfo {
    pub id: i64,
    pub ckb_transaction_id: i64,
    pub tx_index: i32,
    pub tx_hash_bytes: Vec<u8>,
    pub tx_hash_hex: String,
    pub cell_index: i32,
    pub capacity: i64,
    pub occupied_capacity: i64,
    pub cell_type: CellType,
    pub address_id: i64,
    pub address_hash: String,
    pub lock_script_id: i64,
    pub lock_code_hash_hex: String,
    pub lock_hash_type: String,
    pub type_script_id: Option<i64>,
    pub type_hash: Option<String>,
    pub type_script: Option<ParsedScript>,
    pub udt_amount: Option<BigDecimal>,
    pub data_hash_hex: Option<String>,
    pub data_bytes: Option<Vec<u8>>,
    pub block_id: i64,
    pub block_timestamp: i64,
    pub dao: String,
}

/// A consumed (input) cell inside a block, carrying full previous cell fields.
#[derive(Debug, Clone)]
pub struct ConsumedCellInfo {
    pub prev_cell_id: i64,
    pub prev_block_id: i64,
    pub prev_tx_id: i64,
    pub prev_cell_index: i32,
    pub spending_tx_id: i64,
    pub spending_tx_index: i32,
    pub input_index: i32,
    pub capacity: i64,
    pub occupied_capacity: i64,
    pub cell_type: CellType,
    pub address_id: i64,
    pub lock_script_id: i64,
    pub lock_code_hash_hex: String,
    pub lock_hash_type: String,
    pub type_script_id: Option<i64>,
    pub type_hash: Option<String>,
    pub type_code_hash_hex: Option<String>,
    pub type_hash_type: Option<String>,
    pub type_args_hex: Option<String>,
    pub data_hash_hex: Option<String>,
    pub dao: String,
    pub data_bytes: Option<Vec<u8>>,
}

/// Per-block summary returned by `apply_block` / `revert_tip_block` for logging and testing.
#[derive(Debug, Clone)]
pub struct BlockSyncOutcome {
    pub direction: Direction,
    pub block_number: i64,
    pub block_hash: String,
    pub tx_count: usize,
    pub created_cells: usize,
    pub consumed_cells: usize,
}

/// Symmetric contract counter delta (`referring_cells_count`, `total_referring_cells_capacity`, `ckb_transactions_count`).
#[derive(Debug, Clone, Default)]
pub struct ContractCounterDelta {
    pub referring_cells_count: i64,
    pub total_referring_cells_capacity: i128,
    pub ckb_transactions_count: i64,
}

/// Apply an `AddressDelta` map to PostgreSQL in either `Direction::Forward` (`+`) or `Direction::Backward` (`-`).
/// Uses the exact same SQL in both directions so Apply and Revert are mathematically inverse.
pub async fn apply_address_deltas(
    db_tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    deltas: &HashMap<i64, AddressDelta>,
    direction: Direction,
) -> anyhow::Result<()> {
    let sign = direction.sign();
    let sign128 = direction.sign_i128();
    let mut ids: Vec<i64> = deltas.keys().copied().collect();
    ids.sort_unstable();

    for addr_id in ids {
        let d = &deltas[&addr_id];
        if d.is_zero() {
            continue;
        }
        let bal_delta = BigDecimal::from(d.balance * sign128);
        let occ_delta = BigDecimal::from(d.balance_occupied * sign128);
        let live_delta = d.live_cells_count * sign;
        let tx_delta = d.ckb_transactions_count * sign;
        let dao_delta = BigDecimal::from(d.dao_deposit * sign128);
        let int_delta = BigDecimal::from(d.interest * sign128);
        let mined_delta = (d.mined_blocks_count * sign) as i32;

        sqlx::query(
            "UPDATE addresses SET \
                balance = COALESCE(balance, 0) + $2, \
                balance_occupied = COALESCE(balance_occupied, 0) + $3, \
                live_cells_count = COALESCE(live_cells_count, 0) + $4, \
                ckb_transactions_count = COALESCE(ckb_transactions_count, 0) + $5, \
                dao_deposit = COALESCE(dao_deposit, 0) + $6, \
                interest = COALESCE(interest, 0) + $7, \
                mined_blocks_count = COALESCE(mined_blocks_count, 0) + $8, \
                is_depositor = ((COALESCE(dao_deposit, 0) + $6) > 0), \
                updated_at = NOW() \
             WHERE id = $1",
        )
        .bind(addr_id)
        .bind(&bal_delta)
        .bind(&occ_delta)
        .bind(live_delta)
        .bind(tx_delta)
        .bind(&dao_delta)
        .bind(&int_delta)
        .bind(mined_delta)
        .execute(&mut **db_tx)
        .await?;
    }
    Ok(())
}

/// Apply `table_record_counts` delta (`blocks` and `ckb_transactions`) symmetrically.
pub async fn apply_table_record_counts(
    db_tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    normal_tx_count: i64,
    direction: Direction,
) -> anyhow::Result<()> {
    let sign = direction.sign();
    for (table_name, delta) in [
        ("blocks", sign),
        ("ckb_transactions", normal_tx_count * sign),
    ] {
        let updated = sqlx::query(
            "UPDATE table_record_counts \
             SET count = COALESCE(count, 0) + $2, updated_at = NOW() \
             WHERE table_name = $1",
        )
        .bind(table_name)
        .bind(delta)
        .execute(&mut **db_tx)
        .await?;
        if updated.rows_affected() == 0 {
            sqlx::query(
                "INSERT INTO table_record_counts (table_name, count, created_at, updated_at) \
                 VALUES ($1, $2, NOW(), NOW())",
            )
            .bind(table_name)
            .bind(delta.max(0))
            .execute(&mut **db_tx)
            .await?;
        }
    }
    Ok(())
}

/// Apply symmetric counter deltas to `contracts` rows.
pub async fn apply_contract_counter_deltas(
    db_tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    deltas: &HashMap<i64, ContractCounterDelta>,
    direction: Direction,
) -> anyhow::Result<()> {
    let sign = direction.sign();
    let sign128 = direction.sign_i128();
    let mut ids: Vec<i64> = deltas.keys().copied().collect();
    ids.sort_unstable();

    for cid in ids {
        let d = &deltas[&cid];
        if d.referring_cells_count == 0
            && d.total_referring_cells_capacity == 0
            && d.ckb_transactions_count == 0
        {
            continue;
        }
        let ref_cells = BigDecimal::from(d.referring_cells_count * sign);
        let ref_cap = BigDecimal::from(d.total_referring_cells_capacity * sign128);
        let tx_cnt = BigDecimal::from(d.ckb_transactions_count * sign);

        sqlx::query(
            "UPDATE contracts SET \
                referring_cells_count = COALESCE(referring_cells_count, 0) + $2, \
                total_referring_cells_capacity = COALESCE(total_referring_cells_capacity, 0) + $3, \
                ckb_transactions_count = COALESCE(ckb_transactions_count, 0) + $4, \
                updated_at = NOW() \
             WHERE id = $1",
        )
        .bind(cid)
        .bind(&ref_cells)
        .bind(&ref_cap)
        .bind(&tx_cnt)
        .execute(&mut **db_tx)
        .await?;
    }
    Ok(())
}

/// Helper to collect distinct `(address_id, type_hash, cell_type)` keys affected by a block.
pub fn collect_affected_udt_keys(
    created: &[CreatedCellInfo],
    consumed: &[ConsumedCellInfo],
) -> HashSet<(i64, String, i32)> {
    let mut keys = HashSet::new();
    for c in created {
        if c.cell_type.is_udt_account_type() {
            if let Some(th) = &c.type_hash {
                keys.insert((c.address_id, th.clone(), c.cell_type.as_i32()));
            }
        }
    }
    for c in consumed {
        if c.cell_type.is_udt_account_type() {
            if let Some(th) = &c.type_hash {
                keys.insert((c.address_id, th.clone(), c.cell_type.as_i32()));
            }
        }
    }
    keys
}
