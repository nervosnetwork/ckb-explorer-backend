use crate::cell_classifier::{cal_cell_min_capacity, parse_udt_amount, CellClassifier, CellType};
use anyhow::{anyhow, Context, Result};
use ckb_explorer_core::external::ckb2021_address;
use ckb_jsonrpc_types::{DepType, PoolTransactionEntry, Script, ScriptHashType, TransactionView};
use ckb_types::{packed, prelude::*};

pub const SYSTEM_TX_HASH: &str =
    "0x0000000000000000000000000000000000000000000000000000000000000000";

/// Parsed representation of a pending mempool transaction ready for DB import.
#[derive(Debug, Clone)]
pub struct ParsedPendingTx {
    pub tx_hash_hex: String,
    pub tx_hash_bytes: Vec<u8>,
    pub version: i32,
    pub transaction_fee: Option<i64>,
    pub bytes: i64,
    pub cycles: Option<i64>,
    pub live_cell_changes: i32,
    /// Pool entry timestamp (ms), stored in `confirmation_time` for pending txs (matching Ruby).
    pub pool_timestamp_ms: Option<i64>,
    pub inputs: Vec<ParsedCellInput>,
    pub outputs: Vec<ParsedCellOutput>,
    pub witnesses: Vec<ParsedWitness>,
    pub header_deps: Vec<ParsedHeaderDep>,
    pub cell_deps: Vec<ParsedCellDep>,
}

#[derive(Debug, Clone)]
pub struct ParsedScript {
    pub code_hash_bytes: Vec<u8>,
    pub code_hash_hex: String,
    pub hash_type: String,
    pub args_hex: String,
    pub script_hash_hex: String,
}

#[derive(Debug, Clone)]
pub struct ParsedCellInput {
    pub index: i32,
    pub since: u64,
    pub previous_tx_hash_hex: String,
    pub previous_index: i32,
    pub from_cell_base: bool,
}

#[derive(Debug, Clone)]
pub struct ParsedCellOutput {
    pub cell_index: i32,
    pub capacity: i64,
    pub occupied_capacity: i64,
    pub cell_type: CellType,
    pub lock_script: ParsedScript,
    pub address_hash: String,
    pub type_script: Option<ParsedScript>,
    pub udt_amount: Option<String>,
    pub data_size: i32,
    pub data_hash_hex: Option<String>,
    pub data_hash_bytes: Option<Vec<u8>>,
    pub data_bytes: Option<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub struct ParsedWitness {
    pub index: i32,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct ParsedHeaderDep {
    pub index: i32,
    pub header_hash_bytes: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct ParsedCellDep {
    pub dep_type: i32,
    pub out_point_tx_hash_bytes: Vec<u8>,
    pub out_point_tx_hash_hex: String,
    pub out_point_index: i32,
}

pub fn hash_type_str(ht: &ScriptHashType) -> &'static str {
    match ht {
        ScriptHashType::Data => "data",
        ScriptHashType::Type => "type",
        ScriptHashType::Data1 => "data1",
        ScriptHashType::Data2 => "data2",
    }
}

pub fn hash_type_byte(ht: &ScriptHashType) -> u8 {
    match ht {
        ScriptHashType::Data => 0x00,
        ScriptHashType::Type => 0x01,
        ScriptHashType::Data1 => 0x02,
        ScriptHashType::Data2 => 0x04,
    }
}

/// Compute exact CKB Molecule script hash using official `ckb_types::packed::Script`.
pub fn parse_script(s: &Script) -> ParsedScript {
    let packed_script: packed::Script = s.clone().into();
    let script_hash = packed_script.calc_script_hash();
    let code_hash_bytes = s.code_hash.as_bytes().to_vec();
    ParsedScript {
        code_hash_hex: format!("0x{}", hex::encode(&code_hash_bytes)),
        code_hash_bytes,
        hash_type: hash_type_str(&s.hash_type).to_string(),
        args_hex: format!("0x{}", hex::encode(s.args.as_bytes())),
        script_hash_hex: format!("0x{}", hex::encode(script_hash.raw_data())),
    }
}

/// Parse a `PoolTransactionEntry` delivered by CKB's `new_transaction` WebSocket topic.
pub fn parse_pool_tx_entry<F>(
    entry: &PoolTransactionEntry,
    classifier: &CellClassifier,
    mut is_omiga_inscription: F,
) -> Result<ParsedPendingTx>
where
    F: FnMut(&str) -> bool,
{
    let tx: &TransactionView = &entry.transaction;
    let tx_hash_bytes = tx.hash.as_bytes().to_vec();
    let tx_hash_hex = format!("0x{}", hex::encode(&tx_hash_bytes));

    let packed_tx: packed::Transaction = tx.inner.clone().into();
    let fallback_bytes = packed_tx.as_slice().len() as i64 + 4; // serialized_size_in_block
    let size_val = u64::from(entry.size) as i64;
    let bytes = if size_val > 0 {
        size_val
    } else {
        fallback_bytes
    };

    let fee = u64::from(entry.fee) as i64;
    let cycles = u64::from(entry.cycles) as i64;
    let pool_ts = u64::from(entry.timestamp) as i64;
    let version = u32::from(tx.inner.version) as i32;
    let live_cell_changes = tx.inner.outputs.len() as i32 - tx.inner.inputs.len() as i32;

    let inputs = tx
        .inner
        .inputs
        .iter()
        .enumerate()
        .map(|(idx, inp)| {
            let prev_hash_hex = format!("0x{}", hex::encode(inp.previous_output.tx_hash.as_bytes()));
            let from_cell_base = prev_hash_hex == SYSTEM_TX_HASH;
            ParsedCellInput {
                index: idx as i32,
                since: u64::from(inp.since),
                previous_tx_hash_hex: prev_hash_hex,
                previous_index: u32::from(inp.previous_output.index) as i32,
                from_cell_base,
            }
        })
        .collect();

    if tx.inner.outputs.len() != tx.inner.outputs_data.len() {
        return Err(anyhow!(
            "tx {} outputs len ({}) != outputs_data len ({})",
            tx_hash_hex,
            tx.inner.outputs.len(),
            tx.inner.outputs_data.len()
        ));
    }

    let mut outputs = Vec::with_capacity(tx.inner.outputs.len());
    for (idx, (out, data)) in tx
        .inner
        .outputs
        .iter()
        .zip(tx.inner.outputs_data.iter())
        .enumerate()
    {
        let data_bytes = data.as_bytes();
        let data_hex = format!("0x{}", hex::encode(data_bytes));
        let lock_parsed = parse_script(&out.lock);
        let lock_code_arr: [u8; 32] = lock_parsed
            .code_hash_bytes
            .as_slice()
            .try_into()
            .context("invalid lock code_hash length")?;
        let address_hash = ckb2021_address(
            &lock_code_arr,
            hash_type_byte(&out.lock.hash_type),
            out.lock.args.as_bytes(),
            classifier.is_mainnet(),
        );
        let type_parsed = out.type_.as_ref().map(parse_script);
        let cell_type = classifier.classify(
            type_parsed.as_ref().map(|t| t.code_hash_hex.as_str()),
            type_parsed.as_ref().map(|t| t.hash_type.as_str()),
            type_parsed.as_ref().map(|t| t.script_hash_hex.as_str()),
            &data_hex,
            data_bytes,
            |th| is_omiga_inscription(th),
        );
        let occupied_capacity = cal_cell_min_capacity(
            out.lock.args.as_bytes().len(),
            out.type_.as_ref().map(|t| t.args.as_bytes().len()),
            data_bytes.len(),
        );
        let udt_amount = parse_udt_amount(
            cell_type,
            data_bytes,
            type_parsed.as_ref().map(|t| t.args_hex.as_str()),
        );
        let (data_hash_hex, data_hash_bytes, stored_data) = if data_bytes.is_empty() {
            (None, None, None)
        } else {
            let h = blake2b_simd::Params::new()
                .hash_length(32)
                .personal(b"ckb-default-hash")
                .hash(data_bytes);
            let raw = h.as_bytes().to_vec();
            let hex_str = format!("0x{}", hex::encode(&raw));
            (Some(hex_str), Some(raw), Some(data_bytes.to_vec()))
        };

        outputs.push(ParsedCellOutput {
            cell_index: idx as i32,
            capacity: u64::from(out.capacity) as i64,
            occupied_capacity,
            cell_type,
            lock_script: lock_parsed,
            address_hash,
            type_script: type_parsed,
            udt_amount,
            data_size: data_bytes.len() as i32,
            data_hash_hex,
            data_hash_bytes,
            data_bytes: stored_data,
        });
    }

    let witnesses = tx
        .inner
        .witnesses
        .iter()
        .enumerate()
        .map(|(idx, w)| ParsedWitness {
            index: idx as i32,
            data: w.as_bytes().to_vec(),
        })
        .collect();

    let header_deps = tx
        .inner
        .header_deps
        .iter()
        .enumerate()
        .map(|(idx, h)| ParsedHeaderDep {
            index: idx as i32,
            header_hash_bytes: h.as_bytes().to_vec(),
        })
        .collect();

    let cell_deps = tx
        .inner
        .cell_deps
        .iter()
        .map(|cd| {
            let h_bytes = cd.out_point.tx_hash.as_bytes().to_vec();
            ParsedCellDep {
                dep_type: match cd.dep_type {
                    DepType::Code => 0,
                    DepType::DepGroup => 1,
                },
                out_point_tx_hash_hex: format!("0x{}", hex::encode(&h_bytes)),
                out_point_tx_hash_bytes: h_bytes,
                out_point_index: u32::from(cd.out_point.index) as i32,
            }
        })
        .collect();

    Ok(ParsedPendingTx {
        tx_hash_hex,
        tx_hash_bytes,
        version,
        transaction_fee: Some(fee),
        bytes,
        cycles: Some(cycles),
        live_cell_changes,
        pool_timestamp_ms: Some(pool_ts),
        inputs,
        outputs,
        witnesses,
        header_deps,
        cell_deps,
    })
}

/// Payload emitted by CKB's `rejected_transaction` WebSocket topic:
/// `[PoolTransactionEntry, PoolTransactionReject]`.
#[derive(Debug, Clone)]
pub struct RejectedTxEvent {
    pub tx_hash_hex: String,
    pub tx_hash_bytes: Vec<u8>,
    pub reason: String,
}

/// Parse CKB's `rejected_transaction` subscription result JSON string.
/// CKB emits `[PoolTransactionEntry, PoolTransactionReject]` where
/// `PoolTransactionReject` is `{"type": "...", "description": "..."}`.
pub fn parse_rejected_tx_event(raw_json: &str) -> Result<RejectedTxEvent> {
    let val: serde_json::Value =
        serde_json::from_str(raw_json).context("invalid rejected_transaction JSON")?;
    let arr = val
        .as_array()
        .ok_or_else(|| anyhow!("expected JSON array for rejected_transaction"))?;
    if arr.len() < 2 {
        return Err(anyhow!("rejected_transaction array shorter than 2"));
    }
    let tx_hash_hex = arr[0]
        .get("transaction")
        .and_then(|t| t.get("hash"))
        .and_then(|h| h.as_str())
        .ok_or_else(|| anyhow!("missing transaction.hash in rejected_transaction"))?
        .to_string();
    let tx_hash_bytes = hex::decode(tx_hash_hex.trim_start_matches("0x"))
        .context("invalid tx_hash hex in rejected_transaction")?;
    let reason = match &arr[1] {
        serde_json::Value::Object(map) => {
            let kind = map.get("type").and_then(|v| v.as_str()).unwrap_or("");
            let desc = map
                .get("description")
                .and_then(|v| v.as_str())
                .unwrap_or("");
            if !kind.is_empty() && !desc.is_empty() {
                format!("{kind}: {desc}")
            } else if !desc.is_empty() {
                desc.to_string()
            } else if !kind.is_empty() {
                kind.to_string()
            } else {
                arr[1].to_string()
            }
        }
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    Ok(RejectedTxEvent {
        tx_hash_hex,
        tx_hash_bytes,
        reason,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use ckb_explorer_core::external::address_to_lock_hash;
    use ckb_explorer_core::Config;

    #[test]
    fn parses_real_pool_transaction_entry_and_generates_valid_ckb2021_address() {
        let sample = r#"{
            "transaction": {
                "version": "0x0",
                "cell_deps": [{
                    "out_point": {
                        "tx_hash": "0xcd52d714ddea04d2917892f16d47cbd0bbbb7d9ba281233ec4021f79fc34bccc",
                        "index": "0x0"
                    },
                    "dep_type": "code"
                }],
                "header_deps": [],
                "inputs": [{
                    "since": "0x0",
                    "previous_output": {
                        "tx_hash": "0x3d9a919a18d2cc2b64d2063626c75a6c97e87d2e8c30ec7bd33ef3ce14039934",
                        "index": "0x0"
                    }
                }],
                "outputs": [{
                    "capacity": "0xe529edc1ba",
                    "lock": {
                        "code_hash": "0x9bd7e06f3ecf4be0f2fcd2188b23f1b9fcc88e5d4b65a8637b17723bbda3cce8",
                        "hash_type": "type",
                        "args": "0xc267a8b93cdae15fb06325f11a72b1047bd4d33c"
                    },
                    "type": null
                }],
                "outputs_data": ["0x"],
                "witnesses": ["0x10000000"],
                "hash": "0x74758da9a59938724839e442d6e2b10b5c69e8fa398d4bd4d9b64fd311801ac1"
            },
            "cycles": "0x4819ea",
            "size": "0x853",
            "fee": "0x853",
            "timestamp": "0x190de4b95b3"
        }"#;
        let entry: PoolTransactionEntry = serde_json::from_str(sample).unwrap();
        let cfg = Config {
            net_mode: "mainnet".into(),
            ..Default::default()
        };
        let classifier = CellClassifier::new(cfg);

        let parsed = parse_pool_tx_entry(&entry, &classifier, |_| false).unwrap();
        assert_eq!(
            parsed.tx_hash_hex,
            "0x74758da9a59938724839e442d6e2b10b5c69e8fa398d4bd4d9b64fd311801ac1"
        );
        assert_eq!(parsed.bytes, 0x853);
        assert_eq!(parsed.transaction_fee, Some(0x853));
        assert_eq!(parsed.cycles, Some(0x4819ea));
        assert_eq!(parsed.pool_timestamp_ms, Some(0x190de4b95b3));
        assert_eq!(parsed.outputs.len(), 1);
        let out = &parsed.outputs[0];
        assert!(out.address_hash.starts_with("ckb1qzda0cr08m85hc8jlnfp3zer7xulejywt49kt2rr0vthywaa50xwsq"));
        assert_eq!(
            address_to_lock_hash(&out.address_hash),
            out.lock_script.script_hash_hex
        );
        assert_eq!(out.occupied_capacity, 6_100_000_000);
        assert_eq!(out.cell_type, CellType::Normal);
        assert!(out.data_hash_bytes.is_none());
    }

    #[test]
    fn parses_rejected_tx_event() {
        let raw = r#"[
            {"transaction": {"hash": "0x74758da9a59938724839e442d6e2b10b5c69e8fa398d4bd4d9b64fd311801ac1"}, "cycles": "0x0", "size": "0x0", "fee": "0x0", "timestamp": "0x0"},
            {"type": "Resolve", "description": "Resolve failed Dead(OutPoint(0x1234))"}
        ]"#;
        let ev = parse_rejected_tx_event(raw).unwrap();
        assert_eq!(
            ev.tx_hash_hex,
            "0x74758da9a59938724839e442d6e2b10b5c69e8fa398d4bd4d9b64fd311801ac1"
        );
        assert_eq!(ev.reason, "Resolve: Resolve failed Dead(OutPoint(0x1234))");
    }
}
