use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use ckb_jsonrpc_types::{BlockEconomicState, BlockView, EpochView};
use serde_json::{json, Value};
use std::time::Duration;

/// Typed CKB JSON-RPC interface used by `BlockSyncer`.
/// Abstracted as a trait so unit tests and VCR fixture replays can inject mock RPCs.
#[async_trait]
pub trait CkbSyncRpc: Send + Sync {
    async fn get_tip_block_number(&self) -> Result<u64>;
    async fn get_block_by_number(&self, number: u64) -> Result<Option<BlockView>>;
    async fn get_block_cycles(&self, block_hash: &str) -> Result<Option<Vec<u64>>>;
    async fn get_block_economic_state(&self, block_hash: &str)
        -> Result<Option<BlockEconomicState>>;
    async fn get_block_median_time(&self, block_hash: &str) -> Result<Option<u64>>;
    async fn get_epoch_by_number(&self, epoch_number: u64) -> Result<Option<EpochView>>;
}

/// Production HTTP JSON-RPC client for a CKB node.
#[derive(Clone)]
pub struct HttpCkbRpc {
    url: String,
    client: reqwest::Client,
}

impl HttpCkbRpc {
    pub fn new(url: impl Into<String>) -> Self {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .pool_max_idle_per_host(8)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            url: url.into(),
            client,
        }
    }

    async fn call_raw(&self, method: &str, params: Value) -> Result<Value> {
        let payload = json!({
            "id": 1,
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        });
        let resp = self
            .client
            .post(&self.url)
            .json(&payload)
            .send()
            .await
            .with_context(|| format!("CKB RPC {method} request failed"))?;
        let status = resp.status();
        let body = resp
            .text()
            .await
            .with_context(|| format!("CKB RPC {method} read body failed"))?;
        let parsed: Value = serde_json::from_str(&body).with_context(|| {
            format!("CKB RPC {method} invalid JSON (status {status}): {body}")
        })?;
        if let Some(err) = parsed.get("error").filter(|v| !v.is_null()) {
            return Err(anyhow!("CKB RPC {method} error: {err}"));
        }
        if !status.is_success() {
            return Err(anyhow!("CKB RPC {method} HTTP {status}: {body}"));
        }
        Ok(parsed.get("result").cloned().unwrap_or(Value::Null))
    }
}

pub fn parse_hex_u64(s: &str) -> Result<u64> {
    let trimmed = s.trim_start_matches("0x");
    u64::from_str_radix(trimmed, 16).with_context(|| format!("invalid hex u64: {s:?}"))
}

#[async_trait]
impl CkbSyncRpc for HttpCkbRpc {
    async fn get_tip_block_number(&self) -> Result<u64> {
        let val = self.call_raw("get_tip_block_number", json!([])).await?;
        let s = val
            .as_str()
            .ok_or_else(|| anyhow!("get_tip_block_number returned non-string: {val}"))?;
        parse_hex_u64(s)
    }

    async fn get_block_by_number(&self, number: u64) -> Result<Option<BlockView>> {
        let hex_num = format!("0x{number:x}");
        let val = self
            .call_raw("get_block_by_number", json!([hex_num, "0x2", false]))
            .await?;
        if val.is_null() {
            return Ok(None);
        }
        let block: BlockView = serde_json::from_value(val)
            .with_context(|| format!("failed to deserialize BlockView for block {number}"))?;
        Ok(Some(block))
    }

    async fn get_block_cycles(&self, block_hash: &str) -> Result<Option<Vec<u64>>> {
        let val = self
            .call_raw("get_block", json!([block_hash, "0x0", true]))
            .await?;
        if val.is_null() {
            // Block not found (reorg or lagging LB backend) -> retryable error.
            return Err(anyhow!("get_block({block_hash}) returned null"));
        }
        let Some(cycles_val) = val.get("cycles") else {
            return Ok(None);
        };
        if cycles_val.is_null() {
            // CKB v0.110+ nodes synced via `assume_valid_target` store `cycles = null` for
            // historical blocks below the checkpoint; allow NULL cycles matching legacy Ruby.
            return Ok(None);
        }
        let arr = cycles_val
            .as_array()
            .ok_or_else(|| anyhow!("unexpected non-array cycles in get_block({block_hash}): {cycles_val}"))?;
        let mut out = Vec::with_capacity(arr.len());
        for item in arr {
            let s = item
                .as_str()
                .ok_or_else(|| anyhow!("non-string cycle value: {item}"))?;
            out.push(parse_hex_u64(s)?);
        }
        Ok(Some(out))
    }

    async fn get_block_economic_state(
        &self,
        block_hash: &str,
    ) -> Result<Option<BlockEconomicState>> {
        let val = self
            .call_raw("get_block_economic_state", json!([block_hash]))
            .await?;
        if val.is_null() {
            return Ok(None);
        }
        let state: BlockEconomicState = serde_json::from_value(val)
            .with_context(|| format!("failed to deserialize BlockEconomicState for {block_hash}"))?;
        Ok(Some(state))
    }

    async fn get_block_median_time(&self, block_hash: &str) -> Result<Option<u64>> {
        let val = self
            .call_raw("get_block_median_time", json!([block_hash]))
            .await?;
        if val.is_null() {
            return Ok(None);
        }
        let s = val
            .as_str()
            .ok_or_else(|| anyhow!("get_block_median_time returned non-string: {val}"))?;
        Ok(Some(parse_hex_u64(s)?))
    }

    async fn get_epoch_by_number(&self, epoch_number: u64) -> Result<Option<EpochView>> {
        let hex_num = format!("0x{epoch_number:x}");
        let val = self
            .call_raw("get_epoch_by_number", json!([hex_num]))
            .await?;
        if val.is_null() {
            return Ok(None);
        }
        let epoch: EpochView = serde_json::from_value(val)
            .with_context(|| format!("failed to deserialize EpochView for epoch {epoch_number}"))?;
        Ok(Some(epoch))
    }
}
