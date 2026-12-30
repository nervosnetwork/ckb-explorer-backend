//! Mockable external-service clients (CoTA, DAS, Bitcoin/Fiber/CKB/SSRI JSON-RPC, SMTP).
use async_trait::async_trait;
use serde_json::{json, Value};

#[async_trait]
pub trait CotaClient: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Value, String>;
}
#[async_trait]
pub trait DasClient: Send + Sync {
    async fn query_account(&self, account: &str) -> Result<Value, String>;
}
#[async_trait]
pub trait RpcClient: Send + Sync {
    async fn call(&self, method: &str, params: Value) -> Result<Value, String>;
}
#[async_trait]
pub trait SsriClient: Send + Sync {
    async fn fetch_udt_fields(
        &self,
        tx_hash: &str,
        index: i64,
        script: Value,
    ) -> Result<Value, String>;
}
#[async_trait]
pub trait Mailer: Send + Sync {
    async fn send_verification(&self, to: &str, token: &str, locale: &str) -> Result<(), String>;
}
#[async_trait]
pub trait SignatureVerifier: Send + Sync {
    async fn verify(&self, address: &str, message: &str, signature: &str) -> bool;
}

pub struct HttpExternal {
    pub base_url: String,
    pub client: reqwest::Client,
    pub basic_auth: Option<(String, String)>,
}
impl HttpExternal {
    pub fn new(base: Option<String>) -> Self {
        Self {
            base_url: base.unwrap_or_default(),
            client: reqwest::Client::new(),
            basic_auth: None,
        }
    }
    pub fn with_url(base: String) -> Self {
        Self {
            base_url: base,
            client: reqwest::Client::new(),
            basic_auth: None,
        }
    }
    pub fn with_basic_auth(
        base: Option<String>,
        user: Option<String>,
        pass: Option<String>,
    ) -> Self {
        let basic_auth = match (user, pass) {
            (Some(u), Some(p)) if !u.is_empty() => Some((u, p)),
            (Some(u), None) if !u.is_empty() => Some((u, String::new())),
            _ => None,
        };
        Self {
            base_url: base.unwrap_or_default(),
            client: reqwest::Client::new(),
            basic_auth,
        }
    }
    async fn rpc(&self, method: &str, params: Value) -> Result<Value, String> {
        let mut req = self
            .client
            .post(&self.base_url)
            .json(&json!({"id":1,"jsonrpc":"2.0","method":method,"params":params}));
        if let Some((user, pass)) = &self.basic_auth {
            req = req.basic_auth(user, Some(pass));
        }
        let http_resp = req.send().await.map_err(|e| e.to_string())?;
        let status = http_resp.status();
        let body = http_resp.text().await.map_err(|e| e.to_string())?;
        let resp: Value = serde_json::from_str(&body).map_err(|e| {
            if !status.is_success() {
                format!("http {status}: {body}")
            } else {
                e.to_string()
            }
        })?;
        // JSON-RPC 1.0/2.0 (e.g. Bitcoin Core) includes `"error": null` on success.
        if let Some(e) = resp.get("error").filter(|v| !v.is_null()) {
            return Err(e.to_string());
        }
        if !status.is_success() {
            return Err(format!("http {status}: {body}"));
        }
        Ok(resp.get("result").cloned().unwrap_or(Value::Null))
    }
}
#[async_trait]
impl CotaClient for HttpExternal {
    async fn call(&self, m: &str, p: Value) -> Result<Value, String> {
        self.rpc(m, p).await
    }
}
#[async_trait]
impl DasClient for HttpExternal {
    async fn query_account(&self, a: &str) -> Result<Value, String> {
        // Mirror DasIndexerService#reverse_record: algo byte 0x05 in script args,
        // manager lock = last 20 bytes of args; POST /reverse/record.
        let Some(args) = script_args_from_address(a) else {
            return Ok(json!(""));
        };
        if args.first() != Some(&0x05) || args.len() < 20 {
            return Ok(json!(""));
        }
        let manager = &args[args.len() - 20..];
        let key = format!("0x{}", hex::encode(manager));
        let url = format!("{}/reverse/record", self.base_url.trim_end_matches('/'));
        let resp: Value = match self
            .client
            .post(&url)
            .json(
                &json!({"type":"blockchain","key_info":{"coin_type":"","chain_id":"1","key":key}}),
            )
            .send()
            .await
        {
            Ok(r) => match r.json().await {
                Ok(v) => v,
                Err(_) => return Ok(json!("")),
            },
            Err(_) => return Ok(json!("")),
        };
        if resp.get("err_no").and_then(|v| v.as_i64()) == Some(0) {
            Ok(json!(resp
                .pointer("/data/account")
                .and_then(|v| v.as_str())
                .unwrap_or("")))
        } else {
            Ok(json!(""))
        }
    }
}
#[async_trait]
impl RpcClient for HttpExternal {
    async fn call(&self, m: &str, p: Value) -> Result<Value, String> {
        self.rpc(m, p).await
    }
}
#[async_trait]
impl SsriClient for HttpExternal {
    async fn fetch_udt_fields(
        &self,
        tx_hash: &str,
        index: i64,
        script: Value,
    ) -> Result<Value, String> {
        const UDT_NAME: &str = "0xc78a67cec2fcc54f";
        const UDT_SYMBOL: &str = "0x35fa711c8c918aad";
        const UDT_DECIMAL: &str = "0x2f87f08056af234d";
        const UDT_ICON: &str = "0xa306f89e40893737";
        let parse = |h: &Value| -> String {
            let s = h.as_str().unwrap_or("");
            let hexpart = s.strip_prefix("0x").unwrap_or(s);
            match hex::decode(hexpart) {
                Ok(b) => String::from_utf8_lossy(&b).trim().to_string(),
                Err(_) => String::new(),
            }
        };
        let name = self
            .rpc(
                "run_script_level_script",
                json!([tx_hash, index, [UDT_NAME], script]),
            )
            .await?;
        let symbol = self
            .rpc(
                "run_script_level_script",
                json!([tx_hash, index, [UDT_SYMBOL], script]),
            )
            .await?;
        let decimal = self
            .rpc(
                "run_script_level_script",
                json!([tx_hash, index, [UDT_DECIMAL], script]),
            )
            .await?;
        let icon = self
            .rpc(
                "run_script_level_script",
                json!([tx_hash, index, [UDT_ICON], script]),
            )
            .await?;
        let decimal_s = decimal.as_str().unwrap_or("0");
        Ok(
            json!({"name": parse(&name), "symbol": parse(&symbol), "decimal": i64::from_str_radix(decimal_s.trim_start_matches("0x"), 16).unwrap_or(0), "icon": parse(&icon)}),
        )
    }
}

/// Generate a cryptographically random 6-digit UDT verification token (`0..1_000_000`).
pub fn generate_udt_verification_token() -> i32 {
    const LIMIT: u32 = (u32::MAX / 1_000_000) * 1_000_000;
    loop {
        let b = uuid::Uuid::new_v4();
        let n = u32::from_le_bytes([b.as_bytes()[0], b.as_bytes()[1], b.as_bytes()[2], b.as_bytes()[3]]);
        if n < LIMIT {
            return (n % 1_000_000) as i32;
        }
    }
}

/// Render UDT verification email body matching Rails `UdtVerificationMailer` templates (`en` / `zh_CN`).
pub fn render_udt_verification_body(token: &str, locale: &str) -> String {
    if locale == "zh_CN" {
        format!(
            "尊敬的 Token Info 作者，\n\n\
             为了确保本次 Token Info 修改操作的有效性，我们为您生成了一个验证码，用于完成 Token Info 的修改操作。\n\n\
             您的验证码是：{token}\n\n\
             请注意，该验证码仅在接下来的10分钟内有效。请在此时间内完成 Token Info 的修改操作，并且请不要分享您的验证码给他人。如果您没有进行任何操作或者不是您的操作，请忽略此邮件。\n\n\
             如果您有任何疑问或需要帮助，请随时联系我们的客户支持团队。谢谢您的信任和支持！\n\
             MagicKBase 团队\n"
        )
    } else {
        format!(
            "Dear Token Info Author,\n\n\
             To ensure the effectiveness of your Token Info modification operation, we have generated a verification code for you to complete the Token Info update.\n\n\
             Your verification code is: {token}\n\n\
             Please note that this verification code is only valid for the next 10 minutes. Please use it to complete your Token Info modification within this time frame and refrain from sharing your code with others. If you have not initiated any action or if this operation is not associated with you, please disregard this email.\n\n\
             If you have any questions or require assistance, please feel free to contact our customer support team.Thank you for your trust and support!\n\n\
             Best regards,\n\
             The MagicKBase Team\n"
        )
    }
}

/// Production SMTP mailer (lettre). Falls back to no-op when SMTP_ADDRESS is unset.
pub struct SmtpMailer {
    transport: Option<lettre::AsyncSmtpTransport<lettre::Tokio1Executor>>,
    from: String,
}
impl SmtpMailer {
    pub fn from_env() -> Self {
        let from = std::env::var("SMTP_FROM")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "noreply-ckb-explorer@nervos.org".into());
        let transport = std::env::var("SMTP_ADDRESS")
            .ok()
            .filter(|h| !h.trim().is_empty())
            .and_then(|host| {
                let port: u16 = std::env::var("SMTP_PORT")
                    .ok()
                    .and_then(|p| p.parse().ok())
                    .unwrap_or(587);
                let tls_mode = std::env::var("SMTP_TLS").ok().map(|s| s.to_ascii_lowercase());
                let builder_res = match tls_mode.as_deref() {
                    Some("none") | Some("plain") => {
                        Ok(lettre::AsyncSmtpTransport::<lettre::Tokio1Executor>::builder_dangerous(
                            &host,
                        ))
                    }
                    Some("tls") | Some("implicit") => {
                        lettre::AsyncSmtpTransport::<lettre::Tokio1Executor>::relay(&host)
                    }
                    Some("starttls") => {
                        lettre::AsyncSmtpTransport::<lettre::Tokio1Executor>::starttls_relay(&host)
                    }
                    _ => {
                        if port == 465 {
                            lettre::AsyncSmtpTransport::<lettre::Tokio1Executor>::relay(&host)
                        } else if port == 25 || host == "localhost" || host == "127.0.0.1" {
                            Ok(lettre::AsyncSmtpTransport::<lettre::Tokio1Executor>::builder_dangerous(
                                &host,
                            ))
                        } else {
                            // Match Rails `enable_starttls_auto: true` (e.g. port 587)
                            lettre::AsyncSmtpTransport::<lettre::Tokio1Executor>::starttls_relay(
                                &host,
                            )
                        }
                    }
                };
                let mut builder = match builder_res {
                    Ok(b) => b,
                    Err(err) => {
                        tracing::error!(host = %host, port, error = %err, "failed to configure SMTP transport");
                        return None;
                    }
                }
                .port(port)
                .timeout(Some(std::time::Duration::from_secs(5)));
                if let (Ok(user), Ok(pass)) =
                    (std::env::var("SMTP_USER"), std::env::var("SMTP_PASSWORD"))
                {
                    if !user.is_empty() {
                        builder = builder.credentials(
                            lettre::transport::smtp::authentication::Credentials::new(user, pass),
                        );
                    }
                }
                Some(builder.build::<lettre::Tokio1Executor>())
            });
        Self { transport, from }
    }
    pub fn disabled() -> Self {
        Self {
            transport: None,
            from: "noreply-ckb-explorer@nervos.org".into(),
        }
    }
}
#[async_trait]
impl Mailer for SmtpMailer {
    async fn send_verification(&self, to: &str, token: &str, locale: &str) -> Result<(), String> {
        use lettre::message::Mailbox;
        use lettre::{AsyncTransport, Message};
        let Some(transport) = &self.transport else {
            return Ok(());
        };
        let from: Mailbox = self
            .from
            .parse()
            .map_err(|e: lettre::address::AddressError| e.to_string())?;
        let to_addr: Mailbox = to
            .parse()
            .map_err(|e: lettre::address::AddressError| e.to_string())?;
        let msg = Message::builder()
            .from(from)
            .to(to_addr)
            .subject("Token Info Verification")
            .body(render_udt_verification_body(token, locale))
            .map_err(|e| e.to_string())?;
        transport.send(msg).await.map_err(|e| e.to_string())?;
        Ok(())
    }
}
pub struct NullMailer;
#[async_trait]
impl Mailer for NullMailer {
    async fn send_verification(&self, _to: &str, _t: &str, _locale: &str) -> Result<(), String> {
        Ok(())
    }
}

pub struct AcceptAllVerifier;
#[async_trait]
impl SignatureVerifier for AcceptAllVerifier {
    async fn verify(&self, _a: &str, _m: &str, signature: &str) -> bool {
        signature == "valid" || !signature.is_empty()
    }
}

/// Real secp256k1 recovery verifier mirroring legacy `PortfolioSignatureVerifier`:
/// recover pubkey from (r,s) signature over message, blake160(pubkey) must equal
/// the args of the secp256k1-blake160 lock encoded in the CKB address (bech32 decoded).
pub struct CkbSignatureVerifier;
impl CkbSignatureVerifier {
    pub fn pubkey_blake160(compressed: &[u8]) -> [u8; 20] {
        let hash = blake2b_simd::Params::new()
            .hash_length(32)
            .personal(b"ckb-default-hash")
            .hash(compressed);
        let mut args = [0u8; 20];
        args.copy_from_slice(&hash.as_bytes()[..20]);
        args
    }
    pub fn recover_pubkey(message: &[u8], sig65: &[u8]) -> Option<Vec<u8>> {
        use k256::ecdsa::{RecoveryId, Signature, VerifyingKey};
        use sha2::Digest as _;
        // Legacy sig may be 64 bytes (r,s) or 65 (r,s,v). Try recovery ids.
        let (r_s, v) = if sig65.len() >= 65 {
            (&sig65[..64], Some(sig65[64]))
        } else if sig65.len() == 64 {
            (&sig65[..64], None)
        } else {
            return None;
        };
        let sig = Signature::from_slice(r_s).ok()?;
        let digest: [u8; 32] = if message.len() == 32 {
            let mut d = [0u8; 32];
            d.copy_from_slice(message);
            d
        } else {
            sha2::Sha256::digest(message).into()
        };
        let candidates: Vec<RecoveryId> = match v {
            Some(27) => vec![RecoveryId::new(false, false)],
            Some(28) => vec![RecoveryId::new(true, false)],
            Some(0) => vec![RecoveryId::new(false, false)],
            Some(1) => vec![RecoveryId::new(true, false)],
            _ => vec![RecoveryId::new(false, false), RecoveryId::new(true, false)],
        };
        for rec in candidates {
            if let Ok(vk) = VerifyingKey::recover_from_prehash(&digest, &sig, rec) {
                return Some(vk.to_sec1_point(true).as_bytes().to_vec());
            }
        }
        None
    }
    /// Decode bech32 (CKB addresses) and return payload bytes (args are last 20 bytes for blake160 locks).
    pub fn decode_address_args(address: &str) -> Option<Vec<u8>> {
        let payload = bech32_decode(address)?;
        if payload.len() < 20 {
            return None;
        }
        Some(payload[payload.len() - 20..].to_vec())
    }
}
#[async_trait]
impl SignatureVerifier for CkbSignatureVerifier {
    async fn verify(&self, address: &str, message: &str, signature: &str) -> bool {
        let hexmsg = |s: &str| hex::decode(s.strip_prefix("0x").unwrap_or(s)).unwrap_or_default();
        let msg = hexmsg(message);
        let sig = hexmsg(signature);
        let Some(pubkey) = Self::recover_pubkey(&msg, &sig) else {
            return false;
        };
        let args = Self::pubkey_blake160(&pubkey).to_vec();
        Self::decode_address_args(address)
            .map(|a| a == args)
            .unwrap_or(false)
    }
}

pub fn bech32_decode(addr: &str) -> Option<Vec<u8>> {
    let addr = addr.trim();
    let pos = addr.rfind('1')?;
    if pos < 1 || pos + 7 >= addr.len() {
        return None;
    }
    let hrp = &addr[..pos];
    const CHARSET: &[u8] = b"qpzry9x8gf2tvdw0s3jn54khce6mua7l";
    let mut data: Vec<u8> = Vec::new();
    for c in addr[pos + 1..].bytes() {
        let v = CHARSET.iter().position(|&x| x == c)? as u8;
        data.push(v);
    }
    // verify checksum (bech32 const 1 or bech32m const; accept either)
    fn polymod(vals: &[u8]) -> u32 {
        let gen: [u32; 5] = [0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3];
        let mut chk: u32 = 1;
        for v in vals {
            let top = chk >> 25;
            chk = ((chk & 0x1ffffff) << 5) ^ (*v as u32);
            for (i, g) in gen.iter().enumerate() {
                if (top >> i) & 1 == 1 {
                    chk ^= *g;
                }
            }
        }
        chk
    }
    let mut exp: Vec<u8> = hrp.bytes().map(|b| b >> 5).collect();
    exp.push(0);
    exp.extend(hrp.bytes().map(|b| b & 31));
    exp.extend_from_slice(&data);
    let pm = polymod(&exp);
    if pm != 1 && pm != 0x2bc830a3 {
        return None;
    }
    let payload5 = &data[..data.len() - 6];
    // convertbits 5 -> 8
    let mut acc = 0u32;
    let mut bits = 0u32;
    let mut out = Vec::new();
    for v in payload5 {
        acc = (acc << 5) | (*v as u32);
        bits += 5;
        while bits >= 8 {
            bits -= 8;
            out.push(((acc >> bits) & 0xff) as u8);
        }
    }
    Some(out)
}

pub fn bech32_encode(hrp: &str, payload: &[u8]) -> Option<String> {
    bech32_encode_with_const(hrp, payload, 1)
}

pub fn bech32m_encode(hrp: &str, payload: &[u8]) -> Option<String> {
    bech32_encode_with_const(hrp, payload, 0x2bc8_30a3)
}

fn bech32_encode_with_const(hrp: &str, payload: &[u8], spec_const: u32) -> Option<String> {
    const CHARSET: &[u8] = b"qpzry9x8gf2tvdw0s3jn54khce6mua7l";
    // convertbits 8 -> 5 (pad)
    let mut acc = 0u32;
    let mut bits = 0u32;
    let mut data5: Vec<u8> = Vec::new();
    for b in payload {
        acc = (acc << 8) | (*b as u32);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            data5.push(((acc >> bits) & 31) as u8);
        }
    }
    if bits > 0 {
        data5.push(((acc << (5 - bits)) & 31) as u8);
    }
    fn polymod(vals: &[u8]) -> u32 {
        let gen: [u32; 5] = [0x3b6a57b2, 0x26508e6d, 0x1ea119fa, 0x3d4233dd, 0x2a1462b3];
        let mut chk: u32 = 1;
        for v in vals {
            let top = chk >> 25;
            chk = ((chk & 0x1ffffff) << 5) ^ (*v as u32);
            for (i, g) in gen.iter().enumerate() {
                if (top >> i) & 1 == 1 {
                    chk ^= *g;
                }
            }
        }
        chk
    }
    let mut values: Vec<u8> = hrp.bytes().map(|b| b >> 5).collect();
    values.push(0);
    values.extend(hrp.bytes().map(|b| b & 31));
    values.extend_from_slice(&data5);
    values.extend([0u8; 6]);
    let pm = polymod(&values) ^ spec_const;
    let mut checksum = [0u8; 6];
    for (i, c) in checksum.iter_mut().enumerate() {
        *c = ((pm >> (5 * (5 - i))) & 31) as u8;
    }
    let mut out = String::new();
    out.push_str(hrp);
    out.push('1');
    for v in data5.iter().chain(checksum.iter()) {
        out.push(CHARSET[*v as usize] as char);
    }
    Some(out)
}

/// Encode a CKB2021 full-format (bech32m, format byte `0x00`) address for any lock script.
/// Matches `CkbUtils.generate_address(lock_script, CKB::Address::Version::CKB2021)`.
pub fn ckb2021_address(code_hash: &[u8; 32], hash_type_byte: u8, args: &[u8], mainnet: bool) -> String {
    let mut payload = Vec::with_capacity(34 + args.len());
    payload.push(0x00);
    payload.extend_from_slice(code_hash);
    payload.push(hash_type_byte);
    payload.extend_from_slice(args);
    bech32m_encode(if mainnet { "ckb" } else { "ckt" }, &payload).unwrap_or_default()
}

/// Build a full-format CKB2021 address for the secp256k1-blake160 sighash-all lock.
pub fn blake160_lock_address(pubkey_compressed: &[u8], mainnet: bool) -> Option<String> {
    // SECP256K1_BLAKE160_SIGHASH_ALL type code hash
    let code_hash: [u8; 32] =
        hex::decode("9bd7e06f3ecf4be0f2fcd2188b23f1b9fcc88e5d4b65a8637b17723bbda3cce8")
            .ok()?
            .try_into()
            .ok()?;
    let args = CkbSignatureVerifier::pubkey_blake160(pubkey_compressed);
    // CKB2021 full format: [0x00][code_hash 32 bytes][hash_type 1 byte (0x01=type)][args]
    let mut payload: Vec<u8> = vec![0x00];
    payload.extend_from_slice(&code_hash);
    payload.push(0x01);
    payload.extend_from_slice(&args);
    bech32_encode(if mainnet { "ckb" } else { "ckt" }, &payload)
}

/// Decode a CKB address payload into `(code_hash, hash_type_byte, args)`.
/// Supports:
/// - CKB2021 full format (`0x00`): `[0x00][code_hash 32][hash_type 1][args...]`
/// - CKB2019 short format (`0x01`): `[0x01][code_hash_index 1][args...]`
/// - CKB2019 full data format (`0x02`): `[0x02][code_hash 32][args...]` (`hash_type = 0x00`)
/// - CKB2019 full type format (`0x04`): `[0x04][code_hash 32][args...]` (`hash_type = 0x01`)
pub fn payload_script_for_hrp(hrp: &str, payload: &[u8]) -> Option<(Vec<u8>, u8, Vec<u8>)> {
    match payload.first()? {
        0x00 => {
            if payload.len() < 34 {
                return None;
            }
            Some((payload[1..33].to_vec(), payload[33], payload[34..].to_vec()))
        }
        0x01 => {
            if payload.len() < 2 {
                return None;
            }
            let ch_hex = match payload[1] {
                0x00 => "9bd7e06f3ecf4be0f2fcd2188b23f1b9fcc88e5d4b65a8637b17723bbda3cce8",
                0x01 => "5c5069eb0857efc65e1bca0c07df34c31663b3622fd3876c876320fc9634e2a8",
                0x02 => {
                    if hrp == "ckb" {
                        "d369597ff47f29fbc0d47d2e3775370d1250b85140c670e4718af712983a2354"
                    } else {
                        "3419a1c09eb2567f6552ee7a8ecffd64155cffe0f1796e6e61ec088d740c1356"
                    }
                }
                _ => return None,
            };
            let ch = hex::decode(ch_hex).ok()?;
            Some((ch, 0x01u8, payload[2..].to_vec()))
        }
        0x02 => {
            if payload.len() < 33 {
                return None;
            }
            Some((payload[1..33].to_vec(), 0x00u8, payload[33..].to_vec()))
        }
        0x04 => {
            if payload.len() < 33 {
                return None;
            }
            Some((payload[1..33].to_vec(), 0x01u8, payload[33..].to_vec()))
        }
        _ => None,
    }
}

pub fn payload_script(payload: &[u8]) -> Option<(Vec<u8>, u8, Vec<u8>)> {
    payload_script_for_hrp("ckb", payload)
}

pub fn script_args_from_address(address: &str) -> Option<Vec<u8>> {
    let hrp = address.split('1').next().unwrap_or("ckb");
    let payload = bech32_decode(address)?;
    payload_script_for_hrp(hrp, &payload).map(|(_, _, args)| args)
}

/// Returns true iff `address` can have a DAS reverse record (`args[0] == 0x05`, len >= 20),
/// matching `DasIndexerService#reverse_record` (`algo_id == "0x05"`).
pub fn is_das_eligible_address(address: &str) -> bool {
    matches!(
        script_args_from_address(address),
        Some(args) if args.first() == Some(&0x05) && args.len() >= 20
    )
}

/// Returns true iff `address` is a valid CKB bech32/bech32m address (CKB2019 or CKB2021),
/// matching `QueryKeyUtils.valid_address?` (`CkbUtils.parse_address`).
pub fn is_valid_ckb_address(address: &str) -> bool {
    let Some((hrp, _)) = address.split_once('1') else {
        return false;
    };
    if hrp != "ckb" && hrp != "ckt" {
        return false;
    }
    bech32_decode(address)
        .and_then(|payload| payload_script_for_hrp(hrp, &payload))
        .is_some()
}

/// Legacy `address_to_lock_hash`: 0x lock hashes pass through; bech32/bech32m CKB addresses
/// (CKB2019 short/full and CKB2021 full) are decoded to their lock script and mol-hashed.
pub fn address_to_lock_hash(address: &str) -> String {
    if address.starts_with("0x") {
        return address.to_string();
    }
    let hrp = address.split('1').next().unwrap_or("ckb");
    let Some(payload) = bech32_decode(address) else {
        return address.to_string();
    };
    let Some((code_hash, hash_type_byte, args)) = payload_script_for_hrp(hrp, &payload) else {
        return address.to_string();
    };
    script_hash(&code_hash, hash_type_byte, &args)
}

/// Hash a decoded CKB lock without having to decode its address a second time.
pub fn script_hash(code_hash: &[u8], hash_type_byte: u8, args: &[u8]) -> String {
    // mol encode Script(code_hash, hash_type, args: Bytes)
    let args_field_len = 4 + args.len();
    let total_size: u32 = (16 + 32 + 1 + args_field_len) as u32;
    let mut mol: Vec<u8> = Vec::new();
    mol.extend_from_slice(&total_size.to_le_bytes());
    mol.extend_from_slice(&16u32.to_le_bytes());
    mol.extend_from_slice(&48u32.to_le_bytes());
    mol.extend_from_slice(&49u32.to_le_bytes());
    mol.extend_from_slice(code_hash);
    mol.push(hash_type_byte);
    mol.extend_from_slice(&(args.len() as u32).to_le_bytes());
    mol.extend_from_slice(args);
    let h = blake2b_simd::Params::new()
        .hash_length(32)
        .personal(b"ckb-default-hash")
        .hash(&mol);
    format!("0x{}", hex::encode(h.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn blake160_len() {
        assert_eq!(CkbSignatureVerifier::pubkey_blake160(&[2u8; 33]).len(), 20);
    }
    #[test]
    fn recover_sign_roundtrip() {
        use k256::ecdsa::SigningKey;
        use sha2::Digest as _;
        let sk = SigningKey::from_slice(&[7u8; 32]).unwrap();
        let vk = sk.verifying_key();
        let digest: [u8; 32] = sha2::Sha256::digest(b"hello").into();
        let (sig, rec) = sk.sign_prehash_recoverable(&digest);
        let mut sig65 = sig.to_bytes().to_vec();
        sig65.push(if rec.is_y_odd() { 28 } else { 27 });
        let recovered = CkbSignatureVerifier::recover_pubkey(b"hello", &sig65).unwrap();
        assert_eq!(recovered, vk.to_sec1_point(true).as_bytes().to_vec());
    }
    #[test]
    fn verify_roundtrip_with_bech32_address() {
        use k256::ecdsa::SigningKey;
        use sha2::Digest as _;
        let sk = SigningKey::from_slice(&[7u8; 32]).unwrap();
        let vk = sk.verifying_key();
        let pubkey = vk.to_sec1_point(true).as_bytes().to_vec();
        let addr = blake160_lock_address(&pubkey, false).expect("address");
        assert!(addr.starts_with("ckt1"), "{addr}");
        let msg = b"portfolio login".to_vec();
        let digest: [u8; 32] = sha2::Sha256::digest(&msg).into();
        let (sig, rec) = sk.sign_prehash_recoverable(&digest);
        let mut sig65 = sig.to_bytes().to_vec();
        sig65.push(if rec.is_y_odd() { 1 } else { 0 });
        let verifier = CkbSignatureVerifier;
        let rt = tokio::runtime::Runtime::new().unwrap();
        let msg_hex = format!("0x{}", hex::encode(&msg));
        let sig_hex = format!("0x{}", hex::encode(&sig65));
        assert!(rt.block_on(verifier.verify(&addr, &msg_hex, &sig_hex)));
        // tampered signature must fail
        let mut bad = sig65.clone();
        bad[0] ^= 0xff;
        assert!(!rt.block_on(verifier.verify(
            &addr,
            &msg_hex,
            &format!("0x{}", hex::encode(&bad))
        )));
        // wrong address must fail
        let other_pk = {
            let sk2 = SigningKey::from_slice(&[9u8; 32]).unwrap();
            sk2.verifying_key().to_sec1_point(true).as_bytes().to_vec()
        };
        let other_addr = blake160_lock_address(&other_pk, false).unwrap();
        assert!(!rt.block_on(verifier.verify(&other_addr, &msg_hex, &sig_hex)));
    }

    #[test]
    fn ckb2021_and_ckb2019_short_addresses_share_lock_hash() {
        // Real mainnet CKB2021 full address from OpenObserve logs (args = 0x1fc50a78c2060c531f582009a796c2c05a58a3dd)
        let full = "ckb1qzda0cr08m85hc8jlnfp3zer7xulejywt49kt2rr0vthywaa50xwsqglc5983ssxp3f37kpqpxnedskqtfv28hgugee0h";
        let args = script_args_from_address(full).expect("decode args");
        assert_eq!(
            hex::encode(&args),
            "1fc50a78c2060c531f582009a796c2c05a58a3dd"
        );
        // Construct matching CKB2019 short address: [0x01, 0x00] ++ args
        let mut short_payload = vec![0x01u8, 0x00u8];
        short_payload.extend_from_slice(&args);
        let short = bech32_encode("ckb", &short_payload).expect("short addr");
        assert!(short.starts_with("ckb1qyq"), "{short}");
        let lh_full = address_to_lock_hash(full);
        let lh_short = address_to_lock_hash(&short);
        assert!(lh_full.starts_with("0x") && lh_full.len() == 66, "{lh_full}");
        assert_eq!(lh_full, lh_short);

        // Mainnet CKB2019 short ACP address (code_hash_index = 0x02)
        let acp_short = "ckb1qyp2hqwd50g650e6ahu468hcc07wqdl3nh7sa2t46u";
        let payload = bech32_decode(acp_short).expect("decode acp short");
        let (ch, ht, args) = payload_script_for_hrp("ckb", &payload).expect("script");
        assert_eq!(
            hex::encode(&ch),
            "d369597ff47f29fbc0d47d2e3775370d1250b85140c670e4718af712983a2354"
        );
        assert_eq!(ht, 1);
        assert_eq!(
            hex::encode(&args),
            "ab81cda3d1aa3f3aedf95d1ef8c3fce037f19dfd"
        );
    }

    #[test]
    fn generates_6digit_token_and_renders_localized_email() {
        for _ in 0..32 {
            let t = generate_udt_verification_token();
            assert!((0..1_000_000).contains(&t));
        }
        let en = render_udt_verification_body("012345", "en");
        assert!(en.contains("Your verification code is: 012345"));
        assert!(en.contains("next 10 minutes"));
        let zh = render_udt_verification_body("012345", "zh_CN");
        assert!(zh.contains("您的验证码是：012345"));
        assert!(zh.contains("10分钟内有效"));
    }
}
