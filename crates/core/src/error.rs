use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorKind {
    V1,
    V2,
}

/// Legacy FastJsonapi error entry. Note: `code`/`status` are integers in Rails
/// (`ResponseErrorSerializer` via FastJsonapi::ErrorSerializer); keep them numeric.
#[derive(Debug, Clone, Serialize)]
pub struct ApiError {
    pub title: String,
    pub detail: String,
    pub code: i64,
    pub status: u16,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub href: String,
}

impl ApiError {
    pub fn new(title: &str, detail: &str, code: i64, status: u16) -> Self {
        Self {
            title: title.into(),
            detail: detail.into(),
            code,
            status,
            href: String::new(),
        }
    }
    pub fn v2new(title: &str, detail: &str, code: i64, status: u16) -> Self {
        Self {
            title: title.into(),
            detail: detail.into(),
            code,
            status,
            href: String::new(),
        }
    }
    pub fn invalid_content_type() -> Self {
        Self::new(
            "Unsupported Media Type",
            "Content Type must be application/vnd.api+json",
            1001,
            415,
        )
    }
    pub fn invalid_accept() -> Self {
        Self::new(
            "Not Acceptable",
            "Accept must be application/vnd.api+json",
            1002,
            406,
        )
    }
    pub fn not_found_v1(code: i64, title: &str, detail: &str) -> Self {
        Self::new(title, detail, code, 404)
    }
    pub fn invalid_v1(code: i64, title: &str, detail: &str) -> Self {
        Self::new(title, detail, code, 422)
    }
    pub fn params_invalid(detail: &str) -> Self {
        Self::v2new("Params are invalid", detail, 2000, 404)
    }
    pub fn v2_not_found(code: i64, title: &str, detail: &str) -> Self {
        Self::v2new(title, detail, code, 404)
    }
    pub fn v2_bad(code: i64, title: &str, detail: &str) -> Self {
        Self::v2new(title, detail, code, 400)
    }
}

pub fn error_body(err: &ApiError) -> serde_json::Value {
    // Rails RequestErrorSerializer (FastJsonapi::ErrorSerializer without with_root_key)
    // emits a bare JSON array: [{"title":...,"detail":...,"code":...,"status":...}]
    serde_json::json!([err])
}

pub fn errors_body(errs: &[ApiError]) -> serde_json::Value {
    serde_json::json!(errs)
}
