//! Small helpers shared by the Connector's private modules.
use askama::Template;
use bilibi_database::{Error, Result};
use bilibi_ui::Html;
use sha2::{Digest, Sha256};

/// Renders an Askama template, mapping its error to the Connector's internal error.
pub(crate) fn render(template: impl Template) -> Result<Html> {
    Html::render(&template).map_err(|_| Error::Internal)
}

/// Lowercase hexadecimal SHA-256 of `bytes`.
pub(crate) fn digest(bytes: impl AsRef<[u8]>) -> String {
    Sha256::digest(bytes.as_ref())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// A key: 1–100 ASCII letters, digits, dots, underscores, colons or hyphens,
/// starting with a letter or digit.
pub(crate) fn key_valid(key: &str) -> bool {
    (1..=100).contains(&key.len())
        && key.as_bytes()[0].is_ascii_alphanumeric()
        && key
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._:-".contains(&c))
}
