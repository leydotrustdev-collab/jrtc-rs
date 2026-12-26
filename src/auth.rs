//! Ordinary API credentials supplied at encoding time.

use crate::protocol::{Error, MAX_BYTES};

/// A request-scoped pair. Default sends no credentials.
#[derive(Clone, Copy, Default)]
pub struct Credentials<'a> {
    pub(crate) token: Option<&'a str>,
    pub(crate) secret: Option<&'a str>,
}

redacted!(Credentials<'_>);

impl<'a> Credentials<'a> {
    /// Validate independently optional token and API secret.
    pub fn new(token: Option<&'a str>, api_secret: Option<&'a str>) -> Result<Self, Error> {
        for value in [token, api_secret].into_iter().flatten() {
            if value.trim().is_empty() || value.contains('\0') {
                return Err(Error::InvalidCredentials);
            }
            if value.len() > MAX_BYTES {
                return Err(Error::Limit);
            }
        }
        Ok(Self {
            token,
            secret: api_secret,
        })
    }

    /// Fill missing fields from the latest defaults. Explicit fields take priority.
    pub fn with_defaults(self, defaults: Self) -> Self {
        Self {
            token: self.token.or(defaults.token),
            secret: self.secret.or(defaults.secret),
        }
    }
}
