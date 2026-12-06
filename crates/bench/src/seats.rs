//! The `seats.toml` subset the OUCH bench needs.
//!
//! The gateway and the engine load the full registry; the bench only needs
//! `seat_id`, `account_id`, `protocol` and the 32-byte token. Keeping this
//! parser here avoids pulling `engine-cluster` (and its engine) into the
//! bench binary for four fields.

use std::collections::BTreeMap;
use std::fmt;

/// The protocol a seat speaks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    /// FIX 4.4.
    Fix,
    /// DeepOUCH/1.0.
    Ouch,
}

/// One seat the bench may log on to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeatSpec {
    /// The seat id.
    pub seat_id: u16,
    /// The account pinned to it.
    pub account_id: u32,
    /// The protocol.
    pub protocol: Protocol,
    /// The token, for an OUCH seat.
    pub token: Option<[u8; 32]>,
}

/// A registry parse failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SeatError {
    /// The line, or 0 for a whole-registry error.
    pub line: usize,
    /// What is wrong.
    pub detail: String,
}

impl fmt::Display for SeatError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.line == 0 {
            write!(formatter, "seats: {}", self.detail)
        } else {
            write!(formatter, "seats line {}: {}", self.line, self.detail)
        }
    }
}

impl std::error::Error for SeatError {}

impl SeatError {
    fn at(line: usize, detail: impl Into<String>) -> Self {
        Self {
            line,
            detail: detail.into(),
        }
    }
}

/// Parse the registry text.
///
/// `sender`, `target` and `journal` are accepted and ignored; a FIX seat is
/// returned without a token. The caller decides which seats it wants.
///
/// # Errors
///
/// A syntax error, a missing required key, a duplicate seat or account, or a
/// token that is not 64 hex digits.
pub fn parse(text: &str) -> Result<BTreeMap<u16, SeatSpec>, SeatError> {
    let mut out = BTreeMap::new();
    let mut accounts = BTreeMap::<u32, u16>::new();
    let mut current: Option<Builder> = None;
    for (index, raw) in text.lines().enumerate() {
        let line_number = index + 1;
        let line = raw.split('#').next().unwrap_or("").trim();
        if line.is_empty() {
            continue;
        }
        if line == "[[seat]]" {
            if let Some(builder) = current.take() {
                insert(&mut out, &mut accounts, builder.finish()?)?;
            }
            current = Some(Builder::new(line_number));
            continue;
        }
        let Some(builder) = current.as_mut() else {
            return Err(SeatError::at(
                line_number,
                "a key appears before the first [[seat]] table",
            ));
        };
        let Some((key, value)) = line.split_once('=') else {
            return Err(SeatError::at(line_number, "expected key = value"));
        };
        builder.set(key.trim(), value.trim(), line_number)?;
    }
    if let Some(builder) = current {
        insert(&mut out, &mut accounts, builder.finish()?)?;
    }
    Ok(out)
}

fn insert(
    out: &mut BTreeMap<u16, SeatSpec>,
    accounts: &mut BTreeMap<u32, u16>,
    seat: SeatSpec,
) -> Result<(), SeatError> {
    if out.contains_key(&seat.seat_id) {
        return Err(SeatError::at(
            0,
            format!("seat {} is defined twice", seat.seat_id),
        ));
    }
    if accounts.contains_key(&seat.account_id) {
        return Err(SeatError::at(
            0,
            format!(
                "account {} is claimed by more than one seat",
                seat.account_id
            ),
        ));
    }
    accounts.insert(seat.account_id, seat.seat_id);
    out.insert(seat.seat_id, seat);
    Ok(())
}

struct Builder {
    line: usize,
    seat_id: Option<u16>,
    account_id: Option<u32>,
    protocol: Option<Protocol>,
    token: Option<[u8; 32]>,
}

impl Builder {
    const fn new(line: usize) -> Self {
        Self {
            line,
            seat_id: None,
            account_id: None,
            protocol: None,
            token: None,
        }
    }

    fn set(&mut self, key: &str, value: &str, line: usize) -> Result<(), SeatError> {
        match key {
            "seat_id" => self.seat_id = Some(number(value, line, key)?),
            "account_id" => self.account_id = Some(number(value, line, key)?),
            "protocol" => {
                self.protocol = Some(match quoted(value, line, key)? {
                    "ouch" => Protocol::Ouch,
                    "fix" => Protocol::Fix,
                    other => {
                        return Err(SeatError::at(line, format!("unknown protocol {other:?}")));
                    }
                });
            }
            "token" => self.token = Some(token(quoted(value, line, key)?, line)?),
            // The full registry's gateway-only fields.
            "sender" | "target" | "journal" => {
                quoted(value, line, key)?;
            }
            other => {
                return Err(SeatError::at(line, format!("unknown key {other:?}")));
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<SeatSpec, SeatError> {
        let seat_id = self
            .seat_id
            .ok_or_else(|| SeatError::at(self.line, "seat_id is required"))?;
        let account_id = self
            .account_id
            .ok_or_else(|| SeatError::at(self.line, "account_id is required"))?;
        let protocol = self
            .protocol
            .ok_or_else(|| SeatError::at(self.line, "protocol is required"))?;
        if protocol == Protocol::Ouch && self.token.is_none() {
            return Err(SeatError::at(
                self.line,
                "an ouch seat needs a 64-digit token",
            ));
        }
        Ok(SeatSpec {
            seat_id,
            account_id,
            protocol,
            token: self.token,
        })
    }
}

fn quoted<'a>(value: &'a str, line: usize, key: &str) -> Result<&'a str, SeatError> {
    let value = value.trim();
    if value.len() >= 2 && value.starts_with('"') && value.ends_with('"') {
        Ok(&value[1..value.len() - 1])
    } else {
        Err(SeatError::at(line, format!("{key} needs a quoted string")))
    }
}

fn number<T: std::str::FromStr>(value: &str, line: usize, key: &str) -> Result<T, SeatError> {
    value
        .trim()
        .parse()
        .map_err(|_| SeatError::at(line, format!("{key} is not a number")))
}

fn token(value: &str, line: usize) -> Result<[u8; 32], SeatError> {
    if value.len() != 64 {
        return Err(SeatError::at(line, "the token must be 64 hex digits"));
    }
    let mut out = [0_u8; 32];
    for (index, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[index * 2..index * 2 + 2], 16)
            .map_err(|_| SeatError::at(line, "the token must be hexadecimal"))?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SEATS: &str = r#"
# two OUCH seats and one FIX seat
[[seat]]
seat_id = 1
account_id = 101
protocol = "ouch"
token = "0101010101010101010101010101010101010101010101010101010101010101"
journal = "/dev/shm/seat_1"

[[seat]]
seat_id = 2
account_id = 102
protocol = "ouch"
token = "0202020202020202020202020202020202020202020202020202020202020202"

[[seat]]
seat_id = 9
account_id = 201
protocol = "fix"
sender = "CLIENT9"
target = "DEEPBOOK"
"#;

    #[test]
    fn reads_the_bench_fields() {
        let seats = parse(SEATS).expect("parsed");
        assert_eq!(3, seats.len());
        let first = &seats[&1];
        assert_eq!(101, first.account_id);
        assert_eq!(Protocol::Ouch, first.protocol);
        assert_eq!(Some([1_u8; 32]), first.token);
        assert_eq!(Protocol::Fix, seats[&9].protocol);
        assert_eq!(None, seats[&9].token);
    }

    #[test]
    fn a_duplicate_seat_is_refused() {
        let text = format!(
            "{SEATS}\n[[seat]]\nseat_id = 1\naccount_id = 300\nprotocol = \"ouch\"\ntoken = \"{}\"\n",
            "00".repeat(32)
        );
        assert!(parse(&text).is_err());
    }

    #[test]
    fn a_short_token_is_refused() {
        let text = "[[seat]]\nseat_id=1\naccount_id=1\nprotocol=\"ouch\"\ntoken=\"00\"\n";
        assert!(parse(text).is_err());
    }
}
