//! Byte sizes as the benchmarks take and print them

use std::fmt;
use std::str::FromStr;

use eyre::{Report, bail, eyre};

const UNITS: &[(&str, u64)] = &[
    ("TiB", 1 << 40),
    ("GiB", 1 << 30),
    ("MiB", 1 << 20),
    ("KiB", 1 << 10),
    ("TB", 1_000_000_000_000),
    ("GB", 1_000_000_000),
    ("MB", 1_000_000),
    ("KB", 1_000),
    ("B", 1),
];

/// A whole number of bytes, parsed from `104857600`, `100MiB`, `1GiB` or `5GB`
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteSize(u64);

impl ByteSize {
    pub const fn bytes(self) -> u64 {
        self.0
    }

    /// [`ByteSize::label`] for a raw byte count
    pub fn label_bytes(bytes: u64) -> String {
        Self(bytes).label()
    }

    /// `100 MiB` / `1 GiB` for tables, falling back to bytes for odd sizes
    pub fn label(self) -> String {
        for (unit, scale) in [("GiB", 1u64 << 30), ("MiB", 1 << 20), ("KiB", 1 << 10)] {
            if self.0 >= scale && self.0.is_multiple_of(scale) {
                return format!("{} {unit}", self.0 / scale);
            }
        }
        if self.0 >= 1 << 30 {
            return format!("{:.2} GiB", self.0 as f64 / (1u64 << 30) as f64);
        }
        if self.0 >= 1 << 20 {
            return format!("{:.2} MiB", self.0 as f64 / (1u64 << 20) as f64);
        }
        format!("{} B", self.0)
    }
}

impl FromStr for ByteSize {
    type Err = Report;

    fn from_str(text: &str) -> Result<Self, Report> {
        let text = text.trim();
        let digits = text.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            bail!("size {text:?} must start with a whole number, like 100MiB");
        }
        let (number, unit) = text.split_at(digits);
        let number: u64 = number.parse()?;
        let unit = unit.trim();
        let scale = if unit.is_empty() {
            1
        } else {
            UNITS
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(unit))
                .map(|(_, scale)| *scale)
                .ok_or_else(|| eyre!("unknown size unit {unit:?} in {text:?}"))?
        };
        let bytes = number
            .checked_mul(scale)
            .ok_or_else(|| eyre!("size {text:?} overflows"))?;
        if bytes == 0 {
            bail!("size must be at least one byte");
        }
        Ok(Self(bytes))
    }
}

impl fmt::Display for ByteSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::ByteSize;

    #[test]
    fn parses_binary_decimal_and_bare_sizes() {
        let parse = |text: &str| text.parse::<ByteSize>().map(ByteSize::bytes).ok();
        assert_eq!(parse("100MiB"), Some(104_857_600));
        assert_eq!(parse("1GiB"), Some(1_073_741_824));
        assert_eq!(parse("10 gib"), Some(10_737_418_240));
        assert_eq!(parse("5GB"), Some(5_000_000_000));
        assert_eq!(parse("104857600"), Some(104_857_600));
        assert_eq!(parse("0"), None);
        assert_eq!(parse("1.5GiB"), None);
        assert_eq!(parse("MiB"), None);
        assert_eq!(parse("18446744073709551615TiB"), None);
    }

    #[test]
    fn labels_round_sizes_by_unit() {
        let label = |text: &str| text.parse::<ByteSize>().map(ByteSize::label).ok();
        assert_eq!(label("100MiB").as_deref(), Some("100 MiB"));
        assert_eq!(label("10GiB").as_deref(), Some("10 GiB"));
        assert_eq!(label("1500MB").as_deref(), Some("1.40 GiB"));
    }
}
