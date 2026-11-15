use crate::model::Int128;

/// Splits a signed 128-bit integer into the wire's `high` (signed) and `low` (unsigned) words.
#[must_use]
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)] // both casts select a 64-bit half on purpose
pub fn from_i128(value: i128) -> Int128 {
    Int128 {
        high: (value >> 64) as i64,
        low: value as u64,
    }
}

/// An `i64` as an [`Int128`] (nanoseconds since the Unix epoch, for example).
#[must_use]
pub fn from_i64(value: i64) -> Int128 {
    from_i128(i128::from(value))
}

/// Joins the wire words back into a signed 128-bit integer.
#[must_use]
pub fn to_i128(value: &Int128) -> i128 {
    (i128::from(value.high) << 64) | i128::from(value.low)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips_the_extremes() {
        for v in [i128::MIN, i128::MAX, 0, 1, -1, 1 << 64, -(1 << 64)] {
            assert_eq!(to_i128(&from_i128(v)), v);
        }
    }
}
