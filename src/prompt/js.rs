// JavaScript-coercion helpers shared by the ported workflow compiler.
//
// The TypeScript parser routinely applies JS coercions that are observable in
// the resulting prompt: `String(node.id)`, `Number(link)`, `Array.prototype
// .join('|')` for multi-type slots, and truthiness checks for the
// converted-widget field. Reproducing those rules here (instead of relying on
// Rust's stricter typing) is what keeps unusual-but-valid workflows identical.

use serde_json::{Number, Value};

/// JS `Number(value)` for the JSON shapes the workflow format can carry.
///
/// Unknown/invalid strings yield NaN, exactly like JS; callers that need to
/// distinguish "not numeric" should check `is_nan`. `null` and booleans follow
/// `Number(null) === 0`, `Number(true) === 1`.
pub(crate) fn number_from_json(value: &Value) -> f64 {
    match value {
        Value::Number(number) => number.as_f64().unwrap_or(f64::NAN),
        Value::String(text) => parse_js_number(text),
        Value::Bool(flag) => {
            if *flag {
                1.0
            } else {
                0.0
            }
        }
        Value::Null => 0.0,
        // Number([n]) unwraps a single primitive; other arrays/objects are NaN.
        Value::Array(items) => match items.as_slice() {
            [] => 0.0,
            [single] => match single {
                Value::String(_) | Value::Number(_) | Value::Bool(_) | Value::Null => {
                    number_from_json(single)
                }
                _ => f64::NAN,
            },
            _ => f64::NAN,
        },
        Value::Object(_) => f64::NAN,
    }
}

/// Parse a string the way JS `Number(text)` does for the common numeric forms.
fn parse_js_number(text: &str) -> f64 {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return 0.0; // Number('') === 0
    }
    let (sign, body) = match trimmed.as_bytes().first() {
        Some(b'-') => (-1.0, &trimmed[1..]),
        Some(b'+') => (1.0, &trimmed[1..]),
        _ => (1.0, trimmed),
    };
    let lower = body.to_ascii_lowercase();
    if let Some(hex) = lower.strip_prefix("0x") {
        return sign
            * u64::from_str_radix(hex, 16)
                .map(|n| n as f64)
                .unwrap_or(f64::NAN);
    }
    if let Some(bin) = lower.strip_prefix("0b") {
        return sign
            * u64::from_str_radix(bin, 2)
                .map(|n| n as f64)
                .unwrap_or(f64::NAN);
    }
    if let Some(oct) = lower.strip_prefix("0o") {
        return sign
            * u64::from_str_radix(oct, 8)
                .map(|n| n as f64)
                .unwrap_or(f64::NAN);
    }
    match lower.as_str() {
        "infinity" => f64::INFINITY * sign,
        _ => sign * trimmed.parse::<f64>().unwrap_or(f64::NAN),
    }
}

/// JS `String(value)` for JSON primitives and arrays. Objects use the same
/// `[object Object]` placeholder a template literal would produce.
pub(crate) fn js_string(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        Value::Number(number) => number_string(number.as_f64().unwrap_or(f64::NAN)),
        Value::Bool(flag) => flag.to_string(),
        Value::Null => "null".to_string(),
        Value::Array(items) => items
            .iter()
            .map(|item| match item {
                Value::Null => String::new(), // Array.prototype.join: null -> ''
                other => js_string(other),
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_string(),
    }
}

/// JS `Number.prototype.toString()` close enough for ids/slots/defaults.
///
/// Integral values below 1e21 print without a fractional part (`String(2.0)`
/// is `"2"`, unlike serde_json's `"2.0"`). Non-integral values use Rust's
/// shortest round-trip formatter; tiny/huge exponent formatting can differ
/// from JS, but workflow ids and slot indexes never hit that range.
pub(crate) fn number_string(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value == f64::INFINITY {
        return "Infinity".to_string();
    }
    if value == f64::NEG_INFINITY {
        return "-Infinity".to_string();
    }
    if value == 0.0 {
        return "0".to_string(); // also normalises -0
    }
    if value.fract() == 0.0 && value.abs() < 1e21 {
        return format!("{value:.0}");
    }
    value.to_string()
}

/// Convert a JS number back to a JSON value. Integral values within the safe
/// integer range stay integers, so emitted `[nodeId, 0]` tuples keep JSON's
/// integer spelling instead of becoming `0.0`.
pub(crate) fn number_value(value: f64) -> Value {
    if value.is_nan() || value.is_infinite() {
        // JSON.stringify(NaN) === 'null'; serde_json cannot represent NaN.
        return Value::Null;
    }
    if value.fract() == 0.0 && value.abs() <= 9_007_199_254_740_992.0 {
        return Value::from(value as i64);
    }
    Number::from_f64(value)
        .map(Value::Number)
        .unwrap_or(Value::Null)
}

/// JS `value === true` style check for the converted-widget marker.
pub(crate) fn is_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number
            .as_f64()
            .map(|n| n != 0.0 && !n.is_nan())
            .unwrap_or(false),
        Value::String(text) => !text.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

/// Normalise a slot DataType into one comparable key:
/// `Array.isArray(type) ? type.join('|') : String(type ?? '*')`.
pub(crate) fn slot_type_key(data_type: &Value) -> String {
    match data_type {
        Value::Null => "*".to_string(),
        Value::Array(items) => items
            .iter()
            .map(|item| match item {
                Value::Null => String::new(),
                other => js_string(other),
            })
            .collect::<Vec<_>>()
            .join("|"),
        other => js_string(other),
    }
}

/// Canonicalised IEEE-754 bits implementing JS Map/SameValueZero key equality:
/// `-0` equals `0`, and `NaN` equals `NaN`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct NumKey(u64);

impl NumKey {
    pub(crate) fn from_f64(value: f64) -> Self {
        if value == 0.0 {
            Self(0)
        } else if value.is_nan() {
            Self(f64::NAN.to_bits())
        } else {
            Self(value.to_bits())
        }
    }
}
