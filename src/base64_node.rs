//! The ONE Node-compatible lenient base64 decoder shared by every legacy
//! `data:` payload path: store migration, tracker asset materialization and the
//! result endpoint's inline fallback.
//!
//! TypeScript origin: every one of those paths ultimately calls
//! `Buffer.from(payload, 'base64')` (`generation-store.ts:517`,
//! `generation-tracking.ts` result capture, `workflow-result.ts`). Node's
//! decoder is deliberately lenient and this module reproduces those semantics
//! byte for byte:
//!
//!   * every character outside the standard + URL-safe alphabets and `=` is
//!     ignored, including whitespace, punctuation and non-ASCII text;
//!   * `-`/`_` map to `+`/`/`;
//!   * a `=` PADDING symbol terminates the whole decode: the symbols before it
//!     inside its quartet are emitted as far as they form complete bytes, and
//!     every later character is ignored;
//!   * a final quartet of 2/3 symbols emits 1/2 bytes; a lone trailing symbol
//!     emits nothing;
//!   * the operation is infallible: malformed input yields a (possibly empty)
//!     byte sequence, never an error, exactly like `Buffer.from`.
//!
//! Examples verified against Node v24 (see the checked-in differential corpus
//! `tests/fixtures/base64-node-corpus.tsv`):
//!   `AAAAA` -> `000000`, `ABCDE` -> `001083`, `abc-_` -> `69b73e`,
//!   `AA=A` -> `00`, `A=AA` -> ``, `ABC=` -> `0010`.

/// Map one character to its 6-bit base64 value, accepting BOTH alphabets.
///
/// Everything else (including `=`) returns `None`; `=` is handled by the
/// caller because it is a terminator, not a value.
fn base64_value(character: char) -> Option<u8> {
    match character {
        'A'..='Z' => Some(character as u8 - b'A'),
        'a'..='z' => Some(character as u8 - b'a' + 26),
        '0'..='9' => Some(character as u8 - b'0' + 52),
        '+' | '-' => Some(62),
        '/' | '_' => Some(63),
        _ => None,
    }
}

/// Decode exactly like `Buffer.from(payload, 'base64')` for a string payload.
///
/// The whole input is consumed exactly once; the output capacity is the
/// standard 3-bytes-per-quartet bound. No allocation scales with the number of
/// ignored characters.
pub(crate) fn decode_base64_node(payload: &str) -> Vec<u8> {
    // A quartet's accumulators. `filled` is 0..=3 between bytes; a fourth
    // symbol flushes immediately, which is why `=` at `filled == 0` is the
    // normal "padding after a complete quantum" case.
    let mut quartet = [0u8; 4];
    let mut filled = 0usize;
    let mut output = Vec::with_capacity(payload.len() / 4 * 3);

    for character in payload.chars() {
        // Padding stops the decode. Emit the complete bytes encoded by the
        // symbols before it in the CURRENT quartet; one leftover symbol is
        // not enough for a byte, so it contributes nothing.
        if character == '=' {
            match filled {
                2 => output.push((quartet[0] << 2) | (quartet[1] >> 4)),
                3 => {
                    output.push((quartet[0] << 2) | (quartet[1] >> 4));
                    output.push(((quartet[1] & 0x0f) << 4) | (quartet[2] >> 2));
                }
                _ => {}
            }
            return output;
        }
        let Some(value) = base64_value(character) else {
            // Invalid characters (whitespace, punctuation, non-ASCII) are
            // skipped, not terminators: Node joins the surrounding symbols.
            continue;
        };
        quartet[filled] = value;
        filled += 1;
        if filled == 4 {
            output.push((quartet[0] << 2) | (quartet[1] >> 4));
            output.push(((quartet[1] & 0x0f) << 4) | (quartet[2] >> 2));
            output.push(((quartet[2] & 0x03) << 6) | quartet[3]);
            filled = 0;
        }
    }

    // Unterminated tail: 2/3 symbols are a complete (partial) quantum; a lone
    // symbol is ignored by Node.
    match filled {
        2 => output.push((quartet[0] << 2) | (quartet[1] >> 4)),
        3 => {
            output.push((quartet[0] << 2) | (quartet[1] >> 4));
            output.push(((quartet[1] & 0x0f) << 4) | (quartet[2] >> 2));
        }
        _ => {}
    }
    output
}

#[cfg(test)]
mod tests {
    use super::decode_base64_node;

    /// Lowercase hex, the oracle fixture's encoding.
    fn hex_encode(bytes: &[u8]) -> String {
        use std::fmt::Write as _;
        let mut text = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            write!(&mut text, "{byte:02x}").expect("writing to a String cannot fail");
        }
        text
    }

    /// Parse the fixture's lowercase hex column.
    fn hex_decode(text: &str) -> Vec<u8> {
        assert!(text.len().is_multiple_of(2), "odd hex length: {text:?}");
        text.as_bytes()
            .chunks(2)
            .map(|pair| {
                let digits = std::str::from_utf8(pair).expect("fixture hex is ASCII");
                u8::from_str_radix(digits, 16).expect("fixture hex is valid")
            })
            .collect()
    }

    #[test]
    fn node_lenient_decoder_matches_the_generated_buffer_oracle() {
        // Generated with `yarn vite-node` from the real Node `Buffer` (see
        // Temp/typecrate-comfy-t18a/base64-corpus.ts during T18A); every row
        // is `<input utf8 hex>\t<decoded hex>`. The corpus covers exhaustive
        // short alphabets, whitespace/invalid characters, both base64
        // alphabets, padding in every position, malformed quartets, long
        // payloads and deterministic random garbage.
        let fixture = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/base64-node-corpus.tsv"
        ))
        .expect("the Node base64 oracle fixture is checked in");
        let mut rows = 0usize;
        for line in fixture.lines() {
            let (input_hex, expected_hex) = line.split_once('\t').expect("TSV row");
            let input_bytes = hex_decode(input_hex);
            let input = String::from_utf8(input_bytes).expect("oracle input is UTF-8");
            assert_eq!(
                hex_encode(&decode_base64_node(&input)),
                expected_hex,
                "payload {input_hex:?} ({input:?})"
            );
            rows += 1;
        }
        assert_eq!(rows, 2098, "the oracle fixture must not silently shrink");
    }

    #[test]
    fn node_padding_and_trailing_symbol_boundaries_are_exact() {
        // The four review-reported legacy payloads, plus the boundary shapes
        // around them. Expected bytes come from Node, not from this decoder.
        assert_eq!(decode_base64_node("AAAAA"), vec![0, 0, 0]);
        assert_eq!(decode_base64_node("ABCDE"), vec![0x00, 0x10, 0x83]);
        assert_eq!(decode_base64_node("abc-_"), vec![0x69, 0xb7, 0x3e]);
        assert_eq!(decode_base64_node("AA=A"), vec![0x00]);
        assert_eq!(decode_base64_node("AA==A"), vec![0x00]);
        assert_eq!(decode_base64_node("A=AA"), Vec::<u8>::new());
        assert_eq!(decode_base64_node("===="), Vec::<u8>::new());
        assert_eq!(decode_base64_node("ABC="), vec![0x00, 0x10]);
        assert_eq!(decode_base64_node("AB=C"), vec![0x00]);
        assert_eq!(decode_base64_node("ABCD="), vec![0x00, 0x10, 0x83]);
        assert_eq!(decode_base64_node("A!AA"), vec![0x00, 0x00]);
        assert_eq!(decode_base64_node("AA A"), vec![0x00, 0x00]);
        // URL-safe and standard alphabets decode identically.
        assert_eq!(decode_base64_node("----"), decode_base64_node("++++"));
        assert_eq!(decode_base64_node("____"), decode_base64_node("////"));
        // Encoding is untouched by this decoder.
        assert_eq!(decode_base64_node("aGVsbG8="), b"hello".to_vec());
    }
}
