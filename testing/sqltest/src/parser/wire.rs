//! Parses the body and the decorators of a `@wire` test. Each body line is one
//! frontend message of the PostgreSQL wire protocol, or a `@conn NAME` line.

use super::ast::WireStep;

/// Parses the body of a `@wire` test into its steps.
pub(super) fn parse_body(body: &str) -> Result<Vec<WireStep>, String> {
    let mut steps = Vec::new();
    // The tag of the last message that is not a COPY message. COPY messages
    // (`d`, `c`, `f`) can follow the `Q` or `S` that starts the COPY.
    let mut last_tag = None;
    for line in body.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let step = parse_line(line).map_err(|e| format!("@wire line `{line}`: {e}"))?;
        if let WireStep::Message { tag, .. } = &step
            && !matches!(tag, b'd' | b'c' | b'f')
        {
            last_tag = Some(*tag);
        }
        steps.push(step);
    }
    match last_tag {
        Some(b'Q' | b'S') => Ok(steps),
        Some(_) => Err(
            "the last message of a @wire test must be `Q` or `S` (COPY messages can follow it), \
             because the runner reads the answers of the server only after these messages"
                .to_string(),
        ),
        None => Err("a @wire test needs at least one message".to_string()),
    }
}

/// Parses the argument of `@params`: names separated by commas or spaces.
pub(super) fn parse_params(arg: &str) -> Result<Vec<String>, String> {
    let names: Vec<String> = arg
        .split([',', ' ', '\t'])
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect();
    if names.is_empty() {
        return Err("@params needs at least one parameter name".to_string());
    }
    Ok(names)
}

/// Parses the argument of `@startup`: `key=value` pairs separated by spaces.
/// A value can be a double-quoted string.
pub(super) fn parse_startup(arg: &str) -> Result<Vec<(String, String)>, String> {
    let mut pairs = Vec::new();
    let mut rest = arg.trim_start();
    while !rest.is_empty() {
        let (key, after_key) = rest
            .split_once('=')
            .ok_or_else(|| format!("@startup expects key=value, got `{rest}`"))?;
        if key.is_empty() || key.contains(char::is_whitespace) {
            return Err(format!("@startup expects key=value, got `{rest}`"));
        }
        if key == "database" {
            return Err(
                "@startup cannot set `database`: each backend gives each test its own database"
                    .to_string(),
            );
        }
        let (value, after_value) = if let Some(quoted) = after_key.strip_prefix('"') {
            let (bytes, after) = parse_quoted(quoted)?;
            let value = String::from_utf8(bytes)
                .map_err(|_| "a @startup value must be valid UTF-8".to_string())?;
            (value, after)
        } else {
            let end = after_key
                .find(char::is_whitespace)
                .unwrap_or(after_key.len());
            (after_key[..end].to_string(), &after_key[end..])
        };
        pairs.push((key.to_string(), value));
        rest = after_value.trim_start();
    }
    if pairs.is_empty() {
        return Err("@startup needs at least one key=value pair".to_string());
    }
    Ok(pairs)
}

fn parse_line(line: &str) -> Result<WireStep, String> {
    let (command, rest) = line
        .split_once(char::is_whitespace)
        .map_or((line, ""), |(command, rest)| (command, rest.trim_start()));
    if command == "@conn" {
        let name = rest.trim();
        if name.is_empty() || name.contains(char::is_whitespace) {
            return Err("expected `@conn NAME`".to_string());
        }
        return Ok(WireStep::Conn(name.to_string()));
    }
    if command == "@reopen" {
        return Err("@reopen does not work in a @wire test".to_string());
    }
    // A Query takes the rest of the line as it is, also an empty rest.
    if command == "Q" {
        let mut body = Vec::new();
        push_cstr(&mut body, rest.as_bytes());
        return Ok(WireStep::Message { tag: b'Q', body });
    }
    if command == "X" {
        let (tag, hex) = rest.split_once(char::is_whitespace).unwrap_or((rest, ""));
        let &[tag] = tag.as_bytes() else {
            return Err("expected `X <tag-char> <hex body>`".to_string());
        };
        let hex: String = hex.split_whitespace().collect();
        return Ok(WireStep::Message {
            tag,
            body: decode_hex(&hex)?,
        });
    }
    let words = split_words(rest)?;
    let mut args = words.into_iter();
    let mut body = Vec::new();
    let tag = match command {
        "P" => {
            push_cstr(&mut body, &name(args.next())?);
            let Some(Word::Quoted(sql)) = args.next() else {
                return Err("expected `P <stmt> \"<sql>\" [oid ...]`".to_string());
            };
            push_cstr(&mut body, &sql);
            let oids = args
                .by_ref()
                .map(|word| match word {
                    Word::Bare(oid) => oid
                        .parse::<u32>()
                        .map_err(|_| format!("bad type OID `{oid}`")),
                    _ => Err("a type OID is a number".to_string()),
                })
                .collect::<Result<Vec<u32>, String>>()?;
            push_i16(&mut body, count(oids.len())?);
            for oid in oids {
                body.extend_from_slice(&oid.to_be_bytes());
            }
            b'P'
        }
        "B" => {
            push_cstr(&mut body, &name(args.next())?);
            push_cstr(&mut body, &name(args.next())?);
            let mut args = args.by_ref().peekable();
            let result_format = match args.peek() {
                Some(Word::Bare(word)) if word.starts_with("rfmt=") => {
                    let format = match &word["rfmt=".len()..] {
                        "0" => 0,
                        "1" => 1,
                        other => return Err(format!("rfmt is 0 or 1, got `{other}`")),
                    };
                    args.next();
                    Some(format)
                }
                _ => None,
            };
            // None is a NULL parameter. The bool is true for the binary format.
            let params = args
                .map(|word| match word {
                    Word::Quoted(text) => Ok(Some((text, false))),
                    Word::Hex(bytes) => Ok(Some((bytes, true))),
                    Word::Bare(word) if word == "NULL" => Ok(None),
                    Word::Bare(word) => Err(format!(
                        "a parameter is \"text\", NULL or x\"hex\", got `{word}`"
                    )),
                })
                .collect::<Result<Vec<_>, String>>()?;
            if params.iter().flatten().any(|(_, binary)| *binary) {
                push_i16(&mut body, count(params.len())?);
                for param in &params {
                    let binary = matches!(param, Some((_, true)));
                    push_i16(&mut body, i16::from(binary));
                }
            } else {
                push_i16(&mut body, 0);
            }
            push_i16(&mut body, count(params.len())?);
            for param in &params {
                match param {
                    Some((value, _)) => {
                        let len = i32::try_from(value.len())
                            .map_err(|_| "a parameter is too long".to_string())?;
                        body.extend_from_slice(&len.to_be_bytes());
                        body.extend_from_slice(value);
                    }
                    None => body.extend_from_slice(&(-1i32).to_be_bytes()),
                }
            }
            match result_format {
                Some(format) => {
                    push_i16(&mut body, 1);
                    push_i16(&mut body, format);
                }
                None => push_i16(&mut body, 0),
            }
            b'B'
        }
        "D" | "C" => {
            let kind = match args.next() {
                Some(Word::Bare(kind)) if kind == "S" || kind == "P" => kind.as_bytes()[0],
                _ => return Err(format!("expected `{command} S|P <name>`")),
            };
            body.push(kind);
            push_cstr(&mut body, &name(args.next())?);
            command.as_bytes()[0]
        }
        "E" => {
            push_cstr(&mut body, &name(args.next())?);
            let max_rows = match args.next() {
                Some(Word::Bare(rows)) => rows
                    .parse::<i32>()
                    .map_err(|_| format!("bad row count `{rows}`"))?,
                Some(_) => return Err("the row count of `E` is a number".to_string()),
                None => 0,
            };
            body.extend_from_slice(&max_rows.to_be_bytes());
            b'E'
        }
        "d" => {
            let Some(Word::Quoted(data)) = args.next() else {
                return Err("expected `d \"<text>\"`".to_string());
            };
            body = data;
            b'd'
        }
        "f" => {
            let Some(Word::Quoted(message)) = args.next() else {
                return Err("expected `f \"<message>\"`".to_string());
            };
            push_cstr(&mut body, &message);
            b'f'
        }
        "S" => b'S',
        "c" => b'c',
        other => return Err(format!("unknown message `{other}`")),
    };
    if args.next().is_some() {
        return Err("too many arguments".to_string());
    }
    Ok(WireStep::Message { tag, body })
}

/// One argument of a message line.
enum Word {
    /// A word without quotes
    Bare(String),
    /// `"..."`, with its escapes decoded
    Quoted(Vec<u8>),
    /// `x"..."`, the bytes that the hex digits give
    Hex(Vec<u8>),
}

fn split_words(mut rest: &str) -> Result<Vec<Word>, String> {
    let mut words = Vec::new();
    loop {
        rest = rest.trim_start();
        if rest.is_empty() {
            return Ok(words);
        }
        if let Some(quoted) = rest.strip_prefix('"') {
            let (bytes, after) = parse_quoted(quoted)?;
            words.push(Word::Quoted(bytes));
            rest = after;
        } else if let Some(quoted) = rest.strip_prefix("x\"") {
            let (bytes, after) = parse_quoted(quoted)?;
            let hex = String::from_utf8(bytes).map_err(|_| "bad hex string".to_string())?;
            words.push(Word::Hex(decode_hex(&hex)?));
            rest = after;
        } else {
            let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
            words.push(Word::Bare(rest[..end].to_string()));
            rest = &rest[end..];
        }
    }
}

/// Decodes a string that starts after its opening `"`. Returns the bytes and
/// the text after the closing `"`.
fn parse_quoted(text: &str) -> Result<(Vec<u8>, &str), String> {
    let mut bytes = Vec::new();
    let mut chars = text.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '"' => return Ok((bytes, &text[i + 1..])),
            '\\' => match chars.next().map(|(_, c)| c) {
                Some('\\') => bytes.push(b'\\'),
                Some('"') => bytes.push(b'"'),
                Some('n') => bytes.push(b'\n'),
                Some('t') => bytes.push(b'\t'),
                Some('r') => bytes.push(b'\r'),
                Some('0') => bytes.push(0),
                Some('x') => {
                    let hex: String = chars.by_ref().take(2).map(|(_, c)| c).collect();
                    bytes.extend(decode_hex(&hex)?);
                }
                other => return Err(format!("unknown escape `\\{}`", other.unwrap_or(' '))),
            },
            c => bytes.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes()),
        }
    }
    Err("a string has no closing `\"`".to_string())
}

fn decode_hex(hex: &str) -> Result<Vec<u8>, String> {
    if !hex.len().is_multiple_of(2) || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("bad hex `{hex}`"));
    }
    Ok((0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("checked hex digits"))
        .collect())
}

/// The name of a statement or a portal: a bare word, or a quoted string. `""`
/// is the unnamed statement or portal.
fn name(word: Option<Word>) -> Result<Vec<u8>, String> {
    match word {
        Some(Word::Bare(name)) => Ok(name.into_bytes()),
        Some(Word::Quoted(name)) => Ok(name),
        _ => Err("expected a statement or portal name (`\"\"` for the unnamed one)".to_string()),
    }
}

fn count(n: usize) -> Result<i16, String> {
    i16::try_from(n).map_err(|_| "too many values".to_string())
}

fn push_i16(body: &mut Vec<u8>, value: i16) {
    body.extend_from_slice(&value.to_be_bytes());
}

fn push_cstr(body: &mut Vec<u8>, text: &[u8]) {
    body.extend_from_slice(text);
    body.push(0);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn message(line: &str) -> (u8, Vec<u8>) {
        match parse_line(line).unwrap() {
            WireStep::Message { tag, body } => (tag, body),
            step => panic!("expected a message, got {step:?}"),
        }
    }

    #[test]
    fn query_takes_the_rest_of_the_line() {
        assert_eq!(
            message("Q SELECT 'a b'"),
            (b'Q', b"SELECT 'a b'\0".to_vec())
        );
        assert_eq!(message("Q"), (b'Q', b"\0".to_vec()));
    }

    #[test]
    fn parse_has_a_name_a_query_and_type_oids() {
        let mut expected = b"s1\0SELECT $1\0".to_vec();
        expected.extend_from_slice(&[0, 1, 0, 0, 0, 23]);
        assert_eq!(message(r#"P s1 "SELECT $1" 23"#), (b'P', expected));
        assert_eq!(
            message(r#"P "" "SELECT \"x\"""#),
            (b'P', b"\0SELECT \"x\"\0\0\0".to_vec())
        );
    }

    #[test]
    fn bind_encodes_text_null_and_binary_parameters() {
        let mut expected = b"\0s1\0".to_vec();
        expected.extend_from_slice(&[0, 0]); // all parameters are text
        expected.extend_from_slice(&[0, 2]);
        expected.extend_from_slice(&[0, 0, 0, 1, b'7']);
        expected.extend_from_slice(&[0xff, 0xff, 0xff, 0xff]);
        expected.extend_from_slice(&[0, 1, 0, 1]); // binary results
        assert_eq!(message(r#"B "" s1 rfmt=1 "7" NULL"#), (b'B', expected));

        let mut expected = b"p\0\0".to_vec();
        expected.extend_from_slice(&[0, 2, 0, 0, 0, 1]); // text, binary
        expected.extend_from_slice(&[0, 2]);
        expected.extend_from_slice(&[0, 0, 0, 1, b'a']);
        expected.extend_from_slice(&[0, 0, 0, 4, 0, 0, 0, 7]);
        expected.extend_from_slice(&[0, 0]);
        assert_eq!(message(r#"B p "" "a" x"00000007""#), (b'B', expected));
    }

    #[test]
    fn describe_execute_close_sync_and_copy() {
        assert_eq!(message("D S s1"), (b'D', b"Ss1\0".to_vec()));
        assert_eq!(message(r#"D P """#), (b'D', b"P\0".to_vec()));
        assert_eq!(message(r#"E "" 2"#), (b'E', b"\0\0\0\0\x02".to_vec()));
        assert_eq!(message("E p"), (b'E', b"p\0\0\0\0\0".to_vec()));
        assert_eq!(message("C P p"), (b'C', b"Pp\0".to_vec()));
        assert_eq!(message("S"), (b'S', Vec::new()));
        assert_eq!(message(r#"d "1\t\x41\n""#), (b'd', b"1\tA\n".to_vec()));
        assert_eq!(message("c"), (b'c', Vec::new()));
        assert_eq!(message(r#"f "stop""#), (b'f', b"stop\0".to_vec()));
    }

    #[test]
    fn raw_message_takes_a_tag_and_hex() {
        assert_eq!(message("X H"), (b'H', Vec::new()));
        assert_eq!(message("X F 0001 02"), (b'F', vec![0, 1, 2]));
    }

    #[test]
    fn bad_lines_are_rejected() {
        for line in [
            "Z",
            "S extra",
            "P s1 SELECT",
            r#"B "" s1 rfmt=2"#,
            r#"B "" s1 7"#,
            "D X s1",
            r#"d "no end"#,
            r#"d "\q""#,
            "X HH",
            "X H 0",
            "@reopen",
        ] {
            assert!(parse_line(line).is_err(), "`{line}` must be rejected");
        }
    }

    #[test]
    fn body_ends_with_a_query_or_a_sync() {
        let steps = parse_body("@conn a\n# comment\n\nQ COPY t FROM STDIN\nd \"1\\n\"\nc").unwrap();
        assert_eq!(steps.len(), 4);
        assert_eq!(steps[0], WireStep::Conn("a".to_string()));
        assert!(parse_body("P \"\" \"SELECT 1\"\nB \"\" \"\"\nE \"\"").is_err());
        assert!(parse_body("# nothing").is_err());
    }

    #[test]
    fn startup_and_params() {
        assert_eq!(
            parse_startup(r#"application_name=x options="-c a=b""#).unwrap(),
            [
                ("application_name".to_string(), "x".to_string()),
                ("options".to_string(), "-c a=b".to_string())
            ]
        );
        assert!(parse_startup("database=x").is_err());
        assert!(parse_startup("novalue").is_err());
        assert_eq!(
            parse_params("TimeZone, DateStyle").unwrap(),
            ["TimeZone", "DateStyle"]
        );
        assert!(parse_params("").is_err());
    }
}
