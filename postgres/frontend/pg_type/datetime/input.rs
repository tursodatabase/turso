//! Reads the text of a date or a timestamp: PostgreSQL's `ParseDateTime` and
//! `DecodeDateTime` of datetime.c with the DateStyle `ISO, MDY`.

use super::super::is_c_space;
use super::calendar::{
    date2j, days_in_month, is_valid_julian, j2date, time_overflows, timestamp_to_tm, Tm,
    HOURS_PER_DAY, SECS_PER_MINUTE, UNIX_EPOCH_JDATE, UNIX_TO_POSTGRES_SECONDS, USECS_PER_DAY,
    USECS_PER_SEC,
};
use super::zones::{abbreviation, Abbreviation};
use turso_pg_tz::{FoundZone, Zone};

pub(super) enum DateTimeError {
    BadFormat,
    FieldOverflow,
    MonthDayFieldOverflow,
    TimeZoneDisplacementOverflow,
    BadTimeZone(String),
    NotSupported(String),
}

type Parsed<T> = Result<T, DateTimeError>;

/// What a text says: a date and time, or one of the special values.
pub(super) enum Decoded {
    Date { tm: Tm, fsec: i32, tz: i32 },
    Epoch,
    Late,
    Early,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FieldType {
    Number,
    String,
    Date,
    Time,
    Tz,
    Special,
}

pub(super) struct Field {
    pub(super) kind: FieldType,
    pub(super) text: String,
}

const MAX_DATE_FIELDS: usize = 25;

const BIT_MONTH: u32 = 1 << 1;
const BIT_YEAR: u32 = 1 << 2;
const BIT_DAY: u32 = 1 << 3;
const BIT_TZ: u32 = 1 << 5;
const BIT_DTZ: u32 = 1 << 6;
const BIT_DYNTZ: u32 = 1 << 7;
const BIT_AMPM: u32 = 1 << 9;
const BIT_HOUR: u32 = 1 << 10;
const BIT_MINUTE: u32 = 1 << 11;
const BIT_SECOND: u32 = 1 << 12;
const BIT_MILLISECOND: u32 = 1 << 13;
const BIT_MICROSECOND: u32 = 1 << 14;
const BIT_DOY: u32 = 1 << 15;
const BIT_DOW: u32 = 1 << 16;
const BIT_ADBC: u32 = 1 << 18;
const BIT_DTZMOD: u32 = 1 << 28;
pub(super) const DATE_MASK: u32 = BIT_YEAR | BIT_MONTH | BIT_DAY;
const TIME_MASK: u32 = BIT_HOUR | BIT_MINUTE | BIT_SECOND | BIT_MILLISECOND | BIT_MICROSECOND;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Prefix {
    None,
    Julian,
    Time,
    Other,
}

#[derive(Clone, Copy)]
enum Token {
    Late,
    Early,
    Epoch,
    Now,
    Yesterday,
    Today,
    Tomorrow,
    Zulu,
    Month(i32),
    Dow,
    Am,
    Pm,
    Ad,
    Bc,
    Julian,
    OtherUnits,
    IsoTime,
    Ignore,
    DstModifier,
}

/// The rows of `datetktbl`, sorted by name.
const TOKENS: &[(&str, Token)] = &[
    ("+infinity", Token::Late),
    ("-infinity", Token::Early),
    ("ad", Token::Ad),
    ("allballs", Token::Zulu),
    ("am", Token::Am),
    ("apr", Token::Month(4)),
    ("april", Token::Month(4)),
    ("at", Token::Ignore),
    ("aug", Token::Month(8)),
    ("august", Token::Month(8)),
    ("bc", Token::Bc),
    ("d", Token::OtherUnits),
    ("dec", Token::Month(12)),
    ("december", Token::Month(12)),
    ("dow", Token::OtherUnits),
    ("doy", Token::OtherUnits),
    ("dst", Token::DstModifier),
    ("epoch", Token::Epoch),
    ("feb", Token::Month(2)),
    ("february", Token::Month(2)),
    ("fri", Token::Dow),
    ("friday", Token::Dow),
    ("h", Token::OtherUnits),
    ("infinity", Token::Late),
    ("isodow", Token::OtherUnits),
    ("isoyear", Token::OtherUnits),
    ("j", Token::Julian),
    ("jan", Token::Month(1)),
    ("january", Token::Month(1)),
    ("jd", Token::Julian),
    ("jul", Token::Month(7)),
    ("julian", Token::Julian),
    ("july", Token::Month(7)),
    ("jun", Token::Month(6)),
    ("june", Token::Month(6)),
    ("m", Token::OtherUnits),
    ("mar", Token::Month(3)),
    ("march", Token::Month(3)),
    ("may", Token::Month(5)),
    ("mm", Token::OtherUnits),
    ("mon", Token::Dow),
    ("monday", Token::Dow),
    ("nov", Token::Month(11)),
    ("november", Token::Month(11)),
    ("now", Token::Now),
    ("oct", Token::Month(10)),
    ("october", Token::Month(10)),
    ("on", Token::Ignore),
    ("pm", Token::Pm),
    ("s", Token::OtherUnits),
    ("sat", Token::Dow),
    ("saturday", Token::Dow),
    ("sep", Token::Month(9)),
    ("sept", Token::Month(9)),
    ("september", Token::Month(9)),
    ("sun", Token::Dow),
    ("sunday", Token::Dow),
    ("t", Token::IsoTime),
    ("thu", Token::Dow),
    ("thur", Token::Dow),
    ("thurs", Token::Dow),
    ("thursday", Token::Dow),
    ("today", Token::Today),
    ("tomorrow", Token::Tomorrow),
    ("tue", Token::Dow),
    ("tues", Token::Dow),
    ("tuesday", Token::Dow),
    ("wed", Token::Dow),
    ("wednesday", Token::Dow),
    ("weds", Token::Dow),
    ("y", Token::OtherUnits),
    ("yesterday", Token::Yesterday),
];

/// What a word of `datetktbl` stands for in an interval.
pub(super) enum Special {
    Late,
    Early,
    Ignore,
    Other,
}

/// The kind of `word` in `datetktbl`, or None when the table has no such word.
pub(super) fn special_word(word: &str) -> Option<Special> {
    lookup_token(word).map(|token| match token {
        Token::Late => Special::Late,
        Token::Early => Special::Early,
        Token::Ignore => Special::Ignore,
        _ => Special::Other,
    })
}

fn lookup_token(word: &str) -> Option<Token> {
    TOKENS
        .binary_search_by(|(name, _)| (*name).cmp(word))
        .ok()
        .map(|index| TOKENS[index].1)
}

/// The date and time that `text` says. `buffer_len` is the size of the buffer
/// that PostgreSQL reads the fields into, which limits the length of the text.
/// `now` is the clock as a timestamp, for `now`, `today`, `tomorrow` and
/// `yesterday`. `session` is the time zone of a text that has none.
pub(super) fn decode(
    text: &str,
    buffer_len: usize,
    now: Option<i64>,
    session: &Zone,
) -> Parsed<Decoded> {
    let fields = parse_fields(text, buffer_len)?;
    decode_fields(&fields, now, session)
}

/// The time of day that `text` says, in microseconds, as `time_in` reads it:
/// `DecodeTimeOnly`. A date and a time zone are read and left out.
pub(super) fn decode_time_of_day(
    text: &str,
    buffer_len: usize,
    now: Option<i64>,
    session: &Zone,
) -> Parsed<i64> {
    let fields = parse_fields(text, buffer_len)?;
    time_of_day(&fields, now, session)
}

fn is_c_punct(byte: u8) -> bool {
    byte.is_ascii_punctuation()
}

pub(super) fn parse_fields(text: &str, buffer_len: usize) -> Parsed<Vec<Field>> {
    if text.contains('\0') {
        return Err(DateTimeError::BadFormat);
    }
    let bytes = text.as_bytes();
    let mut fields: Vec<Field> = Vec::new();
    let mut work = 0usize;
    let mut i = 0usize;
    let at = |i: usize| bytes.get(i).copied().unwrap_or(0);
    while i < bytes.len() {
        let c = bytes[i];
        if is_c_space(c) {
            i += 1;
            continue;
        }
        if fields.len() >= MAX_DATE_FIELDS {
            return Err(DateTimeError::BadFormat);
        }
        let mut field = String::new();
        let kind;
        let take = |i: &mut usize, lower: bool, field: &mut String| {
            let byte = bytes[*i];
            field.push(char::from(if lower {
                byte.to_ascii_lowercase()
            } else {
                byte
            }));
            *i += 1;
        };
        if c.is_ascii_digit() {
            while at(i).is_ascii_digit() {
                take(&mut i, false, &mut field);
            }
            if at(i) == b':' {
                kind = FieldType::Time;
                take(&mut i, false, &mut field);
                while at(i).is_ascii_digit() || at(i) == b':' || at(i) == b'.' {
                    take(&mut i, false, &mut field);
                }
            } else if matches!(at(i), b'-' | b'/' | b'.') {
                let delim = at(i);
                take(&mut i, false, &mut field);
                if at(i).is_ascii_digit() {
                    let mut kind_so_far = if delim == b'.' {
                        FieldType::Number
                    } else {
                        FieldType::Date
                    };
                    while at(i).is_ascii_digit() {
                        take(&mut i, false, &mut field);
                    }
                    if at(i) == delim {
                        kind_so_far = FieldType::Date;
                        take(&mut i, false, &mut field);
                        while at(i).is_ascii_digit() || at(i) == delim {
                            take(&mut i, false, &mut field);
                        }
                    }
                    kind = kind_so_far;
                } else {
                    kind = FieldType::Date;
                    while at(i).is_ascii_alphanumeric() || at(i) == delim {
                        take(&mut i, true, &mut field);
                    }
                }
            } else {
                kind = FieldType::Number;
            }
        } else if c == b'.' {
            take(&mut i, false, &mut field);
            while at(i).is_ascii_digit() {
                take(&mut i, false, &mut field);
            }
            kind = FieldType::Number;
        } else if c.is_ascii_alphabetic() {
            let mut kind_so_far = FieldType::String;
            take(&mut i, true, &mut field);
            while at(i).is_ascii_alphabetic() {
                take(&mut i, true, &mut field);
            }
            let is_date = match at(i) {
                b'-' | b'/' | b'.' => true,
                b'+' | b'0'..=b'9' => lookup_token(&field).is_none(),
                _ => false,
            };
            if is_date {
                kind_so_far = FieldType::Date;
                loop {
                    take(&mut i, true, &mut field);
                    let next = at(i);
                    if !(matches!(next, b'+' | b'-' | b'/' | b'_' | b'.' | b':')
                        || next.is_ascii_alphanumeric())
                    {
                        break;
                    }
                }
            }
            kind = kind_so_far;
        } else if c == b'+' || c == b'-' {
            take(&mut i, false, &mut field);
            while is_c_space(at(i)) {
                i += 1;
            }
            if at(i).is_ascii_digit() {
                kind = FieldType::Tz;
                take(&mut i, false, &mut field);
                while at(i).is_ascii_digit() || matches!(at(i), b':' | b'.' | b'-') {
                    take(&mut i, false, &mut field);
                }
            } else if at(i).is_ascii_alphabetic() {
                kind = FieldType::Special;
                take(&mut i, true, &mut field);
                while at(i).is_ascii_alphabetic() {
                    take(&mut i, true, &mut field);
                }
            } else {
                return Err(DateTimeError::BadFormat);
            }
        } else if is_c_punct(c) {
            i += 1;
            continue;
        } else {
            return Err(DateTimeError::BadFormat);
        }
        work += field.len() + 1;
        if work > buffer_len {
            return Err(DateTimeError::BadFormat);
        }
        fields.push(Field { kind, text: field });
    }
    Ok(fields)
}

/// The numbers of a date and time as the fields set them.
#[derive(Default)]
struct Parts {
    tm: Tm,
    fsec: i32,
    is2digits: bool,
}

enum DecodedKind {
    Date,
    Epoch,
    Late,
    Early,
}

fn decode_fields(fields: &[Field], now: Option<i64>, session: &Zone) -> Parsed<Decoded> {
    let mut fmask = 0u32;
    let mut prefix = Prefix::None;
    let mut meridian: Option<bool> = None;
    let mut have_text_month = false;
    let mut is_julian = false;
    let mut bc = false;
    let mut parts = Parts::default();
    let mut tz = 0i32;
    let mut named_zone: Option<FoundZone> = None;
    let mut abbreviation_zone: Option<AbbreviationZone> = None;
    let mut kind = DecodedKind::Date;

    for field in fields {
        let tmask: u32;
        match field.kind {
            FieldType::Date => {
                if prefix == Prefix::Julian {
                    let scanned = strtoint(&field.text);
                    if scanned.overflow || scanned.value < 0 {
                        return Err(DateTimeError::FieldOverflow);
                    }
                    let (year, mon, mday) = j2date(scanned.value);
                    parts.tm.year = year;
                    parts.tm.mon = mon;
                    parts.tm.mday = mday;
                    is_julian = true;
                    tz = decode_timezone(scanned.rest)?;
                    tmask = DATE_MASK | TIME_MASK | BIT_TZ;
                    prefix = Prefix::None;
                } else if prefix != Prefix::None
                    || (fmask & (BIT_MONTH | BIT_DAY)) == (BIT_MONTH | BIT_DAY)
                {
                    if field.text.as_bytes()[0].is_ascii_digit() || prefix != Prefix::None {
                        if prefix != Prefix::None {
                            if prefix != Prefix::Time {
                                return Err(DateTimeError::BadFormat);
                            }
                            prefix = Prefix::None;
                        }
                        if (fmask & TIME_MASK) == TIME_MASK {
                            return Err(DateTimeError::BadFormat);
                        }
                        let Some(dash) = field.text.find('-') else {
                            return Err(DateTimeError::BadFormat);
                        };
                        tz = decode_timezone(&field.text[dash..])?;
                        let mask = decode_number_field(&field.text[..dash], fmask, &mut parts)?;
                        tmask = mask | BIT_TZ;
                    } else {
                        named_zone = Some(find_zone(&field.text)?);
                        tmask = BIT_TZ;
                    }
                } else {
                    tmask = decode_date(&field.text, fmask, &mut parts)?;
                }
            }
            FieldType::Time => {
                if prefix != Prefix::None {
                    if prefix != Prefix::Time {
                        return Err(DateTimeError::BadFormat);
                    }
                    prefix = Prefix::None;
                }
                tmask = decode_time(&field.text, &mut parts)?;
                if time_overflows(parts.tm.hour, parts.tm.min, parts.tm.sec, parts.fsec) {
                    return Err(DateTimeError::FieldOverflow);
                }
            }
            FieldType::Tz => {
                tz = decode_timezone(&field.text)?;
                tmask = BIT_TZ;
            }
            FieldType::Number => {
                if prefix != Prefix::None {
                    let scanned = strtoint(&field.text);
                    if scanned.overflow {
                        return Err(DateTimeError::FieldOverflow);
                    }
                    if !scanned.rest.is_empty() && !scanned.rest.starts_with('.') {
                        return Err(DateTimeError::BadFormat);
                    }
                    match prefix {
                        Prefix::Julian => {
                            if scanned.value < 0 {
                                return Err(DateTimeError::FieldOverflow);
                            }
                            let mut mask = DATE_MASK;
                            let (year, mon, mday) = j2date(scanned.value);
                            parts.tm.year = year;
                            parts.tm.mon = mon;
                            parts.tm.mday = mday;
                            is_julian = true;
                            if scanned.rest.starts_with('.') {
                                let fraction = parse_fraction(scanned.rest)?;
                                let time = fraction * USECS_PER_DAY as f64;
                                set_time_of_day(&mut parts, time);
                                mask |= TIME_MASK;
                            }
                            tmask = mask;
                        }
                        Prefix::Time => {
                            let mask =
                                decode_number_field(&field.text, fmask | DATE_MASK, &mut parts)?;
                            if mask != TIME_MASK {
                                return Err(DateTimeError::BadFormat);
                            }
                            tmask = mask;
                        }
                        _ => return Err(DateTimeError::BadFormat),
                    }
                    prefix = Prefix::None;
                    kind = DecodedKind::Date;
                } else {
                    let flen = field.text.len();
                    let dot = field.text.find('.');
                    tmask = if dot.is_some() && fmask & DATE_MASK == 0 {
                        decode_date(&field.text, fmask, &mut parts)?
                    } else if dot.is_some_and(|dot| dot > 2)
                        || flen >= 6 && (fmask & DATE_MASK == 0 || fmask & TIME_MASK == 0)
                    {
                        decode_number_field(&field.text, fmask, &mut parts)?
                    } else {
                        decode_number(&field.text, have_text_month, fmask, &mut parts)?
                    };
                }
            }
            FieldType::String | FieldType::Special => {
                let mut mask;
                if let Some(abbreviation) = abbreviation(&field.text) {
                    match abbreviation {
                        Abbreviation::Fixed { offset, is_dst } => {
                            tz = -offset;
                            mask = if is_dst { BIT_DTZ | BIT_TZ } else { BIT_TZ };
                        }
                        Abbreviation::Zone(name) => {
                            abbreviation_zone = Some(AbbreviationZone::new(name, &field.text));
                            mask = BIT_DYNTZ | BIT_TZ;
                        }
                    }
                } else {
                    match lookup_token(&field.text) {
                        None => {
                            named_zone = Some(
                                turso_pg_tz::lookup(&field.text).ok_or(DateTimeError::BadFormat)?,
                            );
                            mask = BIT_TZ;
                        }
                        Some(Token::Ignore) => continue,
                        Some(token) => match token {
                            Token::Now | Token::Today | Token::Tomorrow | Token::Yesterday => {
                                let clock = if matches!(token, Token::Now) {
                                    now
                                } else {
                                    now.map(|now| in_zone(now, session))
                                };
                                let Some((now_tm, now_fsec)) = clock.and_then(timestamp_to_tm)
                                else {
                                    return Err(DateTimeError::NotSupported(format!(
                                        "the value \"{}\" is not supported",
                                        field.text
                                    )));
                                };
                                kind = DecodedKind::Date;
                                if matches!(token, Token::Now) {
                                    mask = DATE_MASK | TIME_MASK | BIT_TZ;
                                    parts.tm = now_tm;
                                    parts.fsec = now_fsec;
                                    tz = 0;
                                } else {
                                    mask = DATE_MASK;
                                    let shift = match token {
                                        Token::Yesterday => -1,
                                        Token::Tomorrow => 1,
                                        _ => 0,
                                    };
                                    let julian = date2j(now_tm.year, now_tm.mon, now_tm.mday);
                                    (parts.tm.year, parts.tm.mon, parts.tm.mday) =
                                        j2date(julian + shift);
                                }
                            }
                            Token::Zulu => {
                                mask = TIME_MASK | BIT_TZ;
                                kind = DecodedKind::Date;
                                parts.tm.hour = 0;
                                parts.tm.min = 0;
                                parts.tm.sec = 0;
                                tz = 0;
                            }
                            Token::Epoch => {
                                mask = DATE_MASK | TIME_MASK | BIT_TZ;
                                kind = DecodedKind::Epoch;
                            }
                            Token::Late => {
                                mask = DATE_MASK | TIME_MASK | BIT_TZ;
                                kind = DecodedKind::Late;
                            }
                            Token::Early => {
                                mask = DATE_MASK | TIME_MASK | BIT_TZ;
                                kind = DecodedKind::Early;
                            }
                            Token::Month(month) => {
                                mask = BIT_MONTH;
                                if fmask & BIT_MONTH != 0
                                    && !have_text_month
                                    && fmask & BIT_DAY == 0
                                    && (1..=31).contains(&parts.tm.mon)
                                {
                                    parts.tm.mday = parts.tm.mon;
                                    mask = BIT_DAY;
                                }
                                have_text_month = true;
                                parts.tm.mon = month;
                            }
                            Token::DstModifier => {
                                mask = BIT_DTZMOD | BIT_DTZ;
                                tz -= 3600;
                            }
                            Token::Am | Token::Pm => {
                                mask = BIT_AMPM;
                                meridian = Some(matches!(token, Token::Pm));
                            }
                            Token::Ad | Token::Bc => {
                                mask = BIT_ADBC;
                                bc = matches!(token, Token::Bc);
                            }
                            Token::Dow => mask = BIT_DOW,
                            Token::Julian | Token::OtherUnits => {
                                mask = 0;
                                if prefix != Prefix::None {
                                    return Err(DateTimeError::BadFormat);
                                }
                                prefix = if matches!(token, Token::Julian) {
                                    Prefix::Julian
                                } else {
                                    Prefix::Other
                                };
                            }
                            Token::IsoTime => {
                                mask = 0;
                                if fmask & DATE_MASK != DATE_MASK || prefix != Prefix::None {
                                    return Err(DateTimeError::BadFormat);
                                }
                                prefix = Prefix::Time;
                            }
                            Token::Ignore => unreachable!("handled above"),
                        },
                    }
                }
                tmask = mask;
            }
        }
        if tmask & fmask != 0 {
            return Err(DateTimeError::BadFormat);
        }
        fmask |= tmask;
    }

    if prefix != Prefix::None {
        return Err(DateTimeError::BadFormat);
    }

    match kind {
        DecodedKind::Epoch => return Ok(Decoded::Epoch),
        DecodedKind::Late => return Ok(Decoded::Late),
        DecodedKind::Early => return Ok(Decoded::Early),
        DecodedKind::Date => {}
    }

    validate_date(fmask, is_julian, parts.is2digits, bc, &mut parts.tm)?;

    if let Some(pm) = meridian {
        if parts.tm.hour > HOURS_PER_DAY / 2 {
            return Err(DateTimeError::FieldOverflow);
        }
        if !pm && parts.tm.hour == HOURS_PER_DAY / 2 {
            parts.tm.hour = 0;
        } else if pm && parts.tm.hour != HOURS_PER_DAY / 2 {
            parts.tm.hour += HOURS_PER_DAY / 2;
        }
    }

    if fmask & DATE_MASK != DATE_MASK {
        return Err(DateTimeError::BadFormat);
    }

    if fmask & BIT_TZ == 0 && fmask & BIT_DTZMOD != 0 {
        return Err(DateTimeError::BadFormat);
    }

    if let Some(found) = &named_zone {
        if fmask & BIT_DTZMOD != 0 {
            return Err(DateTimeError::BadFormat);
        }
        tz = seconds_west(found.zone(), &parts.tm);
    } else if let Some(abbreviation) = &abbreviation_zone {
        if fmask & BIT_DTZMOD != 0 {
            return Err(DateTimeError::BadFormat);
        }
        tz = abbreviation.seconds_west(&parts.tm);
    } else if fmask & BIT_TZ == 0 {
        tz = seconds_west(session, &parts.tm);
    }

    Ok(Decoded::Date {
        tm: parts.tm,
        fsec: parts.fsec,
        tz,
    })
}

fn time_of_day(fields: &[Field], now: Option<i64>, session: &Zone) -> Parsed<i64> {
    let count = fields.len();
    let mut fmask = 0u32;
    let mut prefix = Prefix::None;
    let mut meridian: Option<bool> = None;
    let mut is_julian = false;
    let mut bc = false;
    let mut parts = Parts::default();
    let mut named_zone: Option<FoundZone> = None;
    let mut abbreviation_zone: Option<AbbreviationZone> = None;

    for (index, field) in fields.iter().enumerate() {
        let tmask: u32;
        match field.kind {
            FieldType::Date => {
                if index == 0
                    && count >= 2
                    && (fields[count - 1].kind == FieldType::Date
                        || fields[1].kind == FieldType::Time)
                {
                    tmask = decode_date(&field.text, fmask, &mut parts)?;
                } else if field.text.as_bytes()[0].is_ascii_digit() {
                    if (fmask & TIME_MASK) == TIME_MASK {
                        return Err(DateTimeError::BadFormat);
                    }
                    let Some(dash) = field.text.find('-') else {
                        return Err(DateTimeError::BadFormat);
                    };
                    decode_timezone(&field.text[dash..])?;
                    let mask =
                        decode_number_field(&field.text[..dash], fmask | DATE_MASK, &mut parts)?;
                    tmask = mask | BIT_TZ;
                } else {
                    named_zone = Some(find_zone(&field.text)?);
                    tmask = BIT_TZ;
                }
            }
            FieldType::Time => {
                if prefix != Prefix::None {
                    if prefix != Prefix::Time {
                        return Err(DateTimeError::BadFormat);
                    }
                    prefix = Prefix::None;
                }
                tmask = decode_time(&field.text, &mut parts)?;
            }
            FieldType::Tz => {
                decode_timezone(&field.text)?;
                tmask = BIT_TZ;
            }
            FieldType::Number => {
                if prefix != Prefix::None {
                    let scanned = strtoint(&field.text);
                    if scanned.overflow {
                        return Err(DateTimeError::FieldOverflow);
                    }
                    if !scanned.rest.is_empty() && !scanned.rest.starts_with('.') {
                        return Err(DateTimeError::BadFormat);
                    }
                    match prefix {
                        Prefix::Julian => {
                            if scanned.value < 0 {
                                return Err(DateTimeError::FieldOverflow);
                            }
                            let mut mask = DATE_MASK;
                            let (year, mon, mday) = j2date(scanned.value);
                            parts.tm.year = year;
                            parts.tm.mon = mon;
                            parts.tm.mday = mday;
                            is_julian = true;
                            if scanned.rest.starts_with('.') {
                                let fraction = parse_fraction(scanned.rest)?;
                                set_time_of_day(&mut parts, fraction * USECS_PER_DAY as f64);
                                mask |= TIME_MASK;
                            }
                            tmask = mask;
                        }
                        Prefix::Time => {
                            let mask =
                                decode_number_field(&field.text, fmask | DATE_MASK, &mut parts)?;
                            if mask != TIME_MASK {
                                return Err(DateTimeError::BadFormat);
                            }
                            tmask = mask;
                        }
                        _ => return Err(DateTimeError::BadFormat),
                    }
                    prefix = Prefix::None;
                } else {
                    let flen = field.text.len();
                    tmask = if let Some(dot) = field.text.find('.') {
                        if index == 0 && count >= 2 && fields[count - 1].kind == FieldType::Date {
                            decode_date(&field.text, fmask, &mut parts)?
                        } else if dot > 2 {
                            decode_number_field(&field.text, fmask | DATE_MASK, &mut parts)?
                        } else {
                            return Err(DateTimeError::BadFormat);
                        }
                    } else if flen > 4 {
                        decode_number_field(&field.text, fmask | DATE_MASK, &mut parts)?
                    } else {
                        decode_number(&field.text, false, fmask | DATE_MASK, &mut parts)?
                    };
                }
            }
            FieldType::String | FieldType::Special => {
                let mask;
                if let Some(abbreviation) = abbreviation(&field.text) {
                    match abbreviation {
                        Abbreviation::Fixed { is_dst, .. } => {
                            mask = if is_dst { BIT_DTZ | BIT_TZ } else { BIT_TZ };
                        }
                        Abbreviation::Zone(name) => {
                            abbreviation_zone = Some(AbbreviationZone::new(name, &field.text));
                            mask = BIT_DYNTZ | BIT_TZ;
                        }
                    }
                } else {
                    match lookup_token(&field.text) {
                        None => {
                            named_zone = Some(
                                turso_pg_tz::lookup(&field.text).ok_or(DateTimeError::BadFormat)?,
                            );
                            mask = BIT_TZ;
                        }
                        Some(Token::Ignore) => continue,
                        Some(Token::Now) => {
                            let clock = now.map(|now| in_zone(now, session));
                            let Some((now_tm, now_fsec)) = clock.and_then(timestamp_to_tm) else {
                                return Err(DateTimeError::NotSupported(format!(
                                    "the value \"{}\" is not supported",
                                    field.text
                                )));
                            };
                            mask = TIME_MASK;
                            parts.tm.hour = now_tm.hour;
                            parts.tm.min = now_tm.min;
                            parts.tm.sec = now_tm.sec;
                            parts.fsec = now_fsec;
                        }
                        Some(Token::Zulu) => {
                            mask = TIME_MASK | BIT_TZ;
                            parts.tm.hour = 0;
                            parts.tm.min = 0;
                            parts.tm.sec = 0;
                        }
                        Some(Token::DstModifier) => mask = BIT_DTZMOD | BIT_DTZ,
                        Some(token @ (Token::Am | Token::Pm)) => {
                            mask = BIT_AMPM;
                            meridian = Some(matches!(token, Token::Pm));
                        }
                        Some(token @ (Token::Ad | Token::Bc)) => {
                            mask = BIT_ADBC;
                            bc = matches!(token, Token::Bc);
                        }
                        Some(token @ (Token::Julian | Token::OtherUnits | Token::IsoTime)) => {
                            mask = 0;
                            if prefix != Prefix::None {
                                return Err(DateTimeError::BadFormat);
                            }
                            prefix = match token {
                                Token::Julian => Prefix::Julian,
                                Token::OtherUnits => Prefix::Other,
                                _ => Prefix::Time,
                            };
                        }
                        Some(_) => return Err(DateTimeError::BadFormat),
                    }
                }
                tmask = mask;
            }
        }
        if tmask & fmask != 0 {
            return Err(DateTimeError::BadFormat);
        }
        fmask |= tmask;
    }

    if prefix != Prefix::None {
        return Err(DateTimeError::BadFormat);
    }

    validate_date(fmask, is_julian, parts.is2digits, bc, &mut parts.tm)?;

    if let Some(pm) = meridian {
        if parts.tm.hour > HOURS_PER_DAY / 2 {
            return Err(DateTimeError::FieldOverflow);
        }
        if !pm && parts.tm.hour == HOURS_PER_DAY / 2 {
            parts.tm.hour = 0;
        } else if pm && parts.tm.hour != HOURS_PER_DAY / 2 {
            parts.tm.hour += HOURS_PER_DAY / 2;
        }
    }

    if time_overflows(parts.tm.hour, parts.tm.min, parts.tm.sec, parts.fsec) {
        return Err(DateTimeError::FieldOverflow);
    }

    if fmask & TIME_MASK != TIME_MASK {
        return Err(DateTimeError::BadFormat);
    }

    if let Some(found) = &named_zone {
        if fmask & BIT_DTZMOD != 0 {
            return Err(DateTimeError::BadFormat);
        }
        if found.zone().fixed_offset().is_none() && fmask & DATE_MASK != DATE_MASK {
            return Err(DateTimeError::BadFormat);
        }
    }

    if abbreviation_zone.is_some()
        && (fmask & BIT_DTZMOD != 0 || !matches!(fmask & DATE_MASK, 0 | DATE_MASK))
    {
        return Err(DateTimeError::BadFormat);
    }

    Ok(
        ((i64::from(parts.tm.hour) * 60 + i64::from(parts.tm.min)) * 60 + i64::from(parts.tm.sec))
            * USECS_PER_SEC
            + i64::from(parts.fsec),
    )
}

/// Turns a fraction of a day, in microseconds, into the time of day.
fn set_time_of_day(parts: &mut Parts, micros: f64) {
    let time = micros.round_ties_even() as i64;
    parts.tm.hour = (time / super::calendar::USECS_PER_HOUR) as i32;
    let time = time % super::calendar::USECS_PER_HOUR;
    parts.tm.min = (time / super::calendar::USECS_PER_MINUTE) as i32;
    let time = time % super::calendar::USECS_PER_MINUTE;
    parts.tm.sec = (time / USECS_PER_SEC) as i32;
    parts.fsec = (time % USECS_PER_SEC) as i32;
}

pub(super) struct Scanned<'a> {
    pub(super) value: i32,
    pub(super) overflow: bool,
    pub(super) rest: &'a str,
    pub(super) parsed: bool,
}

/// C's `strtoint(text, &rest, 10)`.
pub(super) fn strtoint(text: &str) -> Scanned<'_> {
    let scanned = strtoi64(text);
    let overflow = scanned.overflow || i32::try_from(scanned.value).is_err();
    Scanned {
        value: i32::try_from(scanned.value).unwrap_or(0),
        overflow,
        rest: scanned.rest,
        parsed: scanned.parsed,
    }
}

pub(super) struct Scanned64<'a> {
    pub(super) value: i64,
    pub(super) overflow: bool,
    pub(super) rest: &'a str,
    pub(super) parsed: bool,
}

pub(super) fn strtoi64(text: &str) -> Scanned64<'_> {
    let bytes = text.as_bytes();
    let mut i = 0;
    while i < bytes.len() && is_c_space(bytes[i]) {
        i += 1;
    }
    let negative = bytes.get(i) == Some(&b'-');
    if matches!(bytes.get(i), Some(b'-' | b'+')) {
        i += 1;
    }
    let digits_start = i;
    let mut value: i128 = 0;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        value = (value * 10 + i128::from(bytes[i] - b'0')).min(i128::from(i64::MAX) + 2);
        i += 1;
    }
    if i == digits_start {
        return Scanned64 {
            value: 0,
            overflow: false,
            rest: text,
            parsed: false,
        };
    }
    let value = if negative { -value } else { value };
    let overflow = i64::try_from(value).is_err();
    Scanned64 {
        value: i64::try_from(value).unwrap_or(0),
        overflow,
        rest: &text[i..],
        parsed: true,
    }
}

fn atoi(text: &str) -> i32 {
    let digits: String = text.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().unwrap_or(0)
}

/// `ParseFraction`: the value of a text that is a `.` and digits.
pub(super) fn parse_fraction(text: &str) -> Parsed<f64> {
    let digits = &text[1..];
    if digits.is_empty() {
        return Ok(0.0);
    }
    if !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(DateTimeError::BadFormat);
    }
    text.parse().map_err(|_| DateTimeError::BadFormat)
}

pub(super) fn parse_fractional_second(text: &str) -> Parsed<i32> {
    Ok((parse_fraction(text)? * 1_000_000.0).round_ties_even() as i32)
}

fn decode_date(text: &str, mut fmask: u32, parts: &mut Parts) -> Parsed<u32> {
    let bytes = text.as_bytes();
    let mut tmask = 0;
    let mut fields: Vec<Option<&str>> = Vec::new();
    let mut i = 0;
    while i < bytes.len() && fields.len() < MAX_DATE_FIELDS {
        while i < bytes.len() && !bytes[i].is_ascii_alphanumeric() {
            i += 1;
        }
        if i >= bytes.len() {
            return Err(DateTimeError::BadFormat);
        }
        let start = i;
        if bytes[i].is_ascii_digit() {
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
        } else {
            while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
                i += 1;
            }
        }
        fields.push(Some(&text[start..i]));
        if i < bytes.len() {
            i += 1;
        }
    }

    let mut have_text_month = false;
    for slot in &mut fields {
        let word = slot.expect("every field is set here");
        if !word.as_bytes()[0].is_ascii_alphabetic() {
            continue;
        }
        let Some(token) = lookup_token(word) else {
            return Err(DateTimeError::BadFormat);
        };
        let mask = match token {
            Token::Ignore => continue,
            Token::Month(month) => {
                parts.tm.mon = month;
                have_text_month = true;
                BIT_MONTH
            }
            _ => return Err(DateTimeError::BadFormat),
        };
        if fmask & mask != 0 {
            return Err(DateTimeError::BadFormat);
        }
        fmask |= mask;
        tmask |= mask;
        *slot = None;
    }

    for word in fields.into_iter().flatten() {
        if word.is_empty() {
            return Err(DateTimeError::BadFormat);
        }
        let mask = decode_number(word, have_text_month, fmask, parts)?;
        if fmask & mask != 0 {
            return Err(DateTimeError::BadFormat);
        }
        fmask |= mask;
        tmask |= mask;
    }

    if fmask & !(BIT_DOY | BIT_TZ) != DATE_MASK {
        return Err(DateTimeError::BadFormat);
    }
    Ok(tmask)
}

pub(super) fn validate_date(
    fmask: u32,
    is_julian: bool,
    is2digits: bool,
    bc: bool,
    tm: &mut Tm,
) -> Parsed<()> {
    if fmask & BIT_YEAR != 0 {
        if is_julian {
        } else if bc {
            if tm.year <= 0 {
                return Err(DateTimeError::FieldOverflow);
            }
            tm.year = -(tm.year - 1);
        } else if is2digits {
            if tm.year < 0 {
                return Err(DateTimeError::FieldOverflow);
            }
            if tm.year < 70 {
                tm.year += 2000;
            } else if tm.year < 100 {
                tm.year += 1900;
            }
        } else if tm.year <= 0 {
            return Err(DateTimeError::FieldOverflow);
        }
    }
    if fmask & BIT_DOY != 0 {
        let (year, mon, mday) = j2date(date2j(tm.year, 1, 1) + tm.yday - 1);
        tm.year = year;
        tm.mon = mon;
        tm.mday = mday;
    }
    if fmask & BIT_MONTH != 0 && !(1..=12).contains(&tm.mon) {
        return Err(DateTimeError::MonthDayFieldOverflow);
    }
    if fmask & BIT_DAY != 0 && !(1..=31).contains(&tm.mday) {
        return Err(DateTimeError::MonthDayFieldOverflow);
    }
    if fmask & DATE_MASK == DATE_MASK && tm.mday > days_in_month(tm.year, tm.mon) {
        return Err(DateTimeError::FieldOverflow);
    }
    Ok(())
}

fn decode_time(text: &str, parts: &mut Parts) -> Parsed<u32> {
    let hour = strtoi64(text);
    if hour.overflow {
        return Err(DateTimeError::FieldOverflow);
    }
    if !hour.rest.starts_with(':') {
        return Err(DateTimeError::BadFormat);
    }
    let minute = strtoint(&hour.rest[1..]);
    if minute.overflow {
        return Err(DateTimeError::FieldOverflow);
    }
    let mut hour = hour.value;
    let mut min = i64::from(minute.value);
    let sec;
    let mut fsec = 0i32;
    let rest = minute.rest;
    if rest.is_empty() {
        sec = 0;
    } else if rest.starts_with('.') {
        fsec = parse_fractional_second(rest)?;
        if i32::try_from(hour).is_err() {
            return Err(DateTimeError::FieldOverflow);
        }
        sec = min;
        min = hour;
        hour = 0;
    } else if let Some(after) = rest.strip_prefix(':') {
        let second = strtoint(after);
        if second.overflow {
            return Err(DateTimeError::FieldOverflow);
        }
        sec = i64::from(second.value);
        if second.rest.starts_with('.') {
            fsec = parse_fractional_second(second.rest)?;
        } else if !second.rest.is_empty() {
            return Err(DateTimeError::BadFormat);
        }
    } else {
        return Err(DateTimeError::BadFormat);
    }
    if hour < 0
        || !(0..=59).contains(&min)
        || !(0..=i64::from(SECS_PER_MINUTE)).contains(&sec)
        || !(0..=USECS_PER_SEC).contains(&i64::from(fsec))
    {
        return Err(DateTimeError::FieldOverflow);
    }
    parts.tm.hour = i32::try_from(hour).map_err(|_| DateTimeError::FieldOverflow)?;
    parts.tm.min = min as i32;
    parts.tm.sec = sec as i32;
    parts.fsec = fsec;
    Ok(TIME_MASK)
}

fn decode_number(text: &str, have_text_month: bool, fmask: u32, parts: &mut Parts) -> Parsed<u32> {
    let flen = text.len();
    let scanned = strtoint(text);
    if scanned.overflow {
        return Err(DateTimeError::FieldOverflow);
    }
    if !scanned.parsed {
        return Err(DateTimeError::BadFormat);
    }
    let value = scanned.value;
    if scanned.rest.starts_with('.') {
        if text.len() - scanned.rest.len() > 2 {
            return decode_number_field(text, fmask | DATE_MASK, parts);
        }
        parts.fsec = parse_fractional_second(scanned.rest)?;
    } else if !scanned.rest.is_empty() {
        return Err(DateTimeError::BadFormat);
    }

    if flen == 3 && fmask & DATE_MASK == BIT_YEAR && (1..=366).contains(&value) {
        parts.tm.yday = value;
        return Ok(BIT_DOY | BIT_MONTH | BIT_DAY);
    }

    let tmask;
    match fmask & DATE_MASK {
        0 => {
            if flen >= 3 {
                tmask = BIT_YEAR;
                parts.tm.year = value;
            } else {
                tmask = BIT_MONTH;
                parts.tm.mon = value;
            }
        }
        BIT_YEAR => {
            tmask = BIT_MONTH;
            parts.tm.mon = value;
        }
        BIT_MONTH => {
            if have_text_month {
                if flen >= 3 {
                    tmask = BIT_YEAR;
                    parts.tm.year = value;
                } else {
                    tmask = BIT_DAY;
                    parts.tm.mday = value;
                }
            } else {
                tmask = BIT_DAY;
                parts.tm.mday = value;
            }
        }
        mask if mask == BIT_YEAR | BIT_MONTH => {
            if have_text_month {
                if flen >= 3 && parts.is2digits {
                    tmask = BIT_DAY;
                    parts.tm.mday = parts.tm.year;
                    parts.tm.year = value;
                    parts.is2digits = false;
                } else {
                    tmask = BIT_DAY;
                    parts.tm.mday = value;
                }
            } else {
                tmask = BIT_DAY;
                parts.tm.mday = value;
            }
        }
        BIT_DAY => {
            tmask = BIT_MONTH;
            parts.tm.mon = value;
        }
        mask if mask == BIT_MONTH | BIT_DAY => {
            tmask = BIT_YEAR;
            parts.tm.year = value;
        }
        DATE_MASK => return decode_number_field(text, fmask, parts),
        _ => return Err(DateTimeError::BadFormat),
    }
    if tmask == BIT_YEAR {
        parts.is2digits = flen <= 2;
    }
    Ok(tmask)
}

fn decode_number_field(text: &str, fmask: u32, parts: &mut Parts) -> Parsed<u32> {
    if !text
        .bytes()
        .all(|byte| byte.is_ascii_digit() || byte == b'.')
    {
        return Err(DateTimeError::BadFormat);
    }
    let mut digits = text;
    if let Some(dot) = text.find('.') {
        parts.fsec = parse_fractional_second(&text[dot..])?;
        digits = &text[..dot];
    } else if fmask & DATE_MASK != DATE_MASK && digits.len() >= 6 {
        let len = digits.len();
        parts.tm.mday = atoi(&digits[len - 2..]);
        parts.tm.mon = atoi(&digits[len - 4..len - 2]);
        parts.tm.year = atoi(&digits[..len - 4]);
        if len - 4 == 2 {
            parts.is2digits = true;
        }
        return Ok(DATE_MASK);
    }
    let len = digits.len();
    if fmask & TIME_MASK != TIME_MASK {
        if len == 6 {
            parts.tm.sec = atoi(&digits[4..]);
            parts.tm.min = atoi(&digits[2..4]);
            parts.tm.hour = atoi(&digits[..2]);
            return Ok(TIME_MASK);
        }
        if len == 4 {
            parts.tm.sec = 0;
            parts.tm.min = atoi(&digits[2..]);
            parts.tm.hour = atoi(&digits[..2]);
            return Ok(TIME_MASK);
        }
    }
    Err(DateTimeError::BadFormat)
}

/// `DecodeTimezone`: the seconds west of UTC that a numeric zone such as
/// `+02:30` says.
fn decode_timezone(text: &str) -> Parsed<i32> {
    const MAX_TZDISP_HOUR: i32 = 15;
    let Some(sign) = text.chars().next().filter(|c| matches!(c, '+' | '-')) else {
        return Err(DateTimeError::BadFormat);
    };
    let overflow = DateTimeError::TimeZoneDisplacementOverflow;
    let hour = strtoint(&text[1..]);
    if hour.overflow {
        return Err(overflow);
    }
    let mut hr = hour.value;
    let mut rest = hour.rest;
    let (min, sec);
    if let Some(after) = rest.strip_prefix(':') {
        let minute = strtoint(after);
        if minute.overflow {
            return Err(overflow);
        }
        min = minute.value;
        rest = minute.rest;
        if let Some(after) = rest.strip_prefix(':') {
            let second = strtoint(after);
            if second.overflow {
                return Err(overflow);
            }
            sec = second.value;
            rest = second.rest;
        } else {
            sec = 0;
        }
    } else if rest.is_empty() && text.len() > 3 {
        min = hr % 100;
        hr /= 100;
        sec = 0;
    } else {
        min = 0;
        sec = 0;
    }
    if !(0..=MAX_TZDISP_HOUR).contains(&hr)
        || !(0..60).contains(&min)
        || !(0..SECS_PER_MINUTE).contains(&sec)
    {
        return Err(overflow);
    }
    let mut tz = (hr * 60 + min) * SECS_PER_MINUTE + sec;
    if sign == '-' {
        tz = -tz;
    }
    if !rest.is_empty() {
        return Err(DateTimeError::BadFormat);
    }
    Ok(-tz)
}

/// The zone that `name` says in a text: a zone of the database or a POSIX
/// time zone, such as `europe/helsinki` or `pst8`.
fn find_zone(name: &str) -> Parsed<FoundZone> {
    turso_pg_tz::lookup(name).ok_or_else(|| DateTimeError::BadTimeZone(name.to_string()))
}

/// An abbreviation that PostgreSQL resolves with the rules of a zone, such as `MSK`.
struct AbbreviationZone {
    zone: &'static Zone,
    abbreviation: String,
}

impl AbbreviationZone {
    fn new(zone_name: &str, abbreviation: &str) -> Self {
        AbbreviationZone {
            zone: turso_pg_tz::zone(zone_name)
                .expect("the database has the zone of every abbreviation")
                .zone,
            abbreviation: abbreviation.to_ascii_uppercase(),
        }
    }

    /// The seconds west of UTC that the abbreviation has in its zone at the local time `tm`: what the zone has there if the abbreviation is not one of its own, as `DetermineTimeZoneAbbrevOffset` does.
    fn seconds_west(&self, tm: &Tm) -> i32 {
        let Some(local) = local_seconds(tm) else {
            return 0;
        };
        let resolved = self.zone.resolve_local(local);
        let offset = self
            .zone
            .offset_of_abbreviation(&self.abbreviation, resolved.utc)
            .unwrap_or(resolved.offset);
        -offset.utc_offset
    }
}

/// The seconds west of UTC that `zone` has at the local time `tm`.
fn seconds_west(zone: &Zone, tm: &Tm) -> i32 {
    local_seconds(tm).map_or(0, |local| -zone.resolve_local(local).offset.utc_offset)
}

/// The local time `tm` as seconds since 1970-01-01, as if it were UTC.
fn local_seconds(tm: &Tm) -> Option<i64> {
    if !is_valid_julian(tm.year, tm.mon) {
        return None;
    }
    let days = i64::from(date2j(tm.year, tm.mon, tm.mday) - UNIX_EPOCH_JDATE);
    Some(days * 86400 + i64::from(tm.hour) * 3600 + i64::from(tm.min) * 60 + i64::from(tm.sec))
}

/// The timestamp `instant` as the local time of `zone`, as a timestamp.
fn in_zone(instant: i64, zone: &Zone) -> i64 {
    let unix_seconds = instant.div_euclid(USECS_PER_SEC) + UNIX_TO_POSTGRES_SECONDS;
    instant + i64::from(zone.offset_at(unix_seconds).utc_offset) * USECS_PER_SEC
}
