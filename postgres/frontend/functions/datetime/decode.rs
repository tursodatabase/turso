//! The parser of dates and times: `ParseDateTime`, `DecodeDateTime`,
//! `DecodeTimeOnly` and the functions that they call.

use std::cell::Cell;

use super::cstring::{
    at, atoi, cstr, isspace, strchr, strlen, strspn_digits, strtod, strtoint, strtol,
};
use super::tokens::{decode_special, decode_timezone_abbrev, is_date_keyword};
use super::zone::{
    determine_time_zone_abbrev_offset, determine_time_zone_offset, pg_get_timezone_offset,
    pg_tzset, PgTz,
};
use super::*;
use crate::functions::date::time_overflows;
use crate::functions::session::Session;
use crate::functions::timestamp::{dt2time, interval_mask, timestamp2tm_zone, INTERVAL_FULL_RANGE};

/// The size of the work buffer of [ParsedDateTime]. No caller of
/// PostgreSQL gives `ParseDateTime` a larger one.
const WORKBUF: usize = 256;

/// The fields of a date/time text: the result of [parse_date_time].
///
/// The fields are C strings one after the other in `workbuf`, as in
/// PostgreSQL, because the decoders cut fields in place.
#[derive(Clone)]
pub(in crate::functions) struct ParsedDateTime {
    workbuf: [u8; WORKBUF],
    /// The position in `workbuf` of each field.
    field: [usize; MAXDATEFIELDS],
    ftype: [i32; MAXDATEFIELDS],
    nf: usize,
}

impl ParsedDateTime {
    pub(super) fn parts(&mut self) -> (&mut [u8], &[usize], &mut [i32]) {
        (
            &mut self.workbuf,
            &self.field[..self.nf],
            &mut self.ftype[..self.nf],
        )
    }
}

/// What [decode_date_time] and [decode_time_only] read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::functions) struct DecodedDateTime {
    /// `DTK_DATE`, or `DTK_TIME` from [decode_time_only], or `DTK_EPOCH`,
    /// `DTK_LATE` or `DTK_EARLY` for a special value: the other members
    /// mean nothing then.
    pub(in crate::functions) dtype: i32,
    pub(in crate::functions) tm: PgTm,
    pub(in crate::functions) fsec: Fsec,
    /// The offset from UTC in seconds, positive west of Greenwich. 0 when
    /// the caller asked for no time zone.
    pub(in crate::functions) tz: i32,
}

/// The settings of the session that the decoders read. A setting is read
/// when a decoder first needs it, because most inputs need none.
struct Env<'a> {
    session: &'a dyn Session,
    date_order: Cell<Option<i32>>,
}

impl<'a> Env<'a> {
    fn new(session: &'a dyn Session) -> Self {
        Self {
            session,
            date_order: Cell::new(None),
        }
    }

    /// `DateOrder`.
    fn date_order(&self) -> i32 {
        if let Some(order) = self.date_order.get() {
            return order;
        }
        let order = date_order(self.session);
        self.date_order.set(Some(order));
        order
    }
}

/// `ParseDateTime`: breaks `timestr` into fields. Letters become lowercase.
///
/// `buflen` is the size of the work buffer of the caller in PostgreSQL: a
/// text whose fields do not fit in it is refused. `maxfields` is the most
/// fields that the caller accepts.
///
/// The field types are:
/// - `DTK_NUMBER`: digits and maybe a decimal point,
/// - `DTK_DATE`: digits and two delimiters, or digits and text,
/// - `DTK_TIME`: digits, colons and maybe a decimal point,
/// - `DTK_STRING`: text,
/// - `DTK_SPECIAL`: `+` or `-` and then text,
/// - `DTK_TZ`: `+` or `-` and then digits (also with `:`, `.` and `-`).
pub(crate) fn parse_date_time(
    timestr: &str,
    buflen: usize,
    maxfields: usize,
) -> Result<ParsedDateTime, DtErr> {
    assert!(buflen <= WORKBUF && maxfields <= MAXDATEFIELDS);
    let mut parsed = ParsedDateTime {
        workbuf: [0; WORKBUF],
        field: [0; MAXDATEFIELDS],
        ftype: [0; MAXDATEFIELDS],
        nf: 0,
    };
    let s = timestr.as_bytes();
    let buf = &mut parsed.workbuf;
    let mut nf = 0;
    let mut cp = 0;
    let mut bufp = 0;

    // `APPEND_CHAR`: the buffer keeps room for the NUL after the field.
    macro_rules! append {
        ($c:expr) => {{
            if bufp + 1 >= buflen {
                return Err(DtErr::BadFormat);
            }
            buf[bufp] = $c;
            bufp += 1;
        }};
    }
    // Appends the byte at `cp` and steps over it.
    macro_rules! take {
        () => {{
            append!(at(s, cp));
            cp += 1;
        }};
    }
    macro_rules! take_lower {
        () => {{
            append!(at(s, cp).to_ascii_lowercase());
            cp += 1;
        }};
    }

    while at(s, cp) != 0 {
        // Spaces between fields mean nothing.
        if isspace(at(s, cp)) {
            cp += 1;
            continue;
        }

        if nf >= maxfields {
            return Err(DtErr::BadFormat);
        }
        parsed.field[nf] = bufp;

        if at(s, cp).is_ascii_digit() {
            // A date or a time.
            take!();
            while at(s, cp).is_ascii_digit() {
                take!();
            }

            if at(s, cp) == b':' {
                parsed.ftype[nf] = DTK_TIME;
                take!();
                while at(s, cp).is_ascii_digit() || at(s, cp) == b':' || at(s, cp) == b'.' {
                    take!();
                }
            } else if matches!(at(s, cp), b'-' | b'/' | b'.') {
                // A date, which can have the name of a month in it.
                let delim = at(s, cp);
                take!();
                if at(s, cp).is_ascii_digit() {
                    // The second part is digits: no name of a month.
                    parsed.ftype[nf] = if delim == b'.' { DTK_NUMBER } else { DTK_DATE };
                    while at(s, cp).is_ascii_digit() {
                        take!();
                    }
                    // A date of three parts needs the same delimiter twice.
                    if at(s, cp) == delim {
                        parsed.ftype[nf] = DTK_DATE;
                        take!();
                        while at(s, cp).is_ascii_digit() || at(s, cp) == delim {
                            take!();
                        }
                    }
                } else {
                    parsed.ftype[nf] = DTK_DATE;
                    while at(s, cp).is_ascii_alphanumeric() || at(s, cp) == delim {
                        take_lower!();
                    }
                }
            } else {
                // A number only: a later step decides what it is.
                parsed.ftype[nf] = DTK_NUMBER;
            }
        } else if at(s, cp) == b'.' {
            // A fraction of a second.
            take!();
            while at(s, cp).is_ascii_digit() {
                take!();
            }
            parsed.ftype[nf] = DTK_NUMBER;
        } else if at(s, cp).is_ascii_alphabetic() {
            // A date string, a month, a day of the week, a special word or
            // a time zone.
            parsed.ftype[nf] = DTK_STRING;
            take_lower!();
            while at(s, cp).is_ascii_alphabetic() {
                take_lower!();
            }

            // A date can have `-`, `/` or `.` in it. The name of a time
            // zone can have `/`, `+`, `-`, `_` or `:` in it (but `_` and
            // `:` not first). When a digit or `+` follows, the text so far
            // must not be a keyword that is not a time zone.
            let mut is_date = false;
            if matches!(at(s, cp), b'-' | b'/' | b'.') {
                is_date = true;
            } else if at(s, cp) == b'+' || at(s, cp).is_ascii_digit() {
                // Only the keywords count here, not the abbreviations.
                if !is_date_keyword(&buf[parsed.field[nf]..bufp]) {
                    is_date = true;
                }
            }
            if is_date {
                parsed.ftype[nf] = DTK_DATE;
                loop {
                    take_lower!();
                    let c = at(s, cp);
                    if !(matches!(c, b'+' | b'-' | b'/' | b'_' | b'.' | b':')
                        || c.is_ascii_alphanumeric())
                    {
                        break;
                    }
                }
            }
        } else if matches!(at(s, cp), b'+' | b'-') {
            // A special word or a numeric time zone.
            take!();
            while isspace(at(s, cp)) {
                cp += 1;
            }
            if at(s, cp).is_ascii_digit() {
                // `DTK_TZ` can also be a signed number or `yyyy-mm`.
                parsed.ftype[nf] = DTK_TZ;
                take!();
                while at(s, cp).is_ascii_digit() || matches!(at(s, cp), b':' | b'.' | b'-') {
                    take!();
                }
            } else if at(s, cp).is_ascii_alphabetic() {
                parsed.ftype[nf] = DTK_SPECIAL;
                take_lower!();
                while at(s, cp).is_ascii_alphabetic() {
                    take_lower!();
                }
            } else {
                return Err(DtErr::BadFormat);
            }
        } else if at(s, cp).is_ascii_punctuation() {
            // Other punctuation only separates fields.
            cp += 1;
            continue;
        } else {
            return Err(DtErr::BadFormat);
        }

        // The NUL after the field.
        buf[bufp] = 0;
        bufp += 1;
        nf += 1;
    }

    parsed.nf = nf;
    Ok(parsed)
}

/// `DecodeDateTime`: reads the fields of [parse_date_time] as a date and a
/// time. `want_tz` is false where the caller of PostgreSQL gives no `tzp`:
/// a time zone in the text is then an error.
///
/// The error [DtErr::OnlyTime] stands for the result 1 of the C function:
/// the text has a time and no date.
///
/// The forms are, among others:
/// ```text
/// Fri Feb-7-1997 15:23:27        1997-2-7 15:23:27
/// 1997.038 15:23:27              (the day of the year)
/// 970207 152327                  20011225T040506.789-07
/// ```
pub(crate) fn decode_date_time(
    fields: &mut ParsedDateTime,
    want_tz: bool,
    session: &dyn Session,
) -> Result<DecodedDateTime, DtErr> {
    let env = Env::new(session);
    let (buf, field, ftype) = fields.parts();
    let nf = field.len();
    let mut fmask: i32 = 0;
    let mut tmask: i32 = 0;
    // The "prefix type" of the ISO and Julian forms.
    let mut ptype: i32 = 0;
    let mut mer = HR24;
    let mut have_text_month = false;
    let mut isjulian = false;
    let mut is2digits = false;
    let mut bc = false;
    let mut named_tz: Option<PgTz> = None;
    let mut abbrev_tz: Option<PgTz> = None;
    let mut abbrev = 0;

    // All the fields of the date are needed. The other ones have these
    // values when the text does not give them.
    let mut dtype = DTK_DATE;
    let mut tm = PgTm {
        // The daylight-saving status is not known yet.
        tm_isdst: -1,
        ..PgTm::default()
    };
    let mut fsec: Fsec = 0;
    let mut tz: i32 = 0;

    for i in 0..nf {
        match ftype[i] {
            DTK_DATE => {
                if ptype == DTK_JULIAN {
                    // A Julian day with a time zone after it. The other
                    // forms with a Julian day are in separate fields.
                    if !want_tz {
                        return Err(DtErr::BadFormat);
                    }
                    let (jday, cp, erange) = strtoint(buf, field[i]);
                    if erange || jday < 0 {
                        return Err(DtErr::FieldOverflow);
                    }
                    (tm.tm_year, tm.tm_mon, tm.tm_mday) = j2date(jday);
                    isjulian = true;

                    tz = decode_timezone_at(buf, cp)?;

                    tmask = DTK_DATE_M | DTK_TIME_M | dtk_m(TZ);
                    ptype = 0;
                } else if ptype != 0
                    || (fmask & (dtk_m(MONTH) | dtk_m(DAY))) == (dtk_m(MONTH) | dtk_m(DAY))
                {
                    // The month and the day are there already, so this is
                    // the name of a time zone with punctuation
                    // ("America/New_York") or a time with a time zone and no
                    // space between them ("hhmmss-zz"). The form
                    // "mmm dd hhmmss tz year" needs this rule.
                    if !want_tz {
                        return Err(DtErr::BadFormat);
                    }

                    if at(buf, field[i]).is_ascii_digit() || ptype != 0 {
                        // A "t" field can be before this one, and no other
                        // unit.
                        if ptype != 0 {
                            if ptype != DTK_TIME {
                                return Err(DtErr::BadFormat);
                            }
                            ptype = 0;
                        }

                        // A time is there already.
                        if (fmask & DTK_TIME_M) == DTK_TIME_M {
                            return Err(DtErr::BadFormat);
                        }

                        let Some(cp) = strchr(buf, field[i], b'-') else {
                            return Err(DtErr::BadFormat);
                        };

                        // The time zone is at the end of the field.
                        tz = decode_timezone_at(buf, cp)?;
                        buf[cp] = 0;

                        // The rest of the field is a time without
                        // delimiters.
                        let len = strlen(buf, field[i]);
                        decode_number_field(
                            len,
                            buf,
                            field[i],
                            fmask,
                            &mut tmask,
                            &mut tm,
                            &mut fsec,
                            &mut is2digits,
                        )?;
                        tmask |= dtk_m(TZ);
                    } else {
                        let name = ascii(cstr(buf, field[i]));
                        named_tz = Some(
                            pg_tzset(name).ok_or_else(|| DtErr::BadTimezone(name.to_string()))?,
                        );
                        // The offset of the zone needs the date: see below.
                        tmask = dtk_m(TZ);
                    }
                } else {
                    tmask = decode_date(buf, field[i], fmask, &mut is2digits, &mut tm, &env)?;
                }
            }

            DTK_TIME => {
                // This can be an ISO time after a "t" field.
                if ptype != 0 {
                    if ptype != DTK_TIME {
                        return Err(DtErr::BadFormat);
                    }
                    ptype = 0;
                }
                tmask = decode_time(buf, field[i], INTERVAL_FULL_RANGE, &mut tm, &mut fsec)?;

                if time_overflows(tm.tm_hour, tm.tm_min, tm.tm_sec, fsec) {
                    return Err(DtErr::FieldOverflow);
                }
            }

            DTK_TZ => {
                if !want_tz {
                    return Err(DtErr::BadFormat);
                }
                tz = decode_timezone_at(buf, field[i])?;
                tmask = dtk_m(TZ);
            }

            DTK_NUMBER => {
                if ptype != 0 {
                    // The field before this one says what this one is.
                    let (value, cp, erange) = strtoint(buf, field[i]);
                    if erange {
                        return Err(DtErr::FieldOverflow);
                    }
                    if at(buf, cp) != b'.' && at(buf, cp) != 0 {
                        return Err(DtErr::BadFormat);
                    }

                    match ptype {
                        DTK_JULIAN => {
                            if value < 0 {
                                return Err(DtErr::FieldOverflow);
                            }
                            tmask = DTK_DATE_M;
                            (tm.tm_year, tm.tm_mon, tm.tm_mday) = j2date(value);
                            isjulian = true;

                            // A Julian day with a fraction.
                            if at(buf, cp) == b'.' {
                                let time = parse_fraction(buf, cp)? * USECS_PER_DAY as f64;
                                (tm.tm_hour, tm.tm_min, tm.tm_sec, fsec) = dt2time(time as i64);
                                tmask |= DTK_TIME_M;
                            }
                        }
                        DTK_TIME => {
                            // The field before this one was "t".
                            let len = strlen(buf, field[i]);
                            decode_number_field(
                                len,
                                buf,
                                field[i],
                                fmask | DTK_DATE_M,
                                &mut tmask,
                                &mut tm,
                                &mut fsec,
                                &mut is2digits,
                            )?;
                            if tmask != DTK_TIME_M {
                                return Err(DtErr::BadFormat);
                            }
                        }
                        _ => return Err(DtErr::BadFormat),
                    }

                    ptype = 0;
                    dtype = DTK_DATE;
                } else {
                    let flen = strlen(buf, field[i]);
                    let cp = strchr(buf, field[i], b'.');

                    match cp {
                        // A decimal point and no date yet.
                        Some(_) if (fmask & DTK_DATE_M) == 0 => {
                            tmask =
                                decode_date(buf, field[i], fmask, &mut is2digits, &mut tm, &env)?;
                        }
                        // A decimal point after more than two digits: a
                        // date or a time without delimiters, such as
                        // 20011223 or 040506.
                        Some(cp) if cp - field[i] > 2 => {
                            decode_number_field(
                                flen,
                                buf,
                                field[i],
                                fmask,
                                &mut tmask,
                                &mut tm,
                                &mut fsec,
                                &mut is2digits,
                            )?;
                        }
                        // A year, a month and a day, or an hour, a minute
                        // and a second, have six digits or more. A field of
                        // five digits is a year. A field of six digits or
                        // more is one of the two as long as the date or the
                        // time is not there yet. So a year of six digits or
                        // more must be at the end of the text or in the ISO
                        // form of a date.
                        _ if flen >= 6
                            && ((fmask & DTK_DATE_M) == 0 || (fmask & DTK_TIME_M) == 0) =>
                        {
                            decode_number_field(
                                flen,
                                buf,
                                field[i],
                                fmask,
                                &mut tmask,
                                &mut tm,
                                &mut fsec,
                                &mut is2digits,
                            )?;
                        }
                        // One field of a date or of a time.
                        _ => {
                            decode_number(
                                flen,
                                buf,
                                field[i],
                                have_text_month,
                                fmask,
                                &mut tmask,
                                &mut tm,
                                &mut fsec,
                                &mut is2digits,
                                &env,
                            )?;
                        }
                    }
                }
            }

            DTK_STRING | DTK_SPECIAL => {
                // A time zone abbreviation comes before a keyword.
                let token = cstr(buf, field[i]);
                let found = decode_timezone_abbrev(token, session)?;
                let (ftype_i, val) = if found.ftype == UNKNOWN_FIELD {
                    decode_special(token)
                } else {
                    (found.ftype, found.offset)
                };
                if ftype_i == IGNORE_DTF {
                    continue;
                }

                tmask = dtk_m(ftype_i);
                match ftype_i {
                    RESERV => match val {
                        DTK_NOW => {
                            tmask = DTK_DATE_M | DTK_TIME_M | dtk_m(TZ);
                            dtype = DTK_DATE;
                            let now_tz;
                            (tm, fsec, now_tz) =
                                get_current_time_usec(session).map_err(DtErr::Raised)?;
                            if want_tz {
                                tz = now_tz;
                            }
                        }
                        DTK_YESTERDAY => {
                            tmask = DTK_DATE_M;
                            dtype = DTK_DATE;
                            let cur_tm = get_current_date_time(session).map_err(DtErr::Raised)?;
                            (tm.tm_year, tm.tm_mon, tm.tm_mday) =
                                j2date(date2j(cur_tm.tm_year, cur_tm.tm_mon, cur_tm.tm_mday) - 1);
                        }
                        DTK_TODAY => {
                            tmask = DTK_DATE_M;
                            dtype = DTK_DATE;
                            let cur_tm = get_current_date_time(session).map_err(DtErr::Raised)?;
                            tm.tm_year = cur_tm.tm_year;
                            tm.tm_mon = cur_tm.tm_mon;
                            tm.tm_mday = cur_tm.tm_mday;
                        }
                        DTK_TOMORROW => {
                            tmask = DTK_DATE_M;
                            dtype = DTK_DATE;
                            let cur_tm = get_current_date_time(session).map_err(DtErr::Raised)?;
                            (tm.tm_year, tm.tm_mon, tm.tm_mday) =
                                j2date(date2j(cur_tm.tm_year, cur_tm.tm_mon, cur_tm.tm_mday) + 1);
                        }
                        DTK_ZULU => {
                            tmask = DTK_TIME_M | dtk_m(TZ);
                            dtype = DTK_DATE;
                            tm.tm_hour = 0;
                            tm.tm_min = 0;
                            tm.tm_sec = 0;
                            tz = 0;
                        }
                        DTK_EPOCH | DTK_LATE | DTK_EARLY => {
                            tmask = DTK_DATE_M | DTK_TIME_M | dtk_m(TZ);
                            // The caller does not read `tm` for these.
                            dtype = val;
                        }
                        _ => panic!("unrecognized RESERV datetime token: {val}"),
                    },

                    MONTH => {
                        // A month in digits is there already: maybe it is
                        // the day.
                        if (fmask & dtk_m(MONTH)) != 0
                            && !have_text_month
                            && (fmask & dtk_m(DAY)) == 0
                            && tm.tm_mon >= 1
                            && tm.tm_mon <= 31
                        {
                            tm.tm_mday = tm.tm_mon;
                            tmask = dtk_m(DAY);
                        }
                        have_text_month = true;
                        tm.tm_mon = val;
                    }

                    DTZMOD => {
                        // "DST" as a word of its own, as in "MET DST".
                        tmask |= dtk_m(DTZ);
                        tm.tm_isdst = 1;
                        if !want_tz {
                            return Err(DtErr::BadFormat);
                        }
                        tz -= val;
                    }

                    DTZ => {
                        // An abbreviation of a daylight-saving time is also
                        // a time zone.
                        tmask |= dtk_m(TZ);
                        tm.tm_isdst = 1;
                        if !want_tz {
                            return Err(DtErr::BadFormat);
                        }
                        tz = -val;
                    }

                    TZ => {
                        tm.tm_isdst = 0;
                        if !want_tz {
                            return Err(DtErr::BadFormat);
                        }
                        tz = -val;
                    }

                    DYNTZ => {
                        tmask |= dtk_m(TZ);
                        if !want_tz {
                            return Err(DtErr::BadFormat);
                        }
                        // The offset needs the date: see below.
                        abbrev_tz = found.tz;
                        abbrev = field[i];
                    }

                    AMPM => mer = val,

                    ADBC => bc = val == BC,

                    DOW => tm.tm_wday = val,

                    UNITS => {
                        tmask = 0;
                        // Two units, one after the other.
                        if ptype != 0 {
                            return Err(DtErr::BadFormat);
                        }
                        ptype = val;
                    }

                    ISOTIME => {
                        // The filler "t": the next field is a time.
                        tmask = 0;

                        // No date before it.
                        if (fmask & DTK_DATE_M) != DTK_DATE_M {
                            return Err(DtErr::BadFormat);
                        }
                        if ptype != 0 {
                            return Err(DtErr::BadFormat);
                        }
                        ptype = val;
                    }

                    UNKNOWN_FIELD => {
                        // The last chance: the name of a time zone that is
                        // letters only.
                        named_tz = Some(pg_tzset(ascii(token)).ok_or(DtErr::BadFormat)?);
                        tmask = dtk_m(TZ);
                    }

                    _ => return Err(DtErr::BadFormat),
                }
            }

            _ => return Err(DtErr::BadFormat),
        }

        if (tmask & fmask) != 0 {
            return Err(DtErr::BadFormat);
        }
        fmask |= tmask;
    }

    // A prefix type that no field used.
    if ptype != 0 {
        return Err(DtErr::BadFormat);
    }

    // The checks of an ordinary date. "infinity" and the like have none.
    if dtype == DTK_DATE {
        validate_date(fmask, isjulian, is2digits, bc, &mut tm)?;

        // AM and PM.
        if mer != HR24 && tm.tm_hour > HOURS_PER_DAY / 2 {
            return Err(DtErr::FieldOverflow);
        }
        if mer == AM && tm.tm_hour == HOURS_PER_DAY / 2 {
            tm.tm_hour = 0;
        } else if mer == PM && tm.tm_hour != HOURS_PER_DAY / 2 {
            tm.tm_hour += HOURS_PER_DAY / 2;
        }

        // A part of the date is missing.
        if (fmask & DTK_DATE_M) != DTK_DATE_M {
            if (fmask & DTK_TIME_M) == DTK_TIME_M {
                return Err(DtErr::OnlyTime);
            }
            return Err(DtErr::BadFormat);
        }

        // The offset of a named zone: the date says whether daylight-saving
        // time applies.
        if let Some(named_tz) = &named_tz {
            // "DST" does not go with the name of a zone.
            if (fmask & dtk_m(DTZMOD)) != 0 {
                return Err(DtErr::BadFormat);
            }
            tz = determine_time_zone_offset(&mut tm, named_tz.zone());
        }

        // The same for a dynamic abbreviation.
        if let Some(abbrev_tz) = &abbrev_tz {
            if (fmask & dtk_m(DTZMOD)) != 0 {
                return Err(DtErr::BadFormat);
            }
            tz = determine_time_zone_abbrev_offset(&mut tm, cstr(buf, abbrev), abbrev_tz.zone());
        }

        // No time zone in the text: the zone of the session.
        if want_tz && (fmask & dtk_m(TZ)) == 0 {
            // "DST" and no standard time zone.
            if (fmask & dtk_m(DTZMOD)) != 0 {
                return Err(DtErr::BadFormat);
            }
            tz = determine_time_zone_offset(&mut tm, session.time_zone().zone());
        }
    }

    Ok(DecodedDateTime {
        dtype,
        tm,
        fsec,
        tz,
    })
}

/// `DecodeTimeOnly`: reads the fields of [parse_date_time] as a time.
/// `want_tz` is false where the caller of PostgreSQL gives no `tzp`.
///
/// With a time zone, the text can have a date, which says which offset a
/// zone with daylight-saving time has. Without a date, that is today's.
pub(crate) fn decode_time_only(
    fields: &mut ParsedDateTime,
    want_tz: bool,
    session: &dyn Session,
) -> Result<DecodedDateTime, DtErr> {
    let env = Env::new(session);
    let (buf, field, ftype) = fields.parts();
    let nf = field.len();
    let mut fmask: i32 = 0;
    let mut tmask: i32 = 0;
    let mut ptype: i32 = 0;
    let mut isjulian = false;
    let mut is2digits = false;
    let mut bc = false;
    let mut mer = HR24;
    let mut named_tz: Option<PgTz> = None;
    let mut abbrev_tz: Option<PgTz> = None;
    let mut abbrev = 0;

    let mut dtype = DTK_TIME;
    let mut tm = PgTm {
        tm_isdst: -1,
        ..PgTm::default()
    };
    let mut fsec: Fsec = 0;
    let mut tz: i32 = 0;

    for i in 0..nf {
        match ftype[i] {
            DTK_DATE => {
                // No time zone wanted: then no date and no time zone.
                if !want_tz {
                    return Err(DtErr::BadFormat);
                }

                // A date is accepted in a few cases.
                if i == 0 && nf >= 2 && (ftype[nf - 1] == DTK_DATE || ftype[1] == DTK_TIME) {
                    tmask = decode_date(buf, field[i], fmask, &mut is2digits, &mut tm, &env)?;
                } else if at(buf, field[i]).is_ascii_digit() {
                    // A time and a time zone. A time is there already.
                    if (fmask & DTK_TIME_M) == DTK_TIME_M {
                        return Err(DtErr::BadFormat);
                    }

                    let Some(cp) = strchr(buf, field[i], b'-') else {
                        return Err(DtErr::BadFormat);
                    };

                    tz = decode_timezone_at(buf, cp)?;
                    buf[cp] = 0;

                    let len = strlen(buf, field[i]);
                    ftype[i] = decode_number_field(
                        len,
                        buf,
                        field[i],
                        fmask | DTK_DATE_M,
                        &mut tmask,
                        &mut tm,
                        &mut fsec,
                        &mut is2digits,
                    )?;
                    tmask |= dtk_m(TZ);
                } else {
                    let name = ascii(cstr(buf, field[i]));
                    named_tz =
                        Some(pg_tzset(name).ok_or_else(|| DtErr::BadTimezone(name.to_string()))?);
                    ftype[i] = DTK_TZ;
                    tmask = dtk_m(TZ);
                }
            }

            DTK_TIME => {
                if ptype != 0 {
                    if ptype != DTK_TIME {
                        return Err(DtErr::BadFormat);
                    }
                    ptype = 0;
                }
                tmask = decode_time(buf, field[i], INTERVAL_FULL_RANGE, &mut tm, &mut fsec)?;
            }

            DTK_TZ => {
                if !want_tz {
                    return Err(DtErr::BadFormat);
                }
                tz = decode_timezone_at(buf, field[i])?;
                tmask = dtk_m(TZ);
            }

            DTK_NUMBER => {
                if ptype != 0 {
                    let (value, cp, erange) = strtoint(buf, field[i]);
                    if erange {
                        return Err(DtErr::FieldOverflow);
                    }
                    if at(buf, cp) != b'.' && at(buf, cp) != 0 {
                        return Err(DtErr::BadFormat);
                    }

                    match ptype {
                        DTK_JULIAN => {
                            if !want_tz {
                                return Err(DtErr::BadFormat);
                            }
                            if value < 0 {
                                return Err(DtErr::FieldOverflow);
                            }
                            tmask = DTK_DATE_M;
                            (tm.tm_year, tm.tm_mon, tm.tm_mday) = j2date(value);
                            isjulian = true;

                            if at(buf, cp) == b'.' {
                                let time = parse_fraction(buf, cp)? * USECS_PER_DAY as f64;
                                (tm.tm_hour, tm.tm_min, tm.tm_sec, fsec) = dt2time(time as i64);
                                tmask |= DTK_TIME_M;
                            }
                        }
                        DTK_TIME => {
                            let len = strlen(buf, field[i]);
                            ftype[i] = decode_number_field(
                                len,
                                buf,
                                field[i],
                                fmask | DTK_DATE_M,
                                &mut tmask,
                                &mut tm,
                                &mut fsec,
                                &mut is2digits,
                            )?;
                            if tmask != DTK_TIME_M {
                                return Err(DtErr::BadFormat);
                            }
                        }
                        _ => return Err(DtErr::BadFormat),
                    }

                    ptype = 0;
                    dtype = DTK_DATE;
                } else {
                    let flen = strlen(buf, field[i]);
                    let cp = strchr(buf, field[i], b'.');

                    if let Some(cp) = cp {
                        if i == 0 && nf >= 2 && ftype[nf - 1] == DTK_DATE {
                            // A date is accepted in a few cases.
                            tmask =
                                decode_date(buf, field[i], fmask, &mut is2digits, &mut tm, &env)?;
                        } else if cp - field[i] > 2 {
                            // A date or a time without delimiters.
                            ftype[i] = decode_number_field(
                                flen,
                                buf,
                                field[i],
                                fmask | DTK_DATE_M,
                                &mut tmask,
                                &mut tm,
                                &mut fsec,
                                &mut is2digits,
                            )?;
                        } else {
                            return Err(DtErr::BadFormat);
                        }
                    } else if flen > 4 {
                        ftype[i] = decode_number_field(
                            flen,
                            buf,
                            field[i],
                            fmask | DTK_DATE_M,
                            &mut tmask,
                            &mut tm,
                            &mut fsec,
                            &mut is2digits,
                        )?;
                    } else {
                        // One field of a date or of a time.
                        decode_number(
                            flen,
                            buf,
                            field[i],
                            false,
                            fmask | DTK_DATE_M,
                            &mut tmask,
                            &mut tm,
                            &mut fsec,
                            &mut is2digits,
                            &env,
                        )?;
                    }
                }
            }

            DTK_STRING | DTK_SPECIAL => {
                let token = cstr(buf, field[i]);
                let found = decode_timezone_abbrev(token, session)?;
                let (ftype_i, val) = if found.ftype == UNKNOWN_FIELD {
                    decode_special(token)
                } else {
                    (found.ftype, found.offset)
                };
                if ftype_i == IGNORE_DTF {
                    continue;
                }

                tmask = dtk_m(ftype_i);
                match ftype_i {
                    RESERV => match val {
                        DTK_NOW => {
                            tmask = DTK_TIME_M;
                            dtype = DTK_TIME;
                            (tm, fsec, _) =
                                get_current_time_usec(session).map_err(DtErr::Raised)?;
                        }
                        DTK_ZULU => {
                            tmask = DTK_TIME_M | dtk_m(TZ);
                            dtype = DTK_TIME;
                            tm.tm_hour = 0;
                            tm.tm_min = 0;
                            tm.tm_sec = 0;
                            tm.tm_isdst = 0;
                        }
                        _ => return Err(DtErr::BadFormat),
                    },

                    DTZMOD => {
                        tmask |= dtk_m(DTZ);
                        tm.tm_isdst = 1;
                        if !want_tz {
                            return Err(DtErr::BadFormat);
                        }
                        tz -= val;
                    }

                    DTZ => {
                        tmask |= dtk_m(TZ);
                        tm.tm_isdst = 1;
                        if !want_tz {
                            return Err(DtErr::BadFormat);
                        }
                        tz = -val;
                        ftype[i] = DTK_TZ;
                    }

                    TZ => {
                        tm.tm_isdst = 0;
                        if !want_tz {
                            return Err(DtErr::BadFormat);
                        }
                        tz = -val;
                        ftype[i] = DTK_TZ;
                    }

                    DYNTZ => {
                        tmask |= dtk_m(TZ);
                        if !want_tz {
                            return Err(DtErr::BadFormat);
                        }
                        abbrev_tz = found.tz;
                        abbrev = field[i];
                        ftype[i] = DTK_TZ;
                    }

                    AMPM => mer = val,

                    ADBC => bc = val == BC,

                    UNITS => {
                        tmask = 0;
                        if ptype != 0 {
                            return Err(DtErr::BadFormat);
                        }
                        ptype = val;
                    }

                    ISOTIME => {
                        tmask = 0;
                        if ptype != 0 {
                            return Err(DtErr::BadFormat);
                        }
                        ptype = val;
                    }

                    UNKNOWN_FIELD => {
                        named_tz = Some(pg_tzset(ascii(token)).ok_or(DtErr::BadFormat)?);
                        tmask = dtk_m(TZ);
                    }

                    _ => return Err(DtErr::BadFormat),
                }
            }

            _ => return Err(DtErr::BadFormat),
        }

        if (tmask & fmask) != 0 {
            return Err(DtErr::BadFormat);
        }
        fmask |= tmask;
    }

    if ptype != 0 {
        return Err(DtErr::BadFormat);
    }

    validate_date(fmask, isjulian, is2digits, bc, &mut tm)?;

    if mer != HR24 && tm.tm_hour > HOURS_PER_DAY / 2 {
        return Err(DtErr::FieldOverflow);
    }
    if mer == AM && tm.tm_hour == HOURS_PER_DAY / 2 {
        tm.tm_hour = 0;
    } else if mer == PM && tm.tm_hour != HOURS_PER_DAY / 2 {
        tm.tm_hour += HOURS_PER_DAY / 2;
    }

    if time_overflows(tm.tm_hour, tm.tm_min, tm.tm_sec, fsec) {
        return Err(DtErr::FieldOverflow);
    }

    if (fmask & DTK_TIME_M) != DTK_TIME_M {
        return Err(DtErr::BadFormat);
    }

    // The local time at which a zone or an abbreviation is asked for its
    // offset: the date of the text when it has one, or else today.
    let local_time = |tm: &PgTm| -> Result<PgTm, DtErr> {
        let mut tmp = if (fmask & DTK_DATE_M) == 0 {
            get_current_date_time(session).map_err(DtErr::Raised)?
        } else {
            // A part of the date is missing.
            if (fmask & DTK_DATE_M) != DTK_DATE_M {
                return Err(DtErr::BadFormat);
            }
            *tm
        };
        tmp.tm_hour = tm.tm_hour;
        tmp.tm_min = tm.tm_min;
        tmp.tm_sec = tm.tm_sec;
        Ok(tmp)
    };

    // The offset of a named zone.
    if let Some(named_tz) = &named_tz {
        if (fmask & dtk_m(DTZMOD)) != 0 {
            return Err(DtErr::BadFormat);
        }

        // A zone with one offset does not need a date.
        if let Some(gmtoff) = pg_get_timezone_offset(named_tz.zone()) {
            tz = -gmtoff;
        } else {
            if (fmask & DTK_DATE_M) != DTK_DATE_M {
                return Err(DtErr::BadFormat);
            }
            tz = determine_time_zone_offset(&mut tm, named_tz.zone());
        }
    }

    // The same for a dynamic abbreviation.
    if let Some(abbrev_tz) = &abbrev_tz {
        if (fmask & dtk_m(DTZMOD)) != 0 {
            return Err(DtErr::BadFormat);
        }
        let mut tmp = local_time(&tm)?;
        tz = determine_time_zone_abbrev_offset(&mut tmp, cstr(buf, abbrev), abbrev_tz.zone());
        tm.tm_isdst = tmp.tm_isdst;
    }

    // No time zone in the text: the zone of the session.
    if want_tz && (fmask & dtk_m(TZ)) == 0 {
        if (fmask & dtk_m(DTZMOD)) != 0 {
            return Err(DtErr::BadFormat);
        }
        let mut tmp = local_time(&tm)?;
        tz = determine_time_zone_offset(&mut tmp, session.time_zone().zone());
        tm.tm_isdst = tmp.tm_isdst;
    }

    Ok(DecodedDateTime {
        dtype,
        tm,
        fsec,
        tz,
    })
}

/// `ValidateDate`: checks the year, the month and the day, and applies
/// "BC" and the day of the year. `fmask` says which fields `tm` has.
pub(crate) fn validate_date(
    fmask: i32,
    isjulian: bool,
    is2digits: bool,
    bc: bool,
    tm: &mut PgTm,
) -> Result<(), DtErr> {
    if (fmask & dtk_m(YEAR)) != 0 {
        if isjulian {
            // The year is right as it is.
        } else if bc {
            // There is no year zero in AD/BC notation.
            if tm.tm_year <= 0 {
                return Err(DtErr::FieldOverflow);
            }
            // Year zero stands for 1 BC, -1 for 2 BC, and so on.
            tm.tm_year = -(tm.tm_year - 1);
        } else if is2digits {
            // One or two digits are a year from 1970 to 2069.
            if tm.tm_year < 0 {
                return Err(DtErr::FieldOverflow);
            }
            if tm.tm_year < 70 {
                tm.tm_year += 2000;
            } else if tm.tm_year < 100 {
                tm.tm_year += 1900;
            }
        } else if tm.tm_year <= 0 {
            return Err(DtErr::FieldOverflow);
        }
    }

    // The day of the year, now that the year is right.
    if (fmask & dtk_m(DOY)) != 0 {
        (tm.tm_year, tm.tm_mon, tm.tm_mday) = j2date(
            date2j(tm.tm_year, 1, 1)
                .wrapping_add(tm.tm_yday)
                .wrapping_sub(1),
        );
    }

    if (fmask & dtk_m(MONTH)) != 0 && (tm.tm_mon < 1 || tm.tm_mon > MONTHS_PER_YEAR) {
        return Err(DtErr::MdFieldOverflow);
    }

    // The least check of the day.
    if (fmask & dtk_m(DAY)) != 0 && (tm.tm_mday < 1 || tm.tm_mday > 31) {
        return Err(DtErr::MdFieldOverflow);
    }

    if (fmask & DTK_DATE_M) == DTK_DATE_M {
        // The day of the month, now that the month and the year are known.
        // "Feb 29" is not an error of the order of the fields, so this is
        // not `MdFieldOverflow`.
        if tm.tm_mday > DAY_TAB[usize::from(isleap(tm.tm_year))][(tm.tm_mon - 1) as usize] {
            return Err(DtErr::FieldOverflow);
        }
    }

    Ok(())
}

/// `DecodeTimezone`: the offset from UTC of a numeric time zone such as
/// `+05:30`, in seconds, positive west of Greenwich.
pub(crate) fn decode_timezone(str: &str) -> Result<i32, DtErr> {
    decode_timezone_at(str.as_bytes(), 0)
}

/// `ParseFraction`: the value of a decimal point and the digits after it,
/// which end the string.
pub(super) fn parse_fraction(s: &[u8], cp: usize) -> Result<f64, DtErr> {
    assert_eq!(at(s, cp), b'.');
    // "." with no digits is zero.
    if at(s, cp + 1) == 0 {
        return Ok(0.0);
    }
    // Only digits follow. `strtod` accepts more, such as ".123e9", whose
    // value is not less than 1.
    if strspn_digits(s, cp + 1, false) != strlen(s, cp + 1) {
        return Err(DtErr::BadFormat);
    }
    let (frac, end, erange) = strtod(s, cp);
    if at(s, end) != 0 || erange {
        return Err(DtErr::BadFormat);
    }
    Ok(frac)
}

/// `DecodeTimeCommon`: the hour, the minute, the second and the
/// microsecond of a time with delimiters, for a timestamp and for an
/// interval. The caller checks the range of the hour.
pub(super) fn decode_time_common(s: &[u8], str: usize, range: i32) -> Result<PgItm, DtErr> {
    let mut itm = PgItm::default();
    let mut fsec: Fsec = 0;

    let (hour, cp, erange) = strtol(s, str);
    itm.tm_hour = hour;
    if erange {
        return Err(DtErr::FieldOverflow);
    }
    if at(s, cp) != b':' {
        return Err(DtErr::BadFormat);
    }
    let (min, cp, erange) = strtoint(s, cp + 1);
    itm.tm_min = min;
    if erange {
        return Err(DtErr::FieldOverflow);
    }
    // In "mm:ss" forms the first number is the minute.
    let first_is_minute = |itm: &mut PgItm| -> Result<(), DtErr> {
        let min = i32::try_from(itm.tm_hour).map_err(|_| DtErr::FieldOverflow)?;
        itm.tm_sec = itm.tm_min;
        itm.tm_min = min;
        itm.tm_hour = 0;
        Ok(())
    };
    if at(s, cp) == 0 {
        itm.tm_sec = 0;
        // In an interval MINUTE TO SECOND, two fields are mm:ss.
        if range == (interval_mask(MINUTE) | interval_mask(SECOND)) {
            first_is_minute(&mut itm)?;
        }
    } else if at(s, cp) == b'.' {
        // mm:ss.sss is always MINUTE TO SECOND.
        fsec = parse_fractional_second(s, cp)?;
        first_is_minute(&mut itm)?;
    } else if at(s, cp) == b':' {
        let (sec, cp, erange) = strtoint(s, cp + 1);
        itm.tm_sec = sec;
        if erange {
            return Err(DtErr::FieldOverflow);
        }
        if at(s, cp) == b'.' {
            fsec = parse_fractional_second(s, cp)?;
        } else if at(s, cp) != 0 {
            return Err(DtErr::BadFormat);
        }
    } else {
        return Err(DtErr::BadFormat);
    }

    if itm.tm_hour < 0
        || itm.tm_min < 0
        || itm.tm_min > MINS_PER_HOUR - 1
        || itm.tm_sec < 0
        || itm.tm_sec > SECS_PER_MINUTE
        || fsec < 0
        || i64::from(fsec) > USECS_PER_SEC
    {
        return Err(DtErr::FieldOverflow);
    }

    itm.tm_usec = fsec;
    Ok(itm)
}

/// `DecodeDate`: reads a date with delimiters. `fmask` has the fields that
/// are there already, and the result has the fields that this function
/// read. The check of the values waits for [validate_date].
fn decode_date(
    s: &mut [u8],
    str: usize,
    mut fmask: i32,
    is2digits: &mut bool,
    tm: &mut PgTm,
    env: &Env<'_>,
) -> Result<i32, DtErr> {
    let mut fsec: Fsec = 0;
    let mut nf = 0;
    let mut have_text_month = false;
    let mut field: [Option<usize>; MAXDATEFIELDS] = [None; MAXDATEFIELDS];
    let mut tmask = 0;
    let mut str = str;

    while at(s, str) != 0 && nf < MAXDATEFIELDS {
        // Skip the separators.
        while at(s, str) != 0 && !at(s, str).is_ascii_alphanumeric() {
            str += 1;
        }
        if at(s, str) == 0 {
            // The string ends after a separator.
            return Err(DtErr::BadFormat);
        }

        field[nf] = Some(str);
        if at(s, str).is_ascii_digit() {
            while at(s, str).is_ascii_digit() {
                str += 1;
            }
        } else if at(s, str).is_ascii_alphabetic() {
            while at(s, str).is_ascii_alphabetic() {
                str += 1;
            }
        }

        // The character after the field ends it.
        if at(s, str) != 0 {
            s[str] = 0;
            str += 1;
        }
        nf += 1;
    }

    // The text fields first: a name is a month for certain.
    for slot in field.iter_mut().take(nf) {
        let start = slot.expect("each field has a start");
        if at(s, start).is_ascii_alphabetic() {
            let (ftype, val) = decode_special(cstr(s, start));
            if ftype == IGNORE_DTF {
                continue;
            }

            let dmask = dtk_m(ftype);
            match ftype {
                MONTH => {
                    tm.tm_mon = val;
                    have_text_month = true;
                }
                _ => return Err(DtErr::BadFormat),
            }
            if (fmask & dmask) != 0 {
                return Err(DtErr::BadFormat);
            }

            fmask |= dmask;
            tmask |= dmask;

            // This field is done.
            *slot = None;
        }
    }

    // Then the fields of digits.
    for slot in field.iter().take(nf) {
        let Some(start) = *slot else {
            continue;
        };
        let len = strlen(s, start);
        if len == 0 {
            return Err(DtErr::BadFormat);
        }

        let mut dmask = 0;
        decode_number(
            len,
            s,
            start,
            have_text_month,
            fmask,
            &mut dmask,
            tm,
            &mut fsec,
            is2digits,
            env,
        )?;

        if (fmask & dmask) != 0 {
            return Err(DtErr::BadFormat);
        }

        fmask |= dmask;
        tmask |= dmask;
    }

    if (fmask & !(dtk_m(DOY) | dtk_m(TZ))) != DTK_DATE_M {
        return Err(DtErr::BadFormat);
    }

    Ok(tmask)
}

/// `DecodeTime`: reads a time with delimiters into `tm` and `fsec`, for a
/// timestamp. The result is the mask of the fields.
fn decode_time(
    s: &[u8],
    str: usize,
    range: i32,
    tm: &mut PgTm,
    fsec: &mut Fsec,
) -> Result<i32, DtErr> {
    let itm = decode_time_common(s, str, range)?;
    tm.tm_hour = i32::try_from(itm.tm_hour).map_err(|_| DtErr::FieldOverflow)?;
    tm.tm_min = itm.tm_min;
    tm.tm_sec = itm.tm_sec;
    *fsec = itm.tm_usec;
    Ok(DTK_TIME_M)
}

/// `DecodeNumber`: reads a field of digits as the part of a date that the
/// fields before it (`fmask`) leave open.
#[expect(clippy::too_many_arguments)]
fn decode_number(
    flen: usize,
    s: &mut [u8],
    str: usize,
    have_text_month: bool,
    fmask: i32,
    tmask: &mut i32,
    tm: &mut PgTm,
    fsec: &mut Fsec,
    is2digits: &mut bool,
    env: &Env<'_>,
) -> Result<(), DtErr> {
    *tmask = 0;

    let (val, cp, erange) = strtoint(s, str);
    if erange {
        return Err(DtErr::FieldOverflow);
    }
    if cp == str {
        return Err(DtErr::BadFormat);
    }

    if at(s, cp) == b'.' {
        // More than two digits before the decimal point: a date or a time
        // without delimiters, such as 2001.360, 20011225 or 040506.789.
        if cp - str > 2 {
            decode_number_field(flen, s, str, fmask | DTK_DATE_M, tmask, tm, fsec, is2digits)?;
            return Ok(());
        }
        *fsec = parse_fractional_second(s, cp)?;
    } else if at(s, cp) != 0 {
        return Err(DtErr::BadFormat);
    }

    // The day of the year.
    if flen == 3 && (fmask & DTK_DATE_M) == dtk_m(YEAR) && (1..=366).contains(&val) {
        *tmask = dtk_m(DOY) | dtk_m(MONTH) | dtk_m(DAY);
        tm.tm_yday = val;
        // The month and the day wait for `validate_date`.
        return Ok(());
    }

    const YEAR_M: i32 = dtk_m(YEAR);
    const MONTH_M: i32 = dtk_m(MONTH);
    const DAY_M: i32 = dtk_m(DAY);
    match fmask & DTK_DATE_M {
        0 => {
            // Nothing yet. The field is the year of YYYY-MM-DD, with more
            // than two digits, or the first field of the order that
            // `DateOrder` gives.
            if flen >= 3 || env.date_order() == DATEORDER_YMD {
                *tmask = YEAR_M;
                tm.tm_year = val;
            } else if env.date_order() == DATEORDER_DMY {
                *tmask = DAY_M;
                tm.tm_mday = val;
            } else {
                *tmask = MONTH_M;
                tm.tm_mon = val;
            }
        }

        YEAR_M => {
            // The second field of YY-MM-DD.
            *tmask = MONTH_M;
            tm.tm_mon = val;
        }

        MONTH_M => {
            if have_text_month {
                // The first field of digits of a date with the name of a
                // month. MON-DD-YYYY, DD-MON-YYYY and YYYY-MON-DD are
                // clear. MON-DD-YY and DD-MON-YY are accepted in the orders
                // DMY and MDY, and YY-MON-DD in the order YMD.
                if flen >= 3 || env.date_order() == DATEORDER_YMD {
                    *tmask = YEAR_M;
                    tm.tm_year = val;
                } else {
                    *tmask = DAY_M;
                    tm.tm_mday = val;
                }
            } else {
                // The second field of MM-DD-YY.
                *tmask = DAY_M;
                tm.tm_mday = val;
            }
        }

        mask if mask == YEAR_M | MONTH_M => {
            if have_text_month {
                // DD-MON-YYYY is accepted also in the order YMD.
                if flen >= 3 && *is2digits {
                    // The first field of digits was the day, not the year.
                    *tmask = DAY_M;
                    tm.tm_mday = tm.tm_year;
                    tm.tm_year = val;
                    *is2digits = false;
                } else {
                    *tmask = DAY_M;
                    tm.tm_mday = val;
                }
            } else {
                // The third field of YY-MM-DD.
                *tmask = DAY_M;
                tm.tm_mday = val;
            }
        }

        DAY_M => {
            // The second field of DD-MM-YY.
            *tmask = MONTH_M;
            tm.tm_mon = val;
        }

        mask if mask == MONTH_M | DAY_M => {
            // The third field of DD-MM-YY or MM-DD-YY.
            *tmask = YEAR_M;
            tm.tm_year = val;
        }

        mask if mask == DTK_DATE_M => {
            // The date is complete, so this is a time.
            decode_number_field(flen, s, str, fmask, tmask, tm, fsec, is2digits)?;
            return Ok(());
        }

        _ => return Err(DtErr::BadFormat),
    }

    // A year of one or two digits gets its century later.
    if *tmask == YEAR_M {
        *is2digits = flen <= 2;
    }

    Ok(())
}

/// `DecodeNumberField`: reads digits as a date or a time without
/// delimiters. The result is the token `DTK_DATE` or `DTK_TIME`.
#[expect(clippy::too_many_arguments)]
fn decode_number_field(
    len: usize,
    s: &mut [u8],
    str: usize,
    fmask: i32,
    tmask: &mut i32,
    tm: &mut PgTm,
    fsec: &mut Fsec,
    is2digits: &mut bool,
) -> Result<i32, DtErr> {
    let mut len = len;

    // The field can be a part of a `DTK_DATE` field, which can have letters
    // and other punctuation. Only digits and decimal points are right
    // here. `parse_fraction` refuses a second decimal point.
    if strspn_digits(s, str, true) != len {
        return Err(DtErr::BadFormat);
    }

    if let Some(cp) = strchr(s, str, b'.') {
        // A decimal point: a date, or something with seconds.
        *fsec = parse_fractional_second(s, cp)?;
        // Cut the fraction off.
        s[cp] = 0;
        len = strlen(s, str);
    } else if (fmask & DTK_DATE_M) != DTK_DATE_M && len >= 6 {
        // No decimal point and no complete date yet. From the end: two
        // digits of the day, two of the month, and the rest is the year.
        *tmask = DTK_DATE_M;
        tm.tm_mday = atoi(s, str + (len - 2));
        s[str + (len - 2)] = 0;
        tm.tm_mon = atoi(s, str + (len - 4));
        s[str + (len - 4)] = 0;
        tm.tm_year = atoi(s, str);
        if len - 4 == 2 {
            *is2digits = true;
        }
        return Ok(DTK_DATE);
    }

    // The time is not complete yet.
    if (fmask & DTK_TIME_M) != DTK_TIME_M {
        if len == 6 {
            // hhmmss
            *tmask = DTK_TIME_M;
            tm.tm_sec = atoi(s, str + 4);
            s[str + 4] = 0;
            tm.tm_min = atoi(s, str + 2);
            s[str + 2] = 0;
            tm.tm_hour = atoi(s, str);
            return Ok(DTK_TIME);
        } else if len == 4 {
            // hhmm
            *tmask = DTK_TIME_M;
            tm.tm_sec = 0;
            tm.tm_min = atoi(s, str + 2);
            s[str + 2] = 0;
            tm.tm_hour = atoi(s, str);
            return Ok(DTK_TIME);
        }
    }

    Err(DtErr::BadFormat)
}

/// `ParseFractionalSecond`: [parse_fraction] in microseconds.
fn parse_fractional_second(s: &[u8], cp: usize) -> Result<Fsec, DtErr> {
    let frac = parse_fraction(s, cp)?;
    Ok((frac * 1_000_000.0).round_ties_even() as Fsec)
}

/// `DecodeTimezone` on the C string at `str`.
fn decode_timezone_at(s: &[u8], str: usize) -> Result<i32, DtErr> {
    // The first character is the sign.
    if at(s, str) != b'+' && at(s, str) != b'-' {
        return Err(DtErr::BadFormat);
    }

    let (mut hr, mut cp, erange) = strtoint(s, str + 1);
    if erange {
        return Err(DtErr::TzDispOverflow);
    }

    let min;
    let mut sec = 0;
    if at(s, cp) == b':' {
        let erange;
        (min, cp, erange) = strtoint(s, cp + 1);
        if erange {
            return Err(DtErr::TzDispOverflow);
        }
        if at(s, cp) == b':' {
            let erange;
            (sec, cp, erange) = strtoint(s, cp + 1);
            if erange {
                return Err(DtErr::TzDispOverflow);
            }
        }
    } else if at(s, cp) == 0 && strlen(s, str) > 3 {
        // The hour and the minute with no delimiter. "hhmmss" is not a
        // form.
        min = hr % 100;
        hr /= 100;
    } else {
        min = 0;
    }

    // See the notes at `MAX_TZDISP_HOUR`.
    if !(0..=MAX_TZDISP_HOUR).contains(&hr) {
        return Err(DtErr::TzDispOverflow);
    }
    if !(0..MINS_PER_HOUR).contains(&min) {
        return Err(DtErr::TzDispOverflow);
    }
    if !(0..SECS_PER_MINUTE).contains(&sec) {
        return Err(DtErr::TzDispOverflow);
    }

    let mut tz = (hr * MINS_PER_HOUR + min) * SECS_PER_MINUTE + sec;
    if at(s, str) == b'-' {
        tz = -tz;
    }

    if at(s, cp) != 0 {
        return Err(DtErr::BadFormat);
    }

    Ok(-tz)
}

/// The text of a field. `parse_date_time` keeps only ASCII in a field.
fn ascii(field: &[u8]) -> &str {
    std::str::from_utf8(field).expect("a field is ASCII")
}

/// `GetCurrentDateTime`: the time of the start of the transaction in the
/// session's zone.
pub(crate) fn get_current_date_time(session: &dyn Session) -> turso_core::Result<PgTm> {
    Ok(get_current_time_usec(session)?.0)
}

/// `GetCurrentTimeUsec`: the time of the start of the transaction in the
/// session's zone, with the microseconds and the offset from UTC in
/// seconds, positive west of Greenwich.
pub(crate) fn get_current_time_usec(
    session: &dyn Session,
) -> turso_core::Result<(PgTm, Fsec, i32)> {
    let cur_ts = session.transaction_timestamp();
    let zone = session.time_zone();
    let (tm, fsec, tz, _) =
        timestamp2tm_zone(cur_ts, zone.zone()).ok_or_else(timestamp_out_of_range)?;
    Ok((tm, fsec, tz))
}
