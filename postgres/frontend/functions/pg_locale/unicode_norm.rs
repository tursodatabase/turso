//! Port of `src/common/unicode_norm.c`: the normalization forms of Unicode,
//! of the Unicode version of PostgreSQL.

use turso_core::Result;

use super::unicode_norm_table::{
    Decomposition, DECOMP_COMPAT, DECOMP_INLINE, DECOMP_NO_COMPOSE, UNICODE_DECOMP_CODEPOINTS,
    UNICODE_DECOMP_MAIN, UNICODE_NORM_PROPS_NFC_QC, UNICODE_NORM_PROPS_NFKC_QC, UNICODE_RECOMP,
};
use crate::functions::error::{ereport, ERRCODE_INTERNAL_ERROR};

/// PostgreSQL's `UnicodeNormalizationForm`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(in crate::functions) enum UnicodeNormalizationForm {
    Nfc,
    Nfd,
    Nfkc,
    Nfkd,
}

/// PostgreSQL's `UnicodeNormalizationQC`: the result of the quick check.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(in crate::functions) enum UnicodeNormalizationQC {
    No,
    Yes,
    Maybe,
}

// The constants of the arithmetic decomposition of a Hangul syllable.
const SBASE: u32 = 0xAC00;
const LBASE: u32 = 0x1100;
const VBASE: u32 = 0x1161;
const TBASE: u32 = 0x11A7;
const LCOUNT: u32 = 19;
const VCOUNT: u32 = 21;
const TCOUNT: u32 = 28;
const NCOUNT: u32 = VCOUNT * TCOUNT;
const SCOUNT: u32 = LCOUNT * NCOUNT;

/// PostgreSQL's `MaxAllocSize`: the size limit of one allocation.
const MAX_ALLOC_SIZE: usize = 0x3fff_ffff;

/// The code points of `input` in the normalization form `form`.
pub(in crate::functions) fn unicode_normalize(
    form: UnicodeNormalizationForm,
    input: &[u32],
) -> Result<Vec<u32>> {
    use UnicodeNormalizationForm::{Nfc, Nfkc, Nfkd};
    let compat = form == Nfkc || form == Nfkd;
    let recompose = form == Nfc || form == Nfkc;

    // First, decompose each character. PostgreSQL computes the size of
    // the result first, and its allocation fails when the size is more
    // than `MaxAllocSize`.
    let mut decomp_size = 0usize;
    for &code in input {
        decomp_size += get_decomposed_size(code, compat);
        if decomp_size > MAX_ALLOC_SIZE / 4 {
            return Err(ereport(
                ERRCODE_INTERNAL_ERROR,
                format!(
                    "invalid memory alloc request size {}",
                    (decomp_size + 1) * 4
                ),
            ));
        }
    }
    let mut decomp_chars = Vec::with_capacity(decomp_size);
    for &code in input {
        decompose_code(code, compat, &mut decomp_chars);
    }
    assert_eq!(decomp_chars.len(), decomp_size);
    if decomp_size == 0 {
        return Ok(decomp_chars);
    }

    // Now apply the canonical order. Two characters next to each other
    // change places when the combining class of the first is more than
    // that of the second and the second is not a starter. A starter has
    // the class 0.
    let mut count = 1;
    while count < decomp_size {
        let prev_class = get_canonical_class(decomp_chars[count - 1]);
        let next_class = get_canonical_class(decomp_chars[count]);
        if prev_class == 0 || next_class == 0 || prev_class <= next_class {
            count += 1;
            continue;
        }
        decomp_chars.swap(count - 1, count);
        // Go back to examine the pair before this one again.
        if count > 1 {
            count -= 1;
        } else {
            count += 1;
        }
    }

    if !recompose {
        return Ok(decomp_chars);
    }

    // The last phase of NFC and NFKC: compose the characters again, by
    // their combining classes.
    let mut recomp_chars = Vec::with_capacity(decomp_size);
    // No class is less than -1, so the first test needs no special case.
    let mut last_class: i32 = -1;
    let mut starter_pos = 0;
    let mut starter_ch = decomp_chars[0];
    recomp_chars.push(starter_ch);
    for &ch in &decomp_chars[1..] {
        let ch_class = i32::from(get_canonical_class(ch));
        let composite = if last_class < ch_class {
            recompose_code(starter_ch, ch)
        } else {
            None
        };
        if let Some(composite) = composite {
            recomp_chars[starter_pos] = composite;
            starter_ch = composite;
        } else if ch_class == 0 {
            starter_pos = recomp_chars.len();
            starter_ch = ch;
            last_class = -1;
            recomp_chars.push(ch);
        } else {
            last_class = ch_class;
            recomp_chars.push(ch);
        }
    }
    Ok(recomp_chars)
}

/// The quick check of the normalization form `form` on `input`: Unicode
/// Standard Annex #15, "Detecting Normalization Forms".
pub(in crate::functions) fn unicode_is_normalized_quickcheck(
    form: UnicodeNormalizationForm,
    input: &[u32],
) -> UnicodeNormalizationQC {
    use UnicodeNormalizationForm::{Nfd, Nfkd};
    // PostgreSQL has no tables for the "D" forms: they are large, and the
    // slow path is fast for these forms, because it does not compose.
    if form == Nfd || form == Nfkd {
        return UnicodeNormalizationQC::Maybe;
    }
    let mut last_canonical_class = 0;
    let mut result = UnicodeNormalizationQC::Yes;
    for &ch in input {
        let canonical_class = get_canonical_class(ch);
        if last_canonical_class > canonical_class && canonical_class != 0 {
            return UnicodeNormalizationQC::No;
        }
        match qc_is_allowed(form, ch) {
            UnicodeNormalizationQC::No => return UnicodeNormalizationQC::No,
            UnicodeNormalizationQC::Maybe => result = UnicodeNormalizationQC::Maybe,
            UnicodeNormalizationQC::Yes => {}
        }
        last_canonical_class = canonical_class;
    }
    result
}

/// The quick check property of `ch` for the form `form`, which is NFC or
/// NFKC.
fn qc_is_allowed(form: UnicodeNormalizationForm, ch: u32) -> UnicodeNormalizationQC {
    let props: &[(u32, u8)] = match form {
        UnicodeNormalizationForm::Nfc => &UNICODE_NORM_PROPS_NFC_QC,
        UnicodeNormalizationForm::Nfkc => &UNICODE_NORM_PROPS_NFKC_QC,
        _ => unreachable!("only the composed forms have a quick check table"),
    };
    match props.binary_search_by_key(&ch, |&(codepoint, _)| codepoint) {
        Ok(position) if props[position].1 == 0 => UnicodeNormalizationQC::No,
        Ok(_) => UnicodeNormalizationQC::Maybe,
        Err(_) => UnicodeNormalizationQC::Yes,
    }
}

/// Appends the decomposition of `code` to `result`. A character of a
/// decomposition can have a decomposition too.
fn decompose_code(code: u32, compat: bool, result: &mut Vec<u32>) {
    // The decomposition of a Hangul syllable is arithmetic. The tables do
    // not have it.
    if (SBASE..SBASE + SCOUNT).contains(&code) {
        let sindex = code - SBASE;
        let tindex = sindex % TCOUNT;
        result.push(LBASE + sindex / NCOUNT);
        result.push(VBASE + (sindex % NCOUNT) / TCOUNT);
        if tindex != 0 {
            result.push(TBASE + tindex);
        }
        return;
    }
    match get_code_entry(code).filter(|entry| decomposes(entry, compat)) {
        None => result.push(code),
        Some(entry) => {
            for_each_decomposition_code(entry, |lcode| decompose_code(lcode, compat, result));
        }
    }
}

/// The composition of the characters `start` and `code`, or None.
fn recompose_code(start: u32, code: u32) -> Option<u32> {
    // The composition of Hangul characters is arithmetic: first L and V,
    // then LV and T.
    if (LBASE..LBASE + LCOUNT).contains(&start) && (VBASE..VBASE + VCOUNT).contains(&code) {
        let lindex = start - LBASE;
        let vindex = code - VBASE;
        return Some(SBASE + (lindex * VCOUNT + vindex) * TCOUNT);
    }
    if (SBASE..SBASE + SCOUNT).contains(&start)
        && (start - SBASE) % TCOUNT == 0
        && (TBASE..TBASE + TCOUNT).contains(&code)
    {
        return Some(start + (code - TBASE));
    }
    let position = UNICODE_RECOMP
        .binary_search_by_key(&(start, code), |&(first, second, _)| (first, second))
        .ok()?;
    Some(UNICODE_RECOMP[position].2)
}

/// The number of characters of the full decomposition of `code`.
fn get_decomposed_size(code: u32, compat: bool) -> usize {
    if (SBASE..SBASE + SCOUNT).contains(&code) {
        return if (code - SBASE) % TCOUNT != 0 { 3 } else { 2 };
    }
    match get_code_entry(code).filter(|entry| decomposes(entry, compat)) {
        None => 1,
        Some(entry) => {
            let mut size = 0;
            for_each_decomposition_code(entry, |lcode| size += get_decomposed_size(lcode, compat));
            size
        }
    }
}

/// Whether the entry has a decomposition that the form uses: a
/// compatibility mapping counts only with `compat`.
fn decomposes(entry: &Decomposition, compat: bool) -> bool {
    decomposition_size(entry) != 0 && (compat || entry.dec_size_flags & DECOMP_COMPAT == 0)
}

/// `get_code_decomposition`: calls `each` on the characters of the
/// decomposition of `entry`.
fn for_each_decomposition_code(entry: &Decomposition, mut each: impl FnMut(u32)) {
    if entry.dec_size_flags & DECOMP_INLINE != 0 {
        assert_eq!(decomposition_size(entry), 1);
        each(u32::from(entry.dec_index));
    } else {
        let start = usize::from(entry.dec_index);
        for &code in &UNICODE_DECOMP_CODEPOINTS[start..start + decomposition_size(entry)] {
            each(code);
        }
    }
}

fn decomposition_size(entry: &Decomposition) -> usize {
    // The flags are the three high bits.
    let flags = DECOMP_NO_COMPOSE | DECOMP_INLINE | DECOMP_COMPAT;
    usize::from(entry.dec_size_flags & !flags)
}

/// The combining class of `code`. A character with no entry is a Hangul
/// character or has the class 0 and no decomposition.
fn get_canonical_class(code: u32) -> u8 {
    get_code_entry(code).map_or(0, |entry| entry.comb_class)
}

/// The entry of `code` in the decomposition table. PostgreSQL's server
/// finds it with a perfect hash function, and its client programs with a
/// binary search, as here.
fn get_code_entry(code: u32) -> Option<&'static Decomposition> {
    let position = UNICODE_DECOMP_MAIN
        .binary_search_by_key(&code, |entry| entry.codepoint)
        .ok()?;
    Some(&UNICODE_DECOMP_MAIN[position])
}
