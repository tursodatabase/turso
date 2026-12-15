//! `cash_words` of cash.c: an amount of money written in English words.

use super::Cash;

const SMALL: [&str; 28] = [
    "zero",
    "one",
    "two",
    "three",
    "four",
    "five",
    "six",
    "seven",
    "eight",
    "nine",
    "ten",
    "eleven",
    "twelve",
    "thirteen",
    "fourteen",
    "fifteen",
    "sixteen",
    "seventeen",
    "eighteen",
    "nineteen",
    "twenty",
    "thirty",
    "forty",
    "fifty",
    "sixty",
    "seventy",
    "eighty",
    "ninety",
];

/// The words for a number below one thousand (`append_num_word`).
fn num_word(value: i64) -> String {
    let big = |index: i64| SMALL[18 + index as usize];
    let small = |index: i64| SMALL[index as usize];
    let tu = value % 100;
    if value <= 20 {
        return small(value).to_string();
    }
    if tu == 0 {
        return format!("{} hundred", small(value / 100));
    }
    if value > 99 {
        if value % 10 == 0 && tu > 10 {
            format!("{} hundred {}", small(value / 100), big(tu / 10))
        } else if tu < 20 {
            format!("{} hundred and {}", small(value / 100), small(tu))
        } else {
            format!(
                "{} hundred {} {}",
                small(value / 100),
                big(tu / 10),
                small(tu % 10)
            )
        }
    } else if value % 10 == 0 && tu > 10 {
        big(tu / 10).to_string()
    } else if tu < 20 {
        small(tu).to_string()
    } else {
        format!("{} {}", big(tu / 10), small(tu % 10))
    }
}

pub(crate) fn cash_words(cents: Cash) -> String {
    let mut text = String::new();
    if cents < 0 {
        text.push_str("minus ");
    }
    let amount = cents.unsigned_abs();
    let dollars = amount / 100;
    let cents_part = (amount % 100) as i64;
    let groups = [
        ((amount / 100_000_000_000_000_000) % 1000, " quadrillion "),
        ((amount / 100_000_000_000_000) % 1000, " trillion "),
        ((amount / 100_000_000_000) % 1000, " billion "),
        ((amount / 100_000_000) % 1000, " million "),
        ((amount / 100_000) % 1000, " thousand "),
    ];
    for (group, name) in groups {
        if group != 0 {
            text.push_str(&num_word(group as i64));
            text.push_str(name);
        }
    }
    let hundreds = ((amount / 100) % 1000) as i64;
    if hundreds != 0 {
        text.push_str(&num_word(hundreds));
    }
    if dollars == 0 {
        text.push_str("zero");
    }
    text.push_str(if dollars == 1 {
        " dollar and "
    } else {
        " dollars and "
    });
    text.push_str(&num_word(cents_part));
    text.push_str(if cents_part == 1 { " cent" } else { " cents" });
    let first = text.remove(0).to_ascii_uppercase();
    text.insert(0, first);
    text
}

#[cfg(test)]
mod tests {
    use super::cash_words;

    #[test]
    fn amounts_are_written_in_words() {
        assert_eq!(cash_words(0), "Zero dollars and zero cents");
        assert_eq!(cash_words(101), "One dollar and one cent");
        assert_eq!(
            cash_words(-123_456),
            "Minus one thousand two hundred thirty four dollars and fifty six cents"
        );
        assert_eq!(
            cash_words(100_000_000),
            "One million  dollars and zero cents"
        );
    }
}
