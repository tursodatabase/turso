use crate::civil::{days_from_civil, SECONDS_PER_DAY};
use crate::{lookup, zone, zones, AbbreviationMeaning, Offset, Zone};

fn instant(year: i64, month: i64, day: i64, hour: i64, minute: i64, second: i64) -> i64 {
    days_from_civil(year, month, day) * SECONDS_PER_DAY + hour * 3600 + minute * 60 + second
}

fn named(name: &str) -> &'static Zone {
    zone(name)
        .unwrap_or_else(|| panic!("{name} is a zone"))
        .zone
}

fn offset_of(zone: &Zone, utc: i64) -> (i32, bool, String) {
    let Offset {
        utc_offset,
        is_dst,
        abbreviation,
    } = zone.offset_at(utc);
    (utc_offset, is_dst, abbreviation.to_owned())
}

#[test]
fn the_data_has_a_version() {
    let mut reader = crate::reader::Reader::new(crate::ZONES);
    reader.take(crate::MAGIC.len()).unwrap();
    let length = usize::from(reader.take(1).unwrap()[0]);
    let version = reader.take(length).unwrap();
    let first_line = include_str!("../upstream/tzdata.zi")
        .lines()
        .next()
        .unwrap();
    assert_eq!(
        first_line,
        format!("# version {}", std::str::from_utf8(version).unwrap())
    );
}

#[test]
fn names_are_found_in_any_letter_case_and_keep_the_name_of_the_database() {
    assert_eq!(zone("europe/HELSINKI").unwrap().name, "Europe/Helsinki");
    assert_eq!(zone("us/pacific").unwrap().name, "US/Pacific");
    assert!(zone("Europe/Nowhere").is_none());
}

#[test]
fn a_link_has_the_rules_of_its_target() {
    let utc = instant(2026, 7, 1, 12, 0, 0);
    assert_eq!(
        offset_of(named("US/Pacific"), utc),
        offset_of(named("America/Los_Angeles"), utc)
    );
}

#[test]
fn daylight_time_starts_and_ends_at_the_transitions_of_the_table() {
    let new_york = named("America/New_York");
    let est = (-18000, false, "EST".to_owned());
    let edt = (-14400, true, "EDT".to_owned());
    assert_eq!(offset_of(new_york, instant(2026, 3, 8, 6, 59, 59)), est);
    assert_eq!(offset_of(new_york, instant(2026, 3, 8, 7, 0, 0)), edt);
    assert_eq!(offset_of(new_york, instant(2026, 11, 1, 5, 59, 59)), edt);
    assert_eq!(offset_of(new_york, instant(2026, 11, 1, 6, 0, 0)), est);
}

#[test]
fn years_after_the_table_follow_the_rule_of_the_footer() {
    let new_york = named("America/New_York");
    let est = (-18000, false, "EST".to_owned());
    let edt = (-14400, true, "EDT".to_owned());
    assert_eq!(offset_of(new_york, instant(2050, 3, 13, 6, 59, 59)), est);
    assert_eq!(offset_of(new_york, instant(2050, 3, 13, 7, 0, 0)), edt);
    assert_eq!(offset_of(new_york, instant(3000, 7, 1, 0, 0, 0)), edt);
    assert_eq!(offset_of(new_york, instant(3000, 1, 1, 0, 0, 0)), est);
}

#[test]
fn the_southern_hemisphere_has_daylight_time_at_the_turn_of_the_year() {
    let sydney = named("Australia/Sydney");
    assert_eq!(
        offset_of(sydney, instant(2026, 1, 1, 0, 0, 0)),
        (39600, true, "AEDT".to_owned())
    );
    assert_eq!(
        offset_of(sydney, instant(2026, 7, 1, 0, 0, 0)),
        (36000, false, "AEST".to_owned())
    );
    assert_eq!(
        offset_of(sydney, instant(2060, 1, 1, 0, 0, 0)),
        (39600, true, "AEDT".to_owned())
    );
}

#[test]
fn times_before_the_first_transition_use_the_local_mean_time() {
    assert_eq!(
        offset_of(named("Europe/Helsinki"), instant(1800, 1, 1, 0, 0, 0)),
        (5989, false, "LMT".to_owned())
    );
}

#[test]
fn a_zone_without_daylight_time_keeps_its_offset() {
    let tokyo = named("Asia/Tokyo");
    assert_eq!(
        offset_of(tokyo, instant(2026, 1, 1, 0, 0, 0)),
        (32400, false, "JST".to_owned())
    );
    assert_eq!(
        offset_of(tokyo, instant(2500, 1, 1, 0, 0, 0)),
        (32400, false, "JST".to_owned())
    );
}

#[test]
fn a_local_time_in_a_gap_takes_the_offset_before_it() {
    let resolved = named("America/New_York").resolve_local(instant(2026, 3, 8, 2, 30, 0));
    assert_eq!(resolved.utc, instant(2026, 3, 8, 7, 30, 0));
    assert_eq!(resolved.offset.utc_offset, -18000);
}

#[test]
fn an_ambiguous_local_time_takes_the_offset_after_it() {
    let resolved = named("America/New_York").resolve_local(instant(2026, 11, 1, 1, 30, 0));
    assert_eq!(resolved.utc, instant(2026, 11, 1, 6, 30, 0));
    assert_eq!(resolved.offset.utc_offset, -18000);
}

#[test]
fn a_local_time_away_from_a_transition_has_one_meaning() {
    let helsinki = named("Europe/Helsinki").resolve_local(instant(2026, 1, 1, 10, 0, 0));
    assert_eq!(helsinki.utc, instant(2026, 1, 1, 8, 0, 0));
    let summer = named("Europe/Helsinki").resolve_local(instant(2026, 7, 1, 10, 0, 0));
    assert_eq!(summer.utc, instant(2026, 7, 1, 7, 0, 0));
}

#[test]
fn a_posix_string_is_a_zone() {
    let posix = Zone::from_posix("EST5EDT,M3.2.0,M11.1.0").unwrap();
    let new_york = named("America/New_York");
    for utc in [
        instant(2026, 3, 8, 6, 59, 59),
        instant(2026, 3, 8, 7, 0, 0),
        instant(2026, 11, 1, 6, 0, 0),
        instant(1999, 7, 1, 0, 0, 0),
    ] {
        assert_eq!(offset_of(&posix, utc), offset_of(new_york, utc));
    }
}

#[test]
fn a_posix_string_without_rules_has_the_default_rules() {
    let posix = Zone::from_posix("EST5EDT").unwrap();
    assert_eq!(
        offset_of(&posix, instant(2026, 7, 1, 0, 0, 0)),
        (-14400, true, "EDT".to_owned())
    );
}

#[test]
fn a_posix_string_gives_the_offset_in_hours_west() {
    let fixed = Zone::from_posix("<+03>-3").unwrap();
    assert_eq!(offset_of(&fixed, 0), (10800, false, "+03".to_owned()));
}

#[test]
fn a_posix_number_may_have_leading_zeros() {
    let utc_offset = |spec: &str| Zone::from_posix(spec).unwrap().offset_at(0).utc_offset;
    assert_eq!(utc_offset("abc0000005"), -5 * 3600);
    assert_eq!(utc_offset("abc5:0000030"), -(5 * 3600 + 30 * 60));
    assert!(Zone::from_posix("abc5xyz0000004").is_some());
    assert!(Zone::from_posix("abc0000168").is_none());
}

#[test]
fn a_bad_posix_string_is_not_a_zone() {
    for spec in [
        "",
        "EST",
        "EST5EDT,M13.1.0,M11.1.0",
        "EST5EDT,M3.2.0",
        "EST5EDT,M3.2.0,M11.1.0,",
        "a1,M3.2.0,M11.1.0",
        "a1b;M3.2.0;M11.1.0",
        "abc+168",
        "<abc",
    ] {
        assert!(Zone::from_posix(spec).is_none(), "{spec}");
    }
}

#[test]
fn offsets_and_local_times_agree_with_postgres() {
    let mut checked = 0;
    for line in include_str!("golden.tsv").lines() {
        let fields: Vec<_> = line.split('\t').collect();
        let [name, kind, seconds, expected, abbreviation] = fields[..] else {
            panic!("bad golden line: {line}");
        };
        let zone = named(name);
        let seconds: i64 = seconds.parse().unwrap();
        let expected: i64 = expected.parse().unwrap();
        match kind {
            "u" => {
                let offset = zone.offset_at(seconds);
                assert_eq!(
                    (i64::from(offset.utc_offset), offset.abbreviation),
                    (expected, abbreviation),
                    "{line}"
                );
            }
            "l" => assert_eq!(zone.resolve_local(seconds).utc, expected, "{line}"),
            _ => panic!("bad golden line: {line}"),
        }
        checked += 1;
    }
    assert!(checked > 1000);
}

#[test]
fn only_a_zone_that_never_changes_has_a_fixed_offset() {
    assert_eq!(named("Asia/Tokyo").fixed_offset(), None);
    assert_eq!(
        named("Etc/GMT+5").fixed_offset().unwrap().utc_offset,
        -18000
    );
    assert_eq!(named("UTC").fixed_offset().unwrap().abbreviation, "UTC");
    assert!(Zone::from_posix("<+03>-3")
        .unwrap()
        .fixed_offset()
        .is_some());
    assert!(Zone::from_posix("EST5EDT")
        .unwrap()
        .fixed_offset()
        .is_none());
}

#[test]
fn a_lookup_prefers_the_database_and_falls_back_to_a_posix_string() {
    assert_eq!(lookup("europe/helsinki").unwrap().name(), "Europe/Helsinki");
    assert_eq!(lookup("EST5EDT").unwrap().name(), "EST5EDT");
    let posix = lookup("XYZ5ABC").unwrap();
    assert_eq!(posix.name(), "XYZ5ABC");
    assert_eq!(posix.zone().offset_at(0).utc_offset, -18000);
    assert!(lookup("nonsense").is_none());
}

#[test]
fn a_posix_string_takes_any_abbreviation_and_the_first_separator_of_a_rule_can_be_a_semicolon() {
    for spec in [
        "ab5",
        "5EDT",
        "z10:00",
        "<a b>-3",
        "<a>1<b>;M3.2.0,M11.1.0",
        "abc+167",
    ] {
        assert!(Zone::from_posix(spec).is_some(), "{spec}");
    }
}

#[test]
fn a_lookup_of_a_posix_string_uses_uppercase() {
    let found = lookup("pst8").unwrap();
    assert_eq!(found.name(), "PST8");
    assert_eq!(found.zone().offset_at(0).abbreviation, "PST");
}

#[test]
fn an_abbreviation_has_the_meaning_it_had_around_the_instant() {
    let moscow = named("Europe/Moscow");
    let summer_2026 = instant(2026, 7, 1, 7, 0, 0);
    let meaning = |abbreviation: &str, utc: i64| {
        moscow
            .offset_of_abbreviation(abbreviation, utc)
            .map(|offset| (offset.utc_offset, offset.is_dst))
    };
    assert_eq!(meaning("MSK", summer_2026), Some((3 * 3600, false)));
    assert_eq!(
        meaning("MSD", instant(2010, 7, 1, 0, 0, 0)),
        Some((4 * 3600, true))
    );
    assert_eq!(meaning("MSD", summer_2026), Some((4 * 3600, true)));
    assert_eq!(
        meaning("LMT", summer_2026),
        Some((2 * 3600 + 30 * 60 + 17, false))
    );
    assert_eq!(meaning("XYZ", summer_2026), None);
}

/// An abbreviation, its offset from UTC in seconds and whether it is daylight time.
type AbbreviationRow<'a> = (&'a str, i32, bool);

/// The rows of `select abbrev, extract(epoch from utc_offset), is_dst from pg_timezone_abbrevs_zone()` in PostgreSQL 18 with the zone as `TimeZone`, at the instant 1797316611 (2026-12-15 06:36:51 UTC). That function has the abbreviations of the zone in the order of PostgreSQL's list, with what each means at the instant. It leaves out an abbreviation that has a character that is not a letter.
const ABBREVIATIONS: &[(&str, &[AbbreviationRow<'static>])] = &[
    (
        "America/New_York",
        &[
            ("LMT", -17762, false),
            ("EDT", -14400, true),
            ("EST", -18000, false),
            ("EWT", -14400, true),
            ("EPT", -14400, true),
        ],
    ),
    (
        "America/Anchorage",
        &[
            ("LMT", -35976, false),
            ("AST", -36000, false),
            ("AWT", -32400, true),
            ("APT", -32400, true),
            ("AHST", -36000, false),
            ("AHDT", -32400, true),
            ("YST", -32400, false),
            ("AKDT", -28800, true),
            ("AKST", -32400, false),
        ],
    ),
    (
        "Australia/Lord_Howe",
        &[("LMT", 38180, false), ("AEST", 36000, false)],
    ),
    (
        "Europe/London",
        &[
            ("LMT", -75, false),
            ("BST", 3600, true),
            ("GMT", 0, false),
            ("BDST", 7200, true),
        ],
    ),
    (
        "Europe/Dublin",
        &[
            ("LMT", -1521, false),
            ("DMT", -1521, false),
            ("IST", 3600, false),
            ("BST", 3600, true),
            ("GMT", 0, true),
        ],
    ),
    (
        "Asia/Kolkata",
        &[
            ("LMT", 21208, false),
            ("HMT", 21200, false),
            ("MMT", 19270, false),
            ("IST", 19800, false),
        ],
    ),
    ("Etc/UTC", &[("UTC", 0, false)]),
    ("Africa/Casablanca", &[("LMT", -1820, false)]),
    ("FOO5BAR", &[("FOO", -18000, false), ("BAR", -14400, true)]),
    ("XYZ-3", &[("XYZ", 10800, false)]),
    (
        "XXX3YYY,0/0,J365/25",
        &[("XXX", -10800, false), ("YYY", -7200, true)],
    ),
    (
        "AAA-10BBB,M10.1.0,M4.1.0/3",
        &[("AAA", 36000, false), ("BBB", 39600, true)],
    ),
    ("<+05>-5<+06>,M3.5.0,M10.5.0", &[]),
    (
        "EST5EDT,M3.2.0,M11.1.0",
        &[("EST", -18000, false), ("EDT", -14400, true)],
    ),
];

#[test]
fn the_abbreviations_of_a_zone_are_those_of_postgres_in_its_order() {
    let now = 1797316611;
    for (name, expected) in ABBREVIATIONS {
        let found = lookup(name).unwrap_or_else(|| panic!("{name} is a zone"));
        let zone = found.zone();
        let rows: Vec<AbbreviationRow> = zone
            .abbreviations()
            .filter(|abbreviation| abbreviation.bytes().all(|b| b.is_ascii_uppercase()))
            .filter_map(|abbreviation| {
                let offset = zone.offset_of_abbreviation(abbreviation, now)?;
                Some((abbreviation, offset.utc_offset, offset.is_dst))
            })
            .collect();
        assert_eq!(rows, *expected, "{name}");
    }
}

// PostgreSQL shows no such abbreviation in `pg_timezone_abbrevs_zone()`, so the places of these in the order are those of the file of the zone.
#[test]
fn the_abbreviations_have_those_that_are_not_letters() {
    let abbreviations = |name: &str| -> Vec<&str> { named(name).abbreviations().collect() };
    assert_eq!(
        abbreviations("Australia/Lord_Howe"),
        ["LMT", "AEST", "+1130", "+1030", "+11"]
    );
    let posix = lookup("<+05>-5<+06>,M3.5.0,M10.5.0").unwrap();
    assert_eq!(
        posix.zone().abbreviations().collect::<Vec<_>>(),
        ["+05", "+06"]
    );
}

// In PostgreSQL 18 with `TimeZone` Europe/Dublin, `1917-07-01 12:00 IST` is 11:25:21 UTC and `2020-07-01 12:00 IST` is 11:00:00 UTC: IST has two meanings there. With America/New_York, `2020-07-01 12:00 EST` is 17:00:00 UTC, `1900-07-01 12:00 EDT` is 16:00:00 UTC and `2020-07-01 12:00 LMT` is 16:56:02 UTC.
#[test]
fn an_abbreviation_has_one_meaning_or_more_in_a_zone() {
    let dublin = named("Europe/Dublin");
    assert_eq!(
        dublin.abbreviation_meaning("IST"),
        Some(AbbreviationMeaning::Varying)
    );
    let meaning_at = |utc: i64| {
        let offset = dublin.offset_of_abbreviation("IST", utc).unwrap();
        (offset.utc_offset, offset.is_dst)
    };
    assert_eq!(
        meaning_at(instant(1917, 7, 1, 12, 0, 0)),
        (34 * 60 + 39, true)
    );
    assert_eq!(meaning_at(instant(2020, 7, 1, 12, 0, 0)), (3600, false));

    let new_york = named("America/New_York");
    let fixed =
        |utc_offset: i32, is_dst: bool| Some(AbbreviationMeaning::Fixed { utc_offset, is_dst });
    assert_eq!(new_york.abbreviation_meaning("EST"), fixed(-18000, false));
    assert_eq!(new_york.abbreviation_meaning("EDT"), fixed(-14400, true));
    assert_eq!(new_york.abbreviation_meaning("LMT"), fixed(-17762, false));
    assert_eq!(new_york.abbreviation_meaning("PST"), None);
    assert_eq!(new_york.abbreviation_meaning("est"), None);
    // An abbreviation that is the end of another one is not one of the list.
    assert_eq!(new_york.abbreviation_meaning("ST"), None);
}

#[test]
fn a_zone_has_a_single_offset_when_all_its_types_have_it() {
    assert_eq!(named("Etc/UTC").single_utc_offset(), Some(0));
    assert_eq!(named("Etc/GMT+12").single_utc_offset(), Some(-12 * 3600));
    assert_eq!(named("Asia/Kolkata").single_utc_offset(), None);
    assert_eq!(named("America/New_York").single_utc_offset(), None);
    assert_eq!(
        lookup("XYZ-3").unwrap().zone().single_utc_offset(),
        Some(10800)
    );
    assert_eq!(lookup("FOO5BAR").unwrap().zone().single_utc_offset(), None);
}

#[test]
fn the_zones_are_all_the_names_of_the_database() {
    let names: Vec<&str> = zones().map(|named| named.name).collect();
    for name in [
        "America/New_York",
        "Etc/UTC",
        "UTC",
        "US/Eastern",
        "Factory",
    ] {
        assert!(names.contains(&name), "{name}");
    }
    let mut unique = names.clone();
    unique.sort_unstable();
    unique.dedup();
    assert_eq!(unique.len(), names.len());
    for named in zones() {
        assert!(std::ptr::eq(named.zone, zone(named.name).unwrap().zone));
    }
}
