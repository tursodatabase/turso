//! The time zone abbreviations of PostgreSQL's default set (`tznames/Default`)
//! that a date or timestamp text may use.

use turso_pg_tz::Zone;

#[derive(Clone, Copy)]
pub(super) enum Abbreviation {
    /// A fixed offset in seconds east of UTC.
    Fixed { offset: i32, is_dst: bool },
    /// An abbreviation that PostgreSQL resolves with the rules of a zone.
    Zone(&'static str),
}

/// The abbreviation `word`, which is in lowercase.
pub(super) fn abbreviation(word: &str) -> Option<Abbreviation> {
    ABBREVIATIONS
        .binary_search_by(|(name, _)| (*name).cmp(word))
        .ok()
        .map(|index| ABBREVIATIONS[index].1)
}

/// An abbreviation that PostgreSQL resolves with the rules of a zone, such as `MSK`.
pub(super) struct AbbreviationZone {
    zone: &'static Zone,
    abbreviation: String,
}

impl AbbreviationZone {
    pub(super) fn new(zone_name: &str, abbreviation: &str) -> Self {
        AbbreviationZone {
            zone: turso_pg_tz::zone(zone_name)
                .expect("the database has the zone of every abbreviation")
                .zone,
            abbreviation: abbreviation.to_ascii_uppercase(),
        }
    }

    /// The seconds east of UTC that the abbreviation has in its zone at the UTC time `utc`, in Unix seconds: what the zone has then if the abbreviation is not one of its own, as `DetermineTimeZoneAbbrevOffsetTS` does.
    pub(super) fn offset_at_instant(&self, utc: i64) -> i32 {
        self.zone
            .offset_of_abbreviation(&self.abbreviation, utc)
            .unwrap_or_else(|| self.zone.offset_at(utc))
            .utc_offset
    }

    /// As `offset_at_instant`, for the local time `local`, in Unix seconds as if it were UTC: `DetermineTimeZoneAbbrevOffset`.
    pub(super) fn offset_at_local(&self, local: i64) -> i32 {
        let resolved = self.zone.resolve_local(local);
        self.zone
            .offset_of_abbreviation(&self.abbreviation, resolved.utc)
            .unwrap_or(resolved.offset)
            .utc_offset
    }
}

const ABBREVIATIONS: &[(&str, Abbreviation)] = &[
    (
        "acdt",
        Abbreviation::Fixed {
            offset: 37800,
            is_dst: true,
        },
    ),
    (
        "acsst",
        Abbreviation::Fixed {
            offset: 37800,
            is_dst: true,
        },
    ),
    (
        "acst",
        Abbreviation::Fixed {
            offset: 34200,
            is_dst: false,
        },
    ),
    (
        "act",
        Abbreviation::Fixed {
            offset: -18000,
            is_dst: false,
        },
    ),
    (
        "acwst",
        Abbreviation::Fixed {
            offset: 31500,
            is_dst: false,
        },
    ),
    (
        "adt",
        Abbreviation::Fixed {
            offset: -10800,
            is_dst: true,
        },
    ),
    (
        "aedt",
        Abbreviation::Fixed {
            offset: 39600,
            is_dst: true,
        },
    ),
    (
        "aesst",
        Abbreviation::Fixed {
            offset: 39600,
            is_dst: true,
        },
    ),
    (
        "aest",
        Abbreviation::Fixed {
            offset: 36000,
            is_dst: false,
        },
    ),
    (
        "aft",
        Abbreviation::Fixed {
            offset: 16200,
            is_dst: false,
        },
    ),
    (
        "akdt",
        Abbreviation::Fixed {
            offset: -28800,
            is_dst: true,
        },
    ),
    (
        "akst",
        Abbreviation::Fixed {
            offset: -32400,
            is_dst: false,
        },
    ),
    (
        "almst",
        Abbreviation::Fixed {
            offset: 25200,
            is_dst: true,
        },
    ),
    (
        "almt",
        Abbreviation::Fixed {
            offset: 21600,
            is_dst: false,
        },
    ),
    ("amst", Abbreviation::Zone("Asia/Yerevan")),
    (
        "amt",
        Abbreviation::Fixed {
            offset: -14400,
            is_dst: false,
        },
    ),
    ("anast", Abbreviation::Zone("Asia/Anadyr")),
    ("anat", Abbreviation::Zone("Asia/Anadyr")),
    ("arst", Abbreviation::Zone("America/Argentina/Buenos_Aires")),
    ("art", Abbreviation::Zone("America/Argentina/Buenos_Aires")),
    (
        "ast",
        Abbreviation::Fixed {
            offset: -14400,
            is_dst: false,
        },
    ),
    (
        "awsst",
        Abbreviation::Fixed {
            offset: 32400,
            is_dst: true,
        },
    ),
    (
        "awst",
        Abbreviation::Fixed {
            offset: 28800,
            is_dst: false,
        },
    ),
    (
        "azost",
        Abbreviation::Fixed {
            offset: 0,
            is_dst: true,
        },
    ),
    (
        "azot",
        Abbreviation::Fixed {
            offset: -3600,
            is_dst: false,
        },
    ),
    ("azst", Abbreviation::Zone("Asia/Baku")),
    ("azt", Abbreviation::Zone("Asia/Baku")),
    (
        "bdst",
        Abbreviation::Fixed {
            offset: 7200,
            is_dst: true,
        },
    ),
    (
        "bdt",
        Abbreviation::Fixed {
            offset: 21600,
            is_dst: false,
        },
    ),
    (
        "bnt",
        Abbreviation::Fixed {
            offset: 28800,
            is_dst: false,
        },
    ),
    (
        "bort",
        Abbreviation::Fixed {
            offset: 28800,
            is_dst: false,
        },
    ),
    (
        "bot",
        Abbreviation::Fixed {
            offset: -14400,
            is_dst: false,
        },
    ),
    (
        "bra",
        Abbreviation::Fixed {
            offset: -10800,
            is_dst: false,
        },
    ),
    (
        "brst",
        Abbreviation::Fixed {
            offset: -7200,
            is_dst: true,
        },
    ),
    (
        "brt",
        Abbreviation::Fixed {
            offset: -10800,
            is_dst: false,
        },
    ),
    (
        "bst",
        Abbreviation::Fixed {
            offset: 3600,
            is_dst: true,
        },
    ),
    (
        "btt",
        Abbreviation::Fixed {
            offset: 21600,
            is_dst: false,
        },
    ),
    (
        "cadt",
        Abbreviation::Fixed {
            offset: 37800,
            is_dst: true,
        },
    ),
    (
        "cast",
        Abbreviation::Fixed {
            offset: 34200,
            is_dst: false,
        },
    ),
    (
        "cct",
        Abbreviation::Fixed {
            offset: 28800,
            is_dst: false,
        },
    ),
    (
        "cdt",
        Abbreviation::Fixed {
            offset: -18000,
            is_dst: true,
        },
    ),
    (
        "cest",
        Abbreviation::Fixed {
            offset: 7200,
            is_dst: true,
        },
    ),
    (
        "cet",
        Abbreviation::Fixed {
            offset: 3600,
            is_dst: false,
        },
    ),
    (
        "cetdst",
        Abbreviation::Fixed {
            offset: 7200,
            is_dst: true,
        },
    ),
    (
        "chadt",
        Abbreviation::Fixed {
            offset: 49500,
            is_dst: true,
        },
    ),
    (
        "chast",
        Abbreviation::Fixed {
            offset: 45900,
            is_dst: false,
        },
    ),
    (
        "chut",
        Abbreviation::Fixed {
            offset: 36000,
            is_dst: false,
        },
    ),
    ("ckt", Abbreviation::Zone("Pacific/Rarotonga")),
    (
        "clst",
        Abbreviation::Fixed {
            offset: -10800,
            is_dst: true,
        },
    ),
    ("clt", Abbreviation::Zone("America/Santiago")),
    (
        "cot",
        Abbreviation::Fixed {
            offset: -18000,
            is_dst: false,
        },
    ),
    (
        "cst",
        Abbreviation::Fixed {
            offset: -21600,
            is_dst: false,
        },
    ),
    (
        "cxt",
        Abbreviation::Fixed {
            offset: 25200,
            is_dst: false,
        },
    ),
    ("davt", Abbreviation::Zone("Antarctica/Davis")),
    (
        "ddut",
        Abbreviation::Fixed {
            offset: 36000,
            is_dst: false,
        },
    ),
    ("easst", Abbreviation::Zone("Pacific/Easter")),
    ("east", Abbreviation::Zone("Pacific/Easter")),
    (
        "eat",
        Abbreviation::Fixed {
            offset: 10800,
            is_dst: false,
        },
    ),
    (
        "edt",
        Abbreviation::Fixed {
            offset: -14400,
            is_dst: true,
        },
    ),
    (
        "eest",
        Abbreviation::Fixed {
            offset: 10800,
            is_dst: true,
        },
    ),
    (
        "eet",
        Abbreviation::Fixed {
            offset: 7200,
            is_dst: false,
        },
    ),
    (
        "eetdst",
        Abbreviation::Fixed {
            offset: 10800,
            is_dst: true,
        },
    ),
    (
        "egst",
        Abbreviation::Fixed {
            offset: 0,
            is_dst: true,
        },
    ),
    (
        "egt",
        Abbreviation::Fixed {
            offset: -3600,
            is_dst: false,
        },
    ),
    (
        "est",
        Abbreviation::Fixed {
            offset: -18000,
            is_dst: false,
        },
    ),
    (
        "fet",
        Abbreviation::Fixed {
            offset: 10800,
            is_dst: false,
        },
    ),
    (
        "fjst",
        Abbreviation::Fixed {
            offset: 46800,
            is_dst: true,
        },
    ),
    (
        "fjt",
        Abbreviation::Fixed {
            offset: 43200,
            is_dst: false,
        },
    ),
    ("fkst", Abbreviation::Zone("Atlantic/Stanley")),
    ("fkt", Abbreviation::Zone("Atlantic/Stanley")),
    (
        "fnst",
        Abbreviation::Fixed {
            offset: -3600,
            is_dst: true,
        },
    ),
    (
        "fnt",
        Abbreviation::Fixed {
            offset: -7200,
            is_dst: false,
        },
    ),
    (
        "galt",
        Abbreviation::Fixed {
            offset: -21600,
            is_dst: false,
        },
    ),
    (
        "gamt",
        Abbreviation::Fixed {
            offset: -32400,
            is_dst: false,
        },
    ),
    ("gest", Abbreviation::Zone("Asia/Tbilisi")),
    ("get", Abbreviation::Zone("Asia/Tbilisi")),
    (
        "gft",
        Abbreviation::Fixed {
            offset: -10800,
            is_dst: false,
        },
    ),
    (
        "gilt",
        Abbreviation::Fixed {
            offset: 43200,
            is_dst: false,
        },
    ),
    (
        "gmt",
        Abbreviation::Fixed {
            offset: 0,
            is_dst: false,
        },
    ),
    ("gyt", Abbreviation::Zone("America/Guyana")),
    (
        "hkt",
        Abbreviation::Fixed {
            offset: 28800,
            is_dst: false,
        },
    ),
    (
        "hst",
        Abbreviation::Fixed {
            offset: -36000,
            is_dst: false,
        },
    ),
    (
        "ict",
        Abbreviation::Fixed {
            offset: 25200,
            is_dst: false,
        },
    ),
    (
        "idt",
        Abbreviation::Fixed {
            offset: 10800,
            is_dst: true,
        },
    ),
    ("iot", Abbreviation::Zone("Indian/Chagos")),
    ("irkst", Abbreviation::Zone("Asia/Irkutsk")),
    ("irkt", Abbreviation::Zone("Asia/Irkutsk")),
    (
        "irt",
        Abbreviation::Fixed {
            offset: 12600,
            is_dst: false,
        },
    ),
    (
        "ist",
        Abbreviation::Fixed {
            offset: 7200,
            is_dst: false,
        },
    ),
    (
        "jayt",
        Abbreviation::Fixed {
            offset: 32400,
            is_dst: false,
        },
    ),
    (
        "jst",
        Abbreviation::Fixed {
            offset: 32400,
            is_dst: false,
        },
    ),
    (
        "kdt",
        Abbreviation::Fixed {
            offset: 36000,
            is_dst: true,
        },
    ),
    (
        "kgst",
        Abbreviation::Fixed {
            offset: 21600,
            is_dst: true,
        },
    ),
    ("kgt", Abbreviation::Zone("Asia/Bishkek")),
    ("kost", Abbreviation::Zone("Pacific/Kosrae")),
    ("krast", Abbreviation::Zone("Asia/Krasnoyarsk")),
    ("krat", Abbreviation::Zone("Asia/Krasnoyarsk")),
    (
        "kst",
        Abbreviation::Fixed {
            offset: 32400,
            is_dst: false,
        },
    ),
    ("lhdt", Abbreviation::Zone("Australia/Lord_Howe")),
    (
        "lhst",
        Abbreviation::Fixed {
            offset: 37800,
            is_dst: false,
        },
    ),
    (
        "ligt",
        Abbreviation::Fixed {
            offset: 36000,
            is_dst: false,
        },
    ),
    ("lint", Abbreviation::Zone("Pacific/Kiritimati")),
    ("lkt", Abbreviation::Zone("Asia/Colombo")),
    ("magst", Abbreviation::Zone("Asia/Magadan")),
    ("magt", Abbreviation::Zone("Asia/Magadan")),
    (
        "mart",
        Abbreviation::Fixed {
            offset: -34200,
            is_dst: false,
        },
    ),
    ("mawt", Abbreviation::Zone("Antarctica/Mawson")),
    (
        "mdt",
        Abbreviation::Fixed {
            offset: -21600,
            is_dst: true,
        },
    ),
    (
        "mest",
        Abbreviation::Fixed {
            offset: 7200,
            is_dst: true,
        },
    ),
    (
        "mesz",
        Abbreviation::Fixed {
            offset: 7200,
            is_dst: true,
        },
    ),
    (
        "met",
        Abbreviation::Fixed {
            offset: 3600,
            is_dst: false,
        },
    ),
    (
        "metdst",
        Abbreviation::Fixed {
            offset: 7200,
            is_dst: true,
        },
    ),
    (
        "mez",
        Abbreviation::Fixed {
            offset: 3600,
            is_dst: false,
        },
    ),
    (
        "mht",
        Abbreviation::Fixed {
            offset: 43200,
            is_dst: false,
        },
    ),
    (
        "mmt",
        Abbreviation::Fixed {
            offset: 23400,
            is_dst: false,
        },
    ),
    (
        "mpt",
        Abbreviation::Fixed {
            offset: 36000,
            is_dst: false,
        },
    ),
    (
        "msd",
        Abbreviation::Fixed {
            offset: 14400,
            is_dst: true,
        },
    ),
    ("msk", Abbreviation::Zone("Europe/Moscow")),
    (
        "mst",
        Abbreviation::Fixed {
            offset: -25200,
            is_dst: false,
        },
    ),
    (
        "must",
        Abbreviation::Fixed {
            offset: 18000,
            is_dst: true,
        },
    ),
    (
        "mut",
        Abbreviation::Fixed {
            offset: 14400,
            is_dst: false,
        },
    ),
    (
        "mvt",
        Abbreviation::Fixed {
            offset: 18000,
            is_dst: false,
        },
    ),
    (
        "myt",
        Abbreviation::Fixed {
            offset: 28800,
            is_dst: false,
        },
    ),
    (
        "ndt",
        Abbreviation::Fixed {
            offset: -9000,
            is_dst: true,
        },
    ),
    (
        "nft",
        Abbreviation::Fixed {
            offset: -12600,
            is_dst: false,
        },
    ),
    ("novst", Abbreviation::Zone("Asia/Novosibirsk")),
    ("novt", Abbreviation::Zone("Asia/Novosibirsk")),
    (
        "npt",
        Abbreviation::Fixed {
            offset: 20700,
            is_dst: false,
        },
    ),
    (
        "nst",
        Abbreviation::Fixed {
            offset: -12600,
            is_dst: false,
        },
    ),
    ("nut", Abbreviation::Zone("Pacific/Niue")),
    (
        "nzdt",
        Abbreviation::Fixed {
            offset: 46800,
            is_dst: true,
        },
    ),
    (
        "nzst",
        Abbreviation::Fixed {
            offset: 43200,
            is_dst: false,
        },
    ),
    (
        "nzt",
        Abbreviation::Fixed {
            offset: 43200,
            is_dst: false,
        },
    ),
    ("omsst", Abbreviation::Zone("Asia/Omsk")),
    ("omst", Abbreviation::Zone("Asia/Omsk")),
    (
        "pdt",
        Abbreviation::Fixed {
            offset: -25200,
            is_dst: true,
        },
    ),
    (
        "pet",
        Abbreviation::Fixed {
            offset: -18000,
            is_dst: false,
        },
    ),
    ("petst", Abbreviation::Zone("Asia/Kamchatka")),
    ("pett", Abbreviation::Zone("Asia/Kamchatka")),
    (
        "pgt",
        Abbreviation::Fixed {
            offset: 36000,
            is_dst: false,
        },
    ),
    (
        "pht",
        Abbreviation::Fixed {
            offset: 28800,
            is_dst: false,
        },
    ),
    (
        "pkst",
        Abbreviation::Fixed {
            offset: 21600,
            is_dst: true,
        },
    ),
    (
        "pkt",
        Abbreviation::Fixed {
            offset: 18000,
            is_dst: false,
        },
    ),
    (
        "pmdt",
        Abbreviation::Fixed {
            offset: -7200,
            is_dst: true,
        },
    ),
    (
        "pmst",
        Abbreviation::Fixed {
            offset: -10800,
            is_dst: false,
        },
    ),
    (
        "pont",
        Abbreviation::Fixed {
            offset: 39600,
            is_dst: false,
        },
    ),
    (
        "pst",
        Abbreviation::Fixed {
            offset: -28800,
            is_dst: false,
        },
    ),
    (
        "pwt",
        Abbreviation::Fixed {
            offset: 32400,
            is_dst: false,
        },
    ),
    (
        "pyst",
        Abbreviation::Fixed {
            offset: -10800,
            is_dst: true,
        },
    ),
    ("pyt", Abbreviation::Zone("America/Asuncion")),
    (
        "ret",
        Abbreviation::Fixed {
            offset: 14400,
            is_dst: false,
        },
    ),
    (
        "sadt",
        Abbreviation::Fixed {
            offset: 37800,
            is_dst: true,
        },
    ),
    (
        "sast",
        Abbreviation::Fixed {
            offset: 7200,
            is_dst: false,
        },
    ),
    (
        "sct",
        Abbreviation::Fixed {
            offset: 14400,
            is_dst: false,
        },
    ),
    ("sgt", Abbreviation::Zone("Asia/Singapore")),
    (
        "taht",
        Abbreviation::Fixed {
            offset: -36000,
            is_dst: false,
        },
    ),
    (
        "tft",
        Abbreviation::Fixed {
            offset: 18000,
            is_dst: false,
        },
    ),
    (
        "tjt",
        Abbreviation::Fixed {
            offset: 18000,
            is_dst: false,
        },
    ),
    ("tkt", Abbreviation::Zone("Pacific/Fakaofo")),
    ("tmt", Abbreviation::Zone("Asia/Ashgabat")),
    (
        "tot",
        Abbreviation::Fixed {
            offset: 46800,
            is_dst: false,
        },
    ),
    (
        "trut",
        Abbreviation::Fixed {
            offset: 36000,
            is_dst: false,
        },
    ),
    (
        "tvt",
        Abbreviation::Fixed {
            offset: 43200,
            is_dst: false,
        },
    ),
    (
        "uct",
        Abbreviation::Fixed {
            offset: 0,
            is_dst: false,
        },
    ),
    (
        "ulast",
        Abbreviation::Fixed {
            offset: 32400,
            is_dst: true,
        },
    ),
    ("ulat", Abbreviation::Zone("Asia/Ulaanbaatar")),
    (
        "ut",
        Abbreviation::Fixed {
            offset: 0,
            is_dst: false,
        },
    ),
    (
        "utc",
        Abbreviation::Fixed {
            offset: 0,
            is_dst: false,
        },
    ),
    (
        "uyst",
        Abbreviation::Fixed {
            offset: -7200,
            is_dst: true,
        },
    ),
    (
        "uyt",
        Abbreviation::Fixed {
            offset: -10800,
            is_dst: false,
        },
    ),
    (
        "uzst",
        Abbreviation::Fixed {
            offset: 21600,
            is_dst: true,
        },
    ),
    (
        "uzt",
        Abbreviation::Fixed {
            offset: 18000,
            is_dst: false,
        },
    ),
    ("vet", Abbreviation::Zone("America/Caracas")),
    ("vlast", Abbreviation::Zone("Asia/Vladivostok")),
    ("vlat", Abbreviation::Zone("Asia/Vladivostok")),
    ("volt", Abbreviation::Zone("Europe/Volgograd")),
    (
        "vut",
        Abbreviation::Fixed {
            offset: 39600,
            is_dst: false,
        },
    ),
    (
        "wadt",
        Abbreviation::Fixed {
            offset: 28800,
            is_dst: true,
        },
    ),
    (
        "wakt",
        Abbreviation::Fixed {
            offset: 43200,
            is_dst: false,
        },
    ),
    (
        "wast",
        Abbreviation::Fixed {
            offset: 25200,
            is_dst: false,
        },
    ),
    (
        "wat",
        Abbreviation::Fixed {
            offset: 3600,
            is_dst: false,
        },
    ),
    (
        "wdt",
        Abbreviation::Fixed {
            offset: 32400,
            is_dst: true,
        },
    ),
    (
        "wet",
        Abbreviation::Fixed {
            offset: 0,
            is_dst: false,
        },
    ),
    (
        "wetdst",
        Abbreviation::Fixed {
            offset: 3600,
            is_dst: true,
        },
    ),
    (
        "wft",
        Abbreviation::Fixed {
            offset: 43200,
            is_dst: false,
        },
    ),
    (
        "wgst",
        Abbreviation::Fixed {
            offset: -7200,
            is_dst: true,
        },
    ),
    (
        "wgt",
        Abbreviation::Fixed {
            offset: -10800,
            is_dst: false,
        },
    ),
    (
        "xjt",
        Abbreviation::Fixed {
            offset: 21600,
            is_dst: false,
        },
    ),
    ("yakst", Abbreviation::Zone("Asia/Yakutsk")),
    ("yakt", Abbreviation::Zone("Asia/Yakutsk")),
    (
        "yapt",
        Abbreviation::Fixed {
            offset: 36000,
            is_dst: false,
        },
    ),
    (
        "yekst",
        Abbreviation::Fixed {
            offset: 21600,
            is_dst: true,
        },
    ),
    ("yekt", Abbreviation::Zone("Asia/Yekaterinburg")),
    (
        "z",
        Abbreviation::Fixed {
            offset: 0,
            is_dst: false,
        },
    ),
    (
        "zulu",
        Abbreviation::Fixed {
            offset: 0,
            is_dst: false,
        },
    ),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_abbreviation_of_a_zone_names_a_zone_of_the_database() {
        let zones: Vec<&str> = ABBREVIATIONS
            .iter()
            .filter_map(|(_, abbreviation)| match abbreviation {
                Abbreviation::Zone(name) => Some(*name),
                Abbreviation::Fixed { .. } => None,
            })
            .collect();
        assert!(!zones.is_empty());
        for name in zones {
            assert!(turso_pg_tz::zone(name).is_some(), "{name}");
        }
    }
}
