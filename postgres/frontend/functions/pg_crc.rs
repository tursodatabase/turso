//! Ports of `src/backend/utils/hash/pg_crc.c`: `crc32` and `crc32c` of a
//! `bytea`.
//!
//! The submodule `pg_crc32c_sb8` is the port of `src/port/pg_crc32c_sb8.c`.
//! The macros of `src/include/utils/pg_crc.h` and
//! `src/include/port/pg_crc32c.h` are in the two ports.

mod pg_crc32c_sb8;

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::{ports, set_ports, Port, SetPort};

use pg_crc32c_sb8::pg_comp_crc32c_sb8;

pub(super) const PORTS: &[Port] = ports![crc32_bytea, crc32c_bytea];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// CRC-32, the checksum of Ethernet.
fn crc32_bytea(call: &Call<'_>) -> Result<Value> {
    // INIT_TRADITIONAL_CRC32
    let mut crc: u32 = 0xFFFFFFFF;
    // COMP_TRADITIONAL_CRC32: the algorithm of Sarwate.
    for &byte in call.bytea(0) {
        let tab_index = usize::from((crc as u8) ^ byte);
        crc = PG_CRC32_TABLE[tab_index] ^ (crc >> 8);
    }
    // FIN_TRADITIONAL_CRC32
    crc ^= 0xFFFFFFFF;
    Ok(datum::int64(i64::from(crc)))
}

/// CRC-32C, the checksum with the polynomial of Castagnoli.
fn crc32c_bytea(call: &Call<'_>) -> Result<Value> {
    // INIT_CRC32C
    let mut crc: u32 = 0xFFFFFFFF;
    // COMP_CRC32C
    crc = pg_comp_crc32c_sb8(crc, call.bytea(0));
    // FIN_CRC32C
    crc ^= 0xFFFFFFFF;
    Ok(datum::int64(i64::from(crc)))
}

/// `pg_crc32_table`: the table of the algorithm of Sarwate for the
/// polynomial
/// x^32+x^26+x^23+x^22+x^16+x^12+x^11+x^10+x^8+x^7+x^5+x^4+x^2+x+1.
#[rustfmt::skip]
static PG_CRC32_TABLE: [u32; 256] = [
    0x00000000, 0x77073096, 0xEE0E612C, 0x990951BA,
    0x076DC419, 0x706AF48F, 0xE963A535, 0x9E6495A3,
    0x0EDB8832, 0x79DCB8A4, 0xE0D5E91E, 0x97D2D988,
    0x09B64C2B, 0x7EB17CBD, 0xE7B82D07, 0x90BF1D91,
    0x1DB71064, 0x6AB020F2, 0xF3B97148, 0x84BE41DE,
    0x1ADAD47D, 0x6DDDE4EB, 0xF4D4B551, 0x83D385C7,
    0x136C9856, 0x646BA8C0, 0xFD62F97A, 0x8A65C9EC,
    0x14015C4F, 0x63066CD9, 0xFA0F3D63, 0x8D080DF5,
    0x3B6E20C8, 0x4C69105E, 0xD56041E4, 0xA2677172,
    0x3C03E4D1, 0x4B04D447, 0xD20D85FD, 0xA50AB56B,
    0x35B5A8FA, 0x42B2986C, 0xDBBBC9D6, 0xACBCF940,
    0x32D86CE3, 0x45DF5C75, 0xDCD60DCF, 0xABD13D59,
    0x26D930AC, 0x51DE003A, 0xC8D75180, 0xBFD06116,
    0x21B4F4B5, 0x56B3C423, 0xCFBA9599, 0xB8BDA50F,
    0x2802B89E, 0x5F058808, 0xC60CD9B2, 0xB10BE924,
    0x2F6F7C87, 0x58684C11, 0xC1611DAB, 0xB6662D3D,
    0x76DC4190, 0x01DB7106, 0x98D220BC, 0xEFD5102A,
    0x71B18589, 0x06B6B51F, 0x9FBFE4A5, 0xE8B8D433,
    0x7807C9A2, 0x0F00F934, 0x9609A88E, 0xE10E9818,
    0x7F6A0DBB, 0x086D3D2D, 0x91646C97, 0xE6635C01,
    0x6B6B51F4, 0x1C6C6162, 0x856530D8, 0xF262004E,
    0x6C0695ED, 0x1B01A57B, 0x8208F4C1, 0xF50FC457,
    0x65B0D9C6, 0x12B7E950, 0x8BBEB8EA, 0xFCB9887C,
    0x62DD1DDF, 0x15DA2D49, 0x8CD37CF3, 0xFBD44C65,
    0x4DB26158, 0x3AB551CE, 0xA3BC0074, 0xD4BB30E2,
    0x4ADFA541, 0x3DD895D7, 0xA4D1C46D, 0xD3D6F4FB,
    0x4369E96A, 0x346ED9FC, 0xAD678846, 0xDA60B8D0,
    0x44042D73, 0x33031DE5, 0xAA0A4C5F, 0xDD0D7CC9,
    0x5005713C, 0x270241AA, 0xBE0B1010, 0xC90C2086,
    0x5768B525, 0x206F85B3, 0xB966D409, 0xCE61E49F,
    0x5EDEF90E, 0x29D9C998, 0xB0D09822, 0xC7D7A8B4,
    0x59B33D17, 0x2EB40D81, 0xB7BD5C3B, 0xC0BA6CAD,
    0xEDB88320, 0x9ABFB3B6, 0x03B6E20C, 0x74B1D29A,
    0xEAD54739, 0x9DD277AF, 0x04DB2615, 0x73DC1683,
    0xE3630B12, 0x94643B84, 0x0D6D6A3E, 0x7A6A5AA8,
    0xE40ECF0B, 0x9309FF9D, 0x0A00AE27, 0x7D079EB1,
    0xF00F9344, 0x8708A3D2, 0x1E01F268, 0x6906C2FE,
    0xF762575D, 0x806567CB, 0x196C3671, 0x6E6B06E7,
    0xFED41B76, 0x89D32BE0, 0x10DA7A5A, 0x67DD4ACC,
    0xF9B9DF6F, 0x8EBEEFF9, 0x17B7BE43, 0x60B08ED5,
    0xD6D6A3E8, 0xA1D1937E, 0x38D8C2C4, 0x4FDFF252,
    0xD1BB67F1, 0xA6BC5767, 0x3FB506DD, 0x48B2364B,
    0xD80D2BDA, 0xAF0A1B4C, 0x36034AF6, 0x41047A60,
    0xDF60EFC3, 0xA867DF55, 0x316E8EEF, 0x4669BE79,
    0xCB61B38C, 0xBC66831A, 0x256FD2A0, 0x5268E236,
    0xCC0C7795, 0xBB0B4703, 0x220216B9, 0x5505262F,
    0xC5BA3BBE, 0xB2BD0B28, 0x2BB45A92, 0x5CB36A04,
    0xC2D7FFA7, 0xB5D0CF31, 0x2CD99E8B, 0x5BDEAE1D,
    0x9B64C2B0, 0xEC63F226, 0x756AA39C, 0x026D930A,
    0x9C0906A9, 0xEB0E363F, 0x72076785, 0x05005713,
    0x95BF4A82, 0xE2B87A14, 0x7BB12BAE, 0x0CB61B38,
    0x92D28E9B, 0xE5D5BE0D, 0x7CDCEFB7, 0x0BDBDF21,
    0x86D3D2D4, 0xF1D4E242, 0x68DDB3F8, 0x1FDA836E,
    0x81BE16CD, 0xF6B9265B, 0x6FB077E1, 0x18B74777,
    0x88085AE6, 0xFF0F6A70, 0x66063BCA, 0x11010B5C,
    0x8F659EFF, 0xF862AE69, 0x616BFFD3, 0x166CCF45,
    0xA00AE278, 0xD70DD2EE, 0x4E048354, 0x3903B3C2,
    0xA7672661, 0xD06016F7, 0x4969474D, 0x3E6E77DB,
    0xAED16A4A, 0xD9D65ADC, 0x40DF0B66, 0x37D83BF0,
    0xA9BCAE53, 0xDEBB9EC5, 0x47B2CF7F, 0x30B5FFE9,
    0xBDBDF21C, 0xCABAC28A, 0x53B39330, 0x24B4A3A6,
    0xBAD03605, 0xCDD70693, 0x54DE5729, 0x23D967BF,
    0xB3667A2E, 0xC4614AB8, 0x5D681B02, 0x2A6F2B94,
    0xB40BBE37, 0xC30C8EA1, 0x5A05DF1B, 0x2D02EF8D,
];

#[cfg(test)]
mod tests {
    use crate::functions::datum;
    use crate::functions::tests::{i, run};

    fn check(input: Vec<u8>, crc32: i64, crc32c: i64) {
        let hex = format!("{input:02x?}");
        assert_eq!(
            run("crc32_bytea", &[datum::bytea(input.clone())]),
            i(crc32),
            "{hex}"
        );
        assert_eq!(
            run("crc32c_bytea", &[datum::bytea(input)]),
            i(crc32c),
            "{hex}"
        );
    }

    /// `select crc32(b), crc32c(b)`.
    #[test]
    fn checksums() {
        check(vec![], 0, 0);
        check(vec![0], 3523407757, 1383945041);
        check(b"a".to_vec(), 3904355907, 3251651376);
        check(b"abc".to_vec(), 891568578, 910901175);
        check(b"123456789".to_vec(), 3421780262, 3808858755);
        check(vec![0xff], 4278190080, 4278190080);
        check(vec![0xff; 4], 4294967295, 4294967295);
        check(vec![0; 8], 1696784233, 2351477386);
        check((0..=0x20).collect(), 3834675973, 2676335213);
    }

    /// `select crc32(convert_to(repeat('The quick brown fox jumps over the
    /// lazy dog', n), 'UTF8'))`, and the same for `crc32c`.
    #[test]
    fn checksums_of_long_inputs() {
        for (n, crc32, crc32c) in [
            (1, 1095738169_i64, 576848900_i64),
            (2, 1408000169, 553546725),
            (3, 3650523635, 3610823555),
            (7, 471815557, 632758525),
            (100, 2673845349, 1361365081),
            (1000, 2311037526, 1277268997),
        ] {
            let input = "The quick brown fox jumps over the lazy dog".repeat(n);
            check(input.into_bytes(), crc32, crc32c);
        }
    }

    /// `select crc32(decode(repeat('00ff10ef', n) || left('a55a', (n % 3) *
    /// 2), 'hex'))`, and the same for `crc32c`: each count of bytes that is
    /// left after the groups of eight.
    #[test]
    fn checksums_of_each_length() {
        for (n, crc32, crc32c) in [
            (0, 0_i64, 0_i64),
            (1, 2069621464, 374314821),
            (2, 1134261280, 1514672571),
            (3, 1547983847, 4057101278),
            (4, 2621329136, 1189887585),
            (5, 788591191, 1337881879),
            (6, 954334808, 5822922),
            (7, 2856192298, 1309462867),
            (8, 1671062622, 1516497026),
            (9, 4031725562, 3036057088),
            (10, 3203228051, 2415665499),
            (11, 566136299, 2458977779),
            (12, 2955640319, 1142288075),
            (13, 4172763820, 610962467),
            (14, 660190742, 637803349),
            (15, 2687634892, 364145375),
            (16, 742177480, 2128419415),
            (17, 1343552054, 245965016),
            (18, 1255953304, 2267111442),
            (19, 3448786334, 1348941940),
            (20, 1810991338, 3554672364),
        ] {
            let mut input = [0x00, 0xff, 0x10, 0xef].repeat(n);
            input.extend_from_slice(&[0xa5, 0x5a][..n % 3]);
            check(input, crc32, crc32c);
        }
    }
}
