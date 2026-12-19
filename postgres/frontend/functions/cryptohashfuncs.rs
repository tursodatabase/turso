//! Ports of `src/backend/utils/adt/cryptohashfuncs.c`: the cryptographic
//! hash functions `md5`, `sha224`, `sha256`, `sha384` and `sha512`.
//!
//! PostgreSQL computes a hash with OpenSSL, or with its own code in
//! `src/common` when it is built without OpenSSL. The submodules are ports
//! of that code: `cryptohash` (`cryptohash.c` and `pg_md5_hash` of
//! `md5_common.c`), `md5` (`md5.c`) and `sha2` (`sha2.c`). Both give the
//! same digest.
//!
//! Not here:
//! - `src/common/sha1.c`: `cryptohash_internal` refuses `PG_SHA1`, and no
//!   other function of the server computes a SHA-1 hash, so nothing would
//!   call a port.

mod cryptohash;
mod md5;
mod sha2;

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_INTERNAL_ERROR};
use crate::functions::{ports, set_ports, Port, SetPort};

use cryptohash::{
    digest_length, pg_cryptohash_create, pg_cryptohash_final, pg_cryptohash_update, pg_md5_hash,
    PgCryptohashType,
};

pub(super) const PORTS: &[Port] = ports![
    md5_text,
    md5_bytea,
    sha224_bytea,
    sha256_bytea,
    sha384_bytea,
    sha512_bytea,
];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// The MD5 hash of a text value, as hexadecimal digits.
fn md5_text(call: &Call<'_>) -> Result<Value> {
    md5_hex(call.text(0).as_bytes())
}

/// The MD5 hash of a `bytea` value, as hexadecimal digits.
fn md5_bytea(call: &Call<'_>) -> Result<Value> {
    md5_hex(call.bytea(0))
}

fn sha224_bytea(call: &Call<'_>) -> Result<Value> {
    Ok(cryptohash_internal(PgCryptohashType::Sha224, call.bytea(0)))
}

fn sha256_bytea(call: &Call<'_>) -> Result<Value> {
    Ok(cryptohash_internal(PgCryptohashType::Sha256, call.bytea(0)))
}

fn sha384_bytea(call: &Call<'_>) -> Result<Value> {
    Ok(cryptohash_internal(PgCryptohashType::Sha384, call.bytea(0)))
}

fn sha512_bytea(call: &Call<'_>) -> Result<Value> {
    Ok(cryptohash_internal(PgCryptohashType::Sha512, call.bytea(0)))
}

/// The common part of `md5_text` and `md5_bytea`.
fn md5_hex(input: &[u8]) -> Result<Value> {
    let hexsum = pg_md5_hash(input).map_err(|errstr| {
        ereport(
            ERRCODE_INTERNAL_ERROR,
            format!("could not compute MD5 hash: {errstr}"),
        )
    })?;
    Ok(datum::text(hexsum))
}

/// Computes a hash of the type `hash_type` of `input`, as a `bytea`.
fn cryptohash_internal(hash_type: PgCryptohashType, input: &[u8]) -> Value {
    let typestr = match hash_type {
        PgCryptohashType::Sha224 => "SHA224",
        PgCryptohashType::Sha256 => "SHA256",
        PgCryptohashType::Sha384 => "SHA384",
        PgCryptohashType::Sha512 => "SHA512",
        PgCryptohashType::Md5 => panic!("unsupported cryptohash type MD5"),
    };
    let mut result = vec![0u8; digest_length(hash_type)];

    let mut ctx = pg_cryptohash_create(hash_type);
    pg_cryptohash_update(&mut ctx, input);
    if let Err(error) = pg_cryptohash_final(&mut ctx, &mut result) {
        panic!("could not finalize {typestr} context: {error}");
    }

    datum::bytea(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::tests::run;

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    fn md5(input: &str) -> String {
        datum::get_text(&run("md5_text", &[datum::text(input)])).to_string()
    }

    fn md5_of_bytes(input: &[u8]) -> String {
        datum::get_text(&run("md5_bytea", &[datum::bytea(input.to_vec())])).to_string()
    }

    fn sha(symbol: &str, input: &[u8]) -> Vec<u8> {
        datum::get_bytea(&run(symbol, &[datum::bytea(input.to_vec())])).to_vec()
    }

    const SHA: [&str; 4] = [
        "sha224_bytea",
        "sha256_bytea",
        "sha384_bytea",
        "sha512_bytea",
    ];

    /// The test suite of RFC 1321, with the answers of the server.
    #[test]
    fn md5_of_text() {
        for (input, sum) in [
            ("", "d41d8cd98f00b204e9800998ecf8427e"),
            ("a", "0cc175b9c0f1b6a831c399e269772661"),
            ("abc", "900150983cd24fb0d6963f7d28e17f72"),
            ("message digest", "f96b697d7cb7938d525a2f31aaf161d0"),
            (
                "abcdefghijklmnopqrstuvwxyz",
                "c3fcd3d76192e4007dfb496cca67e13b",
            ),
            (
                "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789",
                "d174ab98d277d9f5a5611c2c9f419d9f",
            ),
            (
                "12345678901234567890123456789012345678901234567890123456789012345678901234567890",
                "57edf4a22be3c955ac49da2e2107b67a",
            ),
            ("häßlich €", "a054d0927e932939a97dbef2cec9d361"),
        ] {
            assert_eq!(md5(input), sum, "{input:?}");
        }
    }

    #[test]
    fn md5_of_bytea() {
        assert_eq!(md5_of_bytes(b""), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(md5_of_bytes(&[0]), "93b885adfe0da089cdf634904fd59f71");
        assert_eq!(
            md5_of_bytes(&[0x00, 0xff, 0x80]),
            "4fd64cb80c3f86e1e9d0f559af8b370f"
        );
        assert_eq!(md5_of_bytes(b"abc"), "900150983cd24fb0d6963f7d28e17f72");
    }

    /// The test vectors of FIPS 180-2 of one block and of two blocks, with
    /// the answers of the server.
    #[test]
    fn sha2_of_bytea() {
        let two_blocks_256 = "abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq";
        let two_blocks_512 = "abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmn\
                              hijklmnoijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu";
        for (symbol, input, digest) in [
            (
                "sha224_bytea",
                "",
                "d14a028c2a3a2bc9476102bb288234c415a2b01f828ea62ac5b3e42f",
            ),
            (
                "sha224_bytea",
                "abc",
                "23097d223405d8228642a477bda255b32aadbce4bda0b3f7e36c9da7",
            ),
            (
                "sha224_bytea",
                two_blocks_256,
                "75388b16512776cc5dba5da1fd890150b0c6455cb4f58b1952522525",
            ),
            (
                "sha256_bytea",
                "",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            ),
            (
                "sha256_bytea",
                "abc",
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            ),
            (
                "sha256_bytea",
                two_blocks_256,
                "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1",
            ),
            (
                "sha384_bytea",
                "",
                "38b060a751ac96384cd9327eb1b1e36a21fdb71114be07434c0cc7bf63f6e1da\
                 274edebfe76f65fbd51ad2f14898b95b",
            ),
            (
                "sha384_bytea",
                "abc",
                "cb00753f45a35e8bb5a03d699ac65007272c32ab0eded1631a8b605a43ff5bed\
                 8086072ba1e7cc2358baeca134c825a7",
            ),
            (
                "sha384_bytea",
                two_blocks_512,
                "09330c33f71147e83d192fc782cd1b4753111b173b3b05d22fa08086e3b0f712\
                 fcc7c71a557e2db966c3e9fa91746039",
            ),
            (
                "sha512_bytea",
                "",
                "cf83e1357eefb8bdf1542850d66d8007d620e4050b5715dc83f4a921d36ce9ce\
                 47d0d13c5d85f2b0ff8318d2877eec2f63b931bd47417a81a538327af927da3e",
            ),
            (
                "sha512_bytea",
                "abc",
                "ddaf35a193617abacc417349ae20413112e6fa4e89a97ea20a9eeee64b55d39a\
                 2192992a274fc1a836ba3c23a3feebbd454d4423643ce80e2a9ac94fa54ca49f",
            ),
            (
                "sha512_bytea",
                two_blocks_512,
                "8e959b75dae313da8cf4f72814fc143f8f7779c6eb9f7fa17299aeadb6889018\
                 501d289e4900f7e4331b99dec4b5433ac7d329eeb6dd26545e96e55b874be909",
            ),
        ] {
            assert_eq!(hex(&sha(symbol, input.as_bytes())), digest, "{symbol}");
        }
        assert_eq!(
            hex(&sha("sha256_bytea", &[0x00, 0xff, 0x80])),
            "f742b965f156c10374bc23aea96e3a8aff8facd6fc079defeaa30219ad86f211"
        );
        assert_eq!(
            hex(&sha("sha512_bytea", &[0])),
            "b8244d028981d693af7b456af8efa4cad63d282e19ff14942c246e50d9351d22\
             704a802a71c3580b6370de4ceb293c324a8423342557d4e5c38438f0e36910ee"
        );
    }

    const MILLION_A: [&str; 4] = [
        "20794655980c91d8bbb4c1ea97618a4bf03f42581948b2ee4ee7ad67",
        "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0",
        "9d0e1809716474cb086e834e310a4a1ced149e9c00f248527972cec5704c2a5b\
         07b8b3dc38ecc4ebae97ddd87f3d8985",
        "e718483d0ce769644e2e42c7bc15b4638e1f98b13b2044285632a803afa973eb\
         de0ff244877ea60a4cb0432ce577c31beb009c5c2c49aa2e4eadb217ad8cc09b",
    ];

    /// `md5(repeat('a', 1000000))` and the same for each SHA-2 hash.
    #[test]
    fn a_million_bytes() {
        let input = vec![b'a'; 1_000_000];
        assert_eq!(md5_of_bytes(&input), "7707d6ae4e027c70eea2a935c2296f21");
        for (symbol, digest) in SHA.into_iter().zip(MILLION_A) {
            assert_eq!(hex(&sha(symbol, &input)), digest, "{symbol}");
        }
    }

    /// Every length from 0 to 300 bytes: all the places of the end of the
    /// input in a block, and inputs of one, two and three blocks. The
    /// expected value is the hash of all the hashes in the order of the
    /// lengths:
    ///
    /// ```sql
    /// select md5(string_agg(md5(repeat('a', n)), '' order by n))
    /// from generate_series(0, 300) n;
    /// select encode(sha256(string_agg(sha256(repeat('a', n)::bytea), ''::bytea order by n)), 'hex')
    /// from generate_series(0, 300) n;
    /// ```
    #[test]
    fn every_length_up_to_300() {
        let input = [b'a'; 300];
        let all: String = (0..=300).map(|n| md5_of_bytes(&input[..n])).collect();
        assert_eq!(md5(&all), "c53294608e58da6af32f1bc6dc76c4e4");

        let expected = [
            "432810d394dd02dc3fd2f51353ff357b5e2a95f3121a0bea7e1e4649",
            "e8e4a8cfe049153f6f930f2156161a5b19bb9b3dc4b698c20e4d44a29d7f9526",
            "d80b01d0f4d7ebdf1eecf7340637351e167ce7d9a0f265c24a848d9c99285f85\
             0a42df6a46ab7c23af3a387c30ea6faf",
            "b0252e29bae50b5a42c84d684a695d3ce9eb9f45564b98f09503ce01bcdc907c\
             14d2fad620cea072e46915da1321a945dee073b717b9c105a6a57beb402eddc5",
        ];
        for (symbol, digest) in SHA.into_iter().zip(expected) {
            let all: Vec<u8> = (0..=300).flat_map(|n| sha(symbol, &input[..n])).collect();
            assert_eq!(hex(&sha(symbol, &all)), digest, "{symbol}");
        }
    }

    /// The SQL functions give all the input in one call of
    /// `pg_cryptohash_update`. Input in pieces of many lengths takes the
    /// other paths of the update functions, and gives the same digest.
    #[test]
    fn input_in_pieces() {
        let input = vec![b'a'; 1_000_000];
        let types = [
            PgCryptohashType::Md5,
            PgCryptohashType::Sha224,
            PgCryptohashType::Sha256,
            PgCryptohashType::Sha384,
            PgCryptohashType::Sha512,
        ];
        let digests = ["7707d6ae4e027c70eea2a935c2296f21"]
            .into_iter()
            .chain(MILLION_A);
        for (hash_type, digest) in types.into_iter().zip(digests) {
            let mut ctx = pg_cryptohash_create(hash_type);
            let mut rest = input.as_slice();
            // The lengths of the pieces are 0, 1, 2, ... 299, 0, 1, ...
            for len in (0..300).cycle() {
                if rest.is_empty() {
                    break;
                }
                let (piece, after) = rest.split_at(len.min(rest.len()));
                pg_cryptohash_update(&mut ctx, piece);
                rest = after;
            }
            let mut result = vec![0u8; digest_length(hash_type)];
            pg_cryptohash_final(&mut ctx, &mut result).unwrap();
            assert_eq!(hex(&result), digest);
        }
    }

    #[test]
    fn a_destination_that_is_too_short_is_an_error() {
        let mut ctx = pg_cryptohash_create(PgCryptohashType::Sha256);
        let mut result = [0u8; 31];
        assert_eq!(
            pg_cryptohash_final(&mut ctx, &mut result),
            Err("destination buffer too small")
        );
    }
}
