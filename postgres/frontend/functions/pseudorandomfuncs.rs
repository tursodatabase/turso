//! Ports of `src/backend/utils/adt/pseudorandomfuncs.c`: `random`,
//! `random_normal` and `setseed`.
//!
//! The submodule `pg_prng` is the port of the generator,
//! `src/common/pg_prng.c`.
//!
//! # The state of the generator
//!
//! The C file has the state of the generator in two static variables of
//! the backend process, so each session has its own generator. `setseed`
//! in a session fixes the numbers that the session gets after it. Here
//! [BackendPrng] is that state, and [with_backend_prng] finds the state of
//! the session of a call.
//!
//! Not done:
//! - `numeric_random` (`random(numeric, numeric)`): it calls
//!   `random_numeric` of `numeric.c` with the state of the generator.
//!   `random_numeric` is not a function of pg_proc, so no call by oid
//!   reaches it. The port needs the Rust port of `random_numeric`.

mod pg_prng;

use std::cell::RefCell;

use turso_core::{Result, Value};

use crate::functions::call::Call;
use crate::functions::datum;
use crate::functions::error::{ereport, ERRCODE_INVALID_PARAMETER_VALUE};
use crate::functions::float::float8out_internal;
use crate::functions::pg_strong_random::pg_strong_random;
use crate::functions::pseudotypes::void;
use crate::functions::session::Session;
use crate::functions::{ports, set_ports, Port, SetPort};

use pg_prng::{
    pg_prng_double, pg_prng_double_normal, pg_prng_fseed, pg_prng_int64_range, pg_prng_seed,
    pg_prng_strong_seed, PgPrngState,
};

pub(super) const PORTS: &[Port] = ports![setseed, drandom, drandom_normal, int4random, int8random];

pub(super) const SET_PORTS: &[SetPort] = set_ports![];

/// The generator that all the random functions of one session share: the
/// static variables `prng_state` and `prng_seed_set` of the C file. It is
/// None until a function seeds it.
#[derive(Default)]
struct BackendPrng(Option<PgPrngState>);

impl BackendPrng {
    /// `initialize_prng`: seeds the generator if no call has done it yet
    /// in this session, and gives its state.
    ///
    /// The seed is random bits of `strong_random`, the cryptographic
    /// source of the system. If the source fails, the seed is of lower
    /// quality: the current time and the identifier of the process.
    fn initialize(
        &mut self,
        session: &dyn Session,
        strong_random: impl FnOnce(&mut [u8]) -> bool,
    ) -> &mut PgPrngState {
        self.0.get_or_insert_with(|| {
            pg_prng_strong_seed(strong_random).unwrap_or_else(|| {
                let now = session.clock_timestamp();
                // Mix the process identifier with the bits of the
                // timestamp that are the easiest to predict.
                let iseed = (now as u64) ^ (u64::from(std::process::id()) << 32);
                pg_prng_seed(iseed)
            })
        })
    }
}

/// Runs `f` on the generator of the session `session`.
// FIXME(pg-session-state): in PostgreSQL the generator is a static variable
// of the backend process, so it belongs to one session. `Session` has no
// place for such state, so this keeps one generator for each thread. That
// is the generator of the session only while one thread runs all the calls
// of a session and of no other session. A `BackendPrng` that the session
// owns, and that `Session` gives to this function, replaces the thread
// local.
fn with_backend_prng<R>(session: &dyn Session, f: impl FnOnce(&mut BackendPrng) -> R) -> R {
    thread_local! {
        static PRNG: RefCell<BackendPrng> = RefCell::new(BackendPrng::default());
    }
    let _ = session;
    PRNG.with_borrow_mut(f)
}

/// [with_backend_prng] on the state of the generator, which is seeded
/// first if no call has done it.
fn with_prng_state<R>(call: &Call<'_>, f: impl FnOnce(&mut PgPrngState) -> R) -> R {
    let session = call.session();
    with_backend_prng(
        session,
        |prng| f(prng.initialize(session, pg_strong_random)),
    )
}

/// Seeds the generator from a value in the range [-1.0, 1.0].
fn setseed(call: &Call<'_>) -> Result<Value> {
    let seed = call.float8(0);

    if !(-1.0..=1.0).contains(&seed) {
        return Err(ereport(
            ERRCODE_INVALID_PARAMETER_VALUE,
            format!(
                "setseed parameter {} is out of allowed range [-1,1]",
                percent_g(seed)
            ),
        ));
    }

    with_backend_prng(call.session(), |prng| {
        prng.0 = Some(pg_prng_fseed(seed));
    });

    Ok(void())
}

/// A random number chosen uniformly in the range [0.0, 1.0).
fn drandom(call: &Call<'_>) -> Result<Value> {
    Ok(datum::float8(with_prng_state(call, pg_prng_double)))
}

/// A random number of a normal distribution.
fn drandom_normal(call: &Call<'_>) -> Result<Value> {
    let mean = call.float8(0);
    let stddev = call.float8(1);

    // A random value of the standard normal distribution, with the mean
    // 0.0 and the standard deviation 1.0.
    let z = with_prng_state(call, pg_prng_double_normal);
    // Transform it with the parameters of the target distribution.
    let result = (stddev * z) + mean;

    Ok(datum::float8(result))
}

/// A random 32-bit integer chosen uniformly in the range of the arguments.
fn int4random(call: &Call<'_>) -> Result<Value> {
    let rmin = call.int32(0);
    let rmax = call.int32(1);

    if rmin > rmax {
        return Err(lower_bound_above_upper_bound());
    }

    let result = with_prng_state(call, |state| {
        pg_prng_int64_range(state, i64::from(rmin), i64::from(rmax))
    });

    Ok(datum::int32(
        i32::try_from(result).expect("a value between two int4 values"),
    ))
}

/// A random 64-bit integer chosen uniformly in the range of the arguments.
fn int8random(call: &Call<'_>) -> Result<Value> {
    let rmin = call.int64(0);
    let rmax = call.int64(1);

    if rmin > rmax {
        return Err(lower_bound_above_upper_bound());
    }

    let result = with_prng_state(call, |state| pg_prng_int64_range(state, rmin, rmax));

    Ok(datum::int64(result))
}

fn lower_bound_above_upper_bound() -> turso_core::LimboError {
    ereport(
        ERRCODE_INVALID_PARAMETER_VALUE,
        "lower bound must be less than or equal to upper bound",
    )
}

/// `value` as the conversion `%g` of PostgreSQL's `snprintf` writes it: 6
/// significant digits, `NaN` and `Infinity`. `float8out_internal` writes
/// `DBL_DIG + extra_float_digits` significant digits with the same code
/// when `extra_float_digits` is not positive, and `DBL_DIG` is 15.
fn percent_g(value: f64) -> String {
    float8out_internal(value, 6 - 15)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::functions::session::FixedSession;
    use crate::functions::tests::{error_of, i, int32, run};

    fn seed(value: f64) {
        assert_eq!(run("setseed", &[datum::float8(value)]), void());
    }

    fn random() -> f64 {
        datum::get_float8(&run("drandom", &[]))
    }

    fn random_int4(min: i32, max: i32) -> i32 {
        int32(run("int4random", &[i(min), i(max)]))
    }

    fn random_int8(min: i64, max: i64) -> i64 {
        datum::get_int64(&run("int8random", &[i(min), i(max)]))
    }

    fn random_normal(mean: f64, stddev: f64) -> f64 {
        datum::get_float8(&run(
            "drandom_normal",
            &[datum::float8(mean), datum::float8(stddev)],
        ))
    }

    /// `log` and `sin` of two C libraries can differ in the last digit.
    #[track_caller]
    fn assert_close(value: f64, expected: f64) {
        let tolerance = 4.0 * f64::EPSILON * expected.abs();
        assert!(
            (value - expected).abs() <= tolerance,
            "{value} is not {expected}"
        );
    }

    /// The statements of one session of the server after
    /// `select setseed(0.5)`, in this order.
    #[test]
    fn the_sequence_after_setseed() {
        seed(0.5);
        assert_eq!(random(), 0.9851677175347999);
        assert_eq!(random(), 0.825301858027981);
        assert_eq!(random(), 0.12974610012450416);
        assert_eq!(random_int4(1, 10), 3);
        assert_eq!(random_int4(1, 10), 3);
        assert_eq!(random_int4(i32::MIN, i32::MAX), -1476615522);
        assert_eq!(random_int4(5, 5), 5);
        assert_eq!(random_int8(1, 1000000000000), 565723738353);
        assert_eq!(random_int8(i64::MIN, i64::MAX), 5004545493408146914);
        assert_eq!(random_int8(0, i64::MAX), 4464425044114539282);
        assert_close(random_normal(0.0, 1.0), -0.745373569971962);
        assert_close(random_normal(10.0, 2.0), 12.487542962598646);
        assert_close(random_normal(0.0, 0.5), 0.5383205241720652);
        assert_eq!(random(), 0.5835833950950005);
    }

    /// `select random(), random(), random(1, 6), random(-5::bigint, 5)`
    /// after `setseed` of each seed. `setseed` returns a `void`, which is not
    /// NULL.
    #[test]
    fn seeds() {
        for (value, first, second, third, fourth) in [
            (0.0, 0.8702553105818676, 0.426569726107606, 6, 3),
            (1.0, 0.3978842227698167, 0.7438732417540841, 4, 1),
            (-1.0, 0.725656831544149, 0.21342431605981593, 1, 5),
            (0.123456789, 0.9792997420716447, 0.25654646271985704, 3, 1),
        ] {
            seed(value);
            assert_eq!(random(), first, "{value}");
            assert_eq!(random(), second, "{value}");
            assert_eq!(random_int4(1, 6), third, "{value}");
            assert_eq!(random_int8(-5, 5), fourth, "{value}");
        }
    }

    /// A seed so small that its integer is 0 gives the sequence of the
    /// seed 0. A range of one value does not use the generator.
    #[test]
    fn a_tiny_seed_and_ranges_of_one_value() {
        seed(1e-300);
        assert_eq!(random(), 0.8702553105818676);
        assert_eq!(random_int4(i32::MIN, i32::MIN), i32::MIN);
        assert_eq!(random_int4(i32::MAX, i32::MAX), i32::MAX);
        assert_eq!(random_int4(0, 1), 0);
        assert_eq!(random_int4(0, 1), 1);
        assert_eq!(random_int4(0, 1), 1);
        assert_eq!(random_int4(0, 1), 0);
    }

    /// `select string_agg(random(1, 100)::text, ',') from
    /// generate_series(1, 40)` after `setseed(0.25)`, and the same for the
    /// other functions.
    #[test]
    fn many_values_of_one_seed() {
        seed(0.25);
        let values: Vec<i32> = (0..40).map(|_| random_int4(1, 100)).collect();
        assert_eq!(
            values,
            [
                26, 27, 20, 45, 56, 10, 24, 18, 64, 6, 58, 11, 51, 25, 27, 99, 58, 69, 58, 42, 58,
                14, 10, 77, 70, 54, 11, 85, 58, 61, 11, 99, 58, 29, 61, 57, 94, 76, 60, 65
            ]
        );

        seed(0.25);
        let values: Vec<i64> = (0..10)
            .map(|_| random_int8(-1000000000000, 1000000000000))
            .collect();
        assert_eq!(
            values,
            [
                -566212789146,
                -537034809454,
                -662110703538,
                -243949086145,
                -44848003747,
                -842961676484,
                -595824788606,
                -703709561285,
                84424611128,
                -908229521428
            ]
        );

        seed(0.25);
        let values: Vec<f64> = (0..10).map(|_| random()).collect();
        assert_eq!(
            values,
            [
                0.19726358498438978,
                0.21053219395365486,
                0.15365426245913838,
                0.34381215021095346,
                0.4343528399901049,
                0.0714127616067779,
                0.18379760667580203,
                0.13473729209889274,
                0.493139219146814,
                0.041732382020487124
            ]
        );

        seed(0.25);
        for expected in [
            -0.6426370410475342,
            -0.480155173524162,
            -0.4630780567291371,
            -0.47736977106979217,
            -0.3021904140852716,
            -0.5609611314703775,
            -0.9343875403473538,
            0.6748985596896918,
            0.22675604032442445,
            -0.6341247110102787,
        ] {
            assert_close(random_normal(0.0, 1.0), expected);
        }
    }

    /// `select random(), random_normal(), random_normal(-3, 0.25),
    /// random_normal('inf', 1), random_normal(0, 'nan')` after
    /// `setseed(-0.987654321)`.
    #[test]
    fn normal_distribution_parameters() {
        seed(-0.987654321);
        assert_eq!(random(), 0.4633960024112733);
        assert_close(random_normal(0.0, 1.0), 1.505864123781239);
        assert_close(random_normal(-3.0, 0.25), -2.9921753984482);
        assert_eq!(random_normal(f64::INFINITY, 1.0), f64::INFINITY);
        assert!(random_normal(0.0, f64::NAN).is_nan());
    }

    #[test]
    fn bounds_in_the_wrong_order() {
        let error = (
            "22023",
            "lower bound must be less than or equal to upper bound".to_string(),
        );
        assert_eq!(error_of("int4random", &[i(10), i(1)]), error);
        assert_eq!(error_of("int8random", &[i(10), i(1)]), error);
    }

    #[test]
    fn setseed_refuses_a_seed_out_of_range() {
        for (value, text) in [
            (1.5, "1.5"),
            (-1.0000001, "-1"),
            (f64::NAN, "NaN"),
            (f64::NEG_INFINITY, "-Infinity"),
            (f64::INFINITY, "Infinity"),
            (123456789.0, "1.23457e+08"),
            (1.00001, "1.00001"),
        ] {
            assert_eq!(
                error_of("setseed", &[datum::float8(value)]),
                (
                    "22023",
                    format!("setseed parameter {text} is out of allowed range [-1,1]")
                )
            );
        }
        // In the range.
        seed(-1e-5);
    }

    /// Without `setseed`, the first call seeds the generator with random
    /// bits, so two threads get different numbers.
    #[test]
    fn the_first_call_seeds_the_generator() {
        let here = (random(), random());
        let there = std::thread::spawn(|| (random(), random())).join().unwrap();
        assert_ne!(here, there);
        for value in [here.0, here.1, there.0, there.1] {
            assert!((0.0..1.0).contains(&value));
        }
    }

    /// When the cryptographic source fails, the seed is the time of the
    /// clock and the identifier of the process.
    #[test]
    fn the_seed_without_a_cryptographic_source() {
        let mut session = FixedSession::default();
        session.now = 0x1234_5678_9abc;
        let mut prng = BackendPrng::default();
        let state = *prng.initialize(&session, |_| false);
        let iseed = 0x1234_5678_9abc ^ (u64::from(std::process::id()) << 32);
        assert_eq!(state, pg_prng_seed(iseed));
        // A second call does not seed the generator again.
        assert_eq!(*prng.initialize(&session, |_| panic!("seeded")), state);
    }
}
