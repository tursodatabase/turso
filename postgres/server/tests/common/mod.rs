//! What the differential tests share: a seeded generator and a seed.

#![allow(dead_code)]

pub struct Lcg(pub u64);

impl Lcg {
    pub fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }

    pub fn one_in(&mut self, n: u64) -> bool {
        self.next() % n == 0
    }

    pub fn ident(&mut self) -> String {
        format!("zz_{}", self.next() % 1_000_000)
    }
}

pub fn pick<'a>(r: &mut Lcg, options: &[&'a str]) -> &'a str {
    options[(r.next() as usize) % options.len()]
}

pub fn pick_owned(r: &mut Lcg, options: &[String]) -> String {
    options[(r.next() as usize) % options.len()].clone()
}

pub fn pick_seed() -> u64 {
    match std::env::var("SEED") {
        Ok(seed) => seed.parse().expect("SEED must be a number"),
        Err(_) => std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos() as u64,
    }
}
