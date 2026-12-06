#![allow(dead_code)]

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    Ok,
    Error { sqlstate: String, message: String },
}

impl Outcome {
    pub fn code(&self) -> &str {
        match self {
            Outcome::Ok => "ok",
            Outcome::Error { sqlstate, .. } => sqlstate,
        }
    }

    pub fn message(&self) -> &str {
        match self {
            Outcome::Ok => "",
            Outcome::Error { message, .. } => message,
        }
    }
}

pub struct Lcg(pub u64);

impl Lcg {
    pub fn pick<'a>(&mut self, items: &[&'a str]) -> &'a str {
        items[self.range(items.len())]
    }

    pub fn chance(&mut self, num: usize, den: usize) -> bool {
        self.range(den) < num
    }

    pub fn one_in(&mut self, n: u64) -> bool {
        self.next() % n == 0
    }

    pub fn range(&mut self, bound: usize) -> usize {
        (self.next() as usize) % bound
    }

    pub fn ident(&mut self) -> String {
        format!("zz_{}", self.next() % 1_000_000)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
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
