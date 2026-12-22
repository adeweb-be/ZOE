//! Generators of numbers and of bytes: the same seed gives the same
//! sequence on each machine.

/// The splitmix64 generator, with its seed.
pub struct Rng(pub u64);

impl Rng {
    /// Return the next number.
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    /// Return a number below `n`.
    pub fn below<N>(&mut self, n: N) -> N
    where
        N: TryFrom<u64>,
        u64: TryFrom<N>,
    {
        let n = u64::try_from(n).ok().unwrap();
        N::try_from(self.next() % n).ok().unwrap()
    }

    /// Return a number from 0 up to 1, without 1.
    pub fn unit(&mut self) -> f32 {
        (self.next() >> 40) as f32 / (1u64 << 24) as f32
    }

    /// Return a number of the normal distribution with the mean 0 and the
    /// deviation 1.
    pub fn normal(&mut self) -> f32 {
        let u = self.unit().max(1e-7);
        let v = self.unit();
        (-2.0 * u.ln()).sqrt() * (std::f32::consts::TAU * v).cos()
    }
}

/// Return `len` bytes of a xorshift generator from `seed`. zstd does not
/// shrink them, so the store keeps them as they are.
pub fn noise(seed: u64, len: usize) -> Vec<u8> {
    let mut x = seed | 1;
    (0..len)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x as u8
        })
        .collect()
}
