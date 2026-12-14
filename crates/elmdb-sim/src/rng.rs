//! Deterministic xoshiro256++ PRNG seeded by a 64-bit seed (SplitMix64 expansion).

#[derive(Debug, Clone)]
pub struct SimRng {
    state: [u64; 4],
}

impl SimRng {
    pub fn seeded(mut seed: u64) -> Self {
        let mut state = [0u64; 4];
        for slot in &mut state {
            seed = seed.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = seed;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            *slot = z ^ (z >> 31);
        }
        Self { state }
    }

    pub fn next_u64(&mut self) -> u64 {
        let result = (self.state[0].wrapping_add(self.state[3])).rotate_left(23).wrapping_add(self.state[0]);
        let t = self.state[1] << 17;
        self.state[2] ^= self.state[0];
        self.state[3] ^= self.state[1];
        self.state[1] ^= self.state[2];
        self.state[0] ^= self.state[3];
        self.state[2] ^= t;
        self.state[3] = self.state[3].rotate_left(45);
        result
    }

    pub fn gen_range(&mut self, upper_exclusive: usize) -> usize {
        assert!(upper_exclusive > 0, "upper_exclusive must be > 0");
        (self.next_u64() as usize) % upper_exclusive
    }

    pub fn gen_bool(&mut self, numerator: u32, denominator: u32) -> bool {
        assert!(denominator > 0 && numerator <= denominator);
        ((self.next_u64() % u64::from(denominator)) as u32) < numerator
    }

    pub fn fill_bytes(&mut self, out: &mut [u8]) {
        for chunk in out.chunks_mut(8) {
            let bytes = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::SimRng;

    #[test]
    fn splitmix64_xoshiro256pp_golden_vectors_and_helpers() {
        let mut r0 = SimRng::seeded(0);
        let expected_0 = [
            0x5317_5d61_490b_23df,
            0x61da_6f3d_c380_d507,
            0x5c0f_df91_ec9a_7bfc,
            0x02ee_bf8c_3bbe_5e1a,
            0x7eca_04eb_af4a_5eea,
            0x0543_c377_57f0_8d9a,
            0xdb74_90c7_5ab5_026e,
            0xd873_43e6_464b_c959,
        ];
        for want in expected_0 {
            assert_eq!(r0.next_u64(), want);
        }

        let mut r1 = SimRng::seeded(0x1234_5678_9abc_def0);
        let expected_1 = [
            0x4d4f_7607_a97a_1bd6,
            0x9ba0_27c7_6910_d021,
            0x87ad_b062_153a_e0bc,
            0xb750_f7b1_ff94_4783,
            0xfc21_7c80_138b_9ff8,
            0xab9c_03c0_4fe9_d000,
            0xfe9b_10e3_3375_585c,
            0x73c8_2026_e14a_4052,
        ];
        for want in expected_1 {
            assert_eq!(r1.next_u64(), want);
        }

        // `gen_range`: strictly in `0..4` and hits every bucket.
        let mut seen = [false; 4];
        let mut rr = SimRng::seeded(42);
        for _ in 0..128 {
            let v = rr.gen_range(4);
            assert!(v < 4);
            seen[v] = true;
        }
        assert_eq!(seen, [true; 4]);

        // `gen_bool`: boundary 0/2 is never true, 2/2 is always true, 1/2 hits both branches.
        let mut rb = SimRng::seeded(99);
        for _ in 0..64 {
            assert!(!rb.gen_bool(0, 2));
            assert!(rb.gen_bool(2, 2));
        }
        let trues = (0..128).filter(|_| rb.gen_bool(1, 2)).count();
        assert!((40..=88).contains(&trues), "expected ~64 trues, got {trues}");

        // `fill_bytes`: exact little-endian chunks of `next_u64()`.
        let mut ra = SimRng::seeded(7);
        let mut rc = SimRng::seeded(7);
        let mut buf = [0xAAu8; 13];
        ra.fill_bytes(&mut buf);
        let mut want_bytes = [0u8; 16];
        want_bytes[..8].copy_from_slice(&rc.next_u64().to_le_bytes());
        want_bytes[8..16].copy_from_slice(&rc.next_u64().to_le_bytes());
        assert_eq!(&buf[..], &want_bytes[..13]);
    }
}
