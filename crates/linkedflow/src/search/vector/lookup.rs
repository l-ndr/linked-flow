//! A cached page packs the same 60 signatures column by column. Two
//! overlapping groups of 32 cover 60 rows without padding or overreads.
//! Each shuffle sums four sign mismatches using the original 4-bit weights.
use super::{DIM, PAGE, ROWS};
use std::arch::x86_64::*;

const KEYS: usize = ROWS * 16;
pub(super) fn transpose(src: &[u8], out: &mut [u8; PAGE]) {
    for (i, row) in src.as_chunks::<64>().0.iter().enumerate() {
        out[i * 16..i * 16 + 16].copy_from_slice(&row[..16]);
        for (j, &byte) in row[16..].iter().enumerate() {
            out[KEYS + j * ROWS + i] = byte;
        }
    }
}

pub(super) struct Lookup([[u8; 32]; DIM / 8]);
impl Lookup {
    pub fn new(v: &[u8]) -> Self {
        let mut table = [[0; 32]; DIM / 8];
        for (i, &x) in v[4..].iter().enumerate() {
            let weight = super::weight(x);
            for code in 0..16 {
                if (code >> (i % 4)) & 1 != usize::from(x >> 7) {
                    table[i / 8][(i / 4 % 2) * 16 + code] += weight;
                }
            }
        }
        Self(table)
    }
    #[target_feature(enable = "avx2")]
    pub unsafe fn scores(&self, page: &[u8; PAGE]) -> [u16; ROWS] {
        let mut result = [0; ROWS];
        let mask = _mm256_set1_epi8(15);
        let zero = _mm256_setzero_si256();
        for start in [0, ROWS - 32] {
            let (mut a, mut b) = (zero, zero);
            for pair in 0..DIM / 16 {
                let mut sum = zero;
                for j in [pair * 2, pair * 2 + 1] {
                    // SAFETY: Each 60-byte column and 32-byte table is in bounds.
                    let (bytes, lut) = unsafe {
                        (
                            _mm256_loadu_si256(page.as_ptr().add(KEYS + j * ROWS + start).cast()),
                            _mm256_loadu_si256(self.0[j].as_ptr().cast()),
                        )
                    };
                    let lo = _mm256_and_si256(bytes, mask);
                    let hi = _mm256_and_si256(_mm256_srli_epi16::<4>(bytes), mask);
                    let x = _mm256_shuffle_epi8(_mm256_permute2x128_si256::<0>(lut, lut), lo);
                    let y = _mm256_shuffle_epi8(_mm256_permute2x128_si256::<17>(lut, lut), hi);
                    sum = _mm256_add_epi8(sum, _mm256_add_epi8(x, y));
                }
                // Two columns contribute at most 16 * 15 = 240 per lane.
                a = _mm256_add_epi16(a, _mm256_unpacklo_epi8(sum, zero));
                b = _mm256_add_epi16(b, _mm256_unpackhi_epi8(sum, zero));
            }
            // SAFETY: 32 u16 scores fit at both offsets. Overlap is identical.
            unsafe {
                let p = result.as_mut_ptr().add(start);
                _mm256_storeu_si256(p.cast(), _mm256_permute2x128_si256::<0x20>(a, b));
                _mm256_storeu_si256(p.add(16).cast(), _mm256_permute2x128_si256::<0x31>(a, b));
            }
        }
        result
    }
}

#[test]
fn all_lanes_match_scalar_weighted_distance() {
    if !std::is_x86_feature_detected!("avx2") {
        return;
    }
    let bytes: [u8; PAGE] = std::array::from_fn(|i| ((i * 47) ^ (i >> 3)) as u8);
    let mut page = [0; PAGE];
    transpose(&bytes, &mut page);
    for step in [0, 1, 3, 17, 97, 127, 128, 255] {
        let v: [u8; DIM + 4] = std::array::from_fn(|i| ((i + 9) * step) as u8);
        let scalar = super::QueryBits::new(&v);
        // SAFETY: checked AVX2 support above.
        let scores = unsafe { Lookup::new(&v).scores(&page) };
        for (i, row) in bytes.as_chunks::<64>().0.iter().enumerate() {
            assert_eq!(
                u32::from(scores[i]),
                scalar.distance(row[16..].try_into().unwrap())
            );
        }
    }
}
