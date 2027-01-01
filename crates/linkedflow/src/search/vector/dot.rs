//! Select once per search. Input slices have a compile-time length, so
//! unaligned loads never cross the end of a database value.
use crate::DIM;
type Row = [u8; DIM];
/// # Safety
/// The CPU must have the features the kernel was compiled for. [`select`]
/// returns only one that it checked.
pub(crate) type Kernel = unsafe fn(&Row, &Row) -> i32;
const _: () = assert!(DIM.is_multiple_of(16) && DIM * 128 * 128 < i32::MAX as usize);
fn scalar(a: &Row, b: &Row) -> i32 {
    a.iter()
        .zip(b)
        .map(|(&x, &y)| i32::from(x as i8) * i32::from(y as i8))
        .sum()
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "dotprod")]
unsafe fn arm(a: &Row, b: &Row) -> i32 {
    use std::arch::aarch64::*;
    let mut sum = vdupq_n_s32(0);
    for i in (0..DIM).step_by(16) {
        // SAFETY: DIM is a multiple of 16. Both rows are at least i+16 bytes.
        unsafe {
            sum = vdotq_s32(
                sum,
                vld1q_s8(a.as_ptr().add(i).cast()),
                vld1q_s8(b.as_ptr().add(i).cast()),
            );
        }
    }
    vaddvq_s32(sum)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn x86(a: &Row, b: &Row) -> i32 {
    use std::arch::x86_64::*;
    let mut sum = _mm256_setzero_si256();
    for i in (0..DIM).step_by(16) {
        // SAFETY: two signed 16-byte loads within the fixed-size arrays.
        let (left, right) = unsafe {
            (
                _mm256_cvtepi8_epi16(_mm_loadu_si128(a.as_ptr().add(i).cast())),
                _mm256_cvtepi8_epi16(_mm_loadu_si128(b.as_ptr().add(i).cast())),
            )
        };
        sum = _mm256_add_epi32(sum, _mm256_madd_epi16(left, right));
    }
    let mut lanes = [0i32; 8];
    // SAFETY: lanes is exactly one 256-bit register.
    unsafe {
        _mm256_storeu_si256(lanes.as_mut_ptr().cast(), sum);
    }
    lanes.into_iter().sum()
}
pub(crate) fn select() -> Kernel {
    #[cfg(target_arch = "aarch64")]
    if std::arch::is_aarch64_feature_detected!("dotprod") {
        return arm;
    }
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("avx2") {
        return x86;
    }
    scalar
}

#[test]
fn matches_signed_scalar() {
    let k = select();
    for stride in [1, 3, 29, 127, 129, 255] {
        let a = std::array::from_fn(|i| (i * stride) as u8);
        let b = std::array::from_fn(|i| (i + stride) as u8);
        // SAFETY: select checked hardware support.
        assert_eq!(unsafe { k(&a, &b) }, scalar(&a, &b));
    }
}
