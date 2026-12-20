//! The dot product of two vectors of the same dimension (ADR 0073, section
//! 4).
//!
//! The vectors are unit length, so the dot product is the cosine. The
//! kernels with intrinsics use fused multiply-add: NEON on aarch64, AVX2
//! with FMA on x86-64 when the processor has them, checked once at run
//! time. The portable kernel keeps 16 sums, so the compiler gives it vector
//! instructions on each target.

/// The dot product of `a` and `b`, with the best kernel of the processor.
#[inline]
pub fn dot(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len());
    #[cfg(target_arch = "aarch64")]
    {
        neon::dot(a, b)
    }
    #[cfg(target_arch = "x86_64")]
    {
        if avx::available() {
            return avx::dot(a, b);
        }
        portable(a, b)
    }
    #[cfg(not(any(target_arch = "aarch64", target_arch = "x86_64")))]
    {
        portable(a, b)
    }
}

/// The dot product of `a` and `b`, with no intrinsic.
#[inline]
pub fn portable(a: &[f32], b: &[f32]) -> f32 {
    let n = a.len().min(b.len());
    let body = n / 16 * 16;
    let mut acc = [0f32; 16];
    for (x, y) in a[..body]
        .as_chunks::<16>()
        .0
        .iter()
        .zip(b[..body].as_chunks::<16>().0)
    {
        for i in 0..16 {
            acc[i] += x[i] * y[i];
        }
    }
    let mut sum = 0.0;
    for v in acc {
        sum += v;
    }
    for i in body..n {
        sum += a[i] * b[i];
    }
    sum
}

#[cfg(target_arch = "aarch64")]
mod neon {
    use std::arch::aarch64::{
        float32x4_t, vaddq_f32, vaddvq_f32, vdupq_n_f32, vfmaq_f32, vld1q_f32,
    };

    /// The dot product with four fused sums of four lanes.
    #[inline]
    #[allow(unsafe_code)]
    pub fn dot(a: &[f32], b: &[f32]) -> f32 {
        let n = a.len().min(b.len());
        let body = n / 16 * 16;
        // SAFETY: NEON is part of every aarch64 target. Each load reads 4
        // values at an offset below `body`, which is at most the length of
        // both slices.
        let mut sum = unsafe {
            let mut s: [float32x4_t; 4] = [vdupq_n_f32(0.0); 4];
            let pa = a.as_ptr();
            let pb = b.as_ptr();
            let mut i = 0;
            while i < body {
                for (j, acc) in s.iter_mut().enumerate() {
                    let x = vld1q_f32(pa.add(i + 4 * j));
                    let y = vld1q_f32(pb.add(i + 4 * j));
                    *acc = vfmaq_f32(*acc, x, y);
                }
                i += 16;
            }
            vaddvq_f32(vaddq_f32(vaddq_f32(s[0], s[1]), vaddq_f32(s[2], s[3])))
        };
        for i in body..n {
            sum += a[i] * b[i];
        }
        sum
    }
}

#[cfg(target_arch = "x86_64")]
mod avx {
    use std::arch::x86_64::{
        __m256, _mm_add_ps, _mm_cvtss_f32, _mm_hadd_ps, _mm256_add_ps, _mm256_castps256_ps128,
        _mm256_extractf128_ps, _mm256_fmadd_ps, _mm256_loadu_ps, _mm256_setzero_ps,
    };
    use std::sync::OnceLock;

    /// Tell if the processor has AVX2 and FMA.
    pub fn available() -> bool {
        static HAS: OnceLock<bool> = OnceLock::new();
        *HAS.get_or_init(|| is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma"))
    }

    /// The dot product with two fused sums of eight lanes.
    #[inline]
    #[allow(unsafe_code)]
    pub fn dot(a: &[f32], b: &[f32]) -> f32 {
        // SAFETY: the caller checked `available`.
        unsafe { dot_avx(a, b) }
    }

    #[target_feature(enable = "avx2,fma")]
    #[allow(unsafe_code)]
    unsafe fn dot_avx(a: &[f32], b: &[f32]) -> f32 {
        let n = a.len().min(b.len());
        let body = n / 16 * 16;
        let pa = a.as_ptr();
        let pb = b.as_ptr();
        let mut s0: __m256 = _mm256_setzero_ps();
        let mut s1: __m256 = _mm256_setzero_ps();
        let mut i = 0;
        while i < body {
            // SAFETY: each load reads 8 values below `body`.
            unsafe {
                s0 = _mm256_fmadd_ps(_mm256_loadu_ps(pa.add(i)), _mm256_loadu_ps(pb.add(i)), s0);
                s1 = _mm256_fmadd_ps(
                    _mm256_loadu_ps(pa.add(i + 8)),
                    _mm256_loadu_ps(pb.add(i + 8)),
                    s1,
                );
            }
            i += 16;
        }
        let s = _mm256_add_ps(s0, s1);
        let lo = _mm256_castps256_ps128(s);
        let hi = _mm256_extractf128_ps(s, 1);
        let q = _mm_add_ps(lo, hi);
        let q = _mm_hadd_ps(q, q);
        let q = _mm_hadd_ps(q, q);
        let mut sum = _mm_cvtss_f32(q);
        for i in body..n {
            sum += a[i] * b[i];
        }
        sum
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_kernels_agree() {
        for n in [1, 7, 16, 33, 384, 1024] {
            let a: Vec<f32> = (0..n).map(|i| ((i * 7 % 13) as f32 - 6.0) / 10.0).collect();
            let b: Vec<f32> = (0..n).map(|i| ((i * 5 % 11) as f32 - 5.0) / 10.0).collect();
            let want: f64 = a
                .iter()
                .zip(&b)
                .map(|(x, y)| f64::from(*x) * f64::from(*y))
                .sum();
            assert!((f64::from(portable(&a, &b)) - want).abs() < 1e-3);
            assert!((f64::from(dot(&a, &b)) - want).abs() < 1e-3);
        }
    }
}
