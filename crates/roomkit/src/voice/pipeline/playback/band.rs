//! One frequency bin of the short, regularized stereo transfer function.
//! All matrix and delay indices below are internal fixed-size loop bounds.
#![expect(
    clippy::indexing_slicing,
    reason = "fixed dimensions of the spectral basis and history"
)]
use rustfft::num_complex::Complex64 as C;

const N: usize = 8;
type Vector = [C; N];
type Matrix = [Vector; N];

#[derive(Clone, Default)]
pub(super) struct Band {
    x: Vector,
    covariance: Matrix,
    cross: Vector,
}

impl Band {
    pub(super) fn cancel(&mut self, mic: C, mid: C, side: C) -> C {
        self.x.copy_within(0..3, 1);
        self.x.copy_within(4..7, 5);
        self.x[0] = mid;
        self.x[4] = side;
        let power = self.x.iter().map(C::norm_sqr).sum::<f64>() / 8.;
        let w = 1. / (power + 0.1 * mic.norm_sqr() + 0.001);
        let decay = (-0.02_f64).exp();
        let mut trace = 0.;
        for i in 0..N {
            let obs = self.x[i].conj() * w;
            self.cross[i] = self.cross[i] * decay + obs * mic;
            for j in 0..=i {
                self.covariance[i][j] = self.covariance[i][j] * decay + obs * self.x[j];
            }
            trace += self.covariance[i][i].re;
        }
        let fit = solve(self.covariance, self.cross, 0.004 * (trace / 8. + 0.01));
        mic - self.x.iter().zip(fit).map(|(x, c)| x * c).sum::<C>()
    }
}

// The diagonal load makes the Hermitian normal matrix positive definite.
// Factor the lower triangle in place, then solve L y = b and L* x = y.
fn solve(mut a: Matrix, mut b: Vector, ridge: f64) -> Vector {
    for i in 0..N {
        for j in 0..=i {
            let mut v = a[i][j];
            for (left, right) in a[i].iter().zip(a[j].iter()).take(j) {
                v -= left * right.conj();
            }
            a[i][j] = if i == j {
                C::new((v.re + ridge).sqrt(), 0.)
            } else {
                v / a[j][j].re
            };
        }
        let mut v = b[i];
        for j in 0..i {
            v -= a[i][j] * b[j];
        }
        b[i] = v / a[i][i].re;
    }
    for i in (0..N).rev() {
        let mut v = b[i];
        for j in i + 1..N {
            v -= a[j][i].conj() * b[j];
        }
        b[i] = v / a[i][i].re;
    }
    b
}

#[derive(Clone)]
pub(super) struct Leakage {
    removed: [f64; 60],
    ratios: [f64; 75],
}
impl Default for Leakage {
    fn default() -> Self {
        Self {
            removed: [0.; 60],
            ratios: [3_f64.ln(); 75],
        }
    }
}
impl Leakage {
    pub(super) fn mask(&mut self, power: f64, removed: f64) -> f64 {
        self.removed.rotate_right(1);
        self.removed[0] = removed;
        let recent = self.removed[..3].iter().sum::<f64>() / 3.;
        let floor = self.removed.iter().sum::<f64>() / 60. * 0.02 + 1e-8;
        self.ratios.rotate_right(1);
        self.ratios[0] = (power / (recent + floor)).clamp(1e-6, 3.).ln();
        let estimate = recent * (self.ratios.iter().sum::<f64>() / 75.).exp();
        (power / (power + 2. * estimate + 1e-10)).powi(2).max(0.025)
    }
}
