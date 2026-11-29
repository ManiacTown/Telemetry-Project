use proto::{channel, Samples};
use rand::Rng;

const G: f64 = 9.81; // m/s^2
const DRY_MASS_KG: f64 = 200.0;
const PROPELLANT_KG: f64 = 300.0;
const THRUST_N: f64 = 12_000.0; // thrust-to-weight about 2.4 at liftoff
const BURN_RATE_KG_S: f64 = 2.0; // 150 s burn
const DRAG_AREA_M2: f64 = 0.3; // drag coefficient x reference area
const SEA_LEVEL_DENSITY: f64 = 1.225; // kg/m^3
const SCALE_HEIGHT_M: f64 = 8_500.0;
const AMBIENT_C: f64 = 20.0;

#[derive(Debug, Clone)]
pub struct Vehicle {
    pub time_s: f64,
    pub altitude_m: f64,
    pub velocity_mps: f64,
    pub accel_mps2: f64,
    pub propellant_kg: f64,
    pub battery_v: f64,
    pub temperature_c: f64,
}

impl Default for Vehicle {
    fn default() -> Self {
        Self {
            time_s: 0.0,
            altitude_m: 0.0,
            velocity_mps: 0.0,
            accel_mps2: 0.0,
            propellant_kg: PROPELLANT_KG,
            battery_v: 16.8,
            temperature_c: AMBIENT_C,
        }
    }
}

impl Vehicle {
    pub fn burning(&self) -> bool {
        self.propellant_kg > 0.0
    }

    /// Advances the simulation by `dt` seconds (semi-implicit Euler).
    pub fn step(&mut self, dt: f64) {
        let mass = DRY_MASS_KG + self.propellant_kg;
        let thrust = if self.burning() { THRUST_N } else { 0.0 };
        let density = SEA_LEVEL_DENSITY * (-self.altitude_m / SCALE_HEIGHT_M).exp();
        // Drag opposes motion, so it carries the sign of velocity.
        let drag = 0.5 * density * self.velocity_mps * self.velocity_mps.abs() * DRAG_AREA_M2;

        self.accel_mps2 = (thrust - drag) / mass - G;
        self.velocity_mps += self.accel_mps2 * dt;
        self.altitude_m += self.velocity_mps * dt;
        if self.altitude_m <= 0.0 {
            // On the ground: the pad pushes back.
            self.altitude_m = 0.0;
            self.velocity_mps = self.velocity_mps.max(0.0);
            self.accel_mps2 = self.accel_mps2.max(0.0);
        }

        if self.burning() {
            self.propellant_kg = (self.propellant_kg - BURN_RATE_KG_S * dt).max(0.0);
            self.temperature_c += 0.08 * dt;
        } else {
            self.temperature_c = (self.temperature_c - 0.02 * dt).max(AMBIENT_C);
        }
        self.battery_v -= 0.002 * dt;
        self.time_s += dt;
    }

    /// What the sensors report: true state plus Gaussian noise.
    pub fn read_sensors(&self, rng: &mut impl Rng) -> Samples {
        let mut s = Samples::new();
        let mut push = |ch, value: f64, sigma: f64| {
            s.push(ch, (value + sigma * gaussian(rng)) as f32);
        };
        push(channel::ALTITUDE_M, self.altitude_m, 0.5);
        push(channel::VELOCITY_MPS, self.velocity_mps, 0.1);
        push(channel::ACCEL_MPS2, self.accel_mps2, 0.05);
        push(channel::BATTERY_V, self.battery_v, 0.01);
        push(channel::TEMPERATURE_C, self.temperature_c, 0.1);
        push(channel::PROPELLANT_KG, self.propellant_kg, 0.0);
        s
    }
}

/// Standard normal sample via the Box-Muller transform.
fn gaussian(rng: &mut impl Rng) -> f64 {
    let u1: f64 = rng.gen_range(f64::EPSILON..1.0);
    let u2: f64 = rng.gen();
    (-2.0 * u1.ln()).sqrt() * (2.0 * core::f64::consts::PI * u2).cos()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fly(seconds: f64) -> Vehicle {
        let mut v = Vehicle::default();
        let dt = 0.01;
        for _ in 0..(seconds / dt) as usize {
            v.step(dt);
        }
        v
    }

    #[test]
    fn lifts_off_and_climbs_during_burn() {
        let v = fly(10.0);
        assert!(v.altitude_m > 100.0, "altitude {}", v.altitude_m);
        assert!(v.velocity_mps > 0.0);
        assert!(v.burning());
    }

    #[test]
    fn burns_out_at_150_seconds_then_decelerates() {
        let v = fly(151.0);
        assert!(!v.burning());
        assert!(v.accel_mps2 < 0.0);
    }

    #[test]
    fn eventually_lands_and_stays_on_the_ground() {
        let v = fly(2_000.0);
        assert_eq!(v.altitude_m, 0.0);
        assert!(v.velocity_mps >= 0.0);
    }

    #[test]
    fn noise_is_roughly_unbiased() {
        use rand::SeedableRng;
        let mut rng = rand_chacha::ChaCha8Rng::seed_from_u64(1);
        let n = 20_000;
        let mean = (0..n).map(|_| gaussian(&mut rng)).sum::<f64>() / n as f64;
        assert!(mean.abs() < 0.03, "mean {mean}");
    }
}
