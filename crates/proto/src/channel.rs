/// Telemetry channel IDs
pub const ALTITUDE_M: u16 = 1;
pub const VELOCITY_MPS: u16 = 2;
pub const ACCEL_MPS2: u16 = 3;
pub const BATTERY_V: u16 = 4;
pub const TEMPERATURE_C: u16 = 5;
pub const PROPELLANT_KG: u16 = 6;
pub const LOOP_TIME_US: u16 = 7;

// Human-readable names for the telemetry channels
pub fn name(channel: u16) -> &'static str {
    match channel {
        ALTITUDE_M => "altitude_m",
        VELOCITY_MPS => "velocity_mps",
        ACCEL_MPS2 => "accel_mps2",
        BATTERY_V => "battery_v",
        TEMPERATURE_C => "temperature_c",
        PROPELLANT_KG => "propellant_kg",
        LOOP_TIME_US => "loop_time_us",
        _ => "unknown",
    }
}
