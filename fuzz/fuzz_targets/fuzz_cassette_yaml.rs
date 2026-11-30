#![no_main]

use chronostrace_core::Cassette;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.len() > 256 * 1024 {
        return;
    }
    if let Ok(cassette) = serde_yaml::from_slice::<Cassette>(data) {
        let _ = cassette.validate_dag();
    }
});
