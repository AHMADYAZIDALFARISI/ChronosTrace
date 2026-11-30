#![no_main]

use chronostrace_scrub::SecretScrubber;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        let scrubber = SecretScrubber::default();
        let once = scrubber.scrub_str(text);
        let before = scrubber.total_redactions();
        let twice = scrubber.scrub_str(&once);
        let second_count = scrubber.total_redactions() - before;
        assert_eq!(once, twice, "SecretScrubber::scrub_str must be idempotent");
        assert_eq!(second_count, 0, "second scrubbing pass must report 0 redactions");
    }
});
