#![no_main]

use chronostrace_proxy::http_record::SseParser;
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.len() > 256 * 1024 {
        return;
    }
    let mut parser = SseParser::new();
    // Split fuzz input at varying chunk sizes to stress chunk-boundary handling.
    let split = (data.first().copied().unwrap_or(1) as usize % 64).max(1);
    for chunk in data.chunks(split) {
        let _ = parser.feed(chunk);
    }
    let _ = parser.finish();
});
