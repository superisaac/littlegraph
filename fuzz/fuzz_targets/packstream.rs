#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    littlegraph_bolt::fuzzing::packstream(data);
});
