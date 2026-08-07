#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    futures::executor::block_on(littlegraph_bolt::fuzzing::chunk_frames(data));
});
