use proptest::prelude::*;
use proto::{
    decode, encode, AckStatus, Body, Command, Header, Packet, Samples, SeqWindow, MAX_PACKET_LEN,
    MAX_SAMPLES,
};

fn arb_header() -> impl Strategy<Value = Header> {
    (any::<u16>(), any::<u32>(), any::<u32>(), any::<u64>()).prop_map(
        |(node_id, session, seq, timestamp_ns)| Header {
            node_id,
            session,
            seq,
            timestamp_ns,
        },
    )
}

fn arb_samples() -> impl Strategy<Value = Samples> {
    prop::collection::vec((any::<u16>(), any::<u32>()), 0..=MAX_SAMPLES).prop_map(|v| {
        let mut s = Samples::new();
        for (ch, bits) in v {
            s.push(ch, f32::from_bits(bits));
        }
        s
    })
}

fn arb_body() -> impl Strategy<Value = Body> {
    prop_oneof![
        arb_samples().prop_map(Body::Telemetry),
        Just(Body::Heartbeat),
        (any::<u32>(), any::<u16>()).prop_map(|(cmd_id, hz)| Body::Command {
            cmd_id,
            command: Command::SetRate(hz)
        }),
        any::<u32>().prop_map(|cmd_id| Body::Command {
            cmd_id,
            command: Command::SafeMode
        }),
        (any::<u32>(), any::<bool>()).prop_map(|(cmd_id, ok)| Body::Ack {
            cmd_id,
            status: if ok {
                AckStatus::Accepted
            } else {
                AckStatus::Rejected
            },
        }),
    ]
}

fn arb_packet() -> impl Strategy<Value = Packet> {
    (arb_header(), arb_body()).prop_map(|(header, body)| Packet { header, body })
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(5_000))]

    #[test]
    fn decode_of_encode_is_identity(p in arb_packet()) {
        let mut buf = [0u8; MAX_PACKET_LEN];
        let n = encode(&p, &mut buf).expect("every valid packet fits");
        prop_assert!(n <= MAX_PACKET_LEN);
        prop_assert_eq!(decode(&buf[..n]).expect("own output decodes"), p);
    }

    #[test]
    fn decode_never_panics_on_random_bytes(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        let _ = decode(&bytes);
    }

    #[test]
    fn corrupting_a_valid_packet_never_decodes_to_a_different_packet(
        p in arb_packet(),
        idx in any::<prop::sample::Index>(),
        flip in 1u8..=255,
    ) {
        let mut buf = [0u8; MAX_PACKET_LEN];
        let n = encode(&p, &mut buf).expect("fits");
        let i = idx.index(n);
        buf[i] ^= flip;
        // Either rejected, or (only possible if CRC collides) still equal.
        if let Ok(q) = decode(&buf[..n]) {
            prop_assert_eq!(q, p);
        }
    }

    #[test]
    fn loss_count_equals_packets_dropped(n in 2u32..3000, start in any::<u32>(), drop_mask in prop::collection::vec(any::<bool>(), 3000)) {
        let mut w = SeqWindow::new();
        let mut dropped = 0u64;
        for i in 0..n {
            // Keep the first and last so the expected span is exactly n.
            let keep = i == 0 || i == n - 1 || !drop_mask[i as usize];
            if keep {
                w.observe(start.wrapping_add(i));
            } else {
                dropped += 1;
            }
        }
        prop_assert_eq!(w.stats().expected, u64::from(n));
        prop_assert_eq!(w.stats().lost(), dropped);
    }

    #[test]
    fn reordering_within_the_window_loses_nothing(n in 1usize..2000, picks in prop::collection::vec(any::<prop::sample::Index>(), 2000)) {
        let mut order: Vec<u32> = (0..n as u32).collect();
        // Shuffle inside blocks of 32 only, so no packet ends up more than
        // 63 behind the newest one. (An earlier version chained random swaps;
        // a packet could drift past the 64-wide window, which the window
        // rightly drops as TooOld. That was a bug in the test, not the code.)
        let mut k = 0;
        for block in order.chunks_mut(32) {
            for i in (1..block.len()).rev() {
                let j = picks[k].index(i + 1);
                k += 1;
                block.swap(i, j);
            }
        }
        let mut w = SeqWindow::new();
        for s in order {
            w.observe(s);
        }
        prop_assert_eq!(w.stats().lost(), 0);
        prop_assert_eq!(w.stats().received, n as u64);
        prop_assert_eq!(w.stats().duplicates, 0);
    }
}
