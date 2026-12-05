use criterion::{criterion_group, criterion_main, Criterion, Throughput};
use proto::{decode, encode, Body, Header, Packet, Samples, MAX_PACKET_LEN};

fn packet(samples: usize) -> Packet {
    let mut s = Samples::new();
    for i in 0..samples {
        s.push(i as u16, i as f32 * 1.5);
    }
    Packet {
        header: Header {
            node_id: 1,
            session: 0xDEAD_BEEF,
            seq: 12_345,
            timestamp_ns: 987_654_321,
        },
        body: Body::Telemetry(s),
    }
}

fn bench(c: &mut Criterion) {
    let mut g = c.benchmark_group("codec");
    for samples in [7, 64] {
        let p = packet(samples);
        let mut buf = [0u8; MAX_PACKET_LEN];
        let n = match encode(&p, &mut buf) {
            Ok(n) => n,
            Err(e) => panic!("{e}"),
        };
        g.throughput(Throughput::Bytes(n as u64));
        g.bench_function(format!("encode_{samples}_samples_{n}B"), |b| {
            let mut out = [0u8; MAX_PACKET_LEN];
            b.iter(|| encode(std::hint::black_box(&p), &mut out))
        });
        g.bench_function(format!("decode_{samples}_samples_{n}B"), |b| {
            b.iter(|| decode(std::hint::black_box(&buf[..n])))
        });
    }
    g.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
