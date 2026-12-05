"""Writes valid example inputs for the fuzzers to start from.

Random bytes almost never get past the decoder's first check (the 2-byte
magic), so a fuzzer starting from nothing spends its time on one rejection
path. Starting from valid packets, it mutates its way into every branch.

    python fuzz/make_seeds.py
"""

import os
import struct
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))
MAGIC, VERSION = 0x5458, 2


def packet(msg_type, payload, node=1, session=0xDEADBEEF, seq=42, ts=123456789):
    head = struct.pack("<HBBHHIIQ", MAGIC, VERSION, msg_type, node, len(payload), session, seq, ts)
    crc = zlib.crc32(head + payload) & 0xFFFFFFFF
    return head + struct.pack("<I", crc) + payload


def telemetry(samples):
    body = bytes([len(samples)])
    for ch, v in samples:
        body += struct.pack("<Hf", ch, v)
    return packet(1, body)


seeds = {
    "telemetry_7": telemetry([(c, 1.5 * c) for c in range(1, 8)]),
    "telemetry_0": telemetry([]),
    "telemetry_64": telemetry([(c, float(c)) for c in range(64)]),
    "heartbeat": packet(2, b""),
    "command_set_rate": packet(3, struct.pack("<IBH", 7, 1, 50)),
    "command_safe_mode": packet(3, struct.pack("<IBH", 8, 2, 0)),
    "ack_accepted": packet(4, struct.pack("<IB", 7, 0)),
    "ack_rejected": packet(4, struct.pack("<IB", 8, 1)),
}

out = os.path.join(HERE, "seeds", "decode")
os.makedirs(out, exist_ok=True)
for name, data in seeds.items():
    with open(os.path.join(out, name), "wb") as f:
        f.write(data)

# A small recording: header (default settings) plus one of each record kind.
rec = b"TXLOG\0" + bytes([1, 0])
rec += struct.pack("<QQQQ", 500, 3000, 5000, 200)
rec += struct.pack("<dddd", 0.01, 0.005, 0.05, 0.025)
rec += struct.pack("<fII", 10000.0, 3, 0xABCD)
pkt = seeds["telemetry_7"]
rec += bytes([1]) + struct.pack("<QH", 1_000_000, len(pkt)) + pkt
rec += bytes([2]) + struct.pack("<Q", 2_000_000)
rec += bytes([3]) + struct.pack("<QHBH", 3_000_000, 1, 1, 50)
out = os.path.join(HERE, "seeds", "recording")
os.makedirs(out, exist_ok=True)
with open(os.path.join(out, "small_run"), "wb") as f:
    f.write(rec)
print("seeds written")
