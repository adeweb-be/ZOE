"""Write the known-answer vector of encryption at rest (ADR 0065).

    python3 encryption.py OUT.json

The script uses the standard library of Python 3.12 or later, and nothing
else. It does not use the code of ZOE. It implements AES-256, AES-256-GCM,
BLAKE3 and XXH3-64 from their specifications, and checks each against known
values before it writes.

The vector holds fixed values for the wrapping key, the data key, the nonce
of the row `encryption`, the seed of the frame nonces and the salt of each
blob file. It gives the expected bytes of:

- the row `encryption` of `meta`: the data key wrapped under the wrapping
  key;
- two sealed frames: a record (tag 1) at the counter 0, and a transaction
  row (tag 3) of a fork branch at a counter of the second generation;
- the sealed blob files of a blob of 0 bytes and of a blob of 65,537 bytes.

The tests of the core read `encryption.json` and compare the bytes that the
core writes with these bytes.
"""

import base64
import json
import math
import sys

MASK32 = (1 << 32) - 1
MASK64 = (1 << 64) - 1

# AES-256 (FIPS 197), the direction of encryption only.


def _xtime(a):
    a <<= 1
    if a & 0x100:
        a ^= 0x11B
    return a & 0xFF


def _gf_mul(a, b):
    result = 0
    while b:
        if b & 1:
            result ^= a
        a = _xtime(a)
        b >>= 1
    return result


def _make_sbox():
    sbox = []
    for x in range(256):
        # The multiplicative inverse in GF(2^8), with 0 for 0.
        inverse = 0
        if x:
            for y in range(1, 256):
                if _gf_mul(x, y) == 1:
                    inverse = y
                    break
        s = inverse
        for shift in range(1, 5):
            s ^= ((inverse << shift) | (inverse >> (8 - shift))) & 0xFF
        sbox.append(s ^ 0x63)
    return bytes(sbox)


SBOX = _make_sbox()


def _expand_key(key):
    assert len(key) == 32
    words = [list(key[4 * i : 4 * i + 4]) for i in range(8)]
    rcon = 1
    for i in range(8, 60):
        temp = list(words[i - 1])
        if i % 8 == 0:
            temp = temp[1:] + temp[:1]
            temp = [SBOX[b] for b in temp]
            temp[0] ^= rcon
            rcon = _xtime(rcon)
        elif i % 8 == 4:
            temp = [SBOX[b] for b in temp]
        words.append([a ^ b for a, b in zip(words[i - 8], temp, strict=True)])
    return [sum(words[4 * r : 4 * r + 4], []) for r in range(15)]


def _encrypt_block(round_keys, block):
    state = [b ^ k for b, k in zip(block, round_keys[0], strict=True)]
    for r in range(1, 15):
        state = [SBOX[b] for b in state]
        # The state is column-major: byte 4c + row is row `row` of column c.
        state = [
            state[(4 * ((c + row) % 4)) + row] for c in range(4) for row in range(4)
        ]
        if r < 14:
            mixed = []
            for c in range(4):
                a = state[4 * c : 4 * c + 4]
                mixed += [
                    _xtime(a[0]) ^ (_xtime(a[1]) ^ a[1]) ^ a[2] ^ a[3],
                    a[0] ^ _xtime(a[1]) ^ (_xtime(a[2]) ^ a[2]) ^ a[3],
                    a[0] ^ a[1] ^ _xtime(a[2]) ^ (_xtime(a[3]) ^ a[3]),
                    (_xtime(a[0]) ^ a[0]) ^ a[1] ^ a[2] ^ _xtime(a[3]),
                ]
            state = mixed
        state = [b ^ k for b, k in zip(state, round_keys[r], strict=True)]
    return bytes(state)


# AES-256-GCM (NIST SP 800-38D), with a nonce of 96 bits and a tag of 128 bits.


def _gf128_mul(x, y):
    r = 0xE1 << 120
    z = 0
    v = y
    for i in range(127, -1, -1):
        if (x >> i) & 1:
            z ^= v
        v = (v >> 1) ^ r if v & 1 else v >> 1
    return z


def _ghash(h, aad, cipher):
    y = 0
    for data in (aad, cipher):
        for i in range(0, len(data), 16):
            block = data[i : i + 16].ljust(16, b"\0")
            y = _gf128_mul(y ^ int.from_bytes(block, "big"), h)
    lengths = (len(aad) * 8).to_bytes(8, "big") + (len(cipher) * 8).to_bytes(8, "big")
    return _gf128_mul(y ^ int.from_bytes(lengths, "big"), h)


def aes_gcm_seal(key, nonce, plain, aad):
    """Return the cipher text and the tag of `plain`."""
    assert len(key) == 32 and len(nonce) == 12
    round_keys = _expand_key(key)
    h = int.from_bytes(_encrypt_block(round_keys, bytes(16)), "big")
    j0 = nonce + (1).to_bytes(4, "big")
    cipher = bytearray()
    for n, i in enumerate(range(0, len(plain), 16)):
        counter = nonce + ((2 + n) & MASK32).to_bytes(4, "big")
        stream = _encrypt_block(round_keys, counter)
        piece = plain[i : i + 16]
        cipher += bytes(a ^ b for a, b in zip(piece, stream, strict=False))
    cipher = bytes(cipher)
    s = _ghash(h, aad, cipher)
    tag = (int.from_bytes(_encrypt_block(round_keys, j0), "big") ^ s).to_bytes(
        16, "big"
    )
    return cipher, tag


# BLAKE3, from the reference design.

BLAKE3_IV = [
    0x6A09E667,
    0xBB67AE85,
    0x3C6EF372,
    0xA54FF53A,
    0x510E527F,
    0x9B05688C,
    0x1F83D9AB,
    0x5BE0CD19,
]
PERMUTATION = [2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8]
CHUNK_LEN = 1024
BLOCK_LEN = 64
CHUNK_START = 1 << 0
CHUNK_END = 1 << 1
PARENT = 1 << 2
ROOT = 1 << 3
KEYED_HASH = 1 << 4
DERIVE_KEY_CONTEXT = 1 << 5
DERIVE_KEY_MATERIAL = 1 << 6


def _rotr32(x, n):
    return ((x >> n) | (x << (32 - n))) & MASK32


def _g(state, a, b, c, d, mx, my):
    state[a] = (state[a] + state[b] + mx) & MASK32
    state[d] = _rotr32(state[d] ^ state[a], 16)
    state[c] = (state[c] + state[d]) & MASK32
    state[b] = _rotr32(state[b] ^ state[c], 12)
    state[a] = (state[a] + state[b] + my) & MASK32
    state[d] = _rotr32(state[d] ^ state[a], 8)
    state[c] = (state[c] + state[d]) & MASK32
    state[b] = _rotr32(state[b] ^ state[c], 7)


def _round(state, m):
    _g(state, 0, 4, 8, 12, m[0], m[1])
    _g(state, 1, 5, 9, 13, m[2], m[3])
    _g(state, 2, 6, 10, 14, m[4], m[5])
    _g(state, 3, 7, 11, 15, m[6], m[7])
    _g(state, 0, 5, 10, 15, m[8], m[9])
    _g(state, 1, 6, 11, 12, m[10], m[11])
    _g(state, 2, 7, 8, 13, m[12], m[13])
    _g(state, 3, 4, 9, 14, m[14], m[15])


def _compress(cv, block_words, counter, block_len, flags):
    state = list(cv) + BLAKE3_IV[:4]
    state += [counter & MASK32, (counter >> 32) & MASK32, block_len, flags]
    m = list(block_words)
    for r in range(7):
        _round(state, m)
        if r < 6:
            m = [m[p] for p in PERMUTATION]
    for i in range(8):
        state[i] ^= state[i + 8]
        state[i + 8] ^= cv[i]
    return state


def _words(data):
    data = data.ljust(BLOCK_LEN, b"\0")
    return [int.from_bytes(data[4 * i : 4 * i + 4], "little") for i in range(16)]


class _Output:
    def __init__(self, cv, block_words, counter, block_len, flags):
        self.cv = cv
        self.block_words = block_words
        self.counter = counter
        self.block_len = block_len
        self.flags = flags

    def chaining_value(self):
        return _compress(
            self.cv, self.block_words, self.counter, self.block_len, self.flags
        )[:8]

    def root_bytes(self, length):
        out = bytearray()
        block = 0
        while len(out) < length:
            words = _compress(
                self.cv, self.block_words, block, self.block_len, self.flags | ROOT
            )
            out += b"".join(w.to_bytes(4, "little") for w in words)
            block += 1
        return bytes(out[:length])


class _ChunkState:
    def __init__(self, key, counter, flags):
        self.cv = list(key)
        self.counter = counter
        self.block = b""
        self.blocks_compressed = 0
        self.flags = flags

    def length(self):
        return BLOCK_LEN * self.blocks_compressed + len(self.block)

    def start_flag(self):
        return CHUNK_START if self.blocks_compressed == 0 else 0

    def update(self, data):
        while data:
            if len(self.block) == BLOCK_LEN:
                self.cv = _compress(
                    self.cv,
                    _words(self.block),
                    self.counter,
                    BLOCK_LEN,
                    self.flags | self.start_flag(),
                )[:8]
                self.blocks_compressed += 1
                self.block = b""
            take = min(BLOCK_LEN - len(self.block), len(data))
            self.block += data[:take]
            data = data[take:]

    def output(self):
        return _Output(
            self.cv,
            _words(self.block),
            self.counter,
            len(self.block),
            self.flags | self.start_flag() | CHUNK_END,
        )


def _parent_output(left, right, key, flags):
    return _Output(key, left + right, 0, BLOCK_LEN, PARENT | flags)


class _Blake3:
    def __init__(self, key=BLAKE3_IV, flags=0):
        self.key = list(key)
        self.flags = flags
        self.chunk = _ChunkState(self.key, 0, flags)
        self.stack = []

    def _add_chunk_cv(self, cv, total_chunks):
        while total_chunks & 1 == 0:
            cv = _parent_output(self.stack.pop(), cv, self.key, self.flags)
            cv = cv.chaining_value()
            total_chunks >>= 1
        self.stack.append(cv)

    def update(self, data):
        while data:
            if self.chunk.length() == CHUNK_LEN:
                cv = self.chunk.output().chaining_value()
                total = self.chunk.counter + 1
                self._add_chunk_cv(cv, total)
                self.chunk = _ChunkState(self.key, total, self.flags)
            take = min(CHUNK_LEN - self.chunk.length(), len(data))
            self.chunk.update(data[:take])
            data = data[take:]
        return self

    def digest(self, length=32):
        output = self.chunk.output()
        for cv in reversed(self.stack):
            output = _parent_output(cv, output.chaining_value(), self.key, self.flags)
        return output.root_bytes(length)


def _key_words(key):
    assert len(key) == 32
    return [int.from_bytes(key[4 * i : 4 * i + 4], "little") for i in range(8)]


def blake3_hash(data, length=32):
    return _Blake3().update(data).digest(length)


def blake3_keyed_hash(key, data, length=32):
    return _Blake3(_key_words(key), KEYED_HASH).update(data).digest(length)


def blake3_derive_key(context, material, length=32):
    context_key = (
        _Blake3(BLAKE3_IV, DERIVE_KEY_CONTEXT).update(context.encode()).digest(32)
    )
    hasher = _Blake3(_key_words(context_key), DERIVE_KEY_MATERIAL)
    return hasher.update(material).digest(length)


# XXH3-64 with the seed 0 and the default secret.

PRIME32_1 = 0x9E3779B1
PRIME32_2 = 0x85EBCA77
PRIME32_3 = 0xC2B2AE3D
PRIME64_1 = 0x9E3779B185EBCA87
PRIME64_2 = 0xC2B2AE3D27D4EB4F
PRIME64_3 = 0x165667B19E3779F9
PRIME64_4 = 0x85EBCA77C2B2AE63
PRIME64_5 = 0x27D4EB2F165667C5
PRIME_MX1 = 0x165667919E3779F9
PRIME_MX2 = 0x9FB21C651E98DF25

SECRET = bytes.fromhex(
    "b8fe6c3923a44bbe7c01812cf721ad1cded46de9839097db7240a4a4b7b3671f"
    "cb79e64eccc0e578825ad07dccff7221b8084674f743248ee03590e6813a264c"
    "3c2852bb91c300cb88d0658b1b532ea371644897a20df94e3819ef46a9deacd8"
    "a8fa763fe39c343ff9dcbbc7c70b4f1d8a51e04bcdb45931c89f7ec9d9787364"
    "eac5ac8334d3ebc3c581a0fffa1363eb170ddd51b7f0da49d316552629d4689e"
    "2b16be587d47a1fc8ff8b8d17ad031ce45cb3a8f95160428afd7fbcabb4b407e"
)


def _r32(data, at):
    return int.from_bytes(data[at : at + 4], "little")


def _r64(data, at):
    return int.from_bytes(data[at : at + 8], "little")


def _fold64(a, b):
    product = (a & MASK64) * (b & MASK64)
    return (product ^ (product >> 64)) & MASK64


def _xxh64_avalanche(h):
    h ^= h >> 33
    h = (h * PRIME64_2) & MASK64
    h ^= h >> 29
    h = (h * PRIME64_3) & MASK64
    return h ^ (h >> 32)


def _xxh3_avalanche(h):
    h ^= h >> 37
    h = (h * PRIME_MX1) & MASK64
    return h ^ (h >> 32)


def _rotl64(x, n):
    return ((x << n) | (x >> (64 - n))) & MASK64


def _rrmxmx(h, length):
    h ^= _rotl64(h, 49) ^ _rotl64(h, 24)
    h = (h * PRIME_MX2) & MASK64
    h ^= ((h >> 35) + length) & MASK64
    h = (h * PRIME_MX2) & MASK64
    return h ^ (h >> 28)


def _swap64(x):
    return int.from_bytes(x.to_bytes(8, "little"), "big")


def _mix16(data, at, secret_at):
    lo = _r64(data, at)
    hi = _r64(data, at + 8)
    return _fold64(lo ^ _r64(SECRET, secret_at), hi ^ _r64(SECRET, secret_at + 8))


def _accumulate_512(acc, data, at, secret_at):
    for i in range(8):
        value = _r64(data, at + 8 * i)
        key = value ^ _r64(SECRET, secret_at + 8 * i)
        acc[i ^ 1] = (acc[i ^ 1] + value) & MASK64
        acc[i] = (acc[i] + (key & MASK32) * (key >> 32)) & MASK64


def _scramble(acc, secret_at):
    for i in range(8):
        a = acc[i]
        a ^= a >> 47
        a ^= _r64(SECRET, secret_at + 8 * i)
        acc[i] = (a * PRIME32_1) & MASK64


def _xxh3_long(data):
    n = len(data)
    acc = [
        PRIME32_3,
        PRIME64_1,
        PRIME64_2,
        PRIME64_3,
        PRIME64_4,
        PRIME32_2,
        PRIME64_5,
        PRIME32_1,
    ]
    stripes_per_block = (len(SECRET) - 64) // 8
    block_len = 64 * stripes_per_block
    blocks = (n - 1) // block_len
    for b in range(blocks):
        for s in range(stripes_per_block):
            _accumulate_512(acc, data, b * block_len + 64 * s, 8 * s)
        _scramble(acc, len(SECRET) - 64)
    stripes = ((n - 1) - block_len * blocks) // 64
    for s in range(stripes):
        _accumulate_512(acc, data, blocks * block_len + 64 * s, 8 * s)
    _accumulate_512(acc, data, n - 64, len(SECRET) - 64 - 7)
    result = (n * PRIME64_1) & MASK64
    for i in range(4):
        result += _fold64(
            acc[2 * i] ^ _r64(SECRET, 11 + 16 * i),
            acc[2 * i + 1] ^ _r64(SECRET, 11 + 16 * i + 8),
        )
    return _xxh3_avalanche(result & MASK64)


def xxh3_64(data):
    """Return the XXH3-64 hash of `data` with the seed 0."""
    n = len(data)
    if n == 0:
        return _xxh64_avalanche(_r64(SECRET, 56) ^ _r64(SECRET, 64))
    if n <= 3:
        combined = (data[0] << 16) | (data[n >> 1] << 24) | data[n - 1] | (n << 8)
        return _xxh64_avalanche(combined ^ (_r32(SECRET, 0) ^ _r32(SECRET, 4)))
    if n <= 8:
        first = _r32(data, 0)
        last = _r32(data, n - 4)
        keyed = (last + (first << 32)) ^ (_r64(SECRET, 8) ^ _r64(SECRET, 16))
        return _rrmxmx(keyed & MASK64, n)
    if n <= 16:
        lo = _r64(data, 0) ^ (_r64(SECRET, 24) ^ _r64(SECRET, 32))
        hi = _r64(data, n - 8) ^ (_r64(SECRET, 40) ^ _r64(SECRET, 48))
        acc = n + _swap64(lo) + hi + _fold64(lo, hi)
        return _xxh3_avalanche(acc & MASK64)
    if n <= 128:
        acc = n * PRIME64_1
        if n > 32:
            if n > 64:
                if n > 96:
                    acc += _mix16(data, 48, 96)
                    acc += _mix16(data, n - 64, 112)
                acc += _mix16(data, 32, 64)
                acc += _mix16(data, n - 48, 80)
            acc += _mix16(data, 16, 32)
            acc += _mix16(data, n - 32, 48)
        acc += _mix16(data, 0, 0)
        acc += _mix16(data, n - 16, 16)
        return _xxh3_avalanche(acc & MASK64)
    if n <= 240:
        acc = n * PRIME64_1
        for i in range(8):
            acc += _mix16(data, 16 * i, 16 * i)
        acc = _xxh3_avalanche(acc & MASK64)
        for i in range(8, n // 16):
            acc += _mix16(data, 16 * i, 16 * (i - 8) + 3)
        acc += _mix16(data, n - 16, 136 - 17)
        return _xxh3_avalanche(acc & MASK64)
    return _xxh3_long(data)


# The construction of ADR 0065.

WRAPPING_KEY_ID_CONTEXT = "ZOE format 5 wrapping key id"
FRAME_KEY_CONTEXT = "ZOE format 5 frame key"
BLOB_KEY_CONTEXT = "ZOE format 5 blob key"
DATA_KEY_LABEL = b"ZOE format 5 data key"
BLOB_MAGIC = b"ZOEBLOB\x01"
BLOB_CHUNK = 65_536
SEAL_OVERHEAD = 28


def key_row(wrapping_key, data_key, nonce):
    """Return the row `encryption`: the data key wrapped under the key."""
    key_id = blake3_derive_key(WRAPPING_KEY_ID_CONTEXT, wrapping_key)[:8]
    head = bytes([0x01, 0x01]) + key_id
    cipher, tag = aes_gcm_seal(wrapping_key, nonce, data_key, DATA_KEY_LABEL + head)
    row = head + nonce + cipher + tag
    assert len(row) == 70
    return row


def frame_nonce(seed, counter):
    """Return the nonce of the frame seal of `counter`."""
    generation = counter >> 24
    index = counter % (1 << 24)
    prefix = blake3_keyed_hash(seed, generation.to_bytes(8, "little"))[:9]
    return prefix + index.to_bytes(3, "big")


def sealed_frame(frame_key, nonce, space, key, branch, prev, codec, payload):
    """Return the sealed frame of `payload` under the row `key` of `space`."""
    header = bytes([0x01, 0x01, codec, 0x00])
    header += branch.to_bytes(4, "little")
    header += prev.to_bytes(8, "little")
    header += (len(payload) + SEAL_OVERHEAD).to_bytes(4, "little")
    header += bytes(4)
    assert len(header) == 24
    aad = bytes([space]) + key + header
    cipher, tag = aes_gcm_seal(frame_key, nonce, payload, aad)
    stored = nonce + cipher + tag
    checksum = xxh3_64(bytes([space]) + key + header + stored)
    return header + checksum.to_bytes(8, "little") + stored


def chunk_nonce(index, last):
    """Return the nonce of chunk `index` of a sealed blob file."""
    return bytes(7) + index.to_bytes(4, "big") + bytes([1 if last else 0])


def sealed_blob(blob_key, salt, blob):
    """Return the sealed blob file of `blob`, and the tag of each chunk."""
    head = BLOB_MAGIC + salt
    assert len(head) == 40
    file_key = blake3_keyed_hash(blob_key, salt)
    count = max(1, math.ceil(len(blob) / BLOB_CHUNK))
    body = bytearray(head)
    tags = []
    for i in range(count):
        piece = blob[i * BLOB_CHUNK : (i + 1) * BLOB_CHUNK]
        cipher, tag = aes_gcm_seal(
            file_key, chunk_nonce(i, i == count - 1), piece, head
        )
        body += cipher + tag
        tags.append(tag)
    trailer = blake3_hash(bytes(body))
    data = bytes(body) + trailer
    assert len(data) == 72 + len(blob) + 16 * count
    return data, tags


def txn_payload(oid_count, user, description, extension):
    """Return the payload of a committed transaction row."""
    payload = b"\x01" + oid_count.to_bytes(8, "little")
    for field in (user, description, extension):
        payload += len(field).to_bytes(4, "little") + field
    return payload


def self_check():
    """Check each primitive against known values. Fail loudly on a mismatch."""
    empty = "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262"
    assert blake3_hash(b"").hex() == empty, "BLAKE3 of the empty input"
    zero = bytes(32)
    cipher, tag = aes_gcm_seal(zero, bytes(12), b"", b"")
    assert cipher == b"" and tag.hex() == "530f8afbc74536b9a963b4f1c4cb738b", "GCM 13"
    cipher, tag = aes_gcm_seal(zero, bytes(12), bytes(16), b"")
    assert cipher.hex() == "cea7403d4d606b6e074ec5d3baf39d18", "GCM 14 cipher"
    assert tag.hex() == "d0d1c8a799996bf0265b98b5d48ab919", "GCM 14 tag"
    # Test case 16 of the specification of GCM: AES-256 with associated data.
    key = bytes.fromhex("feffe9928665731c6d6a8f9467308308" * 2)
    plain = bytes.fromhex(
        "d9313225f88406e5a55909c5aff5269a86a7a9531534f7da2e4c303d8a318a72"
        "1c3c0c95956809532fcf0e2449a6b525b16aedf5aa0de657ba637b39"
    )
    aad = bytes.fromhex("feedfacedeadbeeffeedfacedeadbeefabaddad2")
    cipher, tag = aes_gcm_seal(
        key, bytes.fromhex("cafebabefacedbaddecaf888"), plain, aad
    )
    assert cipher.hex() == (
        "522dc1f099567d07f47f37a32a84427d643a8cdcbfe5c0c97598a2bd2555d1aa"
        "8cb08e48590dbb3da7b08b1056828838c5f61e6393ba7a0abcc9f662"
    ), "GCM 16 cipher"
    assert tag.hex() == "76fc6ece0f4e1768cddf8853bb2d551b", "GCM 16 tag"
    assert xxh3_64(b"") == 0x2D06800538D394C2, "XXH3-64 of the empty input"


def main(out):
    self_check()
    wrapping_key = bytes(range(0x00, 0x20))
    data_key = bytes(range(0x20, 0x40))
    row_nonce = bytes(range(0x40, 0x4C))
    seed = bytes(range(0x50, 0x70))
    key_id = blake3_derive_key(WRAPPING_KEY_ID_CONTEXT, wrapping_key)[:8]
    frame_key = blake3_derive_key(FRAME_KEY_CONTEXT, data_key)
    blob_key = blake3_derive_key(BLOB_KEY_CONTEXT, data_key)
    row = key_row(wrapping_key, data_key, row_nonce)

    record_key = (0x2A).to_bytes(8, "big") + (0x03F0000000000001).to_bytes(8, "big")
    txn_key = (0x03F0000000000002).to_bytes(8, "big")
    specs = [
        (1, record_key, 0, 5, 0, b"the pickle of a record", 0),
        (3, txn_key, 7, 0, 0, txn_payload(2, b"user", b"description", b""), 2**24 + 5),
    ]
    frames = []
    for space, key, branch, prev, codec, payload, counter in specs:
        nonce = frame_nonce(seed, counter)
        frame = sealed_frame(frame_key, nonce, space, key, branch, prev, codec, payload)
        frames.append(
            {
                "space": space,
                "key": key.hex(),
                "branch": branch,
                "prev": prev,
                "codec": codec,
                "payload": payload.hex(),
                "counter": counter,
                "nonce": nonce.hex(),
                "frame": frame.hex(),
            }
        )

    empty_salt = bytes(range(0x80, 0xA0))
    empty_file, _ = sealed_blob(blob_key, empty_salt, b"")
    large_salt = bytes(range(0xA0, 0xC0))
    large = bytes((i * 7 + 3) % 251 for i in range(65_537))
    large_file, large_tags = sealed_blob(blob_key, large_salt, large)
    blobs = [
        {
            "size": 0,
            "salt": empty_salt.hex(),
            "file": empty_file.hex(),
            "file_len": len(empty_file),
            "file_blake3": blake3_hash(empty_file).hex(),
            "trailer": empty_file[-32:].hex(),
        },
        {
            "size": len(large),
            "salt": large_salt.hex(),
            "pattern": "(i * 7 + 3) % 251",
            "file_len": len(large_file),
            "file_blake3": blake3_hash(large_file).hex(),
            "head": large_file[:40].hex(),
            "chunk_tags": [tag.hex() for tag in large_tags],
            "trailer": large_file[-32:].hex(),
        },
    ]

    vector = {
        "about": "The known-answer vector of encryption at rest (ADR 0065), "
        "written by crates/zoe-core/tests/data/encryption.py.",
        "wrapping_key": wrapping_key.hex(),
        "wrapping_key_base64": base64.b64encode(wrapping_key).decode(),
        "key_id": key_id.hex(),
        "data_key": data_key.hex(),
        "frame_key": frame_key.hex(),
        "blob_key": blob_key.hex(),
        "row_nonce": row_nonce.hex(),
        "row": row.hex(),
        "seed": seed.hex(),
        "frames": frames,
        "blobs": blobs,
    }
    with open(out, "w") as file:
        json.dump(vector, file, indent=2)
        file.write("\n")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: python3 encryption.py OUT.json")
    main(sys.argv[1])
