"""Write the tiny model of the tests of the ONNX provider, and its known answer.

    python3 -I onnx_model.py

The script uses the standard library of Python 3.12 or later, and nothing
else. It does not use the code of ZOE. It writes, next to itself:

- `onnx_model/model.onnx`: an encoder of one layer of attention, width 16,
  in the protobuf encoding of ONNX, opset 13. Its inputs are `input_ids`,
  `attention_mask` and `token_type_ids`, int64 of shape (batch, tokens). Its
  output is `last_hidden_state`, float of shape (batch, tokens, 16). The
  attention mask keeps the padded tokens out of the attention.
- `onnx_model/tokenizer.json`: a tokenizer of words, in lower case, with
  the special tokens `<s>`, `<pad>`, `</s>` and `<unk>`, as the tokenizer
  of XLM-R numbers them.
- `onnx_model/config.json`: the positions of a model of the XLM-R kind,
  514, so 512 tokens.
- `onnx_model/1_Pooling/config.json`: the pooling `mean`.
- `onnx_model.json`: for each text, its token ids and its vectors with the
  pooling `mean` and `cls`, of unit length, which the script computes in
  float64 with the float32 weights of the model.

The weights come from a fixed seed, so a new run writes the same files. The
words are generic.
"""

import json
import math
import random
import re
import struct
from pathlib import Path

HERE = Path(__file__).resolve().parent
OUT = HERE / "onnx_model"

WIDTH = 16
SEED = 0x5A4F45
SPECIAL = ["<s>", "<pad>", "</s>", "<unk>"]
WORDS = (
    "the of and to a in for with on is new old open public report meeting "
    "rules school water street permit request office time year work help "
    "budget decision service query passage zoe , . ! :"
).split()
VOCAB = {token: i for i, token in enumerate(SPECIAL + WORDS)}
BOS, PAD, EOS, UNK = (VOCAB[t] for t in SPECIAL)

# The texts of the known answer. A word out of the vocabulary becomes <unk>.
TEXTS = [
    {"text": "the water report of the year"},
    {"text": "A new school opens on the street."},
    {"text": "Rules, permits and requests!"},
    {"text": "zoe"},
    {"text": ""},
    {"text": "the budget decision for public work and help with the old office"},
    {"text": "the zebra report"},
    {"text": "water rules", "prefix": "query: "},
]
# A text longer than `max_tokens`: the tokenizer cuts it.
CUT = {
    "text": "the new public report of the meeting on the water rules of the year",
    "max_tokens": 8,
}


# The protobuf encoding.


def varint(value: int) -> bytes:
    value &= (1 << 64) - 1
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def field_varint(number: int, value: int) -> bytes:
    return varint(number << 3) + varint(value)


def field_bytes(number: int, value: bytes) -> bytes:
    return varint(number << 3 | 2) + varint(len(value)) + value


def field_str(number: int, value: str) -> bytes:
    return field_bytes(number, value.encode())


FLOAT, INT64 = 1, 7


def tensor(name: str, dims: list[int], data_type: int, values: list) -> bytes:
    fmt = "<f" if data_type == FLOAT else "<q"
    raw = b"".join(struct.pack(fmt, v) for v in values)
    out = b"".join(field_varint(1, d) for d in dims)
    return out + field_varint(2, data_type) + field_str(8, name) + field_bytes(9, raw)


def value_info(name: str, data_type: int, dims: list) -> bytes:
    shape = b""
    for dim in dims:
        one = field_str(2, dim) if isinstance(dim, str) else field_varint(1, dim)
        shape += field_bytes(1, one)
    tensor_type = field_varint(1, data_type) + field_bytes(2, shape)
    return field_str(1, name) + field_bytes(2, field_bytes(1, tensor_type))


def attr_int(name: str, value: int) -> bytes:
    return field_str(1, name) + field_varint(3, value) + field_varint(20, 2)


def attr_ints(name: str, values: list[int]) -> bytes:
    out = field_str(1, name) + b"".join(field_varint(8, v) for v in values)
    return out + field_varint(20, 7)


def node(op: str, inputs: list[str], outputs: list[str], attrs=()) -> bytes:
    out = b"".join(field_str(1, i) for i in inputs)
    out += b"".join(field_str(2, o) for o in outputs)
    out += field_str(3, outputs[0]) + field_str(4, op)
    return out + b"".join(field_bytes(5, a) for a in attrs)


# The weights.


def f32(value: float) -> float:
    return struct.unpack("<f", struct.pack("<f", value))[0]


def weights() -> dict:
    rng = random.Random(SEED)

    def matrix(rows: int, columns: int, scale: float) -> list[list[float]]:
        return [
            [f32(rng.uniform(-scale, scale)) for _ in range(columns)]
            for _ in range(rows)
        ]

    scale = 1 / math.sqrt(WIDTH)
    return {
        "embeddings": matrix(len(VOCAB), WIDTH, 1.0),
        "types": matrix(2, WIDTH, 0.1),
        "wq": matrix(WIDTH, WIDTH, scale),
        "wk": matrix(WIDTH, WIDTH, scale),
        "wv": matrix(WIDTH, WIDTH, scale),
        "wo": matrix(WIDTH, WIDTH, scale),
    }


def model(w: dict) -> bytes:
    initializers = [
        tensor(name, [len(m), len(m[0])], FLOAT, [v for row in m for v in row])
        for name, m in w.items()
    ]
    initializers += [
        tensor("scale", [], FLOAT, [f32(1 / math.sqrt(WIDTH))]),
        tensor("one", [], FLOAT, [1.0]),
        tensor("masked", [], FLOAT, [-10000.0]),
        tensor("axis_1", [1], INT64, [1]),
    ]
    nodes = [
        node("Gather", ["embeddings", "input_ids"], ["words"], [attr_int("axis", 0)]),
        node("Gather", ["types", "token_type_ids"], ["kinds"], [attr_int("axis", 0)]),
        node("Add", ["words", "kinds"], ["h"]),
        node("MatMul", ["h", "wq"], ["q"]),
        node("MatMul", ["h", "wk"], ["k"]),
        node("MatMul", ["h", "wv"], ["v"]),
        node("Transpose", ["k"], ["kt"], [attr_ints("perm", [0, 2, 1])]),
        node("MatMul", ["q", "kt"], ["raw_scores"]),
        node("Mul", ["raw_scores", "scale"], ["scores"]),
        node("Cast", ["attention_mask"], ["mask"], [attr_int("to", FLOAT)]),
        node("Unsqueeze", ["mask", "axis_1"], ["mask_rows"]),
        node("Sub", ["one", "mask_rows"], ["hidden_keys"]),
        node("Mul", ["hidden_keys", "masked"], ["bias"]),
        node("Add", ["scores", "bias"], ["biased"]),
        node("Softmax", ["biased"], ["attention"], [attr_int("axis", -1)]),
        node("MatMul", ["attention", "v"], ["mixed"]),
        node("MatMul", ["mixed", "wo"], ["projected"]),
        node("Add", ["h", "projected"], ["summed"]),
        node("Tanh", ["summed"], ["last_hidden_state"]),
    ]
    graph = b"".join(field_bytes(1, n) for n in nodes)
    graph += field_str(2, "tiny")
    graph += b"".join(field_bytes(5, t) for t in initializers)
    for name in ["input_ids", "attention_mask", "token_type_ids"]:
        graph += field_bytes(11, value_info(name, INT64, ["batch", "tokens"]))
    graph += field_bytes(
        12, value_info("last_hidden_state", FLOAT, ["batch", "tokens", WIDTH])
    )
    opset = field_str(1, "") + field_varint(2, 13)
    out = field_varint(1, 8) + field_str(2, "onnx_model.py")
    return out + field_bytes(7, graph) + field_bytes(8, opset)


def added(token: str) -> dict:
    return {
        "id": VOCAB[token],
        "content": token,
        "single_word": False,
        "lstrip": False,
        "rstrip": False,
        "normalized": False,
        "special": True,
    }


def tokenizer() -> dict:
    bos = {"SpecialToken": {"id": "<s>", "type_id": 0}}
    eos = {"SpecialToken": {"id": "</s>", "type_id": 0}}
    return {
        "version": "1.0",
        "truncation": None,
        "padding": None,
        "added_tokens": [added(t) for t in SPECIAL],
        "normalizer": {"type": "Lowercase"},
        "pre_tokenizer": {"type": "Whitespace"},
        "post_processor": {
            "type": "TemplateProcessing",
            "single": [bos, {"Sequence": {"id": "A", "type_id": 0}}, eos],
            "pair": [
                bos,
                {"Sequence": {"id": "A", "type_id": 0}},
                eos,
                {"Sequence": {"id": "B", "type_id": 0}},
                eos,
            ],
            "special_tokens": {
                t: {"id": t, "ids": [VOCAB[t]], "tokens": [t]} for t in ("<s>", "</s>")
            },
        },
        "decoder": None,
        "model": {"type": "WordLevel", "vocab": VOCAB, "unk_token": "<unk>"},
    }


# The reference: the tokenizer and the graph, in float64.


def ids_of(text: str, max_tokens: int = 512) -> list[int]:
    # The pre-tokenizer `Whitespace` splits on this pattern.
    words = re.findall(r"\w+|[^\w\s]+", text.lower())
    ids = [VOCAB.get(word, UNK) for word in words]
    return [BOS, *ids[: max_tokens - 2], EOS]


def matmul(a: list[list[float]], b: list[list[float]]) -> list[list[float]]:
    return [
        [
            sum(x * y for x, y in zip(row, column, strict=True))
            for column in zip(*b, strict=True)
        ]
        for row in a
    ]


def hidden(w: dict, ids: list[int]) -> list[list[float]]:
    # One text alone has no padded token, so its mask keeps every token.
    h = [
        [e + t for e, t in zip(w["embeddings"][i], w["types"][0], strict=True)]
        for i in ids
    ]
    q, k, v = matmul(h, w["wq"]), matmul(h, w["wk"]), matmul(h, w["wv"])
    scale = f32(1 / math.sqrt(WIDTH))
    mixed = []
    for row in q:
        scores = [
            sum(x * y for x, y in zip(row, key, strict=True)) * scale for key in k
        ]
        top = max(scores)
        weights_ = [math.exp(s - top) for s in scores]
        total = sum(weights_)
        mixed.append(
            [
                sum(p / total * value[j] for p, value in zip(weights_, v, strict=True))
                for j in range(WIDTH)
            ]
        )
    projected = matmul(mixed, w["wo"])
    return [
        [math.tanh(x + y) for x, y in zip(a, b, strict=True)]
        for a, b in zip(h, projected, strict=True)
    ]


def unit(vector: list[float]) -> list[float]:
    norm = math.sqrt(sum(x * x for x in vector))
    return [x / norm for x in vector]


def case(w: dict, text: str, prefix: str = "", max_tokens: int = 512) -> dict:
    ids = ids_of(prefix + text, max_tokens)
    tokens = hidden(w, ids)
    mean = [sum(column) / len(tokens) for column in zip(*tokens, strict=True)]
    return {"ids": ids, "mean": unit(mean), "cls": unit(tokens[0])}


def main() -> None:
    w = weights()
    (OUT / "1_Pooling").mkdir(parents=True, exist_ok=True)
    (OUT / "model.onnx").write_bytes(model(w))
    (OUT / "tokenizer.json").write_text(json.dumps(tokenizer(), indent=1) + "\n")
    config = {
        "model_type": "xlm-roberta",
        "max_position_embeddings": 514,
        "hidden_size": WIDTH,
    }
    (OUT / "config.json").write_text(json.dumps(config, indent=1) + "\n")
    pooling = {
        "word_embedding_dimension": WIDTH,
        "pooling_mode_cls_token": False,
        "pooling_mode_mean_tokens": True,
    }
    (OUT / "1_Pooling" / "config.json").write_text(json.dumps(pooling, indent=1) + "\n")
    texts = []
    for entry in TEXTS:
        one = {"text": entry["text"], "prefix": entry.get("prefix", "")}
        one.update(case(w, entry["text"], one["prefix"]))
        texts.append(one)
    cut = {"text": CUT["text"], "max_tokens": CUT["max_tokens"]}
    cut.update(case(w, CUT["text"], max_tokens=CUT["max_tokens"]))
    answer = {
        "dimension": WIDTH,
        "pooling": "mean",
        "pad": PAD,
        "texts": texts,
        "cut": cut,
    }
    (HERE / "onnx_model.json").write_text(json.dumps(answer, indent=1) + "\n")


if __name__ == "__main__":
    main()
