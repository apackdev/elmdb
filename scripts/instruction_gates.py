"""What the instruction-count checks hold each operation to, for `diagnostics-overhead.py` and `instruction-determinism.py`."""

# Each case's allowed difference: this share of its count, or this many instructions if more. The floor covers one
# operation's disabled-span cached callsite check with nothing collecting; per-row work grows with the corpus past it.
SHARE = 0.0005
FLOOR = 300
GATED = {"key_encode", "value_rebuild", "export", "indexed_limit", "read_bytes", "small_write", "graph", "rank_drain",
         "rank_build"}
# The tokenizer (`charabia`) seeds its internal hash maps per process, moving `text_rebuild` by a fraction of a percent
# between runs of one build (`docs/architecture/testing.md`).
REPORTED = {"text_rebuild"}


def allowed_growth(count):
    return max(FLOOR, int(count * SHARE))


def undeclared_or_missing(seen):
    """What's wrong with the operations a run counted, so that neither script passes having compared too little"""
    failures = []
    if undeclared := seen - GATED - REPORTED:
        failures.append(f"cases neither gated nor reported only: {sorted(undeclared)}; declare each in "
                        "scripts/instruction_gates.py")
    if missing := GATED - seen:
        failures.append(f"gated cases the benchmark didn't run: {sorted(missing)}")
    return failures
