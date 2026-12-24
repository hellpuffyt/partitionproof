# Contributing

A useful bug report has the first lines of the output, the client and version that wrote the topic, and its
`partitioner` setting. Keys can be private: replace them only if the problem stays.

```sh
python3 -m venv .venv
. .venv/bin/activate
pip install -e '.[dev]'
ruff check . && ruff format --check .
mypy
pytest
```

- A new partitioner needs answers from the client's own code in `tests/vectors.json`. See `tools/vectors`. A hash
  written from a description is not enough.
- It does not guess. If the keys do not prove a name, the output says so.
- It uses the Python standard library only, and never connects to Kafka.
- `tests/test_faults.py` takes a few minutes. `pytest tests/test_partitionproof.py` is the quick part.
