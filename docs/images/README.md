# How the pictures were made

`tools/screenshots.py` runs these commands in `examples/` and draws what they printed. Nothing is edited.

```sh
pip install . pillow==12.0.0
python tools/screenshots.py
```

It needs macOS, because it uses the system font Menlo.

| Picture | Command in the picture |
|---|---|
| `mixed-*.png` | `partitionproof orders.txt --partitions 12 --show 3` |
| `plan-*.png` | `partitionproof payments.txt --partitions 12 --plan 24` |
| `social-preview.png` | The first 15 lines of `mixed` |
