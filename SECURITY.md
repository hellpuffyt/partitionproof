# Security

## Reporting a problem

Use GitHub's private vulnerability reporting: the **Security** tab of this repository, then **Report a
vulnerability**. Please do not open a public issue for it. Only the latest version gets fixes.

What counts: a key or file name that controls your terminal, or an export that makes partitionproof run code, write
a file, or report a problem as healthy.

## What to know

- It reads one file or standard input. It writes only to standard output and error, and sends nothing over the
  network. `examples/export.py` is separate and does connect to the Kafka you name.
- Keys are untrusted. Bytes that are not printable text are shown as `\x1b`, in the text and in the JSON output.
- Exports and output contain keys, which can be personal data such as customer numbers.
- Every different key is kept in memory, so a very large export can use up memory.
