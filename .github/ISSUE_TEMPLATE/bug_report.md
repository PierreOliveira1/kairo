---
name: Bug report
about: Report a reproducible defect in Kairo
title: ""
labels: bug
assignees: ""
---

## Summary

A clear and concise description of the bug.

## Environment

- Kairo version or commit:
- Operating system and version:
- Kernel version (Linux):
- Rust version (`rustc --version`):
- Install method (`cargo install --path crates/kairo-cli`, release binary, other):

## Configuration

Relevant `config.toml` and `agent.toml` sections, with secrets and credentials
removed. Do not paste API keys, tokens, or private payloads.

## Steps to reproduce

1.
2.
3.

## Expected behavior

What you expected to happen.

## Actual behavior

What happened instead. Include exit codes where relevant.

## Logs

Paste relevant stderr or JSON logs with secrets redacted. `journalctl -u kairo`
on Linux; `~/Library/Logs/kairo.log` on macOS.

## Additional context

Anything else that helps reproduce the issue, including whether the daemon and
the live session were running.
