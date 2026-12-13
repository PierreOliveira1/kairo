# Pull request

## Summary

Describe the behavior changed and why.

## Type of change

- [ ] Bug fix
- [ ] New feature
- [ ] Refactor
- [ ] Documentation
- [ ] Security hardening
- [ ] Tests only

## Checklist

- [ ] I ran `cargo fmt --all -- --check`.
- [ ] I ran `cargo clippy -j 1 --workspace --all-targets -- -D warnings`.
- [ ] I ran `cargo test -j 1 --workspace -- --test-threads=1`.
- [ ] I added or updated tests for the behavior change.
- [ ] I updated documentation for CLI, configuration, events, schedules, wake
      delivery, memory, triage, hygiene, or IPC changes.
- [ ] I did not include secrets, credentials, private keys, or private data.
- [ ] I reviewed the change for shell execution, path traversal, IPC
      authorization, and trust-boundary impact.
- [ ] I kept harness tools and credentials outside the kernel boundary.

## Related issues

Closes #

## Notes for reviewers

Trade-offs, migration notes, or platform-specific behavior.
