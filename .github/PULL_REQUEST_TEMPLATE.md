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
- [ ] I updated documentation for CLI, configuration, exit codes, or security
      boundary changes.
- [ ] I did not include secrets, credentials, private keys, or vault data.
- [ ] I reviewed the change for shell execution, path traversal, IPC
      authorization, and trust-boundary impact.

## Related issues

Closes #

## Notes for reviewers

Trade-offs, migration notes, or platform-specific behavior.
