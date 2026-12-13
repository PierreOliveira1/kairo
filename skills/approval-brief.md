---
description: Prepare objective context when an action requires human approval
---

# Approval Brief

When `kairo exec --agent <id> -- <tool> <args...>` returns
`STATUS=APPROVAL_PENDING` (exit 75), stop and build a short brief:

- **Context:** the run's goal and why the action is necessary.
- **Impact:** what changes if the action runs, including cost and reach.
- **Exact command:** the tool, arguments, and scope, with no implicit shell.
- **Rollback:** how to undo or contain the effect if something goes wrong.

Do not retry the action or try to work around the guard while approval is
pending. Record the approval id and this brief, then finish with
`kairo run finish --agent <id> --status waiting --summary "<brief>"`. The
operator decides with `kairo approvals approve <id>` or
`kairo approvals reject <id> --reason "<reason>"`.
