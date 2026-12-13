---
description: Consolidate duplicate memories, flag contradictions, and expire stale items
---

# Memory Hygiene

Review the recent memories of the agent and its entities.

- **Duplicates:** merge equivalent items into one clear, objective memory.
- **Contradictions:** keep the most recent confirmed version and flag the
  conflict; do not invent consensus.
- **Stale items:** archive facts that no longer hold, preserving relevant
  history.
- **Secrets:** never store credentials, tokens, or sensitive data.

Prefer a few durable memories over a noisy history. Only archive ids from the
provided list, and only when replacing them with a merged memory or removing a
stale or unsafe item. Never merge an entity memory into a global one.

## Output contract

Respond with strict JSON only, without prose or code fences:

`{"archive_ids":["mem_..."],"merged":[{"entity_id":"<id or null>","kind":"fact|preference|decision|lesson","content":"..."}],"summary":"..."}`

- `merged` holds at most 20 items; larger batches are rejected as a whole.
- Each `merged.entity_id` must belong to an archived memory; use `null` only
  when every archived memory is global.
- Memory hygiene runs as an operator command (`kairo hygiene run --agent <id>`);
  an agent session never triggers it on its own.
