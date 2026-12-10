---
name: pr-review
description: "Required process for reviewing pull requests, diffs, or proposed changes in mssql-jdbc. Use this when asked to review a PR, review code changes, check a diff for issues, or re-review after updates."
---

# Pull Request Review — mssql-jdbc

This skill applies the repository's own review policy. Use it even when another review skill or agent is also active; this repository's rules take precedence for mssql-jdbc PRs.

## Required Reading

Before forming any findings, read these files in full. They are not loaded automatically.

1. [`review-process.md`](../../../review-process.md) — reviewer responsibilities and backwards-compatibility rules.
2. [`.github/prompts/code-review.prompt.md`](../../prompts/code-review.prompt.md) — the structured review checklist (architecture, code quality, security, tests, API, compatibility, performance, documentation).
3. [`Coding_Guidelines.md`](../../../Coding_Guidelines.md) and [`coding-best-practices.md`](../../../coding-best-practices.md) — when the PR changes Java code.

## Process

1. Read the full PR description and linked issues. Flag a missing or inaccurate self-contained problem summary.
2. Review the full diff against the base branch. Read surrounding code when correctness depends on context.
3. Walk every applicable section of the `code-review.prompt.md` checklist. Skip sections that don't apply rather than padding the review.
4. Check CI results. Determine whether failures are caused by the PR before citing them.
5. Present the review to the requester before posting to GitHub, unless they asked you to post directly.

## Rules That Commonly Change Review Outcomes

These come from `review-process.md`. Apply them when classifying findings:

- **Review the changes, not the design.** Raise alternative designs or cross-driver alignment as discussion items for the author and team, not as blockers.
- **Breaking changes:** an opt-out (connection property or similar) is required only for **non-security** breaking changes. Security fixes may break behavior without an opt-out, but still need documentation and a clear migration path.
- **Existing integration tests:** ask whether the change would force updates to existing integration tests, including tests gated on external setup (HGS, Kerberos, fedAuth, and similar). Changes to those paths need evidence they were run, or a documented rationale.
- **Demand tests.** If appropriate tests are missing, request them; when testing isn't feasible, require a documented rationale.
- **Instrumentation.** New or changed behavior that will need support diagnosis should have guarded logging (no sensitive data).
- **In-code comments** must explain *why* a non-obvious solution exists; PR comments are not a substitute.
- **Note partial reviews.** If you reviewed only part of the change, say so in the review.
- **Never rubber-stamp.** Verify claims against the code.

## Output

Follow the summary format in section 10 of `code-review.prompt.md`. For each finding tied to a line, give the `file:line` and a concrete fix or focused code snippet so it can be posted as an inline comment.
