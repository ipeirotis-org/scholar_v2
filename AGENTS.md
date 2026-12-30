# Agent Instructions

See `CLAUDE.md` for full repository architecture, testing commands, BigQuery/Firestore conventions, and GCP setup.

## Pull Request Review & Merge Workflow (Codex)

1. Always work on a feature branch and open a pull request targeting `main` (never push directly to `main`).
2. After opening or pushing commits to a PR, monitor the PR until CI checks pass and Codex (`chatgpt-codex-connector[bot]`) gives a 👍 reaction:
   - 👀 means Codex is still reviewing.
   - If Codex leaves review comments, address every finding, push fixes, and **reply directly to all Codex comments** on the PR explaining how each comment was addressed (or why no change was needed).
   - Continue monitoring after pushing follow-up commits until Codex gives a 👍 reaction on the PR with no unresolved comments.
3. Once CI checks are green, all Codex comments have been replied to and addressed, and Codex has given 👍, merge the PR (squash merge and delete the branch).
