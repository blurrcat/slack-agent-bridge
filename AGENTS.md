## Worker workflow

For a task assigned as a prompt or GitHub issue:

1. Create a separate `git worktree` on a task branch and run `$implement` there. Leave the main checkout untouched.
2. Verify the change, including an end-to-end check in Slack test channel `C0CMEJCNUR3`. Report any verification you could not complete.
3. Open a GitHub pull request and post its link and verification results in the Session Thread. Wait for explicit human approval of that PR.
4. After human approval, merge the PR, deploy the merged change using the [README deployment procedure](README.md#deploy-separately-from-your-dev-checkout), and report the deployment result in the Session Thread.

## Agent skills

### Issue tracker

Track specs and tickets in GitHub Issues. See `docs/agents/issue-tracker.md` for `gh` workflows and dependencies.

### Triage labels

Use `docs/agents/triage-labels.md` when assigning a triage role to an issue.

### Domain docs

This is a single-context repo. Before exploring the domain or revisiting a design decision, follow `docs/agents/domain.md`.
