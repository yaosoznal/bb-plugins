# My BB setup (fork of bisovka-labs/bb-plugins)

Branch `local/agent-stats-fixes` holds my changes on top of upstream `main`.
Keep upstream in sync: `git fetch origin && git rebase origin/main`, then `git push -f fork local/agent-stats-fixes`.

## Agent Stats (zstd Codex logs, ssh host, price estimates, Pi/Antigravity)

Install on any machine (needs CodexBar CLI, python3, zstd; the ssh host needs python3 + zstd):

    bb plugin install git:https://github.com/yaosoznal/bb-plugins.git@local/agent-stats-fixes --subdirectory agent-stats --yes
    bb plugin config agent-stats set codexbarPath /opt/homebrew/bin/codexbar
    bb plugin config agent-stats set sshHost <host with ~/.codex logs>   # empty = off

Reading it back: `bb agent-stats show --source all --days 90`.
Also set `"cleanupPeriodDays": 3650` in `~/.claude/settings.json`, or Claude Code deletes logs after 30 days.
