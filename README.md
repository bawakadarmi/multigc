# GC Forwarder panel - multi-account (Railway)

One web panel, several Instagram accounts. Each account has its own
connection, message, targets, delay, log and Start/Stop, and runs
independently of the others.

## Deploy on Railway
1. Push this folder to a GitHub repo, then Railway -> New Project -> Deploy from repo.
2. In **Variables** add:
   - `PANEL_PASSWORD`  (required - the panel login; use a long one)
   - `SECRET_KEY`      (recommended - any long random string)
   - `IG_SESSIONIDS`   (optional - comma-separated sessionids, auto-added after restarts)
   - `MAX_ACCOUNTS`    (optional - default 10)
3. Settings -> Networking -> Generate Domain, then open it and log in.

## Notes
- Keep it at **one worker** (the Procfile does). Accounts and jobs live in memory.
- A restart/redeploy stops all jobs and forgets accounts added in the panel
  (accounts in `IG_SESSIONIDS` come back automatically).
- Sessionids are kept in memory only and never written to disk.
- A job auto-stops after 5 failed sends in a row, so a restricted account
  isn't hammered.
- Anyone with `PANEL_PASSWORD` controls every connected account.
