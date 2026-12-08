# Setup: workspace secrets for the daily fund-price run

The scheduled run (08:00 Europe/Paris) executes as the deployment, not as a user. The built-in
`gmail` and `github_app` connectors are OAuth2-only and hold **user** credentials only, so the
workflow delivers through direct REST API calls using **workspace secrets** bound to the
`fund-price-tracker-worker` deployment as environment variables.

Never paste secret values into chat, tickets or code — create them in Studio only.

## 1. Google: e-mail credential (two options)

### Option A (recommended, never expires): Gmail app password via SMTP

OAuth refresh tokens issued to an **unverified (Testing)** app are invalidated by Google after
~7 days, which makes the scheduled run fail with `400 invalid_grant` about a week after each
consent. An app password does not expire:

1. On the Google account `thierry.dubernet@gmail.com`: enable **2-Step Verification**
   ([myaccount.google.com/security](https://myaccount.google.com/security)).
2. Then **App passwords** ([myaccount.google.com/apppasswords](https://myaccount.google.com/apppasswords)) →
   app name « fund-price-tracker » → **Create** → copy the 16-character password.
3. Studio → Secrets: create `gmail_app_password` = that password. Optionally also
   `gmail_address` = `thierry.dubernet@gmail.com` (default if unset).
4. Deployment `fund-price-tracker-worker` → Settings → add binding `GMAIL_APP_PASSWORD` →
   `gmail_app_password` (and `GMAIL_ADDRESS` → `gmail_address` if you set it), then **Redeploy**.

The workflow prefers SMTP (`smtp.gmail.com:587`, STARTTLS) when `GMAIL_APP_PASSWORD` is set.

### Option B (temporary): OAuth client + refresh token for the Gmail REST API

1. [console.cloud.google.com](https://console.cloud.google.com/) → create a project → enable the **Gmail API**.
2. **APIs & Services → OAuth consent screen**: app type External, add scope `https://www.googleapis.com/auth/gmail.send`, add `thierry.dubernet@gmail.com` as a test user (or publish the app).
3. **Credentials → Create credentials → OAuth client ID**, type **Desktop app** → note the `client_id` / `client_secret`.
4. Run the consent flow once (e.g. a tiny local script or the OAuth 2.0 Playground) with
   `access_type=offline&prompt=consent&scope=https://www.googleapis.com/auth/gmail.send`
   signed in as `thierry.dubernet@gmail.com` → copy the **`refresh_token`**.

## 2. GitHub: a PAT with write access to the repo

(unchanged — the CSV history on GitHub keeps working as before)

[github.com → Settings → Developer settings → Personal access tokens](https://github.com/settings/tokens) →
Fine-grained token, repository `thierrydubernet-max/fund-price-tracker`, permission **Contents: Read and write** → copy the token.

## 3. Mistral Studio → Secrets (workspace)

[console.mistral.ai/secrets](https://console.mistral.ai/secrets) → create these secrets in the
same workspace as the deployment (names are what matter; values stay in Studio):

| Secret name          | Bound env var          | Content                                   |
|----------------------|------------------------|-------------------------------------------|
| `gmail_app_password` | `GMAIL_APP_PASSWORD`   | Gmail app password (Option A, preferred)  |
| `gmail_client_id`    | `GMAIL_CLIENT_ID`      | Google OAuth client_id (Option B)         |
| `gmail_client_secret`| `GMAIL_CLIENT_SECRET`  | Google OAuth client_secret (Option B)     |
| `gmail_refresh_token`| `GMAIL_REFRESH_TOKEN`  | Google refresh token (Option B, ~7-day TTL)|
| `github_pat`         | `GITHUB_PAT`           | GitHub fine-grained PAT                   |

Then bind them to the `fund-price-tracker-worker` deployment (Studio → Deployments →
fund-price-tracker-worker → Settings → secrets bindings), or via the deploy API with
`secrets=[{"secret_name": ..., "env_var_name": ...}, ...]`. Changing a secret's value does not
restart the worker: redeploy/restart to pick up a new value.

## What the workflow does with them

- `send-price-email-api`: sends the daily price e-mail to `email_to`, via SMTP with
  `GMAIL_APP_PASSWORD` when set (preferred), otherwise via the Gmail REST API by exchanging
  `GMAIL_REFRESH_TOKEN` at `oauth2.googleapis.com/token` and calling
  `gmail.googleapis.com/gmail/v1/users/me/messages/send`.
- `record-price-github`: appends one CSV row to `prices.csv` (branch `main`) in
  `thierrydubernet-max/fund-price-tracker` via the GitHub contents API with `GITHUB_PAT`.

If a secret is missing, the run still succeeds: the price is extracted and stored in the
execution result, and the corresponding `email_error` / `github_error` field explains what is
missing.
