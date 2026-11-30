# Setup: workspace secrets for the daily fund-price run

The scheduled run (08:00 Europe/Paris) executes as the deployment, not as a user. The built-in
`gmail` and `github_app` connectors are OAuth2-only and hold **user** credentials only, so the
workflow delivers through direct REST API calls using **workspace secrets** bound to the
`fund-price-tracker-worker` deployment as environment variables.

Never paste secret values into chat, tickets or code — create them in Studio only.

## 1. Google: client OAuth + refresh token for the Gmail API

1. [console.cloud.google.com](https://console.cloud.google.com/) → create a project → enable the **Gmail API**.
2. **APIs & Services → OAuth consent screen**: app type External, add scope `https://www.googleapis.com/auth/gmail.send`, add `thierry.dubernet@gmail.com` as a test user (or publish the app).
3. **Credentials → Create credentials → OAuth client ID**, type **Desktop app** → note the `client_id` / `client_secret`.
4. Run the consent flow once (e.g. a tiny local script or the OAuth 2.0 Playground) with
   `access_type=offline&prompt=consent&scope=https://www.googleapis.com/auth/gmail.send`
   signed in as `thierry.dubernet@gmail.com` → copy the **`refresh_token`**.

## 2. GitHub: a PAT with write access to the repo

[github.com → Settings → Developer settings → Personal access tokens](https://github.com/settings/tokens) →
Fine-grained token, repository `thierrydubernet-max/fund-price-tracker`, permission **Contents: Read and write** → copy the token.

## 3. Mistral Studio → Secrets (workspace)

[console.mistral.ai/secrets](https://console.mistral.ai/secrets) → create these four secrets in the
same workspace as the deployment (names are what matter; values stay in Studio):

| Secret name          | Bound env var          | Content                          |
|----------------------|------------------------|----------------------------------|
| `gmail_client_id`    | `GMAIL_CLIENT_ID`      | Google OAuth client_id           |
| `gmail_client_secret`| `GMAIL_CLIENT_SECRET`  | Google OAuth client_secret       |
| `gmail_refresh_token`| `GMAIL_REFRESH_TOKEN`  | Google refresh token (gmail.send)|
| `github_pat`         | `GITHUB_PAT`           | GitHub fine-grained PAT          |

Then bind them to the `fund-price-tracker-worker` deployment (Studio → Deployments →
fund-price-tracker-worker → Settings → secrets bindings), or via the deploy API with
`secrets=[{"secret_name": ..., "env_var_name": ...}, ...]`. Changing a secret's value does not
restart the worker: redeploy/restart to pick up a new value.

## What the workflow does with them

- `send-price-email-api`: exchanges `GMAIL_REFRESH_TOKEN` for an access token at
  `oauth2.googleapis.com/token`, then sends the daily price e-mail via
  `gmail.googleapis.com/gmail/v1/users/me/messages/send` to `email_to`.
- `record-price-github`: appends one CSV row to `prices.csv` (branch `main`) in
  `thierrydubernet-max/fund-price-tracker` via the GitHub contents API with `GITHUB_PAT`.

If a secret is missing, the run still succeeds: the price is extracted and stored in the
execution result, and the corresponding `email_error` / `github_error` field explains what is
missing.
