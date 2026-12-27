# Configuration: Environment Variables, API Key and Email Alerts

Everything the stack needs in `.env` before the first start. Back to the [README](../README.md).

## Environment Variables (`.env.example`)

Copy `.env.example` to `.env` and fill in real values - `.env` is git-ignored so your secrets stay local. The sections below walk through where to get the TomTom key and SMTP credentials that go here.

```bash
# ── PostgreSQL ───────────────────────────────────────────────
PG_USER=airflow
PG_PASSWORD=change_me_strong_password
PG_DB=airflow_db
SUPERSET_DB=superset_db

# ── TomTom Traffic API ──────────────────────────────────────
TOMTOM_API_KEY=your_tomtom_key

# ── Airflow Admin ────────────────────────────────────────────
AIRFLOW_ADMIN_USERNAME=admin
AIRFLOW_ADMIN_PASSWORD=change_me_strong_password
AIRFLOW_ADMIN_FIRSTNAME=Admin
AIRFLOW_ADMIN_LASTNAME=User
AIRFLOW_ADMIN_EMAIL=admin@example.com
AIRFLOW__CORE__FERNET_KEY=generate_a_fernet_key
AIRFLOW__WEBSERVER__SECRET_KEY=generate_a_random_secret_key

# ── Superset Admin ───────────────────────────────────────────
SUPERSET_SECRET_KEY=generate_a_random_secret_key
SUPERSET_ADMIN_USERNAME=admin
SUPERSET_ADMIN_PASSWORD=change_me_strong_password
SUPERSET_ADMIN_FIRSTNAME=Admin
SUPERSET_ADMIN_LASTNAME=User
SUPERSET_ADMIN_EMAIL=admin@example.com

# ── Email / SMTP ─────────────────────────────────────────────
AIRFLOW__SMTP__SMTP_HOST=smtp.gmail.com
AIRFLOW__SMTP__SMTP_PORT=587
AIRFLOW__SMTP__SMTP_STARTTLS=True
AIRFLOW__SMTP__SMTP_SSL=False
AIRFLOW__SMTP__SMTP_USER=your_gmail@gmail.com
AIRFLOW__SMTP__SMTP_PASSWORD=your_16_char_app_password
AIRFLOW__SMTP__SMTP_MAIL_FROM=your_gmail@gmail.com

# Address that receives the incident alert emails
ALERT_EMAIL=you@example.com
```

`SUPERSET_SECRET_KEY` and `AIRFLOW__WEBSERVER__SECRET_KEY` can each be generated with:

```bash
openssl rand -base64 42
```

`AIRFLOW__CORE__FERNET_KEY` must be 32 url-safe base64-encoded bytes:

```bash
openssl rand -base64 32 | tr '+/' '-_'
```

---

## Getting a TomTom API Key

The pipeline pulls traffic flow and incident data from the TomTom Traffic API, so you'll need a free API key before running anything.

1. **Create an account** - go to [developer.tomtom.com](https://developer.tomtom.com) and sign up (or sign in) for the TomTom Developer Portal.
2. **Create an app/project** - from your dashboard, click **My Apps** → **Add new app**, give it a name (e.g. `smart-city-traffic-etl`).
3. **Enable the required APIs** — for this project you need the **Traffic Flow API** and **Traffic Incidents API** enabled for the app.
4. **Copy your API key** — TomTom generates a key automatically when the app is created; copy it from the app's detail page.
5. **Check the free-tier quota** - the free plan gives a limited number of daily requests, which is enough for development but worth monitoring if you widen the grid sampling or add more cities.
6. **Add the key to your environment** - paste it into `TOMTOM_API_KEY` in your `.env` file (see above).

---

## Configuring Email (SMTP) Alerts

Airflow sends incident alert emails (accidents, road closures) through SMTP. The example configuration uses Gmail with an **App Password**, since Gmail no longer accepts plain account passwords for SMTP login.

1. **Enable 2-Step Verification** on the Google account you want to send from: [myaccount.google.com/security](https://myaccount.google.com/security) → **2-Step Verification** → turn it on.
2. **Generate an App Password**:
   - Go to [myaccount.google.com/apppasswords](https://myaccount.google.com/apppasswords).
   - Choose **Mail** as the app (or "Other" and name it `airflow-smtp`).
   - Google generates a 16-character password — copy it (no spaces needed, but it's fine either way).
3. **Fill in the SMTP block of your `.env`**:
   - `AIRFLOW__SMTP__SMTP_HOST=smtp.gmail.com`
   - `AIRFLOW__SMTP__SMTP_PORT=587`
   - `AIRFLOW__SMTP__SMTP_STARTTLS=True`
   - `AIRFLOW__SMTP__SMTP_SSL=False`
   - `AIRFLOW__SMTP__SMTP_USER=<your Gmail address>`
   - `AIRFLOW__SMTP__SMTP_PASSWORD=<the 16-character App Password>`
   - `AIRFLOW__SMTP__SMTP_MAIL_FROM=<your Gmail address>`
4. **Set the alert recipient** — put the address that should receive incident alerts in `ALERT_EMAIL` in your `.env`.
5. **Verify delivery after starting the stack** - once the pipeline is running ([how to start it](../README.md#setup--running-locally)), trigger the incident DAG manually from the Airflow UI (or wait for a real incident) and confirm the alert email arrives. If it fails, check the Airflow task logs for an SMTP auth error, which almost always means the App Password wasn't generated correctly or 2-Step Verification isn't enabled.

> Using a provider other than Gmail? Swap `SMTP_HOST`/`SMTP_PORT` for your provider's values (e.g. Outlook: `smtp.office365.com:587`) and use that provider's regular or app-specific password.
