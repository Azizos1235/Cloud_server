# MI Fast API

Canonical backend for the real admin app and standalone superadmin app.

## Local run

```powershell
Set-Location C:\Users\aziza\Desktop\MI_fast_API
py -3.14 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env
python -m uvicorn app.main:app --host 0.0.0.0 --port 8000 --reload
```

Required environment placeholders:

- `AMQP_URL`
- `MONGO_URI`
- `MONGO_DB`
- `JWT_SECRET`
- `SUPERADMIN_USERNAME`
- `SUPERADMIN_PASSWORD`
- Optional: `SUPERADMIN_RESET_PASSWORD` (default `false`)
- Legacy fallback aliases: `SUPERUSER_EMAIL`, `SUPERUSER_PASSWORD`

On startup, the backend creates the configured superadmin if the normalized
username is not already present. The account is stored without an email address.
Legacy `SUPERUSER_EMAIL` and `SUPERUSER_PASSWORD` values are fallbacks only when
their matching new variable is blank. Existing account passwords are not changed
unless `SUPERADMIN_RESET_PASSWORD=true`.

### Render setup

In the MI_fast_API Render service environment, add:

- `MONGO_URI` — the MongoDB connection string for the application database.
- `MONGO_DB` — the database name used by this service.
- `JWT_SECRET` — a long, unique random signing secret.
- `AMQP_URL` — the RabbitMQ URL required by application settings.
- `SUPERADMIN_USERNAME` — the desired login name (at least 3 characters, no spaces).
- `SUPERADMIN_PASSWORD` — a temporary password of at least 12 characters.

The account is created on the next deploy/startup. Its first successful login
returns `must_change_password=true` and the superadmin app requires a password
change. After confirming the account was created, remove `SUPERADMIN_PASSWORD`
from Render and redeploy. The existing account remains available and startup
will not overwrite its password.

For an intentional password reset, temporarily set
`SUPERADMIN_RESET_PASSWORD=true` and `SUPERADMIN_PASSWORD` to a new value, deploy
once, then remove both settings and redeploy. Startup logs a warning while reset
is enabled; leaving it enabled will reset the password on every startup.

Legacy deployments may use `SUPERUSER_EMAIL` and `SUPERUSER_PASSWORD`; each is
used only when its corresponding `SUPERADMIN_*` setting is blank. The email value
is treated as the bootstrap username and is not stored as an email field.

On startup, legacy `superuser` role records are migrated to `superadmin`.

## Unified contract

| Area | Contract |
|---|---|
| Login | `POST /auth/admin/login {email,password}` supports admin and superadmin; `POST /auth/login {username,password}` supports superadmin |
| Alias | `POST /auth/superuser/login {email,password}` is a backward-compatible superadmin login |
| Session | Both login paths return `{token,user}` with `user.role` and `user.must_change_password` |
| Admin provisioning | `POST /admins` and `POST /admins/{id}/resend` return `{admin,email_sent,accept_url?}` |
| Requests | `{id,type,name,email,phone,message,status,created_at,admin_id?}` with `type=signup|renewal` and `status=pending|approved|rejected` |
| Stats | `GET /superuser/admins` returns `eleveurs_count` and `cows_count` per admin |
| Subscription | `/subscription/me` returns `expires_at,status,days_left` |

Superadmin routes require `role=superadmin`. Admin tenant routes require admin
role and reject superadmin tokens. Deleted account tokens are rejected.
