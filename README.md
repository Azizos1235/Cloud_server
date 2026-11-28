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

- `SUPERADMIN_USERNAME`
- `SUPERADMIN_PASSWORD`
- `MONGO_URI`
- `MONGO_DB`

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
