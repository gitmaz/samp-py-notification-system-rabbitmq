# samp-py-notification-system-rabbitmq

Python equivalent of `maz/nodejs/samp-node-notification-system-rabbitmq`.

## Run (API + background worker in one process)
```powershell
cd maz\python\samp-py-notification-system-rabbitmq
python -m venv .venv
.\.venv\Scripts\pip install -r requirements.txt
$env:RABBITMQ_URL="amqp://guest:guest@localhost:5672/"; .\.venv\Scripts\python -m app.main
```

## Run worker separately (optional)
```powershell
.\.venv\Scripts\python -m app.worker
```

## Endpoints
- `GET /health`
- `POST /api/v1/notifications`

## Env
- `PORT` (default `3000`)
- `RABBITMQ_URL` (required for real queue)
- `MAX_RETRIES` (default `5`)
- `DEMO_ALWAYS_FAIL` (`true` to force retry/DLQ)
