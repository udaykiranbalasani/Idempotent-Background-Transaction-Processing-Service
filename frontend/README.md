# Test Console (Angular)

A small Angular 19 single-page app for exercising the REST API by hand, instead of using Postman or curl.
It is a **testing aid only**. The service itself has no dependency on it.

## Run

Requires Node 18.19+ / 20.11+ / 22. Run two terminals from the repo root:

```powershell
# 1. backend (port 8080)
cd backend
mvn clean package  # first time only
$env:TXN_ADMIN_TOKEN="demo-token-1234567890abcd"
java -jar target/txn-processor.jar --serve

# 2. UI (port 4200, opens the browser)
cd frontend
npm install        # first time only
npm start
```

`npm start` runs `ng serve` with [proxy.conf.json](proxy.conf.json). Requests to `/transactions`, `/report`,
`/health` and `/admin` are forwarded to `http://127.0.0.1:8080`, so the backend needs no CORS setup.

## What you can do

| Panel | Use |
|---|---|
| **Submit transaction** | Send any request. **Send again** re-sends the same key (expect `200 DUPLICATE`). **Next ids** moves to a new transaction. |
| **Scenarios** | **Run suggested test data** sends the six rows of the problem statement in order. **Send tampered** gives `409 IDEMPOTENCY_CONFLICT`. Use a freshly started server. |
| **Admin** | Paste the admin token, then inject/clear simulated faults and replay failed records. |
| **Activity log** | Every request with its HTTP code and status. Click a row for the full JSON, or the `#receipt` to look it up. |
| **Lookup request** | Status, attempts, error and the full status history of one receipt. |
| **Report** | Auto-refreshing counts by status, failure reasons, reconciliation, sequence gaps, balances and all records (click a row for details). |

### Suggested walkthroughs
1. **Out of order:** send sequence 2 first and watch it sit as `PENDING`. Send sequence 1 and both get processed.
2. **Retry without double posting:** run the suggested data. TXN-2005 shows 2 attempts, 1 ledger entry and "idempotent ledger hits 1".
3. **Retry exhaustion and recovery:** in Admin, inject `TXN-9:FAIL_AFTER_APPLY*5`, then send TXN-9 (next sequence). It ends `FAILED / RETRY_EXHAUSTED` and Reconciliation shows a warning. Click **Clear faults** and then **Replay failed**: it becomes `PROCESSED` and the warning disappears.
