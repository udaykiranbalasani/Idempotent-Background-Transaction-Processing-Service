import { Injectable, inject } from '@angular/core';
import { HttpClient, HttpErrorResponse, HttpHeaders } from '@angular/common/http';
import { Observable, catchError, map, of } from 'rxjs';

/** Every call resolves (never errors) to the HTTP status + body, so the UI can show 4xx responses as results. */
export interface ApiResult {
  status: number;
  body: any;
}

export interface TxnForm {
  transactionId: string;
  idempotencyKey: string;
  sequenceNumber: number | null;
  accountId: string;
  transactionType: 'CREDIT' | 'DEBIT' | 'REVERSAL';
  amount: string;
  currency: string;
  originalTransactionId: string;
}

/**
 * Thin client for the Java REST API. Paths are relative: in dev, `ng serve` proxies them to
 * http://127.0.0.1:8080 (see proxy.conf.json), so the backend needs no CORS configuration.
 */
@Injectable({ providedIn: 'root' })
export class ApiService {
  private readonly http = inject(HttpClient);

  submit(t: TxnForm): Observable<ApiResult> {
    const body: Record<string, unknown> = {
      transactionId: t.transactionId,
      sequenceNumber: t.sequenceNumber,
      accountId: t.accountId,
      transactionType: t.transactionType,
      amount: t.amount === '' ? null : Number(t.amount),
      currency: t.currency,
    };
    if (t.transactionType === 'REVERSAL') {
      body['originalTransactionId'] = t.originalTransactionId;
    }
    let headers = new HttpHeaders({ 'Content-Type': 'application/json' });
    if (t.idempotencyKey) {
      headers = headers.set('Idempotency-Key', t.idempotencyKey);
    }
    return this.call('POST', '/transactions', body, headers);
  }

  transaction(receipt: number): Observable<ApiResult> {
    return this.call('GET', `/transactions/${receipt}`);
  }

  report(): Observable<ApiResult> {
    return this.call('GET', '/report');
  }

  health(): Observable<ApiResult> {
    return this.call('GET', '/health');
  }

  replayFailed(token: string): Observable<ApiResult> {
    return this.call('POST', '/admin/replay-failed', null, this.admin(token));
  }

  injectFaults(token: string, spec: string): Observable<ApiResult> {
    return this.call('POST', '/admin/faults', { spec }, this.admin(token).set('Content-Type', 'application/json'));
  }

  clearFaults(token: string): Observable<ApiResult> {
    return this.call('DELETE', '/admin/faults', null, this.admin(token));
  }

  private admin(token: string): HttpHeaders {
    return new HttpHeaders({ Authorization: `Bearer ${token}` });
  }

  private call(method: string, url: string, body: unknown = null, headers?: HttpHeaders): Observable<ApiResult> {
    return this.http.request(method, url, { body, headers, observe: 'response' }).pipe(
      map((r) => ({ status: r.status, body: r.body }) as ApiResult),
      catchError((e: HttpErrorResponse) =>
        of({
          status: e.status,
          body: e.status === 0 || typeof e.error !== 'object' || e.error === null
            ? { error: 'API not reachable. Start it from backend/: java -jar target/txn-processor.jar --serve' }
            : e.error,
        }),
      ),
    );
  }
}
