import { Component, OnDestroy, OnInit, inject, signal } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { JsonPipe, KeyValuePipe } from '@angular/common';
import { Observable, firstValueFrom } from 'rxjs';
import { ApiResult, ApiService, TxnForm } from './api.service';

interface LogEntry {
  id: number;
  at: string;
  label: string;
  status: number;
  body: any;
  expanded: boolean;
}

/** The L2 "suggested test data" table (section 9.8) in its documented arrival order. */
const SUGGESTED: TxnForm[] = [
  row('TXN-2002', 'REQ-2', 2, 'ACC-201', 'DEBIT', '40'),
  row('TXN-2001', 'REQ-1', 1, 'ACC-201', 'CREDIT', '100'),
  row('TXN-2002', 'REQ-2-DUP', 2, 'ACC-201', 'DEBIT', '40'),
  row('TXN-2003', 'REQ-3', 3, 'ACC-201', 'CREDIT', '25'),
  row('TXN-2004', 'REQ-4', 4, 'ACC-202', 'DEBIT', '-10'),
  row('TXN-2005', 'REQ-5', 5, 'ACC-203', 'CREDIT', '500'),
];

function row(txn: string, key: string, seq: number, acc: string, type: TxnForm['transactionType'], amount: string): TxnForm {
  return {
    transactionId: txn, idempotencyKey: key, sequenceNumber: seq, accountId: acc,
    transactionType: type, amount, currency: 'USD', originalTransactionId: '',
  };
}

@Component({
  selector: 'app-root',
  standalone: true,
  imports: [FormsModule, JsonPipe, KeyValuePipe],
  templateUrl: './app.component.html',
  styleUrl: './app.component.css',
})
export class AppComponent implements OnInit, OnDestroy {
  private readonly api = inject(ApiService);
  private timer?: ReturnType<typeof setInterval>;
  private logSeq = 0;

  form: TxnForm = row('TXN-1', 'REQ-1', 1, 'ACC-1', 'CREDIT', '100');
  token = '';
  faultSpec = 'TXN-2005:FAIL_BEFORE_APPLY*5';
  lookupReceipt: number | null = null;
  autoRefresh = true;

  readonly healthy = signal<boolean | null>(null);
  readonly log = signal<LogEntry[]>([]);
  readonly report = signal<any | null>(null);
  readonly detail = signal<any | null>(null);
  readonly busy = signal(false);

  ngOnInit(): void {
    this.refresh();
    this.timer = setInterval(() => this.autoRefresh && this.refresh(), 2000);
  }

  ngOnDestroy(): void {
    clearInterval(this.timer);
  }

  // ----- transactions

  async send(): Promise<void> {
    await this.submit({ ...this.form }, 'POST /transactions');
  }

  /** Bumps ids/key/sequence so the next send is a new business transaction. */
  next(): void {
    const n = (s: string) => s.replace(/(\d+)(?!.*\d)/, (d) => String(Number(d) + 1));
    this.form = {
      ...this.form,
      transactionId: n(this.form.transactionId),
      idempotencyKey: n(this.form.idempotencyKey),
      sequenceNumber: (this.form.sequenceNumber ?? 0) + 1,
    };
  }

  async runSuggested(): Promise<void> {
    this.busy.set(true);
    for (const t of SUGGESTED) {
      await this.submit(t, `${t.transactionId} / ${t.idempotencyKey}`);
    }
    this.busy.set(false);
  }

  async runTampered(): Promise<void> {
    await this.submit(row('TXN-2001', 'REQ-TAMPERED', 1, 'ACC-201', 'CREDIT', '999'), 'Tampered TXN-2001 (amount 999)');
  }

  async lookup(receipt: number | null): Promise<void> {
    if (receipt == null) return;
    this.lookupReceipt = receipt;
    const r = await firstValueFrom(this.api.transaction(receipt));
    this.detail.set(r.status === 200 ? r.body : { error: r.body?.error ?? 'not found', status: r.status });
  }

  // ----- admin

  async injectFaults(): Promise<void> {
    await this.record('Inject faults', this.api.injectFaults(this.token, this.faultSpec));
  }

  async clearFaults(): Promise<void> {
    await this.record('Clear faults', this.api.clearFaults(this.token));
  }

  async replay(): Promise<void> {
    await this.record('Replay failed', this.api.replayFailed(this.token));
  }

  // ----- helpers

  refresh(): void {
    this.api.health().subscribe((r) => this.healthy.set(r.status === 200));
    this.api.report().subscribe((r) => r.status === 200 && this.report.set(r.body));
    if (this.detail() && this.lookupReceipt != null) {
      this.api.transaction(this.lookupReceipt).subscribe((r) => r.status === 200 && this.detail.set(r.body));
    }
  }

  clearLog(): void {
    this.log.set([]);
  }

  /** Keeps the server's order (status lifecycle) instead of KeyValuePipe's alphabetical sort. */
  keepOrder = (): number => 0;

  money(v: unknown): string {
    return typeof v === 'number' ? v.toFixed(2) : String(v);
  }

  httpClass(status: number): string {
    if (status === 0) return 'http-down';
    if (status < 300) return status === 202 ? 'http-accepted' : 'http-ok';
    if (status === 409 || status === 422) return 'http-warn';
    return 'http-error';
  }

  private async submit(t: TxnForm, label: string): Promise<void> {
    await this.record(label, this.api.submit(t));
  }

  private async record(label: string, call: Observable<ApiResult>): Promise<void> {
    const r = await firstValueFrom(call);
    const entry: LogEntry = {
      id: ++this.logSeq,
      at: new Date().toLocaleTimeString(),
      label,
      status: r.status,
      body: r.body,
      expanded: false,
    };
    this.log.update((l) => [entry, ...l].slice(0, 200));
    this.refresh();
  }
}
