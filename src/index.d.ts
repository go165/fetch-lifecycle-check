export type FetchTerminalKind = 'finished' | 'peer-closed' | 'source-error' | 'fixture-closed';

export interface FetchTerminalOutcome {
  readonly kind: FetchTerminalKind;
  readonly bytesWritten: number;
}

export interface FetchExchange {
  readonly url: string;
  readonly requested: Promise<boolean>;
  readonly terminal: Promise<FetchTerminalOutcome>;
  start(): void;
  write(chunk: string | Uint8Array): Promise<void>;
  end(): Promise<FetchTerminalOutcome>;
  fail(): Promise<FetchTerminalOutcome>;
}

export interface FetchFixture {
  readonly origin: string;
  stream(): FetchExchange;
  close(): Promise<void>;
}

export function createFetchFixture(): Promise<FetchFixture>;
