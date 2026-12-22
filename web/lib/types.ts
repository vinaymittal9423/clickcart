export type Cell = string | number | boolean | null;
export type Table = { title: string; columns: string[]; rows: Cell[][] };
export type Status = 'waiting' | 'running' | 'done' | 'failed' | 'skipped';

/** One station on the belt. Live runs and replays are both turned into this shape. */
export type Station = {
  key: string;
  label: string;
  tool: string;
  status: Status;
  durationMs: number | null;
  attempts: number;
  errors: { error: string; message: string }[];
  metrics: Record<string, Cell>;
  table: Table | null;
  log: string[];
  note?: string;
  explain?: string;
  code?: string;
};

export type LiveState = {
  name: string; status: 'running' | 'done' | 'failed'; attempts: number; duration_ms: number | null;
  errors: { error: string; message: string }[]; metrics: Record<string, Cell>; table: Table | null;
};
export type LiveRun = {
  run_id: string; scenario: string; error: string | null; states: LiveState[];
  status: 'RUNNING' | 'SUCCEEDED' | 'FAILED' | 'TIMED_OUT' | 'ABORTED';
};
export type Answer = { sql: string; table: Table; took_ms: number | null; scanned_bytes: number | null };

export type Recording = {
  id: string; recorded_at: string; environment: string; commit: string | null; commands: string[]; duration_ms: number;
  steps: {
    id: string; label: string; tool: string; start_ms: number; end_ms: number; status: 'done' | 'skipped'; note?: string;
    metrics: Record<string, Cell>; table: Table | null; log: { at_ms: number; text: string }[];
  }[];
};
export type RecordingInfo = { id: string; recordedAt: string };
