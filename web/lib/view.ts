import { LIVE_ORDER, STATES, STEPS } from './scenarios';
import type { LiveRun, Recording, Station } from './types';

const empty = { durationMs: null, attempts: 1, errors: [], metrics: {}, table: null, log: [] };

export function liveStations(run: LiveRun | null): Station[] {
  const found = new Map(run?.states.map((s) => [s.name, s]));
  const stopped = found.has('StopRun');
  return LIVE_ORDER.map((name) => {
    const state = found.get(name);
    const info = STATES[name];
    if (!state) {
      return { ...empty, key: name, ...info, status: run && run.status !== 'RUNNING' ? 'skipped' : 'waiting' };
    }
    return {
      ...empty, key: name, ...info,
      status: name === 'EnoughGoodRows' && stopped ? 'failed' : state.status,
      durationMs: state.duration_ms, attempts: state.attempts || 1, errors: state.errors,
      metrics: state.metrics, table: state.table,
      note: name === 'EnoughGoodRows' && stopped ? run?.error ?? undefined : undefined,
    };
  });
}

/** What the recorded run looked like after `elapsed` milliseconds. */
export function replayStations(recording: Recording, elapsed: number): Station[] {
  return recording.steps.map((step, i) => {
    const ended = elapsed >= step.end_ms;
    const status = elapsed < step.start_ms ? 'waiting' : ended ? step.status : 'running';
    return {
      ...empty, key: `${step.id}-${i}`, label: step.label, tool: step.tool, status,
      durationMs: ended ? step.end_ms - step.start_ms : null,
      metrics: ended ? step.metrics : {}, table: ended ? step.table : null,
      log: step.log.filter((l) => l.at_ms <= elapsed).map((l) => l.text),
      note: ended ? step.note : undefined, ...STEPS[step.id],
    };
  });
}

export const number = (n: number) => n.toLocaleString('en-IN', { maximumFractionDigits: 2 });
export const seconds = (ms: number) => (ms < 1000 ? `${Math.round(ms)} ms` : `${(ms / 1000).toFixed(1)} s`);
export const day = (iso: string) =>
  new Date(iso).toLocaleDateString('en-GB', { day: 'numeric', month: 'long', year: 'numeric', timeZone: 'UTC' });
export function bytes(n: number) {
  if (n < 1024) return `${n} B`;
  return n < 1024 ** 2 ? `${(n / 1024).toFixed(1)} KB` : `${(n / 1024 ** 2).toFixed(1)} MB`;
}
