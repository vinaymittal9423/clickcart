'use client';

import { useCallback, useEffect, useRef, useState } from 'react';
import { LIVE, QUESTIONS, REPLAYS } from '@/lib/scenarios';
import type { Answer, LiveRun, Recording, RecordingInfo } from '@/lib/types';
import { bytes, day, liveStations, number, replayStations, seconds } from '@/lib/view';
import { Belt } from './Belt';
import { DataTable } from './DataTable';
import { Docket } from './Docket';

type Active =
  | { kind: 'live'; scenario: string; run: LiveRun | null }
  | { kind: 'replay'; recording: Recording; elapsed: number };

const PLAY_MS = 14000;

async function request<T>(url: string, body?: object): Promise<T> {
  const response = await fetch(url, body && {
    method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body),
  });
  const data = await response.json().catch(() => ({ message: 'The site did not answer. Check your connection and try again.' }));
  if (!response.ok) throw new Error(data.message);
  return data;
}

function outcome(run: LiveRun | null): string {
  if (!run) return 'Starting the run on AWS.';
  if (run.status === 'RUNNING') {
    const waiting = run.states.at(-1);
    return waiting?.errors.length ? 'A lookup failed. Step Functions is waiting before it tries again.' : 'Running on AWS now.';
  }
  const checks = run.states.find((s) => s.name === 'Validate')?.metrics ?? {};
  const good = number(Number(checks['orders accepted'] ?? 0));
  const bad = Number(checks['orders rejected'] ?? 0);
  if (run.status === 'SUCCEEDED') {
    const retried = run.states.some((s) => s.errors.length);
    return `${retried ? 'It recovered by itself. ' : ''}${good} orders published${bad ? `, ${number(bad)} set aside with a reason` : ''}.`;
  }
  return run.states.some((s) => s.name === 'StopRun')
    ? `Stopped on purpose: ${number(bad)} bad rows out of ${number(bad + Number(checks['orders accepted'] ?? 0))}. Nothing was published.`
    : 'The run failed. Select the stopped step to see why.';
}

export function Console({ mode, recordings }: { mode: 'aws' | 'local' | 'off'; recordings: RecordingInfo[] }) {
  const [active, setActive] = useState<Active | null>(null);
  const [selected, setSelected] = useState<string | null>(null);
  const [problem, setProblem] = useState<string | null>(null);
  const [answer, setAnswer] = useState<Answer | null>(null);
  const [asking, setAsking] = useState<string | null>(null);
  const ticket = useRef(0); // goes up with every click, so results from an earlier run are ignored
  const stage = useRef<HTMLDivElement>(null);

  const begin = useCallback((next: Active | null) => {
    setActive(next); setSelected(null); setProblem(null); setAnswer(null); setAsking(null);
    return ++ticket.current;
  }, []);

  useEffect(() => () => { ticket.current++; }, []);

  function reveal() {
    const calm = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
    requestAnimationFrame(() => stage.current?.scrollIntoView({ behavior: calm ? 'auto' : 'smooth', block: 'nearest' }));
  }

  async function runLive(scenario: string) {
    const mine = begin({ kind: 'live', scenario, run: null });
    reveal();
    try {
      const { run_id } = await request<{ run_id: string }>('/api/runs', { scenario });
      let misses = 0;
      while (ticket.current === mine) {
        await new Promise((r) => setTimeout(r, 1200));
        try {
          const run = await request<LiveRun>(`/api/runs/${run_id}`);
          misses = 0;
          if (ticket.current !== mine) return;
          setActive({ kind: 'live', scenario, run });
          if (run.status !== 'RUNNING') return;
        } catch (error) {
          if (++misses > 3) throw error; // one lost poll is not a failed run
        }
      }
    } catch (error) {
      if (ticket.current !== mine) return;
      setActive(null);
      setProblem((error as Error).message);
    }
  }

  async function play(id: string) {
    const mine = begin(null);
    try {
      const recording = await request<Recording>(`/recordings/${id}.json`);
      if (ticket.current !== mine) return;
      const speed = Math.max(1, recording.duration_ms / PLAY_MS);
      const start = performance.now();
      setActive({ kind: 'replay', recording, elapsed: 0 });
      reveal();
      const timer = setInterval(() => {
        if (ticket.current !== mine) return clearInterval(timer);
        const elapsed = Math.min((performance.now() - start) * speed, recording.duration_ms);
        setActive({ kind: 'replay', recording, elapsed });
        if (elapsed >= recording.duration_ms) clearInterval(timer);
      }, 100);
    } catch (error) {
      if (ticket.current === mine) setProblem((error as Error).message);
    }
  }

  function skipToEnd() {
    if (active?.kind !== 'replay') return;
    ticket.current++;
    setActive({ ...active, elapsed: active.recording.duration_ms });
  }

  async function ask(runId: string, question: string) {
    const mine = ticket.current;
    setAsking(question); setProblem(null);
    try {
      const result = await request<Answer>('/api/ask', { runId, question });
      if (ticket.current === mine) setAnswer(result);
    } catch (error) {
      if (ticket.current === mine) setProblem((error as Error).message);
    } finally {
      if (ticket.current === mine) setAsking(null);
    }
  }

  const stations = active?.kind === 'live' ? liveStations(active.run)
    : active ? replayStations(active.recording, active.elapsed) : liveStations(null);
  const furthest = stations.findLast((s) => s.status !== 'waiting' && s.status !== 'skipped') ?? stations[0];
  const shown = stations.find((s) => s.key === selected) ?? furthest;
  const busy = active?.kind === 'live' && (!active.run || active.run.status === 'RUNNING');
  const playing = active?.kind === 'replay' && active.elapsed < active.recording.duration_ms;
  const finished = active?.kind === 'live' && active.run?.status === 'SUCCEEDED' ? active.run.run_id : null;
  const speed = active?.kind === 'replay' ? Math.max(1, active.recording.duration_ms / PLAY_MS) : 1;

  return (
    <>
      <div className="controls">
        <section>
          <h2>Run it now on AWS</h2>
          <p className="lead">
            {mode === 'off' ? 'Live runs are switched off here. The replays still work.'
              : mode === 'local' ? 'Development mode: a local stand-in answers, not AWS.'
              : 'Each button starts a real pipeline with fresh orders..'}
          </p>
          <div className="live-buttons">
            {LIVE.map((s) => (
              <button key={s.id} type="button" className="press" disabled={mode === 'off' || busy} onClick={() => runLive(s.id)}>
                <b>{s.title}</b><span>{s.detail}</span>
              </button>
            ))}
          </div>
        </section>
        {recordings.length > 0 && (
          <section>
            <h2>Watch a recorded run</h2>
            <p className="lead">These tools need servers that would cost money to keep on, so each one was run once and recorded.</p>
            <ul className="replays">
              {recordings.map(({ id }) => (
                <li key={id}>
                  <button type="button" onClick={() => play(id)} disabled={busy}>
                    <b>{REPLAYS[id].title}</b><span>{REPLAYS[id].detail}</span><em>{REPLAYS[id].tools}</em>
                  </button>
                </li>
              ))}
            </ul>
          </section>
        )}
      </div>

      <div className="stage" ref={stage}>
        {problem && <p className="problem" role="alert">{problem}</p>}
        <div className="stage-head">
          <p role="status">
            {!active ? 'Press a button to send a delivery down the belt.'
              : active.kind === 'live' ? outcome(active.run)
              : <>
                  <b>Recording.</b> Ran on {day(active.recording.recorded_at)} and took {seconds(active.recording.duration_ms)}.
                  {playing && speed > 1.05 && ` Playing ${speed.toFixed(1)} times faster.`}
                </>}
          </p>
          {playing && <button type="button" className="quiet" onClick={skipToEnd}>Skip to the end</button>}
        </div>
        <Belt stations={stations} selected={active ? shown.key : null} onSelect={setSelected} />
        {active && <Docket station={shown} />}
        {active?.kind === 'replay' && !playing && (
          <details className="how">
            <summary>How this was recorded</summary>
            <p>{active.recording.environment}{active.recording.commit && `, commit ${active.recording.commit}`}. Commands:</p>
            <pre>{active.recording.commands.join('\n')}</pre>
          </details>
        )}
      </div>

      {finished && (
        <section className="ask">
          <h2>Ask the data you just made</h2>
          <p className="lead">Each question is a SQL query that Athena runs on this run’s files in S3.</p>
          <div className="questions">
            {QUESTIONS.map((q) => (
              <button key={q.id} type="button" className="quiet" disabled={asking !== null} onClick={() => ask(finished, q.id)}>
                {asking === q.id ? 'Running the query' : q.label}
              </button>
            ))}
          </div>
          {answer && (
            <div className="answer" aria-live="polite">
              <DataTable table={answer.table} />
              <div>
                <pre>{answer.sql}</pre>
                <p className="path">
                  {answer.took_ms !== null && `Took ${seconds(answer.took_ms)}. `}
                  {answer.scanned_bytes !== null && `Read ${bytes(answer.scanned_bytes)} from S3.`}
                </p>
              </div>
            </div>
          )}
        </section>
      )}
    </>
  );
}
