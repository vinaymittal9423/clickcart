import { bytes, number } from '@/lib/view';
import type { Station } from '@/lib/types';
import { profile } from '@/lib/profile';
import { DataTable } from './DataTable';

export function Docket({ station }: { station: Station }) {
  const metrics = Object.entries(station.metrics);
  return (
    <section className="docket" aria-label={station.label}>
      <div className="docket-side">
        <h3>{station.label}</h3>
        {station.explain && <p>{station.explain}</p>}
        {station.note && <p className="note">{station.note}</p>}
        {metrics.length > 0 && (
          <dl>
            {metrics.map(([name, value]) => (
              <div key={name}>
                <dt>{name}</dt>
                <dd>{typeof value === 'number' ? (name.startsWith('bytes') ? bytes(value) : number(value)) : String(value)}</dd>
              </div>
            ))}
          </dl>
        )}
        {station.code && (profile.repo
          ? <a href={`${profile.repo}/blob/main/${station.code}`}>View the code for this step</a>
          : <p className="path">{station.code}</p>)}
      </div>
      <div className="docket-main">
        {station.errors.length > 0 && (
          <ul className="errors">
            {station.errors.map((e, i) => <li key={i}><b>{e.error}</b> {e.message}</li>)}
          </ul>
        )}
        {station.table && <DataTable table={station.table} />}
        {station.log.length > 0 && <pre className="log" tabIndex={0} aria-label="Output">{station.log.join('\n')}</pre>}
        {!station.table && station.log.length === 0 && (
          <p className="empty">
            {station.status === 'waiting' ? 'The delivery has not reached this step yet.'
              : station.status === 'running' ? 'Working on it.'
              : station.status === 'skipped' ? 'This step did not run.'
              : station.status === 'failed' ? 'The run ended here. Open “Check every row” to see what was wrong with the delivery.' : 'This step passes the data on without changing it.'}
          </p>
        )}
      </div>
    </section>
  );
}
