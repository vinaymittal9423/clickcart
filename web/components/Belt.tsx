import { number, seconds } from '@/lib/view';
import type { Station } from '@/lib/types';

const WORDS = { waiting: 'Waiting', running: 'Working', done: 'Done', failed: 'Stopped', skipped: 'Not run' };

export function Belt({ stations, selected, onSelect }: {
  stations: Station[]; selected: string | null; onSelect: (key: string) => void;
}) {
  return (
    <ol className="belt">
      {stations.map((s) => {
        const rejected = s.metrics['orders rejected'];
        return (
          <li key={s.key} className={`station is-${s.status}`}>
            <button type="button" onClick={() => onSelect(s.key)} aria-pressed={selected === s.key}>
              <span className="roller"><span className="parcel" /></span>
              <span className="station-label">{s.label}</span>
              <span className="station-tool">{s.tool}</span>
              <span className="station-state">
                {WORDS[s.status]}{s.durationMs !== null && s.status !== 'skipped' && s.durationMs > 20 && ` in ${seconds(s.durationMs)}`}
              </span>
              {s.attempts > 1 && <span className="retry">{s.attempts} attempts</span>}
              {typeof rejected === 'number' && rejected > 0 && <span className="chute">{number(rejected)} set aside</span>}
            </button>
          </li>
        );
      })}
    </ol>
  );
}
