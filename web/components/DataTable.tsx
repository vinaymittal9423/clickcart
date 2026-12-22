import { number } from '@/lib/view';
import type { Table } from '@/lib/types';

export function DataTable({ table }: { table: Table }) {
  const numeric = table.columns.map((_, i) => table.rows.some((r) => typeof r[i] === 'number'));
  return (
    <figure className="sheet">
      <figcaption>{table.title}</figcaption>
      <div className="sheet-scroll" tabIndex={0} role="region" aria-label={table.title}>
        <table>
          <thead>
            <tr>{table.columns.map((c, i) => <th key={c} className={numeric[i] ? 'num' : undefined}>{c}</th>)}</tr>
          </thead>
          <tbody>
            {table.rows.map((row, r) => (
              <tr key={r}>
                {row.map((cell, i) => (
                  <td key={i} className={numeric[i] ? 'num' : table.columns[i] === 'reject_reason' ? 'reason' : undefined}>
                    {cell === null ? <span className="null">null</span> : typeof cell === 'number' ? number(cell) : String(cell)}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
        {table.rows.length === 0 && <p className="empty">No rows. Nothing matched in this run.</p>}
      </div>
    </figure>
  );
}
