import { Console } from '@/components/Console';
import { liveMode } from '@/lib/aws';
import { profile } from '@/lib/profile';
import { availableRecordings } from '@/lib/recordings';
import { REPLAYS, TOOLS } from '@/lib/scenarios';

const LINKS = [
  { label: 'Code on GitHub', href: profile.repo },
  { label: 'Résumé', href: profile.resume },
  { label: 'LinkedIn', href: profile.linkedin },
  { label: 'Email', href: profile.email && `mailto:${profile.email}` },
].filter((l) => l.href);

export default function Page() {
  const mode = liveMode();
  const recordings = availableRecordings();
  const recorded = new Set(recordings.map((r) => r.id));

  function proof(tool: (typeof TOOLS)[number]) {
    if (tool.live) return mode === 'aws' ? 'Runs live above' : 'Live run, switched off here';
    if (tool.replay && recorded.has(tool.replay)) return `Recorded: ${REPLAYS[tool.replay].title.toLowerCase()}`;
    return 'In the code';
  }

  return (
    <main>
      <header>
        <p>{profile.name ? <><b>{profile.name}</b>, {profile.role.toLowerCase()}</> : <b>ClickCart</b>}</p>
        {LINKS.length > 0 && <nav aria-label="Links">{LINKS.map((l) => <a key={l.label} href={l.href}>{l.label}</a>)}</nav>}
      </header>
      <div className="intro">
        <h1>Send orders through a data platform</h1>
        <p>
          ClickCart is a made-up online shop with a working data pipeline behind it. Choose what happens to today’s
          orders, then open any step to see the rows, the timing and the reason it is built that way.
        </p>
      </div>
      <Console mode={mode} recordings={recordings} />
      <section className="tools">
        <h2>What each tool does here</h2>
        <table>
          <thead><tr><th>Tool</th><th>Its job</th><th>Where to see it</th></tr></thead>
          <tbody>
            {TOOLS.map((t) => (
              <tr key={t.name}>
                <th scope="row">{t.name}</th>
                <td>{t.job}</td>
                <td>{profile.repo ? <a href={`${profile.repo}/blob/main/${t.code}`}>{proof(t)}</a> : proof(t)}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </section>
      <footer>All customers, products and orders are generated. No real person’s data is used.</footer>
    </main>
  );
}
