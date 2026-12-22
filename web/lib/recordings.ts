import 'server-only';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import { REPLAYS } from './scenarios';
import type { Recording, RecordingInfo } from './types';

/** Only runs that were really recorded appear on the site. */
export function availableRecordings(): RecordingInfo[] {
  const folder = join(process.cwd(), 'public/recordings');
  let files: string[] = [];
  try {
    files = readdirSync(folder);
  } catch {
    return [];
  }
  return Object.keys(REPLAYS).filter((id) => files.includes(`${id}.json`)).map((id) => {
    const recording: Recording = JSON.parse(readFileSync(join(folder, `${id}.json`), 'utf8'));
    return { id, recordedAt: recording.recorded_at };
  });
}
