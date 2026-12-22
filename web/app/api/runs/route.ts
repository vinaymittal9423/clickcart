import { callPipeline, readBody, visitorOf } from '@/lib/aws';

export async function POST(request: Request) {
  const { scenario } = await readBody(request);
  return callPipeline({ action: 'start', scenario: String(scenario), visitor: visitorOf(request) });
}
