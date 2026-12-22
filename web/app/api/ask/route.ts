import { callPipeline, readBody, visitorOf } from '@/lib/aws';

export const maxDuration = 30;

export async function POST(request: Request) {
  const { runId, question } = await readBody(request);
  return callPipeline({ action: 'ask', run_id: String(runId), question: String(question), visitor: visitorOf(request) });
}
