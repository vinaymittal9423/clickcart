import { callPipeline } from '@/lib/aws';

export async function GET(_request: Request, { params }: { params: Promise<{ id: string }> }) {
  return callPipeline({ action: 'status', run_id: (await params).id });
}
