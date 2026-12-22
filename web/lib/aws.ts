import 'server-only';
import { createHash } from 'node:crypto';
import { InvokeCommand, LambdaClient } from '@aws-sdk/client-lambda';
import { awsCredentialsProvider } from '@vercel/oidc-aws-credentials-provider';

/** aws: the real pipeline. local: tests/local_aws.py, development only. off: live buttons are disabled. */
export function liveMode(): 'aws' | 'local' | 'off' {
  if (process.env.AWS_ROLE_ARN) return 'aws';
  if (process.env.NODE_ENV !== 'production' && process.env.LOCAL_AWS_URL) return 'local';
  return 'off';
}

let client: LambdaClient | undefined;

async function invoke(event: object): Promise<string> {
  if (liveMode() === 'local') {
    const response = await fetch(process.env.LOCAL_AWS_URL!, { method: 'POST', body: JSON.stringify(event) });
    return response.text();
  }
  client ??= new LambdaClient({
    region: process.env.AWS_REGION,
    credentials: awsCredentialsProvider({ roleArn: process.env.AWS_ROLE_ARN! }),
    maxAttempts: 1, // a silent retry could start the same run twice
  });
  const result = await client.send(new InvokeCommand({ FunctionName: 'clickcart-api', Payload: JSON.stringify(event) }));
  if (result.FunctionError) throw new Error(`clickcart-api: ${result.FunctionError}`);
  return new TextDecoder().decode(result.Payload);
}

const STATUS: Record<string, number> = { bad_request: 400, not_found: 404, visitor_limit: 429, site_limit: 429 };

export async function callPipeline(event: object): Promise<Response> {
  if (liveMode() === 'off') {
    return Response.json({ message: 'Live runs are switched off here. The replays below still work.' }, { status: 503 });
  }
  try {
    const answer = JSON.parse(await invoke(event));
    if (answer.ok) return Response.json(answer.data);
    return Response.json({ message: answer.message }, { status: STATUS[answer.code] ?? 502 });
  } catch (error) {
    console.error(error);
    return Response.json({ message: 'AWS did not answer. Try again, or watch a replay.' }, { status: 502 });
  }
}

/** A one-way code for the visitor's address. The address itself is never stored. */
export function visitorOf(request: Request): string {
  const address = request.headers.get('x-real-ip') ?? request.headers.get('x-forwarded-for')?.split(',')[0] ?? 'local';
  const salt = process.env.VISITOR_SALT ?? process.env.AWS_ROLE_ARN ?? '';
  return createHash('sha256').update(salt + address.trim()).digest('hex').slice(0, 24);
}

export async function readBody(request: Request): Promise<Record<string, unknown>> {
  try {
    const body = await request.json();
    return body && typeof body === 'object' ? body : {};
  } catch {
    return {};
  }
}
