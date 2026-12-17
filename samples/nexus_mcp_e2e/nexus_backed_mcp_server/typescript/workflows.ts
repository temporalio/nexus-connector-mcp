import { sleep } from '@temporalio/workflow';

export interface DelayedLuckyNumberInput {
  name: string;
  delay_seconds?: number;
}

export interface LuckyNumberOutput {
  message: string;
}

export async function DelayedLuckyNumberWorkflow(input: DelayedLuckyNumberInput): Promise<LuckyNumberOutput> {
  await sleep((input.delay_seconds ?? 5) * 1000);
  // Math.random is deterministic in Workflow code.
  const number = Math.floor(Math.random() * 100) + 1;
  return { message: `${input.name}'s delayed lucky number is ${number}.` };
}
