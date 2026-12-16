/**
 * A child process run to its end without blocking the test worker.
 *
 * A worker that waits in `spawnSync` answers nothing until the child exits,
 * and vitest gives up on a call to the worker after 60 seconds: a build or a
 * `tsc` run that takes a minute on a loaded runner then fails the run with
 * "Timeout calling onTaskUpdate", though every test passed. The builds and
 * type checks the suites start go through here instead.
 */
import { spawn } from 'node:child_process';

export interface Exited {
	readonly status: number | null;
	readonly stdout: string;
	readonly stderr: string;
}

export const runChild = (
	command: string,
	args: ReadonlyArray<string>,
	options: { readonly cwd?: string } = {},
): Promise<Exited> =>
	new Promise((resolve, reject) => {
		const child = spawn(command, args, {
			...options,
			stdio: ['ignore', 'pipe', 'pipe'],
		});
		let stdout = '';
		let stderr = '';
		child.stdout.setEncoding('utf8').on('data', (chunk: string) => {
			stdout += chunk;
		});
		child.stderr.setEncoding('utf8').on('data', (chunk: string) => {
			stderr += chunk;
		});
		child.on('error', reject);
		child.on('close', (status) => resolve({ status, stdout, stderr }));
	});
