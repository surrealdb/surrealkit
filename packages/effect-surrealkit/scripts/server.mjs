import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { access, constants } from 'node:fs/promises';
import { createServer } from 'node:net';
import { setTimeout as sleep } from 'node:timers/promises';

export async function freePort() {
	const socket = createServer();
	socket.listen(0, '127.0.0.1');
	await once(socket, 'listening');
	const port = socket.address().port;
	await new Promise((resolve, reject) =>
		socket.close((e) => (e ? reject(e) : resolve())),
	);
	return port;
}
export async function localServer(run) {
	const { SURREAL_BIN, EXPECTED_SERVER } = process.env;
	assert(
		SURREAL_BIN && EXPECTED_SERVER,
		'Set SURREAL_BIN and EXPECTED_SERVER for a disposable loopback engine',
	);
	await access(SURREAL_BIN, constants.X_OK);
	const port = await freePort();
	const addr = `127.0.0.1:${port}`;
	const server = spawn(
		SURREAL_BIN,
		['start', '--bind', addr, '--user', 'root', '--pass', 'root', 'memory'],
		{ stdio: 'ignore' },
	);
	const done = once(server, 'exit');
	const http = `http://${addr}`,
		ws = `ws://${addr}`;
	try {
		const end = Date.now() + 45000;
		while (true) {
			if (server.exitCode !== null || server.signalCode !== null)
				throw new Error('Server exited before readiness');
			const response = await fetch(`${http}/health`, {
				signal: AbortSignal.timeout(1500),
			}).catch(() => undefined);
			if (response?.ok) break;
			if (Date.now() > end)
				throw new Error('Disposable server did not start');
			await sleep(100);
		}
		const version = (
			await (
				await fetch(`${http}/version`, {
					signal: AbortSignal.timeout(3000),
				})
			).text()
		).trim();
		assert.equal(version, `surrealdb-${EXPECTED_SERVER}`);
		return await run({ ws, http, version });
	} finally {
		if (server.exitCode === null && server.signalCode === null)
			server.kill();
		const timer = setTimeout(() => server.kill('SIGKILL'), 5000);
		try {
			await done;
		} finally {
			clearTimeout(timer);
		}
	}
}
