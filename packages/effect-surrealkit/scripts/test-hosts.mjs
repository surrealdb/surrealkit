// Built-package smoke tests. Both processes can reach only a disposable fixture.
import assert from 'node:assert/strict';
import { mkdtemp, realpath, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { freePort, localServer } from './server.mjs';

const { CHROME_BIN, WORKERD_BIN } = process.env;
assert(
	CHROME_BIN && WORKERD_BIN,
	'Set CHROME_BIN and WORKERD_BIN to local executables',
);
const workerd = Bun.spawnSync([WORKERD_BIN, '--version'])
	.stdout.toString()
	.trim();
assert.equal(workerd, 'workerd 2026-11-28');
const chromium = Bun.spawnSync([CHROME_BIN, '--version'])
	.stdout.toString()
	.trim();
const deadline = 120000;
const dir = await mkdtemp(join(tmpdir(), 'kit-hosts-'));
async function withProcess(args, run) {
	const child = Bun.spawn(args, {
		cwd: dir,
		stdout: 'ignore',
		stderr: 'inherit',
	});
	const timer = AbortSignal.timeout(deadline);
	try {
		return await Promise.race([
			run(timer),
			child.exited.then((code) => {
				throw new Error(`Host exited before reporting: ${code}`);
			}),
			new Promise((_, reject) =>
				timer.addEventListener(
					'abort',
					() => reject(new Error('Host deadline elapsed')),
					{ once: true },
				),
			),
		]);
	} finally {
		child.kill();
		const force = setTimeout(() => child.kill('SIGKILL'), 3000);
		try {
			await child.exited;
		} finally {
			clearTimeout(force);
		}
	}
}

async function browser(probe) {
	const done = Promise.withResolvers();
	const page = Bun.serve({
		hostname: '127.0.0.1',
		port: 0,
		async fetch(request) {
			const path = new URL(request.url).pathname;
			if (path === '/')
				return new Response(
					`<!doctype html><script type="module">${probe}
 execute().then(result=>fetch('/done',{method:'POST',body:JSON.stringify(result)}))</script>`,
					{ headers: { 'Content-Type': 'text/html' } },
				);
			if (path === '/program.js')
				return new Response(Bun.file(join(dir, 'program.js')));
			if (path === '/done' && request.method === 'POST') {
				done.resolve(await request.json());
				return new Response(null, { status: 204 });
			}
			return new Response(null, { status: 404 });
		},
	});
	try {
		return await withProcess(
			[
				CHROME_BIN,
				'--headless=new',
				'--no-first-run',
				'--no-default-browser-check',
				'--disable-gpu',
				'--disable-background-networking',
				'--disable-component-update',
				'--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1',
				...(process.env.CI === 'true' ? ['--no-sandbox'] : []),
				`--user-data-dir=${join(dir, 'profile')}`,
				`http://127.0.0.1:${page.port}/`,
			],
			() => done.promise,
		);
	} finally {
		await page.stop(true);
	}
}

async function worker(probe) {
	const port = await freePort();
	await writeFile(
		join(dir, 'worker.js'),
		`${probe}
 export default {async fetch(req){
 if(new URL(req.url).pathname==='/ready')return new Response('ok')
 return Response.json(await execute())
 }}`,
	);
	await writeFile(
		join(dir, 'config.capnp'),
		`using Workerd = import "/workerd/workerd.capnp";
 const config :Workerd.Config = (
 services = [(name="main", worker = .worker), (name="local",network=(allow=["local"]))],
 sockets=[(name="http",address="127.0.0.1:${port}",http=(),service="main")],
 );
 const worker :Workerd.Worker=(
 modules=[(name="worker.js",esModule=embed "worker.js"),(name="program.js",esModule=embed "program.js")],
 compatibilityDate="2026-11-28",globalOutbound="local",
 );`,
	);
	const url = `http://127.0.0.1:${port}`;
	return withProcess(
		[WORKERD_BIN, 'serve', join(dir, 'config.capnp')],
		async (signal) => {
			while (!signal.aborted) {
				const ready = await fetch(`${url}/ready`, { signal }).catch(
					() => undefined,
				);
				if (ready?.ok)
					return (await fetch(`${url}/`, { signal })).json();
				await Bun.sleep(100);
			}
			throw new Error('Worker was not ready');
		},
	);
}
try {
	const sdk = await realpath(fileURLToPath(import.meta.resolve('surrealdb')));
	const kit = await realpath(join(import.meta.dir, '../dist'));
	const bundle = await Bun.build({
		entrypoints: [join(import.meta.dir, '../test/runtime/kit.ts')],
		outdir: dir,
		naming: 'program.js',
		target: 'browser',
		format: 'esm',
		plugins: [
			{
				name: 'built-package-entries',
				setup(build) {
					build.onResolve(
						{ filter: /^surrealdb(\/promise)?$/ },
						({ path }) => ({
							path:
								path === 'surrealdb'
									? sdk
									: join(sdk, '../promise.mjs'),
						}),
					);
					build.onResolve(
						{
							filter: /^effect-surrealkit(\/(client|statement))?$/,
						},
						({ path }) => ({
							path: join(
								kit,
								`${path.split('/')[1] ?? 'index'}.js`,
							),
						}),
					);
				},
			},
		],
	});
	if (!bundle.success) throw new AggregateError(bundle.logs);
	await localServer(async ({ ws, http, version }) => {
		const probe = `import {runChecks} from './program.js';
 async function execute(){const lines=[];const passed=await runChecks(${JSON.stringify({ ws, http, username: 'root', password: 'root' })},line=>lines.push(line));return {passed,lines}}`;
		for (const [host, run] of [
			[chromium, browser],
			[workerd, worker],
		]) {
			const result = await run(probe);
			console.log(JSON.stringify({ version, host, ...result }));
			assert.equal(result.passed, true);
			for (const via of ['ws', 'http']) {
				const entries = result.lines.filter(
					(line) => line.transport === via,
				);
				assert.equal(entries.length, 5);
				assert(entries.every((line) => line.passed));
				assert.equal(entries[0].detail, version);
			}
		}
	});
} finally {
	await rm(dir, { recursive: true, force: true });
}
