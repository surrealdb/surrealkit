/**
 * `bun scripts/package-ref.ts <commit> [--tag <name>]`: the built
 * `effect-surrealkit` at the root of a commit of its own, so that Bun, which
 * cannot install a package from a subdirectory of a git repository, and pnpm
 * both install it from git with no build step.
 *
 * From a clean archive of that commit it installs the
 * package's dependencies from its lockfile, with no lifecycle scripts, builds
 * it (`bun run build`), drops the manifest's scripts and development
 * dependencies, and packs the package's directory with `bun pm pack`. It then
 * writes, in this repository's object store, a commit with no parent whose
 * tree is exactly the packed package: the contents of the tarball's
 * `package/` folder. It prints that commit.
 *
 * It refuses a manifest with an install script or a dependency that does not
 * resolve from npm (`workspace:`, `file:`, `link:` or a path). With
 * `--tag <name>` it tags the commit locally, and refuses a name that is not
 * one of the two `refNames` gives, `effect-surrealkit-<version>` or
 * `effect-surrealkit-<version>-<12 hex of the commit>`, or that is a tag
 * already, here or on `origin`: a tag never moves. It never pushes.
 */
import { spawnSync } from 'node:child_process';
import {
	mkdirSync,
	mkdtempSync,
	readdirSync,
	readFileSync,
	rmSync,
	writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

/** The package's directory, and the root of the repository it is in. */
const packageDirectory = fileURLToPath(new URL('..', import.meta.url));

/** The prefix of the package's tags. */
export const prefix = 'effect-surrealkit';

/**
 * The two names a package ref may have: `effect-surrealkit-<version>` for a
 * released alpha, and `effect-surrealkit-<version>-<12-hex commit>` for a
 * commit not yet released.
 */
export const refNames = (version: string, commit: string) => ({
	released: `${prefix}-${version}`,
	unreleased: `${prefix}-${version}-${commit.slice(0, 12)}`,
});

/** Whether a tag is one of the two names for that version and commit. */
export const isRefName = (
	name: string,
	version: string,
	commit: string,
): boolean => {
	if (!/^[0-9a-f]{40}$/u.test(commit)) return false;
	const names = refNames(version, commit);
	return name === names.released || name === names.unreleased;
};

/** What the command line asks for, or why it cannot be read. */
export type Request =
	| {
			readonly ok: true;
			readonly ref: string;
			readonly tag: string | undefined;
	  }
	| { readonly ok: false; readonly problem: string };

/** Reads `<commit> [--tag <name>]`, in any order. */
export const parseArgs = (args: ReadonlyArray<string>): Request => {
	let ref: string | undefined;
	let tag: string | undefined;
	for (let index = 0; index < args.length; index++) {
		const arg = args[index] ?? '';
		if (arg === '--tag') {
			const value = args[index + 1];
			if (value === undefined || value.startsWith('--')) {
				return { ok: false, problem: `${arg} takes a value` };
			}
			if (tag !== undefined) {
				return { ok: false, problem: 'one --tag, not two' };
			}
			index++;
			tag = value;
		} else if (arg.startsWith('--')) {
			return { ok: false, problem: `${arg} is not an option` };
		} else if (ref === undefined) {
			ref = arg;
		} else {
			return { ok: false, problem: `one commit, not ${ref} and ${arg}` };
		}
	}
	if (ref === undefined) return { ok: false, problem: 'a commit is needed' };
	return { ok: true, ref, tag };
};

/** The lifecycle scripts a package manager runs when it installs a package. */
export const installScripts = [
	'preinstall',
	'install',
	'postinstall',
	'prepublish',
	'preprepare',
	'prepare',
	'postprepare',
] as const;

const notFromNpm = /^(workspace:|file:|link:|portal:|git[+:]|github:|https?:|\.{0,2}\/|~\/)/u;

/**
 * What is wrong with the manifest of a package ref: an install script, or a
 * dependency of any kind whose specifier does not resolve from npm. Empty
 * when nothing is.
 */
export const manifestProblems = (manifest: unknown): ReadonlyArray<string> => {
	if (typeof manifest !== 'object' || manifest === null)
		return ['the manifest is not an object'];
	const problems: Array<string> = [];
	const scripts: unknown = Reflect.get(manifest, 'scripts');
	if (typeof scripts === 'object' && scripts !== null) {
		for (const name of installScripts) {
			if (name in scripts) problems.push(`scripts.${name} runs on install`);
		}
	}
	for (const field of [
		'dependencies',
		'devDependencies',
		'peerDependencies',
		'optionalDependencies',
	]) {
		const entries: unknown = Reflect.get(manifest, field);
		if (typeof entries !== 'object' || entries === null) continue;
		for (const [name, specifier] of Object.entries(entries)) {
			if (typeof specifier !== 'string' || notFromNpm.test(specifier)) {
				problems.push(
					`${field}.${name} is ${String(specifier)}, not from npm`,
				);
			}
		}
	}
	return problems;
};

/**
 * The manifest packed into a ref: the package's, without its scripts and
 * development dependencies.
 */
export const refManifest = (
	manifest: Record<string, unknown>,
): Record<string, unknown> => {
	const { scripts: _scripts, devDependencies: _dev, ...rest } = manifest;
	return rest;
};

/** A refusal or a failed step, after its message is printed. */
class Stop extends Error {
	constructor(readonly code: number) {
		super(`exit ${code}`);
	}
}

const say = (message: string) => console.error(`package-ref  ${message}`);

const run = (
	command: ReadonlyArray<string>,
	cwd: string,
	env: Record<string, string | undefined> = {},
): string => {
	const [program = '', ...args] = command;
	const result = spawnSync(program, args, {
		cwd,
		env: { ...process.env, ...env },
		encoding: 'utf8',
		maxBuffer: 64 * 1024 * 1024,
	});
	if (result.status !== 0) {
		say(`${command.join(' ')} failed`);
		console.error(result.stdout);
		console.error(result.stderr);
		throw new Stop(1);
	}
	return result.stdout.trim();
};

const tagExists = (root: string, name: string): boolean => {
	const local = spawnSync(
		'git',
		['rev-parse', '-q', '--verify', `refs/tags/${name}`],
		{ cwd: root, encoding: 'utf8' },
	);
	if (local.status === 0) return true;
	const remote = spawnSync(
		'git',
		['ls-remote', '--tags', 'origin', `refs/tags/${name}`],
		{ cwd: root, encoding: 'utf8' },
	);
	if (remote.status !== 0) {
		say('origin cannot be read, so the tag cannot be checked');
		throw new Stop(2);
	}
	return remote.stdout.trim().length > 0;
};

const main = (argv: ReadonlyArray<string>): number => {
	const request = parseArgs(argv);
	if (!request.ok) {
		say(request.problem);
		console.error('usage: bun scripts/package-ref.ts <commit> [--tag <name>]');
		return 2;
	}
	const { ref, tag } = request;
	let work: string | undefined;
	try {
		const root = run(['git', 'rev-parse', '--show-toplevel'], packageDirectory);
		const directoryInRepo = relative(root, resolve(packageDirectory));
		const commit = run(['git', 'rev-parse', '--verify', `${ref}^{commit}`], root);

		work = mkdtempSync(join(tmpdir(), 'effect-surrealkit-package-ref-'));
		const source = join(work, 'source');
		const archive = join(work, 'source.tar');
		mkdirSync(source);
		run(['git', 'archive', '--format=tar', '--output', archive, commit, '--', directoryInRepo], root);
		run(['tar', '-xf', archive, '-C', source], work);
		const directory = join(source, directoryInRepo);
		const manifest = JSON.parse(
			readFileSync(join(directory, 'package.json'), 'utf8'),
		) as Record<string, unknown>;
		const version = String(manifest.version);
		if (tag !== undefined) {
			if (!isRefName(tag, version, commit)) {
				const names = refNames(version, commit);
				say(`${tag} is neither ${names.released} nor ${names.unreleased}`);
				throw new Stop(2);
			}
			if (tagExists(root, tag)) {
				say(`the tag ${tag} exists already; a tag never moves`);
				throw new Stop(2);
			}
		}

		run(['bun', 'install', '--frozen-lockfile', '--ignore-scripts'], directory);
		run(['bun', 'run', 'build'], directory);
		writeFileSync(
			join(directory, 'package.json'),
			`${JSON.stringify(refManifest(manifest), null, '\t')}\n`,
		);
		const tarballs = join(work, 'packed');
		mkdirSync(tarballs);
		run(
			[
				'bun',
				'pm',
				'pack',
				'--ignore-scripts',
				'--quiet',
				'--destination',
				tarballs,
			],
			directory,
		);
		const tarball = readdirSync(tarballs).find((file) => file.endsWith('.tgz'));
		if (tarball === undefined) {
			say('bun pm pack wrote no tarball');
			throw new Stop(1);
		}
		const unpacked = join(work, 'unpacked');
		mkdirSync(unpacked);
		run(['tar', '-xzf', join(tarballs, tarball), '-C', unpacked], work);
		const tree = join(unpacked, 'package');
		const problems = manifestProblems(
			JSON.parse(readFileSync(join(tree, 'package.json'), 'utf8')),
		);
		if (problems.length > 0) {
			for (const problem of problems) say(problem);
			throw new Stop(1);
		}

		const index = {
			GIT_DIR: run(['git', 'rev-parse', '--absolute-git-dir'], root),
			GIT_WORK_TREE: tree,
			GIT_INDEX_FILE: join(work, 'index'),
		};
		run(['git', 'add', '--all', '--force', '.'], tree, index);
		const treeId = run(['git', 'write-tree'], tree, index);
		const message = `effect-surrealkit ${version}, built from ${commit}`;
		const refCommit = run(['git', 'commit-tree', treeId, '-m', message], root);
		if (tag !== undefined) run(['git', 'tag', tag, refCommit], root);
		console.log(`package-ref  ${message}`);
		if (tag !== undefined) console.log(`package-ref  tagged ${tag}`);
		console.log(refCommit);
		return 0;
	} catch (error) {
		if (error instanceof Stop) return error.code;
		throw error;
	} finally {
		if (work !== undefined) rmSync(work, { recursive: true, force: true });
	}
};

if (
	process.argv[1] !== undefined &&
	resolve(process.argv[1]) === fileURLToPath(import.meta.url)
) {
	process.exitCode = main(process.argv.slice(2));
}
