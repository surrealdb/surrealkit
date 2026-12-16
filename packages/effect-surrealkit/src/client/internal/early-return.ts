import { closingOf, statementsIn } from '../../analyze/statements.js';
import { AnalyzeError, lex, type Token } from '../../internal/surql-lexer.js';

const word = (token: Token | undefined) =>
	token?.kind === 'word' ? token.value.toUpperCase() : '';

const punct = (token: Token | undefined, value: string) =>
	token?.kind === 'punct' && token.value === value;

// LET inside a block consumes its own value, unlike a top-level LET.
// Skip the local declaration up to its delimiter, including any nested bodies.
const localEnd = (tokens: readonly Token[], start: number, end: number) => {
	for (let i = start; i < end; i++) {
		if (punct(tokens[i], ';') || punct(tokens[i], '}')) return i;
		if (
			punct(tokens[i], '(') ||
			punct(tokens[i], '[') ||
			punct(tokens[i], '{')
		)
			i = closingOf(tokens, i);
	}
	return end;
};

// Do not treat a function's own return as a transaction exit.
const functionBody = (tokens: readonly Token[], i: number) => {
	if (word(tokens[i]) === 'FUNCTION' && punct(tokens[i + 1], '(')) {
		const body = closingOf(tokens, i + 1) + 1;
		if (punct(tokens[body], '{')) return body;
	}
	if (
		punct(tokens[i], '|') &&
		punct(tokens[i + 1], '-') &&
		punct(tokens[i + 2], '>')
	) {
		for (let j = i + 3; j < tokens.length; j++) {
			if (punct(tokens[j], '{')) return j;
			if (punct(tokens[j], ';') || punct(tokens[j], '}')) break;
		}
	}
	return undefined;
};

// Record-backed SELECT can exit a transaction. Conservatively check nested
// returns in every SELECT regardless of its data source.
const queryScopes = new Set([
	'DEFINE',
	'CREATE',
	'INSERT',
	'UPDATE',
	'UPSERT',
	'DELETE',
	'RELATE',
]);

const branchReturns = (
	tokens: readonly Token[],
	first: number,
	end: number,
) => {
	let start = first;
	while (punct(tokens[start], '(')) start++;
	if (word(tokens[start]) === 'RETURN') return true;
	// A branch can occur inside arithmetic, a cast, a call or a typed LET.
	if (queryScopes.has(word(tokens[first]))) return false;
	for (let i = start; i < end; i++) {
		const previous = tokens[i - 1];
		const body = functionBody(tokens, i);
		if (body !== undefined) {
			i = closingOf(tokens, body);
			continue;
		}
		if (
			i !== first &&
			word(tokens[i]) === 'LET' &&
			tokens[i + 1]?.kind === 'param'
		) {
			i = localEnd(tokens, i + 2, end);
			continue;
		}
		if (punct(tokens[i], '{') && punct(previous, '|')) {
			i = closingOf(tokens, i);
			continue;
		}
		if (word(tokens[i]) !== 'RETURN' || punct(tokens[i + 1], ':')) continue;
		if (
			punct(previous, '{') ||
			punct(previous, '[') ||
			punct(previous, ';') ||
			punct(previous, '(') ||
			word(previous) === 'THEN' ||
			word(previous) === 'ELSE'
		)
			return true;
	}
	return false;
};

/** Check a single member. Only atomic joins share a transaction across
 * members. The SDK already guards top-level RETURN in atomic mode. */
export const earlyReturn = (
	sql: string,
	wrapped: boolean,
	followed: boolean,
): boolean => {
	if (!/return/iu.test(sql)) return false;
	try {
		const { tokens } = lex(sql.replace(/[\r\u0085\u2028\u2029]/gu, '\n'));
		const statements = statementsIn(tokens, 0, tokens.length);
		return statements.some(
			({ start, first, end }, index) =>
				(followed || index + 1 < statements.length) &&
				(word(tokens[start]) === 'RETURN'
					? wrapped
					: branchReturns(tokens, first, end)),
		);
	} catch (error) {
		if (error instanceof AnalyzeError) return true;
		throw error;
	}
};
