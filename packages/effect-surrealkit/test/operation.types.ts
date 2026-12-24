import { Schema } from 'effect';
import { bind } from '../src/client/index.js';
import { make } from '../src/statement/index.js';
import { expectOperation, expectRollback } from '../src/testing/index.js';

const query = make({
	sql: 'RETURN $x;',
	params: { x: Schema.Number },
	result: Schema.Number,
});
const operation = bind(query, { x: 1 });
expectOperation(operation, 1);
// @ts-expect-error raw statements require checked bindings
expectOperation(query, 1);
// @ts-expect-error the binding must be numeric
expectOperation(bind(query, { x: '1' }), 1);
// @ts-expect-error missing required binding
expectOperation(bind(query), 1);
// @ts-expect-error the result must be numeric
expectOperation(operation, '1');
// @ts-expect-error the observation must match its codec
expectRollback(operation, 1, operation, { before: 1, during: '2' });
