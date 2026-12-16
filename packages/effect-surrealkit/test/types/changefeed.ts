import type { Effect } from 'effect';
import type { CallFailure, Surreal } from 'surrealdb';
import {
	type ChangefeedError,
	type CheckpointStore,
	checkpoint,
	type Feed,
	type Progress,
	poll,
} from '../../src/changefeed/index.js';
import type { MemberTable } from '../golden/members/member.js';
import {
	type Viewer,
	type ViewerId,
	ViewerTable,
} from '../golden/members/viewer.js';

declare const source: Feed<typeof ViewerTable>;
declare const viewerStore: CheckpointStore<typeof ViewerTable, 'storage'>;
declare const memberStore: CheckpointStore<typeof MemberTable>;
const program: Effect.Effect<
	Progress,
	ChangefeedError | CallFailure | 'storage',
	Surreal
> = poll(source, viewerStore);
const inspect: typeof viewerStore.commit = (batch) => {
	for (const event of batch.changes) {
		if (event._tag === 'Delete') {
			const id: ViewerId = event.id;
			// @ts-expect-error A delete need not carry a full row.
			const row: Viewer = event.original;
			void [id, row];
		} else {
			const row: Viewer = event.row;
			// @ts-expect-error The generated viewer descriptor does not select a member email.
			void row.email;
		}
	}
	return viewerStore.commit(batch);
};
// @ts-expect-error A different generated table cannot consume a viewer commit.
poll(source, memberStore);
// @ts-expect-error A durable store cannot omit atomic acceptance.
poll(source, { load: viewerStore.load });
// @ts-expect-error No floating-point resume positions.
checkpoint(source.scope, ViewerTable, 123);
void [program, inspect];
