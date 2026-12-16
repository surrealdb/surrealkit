import { Context, Effect, type Layer, type Types } from 'effect';
import type {
	StoreMetadataUnavailable,
	StoreSchemaChanged,
	SurrealClient,
} from 'effect-surrealkit/client';
import type { CheckedAssignments } from 'effect-surrealkit/statement';
import type { Surreal } from 'surrealdb';
import {
	type Pair,
	type PairMerge,
	type store,
	storeLayer,
	type Ticket,
	type TicketContent,
	type TicketCreate,
} from '../golden/checked/index.js';

class Inspector extends Context.Service<Inspector, unknown>()('Inspector') {}
const checked = storeLayer.check(Effect.service(Inspector));
const layer = storeLayer.layer(Effect.service(Inspector));
type Assert<T extends true> = T;
type Errors = StoreSchemaChanged | StoreMetadataUnavailable;
export type CheckedContract = [
	Assert<
		{ mirror: 'x' } extends CheckedAssignments<
			typeof store.tables.ticket,
			{ mirror: 'x' }
		>
			? false
			: true
	>,
	Assert<
		{ other: 'x' } extends CheckedAssignments<
			typeof store.tables.ticket,
			{ other: 'x' }
		>
			? true
			: false
	>,
	Assert<Types.Equals<Effect.Services<typeof checked>, Inspector | Surreal>>,
	Assert<Types.Equals<Effect.Success<typeof checked>, typeof store>>,
	Assert<Types.Equals<Effect.Error<typeof checked>, Errors>>,
	Assert<Types.Equals<Layer.Services<typeof layer>, Inspector | Surreal>>,
	Assert<
		Types.Equals<
			Layer.Success<typeof layer>,
			SurrealClient | storeLayer.StoreService
		>
	>,
	Assert<Types.Equals<Layer.Error<typeof layer>, Errors>>,
	Assert<Types.Equals<typeof store.tables.pair.idAliases.city.position, 0>>,
	Assert<
		Types.Equals<typeof store.tables.ticket.idAliases.mirror.kind, 'key'>
	>,
	Assert<Types.Equals<Pair['serial'], number>>,
	Assert<Types.Equals<Ticket['mirror'], string>>,
	Assert<{ other: string } extends TicketCreate ? true : false>,
	Assert<{ other: string; code: string } extends TicketCreate ? false : true>,
	Assert<
		{ other: string; mirror: undefined } extends TicketContent
			? false
			: true
	>,
	Assert<{ city: string } extends PairMerge ? false : true>,
];
