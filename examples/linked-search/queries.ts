import * as S from "effect-surrealkit";
import { run } from "effect-surrealkit/client";
import {
	and,
	evaluate,
	follow,
	knn,
	knnDistance,
	match,
	param,
	rrf,
	score,
	select,
} from "effect-surrealkit/statement";
import { DocTable, store } from "./generated/types/index.js";

// A missing linked record makes the projected name optional. Preserve the document.
export const linked = select(DocTable)
	.project((row) => ({ code: row.code, name: follow(store, row.owner).name }))
	.orderBy((row) => row.code)
	.limit(25)
	.build("linked labels");

const terms = match(DocTable, "body", param("terms", S.String), { ref: 1 });
const nearest = knn(DocTable, "embedding", "query", { k: 2, ef: 40 });
const lexical = select(DocTable)
	.where(() => terms)
	.project((row) => ({ id: row.id, ft_score: score(terms) }))
	.orderByAlias("ft_score", "DESC")
	.limit(2);
const semantic = select(DocTable)
	.where(() => nearest)
	.project((row) => ({ id: row.id, distance: knnDistance(nearest) }))
	.orderByAlias("distance", "ASC");
export const words = lexical.build("word ranking");
export const vectors = semantic.build("vector ranking");
export const fused = evaluate(
	rrf([semantic.toExpr(), lexical.toExpr()], { limit: 4, k: 60 }),
	"reciprocal rank fusion",
);
export const filtered = select(DocTable)
	.where(() => and(terms, nearest))
	.project((row) => ({
		id: row.id,
		name: follow(store, row.owner).name,
		distance: knnDistance(nearest),
		ft_score: score(terms),
	}))
	.orderByAlias("ft_score", "DESC")
	.build("both predicates");

export const labels = () => run(linked, {});
export const search = (terms: string, query: readonly number[]) =>
	run(fused, { terms, query });
