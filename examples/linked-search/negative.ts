import { run } from "effect-surrealkit/client";
import { fused, search } from "./queries.js";

export function compileOnly() {
	// @ts-expect-error The text ranking requires terms.
	run(fused, { query: [1, 0, 0, 0] });
	// @ts-expect-error Vector elements must be numeric.
	search("fox", ["1", 0, 0, 0]);
}
