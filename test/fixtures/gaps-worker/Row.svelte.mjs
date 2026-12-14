import * as $ from 'svelte/internal/server';
import { getContext } from "svelte";

export default function Row($$renderer, $$props) {
	$$renderer.component(($$renderer) => {
		let { item } = $$props;
		const reqId = getContext("reqId");

		$$renderer.push(`<li${$.attr('data-req', reqId)}><strong>${$.escape(item.name)}</strong>: <span>${$.escape(item.score)}</span> ✅</li>`);
	});
}