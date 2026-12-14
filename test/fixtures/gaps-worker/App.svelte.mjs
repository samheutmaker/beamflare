import * as $ from 'svelte/internal/server';
import { setContext, getContext } from "svelte";
import Row from "./Row.svelte.mjs";

export default function App($$renderer, $$props) {
	$$renderer.component(($$renderer) => {
		let { reqId = "0", items = [] } = $$props;

		setContext("reqId", reqId);

		const check = getContext("reqId");

		$$renderer.push(`<main${$.attr('data-req', check)} class="svelte-n50uah"><h1 class="svelte-n50uah">Dashboard ${$.escape(check)} 🔍</h1> <ul><!--[-->`);

		const each_array = $.ensure_array_like(items);

		for (let $$index = 0, $$length = each_array.length; $$index < $$length; $$index++) {
			let item = each_array[$$index];

			Row($$renderer, { item });
		}

		$$renderer.push(`<!--]--></ul></main>`);
	});
}