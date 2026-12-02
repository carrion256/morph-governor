/**
 * mock morph upstream: enforces calendar-window token budgets the way Morph
 * documents them (minute limit, then 3x-burst reserve, 429 + Retry-After when
 * both are spent), always emits x-morph-ultra-* headers, and estimates token
 * cost with the same chars/4 rule as the governor so the two ledgers agree.
 * Test-only: driven by control headers, never used in production.
 */

const WINDOW_MS = Number(Bun.env.MOCK_WINDOW_MS ?? 1500);
const IN_PER_MIN = Number(Bun.env.MOCK_IN_PER_MIN ?? 200);
const OUT_PER_MIN = Number(Bun.env.MOCK_OUT_PER_MIN ?? 150);
const BURST_IN = Number(Bun.env.MOCK_BURST_IN ?? IN_PER_MIN * 2);
const BURST_OUT = Number(Bun.env.MOCK_BURST_OUT ?? OUT_PER_MIN * 2);
const REFILL_MS = Number(Bun.env.MOCK_REFILL_MS ?? 30_000);

interface Fam {
	window: number;
	inUsed: number;
	outUsed: number;
	burstIn: number;
	burstOut: number;
	burstLastMs: number;
	burstActive: boolean;
}

const fams: Record<string, Fam> = {};

function fam(name: string): Fam {
	fams[name] ??= {
		window: Math.floor(Date.now() / WINDOW_MS),
		inUsed: 0,
		outUsed: 0,
		burstIn: BURST_IN,
		burstOut: BURST_OUT,
		burstLastMs: Date.now(),
		burstActive: false,
	};
	return fams[name];
}

function roll(f: Fam) {
	const w = Math.floor(Date.now() / WINDOW_MS);
	if (f.window !== w) {
		f.window = w;
		f.inUsed = 0;
		f.outUsed = 0;
	}
	const now = Date.now();
	const elapsed = Math.max(0, now - f.burstLastMs);
	f.burstIn = Math.min(BURST_IN, f.burstIn + (BURST_IN / REFILL_MS) * elapsed);
	f.burstOut = Math.min(BURST_OUT, f.burstOut + (BURST_OUT / REFILL_MS) * elapsed);
	f.burstLastMs = now;
	if (f.burstIn >= BURST_IN && f.burstOut >= BURST_OUT) f.burstActive = false;
}

function headers(f: Fam): Headers {
	const h = new Headers({ "content-type": "application/json" });
	h.set("x-morph-ultra-uncached-input-limit", String(IN_PER_MIN));
	h.set("x-morph-ultra-uncached-input-remaining", String(Math.max(0, Math.round(IN_PER_MIN - f.inUsed))));
	h.set("x-morph-ultra-output-limit", String(OUT_PER_MIN));
	h.set("x-morph-ultra-output-remaining", String(Math.max(0, Math.round(OUT_PER_MIN - f.outUsed))));
	h.set("x-morph-ultra-uncached-input-burst", f.burstActive ? "active" : f.burstIn >= BURST_IN ? "ready" : "refilling");
	h.set("x-morph-ultra-uncached-input-burst-remaining", String(Math.round(f.burstIn)));
	h.set("x-morph-ultra-output-burst-remaining", String(Math.round(f.burstOut)));
	const refillSecs = Math.round(((BURST_IN - f.burstIn) / (BURST_IN / REFILL_MS)) / 1000);
	h.set("x-morph-ultra-uncached-input-burst-reset", String(refillSecs));
	return h;
}

function estimateInputTokens(body: any): number {
	let chars = 0;
	const push = (v: unknown) => {
		if (typeof v === "string") chars += v.length;
		else if (Array.isArray(v)) for (const x of v) push(x);
		else if (v && typeof v === "object") chars += JSON.stringify(v).length;
	};
	push(body.messages);
	push(body.input);
	push(body.system);
	push(body.tools);
	push(body.instructions);
	return Math.max(1, Math.ceil(chars / 4));
}

let lastBody: any = null;
const seen: any[] = [];
const forcedOnce = new Set<string>();
const overloadCount = new Map<string, number>();

Bun.serve({
	hostname: "127.0.0.1",
	port: Number(Bun.env.MOCK_PORT ?? 8398),
	async fetch(req) {
		const url = new URL(req.url);
		if (url.pathname === "/__mock/last") return Response.json({ lastBody, seen: seen.slice(-40) });
		if (url.pathname === "/__mock/reset") {
			for (const k of Object.keys(fams)) delete fams[k];
			seen.length = 0;
			lastBody = null;
			return Response.json({ ok: true });
		}
		if (url.pathname === "/v1/models") return Response.json({ data: [{ id: "morph-kimik31" }, { id: "morph-dsv41flash" }] });

		const body = await req.json();
		lastBody = body;
		const key = String(body.model ?? "").toLowerCase().includes("kimi") ? "kimi" : "dsv4";
		const f = fam(key);
		roll(f);

		const forcedToken = req.headers.get("x-mock-429");
		if (forcedToken && !forcedOnce.has(forcedToken)) {
			forcedOnce.add(forcedToken);
			const h = headers(f);
			h.set("retry-after", "1");
			seen.push({ key, status: 429, forced: true });
			return Response.json({ error: { type: "rate_limit_error" } }, { status: 429, headers: h });
		}

		const overloadToken = req.headers.get("x-mock-overload");
		const overloadTimes = Number(req.headers.get("x-mock-overload-times") ?? 1);
		const overloadKey = `overload-${overloadToken}`;
		const seenOverloads = overloadCount.get(overloadKey) ?? 0;
		if (overloadToken && seenOverloads < overloadTimes) {
			overloadCount.set(overloadKey, seenOverloads + 1);
			const h = headers(f);
			h.set("retry-after", "2");
			seen.push({ key, status: 429, overload: true });
			return Response.json(
				{ error: { message: "Service temporarily overloaded", type: "rate_limit_error", code: "service_overloaded" } },
				{ status: 429, headers: h },
			);
		}

		const inTok = Number(body._mock_in ?? estimateInputTokens(body));
		const outTok = Number(body.max_tokens ?? body.max_output_tokens ?? 0);
		let paidIn = inTok;
		let paidOut = outTok;

		const overMinute = f.inUsed + inTok > IN_PER_MIN || f.outUsed + outTok > OUT_PER_MIN;
		if (overMinute) {
			// Morph admits from the burst reserve while it lasts, then 429s.
			const needIn = Math.max(0, f.inUsed + inTok - IN_PER_MIN);
			const needOut = Math.max(0, f.outUsed + outTok - OUT_PER_MIN);
			const reserveReady = f.burstActive || (f.burstIn >= BURST_IN && f.burstOut >= BURST_OUT);
			if (!reserveReady || needIn > f.burstIn || needOut > f.burstOut) {
				const h = headers(f);
				h.set("retry-after", String(Math.max(1, Math.ceil((WINDOW_MS - (Date.now() % WINDOW_MS)) / 1000))));
				seen.push({ key, status: 429, inTok, outTok, overMinute: true });
				return Response.json({ error: { type: "rate_limit_error", message: "minute limit" } }, { status: 429, headers: h });
			}
			f.burstIn = Math.max(0, f.burstIn - needIn);
			f.burstOut = Math.max(0, f.burstOut - needOut);
			f.burstActive = true;
			paidIn = Math.min(inTok, IN_PER_MIN - f.inUsed);
			paidOut = Math.min(outTok, OUT_PER_MIN - f.outUsed);
			f.inUsed = Math.min(IN_PER_MIN, f.inUsed + paidIn);
			f.outUsed = Math.min(OUT_PER_MIN, f.outUsed + paidOut);
		} else {
			f.inUsed += inTok;
			f.outUsed += outTok;
		}

		const actualOut = Math.min(10, outTok);
		seen.push({ key, status: 200, inTok, outTok, actualOut, fromBurst: overMinute });

		if (body.stream) {
			const h = headers(f);
			h.set("content-type", "text/event-stream");
			const enc = new TextEncoder();
			const stream = new ReadableStream({
				start(controller) {
					for (let i = 0; i < 5; i++) {
						controller.enqueue(
							enc.encode(
								`data: ${JSON.stringify({ id: "c1", model: body.model, choices: [{ index: 0, delta: { content: `t${i}` } }] })}\n\n`,
							),
						);
					}
					controller.enqueue(
						enc.encode(
							`data: ${JSON.stringify({ id: "c1", model: body.model, choices: [], usage: { prompt_tokens: inTok, completion_tokens: actualOut, total_tokens: inTok + actualOut, uncached_input_tokens: inTok } })}\n\n`,
						),
					);
					controller.enqueue(enc.encode("data: [DONE]\n\n"));
					controller.close();
				},
			});
			return new Response(stream, { headers: h });
		}

		const h = headers(f);
		return Response.json(
			{
				id: "c1",
				model: body.model,
				choices: [{ index: 0, message: { role: "assistant", content: "ok" } }],
				usage: { prompt_tokens: inTok, completion_tokens: actualOut, total_tokens: inTok + actualOut },
			},
			{ headers: h },
		);
	},
});

console.log(`mock-morph on :${Bun.env.MOCK_PORT ?? 8398} window=${WINDOW_MS}ms in=${IN_PER_MIN} out=${OUT_PER_MIN} burst=${BURST_IN}/${BURST_OUT}`);