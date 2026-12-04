/**
 * mock morph upstream: enforces continuous token-bucket Ultra budgets the way
 * live api.morphllm.com behaves (per-minute base bucket refilling linearly over
 * WINDOW_MS, 3x burst reserve refilling over REFILL_MS, uncached input billed
 * before response headers, actual completion_tokens billed post-header rather
 * than pre-reserving max_tokens, and 429 + Retry-After when a bucket + usable
 * burst is exhausted).
 * Test-only: driven by control headers, never used in production.
 */

import { gzipSync } from "node:zlib";

const WINDOW_MS = Number(Bun.env.MOCK_WINDOW_MS ?? 1500);
const IN_PER_MIN = Number(Bun.env.MOCK_IN_PER_MIN ?? 200);
const OUT_PER_MIN = Number(Bun.env.MOCK_OUT_PER_MIN ?? 150);
const BURST_IN = Number(Bun.env.MOCK_BURST_IN ?? IN_PER_MIN * 2);
const BURST_OUT = Number(Bun.env.MOCK_BURST_OUT ?? OUT_PER_MIN * 2);
const REFILL_MS = Number(Bun.env.MOCK_REFILL_MS ?? 30_000);
const EPS = 1e-6;

interface Fam {
	inUsed: number;
	outUsed: number;
	burstIn: number;
	burstOut: number;
	lastMs: number;
	burstInActive: boolean;
	burstOutActive: boolean;
}

const fams: Record<string, Fam> = {};

function fam(name: string): Fam {
	const now = Date.now();
	fams[name] ??= {
		inUsed: 0,
		outUsed: 0,
		burstIn: BURST_IN,
		burstOut: BURST_OUT,
		lastMs: now,
		burstInActive: false,
		burstOutActive: false,
	};
	return fams[name];
}

function roll(f: Fam) {
	const now = Date.now();
	const elapsed = Math.max(0, now - f.lastMs);
	if (elapsed > 0) {
		f.inUsed = Math.max(0, f.inUsed - (IN_PER_MIN / WINDOW_MS) * elapsed);
		f.outUsed = Math.max(0, f.outUsed - (OUT_PER_MIN / WINDOW_MS) * elapsed);
		f.burstIn = Math.min(BURST_IN, f.burstIn + (BURST_IN / REFILL_MS) * elapsed);
		f.burstOut = Math.min(BURST_OUT, f.burstOut + (BURST_OUT / REFILL_MS) * elapsed);
		f.lastMs = now;
	}
	if (f.burstIn >= BURST_IN - EPS || f.burstIn <= EPS) f.burstInActive = false;
	if (f.burstOut >= BURST_OUT - EPS || f.burstOut <= EPS) f.burstOutActive = false;
}

function burstLabel(active: boolean, val: number, limit: number): string {
	if (active) return "active";
	return val >= limit - EPS ? "ready" : "refilling";
}

function headers(f: Fam, req?: Request): Headers {
	const h = new Headers({ "content-type": "application/json" });
	if (req?.headers.get("x-mock-no-morph-headers") === "1") return h;
	h.set("x-morph-ultra-uncached-input-limit", String(IN_PER_MIN));
	h.set("x-morph-ultra-uncached-input-remaining", String(Math.max(0, Math.round(IN_PER_MIN - f.inUsed))));
	h.set("x-morph-ultra-output-limit", String(OUT_PER_MIN));
	h.set("x-morph-ultra-output-remaining", String(Math.max(0, Math.round(OUT_PER_MIN - f.outUsed))));
	h.set("x-morph-ultra-uncached-input-burst", burstLabel(f.burstInActive, f.burstIn, BURST_IN));
	h.set("x-morph-ultra-output-burst", burstLabel(f.burstOutActive, f.burstOut, BURST_OUT));
	h.set("x-morph-ultra-uncached-input-burst-remaining", String(Math.round(f.burstIn)));
	h.set("x-morph-ultra-output-burst-remaining", String(Math.round(f.burstOut)));
	const refillSecs = Math.round(((BURST_IN - f.burstIn) / (BURST_IN / REFILL_MS)) / 1000);
	h.set("x-morph-ultra-uncached-input-burst-reset", String(refillSecs));

	const overrideState = req?.headers.get("x-mock-burst-state");
	if (overrideState) h.set("x-morph-ultra-uncached-input-burst", overrideState);
	const overrideBurstIn = req?.headers.get("x-mock-burst-in-remaining");
	if (overrideBurstIn !== null && overrideBurstIn !== undefined) {
		h.set("x-morph-ultra-uncached-input-burst-remaining", overrideBurstIn);
	}
	if (req?.headers.get("x-mock-empty-headers") === "1") {
		h.set("x-morph-ultra-uncached-input-remaining", "");
	}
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

function maybeGzip(body: string, status: number, h: Headers, req: Request): Response {
	if (req.headers.get("x-mock-gzip") === "1") {
		const gz = gzipSync(Buffer.from(body));
		h.set("content-encoding", "gzip");
		h.set("content-length", String(gz.byteLength));
		return new Response(gz, { status, headers: h });
	}
	return new Response(body, { status, headers: h });
}

function delayWithAbort(ms: number, signal: AbortSignal): Promise<boolean> {
	if (ms <= 0) return Promise.resolve(true);
	if (signal.aborted) return Promise.resolve(false);
	return new Promise(resolve => {
		const onAbort = () => {
			clearTimeout(timer);
			resolve(false);
		};
		const timer = setTimeout(() => {
			signal.removeEventListener("abort", onAbort);
			resolve(true);
		}, ms);
		signal.addEventListener("abort", onAbort, { once: true });
	});
}

let lastBody: any = null;
let lastHeaders: Record<string, string> = {};
let totalRequests = 0;
let streamCancelCount = 0;
let abortCount = 0;
const seen: any[] = [];
const forcedCount = new Map<string, number>();
const overloadCount = new Map<string, number>();

Bun.serve({
	hostname: "127.0.0.1",
	port: Number(Bun.env.MOCK_PORT ?? 8398),
	async fetch(req) {
		const url = new URL(req.url);
		if (url.pathname === "/__mock/last") {
			return Response.json({
				lastBody,
				lastHeaders,
				seen: seen.slice(-40),
				totalRequests,
				streamCancelCount,
				abortCount,
			});
		}
		if (url.pathname === "/__mock/reset") {
			for (const k of Object.keys(fams)) delete fams[k];
			seen.length = 0;
			forcedCount.clear();
			overloadCount.clear();
			lastBody = null;
			lastHeaders = {};
			totalRequests = 0;
			streamCancelCount = 0;
			abortCount = 0;
			return Response.json({ ok: true });
		}
		if (url.pathname === "/v1/models") {
			return Response.json({ data: [{ id: "morph-kimik31" }, { id: "morph-dsv41flash" }] });
		}

		totalRequests++;
		lastHeaders = Object.fromEntries(req.headers.entries());

		const delayMs = Number(req.headers.get("x-mock-delay-ms") ?? 0);
		if (delayMs > 0) {
			const ok = await delayWithAbort(delayMs, req.signal);
			if (!ok) {
				abortCount++;
				return new Response(null, { status: 499 });
			}
		}

		const raw = await req.text();
		let body: any;
		try {
			body = JSON.parse(raw);
		} catch {
			const h = new Headers({ "content-type": "application/json" });
			return maybeGzip(JSON.stringify({ error: { message: "invalid json" } }), 400, h, req);
		}
		if (!body || typeof body !== "object" || Array.isArray(body)) {
			const h = new Headers({ "content-type": "application/json" });
			return maybeGzip(JSON.stringify({ error: { message: "body must be object" } }), 400, h, req);
		}
		lastBody = body;

		const modelStr = typeof body.model === "string" ? body.model : "";
		const modelLower = modelStr.toLowerCase();
		const key = modelLower.includes("kimi")
			? "kimi"
			: modelLower.includes("dsv4") || modelLower.includes("deepseek")
				? "dsv4"
				: "other";

		if (key === "other") {
			const h = new Headers({ "content-type": "application/json" });
			h.set("x-morph-ultra-uncached-input-remaining", "0");
			return maybeGzip(JSON.stringify({ id: "c1", model: modelStr, passthrough: true }), 200, h, req);
		}

		const f = fam(key);
		roll(f);

		const extIn = Number(req.headers.get("x-mock-external-in-used") ?? 0);
		if (extIn > 0) f.inUsed = Math.min(IN_PER_MIN, f.inUsed + extIn);

		const forcedStatus = Number(req.headers.get("x-mock-status") ?? 0);
		if (forcedStatus >= 400) {
			const h = headers(f, req);
			seen.push({ key, status: forcedStatus, forcedStatus: true });
			return maybeGzip(JSON.stringify({ error: { message: `forced ${forcedStatus}` } }), forcedStatus, h, req);
		}

		const forcedToken = req.headers.get("x-mock-429");
		const forcedTimes = Number(req.headers.get("x-mock-429-times") ?? 1);
		if (forcedToken) {
			const n = forcedCount.get(forcedToken) ?? 0;
			if (n < forcedTimes) {
				forcedCount.set(forcedToken, n + 1);
				const h = headers(f, req);
				const ra = req.headers.get("x-mock-empty-headers") === "1" ? "" : (req.headers.get("x-mock-retry-after") ?? "1");
				h.set("retry-after", ra);
				seen.push({ key, status: 429, forced: true });
				const customBody = req.headers.get("x-mock-429-body");
				const payload =
					customBody ??
					JSON.stringify({ error: { type: "rate_limit_error", code: "rate_limit_exceeded", message: "Rate limit exceeded" } });
				return new Response(payload, { status: 429, headers: h });
			}
		}

		const overloadToken = req.headers.get("x-mock-overload");
		const overloadTimes = Number(req.headers.get("x-mock-overload-times") ?? 1);
		const overloadKey = `overload-${overloadToken}`;
		const seenOverloads = overloadCount.get(overloadKey) ?? 0;
		if (overloadToken && seenOverloads < overloadTimes) {
			overloadCount.set(overloadKey, seenOverloads + 1);
			const h = headers(f, req);
			h.set("retry-after", req.headers.get("x-mock-retry-after") ?? "2");
			seen.push({ key, status: 429, overload: true });
			return Response.json(
				{ error: { message: "Service temporarily overloaded", type: "rate_limit_error", code: "service_overloaded" } },
				{ status: 429, headers: h },
			);
		}

		const streamFormat = req.headers.get("x-mock-stream-format") ?? "chat";
		if (streamFormat === "json-error") {
			const h = headers(f, req);
			seen.push({ key, status: 400, jsonError: true });
			return Response.json({ error: { message: "bad streaming request" } }, { status: 400, headers: h });
		}

		const rawInTok = Number(body._mock_in ?? estimateInputTokens(body));
		const cachedIn = Math.min(rawInTok, Math.max(0, Number(req.headers.get("x-mock-cached-in") ?? 0)));
		const actualInOverride = req.headers.get("x-mock-actual-in");
		const uncachedInTok = actualInOverride !== null ? Number(actualInOverride) : Math.max(0, rawInTok - cachedIn);
		const outTok = Number(body.max_completion_tokens ?? body.max_tokens ?? body.max_output_tokens ?? 0);
		const actualOutOverride = req.headers.get("x-mock-actual-out");
		const actualOut = actualOutOverride !== null ? Math.max(0, Number(actualOutOverride)) : Math.min(10, outTok);

		const remIn = Math.max(0, IN_PER_MIN - f.inUsed);
		const remOut = Math.max(0, OUT_PER_MIN - f.outUsed);
		const inReady = f.burstInActive || (BURST_IN > 0 && f.burstIn >= BURST_IN - EPS);
		const outReady = f.burstOutActive || (BURST_OUT > 0 && f.burstOut >= BURST_OUT - EPS);
		const inAvail = remIn + (inReady ? f.burstIn : 0);
		const outAvail = remOut + (outReady ? f.burstOut : 0);

		if (inAvail <= EPS || outAvail <= EPS) {
			const h = headers(f, req);
			h.set("retry-after", String(Math.max(1, Math.ceil(WINDOW_MS / 4000))));
			seen.push({ key, status: 429, inTok: uncachedInTok, outTok, overMinute: true });
			return Response.json({ error: { type: "rate_limit_error", message: "minute limit" } }, { status: 429, headers: h });
		}

		const fromBaseIn = Math.min(uncachedInTok, remIn);
		f.inUsed = Math.min(IN_PER_MIN, f.inUsed + fromBaseIn);
		const overIn = uncachedInTok - fromBaseIn;
		let fromBurst = false;
		if (overIn > 0 && inReady && f.burstIn > EPS) {
			const drawIn = Math.min(overIn, f.burstIn);
			f.burstIn = Math.max(0, f.burstIn - drawIn);
			f.burstInActive = f.burstIn > EPS && f.burstIn < BURST_IN - EPS;
			fromBurst = drawIn > 0;
		}

		// Live Morph publishes x-morph-ultra-output-remaining BEFORE deducting actual completion_tokens
		// (verified on both streaming and non-streaming responses), and does not pre-reserve max_tokens.
		const chargeActualOut = () => {
			if (actualOut <= 0) return;
			roll(f);
			const rOut = Math.max(0, OUT_PER_MIN - f.outUsed);
			const fromBaseOut = Math.min(actualOut, rOut);
			f.outUsed = Math.min(OUT_PER_MIN, f.outUsed + fromBaseOut);
			const overOut = actualOut - fromBaseOut;
			const oReady = f.burstOutActive || (BURST_OUT > 0 && f.burstOut >= BURST_OUT - EPS);
			if (overOut > 0 && oReady && f.burstOut > EPS) {
				const drawOut = Math.min(overOut, f.burstOut);
				f.burstOut = Math.max(0, f.burstOut - drawOut);
				f.burstOutActive = f.burstOut > EPS && f.burstOut < BURST_OUT - EPS;
			}
		};
		seen.push({ key, status: 200, inTok: uncachedInTok, outTok, actualOut, fromBurst });

		if (body.stream) {
			const h = headers(f, req);
			h.set("content-type", "text/event-stream");
			const enc = new TextEncoder();

			if (streamFormat === "slow-chunks") {
				let timer: ReturnType<typeof setInterval> | null = null;
				let count = 0;
				const stream = new ReadableStream({
					start(controller) {
						timer = setInterval(() => {
							if (count >= 100) {
								if (timer) clearInterval(timer);
								controller.enqueue(enc.encode("data: [DONE]\n\n"));
								controller.close();
								chargeActualOut();
								return;
							}
							controller.enqueue(
								enc.encode(
									`data: ${JSON.stringify({ id: "c1", model: body.model, choices: [{ index: 0, delta: { content: `t${count++}` } }] })}\n\n`,
								),
							);
						}, 40);
					},
					cancel() {
						if (timer) clearInterval(timer);
						streamCancelCount++;
						chargeActualOut();
					},
				});
				return new Response(stream, { headers: h });
			}

			const stream = new ReadableStream({
				start(controller) {
					try {
						if (streamFormat === "messages") {
							controller.enqueue(
								enc.encode(
									`event: message_start\ndata: ${JSON.stringify({
										type: "message_start",
										message: {
											id: "m1",
											model: body.model,
											usage: {
												input_tokens: uncachedInTok,
												cache_creation_input_tokens: 5,
												cache_read_input_tokens: cachedIn,
												output_tokens: 1,
											},
										},
									})}\n\n`,
								),
							);
							controller.enqueue(
								enc.encode(
									`event: content_block_delta\ndata: ${JSON.stringify({ type: "content_block_delta", delta: { type: "text_delta", text: "hi" } })}\n\n`,
								),
							);
							controller.enqueue(
								enc.encode(
									`event: message_delta\ndata: ${JSON.stringify({ type: "message_delta", usage: { output_tokens: actualOut } })}\n\n`,
								),
							);
							controller.close();
							return;
						}
						if (streamFormat === "responses") {
							controller.enqueue(
								enc.encode(
									`event: response.output_text.delta\ndata: ${JSON.stringify({ type: "response.output_text.delta", delta: "hi" })}\n\n`,
								),
							);
							controller.enqueue(
								enc.encode(
									`event: response.completed\ndata: ${JSON.stringify({
										type: "response.completed",
										response: {
											id: "r1",
											usage: {
												input_tokens: rawInTok,
												input_tokens_details: { cached_tokens: cachedIn },
												output_tokens: actualOut,
											},
										},
									})}\n\n`,
								),
							);
							controller.close();
							return;
						}
						if (streamFormat === "large-line") {
							const bigText = "a".repeat(100_000);
							controller.enqueue(
								enc.encode(
									`data: ${JSON.stringify({
										type: "response.completed",
										response: {
											id: "r-big",
											output_text: bigText,
											usage: { input_tokens: uncachedInTok, output_tokens: actualOut },
										},
									})}\n\n`,
								),
							);
							controller.close();
							return;
						}
						if (streamFormat === "no-trailing-newline") {
							controller.enqueue(
								enc.encode(
									`data: ${JSON.stringify({ id: "c1", model: body.model, choices: [{ index: 0, delta: { content: "hi" } }] })}\n\n`,
								),
							);
							controller.enqueue(
								enc.encode(
									`data: ${JSON.stringify({ id: "c1", model: body.model, choices: [], usage: { prompt_tokens: uncachedInTok, completion_tokens: actualOut } })}`,
								),
							);
							controller.close();
							return;
						}
						for (let i = 0; i < 5; i++) {
							controller.enqueue(
								enc.encode(
									`data: ${JSON.stringify({ id: "c1", model: body.model, choices: [{ index: 0, delta: { content: `t${i}` } }] })}\n\n`,
								),
							);
						}
						if (streamFormat !== "no-usage") {
							const usageObj: Record<string, unknown> = {
								prompt_tokens: rawInTok,
								completion_tokens: actualOut,
								total_tokens: rawInTok + actualOut,
							};
							if (cachedIn > 0) usageObj.prompt_tokens_details = { cached_tokens: cachedIn };
							if (req.headers.get("x-mock-omit-uncached") !== "1") usageObj.uncached_input_tokens = uncachedInTok;
							controller.enqueue(
								enc.encode(`data: ${JSON.stringify({ id: "c1", model: body.model, choices: [], usage: usageObj })}\n\n`),
							);
						}
						controller.enqueue(enc.encode("data: [DONE]\n\n"));
						controller.close();
					} finally {
						chargeActualOut();
					}
				},
			});
			return new Response(stream, { headers: h });
		}

		// Non-streaming headers also reflect pre-completion output remaining on live Morph; charge after capturing headers.
		const h = headers(f, req);
		chargeActualOut();
		const usageObj: Record<string, unknown> = {
			prompt_tokens: actualInOverride !== null ? uncachedInTok : rawInTok,
			completion_tokens: actualOut,
			total_tokens: rawInTok + actualOut,
		};
		if (cachedIn > 0) usageObj.prompt_tokens_details = { cached_tokens: cachedIn };
		if (req.headers.get("x-mock-omit-uncached") !== "1" && actualInOverride === null) {
			usageObj.uncached_input_tokens = uncachedInTok;
		}
		return maybeGzip(
			JSON.stringify({
				id: "c1",
				model: body.model,
				choices: [{ index: 0, message: { role: "assistant", content: "ok" } }],
				usage: usageObj,
			}),
			200,
			h,
			req,
		);
	},
});

console.log(`mock-morph on :${Bun.env.MOCK_PORT ?? 8398} window=${WINDOW_MS}ms in=${IN_PER_MIN} out=${OUT_PER_MIN} burst=${BURST_IN}/${BURST_OUT}`);
