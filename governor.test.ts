import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { rmSync } from "node:fs";

const HERE = import.meta.dir;

interface PairOpts {
	mockPort: number;
	govPort: number;
	windowMs: number;
	inPerMin: number;
	outPerMin: number;
	burstIn: number;
	burstOut: number;
	refillMs?: number;
	maxWaitMs?: number;
	defaultMax?: number;
	overloadDeadlineMs?: number;
	logPath: string;
}

interface Pair {
	opts: PairOpts;
	kill: () => void;
	status: () => Promise<any>;
	post: (
		body: any,
		headers?: Record<string, string>,
		path?: string,
		signal?: AbortSignal,
	) => Promise<{ status: number; text: string; ms: number; headers: Headers }>;
	postRaw: (
		raw: string,
		headers?: Record<string, string>,
		path?: string,
	) => Promise<{ status: number; text: string; ms: number; headers: Headers }>;
	waitNextWindow: () => Promise<void>;
	mockLog: () => Promise<any>;
	mockReset: () => Promise<void>;
}

async function waitFor(url: string, ms = 8000) {
	const deadline = Date.now() + ms;
	let lastErr: unknown;
	while (Date.now() < deadline) {
		try {
			const r = await fetch(url);
			if (r.ok) return await r.json();
		} catch (err) {
			lastErr = err;
		}
		await Bun.sleep(50);
	}
	throw new Error(`waitFor ${url} timed out: ${lastErr}`);
}

async function spawnPair(opts: PairOpts): Promise<Pair> {
	await Bun.write(opts.logPath, "");
	const mock = Bun.spawn(["bun", "run", `${HERE}/mock.ts`], {
		env: {
			...process.env,
			MOCK_PORT: String(opts.mockPort),
			MOCK_WINDOW_MS: String(opts.windowMs),
			MOCK_IN_PER_MIN: String(opts.inPerMin),
			MOCK_OUT_PER_MIN: String(opts.outPerMin),
			MOCK_BURST_IN: String(opts.burstIn),
			MOCK_BURST_OUT: String(opts.burstOut),
			...(opts.refillMs !== undefined ? { MOCK_REFILL_MS: String(opts.refillMs) } : {}),
		},
		stdout: "ignore",
		stderr: "inherit",
	});
	const limitObj = {
		inPerMin: opts.inPerMin,
		outPerMin: opts.outPerMin,
		burstIn: opts.burstIn,
		burstOut: opts.burstOut,
		...(opts.refillMs !== undefined ? { refillMs: opts.refillMs } : {}),
	};
	const gov = Bun.spawn(["bun", "run", `${HERE}/governor.ts`], {
		env: {
			...process.env,
			MORPH_GOVERNOR_PORT: String(opts.govPort),
			MORPH_UPSTREAM: `http://127.0.0.1:${opts.mockPort}`,
			MORPH_API_KEY: "test-key",
			MORPH_GOVERNOR_WINDOW_MS: String(opts.windowMs),
			MORPH_GOVERNOR_DEFAULT_MAX_TOKENS: String(opts.defaultMax ?? 50),
			MORPH_GOVERNOR_LIMITS_JSON: JSON.stringify({ dsv4: limitObj, kimi: limitObj }),
			MORPH_GOVERNOR_MAX_WAIT_MS: String(opts.maxWaitMs ?? 5000),
			MORPH_GOVERNOR_RETRIES: "3",
			...(opts.overloadDeadlineMs !== undefined
				? { MORPH_GOVERNOR_OVERLOAD_DEADLINE_MS: String(opts.overloadDeadlineMs) }
				: {}),
			MORPH_GOVERNOR_LOG: opts.logPath,
		},
		stdout: "ignore",
		stderr: "inherit",
	});
	await waitFor(`http://127.0.0.1:${opts.mockPort}/v1/models`);
	await waitFor(`http://127.0.0.1:${opts.govPort}/__governor/health`);

	return {
		opts,
		kill: () => {
			mock.kill();
			gov.kill();
		},
		status: () => fetch(`http://127.0.0.1:${opts.govPort}/__governor/status`).then(r => r.json()),
		mockLog: () => fetch(`http://127.0.0.1:${opts.mockPort}/__mock/last`).then(r => r.json()),
		mockReset: () => fetch(`http://127.0.0.1:${opts.mockPort}/__mock/reset`).then(() => {}),
		post: async (body, headers = {}, path = "/v1/chat/completions", signal) => {
			const t0 = Date.now();
			const r = await fetch(`http://127.0.0.1:${opts.govPort}${path}`, {
				method: "POST",
				headers: { "content-type": "application/json", ...headers },
				body: JSON.stringify(body),
				signal,
			});
			const text = await r.text();
			return { status: r.status, text, ms: Date.now() - t0, headers: r.headers };
		},
		postRaw: async (raw, headers = {}, path = "/v1/chat/completions") => {
			const t0 = Date.now();
			const r = await fetch(`http://127.0.0.1:${opts.govPort}${path}`, {
				method: "POST",
				headers: { "content-type": "application/json", ...headers },
				body: raw,
			});
			const text = await r.text();
			return { status: r.status, text, ms: Date.now() - t0, headers: r.headers };
		},
		waitNextWindow: async () => {
			await Bun.sleep(opts.windowMs + 60);
		},
	};
}

/** Exactly the governor's estimator, so test bodies size to the token, not near it. */
function exactEst(body: any): number {
	let c = 0;
	const push = (v: unknown) => {
		if (typeof v === "string") c += v.length;
		else if (Array.isArray(v)) for (const x of v) push(x);
		else if (v && typeof v === "object") c += JSON.stringify(v).length;
	};
	push(body.messages);
	return Math.max(1, Math.ceil(c / 4));
}

/** Body whose input estimate is exactly estTokens. */
function mkBody(model: string, estTokens: number, extra: Record<string, unknown> = {}) {
	const overhead = JSON.stringify({ role: "user", content: "" }).length;
	const len = Math.max(4, estTokens * 4 - overhead);
	const body = { model, messages: [{ role: "user", content: "x".repeat(len) }], ...extra };
	const got = exactEst(body);
	if (got !== estTokens) throw new Error(`mkBody sizing off: wanted ${estTokens}, got ${got}`);
	return body;
}

const main: PairOpts = {
	mockPort: 8398,
	govPort: 8399,
	windowMs: 1500,
	inPerMin: 200,
	outPerMin: 150,
	burstIn: 400,
	burstOut: 300,
	logPath: `${HERE}/.test-out/requests.jsonl`,
};

const waitPairOpts: PairOpts = {
	mockPort: 8401,
	govPort: 8402,
	windowMs: 5000,
	inPerMin: 200,
	outPerMin: 150,
	burstIn: 260,
	burstOut: 200,
	logPath: `${HERE}/.test-out/requests-wait.jsonl`,
};

const bigPairOpts: PairOpts = {
	mockPort: 8403,
	govPort: 8404,
	windowMs: 3000,
	inPerMin: 200,
	outPerMin: 150,
	burstIn: 260,
	burstOut: 200,
	maxWaitMs: 700,
	logPath: `${HERE}/.test-out/requests-big.jsonl`,
};

let p: Pair;
let waitP: Pair;
let bigP: Pair;

beforeAll(async () => {
	[p, waitP, bigP] = await Promise.all([spawnPair(main), spawnPair(waitPairOpts), spawnPair(bigPairOpts)]);
});

afterAll(() => {
	p?.kill();
	waitP?.kill();
	bigP?.kill();
});

describe("morph-governor", () => {
	test("injects max_tokens when the client omits it", async () => {
		await p.waitNextWindow();
		const r = await p.post(mkBody("morph-dsv41flash", 20));
		expect(r.status).toBe(200);
		const last = await p.mockLog();
		expect(last.lastBody.max_tokens).toBe(main.defaultMax ?? 50);
	});

	test("passes max_tokens through untouched when the client sets it", async () => {
		await p.waitNextWindow();
		const r = await p.post(mkBody("morph-dsv41flash", 20, { max_tokens: 7 }));
		expect(r.status).toBe(200);
		const last = await p.mockLog();
		expect(last.lastBody.max_tokens).toBe(7);
	});

	test("treats max_completion_tokens as the cap and injects nothing", async () => {
		await p.waitNextWindow();
		const r = await p.post(mkBody("morph-dsv41flash", 20, { max_completion_tokens: 33 }));
		expect(r.status).toBe(200);
		const last = await p.mockLog();
		expect(last.lastBody.max_completion_tokens).toBe(33);
		expect(last.lastBody.max_tokens).toBeUndefined();
		const st = await p.status();
		expect(st.recent.at(-1).outRes).toBe(33);
		expect(st.recent.at(-1).note).toBeUndefined();
	});

	test("admits from the burst reserve instead of stampeding the minute limit", async () => {
		await p.waitNextWindow();
		const first = await p.post(mkBody("morph-dsv41flash", 150, { max_tokens: 20 }));
		expect(first.status).toBe(200);
		const burst = await p.post(mkBody("morph-dsv41flash", 150, { max_tokens: 20 }));
		expect(burst.status).toBe(200);
		const st = await p.status();
		expect(st.dsv4.pending).toBe(0);
		expect(st.recent.at(-1).fromBurst).toBe(true);
	});

	test("waits for continuous refill when base bucket and reserve are both spent", async () => {
		await waitP.waitNextWindow();
		const a = await waitP.post(mkBody("morph-kimik31", 190, { max_tokens: 20 }));
		expect(a.status).toBe(200);
		const b = await waitP.post(mkBody("morph-kimik31", 260, { max_tokens: 20 }));
		expect(b.status).toBe(200);
		const afterB = await waitP.status();
		expect(afterB.recent.at(-1).fromBurst).toBe(true);
		expect(afterB.kimi.burstInput).toBeLessThan(40);
		const t0 = Date.now();
		// inNeed = min(100, 0.25*200) = 50; burstIn has ~10 left, so must wait ~1000ms for base refill (not a full 5000ms window).
		const c = await waitP.post(mkBody("morph-kimik31", 100, { max_tokens: 20 }));
		const elapsed = Date.now() - t0;
		expect(c.status).toBe(200);
		expect(elapsed).toBeGreaterThan(500);
		expect(elapsed).toBeLessThan(3500);
	}, 30000);

	test("admits oversized cached prompts and large max_tokens without local 429 or false burst drain", async () => {
		const iso = await spawnPair({
			mockPort: 8419,
			govPort: 8420,
			windowMs: 6000,
			inPerMin: 200,
			outPerMin: 100,
			burstIn: 260,
			burstOut: 150,
			defaultMax: 300, // > outPerMin + burstOut (250), mirroring Kimi max_tokens=16384 vs 6162/min
			refillMs: 30_000,
			maxWaitMs: 3000,
			logPath: `${HERE}/.test-out/requests-kimi-oversize.jsonl`,
		});
		try {
			// 1) Oversized cached prompt (inEst=1200 >> inPerMin+burstIn=460) and injected defaultMax=300 (> 250).
			const rCached = await iso.post(mkBody("morph-kimik31", 1200), {
				"x-mock-cached-in": "1180",
				"x-mock-actual-out": "12",
			});
			expect(rCached.status).toBe(200);
			expect(rCached.ms).toBeLessThan(500);
			const last = await iso.mockLog();
			expect(last.lastBody.max_tokens).toBe(300);
			let st = await iso.status();
			expect(st.recent.at(-1).inActual).toBe(20);
			expect(st.recent.at(-1).outActual).toBe(12);
			expect(st.recent.at(-1).fromBurst).toBe(false);
			expect(st.kimi.burstInput).toBe(260);
			expect(st.kimi.burstInputActive).toBe(false);
			expect(st.kimi.burstOutput).toBe(150);
			expect(st.kimi.burstOutputActive).toBe(false);
			// Post-header output deduction synced from pre-completion server header.
			expect(st.kimi.outputUsed).toBeGreaterThanOrEqual(8);
			expect(st.kimi.outputUsed).toBeLessThanOrEqual(12);

			// 2) Oversized cold prompt (inEst=1200 uncached) is still forwarded upstream instead of 0ms local 429.
			const rCold = await iso.post(mkBody("morph-kimik31", 1200, { max_tokens: 300 }), {
				"x-mock-actual-out": "260", // exhausts outPerMin (100) + burstOut (150) -> burstOut refilling!
			});
			expect(rCold.status).toBe(200);
			st = await iso.status();
			expect(st.kimi.burstInputActive).toBe(false);
			expect(st.kimi.burstInput).toBeLessThan(50); // refilling
			expect(st.kimi.burstOutputActive).toBe(false);
			expect(st.kimi.burstOutput).toBeLessThan(50); // refilling

			// 3) While BOTH burstIn and burstOut are "refilling", a large cached prompt + injected max_tokens=300
			//    must wait only for ~25% base refill (~1500ms), NOT stall for MAX_WAIT_MS or 429.
			const t0 = Date.now();
			const rWhileRefill = await iso.post(mkBody("morph-kimik31", 1000), {
				"x-mock-cached-in": "985",
				"x-mock-actual-out": "10",
			});
			const waitElapsed = Date.now() - t0;
			expect(rWhileRefill.status).toBe(200);
			expect(waitElapsed).toBeGreaterThan(800);
			expect(waitElapsed).toBeLessThan(2800);

			// 4) Immediate follow-up after right-at-threshold admission waits only for the small token deficit
			//    (10 output tokens / (100 / 6000ms) = 600ms), NOT a full 6000ms window or MAX_WAIT_MS.
			const rNext = await iso.post(mkBody("morph-kimik31", 1000), {
				"x-mock-cached-in": "990",
				"x-mock-actual-out": "8",
			});
			expect(rNext.status).toBe(200);
			expect(rNext.ms).toBeGreaterThan(400);
			expect(rNext.ms).toBeLessThan(1500);

			// 5) Once base has modest headroom (>25% + turn cost) while bursts are still refilling,
			//    cached oversized prompts run immediately without queueing.
			await Bun.sleep(1000);
			const rWarm = await iso.post(mkBody("morph-kimik31", 1000), {
				"x-mock-cached-in": "990",
				"x-mock-actual-out": "8",
			});
			expect(rWarm.status).toBe(200);
			expect(rWarm.ms).toBeLessThan(300);
			const stWarm = await iso.status();
			expect(stWarm.kimi.burstInputActive).toBe(false);
			expect(stWarm.kimi.burstInput).toBeLessThan(200); // still refilling!
		} finally {
			iso.kill();
		}
	}, 30000);

	test("absorbs an upstream quota 429: honors Retry-After, sets hold, and records codes", async () => {
		await p.waitNextWindow();
		const req = p.post(mkBody("morph-dsv41flash", 10, { max_tokens: 10 }), {
			"x-mock-429": "case-a",
			"x-mock-retry-after": "1",
		});
		await Bun.sleep(150);
		const mid = await p.status();
		expect(mid.dsv4.holdForMs).toBeGreaterThan(200);
		const r = await req;
		expect(r.status).toBe(200);
		const st = await p.status();
		const row = st.recent.at(-1);
		expect(row.attempts).toBeGreaterThanOrEqual(2);
		expect(row.holdMs).toBeGreaterThanOrEqual(900);
		expect(row.codes).toEqual(["rate_limit_exceeded"]);
		expect(typeof row.upstreamMs).toBe("number");
	}, 20000);

	test("gives up on a sustained capacity overload quickly and does not overcount holdMs or burn budget", async () => {
		await p.waitNextWindow();
		const t0 = Date.now();
		const r = await p.post(mkBody("morph-dsv41flash", 120, { max_tokens: 100 }), {
			"x-mock-overload": "ov-9",
			"x-mock-overload-times": "9",
		});
		const elapsed = Date.now() - t0;
		expect(r.status).toBe(429);
		expect(elapsed).toBeLessThan(30_000);
		const st = await p.status();
		const row = st.recent.at(-1);
		expect(row.attempts).toBe(3);
		// 3 attempts = 2 sleeps of 2000ms (the exhausted 3rd attempt does not sleep).
		expect(row.holdMs).toBe(4000);
		expect(row.upCode).toBe("service_overloaded");
		expect(row.codes).toEqual(["service_overloaded", "service_overloaded", "service_overloaded"]);
		// Upstream weather, not budget: family stays usable and failed request releases its reservation.
		expect(st.dsv4.holdForMs).toBeLessThan(1000);
		expect(st.dsv4.inputUsed).toBe(0);
		expect(st.dsv4.outputUsed).toBe(0);
	}, 40000);

	test("backs off a service_overloaded 429 without freezing the whole family", async () => {
		await p.waitNextWindow();
		const r = await p.post(mkBody("morph-dsv41flash", 10, { max_tokens: 10 }), { "x-mock-overload": "ov-1" });
		expect(r.status).toBe(200);
		const st = await p.status();
		const row = st.recent.at(-1);
		expect(row.attempts).toBeGreaterThanOrEqual(2);
		expect(row.codes).toEqual(["service_overloaded"]);
		expect(st.dsv4.holdForMs).toBeLessThan(500);
	});

	test("adopts divergent server-reported remaining over local arithmetic after settle", async () => {
		await p.waitNextWindow();
		// External client consumed 70 tokens on the server; our request uses 60 -> server reports remaining 70 (130 used).
		const r = await p.post(mkBody("morph-dsv41flash", 60, { max_tokens: 10 }), { "x-mock-external-in-used": "70" });
		expect(r.status).toBe(200);
		const st = await p.status();
		expect(st.dsv4.pending).toBe(0);
		expect(st.dsv4.serverSeen.inRemaining).toBe(70);
		expect(st.dsv4.inputUsed).toBeGreaterThanOrEqual(120);
		expect(st.dsv4.inputUsed).toBeLessThanOrEqual(130);
	});

	test("does not wipe sibling in-flight reservation when concurrent request receives headers", async () => {
		const iso = await spawnPair({
			mockPort: 8405,
			govPort: 8406,
			windowMs: 10_000,
			inPerMin: 200,
			outPerMin: 150,
			burstIn: 400,
			burstOut: 300,
			logPath: `${HERE}/.test-out/requests-conc.jsonl`,
		});
		try {
			// Fill base bucket first.
			expect((await iso.post(mkBody("morph-dsv41flash", 200, { max_tokens: 10 }))).status).toBe(200);
			// Request B is delayed (actual 150 burst); Request A finishes quickly (actual 100 burst).
			const reqB = iso.post(mkBody("morph-dsv41flash", 150, { max_tokens: 10 }), { "x-mock-delay-ms": "400" });
			await Bun.sleep(40);
			const reqA = await iso.post(mkBody("morph-dsv41flash", 100, { max_tokens: 10 }));
			expect(reqA.status).toBe(200);
			// While B is still in flight (pending === 1), B's reservation must stay intact and server sync must defer.
			const mid = await iso.status();
			expect(mid.dsv4.pending).toBe(1);
			expect(mid.dsv4.inputReserved).toBe(50);
			expect((await reqB).status).toBe(200);
			const end = await iso.status();
			expect(end.dsv4.pending).toBe(0);
			expect(end.dsv4.inputReserved).toBe(0);
			expect(end.dsv4.burstInput).toBeLessThanOrEqual(170);
		} finally {
			iso.kill();
		}
	}, 20000);

	test("spent burst clears burstActive and refuses partial refill draws, and syncs server burst state", async () => {
		const iso = await spawnPair({
			mockPort: 8407,
			govPort: 8408,
			windowMs: 15_000,
			inPerMin: 200,
			outPerMin: 150,
			burstIn: 200,
			burstOut: 200,
			refillMs: 10_000,
			maxWaitMs: 300,
			logPath: `${HERE}/.test-out/requests-burst.jsonl`,
		});
		try {
			// Exhaust full base bucket (200) + full burst (200) -> burstIn hits 0, burstInputActive must clear.
			expect((await iso.post(mkBody("morph-dsv41flash", 200, { max_tokens: 10 }))).status).toBe(200);
			expect((await iso.post(mkBody("morph-dsv41flash", 200, { max_tokens: 10 }))).status).toBe(200);
			// Wait 300ms: burst refills ~6 tokens (refilling, not usable) while base only refills ~4 tokens.
			await Bun.sleep(300);
			const stRefill = await iso.status();
			expect(stRefill.dsv4.burstInput).toBeGreaterThan(3);
			expect(stRefill.dsv4.burstInput).toBeLessThan(180);
			expect(stRefill.dsv4.burstInputActive).toBe(false);
			// A 30-token request needs 30 from base (takes ~2.25s > maxWaitMs 300ms) and must NOT draw from refilling burst.
			const blocked = await iso.post(mkBody("morph-dsv41flash", 30, { max_tokens: 10 }));
			expect(blocked.status).toBe(429);
			expect(Number(blocked.headers.get("retry-after"))).toBeGreaterThanOrEqual(1);
			expect(blocked.text).toContain("local budget wait exceeded");
			expect((await iso.status()).recent.at(-1).note).toBe("local-gate-timeout");

			// Server burst state header sync: "active" enables partial burst, "refilling" disables it.
			await Bun.sleep(1000); // >13 base tokens refilled, enough for a 10-token request
			expect(
				(
					await iso.post(mkBody("morph-dsv41flash", 10, { max_tokens: 10 }), {
						"x-mock-burst-state": "active",
						"x-mock-burst-in-remaining": "100",
					})
				).status,
			).toBe(200);
			expect((await iso.status()).dsv4.burstInputActive).toBe(true);

			expect(
				(
					await iso.post(mkBody("morph-dsv41flash", 10, { max_tokens: 10 }), {
						"x-mock-burst-state": "refilling",
						"x-mock-burst-in-remaining": "100",
					})
				).status,
			).toBe(200);
			expect((await iso.status()).dsv4.burstInputActive).toBe(false);
		} finally {
			iso.kill();
		}
	}, 20000);

	test("releases reservation on non-2xx error even without Morph headers and preserves serverSeen", async () => {
		await p.waitNextWindow();
		// Populate serverSeen first.
		expect((await p.post(mkBody("morph-dsv41flash", 20, { max_tokens: 10 }))).status).toBe(200);
		const before = await p.status();
		expect(before.dsv4.serverSeen.inRemaining).toBe(180);

		// Headerless 502 must release its reservation and keep previous serverSeen intact.
		const errRes = await p.post(mkBody("morph-dsv41flash", 150, { max_tokens: 100 }), {
			"x-mock-status": "502",
			"x-mock-no-morph-headers": "1",
		});
		expect(errRes.status).toBe(502);
		const after = await p.status();
		expect(after.dsv4.inputUsed).toBeLessThanOrEqual(20);
		expect(after.dsv4.inputReserved).toBe(0);
		expect(after.dsv4.outputUsed).toBeLessThanOrEqual(10);
		expect(after.dsv4.outputReserved).toBe(0);
		expect(after.dsv4.serverSeen.inRemaining).toBe(180);
	});

	test("subtracts cached prompt tokens and parses /v1/messages and /v1/responses streaming usage", async () => {
		await p.waitNextWindow();
		// 1) OpenAI chat cached_tokens fallback (without uncached_input_tokens).
		const rChat = await p.post(mkBody("morph-dsv41flash", 100, { max_tokens: 20 }), {
			"x-mock-cached-in": "80",
			"x-mock-omit-uncached": "1",
			"x-mock-no-morph-headers": "1",
		});
		expect(rChat.status).toBe(200);
		let st = await p.status();
		expect(st.recent.at(-1).inActual).toBe(20);
		expect(st.dsv4.inputUsed).toBeGreaterThanOrEqual(15);
		expect(st.dsv4.inputUsed).toBeLessThanOrEqual(20);

		// 2) Anthropic /v1/messages SSE (message_start message.usage + message_delta usage).
		await p.waitNextWindow();
		const rMsg = await p.post(
			mkBody("morph-dsv41flash", 40, { max_tokens: 30, stream: true }),
			{
				"x-mock-stream-format": "messages",
				"x-mock-cached-in": "20",
				"x-mock-no-morph-headers": "1",
			},
			"/v1/messages",
		);
		expect(rMsg.status).toBe(200);
		st = await p.status();
		// uncached (20) + cache_creation_input_tokens (5) = 25; output = 10.
		expect(st.recent.at(-1).inActual).toBe(25);
		expect(st.recent.at(-1).outActual).toBe(10);
		expect(st.dsv4.inputUsed).toBeGreaterThanOrEqual(20);
		expect(st.dsv4.inputUsed).toBeLessThanOrEqual(25);
		expect(st.dsv4.outputUsed).toBeGreaterThanOrEqual(7);
		expect(st.dsv4.outputUsed).toBeLessThanOrEqual(10);

		// 3) OpenAI /v1/responses SSE (response.completed response.usage).
		await p.waitNextWindow();
		const rResp = await p.post(
			mkBody("morph-dsv41flash", 50, { max_output_tokens: 25, stream: true }),
			{
				"x-mock-stream-format": "responses",
				"x-mock-cached-in": "35",
				"x-mock-no-morph-headers": "1",
			},
			"/v1/responses",
		);
		expect(rResp.status).toBe(200);
		st = await p.status();
		expect(st.recent.at(-1).inActual).toBe(15);
		expect(st.recent.at(-1).outActual).toBe(10);
		expect(st.dsv4.inputUsed).toBeGreaterThanOrEqual(10);
		expect(st.dsv4.inputUsed).toBeLessThanOrEqual(15);
		expect(st.dsv4.outputUsed).toBeGreaterThanOrEqual(7);
		expect(st.dsv4.outputUsed).toBeLessThanOrEqual(10);
	}, 20000);

	test("streams SSE bytes intact, handles >64KB frames, unterminated final lines, and usage-free resync", async () => {
		await p.waitNextWindow();
		// Standard SSE
		const r = await p.post(mkBody("morph-dsv41flash", 20, { max_tokens: 40, stream: true }));
		expect(r.status).toBe(200);
		const frames = r.text.split("\n\n").filter(f => f.startsWith("data:"));
		expect(frames.length).toBe(7);
		expect(r.text).toContain('"content":"t0"');
		expect(r.text).toContain('"content":"t4"');
		expect(r.text.trimEnd().endsWith("[DONE]")).toBe(true);
		let st = await p.status();
		expect(st.recent.at(-1).stream).toBe(true);
		expect(st.recent.at(-1).outActual).toBe(10);
		expect(st.dsv4.outputUsed).toBeGreaterThanOrEqual(7);
		expect(st.dsv4.outputUsed).toBeLessThanOrEqual(10);

		// >64KB SSE frame (100KB) must still extract usage without truncation.
		await p.waitNextWindow();
		const rBig = await p.post(mkBody("morph-dsv41flash", 20, { max_tokens: 40, stream: true }), {
			"x-mock-stream-format": "large-line",
			"x-mock-no-morph-headers": "1",
		});
		expect(rBig.status).toBe(200);
		expect(rBig.text.length).toBeGreaterThan(100_000);
		st = await p.status();
		expect(st.recent.at(-1).inActual).toBe(20);
		expect(st.recent.at(-1).outActual).toBe(10);

		// Final SSE line without trailing newline must still be parsed on EOF flush.
		await p.waitNextWindow();
		const rTail = await p.post(mkBody("morph-dsv41flash", 20, { max_tokens: 40, stream: true }), {
			"x-mock-stream-format": "no-trailing-newline",
			"x-mock-no-morph-headers": "1",
		});
		expect(rTail.status).toBe(200);
		st = await p.status();
		expect(st.recent.at(-1).inActual).toBe(20);
		expect(st.recent.at(-1).outActual).toBe(10);

		// Stream with no usage frame still resyncs uncached input from Morph headers.
		await p.waitNextWindow();
		const rNoUsage = await p.post(mkBody("morph-dsv41flash", 100, { max_tokens: 20, stream: true }), {
			"x-mock-stream-format": "no-usage",
			"x-mock-cached-in": "90",
		});
		expect(rNoUsage.status).toBe(200);
		st = await p.status();
		expect(st.recent.at(-1).inActual).toBeUndefined();
		expect(st.dsv4.inputUsed).toBeGreaterThanOrEqual(7);
		expect(st.dsv4.inputUsed).toBeLessThanOrEqual(10);
	}, 20000);

	test("cancels upstream stream and settles when client disconnects mid-stream", async () => {
		await p.waitNextWindow();
		const beforeCancel = (await p.mockLog()).streamCancelCount;
		const ac = new AbortController();
		const res = await fetch(`http://127.0.0.1:${main.govPort}/v1/chat/completions`, {
			method: "POST",
			headers: {
				"content-type": "application/json",
				"x-mock-stream-format": "slow-chunks",
			},
			body: JSON.stringify(mkBody("morph-dsv41flash", 20, { max_tokens: 40, stream: true })),
			signal: ac.signal,
		});
		expect(res.status).toBe(200);
		const reader = res.body!.getReader();
		const first = await reader.read();
		expect(first.done).toBe(false);
		ac.abort();
		await reader.cancel().catch(() => {});
		await Bun.sleep(200);
		const st = await p.status();
		expect(st.dsv4.pending).toBe(0);
		const afterCancel = (await p.mockLog()).streamCancelCount;
		expect(afterCancel).toBeGreaterThan(beforeCancel);
	}, 15000);

	test("client abort during acquire() never reaches upstream, and abort during callUpstream() cancels fetch", async () => {
		const iso = await spawnPair({
			mockPort: 8409,
			govPort: 8410,
			windowMs: 5000,
			inPerMin: 200,
			outPerMin: 150,
			burstIn: 200,
			burstOut: 200,
			logPath: `${HERE}/.test-out/requests-abort.jsonl`,
		});
		try {
			await iso.waitNextWindow();
			// 1) Abort during callUpstream() cancels upstream and releases reservation.
			const acUp = new AbortController();
			setTimeout(() => acUp.abort(), 150);
			let threw = false;
			try {
				await iso.post(
					mkBody("morph-dsv41flash", 100, { max_tokens: 50 }),
					{ "x-mock-delay-ms": "1500" },
					"/v1/chat/completions",
					acUp.signal,
				);
			} catch {
				threw = true;
			}
			expect(threw).toBe(true);
			await Bun.sleep(150);
			expect((await iso.mockLog()).abortCount).toBeGreaterThanOrEqual(1);
			let st = await iso.status();
			expect(st.dsv4.pending).toBe(0);
			expect(st.dsv4.inputUsed).toBe(0);

			// 2) Abort while queued in acquire() never calls upstream.
			await iso.waitNextWindow();
			expect((await iso.post(mkBody("morph-kimik31", 200, { max_tokens: 10 }))).status).toBe(200);
			expect((await iso.post(mkBody("morph-kimik31", 200, { max_tokens: 10 }))).status).toBe(200);
			const reqsBefore = (await iso.mockLog()).totalRequests;
			const acQueue = new AbortController();
			setTimeout(() => acQueue.abort(), 150);
			threw = false;
			try {
				await iso.post(mkBody("morph-kimik31", 100, { max_tokens: 10 }), {}, "/v1/chat/completions", acQueue.signal);
			} catch {
				threw = true;
			}
			expect(threw).toBe(true);
			await Bun.sleep(150);
			expect((await iso.mockLog()).totalRequests).toBe(reqsBefore);
			st = await iso.status();
			expect(st.kimi.pending).toBe(0);
			expect(st.recent.at(-1).note).toBe("client-aborted");
		} finally {
			iso.kill();
		}
	}, 25000);

	test("settle() accounts for underestimated input, avoids false burst drain on cached hits, and charges retried requests", async () => {
		const iso = await spawnPair({
			mockPort: 8411,
			govPort: 8412,
			windowMs: 10_000,
			inPerMin: 200,
			outPerMin: 150,
			burstIn: 400,
			burstOut: 300,
			logPath: `${HERE}/.test-out/requests-settle.jsonl`,
		});
		try {
			// 1) Underestimated input (inEst=50, actualIn=140) must NOT be capped at 50.
			expect(
				(
					await iso.post(mkBody("morph-dsv41flash", 50, { max_tokens: 10 }), {
						"x-mock-actual-in": "140",
						"x-mock-no-morph-headers": "1",
					})
				).status,
			).toBe(200);
			let st = await iso.status();
			expect(st.dsv4.inputUsed).toBeGreaterThanOrEqual(135);
			expect(st.dsv4.inputUsed).toBeLessThanOrEqual(140);

			// 2) Cached follow-up whose raw inEst exceeds remaining base bucket does NOT drain burst.
			expect(
				(
					await iso.post(mkBody("morph-dsv41flash", 150, { max_tokens: 10 }), {
						"x-mock-cached-in": "110",
						"x-mock-no-morph-headers": "1",
					})
				).status,
			).toBe(200);
			st = await iso.status();
			expect(st.dsv4.inputUsed).toBeGreaterThanOrEqual(170);
			expect(st.dsv4.inputUsed).toBeLessThanOrEqual(185);
			expect(st.dsv4.burstInput).toBe(400);
			expect(st.dsv4.burstInputActive).toBe(false);

			// 3) 429 retry charges actuals when upstream accepts the retry.
			await iso.waitNextWindow();
			const rRetry = await iso.post(mkBody("morph-dsv41flash", 40, { max_tokens: 10 }), {
				"x-mock-429": "cross-win",
				"x-mock-retry-after": "1",
				"x-mock-no-morph-headers": "1",
			});
			expect(rRetry.status).toBe(200);
			st = await iso.status();
			expect(st.dsv4.inputUsed).toBeGreaterThanOrEqual(35);
			expect(st.dsv4.inputUsed).toBeLessThanOrEqual(40);
		} finally {
			iso.kill();
		}
	}, 25000);

	test("wakes queued waiter immediately on settle(), respects holdUntil deadline, and caps base64 image estimates", async () => {
		// 1) Wakeup on settle(): exhaust burstIn=0, then 4 delayed requests hold 100% of base input (4*50=200);
		//    5th request queues and must wake when the delayed requests settle (~250ms), not wait 5000ms.
		const wakeIso = await spawnPair({
			mockPort: 8421,
			govPort: 8422,
			windowMs: 10_000,
			inPerMin: 200,
			outPerMin: 150,
			burstIn: 0,
			burstOut: 0,
			logPath: `${HERE}/.test-out/requests-wake.jsonl`,
		});
		try {
			const holders = Array.from({ length: 4 }, () =>
				wakeIso.post(mkBody("morph-dsv41flash", 50, { max_tokens: 10 }), {
					"x-mock-delay-ms": "250",
					"x-mock-cached-in": "45",
				}),
			);
			await Bun.sleep(40);
			const tB = Date.now();
			const reqB = wakeIso.post(mkBody("morph-dsv41flash", 50, { max_tokens: 10 }));
			const results = await Promise.all([...holders, reqB]);
			const elapsedB = Date.now() - tB;
			for (const r of results) expect(r.status).toBe(200);
			expect(elapsedB).toBeGreaterThan(150);
			expect(elapsedB).toBeLessThan(1500);
			const stWake = await wakeIso.status();
			expect(stWake.recent.at(-1).waitMs).toBeGreaterThan(100);
		} finally {
			wakeIso.kill();
		}

		// 2) holdUntil respects MAX_WAIT_MS deadline (700ms on bigP) instead of waiting 5s.
		await bigP.waitNextWindow();
		const holder = bigP.post(mkBody("morph-kimik31", 10, { max_tokens: 10 }), {
			"x-mock-429": "long-hold",
			"x-mock-retry-after": "5",
		});
		await Bun.sleep(100);
		const blocked = await bigP.post(mkBody("morph-kimik31", 10, { max_tokens: 10 }));
		expect(blocked.status).toBe(429);
		expect(blocked.ms).toBeLessThan(1800);
		await holder;

		// 3) Base64 image data URI does not inflate inEst by raw base64 length.
		const imgPair = await spawnPair({
			mockPort: 8413,
			govPort: 8414,
			windowMs: 3000,
			inPerMin: 3000,
			outPerMin: 500,
			burstIn: 3000,
			burstOut: 500,
			logPath: `${HERE}/.test-out/requests-img.jsonl`,
		});
		try {
			const bigBase64 = "A".repeat(400_000); // raw would be 100,000 tokens >> 6,000 max capacity
			const rImg = await imgPair.post({
				model: "morph-dsv41flash",
				max_tokens: 20,
				messages: [
					{
						role: "user",
						content: [
							{ type: "text", text: "describe" },
							{ type: "image_url", image_url: { url: `data:image/png;base64,${bigBase64}` } },
						],
					},
				],
				_mock_in: 50,
			});
			expect(rImg.status).toBe(200);
			const stImg = await imgPair.status();
			expect(stImg.recent.at(-1).inEst).toBeLessThan(2000);
		} finally {
			imgPair.kill();
		}
	}, 30000);

	test("holdUntil is never shortened, overload deadline does not overshoot, and empty headers are ignored", async () => {
		const iso = await spawnPair({
			mockPort: 8415,
			govPort: 8416,
			windowMs: 5000,
			inPerMin: 200,
			outPerMin: 150,
			burstIn: 400,
			burstOut: 300,
			overloadDeadlineMs: 2500,
			logPath: `${HERE}/.test-out/requests-hold.jsonl`,
		});
		try {
			await iso.waitNextWindow();
			// 1) Shorter concurrent quota 429 must NOT shorten a 4s hold to 1s.
			const longReq = iso.post(mkBody("morph-dsv41flash", 10, { max_tokens: 10 }), {
				"x-mock-429": "hold-long",
				"x-mock-retry-after": "4",
			});
			await Bun.sleep(100);
			const shortReq = iso.post(mkBody("morph-dsv41flash", 10, { max_tokens: 10 }), {
				"x-mock-429": "hold-short",
				"x-mock-retry-after": "1",
			});
			await Bun.sleep(150);
			const stMid = await iso.status();
			expect(stMid.dsv4.holdForMs).toBeGreaterThan(2500);
			await Promise.all([longReq, shortReq]);

			// 2) Overload deadline (2500ms) with Retry-After: 2s sleeps once (2s), stops on attempt 2 (would overshoot to 4s).
			await iso.waitNextWindow();
			const ov = await iso.post(mkBody("morph-dsv41flash", 10, { max_tokens: 10 }), {
				"x-mock-overload": "tight-deadline",
				"x-mock-overload-times": "5",
				"x-mock-retry-after": "2",
			});
			expect(ov.status).toBe(429);
			expect(ov.ms).toBeLessThan(3200);
			const ovRow = (await iso.status()).recent.at(-1);
			expect(ovRow.attempts).toBe(2);
			expect(ovRow.holdMs).toBe(2000);

			// 3) Empty remaining & retry-after headers are ignored (not parsed as 0).
			await iso.waitNextWindow();
			const rEmpty = await iso.post(mkBody("morph-dsv41flash", 30, { max_tokens: 10 }), {
				"x-mock-empty-headers": "1",
			});
			expect(rEmpty.status).toBe(200);
			const stEmpty = await iso.status();
			expect(stEmpty.dsv4.inputUsed).toBeGreaterThanOrEqual(25); // NOT 200 (lim - 0)!
			expect(stEmpty.dsv4.inputUsed).toBeLessThanOrEqual(30);
			expect(stEmpty.dsv4.serverSeen.inRemaining).toBeUndefined();
		} finally {
			iso.kill();
		}
	}, 30000);

	test("handles non-object JSON, non-string model, gzipped invalid JSON, x-api-key, JSON stream errors, and unknown models", async () => {
		await p.waitNextWindow();
		// 1) Non-object valid JSON and non-string model must not crash with 500.
		for (const raw of ["null", "[]", '"hello"', "123", JSON.stringify({ model: 123, messages: [] })]) {
			const r = await p.postRaw(raw);
			expect(r.status).not.toBe(500);
		}

		// 2) Malformed JSON receiving gzipped upstream error strips content-encoding and decodes cleanly.
		const rGz = await p.postRaw("{not valid json", { "x-mock-gzip": "1" });
		expect(rGz.status).toBe(400);
		expect(rGz.headers.get("content-encoding")).toBeNull();
		expect(JSON.parse(rGz.text).error.message).toBe("invalid json");

		// 3) Anthropic /v1/messages with client x-api-key must NOT inject Authorization: Bearer.
		await p.waitNextWindow();
		const rAnt = await p.post(
			mkBody("morph-dsv41flash", 20, { max_tokens: 10 }),
			{ "x-api-key": "client-anthropic-key" },
			"/v1/messages",
		);
		expect(rAnt.status).toBe(200);
		const lastAnt = await p.mockLog();
		expect(lastAnt.lastHeaders["x-api-key"]).toBe("client-anthropic-key");
		expect(lastAnt.lastHeaders["authorization"]).toBeUndefined();

		// 4) stream: true receiving JSON 400 error is logged as stream: false and releases budget.
		await p.waitNextWindow();
		const rStreamErr = await p.post(mkBody("morph-dsv41flash", 80, { max_tokens: 50, stream: true }), {
			"x-mock-stream-format": "json-error",
			"x-mock-no-morph-headers": "1",
		});
		expect(rStreamErr.status).toBe(400);
		let st = await p.status();
		expect(st.recent.at(-1).stream).toBe(false);
		expect(st.dsv4.inputUsed).toBe(0);

		// 5) Unrecognized model passes through without polluting dsv4 ledger or serverSeen.
		await p.waitNextWindow();
		expect((await p.post(mkBody("morph-dsv41flash", 25, { max_tokens: 10 }))).status).toBe(200);
		const rUnknown = await p.post({ model: "morph-v3-fast", messages: [{ role: "user", content: "hi" }] });
		expect(rUnknown.status).toBe(200);
		expect(JSON.parse(rUnknown.text).passthrough).toBe(true);
		st = await p.status();
		expect(st.dsv4.inputUsed).toBeGreaterThanOrEqual(15);
		expect(st.dsv4.inputUsed).toBeLessThanOrEqual(25);
		expect(st.dsv4.serverSeen.inRemaining).toBe(175); // NOT overwritten to 0 by unknown model!
	}, 20000);

	test("starts cleanly with unwritable LOG_PATH, honors STATE_DIRECTORY, and releases budget on 502 network error", async () => {
		// 1) Unwritable LOG_PATH must not crash startup + unreachable upstream returns 502 and releases budget.
		const deadGov = Bun.spawn(["bun", "run", `${HERE}/governor.ts`], {
			env: {
				...process.env,
				MORPH_GOVERNOR_PORT: "8417",
				MORPH_UPSTREAM: "http://127.0.0.1:1",
				MORPH_GOVERNOR_LOG: "/dev/null/impossible/requests.jsonl",
				MORPH_GOVERNOR_DEFAULT_MAX_TOKENS: "50",
			},
			stdout: "ignore",
			stderr: "ignore",
		});
		try {
			await waitFor("http://127.0.0.1:8417/__governor/health");
			const r = await fetch("http://127.0.0.1:8417/v1/chat/completions", {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify(mkBody("morph-dsv41flash", 100, { max_tokens: 50 })),
			});
			expect(r.status).toBe(502);
			const st = await fetch("http://127.0.0.1:8417/__governor/status").then(x => x.json());
			expect(st.dsv4.pending).toBe(0);
			expect(st.dsv4.inputUsed).toBe(0);
			expect(st.dsv4.outputUsed).toBe(0);
			// Ungoverned path network error also returns 502 cleanly (not 500).
			const rModels = await fetch("http://127.0.0.1:8417/v1/models");
			expect(rModels.status).toBe(502);
		} finally {
			deadGov.kill();
		}

		// 2) STATE_DIRECTORY is used when MORPH_GOVERNOR_LOG is unset.
		const stateDir = `${HERE}/.test-out/state-dir-check`;
		rmSync(stateDir, { recursive: true, force: true });
		const cleanEnv = { ...process.env };
		delete cleanEnv.MORPH_GOVERNOR_LOG;
		const stateGov = Bun.spawn(["bun", "run", `${HERE}/governor.ts`], {
			env: {
				...cleanEnv,
				MORPH_GOVERNOR_PORT: "8418",
				MORPH_UPSTREAM: `http://127.0.0.1:${main.mockPort}`,
				STATE_DIRECTORY: stateDir,
			},
			stdout: "ignore",
			stderr: "inherit",
		});
		try {
			await waitFor("http://127.0.0.1:8418/__governor/health");
			const r = await fetch("http://127.0.0.1:8418/v1/chat/completions", {
				method: "POST",
				headers: { "content-type": "application/json" },
				body: JSON.stringify(mkBody("morph-dsv41flash", 10, { max_tokens: 10 })),
			});
			expect(r.status).toBe(200);
			const logText = await Bun.file(`${stateDir}/requests.jsonl`).text();
			expect(logText.trim().length).toBeGreaterThan(0);
			expect(JSON.parse(logText.trim()).status).toBe(200);
		} finally {
			stateGov.kill();
		}
	}, 20000);

	test("passes ungoverned paths through", async () => {
		const r = await fetch(`http://127.0.0.1:${main.govPort}/v1/models`);
		expect(r.status).toBe(200);
		const j = await r.json();
		expect(j.data.length).toBe(2);
	});

	test("writes one jsonl row per request", async () => {
		const text = await Bun.file(main.logPath).text();
		const rows = text.trim().split("\n").filter(Boolean).map(l => JSON.parse(l));
		expect(rows.length).toBeGreaterThanOrEqual(7);
		for (const row of rows) {
			expect(typeof row.model).toBe("string");
			expect(typeof row.status).toBe("number");
			expect(typeof row.ms).toBe("number");
		}
	});
});
