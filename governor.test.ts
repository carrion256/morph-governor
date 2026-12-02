import { afterAll, beforeAll, describe, expect, test } from "bun:test";

const HERE = import.meta.dir;

interface PairOpts {
	mockPort: number;
	govPort: number;
	windowMs: number;
	inPerMin: number;
	outPerMin: number;
	burstIn: number;
	burstOut: number;
	maxWaitMs?: number;
	defaultMax?: number;
	logPath: string;
}

interface Pair {
	opts: PairOpts;
	kill: () => void;
	status: () => Promise<any>;
	post: (body: any, headers?: Record<string, string>) => Promise<{ status: number; text: string; ms: number; headers: Headers }>;
	waitNextWindow: () => Promise<void>;
	mockLog: () => Promise<any>;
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
		},
		stdout: "ignore",
		stderr: "inherit",
	});
	const gov = Bun.spawn(["bun", "run", `${HERE}/governor.ts`], {
		env: {
			...process.env,
			MORPH_GOVERNOR_PORT: String(opts.govPort),
			MORPH_UPSTREAM: `http://127.0.0.1:${opts.mockPort}`,
			MORPH_API_KEY: "test-key",
			MORPH_GOVERNOR_WINDOW_MS: String(opts.windowMs),
			MORPH_GOVERNOR_DEFAULT_MAX_TOKENS: String(opts.defaultMax ?? 50),
			MORPH_GOVERNOR_LIMITS_JSON: JSON.stringify({
				dsv4: { inPerMin: opts.inPerMin, outPerMin: opts.outPerMin, burstIn: opts.burstIn, burstOut: opts.burstOut },
				kimi: { inPerMin: opts.inPerMin, outPerMin: opts.outPerMin, burstIn: opts.burstIn, burstOut: opts.burstOut },
			}),
			MORPH_GOVERNOR_MAX_WAIT_MS: String(opts.maxWaitMs ?? 5000),
			MORPH_GOVERNOR_RETRIES: "3",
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
		post: async (body, headers = {}) => {
			const t0 = Date.now();
			const r = await fetch(`http://127.0.0.1:${opts.govPort}/v1/chat/completions`, {
				method: "POST",
				headers: { "content-type": "application/json", ...headers },
				body: JSON.stringify(body),
			});
			const text = await r.text();
			return { status: r.status, text, ms: Date.now() - t0, headers: r.headers };
		},
		waitNextWindow: async () => {
			await Bun.sleep(opts.windowMs - (Date.now() % opts.windowMs) + 40);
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

	test("waits for the next window when minute and reserve are both spent", async () => {
		await waitP.waitNextWindow();
		const a = await waitP.post(mkBody("morph-kimik31", 190, { max_tokens: 20 }));
		expect(a.status).toBe(200);
		const b = await waitP.post(mkBody("morph-kimik31", 260, { max_tokens: 20 }));
		expect(b.status).toBe(200);
		const afterB = await waitP.status();
		expect(afterB.recent.at(-1).fromBurst).toBe(true);
		expect(afterB.kimi.burstInput).toBeLessThan(40);
		const t0 = Date.now();
		const c = await waitP.post(mkBody("morph-kimik31", 100, { max_tokens: 20 }));
		const elapsed = Date.now() - t0;
		expect(c.status).toBe(200);
		expect(elapsed).toBeGreaterThan(500);
	}, 30000);

	test("refuses a request larger than a whole window of capacity, with Retry-After", async () => {
		await bigP.waitNextWindow();
		const r = await bigP.post(mkBody("morph-dsv41flash", 2000, { max_tokens: 20 }));
		expect(r.status).toBe(429);
		expect(r.headers.get("retry-after")).toBeTruthy();
		expect(r.text).toContain("local budget wait exceeded");
		const st = await bigP.status();
		expect(st.recent.at(-1).note).toBe("local-gate-timeout");
	}, 20000);

	test("absorbs an upstream 429: honors Retry-After and retries internally", async () => {
		await p.waitNextWindow();
		const r = await p.post(mkBody("morph-dsv41flash", 10, { max_tokens: 10 }), { "x-mock-429": "case-a" });
		expect(r.status).toBe(200);
		const st = await p.status();
		const row = st.recent.at(-1);
		expect(row.attempts).toBeGreaterThanOrEqual(2);
		expect(row.holdMs).toBeGreaterThanOrEqual(900);
	}, 20000);

	test("gives up on a sustained capacity overload quickly so the caller can fall back", async () => {
		await p.waitNextWindow();
		const t0 = Date.now();
		// A sustained overload: the client needs its 429 back while its own fallback is still useful.
		const r = await p.post(mkBody("morph-dsv41flash", 10, { max_tokens: 10 }), {
			"x-mock-overload": "ov-9",
			"x-mock-overload-times": "9",
		});
		const elapsed = Date.now() - t0;
		expect(r.status).toBe(429);
		expect(elapsed).toBeLessThan(30_000);
		const row = (await p.status()).recent.at(-1);
		expect(row.attempts).toBe(3);
		expect(row.upCode).toBe("service_overloaded");
		expect(row.codes).toEqual(["service_overloaded", "service_overloaded", "service_overloaded"]);
		// It is upstream weather, not budget: the family must stay usable.
		expect((await p.status()).dsv4.holdForMs).toBeLessThan(1000);
	}, 40000);

	test("backs off a service_overloaded 429 without freezing the whole family", async () => {
		await p.waitNextWindow();
		const r = await p.post(mkBody("morph-dsv41flash", 10, { max_tokens: 10 }), { "x-mock-overload": "ov-1" });
		expect(r.status).toBe(200);
		const st = await p.status();
		const row = st.recent.at(-1);
		expect(row.attempts).toBeGreaterThanOrEqual(2);
		// The transient overload must not leave a family-wide hold behind.
		expect(st.dsv4.holdForMs).toBeLessThan(500);
	});

	test("adopts server-reported remaining over local arithmetic", async () => {
		await p.waitNextWindow();
		await p.post(mkBody("morph-dsv41flash", 60, { max_tokens: 10 }));
		const st = await p.status();
		expect(st.dsv4.serverSeen.inRemaining).toBeGreaterThanOrEqual(0);
		expect(Math.round(st.dsv4.inputUsed)).toBe(main.inPerMin - Math.round(st.dsv4.serverSeen.inRemaining));
		expect(st.dsv4.inputUsed).toBeGreaterThan(0);
	});

	test("streams SSE bytes intact and settles output from the usage frame", async () => {
		await p.waitNextWindow();
		const r = await p.post(mkBody("morph-dsv41flash", 20, { max_tokens: 40, stream: true }));
		expect(r.status).toBe(200);
		const frames = r.text.split("\n\n").filter(f => f.startsWith("data:"));
		expect(frames.length).toBe(7);
		expect(r.text).toContain('"content":"t0"');
		expect(r.text).toContain('"content":"t4"');
		expect(r.text.trimEnd().endsWith("[DONE]")).toBe(true);
		const st = await p.status();
		const row = st.recent.at(-1);
		expect(row.stream).toBe(true);
		expect(row.outActual).toBe(10);
		expect(row.status).toBe(200);
	});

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