// A Wisp transport carried over ordinary HTTPS request/response.
//
// School networks block WebSocket upgrades, so this never opens one. Epoxy is
// handed a read/write byte-stream pair instead of a socket: downstream frames
// arrive on a `text/event-stream` GET, upstream bytes leave as POST bodies.
// Every packet is a normal HTTPS request to our own origin.

import { tunnelOriginFor } from "./settings.js";

const TUNNEL_PATH = "/vpn/";

function tunnelBase(origin) {
	return new URL(TUNNEL_PATH, origin).href;
}

function randomId() {
	const bytes = crypto.getRandomValues(new Uint8Array(16));
	return Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

function decodeBase64(text) {
	const bin = atob(text);
	const out = new Uint8Array(bin.length);
	for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
	return out;
}

// Parse `data:` lines out of an event-stream chunk. Returns whole frames only.
function createFrameParser(onFrame) {
	let buffer = "";
	return (chunk) => {
		buffer += chunk;
		let cut;
		while ((cut = buffer.indexOf("\n\n")) !== -1) {
			const block = buffer.slice(0, cut);
			buffer = buffer.slice(cut + 2);
			for (const line of block.split("\n")) {
				if (!line.startsWith("data: ")) continue;
				try {
					onFrame(decodeBase64(line.slice(6).trim()));
				} catch (_) {
					// A malformed frame is dropped; the stream stays open.
				}
			}
		}
	};
}

/**
 * Open a tunnel session to `origin` and return epoxy's transport shape:
 * `{ read: ReadableStream<ArrayBuffer>, write: WritableStream<Uint8Array> }`.
 * `wispUrl` is the real relay; it is only ever contacted by the Worker.
 */
export async function openHttpTunnel(origin, wispUrl, { signal } = {}) {
	const sid = randomId();
	const base = tunnelBase(origin);

	const openResponse = await fetch(`${base}open?sid=${sid}`, {
		method: "POST",
		headers: { "content-type": "application/json" },
		body: JSON.stringify({ url: wispUrl }),
		signal,
	});
	if (!openResponse.ok) {
		throw new Error(`tunnel open failed: ${openResponse.status} ${await openResponse.text()}`);
	}

	let streamController;
	let closed = false;
	const read = new ReadableStream({
		start(controller) {
			streamController = controller;
		},
		cancel() {
			closed = true;
		},
	});

	const push = createFrameParser((frame) => {
		if (closed) return;
		try {
			streamController.enqueue(frame.buffer.slice(frame.byteOffset, frame.byteOffset + frame.byteLength));
		} catch (_) {
			closed = true;
		}
	});

	// Downstream: one long-lived GET. The server keeps it open and writes frames.
	const pump = async () => {
		const response = await fetch(`${base}stream?sid=${sid}`, { signal });
		if (!response.ok || !response.body) throw new Error(`tunnel stream failed: ${response.status}`);
		const reader = response.body.getReader();
		const decoder = new TextDecoder();
		for (;;) {
			const { value, done } = await reader.read();
			if (done) break;
			push(decoder.decode(value, { stream: true }));
		}
	};
	const pumpLoop = pump().catch(() => {
		if (closed) return;
		closed = true;
		try {
			streamController.close();
		} catch (_) {
			// already closed
		}
	});

	// Upstream: each write is its own POST, so one slow packet cannot stall others.
	let sendChain = Promise.resolve();
	const write = new WritableStream({
		write(chunk) {
			if (closed) return;
			sendChain = sendChain.then(async () => {
				if (closed) return;
				const response = await fetch(`${base}send?sid=${sid}`, {
					method: "POST",
					headers: { "content-type": "application/octet-stream" },
					body: chunk,
					signal,
				});
				if (response.status === 409 || response.status === 502) closed = true;
			});
			return sendChain;
		},
		close() {
			closed = true;
			fetch(`${base}close?sid=${sid}`, { method: "POST", keepalive: true }).catch(() => {});
		},
		abort() {
			closed = true;
			fetch(`${base}close?sid=${sid}`, { method: "POST", keepalive: true }).catch(() => {});
		},
	});

	// Keep a reference so the pump's rejection is not unhandled on early teardown.
	void pumpLoop;

	return { read, write };
}

/** The shape EpoxyClient accepts as its `transport` argument. */
export function httpTunnelTransport(origin, wispUrl) {
	return () => openHttpTunnel(origin, wispUrl);
}

/**
 * A WebSocket-shaped adapter over the HTTPS tunnel, for code that expects a
 * socket to the Wisp server. The game connection needs this: it opens its own
 * Wisp stream for UDP, and a real WebSocket would hit the same upgrade block
 * the tunnel exists to avoid.
 */
export class TunnelWebSocket {
	static CONNECTING = 0;
	static OPEN = 1;
	static CLOSING = 2;
	static CLOSED = 3;

	constructor(url, { tunnelOrigin } = {}) {
		this.url = url;
		this.readyState = 0;
		this.bufferedAmount = 0;
		this.binaryType = "arraybuffer";
		this.onopen = null;
		this.onmessage = null;
		this.onerror = null;
		this.onclose = null;
		this._closed = false;
		this._origin = tunnelOrigin || tunnelOriginFor(url);
		this._start(url);
	}

	async _start(url) {
		if (!this._origin) {
			this._fail(new Error("no tunnel origin for this host"));
			return;
		}
		try {
			const { read, write } = await openHttpTunnel(this._origin, url);
			if (this._closed) return;
			this._writer = write.getWriter();
			this.readyState = 1;
			this.onopen?.({});
			this._pump(read);
		} catch (err) {
			this._fail(err);
		}
	}

	async _pump(read) {
		const reader = read.getReader();
		try {
			for (;;) {
				const { value, done } = await reader.read();
				if (done) break;
				if (this._closed) return;
				this.onmessage?.({ data: value });
			}
		} catch (err) {
			this._fail(err);
			return;
		}
		this._finish(1000);
	}

	send(data) {
		if (this.readyState !== 1 || !this._writer) return;
		const bytes = data instanceof Uint8Array ? data : new Uint8Array(data);
		this._writer.write(bytes).catch((err) => this._fail(err));
	}

	close(code = 1000) {
		if (this._closed) return;
		this._closed = true;
		this.readyState = 3;
		try {
			this._writer?.close();
		} catch (_) {
			// already gone
		}
		this.onclose?.({ code });
	}

	_finish(code) {
		if (this._closed) return;
		this._closed = true;
		this.readyState = 3;
		this.onclose?.({ code });
	}

	_fail(err) {
		if (this._closed) return;
		this._closed = true;
		this.readyState = 3;
		this.onerror?.(err);
	}
}
