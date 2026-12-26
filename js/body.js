// What a node in this process (index.js) and one in this page (page.js) share: a request's body as they take it, and the
// answers that have none.

export const NO_BODY = new Set([204, 205, 304]);

/** Text and bytes as they are; anything else fetch() takes (a Blob, a stream, a buffer) as bytes. */
export const plainBody = async (body) => (body == null || typeof body === "string" || body instanceof Uint8Array ? body : new Uint8Array(await new Response(body).arrayBuffer()));
