// cQlite Storage TypeScript SDK — SigV4 S3 client, zero dependencies.
// Works in Node 18+ and browsers (WebCrypto + fetch).
//
//   import { Client } from "./client.ts";
//   const c = new Client({ endpoint: "http://127.0.0.1:9000",
//     accessKey: "mykey", secretKey: "mysecret" });
//   await c.createBucket("media");
//   await c.putObject("media", "hello.txt", "hello");
//   const bytes = await c.getObject("media", "hello.txt");

export interface ClientOptions {
  endpoint: string;
  accessKey: string;
  secretKey: string;
  region?: string;
}

export interface SignOptions {
  method: string;
  url: string;
  headers?: Record<string, string>;
  body?: string | Uint8Array;
  accessKey: string;
  secretKey: string;
  region?: string;
  service?: string;
  /** Amz date "YYYYMMDDTHHMMSSZ"; defaults to now. */
  amzDate?: string;
  /** Payload hash override (e.g. "UNSIGNED-PAYLOAD"). */
  payloadHash?: string;
}

export interface SignedRequest {
  authorization: string;
  signature: string;
  signedHeaders: string;
  amzDate: string;
  payloadHash: string;
  canonicalRequest: string;
}

const enc = new TextEncoder();

function hex(buf: ArrayBuffer): string {
  return Array.from(new Uint8Array(buf))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

export async function sha256Hex(data: string | Uint8Array): Promise<string> {
  const buf = typeof data === "string" ? enc.encode(data) : data;
  return hex(await crypto.subtle.digest("SHA-256", buf as BufferSource));
}

async function hmac(key: BufferSource, data: string): Promise<ArrayBuffer> {
  const k = await crypto.subtle.importKey(
    "raw", key, { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  return crypto.subtle.sign("HMAC", k, enc.encode(data));
}

export function uriEncode(s: string): string {
  return encodeURIComponent(s).replace(/[!'()*]/g, (c) =>
    "%" + c.charCodeAt(0).toString(16).toUpperCase());
}

function canonicalQuery(url: URL): string {
  return Array.from(url.searchParams.entries())
    .map(([k, v]) => [uriEncode(k), uriEncode(v)] as const)
    .sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : a[1] < b[1] ? -1 : 1))
    .map(([k, v]) => k + "=" + v)
    .join("&");
}

async function signingKey(secret: string, date: string, region: string, service: string): Promise<ArrayBuffer> {
  let k = await hmac(enc.encode("AWS4" + secret), date);
  k = await hmac(k, region);
  k = await hmac(k, service);
  k = await hmac(k, "aws4_request");
  return k;
}

/** Sign one request (header auth). Pure given amzDate — used by the
 *  AWS SigV4 test-vector unit test. */
export async function signV4(opts: SignOptions): Promise<SignedRequest> {
  const url = new URL(opts.url);
  const region = opts.region ?? "us-east-1";
  const service = opts.service ?? "s3";
  const amzDate = opts.amzDate ??
    new Date().toISOString().replace(/[:-]|\.\d{3}/g, "");
  const date = amzDate.slice(0, 8);
  const payloadHash = opts.payloadHash ?? (await sha256Hex(opts.body ?? ""));
  const headers: Record<string, string> = {};
  for (const [k, v] of Object.entries(opts.headers ?? {})) {
    headers[k.toLowerCase()] = v.trim().replace(/\s+/g, " ");
  }
  if (!headers["host"]) headers["host"] = url.host;
  const signed = Object.keys(headers).sort();
  const canonHeaders = signed.map((n) => n + ":" + headers[n] + "\n").join("");
  const canonicalRequest = [
    opts.method.toUpperCase(),
    url.pathname || "/",
    canonicalQuery(url),
    canonHeaders,
    signed.join(";"),
    payloadHash,
  ].join("\n");
  const scope = date + "/" + region + "/" + service + "/aws4_request";
  const sts = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" +
    (await sha256Hex(canonicalRequest));
  const key = await signingKey(opts.secretKey, date, region, service);
  const signature = hex(await hmac(key, sts));
  return {
    authorization: "AWS4-HMAC-SHA256 Credential=" + opts.accessKey + "/" + scope +
      ", SignedHeaders=" + signed.join(";") + ", Signature=" + signature,
    signature,
    signedHeaders: signed.join(";"),
    amzDate,
    payloadHash,
    canonicalRequest,
  };
}

export class Client {
  private endpoint: string;
  private accessKey: string;
  private secretKey: string;
  private region: string;

  constructor(opts: ClientOptions) {
    this.endpoint = opts.endpoint.replace(/\/$/, "");
    this.accessKey = opts.accessKey;
    this.secretKey = opts.secretKey;
    this.region = opts.region ?? "us-east-1";
  }

  private objectURL(bucket: string, key?: string): string {
    let u = this.endpoint + "/" + uriEncode(bucket);
    if (key) u += "/" + key.split("/").map(uriEncode).join("/");
    return u;
  }

  private async request(method: string, url: string, body?: string | Uint8Array,
    contentType?: string): Promise<Response> {
    const amzDate = new Date().toISOString().replace(/[:-]|\.\d{3}/g, "");
    const payloadHash = await sha256Hex(body ?? "");
    const headers: Record<string, string> = {
      "x-amz-content-sha256": payloadHash,
      "x-amz-date": amzDate,
    };
    if (contentType) headers["content-type"] = contentType;
    const signed = await signV4({
      method, url, headers, accessKey: this.accessKey,
      secretKey: this.secretKey, region: this.region,
      amzDate, payloadHash,
    });
    const fetchHeaders: Record<string, string> = {
      Authorization: signed.authorization,
      "x-amz-content-sha256": payloadHash,
      "x-amz-date": amzDate,
    };
    if (contentType) fetchHeaders["Content-Type"] = contentType;
    const resp = await fetch(url, { method, headers: fetchHeaders, body: body as BodyInit });
    if (!resp.ok) {
      throw new Error(method + " " + url + " -> " + resp.status + " " + (await resp.text()));
    }
    return resp;
  }

  async createBucket(bucket: string): Promise<void> {
    await this.request("PUT", this.objectURL(bucket));
  }

  async putObject(bucket: string, key: string, body: string | Uint8Array,
    contentType = "application/octet-stream"): Promise<string> {
    const resp = await this.request("PUT", this.objectURL(bucket, key), body, contentType);
    return resp.headers.get("etag") ?? "";
  }

  async getObject(bucket: string, key: string): Promise<Uint8Array> {
    const resp = await this.request("GET", this.objectURL(bucket, key));
    return new Uint8Array(await resp.arrayBuffer());
  }

  async listObjects(bucket: string, prefix = ""): Promise<string[]> {
    const url = this.objectURL(bucket) + "?list-type=2" +
      (prefix ? "&prefix=" + uriEncode(prefix) : "");
    const resp = await this.request("GET", url);
    const text = await resp.text();
    const keys: string[] = [];
    for (const m of text.matchAll(/<Key>([^<]*)<\/Key>/g)) {
      keys.push(m[1]
        .replace(/&lt;/g, "<").replace(/&gt;/g, ">")
        .replace(/&quot;/g, '"').replace(/&#34;/g, '"')
        .replace(/&amp;/g, "&"));
    }
    return keys;
  }

  async deleteObject(bucket: string, key: string): Promise<void> {
    await this.request("DELETE", this.objectURL(bucket, key));
  }

  /** Presigned URL (query-string SigV4, UNSIGNED-PAYLOAD). */
  async presign(bucket: string, key: string, expiresSeconds = 3600,
    method = "GET"): Promise<string> {
    const url = new URL(this.objectURL(bucket, key));
    const amzDate = new Date().toISOString().replace(/[:-]|\.\d{3}/g, "");
    const date = amzDate.slice(0, 8);
    const scope = date + "/" + this.region + "/s3/aws4_request";
    url.searchParams.set("X-Amz-Algorithm", "AWS4-HMAC-SHA256");
    url.searchParams.set("X-Amz-Credential", this.accessKey + "/" + scope);
    url.searchParams.set("X-Amz-Date", amzDate);
    url.searchParams.set("X-Amz-Expires", String(expiresSeconds));
    url.searchParams.set("X-Amz-SignedHeaders", "host");
    const canonicalRequest = [
      method, url.pathname, canonicalQuery(url),
      "host:" + url.host + "\n", "host", "UNSIGNED-PAYLOAD",
    ].join("\n");
    const sts = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" +
      (await sha256Hex(canonicalRequest));
    const key2 = await signingKey(this.secretKey, date, this.region, "s3");
    url.searchParams.set("X-Amz-Signature", hex(await hmac(key2, sts)));
    return url.toString();
  }
}
