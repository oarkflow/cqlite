package s3api

import "net/http"

// consoleHTML is the embedded single-page console served at GET /console.
// No external assets: all CSS/JS inline. The page itself is public (it
// contains no data); every API call it makes is SigV4-signed in the
// browser with WebCrypto using credentials the operator types in, which
// are kept only in page memory (never localStorage, never sent anywhere
// except as signatures to this origin).
const consoleHTML = `<!DOCTYPE html>
<!-- cqlite-console -->
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>cQlite Storage Console</title>
<style>
body{font-family:system-ui,sans-serif;margin:2rem auto;max-width:56rem;padding:0 1rem;color:#1a1a2e;background:#fafafa}
h1{font-size:1.4rem} .card{background:#fff;border:1px solid #ddd;border-radius:.5rem;padding:1rem;margin:1rem 0}
label{display:block;margin:.4rem 0;font-size:.9rem} input{padding:.4rem;width:100%;box-sizing:border-box}
button{padding:.45rem 1rem;border:0;border-radius:.4rem;background:#2563eb;color:#fff;cursor:pointer;margin:.2rem .2rem .2rem 0}
button.secondary{background:#e5e7eb;color:#111} table{width:100%;border-collapse:collapse}
td,th{text-align:left;padding:.35rem;border-bottom:1px solid #eee;font-size:.92rem}
#status{color:#b91c1c;min-height:1.2em} .muted{color:#666;font-size:.88rem}
</style>
</head>
<body>
<h1>cQlite Storage Console</h1>
<div class="card" id="login-card">
<h2>Sign in</h2>
<label>Access key <input id="access" autocomplete="username"></label>
<label>Secret key <input id="secret" type="password" autocomplete="current-password"></label>
<label>Region <input id="region" value="us-east-1"></label>
<button id="login">List buckets</button>
<p class="muted">Credentials stay in this page's memory; requests are SigV4-signed in your browser.</p>
</div>
<div class="card">
<h2>Buckets</h2>
<div id="buckets">Not signed in.</div>
<label>New bucket <input id="new-bucket" placeholder="bucket-name"></label>
<button id="create-bucket" class="secondary">Create bucket</button>
</div>
<div class="card">
<h2>Objects <span class="muted" id="current-bucket"></span></h2>
<div id="objects">Select a bucket.</div>
<label>Upload file <input id="upload" type="file"></label>
<button id="upload-btn">Upload</button>
</div>
<div class="card">
<h2>Usage</h2>
<button id="usage-btn" class="secondary">Load usage (admin)</button>
<pre id="usage"></pre>
</div>
<p id="status"></p>
<script>
"use strict";
var state = { access: "", secret: "", region: "us-east-1", bucket: "" };
function $(id) { return document.getElementById(id); }
function setStatus(msg) { $("status").textContent = msg || ""; }
function hex(buf) {
  return Array.from(new Uint8Array(buf)).map(function (b) {
    return b.toString(16).padStart(2, "0");
  }).join("");
}
async function sha256Hex(data) {
  var buf = typeof data === "string" ? new TextEncoder().encode(data) : data;
  return hex(await crypto.subtle.digest("SHA-256", buf));
}
async function hmac(key, data) {
  var k = await crypto.subtle.importKey("raw", key, { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  return crypto.subtle.sign("HMAC", k, new TextEncoder().encode(data));
}
function uriEncode(s) {
  return encodeURIComponent(s).replace(/[!'()*]/g, function (c) {
    return "%" + c.charCodeAt(0).toString(16).toUpperCase();
  });
}
async function signedFetch(method, path, body, contentType) {
  var url = new URL(path, window.location.origin);
  var now = new Date();
  var amzDate = now.toISOString().replace(/[:-]|\.\d{3}/g, "");
  var date = amzDate.slice(0, 8);
  var payload = body || "";
  var payloadHash = await sha256Hex(payload);
  var headers = {
    "host": url.host,
    "x-amz-content-sha256": payloadHash,
    "x-amz-date": amzDate
  };
  if (contentType) { headers["content-type"] = contentType; }
  var signed = Object.keys(headers).sort();
  var canonHeaders = signed.map(function (n) { return n + ":" + headers[n].trim() + "\n"; }).join("");
  var query = Array.from(url.searchParams.entries()).sort().map(function (kv) {
    return uriEncode(kv[0]) + "=" + uriEncode(kv[1]);
  }).join("&");
  var canon = [method, url.pathname, query, canonHeaders, signed.join(";"), payloadHash].join("\n");
  var scope = date + "/" + state.region + "/s3/aws4_request";
  var sts = "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + (await sha256Hex(canon));
  var k = await hmac(new TextEncoder().encode("AWS4" + state.secret), date);
  k = await hmac(k, state.region);
  k = await hmac(k, "s3");
  k = await hmac(k, "aws4_request");
  var sig = hex(await hmac(k, sts));
  var fetchHeaders = {
    "Authorization": "AWS4-HMAC-SHA256 Credential=" + state.access + "/" + scope +
      ", SignedHeaders=" + signed.join(";") + ", Signature=" + sig,
    "x-amz-content-sha256": payloadHash,
    "x-amz-date": amzDate
  };
  if (contentType) { fetchHeaders["Content-Type"] = contentType; }
  return fetch(url.toString(), { method: method, headers: fetchHeaders, body: body || undefined });
}
function parseXML(text) { return new DOMParser().parseFromString(text, "application/xml"); }
function xmlTexts(doc, tag) {
  return Array.from(doc.getElementsByTagName(tag)).map(function (el) { return el.textContent; });
}
async function listBuckets() {
  state.access = $("access").value.trim();
  state.secret = $("secret").value;
  state.region = $("region").value.trim() || "us-east-1";
  var resp = await signedFetch("GET", "/");
  var text = await resp.text();
  if (!resp.ok) { setStatus("List buckets failed: " + resp.status + " " + text); return; }
  setStatus("");
  var names = xmlTexts(parseXML(text), "Name");
  var html = "<table><tr><th>Bucket</th><th></th></tr>";
  names.forEach(function (name) {
    html += "<tr><td>" + name + "</td><td><button data-bucket=\"" + name + "\">Open</button></td></tr>";
  });
  $("buckets").innerHTML = html + "</table>";
  Array.from(document.querySelectorAll("[data-bucket]")).forEach(function (btn) {
    btn.addEventListener("click", function () { listObjects(btn.getAttribute("data-bucket")); });
  });
}
async function listObjects(bucket) {
  state.bucket = bucket;
  $("current-bucket").textContent = "— " + bucket;
  var resp = await signedFetch("GET", "/" + uriEncode(bucket) + "?list-type=2");
  var text = await resp.text();
  if (!resp.ok) { setStatus("List objects failed: " + resp.status + " " + text); return; }
  var doc = parseXML(text);
  var keys = xmlTexts(doc, "Key");
  var sizes = xmlTexts(doc, "Size");
  var html = "<table><tr><th>Key</th><th>Size</th><th></th></tr>";
  keys.forEach(function (key, i) {
    html += "<tr><td>" + key + "</td><td>" + (sizes[i] || "") + "</td><td>" +
      "<button data-dl=\"" + key + "\">Download</button>" +
      "<button class=\"secondary\" data-del=\"" + key + "\">Delete</button></td></tr>";
  });
  $("objects").innerHTML = html + "</table>";
  Array.from(document.querySelectorAll("[data-dl]")).forEach(function (btn) {
    btn.addEventListener("click", function () { downloadObject(btn.getAttribute("data-dl")); });
  });
  Array.from(document.querySelectorAll("[data-del]")).forEach(function (btn) {
    btn.addEventListener("click", function () { deleteObject(btn.getAttribute("data-del")); });
  });
}
function objectPath(key) {
  return "/" + uriEncode(state.bucket) + "/" + key.split("/").map(uriEncode).join("/");
}
async function downloadObject(key) {
  var resp = await signedFetch("GET", objectPath(key));
  if (!resp.ok) { setStatus("Download failed: " + resp.status); return; }
  var blob = await resp.blob();
  var a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = key.split("/").pop();
  a.click();
  URL.revokeObjectURL(a.href);
}
async function deleteObject(key) {
  var resp = await signedFetch("DELETE", objectPath(key));
  if (!resp.ok) { setStatus("Delete failed: " + resp.status); return; }
  listObjects(state.bucket);
}
async function uploadObject() {
  var input = $("upload");
  if (!state.bucket) { setStatus("Select a bucket first."); return; }
  if (!input.files.length) { setStatus("Choose a file first."); return; }
  var file = input.files[0];
  var buf = await file.arrayBuffer();
  var resp = await signedFetch("PUT", objectPath(file.name), buf, file.type || "application/octet-stream");
  if (!resp.ok) { setStatus("Upload failed: " + resp.status + " " + (await resp.text())); return; }
  setStatus("Uploaded " + file.name);
  listObjects(state.bucket);
}
async function createBucket() {
  var name = $("new-bucket").value.trim();
  if (!name) { setStatus("Bucket name required."); return; }
  var resp = await signedFetch("PUT", "/" + uriEncode(name));
  if (!resp.ok) { setStatus("Create bucket failed: " + resp.status + " " + (await resp.text())); return; }
  listBuckets();
}
async function loadUsage() {
  var resp = await signedFetch("GET", "/admin/usage");
  $("usage").textContent = await resp.text();
}
$("login").addEventListener("click", listBuckets);
$("create-bucket").addEventListener("click", createBucket);
$("upload-btn").addEventListener("click", uploadObject);
$("usage-btn").addEventListener("click", loadUsage);
</script>
</body>
</html>
`

// serveConsole serves the embedded console page. The page holds no data;
// API calls from it are SigV4-signed by the operator's credentials.
func serveConsole(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.Method == http.MethodHead {
		w.WriteHeader(200)
		return
	}
	w.WriteHeader(200)
	_, _ = w.Write([]byte(consoleHTML))
}
