"""cQlite Storage Python SDK — SigV4 S3 client, standard library only.

    from cqlite_storage import Client
    c = Client("http://127.0.0.1:9000", "mykey", "mysecret")
    c.create_bucket("media")
    c.put_object("media", "hello.txt", b"hello")
    data = c.get_object("media", "hello.txt")
"""
import hashlib
import hmac
import re
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from xml.sax.saxutils import unescape

__all__ = ["Client", "sign_v4", "sha256_hex", "uri_encode"]


def sha256_hex(data):
    if isinstance(data, str):
        data = data.encode()
    return hashlib.sha256(data).hexdigest()


def uri_encode(s):
    return urllib.parse.quote(str(s), safe="-_.~")


def _hmac(key, data):
    return hmac.new(key, data.encode(), hashlib.sha256).digest()


def _signing_key(secret, date, region, service):
    k = _hmac(("AWS4" + secret).encode(), date)
    k = _hmac(k, region)
    k = _hmac(k, service)
    return _hmac(k, "aws4_request")


def _canonical_query(query):
    pairs = urllib.parse.parse_qsl(query, keep_blank_values=True)
    encoded = sorted((uri_encode(k), uri_encode(v)) for k, v in pairs)
    return "&".join(k + "=" + v for k, v in encoded)


def sign_v4(method, url, headers=None, body=b"", access_key="", secret_key="",
            region="us-east-1", service="s3", amz_date=None, payload_hash=None):
    """Sign one request (header auth). Pure given amz_date; returns a dict
    with authorization/signature/signed_headers/amz_date/payload_hash.
    Matches the AWS SigV4 test-suite vector (see test script)."""
    parsed = urllib.parse.urlparse(url)
    if amz_date is None:
        amz_date = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    date = amz_date[:8]
    if isinstance(body, str):
        body = body.encode()
    if payload_hash is None:
        payload_hash = sha256_hex(body)
    hdrs = {}
    for k, v in (headers or {}).items():
        hdrs[k.lower()] = " ".join(str(v).split())
    hdrs.setdefault("host", parsed.netloc)
    signed = sorted(hdrs)
    canon_headers = "".join(n + ":" + hdrs[n] + "\n" for n in signed)
    canonical = "\n".join([
        method.upper(),
        parsed.path or "/",
        _canonical_query(parsed.query),
        canon_headers,
        ";".join(signed),
        payload_hash,
    ])
    scope = f"{date}/{region}/{service}/aws4_request"
    sts = "AWS4-HMAC-SHA256\n" + amz_date + "\n" + scope + "\n" + sha256_hex(canonical)
    signature = hmac.new(_signing_key(secret_key, date, region, service),
                         sts.encode(), hashlib.sha256).hexdigest()
    return {
        "authorization": (
            f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, "
            f"SignedHeaders={';'.join(signed)}, Signature={signature}"),
        "signature": signature,
        "signed_headers": ";".join(signed),
        "amz_date": amz_date,
        "payload_hash": payload_hash,
        "canonical_request": canonical,
    }


class Client:
    def __init__(self, endpoint, access_key, secret_key, region="us-east-1"):
        self.endpoint = endpoint.rstrip("/")
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region

    def _object_url(self, bucket, key=None):
        url = self.endpoint + "/" + uri_encode(bucket)
        if key:
            url += "/" + "/".join(uri_encode(p) for p in key.split("/"))
        return url

    def _request(self, method, url, body=b"", content_type=None):
        if isinstance(body, str):
            body = body.encode()
        amz_date = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        payload_hash = sha256_hex(body)
        headers = {"x-amz-content-sha256": payload_hash, "x-amz-date": amz_date}
        if content_type:
            headers["content-type"] = content_type
        signed = sign_v4(method, url, headers, body, self.access_key,
                         self.secret_key, self.region, "s3", amz_date, payload_hash)
        req_headers = {
            "Authorization": signed["authorization"],
            "x-amz-content-sha256": payload_hash,
            "x-amz-date": amz_date,
        }
        if content_type:
            req_headers["Content-Type"] = content_type
        req = urllib.request.Request(url, data=body if method in ("PUT", "POST") else None,
                                     headers=req_headers, method=method)
        try:
            with urllib.request.urlopen(req) as resp:
                return resp.status, dict(resp.headers), resp.read()
        except urllib.error.HTTPError as e:
            raise RuntimeError(f"{method} {url} -> {e.code} {e.read().decode(errors='replace')}") from e

    def create_bucket(self, bucket):
        self._request("PUT", self._object_url(bucket))

    def put_object(self, bucket, key, body, content_type="application/octet-stream"):
        _, headers, _ = self._request("PUT", self._object_url(bucket, key), body, content_type)
        return headers.get("Etag", headers.get("ETag", ""))

    def get_object(self, bucket, key):
        return self._request("GET", self._object_url(bucket, key))[2]

    def list_objects(self, bucket, prefix=""):
        url = self._object_url(bucket) + "?list-type=2"
        if prefix:
            url += "&prefix=" + uri_encode(prefix)
        text = self._request("GET", url)[2].decode()
        return [unescape(k) for k in re.findall(r"<Key>([^<]*)</Key>", text)]

    def delete_object(self, bucket, key):
        self._request("DELETE", self._object_url(bucket, key))

    def presign(self, bucket, key, expires=3600, method="GET"):
        url = self._object_url(bucket, key)
        parsed = urllib.parse.urlparse(url)
        amz_date = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        date = amz_date[:8]
        scope = f"{date}/{self.region}/s3/aws4_request"
        query = {
            "X-Amz-Algorithm": "AWS4-HMAC-SHA256",
            "X-Amz-Credential": f"{self.access_key}/{scope}",
            "X-Amz-Date": amz_date,
            "X-Amz-Expires": str(expires),
            "X-Amz-SignedHeaders": "host",
        }
        canonical_query = "&".join(
            uri_encode(k) + "=" + uri_encode(v) for k, v in sorted(query.items()))
        canonical = "\n".join([method, parsed.path, canonical_query,
                               "host:" + parsed.netloc + "\n", "host",
                               "UNSIGNED-PAYLOAD"])
        sts = "AWS4-HMAC-SHA256\n" + amz_date + "\n" + scope + "\n" + sha256_hex(canonical)
        signature = hmac.new(_signing_key(self.secret_key, date, self.region, "s3"),
                             sts.encode(), hashlib.sha256).hexdigest()
        return url + "?" + canonical_query + "&X-Amz-Signature=" + signature
