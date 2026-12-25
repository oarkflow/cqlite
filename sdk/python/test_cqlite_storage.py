"""Run: python3 test_cqlite_storage.py
Signing-vector test always runs. Live test runs when CQLITE_ENDPOINT
(plus CQLITE_ACCESS_KEY / CQLITE_SECRET_KEY) is set."""
import os
import urllib.request

from cqlite_storage import Client, sign_v4, sha256_hex

# AWS SigV4 test-suite style vector (IAM ListUsers example from AWS docs).
signed = sign_v4(
    "GET",
    "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08",
    headers={
        "content-type": "application/x-www-form-urlencoded; charset=utf-8",
        "host": "iam.amazonaws.com",
        "x-amz-date": "20150830T123600Z",
    },
    body=b"",
    access_key="AKIDEXAMPLE",
    secret_key="wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
    region="us-east-1",
    service="iam",
    amz_date="20150830T123600Z",
)
assert signed["signature"] == \
    "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7", signed
assert sha256_hex(b"") == \
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
print("signing vector OK")

endpoint = os.environ.get("CQLITE_ENDPOINT")
if endpoint:
    c = Client(endpoint,
               os.environ.get("CQLITE_ACCESS_KEY", "mykey"),
               os.environ.get("CQLITE_SECRET_KEY", "mysecret"))
    bucket = "sdk-py-test"
    c.create_bucket(bucket)
    etag = c.put_object(bucket, "dir/hello.txt", b"hello from python", "text/plain")
    assert etag, "etag returned"
    assert c.get_object(bucket, "dir/hello.txt") == b"hello from python"
    assert c.list_objects(bucket, "dir/") == ["dir/hello.txt"]
    url = c.presign(bucket, "dir/hello.txt", 300)
    with urllib.request.urlopen(url) as resp:
        assert resp.status == 200
        assert resp.read() == b"hello from python"
    c.delete_object(bucket, "dir/hello.txt")
    assert c.list_objects(bucket) == []
    print("live endpoint OK")
print("OK")
