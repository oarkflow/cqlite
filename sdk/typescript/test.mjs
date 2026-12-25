// Run: node test.mjs
// Signing-vector test always runs. Live test runs when CQLITE_ENDPOINT
// (plus CQLITE_ACCESS_KEY / CQLITE_SECRET_KEY) is set.
import { Client, signV4, sha256Hex } from "./client.ts";
import assert from "node:assert";

// AWS SigV4 test-suite style vector (IAM ListUsers example from AWS docs).
const signed = await signV4({
  method: "GET",
  url: "https://iam.amazonaws.com/?Action=ListUsers&Version=2010-05-08",
  headers: {
    "content-type": "application/x-www-form-urlencoded; charset=utf-8",
    host: "iam.amazonaws.com",
    "x-amz-date": "20150830T123600Z",
  },
  body: "",
  accessKey: "AKIDEXAMPLE",
  secretKey: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
  region: "us-east-1",
  service: "iam",
  amzDate: "20150830T123600Z",
});
assert.equal(signed.signature,
  "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7",
  "SigV4 vector mismatch: " + signed.signature);
assert.equal(await sha256Hex(""),
  "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
console.log("signing vector OK");

const endpoint = process.env.CQLITE_ENDPOINT;
if (endpoint) {
  const c = new Client({
    endpoint,
    accessKey: process.env.CQLITE_ACCESS_KEY || "mykey",
    secretKey: process.env.CQLITE_SECRET_KEY || "mysecret",
  });
  const bucket = "sdk-ts-test";
  await c.createBucket(bucket);
  const etag = await c.putObject(bucket, "dir/hello.txt", "hello from typescript", "text/plain");
  assert.ok(etag, "etag returned");
  const got = new TextDecoder().decode(await c.getObject(bucket, "dir/hello.txt"));
  assert.equal(got, "hello from typescript");
  const keys = await c.listObjects(bucket, "dir/");
  assert.deepEqual(keys, ["dir/hello.txt"]);
  const url = await c.presign(bucket, "dir/hello.txt", 300);
  const resp = await fetch(url);
  assert.equal(resp.status, 200);
  assert.equal(await resp.text(), "hello from typescript");
  await c.deleteObject(bucket, "dir/hello.txt");
  assert.deepEqual(await c.listObjects(bucket), []);
  console.log("live endpoint OK");
}
console.log("OK");
