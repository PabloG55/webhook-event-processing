const crypto = require("crypto");
const { verifySignature } = require("../services/lib/hmac");

describe("HMAC verification", () => {
  const secret = "test-secret-123";
  const bodyStr = '{"a":1}';
  const body = Buffer.from(bodyStr, "utf8");

  test("valid signature passes", () => {
    const expected =
      "sha256=" +
      crypto.createHmac("sha256", secret).update(body).digest("hex");
    expect(verifySignature(body, expected, secret)).toBe(true);
  });

  test("invalid signature fails", () => {
    const bad = "sha256=deadbeef";
    expect(verifySignature(body, bad, secret)).toBe(false);
  });

  test("length mismatch fails safely (no throw)", () => {
    const expected =
      "sha256=" +
      crypto.createHmac("sha256", secret).update(body).digest("hex");
    const truncated = expected.slice(0, -2);
    expect(verifySignature(body, truncated, secret)).toBe(false);
  });
});
