const crypto = require('crypto');

function verifySignature(rawBodyBuffer, providedSignature, secret) {
  if (typeof providedSignature !== 'string' || !secret || !rawBodyBuffer)
    return false;
  const hmac = crypto.createHmac('sha256', secret);
  hmac.update(rawBodyBuffer);
  const expected = 'sha256=' + hmac.digest('hex');
  const sigBuf = Buffer.from(providedSignature, 'utf8');
  const expBuf = Buffer.from(expected, 'utf8');
  if (sigBuf.length !== expBuf.length) return false;
  return crypto.timingSafeEqual(sigBuf, expBuf);
}

module.exports = { verifySignature };
