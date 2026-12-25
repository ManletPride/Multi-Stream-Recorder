/**
 * Multi-Stream Recorder — Stateless YouTube WebSub -> ntfy bridge
 *
 * Receives Google PubSubHubbub (WebSub) verifications and Atom XML pushes for
 * YouTube channels, verifies the optional HMAC-SHA1 signature, and forwards a
 * compact channel wake message to your private ntfy topic URL.
 *
 * Required Worker secret:
 *   NTFY_URL    - Your private ntfy topic URL (e.g. https://ntfy.sh/msr-...)
 * Optional Worker secrets:
 *   HUB_SECRET  - Shared HMAC secret (auto-configured when deployed from MSR)
 *   NTFY_TOKEN  - Bearer token for self-hosted / protected ntfy topics
 */

const YT_FEED_PREFIX = "https://www.youtube.com/xml/feeds/videos.xml?channel_id=UC";
const MAX_BODY_BYTES = 65536;

function hexToBytes(hex) {
  if (!/^[0-9a-f]{40}$/i.test(hex)) return null;
  const out = new Uint8Array(20);
  for (let i = 0; i < 20; i++) {
    out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

async function verifyHmacSha1(secret, sigHeader, bodyBytes) {
  if (!sigHeader || !sigHeader.toLowerCase().startsWith("sha1=")) return false;
  const sigBytes = hexToBytes(sigHeader.slice(5).trim());
  if (!sigBytes) return false;
  const key = await crypto.subtle.importKey(
    "raw",
    new TextEncoder().encode(secret),
    { name: "HMAC", hash: "SHA-1" },
    false,
    ["verify"],
  );
  return crypto.subtle.verify("HMAC", key, sigBytes, bodyBytes);
}

function unescapeXml(s) {
  return (s || "")
    .replace(/&amp;/g, "&")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .trim();
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.method === "GET") {
      if (url.pathname === "/health") {
        return new Response(
          JSON.stringify({
            ok: true,
            service: "msr-yt-websub",
            configured: Boolean(env.NTFY_URL),
            hmac: Boolean(env.HUB_SECRET),
          }),
          { status: 200, headers: { "content-type": "application/json; charset=utf-8" } },
        );
      }

      const mode = url.searchParams.get("hub.mode") || "";
      const topic = url.searchParams.get("hub.topic") || "";
      const challenge = url.searchParams.get("hub.challenge") || "";
      if (
        (mode === "subscribe" || mode === "unsubscribe") &&
        topic.startsWith(YT_FEED_PREFIX) &&
        challenge
      ) {
        return new Response(challenge, {
          status: 200,
          headers: { "content-type": "text/plain; charset=utf-8" },
        });
      }
      return new Response("MSR YouTube WebSub bridge is running.", {
        status: 200,
        headers: { "content-type": "text/plain; charset=utf-8" },
      });
    }

    if (request.method !== "POST") {
      return new Response("Method Not Allowed", { status: 405 });
    }

    const rawBytes = await request.arrayBuffer();
    if (rawBytes.byteLength > MAX_BODY_BYTES) {
      return new Response("Payload Too Large", { status: 413 });
    }

    if (env.HUB_SECRET) {
      const ok = await verifyHmacSha1(
        env.HUB_SECRET,
        request.headers.get("x-hub-signature") || "",
        rawBytes,
      );
      if (!ok) {
        return new Response("Invalid signature", { status: 403 });
      }
    }

    const xml = new TextDecoder().decode(rawBytes);
    const chMatch = xml.match(/<yt:channelId>(UC[A-Za-z0-9_-]{10,40})<\/yt:channelId>/);
    if (!chMatch) {
      return new Response(null, { status: 204 });
    }
    const channelId = chMatch[1];
    const vidMatch = xml.match(/<yt:videoId>([A-Za-z0-9_-]{6,20})<\/yt:videoId>/);
    const nameMatch = xml.match(/<author>[\s\S]*?<name>([^<]{1,120})<\/name>/);

    if (!env.NTFY_URL) {
      return new Response("NTFY_URL secret not configured", { status: 503 });
    }

    const headers = {
      "content-type": "application/json; charset=utf-8",
      Title: "YouTube",
      Click: `https://www.youtube.com/channel/${channelId}`,
      Cache: "no",
    };
    if (env.NTFY_TOKEN) {
      headers.Authorization = `Bearer ${env.NTFY_TOKEN}`;
    }

    const payload = {
      channel: `youtube:${channelId}`,
      video_id: vidMatch ? vidMatch[1] : "",
      name: nameMatch ? unescapeXml(nameMatch[1]) : "",
    };

    const resp = await fetch(env.NTFY_URL, {
      method: "POST",
      headers,
      body: JSON.stringify(payload),
    });
    return new Response(resp.ok ? "ok" : "upstream error", { status: resp.ok ? 200 : 502 });
  },
};
