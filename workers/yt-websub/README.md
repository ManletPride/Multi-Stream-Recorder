# MSR YouTube WebSub Worker

Stateless Cloudflare Worker (free tier: 100,000 requests/day, no credit card) that
bridges Google's YouTube PubSubHubbub (WebSub) push alerts into your private `ntfy`
topic for Multi-Stream Recorder.

## Easiest setup (automatic from MSR)
Open **Options -> External push alerts -> Set up YouTube push...** in MSR and follow
**Option A (Automatic setup)**. MSR deploys this Worker and its secrets (`NTFY_URL`,
`HUB_SECRET`, and optional `NTFY_TOKEN`) automatically and never saves your Cloudflare
API token.

## Manual setup (Option B — no API token given to MSR)
1. Create a free Cloudflare account at https://dash.cloudflare.com/sign-up
2. Deploy via dashboard (paste `worker.js` into a new Worker) or CLI:
   ```bash
   npx wrangler deploy
   npx wrangler secret put NTFY_URL
   ```
3. Paste your `https://msr-youtube-wake.<your-subdomain>.workers.dev` URL into
   **Options -> External push alerts -> Set up YouTube push... -> Option B** in MSR.
   MSR automatically resolves `@handle` -> `UC...` IDs and renews subscriptions every 4 days.
