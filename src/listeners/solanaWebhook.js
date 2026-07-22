// Solana mint listener
// Receives webhook pushes from Helius (configured for NFT_MINT events on your
// tracked collections/programs) and pushes them onto ingestion_queue.
//
// Register this URL with Helius: https://docs.helius.dev/webhooks

import express from "express";
import pg from "pg";
import "dotenv/config";

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });
const app = express();
app.use(express.json({ limit: "5mb" }));

const CHAIN = "solana";

app.post("/webhooks/helius", async (req, res) => {
  // Helius signs webhook requests with the auth header you configure at setup time.
  const authHeader = req.get("authorization");
  if (authHeader !== process.env.HELIUS_WEBHOOK_SECRET) {
    return res.status(401).send("unauthorized");
  }

  const events = Array.isArray(req.body) ? req.body : [req.body];

  for (const event of events) {
    try {
      if (event.type !== "NFT_MINT") continue;

      const mintAddress = event?.tokenTransfers?.[0]?.mint || event?.mint;
      if (!mintAddress) continue;

      await pool.query(
        `INSERT INTO ingestion_queue (chain, contract_address, token_id, source)
         VALUES ($1, $2, NULL, 'chain_listener')`,
        [CHAIN, mintAddress]
      );

      console.log(`[solana-webhook] queued mint ${mintAddress}`);
    } catch (err) {
      console.error("[solana-webhook] error processing event:", err);
    }
  }

  res.status(200).send("ok");
});

app.get("/health", (_req, res) => res.json({ status: "ok" }));

const port = process.env.SOLANA_WEBHOOK_PORT || 3001;
app.listen(port, () => console.log(`[solana-webhook] listening on :${port}`));
