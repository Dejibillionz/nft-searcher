// Monad mint listener
// Watches registered ERC-721 contracts for Transfer(from=0x0, to, tokenId) events (= mints)
// and pushes them onto ingestion_queue for the Python worker to pick up.
//
// Mirrors the pattern of the existing listener.js used for the 10K Squad voxel world.

import { WebSocketProvider, id as topicId } from "ethers";
import pg from "pg";
import "dotenv/config";

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL });

const CHAIN = "monad";
const TRANSFER_TOPIC = topicId("Transfer(address,address,uint256)");
const ZERO_ADDRESS_TOPIC = "0x" + "0".repeat(64);

// Comma-separated list of ERC-721 contract addresses to track.
// Leave empty to watch all Transfer events on the chain (noisy — only do this
// on a dedicated indexer, not a general RPC connection).
const trackedContracts = (process.env.MONAD_TRACKED_CONTRACTS || "")
  .split(",")
  .map((a) => a.trim())
  .filter(Boolean);

// DEX protocols (e.g. Clober) encode order/position data into uint256 token IDs,
// producing enormous numbers that will never resolve to art NFT metadata.
// Real art collections use sequential IDs — typically well under 1 million.
// Tokens with IDs above this threshold are skipped as non-art.
const MAX_TOKEN_ID = BigInt(process.env.MAX_TOKEN_ID || "1000000000"); // 1 billion

async function queueMint(contractAddress, tokenId) {
  await pool.query(
    `INSERT INTO ingestion_queue (chain, contract_address, token_id, source)
     VALUES ($1, $2, $3, 'chain_listener')`,
    [CHAIN, contractAddress.toLowerCase(), tokenId]
  );
  console.log(`[monad-listener] queued mint ${contractAddress} #${tokenId}`);
}

async function main() {
  if (trackedContracts.length === 0) {
    console.warn(
      "[monad-listener] no MONAD_TRACKED_CONTRACTS configured — listening to ALL Transfer events. " +
        "Set MONAD_TRACKED_CONTRACTS in .env to scope this to specific collections."
    );
  }

  const provider = new WebSocketProvider(process.env.ALCHEMY_MONAD_WSS_URL);

  const filter = {
    address: trackedContracts.length ? trackedContracts : undefined,
    topics: [TRANSFER_TOPIC],
  };

  console.log(
    `[monad-listener] watching ${trackedContracts.length || "all"} contract(s) for mints...`
  );

  provider.on(filter, async (log) => {
    try {
      // ERC-721 Transfer: topics = [eventSig, from, to, tokenId]
      // Note: this assumes standard ERC-721. ERC-1155 mints use TransferSingle/TransferBatch instead.
      if (log.topics.length < 4) return;

      const fromTopic = log.topics[1];
      if (fromTopic !== ZERO_ADDRESS_TOPIC) return; // not a mint, just a transfer/sale

      const tokenIdBig = BigInt(log.topics[3]);
      if (tokenIdBig > MAX_TOKEN_ID) {
        // Looks like a DEX position/order token, not an art NFT — skip it.
        return;
      }
      const tokenId = tokenIdBig.toString();
      await queueMint(log.address, tokenId);
    } catch (err) {
      console.error("[monad-listener] error handling log:", err);
    }
  });

  provider.websocket.on("close", () => {
    console.error("[monad-listener] websocket closed — exiting so a process supervisor can restart");
    process.exit(1);
  });

  provider.websocket.on("error", (err) => {
    console.error("[monad-listener] websocket error:", err);
  });
}

main().catch((err) => {
  console.error("[monad-listener] fatal error:", err);
  process.exit(1);
});
