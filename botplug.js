import http from "node:http";
import { MongoClient } from "mongodb";
import makeWASocket, {
  DisconnectReason,
  fetchLatestBaileysVersion,
  initAuthCreds,
  BufferJSON,
  proto,
} from "@whiskeysockets/baileys";

process.on("uncaughtException", (err) => console.error("Uncaught:", err?.message || err));
process.on("unhandledRejection", (err) => console.error("Unhandled:", err?.message || err));

const PORT = Number(process.env.PORT || 10000);
const MONGO_URI = process.env.MONGO_URI;
const PHONE_NUMBER = (process.env.PHONE_NUMBER || "").replace(/[^0-9]/g, "");
const MONGO_DB = process.env.MONGO_DB || "whatsapp_bot";
const MONGO_COLLECTION = process.env.MONGO_COLLECTION || "student_auth";

if (!MONGO_URI) {
  console.error("Missing MONGO_URI");
  process.exit(1);
}

if (!PHONE_NUMBER) {
  console.error("Missing PHONE_NUMBER (include country code without +, e.g., 233241234567)");
  process.exit(1);
}

const REACTION_EMOJI = ["❤️", "🔥", "👍🏼", "💯"];
const seenStatuses = new Set();

const silentLogger = {
  level: "silent",
  trace: () => {},
  debug: () => {},
  info: () => {},
  warn: () => {},
  error: () => {},
  fatal: () => {},
  child: () => silentLogger,
};

http
  .createServer((_, res) => {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("Botplug GTP Status Bot Running");
  })
  .listen(PORT, () => console.log(`Listening on ${PORT}`));

const mongoClient = new MongoClient(MONGO_URI, {
  serverSelectionTimeoutMS: 10_000,
  maxPoolSize: 3,
  minPoolSize: 1,
  maxIdleTimeMS: 30_000,
});

for (const sig of ["SIGINT", "SIGTERM"]) {
  process.on(sig, async () => {
    try {
      await mongoClient.close();
    } catch {}
    process.exit(0);
  });
}

let authCollection;

async function useMongoAuthState(collection) {
  const writeData = (id, data) =>
    collection.updateOne(
      { _id: id },
      { $set: { _id: id, data: JSON.stringify(data, BufferJSON.replacer), updatedAt: new Date() } },
      { upsert: true }
    );
  const readData = async (id) => {
    const doc = await collection.findOne({ _id: id });
    return doc?.data ? JSON.parse(doc.data, BufferJSON.reviver) : null;
  };
  const removeData = (id) => collection.deleteOne({ _id: id });

  const creds = (await readData("creds")) || initAuthCreds();
  return {
    state: {
      creds,
      keys: {
        get: async (type, ids) => {
          const out = {};
          await Promise.all(
            ids.map(async (id) => {
              let val = await readData(`${type}-${id}`);
              if (type === "app-state-sync-key" && val) {
                val = proto.Message.AppStateSyncKeyData.fromObject(val);
              }
              out[id] = val;
            })
          );
          return out;
        },
        set: async (data) => {
          const tasks = [];
          for (const cat of Object.keys(data)) {
            for (const id of Object.keys(data[cat] || {})) {
              const val = data[cat][id];
              tasks.push(val ? writeData(`${cat}-${id}`, val) : removeData(`${cat}-${id}`));
            }
          }
          await Promise.all(tasks);
        },
      },
    },
    saveCreds: () => writeData("creds", creds),
    clearSession: () => collection.deleteMany({}),
  };
}

function userToJid(user, domain) {
  if (!user) return "";
  const bare = String(user).split(":")[0].split("@")[0];
  return bare ? `${bare}@${domain}` : "";
}

async function startBot() {
  const { state, saveCreds, clearSession } = await useMongoAuthState(authCollection);
  const { version } = await fetchLatestBaileysVersion();

  const sock = makeWASocket({
    version,
    auth: state,
    printQRInTerminal: false,
    browser: ["Ubuntu", "Chrome", "20.0.04"],
    markOnlineOnConnect: false,
    syncFullHistory: false,
    logger: silentLogger,
  });

  sock.ev.on("creds.update", saveCreds);

  if (!sock.authState.creds.registered) {
    setTimeout(async () => {
      try {
        const code = await sock.requestPairingCode(PHONE_NUMBER);
        const formatted = code?.match(/.{1,4}/g)?.join("-") || code;
        console.log(`\n==============================`);
        console.log(`YOUR PAIRING CODE: ${formatted}`);
        console.log(`==============================\n`);
      } catch (err) {
        console.error("Failed to request pairing code:", err?.message || err);
      }
    }, 3000);
  }

  sock.ev.on("connection.update", async ({ connection, lastDisconnect }) => {
    if (connection === "open") {
      console.log(`✅ Botplug GTP Status Bot connected (${MONGO_DB}.${MONGO_COLLECTION})`);
    }
    if (connection === "close") {
      const code = lastDisconnect?.error?.output?.statusCode;
      console.log(`⚠️ Connection closed (code: ${code}). Reconnecting...`);
      if (code === DisconnectReason.loggedOut) await clearSession();
      setTimeout(startBot, code === 440 ? 30_000 : 5_000);
    }
  });

  sock.ev.on("messages.upsert", async ({ messages, type }) => {
    const myJid = userToJid(sock.user?.id, "s.whatsapp.net");
    const myLid = userToJid(sock.user?.lid, "lid");
    const selfTargets = [myJid, myLid].filter(Boolean);

    for (const msg of messages || []) {
      const jid = msg.key?.remoteJid;
      if (jid !== "status@broadcast") continue;

      const sender = msg.key?.participant || msg.participant || "";
      const senderAlt = msg.key?.participantAlt || "";
      console.log(`📩 Status received | type=${type} | fromMe=${msg.key?.fromMe} | sender=${sender} | alt=${senderAlt}`);

      if (msg.key?.fromMe) continue;
      if (!msg.message || msg.message.protocolMessage || msg.message.reactionMessage) continue;

      const msgId = msg.key?.id;
      if (!msgId || seenStatuses.has(msgId)) continue;
      seenStatuses.add(msgId);
      if (seenStatuses.size > 2000) seenStatuses.delete(seenStatuses.values().next().value);

      try {
        await sock.readMessages([msg.key]);
        if (sender && typeof sock.sendReceipt === "function") {
          await sock.sendReceipt("status@broadcast", sender, [msgId], "read").catch(() => {});
        }
        console.log(`👁️ Viewed status from ${msg.pushName || sender || "Unknown"}`);

        const targets = [sender, senderAlt, ...selfTargets].filter(Boolean);
        if (targets.length > 0) {
          const emoji = REACTION_EMOJI[Math.floor(Math.random() * REACTION_EMOJI.length)];
          await sock.sendMessage(
            "status@broadcast",
            { react: { text: emoji, key: msg.key } },
            { statusJidList: [...new Set(targets)] }
          );
          console.log(`${emoji} Reacted to status from ${msg.pushName || sender || "Unknown"}`);
        }
      } catch (err) {
        console.error("Status view/react error:", err?.message || err);
      }
    }
  });
}

async function main() {
  await mongoClient.connect();
  console.log("Connected to MongoDB!");
  authCollection = mongoClient.db(MONGO_DB).collection(MONGO_COLLECTION);
  await startBot();
}

main().catch((err) => {
  console.error("Startup error:", err);
  setTimeout(() => main().catch(() => {}), 5_000);
});
