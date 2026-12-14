import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { describe, it } from "node:test";
import { GatewayStore } from "../src/store.ts";

describe("GatewayStore gw_deliveries last_error migration and updates", () => {
  it("migrates legacy gw_deliveries table idempotently and updates last_error only while sending", () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "fgw-store-mig-"));
    try {
      const dbPath = path.join(dir, "gateway.db");
      const legacy = new DatabaseSync(dbPath);
      legacy.exec(`
        CREATE TABLE gw_deliveries (
          cid TEXT PRIMARY KEY,
          status TEXT NOT NULL,
          reply_id TEXT NOT NULL DEFAULT '',
          chat_id TEXT NOT NULL,
          root_id TEXT NOT NULL DEFAULT '',
          parent_id TEXT NOT NULL DEFAULT '',
          threaded INTEGER NOT NULL DEFAULT 0,
          thread_id TEXT NOT NULL DEFAULT '',
          text_hash TEXT NOT NULL,
          updated_at INTEGER NOT NULL
        );
        INSERT INTO gw_deliveries(cid, status, chat_id, text_hash, updated_at)
        VALUES ('cid-legacy-1', 'sending', 'chat-1', 'hash-1', 1000);
      `);
      legacy.close();

      // First open migrates resource_key, message_type, and last_error
      const store1 = new GatewayStore(dir);
      try {
        const before = store1.getDelivery("cid-legacy-1");
        assert.equal(before?.status, "sending");
        assert.equal(before?.last_error, undefined);

        store1.updateDeliveryError("cid-legacy-1", "HTTP 502 [cmd=5]", 2000);
        const afterErr = store1.getDelivery("cid-legacy-1");
        assert.equal(afterErr?.last_error, "HTTP 502 [cmd=5]");
        assert.equal(afterErr?.updated_at, 2000);

        // Transitioning to verified clears last_error, and updateDeliveryError must not clobber verified rows
        store1.saveDelivery({
          ...afterErr!,
          status: "verified",
          reply_id: "rep-1",
          last_error: "",
          updated_at: 3000,
        });
        store1.updateDeliveryError("cid-legacy-1", "stale error", 4000);
        const verified = store1.getDelivery("cid-legacy-1");
        assert.equal(verified?.status, "verified");
        assert.equal(verified?.last_error, undefined);
        assert.equal(verified?.updated_at, 3000);
      } finally {
        store1.close();
      }

      // Second open is strictly idempotent
      const store2 = new GatewayStore(dir);
      try {
        assert.equal(store2.getDelivery("cid-legacy-1")?.status, "verified");
      } finally {
        store2.close();
      }
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
