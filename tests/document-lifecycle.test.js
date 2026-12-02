import { test, describe } from "node:test";
import assert from "node:assert/strict";
import { ReplicaSession } from "../replication/replica.js";
import { createSyncWebSocketServer } from "../server/ws-server.js";
import { WebSocketTransportAdapter } from "../replication/ws-transport.js";
import { DocumentAutosaveController } from "../frontend/autosave.js";

function createInMemoryDocumentRepo({ delayMs = 0, failUntilAttempt = 0 } = {}) {
  const records = new Map();
  let writeCount = 0;
  let seq = 0;

  async function maybeDelayAndFail() {
    if (delayMs > 0) {
      await new Promise((r) => setTimeout(r, delayMs));
    }
    writeCount += 1;
    if (writeCount <= failUntilAttempt) {
      throw new Error(`Simulated write error #${writeCount}`);
    }
  }

  return {
    records,
    getWriteCount() {
      return writeCount;
    },
    async create(id, roomId, title = "Untitled document") {
      seq += 1;
      const doc = {
        id,
        roomId,
        title,
        createdAt: seq * 1000,
        updatedAt: seq * 1000,
        schemaVersion: 1,
        snapshot: new ReplicaSession("init").exportSnapshot(),
        charCount: 0
      };
      records.set(id, structuredClone(doc));
      return structuredClone(doc);
    },
    async updateMetadata(id, patch) {
      await maybeDelayAndFail();
      const doc = records.get(id);
      if (!doc) throw new Error(`Missing ${id}`);
      const next = {
        ...doc,
        title: patch.title ?? doc.title,
        roomId: patch.roomId ?? doc.roomId,
        updatedAt: Date.now()
      };
      records.set(id, structuredClone(next));
      return structuredClone(next);
    },
    async updateContent(id, payload) {
      await maybeDelayAndFail();
      const doc = records.get(id);
      if (!doc) throw new Error(`Missing ${id}`);
      const validator = new ReplicaSession("chk");
      validator.importSnapshot(payload.snapshot);
      const next = {
        ...doc,
        title: payload.title ?? doc.title,
        roomId: payload.roomId ?? doc.roomId,
        snapshot: structuredClone(payload.snapshot),
        charCount: Array.from(validator.getText()).length,
        updatedAt: Date.now()
      };
      records.set(id, structuredClone(next));
      return structuredClone(next);
    }
  };
}

async function waitUntil(predicate, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((r) => setTimeout(r, 10));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

describe("Document Lifecycle & Autosave", () => {
  test("1. autosave debounces rapid edits into one persistence write and emits saving -> saved", async () => {
    const repo = createInMemoryDocumentRepo();
    await repo.create("doc-1", "room-1");

    const rep = new ReplicaSession("site-1");
    let currentTitle = "Untitled document";
    const statuses = [];

    const autosave = new DocumentAutosaveController({
      docId: "doc-1",
      store: repo,
      debounceMs: 30,
      captureState: () => ({
        title: currentTitle,
        roomId: "room-1",
        snapshot: rep.exportSnapshot()
      }),
      onStatusChange: ({ state }) => statuses.push(state)
    });

    rep.insert(0, "H");
    autosave.markDirty({ content: true });
    rep.insert(1, "i");
    autosave.markDirty({ content: true });
    currentTitle = "Greeting";
    autosave.markDirty({ metadata: true });

    await waitUntil(() => !autosave.hasPendingChanges());

    assert.strictEqual(repo.getWriteCount(), 1);
    assert.strictEqual(statuses[0], "saving");
    assert.strictEqual(statuses[statuses.length - 1], "saved");
    assert.strictEqual(repo.records.get("doc-1").title, "Greeting");
    assert.strictEqual(repo.records.get("doc-1").charCount, 2);

    autosave.dispose();
  });

  test("2. queued edits arriving during an in-flight write are flushed without data loss", async () => {
    const repo = createInMemoryDocumentRepo({ delayMs: 40 });
    await repo.create("doc-q", "room-q");

    const rep = new ReplicaSession("site-q");
    const autosave = new DocumentAutosaveController({
      docId: "doc-q",
      store: repo,
      debounceMs: 10,
      captureState: () => ({
        title: "Queue Test",
        roomId: "room-q",
        snapshot: rep.exportSnapshot()
      })
    });

    rep.insert(0, "Part1");
    autosave.markDirty({ content: true });

    // Start first write immediately
    const firstFlush = autosave.flush();
    // Wait until write #1 is actively mid-flight, then make a second edit
    await new Promise((r) => setTimeout(r, 15));
    rep.insert(5, "+Part2");
    autosave.markDirty({ content: true });

    await firstFlush;
    await waitUntil(() => !autosave.hasPendingChanges());

    const check = new ReplicaSession("reader");
    check.importSnapshot(repo.records.get("doc-q").snapshot);
    assert.strictEqual(check.getText(), "Part1+Part2");
    assert.strictEqual(repo.getWriteCount(), 2);

    autosave.dispose();
  });

  test("3. switching documents flushes Doc A cleanly and prevents stale autosave from corrupting Doc B", async () => {
    const repo = createInMemoryDocumentRepo({ delayMs: 25 });
    await repo.create("doc-A", "room-A", "Doc A");
    await repo.create("doc-B", "room-B", "Doc B");

    const repA = new ReplicaSession("site-A");
    const repB = new ReplicaSession("site-B");

    let activeViewDocId = "doc-A";
    const visibleStatusesAfterSwitch = [];

    const autosaveA = new DocumentAutosaveController({
      docId: "doc-A",
      store: repo,
      debounceMs: 100,
      captureState: () => ({
        title: "Doc A Updated",
        roomId: "room-A",
        snapshot: repA.exportSnapshot()
      }),
      onStatusChange: ({ docId, state }) => {
        if (docId === activeViewDocId && activeViewDocId === "doc-B") {
          visibleStatusesAfterSwitch.push(`${docId}:${state}`);
        }
      }
    });

    repA.insert(0, "Alpha content");
    autosaveA.markDirty({ content: true, metadata: true });

    // User immediately switches from Doc A to Doc B before the 100ms timer fires
    const capturedA = {
      title: "Doc A Updated",
      roomId: "room-A",
      snapshot: repA.exportSnapshot()
    };
    activeViewDocId = "doc-B";
    const switchFlushPromise = autosaveA.flushAndDispose(capturedA);

    // Meanwhile Doc B begins clean editing in parallel
    const autosaveB = new DocumentAutosaveController({
      docId: "doc-B",
      store: repo,
      debounceMs: 20,
      captureState: () => ({
        title: "Doc B Updated",
        roomId: "room-B",
        snapshot: repB.exportSnapshot()
      }),
      onStatusChange: ({ docId, state }) => {
        if (docId === activeViewDocId && activeViewDocId === "doc-B") {
          visibleStatusesAfterSwitch.push(`${docId}:${state}`);
        }
      }
    });
    repB.insert(0, "Beta content");
    autosaveB.markDirty({ content: true, metadata: true });

    // Stale markDirty against disposed controller A must be ignored
    repA.insert(13, " STALE");
    autosaveA.markDirty({ content: true });

    await switchFlushPromise;
    await autosaveB.flush();

    const checkA = new ReplicaSession("chkA");
    checkA.importSnapshot(repo.records.get("doc-A").snapshot);
    const checkB = new ReplicaSession("chkB");
    checkB.importSnapshot(repo.records.get("doc-B").snapshot);

    assert.strictEqual(checkA.getText(), "Alpha content");
    assert.strictEqual(checkB.getText(), "Beta content");
    assert.strictEqual(repo.records.get("doc-A").roomId, "room-A");
    assert.strictEqual(repo.records.get("doc-B").roomId, "room-B");
    assert.strictEqual(repo.records.get("doc-A").title, "Doc A Updated");
    assert.strictEqual(repo.records.get("doc-B").title, "Doc B Updated");

    // Doc B status was never overwritten by Doc A's late flush
    assert.deepStrictEqual(visibleStatusesAfterSwitch, ["doc-B:saving", "doc-B:saved"]);

    autosaveB.dispose();
  });

  test("4. storage error marks status error, retains dirty state, and avoids unnecessary writes when clean", async () => {
    const repo = createInMemoryDocumentRepo({ failUntilAttempt: 1 });
    await repo.create("doc-err", "room-err");

    const rep = new ReplicaSession("site-err");
    const statuses = [];

    const autosave = new DocumentAutosaveController({
      docId: "doc-err",
      store: repo,
      debounceMs: 10,
      captureState: () => ({
        title: "Err Test",
        roomId: "room-err",
        snapshot: rep.exportSnapshot()
      }),
      onStatusChange: ({ state }) => statuses.push(state)
    });

    // Clean flush performs zero writes
    const skippedRes = await autosave.flush();
    assert.strictEqual(skippedRes.ok, true);
    assert.strictEqual(skippedRes.skipped, true);
    assert.strictEqual(repo.getWriteCount(), 0);

    // Attempt 1 fails -> emits error and preserves dirty state
    rep.insert(0, "Retry me");
    autosave.markDirty({ content: true });
    const failRes = await autosave.flush();
    assert.strictEqual(failRes.ok, false);
    assert.strictEqual(statuses.at(-1), "error");
    assert.strictEqual(autosave.hasPendingChanges(), true);

    // Attempt 2 succeeds cleanly
    const okRes = await autosave.flush();
    assert.strictEqual(okRes.ok, true);
    assert.strictEqual(statuses.at(-1), "saved");
    assert.strictEqual(autosave.hasPendingChanges(), false);

    autosave.dispose();
  });

  test("5. persisted snapshot restores into occupied or empty room over WebSocket without breaking late-join sync", async () => {
    const server = createSyncWebSocketServer({ port: 0 });
    const { url } = await server.start();

    try {
      // Phase A: Client 1 restores saved snapshot locally and joins empty room -> late-joiner receives restored state
      const rep1 = new ReplicaSession("site-saved");
      rep1.insert(0, "Persisted Note");
      rep1.delete(9); // "PersistedNote"
      const persistedSnapshot = rep1.exportSnapshot();

      const reopenedClient = new ReplicaSession("site-tab-1");
      reopenedClient.importSnapshot(persistedSnapshot);
      const t1 = new WebSocketTransportAdapter({
        url,
        roomId: "room-persist-1",
        replica: reopenedClient,
        replaceReplicaForSync: (siteId) => new ReplicaSession(siteId)
      });

      await t1.connect();

      const lateJoiner = new ReplicaSession("site-tab-2");
      const t2 = new WebSocketTransportAdapter({
        url,
        roomId: "room-persist-1",
        replica: lateJoiner
      });
      await t2.connect();

      assert.strictEqual(lateJoiner.getText(), "PersistedNote");
      assert.deepStrictEqual(lateJoiner.getVisibleNodes(), reopenedClient.getVisibleNodes());

      // Phase B: Client 3 opens with stale cached IndexedDB state WHILE Peers 1 & 2 are already live in room-persist-1
      // Live peer 1 advances text to "PersistedNote!"
      reopenedClient.insert(13, "!");
      await waitUntil(() => lateJoiner.getText() === "PersistedNote!");

      let staleTabReplica = new ReplicaSession("site-tab-3");
      staleTabReplica.importSnapshot(persistedSnapshot); // non-empty local snapshot from IndexedDB!
      const t3 = new WebSocketTransportAdapter({
        url,
        roomId: "room-persist-1",
        replica: staleTabReplica,
        replaceReplicaForSync: (siteId) => new ReplicaSession(siteId),
        onReplicaReplaced: (next) => {
          staleTabReplica = next;
        }
      });

      await t3.connect();
      assert.strictEqual(t3.getSyncState(), "synchronized");
      assert.strictEqual(staleTabReplica.getText(), "PersistedNote!");

      // All three converge when tab 3 edits
      staleTabReplica.insert(14, "?");
      await waitUntil(
        () =>
          reopenedClient.getText() === "PersistedNote!?" &&
          lateJoiner.getText() === "PersistedNote!?"
      );

      await Promise.all([t1.close(), t2.close(), t3.close()]);
    } finally {
      await server.close();
    }
  });
});
