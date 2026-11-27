import {
  getFirestore,
  collection,
  doc,
  getDoc,
  setDoc,
  updateDoc,
  addDoc,
  onSnapshot,
  runTransaction,
  serverTimestamp
} from "https://www.gstatic.com/firebasejs/11.0.1/firebase-firestore.js";

export class OrderthoCloudBridge {
  constructor(firebaseConfig, options = {}) {
    this.config = firebaseConfig;
    this.storagePrefix = options.storagePrefix || "ordertho_cloud_v1_";
    this.onStatusChange = options.onStatusChange || (() => {});
    this.unsubscribers = [];

    const validKey =
      this.config &&
      typeof this.config.apiKey === "string" &&
      this.config.apiKey.trim().length > 0 &&
      this.config.projectId;

    if (!validKey) {
      this.enabled = false;
      this.onStatusChange("Local Fallback");
      return;
    }

    const app = getApps().length ? getApps()[0] : initializeApp(this.config);
    this.db = getFirestore(app);
    this.enabled = true;
    this.onStatusChange("Firestore Live");
  }

  saveLocal(key, data) {
    try {
      localStorage.setItem(this.storagePrefix + key, JSON.stringify(data));
    } catch (_) {}
  }

  loadLocal(key, fallback = null) {
    try {
      const raw = localStorage.getItem(this.storagePrefix + key);
      return raw ? JSON.parse(raw) : fallback;
    } catch (_) {
      return fallback;
    }
  }

  watchCollection(colName, onData, onError) {
    const cached = this.loadLocal(colName, []);
    if (cached.length) onData(cached, { fromCache: true, source: "localStorage" });

    if (!this.enabled) {
      this.onStatusChange(navigator.onLine ? "Local Fallback" : "Offline");
      return () => {};
    }

    const colRef = collection(this.db, colName);
    const unsub = onSnapshot(
      colRef,
      (snap) => {
        const rows = snap.docs.map((d) => ({ id: d.id, ...d.data() }));
        this.saveLocal(colName, rows);
        this.onStatusChange("Firestore Live");
        onData(rows, { fromCache: snap.metadata.fromCache, source: "firestore" });
      },
      (err) => {
        this.onStatusChange(navigator.onLine ? "Local Fallback" : "Offline");
        if (onError) onError(err);
      }
    );

    this.unsubscribers.push(unsub);
    return unsub;
  }

  async upsertDoc(colName, docId, payload) {
    if (!this.enabled) return { ok: false, reason: "cloud_disabled" };
    const ref = doc(this.db, colName, docId);
    await setDoc(
      ref,
      { ...payload, updatedAt: serverTimestamp() },
      { merge: true }
    );
    return { ok: true, id: docId };
  }

  // Dispatch Gate: Locks dispatch/pickup until all ITM-... items are marked Done
  async updateOrderStatusWithGate(orderId, nextStatus, actorId = "SYSTEM") {
    const gatedStatuses = ["DISPATCHED", "PICKED_UP", "ON_ROUTE", "DELIVERED"];

    if (!this.enabled) {
      return { ok: false, reason: "cloud_disabled" };
    }

    const orderRef = doc(this.db, "orders", orderId);
    return runTransaction(this.db, async (tx) => {
      const snap = await tx.get(orderRef);
      if (!snap.exists()) {
        throw new Error("Order not found: " + orderId);
      }

      const order = snap.data();
      const items = Array.isArray(order.items) ? order.items : [];
      const allItemsDone =
        items.length > 0 &&
        items.every((it) => String(it.status || "").toLowerCase() === "done");

      if (gatedStatuses.includes(nextStatus) && !allItemsDone) {
        throw new Error("Dispatch Gate Locked: Sabhi ITM-... items Done nahi hain.");
      }

      tx.update(orderRef, {
        status: nextStatus,
        allItemsDone,
        lastUpdatedBy: actorId,
        updatedAt: serverTimestamp()
      });

      return { ok: true, status: nextStatus, allItemsDone };
    });
  }

  // Rider Capacity Cap: 1 primary order + max 4 extra QR-scanned orders (total 5)
  async assignExtraQrOrder(riderId, orderId) {
    if (!this.enabled) {
      return { ok: false, reason: "cloud_disabled" };
    }

    const riderRef = doc(this.db, "riders", riderId);
    const orderRef = doc(this.db, "orders", orderId);

    return runTransaction(this.db, async (tx) => {
      const [riderSnap, orderSnap] = await Promise.all([
        tx.get(riderRef),
        tx.get(orderRef)
      ]);

      if (!riderSnap.exists()) throw new Error("Rider not found: " + riderId);
      if (!orderSnap.exists()) throw new Error("Order not found: " + orderId);

      const rider = riderSnap.data();
      const extraOrders = Array.isArray(rider.extraQrOrders) ? rider.extraQrOrders : [];

      if (extraOrders.includes(orderId)) {
        return { ok: true, extraQrCount: extraOrders.length, duplicate: true };
      }

      if (extraOrders.length >= 4) {
        throw new Error("Batch Limit Reached: Max 4 extra QR orders allowed (1 primary + 4 extra).");
      }

      const nextExtra = [...extraOrders, orderId];
      tx.update(riderRef, {
        extraQrOrders: nextExtra,
        extraQrCount: nextExtra.length,
        updatedAt: serverTimestamp()
      });

      tx.update(orderRef, {
        assignedRiderId: riderId,
        isExtraQrBatch: true,
        updatedAt: serverTimestamp()
      });

      return { ok: true, extraQrCount: nextExtra.length };
    });
  }

  // Railway / Cross-Zone QR Handoff between riders
  async executeQrHandoff({ orderId, fromRiderId, toRiderId, checkpoint = "Cross-Zone / Railway QR" }) {
    if (!this.enabled) {
      return { ok: false, reason: "cloud_disabled" };
    }

    const fromRef = doc(this.db, "riders", fromRiderId);
    const toRef = doc(this.db, "riders", toRiderId);
    const orderRef = doc(this.db, "orders", orderId);

    return runTransaction(this.db, async (tx) => {
      const [fromSnap, toSnap, orderSnap] = await Promise.all([
        tx.get(fromRef),
        tx.get(toRef),
        tx.get(orderRef)
      ]);

      if (!fromSnap.exists() || !toSnap.exists() || !orderSnap.exists()) {
        throw new Error("Invalid rider or order for QR handoff.");
      }

      const fromRider = fromSnap.data();
      const toRider = toSnap.data();
      const toExtra = Array.isArray(toRider.extraQrOrders) ? toRider.extraQrOrders : [];

      if (toExtra.length >= 4 && toRider.primaryOrderId && toRider.primaryOrderId !== orderId) {
        throw new Error("Target rider batch full (max 4 extra QR orders).");
      }

      const nextFromExtra = (fromRider.extraQrOrders || []).filter((id) => id !== orderId);
      const nextFromPrimary = fromRider.primaryOrderId === orderId ? null : fromRider.primaryOrderId;

      const updatesTo = {
        handoffIncomingOrderId: orderId,
        updatedAt: serverTimestamp()
      };
      if (!toRider.primaryOrderId) {
        updatesTo.primaryOrderId = orderId;
      } else if (!toExtra.includes(orderId)) {
        updatesTo.extraQrOrders = [...toExtra, orderId];
        updatesTo.extraQrCount = toExtra.length + 1;
      }

      tx.update(fromRef, {
        primaryOrderId: nextFromPrimary,
        extraQrOrders: nextFromExtra,
        extraQrCount: nextFromExtra.length,
        updatedAt: serverTimestamp()
      });

      tx.update(toRef, updatesTo);

      const existingLogs = Array.isArray(orderSnap.data().qrHandoffLog)
        ? orderSnap.data().qrHandoffLog
        : [];

      tx.update(orderRef, {
        assignedRiderId: toRiderId,
        previousRiderId: fromRiderId,
        checkpoint,
        status: "ON_ROUTE",
        qrHandoffLog: [
          ...existingLogs,
          {
            fromRiderId,
            toRiderId,
            checkpoint,
            atIso: new Date().toISOString()
          }
        ],
        updatedAt: serverTimestamp()
      });

      return { ok: true, orderId, fromRiderId, toRiderId };
    });
  }

  // Append-only ledger writer for Maharaja Bank Wallet & Khata Ledger
  async appendLedgerEntry(ledgerCollection, entry) {
    const allowedLedgers = ["maharajaBankLedger", "khataEntries"];
    if (!allowedLedgers.includes(ledgerCollection)) {
      throw new Error("Unsupported append-only ledger: " + ledgerCollection);
    }

    const record = {
      ...entry,
      immutable: true,
      createdAtIso: entry.createdAtIso || new Date().toISOString()
    };

    const localList = this.loadLocal(ledgerCollection, []);
    localList.push(record);
    this.saveLocal(ledgerCollection, localList);

    if (!this.enabled) {
      return { ok: true, offlineQueued: true, record };
    }

    const docRef = await addDoc(collection(this.db, ledgerCollection), {
      ...record,
      createdAt: serverTimestamp()
    });

    return { ok: true, id: docRef.id, record };
  }

  async syncNow(collections = ["orders", "riders", "commodities", "negotiations", "maharajaBankLedger", "khataEntries"]) {
    if (!this.enabled) {
      this.onStatusChange(navigator.onLine ? "Local Fallback" : "Offline");
      return { ok: false, reason: "cloud_disabled" };
    }

    this.onStatusChange("Firestore Live");
    for (const colName of collections) {
      const localItems = this.loadLocal(colName, []);
      for (const item of localItems) {
        if (item && item.id) {
          await getDoc(doc(this.db, colName, String(item.id))).catch(() => {});
        }
      }
    }
    return { ok: true };
  }

  destroy() {
    while (this.unsubscribers.length) {
      const fn = this.unsubscribers.pop();
      if (typeof fn === "function") fn();
    }
  }
      }
