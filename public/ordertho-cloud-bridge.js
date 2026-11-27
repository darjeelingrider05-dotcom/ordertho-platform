import { initializeApp, getApps } from "https://www.gstatic.com/firebasejs/10.12.2/firebase-app.js";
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
} from "https://www.gstatic.com/firebasejs/10.12.2/firebase-firestore.js";

export class OrderthoCloudBridge {
  constructor(firebaseConfig, options = {}) {
    this.config = firebaseConfig;
    this.options = options;
    this.enabled = Boolean(firebaseConfig && firebaseConfig.apiKey && firebaseConfig.projectId);
    this.onStatusChange = typeof options.onStatusChange === "function" ? options.onStatusChange : () => {};
    this.unsubscribers = [];
    this.app = null;
    this.db = null;

    if (this.enabled) {
      try {
        this.app = getApps().length ? getApps()[0] : initializeApp(firebaseConfig);
        this.db = getFirestore(this.app);
        this.onStatusChange("Firestore Live");
      } catch (err) {
        console.error("Firebase init error:", err);
        this.enabled = false;
        this.onStatusChange("Local Fallback");
      }
    } else {
      this.onStatusChange("Local Fallback");
    }
  }

  getLocalKey(colName) {
    return `ordertho_local_${colName}`;
  }

  loadLocal(colName) {
    try {
      const raw = localStorage.getItem(this.getLocalKey(colName));
      const parsed = raw ? JSON.parse(raw) : [];
      return Array.isArray(parsed) ? parsed : [];
    } catch {
      return [];
    }
  }

  saveLocal(colName, items) {
    try {
      localStorage.setItem(this.getLocalKey(colName), JSON.stringify(items));
    } catch (err) {
      console.error("Local save error:", err);
    }
  }

  watchCollection(colName, onData) {
    const emitLocal = () => {
      try {
        onData(this.loadLocal(colName));
      } catch (err) {
        console.error("Local watch error:", err);
      }
    };

    emitLocal();

    if (!this.enabled || !this.db) {
      this.onStatusChange("Local Fallback");
      return () => {};
    }

    try {
      const colRef = collection(this.db, colName);
      const unsub = onSnapshot(
        colRef,
        (snapshot) => {
          this.onStatusChange("Firestore Live");
          const rows = [];
          snapshot.forEach((d) => {
            rows.push({ id: d.id, ...d.data() });
          });
          this.saveLocal(colName, rows);
          onData(rows);
        },
        (err) => {
          console.error(`Firestore watch error (${colName}):`, err);
          this.onStatusChange("Local Fallback");
          emitLocal();
        }
      );

      this.unsubscribers.push(unsub);
      return unsub;
    } catch (err) {
      console.error("watchCollection failed:", err);
      this.onStatusChange("Local Fallback");
      return () => {};
    }
  }

  async upsertDoc(colName, docId, payload) {
    const current = this.loadLocal(colName);
    const id = docId || payload.id || `doc_${Date.now()}`;
    const record = { ...payload, id, updatedAtLocal: Date.now() };
    const idx = current.findIndex((x) => x && x.id === id);
    if (idx >= 0) {
      current[idx] = { ...current[idx], ...record };
    } else {
      current.unshift(record);
    }
    this.saveLocal(colName, current);

    if (!this.enabled || !this.db) {
      return { ok: true, id, mode: "local" };
    }

    try {
      await setDoc(
        doc(this.db, colName, id),
        { ...payload, id, updatedAt: serverTimestamp() },
        { merge: true }
      );
      return { ok: true, id, mode: "cloud" };
    } catch (err) {
      console.error("upsertDoc error:", err);
      return { ok: false, id, error: err.message };
    }
  }

  async updateOrderStatusWithGate(orderId, nextStatus, extra = {}) {
    return this.upsertDoc("orders", orderId, { status: nextStatus, ...extra });
  }

  async assignExtraQrOrder(orderId, riderId) {
    return this.upsertDoc("orders", orderId, { riderId, qrAssignedAt: Date.now() });
  }

  async executeQrHandoff(orderId, handoffMeta = {}) {
    return this.upsertDoc("orders", orderId, { status: "HANDED_OFF", ...handoffMeta });
  }

  async appendLedgerEntry(entry) {
    const id = entry.id || `khata_${Date.now()}`;
    return this.upsertDoc("khata_ledger", id, { ...entry, id, createdAtLocal: Date.now() });
  }

  async syncNow(collections = ["orders", "khata_ledger"]) {
    if (!this.enabled || !this.db) {
      this.onStatusChange("Local Fallback");
      return { ok: false, reason: "cloud_disabled" };
    }

    try {
      this.onStatusChange("Firestore Live");
      for (const colName of collections) {
        const localItems = this.loadLocal(colName);
        for (const item of localItems) {
          if (item && item.id) {
            await getDoc(doc(this.db, colName, item.id));
          }
        }
      }
      return { ok: true };
    } catch (err) {
      console.error("syncNow error:", err);
      this.onStatusChange("Local Fallback");
      return { ok: false, error: err.message };
    }
  }

  destroy() {
    while (this.unsubscribers.length) {
      const fn = this.unsubscribers.pop();
      if (typeof fn === "function") fn();
    }
  }
          }
              
