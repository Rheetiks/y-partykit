"use strict";
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __export = (target, all) => {
  for (var name in all)
    __defProp(target, name, { get: all[name], enumerable: true });
};
var __copyProps = (to, from, except, desc) => {
  if (from && typeof from === "object" || typeof from === "function") {
    for (let key of __getOwnPropNames(from))
      if (!__hasOwnProp.call(to, key) && key !== except)
        __defProp(to, key, { get: () => from[key], enumerable: !(desc = __getOwnPropDesc(from, key)) || desc.enumerable });
  }
  return to;
};
var __toESM = (mod, isNodeMode, target) => (target = mod != null ? __create(__getProtoOf(mod)) : {}, __copyProps(
  // If the importer is in node compatibility mode or this is not an ESM
  // file that has been converted to a CommonJS file using a Babel-
  // compatible transform (i.e. "__esModule" has not been set), then set
  // "default" to the CommonJS "module.exports" for node compatibility.
  isNodeMode || !mod || !mod.__esModule ? __defProp(target, "default", { value: mod, enumerable: true }) : target,
  mod
));
var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);

// src/index.ts
var index_exports = {};
__export(index_exports, {
  onConnect: () => onConnect,
  unstable_getYDoc: () => unstable_getYDoc
});
module.exports = __toCommonJS(index_exports);
var decoding = __toESM(require("lib0/decoding"));
var encoding = __toESM(require("lib0/encoding"));
var import_lodash = __toESM(require("lodash.debounce"));
var awarenessProtocol = __toESM(require("y-protocols/awareness"));
var syncProtocol = __toESM(require("y-protocols/sync"));
var import_yjs2 = require("yjs");

// src/chunking.ts
var BATCH_SENTINEL = "y-pk-batch";
var TRACE_ENABLED = false;
var trace = (...args) => TRACE_ENABLED && console.log(...args);
var handleChunked = (receive) => {
  let batch;
  let start;
  return (message) => {
    if (typeof message === "string") {
      return;
    }
    if (isBatchSentinel(message.data)) {
      const marker = parseBatchMarker(message.data);
      if (marker.type === "start") {
        batch = [];
        start = marker;
      }
      if (marker.type === "end") {
        if (batch) {
          try {
            assertEquality(start?.id, marker.id, "client id");
            assertEquality(start?.count, marker.count, "client counts");
            assertEquality(start?.size, marker.size, "client size");
            const size = batch.reduce(
              (sum, buffer) => sum + buffer.byteLength,
              0
            );
            const bytes = new Uint8Array(size);
            let bytesWritten = 0;
            for (const chunk2 of batch) {
              bytes.set(new Uint8Array(chunk2), bytesWritten);
              bytesWritten += chunk2.byteLength;
            }
            assertEquality(marker.count, batch.length, "received batch count");
            assertEquality(marker.size, bytesWritten, "client size");
            receive(bytes);
          } catch (e) {
            console.error(e);
            throw e;
          } finally {
            batch = void 0;
            start = void 0;
          }
        }
      }
    } else if (batch) {
      batch.push(message.data);
    } else {
      receive(new Uint8Array(message.data));
    }
  };
};
function assertEquality(expected, actual, label) {
  if (expected !== actual) {
    throw new Error(
      `Mismatching ${label}! Expected ${expected}, got ${actual}`
    );
  } else {
    trace(`Matching ${label}: ${expected}`);
  }
}
function isBatchSentinel(msg) {
  return typeof msg === "string" && msg.startsWith(BATCH_SENTINEL);
}
function parseBatchMarker(msg) {
  const [sentinel, data] = msg.split("#", 2);
  if (sentinel !== BATCH_SENTINEL) {
    throw new Error("Unexpected batch marker: " + msg);
  }
  const batch = JSON.parse(data);
  if (batch.type !== "start" && batch.type !== "end") {
    throw new Error("Unexpected batch data: " + msg);
  }
  return batch;
}

// src/storage.ts
var import_decoding = require("lib0/decoding");
var import_encoding = require("lib0/encoding");
var import_yjs = require("yjs");
var BINARY_BITS_32 = 4294967295;
var TRACE_ENABLED2 = false;
var trace2 = (...args) => TRACE_ENABLED2 && console.log(...args);
var keyEncoding = {
  encode(arr) {
    const resultArr = [];
    for (const item of arr) {
      resultArr.push(
        // TODO: This is a bit hacky, but it works
        typeof item === "string" ? `"${item}"` : `${item}`.padStart(9, "0")
      );
    }
    return resultArr.join("#");
  },
  decode(str) {
    return str.split("#").map(
      (el) => el.startsWith('"') ? JSON.parse(el) : parseInt(el, 10)
    );
  }
};
async function levelGet(db, key) {
  const prefix = keyEncoding.encode(key);
  const res = await db.list({
    start: prefix,
    end: `${prefix}#zzzzz`
  });
  if (res.size === 0) {
    return null;
  }
  const finalArrayLength = Array.from(res.values()).reduce(
    (acc, val) => acc + val.length,
    0
  );
  const finalArray = new Uint8Array(finalArrayLength);
  let offset = 0;
  for (const val of res.values()) {
    finalArray.set(val, offset);
    offset += val.length;
  }
  return finalArray;
}
async function levelPut(db, key, val) {
  const chunks = [];
  for (let i = 0; i < val.length; i += 128 * 1024) {
    chunks.push(val.slice(i, i + 128 * 1024));
  }
  const keyPrefix = keyEncoding.encode(key);
  for (let i = 0; i < chunks.length; i++) {
    await db.put(`${keyPrefix}#${i.toString().padStart(3, "0")}`, chunks[i]);
  }
}
function groupBy(arr, fn) {
  const map = /* @__PURE__ */ new Map();
  for (const el of arr) {
    const key = fn(el);
    if (!map.has(key)) {
      map.set(key, []);
    }
    map.get(key).push(el);
  }
  return map;
}
function chunk(arr, size) {
  const chunks = [];
  for (let i = 0; i < arr.length; i += size) {
    chunks.push(arr.slice(i, i + size));
  }
  return chunks;
}
async function getLevelBulkData(db, opts2) {
  const res = await db.list({
    start: keyEncoding.encode(opts2.gte),
    end: keyEncoding.encode(opts2.lt),
    reverse: opts2.reverse,
    limit: opts2.limit
  });
  const grouped = groupBy(
    Array.from(res.entries()),
    ([key]) => key.split("#").slice(0, -1).join("#")
  );
  const result = [];
  for (const [key, values] of grouped.entries()) {
    const finalArrayLength = values.reduce(
      (acc, val) => acc + val[1].length,
      0
    );
    const finalArray = new Uint8Array(finalArrayLength);
    let offset = 0;
    for (const [, val] of values) {
      finalArray.set(val, offset);
      offset += val.length;
    }
    result.push({
      key: keyEncoding.decode(key),
      value: finalArray
    });
  }
  return result;
}
async function getLevelKeyRangeAsEncoded(db, opts2) {
  const res = await db.list({
    start: keyEncoding.encode(opts2.gte),
    end: keyEncoding.encode(opts2.lt),
    reverse: opts2.reverse,
    limit: opts2.limit
  });
  return [...res.keys()];
}
async function getLevelUpdates(db, docName, opts2 = {
  values: true,
  keys: false
}) {
  return getLevelBulkData(db, {
    gte: createDocumentUpdateKey(docName, 0),
    lt: createDocumentUpdateKey(docName, BINARY_BITS_32),
    ...opts2
  });
}
async function getCurrentUpdateClock(db, docName) {
  return getLevelUpdates(db, docName, {
    keys: true,
    values: false,
    reverse: true,
    limit: 1
  }).then((datums) => {
    if (datums.length === 0) {
      return -1;
    } else {
      const ret = datums[0].key[3];
      if (typeof ret !== "number") {
        throw new Error("Expected number, got " + typeof ret);
      }
      return ret;
    }
  });
}
async function clearRange(db, gte, lt) {
  const keys = await getLevelKeyRangeAsEncoded(db, {
    gte,
    lt
  });
  await db.transaction(
    () => Promise.all(chunk(keys, 128).map((keysToDelete) => db.delete(keysToDelete)))
  );
}
async function clearUpdatesRange(db, docName, from, to) {
  return clearRange(
    db,
    createDocumentUpdateKey(docName, from),
    createDocumentUpdateKey(docName, to)
  );
}
function createDocumentUpdateKey(docName, clock) {
  return ["v1", docName, "update", clock];
}
function createDocumentStateVectorKey(docName) {
  return ["v1_sv", docName];
}
function mergeUpdates(updates) {
  const ydoc = new import_yjs.Doc();
  ydoc.transact(() => {
    for (let i = 0; i < updates.length; i++) {
      (0, import_yjs.applyUpdate)(ydoc, updates[i]);
    }
  });
  return { update: (0, import_yjs.encodeStateAsUpdate)(ydoc), sv: (0, import_yjs.encodeStateVector)(ydoc) };
}
async function writeStateVector(db, docName, sv, clock) {
  const encoder = (0, import_encoding.createEncoder)();
  (0, import_encoding.writeVarUint)(encoder, clock);
  (0, import_encoding.writeVarUint8Array)(encoder, sv);
  await levelPut(
    db,
    createDocumentStateVectorKey(docName),
    (0, import_encoding.toUint8Array)(encoder)
  );
}
function decodeLeveldbStateVector(buf) {
  const decoder = (0, import_decoding.createDecoder)(buf);
  const clock = (0, import_decoding.readVarUint)(decoder);
  const sv = (0, import_decoding.readVarUint8Array)(decoder);
  return { sv, clock };
}
async function readStateVector(db, docName) {
  const buf = await levelGet(db, createDocumentStateVectorKey(docName));
  if (buf === null) {
    return { sv: null, clock: -1 };
  }
  return decodeLeveldbStateVector(buf);
}
async function flushDocument(db, docName, stateAsUpdate, stateVector) {
  const clock = await storeUpdate(db, docName, stateAsUpdate);
  await writeStateVector(db, docName, stateVector, clock);
  void clearUpdatesRange(db, docName, 0, clock);
  return clock;
}
async function storeUpdate(db, docName, update) {
  const clock = await getCurrentUpdateClock(db, docName);
  if (clock === -1) {
    const ydoc = new import_yjs.Doc();
    (0, import_yjs.applyUpdate)(ydoc, update);
    const sv = (0, import_yjs.encodeStateVector)(ydoc);
    await writeStateVector(db, docName, sv, 0);
  }
  await levelPut(db, createDocumentUpdateKey(docName, clock + 1), update);
  return clock + 1;
}
var YPartyKitStorage = class {
  db;
  tr;
  _transact(fn) {
    throw Error("implement _transact");
    return fn(this.db);
  }
  constructor(storage) {
    const db = this.db = storage;
    this.tr = Promise.resolve();
    this._transact = (f) => {
      const currTr = this.tr;
      this.tr = (async () => {
        await currTr;
        let res = (
          /** @type {any} */
          null
        );
        try {
          res = await f(db);
        } catch (err) {
          console.warn("Error during y-partykit-storage transaction", err);
        }
        return res;
      })();
      return this.tr;
    };
  }
  async compactUpdateLog(docName, maxUpdates, maxBytes) {
    return this._transact(async (db) => {
      const updates = await getLevelUpdates(db, docName);
      const flush = async () => {
        trace2("[compactUpdateLog]", "Compacting document update log!");
        const { update, sv } = mergeUpdates(updates.map((u) => u.value));
        await flushDocument(db, docName, update, sv);
      };
      trace2("[compactUpdateLog]", { docName, maxUpdates, maxBytes });
      trace2("[compactUpdateLog]", "Current update count:", updates.length);
      if (updates.length > maxUpdates) {
        trace2(
          "[compactUpdateLog]",
          `Update count exceeds maximum allowed: ${updates.length} > ${maxUpdates}`
        );
        return flush();
      }
      const totalBytes = updates.reduce(
        (size, u) => size + u.value.byteLength,
        0
      );
      trace2("[compactUpdateLog]", "Current update size:", totalBytes);
      if (totalBytes > maxBytes && updates.length > 1) {
        trace2(
          "[compactUpdateLog]",
          `Update total size exceeds maximum allowed: ${totalBytes} > ${maxBytes}`
        );
        return flush();
      }
      trace2("[compactUpdateLog]", "Skipping compacting update log...");
      return Promise.resolve();
    });
  }
  async getYDoc(docName) {
    return this._transact(async (db) => {
      const updates = await getLevelUpdates(db, docName);
      const ydoc = new import_yjs.Doc();
      ydoc.transact(() => {
        for (let i = 0; i < updates.length; i++) {
          (0, import_yjs.applyUpdate)(ydoc, updates[i].value);
        }
      });
      return ydoc;
    });
  }
  async getStateVector(docName) {
    return this._transact(async (db) => {
      const { clock, sv } = await readStateVector(db, docName);
      let curClock = -1;
      if (sv !== null) {
        curClock = await getCurrentUpdateClock(db, docName);
      }
      if (sv !== null && clock === curClock) {
        return sv;
      } else {
        const updates = await getLevelUpdates(db, docName);
        const { update, sv: sv2 } = mergeUpdates(updates.map((u) => u.value));
        await flushDocument(db, docName, update, sv2);
        return sv2;
      }
    });
  }
  async storeUpdate(docName, update) {
    return this._transact((db) => storeUpdate(db, docName, update));
  }
};

// src/index.ts
function assert(condition, message) {
  if (!condition) {
    throw new Error(message);
  }
}
var MAX_BYTES = 1e7;
var MAX_UPDATES = Number.MAX_SAFE_INTEGER;
var wsReadyStateConnecting = 0;
var wsReadyStateOpen = 1;
var docs = /* @__PURE__ */ new Map();
var opts = /* @__PURE__ */ new WeakMap();
var hashOptions = (options) => {
  return JSON.stringify(
    options,
    (_key, value) => (
      // don't compare function implementation, just whether we had one
      typeof value === "function" ? "function() {}" : value
    )
  );
};
var didWarnAboutOptionsChange = false;
var warnIfOptionsChanged = (doc, options) => {
  if (didWarnAboutOptionsChange) return;
  const prevOpts = opts.get(doc);
  const currOpts = hashOptions(options);
  if (prevOpts !== currOpts) {
    didWarnAboutOptionsChange = true;
    console.warn(
      "Document was previously initialized with different options. Provided options are ignored."
    );
    console.log("Previous options:", prevOpts);
    console.log("Provided options:", currOpts);
  }
};
var messageSync = 0;
var messageAwareness = 1;
function updateHandler(update, origin, doc) {
  const encoder = encoding.createEncoder();
  encoding.writeVarUint(encoder, messageSync);
  syncProtocol.writeUpdate(encoder, update);
  const message = encoding.toUint8Array(encoder);
  doc.conns.forEach((_, conn) => send(doc, conn, message));
}
var WSSharedDoc = class extends import_yjs2.Doc {
  name;
  conns;
  awareness;
  storage;
  persist;
  persistMaxBytes = MAX_BYTES;
  persistMaxUpdates = MAX_UPDATES;
  gc;
  constructor(room, options) {
    super({ gc: options.gc ?? !options.persist });
    this.gc = options.gc ?? !options.persist;
    this.name = room.id;
    if (options.persist) {
      if (options.persist === true) {
        console.warn(
          "y-partykit: Using deprecated option `persist: true`. Choose an explicit persistence strategy instead. See: https://docs.partykit.io/reference/y-partykit-api/#persistence"
        );
        this.persist = {
          mode: "history",
          maxBytes: MAX_BYTES,
          maxUpdates: MAX_UPDATES
        };
      } else if (options.persist?.mode === "history") {
        if ((options.persist.maxBytes ?? 0) > MAX_BYTES) {
          console.warn(
            "y-partykit: `persist.maxBytes` exceeds maximum allowed value 10_000_000 (10MB). Using default value instead. See: https://docs.partykit.io/reference/y-partykit-api/#persistence"
          );
        }
        const { maxBytes, maxUpdates } = options.persist;
        this.persist = {
          mode: "history",
          maxBytes: Math.min(MAX_BYTES, maxBytes || MAX_BYTES),
          maxUpdates: Math.min(MAX_UPDATES, maxUpdates || MAX_UPDATES)
        };
      } else {
        this.persist = options.persist;
      }
    }
    if (options.persist) {
      this.storage = new YPartyKitStorage(room.storage);
    }
    this.conns = /* @__PURE__ */ new Map();
    this.awareness = new awarenessProtocol.Awareness(this);
    this.awareness.setLocalState(null);
    const awarenessChangeHandler = ({
      added,
      updated,
      removed
    }, conn) => {
      const changedClients = added.concat(updated, removed);
      if (conn !== null) {
        const connControlledIDs = (
          /** @type {Set<number>} */
          this.conns.get(conn)
        );
        if (connControlledIDs !== void 0) {
          added.forEach((clientID) => {
            connControlledIDs.add(clientID);
          });
          removed.forEach((clientID) => {
            connControlledIDs.delete(clientID);
          });
        }
      }
      const encoder = encoding.createEncoder();
      encoding.writeVarUint(encoder, messageAwareness);
      encoding.writeVarUint8Array(
        encoder,
        awarenessProtocol.encodeAwarenessUpdate(this.awareness, changedClients)
      );
      const buff = encoding.toUint8Array(encoder);
      this.conns.forEach((_, c) => {
        send(this, c, buff);
      });
    };
    this.awareness.on("update", awarenessChangeHandler);
    this.on("update", updateHandler);
  }
  async bindState() {
    assert(this.storage, "Storage not set");
    const persistedYdoc = await this.storage.getYDoc(this.name);
    (0, import_yjs2.applyUpdate)(this, (0, import_yjs2.encodeStateAsUpdate)(persistedYdoc));
    this.on("update", (update) => {
      assert(this.storage, "Storage not set");
      this.storage.storeUpdate(this.name, update).catch((e) => {
        console.error("Error storing update", e);
      });
    });
  }
  /**
   * Appends the entire document state as an update to the update log.
   */
  async writeState() {
    assert(this.storage, "Storage not set");
    const newUpdates = (0, import_yjs2.encodeStateAsUpdate)(this);
    await this.storage.storeUpdate(this.name, newUpdates);
  }
  /**
   * Replaces the current update log with the current state of the document.
   */
  async compactUpdateLog() {
    assert(this.storage, "Storage not set");
    await this.storage.compactUpdateLog(
      this.name,
      this.persist?.mode === "history" && this.persist.maxUpdates || 0,
      this.persist?.mode === "history" && this.persist.maxBytes || 0
    );
  }
};
var CALLBACK_DEFAULTS = {
  debounceWait: 2e3,
  debounceMaxWait: 1e4,
  timeout: 5e3,
  objects: {}
};
function getContent(objName, objType, doc) {
  switch (objType) {
    case "Array":
      return doc.getArray(objName);
    case "Map":
      return doc.getMap(objName);
    case "Text":
      return doc.getText(objName);
    case "XmlFragment":
      return doc.getXmlFragment(objName);
    case "XmlElement":
      return doc.getXmlElement(objName);
    default:
      return {
        toJSON() {
          throw new Error(`Unknown shared object type: ${objType}`);
        }
      };
  }
}
var getYDocPromises = /* @__PURE__ */ new Map();
async function getYDoc(room, options) {
  let doc = docs.get(room.id);
  if (doc) {
    warnIfOptionsChanged(doc, options);
    return doc;
  }
  const hashedOptions = hashOptions(options);
  if (options.gc && options.persist) {
    throw new Error("Cannot use gc and persist at the same time");
  }
  if (options.gc === void 0 && (options.persist === void 0 || options.persist === false)) {
    options.gc = true;
    options.persist = false;
  }
  if (options.gc === void 0 && options.persist) {
    options.gc = false;
  }
  doc = new WSSharedDoc(room, options);
  const { callback, load } = options;
  if (load) {
    const src = await load();
    if (src != null) {
      const state = (0, import_yjs2.encodeStateAsUpdate)(src);
      (0, import_yjs2.applyUpdate)(doc, state);
    }
  }
  if (callback !== void 0) {
    doc.on(
      "update",
      (0, import_lodash.default)(
        async (update, origin, doc2) => {
          if (callback.url) {
            const dataToSend = {
              // @ts-expect-error - TODO: fix this
              room: doc2.name,
              data: {}
            };
            const callbackObjects = callback.objects || CALLBACK_DEFAULTS.objects;
            const sharedObjectList = Object.keys(callbackObjects);
            sharedObjectList.forEach((sharedObjectName) => {
              const sharedObjectType = callbackObjects[sharedObjectName];
              dataToSend.data[sharedObjectName] = {
                type: sharedObjectType,
                content: getContent(
                  sharedObjectName,
                  sharedObjectType,
                  doc2
                ).toJSON()
              };
            });
            try {
              const res = await fetch(callback.url, {
                method: "POST",
                headers: {
                  "Content-Type": "application/json",
                  ...callback.headers && Object.fromEntries(callback.headers)
                },
                body: JSON.stringify(dataToSend),
                signal: AbortSignal.timeout(
                  callback.timeout || CALLBACK_DEFAULTS.timeout
                )
              });
              if (!res.ok) {
                console.error("failed to persist:", await res.text());
              }
            } catch (err) {
              console.error("failed to persist:", err);
            }
          }
          if (callback.handler) {
            try {
              await callback.handler(doc2);
            } catch (err) {
              console.error("failed to persist:", err);
            }
          }
        },
        callback.debounceWait || CALLBACK_DEFAULTS.debounceWait,
        {
          maxWait: callback.debounceMaxWait || CALLBACK_DEFAULTS.debounceMaxWait
        }
      )
    );
  }
  if (doc.persist) {
    await doc.bindState();
  }
  docs.set(room.id, doc);
  opts.set(doc, hashedOptions);
  return doc;
}
function readSyncMessage(decoder, encoder, doc, transactionOrigin, readOnly = false) {
  const messageType = decoding.readVarUint(decoder);
  switch (messageType) {
    case syncProtocol.messageYjsSyncStep1:
      syncProtocol.readSyncStep1(decoder, encoder, doc);
      break;
    case syncProtocol.messageYjsSyncStep2:
      if (!readOnly)
        syncProtocol.readSyncStep2(decoder, doc, transactionOrigin);
      break;
    case syncProtocol.messageYjsUpdate:
      if (!readOnly) syncProtocol.readUpdate(decoder, doc, transactionOrigin);
      break;
    default:
      throw new Error("Unknown message type");
  }
  return messageType;
}
function messageListener(conn, doc, message, readOnly) {
  try {
    const encoder = encoding.createEncoder();
    const decoder = decoding.createDecoder(message);
    const messageType = decoding.readVarUint(decoder);
    switch (messageType) {
      case messageSync:
        encoding.writeVarUint(encoder, messageSync);
        readSyncMessage(decoder, encoder, doc, conn, readOnly);
        if (encoding.length(encoder) > 1) {
          send(doc, conn, encoding.toUint8Array(encoder));
        }
        break;
      case messageAwareness: {
        awarenessProtocol.applyAwarenessUpdate(
          doc.awareness,
          decoding.readVarUint8Array(decoder),
          conn
        );
        break;
      }
    }
  } catch (err) {
    console.error(err);
    doc.emit("error", [err]);
  }
}
function closeConn(doc, conn) {
  if (doc.conns.has(conn)) {
    const controlledIds = doc.conns.get(conn);
    doc.conns.delete(conn);
    awarenessProtocol.removeAwarenessStates(
      doc.awareness,
      Array.from(controlledIds),
      null
    );
    if (doc.conns.size === 0 && doc.persist) {
      doc.compactUpdateLog().then(
        () => {
          doc.destroy();
        },
        (err) => {
          doc.emit("error", [err]);
        }
      );
      docs.delete(doc.name);
    }
  }
  try {
    conn.close();
  } catch (e) {
    console.warn("failed to close connection", e);
  }
}
function send(doc, conn, m) {
  if (conn.readyState !== void 0 && conn.readyState !== wsReadyStateConnecting && conn.readyState !== wsReadyStateOpen) {
    closeConn(doc, conn);
  }
  try {
    conn.send(m);
  } catch (e) {
    closeConn(doc, conn);
  }
}
var unstable_getYDoc = getYDoc;
async function onConnect(conn, room, opts2 = {}) {
  const options = { ...opts2 };
  if (!getYDocPromises.has(room.id)) {
    getYDocPromises.set(room.id, getYDoc(room, options));
  }
  const doc = await getYDocPromises.get(room.id);
  getYDocPromises.delete(room.id);
  doc.conns.set(conn, /* @__PURE__ */ new Set());
  conn.addEventListener(
    "message",
    handleChunked((data) => {
      if (typeof data !== "string") {
        return messageListener(
          conn,
          doc,
          new Uint8Array(data),
          options.readOnly ?? false
        );
      } else {
      }
    })
  );
  conn.addEventListener("close", () => {
    closeConn(doc, conn);
  });
  {
    const encoder = encoding.createEncoder();
    encoding.writeVarUint(encoder, messageSync);
    syncProtocol.writeSyncStep1(encoder, doc);
    send(doc, conn, encoding.toUint8Array(encoder));
    const awarenessStates = doc.awareness.getStates();
    if (awarenessStates.size > 0) {
      const encoder2 = encoding.createEncoder();
      encoding.writeVarUint(encoder2, messageAwareness);
      encoding.writeVarUint8Array(
        encoder2,
        awarenessProtocol.encodeAwarenessUpdate(
          doc.awareness,
          Array.from(awarenessStates.keys())
        )
      );
      send(doc, conn, encoding.toUint8Array(encoder2));
    }
  }
}
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  onConnect,
  unstable_getYDoc
});
