import {
  handleChunked
} from "./chunk-2H6M6QIA.mjs";
import {
  YPartyKitStorage
} from "./chunk-YNZY542Q.mjs";

// src/index.ts
import * as decoding from "lib0/decoding";
import * as encoding from "lib0/encoding";
import debounce from "lodash.debounce";
import * as awarenessProtocol from "y-protocols/awareness";
import * as syncProtocol from "y-protocols/sync";
import { applyUpdate, encodeStateAsUpdate, Doc as YDoc } from "yjs";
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
var WSSharedDoc = class extends YDoc {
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
    applyUpdate(this, encodeStateAsUpdate(persistedYdoc));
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
    const newUpdates = encodeStateAsUpdate(this);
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
      const state = encodeStateAsUpdate(src);
      applyUpdate(doc, state);
    }
  }
  if (callback !== void 0) {
    doc.on(
      "update",
      debounce(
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
export {
  onConnect,
  unstable_getYDoc
};
