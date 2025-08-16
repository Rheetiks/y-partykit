"use strict";
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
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
var __toCommonJS = (mod) => __copyProps(__defProp({}, "__esModule", { value: true }), mod);

// src/storage.ts
var storage_exports = {};
__export(storage_exports, {
  YPartyKitStorage: () => YPartyKitStorage,
  clearRange: () => clearRange,
  getLevelBulkData: () => getLevelBulkData,
  getLevelKeyRangeAsEncoded: () => getLevelKeyRangeAsEncoded,
  levelGet: () => levelGet,
  levelPut: () => levelPut
});
module.exports = __toCommonJS(storage_exports);
var import_decoding = require("lib0/decoding");
var import_encoding = require("lib0/encoding");
var import_yjs = require("yjs");
var BINARY_BITS_32 = 4294967295;
var TRACE_ENABLED = false;
var trace = (...args) => TRACE_ENABLED && console.log(...args);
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
async function getLevelBulkData(db, opts) {
  const res = await db.list({
    start: keyEncoding.encode(opts.gte),
    end: keyEncoding.encode(opts.lt),
    reverse: opts.reverse,
    limit: opts.limit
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
async function getLevelKeyRangeAsEncoded(db, opts) {
  const res = await db.list({
    start: keyEncoding.encode(opts.gte),
    end: keyEncoding.encode(opts.lt),
    reverse: opts.reverse,
    limit: opts.limit
  });
  return [...res.keys()];
}
async function getLevelUpdates(db, docName, opts = {
  values: true,
  keys: false
}) {
  return getLevelBulkData(db, {
    gte: createDocumentUpdateKey(docName, 0),
    lt: createDocumentUpdateKey(docName, BINARY_BITS_32),
    ...opts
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
        trace("[compactUpdateLog]", "Compacting document update log!");
        const { update, sv } = mergeUpdates(updates.map((u) => u.value));
        await flushDocument(db, docName, update, sv);
      };
      trace("[compactUpdateLog]", { docName, maxUpdates, maxBytes });
      trace("[compactUpdateLog]", "Current update count:", updates.length);
      if (updates.length > maxUpdates) {
        trace(
          "[compactUpdateLog]",
          `Update count exceeds maximum allowed: ${updates.length} > ${maxUpdates}`
        );
        return flush();
      }
      const totalBytes = updates.reduce(
        (size, u) => size + u.value.byteLength,
        0
      );
      trace("[compactUpdateLog]", "Current update size:", totalBytes);
      if (totalBytes > maxBytes && updates.length > 1) {
        trace(
          "[compactUpdateLog]",
          `Update total size exceeds maximum allowed: ${totalBytes} > ${maxBytes}`
        );
        return flush();
      }
      trace("[compactUpdateLog]", "Skipping compacting update log...");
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
// Annotate the CommonJS export names for ESM import in node:
0 && (module.exports = {
  YPartyKitStorage,
  clearRange,
  getLevelBulkData,
  getLevelKeyRangeAsEncoded,
  levelGet,
  levelPut
});
