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

// src/react.ts
var react_exports = {};
__export(react_exports, {
  default: () => useYProvider
});
module.exports = __toCommonJS(react_exports);
var import_react = require("react");

// src/provider.ts
var bc = __toESM(require("lib0/broadcastchannel"));
var decoding = __toESM(require("lib0/decoding"));
var encoding = __toESM(require("lib0/encoding"));
var math = require("lib0/math");
var import_observable = require("lib0/observable");
var time = __toESM(require("lib0/time"));
var url = __toESM(require("lib0/url"));
var authProtocol = __toESM(require("y-protocols/auth"));
var awarenessProtocol = __toESM(require("y-protocols/awareness"));
var syncProtocol = __toESM(require("y-protocols/sync"));
var import_yjs = require("yjs");

// src/chunking.ts
var CHUNK_MAX_SIZE = 1e6;
var BATCH_SENTINEL = "y-pk-batch";
var warnedAboutLargeMessage = false;
var sendChunked = (data, ws) => {
  if (data.byteLength <= CHUNK_MAX_SIZE) {
    ws.send(data);
    return;
  }
  if (!warnedAboutLargeMessage) {
    console.warn(
      "[y-partykit]",
      "The Y.js update size exceeds 1MB, which is the maximum size for an individual update. The update will be split into chunks. This is an experimental feature.",
      `Message size: ${(data.byteLength / 1e3 / 1e3).toFixed(1)}MB`
    );
    warnedAboutLargeMessage = true;
  }
  const id = (Date.now() + Math.random()).toString(36).substring(10);
  const chunks = Math.ceil(data.byteLength / CHUNK_MAX_SIZE);
  ws.send(
    serializeBatchMarker({
      id,
      type: "start",
      size: data.byteLength,
      count: chunks
    })
  );
  let sentSize = 0;
  let sentChunks = 0;
  for (let i = 0; i < chunks; i++) {
    const chunk = data.slice(CHUNK_MAX_SIZE * i, CHUNK_MAX_SIZE * (i + 1));
    ws.send(chunk);
    sentChunks += 1;
    sentSize += chunk.byteLength;
  }
  ws.send(
    serializeBatchMarker({
      id,
      type: "end",
      size: sentSize,
      count: sentChunks
    })
  );
};
function serializeBatchMarker(batch) {
  return `${BATCH_SENTINEL}#${JSON.stringify(batch)}`;
}

// src/provider.ts
var messageSync = 0;
var messageQueryAwareness = 3;
var messageAwareness = 1;
var messageAuth = 2;
var DEFAULT_DISABLE_BC = typeof window === "undefined";
function assert(condition, message) {
  if (!condition) {
    throw new Error(message);
  }
}
var messageHandlers = [];
messageHandlers[messageSync] = (encoder, decoder, provider, emitSynced, _messageType) => {
  encoding.writeVarUint(encoder, messageSync);
  const syncMessageType = syncProtocol.readSyncMessage(
    decoder,
    encoder,
    provider.doc,
    provider
  );
  if (emitSynced && syncMessageType === syncProtocol.messageYjsSyncStep2 && !provider.synced) {
    provider.synced = true;
  }
};
messageHandlers[messageQueryAwareness] = (encoder, _decoder, provider, _emitSynced, _messageType) => {
  encoding.writeVarUint(encoder, messageAwareness);
  encoding.writeVarUint8Array(
    encoder,
    awarenessProtocol.encodeAwarenessUpdate(
      provider.awareness,
      Array.from(provider.awareness.getStates().keys())
    )
  );
};
messageHandlers[messageAwareness] = (_encoder, decoder, provider, _emitSynced, _messageType) => {
  awarenessProtocol.applyAwarenessUpdate(
    provider.awareness,
    decoding.readVarUint8Array(decoder),
    provider
  );
};
messageHandlers[messageAuth] = (_encoder, decoder, provider, _emitSynced, _messageType) => {
  authProtocol.readAuthMessage(
    decoder,
    provider.doc,
    (_ydoc, reason) => permissionDeniedHandler(provider, reason)
  );
};
var messageReconnectTimeout = 3e4;
function permissionDeniedHandler(provider, reason) {
  console.warn(`Permission denied to access ${provider.url}.
${reason}`);
}
function readMessage(provider, buf, emitSynced) {
  const decoder = decoding.createDecoder(buf);
  const encoder = encoding.createEncoder();
  const messageType = decoding.readVarUint(decoder);
  const messageHandler = provider.messageHandlers[messageType];
  if (
    /** @type {any} */
    messageHandler
  ) {
    messageHandler(encoder, decoder, provider, emitSynced, messageType);
  } else {
    console.error("Unable to compute message");
  }
  return encoder;
}
function setupWS(provider) {
  if (provider.shouldConnect && provider.ws === null) {
    if (!provider._WS) {
      throw new Error(
        "No WebSocket implementation available, did you forget to pass options.WebSocketPolyfill?"
      );
    }
    const websocket = new provider._WS(provider.url);
    websocket.binaryType = "arraybuffer";
    provider.ws = websocket;
    provider.wsconnecting = true;
    provider.wsconnected = false;
    provider.synced = false;
    websocket.addEventListener("message", (event) => {
      if (typeof event.data === "string") {
        return;
      }
      provider.wsLastMessageReceived = time.getUnixTime();
      const encoder = readMessage(provider, new Uint8Array(event.data), true);
      if (encoding.length(encoder) > 1) {
        sendChunked(
          encoding.toUint8Array(encoder),
          websocket
        );
      }
    });
    websocket.addEventListener("error", (event) => {
      provider.emit("connection-error", [event, provider]);
    });
    websocket.addEventListener("close", (event) => {
      provider.emit("connection-close", [event, provider]);
      provider.ws = null;
      provider.wsconnecting = false;
      if (provider.wsconnected) {
        provider.wsconnected = false;
        provider.synced = false;
        awarenessProtocol.removeAwarenessStates(
          provider.awareness,
          Array.from(provider.awareness.getStates().keys()).filter(
            (client) => client !== provider.doc.clientID
          ),
          provider
        );
        provider.emit("status", [
          {
            status: "disconnected"
          }
        ]);
      } else {
        provider.wsUnsuccessfulReconnects++;
      }
    });
    websocket.addEventListener("open", () => {
      provider.wsLastMessageReceived = time.getUnixTime();
      provider.wsconnecting = false;
      provider.wsconnected = true;
      provider.wsUnsuccessfulReconnects = 0;
      provider.emit("status", [
        {
          status: "connected"
        }
      ]);
      const encoder = encoding.createEncoder();
      encoding.writeVarUint(encoder, messageSync);
      syncProtocol.writeSyncStep1(encoder, provider.doc);
      sendChunked(
        encoding.toUint8Array(encoder),
        websocket
      );
      if (provider.awareness.getLocalState() !== null) {
        const encoderAwarenessState = encoding.createEncoder();
        encoding.writeVarUint(encoderAwarenessState, messageAwareness);
        encoding.writeVarUint8Array(
          encoderAwarenessState,
          awarenessProtocol.encodeAwarenessUpdate(provider.awareness, [
            provider.doc.clientID
          ])
        );
        sendChunked(
          encoding.toUint8Array(
            encoderAwarenessState
          ),
          websocket
        );
      }
    });
    provider.emit("status", [
      {
        status: "connecting"
      }
    ]);
  }
}
function broadcastMessage(provider, buf) {
  const ws = provider.ws;
  if (provider.wsconnected && ws && ws.readyState === ws.OPEN) {
    sendChunked(buf, ws);
  }
  if (provider.bcconnected) {
    bc.publish(provider.bcChannel, buf, provider);
  }
}
var DefaultWebSocket = typeof WebSocket === "undefined" ? null : WebSocket;
var WebsocketProvider = class extends import_observable.Observable {
  maxBackoffTime;
  bcChannel;
  url;
  roomname;
  doc;
  _WS;
  awareness;
  wsconnected;
  wsconnecting;
  bcconnected;
  disableBc;
  wsUnsuccessfulReconnects;
  messageHandlers;
  _synced;
  ws;
  wsLastMessageReceived;
  shouldConnect;
  // Whether to connect to other peers or not
  _resyncInterval;
  _bcSubscriber;
  _updateHandler;
  _awarenessUpdateHandler;
  _unloadHandler;
  _checkInterval;
  constructor(serverUrl, roomname, doc, {
    connect = true,
    awareness = new awarenessProtocol.Awareness(doc),
    params = {},
    isPrefixedUrl = false,
    WebSocketPolyfill = DefaultWebSocket,
    // Optionally provide a WebSocket polyfill
    resyncInterval = -1,
    // Request server state every `resyncInterval` milliseconds
    maxBackoffTime = 2500,
    // Maximum amount of time to wait before trying to reconnect (we try to reconnect using exponential backoff)
    disableBc = DEFAULT_DISABLE_BC
    // Disable cross-tab BroadcastChannel communication
  } = {}) {
    super();
    while (serverUrl[serverUrl.length - 1] === "/") {
      serverUrl = serverUrl.slice(0, serverUrl.length - 1);
    }
    const encodedParams = url.encodeQueryParams(params);
    this.maxBackoffTime = maxBackoffTime;
    this.bcChannel = serverUrl + "/" + roomname;
    this.url = isPrefixedUrl ? serverUrl : serverUrl + "/" + roomname + (encodedParams.length === 0 ? "" : "?" + encodedParams);
    this.roomname = roomname;
    this.doc = doc;
    this._WS = WebSocketPolyfill;
    this.awareness = awareness;
    this.wsconnected = false;
    this.wsconnecting = false;
    this.bcconnected = false;
    this.disableBc = disableBc;
    this.wsUnsuccessfulReconnects = 0;
    this.messageHandlers = messageHandlers.slice();
    this._synced = false;
    this.ws = null;
    this.wsLastMessageReceived = 0;
    this.shouldConnect = connect;
    this._resyncInterval = 0;
    if (resyncInterval > 0) {
      this._resyncInterval = /** @type {any} */
      setInterval(() => {
        if (this.ws && this.ws.readyState === WebSocket.OPEN) {
          const encoder = encoding.createEncoder();
          encoding.writeVarUint(encoder, messageSync);
          syncProtocol.writeSyncStep1(encoder, doc);
          sendChunked(
            encoding.toUint8Array(encoder),
            this.ws
          );
        }
      }, resyncInterval);
    }
    this._bcSubscriber = (data, origin) => {
      if (origin !== this) {
        const encoder = readMessage(this, new Uint8Array(data), false);
        if (encoding.length(encoder) > 1) {
          bc.publish(this.bcChannel, encoding.toUint8Array(encoder), this);
        }
      }
    };
    this._updateHandler = (update, origin) => {
      if (origin !== this) {
        const encoder = encoding.createEncoder();
        encoding.writeVarUint(encoder, messageSync);
        syncProtocol.writeUpdate(encoder, update);
        broadcastMessage(
          this,
          encoding.toUint8Array(encoder)
        );
      }
    };
    this.doc.on("update", this._updateHandler);
    this._awarenessUpdateHandler = ({ added, updated, removed }, _origin) => {
      const changedClients = added.concat(updated).concat(removed);
      const encoder = encoding.createEncoder();
      encoding.writeVarUint(encoder, messageAwareness);
      encoding.writeVarUint8Array(
        encoder,
        awarenessProtocol.encodeAwarenessUpdate(awareness, changedClients)
      );
      broadcastMessage(
        this,
        encoding.toUint8Array(encoder)
      );
    };
    this._unloadHandler = () => {
      awarenessProtocol.removeAwarenessStates(
        this.awareness,
        [doc.clientID],
        "window unload"
      );
    };
    if (typeof window !== "undefined") {
      window.addEventListener("unload", this._unloadHandler);
    } else if (typeof process !== "undefined" && typeof process.on === "function") {
      process.on("exit", this._unloadHandler);
    }
    awareness.on("update", this._awarenessUpdateHandler);
    this._checkInterval = /** @type {any} */
    setInterval(() => {
      if (this.wsconnected && messageReconnectTimeout < time.getUnixTime() - this.wsLastMessageReceived) {
        assert(this.ws !== null, "ws must not be null");
        this.ws.close();
      }
    }, messageReconnectTimeout / 10);
    if (connect) {
      this.connect();
    }
  }
  /**
   * @type {boolean}
   */
  get synced() {
    return this._synced;
  }
  set synced(state) {
    if (this._synced !== state) {
      this._synced = state;
      this.emit("synced", [state]);
      this.emit("sync", [state]);
    }
  }
  destroy() {
    if (this._resyncInterval !== 0) {
      clearInterval(this._resyncInterval);
    }
    clearInterval(this._checkInterval);
    this.disconnect();
    if (typeof window !== "undefined") {
      window.removeEventListener("unload", this._unloadHandler);
    } else if (typeof process !== "undefined" && typeof process.off === "function") {
      process.off("exit", this._unloadHandler);
    }
    this.awareness.off("update", this._awarenessUpdateHandler);
    this.doc.off("update", this._updateHandler);
    super.destroy();
  }
  connectBc() {
    if (this.disableBc) {
      return;
    }
    if (!this.bcconnected) {
      bc.subscribe(this.bcChannel, this._bcSubscriber);
      this.bcconnected = true;
    }
    const encoderSync = encoding.createEncoder();
    encoding.writeVarUint(encoderSync, messageSync);
    syncProtocol.writeSyncStep1(encoderSync, this.doc);
    bc.publish(this.bcChannel, encoding.toUint8Array(encoderSync), this);
    const encoderState = encoding.createEncoder();
    encoding.writeVarUint(encoderState, messageSync);
    syncProtocol.writeSyncStep2(encoderState, this.doc);
    bc.publish(this.bcChannel, encoding.toUint8Array(encoderState), this);
    const encoderAwarenessQuery = encoding.createEncoder();
    encoding.writeVarUint(encoderAwarenessQuery, messageQueryAwareness);
    bc.publish(
      this.bcChannel,
      encoding.toUint8Array(encoderAwarenessQuery),
      this
    );
    const encoderAwarenessState = encoding.createEncoder();
    encoding.writeVarUint(encoderAwarenessState, messageAwareness);
    encoding.writeVarUint8Array(
      encoderAwarenessState,
      awarenessProtocol.encodeAwarenessUpdate(this.awareness, [
        this.doc.clientID
      ])
    );
    bc.publish(
      this.bcChannel,
      encoding.toUint8Array(encoderAwarenessState),
      this
    );
  }
  disconnectBc() {
    const encoder = encoding.createEncoder();
    encoding.writeVarUint(encoder, messageAwareness);
    encoding.writeVarUint8Array(
      encoder,
      awarenessProtocol.encodeAwarenessUpdate(
        this.awareness,
        [this.doc.clientID],
        /* @__PURE__ */ new Map()
      )
    );
    broadcastMessage(
      this,
      encoding.toUint8Array(encoder)
    );
    if (this.bcconnected) {
      bc.unsubscribe(this.bcChannel, this._bcSubscriber);
      this.bcconnected = false;
    }
  }
  disconnect() {
    this.shouldConnect = false;
    this.disconnectBc();
    if (this.ws !== null) {
      this.ws.close();
    }
  }
  connect() {
    this.shouldConnect = true;
    if (!this.wsconnected && this.ws === null) {
      setupWS(this);
      this.connectBc();
    }
  }
};
function generateUUID() {
  if (crypto && crypto.randomUUID) {
    return crypto.randomUUID();
  }
  let d = (/* @__PURE__ */ new Date()).getTime();
  let d2 = typeof performance !== "undefined" && performance.now && performance.now() * 1e3 || 0;
  return "xxxxxxxx-xxxx-4xxx-yxxx-xxxxxxxxxxxx".replace(/[xy]/g, function(c) {
    let r = Math.random() * 16;
    if (d > 0) {
      r = (d + r) % 16 | 0;
      d = Math.floor(d / 16);
    } else {
      r = (d2 + r) % 16 | 0;
      d2 = Math.floor(d2 / 16);
    }
    return (c === "x" ? r : r & 3 | 8).toString(16);
  });
}
function assertType(value, label, type) {
  if (typeof value !== type) {
    throw new Error(
      `Invalid "${label}" parameter provided to YPartyKitProvider. Expected: ${type}, received: ${value}`
    );
  }
}
var YPartyKitProvider = class extends WebsocketProvider {
  id;
  #params;
  constructor(host, room, doc, options = {}) {
    assertType(host, "host", "string");
    assertType(room, "room", "string");
    host = host.replace(/^(http|https|ws|wss):\/\//, "");
    if (host.endsWith("/")) {
      host.slice(0, -1);
    }
    const serverUrl = `${options.protocol || (host.startsWith("localhost:") || host.startsWith("127.0.0.1:") || host.startsWith("192.168.") || host.startsWith("10.") || host.startsWith("172.") && host.split(".")[1] >= "16" && host.split(".")[1] <= "31" ? "ws" : "wss")}://${host}${options.prefix || `/parties/${options.party || "main"}`}`;
    const id = options.connectionId ?? generateUUID();
    const { params, connect = true, ...rest } = options;
    const baseOptions = {
      ...rest,
      isPrefixedUrl: !!options.prefix,
      connect: false
    };
    super(serverUrl, room, doc ?? new import_yjs.Doc(), baseOptions);
    this.id = id;
    this.#params = params;
    if (connect) {
      void this.connect();
    }
  }
  connect() {
    Promise.resolve(
      typeof this.#params === "function" ? this.#params() : this.#params
    ).then((nextParams) => {
      const urlParams = new URLSearchParams([["_pk", this.id]]);
      if (nextParams) {
        for (const [key, value] of Object.entries(nextParams)) {
          if (value !== null && value !== void 0) {
            urlParams.append(key, value);
          }
        }
      }
      const nextUrl = new URL(this.url);
      nextUrl.search = urlParams.toString();
      this.url = nextUrl.toString();
      super.connect();
    }).catch((err) => {
      console.error("Failed to open connecton to PartyKit", err);
      throw new Error(err);
    });
  }
};

// src/react.ts
function useYProvider(yProviderOptions) {
  const { host, room, party, doc, options } = yProviderOptions;
  const [provider] = (0, import_react.useState)(
    () => new YPartyKitProvider(
      host || (typeof window !== "undefined" ? window.location.host : "dummy-domain.com"),
      room,
      doc,
      {
        connect: false,
        party,
        ...options
      }
    )
  );
  (0, import_react.useEffect)(() => {
    provider.connect();
    return () => provider.disconnect();
  }, [provider]);
  return provider;
}
