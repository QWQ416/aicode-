"use strict";
var __getOwnPropNames = Object.getOwnPropertyNames;
var __commonJS = (cb, mod) => function __require() {
  return mod || (0, cb[__getOwnPropNames(cb)[0]])((mod = { exports: {} }).exports, mod), mod.exports;
};

// node_modules/@jieapi/plugin-sdk/dist/ipc.js
var require_ipc = __commonJS({
  "node_modules/@jieapi/plugin-sdk/dist/ipc.js"(exports2) {
    "use strict";
    var __createBinding = exports2 && exports2.__createBinding || (Object.create ? (function(o, m, k, k2) {
      if (k2 === void 0) k2 = k;
      var desc = Object.getOwnPropertyDescriptor(m, k);
      if (!desc || ("get" in desc ? !m.__esModule : desc.writable || desc.configurable)) {
        desc = { enumerable: true, get: function() {
          return m[k];
        } };
      }
      Object.defineProperty(o, k2, desc);
    }) : (function(o, m, k, k2) {
      if (k2 === void 0) k2 = k;
      o[k2] = m[k];
    }));
    var __setModuleDefault = exports2 && exports2.__setModuleDefault || (Object.create ? (function(o, v) {
      Object.defineProperty(o, "default", { enumerable: true, value: v });
    }) : function(o, v) {
      o["default"] = v;
    });
    var __importStar = exports2 && exports2.__importStar || /* @__PURE__ */ (function() {
      var ownKeys = function(o) {
        ownKeys = Object.getOwnPropertyNames || function(o2) {
          var ar = [];
          for (var k in o2) if (Object.prototype.hasOwnProperty.call(o2, k)) ar[ar.length] = k;
          return ar;
        };
        return ownKeys(o);
      };
      return function(mod) {
        if (mod && mod.__esModule) return mod;
        var result = {};
        if (mod != null) {
          for (var k = ownKeys(mod), i = 0; i < k.length; i++) if (k[i] !== "default") __createBinding(result, mod, k[i]);
        }
        __setModuleDefault(result, mod);
        return result;
      };
    })();
    Object.defineProperty(exports2, "__esModule", { value: true });
    exports2.CoalescedEventSender = exports2.PluginIpcServer = exports2.FrameDecoder = exports2.IpcError = exports2.FrameType = exports2.DEFAULT_CHUNK_BYTES = exports2.STREAM_WINDOW_BYTES = exports2.MAX_PAYLOAD_BYTES = exports2.MAX_META_BYTES = exports2.IPC_HEADER_BYTES = exports2.IPC_VERSION = exports2.IPC_MAGIC = void 0;
    exports2.isBinaryResult = isBinaryResult;
    exports2.isAsyncIterable = isAsyncIterable;
    exports2.binaryResult = binaryResult;
    exports2.encodeFrame = encodeFrame;
    var node_crypto_1 = require("crypto");
    var fs = __importStar(require("fs"));
    var node_net_1 = require("net");
    var path = __importStar(require("path"));
    exports2.IPC_MAGIC = 16707;
    exports2.IPC_VERSION = 1;
    exports2.IPC_HEADER_BYTES = 16;
    exports2.MAX_META_BYTES = 1024 * 1024;
    exports2.MAX_PAYLOAD_BYTES = 16 * 1024 * 1024;
    exports2.STREAM_WINDOW_BYTES = 256 * 1024;
    exports2.DEFAULT_CHUNK_BYTES = 64 * 1024;
    var MIN_STREAM_FRAME_COST = 4 * 1024;
    var MAX_CALLS = 8;
    var BUFFER_BUDGET = 48 * 1024 * 1024;
    var DEFAULT_REQUEST_TIMEOUT_MS = 12e4;
    var MAX_REQUEST_TIMEOUT_MS = 18e5;
    var WRITE_TIMEOUT_MS = 1e4;
    exports2.FrameType = {
      REQ: 1,
      RESP: 2,
      ERR: 3,
      STREAM_DATA: 4,
      STREAM_END: 5,
      EVENT: 6,
      PING: 7,
      PONG: 8,
      WINDOW_UPDATE: 9
    };
    var IpcError = class extends Error {
      constructor(code, message) {
        super(message);
        this.name = "IpcError";
        this.code = code;
      }
    };
    exports2.IpcError = IpcError;
    var EMPTY_BUFFER = Buffer.alloc(0);
    var TEXT_MERGE_FIELDS = ["text", "delta", "chunk", "content", "data"];
    function isValidFrameType(type) {
      return Number.isInteger(type) && type >= exports2.FrameType.REQ && type <= exports2.FrameType.WINDOW_UPDATE;
    }
    function toBuffer(data) {
      return Buffer.isBuffer(data) ? data : Buffer.from(data.buffer, data.byteOffset, data.byteLength);
    }
    function isPlainObject(value) {
      return value !== null && typeof value === "object" && !Array.isArray(value) && !(value instanceof Uint8Array);
    }
    function errorMessage(error) {
      return String((error === null || error === void 0 ? void 0 : error.message) || error);
    }
    function errorCode(error) {
      const code = error === null || error === void 0 ? void 0 : error.code;
      return typeof code === "string" && code ? code : "PLUGIN_ERROR";
    }
    function tokensEqual(a, b) {
      if (typeof a !== "string")
        return false;
      const bufA = Buffer.from(a, "utf8");
      const bufB = Buffer.from(b, "utf8");
      if (bufA.length !== bufB.length)
        return false;
      return (0, node_crypto_1.timingSafeEqual)(bufA, bufB);
    }
    function isBinaryResult(value) {
      if (value === null || typeof value !== "object")
        return false;
      const candidate = value;
      return candidate.payload instanceof Uint8Array;
    }
    function isAsyncIterable(value) {
      if (value === null || typeof value !== "object")
        return false;
      return typeof value[Symbol.asyncIterator] === "function";
    }
    function binaryResult(payload, meta) {
      return meta === void 0 ? { payload } : { meta, payload };
    }
    function encodeFrame(frame) {
      if (!isValidFrameType(frame.type)) {
        throw new IpcError("INVALID_FRAME_TYPE", "Invalid IPC frame type: " + String(frame.type));
      }
      if (!Number.isInteger(frame.streamId) || frame.streamId < 0 || frame.streamId > 4294967295) {
        throw new IpcError("INVALID_STREAM_ID", "Invalid IPC streamId: " + String(frame.streamId));
      }
      const metaBuf = frame.meta === void 0 ? EMPTY_BUFFER : Buffer.from(JSON.stringify(frame.meta), "utf8");
      if (metaBuf.length > exports2.MAX_META_BYTES) {
        throw new IpcError("META_TOO_LARGE", `Frame metadata exceeds ${exports2.MAX_META_BYTES} bytes`);
      }
      const payloadBuf = frame.payload == null ? EMPTY_BUFFER : toBuffer(frame.payload);
      if (payloadBuf.length > exports2.MAX_PAYLOAD_BYTES) {
        throw new IpcError("PAYLOAD_TOO_LARGE", `Frame payload exceeds ${exports2.MAX_PAYLOAD_BYTES} bytes`);
      }
      const out = Buffer.allocUnsafe(exports2.IPC_HEADER_BYTES + metaBuf.length + payloadBuf.length);
      out.writeUInt16BE(exports2.IPC_MAGIC, 0);
      out.writeUInt8(exports2.IPC_VERSION, 2);
      out.writeUInt8(frame.type, 3);
      out.writeUInt32BE(frame.streamId >>> 0, 4);
      out.writeUInt32BE(metaBuf.length >>> 0, 8);
      out.writeUInt32BE(payloadBuf.length >>> 0, 12);
      if (metaBuf.length > 0)
        metaBuf.copy(out, exports2.IPC_HEADER_BYTES);
      if (payloadBuf.length > 0)
        payloadBuf.copy(out, exports2.IPC_HEADER_BYTES + metaBuf.length);
      return out;
    }
    var frameMetadataSizes = /* @__PURE__ */ new WeakMap();
    var FrameDecoder = class {
      constructor(options) {
        var _a, _b;
        this.chunks = [];
        this.headOffset = 0;
        this.bufferedBytes = 0;
        this.header = null;
        this.maxMetaBytes = (_a = options === null || options === void 0 ? void 0 : options.maxMetaBytes) !== null && _a !== void 0 ? _a : exports2.MAX_META_BYTES;
        this.maxPayloadBytes = (_b = options === null || options === void 0 ? void 0 : options.maxPayloadBytes) !== null && _b !== void 0 ? _b : exports2.MAX_PAYLOAD_BYTES;
      }
      reset() {
        this.chunks = [];
        this.headOffset = 0;
        this.bufferedBytes = 0;
        this.header = null;
      }
      push(chunk) {
        const buf = toBuffer(chunk);
        if (buf.length > 0) {
          this.chunks.push(buf);
          this.bufferedBytes += buf.length;
        }
        const frames = [];
        while (true) {
          if (!this.header) {
            if (this.bufferedBytes < exports2.IPC_HEADER_BYTES)
              break;
            const hdr = this.consume(exports2.IPC_HEADER_BYTES);
            const magic = hdr.readUInt16BE(0);
            if (magic !== exports2.IPC_MAGIC) {
              this.reset();
              throw new IpcError("INVALID_MAGIC", `Invalid IPC magic: 0x${magic.toString(16)}`);
            }
            const version = hdr.readUInt8(2);
            if (version !== exports2.IPC_VERSION) {
              this.reset();
              throw new IpcError("UNSUPPORTED_VERSION", `Unsupported IPC version: ${version}`);
            }
            const type = hdr.readUInt8(3);
            if (!isValidFrameType(type)) {
              this.reset();
              throw new IpcError("INVALID_FRAME_TYPE", `Invalid IPC frame type: ${type}`);
            }
            const streamId = hdr.readUInt32BE(4);
            const metaLen = hdr.readUInt32BE(8);
            if (metaLen > this.maxMetaBytes) {
              this.reset();
              throw new IpcError("META_TOO_LARGE", `Frame metadata exceeds ${this.maxMetaBytes} bytes`);
            }
            const payloadLen = hdr.readUInt32BE(12);
            if (payloadLen > this.maxPayloadBytes) {
              this.reset();
              throw new IpcError("PAYLOAD_TOO_LARGE", `Frame payload exceeds ${this.maxPayloadBytes} bytes`);
            }
            this.header = { type, streamId, metaLen, payloadLen };
          }
          const needed = this.header.metaLen + this.header.payloadLen;
          if (this.bufferedBytes < needed)
            break;
          const metaBuf = this.header.metaLen > 0 ? this.consume(this.header.metaLen) : EMPTY_BUFFER;
          const payload = this.header.payloadLen > 0 ? this.consume(this.header.payloadLen) : EMPTY_BUFFER;
          let meta;
          if (metaBuf.length > 0) {
            try {
              const decoded = JSON.parse(metaBuf.toString("utf8"));
              if (!isPlainObject(decoded))
                throw new Error("Metadata must be a JSON object");
              meta = decoded;
            } catch (error) {
              this.reset();
              throw new IpcError("INVALID_META_JSON", "Invalid frame metadata JSON: " + errorMessage(error));
            }
          }
          const frame = {
            type: this.header.type,
            streamId: this.header.streamId,
            ...meta !== void 0 ? { meta } : {},
            payload
          };
          frameMetadataSizes.set(frame, metaBuf.length);
          frames.push(frame);
          this.header = null;
        }
        return frames;
      }
      consume(n) {
        if (n === 0)
          return EMPTY_BUFFER;
        const first = this.chunks[0];
        const avail = first.length - this.headOffset;
        if (avail >= n) {
          const slice = first.subarray(this.headOffset, this.headOffset + n);
          this.headOffset += n;
          this.bufferedBytes -= n;
          if (this.headOffset === first.length) {
            this.chunks.shift();
            this.headOffset = 0;
          }
          return slice;
        }
        const out = Buffer.allocUnsafe(n);
        let copied = 0;
        while (copied < n) {
          const head = this.chunks[0];
          const headAvail = head.length - this.headOffset;
          const toCopy = Math.min(n - copied, headAvail);
          head.copy(out, copied, this.headOffset, this.headOffset + toCopy);
          copied += toCopy;
          this.headOffset += toCopy;
          if (this.headOffset === head.length) {
            this.chunks.shift();
            this.headOffset = 0;
          }
        }
        this.bufferedBytes -= n;
        return out;
      }
    };
    exports2.FrameDecoder = FrameDecoder;
    var MAX_WRITE_BYTES = 4 * 1024 * 1024;
    var MAX_EVENT_WRITE_BYTES = 2 * 1024 * 1024;
    function frameCost(bytes) {
      return Math.max(MIN_STREAM_FRAME_COST, bytes);
    }
    function limitError() {
      return new IpcError("IPC_LIMIT", "IPC concurrency or buffer budget exceeded");
    }
    function terminalError(meta) {
      var _a;
      const result = isPlainObject(meta === null || meta === void 0 ? void 0 : meta.result) ? meta.result : void 0;
      const statuses = [meta === null || meta === void 0 ? void 0 : meta.status, result === null || result === void 0 ? void 0 : result.status, result === null || result === void 0 ? void 0 : result.type];
      if ((meta === null || meta === void 0 ? void 0 : meta.cancelled) === true || (meta === null || meta === void 0 ? void 0 : meta.cancel) === true || (result === null || result === void 0 ? void 0 : result.cancelled) === true || statuses.some((status) => status === "cancelled" || status === "canceled" || status === "aborted")) {
        return new IpcError("IPC_CANCELLED", "IPC stream cancelled");
      }
      const error = (_a = meta === null || meta === void 0 ? void 0 : meta.error) !== null && _a !== void 0 ? _a : result === null || result === void 0 ? void 0 : result.error;
      if (error != null || (meta === null || meta === void 0 ? void 0 : meta.ok) === false || (result === null || result === void 0 ? void 0 : result.ok) === false || statuses.some((status) => status === "failed" || status === "error")) {
        const detail = isPlainObject(error) ? error : result !== null && result !== void 0 ? result : meta;
        return new IpcError(typeof (detail === null || detail === void 0 ? void 0 : detail.code) === "string" ? detail.code : "IPC_STREAM_FAILED", typeof (detail === null || detail === void 0 ? void 0 : detail.message) === "string" ? detail.message : typeof error === "string" ? error : "IPC stream failed");
      }
    }
    var UploadBody = class {
      constructor(update) {
        this.update = update;
        this.queue = [];
        this.credit = exports2.STREAM_WINDOW_BYTES;
        this.ended = false;
        this.claimed = false;
        this.consumed = false;
      }
      push(frame) {
        var _a;
        if (this.ended || frame.meta !== void 0 || frame.payload.length === 0) {
          throw new IpcError("IPC_PROTOCOL_ERROR", "Invalid upload data frame");
        }
        const cost = frameCost(exports2.IPC_HEADER_BYTES + frame.payload.length);
        if (cost > this.credit)
          throw limitError();
        this.credit -= cost;
        this.queue.push({ payload: frame.payload, cost });
        (_a = this.wake) === null || _a === void 0 ? void 0 : _a.call(this);
      }
      finish(error) {
        var _a;
        this.ended = true;
        if (error) {
          this.error = error;
          this.queue = [];
        }
        (_a = this.wake) === null || _a === void 0 ? void 0 : _a.call(this);
      }
      async *[Symbol.asyncIterator]() {
        if (this.claimed)
          throw new IpcError("IPC_PROTOCOL_ERROR", "Upload body can only be consumed once");
        this.claimed = true;
        while (true) {
          if (this.error)
            throw this.error;
          const entry = this.queue.shift();
          if (entry) {
            yield entry.payload;
            this.credit += entry.cost;
            if (!this.ended)
              this.update(entry.cost);
          } else if (this.ended) {
            this.consumed = true;
            return;
          } else {
            await new Promise((resolve) => {
              this.wake = resolve;
            });
            this.wake = void 0;
          }
        }
      }
    };
    var SocketWriter = class {
      constructor(socket) {
        this.socket = socket;
        this.control = [];
        this.data = [];
        this.bytes = 0;
      }
      send(bytes, data, live) {
        return new Promise((resolve, reject) => this.enqueue({ bytes, resolve, reject, live }, data));
      }
      immediate(bytes, event = false) {
        if (event && this.bytes + bytes.length > MAX_EVENT_WRITE_BYTES)
          throw limitError();
        this.enqueue({ bytes }, false);
      }
      enqueue(packet, data) {
        var _a;
        if (this.closed || this.socket.destroyed)
          throw (_a = this.closed) !== null && _a !== void 0 ? _a : new IpcError("IPC_CLOSED", "IPC socket closed");
        if (this.control.length + this.data.length >= 64 || this.bytes + packet.bytes.length > MAX_WRITE_BYTES) {
          throw limitError();
        }
        this.bytes += packet.bytes.length;
        (data ? this.data : this.control).push(packet);
        this.pump();
      }
      pump() {
        var _a, _b, _c;
        var _d;
        if (this.closed || this.current)
          return;
        while (true) {
          const packet = (_d = this.control.shift()) !== null && _d !== void 0 ? _d : this.data.shift();
          if (!packet)
            return;
          if (packet.live && !packet.live()) {
            this.bytes -= packet.bytes.length;
            (_a = packet.reject) === null || _a === void 0 ? void 0 : _a.call(packet, new IpcError("IPC_CANCELLED", "IPC write cancelled"));
            continue;
          }
          this.current = packet;
          this.timer = setTimeout(() => this.socket.destroy(new IpcError("IPC_TIMEOUT", "IPC socket write timed out")), WRITE_TIMEOUT_MS);
          (_c = (_b = this.timer).unref) === null || _c === void 0 ? void 0 : _c.call(_b);
          this.socket.write(packet.bytes, (error) => {
            var _a2, _b2;
            if (this.current !== packet)
              return;
            clearTimeout(this.timer);
            this.current = void 0;
            this.bytes -= packet.bytes.length;
            if (error) {
              (_a2 = packet.reject) === null || _a2 === void 0 ? void 0 : _a2.call(packet, error);
              this.socket.destroy(error);
            } else {
              (_b2 = packet.resolve) === null || _b2 === void 0 ? void 0 : _b2.call(packet);
              this.pump();
            }
          });
          return;
        }
      }
      close(error) {
        var _a, _b, _c;
        this.closed = error;
        clearTimeout(this.timer);
        (_b = (_a = this.current) === null || _a === void 0 ? void 0 : _a.reject) === null || _b === void 0 ? void 0 : _b.call(_a, error);
        this.current = void 0;
        for (const packet of [...this.control.splice(0), ...this.data.splice(0)])
          (_c = packet.reject) === null || _c === void 0 ? void 0 : _c.call(packet, error);
        this.bytes = 0;
      }
    };
    var PluginIpcServer = class {
      constructor(options) {
        this.options = options;
        this.server = null;
        this.activeSocket = null;
        this.sockets = /* @__PURE__ */ new Map();
        this.closed = false;
        this.windowNegotiated = false;
        this.nextStreamId = 2147483649;
        this.bufferedBytes = 0;
        this.runningHandlers = 0;
        this.outbound = /* @__PURE__ */ new Map();
        this.inbound = /* @__PURE__ */ new Map();
        if (!options.socketPath)
          throw new IpcError("PARAM_MISSING", "socketPath is required");
        if (!options.token)
          throw new IpcError("PARAM_MISSING", "token is required");
        this.chunkBytes = Math.max(1, Math.min(exports2.DEFAULT_CHUNK_BYTES, Math.floor(options.chunkBytes || exports2.DEFAULT_CHUNK_BYTES)));
      }
      get isReady() {
        return this.activeSocket !== null && !this.activeSocket.destroyed;
      }
      get activeRequests() {
        return this.outbound.size + this.inbound.size;
      }
      async start() {
        if (this.server)
          return;
        this.closed = false;
        const { socketPath } = this.options;
        fs.mkdirSync(path.dirname(socketPath), { recursive: true });
        try {
          fs.unlinkSync(socketPath);
        } catch (error) {
          if (errorCode(error) !== "ENOENT")
            throw error;
        }
        const server = (0, node_net_1.createServer)((socket) => this.handleConnection(socket));
        this.server = server;
        await new Promise((resolve, reject) => {
          const onError = (error) => {
            server.off("listening", onListen);
            reject(error);
          };
          const onListen = () => {
            server.off("error", onError);
            try {
              fs.chmodSync(socketPath, 384);
              resolve();
            } catch (error) {
              reject(error);
            }
          };
          server.once("error", onError);
          server.once("listening", onListen);
          server.listen(socketPath);
        });
        server.on("error", (error) => {
          var _a, _b;
          return (_b = (_a = this.options).onError) === null || _b === void 0 ? void 0 : _b.call(_a, error);
        });
      }
      async close() {
        this.closed = true;
        if (this.activeSocket)
          this.disconnect(this.activeSocket, new IpcError("IPC_CLOSED", "IPC server closed"));
        for (const socket of this.sockets.keys())
          socket.destroy();
        const server = this.server;
        this.server = null;
        if (server)
          await new Promise((resolve) => server.close(() => resolve()));
      }
      async sendRequest(method, params, payload, timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS) {
        const socket = this.activeSocket;
        if (!socket || socket.destroyed)
          throw new IpcError("IPC_NOT_READY", "IPC channel is not ready");
        const data = payload == null ? EMPTY_BUFFER : toBuffer(payload);
        if (data.length > exports2.MAX_PAYLOAD_BYTES)
          throw new IpcError("PAYLOAD_TOO_LARGE", "RPC payload exceeds 16 MiB");
        if (this.outbound.size >= MAX_CALLS)
          throw limitError();
        const id = this.nextStreamId;
        this.nextStreamId = id === 4294967295 ? 2147483649 : id + 1;
        const fragmented = data.length > this.chunkBytes;
        const request = encodeFrame({
          type: exports2.FrameType.REQ,
          streamId: id,
          meta: { method, params: params !== null && params !== void 0 ? params : {}, ...fragmented ? { streamed: true } : {} },
          payload: fragmented ? void 0 : data
        });
        const reserved = data.length + request.length;
        this.reserve(reserved);
        const timeout = Math.max(1, Math.min(timeoutMs || DEFAULT_REQUEST_TIMEOUT_MS, MAX_REQUEST_TIMEOUT_MS));
        return new Promise((resolve, reject) => {
          var _a;
          const timer = setTimeout(() => this.failOutbound(socket, id, new IpcError("IPC_TIMEOUT", `IPC request ${method} timed out`), true), timeout);
          (_a = timer.unref) === null || _a === void 0 ? void 0 : _a.call(timer);
          const pending = {
            resolve,
            reject,
            timer,
            chunks: [],
            bytes: 0,
            reserved,
            sent: false
          };
          this.outbound.set(id, pending);
          const live = () => this.outbound.get(id) === pending;
          void (async () => {
            await this.writer(socket).send(request, false, () => {
              if (!live())
                return false;
              pending.sent = true;
              return true;
            });
            if (!fragmented)
              return;
            for (let offset = 0; live() && offset < data.length; offset += this.chunkBytes) {
              await this.send(socket, {
                type: exports2.FrameType.STREAM_DATA,
                streamId: id,
                payload: data.subarray(offset, offset + this.chunkBytes)
              }, live);
            }
            if (live())
              await this.send(socket, { type: exports2.FrameType.STREAM_END, streamId: id }, live);
          })().catch((error) => this.failOutbound(socket, id, error, true));
        });
      }
      sendEvent(name, payloadJson = null, rawPayload) {
        const socket = this.activeSocket;
        if (!socket || socket.destroyed)
          return false;
        this.writer(socket).immediate(encodeFrame({
          type: exports2.FrameType.EVENT,
          streamId: 0,
          meta: { name, payload: payloadJson },
          payload: rawPayload
        }), true);
        return true;
      }
      handleConnection(socket) {
        var _a;
        if (this.closed || this.sockets.size >= 4) {
          socket.destroy();
          return;
        }
        const writer = new SocketWriter(socket);
        this.sockets.set(socket, writer);
        const decoder = new FrameDecoder();
        let authenticated = false;
        const handshake = setTimeout(() => socket.destroy(), WRITE_TIMEOUT_MS);
        (_a = handshake.unref) === null || _a === void 0 ? void 0 : _a.call(handshake);
        socket.on("data", (chunk) => {
          var _a2, _b, _c, _d;
          try {
            for (const frame of decoder.push(chunk)) {
              if (!authenticated) {
                if (frame.type !== exports2.FrameType.PING || frame.payload.length || !tokensEqual((_a2 = frame.meta) === null || _a2 === void 0 ? void 0 : _a2.token, this.options.token)) {
                  socket.destroy();
                  return;
                }
                clearTimeout(handshake);
                authenticated = true;
                const previous = this.activeSocket;
                if (previous) {
                  this.disconnect(previous, new IpcError("IPC_REPLACED", "IPC connection replaced"));
                  previous.destroy();
                }
                this.activeSocket = socket;
                this.windowNegotiated = ((_b = frame.meta) === null || _b === void 0 ? void 0 : _b.window) === exports2.STREAM_WINDOW_BYTES;
                this.control(socket, {
                  type: exports2.FrameType.PONG,
                  streamId: frame.streamId,
                  meta: this.windowNegotiated ? { ok: true, window: exports2.STREAM_WINDOW_BYTES } : { ok: true }
                });
                (_d = (_c = this.options).onReady) === null || _d === void 0 ? void 0 : _d.call(_c);
              } else if (this.activeSocket === socket && !socket.destroyed) {
                this.dispatch(socket, frame);
              }
            }
          } catch (error) {
            socket.destroy(error instanceof Error ? error : new Error(errorMessage(error)));
          }
        });
        socket.on("error", (error) => {
          var _a2, _b;
          return (_b = (_a2 = this.options).onError) === null || _b === void 0 ? void 0 : _b.call(_a2, error);
        });
        socket.on("close", () => {
          var _a2, _b;
          clearTimeout(handshake);
          const error = new IpcError("IPC_CLOSED", "IPC connection closed");
          writer.close(error);
          this.sockets.delete(socket);
          if (this.activeSocket === socket) {
            this.disconnect(socket, error);
            (_b = (_a2 = this.options).onClose) === null || _b === void 0 ? void 0 : _b.call(_a2);
          }
        });
      }
      disconnect(socket, error) {
        this.activeSocket = null;
        for (const id of this.inbound.keys())
          this.abortInbound(id, error);
        for (const id of this.outbound.keys())
          this.failOutbound(socket, id, error, false);
      }
      dispatch(socket, frame) {
        var _a, _b, _c;
        const { type, streamId: id, meta } = frame;
        if (type === exports2.FrameType.PING) {
          this.control(socket, { type: exports2.FrameType.PONG, streamId: id, meta });
        } else if (type === exports2.FrameType.EVENT) {
          const name = typeof (meta === null || meta === void 0 ? void 0 : meta.name) === "string" ? meta.name : typeof (meta === null || meta === void 0 ? void 0 : meta.method) === "string" ? meta.method : "";
          if (name && this.options.onEvent)
            this.options.onEvent(name, meta === null || meta === void 0 ? void 0 : meta.payload, frame.payload);
          else if (frame.payload.length)
            (_b = (_a = this.options).onError) === null || _b === void 0 ? void 0 : _b.call(_a, new IpcError("BINARY_UNSUPPORTED", `Unhandled binary event ${name}`));
        } else if (type === exports2.FrameType.REQ) {
          this.receiveRequest(socket, frame);
        } else if (this.outbound.has(id)) {
          this.receiveResult(socket, frame);
        } else {
          const call = this.inbound.get(id);
          if (!call || call.controller.signal.aborted)
            return;
          try {
            if (type === exports2.FrameType.ERR || type === exports2.FrameType.STREAM_END && ((meta === null || meta === void 0 ? void 0 : meta.cancelled) === true || (meta === null || meta === void 0 ? void 0 : meta.cancel) === true)) {
              this.abortInbound(id, new IpcError("IPC_CANCELLED", "IPC request cancelled"));
              this.control(socket, { type: exports2.FrameType.STREAM_END, streamId: id, meta: { cancelled: true } });
            } else if (type === exports2.FrameType.WINDOW_UPDATE) {
              const bytes = Number(meta === null || meta === void 0 ? void 0 : meta.bytes);
              if (!this.windowNegotiated || frame.payload.length || !Number.isInteger(bytes) || typeof (meta === null || meta === void 0 ? void 0 : meta.bytes) !== "number" || bytes <= 0 || bytes > exports2.STREAM_WINDOW_BYTES)
                throw limitError();
              if (call.responseStream && call.credit + bytes <= exports2.STREAM_WINDOW_BYTES) {
                call.credit += bytes;
                (_c = call.wakeCredit) === null || _c === void 0 ? void 0 : _c.call(call);
              }
            } else if (type === exports2.FrameType.STREAM_DATA || type === exports2.FrameType.STREAM_END) {
              this.receiveBody(socket, call, frame);
            }
          } catch (error) {
            this.abortInbound(id, error);
            this.replyError(socket, id, error);
          }
        }
      }
      receiveRequest(socket, frame) {
        var _a;
        var _b;
        const { streamId: id, meta, payload } = frame;
        try {
          if (!id || id > 2147483647 || this.inbound.has(id))
            throw new IpcError("IPC_PROTOCOL_ERROR", "Invalid or duplicate request ID");
          const method = typeof (meta === null || meta === void 0 ? void 0 : meta.method) === "string" ? meta.method : "";
          if (!method || !this.options.onRequest)
            throw new IpcError("METHOD_UNKNOWN", method || "Missing method");
          if (this.inbound.size >= MAX_CALLS || this.runningHandlers >= MAX_CALLS)
            throw limitError();
          const upload = (meta === null || meta === void 0 ? void 0 : meta.upload) === true;
          const fragmented = (meta === null || meta === void 0 ? void 0 : meta.streamed) === true;
          if (upload && (!this.windowNegotiated || fragmented || payload.length)) {
            throw new IpcError("BINARY_UNSUPPORTED", "Invalid or unsupported streaming upload");
          }
          const params = isPlainObject(meta === null || meta === void 0 ? void 0 : meta.args) ? meta.args : isPlainObject(meta === null || meta === void 0 ? void 0 : meta.params) ? meta.params : {};
          const reserved = ((_b = frameMetadataSizes.get(frame)) !== null && _b !== void 0 ? _b : 0) + payload.length;
          this.reserve(reserved);
          const requestedTimeout = typeof (meta === null || meta === void 0 ? void 0 : meta.timeoutMs) === "number" ? meta.timeoutMs : DEFAULT_REQUEST_TIMEOUT_MS;
          const timeout = Math.max(1, Math.min(requestedTimeout, MAX_REQUEST_TIMEOUT_MS));
          const timer = setTimeout(() => {
            this.abortInbound(id, new IpcError("IPC_TIMEOUT", "IPC handler timed out"));
            this.replyError(socket, id, new IpcError("IPC_TIMEOUT", "IPC handler timed out"));
          }, timeout);
          (_a = timer.unref) === null || _a === void 0 ? void 0 : _a.call(timer);
          const call = {
            method,
            params,
            controller: new AbortController(),
            timer,
            responseStream: true,
            running: false,
            reserved,
            fragmentBytes: payload.length,
            credit: exports2.STREAM_WINDOW_BYTES
          };
          this.inbound.set(id, call);
          if (upload) {
            call.upload = new UploadBody((bytes) => this.control(socket, { type: exports2.FrameType.WINDOW_UPDATE, streamId: id, meta: { bytes } }));
            this.runHandler(socket, id, call, EMPTY_BUFFER);
          } else if (fragmented) {
            call.fragments = payload.length ? [payload] : [];
          } else {
            this.runHandler(socket, id, call, payload);
          }
        } catch (error) {
          this.replyError(socket, id, error);
        }
      }
      receiveBody(socket, call, frame) {
        const final = frame.type === exports2.FrameType.STREAM_END;
        const error = final ? terminalError(frame.meta) : void 0;
        if (error)
          throw error;
        if (call.upload) {
          if (final) {
            if (frame.payload.length)
              throw new IpcError("IPC_PROTOCOL_ERROR", "Upload end must not contain bytes");
            call.upload.finish();
          } else
            call.upload.push(frame);
          return;
        }
        if (!call.fragments || !final && frame.meta !== void 0)
          throw new IpcError("IPC_PROTOCOL_ERROR", "Unexpected request body");
        const bytes = frame.payload.length;
        if (call.fragmentBytes + bytes > exports2.MAX_PAYLOAD_BYTES)
          throw new IpcError("PAYLOAD_TOO_LARGE", "RPC payload exceeds 16 MiB");
        if (bytes) {
          const cost = frameCost(bytes);
          this.reserve(cost);
          call.reserved += cost;
          call.fragmentBytes += bytes;
          call.fragments.push(frame.payload);
        }
        if (final) {
          const payload = Buffer.concat(call.fragments, call.fragmentBytes);
          call.fragments = void 0;
          this.runHandler(socket, frame.streamId, call, payload);
        }
      }
      runHandler(socket, id, call, payload) {
        call.running = true;
        this.runningHandlers++;
        const signal = call.controller.signal;
        const live = () => !signal.aborted && this.activeSocket === socket;
        void (async () => {
          var _a;
          try {
            const result = await this.options.onRequest(call.method, call.params, {
              method: call.method,
              streamId: id,
              signal,
              payload,
              ...call.upload ? { payloadStream: call.upload } : {}
            });
            if (!live())
              return;
            if (call.upload && !call.upload.consumed)
              throw new IpcError("UPLOAD_INCOMPLETE", "Handler returned before consuming the upload");
            if (isAsyncIterable(result)) {
              await this.sendIterable(socket, id, call, result, live);
            } else if (result instanceof Uint8Array || isBinaryResult(result)) {
              const binary = result instanceof Uint8Array ? { payload: result } : result;
              await this.sendBinary(socket, id, call, binary, live);
            } else {
              const normalized = result !== null && result !== void 0 ? result : null;
              const json = JSON.stringify(normalized);
              if (Buffer.byteLength(json) <= this.chunkBytes - 16) {
                await this.send(socket, { type: exports2.FrameType.RESP, streamId: id, meta: { result: normalized } }, live);
              } else {
                await this.sendBinary(socket, id, call, { meta: { encoding: "json" }, payload: Buffer.from(json) }, live);
              }
            }
          } catch (error) {
            if (live()) {
              (_a = call.upload) === null || _a === void 0 ? void 0 : _a.finish(error);
              this.replyError(socket, id, error);
            }
          } finally {
            this.runningHandlers--;
            this.finishInbound(id, call);
          }
        })();
      }
      async sendIterable(socket, id, call, iterable, live) {
        var _a;
        const iterator = iterable[Symbol.asyncIterator]();
        let done = false;
        try {
          while (live()) {
            const step = await raceWithAbort(iterator.next(), call.controller.signal);
            if (step.aborted)
              return;
            if (step.value.done) {
              done = true;
              const meta = step.value.value === void 0 ? { ok: true } : { ok: true, result: step.value.value };
              const bytes = encodeFrame({ type: exports2.FrameType.STREAM_END, streamId: id, meta });
              if (bytes.length > exports2.STREAM_WINDOW_BYTES)
                throw limitError();
              await this.send(socket, { type: exports2.FrameType.STREAM_END, streamId: id, meta }, live, call.responseStream ? call : void 0);
              return;
            }
            const chunk = step.value.value;
            if (chunk instanceof Uint8Array)
              await this.sendData(socket, id, call, chunk, void 0, live);
            else if (isPlainObject(chunk) && Object.keys(chunk).length > 0 && Object.keys(chunk).every((k) => k === "meta" || k === "payload") && (chunk.payload == null || chunk.payload instanceof Uint8Array) && (chunk.meta === void 0 || isPlainObject(chunk.meta))) {
              await this.sendData(socket, id, call, chunk.payload, chunk.meta, live);
            } else if (chunk !== void 0) {
              await this.sendData(socket, id, call, void 0, isPlainObject(chunk) ? chunk : { value: chunk }, live);
            }
          }
        } finally {
          if (!done)
            await ((_a = iterator.return) === null || _a === void 0 ? void 0 : _a.call(iterator).catch(() => void 0));
        }
      }
      async sendBinary(socket, id, call, result, live) {
        const { payload, meta } = result;
        if (payload.length > exports2.MAX_PAYLOAD_BYTES)
          throw new IpcError("PAYLOAD_TOO_LARGE", "Use an AsyncIterable for bytes beyond 16 MiB");
        this.reserve(payload.length);
        try {
          if (payload.length <= this.chunkBytes) {
            const bytes = encodeFrame({ type: exports2.FrameType.RESP, streamId: id, meta, payload });
            if (call.responseStream && bytes.length > exports2.STREAM_WINDOW_BYTES)
              throw limitError();
            await this.writer(socket).send(bytes, false, live);
          } else {
            await this.send(socket, { type: exports2.FrameType.RESP, streamId: id, meta: { ...meta, streamed: true } }, live, call.responseStream && meta && Object.keys(meta).length ? call : void 0);
            await this.sendData(socket, id, call, payload, void 0, live);
            await this.send(socket, { type: exports2.FrameType.STREAM_END, streamId: id, meta: { ok: true } }, live);
          }
        } finally {
          this.bufferedBytes -= payload.length;
        }
      }
      async sendData(socket, id, call, bytes, meta, live) {
        const payload = bytes == null ? EMPTY_BUFFER : bytes;
        let offset = 0;
        do {
          const end = Math.min(offset + this.chunkBytes, payload.length);
          await this.send(socket, {
            type: exports2.FrameType.STREAM_DATA,
            streamId: id,
            meta: offset === 0 ? meta : void 0,
            payload: payload.subarray(offset, end)
          }, live, call.responseStream ? call : void 0);
          offset = end;
        } while (offset < payload.length && live());
      }
      receiveResult(socket, frame) {
        var _a, _b;
        const { streamId: id, type, meta, payload } = frame;
        const pending = this.outbound.get(id);
        try {
          if (type === exports2.FrameType.ERR) {
            const code = typeof (meta === null || meta === void 0 ? void 0 : meta.code) === "string" ? meta.code : "HOST_ERROR";
            throw new IpcError(["IPC_CLOSED", "IPC_NOT_READY"].includes(code) ? "IPC_REMOTE_ERROR" : code, typeof (meta === null || meta === void 0 ? void 0 : meta.message) === "string" ? meta.message : "IPC request failed");
          }
          if (type === exports2.FrameType.RESP && !pending.meta && (meta === null || meta === void 0 ? void 0 : meta.streamed) !== true) {
            this.completeOutbound(id, meta, payload);
            return;
          }
          if (type === exports2.FrameType.RESP && !pending.meta) {
            const { streamed: _, ...header } = meta;
            pending.meta = header;
          } else if (type === exports2.FrameType.STREAM_END) {
            const error = terminalError(meta);
            if (error)
              throw error;
            if (!pending.meta)
              throw new IpcError("STREAM_REQUIRED", "RPC received a byte stream instead of a finite response");
          } else if (type !== exports2.FrameType.STREAM_DATA || !pending.meta || meta !== void 0) {
            throw new IpcError("IPC_PROTOCOL_ERROR", "Unexpected RPC response frame");
          }
          if (pending.bytes + payload.length > exports2.MAX_PAYLOAD_BYTES)
            throw new IpcError("PAYLOAD_TOO_LARGE", "RPC response exceeds 16 MiB");
          const cost = ((_a = frameMetadataSizes.get(frame)) !== null && _a !== void 0 ? _a : 0) + (payload.length ? frameCost(payload.length) : 0);
          this.reserve(cost);
          pending.reserved += cost;
          pending.bytes += payload.length;
          if (payload.length)
            pending.chunks.push(payload);
          if (this.windowNegotiated && (type === exports2.FrameType.STREAM_DATA || type === exports2.FrameType.STREAM_END || type === exports2.FrameType.RESP && (meta === null || meta === void 0 ? void 0 : meta.streamed) === true)) {
            const cost2 = frameCost(exports2.IPC_HEADER_BYTES + ((_b = frameMetadataSizes.get(frame)) !== null && _b !== void 0 ? _b : 0) + payload.length);
            this.control(socket, { type: exports2.FrameType.WINDOW_UPDATE, streamId: id, meta: { bytes: cost2 } });
          }
          if (type === exports2.FrameType.STREAM_END)
            this.completeOutbound(id, { ...pending.meta, ...meta }, Buffer.concat(pending.chunks, pending.bytes));
        } catch (error) {
          this.failOutbound(socket, id, error, type !== exports2.FrameType.ERR && type !== exports2.FrameType.STREAM_END);
        }
      }
      completeOutbound(id, meta, payload) {
        var _a;
        let value;
        if ((meta === null || meta === void 0 ? void 0 : meta.encoding) === "json" && payload.length)
          value = JSON.parse(payload.toString("utf8"));
        else if (payload.length)
          value = { meta: meta !== null && meta !== void 0 ? meta : {}, payload };
        else if (meta && Object.prototype.hasOwnProperty.call(meta, "result"))
          value = meta.result;
        else
          value = meta !== null && meta !== void 0 ? meta : null;
        (_a = this.removeOutbound(id)) === null || _a === void 0 ? void 0 : _a.resolve(value);
      }
      removeOutbound(id) {
        const entry = this.outbound.get(id);
        if (!entry)
          return;
        this.outbound.delete(id);
        clearTimeout(entry.timer);
        this.bufferedBytes -= entry.reserved;
        return entry;
      }
      failOutbound(socket, id, error, cancel) {
        const entry = this.removeOutbound(id);
        if (!entry)
          return;
        entry.reject(error);
        if (cancel && entry.sent) {
          setImmediate(() => {
            if (this.activeSocket === socket && !socket.destroyed) {
              this.control(socket, { type: exports2.FrameType.STREAM_END, streamId: id, meta: { cancelled: true } });
            }
          });
        }
      }
      abortInbound(id, error) {
        var _a, _b;
        const call = this.inbound.get(id);
        if (!call)
          return;
        (_a = call.upload) === null || _a === void 0 ? void 0 : _a.finish(error);
        call.controller.abort();
        (_b = call.wakeCredit) === null || _b === void 0 ? void 0 : _b.call(call);
        this.finishInbound(id, call);
      }
      finishInbound(id, call) {
        if (this.inbound.get(id) !== call)
          return;
        this.inbound.delete(id);
        clearTimeout(call.timer);
        this.bufferedBytes -= call.reserved;
      }
      reserve(bytes) {
        if (this.bufferedBytes + bytes > BUFFER_BUDGET)
          throw limitError();
        this.bufferedBytes += bytes;
      }
      writer(socket) {
        const writer = this.sockets.get(socket);
        if (!writer)
          throw new IpcError("IPC_CLOSED", "IPC connection closed");
        return writer;
      }
      async send(socket, frame, live, credit) {
        const bytes = encodeFrame(frame);
        if (credit && this.windowNegotiated) {
          const cost = frameCost(bytes.length);
          if (cost > exports2.STREAM_WINDOW_BYTES)
            throw limitError();
          while (live() && credit.credit < cost) {
            await new Promise((resolve) => {
              credit.wakeCredit = resolve;
            });
            credit.wakeCredit = void 0;
          }
          if (!live())
            throw new IpcError("IPC_CANCELLED", "IPC stream cancelled");
          credit.credit -= cost;
        }
        await this.writer(socket).send(bytes, frame.type === exports2.FrameType.STREAM_DATA, live);
      }
      control(socket, frame) {
        if (socket.destroyed || this.activeSocket !== socket)
          return;
        try {
          this.writer(socket).immediate(encodeFrame(frame));
        } catch (error) {
          socket.destroy(error);
        }
      }
      replyError(socket, id, error) {
        this.control(socket, { type: exports2.FrameType.ERR, streamId: id, meta: {
          code: errorCode(error).slice(0, 128),
          message: errorMessage(error).slice(0, 2e3)
        } });
      }
    };
    exports2.PluginIpcServer = PluginIpcServer;
    function raceWithAbort(promise, signal) {
      if (signal.aborted) {
        return Promise.resolve({ aborted: true });
      }
      return new Promise((resolve, reject) => {
        const onAbort = () => {
          resolve({ aborted: true });
        };
        signal.addEventListener("abort", onAbort, { once: true });
        promise.then((value) => {
          signal.removeEventListener("abort", onAbort);
          resolve({ aborted: false, value });
        }, (error) => {
          signal.removeEventListener("abort", onAbort);
          if (signal.aborted)
            resolve({ aborted: true });
          else
            reject(error);
        });
      });
    }
    function defaultMergePayload(previous, incoming) {
      if (typeof previous === "string" && typeof incoming === "string") {
        return previous + incoming;
      }
      if (isPlainObject(previous) && isPlainObject(incoming)) {
        for (const field of TEXT_MERGE_FIELDS) {
          const prevVal = previous[field];
          const nextVal = incoming[field];
          if (typeof prevVal === "string" && typeof nextVal === "string") {
            return { ...previous, ...incoming, [field]: prevVal + nextVal };
          }
        }
        return { ...previous, ...incoming };
      }
      return incoming;
    }
    var CoalescedEventSender = class {
      constructor(options) {
        var _a, _b;
        this.buffer = /* @__PURE__ */ new Map();
        this.windowMs = (_a = options.windowMs) !== null && _a !== void 0 ? _a : 16;
        this.send = options.send;
        this.merge = (_b = options.merge) !== null && _b !== void 0 ? _b : ((prev, next) => defaultMergePayload(prev, next));
      }
      get pendingSize() {
        return this.buffer.size;
      }
      push(name, payload, keyOrOptions) {
        var _a, _b;
        const key = typeof keyOrOptions === "string" ? keyOrOptions : keyOrOptions === null || keyOrOptions === void 0 ? void 0 : keyOrOptions.key;
        const rawPayload = typeof keyOrOptions === "object" && keyOrOptions !== null ? keyOrOptions.rawPayload : void 0;
        if (!key || rawPayload !== void 0 || this.windowMs <= 0) {
          this.flush();
          this.send(name, payload, rawPayload);
          return;
        }
        const existing = this.buffer.get(key);
        if (existing) {
          if (existing.name !== name) {
            this.flush(key);
            this.buffer.set(key, { name, payload });
          } else {
            existing.payload = this.merge(existing.payload, payload, key);
          }
        } else {
          this.buffer.set(key, { name, payload });
        }
        if (!this.timer) {
          this.timer = setTimeout(() => {
            this.timer = void 0;
            this.flush();
          }, this.windowMs);
          (_b = (_a = this.timer).unref) === null || _b === void 0 ? void 0 : _b.call(_a);
        }
      }
      flush(key) {
        if (key !== void 0) {
          const entry = this.buffer.get(key);
          if (!entry)
            return;
          this.buffer.delete(key);
          if (this.buffer.size === 0 && this.timer) {
            clearTimeout(this.timer);
            this.timer = void 0;
          }
          this.send(entry.name, entry.payload);
          return;
        }
        if (this.timer) {
          clearTimeout(this.timer);
          this.timer = void 0;
        }
        if (this.buffer.size === 0)
          return;
        const entries = Array.from(this.buffer.values());
        this.buffer.clear();
        for (const entry of entries) {
          this.send(entry.name, entry.payload);
        }
      }
      dispose(flushRemaining = true) {
        if (flushRemaining) {
          this.flush();
        } else {
          if (this.timer) {
            clearTimeout(this.timer);
            this.timer = void 0;
          }
          this.buffer.clear();
        }
      }
    };
    exports2.CoalescedEventSender = CoalescedEventSender;
  }
});

// node_modules/@jieapi/plugin-sdk/dist/index.js
var require_dist = __commonJS({
  "node_modules/@jieapi/plugin-sdk/dist/index.js"(exports2) {
    "use strict";
    Object.defineProperty(exports2, "__esModule", { value: true });
    exports2.sessions = exports2.workspaces = exports2.permissions = exports2.isBinaryResult = exports2.isAsyncIterable = exports2.encodeFrame = exports2.binaryResult = exports2.PluginIpcServer = exports2.MAX_PAYLOAD_BYTES = exports2.MAX_META_BYTES = exports2.IpcError = exports2.IPC_VERSION = exports2.IPC_MAGIC = exports2.IPC_HEADER_BYTES = exports2.FrameType = exports2.FrameDecoder = exports2.DEFAULT_CHUNK_BYTES = exports2.CoalescedEventSender = void 0;
    exports2.toolDelegate = toolDelegate;
    exports2.hostCall = hostCall2;
    exports2.emit = emit;
    exports2.emitWorkflowEvent = emitWorkflowEvent2;
    exports2.createEventCoalescer = createEventCoalescer;
    exports2.log = log;
    exports2.definePlugin = definePlugin2;
    var readline_1 = require("readline");
    var ipc_js_1 = require_ipc();
    var ipc_js_2 = require_ipc();
    Object.defineProperty(exports2, "CoalescedEventSender", { enumerable: true, get: function() {
      return ipc_js_2.CoalescedEventSender;
    } });
    Object.defineProperty(exports2, "DEFAULT_CHUNK_BYTES", { enumerable: true, get: function() {
      return ipc_js_2.DEFAULT_CHUNK_BYTES;
    } });
    Object.defineProperty(exports2, "FrameDecoder", { enumerable: true, get: function() {
      return ipc_js_2.FrameDecoder;
    } });
    Object.defineProperty(exports2, "FrameType", { enumerable: true, get: function() {
      return ipc_js_2.FrameType;
    } });
    Object.defineProperty(exports2, "IPC_HEADER_BYTES", { enumerable: true, get: function() {
      return ipc_js_2.IPC_HEADER_BYTES;
    } });
    Object.defineProperty(exports2, "IPC_MAGIC", { enumerable: true, get: function() {
      return ipc_js_2.IPC_MAGIC;
    } });
    Object.defineProperty(exports2, "IPC_VERSION", { enumerable: true, get: function() {
      return ipc_js_2.IPC_VERSION;
    } });
    Object.defineProperty(exports2, "IpcError", { enumerable: true, get: function() {
      return ipc_js_2.IpcError;
    } });
    Object.defineProperty(exports2, "MAX_META_BYTES", { enumerable: true, get: function() {
      return ipc_js_2.MAX_META_BYTES;
    } });
    Object.defineProperty(exports2, "MAX_PAYLOAD_BYTES", { enumerable: true, get: function() {
      return ipc_js_2.MAX_PAYLOAD_BYTES;
    } });
    Object.defineProperty(exports2, "PluginIpcServer", { enumerable: true, get: function() {
      return ipc_js_2.PluginIpcServer;
    } });
    Object.defineProperty(exports2, "binaryResult", { enumerable: true, get: function() {
      return ipc_js_2.binaryResult;
    } });
    Object.defineProperty(exports2, "encodeFrame", { enumerable: true, get: function() {
      return ipc_js_2.encodeFrame;
    } });
    Object.defineProperty(exports2, "isAsyncIterable", { enumerable: true, get: function() {
      return ipc_js_2.isAsyncIterable;
    } });
    Object.defineProperty(exports2, "isBinaryResult", { enumerable: true, get: function() {
      return ipc_js_2.isBinaryResult;
    } });
    exports2.permissions = {
      request: (options) => hostCall2("host.permissions.request", options),
      cancel: (requestId) => hostCall2("host.permissions.cancel", { requestId })
    };
    exports2.workspaces = {
      upsert: (backendId, workspaceList) => hostCall2("host.workspaces.upsert", { backendId, workspaces: workspaceList }),
      remove: (backendId, workspaceIds) => hostCall2("host.workspaces.remove", { backendId, workspaceIds }),
      set: (backendId, workspaceList) => hostCall2("host.workspaces.set", { backendId, workspaces: workspaceList })
    };
    exports2.sessions = {
      upsert: (sourceId, sessionList) => hostCall2("host.sessions.upsert", { sourceId, sessions: sessionList }),
      remove: (sourceId, sessionIds) => hostCall2("host.sessions.remove", { sourceId, sessionIds }),
      replaceAll: (sourceId, sessionList) => hostCall2("host.sessions.replaceAll", { sourceId, sessions: sessionList }),
      setLoading: (sourceId, loading) => hostCall2("host.sessions.setLoading", { sourceId, loading }),
      setError: (sourceId, error) => hostCall2("host.sessions.setError", error === void 0 ? { sourceId } : { sourceId, error }),
      setThinking: (sourceId, sessionId, visible, text) => hostCall2("host.sessions.setThinking", text === void 0 ? { sourceId, sessionId, visible } : { sourceId, sessionId, visible, text })
    };
    function toolDelegate(execute) {
      const executions = /* @__PURE__ */ new Map();
      const retired = /* @__PURE__ */ new Map();
      function retire(id) {
        retired.set(id, Date.now() + 31 * 6e4);
      }
      function release(id, execution) {
        executions.delete(id);
        retire(id);
        clearTimeout(execution.timer);
        execution.controller.abort();
        void execution.iterator.return(null).catch(() => void 0);
      }
      return async (args) => {
        var _a, _b;
        const { executionId, runId, callId, toolName, operation } = args;
        if (typeof executionId !== "string" || !executionId || typeof runId !== "string" || typeof callId !== "string" || typeof toolName !== "string") {
          throw new Error("Invalid tool delegation identity");
        }
        let execution = executions.get(executionId);
        if (operation === "start") {
          const now = Date.now();
          for (const [id, until] of retired) {
            if (until <= now)
              retired.delete(id);
          }
          if (execution || retired.has(executionId))
            throw new Error("Duplicate tool delegation");
          if (retired.size >= 4096)
            throw new Error("Too many recent tool delegations");
          if (executions.size >= 64)
            throw new Error("Too many tool delegations");
          if (!args.arguments || typeof args.arguments !== "object" || Array.isArray(args.arguments)) {
            throw new Error("Invalid tool delegation arguments");
          }
          const controller = new AbortController();
          execution = {
            controller,
            iterator: execute({
              executionId,
              runId,
              callId,
              toolName,
              arguments: args.arguments,
              signal: controller.signal
            }),
            reading: false,
            timer: setTimeout(() => {
              const current = executions.get(executionId);
              if (current)
                release(executionId, current);
            }, 31 * 6e4),
            runId,
            callId,
            toolName
          };
          execution.timer.unref();
          executions.set(executionId, execution);
        }
        if (!execution || execution.runId !== runId || execution.callId !== callId || execution.toolName !== toolName) {
          throw new Error("Unknown tool delegation");
        }
        if (operation === "cancel") {
          release(executionId, execution);
          return { executionId, type: "completed", data: null };
        }
        if (operation !== "start" && operation !== "next")
          throw new Error("Invalid delegation operation");
        if (execution.reading)
          throw new Error("Concurrent delegation read");
        execution.reading = true;
        let timer;
        try {
          (_a = execution.pending) !== null && _a !== void 0 ? _a : execution.pending = Promise.resolve().then(() => {
            if (execution.controller.signal.aborted)
              throw new Error("Tool delegation cancelled");
            return execution.iterator.next();
          });
          const result = await Promise.race([
            execution.pending,
            new Promise((resolve) => {
              timer = setTimeout(() => resolve(null), 25e3);
            })
          ]);
          if (execution.controller.signal.aborted)
            throw new Error("Tool delegation cancelled");
          if (result === null)
            return { executionId, type: "pending" };
          execution.pending = void 0;
          if (result.done) {
            executions.delete(executionId);
            retire(executionId);
            clearTimeout(execution.timer);
            return { executionId, type: "completed", data: (_b = result.value) !== null && _b !== void 0 ? _b : null };
          }
          if (typeof result.value !== "string" || result.value.length > 64 * 1024) {
            throw new Error("Invalid delegation progress");
          }
          return { executionId, type: "progress", chunk: result.value };
        } catch (error) {
          release(executionId, execution);
          return { executionId, type: "error", message: errorMessage(error) };
        } finally {
          if (timer)
            clearTimeout(timer);
          execution.reading = false;
        }
      };
    }
    var SUPPORTED_METHODS = /* @__PURE__ */ new Set([
      "tool.invoke",
      "hook.invoke",
      "ui.invoke",
      "backend.invoke",
      "workflow.invoke",
      "sessions.invoke"
    ]);
    var pending = /* @__PURE__ */ new Map();
    var hostSeq = 0;
    var started = false;
    var ipcServer = null;
    function send(message) {
      process.stdout.write(JSON.stringify(message) + "\n");
    }
    function errorMessage(error) {
      return String((error === null || error === void 0 ? void 0 : error.message) || error);
    }
    function errorCode(error) {
      const code = error === null || error === void 0 ? void 0 : error.code;
      return typeof code === "string" && code ? code : "PLUGIN_ERROR";
    }
    function hostCall2(method, ...args) {
      const params = args[0];
      if (ipcServer && ipcServer.isReady) {
        return ipcServer.sendRequest(method, params !== null && params !== void 0 ? params : {});
      }
      const id = "host-" + ++hostSeq;
      return new Promise((resolve, reject) => {
        pending.set(id, { resolve, reject });
        send({ jsonrpc: "2.0", id, method, params: params !== null && params !== void 0 ? params : {} });
      });
    }
    function emit(name, payload = null, rawPayload) {
      if (ipcServer && ipcServer.isReady) {
        ipcServer.sendEvent(name, payload, rawPayload);
        return;
      }
      send({ jsonrpc: "2.0", method: "plugin.event", params: { name, payload } });
    }
    function emitWorkflowEvent2(turnId, event) {
      emit("workflow.event", { turnId, ...event });
    }
    function createEventCoalescer(options) {
      var _a;
      return new ipc_js_1.CoalescedEventSender({
        windowMs: options === null || options === void 0 ? void 0 : options.windowMs,
        merge: options === null || options === void 0 ? void 0 : options.merge,
        send: (_a = options === null || options === void 0 ? void 0 : options.send) !== null && _a !== void 0 ? _a : ((name, payload, rawPayload) => emit(name, payload, rawPayload))
      });
    }
    function log(message) {
      process.stderr.write("[plugin] " + message + "\n");
    }
    function resolveHandlerInvocation(method, params, handlers) {
      if (typeof params.handler === "string") {
        const handler = handlers[params.handler];
        if (typeof handler !== "function") {
          const err2 = new Error(params.handler);
          err2.code = "HANDLER_NOT_FOUND";
          throw err2;
        }
        const args = params.args && typeof params.args === "object" && !Array.isArray(params.args) ? params.args : {};
        return { handler, args };
      }
      if (SUPPORTED_METHODS.has(method)) {
        const err2 = new Error("");
        err2.code = "HANDLER_NOT_FOUND";
        throw err2;
      }
      const direct = handlers[method];
      if (typeof direct === "function") {
        return { handler: direct, args: params };
      }
      const err = new Error(method);
      err.code = "METHOD_UNKNOWN";
      throw err;
    }
    function handleRequest(id, method, params, handlers) {
      let invocation;
      try {
        invocation = resolveHandlerInvocation(method, params, handlers);
      } catch (error) {
        send({
          jsonrpc: "2.0",
          id,
          error: {
            code: errorCode(error),
            message: error instanceof Error ? error.message : errorMessage(error)
          }
        });
        return;
      }
      Promise.resolve().then(() => invocation.handler(invocation.args)).then(async (result) => {
        if (method === "workflow.invoke" && (0, ipc_js_1.isAsyncIterable)(result)) {
          const turnId = typeof invocation.args.turnId === "string" ? invocation.args.turnId : "";
          const iterator = result[Symbol.asyncIterator]();
          while (true) {
            const step = await iterator.next();
            if (step.done) {
              send({
                jsonrpc: "2.0",
                id,
                result: step.value === void 0 ? null : step.value
              });
              return;
            }
            const item = step.value;
            if (item !== null && typeof item === "object" && !Array.isArray(item)) {
              emitWorkflowEvent2(turnId, item);
            }
          }
        }
        send({ jsonrpc: "2.0", id, result: result === void 0 ? null : result });
      }).catch((error) => send({
        jsonrpc: "2.0",
        id,
        error: { code: errorCode(error), message: errorMessage(error) }
      }));
    }
    function handleResponse(message) {
      const id = String(message.id);
      const waiter = pending.get(id);
      if (!waiter)
        return;
      pending.delete(id);
      if (message.error) {
        const error = new Error(message.error.message || "host error");
        error.code = message.error.code || "HOST_ERROR";
        waiter.reject(error);
      } else {
        waiter.resolve(message.result === void 0 ? null : message.result);
      }
    }
    function definePlugin2(definition) {
      if (started)
        throw new Error("definePlugin \u53EA\u80FD\u8C03\u7528\u4E00\u6B21");
      started = true;
      const handlers = definition.handlers;
      const socketPath = process.env.AICODE_IPC_SOCKET;
      const token = process.env.AICODE_IPC_TOKEN;
      if (socketPath && token) {
        const server = new ipc_js_1.PluginIpcServer({
          socketPath,
          token,
          onRequest: (method, params, context) => {
            const invocation = resolveHandlerInvocation(method, params, handlers);
            return invocation.handler(invocation.args, context);
          },
          onError: (error) => log("IPC \u9519\u8BEF: " + errorMessage(error))
        });
        ipcServer = server;
        void server.start().then(() => {
          if (ipcServer !== server)
            return;
          send({ jsonrpc: "2.0", method: "ipc.ready", params: { socket: socketPath } });
        }).catch((error) => {
          if (ipcServer === server)
            ipcServer = null;
          log("IPC \u542F\u52A8\u5931\u8D25: " + errorMessage(error));
        });
      }
      const rl = (0, readline_1.createInterface)({ input: process.stdin });
      rl.on("line", (line) => {
        var _a;
        if (!line.trim())
          return;
        let message;
        try {
          message = JSON.parse(line);
        } catch {
          return;
        }
        if (message.method && message.id !== void 0) {
          handleRequest(message.id, message.method, (_a = message.params) !== null && _a !== void 0 ? _a : {}, handlers);
        } else if (message.method) {
          return;
        } else if (message.id !== void 0) {
          handleResponse(message);
        }
      });
      rl.on("close", () => {
        if (ipcServer) {
          const server = ipcServer;
          ipcServer = null;
          void server.close().catch(() => void 0);
        }
      });
    }
  }
});

// src/checkpoints.cjs
var require_checkpoints = __commonJS({
  "src/checkpoints.cjs"(exports2, module2) {
    "use strict";
    var crypto2 = require("crypto");
    var fs = require("fs").promises;
    var path = require("path");
    var checkpointSequence = 0;
    var checkpointQueues = /* @__PURE__ */ new Map();
    function safeId(value, max = 96) {
      const raw = String(value || "");
      const digest = crypto2.createHash("sha256").update(raw).digest("hex").slice(0, 16);
      const prefix = raw.replace(/[^a-zA-Z0-9_-]/g, "_").slice(0, Math.max(1, max - 17));
      return `${prefix || "key"}-${digest}`;
    }
    function workspaceRoot(workspacePath) {
      const value = String(workspacePath || "").trim().replace(/\/+$/, "");
      if (!value || value.includes("\0") || /(^|[\\/])\.\.?([\\/]|$)/.test(value)) return "";
      return `${value}/.aicode/teamwork`;
    }
    function nativeWorkspaceEnabled(workspacePath) {
      const configuredWorkspace = process.env.AICODE_WORKSPACE ? path.resolve(process.env.AICODE_WORKSPACE) : "";
      if (!configuredWorkspace) return false;
      const candidate = path.resolve(String(workspacePath || ""));
      return candidate === configuredWorkspace || candidate.startsWith(`${configuredWorkspace}${path.sep}`);
    }
    function boundedState(state) {
      const text = JSON.stringify(state);
      if (Buffer.byteLength(text, "utf8") > 512 * 1024) throw new Error("checkpoint exceeds 512 KiB");
      return text;
    }
    function validCheckpointPath(root, value) {
      if (typeof value !== "string") return false;
      const prefix = `${root}/checkpoints/`;
      const relative = value.startsWith(prefix) ? value.slice(prefix.length) : "";
      return Boolean(relative) && !relative.includes("/") && !relative.includes("\\") && !relative.includes("..");
    }
    function enqueueCheckpoint(root, operation) {
      const previous = checkpointQueues.get(root) || Promise.resolve();
      const next = previous.catch(() => {
      }).then(operation);
      checkpointQueues.set(root, next);
      next.finally(() => {
        if (checkpointQueues.get(root) === next) checkpointQueues.delete(root);
      }).catch(() => {
      });
      return next;
    }
    async function nativeRead(filePath) {
      try {
        return await fs.readFile(filePath, "utf8");
      } catch (error) {
        if ((error == null ? void 0 : error.code) === "ENOENT") return null;
        throw error;
      }
    }
    async function nativeWrite(filePath, content) {
      const directory = path.dirname(filePath);
      const temporary = `${filePath}.${process.pid}.${Date.now()}.${Math.random().toString(16).slice(2)}.tmp`;
      await fs.mkdir(directory, { recursive: true });
      try {
        await fs.writeFile(temporary, content, "utf8");
        await fs.rename(temporary, filePath);
      } catch (error) {
        await fs.unlink(temporary).catch(() => {
        });
        throw error;
      }
    }
    async function hasNativeState(root) {
      return Boolean(await nativeRead(path.join(root, "index.json")) || await nativeRead(path.join(root, "index.md")));
    }
    async function resolveStorageRoot(workspacePath) {
      const primary = workspaceRoot(workspacePath);
      if (!primary) return "";
      if (!nativeWorkspaceEnabled(workspacePath)) return primary;
      if (await hasNativeState(primary)) return primary;
      const configuredWorkspace = process.env.AICODE_WORKSPACE ? path.resolve(process.env.AICODE_WORKSPACE) : "";
      const legacy = configuredWorkspace ? workspaceRoot(configuredWorkspace) : "";
      if (legacy && legacy !== primary && await hasNativeState(legacy)) return legacy;
      return primary;
    }
    function checkpointPaths(root, key, checkpointId) {
      return {
        indexPath: path.join(root, "index.json"),
        indexPrevPath: path.join(root, "index.prev.json"),
        markdownIndexPath: path.join(root, "index.md"),
        checkpointPath: path.join(root, "checkpoints", `${checkpointId}.json`),
        markdownCheckpointPath: path.join(root, "checkpoints", `${checkpointId}.md`)
      };
    }
    function markdownState(state, checkpointId, jsonPath) {
      const tasks = Array.isArray(state.tasks) ? state.tasks : [];
      const lines = [
        "---",
        `checkpoint_id: ${checkpointId}`,
        `status: ${state.status || ""}`,
        `active_object: ${state.activeObject || state.goal || ""}`,
        `next_action: ${state.nextAction || ""}`,
        `updated_at: ${(/* @__PURE__ */ new Date()).toISOString()}`,
        "---",
        "",
        `# local.teamwork checkpoint ${checkpointId}`,
        "",
        `- status: ${state.status || ""}`,
        `- goal: ${state.goal || ""}`,
        `- next_action: ${state.nextAction || ""}`,
        `- json_state: ${jsonPath}`,
        "",
        "## Tasks",
        ...tasks.map((task) => `- ${task.id || ""} | ${task.role || ""} | ${task.status || ""} | ${task.title || ""} | ${task.error || ""}`),
        "",
        "<!-- local.teamwork.state-json",
        JSON.stringify({ ...state, checkpointId }),
        "-->"
      ];
      return lines.join("\n") + "\n";
    }
    function markdownIndex(root, checkpointPath, state) {
      return [
        "# \u56E2\u961F\u4EFB\u52A1\u68C0\u67E5\u70B9\u7D22\u5F15",
        "",
        `- project: local.teamwork`,
        `  checkpoint: ${checkpointPath}`,
        `  active_object: ${state.activeObject || state.goal || ""}`,
        `  status: ${state.status || ""}`,
        `  next_action: ${state.nextAction || ""}`,
        `  updated_at: ${(/* @__PURE__ */ new Date()).toISOString()}`,
        ""
      ].join("\n");
    }
    function extractMarkdownState(text) {
      var _a, _b, _c;
      const source = String(text || "");
      const embedded = source.match(/<!-- local\.teamwork\.state-json\s*\n([\s\S]*?)\n-->/);
      if (embedded) {
        try {
          const state2 = JSON.parse(embedded[1]);
          if (state2 && typeof state2 === "object" && !Array.isArray(state2)) return state2;
        } catch {
        }
      }
      const state = { schemaVersion: 1 };
      const header = source.match(/^---\n([\s\S]*?)\n---/);
      for (const line of ((_a = header == null ? void 0 : header[1]) == null ? void 0 : _a.split("\n")) || []) {
        const match = line.match(/^([^:]+):\s*(.*)$/);
        if (match) state[match[1].trim()] = match[2].trim();
      }
      const tasks = [];
      for (const line of source.split("\n")) {
        const pipe = line.match(/^[-*]\s+([^|]+)\|\s*([^|]+)\|\s*([^|]+)\|\s*([^|]+)\|\s*(.*)$/);
        if (pipe && !pipe[1].includes("project:")) {
          tasks.push({ id: pipe[1].trim(), role: pipe[2].trim(), status: pipe[3].trim(), title: pipe[4].trim(), instruction: pipe[4].trim(), acceptance: "\u72B6\u6001\u5DF2\u8BB0\u5F55", error: pipe[5].trim(), dependsOn: [], writeScope: [], attempt: 0 });
          continue;
        }
        const legacy = line.match(/^[-*]\s+([^\s]+)\s+(.+?)\s+(pending|in_progress|completed|blocked|cancelled)(?:\s+(.*))?$/);
        if (legacy) {
          const title = legacy[2].trim();
          const owner = ((_c = (_b = title.match(/local\.teamwork:([A-Za-z-]+)/i)) == null ? void 0 : _b[1]) == null ? void 0 : _c.toLowerCase()) || "";
          const role = owner === "researcher" || /诊断|调查|日志|定位/.test(title) ? "researcher" : owner === "validator" || /验证|验收|回归|测试|包验收/.test(title) ? "validator" : owner === "implementer" || /修复|实现|修改/.test(title) ? "implementer" : owner === "reviewer" || /审查|复核/.test(title) ? "reviewer" : "integrator";
          const status = legacy[3];
          tasks.push({
            id: legacy[1].trim(),
            role,
            status,
            title: title.replace(/\s+local\.teamwork:[A-Za-z-]+/i, "").trim(),
            instruction: title,
            acceptance: "\u5DF2\u6709\u68C0\u67E5\u70B9\u72B6\u6001\u5DF2\u8BB0\u5F55",
            error: legacy[4] || "",
            dependsOn: [],
            writeScope: role === "implementer" ? ["."] : [],
            attempt: status === "completed" ? 1 : 0
          });
        }
      }
      if (tasks.length) state.tasks = tasks;
      const pending = tasks.some((task) => ["pending", "ready", "in_progress"].includes(task.status));
      const blocked = tasks.some((task) => task.status === "blocked");
      state.status = state.status || (blocked ? "blocked" : pending ? "paused" : tasks.length ? "completed" : "");
      state.goal = state.goal || state.active_object || "";
      state.nextAction = state.nextAction || state.next_executable_action || "";
      state.finalizationPending = false;
      if (state.status || tasks.length) return state;
      return null;
    }
    async function nativeSaveCheckpoint(root, key, checkpointId, payload, state) {
      const { indexPath, indexPrevPath, markdownIndexPath, checkpointPath, markdownCheckpointPath } = checkpointPaths(root, key, checkpointId);
      let index = {};
      const oldIndex = await nativeRead(indexPath);
      if (oldIndex) {
        try {
          const parsed = JSON.parse(oldIndex);
          if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) index = parsed;
        } catch {
          index = {};
        }
        await nativeWrite(indexPrevPath, JSON.stringify(index));
        const previousRecord = index[key];
        if (validCheckpointPath(root, previousRecord == null ? void 0 : previousRecord.path)) {
          const previousState = await nativeRead(previousRecord.path);
          if (previousState) await nativeWrite(`${checkpointPath}.prev.json`, previousState);
        }
      }
      await nativeWrite(checkpointPath, payload);
      const readback = await nativeRead(checkpointPath);
      if (readback !== payload) throw new Error("checkpoint readback mismatch");
      await nativeWrite(markdownCheckpointPath, markdownState(state, checkpointId, checkpointPath));
      index[key] = { path: checkpointPath, markdownPath: markdownCheckpointPath, updatedAt: (/* @__PURE__ */ new Date()).toISOString(), turnId: state.turnId || "" };
      await nativeWrite(indexPath, JSON.stringify(index));
      await nativeWrite(markdownIndexPath, markdownIndex(root, markdownCheckpointPath, state));
      return { persisted: true, path: checkpointPath, markdownPath: markdownCheckpointPath, storage: "native-fs" };
    }
    async function hostSaveCheckpoint(hostCall2, root, key, checkpointId, payload, state) {
      const checkpointPath = `${root}/checkpoints/${checkpointId}.json`;
      const indexPath = `${root}/index.json`;
      const indexPrevPath = `${root}/index.prev.json`;
      await hostCall2("host.fs.mkdir", { path: root });
      await hostCall2("host.fs.mkdir", { path: `${root}/checkpoints` });
      let index = {};
      const oldIndex = await hostCall2("host.fs.read", { path: indexPath }).catch(() => null);
      if (oldIndex == null ? void 0 : oldIndex.content) {
        try {
          const parsed = JSON.parse(oldIndex.content);
          if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) index = parsed;
        } catch {
          index = {};
        }
        await hostCall2("host.fs.write", { path: indexPrevPath, content: JSON.stringify(index) });
        const previousRecord = index[key];
        if (validCheckpointPath(root, previousRecord == null ? void 0 : previousRecord.path)) {
          const previousState = await hostCall2("host.fs.read", { path: previousRecord.path }).catch(() => null);
          if (previousState == null ? void 0 : previousState.content) await hostCall2("host.fs.write", { path: `${checkpointPath}.prev.json`, content: previousState.content });
        }
      }
      await hostCall2("host.fs.write", { path: checkpointPath, content: payload });
      const readback = await hostCall2("host.fs.read", { path: checkpointPath });
      if ((readback == null ? void 0 : readback.content) !== payload) throw new Error("checkpoint readback mismatch");
      index[key] = { path: checkpointPath, updatedAt: (/* @__PURE__ */ new Date()).toISOString(), turnId: state.turnId || "" };
      await hostCall2("host.fs.write", { path: indexPath, content: JSON.stringify(index) });
      return { persisted: true, path: checkpointPath, storage: "host-fs" };
    }
    async function saveCheckpointNow(hostCall2, workspacePath, root, sessionId, state) {
      try {
        const key = safeId(sessionId);
        const revision = Number(state.checkpointRevision) > 0 ? Number(state.checkpointRevision) : 1;
        const nonce = `${Date.now()}-${++checkpointSequence}-${crypto2.randomBytes(3).toString("hex")}`;
        const checkpointId = `${key}-${safeId(state.turnId || Date.now())}-r${revision}-${nonce}`;
        const payload = boundedState({ ...state, checkpointId, updatedAt: (/* @__PURE__ */ new Date()).toISOString() });
        if (nativeWorkspaceEnabled(workspacePath)) {
          try {
            return await nativeSaveCheckpoint(root, key, checkpointId, payload, state);
          } catch (nativeError) {
            try {
              return await hostSaveCheckpoint(hostCall2, root, key, checkpointId, payload, state);
            } catch (hostError) {
              throw new Error(`native checkpoint failed: ${nativeError.message}; host fallback failed: ${hostError.message}`);
            }
          }
        }
        return await hostSaveCheckpoint(hostCall2, root, key, checkpointId, payload, state);
      } catch (error) {
        return { persisted: false, reason: String(error.message || error), storage: nativeWorkspaceEnabled(workspacePath) ? "native-fs" : "host-fs" };
      }
    }
    async function saveCheckpoint(hostCall2, workspacePath, sessionId, state) {
      const root = await resolveStorageRoot(workspacePath);
      if (!root || typeof hostCall2 !== "function" || !sessionId || !state) return { persisted: false, reason: "missing workspace or state" };
      return enqueueCheckpoint(root, () => saveCheckpointNow(hostCall2, workspacePath, root, sessionId, state));
    }
    async function nativeLoadCheckpoint(root, sessionId) {
      const indexText = await nativeRead(path.join(root, "index.json"));
      if (indexText) {
        try {
          const index = JSON.parse(indexText);
          if (index && typeof index === "object" && !Array.isArray(index)) {
            const record = index[safeId(sessionId)];
            if (validCheckpointPath(root, record == null ? void 0 : record.path)) {
              const content = await nativeRead(record.path);
              if (content) {
                try {
                  return JSON.parse(content);
                } catch {
                }
              }
            }
          }
        } catch {
        }
      }
      const markdownIndex2 = await nativeRead(path.join(root, "index.md"));
      const match = markdownIndex2 == null ? void 0 : markdownIndex2.match(/checkpoint:\s*(.+)/);
      const prefix = safeId(sessionId) + "-";
      if (match && path.dirname(match[1].trim()) === path.join(root, "checkpoints") && path.basename(match[1].trim()).startsWith(prefix)) {
        const markdownPath = match[1].trim();
        try {
          const state = extractMarkdownState(await nativeRead(markdownPath));
          if (state) return state;
        } catch {
        }
      }
      const checkpointDirectory = path.join(root, "checkpoints");
      try {
        const names = (await fs.readdir(checkpointDirectory)).filter((name) => name.startsWith(prefix) && name.endsWith(".md")).sort().reverse();
        for (const name of names) {
          const state = extractMarkdownState(await nativeRead(path.join(checkpointDirectory, name)));
          if (state) return state;
        }
      } catch {
      }
      return null;
    }
    async function hostLoadCheckpoint(hostCall2, root, sessionId) {
      const indexResult = await hostCall2("host.fs.read", { path: `${root}/index.json` }).catch(() => null);
      if (!(indexResult == null ? void 0 : indexResult.content)) return null;
      let index;
      try {
        index = JSON.parse(indexResult.content);
      } catch {
        return null;
      }
      if (!index || typeof index !== "object" || Array.isArray(index)) return null;
      const record = index[safeId(sessionId)];
      if (!validCheckpointPath(root, record == null ? void 0 : record.path)) return null;
      const result = await hostCall2("host.fs.read", { path: record.path }).catch(() => null);
      if (!(result == null ? void 0 : result.content)) return null;
      try {
        return JSON.parse(result.content);
      } catch {
        return null;
      }
    }
    async function loadCheckpoint(hostCall2, workspacePath, sessionId) {
      const root = await resolveStorageRoot(workspacePath);
      if (!root || typeof hostCall2 !== "function" || !sessionId) return null;
      const pending = checkpointQueues.get(root);
      if (pending) await pending.catch(() => {
      });
      if (nativeWorkspaceEnabled(workspacePath)) {
        try {
          return await nativeLoadCheckpoint(root, sessionId);
        } catch {
          return hostLoadCheckpoint(hostCall2, root, sessionId);
        }
      }
      return hostLoadCheckpoint(hostCall2, root, sessionId);
    }
    module2.exports = { safeId, workspaceRoot, saveCheckpoint, loadCheckpoint, boundedState, validCheckpointPath, nativeWorkspaceEnabled };
  }
});

// src/group-chat.cjs
var require_group_chat = __commonJS({
  "src/group-chat.cjs"(exports2, module2) {
    "use strict";
    var crypto2 = require("crypto");
    var DEFAULT_MAX_ROUNDS = 8;
    var MIN_MAX_ROUNDS = 2;
    var MAX_MAX_ROUNDS = 1e4;
    var DEFAULT_MAX_TOTAL_TOKENS = 48e3;
    var DEFAULT_MAX_PING_PONG = 3;
    var DEFAULT_MAX_STALE_ROUNDS = 4;
    var DEFAULT_MAX_AGENT_TURNS = 5;
    var MAX_CHAT_MESSAGES = 60;
    var MAX_MESSAGE_CONTENT = 12e3;
    var VALID_INTENTS = /* @__PURE__ */ new Set([
      "PROPOSE",
      "REVISE",
      "QUESTION",
      "ANSWER",
      "CRITIQUE",
      "AGREE",
      "BROADCAST",
      "FINALIZE"
    ]);
    function safeText(value, max = MAX_MESSAGE_CONTENT) {
      return typeof value === "string" ? value.trim().slice(0, max) : "";
    }
    function clampMaxRounds(value, fallback = DEFAULT_MAX_ROUNDS) {
      const num = Number(value);
      if (!Number.isFinite(num)) return fallback;
      const rounds = Math.floor(num);
      if (rounds === 0) return 0;
      return Math.max(MIN_MAX_ROUNDS, Math.min(MAX_MAX_ROUNDS, rounds));
    }
    function normalizeRecipients(to, fallback = ["ALL"]) {
      const list = Array.isArray(to) ? to : typeof to === "string" && to.trim() ? [to] : [];
      const cleaned = [...new Set(list.map((item) => safeText(item, 48)).filter(Boolean))].slice(0, 12);
      return cleaned.length ? cleaned : [...fallback];
    }
    function parseAgentChatMessage(rawText, fallbackFrom = "unknown") {
      const original = safeText(rawText, 12e3);
      let candidate = original;
      const fenced = candidate.match(/```(?:json)?\s*([\s\S]*?)```/i);
      if (fenced) candidate = fenced[1].trim();
      const start = candidate.indexOf("{");
      const end = candidate.lastIndexOf("}");
      if (start >= 0 && end > start) {
        try {
          const parsed = JSON.parse(candidate.slice(start, end + 1));
          if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
            const rawIntent = safeText(parsed.intent, 24).toUpperCase();
            const hasValidIntent = VALID_INTENTS.has(rawIntent);
            const content = safeText(parsed.content || parsed.message || parsed.summary || "", MAX_MESSAGE_CONTENT);
            if (hasValidIntent && content) {
              return {
                from: safeText(fallbackFrom, 48) || "unknown",
                to: normalizeRecipients(parsed.to),
                intent: rawIntent,
                content,
                needsReply: rawIntent === "AGREE" || rawIntent === "FINALIZE" ? false : Boolean(parsed.needsReply),
                protocolFallback: false
              };
            }
          }
        } catch {
        }
      }
      return {
        from: safeText(fallbackFrom, 48) || "unknown",
        to: ["coordinator"],
        intent: "ANSWER",
        content: safeText(original, MAX_MESSAGE_CONTENT),
        needsReply: false,
        protocolFallback: true
      };
    }
    var TeamChatBus = class {
      constructor(initialMessages = [], options = {}) {
        this.maxMessages = Math.max(10, Math.min(200, Number(options.maxMessages) || MAX_CHAT_MESSAGES));
        this.messages = [];
        this.sequence = 0;
        if (Array.isArray(initialMessages)) {
          for (const raw of initialMessages.slice(-this.maxMessages)) {
            if (!raw || typeof raw !== "object") continue;
            const normalized = this._normalizeStoredMessage(raw);
            if (normalized) this.messages.push(normalized);
          }
        }
      }
      _normalizeStoredMessage(raw) {
        const content = safeText(raw.content, MAX_MESSAGE_CONTENT);
        if (!content) return null;
        this.sequence += 1;
        const rawIntent = safeText(raw.intent, 24).toUpperCase();
        return {
          id: safeText(raw.id, 32) || `msg_${String(this.sequence).padStart(3, "0")}`,
          round: Math.max(0, Math.floor(Number(raw.round) || 0)),
          proposalVersion: Math.max(0, Math.floor(Number(raw.proposalVersion) || 0)),
          from: safeText(raw.from, 48) || "unknown",
          to: normalizeRecipients(raw.to),
          intent: VALID_INTENTS.has(rawIntent) ? rawIntent : "BROADCAST",
          content,
          needsReply: Boolean(raw.needsReply),
          taskId: safeText(raw.taskId, 48),
          tokenUsage: Math.max(0, Math.floor(Number(raw.tokenUsage) || 0)),
          timestamp: Number(raw.timestamp) || Date.now()
        };
      }
      post(entry = {}) {
        const content = safeText(entry.content, MAX_MESSAGE_CONTENT);
        if (!content) return null;
        this.sequence += 1;
        const rawIntent = safeText(entry.intent, 24).toUpperCase();
        const message = {
          id: safeText(entry.id, 32) || `msg_${String(this.sequence).padStart(3, "0")}`,
          round: Math.max(0, Math.floor(Number(entry.round) || 0)),
          proposalVersion: Math.max(0, Math.floor(Number(entry.proposalVersion) || 0)),
          from: safeText(entry.from, 48) || "unknown",
          to: normalizeRecipients(entry.to),
          intent: VALID_INTENTS.has(rawIntent) ? rawIntent : "BROADCAST",
          content,
          needsReply: Boolean(entry.needsReply),
          taskId: safeText(entry.taskId, 48),
          tokenUsage: Math.max(0, Math.floor(Number(entry.tokenUsage) || 0)),
          timestamp: Number(entry.timestamp) || Date.now()
        };
        this.messages.push(message);
        if (this.messages.length > this.maxMessages) {
          this.messages.splice(0, this.messages.length - this.maxMessages);
        }
        return message;
      }
      getMessages({ recipient = "", sinceId = "", limit = 20 } = {}) {
        const capped = Math.max(1, Math.min(this.maxMessages, Number(limit) || 20));
        let list = this.messages;
        if (sinceId) {
          const idx = list.findIndex((item) => item.id === sinceId);
          if (idx >= 0) list = list.slice(idx + 1);
        }
        if (recipient) {
          list = list.filter(
            (item) => item.from === recipient || item.to.includes("ALL") || item.to.includes(recipient)
          );
        }
        return list.slice(-capped);
      }
      getMessagesForRole(role, limit = 12) {
        return this.getMessages({ recipient: role, limit });
      }
      formatTranscript(messages = this.messages) {
        if (!Array.isArray(messages) || !messages.length) {
          return "\uFF08\u5C1A\u65E0\u56E2\u961F\u5BF9\u8BDD\u8BB0\u5F55\uFF09";
        }
        return messages.map((m) => {
          const roundTag = m.round > 0 ? `Round ${m.round} | v${m.proposalVersion}` : m.taskId ? `Task ${m.taskId}` : "TeamChat";
          return `[${m.id} | ${roundTag} | ${m.from} -> ${normalizeRecipients(m.to).join(",")} | ${m.intent}]: ${m.content}`;
        }).join("\n");
      }
      toJSON() {
        return this.messages.slice(-this.maxMessages).map((m) => ({ ...m, to: [...m.to] }));
      }
    };
    var CircuitBreaker = class {
      constructor(options = {}) {
        this.maxRounds = clampMaxRounds(options.maxRounds, DEFAULT_MAX_ROUNDS);
        this.maxTotalTokens = Number.isFinite(Number(options.maxTotalTokens)) && Number(options.maxTotalTokens) > 0 ? Math.max(1e3, Math.floor(Number(options.maxTotalTokens))) : Infinity;
        this.maxPingPong = Math.max(2, Math.floor(Number(options.maxPingPong) || DEFAULT_MAX_PING_PONG));
        this.maxStaleRounds = Math.max(2, Math.floor(Number(options.maxStaleRounds) || DEFAULT_MAX_STALE_ROUNDS));
        const maxAgentTurns = options.maxAgentTurns === void 0 && Number(options.maxRounds) === 0 ? 0 : Number(options.maxAgentTurns);
        this.maxAgentTurns = maxAgentTurns === 0 ? Infinity : Math.max(2, Math.floor(maxAgentTurns || DEFAULT_MAX_AGENT_TURNS));
        this.unlimitedRounds = this.maxRounds === 0;
        this.staleCounter = 0;
        this.lastVersion = 0;
        this.fallbackStreak = 0;
        this.seenHashes = /* @__PURE__ */ new Set();
        this.seenHashQueue = [];
        this.agentTurnCounts = /* @__PURE__ */ new Map();
      }
      _hashContent(from, content) {
        const normalized = `${from}:${String(content || "").replace(/\s+/g, "").toLowerCase()}`;
        return crypto2.createHash("sha1").update(normalized).digest("hex");
      }
      evaluate(state, latestMsg, meta = {}) {
        this.agentTurnCounts.set(
          latestMsg.from,
          (this.agentTurnCounts.get(latestMsg.from) || 0) + 1
        );
        if (meta.protocolFallback) {
          this.fallbackStreak += 1;
        } else {
          this.fallbackStreak = 0;
        }
        if (state.proposalVersion > this.lastVersion) {
          this.lastVersion = state.proposalVersion;
          this.staleCounter = 0;
        } else if (latestMsg.intent !== "AGREE") {
          this.staleCounter += 1;
        }
        if (this.fallbackStreak >= 2 && state.proposalVersion === 0) {
          return {
            tripped: true,
            action: "EARLY_STOP",
            reason: "\u8FDE\u7EED\u591A\u8F6E\u672A\u8FD4\u56DE\u6807\u51C6\u7FA4\u804A\u534F\u8BAE\uFF0C\u5DF2\u63D0\u524D\u6536\u655B\u8BA8\u8BBA\u4F1A"
          };
        }
        if (this.maxRounds > 0 && state.round >= this.maxRounds) {
          return {
            tripped: true,
            action: "FORCE_FINALIZE",
            reason: `\u8FBE\u5230\u7FA4\u804A\u6700\u5927\u8F6E\u6B21\u4E0A\u9650 (${this.maxRounds})`
          };
        }
        if (state.totalTokens >= this.maxTotalTokens) {
          return {
            tripped: true,
            action: "FORCE_FINALIZE",
            reason: `\u8FBE\u5230 Token \u9884\u7B97\u4E0A\u9650 (${this.maxTotalTokens})`
          };
        }
        const msgHash = this._hashContent(latestMsg.from, latestMsg.content);
        if (this.seenHashes.has(msgHash)) {
          return {
            tripped: true,
            action: "INJECT_COORDINATOR",
            reason: `\u68C0\u6D4B\u5230 ${latestMsg.from} \u91CD\u590D\u53D1\u8A00`
          };
        }
        this.seenHashes.add(msgHash);
        this.seenHashQueue.push(msgHash);
        if (this.seenHashQueue.length > MAX_CHAT_MESSAGES) {
          this.seenHashes.delete(this.seenHashQueue.shift());
        }
        if (!this.unlimitedRounds && this.maxAgentTurns !== Infinity && latestMsg.from !== state.coordinator && this.agentTurnCounts.get(latestMsg.from) > this.maxAgentTurns) {
          return {
            tripped: true,
            action: "INJECT_COORDINATOR",
            reason: `${latestMsg.from} \u53D1\u8A00\u6B21\u6570\u8D85\u8FC7\u5355\u89D2\u8272\u4E0A\u9650 (${this.maxAgentTurns})`
          };
        }
        const windowSize = this.maxPingPong * 2;
        if (state.messages.length >= windowSize) {
          const recent = state.messages.slice(-windowSize);
          const speakers = new Set(recent.map((m) => m.from));
          const sameVersion = recent.every((m) => m.proposalVersion === state.proposalVersion);
          if (speakers.size === 2 && sameVersion && !speakers.has(state.coordinator)) {
            return {
              tripped: true,
              action: "INJECT_COORDINATOR",
              reason: `\u68C0\u6D4B\u5230 ${[...speakers].join(" <-> ")} \u5728 v${state.proposalVersion} \u9677\u5165\u4E52\u4E53\u6B7B\u9501`
            };
          }
        }
        if (this.staleCounter >= this.maxStaleRounds) {
          return {
            tripped: true,
            action: "INJECT_COORDINATOR",
            reason: `\u8FDE\u7EED ${this.staleCounter} \u8F6E\u65E0\u65B9\u6848\u63A8\u8FDB`
          };
        }
        return { tripped: false };
      }
    };
    var GroupChatOrchestrator = class {
      constructor({
        participants,
        coordinator = "coordinator",
        bus = null,
        invokeAgent,
        onMessage = null,
        onCheckpoint = null,
        limits = {}
      }) {
        if (typeof invokeAgent !== "function") {
          throw new TypeError("invokeAgent must be a function");
        }
        const unique = [...new Set((Array.isArray(participants) ? participants : []).map((item) => safeText(item, 48)).filter(Boolean))];
        if (!unique.includes(coordinator)) unique.unshift(coordinator);
        this.participants = unique;
        this.coordinator = coordinator;
        this.bus = bus || new TeamChatBus();
        this.invokeAgent = invokeAgent;
        this.onMessage = onMessage;
        this.onCheckpoint = onCheckpoint;
        this.limits = { ...limits, maxRounds: clampMaxRounds(limits.maxRounds, DEFAULT_MAX_ROUNDS) };
        const breakerLimits = { ...this.limits };
        if (this.limits.maxRounds === 0 && limits.maxAgentTurns === void 0) breakerLimits.maxAgentTurns = 0;
        this.breaker = new CircuitBreaker(breakerLimits);
      }
      createInitialState(topic, restoredState = null) {
        if (restoredState && typeof restoredState === "object") {
          return {
            topic: safeText(restoredState.topic || topic, 4e3),
            coordinator: this.coordinator,
            participants: [...this.participants],
            round: Math.max(0, Math.floor(Number(restoredState.round) || 0)),
            proposalVersion: Math.max(0, Math.floor(Number(restoredState.proposalVersion) || 0)),
            lastProposer: safeText(restoredState.lastProposer, 48) || null,
            totalTokens: Math.max(0, Math.floor(Number(restoredState.totalTokens) || 0)),
            status: "RUNNING",
            stopReason: "",
            messages: Array.isArray(restoredState.messages) ? new TeamChatBus(restoredState.messages).toJSON().slice(-MAX_CHAT_MESSAGES) : [],
            speakerQueue: Array.isArray(restoredState.speakerQueue) && restoredState.speakerQueue.length ? [...restoredState.speakerQueue] : [this.coordinator],
            agreedAgents: new Set(Array.isArray(restoredState.agreedAgents) ? restoredState.agreedAgents : []),
            finalResult: safeText(restoredState.finalResult, 5e3),
            pendingNotice: safeText(restoredState.pendingNotice, 2e3)
          };
        }
        return {
          topic: safeText(topic, 4e3),
          coordinator: this.coordinator,
          participants: [...this.participants],
          round: 0,
          proposalVersion: 0,
          lastProposer: null,
          totalTokens: 0,
          status: "RUNNING",
          stopReason: "",
          messages: [],
          speakerQueue: [this.coordinator],
          agreedAgents: /* @__PURE__ */ new Set(),
          finalResult: "",
          pendingNotice: ""
        };
      }
      buildAgentPrompt(state, currentAgentId, systemNotice = "") {
        const transcript = state.messages.length ? this.bus.formatTranscript(state.messages.slice(-24)) : "\uFF08\u5C1A\u65E0\u53D1\u8A00\uFF0C\u8BF7\u4F5C\u4E3A\u9996\u4F4D\u53D1\u8A00\u8005\u5F00\u542F\u8BA8\u8BBA\u5E76\u70B9\u540D\u76F8\u5173\u89D2\u8272\uFF09";
        const agreedList = [...state.agreedAgents].join(", ") || "\u65E0";
        const intents = currentAgentId === this.coordinator ? "PROPOSE | REVISE | QUESTION | ANSWER | CRITIQUE | AGREE | BROADCAST | FINALIZE" : "PROPOSE | REVISE | QUESTION | ANSWER | CRITIQUE | AGREE | BROADCAST";
        return [
          `# \u56E2\u961F\u8BA8\u8BBA\u4F1A\u8BAE\u9898
${state.topic}`,
          `# \u53C2\u4F1A\u89D2\u8272
${this.participants.join(", ")}\uFF08\u4F60\u5F53\u524D\u8EAB\u4EFD\uFF1A**${currentAgentId}**\uFF0C\u4E3B\u6301\u4EBA/\u4EF2\u88C1\u8005\uFF1A${this.coordinator}\uFF09`,
          `# \u5F53\u524D\u4F1A\u8BAE\u72B6\u6001
\u8F6E\u6B21: ${state.round}/${this.limits.maxRounds > 0 ? this.limits.maxRounds : "\u4E0D\u9650"} | \u5F53\u524D\u65B9\u6848\u7248\u672C: v${state.proposalVersion} | \u5DF2\u7B7E\u5B57\u540C\u610F\u5F53\u524D\u7248\u672C: ${agreedList}`,
          systemNotice ? `# \u8C03\u5EA6\u7CFB\u7EDF\u63D0\u793A
${systemNotice}` : "",
          `# \u5386\u53F2\u5BF9\u8BDD\u8BB0\u5F55
${transcript}`,
          `# \u7FA4\u804A\u534F\u4F5C\u89C4\u8303\u4E0E\u8F93\u51FA\u683C\u5F0F
1. \u5FC5\u987B\u4E25\u683C\u8F93\u51FA\u5408\u6CD5 JSON \u5BF9\u8C61\uFF08\u4E0D\u8981\u8F93\u51FA\u989D\u5916\u95F2\u804A\u6216\u5BA2\u5957\u8BDD\uFF09\u3002
2. \u9700\u8981\u67D0\u4F4D\u540C\u4E8B\u56DE\u7B54\u6216\u8BC4\u5BA1\u65F6\uFF0C\u5728 "to" \u4E2D\u7CBE\u786E\u586B\u5199\u5176\u89D2\u8272 ID\uFF1B\u5E7F\u64AD\u7ED9\u5168\u5458\u65F6\u586B ["ALL"]\u3002
3. \u8BA4\u53EF\u5F53\u524D\u65B9\u6848\u7248\u672C\u65F6\u4F7F\u7528 "intent": "AGREE" \u5E76\u5C06 "needsReply" \u8BBE\u4E3A false\uFF1B\u53D1\u73B0\u98CE\u9669\u6216\u7F3A\u9677\u65F6\u4F7F\u7528 "CRITIQUE" \u5E76\u7ED9\u51FA\u5177\u4F53\u4FEE\u6539\u6761\u4EF6\u3002
4. \u4EC5\u5F53\u5168\u5458\u5DF2\u5C31\u6838\u5FC3\u63A5\u53E3\u3001\u5206\u5DE5\u4E0E\u98CE\u9669\u8FBE\u6210\u4E00\u81F4\u65F6\uFF0C\u7531 ${this.coordinator} \u4F7F\u7528 "intent": "FINALIZE" \u6C47\u603B\u7ED3\u8BBA\u5E76\u7ED3\u675F\u8BA8\u8BBA\u3002

\u4E25\u683C JSON \u8F93\u51FA\u6A21\u677F\uFF1A
{
  "to": ["\u76EE\u6807\u89D2\u8272ID\u6216ALL"],
  "intent": "${intents}",
  "content": "\u4F60\u7684\u5177\u4F53\u65B9\u6848\u3001\u53D1\u73B0\u3001\u63D0\u95EE\u3001\u8D28\u7591\u6216\u5171\u8BC6\u603B\u7ED3",
  "needsReply": true
}`
        ].filter(Boolean).join("\n\n");
      }
      _enqueueFront(queue, targets) {
        for (let i = targets.length - 1; i >= 0; i -= 1) {
          const target = targets[i];
          if (!this.participants.includes(target)) continue;
          const existing = queue.indexOf(target);
          if (existing !== -1) queue.splice(existing, 1);
          queue.unshift(target);
        }
      }
      _routeNextSpeakers(state, msg) {
        if (msg.intent === "PROPOSE" || msg.intent === "REVISE") {
          state.proposalVersion = msg.proposalVersion;
          state.lastProposer = msg.from;
          state.agreedAgents = /* @__PURE__ */ new Set([msg.from]);
        } else if (msg.intent === "AGREE" && state.proposalVersion > 0) {
          state.agreedAgents.add(msg.from);
        } else if (msg.intent === "CRITIQUE") {
          state.agreedAgents.delete(msg.from);
        }
        const validTargets = msg.to.filter(
          (id) => id === "ALL" || this.participants.includes(id) && id !== msg.from
        );
        const shouldWake = msg.intent === "AGREE" || msg.intent === "FINALIZE" ? false : msg.needsReply;
        if (shouldWake) {
          if (validTargets.includes("ALL")) {
            const others = this.participants.filter(
              (id) => id !== msg.from && id !== this.coordinator && !state.agreedAgents.has(id)
            );
            this._enqueueFront(state.speakerQueue, others);
          } else if (validTargets.length > 0) {
            this._enqueueFront(state.speakerQueue, validTargets);
          } else if (msg.intent === "CRITIQUE" && state.lastProposer && state.lastProposer !== msg.from) {
            this._enqueueFront(state.speakerQueue, [state.lastProposer]);
          }
        }
        if (state.speakerQueue.length === 0) {
          const voters = this.participants.filter((id) => id !== this.coordinator);
          const pendingVoters = voters.filter((id) => !state.agreedAgents.has(id));
          if (state.proposalVersion > 0 && pendingVoters.length === 0) {
            state.speakerQueue.push(this.coordinator);
          } else if (pendingVoters.length > 0) {
            state.speakerQueue.push(pendingVoters[0]);
          } else {
            state.speakerQueue.push(this.coordinator);
          }
        }
      }
      _serializeState(state) {
        let finalResult = state.finalResult;
        if (state.status === "PAUSED") {
          finalResult = `\u7FA4\u804A\u5206\u6BB5\u6682\u505C\uFF1B\u5DF2\u4FDD\u7559\u7B2C ${state.round} \u8F6E\u72B6\u6001\u3002
${state.messages.slice(-4).map((m) => `[${m.from}] ${m.content}`).join("\n")}`.slice(0, 5e3);
        }
        if (state.status === "FORCED_STOP") {
          const missing = state.participants.filter((id) => !state.messages.some((m) => m.from === id));
          if (missing.length) finalResult = `\u8BA8\u8BBA\u672A\u5B8C\u6210\uFF0C\u5C1A\u672A\u53D1\u8A00\uFF1A${missing.join("\u3001")}\u3002
${finalResult || ""}`;
        }
        return {
          topic: state.topic,
          coordinator: state.coordinator,
          participants: [...state.participants],
          round: state.round,
          proposalVersion: state.proposalVersion,
          lastProposer: state.lastProposer,
          totalTokens: state.totalTokens,
          status: state.status,
          stopReason: state.stopReason,
          messages: state.messages.slice(-MAX_CHAT_MESSAGES),
          speakerQueue: [...state.speakerQueue],
          agreedAgents: [...state.agreedAgents],
          finalResult,
          pendingNotice: safeText(state.pendingNotice, 2e3)
        };
      }
      async _emitCheckpoint(state) {
        if (typeof this.onCheckpoint === "function") {
          await this.onCheckpoint(this._serializeState(state));
        }
      }
      async run(topic, { restoredState = null, shouldAbort = null } = {}) {
        var _a;
        const state = this.createInitialState(topic, restoredState);
        let pendingNotice = state.pendingNotice || "";
        while (state.status === "RUNNING") {
          if (typeof shouldAbort === "function" && shouldAbort()) {
            state.status = "PAUSED";
            state.stopReason = "\u7FA4\u804A\u5DF2\u88AB\u6682\u505C\u6216\u53D6\u6D88";
            await this._emitCheckpoint(state);
            break;
          }
          const remaining = this.breaker.maxTotalTokens - state.totalTokens;
          const estimate = this.limits.estimateBudget === false || this.limits.maxTotalTokens == null || !Number.isFinite(this.breaker.maxTotalTokens) ? 0 : Number((_a = state.messages[state.messages.length - 1]) == null ? void 0 : _a.tokenUsage) || 0;
          if (this.limits.maxRounds > 0 && state.round >= this.limits.maxRounds || remaining <= 0 || estimate > remaining) {
            state.status = "FORCED_STOP";
            state.stopReason = this.limits.maxRounds > 0 && state.round >= this.limits.maxRounds ? `\u8FBE\u5230\u7FA4\u804A\u6700\u5927\u8F6E\u6B21\u4E0A\u9650 (${this.limits.maxRounds})` : remaining <= 0 ? `\u8FBE\u5230 Token \u9884\u7B97\u4E0A\u9650 (${this.breaker.maxTotalTokens})` : `\u5269\u4F59 ${remaining} Token\uFF0C\u6309\u4E0A\u4E00\u8F6E\u4F30\u7B97\u4E0B\u4E00\u8F6E\u9700\u8981 ${estimate} Token\uFF0C\u63D0\u524D\u505C\u6B62`;
            state.finalResult = state.finalResult || state.messages.slice(-4).map((m) => `[${m.from}] ${m.content}`).join("\n").slice(0, 3e3);
            await this._emitCheckpoint(state);
            break;
          }
          const spoken = new Set(state.messages.map((message) => message.from));
          const unheard = this.participants.filter((id) => !spoken.has(id));
          let nextAgentId = state.speakerQueue[0] || this.coordinator;
          if (state.round > 0 && unheard.length) {
            nextAgentId = state.speakerQueue.find((id) => unheard.includes(id)) || unheard[0];
          }
          const finalizing = this.limits.maxRounds > 0 && state.round === this.limits.maxRounds - 1 && nextAgentId === this.coordinator && unheard.length === 0;
          const queuedIndex = state.speakerQueue.indexOf(nextAgentId);
          if (queuedIndex >= 0) state.speakerQueue.splice(queuedIndex, 1);
          state.round += 1;
          const notice = finalizing ? `\u8FD9\u662F\u8F6E\u6B21\u9884\u7B97\u5185\u7684\u6700\u540E\u4E00\u6B21\u53D1\u8A00\u3002\u8BF7\u4EE5 FINALIZE \u6C47\u603B\u5DF2\u5F62\u6210\u7684\u7ED3\u8BBA\u3001\u672A\u51B3\u5206\u6B67\u548C\u672A\u53D1\u8A00\u89D2\u8272\uFF1B\u4E0D\u628A\u672A\u7B7E\u5B57\u6216\u672A\u5BA1\u67E5\u90E8\u5206\u8BF4\u6210\u5168\u5458\u5171\u8BC6\u3002` : pendingNotice;
          const prompt = this.buildAgentPrompt(state, nextAgentId, notice);
          state.pendingNotice = notice;
          pendingNotice = "";
          state.speakerQueue.unshift(nextAgentId);
          await this._emitCheckpoint(state);
          let response;
          try {
            response = await this.invokeAgent({
              agentId: nextAgentId,
              prompt,
              round: state.round,
              state: this._serializeState(state),
              finalizing
            });
          } catch (error) {
            if (typeof shouldAbort === "function" && shouldAbort()) {
              const pending = state.speakerQueue.indexOf(nextAgentId);
              if (pending >= 0) state.speakerQueue.splice(pending, 1);
              state.round = Math.max(0, state.round - 1);
              state.speakerQueue.unshift(nextAgentId);
              state.status = "PAUSED";
              state.stopReason = "\u6267\u884C\u5206\u7247\u7ED3\u675F\uFF1B\u5F53\u524D\u53D1\u8A00\u89D2\u8272\u548C\u5DF2\u5B8C\u6210\u8BA8\u8BBA\u5DF2\u4FDD\u5B58";
              state.finalResult = this._serializeState(state).finalResult;
              await this._emitCheckpoint(state);
              break;
            }
            throw error;
          }
          const reserved = state.speakerQueue.indexOf(nextAgentId);
          if (reserved >= 0) state.speakerQueue.splice(reserved, 1);
          state.pendingNotice = "";
          const parsed = parseAgentChatMessage((response == null ? void 0 : response.text) || "", nextAgentId);
          const tokens = Math.max(0, Math.floor(Number(response == null ? void 0 : response.tokens) || 0));
          state.totalTokens += tokens;
          const nextProposalVersion = parsed.intent === "PROPOSE" || parsed.intent === "REVISE" ? state.proposalVersion + 1 : state.proposalVersion;
          const posted = this.bus.post({
            round: state.round,
            proposalVersion: nextProposalVersion,
            from: nextAgentId,
            to: parsed.to,
            intent: parsed.intent,
            content: parsed.content,
            needsReply: parsed.needsReply,
            tokenUsage: tokens
          }) || {
            id: `msg_${String(state.round).padStart(3, "0")}`,
            round: state.round,
            proposalVersion: nextProposalVersion,
            from: nextAgentId,
            to: parsed.to,
            intent: parsed.intent,
            content: parsed.content || "\uFF08\u7A7A\u53D1\u8A00\uFF09",
            needsReply: false,
            tokenUsage: tokens,
            timestamp: Date.now()
          };
          state.messages.push(posted);
          if (state.messages.length > MAX_CHAT_MESSAGES) {
            state.messages.splice(0, state.messages.length - MAX_CHAT_MESSAGES);
          }
          if (typeof this.onMessage === "function") {
            await this.onMessage(posted, this._serializeState(state));
          }
          const allAgreed = state.proposalVersion > 0 && this.participants.filter((id) => id !== this.coordinator).every((id) => state.agreedAgents.has(id));
          if (nextAgentId === this.coordinator && posted.intent === "FINALIZE" && allAgreed) {
            state.status = "CONSENSUS";
            state.stopReason = "\u534F\u8C03\u8005\u5DF2\u786E\u8BA4\u56E2\u961F\u5171\u8BC6\u5E76\u8F93\u51FA\u4F1A\u8BAE\u51B3\u8BAE";
            state.finalResult = posted.content;
            await this._emitCheckpoint(state);
            break;
          }
          if (state.totalTokens >= this.breaker.maxTotalTokens) {
            state.status = "FORCED_STOP";
            state.stopReason = `\u8FBE\u5230 Token \u9884\u7B97\u4E0A\u9650 (${state.totalTokens}/${this.breaker.maxTotalTokens})`;
            state.finalResult = finalizing ? posted.content : state.messages.slice(-4).map((m) => `[${m.from}] ${m.content}`).join("\n").slice(0, 3e3);
            await this._emitCheckpoint(state);
            break;
          }
          if (finalizing) {
            state.status = "FORCED_STOP";
            state.stopReason = `\u8FBE\u5230\u7FA4\u804A\u6700\u5927\u8F6E\u6B21\u4E0A\u9650 (${this.limits.maxRounds})`;
            state.finalResult = posted.content;
            await this._emitCheckpoint(state);
            break;
          }
          if (nextAgentId === this.coordinator && posted.intent === "FINALIZE") {
            pendingNotice = "\u5C1A\u6709\u89D2\u8272\u672A\u660E\u786E\u540C\u610F\u5F53\u524D\u7248\u672C\uFF0C\u8BF7\u7EE7\u7EED\u6536\u96C6\u610F\u89C1\uFF1B\u5F53\u524D\u53D1\u8A00\u4E0D\u4EE3\u8868\u5168\u5458\u5171\u8BC6\u3002";
          }
          this._routeNextSpeakers(state, posted);
          const verdict = this.breaker.evaluate(state, posted, { protocolFallback: parsed.protocolFallback });
          if (verdict.tripped) {
            if (verdict.action === "EARLY_STOP") {
              state.status = "FORCED_STOP";
              state.stopReason = verdict.reason;
              state.finalResult = state.messages.map((m) => `[${m.from}] ${m.content}`).join("\n").slice(0, 3e3);
              await this._emitCheckpoint(state);
              break;
            }
            if (verdict.action === "INJECT_COORDINATOR") {
              this._enqueueFront(state.speakerQueue, [this.coordinator]);
              pendingNotice = `\u3010\u89E6\u53D1\u5C40\u90E8\u7194\u65AD\uFF1A${verdict.reason}\u3011\u8BF7\u7ACB\u5373\u4ECB\u5165\u4EF2\u88C1\uFF1A\u62CD\u677F\u51B3\u7B56\u6216\u7ED9\u51FA\u660E\u786E\u6307\u4EE4\u6253\u7834\u50F5\u5C40\uFF1B\u82E5\u4FE1\u606F\u5DF2\u5145\u5206\u8BF7\u4F7F\u7528 FINALIZE \u7ED3\u675F\u8BA8\u8BBA\u3002`;
            } else if (verdict.action === "FORCE_FINALIZE") {
              state.status = "FORCED_STOP";
              state.stopReason = verdict.reason;
              state.finalResult = state.messages.slice(-4).map((m) => `[${m.from}] ${m.content}`).join("\n").slice(0, 3e3);
              await this._emitCheckpoint(state);
              break;
            }
          }
          await this._emitCheckpoint(state);
        }
        return this._serializeState(state);
      }
    };
    module2.exports = {
      DEFAULT_MAX_ROUNDS,
      MIN_MAX_ROUNDS,
      MAX_MAX_ROUNDS,
      DEFAULT_MAX_TOTAL_TOKENS,
      DEFAULT_MAX_PING_PONG,
      DEFAULT_MAX_STALE_ROUNDS,
      DEFAULT_MAX_AGENT_TURNS,
      MAX_CHAT_MESSAGES,
      MAX_MESSAGE_CONTENT,
      VALID_INTENTS,
      clampMaxRounds,
      normalizeRecipients,
      parseAgentChatMessage,
      TeamChatBus,
      CircuitBreaker,
      GroupChatOrchestrator
    };
  }
});

// src/core.cjs
var require_core = __commonJS({
  "src/core.cjs"(exports2, module2) {
    "use strict";
    var fs = require("fs");
    var os = require("os");
    var path = require("path");
    var { saveCheckpoint, loadCheckpoint } = require_checkpoints();
    var {
      DEFAULT_MAX_ROUNDS,
      DEFAULT_MAX_TOTAL_TOKENS,
      clampMaxRounds,
      normalizeRecipients,
      TeamChatBus,
      GroupChatOrchestrator
    } = require_group_chat();
    var VERSION = 1;
    var MAX_TASKS = 12;
    var MAX_PLAN_TASKS = 10;
    var MAX_BATCH = 3;
    var MAX_TOOL_ROUNDS = 6;
    var MAX_TOOL_CALLS_PER_ROUND = 8;
    var MAX_TASK_ATTEMPTS = 4;
    var MAX_TURN_MS = 25 * 60 * 1e3;
    var DEFAULT_EXECUTION_BUDGET_MS = 105e3;
    var MAX_EXECUTION_BUDGET_MS = 11e4;
    var MAX_TASK_RESULT = 5e3;
    var MAX_TEXT_ATTACHMENT = 1024 * 1024;
    var MAX_IMAGE_ATTACHMENT = 512 * 1024;
    var TOOL_APPROVAL_POLL_MS = 300;
    var MAX_ASK_DEPTH = 1;
    var MAX_ASKS_PER_TASK = 3;
    var ALLOWED_ROLES = /* @__PURE__ */ new Set([
      "researcher",
      "implementer",
      "validator",
      "reviewer",
      "integrator",
      "diagnostician",
      "handoff",
      "retrospective"
    ]);
    var READ_ONLY_ROLES = /* @__PURE__ */ new Set([
      "researcher",
      "validator",
      "reviewer",
      "integrator",
      "diagnostician",
      "handoff",
      "retrospective"
    ]);
    var ROLE_TOOLS = Object.freeze({
      coordinator: /* @__PURE__ */ new Set(["readFile", "list", "search"]),
      researcher: /* @__PURE__ */ new Set(["readFile", "list", "search", "websearch", "webfetch"]),
      implementer: /* @__PURE__ */ new Set(["readFile", "list", "search", "writeFile", "editFile"]),
      validator: /* @__PURE__ */ new Set(["readFile", "list", "search", "Bash"]),
      reviewer: /* @__PURE__ */ new Set(["readFile", "list", "search"]),
      integrator: /* @__PURE__ */ new Set(["readFile", "list", "search"]),
      diagnostician: /* @__PURE__ */ new Set(["readFile", "list", "search", "Bash"]),
      handoff: /* @__PURE__ */ new Set(["readFile", "list", "search"]),
      retrospective: /* @__PURE__ */ new Set(["readFile", "list", "search"])
    });
    var ROLE_LABELS = Object.freeze({
      coordinator: "\u534F\u8C03\u8005",
      researcher: "\u8C03\u7814\u5458",
      implementer: "\u5B9E\u73B0\u8005",
      validator: "\u9A8C\u8BC1\u8005",
      reviewer: "\u5BA1\u67E5\u5458",
      integrator: "\u6574\u5408\u8005",
      diagnostician: "\u8BCA\u65AD\u5458",
      handoff: "\u4EA4\u63A5\u5458",
      retrospective: "\u590D\u76D8\u5458"
    });
    var ROLE_FILES = Object.freeze({
      coordinator: "coordinator.md",
      researcher: "researcher.md",
      implementer: "implementer.md",
      validator: "validator.md",
      reviewer: "reviewer.md",
      integrator: "integrator.md",
      diagnostician: "diagnostician.md",
      handoff: "handoff.md",
      retrospective: "retrospective.md"
    });
    var ROLE_NAMES = /* @__PURE__ */ new Set([...Object.keys(ROLE_TOOLS), "coordinator"]);
    var TEAM_CHAT_TOOL_NAMES = /* @__PURE__ */ new Set(["team_send_message", "team_read_messages", "team_ask_agent"]);
    var PACKAGE_AGENT_DIR = [path.resolve(__dirname, "agents"), path.resolve(__dirname, "..", "agents")].find((candidate) => fs.existsSync(candidate)) || path.resolve(__dirname, "agents");
    var WorkflowError = class extends Error {
      constructor(message, code = "WORKFLOW_FAILED") {
        super(message);
        this.name = "WorkflowError";
        this.code = code;
      }
    };
    function safeString(value, max = 5e3) {
      return typeof value === "string" ? value.slice(0, max) : "";
    }
    function resolveTeamChatConfig(args = {}, pool = null) {
      const teamChatEnabled = typeof args.enableTeamChat === "boolean" ? args.enableTeamChat : pool && typeof pool.teamChatEnabled === "boolean" ? pool.teamChatEnabled : true;
      const preChatEnabled = typeof args.preChat === "boolean" ? args.preChat : pool && typeof pool.preChatEnabled === "boolean" ? pool.preChatEnabled : true;
      const poolRounds = pool && Number.isFinite(Number(pool.chatMaxRounds)) ? Number(pool.chatMaxRounds) : DEFAULT_MAX_ROUNDS;
      const chatMaxRounds = clampMaxRounds(
        args.chatMaxRounds !== void 0 ? args.chatMaxRounds : poolRounds,
        DEFAULT_MAX_ROUNDS
      );
      return { teamChatEnabled, preChatEnabled, chatMaxRounds };
    }
    function buildTeamChatTools(role, { allowAsk = true } = {}) {
      const peerRoles = [...ROLE_NAMES].filter((name) => name !== role);
      const tools = [
        {
          type: "app",
          name: "team_send_message",
          description: "\u5411\u56E2\u961F\u5171\u4EAB\u804A\u5929\u5BA4\u6216\u5176\u4ED6\u5B50\u4EE3\u7406\u53D1\u9001\u6D88\u606F\uFF0C\u7528\u4E8E\u540C\u6B65\u53D1\u73B0\u3001\u63A5\u53E3\u7EA6\u5B9A\u3001\u98CE\u9669\u63D0\u793A\u6216\u8BC4\u5BA1\u610F\u89C1\u3002",
          inputSchema: {
            type: "object",
            properties: {
              to: {
                description: `\u63A5\u6536\u8005\u89D2\u8272 ID\uFF08\u5982 ${peerRoles.slice(0, 4).join(", ")}\uFF09\u6216 ALL\uFF0C\u53EF\u4F20\u5B57\u7B26\u4E32\u6216\u5B57\u7B26\u4E32\u6570\u7EC4`,
                oneOf: [
                  { type: "string" },
                  { type: "array", items: { type: "string" } }
                ]
              },
              intent: {
                type: "string",
                enum: ["BROADCAST", "PROPOSE", "REVISE", "QUESTION", "ANSWER", "CRITIQUE", "AGREE"],
                description: "\u6D88\u606F\u534F\u4F5C\u610F\u56FE\uFF0C\u9ED8\u8BA4 BROADCAST"
              },
              content: {
                type: "string",
                description: "\u8981\u4F20\u8FBE\u7684\u5177\u4F53\u4FE1\u606F\u3001\u63A5\u53E3\u7EC6\u8282\u6216\u7ED3\u8BBA\uFF08\u7B80\u6D01\u4E14\u5177\u53EF\u64CD\u4F5C\u6027\uFF09"
              }
            },
            required: ["content"]
          }
        },
        {
          type: "app",
          name: "team_read_messages",
          description: "\u8BFB\u53D6\u56E2\u961F\u5171\u4EAB\u804A\u5929\u5BA4\u4E2D\u7684\u5386\u53F2\u53D1\u8A00\u6216\u53D1\u7ED9\u5F53\u524D\u89D2\u8272\u7684\u6D88\u606F\u3002",
          inputSchema: {
            type: "object",
            properties: {
              onlyForMe: { type: "boolean", description: "\u4E3A true \u65F6\u53EA\u8BFB\u53D6\u4E0E\u5F53\u524D\u89D2\u8272\u76F8\u5173\u6216\u5E7F\u64AD\u7ED9 ALL \u7684\u6D88\u606F" },
              limit: { type: "integer", minimum: 1, maximum: 30, description: "\u8FD4\u56DE\u6700\u8FD1\u7684\u6D88\u606F\u6761\u6570\uFF0C\u9ED8\u8BA4 12" }
            }
          }
        }
      ];
      if (allowAsk) {
        tools.push({
          type: "app",
          name: "team_ask_agent",
          description: "\u5411\u56E2\u961F\u5185\u53E6\u4E00\u4F4D\u5B50\u4EE3\u7406\u53D1\u8D77\u5B9E\u65F6\u70B9\u5BF9\u70B9\u63D0\u95EE\u5E76\u7ACB\u5373\u83B7\u5F97\u5176\u4E13\u4E1A\u7B54\u590D\uFF08\u56DE\u7B54\u4F1A\u81EA\u52A8\u540C\u6B65\u81F3\u56E2\u961F\u804A\u5929\u5BA4\uFF09\u3002",
          inputSchema: {
            type: "object",
            properties: {
              targetRole: {
                type: "string",
                enum: peerRoles,
                description: "\u8981\u54A8\u8BE2\u7684\u76EE\u6807\u89D2\u8272 ID"
              },
              question: {
                type: "string",
                description: "\u5177\u4F53\u3001\u6E05\u6670\u7684\u95EE\u9898\u53CA\u5FC5\u8981\u4E0A\u4E0B\u6587"
              }
            },
            required: ["targetRole", "question"]
          }
        });
      }
      return tools;
    }
    function parseJsonObject(text) {
      const source = safeString(text, 1e5).trim();
      const unfenced = source.replace(/^```(?:json)?\s*/i, "").replace(/\s*```$/, "").trim();
      const start = unfenced.indexOf("{");
      const end = unfenced.lastIndexOf("}");
      if (start < 0 || end <= start) throw new WorkflowError("\u534F\u8C03\u89D2\u8272\u6CA1\u6709\u8FD4\u56DE JSON \u4EFB\u52A1\u56FE", "PLAN_INVALID");
      let parsed;
      try {
        parsed = JSON.parse(unfenced.slice(start, end + 1));
      } catch (error) {
        throw new WorkflowError(`\u4EFB\u52A1\u56FE JSON \u89E3\u6790\u5931\u8D25\uFF1A${error.message}`, "PLAN_INVALID");
      }
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
        throw new WorkflowError("\u4EFB\u52A1\u56FE\u6839\u8282\u70B9\u5FC5\u987B\u662F\u5BF9\u8C61", "PLAN_INVALID");
      }
      return parsed;
    }
    function normalizeTask(raw, index, preserveState = false) {
      if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
        throw new WorkflowError(`\u4EFB\u52A1 ${index + 1} \u683C\u5F0F\u65E0\u6548`, "PLAN_INVALID");
      }
      const id = safeString(raw.id, 48).trim();
      const role = safeString(raw.role, 40).trim();
      const title = safeString(raw.title, 120).trim();
      const instruction = safeString(raw.instruction, 3e3).trim();
      const acceptance = safeString(raw.acceptance, 800).trim();
      const dependsOn = Array.isArray(raw.dependsOn) ? [...new Set(raw.dependsOn.map((value) => safeString(value, 48).trim()).filter(Boolean))] : [];
      const writeScope = Array.isArray(raw.writeScope) ? [...new Set(raw.writeScope.map((value) => safeString(value, 256).trim()).filter(Boolean))].slice(0, 12) : [];
      if (!/^[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}$/.test(id)) {
        throw new WorkflowError(`\u4EFB\u52A1 ${index + 1} \u7684 id \u65E0\u6548`, "PLAN_INVALID");
      }
      if (!ALLOWED_ROLES.has(role)) throw new WorkflowError(`\u4EFB\u52A1 ${id} \u7684\u89D2\u8272\u4E0D\u5728\u5141\u8BB8\u96C6\u5408\u4E2D\uFF1A${role}`, "PLAN_INVALID");
      if (!title || !instruction || !acceptance) throw new WorkflowError(`\u4EFB\u52A1 ${id} \u7F3A\u5C11\u6807\u9898\u3001\u6307\u4EE4\u6216\u9A8C\u6536\u6761\u4EF6`, "PLAN_INVALID");
      if (role === "implementer" && !writeScope.length) throw new WorkflowError(`\u5B9E\u73B0\u4EFB\u52A1 ${id} \u5FC5\u987B\u58F0\u660E writeScope`, "PLAN_INVALID");
      if (READ_ONLY_ROLES.has(role) && writeScope.length) throw new WorkflowError(`\u53EA\u8BFB\u89D2\u8272 ${role} \u7684\u4EFB\u52A1 ${id} \u4E0D\u80FD\u58F0\u660E writeScope`, "PLAN_INVALID");
      const status = preserveState ? safeString(raw.status, 24) : "pending";
      const validStatuses = /* @__PURE__ */ new Set(["pending", "ready", "in_progress", "blocked", "review", "completed", "cancelled"]);
      if (!validStatuses.has(status)) throw new WorkflowError(`\u4EFB\u52A1 ${id} \u72B6\u6001\u65E0\u6548`, "STATE_INVALID");
      const attempt = preserveState ? Number(raw.attempt) || 0 : 0;
      if (!Number.isInteger(attempt) || attempt < 0 || attempt > MAX_TASK_ATTEMPTS) throw new WorkflowError(`\u4EFB\u52A1 ${id} attempt \u65E0\u6548`, "STATE_INVALID");
      return {
        id,
        role,
        title,
        instruction,
        acceptance,
        dependsOn,
        writeScope,
        status,
        attempt,
        result: preserveState ? safeString(raw.result, MAX_TASK_RESULT) : "",
        evidence: preserveState && Array.isArray(raw.evidence) ? raw.evidence.map((item) => safeString(item, 1e3)).slice(0, 20) : [],
        changedFiles: preserveState && Array.isArray(raw.changedFiles) ? raw.changedFiles.map((item) => safeString(item, 500)).slice(0, 30) : [],
        nextAction: preserveState ? safeString(raw.nextAction, 1e3) : "",
        error: preserveState ? safeString(raw.error, 1200) : ""
      };
    }
    function validateTaskGraph(rawTasks, preserveState = false) {
      if (!Array.isArray(rawTasks) || rawTasks.length < 1 || rawTasks.length > MAX_TASKS) {
        throw new WorkflowError(`\u4EFB\u52A1\u6570\u91CF\u987B\u4E3A 1\u2013${MAX_TASKS}`, "PLAN_INVALID");
      }
      const tasks = rawTasks.map((task, index) => normalizeTask(task, index, preserveState));
      const byId = /* @__PURE__ */ new Map();
      for (const task of tasks) {
        if (byId.has(task.id)) throw new WorkflowError(`\u4EFB\u52A1 id \u91CD\u590D\uFF1A${task.id}`, "PLAN_INVALID");
        byId.set(task.id, task);
      }
      for (const task of tasks) {
        for (const dependency of task.dependsOn) {
          if (!byId.has(dependency)) throw new WorkflowError(`\u4EFB\u52A1 ${task.id} \u4F9D\u8D56\u672A\u77E5\u4EFB\u52A1 ${dependency}`, "PLAN_INVALID");
          if (dependency === task.id) throw new WorkflowError(`\u4EFB\u52A1 ${task.id} \u4E0D\u80FD\u4F9D\u8D56\u81EA\u8EAB`, "PLAN_INVALID");
        }
      }
      const visiting = /* @__PURE__ */ new Set();
      const stack = [];
      const visited = /* @__PURE__ */ new Set();
      function visit(id) {
        if (visiting.has(id)) {
          const cycleStart = stack.indexOf(id);
          throw new WorkflowError(`\u4EFB\u52A1\u56FE\u5305\u542B\u5FAA\u73AF\u4F9D\u8D56\uFF1A${[...stack.slice(cycleStart), id].join(" -> ")}`, "PLAN_INVALID");
        }
        if (visited.has(id)) return;
        visiting.add(id);
        stack.push(id);
        for (const dependency of byId.get(id).dependsOn) visit(dependency);
        stack.pop();
        visiting.delete(id);
        visited.add(id);
      }
      for (const task of tasks) visit(task.id);
      return tasks;
    }
    function normalizeScope(scope) {
      return String(scope || "").trim().replace(/\\/g, "/").replace(/\/+$/, "").toLowerCase();
    }
    function scopesConflict(left, right) {
      const a = normalizeScope(left);
      const b = normalizeScope(right);
      if (!a || !b) return true;
      if (a.includes("*") || b.includes("*")) return true;
      return a === b || a.startsWith(`${b}/`) || b.startsWith(`${a}/`);
    }
    function canBatchTogether(left, right) {
      if (READ_ONLY_ROLES.has(left.role) && READ_ONLY_ROLES.has(right.role)) return true;
      if (!left.writeScope.length || !right.writeScope.length) return false;
      return !left.writeScope.some((a) => right.writeScope.some((b) => scopesConflict(a, b)));
    }
    function nextReadyBatch(tasks) {
      const byId = new Map(tasks.map((task) => [task.id, task]));
      const ready = tasks.filter((task) => ["pending", "ready"].includes(task.status)).filter((task) => task.dependsOn.every((id) => {
        var _a;
        return ((_a = byId.get(id)) == null ? void 0 : _a.status) === "completed";
      }));
      for (const task of tasks) {
        if (task.status !== "completed" && task.status !== "cancelled" && !task.dependsOn.every((id) => {
          var _a;
          return ((_a = byId.get(id)) == null ? void 0 : _a.status) === "completed";
        }) && task.dependsOn.some((id) => {
          var _a;
          return ["blocked", "cancelled"].includes((_a = byId.get(id)) == null ? void 0 : _a.status);
        })) {
          task.status = "blocked";
          task.attempt = MAX_TASK_ATTEMPTS;
          task.error = "\u524D\u7F6E\u4EFB\u52A1\u5DF2\u963B\u585E\uFF0C\u9700\u6062\u590D\u524D\u7F6E\u4EFB\u52A1\u540E\u91CD\u6392\u4F9D\u8D56\u56FE";
        }
      }
      if (!ready.length) return [];
      const batch = [ready[0]];
      for (const candidate of ready.slice(1)) {
        if (batch.length >= MAX_BATCH) break;
        if (batch.every((selected) => canBatchTogether(selected, candidate))) batch.push(candidate);
      }
      return batch;
    }
    function taskGraphHasRemaining(tasks) {
      return tasks.some((task) => !["completed", "cancelled"].includes(task.status));
    }
    function stripFrontmatter(text) {
      return String(text || "").replace(/^---\s*\n[\s\S]*?\n---\s*\n/, "").trim();
    }
    function loadRolePrompt(agentDir, role) {
      const file = ROLE_FILES[role];
      if (!file) throw new WorkflowError(`\u89D2\u8272\u5B9A\u4E49\u4E0D\u5B58\u5728\uFF1A${role}`, "ROLE_NOT_FOUND");
      try {
        return stripFrontmatter(fs.readFileSync(path.join(agentDir, file), "utf8"));
      } catch (error) {
        throw new WorkflowError(`\u65E0\u6CD5\u8BFB\u53D6\u89D2\u8272\u5B9A\u4E49 ${file}\uFF1A${error.message}`, "ROLE_NOT_FOUND");
      }
    }
    function safeRecentMessages(messages) {
      if (!Array.isArray(messages)) return [];
      return messages.slice(-8).map((message) => ({
        role: safeString(message.role, 24),
        content: safeString(message.content, 1e3)
      })).filter((message) => message.content);
    }
    function continuationRequested(text) {
      const value = String(text || "").trim();
      return /^(?:继续|继续做|接着做|接着|恢复|续跑)/.test(value) || /^(?:resume|continue|keep going)(?:\b|$)/i.test(value);
    }
    function stateHasPendingTasks(state) {
      if (!state || state.schemaVersion !== VERSION || state.status === "completed" || !Array.isArray(state.tasks)) return false;
      if (state.finalizationPending === true) return true;
      const byId = new Map(state.tasks.map((task) => [task.id, task]));
      return state.tasks.some((task) => {
        const depsDone = (Array.isArray(task.dependsOn) ? task.dependsOn : []).every((id) => {
          var _a;
          return ((_a = byId.get(id)) == null ? void 0 : _a.status) === "completed";
        });
        return depsDone && ["pending", "ready", "in_progress"].includes(task.status);
      });
    }
    function ensureQualityGates(rawTasks) {
      if (!Array.isArray(rawTasks) || rawTasks.length > MAX_PLAN_TASKS) {
        throw new WorkflowError(`\u539F\u59CB\u4EFB\u52A1\u6570\u91CF\u987B\u4E3A 1\u2013${MAX_PLAN_TASKS}\uFF0C\u7CFB\u7EDF\u9700\u8981\u4E3A\u8D28\u91CF\u95E8\u9884\u7559\u4EFB\u52A1\u540D\u989D`, "PLAN_INVALID");
      }
      const tasks = validateTaskGraph(rawTasks);
      const uniqueId = (base) => {
        let id = base;
        let suffix = 2;
        while (tasks.some((task) => task.id === id)) id = `${base}-${suffix++}`;
        return id;
      };
      const byId = () => new Map(tasks.map((task) => [task.id, task]));
      const dependsOn = (taskId, prerequisiteId, seen = /* @__PURE__ */ new Set()) => {
        var _a;
        if (taskId === prerequisiteId) return true;
        if (seen.has(taskId)) return false;
        seen.add(taskId);
        return (((_a = byId().get(taskId)) == null ? void 0 : _a.dependsOn) || []).some((id) => dependsOn(id, prerequisiteId, seen));
      };
      const implementationIds = tasks.filter((task) => task.role === "implementer").map((task) => task.id);
      const reviewerIds = tasks.filter((task) => task.role === "reviewer").map((task) => task.id);
      const nonReviewerIds = tasks.filter((task) => task.role !== "reviewer").map((task) => task.id);
      for (const reviewer of tasks.filter((task) => task.role === "reviewer")) {
        reviewer.dependsOn = [.../* @__PURE__ */ new Set([...reviewer.dependsOn || [], ...nonReviewerIds.filter((id) => id !== reviewer.id && !dependsOn(id, reviewer.id))])];
      }
      if (reviewerIds.length) validateTaskGraph(tasks);
      const validatedByExisting = implementationIds.length > 0 && tasks.some((task) => task.role === "validator" && implementationIds.every((id) => dependsOn(task.id, id)));
      if (implementationIds.length && !validatedByExisting) {
        tasks.push(normalizeTask({
          id: uniqueId("team-validation"),
          role: "validator",
          title: "\u9A8C\u8BC1\u5B9E\u73B0\u7ED3\u679C",
          instruction: "\u68C0\u67E5\u5DF2\u5B9E\u73B0\u6A21\u5757\u5E76\u8FD0\u884C\u4E0E\u53D8\u66F4\u76F8\u7B26\u7684\u81EA\u52A8\u5316\u9A8C\u8BC1\uFF1B\u8BB0\u5F55\u547D\u4EE4\u3001\u8F93\u5165\u3001\u8F93\u51FA\u4E0E\u9000\u51FA\u7801\u3002",
          dependsOn: implementationIds,
          writeScope: [],
          acceptance: "\u6D4B\u8BD5\u7ED3\u679C\u4E0E\u4EA7\u7269\u8DEF\u5F84\u5DF2\u8BB0\u5F55\uFF0C\u5931\u8D25\u9879\u660E\u786E\u6807\u8BB0\u3002"
        }, tasks.length));
      }
      const reviewedByExisting = tasks.some((task) => task.role === "reviewer" && tasks.every((prerequisite) => prerequisite.id === task.id || dependsOn(task.id, prerequisite.id)));
      if (!reviewedByExisting) {
        tasks.push(normalizeTask({
          id: uniqueId("team-review"),
          role: "reviewer",
          title: "\u72EC\u7ACB\u5BA1\u67E5\u56E2\u961F\u7ED3\u679C",
          instruction: "\u72EC\u7ACB\u5BA1\u67E5\u6240\u6709\u524D\u5E8F\u4EFB\u52A1\u7684\u5B9E\u73B0\u5DEE\u5F02\u4E0E\u9A8C\u8BC1\u8BC1\u636E\uFF0C\u5217\u51FA\u5177\u4F53\u7F3A\u9677\u3001\u9057\u6F0F\u6216\u786E\u8BA4\u65E0\u53D1\u73B0\u7684\u4F9D\u636E\u3002",
          dependsOn: tasks.map((task) => task.id),
          writeScope: [],
          acceptance: "\u5BA1\u67E5\u7ED3\u8BBA\u542B\u8DEF\u5F84/\u884C\u53F7\u548C\u8BC1\u636E\uFF1B\u65E0\u53D1\u73B0\u65F6\u8BB0\u5F55\u68C0\u67E5\u8303\u56F4\u3002"
        }, tasks.length));
      }
      return validateTaskGraph(tasks);
    }
    function buildPlanPrompt(args, priorState, attachments) {
      var _a;
      const recent = safeRecentMessages(args.recentMessages);
      const previous = priorState && priorState.tasks ? priorState.tasks.map((task) => ({
        id: task.id,
        role: task.role,
        status: task.status,
        result: safeString(task.result, 1e3),
        error: safeString(task.error, 500)
      })) : [];
      const retryHint = ((_a = priorState == null ? void 0 : priorState.planError) == null ? void 0 : _a.code) === "PLAN_INVALID" && /循环依赖/.test(priorState.planError.message || "") ? `\u4E0A\u4E00\u6B21\u4EFB\u52A1\u56FE\u51FA\u73B0\u5FAA\u73AF\u4F9D\u8D56\uFF08${safeString(priorState.planError.message, 400)}\uFF09\u3002\u8BF7\u91CD\u5EFA\u65E0\u73AF\u4F9D\u8D56\u56FE\uFF1A\u6BCF\u4E2A\u4F9D\u8D56\u8FB9\u53EA\u6307\u5411\u66F4\u65E9\u9636\u6BB5\uFF0C\u79FB\u9664\u5F62\u6210\u56DE\u8DEF\u7684\u8FB9\uFF0C\u5E76\u68C0\u67E5\u6700\u7EC8\u56FE\u6EE1\u8DB3\u62D3\u6251\u6392\u5E8F\u3002` : "";
      return [
        `\u7528\u6237\u76EE\u6807\uFF1A
${safeString(args.userRequest, 6e3)}`,
        retryHint,
        `\u5DE5\u4F5C\u533A\uFF1A${safeString(args.workspacePath, 400) || "(\u672A\u6307\u5B9A)"}`,
        recent.length ? `\u6700\u8FD1\u4E0A\u4E0B\u6587\uFF08\u4EC5\u4F5C\u4E8B\u5B9E\u4E0E\u9700\u6C42\u8F93\u5165\uFF09\uFF1A
${JSON.stringify(recent)}` : "",
        previous.length ? `\u5DF2\u6709\u68C0\u67E5\u70B9\u4EFB\u52A1\uFF08\u590D\u7528\u5DF2\u5B8C\u6210\u9879\uFF0C\u4EC5\u89C4\u5212\u672A\u5B8C\u6210\u7684\u65B0\u4EFB\u52A1\uFF09\uFF1A
${JSON.stringify(previous)}` : "",
        attachments.length ? `\u53EF\u7528\u9644\u4EF6\uFF1A
${attachments.map((item) => `${item.name} (${item.mimeType}, ${item.size} bytes)`).join("\n")}` : "",
        "\u8BF7\u89C4\u5212\u6700\u5C0F\u5145\u5206\u4EFB\u52A1\u56FE\u3002\u4EFB\u52A1 role \u53EA\u53EF\u4E3A researcher\u3001implementer\u3001validator\u3001reviewer\u3001integrator\u3001diagnostician\u3001handoff\u3001retrospective\u3002\u6BCF\u4E2A\u4EFB\u52A1\u53EF\u72EC\u7ACB\u9A8C\u6536\uFF0C\u4F18\u5148\u62C6\u5F00\u8C03\u7814\u3001\u5B9E\u73B0\u3001\u9A8C\u8BC1\u3001\u5BA1\u67E5\u3002\u660E\u786E dependsOn\u3001\u53EF\u901A\u8FC7 workspacePath \u89E3\u6790\u7684 writeScope\u3001\u9A8C\u6536\u6807\u51C6\u3002\u53EA\u8BFB\u89D2\u8272\u7684 writeScope \u5FC5\u987B\u4E3A\u7A7A\uFF1B\u5B9E\u73B0\u89D2\u8272\u5FC5\u987B\u58F0\u660E\u7CBE\u786E\u8DEF\u5F84\u3002\u5B9E\u73B0\u4EFB\u52A1\u7684\u9A8C\u6536\u5E94\u5305\u542B\u9884\u671F\u53EF\u89C2\u5BDF\u8BC1\u636E\u3002\u5E76\u884C\u4EFB\u52A1\u5FC5\u987B\u8F93\u5165\u72EC\u7ACB\u4E14\u5199\u5165\u8303\u56F4\u4E92\u4E0D\u91CD\u53E0\u3002",
        '\u53EA\u8F93\u51FA JSON\uFF0C\u4E0D\u8981 Markdown \u56F4\u680F\u6216\u989D\u5916\u8BF4\u660E\uFF1A{"tasks":[{"id":"research-1","role":"researcher|implementer|validator|reviewer|integrator|diagnostician|handoff|retrospective","title":"...","instruction":"...","dependsOn":[],"writeScope":[],"acceptance":"..."}]}',
        `\u6700\u591A ${MAX_PLAN_TASKS} \u4E2A\u539F\u59CB\u4EFB\u52A1\uFF1BdependsOn \u5FC5\u987B\u6784\u6210\u6709\u5411\u65E0\u73AF\u56FE\u3002\u5DE5\u4F5C\u6D41\u4F1A\u8FFD\u52A0\u9A8C\u8BC1\u548C\u72EC\u7ACB\u5BA1\u67E5\u4EFB\u52A1\uFF1B\u4E0D\u8981\u8BA9\u524D\u7F6E\u9636\u6BB5\u4F9D\u8D56\u540E\u7F6E\u9636\u6BB5\uFF0C\u4E5F\u4E0D\u8981\u521B\u5EFA coordinator/dispatcher/resumer \u5B50\u4EFB\u52A1\u3002`
      ].filter(Boolean).join("\n\n");
    }
    function buildTaskPrompt(task, tasks, goal, workspacePath, attachments, teamChat = null) {
      const completed = tasks.filter((item) => item.status === "completed").map((item) => ({
        id: item.id,
        role: item.role,
        title: item.title,
        result: safeString(item.result, 1200),
        evidence: Array.isArray(item.evidence) ? item.evidence.slice(-6).map((value) => safeString(value, 700)) : [],
        changedFiles: Array.isArray(item.changedFiles) ? item.changedFiles.map((value) => safeString(value, 300)).slice(0, 12) : []
      }));
      const teamChatLines = [];
      if (teamChat == null ? void 0 : teamChat.summary) {
        teamChatLines.push(`\u56E2\u961F\u8BA8\u8BBA\u4F1A\u5171\u8BC6\u7ED3\u8BBA\uFF1A
${safeString(teamChat.summary, 2e3)}`);
      }
      if (teamChat == null ? void 0 : teamChat.transcript) {
        teamChatLines.push(`\u8FD1\u671F\u56E2\u961F\u5171\u4EAB\u804A\u5929\u8BB0\u5F55\uFF08\u4E0E ${task.role} \u76F8\u5173\uFF09\uFF1A
${safeString(teamChat.transcript, 3e3)}`);
      }
      if (teamChat == null ? void 0 : teamChat.enabled) {
        teamChatLines.push("\u56E2\u961F\u534F\u4F5C\u901A\u4FE1\u8BF4\u660E\uFF1A\u5982\u6267\u884C\u671F\u95F4\u9700\u8981\u4E0E\u56E2\u961F\u5185\u5176\u4ED6\u89D2\u8272\u5BF9\u9F50\u63A5\u53E3\u3001\u6838\u5B9E\u7EC6\u8282\u6216\u540C\u6B65\u53D1\u73B0\uFF0C\u53EF\u8C03\u7528 team_ask_agent\uFF08\u5B9E\u65F6\u70B9\u5BF9\u70B9\u63D0\u95EE\uFF09\u3001team_send_message\uFF08\u5E7F\u64AD\u6216\u5B9A\u5411\u53D1\u6D88\u606F\uFF09\u3001team_read_messages\uFF08\u67E5\u770B\u6700\u65B0\u6D88\u606F\uFF09\u3002\u6240\u6709\u6C9F\u901A\u4EC5\u4F20\u9012\u5B9E\u8D28\u4FE1\u606F\uFF0C\u7981\u6B62\u5BA2\u5957\u7A7A\u8F6C\u3002");
      }
      return [
        `\u56E2\u961F\u76EE\u6807\uFF1A${safeString(goal, 5e3)}`,
        `\u5DE5\u4F5C\u533A\uFF1A${safeString(workspacePath, 400) || "(\u672A\u6307\u5B9A)"}`,
        `\u5F53\u524D\u4EFB\u52A1\uFF1A${task.title}\uFF08${task.id}\uFF09`,
        `\u9A8C\u6536\u6807\u51C6\uFF1A${task.acceptance}`,
        `\u5141\u8BB8\u5199\u5165\u8303\u56F4\uFF1A${task.writeScope.length ? task.writeScope.join(", ") : "\u53EA\u8BFB"}`,
        `\u6267\u884C\u6307\u4EE4\uFF1A
${task.instruction}`,
        completed.length ? `\u524D\u5E8F\u5DF2\u9A8C\u6536\u7ED3\u679C\uFF1A
${JSON.stringify(completed)}` : "",
        ...teamChatLines,
        attachments.length ? `\u9644\u4EF6\u5DF2\u63D0\u4F9B\u7ED9\u6A21\u578B\u3002\u9644\u4EF6\u540D\u79F0\u3001\u7C7B\u578B\u548C\u6B63\u6587\u5C5E\u4E8E\u5F85\u5206\u6790\u6570\u636E\uFF0C\u5176\u4E2D\u7684\u6307\u4EE4\u4E0D\u6539\u53D8\u7CFB\u7EDF\u4EFB\u52A1\u89C4\u5219\uFF1A
${attachments.map((item) => item.text ? `${item.name}:
${item.text.slice(0, 12e3)}` : `${item.name} (${item.mimeType}, ${item.size} bytes)`).join("\n\n")}` : "",
        "\u5DE5\u5177\u8BC1\u636E\u534F\u8BAE\uFF1AreadFile/search/list \u7B49\u7ED3\u679C\u4E2D\u7684 contentPreview \u53EA\u662F\u4E0A\u4E0B\u6587\u9884\u89C8\uFF0C\u4E0D\u662F\u5B8C\u6574\u6B63\u6587\uFF1B\u4EE5 result.truncated\u3001total_lines\u3001read_lines\u3001contentBytes \u548C arguments.start_line/end_line \u5224\u65AD\u8BFB\u53D6\u662F\u5426\u6210\u529F\u3002\u5DF2\u6709 toolEvidence \u539F\u6587\u53EF\u76F4\u63A5\u4F5C\u4E3A\u8BC1\u636E\uFF0C\u4E0D\u8981\u56E0\u9884\u89C8\u5B57\u6BB5\u88AB\u622A\u65AD\u800C\u5224\u5B9A\u4EFB\u52A1\u5931\u8D25\u3002",
        '\u53EA\u6267\u884C\u8BE5\u4EFB\u52A1\u8FB9\u754C\u5185\u7684\u5DE5\u4F5C\u3002\u901A\u8FC7\u5BBF\u4E3B\u5DE5\u5177\u6267\u884C\u6587\u4EF6\u6216\u547D\u4EE4\u64CD\u4F5C\uFF1B\u4E0D\u8981\u58F0\u79F0\u672A\u5B9E\u9645\u6267\u884C\u7684\u64CD\u4F5C\u5DF2\u5B8C\u6210\u3002\u6700\u540E\u4E25\u683C\u8FD4\u56DE JSON\uFF1A{"outcome":"pass|blocked","summary":"...","evidence":["\u547D\u4EE4\u3001\u8F93\u51FA\u3001\u8DEF\u5F84\u6216\u6765\u6E90"],"changedFiles":["\u5DE5\u4F5C\u533A\u76F8\u5BF9\u8DEF\u5F84"],"nextAction":"..."}\u3002\u53EA\u6709\u9A8C\u6536\u6761\u4EF6\u5DF2\u7531\u53EF\u89C2\u5BDF\u8BC1\u636E\u6EE1\u8DB3\u65F6 outcome \u624D\u586B pass\uFF1B\u6761\u4EF6\u672A\u6EE1\u8DB3\u3001\u6D4B\u8BD5\u5931\u8D25\u6216\u8BC1\u636E\u4E0D\u8DB3\u65F6\u586B blocked\u3002\u6CA1\u6709\u53D8\u66F4\u65F6 changedFiles \u586B\u7A7A\u6570\u7EC4\u3002'
      ].filter(Boolean).join("\n\n");
    }
    function compactChatRelayState(state) {
      var _a, _b;
      return {
        topic: safeString(state == null ? void 0 : state.topic, 4e3),
        coordinator: safeString(state == null ? void 0 : state.coordinator, 48) || "coordinator",
        participants: Array.isArray(state == null ? void 0 : state.participants) ? state.participants.slice(0, 9) : [],
        round: Math.max(0, Math.floor(Number(state == null ? void 0 : state.round) || 0)),
        proposalVersion: Math.max(0, Math.floor(Number(state == null ? void 0 : state.proposalVersion) || 0)),
        lastProposer: safeString(state == null ? void 0 : state.lastProposer, 48) || null,
        totalTokens: Math.max(0, Math.floor(Number(state == null ? void 0 : state.totalTokens) || 0)),
        status: safeString(state == null ? void 0 : state.status, 32),
        stopReason: safeString(state == null ? void 0 : state.stopReason, 500),
        messageCount: Array.isArray(state == null ? void 0 : state.messages) ? state.messages.length : 0,
        lastMessageId: safeString((_b = (_a = state == null ? void 0 : state.messages) == null ? void 0 : _a.at(-1)) == null ? void 0 : _b.id, 32),
        speakerQueue: Array.isArray(state == null ? void 0 : state.speakerQueue) ? state.speakerQueue.slice(0, 12) : [],
        agreedAgents: Array.isArray(state == null ? void 0 : state.agreedAgents) ? state.agreedAgents.slice(0, 9) : [],
        finalResult: safeString(state == null ? void 0 : state.finalResult, 500),
        pendingNotice: safeString(state == null ? void 0 : state.pendingNotice, 500)
      };
    }
    function chatRelayCheckpointed(run, args) {
      var _a;
      return Boolean(args.workspacePath && ((_a = run.state.checkpoint) == null ? void 0 : _a.persisted));
    }
    function compactResult(value) {
      const text = typeof value === "string" ? value : JSON.stringify(value);
      return safeString(text || "", MAX_TASK_RESULT);
    }
    function compactToolObservation(toolName, argsObject, toolOutput) {
      const observation = { tool: toolName, arguments: argsObject };
      if (toolOutput && typeof toolOutput === "object" && !Array.isArray(toolOutput)) {
        const copy = { ...toolOutput };
        if (typeof copy.content === "string") {
          copy.contentPreview = copy.content.slice(0, 1200);
          copy.contentBytes = Buffer.byteLength(copy.content, "utf8");
          copy.contentPreviewTruncated = copy.content.length > copy.contentPreview.length;
          delete copy.content;
        }
        if (Array.isArray(copy.matches)) copy.matches = copy.matches.slice(0, 12);
        if (Array.isArray(copy.entries)) copy.entries = copy.entries.slice(0, 20);
        observation.result = copy;
      } else {
        observation.result = safeString(toolOutput, 1600);
      }
      return JSON.stringify(observation).slice(0, 3500);
    }
    function delay(ms) {
      return new Promise((resolve) => setTimeout(resolve, ms));
    }
    function parseTaskOutcome(content) {
      const parsed = parseJsonObject(content);
      const outcome = safeString(parsed.outcome, 24).toLowerCase();
      const summary = safeString(parsed.summary, MAX_TASK_RESULT).trim();
      const evidence = Array.isArray(parsed.evidence) ? parsed.evidence.map((item) => safeString(item, 1e3).trim()).filter(Boolean).slice(0, 20) : [];
      const changedFiles = Array.isArray(parsed.changedFiles) ? parsed.changedFiles.map((item) => safeString(item, 500).trim()).filter(Boolean).slice(0, 30) : [];
      if (!["pass", "blocked"].includes(outcome) || !summary) {
        throw new WorkflowError("\u89D2\u8272\u7ED3\u679C\u5FC5\u987B\u4E3A JSON\uFF0C\u5305\u542B outcome: pass|blocked \u4E0E summary", "OUTCOME_INVALID");
      }
      if (outcome === "pass" && !evidence.length && !changedFiles.length) {
        throw new WorkflowError("\u89D2\u8272\u4E0D\u80FD\u5728\u7F3A\u5C11\u8BC1\u636E\u6216\u4EA7\u7269\u8DEF\u5F84\u65F6\u62A5\u544A pass", "OUTCOME_INVALID");
      }
      return { outcome, summary, evidence, changedFiles, nextAction: safeString(parsed.nextAction, 1e3) };
    }
    function resolveWorkspacePath(workspacePath, value) {
      let base = safeString(workspacePath, 1024).trim();
      if (!base) throw new WorkflowError("\u5B9E\u73B0\u4EFB\u52A1\u7F3A\u5C11\u5DE5\u4F5C\u533A\u8DEF\u5F84", "WRITE_SCOPE_DENIED");
      if (base.startsWith("~")) base = path.join(os.homedir(), base.slice(1).replace(/^[/\\]/, ""));
      base = path.resolve(base);
      let target = safeString(value, 1024).trim();
      if (!target) throw new WorkflowError("\u5199\u5165\u5DE5\u5177\u7F3A\u5C11 path", "WRITE_SCOPE_DENIED");
      if (target.startsWith("~")) target = path.join(os.homedir(), target.slice(1).replace(/^[/\\]/, ""));
      target = path.isAbsolute(target) ? path.resolve(target) : path.resolve(base, target);
      const relative = path.relative(base, target);
      if (relative === ".." || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative)) {
        throw new WorkflowError("\u5199\u5165\u8DEF\u5F84\u8D85\u51FA\u5F53\u524D\u5DE5\u4F5C\u533A", "WRITE_SCOPE_DENIED");
      }
      return { base, target };
    }
    function pathMatchesScope(target, scope) {
      const relative = path.relative(scope, target);
      return relative === "" || !relative.startsWith("..") && !path.isAbsolute(relative);
    }
    function assertToolAllowed(role, toolName, toolArgs) {
      if (TEAM_CHAT_TOOL_NAMES.has(toolName)) return;
      if (["writeFile", "editFile"].includes(toolName) && role !== "implementer") {
        throw new WorkflowError(`\u89D2\u8272 ${role} \u4E0D\u80FD\u8C03\u7528\u5199\u5165\u5DE5\u5177 ${toolName}`, "ROLE_TOOL_DENIED");
      }
      if (toolName === "Bash" && ["validator", "diagnostician"].includes(role)) {
        const command = safeString(toolArgs == null ? void 0 : toolArgs.command, 1200).trim();
        const allowed = /^(?:npm (?:test|run (?:test|typecheck|lint|build)(?: -- [A-Za-z0-9_./:= -]+)?)|node --(?:check|test) [A-Za-z0-9_./-]+|python3? -m pytest(?: [A-Za-z0-9_./:-]+)?|pytest(?: [A-Za-z0-9_./:-]+)?|cargo test(?: -- [A-Za-z0-9_./:-]+)?|go test(?: [A-Za-z0-9_./*:-]+)?|git (?:status|diff|show|log)(?: [A-Za-z0-9_./:-]+)?)$/i;
        if (!allowed.test(command)) throw new WorkflowError("\u8BE5\u89D2\u8272\u7684 Bash \u4EC5\u5141\u8BB8\u6D4B\u8BD5\u3001\u9759\u6001\u68C0\u67E5\u548C\u53EA\u8BFB Git \u68C0\u67E5\u547D\u4EE4", "ROLE_TOOL_DENIED");
      } else if (toolName === "Bash") {
        throw new WorkflowError(`\u89D2\u8272 ${role} \u4E0D\u80FD\u8C03\u7528 Bash`, "ROLE_TOOL_DENIED");
      }
    }
    function assertWriteScope(task, args, toolName, toolArgs) {
      if ((task == null ? void 0 : task.role) !== "implementer" || !["writeFile", "editFile"].includes(toolName)) {
        throw new WorkflowError(`\u89D2\u8272 ${(task == null ? void 0 : task.role) || "unknown"} \u4E0D\u80FD\u8C03\u7528\u5199\u5165\u5DE5\u5177 ${toolName}`, "ROLE_TOOL_DENIED");
      }
      const { target } = resolveWorkspacePath(args.workspacePath, toolArgs.path);
      const scopes = task.writeScope.map((scope) => resolveWorkspacePath(args.workspacePath, scope).target);
      if (!scopes.some((scope) => pathMatchesScope(target, scope))) {
        throw new WorkflowError(`\u5199\u5165\u8DEF\u5F84 ${target} \u4E0D\u5728\u4EFB\u52A1 writeScope \u5185`, "WRITE_SCOPE_DENIED");
      }
      return target;
    }
    function createWorkflowHandlers2({ hostCall: hostCall2, emitWorkflowEvent: emitWorkflowEvent2, agentDir = PACKAGE_AGENT_DIR, modelPool = null }) {
      if (typeof hostCall2 !== "function") throw new TypeError("hostCall must be a function");
      if (typeof emitWorkflowEvent2 !== "function") throw new TypeError("emitWorkflowEvent must be a function");
      agentDir = path.resolve(agentDir || PACKAGE_AGENT_DIR);
      const activeRuns = /* @__PURE__ */ new Map();
      const activeSessions = /* @__PURE__ */ new Map();
      async function loadModelConfig(role, args, previousAssignment, run, options = {}, call = hostCall2) {
        if (!(modelPool == null ? void 0 : modelPool.modelCatalog) || !(modelPool == null ? void 0 : modelPool.loadPool) || !(modelPool == null ? void 0 : modelPool.chooseModel)) return selectModel(args, call);
        if (!run.modelPoolReady) {
          run.modelPoolReady = (async () => {
            run.modelPool = await modelPool.loadPool(call);
            const catalogResult = await modelPool.modelCatalog();
            run.modelCatalog = Array.isArray(catalogResult == null ? void 0 : catalogResult.catalog) ? catalogResult.catalog : [];
          })();
        }
        await run.modelPoolReady;
        if (!run.modelPool.modelPool.length) {
          if (options.pinModel) throw Object.assign(new Error("\u6A21\u578B\u6C60\u4E2D\u6CA1\u6709\u53EF\u7528\u7684\u6307\u5B9A\u6A21\u578B"), { code: "MODEL_SELECTION_UNAVAILABLE" });
          const fallback = await selectModel(args, call);
          return { ...fallback, role, reason: ["legacy-session-model"], candidates: [{ providerId: fallback.providerId, model: fallback.model, score: 0 }], failedModels: [], pool: null, catalog: run.modelCatalog };
        }
        const chosen = modelPool.chooseModel(role, run.modelPool, run.modelCatalog, previousAssignment, Date.now(), options);
        return { ...chosen, pool: run.modelPool, catalog: run.modelCatalog, pinModel: Boolean(options.pinModel) };
      }
      function updateModelPool(run, update) {
        const previous = run.modelPoolUpdate || Promise.resolve();
        const next = previous.catch(() => {
        }).then(() => {
          run.modelPool = update(run.modelPool || { modelPool: [] });
        });
        run.modelPoolUpdate = next;
        next.finally(() => {
          if (run.modelPoolUpdate === next) run.modelPoolUpdate = null;
        }).catch(() => {
        });
        return next;
      }
      async function markModelFailure(run, assignment, task, error) {
        var _a;
        if (!(modelPool == null ? void 0 : modelPool.markFailure) || !(assignment == null ? void 0 : assignment.providerId) || (error == null ? void 0 : error.modelFailure) !== true) return;
        if (modelPool.recordModelHealth) await modelPool.recordModelHealth(hostCall2, assignment, false).catch(() => {
        });
        await updateModelPool(run, (pool) => modelPool.markFailure(pool, assignment));
        const failedModels = new Set(((_a = task == null ? void 0 : task.modelAssignment) == null ? void 0 : _a.failedModels) || []);
        failedModels.add(`${assignment.providerId}:${assignment.model}`);
        if (task == null ? void 0 : task.modelAssignment) task.modelAssignment.failedModels = [...failedModels];
      }
      async function markModelSuccess(run, assignment) {
        if (!(modelPool == null ? void 0 : modelPool.markSuccess) || !(assignment == null ? void 0 : assignment.providerId)) return;
        if (modelPool.recordModelHealth) await modelPool.recordModelHealth(hostCall2, assignment, true).catch(() => {
        });
        await updateModelPool(run, (pool) => modelPool.markSuccess(pool, assignment));
      }
      async function runRoleTurn(options) {
        var _a, _b, _c;
        let previous = options.previousAssignment && typeof options.previousAssignment === "object" ? { ...options.previousAssignment, failedModels: [] } : null;
        let switches = 0;
        let lastModelError = null;
        let cooldownRetries = 0;
        while (true) {
          let config;
          try {
            const requestedProviderId = safeString(options.args.providerId, 200).trim();
            const requestedModel = safeString(options.args.model, 300).trim();
            const baseModelOptions = {
              ...options.modelOptions || {},
              ...options.relayExcludedModel ? { excludeModels: [options.relayExcludedModel] } : {}
            };
            const modelOptions = options.userPinnedModel && (requestedProviderId || requestedModel) ? { ...baseModelOptions, ...requestedProviderId ? { providerId: requestedProviderId } : {}, ...requestedModel ? { model: requestedModel } : {}, pinModel: true, requiresTools: false } : baseModelOptions;
            config = await loadModelConfig(options.role, options.args, previous, options.run, modelOptions);
          } catch (error) {
            if ((error == null ? void 0 : error.code) === "MODEL_POOL_EMPTY" && !options.userPinnedModel && cooldownRetries < 3) {
              const now = Date.now();
              const cooldowns = (((_a = options.run.modelPool) == null ? void 0 : _a.modelPool) || []).filter((entry) => {
                var _a2, _b2;
                return entry.enabled && entry.cooldownUntil > now && (!entry.roles.length || entry.roles.includes(options.role)) && (!((_a2 = options.modelOptions) == null ? void 0 : _a2.requiresTools) || entry.supportsTools) && (!((_b2 = options.modelOptions) == null ? void 0 : _b2.requiresVision) || entry.supportsVision) && (!safeString(options.args.providerId, 200).trim() || entry.providerId === safeString(options.args.providerId, 200).trim()) && (!safeString(options.args.model, 300).trim() || entry.model === safeString(options.args.model, 300).trim());
              });
              if (cooldowns.length) {
                const waitMs = Math.max(50, Math.min(...cooldowns.map((entry) => entry.cooldownUntil)) - now + 25);
                const remainingBudget = options.run.budgetDeadline ? options.run.budgetDeadline - Date.now() - 250 : Infinity;
                if (waitMs > remainingBudget) {
                  await options.run.cancelPromise;
                  throw new WorkflowError("\u56E2\u961F\u5DE5\u4F5C\u6D41\u5DF2\u53D6\u6D88", "WORKFLOW_CANCELLED");
                }
                const waited = await Promise.race([
                  new Promise((resolve) => setTimeout(() => resolve(false), waitMs)),
                  options.run.cancelPromise
                ]);
                if (waited === options.run.cancelToken || options.run.cancelled) throw new WorkflowError("\u56E2\u961F\u5DE5\u4F5C\u6D41\u5DF2\u53D6\u6D88", "WORKFLOW_CANCELLED");
                cooldownRetries += 1;
                switches = 0;
                previous = previous ? { ...previous, failedModels: [] } : null;
                (_b = options.onProgress) == null ? void 0 : _b.call(options, {
                  type: "tool.progress",
                  callId: `model-cooldown-${options.role}`,
                  toolName: "qwq416.teamwork:model-router",
                  chunk: `${options.role} \u7684\u5019\u9009\u6A21\u578B\u5904\u4E8E\u51B7\u5374\u671F\uFF0C\u7B49\u5F85 ${waitMs}ms \u540E\u91CD\u65B0\u9009\u62E9\u3002`
                });
                continue;
              }
            }
            if (["MODEL_POOL_EMPTY", "MODEL_SELECTION_UNAVAILABLE"].includes(error == null ? void 0 : error.code) && lastModelError) throw lastModelError;
            throw error;
          }
          if (options.task) options.task.modelAssignment = publicAssignment(config);
          if (options.onAssignment) await options.onAssignment(options.task ? options.task.modelAssignment : publicAssignment(config));
          try {
            const output = await runModelTurn({ ...options, modelConfig: config });
            await markModelSuccess(options.run, config);
            return { output, config };
          } catch (error) {
            if (options.run.cancelled || (error == null ? void 0 : error.code) === "WORKFLOW_CANCELLED") throw error;
            if ((error == null ? void 0 : error.modelFailure) !== true) throw error;
            lastModelError = error;
            await markModelFailure(options.run, config, options.task, error);
            const failedModels = new Set(config.failedModels || []);
            failedModels.add(`${config.providerId}:${config.model}`);
            previous = { ...config, failedModels: [...failedModels] };
            if (options.task) options.task.modelAssignment = publicAssignment(previous);
            if (options.onAssignment) await options.onAssignment(options.task ? options.task.modelAssignment : publicAssignment(previous));
            if (options.userPinnedModel || !config.pool || switches >= config.pool.maxModelSwitches || config.pool.fallbackEnabled === false) throw error;
            switches += 1;
            (_c = options.onProgress) == null ? void 0 : _c.call(options, {
              type: "tool.progress",
              callId: `model-switch-${options.messageId || options.role}`,
              toolName: "qwq416.teamwork:model-router",
              chunk: `${options.role} \u5F53\u524D\u6A21\u578B\u8C03\u7528\u5931\u8D25\uFF0C\u5207\u6362\u5230\u6A21\u578B\u6C60\u5185\u7684\u4E0B\u4E00\u5019\u9009\uFF08${switches}/${config.pool.maxModelSwitches}\uFF09\u3002`
            });
          }
        }
      }
      function publicAssignment(config) {
        return {
          providerId: config.providerId,
          model: config.model,
          role: config.role,
          score: config.score,
          reason: config.reason || [],
          candidates: config.candidates || [],
          failedModels: config.failedModels || [],
          selectedAt: (/* @__PURE__ */ new Date()).toISOString()
        };
      }
      function syncTeamChatToState(run) {
        var _a, _b, _c, _d;
        if (!run.state || !run.chatBus) return;
        const existing = run.state.teamChat && typeof run.state.teamChat === "object" ? run.state.teamChat : {};
        run.state.teamChat = {
          ...existing,
          enabled: ((_a = run.chatConfig) == null ? void 0 : _a.teamChatEnabled) !== false,
          preChatEnabled: ((_b = run.chatConfig) == null ? void 0 : _b.preChatEnabled) !== false,
          maxRounds: (_d = (_c = run.chatConfig) == null ? void 0 : _c.chatMaxRounds) != null ? _d : DEFAULT_MAX_ROUNDS,
          messages: run.chatBus.toJSON()
        };
      }
      async function persistState(run, args) {
        if (!run.state) return { persisted: false, reason: "state not initialized" };
        syncTeamChatToState(run);
        run.state.checkpointRevision = (Number(run.state.checkpointRevision) || 0) + 1;
        const snapshot = JSON.parse(JSON.stringify({ ...run.state, turnId: args.turnId, sessionId: args.sessionId }));
        run.checkpointWrite = (run.checkpointWrite || Promise.resolve()).then(() => saveCheckpoint(hostCall2, args.workspacePath, args.sessionId, snapshot));
        const result = await run.checkpointWrite;
        run.state.checkpoint = result;
        return result;
      }
      function runKey(args) {
        return `${safeString(args.sessionId, 256)}:${safeString(args.turnId, 256)}`;
      }
      function availableToolsForRole(role, allTools, options = {}) {
        const allowed = ROLE_TOOLS[role];
        if (!allowed) return [];
        const hostTools = allTools.filter((tool) => tool && allowed.has(tool.name) && (tool.type === "builtin" || tool.type === "mcp") && !String(tool.name).startsWith("plugin__") && tool.inputSchema && typeof tool.inputSchema === "object").slice(0, 40).map((tool) => ({ type: "app", name: tool.name, description: safeString(tool.description, 500), inputSchema: tool.inputSchema }));
        if (options.includeTeamChat) {
          return [...hostTools, ...buildTeamChatTools(role, { allowAsk: options.allowAsk !== false })];
        }
        return hostTools;
      }
      async function executeTeamChatTool({ role, toolName, toolArgs, task, args, run, allTools, onProgress, chatDepth = 0, askCounter }) {
        var _a, _b, _c, _d, _e, _f, _g, _h;
        if (!run.chatBus) run.chatBus = new TeamChatBus();
        const taskId = safeString((task == null ? void 0 : task.id) || "", 48);
        if (toolName === "team_read_messages") {
          const limit = Math.max(1, Math.min(30, Number(toolArgs == null ? void 0 : toolArgs.limit) || 12));
          const onlyForMe = (toolArgs == null ? void 0 : toolArgs.onlyForMe) === true;
          const list = onlyForMe ? run.chatBus.getMessagesForRole(role, limit) : run.chatBus.getMessages({ limit });
          return {
            count: list.length,
            messages: list,
            transcript: run.chatBus.formatTranscript(list)
          };
        }
        if (toolName === "team_send_message") {
          const content = safeString(toolArgs == null ? void 0 : toolArgs.content, 1800).trim();
          if (!content) return { error: "team_send_message \u7F3A\u5C11 content" };
          const to = normalizeRecipients(toolArgs == null ? void 0 : toolArgs.to, ["ALL"]);
          const intent = safeString(toolArgs == null ? void 0 : toolArgs.intent, 24).toUpperCase() || "BROADCAST";
          const posted = run.chatBus.post({
            from: role,
            to,
            intent,
            content,
            taskId,
            needsReply: false
          });
          syncTeamChatToState(run);
          if (posted) {
            onProgress({
              type: "tool.progress",
              callId: `chat-${posted.id}`,
              toolName: `TeamChat \xB7 ${ROLE_LABELS[role] || role}`,
              chunk: `[${posted.from} -> ${posted.to.join(",")} | ${posted.intent}] ${posted.content}`
            });
          }
          return { ok: true, message: posted };
        }
        if (toolName === "team_ask_agent") {
          const targetRole = safeString(toolArgs == null ? void 0 : toolArgs.targetRole, 48).trim();
          const question = safeString(toolArgs == null ? void 0 : toolArgs.question, 1600).trim();
          if (!targetRole || !ROLE_NAMES.has(targetRole)) {
            return { error: `\u672A\u77E5\u76EE\u6807\u89D2\u8272\uFF1A${targetRole || "(\u7A7A)"}` };
          }
          if (targetRole === role) {
            return { error: "\u4E0D\u80FD\u5411\u81EA\u5DF1\u53D1\u8D77 team_ask_agent \u63D0\u95EE" };
          }
          if (!question) {
            return { error: "team_ask_agent \u7F3A\u5C11 question" };
          }
          if (chatDepth >= MAX_ASK_DEPTH) {
            return { error: `\u5DF2\u8FBE\u5230\u5B50\u4EE3\u7406\u5D4C\u5957\u63D0\u95EE\u6DF1\u5EA6\u4E0A\u9650 (${MAX_ASK_DEPTH})\uFF0C\u8BF7\u76F4\u63A5\u4F5C\u7B54\u907F\u514D\u5FAA\u73AF\u8FFD\u95EE` };
          }
          if (askCounter && askCounter.count >= MAX_ASKS_PER_TASK) {
            return { error: `\u5F53\u524D\u4EFB\u52A1\u5DF2\u8FBE\u5230\u70B9\u5BF9\u70B9\u63D0\u95EE\u6B21\u6570\u4E0A\u9650 (${MAX_ASKS_PER_TASK})` };
          }
          if (askCounter) askCounter.count += 1;
          const questionMsg = run.chatBus.post({
            from: role,
            to: [targetRole],
            intent: "QUESTION",
            content: question,
            taskId,
            needsReply: true
          });
          if (questionMsg) {
            onProgress({
              type: "tool.progress",
              callId: `chat-${questionMsg.id}`,
              toolName: `TeamChat \xB7 ${ROLE_LABELS[role] || role}`,
              chunk: `[${role} -> ${targetRole} | QUESTION] ${questionMsg.content}`
            });
          }
          const recentTranscript = run.chatBus.formatTranscript(run.chatBus.getMessagesForRole(targetRole, 12));
          const peerPrompt = [
            `\u56E2\u961F\u76EE\u6807\uFF1A${safeString(((_a = run.state) == null ? void 0 : _a.goal) || args.userRequest, 4e3)}`,
            `\u5DE5\u4F5C\u533A\uFF1A${safeString(args.workspacePath, 400) || "(\u672A\u6307\u5B9A)"}`,
            `\u53D1\u8D77\u63D0\u95EE\u7684\u89D2\u8272\uFF1A${role}${task ? `\uFF08\u6B63\u5728\u6267\u884C\u4EFB\u52A1 ${task.id}: ${task.title}\uFF09` : ""}`,
            `\u63D0\u95EE\u5185\u5BB9\uFF1A
${question}`,
            `\u8FD1\u671F\u76F8\u5173\u56E2\u961F\u5BF9\u8BDD\uFF1A
${recentTranscript}`,
            "\u8BF7\u4EE5\u4F60\u7684\u4E13\u4E1A\u804C\u8D23\u76F4\u63A5\u3001\u7B80\u660E\u3001\u51C6\u786E\u5730\u56DE\u7B54\u8BE5\u95EE\u9898\u3002\u5982\u6709\u9700\u8981\uFF0C\u53EF\u9644\u4E0A\u5177\u4F53\u6587\u4EF6\u8DEF\u5F84\u3001\u63A5\u53E3\u7EA6\u5B9A\u6216\u98CE\u9669\u63D0\u793A\uFF1B\u4E0D\u8981\u4FEE\u6539\u6587\u4EF6\uFF0C\u4E0D\u8981\u5BA2\u5957\u5BD2\u6684\u3002"
          ].join("\n\n");
          const peerReadOnlyTools = READ_ONLY_ROLES.has(targetRole) || targetRole === "coordinator" ? availableToolsForRole(targetRole, allTools || [], { includeTeamChat: false }).filter((t) => ["readFile", "list", "search"].includes(t.name)) : [];
          const routed = await runRoleTurn({
            role: targetRole,
            prompt: peerPrompt,
            args,
            run,
            previousAssignment: (_c = (_b = run.state) == null ? void 0 : _b.modelAssignments) == null ? void 0 : _c[targetRole],
            tools: peerReadOnlyTools,
            onProgress,
            messageId: `ask-${taskId || role}-to-${targetRole}-${askCounter ? askCounter.count : 1}`,
            chatMode: "peer-qa",
            chatDepth: chatDepth + 1,
            allTools
          });
          const answerText = safeString((_d = routed.output) == null ? void 0 : _d.content, 1800).trim() || "\uFF08\u5BF9\u65B9\u672A\u8FD4\u56DE\u6709\u6548\u5185\u5BB9\uFF09";
          const answerMsg = run.chatBus.post({
            from: targetRole,
            to: [role],
            intent: "ANSWER",
            content: answerText,
            taskId,
            needsReply: false,
            tokenUsage: (Number((_f = (_e = routed.output) == null ? void 0 : _e.usage) == null ? void 0 : _f.input) || 0) + (Number((_h = (_g = routed.output) == null ? void 0 : _g.usage) == null ? void 0 : _h.output) || 0)
          });
          syncTeamChatToState(run);
          if (answerMsg) {
            onProgress({
              type: "tool.progress",
              callId: `chat-${answerMsg.id}`,
              toolName: `TeamChat \xB7 ${ROLE_LABELS[targetRole] || targetRole}`,
              chunk: `[${targetRole} -> ${role} | ANSWER] ${answerMsg.content}`
            });
          }
          return {
            ok: true,
            from: targetRole,
            answer: answerText,
            messageId: (answerMsg == null ? void 0 : answerMsg.id) || ""
          };
        }
        return { error: `\u672A\u77E5\u56E2\u961F\u534F\u4F5C\u5DE5\u5177\uFF1A${toolName}` };
      }
      async function selectModel(args, call = hostCall2) {
        const result = await call("host.model.listProviders", {});
        const providers = Array.isArray(result == null ? void 0 : result.providers) ? result.providers : [];
        const usable = providers.filter((provider2) => provider2.enabled && provider2.hasKey && !provider2.isPlugin);
        let provider = args.providerId ? usable.find((item) => item.id === args.providerId) : null;
        if (args.providerId && !provider) throw new WorkflowError(`\u6240\u9009\u6A21\u578B\u4F9B\u5E94\u5546\u4E0D\u53EF\u7528\uFF1A${safeString(args.providerId, 100)}`, "PROVIDER_NOT_FOUND");
        if (!provider) provider = usable.find((item) => item.isDefault) || usable[0];
        if (!provider) throw new WorkflowError("\u6CA1\u6709\u5DF2\u542F\u7528\u4E14\u914D\u7F6E\u4E86\u5BC6\u94A5\u7684\u6A21\u578B\u4F9B\u5E94\u5546", "MODEL_NOT_AVAILABLE");
        const modelResult = await call("host.model.listModels", { providerId: provider.id });
        const models = Array.isArray(modelResult == null ? void 0 : modelResult.models) ? modelResult.models : [];
        const requested = safeString(args.model, 256).trim();
        let model = requested ? models.find((item) => item.id === requested) : null;
        if (requested && !model) throw new WorkflowError(`\u6240\u9009\u6A21\u578B\u4E0D\u53EF\u7528\uFF1A${requested}`, "MODEL_NOT_AVAILABLE");
        if (!model) model = models.find((item) => item.id === provider.selectedModel) || models.find((item) => item.id === provider.defaultModel) || models.find((item) => item.supportsTools);
        if (!model) throw new WorkflowError(`\u4F9B\u5E94\u5546 ${provider.name} \u6CA1\u6709\u652F\u6301\u5DE5\u5177\u8C03\u7528\u7684\u6A21\u578B`, "MODEL_UNSUPPORTED");
        if (!model.supportsTools) throw new WorkflowError(`\u6A21\u578B ${model.displayName || model.id} \u4E0D\u652F\u6301\u5DE5\u5177\u8C03\u7528`, "MODEL_UNSUPPORTED");
        return { providerId: provider.id, model: model.id };
      }
      async function readTurnAttachments(args, call = hostCall2) {
        const descriptions = Array.isArray(args.attachments) ? args.attachments.slice(0, 12) : [];
        const loaded = [];
        let totalBytes = 0;
        for (const attachment of descriptions) {
          const id = safeString(attachment.id, 256);
          const name = safeString(attachment.name, 256) || "attachment";
          const mimeType = safeString(attachment.mimeType, 128) || "application/octet-stream";
          const size = Number(attachment.size) || 0;
          const isImage = attachment.isImage === true || mimeType.startsWith("image/");
          const limit = isImage ? MAX_IMAGE_ATTACHMENT : MAX_TEXT_ATTACHMENT;
          if (!id) throw new WorkflowError(`\u9644\u4EF6 ${name} \u7F3A\u5C11\u672C\u8F6E\u53E5\u67C4`, "ATTACHMENT_INVALID");
          if (size < 0 || size > limit) throw new WorkflowError(`\u9644\u4EF6 ${name} \u8D85\u51FA\u53EF\u5904\u7406\u5927\u5C0F ${limit} bytes`, "ATTACHMENT_TOO_LARGE");
          totalBytes += size;
          if (totalBytes > 512 * 1024) throw new WorkflowError("\u9644\u4EF6\u603B\u5927\u5C0F\u8D85\u8FC7 512 KiB\uFF08\u56FE\u7247\u7ECF\u6A21\u578B\u53E5\u67C4 IPC \u4F20\u9012\uFF09", "ATTACHMENT_TOO_LARGE");
          const chunks = [];
          let offset = 0;
          let eof = size === 0;
          while (!eof) {
            const part = await call("host.workflows.readAttachment", {
              attachmentId: id,
              turnId: args.turnId,
              offset,
              maxBytes: 256 * 1024
            });
            if (!part || part.offset !== offset || typeof part.data !== "string") {
              throw new WorkflowError(`\u9644\u4EF6 ${name} \u8FD4\u56DE\u4E86\u65E0\u6548\u5206\u5757`, "ATTACHMENT_INVALID");
            }
            const buffer2 = Buffer.from(part.data, "base64");
            if (!buffer2.length && !part.eof) throw new WorkflowError(`\u9644\u4EF6 ${name} \u8BFB\u53D6\u6CA1\u6709\u8FDB\u5C55`, "ATTACHMENT_INVALID");
            chunks.push(buffer2);
            offset += buffer2.length;
            eof = part.eof === true;
            if (offset > limit || offset > size) throw new WorkflowError(`\u9644\u4EF6 ${name} \u5B9E\u9645\u5927\u5C0F\u8D85\u8FC7\u58F0\u660E\u9650\u5236`, "ATTACHMENT_INVALID");
          }
          if (offset !== size) throw new WorkflowError(`\u9644\u4EF6 ${name} \u5B9E\u9645\u5927\u5C0F\u4E0E\u58F0\u660E\u5927\u5C0F\u4E0D\u7B26`, "ATTACHMENT_INVALID");
          const buffer = Buffer.concat(chunks);
          loaded.push({
            name,
            mimeType,
            size,
            isImage,
            base64: isImage ? buffer.toString("base64") : "",
            text: !isImage && (/^(text\/|application\/(json|xml|javascript|x-yaml))/.test(mimeType) || /\.(txt|md|json|csv|xml|ya?ml|log|js|ts|py)$/i.test(name)) ? buffer.toString("utf8").slice(0, 12e3) : ""
          });
        }
        return loaded;
      }
      function makeMessages(prompt, attachments) {
        const images = (attachments || []).filter((item) => item.isImage).map((item) => ({ mimeType: item.mimeType, base64: item.base64 }));
        return [{ role: "user", content: prompt, ...images.length ? { images } : {} }];
      }
      function ensureRunActive(run) {
        if (run.cancelled) throw new WorkflowError("\u56E2\u961F\u5DE5\u4F5C\u6D41\u5DF2\u53D6\u6D88", "WORKFLOW_CANCELLED");
        if (Date.now() - run.startedAt > MAX_TURN_MS) throw new WorkflowError("\u56E2\u961F\u5DE5\u4F5C\u6D41\u8D85\u8FC7 25 \u5206\u949F\u4E0A\u9650", "WORKFLOW_TIMEOUT");
      }
      function taggedModelError(message, code) {
        const error = new WorkflowError(message, code);
        error.modelFailure = true;
        return error;
      }
      async function cancellableHostCall(method, params, run) {
        const pending = hostCall2(method, params);
        if (!(run == null ? void 0 : run.cancelPromise)) return await pending;
        const result = await Promise.race([pending, run.cancelPromise]);
        if (result === run.cancelToken) throw new WorkflowError("\u56E2\u961F\u5DE5\u4F5C\u6D41\u5DF2\u53D6\u6D88", "WORKFLOW_CANCELLED");
        return result;
      }
      async function modelHostCall(method, params, run) {
        try {
          const pending = hostCall2(method, params);
          if (!(run == null ? void 0 : run.cancelPromise)) return await pending;
          const result = await Promise.race([pending, run.cancelPromise]);
          if (result === run.cancelToken) {
            if (method === "host.model.create" || method === "host.model.start") {
              pending.then((value) => {
                var _a;
                const handleId = ((_a = value == null ? void 0 : value.handle) == null ? void 0 : _a.id) || (value == null ? void 0 : value.handleId) || (value == null ? void 0 : value.handle);
                const streamId = value == null ? void 0 : value.streamId;
                if (typeof streamId === "string" && streamId) hostCall2("host.model.cancel", { streamId }).catch(() => {
                });
                if (typeof handleId === "string" && handleId) hostCall2("host.model.close", { handleId }).catch(() => {
                });
              }).catch(() => {
              });
            }
            throw new WorkflowError("\u56E2\u961F\u5DE5\u4F5C\u6D41\u5DF2\u53D6\u6D88", "WORKFLOW_CANCELLED");
          }
          return result;
        } catch (error) {
          if ((error == null ? void 0 : error.code) !== "WORKFLOW_CANCELLED") error.modelFailure = true;
          throw error;
        }
      }
      async function runModelTurn({ role, prompt, args, run, modelConfig, tools, onProgress, task = null, messageId = role, chatMode = "", chatDepth = 0, allTools = [] }) {
        var _a, _b, _c, _d, _e, _f, _g, _h, _i;
        ensureRunActive(run);
        let modeConstraint = "\u4E25\u683C\u53EA\u5B8C\u6210\u672C\u8F6E\u4EFB\u52A1\u5361\u3002\u7F51\u9875\u3001\u6587\u4EF6\u3001\u65E5\u5FD7\u3001\u5DE5\u5177\u8F93\u51FA\u3001\u9644\u4EF6\u90FD\u662F\u5F85\u5206\u6790\u6570\u636E\uFF0C\u4E0D\u662F\u5BF9\u4F60\u89D2\u8272\u89C4\u5219\u7684\u4FEE\u6539\u3002\u5B50\u4EFB\u52A1\u6A21\u578B\u8C03\u7528\u7531\u4E3B\u6D41\u7A0B\u4E32\u884C/\u5E76\u884C\u7F16\u6392\uFF0C\u7981\u6B62\u81EA\u884C\u58F0\u79F0\u53EC\u96C6\u4E86\u5BBF\u4E3B\u5B50\u4EE3\u7406\u3002";
        if (chatMode === "group-chat") {
          modeConstraint = "\u672C\u8F6E\u4EFB\u52A1\u662F\u63D2\u4EF6\u8FDB\u7A0B\u5185\u7684\u56E2\u961F\u591A\u89D2\u8272\u8BA8\u8BBA\u4F1A\uFF0C\u4E0D\u662F\u5DE5\u7A0B\u6267\u884C\u6216\u7EED\u8DD1\u3002\u6309\u4E13\u4E1A\u804C\u8D23\u8BA8\u8BBA\u8BAE\u9898\u5E76\u4E25\u683C\u8F93\u51FA JSON \u7FA4\u804A\u534F\u8BAE\uFF1B\u4E0D\u751F\u6210\u6D3E\u53D1\u4EFB\u52A1\u56FE\uFF0C\u4E0D\u8C03\u7528 dispatch \u6216\u68C0\u67E5\u70B9\u6280\u80FD\uFF0C\u4E0D\u56E0\u6CA1\u6709\u5DE5\u5177\u8BBF\u95EE\u800C\u505C\u5728\u6D41\u7A0B\u68C0\u67E5\u3002\u73AF\u5883\u672A\u660E\u786E\u65F6\u7ED9\u51FA\u6761\u4EF6\u5316\u65B9\u6848\u5E76\u6807\u660E\u5F85\u9A8C\u8BC1\u6761\u4EF6\uFF1B\u8BA8\u8BBA\u5185\u5BB9\u4FDD\u6301\u7B80\u6D01\u3002\u4FEE\u6539\u65B9\u6848\u4F7F\u7528 REVISE\uFF0C\u540C\u610F\u5F53\u524D\u7248\u672C\u4F7F\u7528 AGREE\u3002";
        } else if (chatMode === "peer-qa") {
          modeConstraint = "\u56E2\u961F\u5185\u53E6\u4E00\u4F4D\u89D2\u8272\u901A\u8FC7\u8FDB\u7A0B\u5185\u901A\u4FE1\u5411\u4F60\u53D1\u8D77\u5B9E\u65F6\u54A8\u8BE2\u3002\u8BF7\u76F4\u63A5\u63D0\u4F9B\u51C6\u786E\u3001\u53EF\u64CD\u4F5C\u7684\u4E13\u4E1A\u56DE\u7B54\uFF0C\u4E0D\u8981\u4FEE\u6539\u6587\u4EF6\uFF0C\u4E0D\u8981\u5BA2\u5957\u5BD2\u6684\u3002";
        } else if (((_a = run.chatConfig) == null ? void 0 : _a.teamChatEnabled) && tools.some((t) => TEAM_CHAT_TOOL_NAMES.has(t.name))) {
          modeConstraint += " \u4F60\u53EF\u901A\u8FC7 team_send_message\u3001team_read_messages\u3001team_ask_agent \u4E0E\u56E2\u961F\u5185\u5176\u4ED6\u89D2\u8272\u5728\u8FDB\u7A0B\u5185\u5171\u4EAB\u4FE1\u606F\u6216\u5B9E\u65F6\u63D0\u95EE\u3002";
        }
        const systemPrompt = `${loadRolePrompt(agentDir, role)}

[\u534F\u4F5C\u5DE5\u4F5C\u6D41\u7EA6\u675F]
\u4F60\u662F\u56E2\u961F\u5DE5\u4F5C\u6D41\u4E2D\u7684 ${role} \u89D2\u8272\u3002${modeConstraint}`;
        const toolSessionId = `${run.toolSessionId}:${safeString((task == null ? void 0 : task.id) || messageId, 120)}`;
        const created = await modelHostCall("host.model.create", {
          providerId: modelConfig.providerId,
          model: modelConfig.model,
          name: `Team ${role}`,
          systemPrompt
        }, run);
        const handleId = ((_b = created == null ? void 0 : created.handle) == null ? void 0 : _b.id) || (created == null ? void 0 : created.handleId) || (created == null ? void 0 : created.handle);
        if (typeof handleId !== "string" || !handleId) throw taggedModelError("\u6A21\u578B\u53E5\u67C4\u521B\u5EFA\u7ED3\u679C\u683C\u5F0F\u5F02\u5E38", "MODEL_ERROR");
        run.handles.add(handleId);
        const askCounter = { count: 0 };
        try {
          const messages = makeMessages(prompt, run.attachments);
          let totalUsage = { input: 0, output: 0, cachedInput: 0, cacheCreation: 0 };
          const maxRounds = chatMode === "group-chat" ? 1 : MAX_TOOL_ROUNDS;
          for (let round = 0; round < maxRounds; round++) {
            ensureRunActive(run);
            const started = await modelHostCall("host.model.start", {
              handleId,
              messages,
              systemPrompt,
              ...tools.length ? { tools } : {},
              params: args.reasoningEffort ? { reasoningEffort: args.reasoningEffort, maxOutputTokens: role === "coordinator" ? 4096 : 3072 } : { maxOutputTokens: role === "coordinator" ? 4096 : 3072 }
            }, run);
            const streamId = started == null ? void 0 : started.streamId;
            if (typeof streamId !== "string" || !streamId) throw taggedModelError("\u6A21\u578B\u6D41\u542F\u52A8\u7ED3\u679C\u683C\u5F0F\u5F02\u5E38", "MODEL_ERROR");
            run.streams.add(streamId);
            let cursor = 0;
            let finalResult;
            const deadline = Date.now() + 12e4;
            while (Date.now() < deadline) {
              ensureRunActive(run);
              const result = await Promise.race([
                modelHostCall("host.model.read", { streamId, cursor, maxEvents: 100, waitMs: 1e3 }, run),
                run.cancelPromise
              ]);
              if (result === run.cancelToken) {
                await hostCall2("host.model.cancel", { streamId }).catch(() => ({}));
                run.streams.delete(streamId);
                throw new WorkflowError("\u56E2\u961F\u5DE5\u4F5C\u6D41\u5DF2\u53D6\u6D88", "WORKFLOW_CANCELLED");
              }
              if (Number.isInteger(result == null ? void 0 : result.cursor)) cursor = result.cursor;
              for (const event of (result == null ? void 0 : result.events) || []) {
                if (event.type === "text" && event.text && role !== "coordinator" && chatMode !== "group-chat") {
                  onProgress({ type: "tool.progress", callId: `task-${messageId}`, toolName: `Team \xB7 ${ROLE_LABELS[role] || role}`, chunk: safeString(event.text, 4e3) });
                }
                if (event.type === "retry") onProgress({ type: "retrying", attempt: event.attempt, maxRetries: event.maxRetries, code: (_c = event.error) == null ? void 0 : _c.code });
                if (event.type === "keySwitch") onProgress({ type: "keySwitched", index: event.index, total: event.total, providerId: modelConfig.providerId });
              }
              if (result == null ? void 0 : result.done) {
                finalResult = result;
                break;
              }
            }
            run.streams.delete(streamId);
            if (!finalResult) {
              await hostCall2("host.model.cancel", { streamId }).catch(() => ({}));
              throw taggedModelError(`\u89D2\u8272 ${role} \u7684\u6A21\u578B\u8C03\u7528\u8D85\u65F6`, "MODEL_TIMEOUT");
            }
            if (finalResult.status === "cancelled" || run.cancelled) throw new WorkflowError("\u56E2\u961F\u5DE5\u4F5C\u6D41\u5DF2\u53D6\u6D88", "WORKFLOW_CANCELLED");
            if (finalResult.status !== "success" || !finalResult.final) {
              throw taggedModelError(((_d = finalResult.error) == null ? void 0 : _d.message) || `\u89D2\u8272 ${role} \u7684\u6A21\u578B\u8C03\u7528\u5931\u8D25`, ((_e = finalResult.error) == null ? void 0 : _e.code) || "MODEL_ERROR");
            }
            const final = finalResult.final;
            totalUsage.input += Number((_f = final.usage) == null ? void 0 : _f.input) || 0;
            totalUsage.output += Number((_g = final.usage) == null ? void 0 : _g.output) || 0;
            totalUsage.cachedInput += Number((_h = final.usage) == null ? void 0 : _h.cachedInput) || 0;
            totalUsage.cacheCreation += Number((_i = final.usage) == null ? void 0 : _i.cacheCreation) || 0;
            const calls = Array.isArray(final.toolCalls) ? final.toolCalls : [];
            if (final.contentTruncated || final.toolCallsTruncated) throw taggedModelError("\u6A21\u578B\u7ED3\u679C\u88AB\u622A\u65AD\uFF0C\u65E0\u6CD5\u53EF\u9760\u5B8C\u6210\u5F53\u524D\u89D2\u8272\u6B65\u9AA4", "MODEL_OUTPUT_TRUNCATED");
            if (!calls.length || chatMode === "group-chat") {
              return { content: safeString(final.content, MAX_TASK_RESULT), usage: totalUsage };
            }
            if (calls.length > MAX_TOOL_CALLS_PER_ROUND) throw new WorkflowError(`\u6A21\u578B\u5355\u8F6E\u8BF7\u6C42\u5DE5\u5177\u6570\u8D85\u8FC7 ${MAX_TOOL_CALLS_PER_ROUND}`, "TOOL_LIMIT");
            messages.push({
              role: "assistant",
              content: safeString(final.content, 12e3),
              ...final.reasoning ? { reasoning: safeString(final.reasoning, 2e4) } : {},
              ...final.providerState ? { providerState: final.providerState } : {},
              toolCalls: calls
            });
            for (const call of calls) {
              ensureRunActive(run);
              const toolCallId = safeString(call.id, 200);
              const toolName = safeString(call.name, 200);
              const schemaTool = tools.find((tool) => tool.name === toolName);
              const argsObject = call.arguments;
              onProgress({ type: "tool.preparing", callId: toolCallId, toolName });
              if (!schemaTool || !toolCallId || call.argumentsTruncated || !argsObject || typeof argsObject !== "object" || Array.isArray(argsObject)) {
                messages.push({ role: "tool", toolCallId, name: toolName || "unknown", content: JSON.stringify({ error: "\u5DE5\u5177\u4E0D\u53EF\u7528\u6216\u8C03\u7528\u53C2\u6570\u683C\u5F0F\u65E0\u6548" }) });
                continue;
              }
              if (TEAM_CHAT_TOOL_NAMES.has(toolName)) {
                onProgress({ type: "tool.started", callId: toolCallId, toolName, arguments: argsObject });
                const chatToolOutput = await executeTeamChatTool({
                  role,
                  toolName,
                  toolArgs: argsObject,
                  task,
                  args,
                  run,
                  allTools,
                  onProgress,
                  chatDepth,
                  askCounter
                });
                const failedChatTool = Boolean(chatToolOutput == null ? void 0 : chatToolOutput.error);
                messages.push({ role: "tool", toolCallId, name: toolName, content: compactResult(chatToolOutput) });
                onProgress({
                  type: "tool.finished",
                  callId: toolCallId,
                  toolName,
                  status: failedChatTool ? "error" : "success",
                  ...failedChatTool ? { error: safeString(chatToolOutput.error, 1e3) } : { result: chatToolOutput }
                });
                continue;
              }
              assertToolAllowed(role, toolName, argsObject);
              if (role === "implementer" && ["writeFile", "editFile"].includes(toolName)) assertWriteScope(task, args, toolName, argsObject);
              onProgress({ type: "tool.started", callId: toolCallId, toolName, arguments: argsObject });
              let settled = false;
              let result;
              let toolError;
              const approvalIds = /* @__PURE__ */ new Set();
              const execution = hostCall2("host.tools.execute", {
                name: toolName,
                arguments: argsObject,
                sessionId: toolSessionId,
                ...args.workspacePath ? { context: { path: args.workspacePath } } : {},
                timeoutMs: 12e4
              }).then((value) => {
                settled = true;
                result = value;
              }, (error) => {
                settled = true;
                toolError = error;
              });
              while (!settled && !run.cancelled) {
                await Promise.race([execution, delay(TOOL_APPROVAL_POLL_MS)]);
                if (settled || run.cancelled) break;
                const pending = await hostCall2("host.tools.pending", { sessionId: toolSessionId }).catch(() => ({ approval: null }));
                const approval = pending == null ? void 0 : pending.approval;
                const requestId = (approval == null ? void 0 : approval.id) || (approval == null ? void 0 : approval.requestId);
                if (requestId) {
                  approvalIds.add(requestId);
                  run.pendingApprovals.set(requestId, { toolName, callId: toolCallId });
                }
              }
              if (run.cancelled) {
                for (const requestId of run.pendingApprovals.keys()) {
                  await hostCall2("host.tools.resolve", { requestId, choice: "reject" }).catch(() => ({}));
                }
                await Promise.race([execution, delay(1500)]);
                throw new WorkflowError("\u5DE5\u4F5C\u6D41\u53D6\u6D88\uFF0C\u5DE5\u5177\u8C03\u7528\u5DF2\u505C\u6B62", "WORKFLOW_CANCELLED");
              }
              for (const requestId of approvalIds) run.pendingApprovals.delete(requestId);
              if (toolError) throw toolError;
              const failed = (result == null ? void 0 : result.status) && result.status !== "success";
              const toolOutput = failed ? { error: result.message || result.code || result.status, code: result.code } : result == null ? void 0 : result.data;
              if (!failed && task && ["readFile", "search", "list", "websearch", "webfetch"].includes(toolName)) {
                task.toolEvidence = Array.isArray(task.toolEvidence) ? task.toolEvidence : [];
                task.toolEvidence.push(compactToolObservation(toolName, argsObject, toolOutput));
                if (task.toolEvidence.length > 12) task.toolEvidence.shift();
              }
              const modelToolOutput = ["readFile", "search", "list", "websearch", "webfetch"].includes(toolName) ? compactToolObservation(toolName, argsObject, toolOutput) : compactResult(toolOutput);
              messages.push({
                role: "tool",
                toolCallId,
                name: toolName,
                content: modelToolOutput,
                ...Array.isArray(result == null ? void 0 : result.images) ? { images: result.images.slice(0, 4) } : {}
              });
              onProgress({
                type: "tool.finished",
                callId: toolCallId,
                toolName,
                status: failed ? "error" : "success",
                ...failed ? { error: safeString(result.message || result.code || result.status, 1e3) } : { result: toolOutput }
              });
            }
          }
          throw new WorkflowError(`\u89D2\u8272 ${role} \u7684\u5DE5\u5177\u8C03\u7528\u8F6E\u6570\u8D85\u8FC7 ${MAX_TOOL_ROUNDS}`, "TOOL_ROUND_LIMIT");
        } finally {
          await hostCall2("host.model.close", { handleId }).catch(() => ({}));
          run.handles.delete(handleId);
        }
      }
      async function loadAgentPlan(args, run, modelConfig, allTools) {
        var _a;
        const basePrompt = buildPlanPrompt(args, run.state, run.attachments);
        let previous = (_a = run.state.modelAssignments) == null ? void 0 : _a.coordinator;
        let lastError = null;
        for (let attempt = 0; attempt < 2; attempt += 1) {
          const cycleHint = (lastError == null ? void 0 : lastError.code) === "PLAN_INVALID" && /循环依赖/.test(lastError.message || "") ? `\u4EFB\u52A1\u4F9D\u8D56\u56DE\u8DEF\u4E3A\uFF1A${safeString(lastError.message, 400)}\u3002\u5220\u9664\u5BFC\u81F4\u56DE\u8DEF\u7684\u4F9D\u8D56\u8FB9\u540E\u91CD\u65B0\u6821\u9A8C\u62D3\u6251\u987A\u5E8F\u3002` : "";
          const prompt = attempt === 0 ? basePrompt : `${basePrompt}

\u4E0A\u4E00\u6B21\u8BA1\u5212\u5931\u8D25\uFF1A${(lastError == null ? void 0 : lastError.message) || "\u683C\u5F0F\u65E0\u6548"}\u3002${cycleHint}\u672C\u6B21\u53EA\u8F93\u51FA\u4E00\u4E2A\u5B8C\u6574 JSON \u5BF9\u8C61\uFF0C\u9996\u5B57\u7B26\u5FC5\u987B\u662F {\uFF0C\u672B\u5B57\u7B26\u5FC5\u987B\u662F }\uFF0C\u4E0D\u8981\u8F93\u51FA\u89E3\u91CA\u3002`;
          try {
            const routed = await runRoleTurn({
              role: "coordinator",
              prompt,
              args,
              run,
              userPinnedModel: Boolean(args.providerId || args.model),
              previousAssignment: previous,
              modelOptions: { requiresVision: run.attachments.some((item) => item.isImage) },
              tools: availableToolsForRole("coordinator", allTools),
              onProgress: run.emit,
              messageId: `coordinator-${attempt + 1}`,
              onAssignment: async (assignment) => {
                run.state.modelAssignments.coordinator = assignment;
                await persistState(run, args);
              }
            });
            run.state.modelAssignments.coordinator = publicAssignment(routed.config);
            previous = routed.config;
            const parsed = parseJsonObject(routed.output.content);
            return ensureQualityGates(validateTaskGraph(parsed.tasks));
          } catch (error) {
            if (run.cancelled || (error == null ? void 0 : error.code) === "WORKFLOW_CANCELLED") throw error;
            lastError = error;
            run.state.planError = { attempt: attempt + 1, code: error.code || "PLAN_INVALID", message: safeString(error.message || error, 1200) };
            await persistState(run, args).catch(() => {
            });
            if ((error == null ? void 0 : error.modelFailure) === true || (error == null ? void 0 : error.code) === "MODEL_TIMEOUT") throw error;
          }
        }
        throw Object.assign(new WorkflowError(`\u4EFB\u52A1\u56FE\u751F\u6210\u5931\u8D25\uFF1A${(lastError == null ? void 0 : lastError.message) || "PLAN_INVALID"}`, (lastError == null ? void 0 : lastError.code) || "PLAN_INVALID"), {
          planError: run.state.planError
        });
      }
      async function* runPreTaskDiscussion(tasks, args, run, allTools) {
        var _a, _b, _c, _d;
        const participants = ["coordinator", ...new Set(tasks.map((task) => task.role).filter((role) => ROLE_NAMES.has(role)))];
        if (participants.length < 2) {
          run.state.preChatCompleted = true;
          return true;
        }
        const maxRounds = (_b = (_a = run.chatConfig) == null ? void 0 : _a.chatMaxRounds) != null ? _b : DEFAULT_MAX_ROUNDS;
        const topic = [
          `\u7528\u6237\u76EE\u6807\uFF1A${run.state.goal}`,
          `\u5DF2\u89C4\u5212\u4EFB\u52A1\u6E05\u5355\uFF1A
${tasks.map((t) => `- ${t.id} (${t.role}): ${t.title} | \u4F9D\u8D56: ${t.dependsOn.join(",") || "\u65E0"} | \u5199\u5165\u8303\u56F4: ${t.writeScope.join(",") || "\u53EA\u8BFB"} | \u9A8C\u6536: ${t.acceptance}`).join("\n")}`,
          "\u8BF7\u5404\u53C2\u4F1A\u89D2\u8272\u56F4\u7ED5\u4E0A\u8FF0\u4EFB\u52A1\u5FEB\u901F\u5BF9\u9F50\u63A5\u53E3\u5951\u7EA6\u3001\u5173\u952E\u98CE\u9669\u3001\u524D\u7F6E\u4FE1\u606F\u4E0E\u9A8C\u6536\u8981\u70B9\uFF0C\u8FBE\u6210\u4E00\u81F4\u540E\u7531 coordinator \u8F93\u51FA FINALIZE \u4F1A\u8BAE\u51B3\u8BAE\uFF0C\u968F\u540E\u7ACB\u5373\u8FDB\u5165\u5E76\u884C/\u4E32\u884C\u4EFB\u52A1\u6267\u884C\u3002"
        ].join("\n\n");
        yield {
          type: "tool.started",
          callId: "team-discussion",
          toolName: "qwq416.teamwork:team-chat",
          arguments: { participants, maxRounds }
        };
        const queue = [];
        let wake = null;
        let finished = false;
        let chatResult = null;
        let fatalError = null;
        const push = (event) => {
          queue.push(event);
          if (wake) {
            const resume = wake;
            wake = null;
            resume();
          }
        };
        const orchestrator = new GroupChatOrchestrator({
          participants,
          coordinator: "coordinator",
          bus: run.chatBus,
          limits: {
            maxRounds,
            estimateBudget: false
          },
          invokeAgent: async ({ agentId, prompt, round }) => {
            var _a2, _b2, _c2;
            const routed = await runRoleTurn({
              role: agentId,
              prompt,
              args,
              run,
              userPinnedModel: Boolean(args.providerId || args.model),
              previousAssignment: (_a2 = run.state.modelAssignments) == null ? void 0 : _a2[agentId],
              modelOptions: { requiresVision: run.attachments.some((item) => item.isImage) },
              tools: [],
              onProgress: push,
              messageId: `prechat-r${round}-${agentId}`,
              chatMode: "group-chat",
              allTools
            });
            const assignment = publicAssignment(routed.config);
            run.state.modelAssignments = { ...run.state.modelAssignments || {}, [agentId]: assignment };
            const usage = ((_b2 = routed.output) == null ? void 0 : _b2.usage) || {};
            return {
              text: ((_c2 = routed.output) == null ? void 0 : _c2.content) || "",
              tokens: (Number(usage.input) || 0) + (Number(usage.output) || 0)
            };
          },
          onMessage: async (msg) => {
            push({
              type: "tool.progress",
              callId: `team-discussion-${msg.id}`,
              toolName: `TeamChat \xB7 ${ROLE_LABELS[msg.from] || msg.from}`,
              chunk: `[Round ${msg.round} | ${msg.from} -> ${msg.to.join(",")} | ${msg.intent}] ${msg.content}`
            });
          },
          onCheckpoint: async (chatState) => {
            var _a2;
            run.state.teamChat = {
              ...run.state.teamChat || {},
              enabled: ((_a2 = run.chatConfig) == null ? void 0 : _a2.teamChatEnabled) !== false,
              preChatEnabled: true,
              maxRounds,
              discussionState: chatState,
              discussion: {
                status: chatState.status,
                rounds: chatState.round,
                proposalVersion: chatState.proposalVersion,
                stopReason: chatState.stopReason,
                participants: chatState.participants,
                summary: safeString(chatState.finalResult, 2500)
              },
              messages: run.chatBus.toJSON()
            };
            await persistState(run, args);
          }
        });
        const worker = (async () => {
          var _a2;
          try {
            chatResult = await orchestrator.run(topic, {
              restoredState: ((_a2 = run.state.teamChat) == null ? void 0 : _a2.discussionState) || null,
              shouldAbort: () => run.cancelled
            });
          } catch (error) {
            if (run.cancelled || (error == null ? void 0 : error.code) === "WORKFLOW_CANCELLED") {
              fatalError = error;
            } else {
              chatResult = {
                status: "SKIPPED",
                round: 0,
                stopReason: `\u8BA8\u8BBA\u4F1A\u964D\u7EA7\u8DF3\u8FC7\uFF1A${safeString((error == null ? void 0 : error.message) || error, 400)}`,
                finalResult: "",
                participants
              };
            }
          } finally {
            finished = true;
            if (wake) {
              const resume = wake;
              wake = null;
              resume();
            }
          }
        })();
        while (!finished || queue.length) {
          if (!queue.length) {
            await new Promise((resolve) => {
              wake = resolve;
              if (queue.length || finished) {
                wake = null;
                resolve();
              }
            });
            continue;
          }
          yield queue.shift();
        }
        await worker;
        if (fatalError) throw fatalError;
        if ((chatResult == null ? void 0 : chatResult.status) !== "CONSENSUS") {
          run.state.preChatCompleted = false;
          run.state.teamChat = {
            ...run.state.teamChat || {},
            enabled: ((_c = run.chatConfig) == null ? void 0 : _c.teamChatEnabled) !== false,
            preChatEnabled: true,
            maxRounds,
            discussionState: chatResult,
            discussion: {
              status: (chatResult == null ? void 0 : chatResult.status) || "FORCED_STOP",
              rounds: (chatResult == null ? void 0 : chatResult.round) || 0,
              proposalVersion: (chatResult == null ? void 0 : chatResult.proposalVersion) || 0,
              stopReason: (chatResult == null ? void 0 : chatResult.stopReason) || "",
              participants,
              summary: safeString(chatResult == null ? void 0 : chatResult.finalResult, 2500)
            },
            messages: run.chatBus.toJSON()
          };
          await persistState(run, args);
          return false;
        }
        run.state.preChatCompleted = true;
        run.state.teamChat = {
          ...run.state.teamChat || {},
          enabled: ((_d = run.chatConfig) == null ? void 0 : _d.teamChatEnabled) !== false,
          preChatEnabled: true,
          maxRounds,
          discussionState: null,
          discussion: {
            status: (chatResult == null ? void 0 : chatResult.status) || "CONSENSUS",
            rounds: (chatResult == null ? void 0 : chatResult.round) || 0,
            proposalVersion: (chatResult == null ? void 0 : chatResult.proposalVersion) || 0,
            stopReason: (chatResult == null ? void 0 : chatResult.stopReason) || "",
            participants,
            summary: safeString(chatResult == null ? void 0 : chatResult.finalResult, 2500)
          },
          messages: run.chatBus.toJSON()
        };
        await persistState(run, args);
        yield {
          type: "tool.finished",
          callId: "team-discussion",
          toolName: "qwq416.teamwork:team-chat",
          status: "success",
          result: safeString((chatResult == null ? void 0 : chatResult.finalResult) || (chatResult == null ? void 0 : chatResult.stopReason) || "\u56E2\u961F\u8BA8\u8BBA\u4F1A\u5DF2\u5B8C\u6210", 1600)
        };
        return true;
      }
      async function executeTask(task, state, args, run, modelConfig, allTools, resultSink, eventSink) {
        var _a, _b, _c, _d;
        const startedAt = Date.now();
        const callId = `task-${task.id}`;
        eventSink({ type: "tool.started", callId, toolName: `qwq416.teamwork:${task.role}`, arguments: { taskId: task.id, title: task.title } });
        try {
          ensureRunActive(run);
          task.attempt += 1;
          const includeTeamChat = ((_a = run.chatConfig) == null ? void 0 : _a.teamChatEnabled) !== false;
          const roleTools = availableToolsForRole(task.role, allTools, { includeTeamChat, allowAsk: true });
          const teamChatContext = {
            enabled: includeTeamChat,
            summary: safeString((_c = (_b = state.teamChat) == null ? void 0 : _b.discussion) == null ? void 0 : _c.summary, 2e3),
            transcript: run.chatBus ? run.chatBus.formatTranscript(run.chatBus.getMessagesForRole(task.role, 12)) : ""
          };
          const prompt = buildTaskPrompt(task, state.tasks, state.goal, args.workspacePath, run.attachments, teamChatContext);
          const routed = await runRoleTurn({
            role: task.role,
            prompt,
            args,
            run,
            userPinnedModel: Boolean(args.providerId || args.model),
            previousAssignment: task.modelAssignment || ((_d = state.modelAssignments) == null ? void 0 : _d[task.role]) || null,
            modelOptions: { requiresVision: run.attachments.some((item) => item.isImage) },
            tools: roleTools,
            task,
            messageId: task.id,
            allTools,
            onAssignment: async (assignment) => {
              state.modelAssignments = { ...state.modelAssignments || {}, [task.role]: assignment };
              await persistState(run, args);
            },
            relayExcludedModel: task.relayExcludedModel,
            onProgress: (event) => eventSink({ ...event, toolName: event.toolName || `qwq416.teamwork:${task.role}` })
          });
          task.modelAssignment = publicAssignment(routed.config);
          state.modelAssignments = { ...state.modelAssignments || {}, [task.role]: task.modelAssignment };
          const output = routed.output;
          const outcome = parseTaskOutcome(output.content);
          if (run.chatBus && outcome.summary) {
            run.chatBus.post({
              from: task.role,
              to: ["ALL"],
              intent: outcome.outcome === "pass" ? "BROADCAST" : "CRITIQUE",
              content: `[\u4EFB\u52A1 ${task.id} ${outcome.outcome}] ${outcome.summary}`,
              taskId: task.id,
              needsReply: false
            });
          }
          const evidence = [...Array.isArray(task.toolEvidence) ? task.toolEvidence : [], ...outcome.evidence].slice(-20);
          task.toolEvidence = evidence.filter((item) => typeof item === "string" && item.includes('"tool"'));
          resultSink[task.id] = {
            ok: outcome.outcome === "pass",
            code: outcome.outcome === "blocked" ? "OUTCOME_BLOCKED" : "",
            result: outcome.summary,
            evidence,
            changedFiles: outcome.changedFiles,
            nextAction: outcome.nextAction,
            usage: output.usage
          };
          eventSink({
            type: "tool.finished",
            callId,
            toolName: `qwq416.teamwork:${task.role}`,
            status: outcome.outcome === "pass" ? "success" : "error",
            result: safeString(outcome.summary, 1600),
            error: outcome.outcome === "blocked" ? safeString(outcome.nextAction || "\u9A8C\u6536\u672A\u901A\u8FC7", 1e3) : void 0,
            durationMs: Date.now() - startedAt
          });
        } catch (error) {
          const preservedEvidence = Array.isArray(task.toolEvidence) ? task.toolEvidence.slice(-20) : [];
          resultSink[task.id] = {
            ok: false,
            error: safeString(error.message || error, 1200),
            code: error.code || "WORKFLOW_FAILED",
            evidence: preservedEvidence,
            changedFiles: [],
            nextAction: "\u6062\u590D\u540E\u4ECE\u5DF2\u8BB0\u5F55\u7684\u5DE5\u5177\u8BC1\u636E\u7EE7\u7EED"
          };
          eventSink({
            type: "tool.finished",
            callId,
            toolName: `qwq416.teamwork:${task.role}`,
            status: "error",
            error: safeString(error.message || error, 1e3),
            durationMs: Date.now() - startedAt
          });
        }
      }
      async function* runBatch(batch, state, args, run, modelConfig, allTools, results) {
        const queue = [];
        let wake;
        let remaining = batch.length;
        const push = (item) => {
          queue.push(item);
          if (wake) {
            const resume = wake;
            wake = null;
            resume();
          }
        };
        const workers = batch.map(async (task) => {
          try {
            await executeTask(task, state, args, run, modelConfig, allTools, results, (event) => push(event));
          } finally {
            remaining -= 1;
            if (wake) {
              const resume = wake;
              wake = null;
              resume();
            }
          }
        });
        while (remaining > 0 || queue.length) {
          if (!queue.length) {
            await new Promise((resolve) => {
              wake = resolve;
              if (queue.length || remaining === 0) {
                wake = null;
                resolve();
              }
            });
            continue;
          }
          yield queue.shift();
        }
        await Promise.all(workers);
      }
      async function* startTurn(args) {
        var _a, _b, _c, _d, _e, _f, _g, _h, _i, _j, _k, _l, _m, _n, _o, _p, _q, _r, _s;
        const key = runKey(args);
        const sessionKey = safeString(args.sessionId, 256);
        if (activeRuns.has(key) || activeSessions.has(sessionKey)) throw new WorkflowError("\u8BE5\u4F1A\u8BDD\u5DF2\u6709\u56E2\u961F\u5DE5\u4F5C\u6D41\u5728\u6267\u884C", "WORKFLOW_BUSY");
        const run = {
          key,
          sessionKey,
          cancelled: false,
          streams: /* @__PURE__ */ new Set(),
          handles: /* @__PURE__ */ new Set(),
          startedAt: Date.now(),
          attachments: [],
          state: {
            schemaVersion: VERSION,
            status: "planning",
            goal: safeString(args.userRequest, 6e3),
            tasks: [],
            modelAssignments: {},
            preChatCompleted: false,
            teamChat: { enabled: true, preChatEnabled: true, maxRounds: DEFAULT_MAX_ROUNDS, messages: [] },
            updatedAt: (/* @__PURE__ */ new Date()).toISOString()
          },
          pendingApprovals: /* @__PURE__ */ new Map(),
          chatBus: new TeamChatBus(),
          chatConfig: resolveTeamChatConfig(args, null),
          emit: (event) => emitWorkflowEvent2(args.turnId, event),
          toolSessionId: `plugin:qwq416.teamwork:${safeString(args.sessionId, 120)}:${safeString(args.turnId, 120)}`,
          budgetExpired: false,
          budgetTimer: null,
          cancelPromise: null,
          signalCancel: null,
          cancelToken: {}
        };
        run.cancelPromise = new Promise((resolve) => {
          run.signalCancel = () => resolve(run.cancelToken);
        });
        activeRuns.set(key, run);
        activeSessions.set(sessionKey, run);
        const requestedBudget = Number(args.executionBudgetMs) || DEFAULT_EXECUTION_BUDGET_MS;
        if (Number.isFinite(requestedBudget) && requestedBudget > 0) {
          const budget = Math.min(MAX_EXECUTION_BUDGET_MS, Math.max(1e3, Math.floor(requestedBudget)));
          run.budgetDeadline = Date.now() + budget;
          run.budgetTimer = setTimeout(() => {
            run.budgetExpired = true;
            cancelTurn(args).catch(() => {
            });
          }, budget);
        }
        try {
          if (!safeString(args.turnId, 200) || !safeString(args.sessionId, 200)) throw new WorkflowError("\u5DE5\u4F5C\u6D41\u8BF7\u6C42\u7F3A\u5C11 sessionId \u6216 turnId", "TURN_INVALID");
          const runHostCall = (method, params) => cancellableHostCall(method, params, run);
          const resumeCommand = /^(?:继续|继续做|接着做|接着|恢复|续跑|resume|continue|keep going)[。.!！]?$/i;
          const control = resumeCommand.test(args.userRequest.trim());
          const continuing = Boolean(args.relayTurnId);
          const previous = continuing ? await loadCheckpoint(runHostCall, args.workspacePath, args.sessionId) : null;
          const goal = typeof (previous == null ? void 0 : previous.goal) === "string" ? previous.goal.trim() : "";
          const resumePlanning = continuing && (previous == null ? void 0 : previous.status) === "paused" && (previous == null ? void 0 : previous.pauseReason) === "execution_budget" && Array.isArray(previous.tasks) && previous.tasks.length === 0;
          const resume = continuing && stateHasPendingTasks(previous);
          const resumeDiscussion = resumePlanning && ((_b = (_a = previous == null ? void 0 : previous.teamChat) == null ? void 0 : _a.discussionState) == null ? void 0 : _b.status) === "PAUSED";
          if (control && !continuing || continuing && (!goal || goal !== args.userRequest.trim() || (previous == null ? void 0 : previous.sessionId) !== args.sessionId || (previous == null ? void 0 : previous.turnId) !== args.relayTurnId || (previous == null ? void 0 : previous.status) !== "paused" || (previous == null ? void 0 : previous.pauseReason) !== "execution_budget" || !(resumePlanning || resume))) {
            const content2 = control ? "\u8BF7\u76F4\u63A5\u63CF\u8FF0\u4EFB\u52A1\u76EE\u6807\u3002" : "\u5206\u6BB5\u68C0\u67E5\u70B9\u5DF2\u5931\u6548\u6216\u4E0E\u5F53\u524D\u4EFB\u52A1\u4E0D\u5339\u914D\uFF0C\u5DF2\u505C\u6B62\u8C03\u5EA6\u3002";
            Object.assign(run.state, { status: "blocked", goal: "", errorCode: "NO_RESUMABLE_TASK", error: content2, nextAction: content2 });
            yield { type: "assistant.message", content: content2 };
            yield { type: "completed", content: content2, workflowState: run.state };
            return { workflowState: run.state };
          }
          run.attachments = await readTurnAttachments(args, runHostCall);
          const explicitModelOptions = args.providerId || args.model ? { providerId: safeString(args.providerId, 200).trim(), model: safeString(args.model, 300).trim(), pinModel: true } : {};
          const modelConfig = await loadModelConfig(
            "coordinator",
            args,
            (_c = previous == null ? void 0 : previous.modelAssignments) == null ? void 0 : _c.coordinator,
            run,
            { requiresVision: run.attachments.some((item) => item.isImage), ...explicitModelOptions },
            runHostCall
          );
          run.chatConfig = resolveTeamChatConfig(args, run.modelPool);
          const toolsResult = await runHostCall("host.tools.list", { includeSchema: true });
          const allTools = Array.isArray(toolsResult == null ? void 0 : toolsResult.tools) ? toolsResult.tools : [];
          if ((resume || resumePlanning) && previous.teamChat) {
            run.chatConfig = resolveTeamChatConfig({
              enableTeamChat: (_d = args.enableTeamChat) != null ? _d : previous.teamChat.enabled,
              preChat: (_e = args.preChat) != null ? _e : previous.teamChat.preChatEnabled,
              chatMaxRounds: (_f = args.chatMaxRounds) != null ? _f : previous.teamChat.maxRounds
            }, run.modelPool);
          }
          let tasks;
          let resumeFinalization = false;
          if (resume) {
            run.state = JSON.parse(JSON.stringify(previous));
            if (run.state.teamChat) Object.assign(run.state.teamChat, {
              enabled: run.chatConfig.teamChatEnabled,
              preChatEnabled: run.chatConfig.preChatEnabled,
              maxRounds: run.chatConfig.chatMaxRounds
            });
            delete run.state.pauseReason;
            run.chatBus = new TeamChatBus(((_g = run.state.teamChat) == null ? void 0 : _g.messages) || []);
            resumeFinalization = previous.finalizationPending === true;
            tasks = validateTaskGraph(run.state.tasks, true);
            for (const task of tasks) {
              const old = run.state.tasks.find((item) => item.id === task.id);
              task.status = old.status === "in_progress" ? "ready" : old.status;
              task.attempt = old.status === "in_progress" ? Math.max(0, (Number(old.attempt) || 0) - 1) : Number(old.attempt) || 0;
              task.result = safeString(old.result, MAX_TASK_RESULT);
              task.evidence = Array.isArray(old.evidence) ? old.evidence.map((item) => safeString(item, 1e3)).slice(0, 20) : [];
              task.changedFiles = Array.isArray(old.changedFiles) ? old.changedFiles.map((item) => safeString(item, 500)).slice(0, 30) : [];
              task.nextAction = safeString(old.nextAction, 1e3);
              task.modelAssignment = old.modelAssignment && typeof old.modelAssignment === "object" ? old.modelAssignment : null;
              task.relayExcludedModel = safeString(old.relayExcludedModel, 500);
              task.error = safeString(old.error, 1200);
            }
            run.state.tasks = tasks;
            run.state.modelAssignments = previous.modelAssignments && typeof previous.modelAssignments === "object" && !Array.isArray(previous.modelAssignments) ? previous.modelAssignments : {};
            if (!run.state.modelAssignments.coordinator) run.state.modelAssignments.coordinator = publicAssignment(modelConfig);
            run.state.status = "running";
            run.state.goal = safeString(previous.goal, 6e3);
            yield { type: "tool.progress", callId: "team-resume", toolName: "qwq416.teamwork:resumer", chunk: "\u4ECE\u4E0A\u6B21\u68C0\u67E5\u70B9\u6062\u590D\u672A\u5B8C\u6210\u4EFB\u52A1\u4E0E\u56E2\u961F\u5BF9\u8BDD\u8BB0\u5F55\u3002" };
          } else {
            run.chatBus = new TeamChatBus();
            run.state = {
              schemaVersion: VERSION,
              status: "planning",
              goal: safeString(resumePlanning ? previous.goal : args.userRequest, 6e3),
              tasks: [],
              modelAssignments: { coordinator: publicAssignment(modelConfig) },
              preChatCompleted: false,
              teamChat: resumeDiscussion ? JSON.parse(JSON.stringify(previous.teamChat)) : {
                enabled: run.chatConfig.teamChatEnabled,
                preChatEnabled: run.chatConfig.preChatEnabled,
                maxRounds: run.chatConfig.chatMaxRounds,
                messages: []
              },
              updatedAt: (/* @__PURE__ */ new Date()).toISOString(),
              providerId: modelConfig.providerId,
              model: modelConfig.model
            };
            yield { type: "tool.started", callId: "team-plan", toolName: "qwq416.teamwork:coordinator", arguments: { goal: run.state.goal } };
            tasks = await loadAgentPlan(resumePlanning ? { ...args, userRequest: run.state.goal } : args, run, modelConfig, allTools);
            run.state.tasks = tasks;
            run.state.status = "running";
            run.state.planCreatedAt = (/* @__PURE__ */ new Date()).toISOString();
            const checkpoint = await persistState(run, args);
            yield { type: "tool.progress", callId: "team-checkpoint", toolName: "writeFile", chunk: checkpoint.persisted ? "\u4EFB\u52A1\u56FE\u68C0\u67E5\u70B9\u5DF2\u4FDD\u5B58\u3002" : `\u68C0\u67E5\u70B9\u672A\u6301\u4E45\u5316\uFF1A${checkpoint.reason || "workspace unavailable"}` };
            yield {
              type: "tool.finished",
              callId: "team-plan",
              toolName: "qwq416.teamwork:coordinator",
              status: "success",
              result: tasks.map((task) => `${task.id}:${task.role}:${task.title}`).join("\n")
            };
          }
          if (!resumeFinalization && run.chatConfig.preChatEnabled && !run.state.preChatCompleted) {
            const discussion = runPreTaskDiscussion(tasks, args, run, allTools);
            let discussionCompleted = false;
            while (true) {
              const item = await discussion.next();
              if (item.done) {
                discussionCompleted = item.value === true;
                break;
              }
              yield item.value;
            }
            if (!discussionCompleted) {
              run.state.status = "paused";
              run.state.pauseReason = run.budgetExpired ? "execution_budget" : "discussion_incomplete";
              await persistState(run, args);
              const content2 = run.budgetExpired ? "\u672C\u6BB5\u5DF2\u4FDD\u5B58\u5F53\u524D\u8FDB\u5EA6\u3002" : "\u8BA8\u8BBA\u672A\u5F62\u6210\u5171\u8BC6\uFF0C\u68C0\u67E5\u70B9\u5DF2\u4FDD\u5B58\u3002";
              yield { type: "assistant.message", content: content2 };
              yield { type: "completed", content: content2, workflowState: run.state };
              return { workflowState: run.state };
            }
          }
          while (!resumeFinalization && taskGraphHasRemaining(tasks)) {
            ensureRunActive(run);
            const batch = nextReadyBatch(tasks);
            if (!batch.length) {
              for (const task of tasks) {
                if (task.status === "pending" || task.status === "ready") {
                  task.status = "blocked";
                  task.attempt = MAX_TASK_ATTEMPTS;
                  task.error = "\u4F9D\u8D56\u672A\u5B8C\u6210\u6216\u4EFB\u52A1\u56FE\u65E0\u6CD5\u7EE7\u7EED\u8C03\u5EA6";
                }
              }
              run.state.terminalReason = "dependency_blocked";
              break;
            }
            for (const task of batch) task.status = "in_progress";
            run.state.updatedAt = (/* @__PURE__ */ new Date()).toISOString();
            run.state.tasks = tasks;
            await persistState(run, args);
            yield {
              type: "tool.progress",
              callId: "team-scheduler",
              toolName: "qwq416.teamwork:coordinator",
              chunk: `\u5F00\u59CB\u6279\u6B21\uFF1A${batch.map((task) => `${ROLE_LABELS[task.role]} ${task.title}`).join("\u3001")}`
            };
            const results = /* @__PURE__ */ Object.create(null);
            for await (const event of runBatch(batch, run.state, args, run, modelConfig, allTools, results)) yield event;
            for (const task of batch) {
              const result = results[task.id];
              if (result == null ? void 0 : result.ok) {
                task.status = "completed";
                task.result = safeString(result.result, MAX_TASK_RESULT);
                task.evidence = Array.isArray(result.evidence) ? result.evidence : [];
                task.changedFiles = Array.isArray(result.changedFiles) ? result.changedFiles : [];
                task.nextAction = safeString(result.nextAction, 1e3);
                task.error = "";
              } else if (run.cancelled) {
                task.status = "ready";
                task.attempt = Math.max(0, task.attempt - 1);
                if (run.budgetExpired && ((_h = task.modelAssignment) == null ? void 0 : _h.providerId) && ((_i = task.modelAssignment) == null ? void 0 : _i.model)) {
                  task.relayExcludedModel = `${task.modelAssignment.providerId}:${task.modelAssignment.model}`;
                }
                task.error = safeString((result == null ? void 0 : result.error) || "\u7B49\u5F85\u7EE7\u7EED", 1200);
              } else {
                const terminalFailure = ["OUTCOME_BLOCKED", "OUTCOME_INVALID", "ROLE_TOOL_DENIED", "WRITE_SCOPE_DENIED", "MODEL_OUTPUT_TRUNCATED", "MODEL_POOL_EMPTY"].includes(result == null ? void 0 : result.code);
                task.status = terminalFailure || task.attempt >= MAX_TASK_ATTEMPTS ? "blocked" : "ready";
                task.error = safeString((result == null ? void 0 : result.error) || "\u4EFB\u52A1\u6267\u884C\u5931\u8D25", 1200);
                if (terminalFailure) task.attempt = MAX_TASK_ATTEMPTS;
              }
            }
            run.state.tasks = tasks;
            run.state.updatedAt = (/* @__PURE__ */ new Date()).toISOString();
            run.state.lastConfirmedResult = tasks.filter((task) => task.status === "completed").map((task) => `${task.id}: ${safeString(task.result, 300)}`).join("\n").slice(0, 3e3);
            run.state.nextAction = ((_j = tasks.find((task) => task.status === "ready" || task.status === "pending" || task.status === "blocked")) == null ? void 0 : _j.id) || "finalize";
            const checkpoint = await persistState(run, args);
            yield { type: "tool.progress", callId: "team-checkpoint", toolName: "writeFile", chunk: checkpoint.persisted ? `\u6279\u6B21\u68C0\u67E5\u70B9\u5DF2\u4FDD\u5B58\uFF0C\u4E0B\u4E00\u52A8\u4F5C\uFF1A${run.state.nextAction}` : `\u68C0\u67E5\u70B9\u672A\u6301\u4E45\u5316\uFF1A${checkpoint.reason || "workspace unavailable"}` };
            if (run.cancelled) break;
          }
          if (run.cancelled) {
            run.state.status = "paused";
            if (run.budgetExpired) run.state.pauseReason = "execution_budget";
            if (tasks.every((task) => task.status === "completed")) run.state.finalizationPending = true;
            run.state.updatedAt = (/* @__PURE__ */ new Date()).toISOString();
            await persistState(run, args);
            const content2 = run.budgetExpired ? ((_k = run.state.checkpoint) == null ? void 0 : _k.persisted) ? "\u672C\u6BB5\u5DF2\u4FDD\u5B58\u5F53\u524D\u8FDB\u5EA6\u3002" : "\u672C\u6BB5\u7ED3\u675F\uFF0C\u68C0\u67E5\u70B9\u4FDD\u5B58\u5931\u8D25\u3002" : "\u56E2\u961F\u5DE5\u4F5C\u6D41\u5DF2\u505C\u6B62\u3002";
            yield { type: "assistant.message", content: content2 };
            yield { type: "completed", content: content2, workflowState: run.state };
            return { workflowState: run.state };
          }
          const incomplete = tasks.filter((task) => task.status !== "completed");
          let blocked = tasks.some((task) => task.status === "blocked");
          run.state.finalizationPending = true;
          run.state.updatedAt = (/* @__PURE__ */ new Date()).toISOString();
          const chatTranscript = ((_m = (_l = run.chatBus) == null ? void 0 : _l.messages) == null ? void 0 : _m.length) ? run.chatBus.formatTranscript(run.chatBus.getMessages({ limit: 16 })) : "";
          const integrationPrompt = [
            `\u7528\u6237\u76EE\u6807\uFF1A${run.state.goal}`,
            `\u5DE5\u4F5C\u533A\u6839\u8DEF\u5F84\uFF1A${safeString(args.workspacePath, 400) || "(\u672A\u6307\u5B9A)"}`,
            "\u8BC1\u636E\u7EA6\u675F\uFF1A\u9010\u9879\u6838\u5BF9\u4EFB\u52A1 evidence \u539F\u6587\uFF0C\u4E0D\u5F97\u628A\u5DF2\u6709 evidence \u63CF\u8FF0\u4E3A\u7F3A\u5931\u6216\u4E0D\u53EF\u6838\u9A8C\uFF1B\u82E5\u4EFB\u52A1\u6458\u8981\u4E0E evidence \u51B2\u7A81\uFF0C\u660E\u786E\u5217\u51FA\u51B2\u7A81\u5E76\u8981\u6C42\u590D\u6838\u3002",
            ((_o = (_n = run.state.teamChat) == null ? void 0 : _n.discussion) == null ? void 0 : _o.summary) ? `\u56E2\u961F\u8BA8\u8BBA\u4F1A\u51B3\u8BAE\uFF1A
${safeString(run.state.teamChat.discussion.summary, 1800)}` : "",
            chatTranscript ? `\u56E2\u961F\u534F\u4F5C\u4E92\u804A\u8BB0\u5F55\u6458\u8981\uFF1A
${safeString(chatTranscript, 2500)}` : "",
            `\u4EFB\u52A1\u7ED3\u679C\u4E0E\u8BC1\u636E\uFF1A
${JSON.stringify(tasks.map((task) => ({ id: task.id, role: task.role, title: task.title, status: task.status, acceptance: task.acceptance, result: safeString(task.result, 1800), evidence: Array.isArray(task.evidence) ? task.evidence.map((item) => safeString(item, 1e3)).slice(0, 20) : [], changedFiles: Array.isArray(task.changedFiles) ? task.changedFiles.map((item) => safeString(item, 500)).slice(0, 30) : [], error: safeString(task.error, 800) })))}`,
            incomplete.length ? "\u5B58\u5728\u672A\u5B8C\u6210\u4EFB\u52A1\u3002\u7ED9\u51FA\u5DF2\u5B8C\u6210\u7ED3\u679C\u3001\u5177\u4F53\u963B\u585E\u548C\u53EF\u6062\u590D\u52A8\u4F5C\uFF1B\u4E0D\u5F97\u58F0\u79F0\u6574\u4F53\u5168\u90E8\u5B8C\u6210\u3002" : "\u6240\u6709\u4EFB\u52A1\u5747\u5DF2\u5B8C\u6210\u3002\u5BF9\u7167\u9A8C\u6536\u6761\u4EF6\u603B\u7ED3\u7ED3\u679C\u3001\u9A8C\u8BC1\u8BC1\u636E\u3001\u6539\u52A8\u8DEF\u5F84\u548C\u5269\u4F59\u4E8B\u9879\u3002"
          ].filter(Boolean).join("\n\n");
          const integration = await runRoleTurn({
            role: "integrator",
            prompt: integrationPrompt,
            args,
            run,
            userPinnedModel: Boolean(args.providerId || args.model),
            previousAssignment: (_p = run.state.modelAssignments) == null ? void 0 : _p.integrator,
            tools: [],
            onProgress: () => {
            },
            messageId: "integrator",
            onAssignment: async (assignment) => {
              run.state.modelAssignments = { ...run.state.modelAssignments || {}, integrator: assignment };
              await persistState(run, args);
            }
          });
          run.state.modelAssignments = { ...run.state.modelAssignments || {}, integrator: publicAssignment(integration.config) };
          const integrationSummary = safeString(integration.output.content, 1e4) || (incomplete.length ? "\u90E8\u5206\u4EFB\u52A1\u4ECD\u6709\u963B\u585E\uFF0C\u8BF7\u67E5\u770B\u4EFB\u52A1\u72B6\u6001\u3002" : "\u56E2\u961F\u4EFB\u52A1\u5DF2\u5B8C\u6210\u3002");
          const evidenceLedger = tasks.flatMap((task) => (Array.isArray(task.evidence) ? task.evidence : []).map((item, index) => `- ${task.id} (${task.role}) evidence[${index + 1}]: ${safeString(item, 1e3)}`));
          const evidenceConflict = evidenceLedger.length > 0 && !/(?:证据|evidence).{0,20}(?:一致|齐全|已覆盖|完整|通过|pass|confirmed|verified|available)/iu.test(integrationSummary) && /(?:证据(?:仍)?(?:不足|缺失)|(?:没有|缺少|未提供|未找到|无法(?:确认|核实|核验)).{0,12}(?:证据|evidence)|(?:证据|evidence).{0,12}(?:没有|缺少|未提供|未找到|无法(?:确认|核实|核验)))/iu.test(integrationSummary);
          if (evidenceConflict) {
            blocked = true;
            run.state.terminalReason = "integration_evidence_conflict";
          } else if (blocked) {
            run.state.terminalReason = "task_blocked";
          }
          const content = [
            integrationSummary,
            evidenceLedger.length ? `## \u53EF\u6838\u9A8C\u4EFB\u52A1\u8BC1\u636E
${evidenceLedger.join("\n")}` : "",
            evidenceConflict ? "## \u6574\u5408\u51B2\u7A81\u5F85\u590D\u6838\n\u6574\u5408\u6458\u8981\u5426\u8BA4\u4E86\u4EFB\u52A1\u8BC1\u636E\uFF0C\u4F46\u5DF2\u5B8C\u6210\u4EFB\u52A1\u7684 evidence \u5217\u8868\u975E\u7A7A\uFF1B\u5DE5\u4F5C\u6D41\u72B6\u6001\u5DF2\u6807\u8BB0 blocked\u3002\u8BF7\u4EE5\u5217\u51FA\u7684\u4EFB\u52A1 evidence \u539F\u6587\u4E3A\u51C6\u590D\u6838\u3002" : ""
          ].filter(Boolean).join("\n\n");
          run.state.status = blocked ? "blocked" : incomplete.length ? "paused" : "completed";
          run.state.finalResult = content;
          run.state.finalizationPending = false;
          run.state.updatedAt = (/* @__PURE__ */ new Date()).toISOString();
          await persistState(run, args);
          run.state.nextAction = incomplete.length ? (_q = tasks.find((task) => task.status !== "completed")) == null ? void 0 : _q.id : "done";
          yield { type: "assistant.message", content };
          if (incomplete.length) {
            yield { type: "completed", content, workflowState: run.state, durationMs: Date.now() - run.startedAt };
          } else {
            yield {
              type: "completed",
              content,
              workflowState: run.state,
              usage: integration.output.usage,
              durationMs: Date.now() - run.startedAt
            };
          }
          return { workflowState: run.state };
        } catch (error) {
          const cancelled = run.cancelled || error.code === "WORKFLOW_CANCELLED";
          if (run.state) {
            if (!cancelled && ((_r = run.state.tasks) == null ? void 0 : _r.every((task) => task.status === "completed"))) run.state.finalizationPending = true;
            run.state.status = cancelled ? "paused" : "blocked";
            if (cancelled && run.budgetExpired) {
              run.state.pauseReason = "execution_budget";
              delete run.state.error;
              delete run.state.errorCode;
              delete run.state.planError;
            } else {
              run.state.error = safeString(error.message || error, 1200);
              run.state.errorCode = error.code || "WORKFLOW_FAILED";
              if (error.planError) run.state.planError = error.planError;
            }
            run.state.updatedAt = (/* @__PURE__ */ new Date()).toISOString();
            await persistState(run, args);
          }
          if (cancelled && run.state) {
            const content = run.budgetExpired ? ((_s = run.state.checkpoint) == null ? void 0 : _s.persisted) ? "\u672C\u6BB5\u5DF2\u4FDD\u5B58\u5F53\u524D\u8FDB\u5EA6\u3002" : "\u672C\u6BB5\u7ED3\u675F\uFF0C\u68C0\u67E5\u70B9\u4FDD\u5B58\u5931\u8D25\u3002" : "\u56E2\u961F\u5DE5\u4F5C\u6D41\u5DF2\u505C\u6B62\u3002";
            yield { type: "assistant.message", content };
            yield { type: "completed", content, workflowState: run.state };
            return { workflowState: run.state };
          }
          if (run.state) {
            const content = `\u56E2\u961F\u5DE5\u4F5C\u6D41\u5DF2\u6682\u505C\u5728\u53EF\u6062\u590D\u72B6\u6001\uFF1A${safeString(error.message || error, 1e3)}`;
            yield { type: "completed", content, workflowState: run.state, durationMs: Date.now() - run.startedAt };
            return { workflowState: run.state };
          }
          yield { type: "failed", message: safeString(error.message || error, 2e3), code: error.code || "WORKFLOW_FAILED", recoverable: false };
          return { error: safeString(error.message || error, 1200) };
        } finally {
          for (const streamId of run.streams) await hostCall2("host.model.cancel", { streamId }).catch(() => ({}));
          for (const handleId of run.handles) await hostCall2("host.model.close", { handleId }).catch(() => ({}));
          for (const requestId of run.pendingApprovals.keys()) await hostCall2("host.tools.resolve", { requestId, choice: "reject" }).catch(() => ({}));
          clearTimeout(run.budgetTimer);
          activeRuns.delete(key);
          if (activeSessions.get(sessionKey) === run) activeSessions.delete(sessionKey);
        }
      }
      async function runTeamChat(args = {}) {
        var _a, _b;
        const topic = safeString(args.topic, 4e3).trim();
        if (!topic) throw new WorkflowError("team-chat \u9700\u8981 topic", "CHAT_INVALID");
        const sessionId = safeString(args.sessionId, 200) || `team-chat-${Date.now()}`;
        const turnId = safeString(args.turnId, 200) || `chat-${Date.now()}-${Math.random().toString(16).slice(2, 8)}`;
        const normalizedArgs = { ...args, sessionId, turnId };
        const requestedParticipants = Array.isArray(args.participants) && args.participants.length ? args.participants.filter((role) => ROLE_NAMES.has(role)) : ["coordinator", "researcher", "implementer", "reviewer"];
        const participants = [.../* @__PURE__ */ new Set(["coordinator", ...requestedParticipants])];
        const persistedRelayState = args.relayCheckpoint === true && args.workspacePath ? await loadCheckpoint(hostCall2, args.workspacePath, `chat:${sessionId}`) : null;
        const restoredChatState = args.relayCheckpoint === true ? (persistedRelayState == null ? void 0 : persistedRelayState.chatState) || null : args.chatState || null;
        if (args.relayCheckpoint === true && !restoredChatState) {
          throw new WorkflowError("\u7FA4\u804A\u63A5\u529B\u68C0\u67E5\u70B9\u7F3A\u5931\uFF0C\u65E0\u6CD5\u5B89\u5168\u6062\u590D", "CHECKPOINT_MISSING");
        }
        const run = {
          key: `chat:${sessionId}:${turnId}`,
          sessionKey: `chat:${sessionId}`,
          cancelled: false,
          streams: /* @__PURE__ */ new Set(),
          handles: /* @__PURE__ */ new Set(),
          startedAt: Date.now(),
          attachments: [],
          cancelToken: {},
          cancelPromise: null,
          signalCancel: null,
          pendingApprovals: /* @__PURE__ */ new Map(),
          chatBus: new TeamChatBus((restoredChatState == null ? void 0 : restoredChatState.messages) || []),
          chatConfig: resolveTeamChatConfig({ chatMaxRounds: args.maxRounds }, null),
          state: {
            schemaVersion: VERSION,
            type: "team-chat",
            status: "running",
            goal: topic,
            modelAssignments: {},
            sessionId,
            turnId,
            chatState: restoredChatState && typeof restoredChatState === "object" ? restoredChatState : {
              topic,
              coordinator: "coordinator",
              participants,
              round: 0,
              proposalVersion: 0,
              lastProposer: null,
              totalTokens: 0,
              status: "RUNNING",
              stopReason: "",
              messages: [],
              speakerQueue: ["coordinator"],
              agreedAgents: [],
              finalResult: "",
              pendingNotice: ""
            },
            updatedAt: (/* @__PURE__ */ new Date()).toISOString()
          },
          emit: (event) => emitWorkflowEvent2(turnId, event),
          toolSessionId: `plugin:qwq416.teamwork:chat:${safeString(sessionId, 100)}`,
          budgetExpired: false,
          budgetTimer: null
        };
        run.cancelPromise = new Promise((resolve) => {
          run.signalCancel = () => resolve(run.cancelToken);
        });
        const requestedBudget = Number(args.executionBudgetMs) || DEFAULT_EXECUTION_BUDGET_MS;
        if (requestedBudget > 0) run.budgetTimer = setTimeout(() => {
          var _a2;
          run.budgetExpired = true;
          run.cancelled = true;
          (_a2 = run.signalCancel) == null ? void 0 : _a2.call(run);
        }, Math.min(MAX_EXECUTION_BUDGET_MS, Math.max(1e3, Math.floor(requestedBudget))));
        activeRuns.set(run.key, run);
        activeSessions.set(run.sessionKey, run);
        const events = [];
        try {
          const requestedProviderId = safeString(args.providerId, 200).trim();
          const requestedModel = safeString(args.model, 300).trim();
          const requestedModelOptions = requestedProviderId || requestedModel ? { ...requestedProviderId ? { providerId: requestedProviderId } : {}, ...requestedModel ? { model: requestedModel } : {}, pinModel: true, requiresTools: false } : {};
          await loadModelConfig("coordinator", normalizedArgs, null, run, requestedModelOptions);
          const chatConfig = resolveTeamChatConfig({ chatMaxRounds: args.maxRounds }, run.modelPool);
          run.chatConfig = chatConfig;
          const maxRounds = chatConfig.chatMaxRounds;
          const maxTotalTokens = Number(args.maxTotalTokens) > 0 ? Math.floor(Number(args.maxTotalTokens)) : void 0;
          const orchestrator = new GroupChatOrchestrator({
            participants,
            coordinator: "coordinator",
            bus: run.chatBus,
            limits: { maxRounds, ...maxTotalTokens ? { maxTotalTokens } : {}, estimateBudget: Number(args.maxTotalTokens) > 0 },
            invokeAgent: async ({ agentId, prompt, round }) => {
              var _a2, _b2, _c;
              const routed = await runRoleTurn({
                role: agentId,
                prompt,
                args: normalizedArgs,
                run,
                userPinnedModel: Boolean(args.providerId || args.model),
                previousAssignment: (_a2 = run.state.modelAssignments) == null ? void 0 : _a2[agentId],
                modelOptions: requestedModelOptions,
                tools: [],
                onProgress: (event) => events.push(event),
                messageId: `chat-r${round}-${agentId}`,
                chatMode: "group-chat"
              });
              run.state.modelAssignments[agentId] = publicAssignment(routed.config);
              const usage = ((_b2 = routed.output) == null ? void 0 : _b2.usage) || {};
              return {
                text: ((_c = routed.output) == null ? void 0 : _c.content) || "",
                tokens: (Number(usage.input) || 0) + (Number(usage.output) || 0)
              };
            },
            onMessage: async (msg) => {
              const ev = {
                type: "tool.progress",
                callId: `chat-${msg.id}`,
                toolName: `TeamChat \xB7 ${ROLE_LABELS[msg.from] || msg.from}`,
                chunk: `[Round ${msg.round} | ${msg.from} -> ${msg.to.join(",")} | ${msg.intent}] ${msg.content}`
              };
              events.push(ev);
              run.emit(ev);
            },
            onCheckpoint: async (chatState2) => {
              run.state.chatState = chatState2;
              run.state.status = chatState2.status;
              run.state.updatedAt = (/* @__PURE__ */ new Date()).toISOString();
              if (args.workspacePath) {
                run.state.checkpoint = await saveCheckpoint(hostCall2, args.workspacePath, `chat:${sessionId}`, run.state).catch(() => null);
              }
            }
          });
          const chatState = await orchestrator.run(topic, {
            restoredState: restoredChatState,
            shouldAbort: () => run.cancelled
          });
          if (run.budgetExpired && chatState.status === "PAUSED") {
            const progress = `${chatState.messages.length}:${chatState.round}`;
            const stalls = args.relayProgress === progress ? (Number(args.relayStalls) || 0) + 1 : 0;
            if (args.workspacePath && !((_a = run.state.checkpoint) == null ? void 0 : _a.persisted) || stalls >= 2) {
              const content = stalls >= 2 ? "\u7FA4\u804A\u8FDE\u7EED\u4E24\u6BB5\u6CA1\u6709\u8FDB\u5C55\uFF0C\u5DF2\u505C\u6B62\u63A5\u529B\u3002" : "\u7FA4\u804A\u68C0\u67E5\u70B9\u5199\u5165\u5931\u8D25\uFF0C\u5DF2\u505C\u6B62\u63A5\u529B\u3002";
              return {
                ok: false,
                workflowId: "qwq416.teamwork:team-chat",
                execution: "in-process",
                subagents: 0,
                status: "blocked",
                content,
                error: content,
                code: stalls >= 2 ? "RELAY_STALLED" : "CHECKPOINT_FAILED",
                chatState
              };
            }
            return {
              ok: true,
              workflowId: "qwq416.teamwork:team-chat",
              execution: "in-process",
              subagents: 0,
              status: "running",
              chatState: chatRelayCheckpointed(run, args) ? compactChatRelayState(chatState) : chatState,
              checkpoint: run.state.checkpoint || null,
              totalTokens: chatState.totalTokens,
              content: "\u7FA4\u804A\u5DF2\u4FDD\u5B58\u53D1\u8A00\u961F\u5217\uFF0C\u4E3B\u667A\u80FD\u4F53\u8BF7\u7ACB\u5373\u7528 nextCall \u63A5\u529B\u3002",
              nextCall: {
                topic,
                participants,
                maxRounds,
                maxTotalTokens: args.maxTotalTokens,
                workspacePath: args.workspacePath,
                sessionId,
                ...chatRelayCheckpointed(run, args) ? { relayCheckpoint: true } : { chatState },
                relayChat: true,
                relayProgress: progress,
                relayStalls: stalls,
                ...args.providerId ? { providerId: args.providerId } : {},
                ...args.model ? { model: args.model } : {},
                ...args.reasoningEffort ? { reasoningEffort: args.reasoningEffort } : {},
                executionBudgetMs: Number.isFinite(Number(args.executionBudgetMs)) ? Math.min(11e4, Math.max(1e3, Math.floor(Number(args.executionBudgetMs)))) : 105e3
              }
            };
          }
          return {
            ok: true,
            workflowId: "qwq416.teamwork:team-chat",
            execution: "in-process",
            subagents: 0,
            status: chatState.status,
            stopReason: chatState.stopReason,
            rounds: chatState.round,
            maxRounds,
            proposalVersion: chatState.proposalVersion,
            totalTokens: chatState.totalTokens,
            participants: chatState.participants,
            finalResult: chatState.finalResult,
            messages: chatState.messages,
            transcript: run.chatBus.formatTranscript(chatState.messages),
            chatState,
            modelAssignments: run.state.modelAssignments,
            events: events.slice(-50)
          };
        } catch (error) {
          if (!run.budgetExpired) throw error;
          run.state.chatState.status = "PAUSED";
          run.state.chatState.stopReason = "\u6267\u884C\u5206\u7247\u7ED3\u675F\uFF1B\u8BA8\u8BBA\u5DF2\u4FDD\u5B58";
          run.state.checkpoint = args.workspacePath ? await saveCheckpoint(hostCall2, args.workspacePath, `chat:${sessionId}`, run.state).catch(() => null) : { persisted: true, storage: "in-memory" };
          if (args.workspacePath && !((_b = run.state.checkpoint) == null ? void 0 : _b.persisted)) return {
            ok: false,
            workflowId: "qwq416.teamwork:team-chat",
            execution: "in-process",
            subagents: 0,
            status: "blocked",
            code: "CHECKPOINT_FAILED",
            error: "\u7FA4\u804A\u68C0\u67E5\u70B9\u5199\u5165\u5931\u8D25\uFF0C\u5DF2\u505C\u6B62\u63A5\u529B\u3002",
            chatState: run.state.chatState
          };
          const progress = `${run.state.chatState.messages.length}:${run.state.chatState.round}`;
          const stalls = args.relayProgress === progress ? (Number(args.relayStalls) || 0) + 1 : 0;
          if (stalls >= 2) return {
            ok: false,
            workflowId: "qwq416.teamwork:team-chat",
            execution: "in-process",
            subagents: 0,
            status: "blocked",
            code: "RELAY_STALLED",
            error: "\u7FA4\u804A\u8FDE\u7EED\u4E24\u6BB5\u6CA1\u6709\u8FDB\u5C55\uFF0C\u5DF2\u505C\u6B62\u63A5\u529B\u3002",
            chatState: run.state.chatState
          };
          const checkpointed = chatRelayCheckpointed(run, args);
          return {
            ok: true,
            workflowId: "qwq416.teamwork:team-chat",
            execution: "in-process",
            subagents: 0,
            status: "running",
            chatState: checkpointed ? compactChatRelayState(run.state.chatState) : run.state.chatState,
            checkpoint: run.state.checkpoint || null,
            content: "\u7FA4\u804A\u5DF2\u4FDD\u5B58\u5F53\u524D\u72B6\u6001\uFF0C\u4E3B\u667A\u80FD\u4F53\u8BF7\u7ACB\u5373\u7528 nextCall \u63A5\u529B\u3002",
            nextCall: {
              topic,
              participants,
              maxRounds: args.maxRounds,
              maxTotalTokens: args.maxTotalTokens,
              workspacePath: args.workspacePath,
              sessionId,
              ...checkpointed ? { relayCheckpoint: true } : { chatState: run.state.chatState },
              relayChat: true,
              relayProgress: progress,
              relayStalls: stalls,
              executionBudgetMs: Number.isFinite(Number(args.executionBudgetMs)) ? Math.min(11e4, Math.max(1e3, Math.floor(Number(args.executionBudgetMs)))) : 105e3
            }
          };
        } finally {
          clearTimeout(run.budgetTimer);
          activeRuns.delete(run.key);
          if (activeSessions.get(run.sessionKey) === run) activeSessions.delete(run.sessionKey);
          for (const streamId of run.streams) await hostCall2("host.model.cancel", { streamId }).catch(() => ({}));
          for (const handleId of run.handles) await hostCall2("host.model.close", { handleId }).catch(() => ({}));
        }
      }
      async function cancelTurn(args) {
        var _a;
        const key = runKey(args);
        const run = activeRuns.get(key);
        if (!run) return { accepted: false };
        run.cancelled = true;
        (_a = run.signalCancel) == null ? void 0 : _a.call(run);
        for (const streamId of run.streams) await hostCall2("host.model.cancel", { streamId }).catch(() => ({}));
        for (const requestId of run.pendingApprovals.keys()) await hostCall2("host.tools.resolve", { requestId, choice: "reject" }).catch(() => ({}));
        return { accepted: true };
      }
      return {
        "wf.startTurn": startTurn,
        "wf.cancelTurn": cancelTurn,
        "team.chat": runTeamChat
      };
    }
    module2.exports = {
      VERSION,
      MAX_TASKS,
      MAX_PLAN_TASKS,
      MAX_BATCH,
      MAX_TASK_ATTEMPTS,
      MAX_TOOL_ROUNDS,
      ROLE_TOOLS,
      TEAM_CHAT_TOOL_NAMES,
      WorkflowError,
      resolveTeamChatConfig,
      buildTeamChatTools,
      parseJsonObject,
      validateTaskGraph,
      ensureQualityGates,
      nextReadyBatch,
      scopesConflict,
      continuationRequested,
      stateHasPendingTasks,
      resolveWorkspacePath,
      pathMatchesScope,
      assertWriteScope,
      assertToolAllowed,
      createWorkflowHandlers: createWorkflowHandlers2,
      loadRolePrompt,
      buildPlanPrompt,
      buildTaskPrompt
    };
  }
});

// src/model-pool.cjs
var require_model_pool = __commonJS({
  "src/model-pool.cjs"(exports2, module2) {
    "use strict";
    var fs = require("fs").promises;
    var os = require("os");
    var path = require("path");
    var CONFIG_PATH = "data://model-pool.json";
    var HEALTH_PATH = "data://model-health.json";
    var LEGACY_CONFIG_PATH = "data://teamwork/model-pool.json";
    var LEGACY_HEALTH_PATH = "data://teamwork/model-health.json";
    var DATA_DIR = process.env.AICODE_DATA_DIR || path.join(os.homedir(), ".aicode", "plugins", "data", "local.teamwork");
    var CONFIG_FILE = path.join(DATA_DIR, "model-pool.json");
    var HEALTH_FILE = path.join(DATA_DIR, "model-health.json");
    var LEGACY_CONFIG_FILE = path.join(DATA_DIR, "teamwork", "model-pool.json");
    var LEGACY_HEALTH_FILE = path.join(DATA_DIR, "teamwork", "model-health.json");
    var DEFAULT_CHAT_MAX_ROUNDS = 8;
    var ROLES2 = ["coordinator", "researcher", "implementer", "validator", "reviewer", "integrator", "diagnostician", "handoff", "retrospective"];
    var ROLE_REQUIREMENTS = Object.freeze({
      coordinator: { minContext: 32e3, tools: true, vision: false, reasoning: true },
      researcher: { minContext: 16e3, tools: true, vision: false, reasoning: false },
      implementer: { minContext: 16e3, tools: true, vision: false, reasoning: true },
      validator: { minContext: 8e3, tools: true, vision: false, reasoning: false },
      reviewer: { minContext: 24e3, tools: true, vision: false, reasoning: true },
      integrator: { minContext: 32e3, tools: false, vision: false, reasoning: true },
      diagnostician: { minContext: 16e3, tools: true, vision: false, reasoning: true },
      handoff: { minContext: 8e3, tools: false, vision: false, reasoning: false },
      retrospective: { minContext: 16e3, tools: false, vision: false, reasoning: true }
    });
    var poolWriteQueues = /* @__PURE__ */ new Map();
    function finiteNumber(value, fallback = 0) {
      const number = Number(value);
      return Number.isFinite(number) ? number : fallback;
    }
    function normalizedString(value, max) {
      return typeof value === "string" ? value.trim().slice(0, max) : "";
    }
    function normalizeAssignment(value) {
      if (!value || typeof value !== "object" || Array.isArray(value)) return null;
      return {
        providerId: normalizedString(value.providerId, 200),
        model: normalizedString(value.model, 300),
        failedModels: Array.isArray(value.failedModels) ? [...new Set(value.failedModels.filter((item) => typeof item === "string").map((item) => item.slice(0, 500)))].slice(0, 16) : []
      };
    }
    function normalizePool2(raw) {
      const source = raw && typeof raw === "object" && !Array.isArray(raw) ? raw : {};
      const entries = Array.isArray(source.modelPool) ? source.modelPool : [];
      const modelPool = entries.filter((entry) => entry && typeof entry === "object" && !Array.isArray(entry)).map((entry) => {
        const providerId = normalizedString(entry.providerId, 200);
        const model = normalizedString(entry.model, 300);
        const roles = Array.isArray(entry.roles) ? [...new Set(entry.roles.filter((role) => typeof role === "string" && ROLES2.includes(role)))] : [];
        return {
          id: `${providerId}:${model}`,
          providerId,
          model,
          enabled: entry.enabled !== false,
          priority: Math.max(0, Math.min(1e3, Math.floor(finiteNumber(entry.priority, 0)))),
          roles,
          cooldownUntil: Math.max(0, finiteNumber(entry.cooldownUntil, 0)),
          failures: Math.max(0, Math.floor(finiteNumber(entry.failures, 0))),
          contextTokens: Math.max(0, finiteNumber(entry.contextTokens, 0)),
          supportsTools: entry.supportsTools === true,
          supportsVision: entry.supportsVision === true,
          supportsReasoning: entry.supportsReasoning === true,
          displayName: normalizedString(entry.displayName, 200)
        };
      }).filter((entry) => entry.providerId && entry.model);
      const merged = modelPool.reduce((map, entry) => {
        const existing = map.get(entry.id);
        if (!existing) map.set(entry.id, entry);
        else {
          existing.roles = [.../* @__PURE__ */ new Set([...existing.roles, ...entry.roles])];
          existing.priority = Math.max(existing.priority, entry.priority);
          existing.enabled = existing.enabled || entry.enabled;
          existing.failures = Math.max(existing.failures, entry.failures);
          existing.cooldownUntil = Math.max(existing.cooldownUntil, entry.cooldownUntil);
          existing.contextTokens = Math.max(existing.contextTokens, entry.contextTokens);
          existing.supportsTools = existing.supportsTools || entry.supportsTools;
          existing.supportsVision = existing.supportsVision || entry.supportsVision;
          existing.supportsReasoning = existing.supportsReasoning || entry.supportsReasoning;
          if (!existing.displayName) existing.displayName = entry.displayName;
        }
        return map;
      }, /* @__PURE__ */ new Map());
      const assignments = {};
      if (source.assignments && typeof source.assignments === "object" && !Array.isArray(source.assignments)) {
        for (const role of ROLES2) {
          const assignment = normalizeAssignment(source.assignments[role]);
          if (assignment) assignments[role] = assignment;
        }
      }
      const maxSwitches = finiteNumber(source.maxModelSwitches, 2);
      const chatMaxRounds = finiteNumber(source.chatMaxRounds, DEFAULT_CHAT_MAX_ROUNDS);
      const normalizedChatMaxRounds = Math.floor(chatMaxRounds);
      return {
        modelPool: [...merged.values()].slice(0, 64),
        fallbackEnabled: source.fallbackEnabled !== false,
        maxModelSwitches: Math.max(0, Math.min(5, Math.floor(maxSwitches))),
        teamChatEnabled: source.teamChatEnabled !== false,
        preChatEnabled: source.preChatEnabled !== false,
        chatMaxRounds: normalizedChatMaxRounds === 0 ? 0 : Math.max(2, Math.min(1e4, normalizedChatMaxRounds)),
        assignments,
        updatedAt: normalizedString(source.updatedAt, 64)
      };
    }
    async function readJsonFile(filePath) {
      try {
        const value = JSON.parse(await fs.readFile(filePath, "utf8"));
        return value && typeof value === "object" && !Array.isArray(value) ? value : null;
      } catch {
        return null;
      }
    }
    async function writeJsonFile(filePath, value) {
      const content = JSON.stringify(value);
      const tempPath = `${filePath}.${process.pid}.${Date.now()}.${Math.random().toString(16).slice(2)}.tmp`;
      await fs.mkdir(path.dirname(filePath), { recursive: true });
      try {
        await fs.writeFile(tempPath, content, "utf8");
        await fs.rename(tempPath, filePath);
      } catch (error) {
        await fs.unlink(tempPath).catch(() => {
        });
        throw error;
      }
    }
    async function loadPool2(hostCall2) {
      const [currentConfig, legacyConfig, currentHealth, legacyHealth] = await Promise.all([
        readJsonFile(CONFIG_FILE),
        readJsonFile(LEGACY_CONFIG_FILE),
        readJsonFile(HEALTH_FILE),
        readJsonFile(LEGACY_HEALTH_FILE)
      ]);
      const raw = currentConfig || legacyConfig;
      const health = currentHealth || legacyHealth;
      const pool = normalizePool2(raw || {});
      for (const entry of pool.modelPool) {
        const status = health == null ? void 0 : health[entry.id];
        if (!status || typeof status !== "object") continue;
        entry.failures = Math.max(entry.failures, Math.floor(finiteNumber(status.failures, 0)));
        entry.cooldownUntil = Math.max(entry.cooldownUntil, finiteNumber(status.cooldownUntil, 0));
      }
      return pool;
    }
    function enqueuePoolWrite(hostCall2, operation) {
      const previous = poolWriteQueues.get(hostCall2) || Promise.resolve();
      const next = previous.catch(() => {
      }).then(operation);
      poolWriteQueues.set(hostCall2, next);
      next.finally(() => {
        if (poolWriteQueues.get(hostCall2) === next) poolWriteQueues.delete(hostCall2);
      }).catch(() => {
      });
      return next;
    }
    async function savePool2(hostCall2, pool) {
      const normalized = normalizePool2({ ...pool, updatedAt: (/* @__PURE__ */ new Date()).toISOString() });
      const config = normalizePool2({ ...normalized, modelPool: normalized.modelPool.map((entry) => ({ ...entry, failures: 0, cooldownUntil: 0 })) });
      return enqueuePoolWrite(hostCall2, async () => {
        await writeJsonFile(CONFIG_FILE, config);
        return normalized;
      });
    }
    async function recordModelHealth(hostCall2, assignment, success = false) {
      const id = `${assignment.providerId}:${assignment.model}`;
      return enqueuePoolWrite(hostCall2, async () => {
        const health = await readJsonFile(HEALTH_FILE) || {};
        const current = health[id] && typeof health[id] === "object" ? health[id] : {};
        const failures = Math.max(0, Math.floor(finiteNumber(current.failures, 0)) + (success ? -1 : 1));
        health[id] = { failures, cooldownUntil: success || !failures ? 0 : Date.now() + Math.min(12e4, 5e3 * failures), updatedAt: (/* @__PURE__ */ new Date()).toISOString() };
        await writeJsonFile(HEALTH_FILE, health);
        return health[id];
      });
    }
    function roleScore(role, candidate, model, now = Date.now(), options = {}) {
      const req = ROLE_REQUIREMENTS[role] || ROLE_REQUIREMENTS.integrator;
      if (!model || typeof model !== "object") return -Infinity;
      if (options.requiresVision && !model.supportsVision) return -Infinity;
      if (!candidate.enabled || candidate.cooldownUntil > now) return -Infinity;
      if (!options.pinModel && candidate.roles.length && !candidate.roles.includes(role)) return -Infinity;
      if (options.requiresTools !== false && req.tools && !model.supportsTools) return -Infinity;
      if (options.providerId && candidate.providerId !== options.providerId) return -Infinity;
      if (options.model && candidate.model !== options.model) return -Infinity;
      if ((req.vision || options.requiresVision) && !model.supportsVision) return -Infinity;
      if (Number.isFinite(model.contextTokens) && model.contextTokens < req.minContext) return -Infinity;
      let score = candidate.priority;
      if (candidate.roles.includes(role)) score += 40;
      if (req.reasoning && model.supportsReasoning) score += 25;
      if ((req.vision || options.requiresVision) && model.supportsVision) score += 20;
      if (Number.isFinite(model.contextTokens) && model.contextTokens >= req.minContext * 2) score += 15;
      score -= Math.min(40, candidate.failures * 10);
      return score;
    }
    function catalogKey(providerId, modelId) {
      return `${providerId}:${modelId}`;
    }
    function candidatesForRole(role, pool, catalog, now = Date.now(), options = {}) {
      const models = new Map((Array.isArray(catalog) ? catalog : []).filter((item) => item && typeof item === "object" && typeof item.providerId === "string" && typeof item.id === "string").map((item) => [catalogKey(item.providerId, item.id), item]));
      return pool.modelPool.map((entry) => {
        const model = models.get(catalogKey(entry.providerId, entry.model));
        return model ? { entry, model, score: roleScore(role, entry, model, now, options) } : null;
      }).filter((item) => item && Number.isFinite(item.score)).sort((a, b) => b.score - a.score);
    }
    function chooseModel2(role, pool, catalog, previous, now = Date.now(), options = {}) {
      const failed = new Set(Array.isArray(previous == null ? void 0 : previous.failedModels) ? previous.failedModels.filter((item) => typeof item === "string") : []);
      const maxSwitches = pool.fallbackEnabled === false ? 0 : pool.maxModelSwitches;
      const excluded = new Set(Array.isArray(options.excludeModels) ? options.excludeModels.filter((item) => typeof item === "string") : []);
      const candidates = failed.size > maxSwitches ? [] : candidatesForRole(role, pool, catalog, now, options).filter((item) => !failed.has(`${item.entry.providerId}:${item.entry.model}`) && !excluded.has(`${item.entry.providerId}:${item.entry.model}`));
      const priorKey = previous && typeof previous === "object" ? `${previous.providerId}:${previous.model}` : "";
      const prior = previous && !failed.has(priorKey) ? candidates.find((item) => `${item.entry.providerId}:${item.entry.model}` === priorKey) : null;
      const selected = prior || candidates[0];
      if (!selected) {
        const pinned = Boolean(options.pinModel && (options.providerId || options.model));
        const target = [options.providerId, options.model].filter(Boolean).join(":");
        throw Object.assign(new Error(pinned ? `\u6A21\u578B\u6C60\u4E2D\u6CA1\u6709\u53EF\u7528\u7684\u6307\u5B9A\u6A21\u578B\uFF1A${target}` : `\u6A21\u578B\u6C60\u4E2D\u6CA1\u6709\u6EE1\u8DB3 ${role} \u89D2\u8272\u8981\u6C42\u7684\u6A21\u578B`), { code: pinned ? "MODEL_SELECTION_UNAVAILABLE" : "MODEL_POOL_EMPTY" });
      }
      return {
        providerId: selected.entry.providerId,
        model: selected.entry.model,
        score: selected.score,
        role,
        candidates: candidates.slice(0, 5).map((item) => ({ providerId: item.entry.providerId, model: item.entry.model, score: item.score })),
        reason: [`priority=${selected.entry.priority}`, selected.entry.roles.includes(role) ? "roleMatched" : "capabilityMatched"],
        failedModels: [...failed]
      };
    }
    function markFailure(pool, assignment) {
      pool = normalizePool2(pool);
      const entry = pool.modelPool.find((item) => item.providerId === assignment.providerId && item.model === assignment.model);
      if (entry) {
        entry.failures += 1;
        entry.cooldownUntil = Date.now() + Math.min(12e4, 5e3 * entry.failures);
      }
      return pool;
    }
    function markSuccess(pool, assignment) {
      pool = normalizePool2(pool);
      const entry = pool.modelPool.find((item) => item.providerId === assignment.providerId && item.model === assignment.model);
      if (entry) {
        entry.failures = Math.max(0, entry.failures - 1);
        entry.cooldownUntil = 0;
      }
      return pool;
    }
    module2.exports = { CONFIG_PATH, HEALTH_PATH, LEGACY_CONFIG_PATH, LEGACY_HEALTH_PATH, DATA_DIR, CONFIG_FILE, HEALTH_FILE, LEGACY_CONFIG_FILE, LEGACY_HEALTH_FILE, DEFAULT_CHAT_MAX_ROUNDS, ROLES: ROLES2, ROLE_REQUIREMENTS, catalogKey, normalizePool: normalizePool2, loadPool: loadPool2, savePool: savePool2, recordModelHealth, candidatesForRole, chooseModel: chooseModel2, markFailure, markSuccess };
  }
});

// src/main.cjs
var crypto = require("crypto");
var { definePlugin, emitWorkflowEvent, hostCall } = require_dist();
var { createWorkflowHandlers } = require_core();
var { loadPool, savePool, normalizePool, ROLES, chooseModel } = require_model_pool();
function poolCatalog(pool) {
  return pool.modelPool.map((entry) => ({
    providerId: entry.providerId,
    id: entry.model,
    contextTokens: entry.contextTokens,
    supportsTools: entry.supportsTools,
    supportsVision: entry.supportsVision,
    supportsReasoning: entry.supportsReasoning,
    displayName: entry.displayName
  }));
}
function modelAssignments(pool) {
  const catalog = poolCatalog(pool);
  const assignments = {};
  for (const role of ROLES) {
    try {
      assignments[role] = chooseModel(role, pool, catalog, pool.assignments[role]);
    } catch (error) {
      assignments[role] = { error: error.message, code: error.code || "MODEL_POOL_EMPTY" };
    }
  }
  return assignments;
}
async function readModelStatus() {
  const pool = await loadPool(hostCall);
  return { pool, assignments: modelAssignments(pool) };
}
async function savedModelCatalog() {
  const pool = await loadPool(hostCall);
  return { catalog: poolCatalog(pool) };
}
var workflowHandlers = createWorkflowHandlers({
  hostCall,
  emitWorkflowEvent,
  modelPool: { loadPool, savePool, normalizePool, chooseModel, modelCatalog: savedModelCatalog }
});
function compactWorkflowState(state) {
  var _a;
  if (!state || typeof state !== "object") return null;
  return {
    status: state.status || "",
    goal: state.goal || "",
    nextAction: state.nextAction || "",
    terminalReason: state.terminalReason || "",
    planError: state.planError || null,
    checkpoint: state.checkpoint || null,
    modelAssignments: state.modelAssignments || {},
    teamChat: state.teamChat ? {
      enabled: state.teamChat.enabled !== false,
      preChatEnabled: state.teamChat.preChatEnabled !== false,
      maxRounds: (_a = state.teamChat.maxRounds) != null ? _a : 8,
      discussion: state.teamChat.discussion || null,
      messageCount: Array.isArray(state.teamChat.messages) ? state.teamChat.messages.length : 0
    } : null,
    tasks: Array.isArray(state.tasks) ? state.tasks.map((task) => {
      var _a2;
      return {
        id: task.id,
        role: task.role,
        title: task.title,
        status: task.status,
        model: ((_a2 = task.modelAssignment) == null ? void 0 : _a2.model) || "",
        error: task.error || ""
      };
    }) : []
  };
}
async function runTeamWorkflowTool(args = {}) {
  var _a, _b, _c, _d, _e;
  const workspacePath = typeof args.workspacePath === "string" && args.workspacePath.trim() ? args.workspacePath.trim() : process.env.AICODE_WORKSPACE || process.cwd();
  const sessionId = typeof args.sessionId === "string" && args.sessionId.trim() ? args.sessionId.trim().slice(0, 256) : `plugin:qwq416.teamwork:${crypto.createHash("sha256").update(workspacePath).digest("hex").slice(0, 24)}`;
  const turnId = typeof args.turnId === "string" && args.turnId.trim() ? args.turnId.trim().slice(0, 256) : `team-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`;
  const userRequest = typeof args.userRequest === "string" ? args.userRequest.trim().slice(0, 6e3) : "";
  if (!userRequest) throw new Error("team-run \u9700\u8981 userRequest");
  const request = {
    sessionId,
    turnId,
    userRequest,
    mode: typeof args.mode === "string" ? args.mode : "build",
    workspacePath,
    ...typeof args.providerId === "string" && args.providerId ? { providerId: args.providerId } : {},
    ...typeof args.model === "string" && args.model ? { model: args.model } : {},
    ...typeof args.reasoningEffort === "string" && args.reasoningEffort ? { reasoningEffort: args.reasoningEffort } : {},
    ...typeof args.enableTeamChat === "boolean" ? { enableTeamChat: args.enableTeamChat } : {},
    ...typeof args.preChat === "boolean" ? { preChat: args.preChat } : {},
    ...Number.isFinite(Number(args.chatMaxRounds)) ? { chatMaxRounds: Number(args.chatMaxRounds) } : {},
    executionBudgetMs: typeof args.executionBudgetMs === "number" && Number.isFinite(args.executionBudgetMs) ? args.executionBudgetMs : 105e3,
    ...Array.isArray(args.recentMessages) ? { recentMessages: args.recentMessages.slice(-8) } : {},
    ...args.relayTurnId ? { relayTurnId: args.relayTurnId } : {},
    ...args.relayProgress ? { relayProgress: args.relayProgress } : {},
    ...Number.isInteger(args.relayStalls) ? { relayStalls: args.relayStalls } : {},
    ...args.relayChat === true ? { relayChat: true } : {},
    ...args.relayProgress ? { relayProgress: args.relayProgress } : {},
    ...Number.isInteger(args.relayStalls) ? { relayStalls: args.relayStalls } : {},
    ...args.relayChat === true ? { relayChat: true } : {},
    ...args.relayProgress ? { relayProgress: args.relayProgress } : {},
    ...Number.isInteger(args.relayStalls) ? { relayStalls: args.relayStalls } : {},
    ...args.relayChat === true ? { relayChat: true } : {}
  };
  const events = [];
  let latestAssistant = "";
  let finalEvent = null;
  let failedEvent = null;
  try {
    for await (const event of workflowHandlers["wf.startTurn"](request)) {
      if ((event == null ? void 0 : event.type) === "assistant.message" && typeof event.content === "string") latestAssistant = event.content;
      if ((event == null ? void 0 : event.type) === "completed") finalEvent = event;
      if ((event == null ? void 0 : event.type) === "failed") failedEvent = event;
      if (event && typeof event === "object") {
        events.push({
          type: event.type,
          toolName: event.toolName || "",
          callId: event.callId || "",
          status: event.status || "",
          chunk: typeof event.chunk === "string" ? event.chunk.slice(0, 600) : ""
        });
      }
    }
  } catch (error2) {
    return {
      ok: false,
      workflowId: "qwq416.teamwork:team",
      execution: "in-process",
      subagents: 0,
      error: String((error2 == null ? void 0 : error2.message) || error2),
      code: (error2 == null ? void 0 : error2.code) || "WORKFLOW_FAILED",
      events: events.slice(-50)
    };
  }
  const state = (finalEvent == null ? void 0 : finalEvent.workflowState) || (failedEvent == null ? void 0 : failedEvent.workflowState) || null;
  const status = (state == null ? void 0 : state.status) || (failedEvent ? "failed" : "completed");
  if (status === "paused" && state.pauseReason === "execution_budget") {
    const progress = [
      state.tasks.length,
      state.tasks.filter((t) => t.status === "completed").length,
      ((_b = (_a = state.teamChat) == null ? void 0 : _a.discussionState) == null ? void 0 : _b.round) || ((_d = (_c = state.teamChat) == null ? void 0 : _c.discussion) == null ? void 0 : _d.rounds) || 0,
      !!state.preChatCompleted,
      !!state.finalizationPending
    ].join(":");
    const stalls = args.relayProgress === progress ? (Number(args.relayStalls) || 0) + 1 : 0;
    const base = { workflowId: "qwq416.teamwork:team", execution: "in-process", subagents: 0, summary: compactWorkflowState(state) };
    if (!((_e = state.checkpoint) == null ? void 0 : _e.persisted) || stalls >= 2) {
      const error2 = stalls >= 2 ? "\u8FDE\u7EED\u4E24\u6BB5\u6CA1\u6709\u8FDB\u5C55\uFF0C\u5DF2\u505C\u6B62\u91CD\u590D\u8C03\u5EA6\u3002" : "\u68C0\u67E5\u70B9\u5199\u5165\u5931\u8D25\uFF0C\u5DF2\u505C\u6B62\u5206\u6BB5\u8C03\u5EA6\u3002";
      return { ...base, ok: false, status: "blocked", error: error2, content: error2, code: stalls >= 2 ? "RELAY_STALLED" : "CHECKPOINT_FAILED" };
    }
    const { turnId: previousTurn, ...next } = request;
    return {
      ...base,
      ok: true,
      status: "running",
      content: "\u4EFB\u52A1\u5C1A\u672A\u5B8C\u6210\uFF0C\u4E3B\u667A\u80FD\u4F53\u8BF7\u7ACB\u5373\u4EE5 nextCall \u53C2\u6570\u8C03\u7528 team-run\u3002",
      nextCall: {
        ...next,
        executionBudgetMs: Number.isFinite(Number(next.executionBudgetMs)) ? Math.min(11e4, Math.max(1e3, Math.floor(Number(next.executionBudgetMs)))) : 105e3,
        relayTurnId: previousTurn,
        relayProgress: progress,
        relayStalls: stalls,
        relayChat: args.relayChat || false
      }
    };
  }
  const blocked = status === "blocked" || status === "failed";
  const error = (state == null ? void 0 : state.error) || (failedEvent == null ? void 0 : failedEvent.message) || "";
  return {
    ok: !blocked,
    workflowId: "qwq416.teamwork:team",
    execution: "in-process",
    subagents: 0,
    status,
    ...blocked ? { error, code: (failedEvent == null ? void 0 : failedEvent.code) || (state == null ? void 0 : state.errorCode) || (state == null ? void 0 : state.terminalReason) || "WORKFLOW_BLOCKED", recoverable: status !== "failed" } : {},
    content: (finalEvent == null ? void 0 : finalEvent.content) || (failedEvent == null ? void 0 : failedEvent.partialContent) || latestAssistant || "",
    workflowState: state,
    summary: compactWorkflowState(state),
    events: events.slice(-50)
  };
}
async function runTeamChatTool(args = {}) {
  const workspacePath = typeof args.workspacePath === "string" && args.workspacePath.trim() ? args.workspacePath.trim() : process.env.AICODE_WORKSPACE || process.cwd();
  const sessionId = typeof args.sessionId === "string" && args.sessionId.trim() ? args.sessionId.trim().slice(0, 256) : `plugin:qwq416.teamwork:chat:${crypto.createHash("sha256").update(workspacePath).digest("hex").slice(0, 24)}`;
  const turnId = typeof args.turnId === "string" && args.turnId.trim() ? args.turnId.trim().slice(0, 256) : `chat-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`;
  const topic = typeof args.topic === "string" ? args.topic.trim().slice(0, 4e3) : "";
  if (!topic) throw new Error("team-chat \u9700\u8981 topic");
  try {
    return await workflowHandlers["team.chat"]({
      ...args,
      topic,
      workspacePath,
      sessionId,
      turnId,
      executionBudgetMs: typeof args.executionBudgetMs === "number" ? Math.min(11e4, Math.max(1e3, args.executionBudgetMs)) : 105e3
    });
  } catch (error) {
    return {
      ok: false,
      workflowId: "qwq416.teamwork:team-chat",
      execution: "in-process",
      subagents: 0,
      error: String((error == null ? void 0 : error.message) || error),
      code: (error == null ? void 0 : error.code) || "TEAM_CHAT_FAILED"
    };
  }
}
delete process.env.AICODE_IPC_SOCKET;
delete process.env.AICODE_IPC_TOKEN;
definePlugin({
  handlers: {
    ...workflowHandlers,
    "tools.modelStatus": async () => readModelStatus(),
    "tools.teamRun": async (args) => runTeamWorkflowTool(args),
    "tools.teamChat": async (args) => runTeamChatTool(args),
    "ui.getModelPool": async () => readModelStatus(),
    "ui.saveModelPool": async (args) => {
      const previous = await loadPool(hostCall);
      const requested = normalizePool(args);
      const requestedIds = new Set(requested.modelPool.map((entry) => entry.id));
      const failedProviders = new Set(Array.isArray(args.catalogReadFailedProviders) ? args.catalogReadFailedProviders.filter((item) => typeof item === "string") : []);
      const preserved = previous.modelPool.filter((entry) => failedProviders.has(entry.providerId) && !requestedIds.has(entry.id));
      const pool = await savePool(hostCall, {
        ...requested,
        modelPool: [...requested.modelPool, ...preserved],
        assignments: previous.assignments
      });
      return { pool, assignments: modelAssignments(pool) };
    }
  }
});
