import { createRequire as __nmCreateRequire } from 'node:module';
const require = __nmCreateRequire(import.meta.url);
var __create = Object.create;
var __defProp = Object.defineProperty;
var __getOwnPropDesc = Object.getOwnPropertyDescriptor;
var __getOwnPropNames = Object.getOwnPropertyNames;
var __getProtoOf = Object.getPrototypeOf;
var __hasOwnProp = Object.prototype.hasOwnProperty;
var __require = /* @__PURE__ */ ((x) => typeof require !== "undefined" ? require : typeof Proxy !== "undefined" ? new Proxy(x, {
  get: (a, b) => (typeof require !== "undefined" ? require : a)[b]
}) : x)(function(x) {
  if (typeof require !== "undefined") return require.apply(this, arguments);
  throw Error('Dynamic require of "' + x + '" is not supported');
});
var __commonJS = (cb, mod) => function __require2() {
  try {
    return mod || (0, cb[__getOwnPropNames(cb)[0]])((mod = { exports: {} }).exports, mod), mod.exports;
  } catch (e) {
    throw mod = 0, e;
  }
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

// node_modules/ws/lib/constants.js
var require_constants = __commonJS({
  "node_modules/ws/lib/constants.js"(exports, module) {
    "use strict";
    var BINARY_TYPES = ["nodebuffer", "arraybuffer", "fragments"];
    var hasBlob = typeof Blob !== "undefined";
    if (hasBlob) BINARY_TYPES.push("blob");
    module.exports = {
      BINARY_TYPES,
      CLOSE_TIMEOUT: 3e4,
      EMPTY_BUFFER: Buffer.alloc(0),
      GUID: "258EAFA5-E914-47DA-95CA-C5AB0DC85B11",
      hasBlob,
      kForOnEventAttribute: /* @__PURE__ */ Symbol("kIsForOnEventAttribute"),
      kListener: /* @__PURE__ */ Symbol("kListener"),
      kStatusCode: /* @__PURE__ */ Symbol("status-code"),
      kWebSocket: /* @__PURE__ */ Symbol("websocket"),
      NOOP: () => {
      }
    };
  }
});

// node_modules/ws/lib/buffer-util.js
var require_buffer_util = __commonJS({
  "node_modules/ws/lib/buffer-util.js"(exports, module) {
    "use strict";
    var { websocketMask, websocketUnmask } = __require("http");
    var { EMPTY_BUFFER } = require_constants();
    var FastBuffer = Buffer[Symbol.species];
    function concat(list, totalLength) {
      if (list.length === 0) return EMPTY_BUFFER;
      if (list.length === 1) return list[0];
      const target = Buffer.allocUnsafe(totalLength);
      let offset = 0;
      for (let i = 0; i < list.length; i++) {
        const buf = list[i];
        target.set(buf, offset);
        offset += buf.length;
      }
      if (offset < totalLength) {
        return new FastBuffer(target.buffer, target.byteOffset, offset);
      }
      return target;
    }
    function _mask(source, mask, output, offset, length) {
      for (let i = 0; i < length; i++) {
        output[offset + i] = source[i] ^ mask[i & 3];
      }
    }
    function _unmask(buffer, mask) {
      for (let i = 0; i < buffer.length; i++) {
        buffer[i] ^= mask[i & 3];
      }
    }
    function toArrayBuffer(buf) {
      if (buf.length === buf.buffer.byteLength) {
        return buf.buffer;
      }
      return buf.buffer.slice(buf.byteOffset, buf.byteOffset + buf.length);
    }
    function toBuffer(data) {
      toBuffer.readOnly = true;
      if (Buffer.isBuffer(data)) return data;
      let buf;
      if (data instanceof ArrayBuffer) {
        buf = new FastBuffer(data);
      } else if (ArrayBuffer.isView(data)) {
        buf = new FastBuffer(data.buffer, data.byteOffset, data.byteLength);
      } else {
        buf = Buffer.from(data);
        toBuffer.readOnly = false;
      }
      return buf;
    }
    module.exports = {
      concat,
      mask: _mask,
      toArrayBuffer,
      toBuffer,
      unmask: _unmask
    };
    if (websocketMask) {
      module.exports.mask = function(source, mask, output, offset, length) {
        if (length < 24) _mask(source, mask, output, offset, length);
        else websocketMask(source, mask, output, offset, length);
      };
      module.exports.unmask = function(buffer, mask) {
        if (buffer.length < 24) _unmask(buffer, mask);
        else websocketUnmask(buffer, mask);
      };
    } else if (!process.env.WS_NO_BUFFER_UTIL) {
      try {
        const bufferUtil = __require("bufferutil");
        module.exports.mask = function(source, mask, output, offset, length) {
          if (length < 48) _mask(source, mask, output, offset, length);
          else bufferUtil.mask(source, mask, output, offset, length);
        };
        module.exports.unmask = function(buffer, mask) {
          if (buffer.length < 32) _unmask(buffer, mask);
          else bufferUtil.unmask(buffer, mask);
        };
      } catch (e) {
      }
    }
  }
});

// node_modules/ws/lib/limiter.js
var require_limiter = __commonJS({
  "node_modules/ws/lib/limiter.js"(exports, module) {
    "use strict";
    var kDone = /* @__PURE__ */ Symbol("kDone");
    var kRun = /* @__PURE__ */ Symbol("kRun");
    var Limiter = class {
      /**
       * Creates a new `Limiter`.
       *
       * @param {Number} [concurrency=Infinity] The maximum number of jobs allowed
       *     to run concurrently
       */
      constructor(concurrency) {
        this[kDone] = () => {
          this.pending--;
          this[kRun]();
        };
        this.concurrency = concurrency || Infinity;
        this.jobs = [];
        this.pending = 0;
      }
      /**
       * Adds a job to the queue.
       *
       * @param {Function} job The job to run
       * @public
       */
      add(job) {
        this.jobs.push(job);
        this[kRun]();
      }
      /**
       * Removes a job from the queue and runs it if possible.
       *
       * @private
       */
      [kRun]() {
        if (this.pending === this.concurrency) return;
        if (this.jobs.length) {
          const job = this.jobs.shift();
          this.pending++;
          job(this[kDone]);
        }
      }
    };
    module.exports = Limiter;
  }
});

// node_modules/ws/lib/permessage-deflate.js
var require_permessage_deflate = __commonJS({
  "node_modules/ws/lib/permessage-deflate.js"(exports, module) {
    "use strict";
    var zlib = __require("zlib");
    var bufferUtil = require_buffer_util();
    var Limiter = require_limiter();
    var { kStatusCode } = require_constants();
    var FastBuffer = Buffer[Symbol.species];
    var TRAILER = Buffer.from([0, 0, 255, 255]);
    var kPerMessageDeflate = /* @__PURE__ */ Symbol("permessage-deflate");
    var kTotalLength = /* @__PURE__ */ Symbol("total-length");
    var kCallback = /* @__PURE__ */ Symbol("callback");
    var kBuffers = /* @__PURE__ */ Symbol("buffers");
    var kError = /* @__PURE__ */ Symbol("error");
    var zlibLimiter;
    var PerMessageDeflate2 = class {
      /**
       * Creates a PerMessageDeflate instance.
       *
       * @param {Object} [options] Configuration options
       * @param {(Boolean|Number)} [options.clientMaxWindowBits] Advertise support
       *     for, or request, a custom client window size
       * @param {Boolean} [options.clientNoContextTakeover=false] Advertise/
       *     acknowledge disabling of client context takeover
       * @param {Number} [options.concurrencyLimit=10] The number of concurrent
       *     calls to zlib
       * @param {Boolean} [options.isServer=false] Create the instance in either
       *     server or client mode
       * @param {Number} [options.maxPayload=0] The maximum allowed message length
       * @param {(Boolean|Number)} [options.serverMaxWindowBits] Request/confirm the
       *     use of a custom server window size
       * @param {Boolean} [options.serverNoContextTakeover=false] Request/accept
       *     disabling of server context takeover
       * @param {Number} [options.threshold=1024] Size (in bytes) below which
       *     messages should not be compressed if context takeover is disabled
       * @param {Object} [options.zlibDeflateOptions] Options to pass to zlib on
       *     deflate
       * @param {Object} [options.zlibInflateOptions] Options to pass to zlib on
       *     inflate
       */
      constructor(options) {
        this._options = options || {};
        this._threshold = this._options.threshold !== void 0 ? this._options.threshold : 1024;
        this._maxPayload = this._options.maxPayload | 0;
        this._isServer = !!this._options.isServer;
        this._deflate = null;
        this._inflate = null;
        this.params = null;
        if (!zlibLimiter) {
          const concurrency = this._options.concurrencyLimit !== void 0 ? this._options.concurrencyLimit : 10;
          zlibLimiter = new Limiter(concurrency);
        }
      }
      /**
       * @type {String}
       */
      static get extensionName() {
        return "permessage-deflate";
      }
      /**
       * Create an extension negotiation offer.
       *
       * @return {Object} Extension parameters
       * @public
       */
      offer() {
        const params = {};
        if (this._options.serverNoContextTakeover) {
          params.server_no_context_takeover = true;
        }
        if (this._options.clientNoContextTakeover) {
          params.client_no_context_takeover = true;
        }
        if (this._options.serverMaxWindowBits) {
          params.server_max_window_bits = this._options.serverMaxWindowBits;
        }
        if (this._options.clientMaxWindowBits) {
          params.client_max_window_bits = this._options.clientMaxWindowBits;
        } else if (this._options.clientMaxWindowBits == null) {
          params.client_max_window_bits = true;
        }
        return params;
      }
      /**
       * Accept an extension negotiation offer/response.
       *
       * @param {Array} configurations The extension negotiation offers/reponse
       * @return {Object} Accepted configuration
       * @public
       */
      accept(configurations) {
        configurations = this.normalizeParams(configurations);
        this.params = this._isServer ? this.acceptAsServer(configurations) : this.acceptAsClient(configurations);
        return this.params;
      }
      /**
       * Releases all resources used by the extension.
       *
       * @public
       */
      cleanup() {
        if (this._inflate) {
          this._inflate.close();
          this._inflate = null;
        }
        if (this._deflate) {
          const callback = this._deflate[kCallback];
          this._deflate.close();
          this._deflate = null;
          if (callback) {
            callback(
              new Error(
                "The deflate stream was closed while data was being processed"
              )
            );
          }
        }
      }
      /**
       *  Accept an extension negotiation offer.
       *
       * @param {Array} offers The extension negotiation offers
       * @return {Object} Accepted configuration
       * @private
       */
      acceptAsServer(offers) {
        const opts = this._options;
        const accepted = offers.find((params) => {
          if (opts.serverNoContextTakeover === false && params.server_no_context_takeover || params.server_max_window_bits && (opts.serverMaxWindowBits === false || typeof opts.serverMaxWindowBits === "number" && opts.serverMaxWindowBits > params.server_max_window_bits) || typeof opts.clientMaxWindowBits === "number" && (typeof params.client_max_window_bits === "number" ? opts.clientMaxWindowBits > params.client_max_window_bits : !params.client_max_window_bits)) {
            return false;
          }
          return true;
        });
        if (!accepted) {
          throw new Error("None of the extension offers can be accepted");
        }
        if (opts.serverNoContextTakeover) {
          accepted.server_no_context_takeover = true;
        }
        if (opts.clientNoContextTakeover) {
          accepted.client_no_context_takeover = true;
        }
        if (typeof opts.serverMaxWindowBits === "number") {
          accepted.server_max_window_bits = opts.serverMaxWindowBits;
        }
        if (typeof opts.clientMaxWindowBits === "number") {
          accepted.client_max_window_bits = opts.clientMaxWindowBits;
        } else if (accepted.client_max_window_bits === true || opts.clientMaxWindowBits === false) {
          delete accepted.client_max_window_bits;
        }
        return accepted;
      }
      /**
       * Accept the extension negotiation response.
       *
       * @param {Array} response The extension negotiation response
       * @return {Object} Accepted configuration
       * @private
       */
      acceptAsClient(response) {
        const params = response[0];
        if (this._options.clientNoContextTakeover === false && params.client_no_context_takeover) {
          throw new Error('Unexpected parameter "client_no_context_takeover"');
        }
        if (!params.client_max_window_bits) {
          if (typeof this._options.clientMaxWindowBits === "number") {
            params.client_max_window_bits = this._options.clientMaxWindowBits;
          }
        } else if (this._options.clientMaxWindowBits === false || typeof this._options.clientMaxWindowBits === "number" && params.client_max_window_bits > this._options.clientMaxWindowBits) {
          throw new Error(
            'Unexpected or invalid parameter "client_max_window_bits"'
          );
        }
        return params;
      }
      /**
       * Normalize parameters.
       *
       * @param {Array} configurations The extension negotiation offers/reponse
       * @return {Array} The offers/response with normalized parameters
       * @private
       */
      normalizeParams(configurations) {
        configurations.forEach((params) => {
          Object.keys(params).forEach((key) => {
            let value = params[key];
            if (value.length > 1) {
              throw new Error(`Parameter "${key}" must have only a single value`);
            }
            value = value[0];
            if (key === "client_max_window_bits") {
              if (value !== true) {
                const num = +value;
                if (!Number.isInteger(num) || num < 8 || num > 15) {
                  throw new TypeError(
                    `Invalid value for parameter "${key}": ${value}`
                  );
                }
                value = num;
              } else if (!this._isServer) {
                throw new TypeError(
                  `Invalid value for parameter "${key}": ${value}`
                );
              }
            } else if (key === "server_max_window_bits") {
              const num = +value;
              if (!Number.isInteger(num) || num < 8 || num > 15) {
                throw new TypeError(
                  `Invalid value for parameter "${key}": ${value}`
                );
              }
              value = num;
            } else if (key === "client_no_context_takeover" || key === "server_no_context_takeover") {
              if (value !== true) {
                throw new TypeError(
                  `Invalid value for parameter "${key}": ${value}`
                );
              }
            } else {
              throw new Error(`Unknown parameter "${key}"`);
            }
            params[key] = value;
          });
        });
        return configurations;
      }
      /**
       * Decompress data. Concurrency limited.
       *
       * @param {Buffer} data Compressed data
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @public
       */
      decompress(data, fin, callback) {
        zlibLimiter.add((done) => {
          this._decompress(data, fin, (err, result) => {
            done();
            callback(err, result);
          });
        });
      }
      /**
       * Compress data. Concurrency limited.
       *
       * @param {(Buffer|String)} data Data to compress
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @public
       */
      compress(data, fin, callback) {
        zlibLimiter.add((done) => {
          this._compress(data, fin, (err, result) => {
            done();
            callback(err, result);
          });
        });
      }
      /**
       * Decompress data.
       *
       * @param {Buffer} data Compressed data
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @private
       */
      _decompress(data, fin, callback) {
        const endpoint = this._isServer ? "client" : "server";
        if (!this._inflate) {
          const key = `${endpoint}_max_window_bits`;
          const windowBits = typeof this.params[key] !== "number" ? zlib.Z_DEFAULT_WINDOWBITS : this.params[key];
          this._inflate = zlib.createInflateRaw({
            ...this._options.zlibInflateOptions,
            windowBits
          });
          this._inflate[kPerMessageDeflate] = this;
          this._inflate[kTotalLength] = 0;
          this._inflate[kBuffers] = [];
          this._inflate.on("error", inflateOnError);
          this._inflate.on("data", inflateOnData);
        }
        this._inflate[kCallback] = callback;
        this._inflate.write(data);
        if (fin) this._inflate.write(TRAILER);
        this._inflate.flush(() => {
          const err = this._inflate[kError];
          if (err) {
            this._inflate.close();
            this._inflate = null;
            callback(err);
            return;
          }
          const data2 = bufferUtil.concat(
            this._inflate[kBuffers],
            this._inflate[kTotalLength]
          );
          if (this._inflate._readableState.endEmitted) {
            this._inflate.close();
            this._inflate = null;
          } else {
            this._inflate[kTotalLength] = 0;
            this._inflate[kBuffers] = [];
            if (fin && this.params[`${endpoint}_no_context_takeover`]) {
              this._inflate.reset();
            }
          }
          callback(null, data2);
        });
      }
      /**
       * Compress data.
       *
       * @param {(Buffer|String)} data Data to compress
       * @param {Boolean} fin Specifies whether or not this is the last fragment
       * @param {Function} callback Callback
       * @private
       */
      _compress(data, fin, callback) {
        const endpoint = this._isServer ? "server" : "client";
        if (!this._deflate) {
          const key = `${endpoint}_max_window_bits`;
          const windowBits = typeof this.params[key] !== "number" ? zlib.Z_DEFAULT_WINDOWBITS : this.params[key];
          this._deflate = zlib.createDeflateRaw({
            ...this._options.zlibDeflateOptions,
            windowBits
          });
          this._deflate[kTotalLength] = 0;
          this._deflate[kBuffers] = [];
          this._deflate.on("data", deflateOnData);
        }
        this._deflate[kCallback] = callback;
        this._deflate.write(data);
        this._deflate.flush(zlib.Z_SYNC_FLUSH, () => {
          if (!this._deflate) {
            return;
          }
          let data2 = bufferUtil.concat(
            this._deflate[kBuffers],
            this._deflate[kTotalLength]
          );
          if (fin) {
            data2 = new FastBuffer(data2.buffer, data2.byteOffset, data2.length - 4);
          }
          this._deflate[kCallback] = null;
          this._deflate[kTotalLength] = 0;
          this._deflate[kBuffers] = [];
          if (fin && this.params[`${endpoint}_no_context_takeover`]) {
            this._deflate.reset();
          }
          callback(null, data2);
        });
      }
    };
    module.exports = PerMessageDeflate2;
    function deflateOnData(chunk) {
      this[kBuffers].push(chunk);
      this[kTotalLength] += chunk.length;
    }
    function inflateOnData(chunk) {
      this[kTotalLength] += chunk.length;
      if (this[kPerMessageDeflate]._maxPayload < 1 || this[kTotalLength] <= this[kPerMessageDeflate]._maxPayload) {
        this[kBuffers].push(chunk);
        return;
      }
      this[kError] = new RangeError("Max payload size exceeded");
      this[kError].code = "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH";
      this[kError][kStatusCode] = 1009;
      this.removeListener("data", inflateOnData);
      this.reset();
    }
    function inflateOnError(err) {
      this[kPerMessageDeflate]._inflate = null;
      if (this[kError]) {
        this[kCallback](this[kError]);
        return;
      }
      err[kStatusCode] = 1007;
      this[kCallback](err);
    }
  }
});

// node_modules/ws/lib/validation.js
var require_validation = __commonJS({
  "node_modules/ws/lib/validation.js"(exports, module) {
    "use strict";
    var { isUtf8 } = __require("buffer");
    var { hasBlob } = require_constants();
    var tokenChars = [
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // 0 - 15
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      0,
      // 16 - 31
      0,
      1,
      0,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      1,
      1,
      0,
      1,
      1,
      0,
      // 32 - 47
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      0,
      0,
      0,
      0,
      // 48 - 63
      0,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      // 64 - 79
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      0,
      0,
      1,
      1,
      // 80 - 95
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      // 96 - 111
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      1,
      0,
      1,
      0,
      1,
      0
      // 112 - 127
    ];
    function isValidStatusCode(code) {
      return code >= 1e3 && code <= 1014 && code !== 1004 && code !== 1005 && code !== 1006 || code >= 3e3 && code <= 4999;
    }
    function _isValidUTF8(buf) {
      const len = buf.length;
      let i = 0;
      while (i < len) {
        if ((buf[i] & 128) === 0) {
          i++;
        } else if ((buf[i] & 224) === 192) {
          if (i + 1 === len || (buf[i + 1] & 192) !== 128 || (buf[i] & 254) === 192) {
            return false;
          }
          i += 2;
        } else if ((buf[i] & 240) === 224) {
          if (i + 2 >= len || (buf[i + 1] & 192) !== 128 || (buf[i + 2] & 192) !== 128 || buf[i] === 224 && (buf[i + 1] & 224) === 128 || // Overlong
          buf[i] === 237 && (buf[i + 1] & 224) === 160) {
            return false;
          }
          i += 3;
        } else if ((buf[i] & 248) === 240) {
          if (i + 3 >= len || (buf[i + 1] & 192) !== 128 || (buf[i + 2] & 192) !== 128 || (buf[i + 3] & 192) !== 128 || buf[i] === 240 && (buf[i + 1] & 240) === 128 || // Overlong
          buf[i] === 244 && buf[i + 1] > 143 || buf[i] > 244) {
            return false;
          }
          i += 4;
        } else {
          return false;
        }
      }
      return true;
    }
    function isBlob(value) {
      return hasBlob && typeof value === "object" && typeof value.arrayBuffer === "function" && typeof value.type === "string" && typeof value.stream === "function" && (value[Symbol.toStringTag] === "Blob" || value[Symbol.toStringTag] === "File");
    }
    module.exports = {
      isBlob,
      isValidStatusCode,
      isValidUTF8: _isValidUTF8,
      tokenChars
    };
    if (isUtf8) {
      module.exports.isValidUTF8 = function(buf) {
        return buf.length < 24 ? _isValidUTF8(buf) : isUtf8(buf);
      };
    } else if (!process.env.WS_NO_UTF_8_VALIDATE) {
      try {
        const isValidUTF8 = __require("utf-8-validate");
        module.exports.isValidUTF8 = function(buf) {
          return buf.length < 32 ? _isValidUTF8(buf) : isValidUTF8(buf);
        };
      } catch (e) {
      }
    }
  }
});

// node_modules/ws/lib/receiver.js
var require_receiver = __commonJS({
  "node_modules/ws/lib/receiver.js"(exports, module) {
    "use strict";
    var { Writable } = __require("stream");
    var PerMessageDeflate2 = require_permessage_deflate();
    var {
      BINARY_TYPES,
      EMPTY_BUFFER,
      kStatusCode,
      kWebSocket
    } = require_constants();
    var { concat, toArrayBuffer, unmask } = require_buffer_util();
    var { isValidStatusCode, isValidUTF8 } = require_validation();
    var FastBuffer = Buffer[Symbol.species];
    var GET_INFO = 0;
    var GET_PAYLOAD_LENGTH_16 = 1;
    var GET_PAYLOAD_LENGTH_64 = 2;
    var GET_MASK = 3;
    var GET_DATA = 4;
    var INFLATING = 5;
    var DEFER_EVENT = 6;
    var Receiver2 = class extends Writable {
      /**
       * Creates a Receiver instance.
       *
       * @param {Object} [options] Options object
       * @param {Boolean} [options.allowSynchronousEvents=true] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {String} [options.binaryType=nodebuffer] The type for binary data
       * @param {Object} [options.extensions] An object containing the negotiated
       *     extensions
       * @param {Boolean} [options.isServer=false] Specifies whether to operate in
       *     client or server mode
       * @param {Number} [options.maxBufferedChunks=0] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=0] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=0] The maximum allowed message length
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       */
      constructor(options = {}) {
        super();
        this._allowSynchronousEvents = options.allowSynchronousEvents !== void 0 ? options.allowSynchronousEvents : true;
        this._binaryType = options.binaryType || BINARY_TYPES[0];
        this._extensions = options.extensions || {};
        this._isServer = !!options.isServer;
        this._maxBufferedChunks = options.maxBufferedChunks | 0;
        this._maxFragments = options.maxFragments | 0;
        this._maxPayload = options.maxPayload | 0;
        this._skipUTF8Validation = !!options.skipUTF8Validation;
        this[kWebSocket] = void 0;
        this._bufferedBytes = 0;
        this._buffers = [];
        this._compressed = false;
        this._payloadLength = 0;
        this._mask = void 0;
        this._fragmented = 0;
        this._masked = false;
        this._fin = false;
        this._opcode = 0;
        this._totalPayloadLength = 0;
        this._messageLength = 0;
        this._numFragments = 0;
        this._fragments = [];
        this._errored = false;
        this._loop = false;
        this._state = GET_INFO;
      }
      /**
       * Implements `Writable.prototype._write()`.
       *
       * @param {Buffer} chunk The chunk of data to write
       * @param {String} encoding The character encoding of `chunk`
       * @param {Function} cb Callback
       * @private
       */
      _write(chunk, encoding, cb) {
        if (this._opcode === 8 && this._state == GET_INFO) return cb();
        if (this._maxBufferedChunks > 0 && this._buffers.length >= this._maxBufferedChunks) {
          cb(
            this.createError(
              RangeError,
              "Too many buffered chunks",
              false,
              1008,
              "WS_ERR_TOO_MANY_BUFFERED_PARTS"
            )
          );
          return;
        }
        this._bufferedBytes += chunk.length;
        this._buffers.push(chunk);
        this.startLoop(cb);
      }
      /**
       * Consumes `n` bytes from the buffered data.
       *
       * @param {Number} n The number of bytes to consume
       * @return {Buffer} The consumed bytes
       * @private
       */
      consume(n) {
        this._bufferedBytes -= n;
        if (n === this._buffers[0].length) return this._buffers.shift();
        if (n < this._buffers[0].length) {
          const buf = this._buffers[0];
          this._buffers[0] = new FastBuffer(
            buf.buffer,
            buf.byteOffset + n,
            buf.length - n
          );
          return new FastBuffer(buf.buffer, buf.byteOffset, n);
        }
        const dst = Buffer.allocUnsafe(n);
        do {
          const buf = this._buffers[0];
          const offset = dst.length - n;
          if (n >= buf.length) {
            dst.set(this._buffers.shift(), offset);
          } else {
            dst.set(new Uint8Array(buf.buffer, buf.byteOffset, n), offset);
            this._buffers[0] = new FastBuffer(
              buf.buffer,
              buf.byteOffset + n,
              buf.length - n
            );
          }
          n -= buf.length;
        } while (n > 0);
        return dst;
      }
      /**
       * Starts the parsing loop.
       *
       * @param {Function} cb Callback
       * @private
       */
      startLoop(cb) {
        this._loop = true;
        do {
          switch (this._state) {
            case GET_INFO:
              this.getInfo(cb);
              break;
            case GET_PAYLOAD_LENGTH_16:
              this.getPayloadLength16(cb);
              break;
            case GET_PAYLOAD_LENGTH_64:
              this.getPayloadLength64(cb);
              break;
            case GET_MASK:
              this.getMask();
              break;
            case GET_DATA:
              this.getData(cb);
              break;
            case INFLATING:
            case DEFER_EVENT:
              this._loop = false;
              return;
          }
        } while (this._loop);
        if (!this._errored) cb();
      }
      /**
       * Reads the first two bytes of a frame.
       *
       * @param {Function} cb Callback
       * @private
       */
      getInfo(cb) {
        if (this._bufferedBytes < 2) {
          this._loop = false;
          return;
        }
        const buf = this.consume(2);
        if ((buf[0] & 48) !== 0) {
          const error = this.createError(
            RangeError,
            "RSV2 and RSV3 must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_RSV_2_3"
          );
          cb(error);
          return;
        }
        const compressed = (buf[0] & 64) === 64;
        if (compressed && !this._extensions[PerMessageDeflate2.extensionName]) {
          const error = this.createError(
            RangeError,
            "RSV1 must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_RSV_1"
          );
          cb(error);
          return;
        }
        this._fin = (buf[0] & 128) === 128;
        this._opcode = buf[0] & 15;
        this._payloadLength = buf[1] & 127;
        if (this._opcode === 0) {
          if (compressed) {
            const error = this.createError(
              RangeError,
              "RSV1 must be clear",
              true,
              1002,
              "WS_ERR_UNEXPECTED_RSV_1"
            );
            cb(error);
            return;
          }
          if (!this._fragmented) {
            const error = this.createError(
              RangeError,
              "invalid opcode 0",
              true,
              1002,
              "WS_ERR_INVALID_OPCODE"
            );
            cb(error);
            return;
          }
          this._opcode = this._fragmented;
        } else if (this._opcode === 1 || this._opcode === 2) {
          if (this._fragmented) {
            const error = this.createError(
              RangeError,
              `invalid opcode ${this._opcode}`,
              true,
              1002,
              "WS_ERR_INVALID_OPCODE"
            );
            cb(error);
            return;
          }
          this._compressed = compressed;
        } else if (this._opcode > 7 && this._opcode < 11) {
          if (!this._fin) {
            const error = this.createError(
              RangeError,
              "FIN must be set",
              true,
              1002,
              "WS_ERR_EXPECTED_FIN"
            );
            cb(error);
            return;
          }
          if (compressed) {
            const error = this.createError(
              RangeError,
              "RSV1 must be clear",
              true,
              1002,
              "WS_ERR_UNEXPECTED_RSV_1"
            );
            cb(error);
            return;
          }
          if (this._payloadLength > 125 || this._opcode === 8 && this._payloadLength === 1) {
            const error = this.createError(
              RangeError,
              `invalid payload length ${this._payloadLength}`,
              true,
              1002,
              "WS_ERR_INVALID_CONTROL_PAYLOAD_LENGTH"
            );
            cb(error);
            return;
          }
        } else {
          const error = this.createError(
            RangeError,
            `invalid opcode ${this._opcode}`,
            true,
            1002,
            "WS_ERR_INVALID_OPCODE"
          );
          cb(error);
          return;
        }
        if (!this._fin && !this._fragmented) this._fragmented = this._opcode;
        this._masked = (buf[1] & 128) === 128;
        if (this._isServer) {
          if (!this._masked) {
            const error = this.createError(
              RangeError,
              "MASK must be set",
              true,
              1002,
              "WS_ERR_EXPECTED_MASK"
            );
            cb(error);
            return;
          }
        } else if (this._masked) {
          const error = this.createError(
            RangeError,
            "MASK must be clear",
            true,
            1002,
            "WS_ERR_UNEXPECTED_MASK"
          );
          cb(error);
          return;
        }
        if (this._payloadLength === 126) this._state = GET_PAYLOAD_LENGTH_16;
        else if (this._payloadLength === 127) this._state = GET_PAYLOAD_LENGTH_64;
        else this.haveLength(cb);
      }
      /**
       * Gets extended payload length (7+16).
       *
       * @param {Function} cb Callback
       * @private
       */
      getPayloadLength16(cb) {
        if (this._bufferedBytes < 2) {
          this._loop = false;
          return;
        }
        this._payloadLength = this.consume(2).readUInt16BE(0);
        this.haveLength(cb);
      }
      /**
       * Gets extended payload length (7+64).
       *
       * @param {Function} cb Callback
       * @private
       */
      getPayloadLength64(cb) {
        if (this._bufferedBytes < 8) {
          this._loop = false;
          return;
        }
        const buf = this.consume(8);
        const num = buf.readUInt32BE(0);
        if (num > Math.pow(2, 53 - 32) - 1) {
          const error = this.createError(
            RangeError,
            "Unsupported WebSocket frame: payload length > 2^53 - 1",
            false,
            1009,
            "WS_ERR_UNSUPPORTED_DATA_PAYLOAD_LENGTH"
          );
          cb(error);
          return;
        }
        this._payloadLength = num * Math.pow(2, 32) + buf.readUInt32BE(4);
        this.haveLength(cb);
      }
      /**
       * Payload length has been read.
       *
       * @param {Function} cb Callback
       * @private
       */
      haveLength(cb) {
        if (this._payloadLength && this._opcode < 8) {
          this._totalPayloadLength += this._payloadLength;
          if (this._totalPayloadLength > this._maxPayload && this._maxPayload > 0) {
            const error = this.createError(
              RangeError,
              "Max payload size exceeded",
              false,
              1009,
              "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH"
            );
            cb(error);
            return;
          }
        }
        if (this._masked) this._state = GET_MASK;
        else this._state = GET_DATA;
      }
      /**
       * Reads mask bytes.
       *
       * @private
       */
      getMask() {
        if (this._bufferedBytes < 4) {
          this._loop = false;
          return;
        }
        this._mask = this.consume(4);
        this._state = GET_DATA;
      }
      /**
       * Reads data bytes.
       *
       * @param {Function} cb Callback
       * @private
       */
      getData(cb) {
        let data = EMPTY_BUFFER;
        if (this._payloadLength) {
          if (this._bufferedBytes < this._payloadLength) {
            this._loop = false;
            return;
          }
          data = this.consume(this._payloadLength);
          if (this._masked && (this._mask[0] | this._mask[1] | this._mask[2] | this._mask[3]) !== 0) {
            unmask(data, this._mask);
          }
        }
        this._mask = void 0;
        if (this._opcode > 7) {
          this.controlMessage(data, cb);
          return;
        }
        if (this._maxFragments > 0 && ++this._numFragments > this._maxFragments) {
          const error = this.createError(
            RangeError,
            "Too many message fragments",
            false,
            1008,
            "WS_ERR_TOO_MANY_BUFFERED_PARTS"
          );
          cb(error);
          return;
        }
        if (this._compressed) {
          this._state = INFLATING;
          this.decompress(data, cb);
          return;
        }
        if (data.length) {
          this._messageLength = this._totalPayloadLength;
          this._fragments.push(data);
        }
        this.dataMessage(cb);
      }
      /**
       * Decompresses data.
       *
       * @param {Buffer} data Compressed data
       * @param {Function} cb Callback
       * @private
       */
      decompress(data, cb) {
        const perMessageDeflate = this._extensions[PerMessageDeflate2.extensionName];
        perMessageDeflate.decompress(data, this._fin, (err, buf) => {
          if (err) return cb(err);
          if (buf.length) {
            this._messageLength += buf.length;
            if (this._messageLength > this._maxPayload && this._maxPayload > 0) {
              const error = this.createError(
                RangeError,
                "Max payload size exceeded",
                false,
                1009,
                "WS_ERR_UNSUPPORTED_MESSAGE_LENGTH"
              );
              cb(error);
              return;
            }
            this._fragments.push(buf);
          }
          this.dataMessage(cb);
          if (this._state === GET_INFO) this.startLoop(cb);
        });
      }
      /**
       * Handles a data message.
       *
       * @param {Function} cb Callback
       * @private
       */
      dataMessage(cb) {
        if (!this._fin) {
          this._state = GET_INFO;
          return;
        }
        const messageLength = this._messageLength;
        const fragments = this._fragments;
        this._totalPayloadLength = 0;
        this._messageLength = 0;
        this._fragmented = 0;
        this._numFragments = 0;
        this._fragments = [];
        if (this._opcode === 2) {
          let data;
          if (this._binaryType === "nodebuffer") {
            data = concat(fragments, messageLength);
          } else if (this._binaryType === "arraybuffer") {
            data = toArrayBuffer(concat(fragments, messageLength));
          } else if (this._binaryType === "blob") {
            data = new Blob(fragments);
          } else {
            data = fragments;
          }
          if (this._allowSynchronousEvents) {
            this.emit("message", data, true);
            this._state = GET_INFO;
          } else {
            this._state = DEFER_EVENT;
            setImmediate(() => {
              this.emit("message", data, true);
              this._state = GET_INFO;
              this.startLoop(cb);
            });
          }
        } else {
          const buf = concat(fragments, messageLength);
          if (!this._skipUTF8Validation && !isValidUTF8(buf)) {
            const error = this.createError(
              Error,
              "invalid UTF-8 sequence",
              true,
              1007,
              "WS_ERR_INVALID_UTF8"
            );
            cb(error);
            return;
          }
          if (this._state === INFLATING || this._allowSynchronousEvents) {
            this.emit("message", buf, false);
            this._state = GET_INFO;
          } else {
            this._state = DEFER_EVENT;
            setImmediate(() => {
              this.emit("message", buf, false);
              this._state = GET_INFO;
              this.startLoop(cb);
            });
          }
        }
      }
      /**
       * Handles a control message.
       *
       * @param {Buffer} data Data to handle
       * @return {(Error|RangeError|undefined)} A possible error
       * @private
       */
      controlMessage(data, cb) {
        if (this._opcode === 8) {
          if (data.length === 0) {
            this._loop = false;
            this.emit("conclude", 1005, EMPTY_BUFFER);
            this.end();
          } else {
            const code = data.readUInt16BE(0);
            if (!isValidStatusCode(code)) {
              const error = this.createError(
                RangeError,
                `invalid status code ${code}`,
                true,
                1002,
                "WS_ERR_INVALID_CLOSE_CODE"
              );
              cb(error);
              return;
            }
            const buf = new FastBuffer(
              data.buffer,
              data.byteOffset + 2,
              data.length - 2
            );
            if (!this._skipUTF8Validation && !isValidUTF8(buf)) {
              const error = this.createError(
                Error,
                "invalid UTF-8 sequence",
                true,
                1007,
                "WS_ERR_INVALID_UTF8"
              );
              cb(error);
              return;
            }
            this._loop = false;
            this.emit("conclude", code, buf);
            this.end();
          }
          this._state = GET_INFO;
          return;
        }
        if (this._allowSynchronousEvents) {
          this.emit(this._opcode === 9 ? "ping" : "pong", data);
          this._state = GET_INFO;
        } else {
          this._state = DEFER_EVENT;
          setImmediate(() => {
            this.emit(this._opcode === 9 ? "ping" : "pong", data);
            this._state = GET_INFO;
            this.startLoop(cb);
          });
        }
      }
      /**
       * Builds an error object.
       *
       * @param {function(new:Error|RangeError)} ErrorCtor The error constructor
       * @param {String} message The error message
       * @param {Boolean} prefix Specifies whether or not to add a default prefix to
       *     `message`
       * @param {Number} statusCode The status code
       * @param {String} errorCode The exposed error code
       * @return {(Error|RangeError)} The error
       * @private
       */
      createError(ErrorCtor, message, prefix, statusCode, errorCode) {
        this._loop = false;
        this._errored = true;
        const err = new ErrorCtor(
          prefix ? `Invalid WebSocket frame: ${message}` : message
        );
        Error.captureStackTrace(err, this.createError);
        err.code = errorCode;
        err[kStatusCode] = statusCode;
        return err;
      }
    };
    module.exports = Receiver2;
  }
});

// node_modules/ws/lib/sender.js
var require_sender = __commonJS({
  "node_modules/ws/lib/sender.js"(exports, module) {
    "use strict";
    var { Duplex } = __require("stream");
    var { randomFillSync } = __require("crypto");
    var {
      types: { isUint8Array }
    } = __require("util");
    var PerMessageDeflate2 = require_permessage_deflate();
    var { EMPTY_BUFFER, kWebSocket, NOOP } = require_constants();
    var { isBlob, isValidStatusCode } = require_validation();
    var { mask: applyMask, toBuffer } = require_buffer_util();
    var kByteLength = /* @__PURE__ */ Symbol("kByteLength");
    var maskBuffer = Buffer.alloc(4);
    var RANDOM_POOL_SIZE = 8 * 1024;
    var randomPool;
    var randomPoolPointer = RANDOM_POOL_SIZE;
    var DEFAULT = 0;
    var DEFLATING = 1;
    var GET_BLOB_DATA = 2;
    var Sender2 = class _Sender {
      /**
       * Creates a Sender instance.
       *
       * @param {Duplex} socket The connection socket
       * @param {Object} [extensions] An object containing the negotiated extensions
       * @param {Function} [generateMask] The function used to generate the masking
       *     key
       */
      constructor(socket, extensions, generateMask) {
        this._extensions = extensions || {};
        if (generateMask) {
          this._generateMask = generateMask;
          this._maskBuffer = Buffer.alloc(4);
        }
        this._socket = socket;
        this._firstFragment = true;
        this._compress = false;
        this._bufferedBytes = 0;
        this._queue = [];
        this._state = DEFAULT;
        this.onerror = NOOP;
        this[kWebSocket] = void 0;
      }
      /**
       * Frames a piece of data according to the HyBi WebSocket protocol.
       *
       * @param {(Buffer|String)} data The data to frame
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @return {(Buffer|String)[]} The framed data
       * @public
       */
      static frame(data, options) {
        let mask;
        let merge = false;
        let offset = 2;
        let skipMasking = false;
        if (options.mask) {
          mask = options.maskBuffer || maskBuffer;
          if (options.generateMask) {
            options.generateMask(mask);
          } else {
            if (randomPoolPointer === RANDOM_POOL_SIZE) {
              if (randomPool === void 0) {
                randomPool = Buffer.alloc(RANDOM_POOL_SIZE);
              }
              randomFillSync(randomPool, 0, RANDOM_POOL_SIZE);
              randomPoolPointer = 0;
            }
            mask[0] = randomPool[randomPoolPointer++];
            mask[1] = randomPool[randomPoolPointer++];
            mask[2] = randomPool[randomPoolPointer++];
            mask[3] = randomPool[randomPoolPointer++];
          }
          skipMasking = (mask[0] | mask[1] | mask[2] | mask[3]) === 0;
          offset = 6;
        }
        let dataLength;
        if (typeof data === "string") {
          if ((!options.mask || skipMasking) && options[kByteLength] !== void 0) {
            dataLength = options[kByteLength];
          } else {
            data = Buffer.from(data);
            dataLength = data.length;
          }
        } else {
          dataLength = data.length;
          merge = options.mask && options.readOnly && !skipMasking;
        }
        let payloadLength = dataLength;
        if (dataLength >= 65536) {
          offset += 8;
          payloadLength = 127;
        } else if (dataLength > 125) {
          offset += 2;
          payloadLength = 126;
        }
        const target = Buffer.allocUnsafe(merge ? dataLength + offset : offset);
        target[0] = options.fin ? options.opcode | 128 : options.opcode;
        if (options.rsv1) target[0] |= 64;
        target[1] = payloadLength;
        if (payloadLength === 126) {
          target.writeUInt16BE(dataLength, 2);
        } else if (payloadLength === 127) {
          target[2] = target[3] = 0;
          target.writeUIntBE(dataLength, 4, 6);
        }
        if (!options.mask) {
          return dataLength ? [target, data] : [target];
        }
        target[1] |= 128;
        target[offset - 4] = mask[0];
        target[offset - 3] = mask[1];
        target[offset - 2] = mask[2];
        target[offset - 1] = mask[3];
        if (!dataLength) return [target];
        if (skipMasking) return [target, data];
        if (merge) {
          applyMask(data, mask, target, offset, dataLength);
          return [target];
        }
        applyMask(data, mask, data, 0, dataLength);
        return [target, data];
      }
      /**
       * Sends a close message to the other peer.
       *
       * @param {Number} [code] The status code component of the body
       * @param {(String|Buffer)} [data] The message component of the body
       * @param {Boolean} [mask=false] Specifies whether or not to mask the message
       * @param {Function} [cb] Callback
       * @public
       */
      close(code, data, mask, cb) {
        let buf;
        if (code === void 0) {
          buf = EMPTY_BUFFER;
        } else if (typeof code !== "number" || !isValidStatusCode(code)) {
          throw new TypeError("First argument must be a valid error code number");
        } else if (data === void 0 || !data.length) {
          buf = Buffer.allocUnsafe(2);
          buf.writeUInt16BE(code, 0);
        } else {
          const length = Buffer.byteLength(data);
          if (length > 123) {
            throw new RangeError("The message must not be greater than 123 bytes");
          }
          buf = Buffer.allocUnsafe(2 + length);
          buf.writeUInt16BE(code, 0);
          if (typeof data === "string") {
            buf.write(data, 2);
          } else if (isUint8Array(data)) {
            buf.set(data, 2);
          } else {
            throw new TypeError("Second argument must be a string or a Uint8Array");
          }
        }
        const options = {
          [kByteLength]: buf.length,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 8,
          readOnly: false,
          rsv1: false
        };
        if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, buf, false, options, cb]);
        } else {
          this.sendFrame(_Sender.frame(buf, options), cb);
        }
      }
      /**
       * Sends a ping message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Boolean} [mask=false] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback
       * @public
       */
      ping(data, mask, cb) {
        let byteLength;
        let readOnly;
        if (typeof data === "string") {
          byteLength = Buffer.byteLength(data);
          readOnly = false;
        } else if (isBlob(data)) {
          byteLength = data.size;
          readOnly = false;
        } else {
          data = toBuffer(data);
          byteLength = data.length;
          readOnly = toBuffer.readOnly;
        }
        if (byteLength > 125) {
          throw new RangeError("The data size must not be greater than 125 bytes");
        }
        const options = {
          [kByteLength]: byteLength,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 9,
          readOnly,
          rsv1: false
        };
        if (isBlob(data)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data, false, options, cb]);
          } else {
            this.getBlobData(data, false, options, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data, false, options, cb]);
        } else {
          this.sendFrame(_Sender.frame(data, options), cb);
        }
      }
      /**
       * Sends a pong message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Boolean} [mask=false] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback
       * @public
       */
      pong(data, mask, cb) {
        let byteLength;
        let readOnly;
        if (typeof data === "string") {
          byteLength = Buffer.byteLength(data);
          readOnly = false;
        } else if (isBlob(data)) {
          byteLength = data.size;
          readOnly = false;
        } else {
          data = toBuffer(data);
          byteLength = data.length;
          readOnly = toBuffer.readOnly;
        }
        if (byteLength > 125) {
          throw new RangeError("The data size must not be greater than 125 bytes");
        }
        const options = {
          [kByteLength]: byteLength,
          fin: true,
          generateMask: this._generateMask,
          mask,
          maskBuffer: this._maskBuffer,
          opcode: 10,
          readOnly,
          rsv1: false
        };
        if (isBlob(data)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data, false, options, cb]);
          } else {
            this.getBlobData(data, false, options, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data, false, options, cb]);
        } else {
          this.sendFrame(_Sender.frame(data, options), cb);
        }
      }
      /**
       * Sends a data message to the other peer.
       *
       * @param {*} data The message to send
       * @param {Object} options Options object
       * @param {Boolean} [options.binary=false] Specifies whether `data` is binary
       *     or text
       * @param {Boolean} [options.compress=false] Specifies whether or not to
       *     compress `data`
       * @param {Boolean} [options.fin=false] Specifies whether the fragment is the
       *     last one
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Function} [cb] Callback
       * @public
       */
      send(data, options, cb) {
        const perMessageDeflate = this._extensions[PerMessageDeflate2.extensionName];
        let opcode = options.binary ? 2 : 1;
        let rsv1 = options.compress;
        let byteLength;
        let readOnly;
        if (typeof data === "string") {
          byteLength = Buffer.byteLength(data);
          readOnly = false;
        } else if (isBlob(data)) {
          byteLength = data.size;
          readOnly = false;
        } else {
          data = toBuffer(data);
          byteLength = data.length;
          readOnly = toBuffer.readOnly;
        }
        if (this._firstFragment) {
          this._firstFragment = false;
          if (rsv1 && perMessageDeflate && perMessageDeflate.params[perMessageDeflate._isServer ? "server_no_context_takeover" : "client_no_context_takeover"]) {
            rsv1 = byteLength >= perMessageDeflate._threshold;
          }
          this._compress = rsv1;
        } else {
          rsv1 = false;
          opcode = 0;
        }
        if (options.fin) this._firstFragment = true;
        const opts = {
          [kByteLength]: byteLength,
          fin: options.fin,
          generateMask: this._generateMask,
          mask: options.mask,
          maskBuffer: this._maskBuffer,
          opcode,
          readOnly,
          rsv1
        };
        if (isBlob(data)) {
          if (this._state !== DEFAULT) {
            this.enqueue([this.getBlobData, data, this._compress, opts, cb]);
          } else {
            this.getBlobData(data, this._compress, opts, cb);
          }
        } else if (this._state !== DEFAULT) {
          this.enqueue([this.dispatch, data, this._compress, opts, cb]);
        } else {
          this.dispatch(data, this._compress, opts, cb);
        }
      }
      /**
       * Gets the contents of a blob as binary data.
       *
       * @param {Blob} blob The blob
       * @param {Boolean} [compress=false] Specifies whether or not to compress
       *     the data
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @param {Function} [cb] Callback
       * @private
       */
      getBlobData(blob, compress, options, cb) {
        this._bufferedBytes += options[kByteLength];
        this._state = GET_BLOB_DATA;
        blob.arrayBuffer().then((arrayBuffer) => {
          if (this._socket.destroyed) {
            const err = new Error(
              "The socket was closed while the blob was being read"
            );
            process.nextTick(callCallbacks, this, err, cb);
            return;
          }
          this._bufferedBytes -= options[kByteLength];
          const data = toBuffer(arrayBuffer);
          if (!compress) {
            this._state = DEFAULT;
            this.sendFrame(_Sender.frame(data, options), cb);
            this.dequeue();
          } else {
            this.dispatch(data, compress, options, cb);
          }
        }).catch((err) => {
          process.nextTick(onError, this, err, cb);
        });
      }
      /**
       * Dispatches a message.
       *
       * @param {(Buffer|String)} data The message to send
       * @param {Boolean} [compress=false] Specifies whether or not to compress
       *     `data`
       * @param {Object} options Options object
       * @param {Boolean} [options.fin=false] Specifies whether or not to set the
       *     FIN bit
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Boolean} [options.mask=false] Specifies whether or not to mask
       *     `data`
       * @param {Buffer} [options.maskBuffer] The buffer used to store the masking
       *     key
       * @param {Number} options.opcode The opcode
       * @param {Boolean} [options.readOnly=false] Specifies whether `data` can be
       *     modified
       * @param {Boolean} [options.rsv1=false] Specifies whether or not to set the
       *     RSV1 bit
       * @param {Function} [cb] Callback
       * @private
       */
      dispatch(data, compress, options, cb) {
        if (!compress) {
          this.sendFrame(_Sender.frame(data, options), cb);
          return;
        }
        const perMessageDeflate = this._extensions[PerMessageDeflate2.extensionName];
        this._bufferedBytes += options[kByteLength];
        this._state = DEFLATING;
        perMessageDeflate.compress(data, options.fin, (_, buf) => {
          if (this._socket.destroyed) {
            const err = new Error(
              "The socket was closed while data was being compressed"
            );
            callCallbacks(this, err, cb);
            return;
          }
          this._bufferedBytes -= options[kByteLength];
          this._state = DEFAULT;
          options.readOnly = false;
          this.sendFrame(_Sender.frame(buf, options), cb);
          this.dequeue();
        });
      }
      /**
       * Executes queued send operations.
       *
       * @private
       */
      dequeue() {
        while (this._state === DEFAULT && this._queue.length) {
          const params = this._queue.shift();
          this._bufferedBytes -= params[3][kByteLength];
          Reflect.apply(params[0], this, params.slice(1));
        }
      }
      /**
       * Enqueues a send operation.
       *
       * @param {Array} params Send operation parameters.
       * @private
       */
      enqueue(params) {
        this._bufferedBytes += params[3][kByteLength];
        this._queue.push(params);
      }
      /**
       * Sends a frame.
       *
       * @param {(Buffer | String)[]} list The frame to send
       * @param {Function} [cb] Callback
       * @private
       */
      sendFrame(list, cb) {
        if (list.length === 2) {
          this._socket.cork();
          this._socket.write(list[0]);
          this._socket.write(list[1], cb);
          this._socket.uncork();
        } else {
          this._socket.write(list[0], cb);
        }
      }
    };
    module.exports = Sender2;
    function callCallbacks(sender, err, cb) {
      if (typeof cb === "function") cb(err);
      for (let i = 0; i < sender._queue.length; i++) {
        const params = sender._queue[i];
        const callback = params[params.length - 1];
        if (typeof callback === "function") callback(err);
      }
    }
    function onError(sender, err, cb) {
      callCallbacks(sender, err, cb);
      sender.onerror(err);
    }
  }
});

// node_modules/ws/lib/event-target.js
var require_event_target = __commonJS({
  "node_modules/ws/lib/event-target.js"(exports, module) {
    "use strict";
    var { kForOnEventAttribute, kListener } = require_constants();
    var kCode = /* @__PURE__ */ Symbol("kCode");
    var kData = /* @__PURE__ */ Symbol("kData");
    var kError = /* @__PURE__ */ Symbol("kError");
    var kMessage = /* @__PURE__ */ Symbol("kMessage");
    var kReason = /* @__PURE__ */ Symbol("kReason");
    var kTarget = /* @__PURE__ */ Symbol("kTarget");
    var kType = /* @__PURE__ */ Symbol("kType");
    var kWasClean = /* @__PURE__ */ Symbol("kWasClean");
    var Event = class {
      /**
       * Create a new `Event`.
       *
       * @param {String} type The name of the event
       * @throws {TypeError} If the `type` argument is not specified
       */
      constructor(type) {
        this[kTarget] = null;
        this[kType] = type;
      }
      /**
       * @type {*}
       */
      get target() {
        return this[kTarget];
      }
      /**
       * @type {String}
       */
      get type() {
        return this[kType];
      }
    };
    Object.defineProperty(Event.prototype, "target", { enumerable: true });
    Object.defineProperty(Event.prototype, "type", { enumerable: true });
    var CloseEvent = class extends Event {
      /**
       * Create a new `CloseEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {Number} [options.code=0] The status code explaining why the
       *     connection was closed
       * @param {String} [options.reason=''] A human-readable string explaining why
       *     the connection was closed
       * @param {Boolean} [options.wasClean=false] Indicates whether or not the
       *     connection was cleanly closed
       */
      constructor(type, options = {}) {
        super(type);
        this[kCode] = options.code === void 0 ? 0 : options.code;
        this[kReason] = options.reason === void 0 ? "" : options.reason;
        this[kWasClean] = options.wasClean === void 0 ? false : options.wasClean;
      }
      /**
       * @type {Number}
       */
      get code() {
        return this[kCode];
      }
      /**
       * @type {String}
       */
      get reason() {
        return this[kReason];
      }
      /**
       * @type {Boolean}
       */
      get wasClean() {
        return this[kWasClean];
      }
    };
    Object.defineProperty(CloseEvent.prototype, "code", { enumerable: true });
    Object.defineProperty(CloseEvent.prototype, "reason", { enumerable: true });
    Object.defineProperty(CloseEvent.prototype, "wasClean", { enumerable: true });
    var ErrorEvent = class extends Event {
      /**
       * Create a new `ErrorEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {*} [options.error=null] The error that generated this event
       * @param {String} [options.message=''] The error message
       */
      constructor(type, options = {}) {
        super(type);
        this[kError] = options.error === void 0 ? null : options.error;
        this[kMessage] = options.message === void 0 ? "" : options.message;
      }
      /**
       * @type {*}
       */
      get error() {
        return this[kError];
      }
      /**
       * @type {String}
       */
      get message() {
        return this[kMessage];
      }
    };
    Object.defineProperty(ErrorEvent.prototype, "error", { enumerable: true });
    Object.defineProperty(ErrorEvent.prototype, "message", { enumerable: true });
    var MessageEvent = class extends Event {
      /**
       * Create a new `MessageEvent`.
       *
       * @param {String} type The name of the event
       * @param {Object} [options] A dictionary object that allows for setting
       *     attributes via object members of the same name
       * @param {*} [options.data=null] The message content
       */
      constructor(type, options = {}) {
        super(type);
        this[kData] = options.data === void 0 ? null : options.data;
      }
      /**
       * @type {*}
       */
      get data() {
        return this[kData];
      }
    };
    Object.defineProperty(MessageEvent.prototype, "data", { enumerable: true });
    var EventTarget = {
      /**
       * Register an event listener.
       *
       * @param {String} type A string representing the event type to listen for
       * @param {(Function|Object)} handler The listener to add
       * @param {Object} [options] An options object specifies characteristics about
       *     the event listener
       * @param {Boolean} [options.once=false] A `Boolean` indicating that the
       *     listener should be invoked at most once after being added. If `true`,
       *     the listener would be automatically removed when invoked.
       * @public
       */
      addEventListener(type, handler, options = {}) {
        for (const listener of this.listeners(type)) {
          if (!options[kForOnEventAttribute] && listener[kListener] === handler && !listener[kForOnEventAttribute]) {
            return;
          }
        }
        let wrapper;
        if (type === "message") {
          wrapper = function onMessage(data, isBinary) {
            const event = new MessageEvent("message", {
              data: isBinary ? data : data.toString()
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "close") {
          wrapper = function onClose(code, message) {
            const event = new CloseEvent("close", {
              code,
              reason: message.toString(),
              wasClean: this._closeFrameReceived && this._closeFrameSent
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "error") {
          wrapper = function onError(error) {
            const event = new ErrorEvent("error", {
              error,
              message: error.message
            });
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else if (type === "open") {
          wrapper = function onOpen() {
            const event = new Event("open");
            event[kTarget] = this;
            callListener(handler, this, event);
          };
        } else {
          return;
        }
        wrapper[kForOnEventAttribute] = !!options[kForOnEventAttribute];
        wrapper[kListener] = handler;
        if (options.once) {
          this.once(type, wrapper);
        } else {
          this.on(type, wrapper);
        }
      },
      /**
       * Remove an event listener.
       *
       * @param {String} type A string representing the event type to remove
       * @param {(Function|Object)} handler The listener to remove
       * @public
       */
      removeEventListener(type, handler) {
        for (const listener of this.listeners(type)) {
          if (listener[kListener] === handler && !listener[kForOnEventAttribute]) {
            this.removeListener(type, listener);
            break;
          }
        }
      }
    };
    module.exports = {
      CloseEvent,
      ErrorEvent,
      Event,
      EventTarget,
      MessageEvent
    };
    function callListener(listener, thisArg, event) {
      if (typeof listener === "object" && listener.handleEvent) {
        listener.handleEvent.call(listener, event);
      } else {
        listener.call(thisArg, event);
      }
    }
  }
});

// node_modules/ws/lib/extension.js
var require_extension = __commonJS({
  "node_modules/ws/lib/extension.js"(exports, module) {
    "use strict";
    var { tokenChars } = require_validation();
    function push(dest, name, elem) {
      if (dest[name] === void 0) dest[name] = [elem];
      else dest[name].push(elem);
    }
    function parse(header) {
      const offers = /* @__PURE__ */ Object.create(null);
      let params = /* @__PURE__ */ Object.create(null);
      let mustUnescape = false;
      let isEscaping = false;
      let inQuotes = false;
      let extensionName;
      let paramName;
      let start = -1;
      let code = -1;
      let end = -1;
      let i = 0;
      for (; i < header.length; i++) {
        code = header.charCodeAt(i);
        if (extensionName === void 0) {
          if (end === -1 && tokenChars[code] === 1) {
            if (start === -1) start = i;
          } else if (i !== 0 && (code === 32 || code === 9)) {
            if (end === -1 && start !== -1) end = i;
          } else if (code === 59 || code === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (end === -1) end = i;
            const name = header.slice(start, end);
            if (code === 44) {
              push(offers, name, params);
              params = /* @__PURE__ */ Object.create(null);
            } else {
              extensionName = name;
            }
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
        } else if (paramName === void 0) {
          if (end === -1 && tokenChars[code] === 1) {
            if (start === -1) start = i;
          } else if (code === 32 || code === 9) {
            if (end === -1 && start !== -1) end = i;
          } else if (code === 59 || code === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (end === -1) end = i;
            push(params, header.slice(start, end), true);
            if (code === 44) {
              push(offers, extensionName, params);
              params = /* @__PURE__ */ Object.create(null);
              extensionName = void 0;
            }
            start = end = -1;
          } else if (code === 61 && start !== -1 && end === -1) {
            paramName = header.slice(start, i);
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
        } else {
          if (isEscaping) {
            if (tokenChars[code] !== 1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (start === -1) start = i;
            else if (!mustUnescape) mustUnescape = true;
            isEscaping = false;
          } else if (inQuotes) {
            if (tokenChars[code] === 1) {
              if (start === -1) start = i;
            } else if (code === 34 && start !== -1) {
              inQuotes = false;
              end = i;
            } else if (code === 92) {
              isEscaping = true;
            } else {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
          } else if (code === 34 && header.charCodeAt(i - 1) === 61) {
            inQuotes = true;
          } else if (end === -1 && tokenChars[code] === 1) {
            if (start === -1) start = i;
          } else if (start !== -1 && (code === 32 || code === 9)) {
            if (end === -1) end = i;
          } else if (code === 59 || code === 44) {
            if (start === -1) {
              throw new SyntaxError(`Unexpected character at index ${i}`);
            }
            if (end === -1) end = i;
            let value = header.slice(start, end);
            if (mustUnescape) {
              value = value.replace(/\\/g, "");
              mustUnescape = false;
            }
            push(params, paramName, value);
            if (code === 44) {
              push(offers, extensionName, params);
              params = /* @__PURE__ */ Object.create(null);
              extensionName = void 0;
            }
            paramName = void 0;
            start = end = -1;
          } else {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
        }
      }
      if (start === -1 || inQuotes || code === 32 || code === 9) {
        throw new SyntaxError("Unexpected end of input");
      }
      if (end === -1) end = i;
      const token = header.slice(start, end);
      if (extensionName === void 0) {
        push(offers, token, params);
      } else {
        if (paramName === void 0) {
          push(params, token, true);
        } else if (mustUnescape) {
          push(params, paramName, token.replace(/\\/g, ""));
        } else {
          push(params, paramName, token);
        }
        push(offers, extensionName, params);
      }
      return offers;
    }
    function format(extensions) {
      return Object.keys(extensions).map((extension2) => {
        let configurations = extensions[extension2];
        if (!Array.isArray(configurations)) configurations = [configurations];
        return configurations.map((params) => {
          return [extension2].concat(
            Object.keys(params).map((k) => {
              let values = params[k];
              if (!Array.isArray(values)) values = [values];
              return values.map((v) => v === true ? k : `${k}=${v}`).join("; ");
            })
          ).join("; ");
        }).join(", ");
      }).join(", ");
    }
    module.exports = { format, parse };
  }
});

// node_modules/ws/lib/websocket.js
var require_websocket = __commonJS({
  "node_modules/ws/lib/websocket.js"(exports, module) {
    "use strict";
    var EventEmitter = __require("events");
    var https = __require("https");
    var http = __require("http");
    var net = __require("net");
    var querystring = __require("querystring");
    var tls = __require("tls");
    var { randomBytes, createHash } = __require("crypto");
    var { Duplex, Readable } = __require("stream");
    var { URL } = __require("url");
    var PerMessageDeflate2 = require_permessage_deflate();
    var Receiver2 = require_receiver();
    var Sender2 = require_sender();
    var { isBlob } = require_validation();
    var {
      BINARY_TYPES,
      CLOSE_TIMEOUT,
      EMPTY_BUFFER,
      GUID,
      kForOnEventAttribute,
      kListener,
      kStatusCode,
      kWebSocket,
      NOOP
    } = require_constants();
    var {
      EventTarget: { addEventListener, removeEventListener }
    } = require_event_target();
    var { format, parse } = require_extension();
    var { toBuffer } = require_buffer_util();
    var kAborted = /* @__PURE__ */ Symbol("kAborted");
    var protocolVersions = [8, 13];
    var readyStates = ["CONNECTING", "OPEN", "CLOSING", "CLOSED"];
    var subprotocolRegex = /^[!#$%&'*+\-.0-9A-Z^_`|a-z~]+$/;
    var WebSocket2 = class _WebSocket extends EventEmitter {
      /**
       * Create a new `WebSocket`.
       *
       * @param {(String|URL)} address The URL to which to connect
       * @param {(String|String[])} [protocols] The subprotocols
       * @param {Object} [options] Connection options
       */
      constructor(address, protocols, options) {
        super();
        this._binaryType = BINARY_TYPES[0];
        this._closeCode = 1006;
        this._closeFrameReceived = false;
        this._closeFrameSent = false;
        this._closeMessage = EMPTY_BUFFER;
        this._closeTimer = null;
        this._errorEmitted = false;
        this._extensions = {};
        this._paused = false;
        this._protocol = "";
        this._readyState = _WebSocket.CONNECTING;
        this._receiver = null;
        this._sender = null;
        this._socket = null;
        if (address !== null) {
          this._bufferedAmount = 0;
          this._isServer = false;
          this._redirects = 0;
          if (protocols === void 0) {
            if (!options || options.protocols === void 0) {
              protocols = [];
            } else if (Array.isArray(options.protocols)) {
              protocols = options.protocols;
            } else {
              protocols = [options.protocols];
            }
          } else if (!Array.isArray(protocols)) {
            if (typeof protocols === "object" && protocols !== null) {
              options = protocols;
              if (options.protocols === void 0) {
                protocols = [];
              } else if (Array.isArray(options.protocols)) {
                protocols = options.protocols;
              } else {
                protocols = [options.protocols];
              }
            } else {
              protocols = [protocols];
            }
          }
          options = initAsClient(this, address, protocols, options);
        } else {
          this._isServer = true;
        }
        if (options.autoPong) {
          this._autoPong = true;
          this._autoPongComplete = () => autoPongComplete(this);
          this._pendingAutoPongs = 0;
          this._maxPendingAutoPongs = options.maxPendingAutoPongs | 0;
        }
        this._closeTimeout = options.closeTimeout;
      }
      /**
       * For historical reasons, the custom "nodebuffer" type is used by the default
       * instead of "blob".
       *
       * @type {String}
       */
      get binaryType() {
        return this._binaryType;
      }
      set binaryType(type) {
        if (!BINARY_TYPES.includes(type)) return;
        this._binaryType = type;
        if (this._receiver) this._receiver._binaryType = type;
      }
      /**
       * @type {Number}
       */
      get bufferedAmount() {
        if (!this._socket) return this._bufferedAmount;
        return this._socket._writableState.length + this._sender._bufferedBytes;
      }
      /**
       * @type {String}
       */
      get extensions() {
        return Object.keys(this._extensions).join();
      }
      /**
       * @type {Boolean}
       */
      get isPaused() {
        return this._paused;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onclose() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onerror() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onopen() {
        return null;
      }
      /**
       * @type {Function}
       */
      /* istanbul ignore next */
      get onmessage() {
        return null;
      }
      /**
       * @type {String}
       */
      get protocol() {
        return this._protocol;
      }
      /**
       * @type {Number}
       */
      get readyState() {
        return this._readyState;
      }
      /**
       * @type {String}
       */
      get url() {
        return this._url;
      }
      /**
       * Set up the socket and the internal resources.
       *
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Object} options Options object
       * @param {Boolean} [options.allowSynchronousEvents=false] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {Function} [options.generateMask] The function used to generate the
       *     masking key
       * @param {Number} [options.maxBufferedChunks=0] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=0] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=0] The maximum allowed message size
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       * @private
       */
      setSocket(socket, head, options) {
        const receiver = new Receiver2({
          allowSynchronousEvents: options.allowSynchronousEvents,
          binaryType: this.binaryType,
          extensions: this._extensions,
          isServer: this._isServer,
          maxBufferedChunks: options.maxBufferedChunks,
          maxFragments: options.maxFragments,
          maxPayload: options.maxPayload,
          skipUTF8Validation: options.skipUTF8Validation
        });
        const sender = new Sender2(socket, this._extensions, options.generateMask);
        this._receiver = receiver;
        this._sender = sender;
        this._socket = socket;
        receiver[kWebSocket] = this;
        sender[kWebSocket] = this;
        socket[kWebSocket] = this;
        receiver.on("conclude", receiverOnConclude);
        receiver.on("drain", receiverOnDrain);
        receiver.on("error", receiverOnError);
        receiver.on("message", receiverOnMessage);
        receiver.on("ping", receiverOnPing);
        receiver.on("pong", receiverOnPong);
        sender.onerror = senderOnError;
        if (socket.setTimeout) socket.setTimeout(0);
        if (socket.setNoDelay) socket.setNoDelay();
        if (head.length > 0) socket.unshift(head);
        socket.on("close", socketOnClose);
        socket.on("data", socketOnData);
        socket.on("end", socketOnEnd);
        socket.on("error", socketOnError);
        this._readyState = _WebSocket.OPEN;
        this.emit("open");
      }
      /**
       * Emit the `'close'` event.
       *
       * @private
       */
      emitClose() {
        if (!this._socket) {
          this._readyState = _WebSocket.CLOSED;
          this.emit("close", this._closeCode, this._closeMessage);
          return;
        }
        if (this._extensions[PerMessageDeflate2.extensionName]) {
          this._extensions[PerMessageDeflate2.extensionName].cleanup();
        }
        this._receiver.removeAllListeners();
        this._readyState = _WebSocket.CLOSED;
        this.emit("close", this._closeCode, this._closeMessage);
      }
      /**
       * Start a closing handshake.
       *
       *          +----------+   +-----------+   +----------+
       *     - - -|ws.close()|-->|close frame|-->|ws.close()|- - -
       *    |     +----------+   +-----------+   +----------+     |
       *          +----------+   +-----------+         |
       * CLOSING  |ws.close()|<--|close frame|<--+-----+       CLOSING
       *          +----------+   +-----------+   |
       *    |           |                        |   +---+        |
       *                +------------------------+-->|fin| - - - -
       *    |         +---+                      |   +---+
       *     - - - - -|fin|<---------------------+
       *              +---+
       *
       * @param {Number} [code] Status code explaining why the connection is closing
       * @param {(String|Buffer)} [data] The reason why the connection is
       *     closing
       * @public
       */
      close(code, data) {
        if (this.readyState === _WebSocket.CLOSED) return;
        if (this.readyState === _WebSocket.CONNECTING) {
          const msg = "WebSocket was closed before the connection was established";
          abortHandshake(this, this._req, msg);
          return;
        }
        if (this.readyState === _WebSocket.CLOSING) {
          if (this._closeFrameSent && (this._closeFrameReceived || this._receiver._writableState.errorEmitted)) {
            this._socket.end();
          }
          return;
        }
        this._sender.close(code, data, !this._isServer, (err) => {
          if (err) return;
          this._closeFrameSent = true;
          if (this._closeFrameReceived || this._receiver._writableState.errorEmitted) {
            this._socket.end();
          }
        });
        this._readyState = _WebSocket.CLOSING;
        setCloseTimer(this);
      }
      /**
       * Pause the socket.
       *
       * @public
       */
      pause() {
        if (this.readyState === _WebSocket.CONNECTING || this.readyState === _WebSocket.CLOSED) {
          return;
        }
        this._paused = true;
        this._socket.pause();
      }
      /**
       * Send a ping.
       *
       * @param {*} [data] The data to send
       * @param {Boolean} [mask] Indicates whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when the ping is sent
       * @public
       */
      ping(data, mask, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof data === "function") {
          cb = data;
          data = mask = void 0;
        } else if (typeof mask === "function") {
          cb = mask;
          mask = void 0;
        }
        if (typeof data === "number") data = data.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data, cb);
          return;
        }
        if (mask === void 0) mask = !this._isServer;
        this._sender.ping(data || EMPTY_BUFFER, mask, cb);
      }
      /**
       * Send a pong.
       *
       * @param {*} [data] The data to send
       * @param {Boolean} [mask] Indicates whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when the pong is sent
       * @public
       */
      pong(data, mask, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof data === "function") {
          cb = data;
          data = mask = void 0;
        } else if (typeof mask === "function") {
          cb = mask;
          mask = void 0;
        }
        if (typeof data === "number") data = data.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data, cb);
          return;
        }
        if (mask === void 0) mask = !this._isServer;
        this._sender.pong(data || EMPTY_BUFFER, mask, cb);
      }
      /**
       * Resume the socket.
       *
       * @public
       */
      resume() {
        if (this.readyState === _WebSocket.CONNECTING || this.readyState === _WebSocket.CLOSED) {
          return;
        }
        this._paused = false;
        if (!this._receiver._writableState.needDrain) this._socket.resume();
      }
      /**
       * Send a data message.
       *
       * @param {*} data The message to send
       * @param {Object} [options] Options object
       * @param {Boolean} [options.binary] Specifies whether `data` is binary or
       *     text
       * @param {Boolean} [options.compress] Specifies whether or not to compress
       *     `data`
       * @param {Boolean} [options.fin=true] Specifies whether the fragment is the
       *     last one
       * @param {Boolean} [options.mask] Specifies whether or not to mask `data`
       * @param {Function} [cb] Callback which is executed when data is written out
       * @public
       */
      send(data, options, cb) {
        if (this.readyState === _WebSocket.CONNECTING) {
          throw new Error("WebSocket is not open: readyState 0 (CONNECTING)");
        }
        if (typeof options === "function") {
          cb = options;
          options = {};
        }
        if (typeof data === "number") data = data.toString();
        if (this.readyState !== _WebSocket.OPEN) {
          sendAfterClose(this, data, cb);
          return;
        }
        const opts = {
          binary: typeof data !== "string",
          mask: !this._isServer,
          compress: true,
          fin: true,
          ...options
        };
        if (!this._extensions[PerMessageDeflate2.extensionName]) {
          opts.compress = false;
        }
        this._sender.send(data || EMPTY_BUFFER, opts, cb);
      }
      /**
       * Forcibly close the connection.
       *
       * @public
       */
      terminate() {
        if (this.readyState === _WebSocket.CLOSED) return;
        if (this.readyState === _WebSocket.CONNECTING) {
          const msg = "WebSocket was closed before the connection was established";
          abortHandshake(this, this._req, msg);
          return;
        }
        if (this._socket) {
          this._readyState = _WebSocket.CLOSING;
          this._socket.destroy();
        }
      }
    };
    Object.defineProperty(WebSocket2, "CONNECTING", {
      enumerable: true,
      value: readyStates.indexOf("CONNECTING")
    });
    Object.defineProperty(WebSocket2.prototype, "CONNECTING", {
      enumerable: true,
      value: readyStates.indexOf("CONNECTING")
    });
    Object.defineProperty(WebSocket2, "OPEN", {
      enumerable: true,
      value: readyStates.indexOf("OPEN")
    });
    Object.defineProperty(WebSocket2.prototype, "OPEN", {
      enumerable: true,
      value: readyStates.indexOf("OPEN")
    });
    Object.defineProperty(WebSocket2, "CLOSING", {
      enumerable: true,
      value: readyStates.indexOf("CLOSING")
    });
    Object.defineProperty(WebSocket2.prototype, "CLOSING", {
      enumerable: true,
      value: readyStates.indexOf("CLOSING")
    });
    Object.defineProperty(WebSocket2, "CLOSED", {
      enumerable: true,
      value: readyStates.indexOf("CLOSED")
    });
    Object.defineProperty(WebSocket2.prototype, "CLOSED", {
      enumerable: true,
      value: readyStates.indexOf("CLOSED")
    });
    [
      "binaryType",
      "bufferedAmount",
      "extensions",
      "isPaused",
      "protocol",
      "readyState",
      "url"
    ].forEach((property) => {
      Object.defineProperty(WebSocket2.prototype, property, { enumerable: true });
    });
    ["open", "error", "close", "message"].forEach((method) => {
      Object.defineProperty(WebSocket2.prototype, `on${method}`, {
        enumerable: true,
        get() {
          for (const listener of this.listeners(method)) {
            if (listener[kForOnEventAttribute]) return listener[kListener];
          }
          return null;
        },
        set(handler) {
          for (const listener of this.listeners(method)) {
            if (listener[kForOnEventAttribute]) {
              this.removeListener(method, listener);
              break;
            }
          }
          if (typeof handler !== "function") return;
          this.addEventListener(method, handler, {
            [kForOnEventAttribute]: true
          });
        }
      });
    });
    WebSocket2.prototype.addEventListener = addEventListener;
    WebSocket2.prototype.removeEventListener = removeEventListener;
    module.exports = WebSocket2;
    function initAsClient(websocket, address, protocols, options) {
      const opts = {
        allowSynchronousEvents: true,
        autoPong: true,
        closeTimeout: CLOSE_TIMEOUT,
        protocolVersion: protocolVersions[1],
        maxBufferedChunks: 256 * 1024,
        maxFragments: 16 * 1024,
        maxPayload: 100 * 1024 * 1024,
        maxPendingAutoPongs: 60,
        skipUTF8Validation: false,
        perMessageDeflate: true,
        followRedirects: false,
        maxRedirects: 10,
        ...options,
        socketPath: void 0,
        hostname: void 0,
        protocol: void 0,
        protocols: void 0,
        timeout: void 0,
        method: "GET",
        host: void 0,
        path: void 0,
        port: void 0
      };
      if (!protocolVersions.includes(opts.protocolVersion)) {
        throw new RangeError(
          `Unsupported protocol version: ${opts.protocolVersion} (supported versions: ${protocolVersions.join(", ")})`
        );
      }
      let parsedUrl;
      if (address instanceof URL) {
        parsedUrl = address;
      } else {
        try {
          parsedUrl = new URL(address);
        } catch {
          throw new SyntaxError(`Invalid URL: ${address}`);
        }
      }
      if (parsedUrl.protocol === "http:" || parsedUrl.protocol === "https:") {
        parsedUrl = new URL(parsedUrl);
        parsedUrl.protocol = parsedUrl.protocol === "http:" ? "ws:" : "wss:";
      }
      websocket._url = parsedUrl.href;
      const isSecure = parsedUrl.protocol === "wss:";
      const isIpcUrl = parsedUrl.protocol === "ws+unix:";
      let invalidUrlMessage;
      if (parsedUrl.protocol !== "ws:" && !isSecure && !isIpcUrl) {
        invalidUrlMessage = `The URL's protocol must be one of "ws:", "wss:", "http:", "https:", or "ws+unix:"`;
      } else if (isIpcUrl && !parsedUrl.pathname) {
        invalidUrlMessage = "The URL's pathname is empty";
      } else if (parsedUrl.hash) {
        invalidUrlMessage = "The URL contains a fragment identifier";
      }
      if (invalidUrlMessage) {
        const err = new SyntaxError(invalidUrlMessage);
        if (websocket._redirects === 0) {
          throw err;
        } else {
          emitErrorAndClose(websocket, err);
          return;
        }
      }
      const defaultPort = isSecure ? 443 : 80;
      const key = randomBytes(16).toString("base64");
      const request = isSecure ? https.request : http.request;
      const protocolSet = /* @__PURE__ */ new Set();
      let perMessageDeflate;
      opts.createConnection = opts.createConnection || (isSecure ? tlsConnect : netConnect);
      opts.defaultPort = opts.defaultPort || defaultPort;
      opts.port = parsedUrl.port || defaultPort;
      opts.host = parsedUrl.hostname.startsWith("[") ? parsedUrl.hostname.slice(1, -1) : parsedUrl.hostname;
      opts.headers = {
        ...opts.headers,
        "Sec-WebSocket-Version": opts.protocolVersion,
        "Sec-WebSocket-Key": key,
        Connection: "Upgrade",
        Upgrade: "websocket"
      };
      opts.path = parsedUrl.pathname + parsedUrl.search;
      opts.timeout = opts.handshakeTimeout;
      if (opts.perMessageDeflate) {
        perMessageDeflate = new PerMessageDeflate2({
          ...opts.perMessageDeflate,
          isServer: false,
          maxPayload: opts.maxPayload
        });
        opts.headers["Sec-WebSocket-Extensions"] = format({
          [PerMessageDeflate2.extensionName]: perMessageDeflate.offer()
        });
      }
      if (protocols.length) {
        for (const protocol of protocols) {
          if (typeof protocol !== "string" || !subprotocolRegex.test(protocol) || protocolSet.has(protocol)) {
            throw new SyntaxError(
              "An invalid or duplicated subprotocol was specified"
            );
          }
          protocolSet.add(protocol);
        }
        opts.headers["Sec-WebSocket-Protocol"] = protocols.join(",");
      }
      if (opts.origin) {
        if (opts.protocolVersion < 13) {
          opts.headers["Sec-WebSocket-Origin"] = opts.origin;
        } else {
          opts.headers.Origin = opts.origin;
        }
      }
      if (parsedUrl.username || parsedUrl.password) {
        const username = querystring.unescape(parsedUrl.username);
        const password = querystring.unescape(parsedUrl.password);
        opts.auth = `${username}:${password}`;
      }
      if (isIpcUrl) {
        const i = opts.path.indexOf(":");
        if (i === -1) {
          opts.socketPath = opts.path;
          opts.path = "";
        } else {
          opts.socketPath = opts.path.slice(0, i);
          opts.path = opts.path.slice(i + 1);
        }
      }
      let req;
      if (opts.followRedirects) {
        if (websocket._redirects === 0) {
          websocket._originalIpc = isIpcUrl;
          websocket._originalSecure = isSecure;
          websocket._originalHostOrSocketPath = isIpcUrl ? opts.socketPath : parsedUrl.host;
          const headers = options && options.headers;
          options = { ...options, headers: {} };
          if (headers) {
            for (const [key2, value] of Object.entries(headers)) {
              options.headers[key2.toLowerCase()] = value;
            }
          }
        } else if (websocket.listenerCount("redirect") === 0) {
          const isSameHost = isIpcUrl ? websocket._originalIpc ? opts.socketPath === websocket._originalHostOrSocketPath : false : websocket._originalIpc ? false : parsedUrl.host === websocket._originalHostOrSocketPath;
          if (!isSameHost || websocket._originalSecure && !isSecure) {
            delete opts.headers.authorization;
            delete opts.headers.cookie;
            if (!isSameHost) delete opts.headers.host;
            opts.auth = void 0;
          }
        }
        if (opts.auth && !options.headers.authorization) {
          options.headers.authorization = "Basic " + Buffer.from(opts.auth).toString("base64");
        }
        req = websocket._req = request(opts);
        if (websocket._redirects) {
          websocket.emit("redirect", websocket.url, req);
        }
      } else {
        req = websocket._req = request(opts);
      }
      if (opts.timeout) {
        req.on("timeout", () => {
          abortHandshake(websocket, req, "Opening handshake has timed out");
        });
      }
      req.on("error", (err) => {
        if (req === null || req[kAborted]) return;
        req = websocket._req = null;
        emitErrorAndClose(websocket, err);
      });
      req.on("response", (res) => {
        const location = res.headers.location;
        const statusCode = res.statusCode;
        if (location && opts.followRedirects && statusCode >= 300 && statusCode < 400) {
          if (++websocket._redirects > opts.maxRedirects) {
            abortHandshake(websocket, req, "Maximum redirects exceeded");
            return;
          }
          req.abort();
          let addr;
          try {
            addr = new URL(location, address);
          } catch (e) {
            const err = new SyntaxError(`Invalid URL: ${location}`);
            emitErrorAndClose(websocket, err);
            return;
          }
          initAsClient(websocket, addr, protocols, options);
        } else if (!websocket.emit("unexpected-response", req, res)) {
          abortHandshake(
            websocket,
            req,
            `Unexpected server response: ${res.statusCode}`
          );
        }
      });
      req.on("upgrade", (res, socket, head) => {
        websocket.emit("upgrade", res);
        if (websocket.readyState !== WebSocket2.CONNECTING) return;
        req = websocket._req = null;
        const upgrade = res.headers.upgrade;
        if (upgrade === void 0 || upgrade.toLowerCase() !== "websocket") {
          abortHandshake(websocket, socket, "Invalid Upgrade header");
          return;
        }
        const digest = createHash("sha1").update(key + GUID).digest("base64");
        if (res.headers["sec-websocket-accept"] !== digest) {
          abortHandshake(websocket, socket, "Invalid Sec-WebSocket-Accept header");
          return;
        }
        const serverProt = res.headers["sec-websocket-protocol"];
        let protError;
        if (serverProt !== void 0) {
          if (!protocolSet.size) {
            protError = "Server sent a subprotocol but none was requested";
          } else if (!protocolSet.has(serverProt)) {
            protError = "Server sent an invalid subprotocol";
          }
        } else if (protocolSet.size) {
          protError = "Server sent no subprotocol";
        }
        if (protError) {
          abortHandshake(websocket, socket, protError);
          return;
        }
        if (serverProt) websocket._protocol = serverProt;
        const secWebSocketExtensions = res.headers["sec-websocket-extensions"];
        if (secWebSocketExtensions !== void 0) {
          if (!perMessageDeflate) {
            const message = "Server sent a Sec-WebSocket-Extensions header but no extension was requested";
            abortHandshake(websocket, socket, message);
            return;
          }
          let extensions;
          try {
            extensions = parse(secWebSocketExtensions);
          } catch (err) {
            const message = "Invalid Sec-WebSocket-Extensions header";
            abortHandshake(websocket, socket, message);
            return;
          }
          const extensionNames = Object.keys(extensions);
          if (extensionNames.length !== 1 || extensionNames[0] !== PerMessageDeflate2.extensionName) {
            const message = "Server indicated an extension that was not requested";
            abortHandshake(websocket, socket, message);
            return;
          }
          try {
            perMessageDeflate.accept(extensions[PerMessageDeflate2.extensionName]);
          } catch (err) {
            const message = "Invalid Sec-WebSocket-Extensions header";
            abortHandshake(websocket, socket, message);
            return;
          }
          websocket._extensions[PerMessageDeflate2.extensionName] = perMessageDeflate;
        }
        websocket.setSocket(socket, head, {
          allowSynchronousEvents: opts.allowSynchronousEvents,
          generateMask: opts.generateMask,
          maxBufferedChunks: opts.maxBufferedChunks,
          maxFragments: opts.maxFragments,
          maxPayload: opts.maxPayload,
          skipUTF8Validation: opts.skipUTF8Validation
        });
      });
      if (opts.finishRequest) {
        opts.finishRequest(req, websocket);
      } else {
        req.end();
      }
      return opts;
    }
    function emitErrorAndClose(websocket, err) {
      websocket._readyState = WebSocket2.CLOSING;
      websocket._errorEmitted = true;
      websocket.emit("error", err);
      websocket.emitClose();
    }
    function netConnect(options) {
      options.path = options.socketPath;
      return net.connect(options);
    }
    function tlsConnect(options) {
      options.path = void 0;
      if (!options.servername && options.servername !== "") {
        options.servername = net.isIP(options.host) ? "" : options.host;
      }
      return tls.connect(options);
    }
    function abortHandshake(websocket, stream, message) {
      websocket._readyState = WebSocket2.CLOSING;
      const err = new Error(message);
      Error.captureStackTrace(err, abortHandshake);
      if (stream.setHeader) {
        stream[kAborted] = true;
        stream.abort();
        if (stream.socket && !stream.socket.destroyed) {
          stream.socket.destroy();
        }
        process.nextTick(emitErrorAndClose, websocket, err);
      } else {
        stream.destroy(err);
        stream.once("error", websocket.emit.bind(websocket, "error"));
        stream.once("close", websocket.emitClose.bind(websocket));
      }
    }
    function sendAfterClose(websocket, data, cb) {
      if (data) {
        const length = isBlob(data) ? data.size : toBuffer(data).length;
        if (websocket._socket) websocket._sender._bufferedBytes += length;
        else websocket._bufferedAmount += length;
      }
      if (cb) {
        const err = new Error(
          `WebSocket is not open: readyState ${websocket.readyState} (${readyStates[websocket.readyState]})`
        );
        process.nextTick(cb, err);
      }
    }
    function receiverOnConclude(code, reason) {
      const websocket = this[kWebSocket];
      websocket._closeFrameReceived = true;
      websocket._closeCode = code;
      if (reason.length === 0) {
        websocket._closeMessage = EMPTY_BUFFER;
      } else {
        websocket._closeMessage = Buffer.allocUnsafeSlow(reason.length);
        websocket._closeMessage.set(reason);
      }
      if (websocket._socket[kWebSocket] === void 0) return;
      websocket._socket.removeListener("data", socketOnData);
      process.nextTick(resume, websocket._socket);
      if (code === 1005) websocket.close();
      else websocket.close(code, reason);
    }
    function receiverOnDrain() {
      const websocket = this[kWebSocket];
      if (!websocket.isPaused) websocket._socket.resume();
    }
    function receiverOnError(err) {
      const websocket = this[kWebSocket];
      if (websocket._socket[kWebSocket] !== void 0) {
        websocket._socket.removeListener("data", socketOnData);
        process.nextTick(resume, websocket._socket);
        websocket.close(err[kStatusCode]);
      }
      if (!websocket._errorEmitted) {
        websocket._errorEmitted = true;
        websocket.emit("error", err);
      }
    }
    function receiverOnFinish() {
      this[kWebSocket].emitClose();
    }
    function receiverOnMessage(data, isBinary) {
      this[kWebSocket].emit("message", data, isBinary);
    }
    function receiverOnPing(data) {
      const websocket = this[kWebSocket];
      if (websocket._autoPong && websocket.readyState === WebSocket2.OPEN) {
        if (websocket._maxPendingAutoPongs > 0 && websocket._pendingAutoPongs >= websocket._maxPendingAutoPongs) {
          websocket.terminate();
        } else {
          websocket._pendingAutoPongs++;
          websocket.pong(data, !this._isServer, websocket._autoPongComplete);
        }
      }
      websocket.emit("ping", data);
    }
    function autoPongComplete(websocket) {
      websocket._pendingAutoPongs--;
    }
    function receiverOnPong(data) {
      this[kWebSocket].emit("pong", data);
    }
    function resume(stream) {
      stream.resume();
    }
    function senderOnError(err) {
      const websocket = this[kWebSocket];
      if (websocket.readyState === WebSocket2.CLOSED) return;
      if (websocket.readyState === WebSocket2.OPEN) {
        websocket._readyState = WebSocket2.CLOSING;
        setCloseTimer(websocket);
      }
      this._socket.end();
      if (!websocket._errorEmitted) {
        websocket._errorEmitted = true;
        websocket.emit("error", err);
      }
    }
    function setCloseTimer(websocket) {
      websocket._closeTimer = setTimeout(
        websocket._socket.destroy.bind(websocket._socket),
        websocket._closeTimeout
      );
    }
    function socketOnClose() {
      const websocket = this[kWebSocket];
      this.removeListener("close", socketOnClose);
      this.removeListener("data", socketOnData);
      this.removeListener("end", socketOnEnd);
      websocket._readyState = WebSocket2.CLOSING;
      if (!this._readableState.endEmitted && !websocket._closeFrameReceived && !websocket._receiver._writableState.errorEmitted && this._readableState.length !== 0) {
        const chunk = this.read(this._readableState.length);
        websocket._receiver.write(chunk);
      }
      websocket._receiver.end();
      this[kWebSocket] = void 0;
      clearTimeout(websocket._closeTimer);
      if (websocket._receiver._writableState.finished || websocket._receiver._writableState.errorEmitted) {
        websocket.emitClose();
      } else {
        websocket._receiver.on("error", receiverOnFinish);
        websocket._receiver.on("finish", receiverOnFinish);
      }
    }
    function socketOnData(chunk) {
      if (!this[kWebSocket]._receiver.write(chunk)) {
        this.pause();
      }
    }
    function socketOnEnd() {
      const websocket = this[kWebSocket];
      websocket._readyState = WebSocket2.CLOSING;
      websocket._receiver.end();
      this.end();
    }
    function socketOnError() {
      const websocket = this[kWebSocket];
      this.removeListener("error", socketOnError);
      this.on("error", NOOP);
      if (websocket) {
        websocket._readyState = WebSocket2.CLOSING;
        this.destroy();
      }
    }
  }
});

// node_modules/ws/lib/stream.js
var require_stream = __commonJS({
  "node_modules/ws/lib/stream.js"(exports, module) {
    "use strict";
    var WebSocket2 = require_websocket();
    var { Duplex } = __require("stream");
    function emitClose(stream) {
      stream.emit("close");
    }
    function duplexOnEnd() {
      if (!this.destroyed && this._writableState.finished) {
        this.destroy();
      }
    }
    function duplexOnError(err) {
      this.removeListener("error", duplexOnError);
      this.destroy();
      if (this.listenerCount("error") === 0) {
        this.emit("error", err);
      }
    }
    function createWebSocketStream2(ws2, options) {
      let terminateOnDestroy = true;
      const duplex = new Duplex({
        ...options,
        autoDestroy: false,
        emitClose: false,
        objectMode: false,
        writableObjectMode: false
      });
      ws2.on("message", function message(msg, isBinary) {
        const data = !isBinary && duplex._readableState.objectMode ? msg.toString() : msg;
        if (!duplex.push(data)) ws2.pause();
      });
      ws2.once("error", function error(err) {
        if (duplex.destroyed) return;
        terminateOnDestroy = false;
        duplex.destroy(err);
      });
      ws2.once("close", function close() {
        if (duplex.destroyed) return;
        duplex.push(null);
      });
      duplex._destroy = function(err, callback) {
        if (ws2.readyState === ws2.CLOSED) {
          callback(err);
          process.nextTick(emitClose, duplex);
          return;
        }
        let called = false;
        ws2.once("error", function error(err2) {
          called = true;
          callback(err2);
        });
        ws2.once("close", function close() {
          if (!called) callback(err);
          process.nextTick(emitClose, duplex);
        });
        if (terminateOnDestroy) ws2.terminate();
      };
      duplex._final = function(callback) {
        if (ws2.readyState === ws2.CONNECTING) {
          ws2.once("open", function open() {
            duplex._final(callback);
          });
          return;
        }
        if (ws2._socket === null) return;
        if (ws2._socket._writableState.finished) {
          callback();
          if (duplex._readableState.endEmitted) duplex.destroy();
        } else {
          ws2._socket.once("finish", function finish2() {
            callback();
          });
          ws2.close();
        }
      };
      duplex._read = function() {
        if (ws2.isPaused) ws2.resume();
      };
      duplex._write = function(chunk, encoding, callback) {
        if (ws2.readyState === ws2.CONNECTING) {
          ws2.once("open", function open() {
            duplex._write(chunk, encoding, callback);
          });
          return;
        }
        ws2.send(chunk, callback);
      };
      duplex.on("end", duplexOnEnd);
      duplex.on("error", duplexOnError);
      return duplex;
    }
    module.exports = createWebSocketStream2;
  }
});

// node_modules/ws/lib/subprotocol.js
var require_subprotocol = __commonJS({
  "node_modules/ws/lib/subprotocol.js"(exports, module) {
    "use strict";
    var { tokenChars } = require_validation();
    function parse(header) {
      const protocols = /* @__PURE__ */ new Set();
      let start = -1;
      let end = -1;
      let i = 0;
      for (i; i < header.length; i++) {
        const code = header.charCodeAt(i);
        if (end === -1 && tokenChars[code] === 1) {
          if (start === -1) start = i;
        } else if (i !== 0 && (code === 32 || code === 9)) {
          if (end === -1 && start !== -1) end = i;
        } else if (code === 44) {
          if (start === -1) {
            throw new SyntaxError(`Unexpected character at index ${i}`);
          }
          if (end === -1) end = i;
          const protocol2 = header.slice(start, end);
          if (protocols.has(protocol2)) {
            throw new SyntaxError(`The "${protocol2}" subprotocol is duplicated`);
          }
          protocols.add(protocol2);
          start = end = -1;
        } else {
          throw new SyntaxError(`Unexpected character at index ${i}`);
        }
      }
      if (start === -1 || end !== -1) {
        throw new SyntaxError("Unexpected end of input");
      }
      const protocol = header.slice(start, i);
      if (protocols.has(protocol)) {
        throw new SyntaxError(`The "${protocol}" subprotocol is duplicated`);
      }
      protocols.add(protocol);
      return protocols;
    }
    module.exports = { parse };
  }
});

// node_modules/ws/lib/websocket-server.js
var require_websocket_server = __commonJS({
  "node_modules/ws/lib/websocket-server.js"(exports, module) {
    "use strict";
    var EventEmitter = __require("events");
    var http = __require("http");
    var { Duplex } = __require("stream");
    var { createHash } = __require("crypto");
    var extension2 = require_extension();
    var PerMessageDeflate2 = require_permessage_deflate();
    var subprotocol2 = require_subprotocol();
    var WebSocket2 = require_websocket();
    var { CLOSE_TIMEOUT, GUID, kWebSocket } = require_constants();
    var keyRegex = /^[+/0-9A-Za-z]{22}==$/;
    var RUNNING = 0;
    var CLOSING = 1;
    var CLOSED = 2;
    var WebSocketServer2 = class extends EventEmitter {
      /**
       * Create a `WebSocketServer` instance.
       *
       * @param {Object} options Configuration options
       * @param {Boolean} [options.allowSynchronousEvents=true] Specifies whether
       *     any of the `'message'`, `'ping'`, and `'pong'` events can be emitted
       *     multiple times in the same tick
       * @param {Boolean} [options.autoPong=true] Specifies whether or not to
       *     automatically send a pong in response to a ping
       * @param {Number} [options.backlog=511] The maximum length of the queue of
       *     pending connections
       * @param {Boolean} [options.clientTracking=true] Specifies whether or not to
       *     track clients
       * @param {Number} [options.closeTimeout=30000] Duration in milliseconds to
       *     wait for the closing handshake to finish after `websocket.close()` is
       *     called
       * @param {Function} [options.handleProtocols] A hook to handle protocols
       * @param {String} [options.host] The hostname where to bind the server
       * @param {Number} [options.maxBufferedChunks=262144] The maximum number of
       *     buffered data chunks
       * @param {Number} [options.maxFragments=16384] The maximum number of message
       *     fragments
       * @param {Number} [options.maxPayload=104857600] The maximum allowed message
       *     size
       * @param {Number} [options.maxPendingAutoPongs=60] The maximum number of
       *     pending automatic pongs
       * @param {Boolean} [options.noServer=false] Enable no server mode
       * @param {String} [options.path] Accept only connections matching this path
       * @param {(Boolean|Object)} [options.perMessageDeflate=false] Enable/disable
       *     permessage-deflate
       * @param {Number} [options.port] The port where to bind the server
       * @param {(http.Server|https.Server)} [options.server] A pre-created HTTP/S
       *     server to use
       * @param {Boolean} [options.skipUTF8Validation=false] Specifies whether or
       *     not to skip UTF-8 validation for text and close messages
       * @param {Function} [options.verifyClient] A hook to reject connections
       * @param {Function} [options.WebSocket=WebSocket] Specifies the `WebSocket`
       *     class to use. It must be the `WebSocket` class or class that extends it
       * @param {Function} [callback] A listener for the `listening` event
       */
      constructor(options, callback) {
        super();
        options = {
          allowSynchronousEvents: true,
          autoPong: true,
          maxBufferedChunks: 256 * 1024,
          maxFragments: 16 * 1024,
          maxPayload: 100 * 1024 * 1024,
          maxPendingAutoPongs: 60,
          skipUTF8Validation: false,
          perMessageDeflate: false,
          handleProtocols: null,
          clientTracking: true,
          closeTimeout: CLOSE_TIMEOUT,
          verifyClient: null,
          noServer: false,
          backlog: null,
          // use default (511 as implemented in net.js)
          server: null,
          host: null,
          path: null,
          port: null,
          WebSocket: WebSocket2,
          ...options
        };
        if (options.port == null && !options.server && !options.noServer || options.port != null && (options.server || options.noServer) || options.server && options.noServer) {
          throw new TypeError(
            'One and only one of the "port", "server", or "noServer" options must be specified'
          );
        }
        if (options.port != null) {
          this._server = http.createServer((req, res) => {
            const body = http.STATUS_CODES[426];
            res.writeHead(426, {
              "Content-Length": body.length,
              "Content-Type": "text/plain"
            });
            res.end(body);
          });
          this._server.listen(
            options.port,
            options.host,
            options.backlog,
            callback
          );
        } else if (options.server) {
          this._server = options.server;
        }
        if (this._server) {
          const emitConnection = this.emit.bind(this, "connection");
          this._removeListeners = addListeners(this._server, {
            listening: this.emit.bind(this, "listening"),
            error: this.emit.bind(this, "error"),
            upgrade: (req, socket, head) => {
              this.handleUpgrade(req, socket, head, emitConnection);
            }
          });
        }
        if (options.perMessageDeflate === true) options.perMessageDeflate = {};
        if (options.clientTracking) {
          this.clients = /* @__PURE__ */ new Set();
          this._shouldEmitClose = false;
        }
        this.options = options;
        this._state = RUNNING;
      }
      /**
       * Returns the bound address, the address family name, and port of the server
       * as reported by the operating system if listening on an IP socket.
       * If the server is listening on a pipe or UNIX domain socket, the name is
       * returned as a string.
       *
       * @return {(Object|String|null)} The address of the server
       * @public
       */
      address() {
        if (this.options.noServer) {
          throw new Error('The server is operating in "noServer" mode');
        }
        if (!this._server) return null;
        return this._server.address();
      }
      /**
       * Stop the server from accepting new connections and emit the `'close'` event
       * when all existing connections are closed.
       *
       * @param {Function} [cb] A one-time listener for the `'close'` event
       * @public
       */
      close(cb) {
        if (this._state === CLOSED) {
          if (cb) {
            this.once("close", () => {
              cb(new Error("The server is not running"));
            });
          }
          process.nextTick(emitClose, this);
          return;
        }
        if (cb) this.once("close", cb);
        if (this._state === CLOSING) return;
        this._state = CLOSING;
        if (this.options.noServer || this.options.server) {
          if (this._server) {
            this._removeListeners();
            this._removeListeners = this._server = null;
          }
          if (this.clients) {
            if (!this.clients.size) {
              process.nextTick(emitClose, this);
            } else {
              this._shouldEmitClose = true;
            }
          } else {
            process.nextTick(emitClose, this);
          }
        } else {
          const server = this._server;
          this._removeListeners();
          this._removeListeners = this._server = null;
          server.close(() => {
            emitClose(this);
          });
        }
      }
      /**
       * See if a given request should be handled by this server instance.
       *
       * @param {http.IncomingMessage} req Request object to inspect
       * @return {Boolean} `true` if the request is valid, else `false`
       * @public
       */
      shouldHandle(req) {
        if (this.options.path) {
          const index = req.url.indexOf("?");
          const pathname = index !== -1 ? req.url.slice(0, index) : req.url;
          if (pathname !== this.options.path) return false;
        }
        return true;
      }
      /**
       * Handle a HTTP Upgrade request.
       *
       * @param {http.IncomingMessage} req The request object
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Function} cb Callback
       * @public
       */
      handleUpgrade(req, socket, head, cb) {
        socket.on("error", socketOnError);
        const key = req.headers["sec-websocket-key"];
        const upgrade = req.headers.upgrade;
        const version = +req.headers["sec-websocket-version"];
        if (req.method !== "GET") {
          const message = "Invalid HTTP method";
          abortHandshakeOrEmitwsClientError(this, req, socket, 405, message);
          return;
        }
        if (upgrade === void 0 || upgrade.toLowerCase() !== "websocket") {
          const message = "Invalid Upgrade header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
          return;
        }
        if (key === void 0 || !keyRegex.test(key)) {
          const message = "Missing or invalid Sec-WebSocket-Key header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
          return;
        }
        if (version !== 13 && version !== 8) {
          const message = "Missing or invalid Sec-WebSocket-Version header";
          abortHandshakeOrEmitwsClientError(this, req, socket, 400, message, {
            "Sec-WebSocket-Version": "13, 8"
          });
          return;
        }
        if (!this.shouldHandle(req)) {
          abortHandshake(socket, 400);
          return;
        }
        const secWebSocketProtocol = req.headers["sec-websocket-protocol"];
        let protocols = /* @__PURE__ */ new Set();
        if (secWebSocketProtocol !== void 0) {
          try {
            protocols = subprotocol2.parse(secWebSocketProtocol);
          } catch (err) {
            const message = "Invalid Sec-WebSocket-Protocol header";
            abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
            return;
          }
        }
        const secWebSocketExtensions = req.headers["sec-websocket-extensions"];
        const extensions = {};
        if (this.options.perMessageDeflate && secWebSocketExtensions !== void 0) {
          const perMessageDeflate = new PerMessageDeflate2({
            ...this.options.perMessageDeflate,
            isServer: true,
            maxPayload: this.options.maxPayload
          });
          try {
            const offers = extension2.parse(secWebSocketExtensions);
            if (offers[PerMessageDeflate2.extensionName]) {
              perMessageDeflate.accept(offers[PerMessageDeflate2.extensionName]);
              extensions[PerMessageDeflate2.extensionName] = perMessageDeflate;
            }
          } catch (err) {
            const message = "Invalid or unacceptable Sec-WebSocket-Extensions header";
            abortHandshakeOrEmitwsClientError(this, req, socket, 400, message);
            return;
          }
        }
        if (this.options.verifyClient) {
          const info = {
            origin: req.headers[`${version === 8 ? "sec-websocket-origin" : "origin"}`],
            secure: !!(req.socket.authorized || req.socket.encrypted),
            req
          };
          if (this.options.verifyClient.length === 2) {
            this.options.verifyClient(info, (verified, code, message, headers) => {
              if (!verified) {
                return abortHandshake(socket, code || 401, message, headers);
              }
              this.completeUpgrade(
                extensions,
                key,
                protocols,
                req,
                socket,
                head,
                cb
              );
            });
            return;
          }
          if (!this.options.verifyClient(info)) return abortHandshake(socket, 401);
        }
        this.completeUpgrade(extensions, key, protocols, req, socket, head, cb);
      }
      /**
       * Upgrade the connection to WebSocket.
       *
       * @param {Object} extensions The accepted extensions
       * @param {String} key The value of the `Sec-WebSocket-Key` header
       * @param {Set} protocols The subprotocols
       * @param {http.IncomingMessage} req The request object
       * @param {Duplex} socket The network socket between the server and client
       * @param {Buffer} head The first packet of the upgraded stream
       * @param {Function} cb Callback
       * @throws {Error} If called more than once with the same socket
       * @private
       */
      completeUpgrade(extensions, key, protocols, req, socket, head, cb) {
        if (!socket.readable || !socket.writable) return socket.destroy();
        if (socket[kWebSocket]) {
          throw new Error(
            "server.handleUpgrade() was called more than once with the same socket, possibly due to a misconfiguration"
          );
        }
        if (this._state > RUNNING) return abortHandshake(socket, 503);
        const digest = createHash("sha1").update(key + GUID).digest("base64");
        const headers = [
          "HTTP/1.1 101 Switching Protocols",
          "Upgrade: websocket",
          "Connection: Upgrade",
          `Sec-WebSocket-Accept: ${digest}`
        ];
        const ws2 = new this.options.WebSocket(null, void 0, this.options);
        if (protocols.size) {
          const protocol = this.options.handleProtocols ? this.options.handleProtocols(protocols, req) : protocols.values().next().value;
          if (protocol) {
            headers.push(`Sec-WebSocket-Protocol: ${protocol}`);
            ws2._protocol = protocol;
          }
        }
        if (extensions[PerMessageDeflate2.extensionName]) {
          const params = extensions[PerMessageDeflate2.extensionName].params;
          const value = extension2.format({
            [PerMessageDeflate2.extensionName]: [params]
          });
          headers.push(`Sec-WebSocket-Extensions: ${value}`);
          ws2._extensions = extensions;
        }
        this.emit("headers", headers, req);
        socket.write(headers.concat("\r\n").join("\r\n"));
        socket.removeListener("error", socketOnError);
        ws2.setSocket(socket, head, {
          allowSynchronousEvents: this.options.allowSynchronousEvents,
          maxBufferedChunks: this.options.maxBufferedChunks,
          maxFragments: this.options.maxFragments,
          maxPayload: this.options.maxPayload,
          skipUTF8Validation: this.options.skipUTF8Validation
        });
        if (this.clients) {
          this.clients.add(ws2);
          ws2.on("close", () => {
            this.clients.delete(ws2);
            if (this._shouldEmitClose && !this.clients.size) {
              process.nextTick(emitClose, this);
            }
          });
        }
        cb(ws2, req);
      }
    };
    module.exports = WebSocketServer2;
    function addListeners(server, map) {
      for (const event of Object.keys(map)) server.on(event, map[event]);
      return function removeListeners() {
        for (const event of Object.keys(map)) {
          server.removeListener(event, map[event]);
        }
      };
    }
    function emitClose(server) {
      server._state = CLOSED;
      server.emit("close");
    }
    function socketOnError() {
      this.destroy();
    }
    function abortHandshake(socket, code, message, headers) {
      message = message || http.STATUS_CODES[code];
      headers = {
        Connection: "close",
        "Content-Type": "text/html",
        "Content-Length": Buffer.byteLength(message),
        ...headers
      };
      socket.once("finish", socket.destroy);
      socket.end(
        `HTTP/1.1 ${code} ${http.STATUS_CODES[code]}\r
` + Object.keys(headers).map((h) => `${h}: ${headers[h]}`).join("\r\n") + "\r\n\r\n" + message
      );
    }
    function abortHandshakeOrEmitwsClientError(server, req, socket, code, message, headers) {
      if (server.listenerCount("wsClientError")) {
        const err = new Error(message);
        Error.captureStackTrace(err, abortHandshakeOrEmitwsClientError);
        server.emit("wsClientError", err, socket, req);
      } else {
        abortHandshake(socket, code, message, headers);
      }
    }
  }
});

// node_modules/flatbuffers/js/constants.js
var require_constants2 = __commonJS({
  "node_modules/flatbuffers/js/constants.js"(exports) {
    "use strict";
    Object.defineProperty(exports, "__esModule", { value: true });
    exports.SIZE_PREFIX_LENGTH = exports.FILE_IDENTIFIER_LENGTH = exports.SIZEOF_INT = exports.SIZEOF_SHORT = void 0;
    exports.SIZEOF_SHORT = 2;
    exports.SIZEOF_INT = 4;
    exports.FILE_IDENTIFIER_LENGTH = 4;
    exports.SIZE_PREFIX_LENGTH = 4;
  }
});

// node_modules/flatbuffers/js/utils.js
var require_utils = __commonJS({
  "node_modules/flatbuffers/js/utils.js"(exports) {
    "use strict";
    Object.defineProperty(exports, "__esModule", { value: true });
    exports.isLittleEndian = exports.float64 = exports.float32 = exports.int32 = void 0;
    exports.int32 = new Int32Array(2);
    exports.float32 = new Float32Array(exports.int32.buffer);
    exports.float64 = new Float64Array(exports.int32.buffer);
    exports.isLittleEndian = new Uint16Array(new Uint8Array([1, 0]).buffer)[0] === 1;
  }
});

// node_modules/flatbuffers/js/encoding.js
var require_encoding = __commonJS({
  "node_modules/flatbuffers/js/encoding.js"(exports) {
    "use strict";
    Object.defineProperty(exports, "__esModule", { value: true });
    exports.Encoding = void 0;
    var Encoding;
    (function(Encoding2) {
      Encoding2[Encoding2["UTF8_BYTES"] = 1] = "UTF8_BYTES";
      Encoding2[Encoding2["UTF16_STRING"] = 2] = "UTF16_STRING";
    })(Encoding = exports.Encoding || (exports.Encoding = {}));
  }
});

// node_modules/flatbuffers/js/byte-buffer.js
var require_byte_buffer = __commonJS({
  "node_modules/flatbuffers/js/byte-buffer.js"(exports) {
    "use strict";
    Object.defineProperty(exports, "__esModule", { value: true });
    exports.ByteBuffer = void 0;
    var constants_js_1 = require_constants2();
    var utils_js_1 = require_utils();
    var encoding_js_1 = require_encoding();
    var ByteBuffer2 = (
      /** @class */
      (function() {
        function ByteBuffer3(bytes_) {
          this.bytes_ = bytes_;
          this.position_ = 0;
          this.text_decoder_ = new TextDecoder();
        }
        ByteBuffer3.allocate = function(byte_size) {
          return new ByteBuffer3(new Uint8Array(byte_size));
        };
        ByteBuffer3.prototype.clear = function() {
          this.position_ = 0;
        };
        ByteBuffer3.prototype.bytes = function() {
          return this.bytes_;
        };
        ByteBuffer3.prototype.position = function() {
          return this.position_;
        };
        ByteBuffer3.prototype.setPosition = function(position) {
          this.position_ = position;
        };
        ByteBuffer3.prototype.capacity = function() {
          return this.bytes_.length;
        };
        ByteBuffer3.prototype.readInt8 = function(offset) {
          return this.readUint8(offset) << 24 >> 24;
        };
        ByteBuffer3.prototype.readUint8 = function(offset) {
          return this.bytes_[offset];
        };
        ByteBuffer3.prototype.readInt16 = function(offset) {
          return this.readUint16(offset) << 16 >> 16;
        };
        ByteBuffer3.prototype.readUint16 = function(offset) {
          return this.bytes_[offset] | this.bytes_[offset + 1] << 8;
        };
        ByteBuffer3.prototype.readInt32 = function(offset) {
          return this.bytes_[offset] | this.bytes_[offset + 1] << 8 | this.bytes_[offset + 2] << 16 | this.bytes_[offset + 3] << 24;
        };
        ByteBuffer3.prototype.readUint32 = function(offset) {
          return this.readInt32(offset) >>> 0;
        };
        ByteBuffer3.prototype.readInt64 = function(offset) {
          return BigInt.asIntN(64, BigInt(this.readUint32(offset)) + (BigInt(this.readUint32(offset + 4)) << BigInt(32)));
        };
        ByteBuffer3.prototype.readUint64 = function(offset) {
          return BigInt.asUintN(64, BigInt(this.readUint32(offset)) + (BigInt(this.readUint32(offset + 4)) << BigInt(32)));
        };
        ByteBuffer3.prototype.readFloat32 = function(offset) {
          utils_js_1.int32[0] = this.readInt32(offset);
          return utils_js_1.float32[0];
        };
        ByteBuffer3.prototype.readFloat64 = function(offset) {
          utils_js_1.int32[utils_js_1.isLittleEndian ? 0 : 1] = this.readInt32(offset);
          utils_js_1.int32[utils_js_1.isLittleEndian ? 1 : 0] = this.readInt32(offset + 4);
          return utils_js_1.float64[0];
        };
        ByteBuffer3.prototype.writeInt8 = function(offset, value) {
          this.bytes_[offset] = value;
        };
        ByteBuffer3.prototype.writeUint8 = function(offset, value) {
          this.bytes_[offset] = value;
        };
        ByteBuffer3.prototype.writeInt16 = function(offset, value) {
          this.bytes_[offset] = value;
          this.bytes_[offset + 1] = value >> 8;
        };
        ByteBuffer3.prototype.writeUint16 = function(offset, value) {
          this.bytes_[offset] = value;
          this.bytes_[offset + 1] = value >> 8;
        };
        ByteBuffer3.prototype.writeInt32 = function(offset, value) {
          this.bytes_[offset] = value;
          this.bytes_[offset + 1] = value >> 8;
          this.bytes_[offset + 2] = value >> 16;
          this.bytes_[offset + 3] = value >> 24;
        };
        ByteBuffer3.prototype.writeUint32 = function(offset, value) {
          this.bytes_[offset] = value;
          this.bytes_[offset + 1] = value >> 8;
          this.bytes_[offset + 2] = value >> 16;
          this.bytes_[offset + 3] = value >> 24;
        };
        ByteBuffer3.prototype.writeInt64 = function(offset, value) {
          this.writeInt32(offset, Number(BigInt.asIntN(32, value)));
          this.writeInt32(offset + 4, Number(BigInt.asIntN(32, value >> BigInt(32))));
        };
        ByteBuffer3.prototype.writeUint64 = function(offset, value) {
          this.writeUint32(offset, Number(BigInt.asUintN(32, value)));
          this.writeUint32(offset + 4, Number(BigInt.asUintN(32, value >> BigInt(32))));
        };
        ByteBuffer3.prototype.writeFloat32 = function(offset, value) {
          utils_js_1.float32[0] = value;
          this.writeInt32(offset, utils_js_1.int32[0]);
        };
        ByteBuffer3.prototype.writeFloat64 = function(offset, value) {
          utils_js_1.float64[0] = value;
          this.writeInt32(offset, utils_js_1.int32[utils_js_1.isLittleEndian ? 0 : 1]);
          this.writeInt32(offset + 4, utils_js_1.int32[utils_js_1.isLittleEndian ? 1 : 0]);
        };
        ByteBuffer3.prototype.getBufferIdentifier = function() {
          if (this.bytes_.length < this.position_ + constants_js_1.SIZEOF_INT + constants_js_1.FILE_IDENTIFIER_LENGTH) {
            throw new Error("FlatBuffers: ByteBuffer is too short to contain an identifier.");
          }
          var result = "";
          for (var i = 0; i < constants_js_1.FILE_IDENTIFIER_LENGTH; i++) {
            result += String.fromCharCode(this.readInt8(this.position_ + constants_js_1.SIZEOF_INT + i));
          }
          return result;
        };
        ByteBuffer3.prototype.__offset = function(bb_pos, vtable_offset) {
          var vtable = bb_pos - this.readInt32(bb_pos);
          return vtable_offset < this.readInt16(vtable) ? this.readInt16(vtable + vtable_offset) : 0;
        };
        ByteBuffer3.prototype.__union = function(t, offset) {
          t.bb_pos = offset + this.readInt32(offset);
          t.bb = this;
          return t;
        };
        ByteBuffer3.prototype.__string = function(offset, opt_encoding) {
          offset += this.readInt32(offset);
          var length = this.readInt32(offset);
          offset += constants_js_1.SIZEOF_INT;
          var utf8bytes = this.bytes_.subarray(offset, offset + length);
          if (opt_encoding === encoding_js_1.Encoding.UTF8_BYTES)
            return utf8bytes;
          else
            return this.text_decoder_.decode(utf8bytes);
        };
        ByteBuffer3.prototype.__union_with_string = function(o, offset) {
          if (typeof o === "string") {
            return this.__string(offset);
          }
          return this.__union(o, offset);
        };
        ByteBuffer3.prototype.__indirect = function(offset) {
          return offset + this.readInt32(offset);
        };
        ByteBuffer3.prototype.__vector = function(offset) {
          return offset + this.readInt32(offset) + constants_js_1.SIZEOF_INT;
        };
        ByteBuffer3.prototype.__vector_len = function(offset) {
          return this.readInt32(offset + this.readInt32(offset));
        };
        ByteBuffer3.prototype.__has_identifier = function(ident) {
          if (ident.length != constants_js_1.FILE_IDENTIFIER_LENGTH) {
            throw new Error("FlatBuffers: file identifier must be length " + constants_js_1.FILE_IDENTIFIER_LENGTH);
          }
          for (var i = 0; i < constants_js_1.FILE_IDENTIFIER_LENGTH; i++) {
            if (ident.charCodeAt(i) != this.readInt8(this.position() + constants_js_1.SIZEOF_INT + i)) {
              return false;
            }
          }
          return true;
        };
        ByteBuffer3.prototype.createScalarList = function(listAccessor, listLength) {
          var ret = [];
          for (var i = 0; i < listLength; ++i) {
            var val = listAccessor(i);
            if (val !== null) {
              ret.push(val);
            }
          }
          return ret;
        };
        ByteBuffer3.prototype.createObjList = function(listAccessor, listLength) {
          var ret = [];
          for (var i = 0; i < listLength; ++i) {
            var val = listAccessor(i);
            if (val !== null) {
              ret.push(val.unpack());
            }
          }
          return ret;
        };
        return ByteBuffer3;
      })()
    );
    exports.ByteBuffer = ByteBuffer2;
  }
});

// node_modules/flatbuffers/js/builder.js
var require_builder = __commonJS({
  "node_modules/flatbuffers/js/builder.js"(exports) {
    "use strict";
    Object.defineProperty(exports, "__esModule", { value: true });
    exports.Builder = void 0;
    var byte_buffer_js_1 = require_byte_buffer();
    var constants_js_1 = require_constants2();
    var Builder2 = (
      /** @class */
      (function() {
        function Builder3(opt_initial_size) {
          this.minalign = 1;
          this.vtable = null;
          this.vtable_in_use = 0;
          this.isNested = false;
          this.object_start = 0;
          this.vtables = [];
          this.vector_num_elems = 0;
          this.force_defaults = false;
          this.string_maps = null;
          this.text_encoder = new TextEncoder();
          var initial_size;
          if (!opt_initial_size) {
            initial_size = 1024;
          } else {
            initial_size = opt_initial_size;
          }
          this.bb = byte_buffer_js_1.ByteBuffer.allocate(initial_size);
          this.space = initial_size;
        }
        Builder3.prototype.clear = function() {
          this.bb.clear();
          this.space = this.bb.capacity();
          this.minalign = 1;
          this.vtable = null;
          this.vtable_in_use = 0;
          this.isNested = false;
          this.object_start = 0;
          this.vtables = [];
          this.vector_num_elems = 0;
          this.force_defaults = false;
          this.string_maps = null;
        };
        Builder3.prototype.forceDefaults = function(forceDefaults) {
          this.force_defaults = forceDefaults;
        };
        Builder3.prototype.dataBuffer = function() {
          return this.bb;
        };
        Builder3.prototype.asUint8Array = function() {
          return this.bb.bytes().subarray(this.bb.position(), this.bb.position() + this.offset());
        };
        Builder3.prototype.prep = function(size, additional_bytes) {
          if (size > this.minalign) {
            this.minalign = size;
          }
          var align_size = ~(this.bb.capacity() - this.space + additional_bytes) + 1 & size - 1;
          while (this.space < align_size + size + additional_bytes) {
            var old_buf_size = this.bb.capacity();
            this.bb = Builder3.growByteBuffer(this.bb);
            this.space += this.bb.capacity() - old_buf_size;
          }
          this.pad(align_size);
        };
        Builder3.prototype.pad = function(byte_size) {
          for (var i = 0; i < byte_size; i++) {
            this.bb.writeInt8(--this.space, 0);
          }
        };
        Builder3.prototype.writeInt8 = function(value) {
          this.bb.writeInt8(this.space -= 1, value);
        };
        Builder3.prototype.writeInt16 = function(value) {
          this.bb.writeInt16(this.space -= 2, value);
        };
        Builder3.prototype.writeInt32 = function(value) {
          this.bb.writeInt32(this.space -= 4, value);
        };
        Builder3.prototype.writeInt64 = function(value) {
          this.bb.writeInt64(this.space -= 8, value);
        };
        Builder3.prototype.writeFloat32 = function(value) {
          this.bb.writeFloat32(this.space -= 4, value);
        };
        Builder3.prototype.writeFloat64 = function(value) {
          this.bb.writeFloat64(this.space -= 8, value);
        };
        Builder3.prototype.addInt8 = function(value) {
          this.prep(1, 0);
          this.writeInt8(value);
        };
        Builder3.prototype.addInt16 = function(value) {
          this.prep(2, 0);
          this.writeInt16(value);
        };
        Builder3.prototype.addInt32 = function(value) {
          this.prep(4, 0);
          this.writeInt32(value);
        };
        Builder3.prototype.addInt64 = function(value) {
          this.prep(8, 0);
          this.writeInt64(value);
        };
        Builder3.prototype.addFloat32 = function(value) {
          this.prep(4, 0);
          this.writeFloat32(value);
        };
        Builder3.prototype.addFloat64 = function(value) {
          this.prep(8, 0);
          this.writeFloat64(value);
        };
        Builder3.prototype.addFieldInt8 = function(voffset, value, defaultValue) {
          if (this.force_defaults || value != defaultValue) {
            this.addInt8(value);
            this.slot(voffset);
          }
        };
        Builder3.prototype.addFieldInt16 = function(voffset, value, defaultValue) {
          if (this.force_defaults || value != defaultValue) {
            this.addInt16(value);
            this.slot(voffset);
          }
        };
        Builder3.prototype.addFieldInt32 = function(voffset, value, defaultValue) {
          if (this.force_defaults || value != defaultValue) {
            this.addInt32(value);
            this.slot(voffset);
          }
        };
        Builder3.prototype.addFieldInt64 = function(voffset, value, defaultValue) {
          if (this.force_defaults || value !== defaultValue) {
            this.addInt64(value);
            this.slot(voffset);
          }
        };
        Builder3.prototype.addFieldFloat32 = function(voffset, value, defaultValue) {
          if (this.force_defaults || value != defaultValue) {
            this.addFloat32(value);
            this.slot(voffset);
          }
        };
        Builder3.prototype.addFieldFloat64 = function(voffset, value, defaultValue) {
          if (this.force_defaults || value != defaultValue) {
            this.addFloat64(value);
            this.slot(voffset);
          }
        };
        Builder3.prototype.addFieldOffset = function(voffset, value, defaultValue) {
          if (this.force_defaults || value != defaultValue) {
            this.addOffset(value);
            this.slot(voffset);
          }
        };
        Builder3.prototype.addFieldStruct = function(voffset, value, defaultValue) {
          if (value != defaultValue) {
            this.nested(value);
            this.slot(voffset);
          }
        };
        Builder3.prototype.nested = function(obj) {
          if (obj != this.offset()) {
            throw new Error("FlatBuffers: struct must be serialized inline.");
          }
        };
        Builder3.prototype.notNested = function() {
          if (this.isNested) {
            throw new Error("FlatBuffers: object serialization must not be nested.");
          }
        };
        Builder3.prototype.slot = function(voffset) {
          if (this.vtable !== null)
            this.vtable[voffset] = this.offset();
        };
        Builder3.prototype.offset = function() {
          return this.bb.capacity() - this.space;
        };
        Builder3.growByteBuffer = function(bb) {
          var old_buf_size = bb.capacity();
          if (old_buf_size & 3221225472) {
            throw new Error("FlatBuffers: cannot grow buffer beyond 2 gigabytes.");
          }
          var new_buf_size = old_buf_size << 1;
          var nbb = byte_buffer_js_1.ByteBuffer.allocate(new_buf_size);
          nbb.setPosition(new_buf_size - old_buf_size);
          nbb.bytes().set(bb.bytes(), new_buf_size - old_buf_size);
          return nbb;
        };
        Builder3.prototype.addOffset = function(offset) {
          this.prep(constants_js_1.SIZEOF_INT, 0);
          this.writeInt32(this.offset() - offset + constants_js_1.SIZEOF_INT);
        };
        Builder3.prototype.startObject = function(numfields) {
          this.notNested();
          if (this.vtable == null) {
            this.vtable = [];
          }
          this.vtable_in_use = numfields;
          for (var i = 0; i < numfields; i++) {
            this.vtable[i] = 0;
          }
          this.isNested = true;
          this.object_start = this.offset();
        };
        Builder3.prototype.endObject = function() {
          if (this.vtable == null || !this.isNested) {
            throw new Error("FlatBuffers: endObject called without startObject");
          }
          this.addInt32(0);
          var vtableloc = this.offset();
          var i = this.vtable_in_use - 1;
          for (; i >= 0 && this.vtable[i] == 0; i--) {
          }
          var trimmed_size = i + 1;
          for (; i >= 0; i--) {
            this.addInt16(this.vtable[i] != 0 ? vtableloc - this.vtable[i] : 0);
          }
          var standard_fields = 2;
          this.addInt16(vtableloc - this.object_start);
          var len = (trimmed_size + standard_fields) * constants_js_1.SIZEOF_SHORT;
          this.addInt16(len);
          var existing_vtable = 0;
          var vt1 = this.space;
          outer_loop: for (i = 0; i < this.vtables.length; i++) {
            var vt2 = this.bb.capacity() - this.vtables[i];
            if (len == this.bb.readInt16(vt2)) {
              for (var j = constants_js_1.SIZEOF_SHORT; j < len; j += constants_js_1.SIZEOF_SHORT) {
                if (this.bb.readInt16(vt1 + j) != this.bb.readInt16(vt2 + j)) {
                  continue outer_loop;
                }
              }
              existing_vtable = this.vtables[i];
              break;
            }
          }
          if (existing_vtable) {
            this.space = this.bb.capacity() - vtableloc;
            this.bb.writeInt32(this.space, existing_vtable - vtableloc);
          } else {
            this.vtables.push(this.offset());
            this.bb.writeInt32(this.bb.capacity() - vtableloc, this.offset() - vtableloc);
          }
          this.isNested = false;
          return vtableloc;
        };
        Builder3.prototype.finish = function(root_table, opt_file_identifier, opt_size_prefix) {
          var size_prefix = opt_size_prefix ? constants_js_1.SIZE_PREFIX_LENGTH : 0;
          if (opt_file_identifier) {
            var file_identifier = opt_file_identifier;
            this.prep(this.minalign, constants_js_1.SIZEOF_INT + constants_js_1.FILE_IDENTIFIER_LENGTH + size_prefix);
            if (file_identifier.length != constants_js_1.FILE_IDENTIFIER_LENGTH) {
              throw new Error("FlatBuffers: file identifier must be length " + constants_js_1.FILE_IDENTIFIER_LENGTH);
            }
            for (var i = constants_js_1.FILE_IDENTIFIER_LENGTH - 1; i >= 0; i--) {
              this.writeInt8(file_identifier.charCodeAt(i));
            }
          }
          this.prep(this.minalign, constants_js_1.SIZEOF_INT + size_prefix);
          this.addOffset(root_table);
          if (size_prefix) {
            this.addInt32(this.bb.capacity() - this.space);
          }
          this.bb.setPosition(this.space);
        };
        Builder3.prototype.finishSizePrefixed = function(root_table, opt_file_identifier) {
          this.finish(root_table, opt_file_identifier, true);
        };
        Builder3.prototype.requiredField = function(table, field) {
          var table_start = this.bb.capacity() - table;
          var vtable_start = table_start - this.bb.readInt32(table_start);
          var ok = this.bb.readInt16(vtable_start + field) != 0;
          if (!ok) {
            throw new Error("FlatBuffers: field " + field + " must be set");
          }
        };
        Builder3.prototype.startVector = function(elem_size, num_elems, alignment) {
          this.notNested();
          this.vector_num_elems = num_elems;
          this.prep(constants_js_1.SIZEOF_INT, elem_size * num_elems);
          this.prep(alignment, elem_size * num_elems);
        };
        Builder3.prototype.endVector = function() {
          this.writeInt32(this.vector_num_elems);
          return this.offset();
        };
        Builder3.prototype.createSharedString = function(s) {
          if (!s) {
            return 0;
          }
          if (!this.string_maps) {
            this.string_maps = /* @__PURE__ */ new Map();
          }
          if (this.string_maps.has(s)) {
            return this.string_maps.get(s);
          }
          var offset = this.createString(s);
          this.string_maps.set(s, offset);
          return offset;
        };
        Builder3.prototype.createString = function(s) {
          if (s === null || s === void 0) {
            return 0;
          }
          var utf8;
          if (s instanceof Uint8Array) {
            utf8 = s;
          } else {
            utf8 = this.text_encoder.encode(s);
          }
          this.addInt8(0);
          this.startVector(1, utf8.length, 1);
          this.bb.setPosition(this.space -= utf8.length);
          for (var i = 0, offset = this.space, bytes = this.bb.bytes(); i < utf8.length; i++) {
            bytes[offset++] = utf8[i];
          }
          return this.endVector();
        };
        Builder3.prototype.createObjectOffset = function(obj) {
          if (obj === null) {
            return 0;
          }
          if (typeof obj === "string") {
            return this.createString(obj);
          } else {
            return obj.pack(this);
          }
        };
        Builder3.prototype.createObjectOffsetList = function(list) {
          var ret = [];
          for (var i = 0; i < list.length; ++i) {
            var val = list[i];
            if (val !== null) {
              ret.push(this.createObjectOffset(val));
            } else {
              throw new Error("FlatBuffers: Argument for createObjectOffsetList cannot contain null.");
            }
          }
          return ret;
        };
        Builder3.prototype.createStructOffsetList = function(list, startFunc) {
          startFunc(this, list.length);
          this.createObjectOffsetList(list.slice().reverse());
          return this.endVector();
        };
        return Builder3;
      })()
    );
    exports.Builder = Builder2;
  }
});

// node_modules/flatbuffers/js/index.js
var require_js = __commonJS({
  "node_modules/flatbuffers/js/index.js"(exports) {
    "use strict";
    Object.defineProperty(exports, "__esModule", { value: true });
    exports.ByteBuffer = exports.Builder = exports.Encoding = exports.isLittleEndian = exports.float64 = exports.float32 = exports.int32 = exports.SIZE_PREFIX_LENGTH = exports.FILE_IDENTIFIER_LENGTH = exports.SIZEOF_INT = exports.SIZEOF_SHORT = void 0;
    var constants_js_1 = require_constants2();
    Object.defineProperty(exports, "SIZEOF_SHORT", { enumerable: true, get: function() {
      return constants_js_1.SIZEOF_SHORT;
    } });
    var constants_js_2 = require_constants2();
    Object.defineProperty(exports, "SIZEOF_INT", { enumerable: true, get: function() {
      return constants_js_2.SIZEOF_INT;
    } });
    var constants_js_3 = require_constants2();
    Object.defineProperty(exports, "FILE_IDENTIFIER_LENGTH", { enumerable: true, get: function() {
      return constants_js_3.FILE_IDENTIFIER_LENGTH;
    } });
    var constants_js_4 = require_constants2();
    Object.defineProperty(exports, "SIZE_PREFIX_LENGTH", { enumerable: true, get: function() {
      return constants_js_4.SIZE_PREFIX_LENGTH;
    } });
    var utils_js_1 = require_utils();
    Object.defineProperty(exports, "int32", { enumerable: true, get: function() {
      return utils_js_1.int32;
    } });
    Object.defineProperty(exports, "float32", { enumerable: true, get: function() {
      return utils_js_1.float32;
    } });
    Object.defineProperty(exports, "float64", { enumerable: true, get: function() {
      return utils_js_1.float64;
    } });
    Object.defineProperty(exports, "isLittleEndian", { enumerable: true, get: function() {
      return utils_js_1.isLittleEndian;
    } });
    var encoding_js_1 = require_encoding();
    Object.defineProperty(exports, "Encoding", { enumerable: true, get: function() {
      return encoding_js_1.Encoding;
    } });
    var builder_js_1 = require_builder();
    Object.defineProperty(exports, "Builder", { enumerable: true, get: function() {
      return builder_js_1.Builder;
    } });
    var byte_buffer_js_1 = require_byte_buffer();
    Object.defineProperty(exports, "ByteBuffer", { enumerable: true, get: function() {
      return byte_buffer_js_1.ByteBuffer;
    } });
  }
});

// node_modules/ws/wrapper.mjs
var import_stream = __toESM(require_stream(), 1);
var import_extension = __toESM(require_extension(), 1);
var import_permessage_deflate = __toESM(require_permessage_deflate(), 1);
var import_receiver = __toESM(require_receiver(), 1);
var import_sender = __toESM(require_sender(), 1);
var import_subprotocol = __toESM(require_subprotocol(), 1);
var import_websocket = __toESM(require_websocket(), 1);
var import_websocket_server = __toESM(require_websocket_server(), 1);
var wrapper_default = import_websocket.default;

// shared/protocol.ts
var import_flatbuffers = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/message-bundle.ts
var flatbuffers161 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/data-feed-message-header.ts
var flatbuffers18 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/data-feed-config.ts
var flatbuffers3 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/device-data/device-data-mask.ts
var flatbuffers2 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/tracker/tracker-data-mask.ts
var flatbuffers = __toESM(require_js(), 1);
var TrackerDataMask = class _TrackerDataMask {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackerDataMask(bb, obj) {
    return (obj || new _TrackerDataMask()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackerDataMask(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackerDataMask()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  info() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  status() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  rotation() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  position() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  rawAngularVelocity() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  rawAcceleration() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  temp() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  linearAcceleration() {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  rotationReferenceAdjusted() {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  rotationIdentityAdjusted() {
    const offset = this.bb.__offset(this.bb_pos, 22);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  tps() {
    const offset = this.bb.__offset(this.bb_pos, 24);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  rawMagneticVector() {
    const offset = this.bb.__offset(this.bb_pos, 26);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  stayAligned() {
    const offset = this.bb.__offset(this.bb_pos, 28);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startTrackerDataMask(builder) {
    builder.startObject(13);
  }
  static addInfo(builder, info) {
    builder.addFieldInt8(0, +info, 0);
  }
  static addStatus(builder, status) {
    builder.addFieldInt8(1, +status, 0);
  }
  static addRotation(builder, rotation) {
    builder.addFieldInt8(2, +rotation, 0);
  }
  static addPosition(builder, position) {
    builder.addFieldInt8(3, +position, 0);
  }
  static addRawAngularVelocity(builder, rawAngularVelocity) {
    builder.addFieldInt8(4, +rawAngularVelocity, 0);
  }
  static addRawAcceleration(builder, rawAcceleration) {
    builder.addFieldInt8(5, +rawAcceleration, 0);
  }
  static addTemp(builder, temp) {
    builder.addFieldInt8(6, +temp, 0);
  }
  static addLinearAcceleration(builder, linearAcceleration) {
    builder.addFieldInt8(7, +linearAcceleration, 0);
  }
  static addRotationReferenceAdjusted(builder, rotationReferenceAdjusted) {
    builder.addFieldInt8(8, +rotationReferenceAdjusted, 0);
  }
  static addRotationIdentityAdjusted(builder, rotationIdentityAdjusted) {
    builder.addFieldInt8(9, +rotationIdentityAdjusted, 0);
  }
  static addTps(builder, tps) {
    builder.addFieldInt8(10, +tps, 0);
  }
  static addRawMagneticVector(builder, rawMagneticVector) {
    builder.addFieldInt8(11, +rawMagneticVector, 0);
  }
  static addStayAligned(builder, stayAligned) {
    builder.addFieldInt8(12, +stayAligned, 0);
  }
  static endTrackerDataMask(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTrackerDataMask(builder, info, status, rotation, position, rawAngularVelocity, rawAcceleration, temp, linearAcceleration, rotationReferenceAdjusted, rotationIdentityAdjusted, tps, rawMagneticVector, stayAligned) {
    _TrackerDataMask.startTrackerDataMask(builder);
    _TrackerDataMask.addInfo(builder, info);
    _TrackerDataMask.addStatus(builder, status);
    _TrackerDataMask.addRotation(builder, rotation);
    _TrackerDataMask.addPosition(builder, position);
    _TrackerDataMask.addRawAngularVelocity(builder, rawAngularVelocity);
    _TrackerDataMask.addRawAcceleration(builder, rawAcceleration);
    _TrackerDataMask.addTemp(builder, temp);
    _TrackerDataMask.addLinearAcceleration(builder, linearAcceleration);
    _TrackerDataMask.addRotationReferenceAdjusted(builder, rotationReferenceAdjusted);
    _TrackerDataMask.addRotationIdentityAdjusted(builder, rotationIdentityAdjusted);
    _TrackerDataMask.addTps(builder, tps);
    _TrackerDataMask.addRawMagneticVector(builder, rawMagneticVector);
    _TrackerDataMask.addStayAligned(builder, stayAligned);
    return _TrackerDataMask.endTrackerDataMask(builder);
  }
  unpack() {
    return new TrackerDataMaskT(
      this.info(),
      this.status(),
      this.rotation(),
      this.position(),
      this.rawAngularVelocity(),
      this.rawAcceleration(),
      this.temp(),
      this.linearAcceleration(),
      this.rotationReferenceAdjusted(),
      this.rotationIdentityAdjusted(),
      this.tps(),
      this.rawMagneticVector(),
      this.stayAligned()
    );
  }
  unpackTo(_o) {
    _o.info = this.info();
    _o.status = this.status();
    _o.rotation = this.rotation();
    _o.position = this.position();
    _o.rawAngularVelocity = this.rawAngularVelocity();
    _o.rawAcceleration = this.rawAcceleration();
    _o.temp = this.temp();
    _o.linearAcceleration = this.linearAcceleration();
    _o.rotationReferenceAdjusted = this.rotationReferenceAdjusted();
    _o.rotationIdentityAdjusted = this.rotationIdentityAdjusted();
    _o.tps = this.tps();
    _o.rawMagneticVector = this.rawMagneticVector();
    _o.stayAligned = this.stayAligned();
  }
};
var TrackerDataMaskT = class {
  constructor(info = false, status = false, rotation = false, position = false, rawAngularVelocity = false, rawAcceleration = false, temp = false, linearAcceleration = false, rotationReferenceAdjusted = false, rotationIdentityAdjusted = false, tps = false, rawMagneticVector = false, stayAligned = false) {
    this.info = info;
    this.status = status;
    this.rotation = rotation;
    this.position = position;
    this.rawAngularVelocity = rawAngularVelocity;
    this.rawAcceleration = rawAcceleration;
    this.temp = temp;
    this.linearAcceleration = linearAcceleration;
    this.rotationReferenceAdjusted = rotationReferenceAdjusted;
    this.rotationIdentityAdjusted = rotationIdentityAdjusted;
    this.tps = tps;
    this.rawMagneticVector = rawMagneticVector;
    this.stayAligned = stayAligned;
  }
  info;
  status;
  rotation;
  position;
  rawAngularVelocity;
  rawAcceleration;
  temp;
  linearAcceleration;
  rotationReferenceAdjusted;
  rotationIdentityAdjusted;
  tps;
  rawMagneticVector;
  stayAligned;
  pack(builder) {
    return TrackerDataMask.createTrackerDataMask(
      builder,
      this.info,
      this.status,
      this.rotation,
      this.position,
      this.rawAngularVelocity,
      this.rawAcceleration,
      this.temp,
      this.linearAcceleration,
      this.rotationReferenceAdjusted,
      this.rotationIdentityAdjusted,
      this.tps,
      this.rawMagneticVector,
      this.stayAligned
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/device-data/device-data-mask.ts
var DeviceDataMask = class _DeviceDataMask {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsDeviceDataMask(bb, obj) {
    return (obj || new _DeviceDataMask()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsDeviceDataMask(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers2.SIZE_PREFIX_LENGTH);
    return (obj || new _DeviceDataMask()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  /**
   * Which tracker data should be sent in this data feed
   */
  trackerData(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerDataMask()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  /**
   * true if device data should be sent in this data feed
   */
  deviceData() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startDeviceDataMask(builder) {
    builder.startObject(2);
  }
  static addTrackerData(builder, trackerDataOffset) {
    builder.addFieldOffset(0, trackerDataOffset, 0);
  }
  static addDeviceData(builder, deviceData) {
    builder.addFieldInt8(1, +deviceData, 0);
  }
  static endDeviceDataMask(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createDeviceDataMask(builder, trackerDataOffset, deviceData) {
    _DeviceDataMask.startDeviceDataMask(builder);
    _DeviceDataMask.addTrackerData(builder, trackerDataOffset);
    _DeviceDataMask.addDeviceData(builder, deviceData);
    return _DeviceDataMask.endDeviceDataMask(builder);
  }
  unpack() {
    return new DeviceDataMaskT(
      this.trackerData() !== null ? this.trackerData().unpack() : null,
      this.deviceData()
    );
  }
  unpackTo(_o) {
    _o.trackerData = this.trackerData() !== null ? this.trackerData().unpack() : null;
    _o.deviceData = this.deviceData();
  }
};
var DeviceDataMaskT = class {
  constructor(trackerData = null, deviceData = false) {
    this.trackerData = trackerData;
    this.deviceData = deviceData;
  }
  trackerData;
  deviceData;
  pack(builder) {
    const trackerData = this.trackerData !== null ? this.trackerData.pack(builder) : 0;
    return DeviceDataMask.createDeviceDataMask(
      builder,
      trackerData,
      this.deviceData
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/data-feed-config.ts
var DataFeedConfig = class _DataFeedConfig {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsDataFeedConfig(bb, obj) {
    return (obj || new _DataFeedConfig()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsDataFeedConfig(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers3.SIZE_PREFIX_LENGTH);
    return (obj || new _DataFeedConfig()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  /**
   * Minimum delay in milliseconds between new data updates. This value will be
   * ignored when used for a `PollDataFeed`.
   */
  minimumTimeSinceLast() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint16(this.bb_pos + offset) : 0;
  }
  dataMask(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? (obj || new DeviceDataMask()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  syntheticTrackersMask(obj) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? (obj || new TrackerDataMask()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  boneMask() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  stayAlignedPoseMask() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  serverGuardsMask() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startDataFeedConfig(builder) {
    builder.startObject(6);
  }
  static addMinimumTimeSinceLast(builder, minimumTimeSinceLast) {
    builder.addFieldInt16(0, minimumTimeSinceLast, 0);
  }
  static addDataMask(builder, dataMaskOffset) {
    builder.addFieldOffset(1, dataMaskOffset, 0);
  }
  static addSyntheticTrackersMask(builder, syntheticTrackersMaskOffset) {
    builder.addFieldOffset(2, syntheticTrackersMaskOffset, 0);
  }
  static addBoneMask(builder, boneMask) {
    builder.addFieldInt8(3, +boneMask, 0);
  }
  static addStayAlignedPoseMask(builder, stayAlignedPoseMask) {
    builder.addFieldInt8(4, +stayAlignedPoseMask, 0);
  }
  static addServerGuardsMask(builder, serverGuardsMask) {
    builder.addFieldInt8(5, +serverGuardsMask, 0);
  }
  static endDataFeedConfig(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new DataFeedConfigT(
      this.minimumTimeSinceLast(),
      this.dataMask() !== null ? this.dataMask().unpack() : null,
      this.syntheticTrackersMask() !== null ? this.syntheticTrackersMask().unpack() : null,
      this.boneMask(),
      this.stayAlignedPoseMask(),
      this.serverGuardsMask()
    );
  }
  unpackTo(_o) {
    _o.minimumTimeSinceLast = this.minimumTimeSinceLast();
    _o.dataMask = this.dataMask() !== null ? this.dataMask().unpack() : null;
    _o.syntheticTrackersMask = this.syntheticTrackersMask() !== null ? this.syntheticTrackersMask().unpack() : null;
    _o.boneMask = this.boneMask();
    _o.stayAlignedPoseMask = this.stayAlignedPoseMask();
    _o.serverGuardsMask = this.serverGuardsMask();
  }
};
var DataFeedConfigT = class {
  constructor(minimumTimeSinceLast = 0, dataMask = null, syntheticTrackersMask = null, boneMask = false, stayAlignedPoseMask = false, serverGuardsMask = false) {
    this.minimumTimeSinceLast = minimumTimeSinceLast;
    this.dataMask = dataMask;
    this.syntheticTrackersMask = syntheticTrackersMask;
    this.boneMask = boneMask;
    this.stayAlignedPoseMask = stayAlignedPoseMask;
    this.serverGuardsMask = serverGuardsMask;
  }
  minimumTimeSinceLast;
  dataMask;
  syntheticTrackersMask;
  boneMask;
  stayAlignedPoseMask;
  serverGuardsMask;
  pack(builder) {
    const dataMask = this.dataMask !== null ? this.dataMask.pack(builder) : 0;
    const syntheticTrackersMask = this.syntheticTrackersMask !== null ? this.syntheticTrackersMask.pack(builder) : 0;
    DataFeedConfig.startDataFeedConfig(builder);
    DataFeedConfig.addMinimumTimeSinceLast(builder, this.minimumTimeSinceLast);
    DataFeedConfig.addDataMask(builder, dataMask);
    DataFeedConfig.addSyntheticTrackersMask(builder, syntheticTrackersMask);
    DataFeedConfig.addBoneMask(builder, this.boneMask);
    DataFeedConfig.addStayAlignedPoseMask(builder, this.stayAlignedPoseMask);
    DataFeedConfig.addServerGuardsMask(builder, this.serverGuardsMask);
    return DataFeedConfig.endDataFeedConfig(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/data-feed-update.ts
var flatbuffers15 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/bone.ts
var flatbuffers4 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/body-part.ts
var BodyPart = /* @__PURE__ */ ((BodyPart2) => {
  BodyPart2[BodyPart2["NONE"] = 0] = "NONE";
  BodyPart2[BodyPart2["HEAD"] = 1] = "HEAD";
  BodyPart2[BodyPart2["NECK"] = 2] = "NECK";
  BodyPart2[BodyPart2["CHEST"] = 3] = "CHEST";
  BodyPart2[BodyPart2["WAIST"] = 4] = "WAIST";
  BodyPart2[BodyPart2["HIP"] = 5] = "HIP";
  BodyPart2[BodyPart2["LEFT_UPPER_LEG"] = 6] = "LEFT_UPPER_LEG";
  BodyPart2[BodyPart2["RIGHT_UPPER_LEG"] = 7] = "RIGHT_UPPER_LEG";
  BodyPart2[BodyPart2["LEFT_LOWER_LEG"] = 8] = "LEFT_LOWER_LEG";
  BodyPart2[BodyPart2["RIGHT_LOWER_LEG"] = 9] = "RIGHT_LOWER_LEG";
  BodyPart2[BodyPart2["LEFT_FOOT"] = 10] = "LEFT_FOOT";
  BodyPart2[BodyPart2["RIGHT_FOOT"] = 11] = "RIGHT_FOOT";
  BodyPart2[BodyPart2["LEFT_LOWER_ARM"] = 14] = "LEFT_LOWER_ARM";
  BodyPart2[BodyPart2["RIGHT_LOWER_ARM"] = 15] = "RIGHT_LOWER_ARM";
  BodyPart2[BodyPart2["LEFT_UPPER_ARM"] = 16] = "LEFT_UPPER_ARM";
  BodyPart2[BodyPart2["RIGHT_UPPER_ARM"] = 17] = "RIGHT_UPPER_ARM";
  BodyPart2[BodyPart2["LEFT_HAND"] = 18] = "LEFT_HAND";
  BodyPart2[BodyPart2["RIGHT_HAND"] = 19] = "RIGHT_HAND";
  BodyPart2[BodyPart2["LEFT_SHOULDER"] = 20] = "LEFT_SHOULDER";
  BodyPart2[BodyPart2["RIGHT_SHOULDER"] = 21] = "RIGHT_SHOULDER";
  BodyPart2[BodyPart2["UPPER_CHEST"] = 22] = "UPPER_CHEST";
  BodyPart2[BodyPart2["LEFT_HIP"] = 23] = "LEFT_HIP";
  BodyPart2[BodyPart2["RIGHT_HIP"] = 24] = "RIGHT_HIP";
  BodyPart2[BodyPart2["LEFT_THUMB_METACARPAL"] = 25] = "LEFT_THUMB_METACARPAL";
  BodyPart2[BodyPart2["LEFT_THUMB_PROXIMAL"] = 26] = "LEFT_THUMB_PROXIMAL";
  BodyPart2[BodyPart2["LEFT_THUMB_DISTAL"] = 27] = "LEFT_THUMB_DISTAL";
  BodyPart2[BodyPart2["LEFT_INDEX_PROXIMAL"] = 28] = "LEFT_INDEX_PROXIMAL";
  BodyPart2[BodyPart2["LEFT_INDEX_INTERMEDIATE"] = 29] = "LEFT_INDEX_INTERMEDIATE";
  BodyPart2[BodyPart2["LEFT_INDEX_DISTAL"] = 30] = "LEFT_INDEX_DISTAL";
  BodyPart2[BodyPart2["LEFT_MIDDLE_PROXIMAL"] = 31] = "LEFT_MIDDLE_PROXIMAL";
  BodyPart2[BodyPart2["LEFT_MIDDLE_INTERMEDIATE"] = 32] = "LEFT_MIDDLE_INTERMEDIATE";
  BodyPart2[BodyPart2["LEFT_MIDDLE_DISTAL"] = 33] = "LEFT_MIDDLE_DISTAL";
  BodyPart2[BodyPart2["LEFT_RING_PROXIMAL"] = 34] = "LEFT_RING_PROXIMAL";
  BodyPart2[BodyPart2["LEFT_RING_INTERMEDIATE"] = 35] = "LEFT_RING_INTERMEDIATE";
  BodyPart2[BodyPart2["LEFT_RING_DISTAL"] = 36] = "LEFT_RING_DISTAL";
  BodyPart2[BodyPart2["LEFT_LITTLE_PROXIMAL"] = 37] = "LEFT_LITTLE_PROXIMAL";
  BodyPart2[BodyPart2["LEFT_LITTLE_INTERMEDIATE"] = 38] = "LEFT_LITTLE_INTERMEDIATE";
  BodyPart2[BodyPart2["LEFT_LITTLE_DISTAL"] = 39] = "LEFT_LITTLE_DISTAL";
  BodyPart2[BodyPart2["RIGHT_THUMB_METACARPAL"] = 40] = "RIGHT_THUMB_METACARPAL";
  BodyPart2[BodyPart2["RIGHT_THUMB_PROXIMAL"] = 41] = "RIGHT_THUMB_PROXIMAL";
  BodyPart2[BodyPart2["RIGHT_THUMB_DISTAL"] = 42] = "RIGHT_THUMB_DISTAL";
  BodyPart2[BodyPart2["RIGHT_INDEX_PROXIMAL"] = 43] = "RIGHT_INDEX_PROXIMAL";
  BodyPart2[BodyPart2["RIGHT_INDEX_INTERMEDIATE"] = 44] = "RIGHT_INDEX_INTERMEDIATE";
  BodyPart2[BodyPart2["RIGHT_INDEX_DISTAL"] = 45] = "RIGHT_INDEX_DISTAL";
  BodyPart2[BodyPart2["RIGHT_MIDDLE_PROXIMAL"] = 46] = "RIGHT_MIDDLE_PROXIMAL";
  BodyPart2[BodyPart2["RIGHT_MIDDLE_INTERMEDIATE"] = 47] = "RIGHT_MIDDLE_INTERMEDIATE";
  BodyPart2[BodyPart2["RIGHT_MIDDLE_DISTAL"] = 48] = "RIGHT_MIDDLE_DISTAL";
  BodyPart2[BodyPart2["RIGHT_RING_PROXIMAL"] = 49] = "RIGHT_RING_PROXIMAL";
  BodyPart2[BodyPart2["RIGHT_RING_INTERMEDIATE"] = 50] = "RIGHT_RING_INTERMEDIATE";
  BodyPart2[BodyPart2["RIGHT_RING_DISTAL"] = 51] = "RIGHT_RING_DISTAL";
  BodyPart2[BodyPart2["RIGHT_LITTLE_PROXIMAL"] = 52] = "RIGHT_LITTLE_PROXIMAL";
  BodyPart2[BodyPart2["RIGHT_LITTLE_INTERMEDIATE"] = 53] = "RIGHT_LITTLE_INTERMEDIATE";
  BodyPart2[BodyPart2["RIGHT_LITTLE_DISTAL"] = 54] = "RIGHT_LITTLE_DISTAL";
  return BodyPart2;
})(BodyPart || {});

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/math/quat.ts
var Quat = class {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  x() {
    return this.bb.readFloat32(this.bb_pos);
  }
  y() {
    return this.bb.readFloat32(this.bb_pos + 4);
  }
  z() {
    return this.bb.readFloat32(this.bb_pos + 8);
  }
  w() {
    return this.bb.readFloat32(this.bb_pos + 12);
  }
  static sizeOf() {
    return 16;
  }
  static createQuat(builder, x, y, z, w) {
    builder.prep(4, 16);
    builder.writeFloat32(w);
    builder.writeFloat32(z);
    builder.writeFloat32(y);
    builder.writeFloat32(x);
    return builder.offset();
  }
  unpack() {
    return new QuatT(
      this.x(),
      this.y(),
      this.z(),
      this.w()
    );
  }
  unpackTo(_o) {
    _o.x = this.x();
    _o.y = this.y();
    _o.z = this.z();
    _o.w = this.w();
  }
};
var QuatT = class {
  constructor(x = 0, y = 0, z = 0, w = 0) {
    this.x = x;
    this.y = y;
    this.z = z;
    this.w = w;
  }
  x;
  y;
  z;
  w;
  pack(builder) {
    return Quat.createQuat(
      builder,
      this.x,
      this.y,
      this.z,
      this.w
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/math/vec3f.ts
var Vec3f = class {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  x() {
    return this.bb.readFloat32(this.bb_pos);
  }
  y() {
    return this.bb.readFloat32(this.bb_pos + 4);
  }
  z() {
    return this.bb.readFloat32(this.bb_pos + 8);
  }
  static sizeOf() {
    return 12;
  }
  static createVec3f(builder, x, y, z) {
    builder.prep(4, 12);
    builder.writeFloat32(z);
    builder.writeFloat32(y);
    builder.writeFloat32(x);
    return builder.offset();
  }
  unpack() {
    return new Vec3fT(
      this.x(),
      this.y(),
      this.z()
    );
  }
  unpackTo(_o) {
    _o.x = this.x();
    _o.y = this.y();
    _o.z = this.z();
  }
};
var Vec3fT = class {
  constructor(x = 0, y = 0, z = 0) {
    this.x = x;
    this.y = y;
    this.z = z;
  }
  x;
  y;
  z;
  pack(builder) {
    return Vec3f.createVec3f(
      builder,
      this.x,
      this.y,
      this.z
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/bone.ts
var Bone = class _Bone {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsBone(bb, obj) {
    return (obj || new _Bone()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsBone(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers4.SIZE_PREFIX_LENGTH);
    return (obj || new _Bone()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  bodyPart() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  /**
   * The global rotation of the bone.
   *
   * Note that the identity rotation is where a bone's tail is towards -y (assuming
   * the head of the bone is the origin)
   */
  rotationG(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? (obj || new Quat()).__init(this.bb_pos + offset, this.bb) : null;
  }
  boneLength() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  /**
   * The global position of the head of this bone.
   *
   * The head of a bone is joint/node of the bone touching the parent bone. The
   * parent is defined as the bone closer to the HMD.
   */
  headPositionG(obj) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? (obj || new Vec3f()).__init(this.bb_pos + offset, this.bb) : null;
  }
  static startBone(builder) {
    builder.startObject(4);
  }
  static addBodyPart(builder, bodyPart) {
    builder.addFieldInt8(0, bodyPart, 0 /* NONE */);
  }
  static addRotationG(builder, rotationGOffset) {
    builder.addFieldStruct(1, rotationGOffset, 0);
  }
  static addBoneLength(builder, boneLength) {
    builder.addFieldFloat32(2, boneLength, 0);
  }
  static addHeadPositionG(builder, headPositionGOffset) {
    builder.addFieldStruct(3, headPositionGOffset, 0);
  }
  static endBone(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new BoneT(
      this.bodyPart(),
      this.rotationG() !== null ? this.rotationG().unpack() : null,
      this.boneLength(),
      this.headPositionG() !== null ? this.headPositionG().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.bodyPart = this.bodyPart();
    _o.rotationG = this.rotationG() !== null ? this.rotationG().unpack() : null;
    _o.boneLength = this.boneLength();
    _o.headPositionG = this.headPositionG() !== null ? this.headPositionG().unpack() : null;
  }
};
var BoneT = class {
  constructor(bodyPart = 0 /* NONE */, rotationG = null, boneLength = 0, headPositionG = null) {
    this.bodyPart = bodyPart;
    this.rotationG = rotationG;
    this.boneLength = boneLength;
    this.headPositionG = headPositionG;
  }
  bodyPart;
  rotationG;
  boneLength;
  headPositionG;
  pack(builder) {
    Bone.startBone(builder);
    Bone.addBodyPart(builder, this.bodyPart);
    Bone.addRotationG(builder, this.rotationG !== null ? this.rotationG.pack(builder) : 0);
    Bone.addBoneLength(builder, this.boneLength);
    Bone.addHeadPositionG(builder, this.headPositionG !== null ? this.headPositionG.pack(builder) : 0);
    return Bone.endBone(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/device-data/device-data.ts
var flatbuffers12 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/tracker/tracker-data.ts
var flatbuffers8 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/stay-aligned/stay-aligned-tracker.ts
var flatbuffers5 = __toESM(require_js(), 1);
var StayAlignedTracker = class _StayAlignedTracker {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStayAlignedTracker(bb, obj) {
    return (obj || new _StayAlignedTracker()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStayAlignedTracker(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers5.SIZE_PREFIX_LENGTH);
    return (obj || new _StayAlignedTracker()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  yawCorrectionInDeg() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  lockedErrorInDeg() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  centerErrorInDeg() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  neighborErrorInDeg() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  locked() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startStayAlignedTracker(builder) {
    builder.startObject(5);
  }
  static addYawCorrectionInDeg(builder, yawCorrectionInDeg) {
    builder.addFieldFloat32(0, yawCorrectionInDeg, 0);
  }
  static addLockedErrorInDeg(builder, lockedErrorInDeg) {
    builder.addFieldFloat32(1, lockedErrorInDeg, 0);
  }
  static addCenterErrorInDeg(builder, centerErrorInDeg) {
    builder.addFieldFloat32(2, centerErrorInDeg, 0);
  }
  static addNeighborErrorInDeg(builder, neighborErrorInDeg) {
    builder.addFieldFloat32(3, neighborErrorInDeg, 0);
  }
  static addLocked(builder, locked) {
    builder.addFieldInt8(4, +locked, 0);
  }
  static endStayAlignedTracker(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStayAlignedTracker(builder, yawCorrectionInDeg, lockedErrorInDeg, centerErrorInDeg, neighborErrorInDeg, locked) {
    _StayAlignedTracker.startStayAlignedTracker(builder);
    _StayAlignedTracker.addYawCorrectionInDeg(builder, yawCorrectionInDeg);
    _StayAlignedTracker.addLockedErrorInDeg(builder, lockedErrorInDeg);
    _StayAlignedTracker.addCenterErrorInDeg(builder, centerErrorInDeg);
    _StayAlignedTracker.addNeighborErrorInDeg(builder, neighborErrorInDeg);
    _StayAlignedTracker.addLocked(builder, locked);
    return _StayAlignedTracker.endStayAlignedTracker(builder);
  }
  unpack() {
    return new StayAlignedTrackerT(
      this.yawCorrectionInDeg(),
      this.lockedErrorInDeg(),
      this.centerErrorInDeg(),
      this.neighborErrorInDeg(),
      this.locked()
    );
  }
  unpackTo(_o) {
    _o.yawCorrectionInDeg = this.yawCorrectionInDeg();
    _o.lockedErrorInDeg = this.lockedErrorInDeg();
    _o.centerErrorInDeg = this.centerErrorInDeg();
    _o.neighborErrorInDeg = this.neighborErrorInDeg();
    _o.locked = this.locked();
  }
};
var StayAlignedTrackerT = class {
  constructor(yawCorrectionInDeg = 0, lockedErrorInDeg = 0, centerErrorInDeg = 0, neighborErrorInDeg = 0, locked = false) {
    this.yawCorrectionInDeg = yawCorrectionInDeg;
    this.lockedErrorInDeg = lockedErrorInDeg;
    this.centerErrorInDeg = centerErrorInDeg;
    this.neighborErrorInDeg = neighborErrorInDeg;
    this.locked = locked;
  }
  yawCorrectionInDeg;
  lockedErrorInDeg;
  centerErrorInDeg;
  neighborErrorInDeg;
  locked;
  pack(builder) {
    return StayAlignedTracker.createStayAlignedTracker(
      builder,
      this.yawCorrectionInDeg,
      this.lockedErrorInDeg,
      this.centerErrorInDeg,
      this.neighborErrorInDeg,
      this.locked
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/tracker/tracker-info.ts
var flatbuffers6 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/hz-f32.ts
var HzF32 = class {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  f() {
    return this.bb.readFloat32(this.bb_pos);
  }
  static sizeOf() {
    return 4;
  }
  static createHzF32(builder, f) {
    builder.prep(4, 4);
    builder.writeFloat32(f);
    return builder.offset();
  }
  unpack() {
    return new HzF32T(
      this.f()
    );
  }
  unpackTo(_o) {
    _o.f = this.f();
  }
};
var HzF32T = class {
  constructor(f = 0) {
    this.f = f;
  }
  f;
  pack(builder) {
    return HzF32.createHzF32(
      builder,
      this.f
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/tracker/tracker-info.ts
var TrackerInfo = class _TrackerInfo {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackerInfo(bb, obj) {
    return (obj || new _TrackerInfo()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackerInfo(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers6.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackerInfo()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  imuType() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint16(this.bb_pos + offset) : 0 /* Other */;
  }
  /**
   * The user-assigned role of the tracker.
   */
  bodyPart() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  /**
   * average samples per second
   */
  pollRate(obj) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? (obj || new HzF32()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * The orientation of the tracker when mounted on the body
   */
  mountingOrientation(obj) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? (obj || new Quat()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * Should the tracker's settings be editable by the user
   */
  editable() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  /**
   * Indicates if the tracker is computed (solved position and rotation)
   */
  isComputed() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  /**
   * Indicates if the tracker is using an IMU for its tracking data
   */
  isImu() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  displayName(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  customName(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  /**
   * Whether to allow yaw drift compensation for this tracker or not.
   */
  allowDriftCompensation() {
    const offset = this.bb.__offset(this.bb_pos, 22);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  /**
   * Mounting Reset orientation overrides the current `mounting_orientation` of
   * the tracker, this orientation is not saved and needs to be calculated
   * each time the server is ran
   */
  mountingResetOrientation(obj) {
    const offset = this.bb.__offset(this.bb_pos, 24);
    return offset ? (obj || new Quat()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * Indicates if the tracker is actually an HMD
   */
  isHmd() {
    const offset = this.bb.__offset(this.bb_pos, 26);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  magnetometer() {
    const offset = this.bb.__offset(this.bb_pos, 28);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NOT_SUPPORTED */;
  }
  /**
   * Indicates what type of data the tracker sends (note: it always ends up being rotation in the end)
   */
  dataSupport() {
    const offset = this.bb.__offset(this.bb_pos, 30);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* ROTATION */;
  }
  static startTrackerInfo(builder) {
    builder.startObject(14);
  }
  static addImuType(builder, imuType) {
    builder.addFieldInt16(0, imuType, 0 /* Other */);
  }
  static addBodyPart(builder, bodyPart) {
    builder.addFieldInt8(1, bodyPart, 0 /* NONE */);
  }
  static addPollRate(builder, pollRateOffset) {
    builder.addFieldStruct(2, pollRateOffset, 0);
  }
  static addMountingOrientation(builder, mountingOrientationOffset) {
    builder.addFieldStruct(3, mountingOrientationOffset, 0);
  }
  static addEditable(builder, editable) {
    builder.addFieldInt8(4, +editable, 0);
  }
  static addIsComputed(builder, isComputed) {
    builder.addFieldInt8(5, +isComputed, 0);
  }
  static addIsImu(builder, isImu) {
    builder.addFieldInt8(6, +isImu, 0);
  }
  static addDisplayName(builder, displayNameOffset) {
    builder.addFieldOffset(7, displayNameOffset, 0);
  }
  static addCustomName(builder, customNameOffset) {
    builder.addFieldOffset(8, customNameOffset, 0);
  }
  static addAllowDriftCompensation(builder, allowDriftCompensation) {
    builder.addFieldInt8(9, +allowDriftCompensation, 0);
  }
  static addMountingResetOrientation(builder, mountingResetOrientationOffset) {
    builder.addFieldStruct(10, mountingResetOrientationOffset, 0);
  }
  static addIsHmd(builder, isHmd) {
    builder.addFieldInt8(11, +isHmd, 0);
  }
  static addMagnetometer(builder, magnetometer) {
    builder.addFieldInt8(12, magnetometer, 0 /* NOT_SUPPORTED */);
  }
  static addDataSupport(builder, dataSupport) {
    builder.addFieldInt8(13, dataSupport, 0 /* ROTATION */);
  }
  static endTrackerInfo(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new TrackerInfoT(
      this.imuType(),
      this.bodyPart(),
      this.pollRate() !== null ? this.pollRate().unpack() : null,
      this.mountingOrientation() !== null ? this.mountingOrientation().unpack() : null,
      this.editable(),
      this.isComputed(),
      this.isImu(),
      this.displayName(),
      this.customName(),
      this.allowDriftCompensation(),
      this.mountingResetOrientation() !== null ? this.mountingResetOrientation().unpack() : null,
      this.isHmd(),
      this.magnetometer(),
      this.dataSupport()
    );
  }
  unpackTo(_o) {
    _o.imuType = this.imuType();
    _o.bodyPart = this.bodyPart();
    _o.pollRate = this.pollRate() !== null ? this.pollRate().unpack() : null;
    _o.mountingOrientation = this.mountingOrientation() !== null ? this.mountingOrientation().unpack() : null;
    _o.editable = this.editable();
    _o.isComputed = this.isComputed();
    _o.isImu = this.isImu();
    _o.displayName = this.displayName();
    _o.customName = this.customName();
    _o.allowDriftCompensation = this.allowDriftCompensation();
    _o.mountingResetOrientation = this.mountingResetOrientation() !== null ? this.mountingResetOrientation().unpack() : null;
    _o.isHmd = this.isHmd();
    _o.magnetometer = this.magnetometer();
    _o.dataSupport = this.dataSupport();
  }
};
var TrackerInfoT = class {
  constructor(imuType = 0 /* Other */, bodyPart = 0 /* NONE */, pollRate = null, mountingOrientation = null, editable = false, isComputed = false, isImu = false, displayName = null, customName = null, allowDriftCompensation = false, mountingResetOrientation = null, isHmd = false, magnetometer = 0 /* NOT_SUPPORTED */, dataSupport = 0 /* ROTATION */) {
    this.imuType = imuType;
    this.bodyPart = bodyPart;
    this.pollRate = pollRate;
    this.mountingOrientation = mountingOrientation;
    this.editable = editable;
    this.isComputed = isComputed;
    this.isImu = isImu;
    this.displayName = displayName;
    this.customName = customName;
    this.allowDriftCompensation = allowDriftCompensation;
    this.mountingResetOrientation = mountingResetOrientation;
    this.isHmd = isHmd;
    this.magnetometer = magnetometer;
    this.dataSupport = dataSupport;
  }
  imuType;
  bodyPart;
  pollRate;
  mountingOrientation;
  editable;
  isComputed;
  isImu;
  displayName;
  customName;
  allowDriftCompensation;
  mountingResetOrientation;
  isHmd;
  magnetometer;
  dataSupport;
  pack(builder) {
    const displayName = this.displayName !== null ? builder.createString(this.displayName) : 0;
    const customName = this.customName !== null ? builder.createString(this.customName) : 0;
    TrackerInfo.startTrackerInfo(builder);
    TrackerInfo.addImuType(builder, this.imuType);
    TrackerInfo.addBodyPart(builder, this.bodyPart);
    TrackerInfo.addPollRate(builder, this.pollRate !== null ? this.pollRate.pack(builder) : 0);
    TrackerInfo.addMountingOrientation(builder, this.mountingOrientation !== null ? this.mountingOrientation.pack(builder) : 0);
    TrackerInfo.addEditable(builder, this.editable);
    TrackerInfo.addIsComputed(builder, this.isComputed);
    TrackerInfo.addIsImu(builder, this.isImu);
    TrackerInfo.addDisplayName(builder, displayName);
    TrackerInfo.addCustomName(builder, customName);
    TrackerInfo.addAllowDriftCompensation(builder, this.allowDriftCompensation);
    TrackerInfo.addMountingResetOrientation(builder, this.mountingResetOrientation !== null ? this.mountingResetOrientation.pack(builder) : 0);
    TrackerInfo.addIsHmd(builder, this.isHmd);
    TrackerInfo.addMagnetometer(builder, this.magnetometer);
    TrackerInfo.addDataSupport(builder, this.dataSupport);
    return TrackerInfo.endTrackerInfo(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/temperature.ts
var Temperature = class {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  temp() {
    return this.bb.readFloat32(this.bb_pos);
  }
  static sizeOf() {
    return 4;
  }
  static createTemperature(builder, temp) {
    builder.prep(4, 4);
    builder.writeFloat32(temp);
    return builder.offset();
  }
  unpack() {
    return new TemperatureT(
      this.temp()
    );
  }
  unpackTo(_o) {
    _o.temp = this.temp();
  }
};
var TemperatureT = class {
  constructor(temp = 0) {
    this.temp = temp;
  }
  temp;
  pack(builder) {
    return Temperature.createTemperature(
      builder,
      this.temp
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/tracker-id.ts
var flatbuffers7 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/device-id.ts
var DeviceId = class {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  id() {
    return this.bb.readUint8(this.bb_pos);
  }
  static sizeOf() {
    return 1;
  }
  static createDeviceId(builder, id) {
    builder.prep(1, 1);
    builder.writeInt8(id);
    return builder.offset();
  }
  unpack() {
    return new DeviceIdT(
      this.id()
    );
  }
  unpackTo(_o) {
    _o.id = this.id();
  }
};
var DeviceIdT = class {
  constructor(id = 0) {
    this.id = id;
  }
  id;
  pack(builder) {
    return DeviceId.createDeviceId(
      builder,
      this.id
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/tracker-id.ts
var TrackerId = class _TrackerId {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackerId(bb, obj) {
    return (obj || new _TrackerId()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackerId(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers7.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackerId()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  /**
   * The device the tracker is associated with. If there is no hardware device it is
   * associated with, this should be `null`.
   */
  deviceId(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new DeviceId()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * There are possibly multiple trackers per device. This identifies which one.
   */
  trackerNum() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0;
  }
  static startTrackerId(builder) {
    builder.startObject(2);
  }
  static addDeviceId(builder, deviceIdOffset) {
    builder.addFieldStruct(0, deviceIdOffset, 0);
  }
  static addTrackerNum(builder, trackerNum) {
    builder.addFieldInt8(1, trackerNum, 0);
  }
  static endTrackerId(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTrackerId(builder, deviceIdOffset, trackerNum) {
    _TrackerId.startTrackerId(builder);
    _TrackerId.addDeviceId(builder, deviceIdOffset);
    _TrackerId.addTrackerNum(builder, trackerNum);
    return _TrackerId.endTrackerId(builder);
  }
  unpack() {
    return new TrackerIdT(
      this.deviceId() !== null ? this.deviceId().unpack() : null,
      this.trackerNum()
    );
  }
  unpackTo(_o) {
    _o.deviceId = this.deviceId() !== null ? this.deviceId().unpack() : null;
    _o.trackerNum = this.trackerNum();
  }
};
var TrackerIdT = class {
  constructor(deviceId = null, trackerNum = 0) {
    this.deviceId = deviceId;
    this.trackerNum = trackerNum;
  }
  deviceId;
  trackerNum;
  pack(builder) {
    return TrackerId.createTrackerId(
      builder,
      this.deviceId !== null ? this.deviceId.pack(builder) : 0,
      this.trackerNum
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/tracker-status.ts
var TrackerStatus = /* @__PURE__ */ ((TrackerStatus2) => {
  TrackerStatus2[TrackerStatus2["NONE"] = 0] = "NONE";
  TrackerStatus2[TrackerStatus2["DISCONNECTED"] = 1] = "DISCONNECTED";
  TrackerStatus2[TrackerStatus2["OK"] = 2] = "OK";
  TrackerStatus2[TrackerStatus2["BUSY"] = 3] = "BUSY";
  TrackerStatus2[TrackerStatus2["ERROR"] = 4] = "ERROR";
  TrackerStatus2[TrackerStatus2["OCCLUDED"] = 5] = "OCCLUDED";
  TrackerStatus2[TrackerStatus2["TIMED_OUT"] = 6] = "TIMED_OUT";
  return TrackerStatus2;
})(TrackerStatus || {});

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/tracker/tracker-data.ts
var TrackerData = class _TrackerData {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackerData(bb, obj) {
    return (obj || new _TrackerData()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackerData(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers8.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackerData()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackerId(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerId()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  info(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? (obj || new TrackerInfo()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  status() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  /**
   * Sensor rotation after fusion
   */
  rotation(obj) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? (obj || new Quat()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * Position, in meters
   */
  position(obj) {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? (obj || new Vec3f()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * Raw angular velocity, in euler angles, rad/s
   */
  rawAngularVelocity(obj) {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? (obj || new Vec3f()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * Raw acceleration, in m/s^2
   */
  rawAcceleration(obj) {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? (obj || new Vec3f()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * Temperature, in degrees celsius
   */
  temp(obj) {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? (obj || new Temperature()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * Acceleration without gravity, in m/s^2
   */
  linearAcceleration(obj) {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? (obj || new Vec3f()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * Reference-adjusted rotation for IMU-only trackers (VR HMD yaw is used as a reset reference).
   * In other words, a rotation that is aligned to a reliable source of rotation ((0, VR HMD YAW, 0)),
   * triggered after user input (using reset buttons).
   * This is a SlimeVR-specific field and computed exclusively by SlimeVR server.
   * Includes: mounting orientation, full, quick and mounting reset adjustments.
   * This rotation can be used to reconstruct a skeleton pose using forward kinematics.
   */
  rotationReferenceAdjusted(obj) {
    const offset = this.bb.__offset(this.bb_pos, 22);
    return offset ? (obj || new Quat()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * Zero-reference-adjusted rotation for IMU-only trackers (identity quaternion is used as a reset reference).
   * In other words, a rotation that is aligned to a zero vector ((0, 0, 0)) by
   * inverting the current rotation, triggered after user input (using reset buttons).
   * This is a SlimeVR-specific field and computed exclusively by SlimeVR server.
   * Includes: only full and quick reset adjustments.
   * This rotation can be used in visualizations for IMU debugging.
   */
  rotationIdentityAdjusted(obj) {
    const offset = this.bb.__offset(this.bb_pos, 24);
    return offset ? (obj || new Quat()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * Data ticks per second, processed by SlimeVR server
   */
  tps() {
    const offset = this.bb.__offset(this.bb_pos, 26);
    return offset ? this.bb.readUint16(this.bb_pos + offset) : null;
  }
  /**
   * Magnetic field vector, in mGauss
   */
  rawMagneticVector(obj) {
    const offset = this.bb.__offset(this.bb_pos, 28);
    return offset ? (obj || new Vec3f()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * Stay Aligned
   */
  stayAligned(obj) {
    const offset = this.bb.__offset(this.bb_pos, 30);
    return offset ? (obj || new StayAlignedTracker()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startTrackerData(builder) {
    builder.startObject(14);
  }
  static addTrackerId(builder, trackerIdOffset) {
    builder.addFieldOffset(0, trackerIdOffset, 0);
  }
  static addInfo(builder, infoOffset) {
    builder.addFieldOffset(1, infoOffset, 0);
  }
  static addStatus(builder, status) {
    builder.addFieldInt8(2, status, 0 /* NONE */);
  }
  static addRotation(builder, rotationOffset) {
    builder.addFieldStruct(3, rotationOffset, 0);
  }
  static addPosition(builder, positionOffset) {
    builder.addFieldStruct(4, positionOffset, 0);
  }
  static addRawAngularVelocity(builder, rawAngularVelocityOffset) {
    builder.addFieldStruct(5, rawAngularVelocityOffset, 0);
  }
  static addRawAcceleration(builder, rawAccelerationOffset) {
    builder.addFieldStruct(6, rawAccelerationOffset, 0);
  }
  static addTemp(builder, tempOffset) {
    builder.addFieldStruct(7, tempOffset, 0);
  }
  static addLinearAcceleration(builder, linearAccelerationOffset) {
    builder.addFieldStruct(8, linearAccelerationOffset, 0);
  }
  static addRotationReferenceAdjusted(builder, rotationReferenceAdjustedOffset) {
    builder.addFieldStruct(9, rotationReferenceAdjustedOffset, 0);
  }
  static addRotationIdentityAdjusted(builder, rotationIdentityAdjustedOffset) {
    builder.addFieldStruct(10, rotationIdentityAdjustedOffset, 0);
  }
  static addTps(builder, tps) {
    builder.addFieldInt16(11, tps, 0);
  }
  static addRawMagneticVector(builder, rawMagneticVectorOffset) {
    builder.addFieldStruct(12, rawMagneticVectorOffset, 0);
  }
  static addStayAligned(builder, stayAlignedOffset) {
    builder.addFieldOffset(13, stayAlignedOffset, 0);
  }
  static endTrackerData(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new TrackerDataT(
      this.trackerId() !== null ? this.trackerId().unpack() : null,
      this.info() !== null ? this.info().unpack() : null,
      this.status(),
      this.rotation() !== null ? this.rotation().unpack() : null,
      this.position() !== null ? this.position().unpack() : null,
      this.rawAngularVelocity() !== null ? this.rawAngularVelocity().unpack() : null,
      this.rawAcceleration() !== null ? this.rawAcceleration().unpack() : null,
      this.temp() !== null ? this.temp().unpack() : null,
      this.linearAcceleration() !== null ? this.linearAcceleration().unpack() : null,
      this.rotationReferenceAdjusted() !== null ? this.rotationReferenceAdjusted().unpack() : null,
      this.rotationIdentityAdjusted() !== null ? this.rotationIdentityAdjusted().unpack() : null,
      this.tps(),
      this.rawMagneticVector() !== null ? this.rawMagneticVector().unpack() : null,
      this.stayAligned() !== null ? this.stayAligned().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.trackerId = this.trackerId() !== null ? this.trackerId().unpack() : null;
    _o.info = this.info() !== null ? this.info().unpack() : null;
    _o.status = this.status();
    _o.rotation = this.rotation() !== null ? this.rotation().unpack() : null;
    _o.position = this.position() !== null ? this.position().unpack() : null;
    _o.rawAngularVelocity = this.rawAngularVelocity() !== null ? this.rawAngularVelocity().unpack() : null;
    _o.rawAcceleration = this.rawAcceleration() !== null ? this.rawAcceleration().unpack() : null;
    _o.temp = this.temp() !== null ? this.temp().unpack() : null;
    _o.linearAcceleration = this.linearAcceleration() !== null ? this.linearAcceleration().unpack() : null;
    _o.rotationReferenceAdjusted = this.rotationReferenceAdjusted() !== null ? this.rotationReferenceAdjusted().unpack() : null;
    _o.rotationIdentityAdjusted = this.rotationIdentityAdjusted() !== null ? this.rotationIdentityAdjusted().unpack() : null;
    _o.tps = this.tps();
    _o.rawMagneticVector = this.rawMagneticVector() !== null ? this.rawMagneticVector().unpack() : null;
    _o.stayAligned = this.stayAligned() !== null ? this.stayAligned().unpack() : null;
  }
};
var TrackerDataT = class {
  constructor(trackerId = null, info = null, status = 0 /* NONE */, rotation = null, position = null, rawAngularVelocity = null, rawAcceleration = null, temp = null, linearAcceleration = null, rotationReferenceAdjusted = null, rotationIdentityAdjusted = null, tps = null, rawMagneticVector = null, stayAligned = null) {
    this.trackerId = trackerId;
    this.info = info;
    this.status = status;
    this.rotation = rotation;
    this.position = position;
    this.rawAngularVelocity = rawAngularVelocity;
    this.rawAcceleration = rawAcceleration;
    this.temp = temp;
    this.linearAcceleration = linearAcceleration;
    this.rotationReferenceAdjusted = rotationReferenceAdjusted;
    this.rotationIdentityAdjusted = rotationIdentityAdjusted;
    this.tps = tps;
    this.rawMagneticVector = rawMagneticVector;
    this.stayAligned = stayAligned;
  }
  trackerId;
  info;
  status;
  rotation;
  position;
  rawAngularVelocity;
  rawAcceleration;
  temp;
  linearAcceleration;
  rotationReferenceAdjusted;
  rotationIdentityAdjusted;
  tps;
  rawMagneticVector;
  stayAligned;
  pack(builder) {
    const trackerId = this.trackerId !== null ? this.trackerId.pack(builder) : 0;
    const info = this.info !== null ? this.info.pack(builder) : 0;
    const stayAligned = this.stayAligned !== null ? this.stayAligned.pack(builder) : 0;
    TrackerData.startTrackerData(builder);
    TrackerData.addTrackerId(builder, trackerId);
    TrackerData.addInfo(builder, info);
    TrackerData.addStatus(builder, this.status);
    TrackerData.addRotation(builder, this.rotation !== null ? this.rotation.pack(builder) : 0);
    TrackerData.addPosition(builder, this.position !== null ? this.position.pack(builder) : 0);
    TrackerData.addRawAngularVelocity(builder, this.rawAngularVelocity !== null ? this.rawAngularVelocity.pack(builder) : 0);
    TrackerData.addRawAcceleration(builder, this.rawAcceleration !== null ? this.rawAcceleration.pack(builder) : 0);
    TrackerData.addTemp(builder, this.temp !== null ? this.temp.pack(builder) : 0);
    TrackerData.addLinearAcceleration(builder, this.linearAcceleration !== null ? this.linearAcceleration.pack(builder) : 0);
    TrackerData.addRotationReferenceAdjusted(builder, this.rotationReferenceAdjusted !== null ? this.rotationReferenceAdjusted.pack(builder) : 0);
    TrackerData.addRotationIdentityAdjusted(builder, this.rotationIdentityAdjusted !== null ? this.rotationIdentityAdjusted.pack(builder) : 0);
    if (this.tps !== null)
      TrackerData.addTps(builder, this.tps);
    TrackerData.addRawMagneticVector(builder, this.rawMagneticVector !== null ? this.rawMagneticVector.pack(builder) : 0);
    TrackerData.addStayAligned(builder, stayAligned);
    return TrackerData.endTrackerData(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/hardware-info/hardware-info.ts
var flatbuffers9 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/ipv4-address.ts
var Ipv4Address = class {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  addr() {
    return this.bb.readUint32(this.bb_pos);
  }
  static sizeOf() {
    return 4;
  }
  static createIpv4Address(builder, addr) {
    builder.prep(4, 4);
    builder.writeInt32(addr);
    return builder.offset();
  }
  unpack() {
    return new Ipv4AddressT(
      this.addr()
    );
  }
  unpackTo(_o) {
    _o.addr = this.addr();
  }
};
var Ipv4AddressT = class {
  constructor(addr = 0) {
    this.addr = addr;
  }
  addr;
  pack(builder) {
    return Ipv4Address.createIpv4Address(
      builder,
      this.addr
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/hardware-info/hardware-address.ts
var HardwareAddress = class {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  addr() {
    return this.bb.readUint64(this.bb_pos);
  }
  static sizeOf() {
    return 8;
  }
  static createHardwareAddress(builder, addr) {
    builder.prep(8, 8);
    builder.writeInt64(addr);
    return builder.offset();
  }
  unpack() {
    return new HardwareAddressT(
      this.addr()
    );
  }
  unpackTo(_o) {
    _o.addr = this.addr();
  }
};
var HardwareAddressT = class {
  constructor(addr = BigInt("0")) {
    this.addr = addr;
  }
  addr;
  pack(builder) {
    return HardwareAddress.createHardwareAddress(
      builder,
      this.addr
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/hardware-info/hardware-info.ts
var HardwareInfo = class _HardwareInfo {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsHardwareInfo(bb, obj) {
    return (obj || new _HardwareInfo()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsHardwareInfo(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers9.SIZE_PREFIX_LENGTH);
    return (obj || new _HardwareInfo()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  mcuId() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint16(this.bb_pos + offset) : 0 /* Other */;
  }
  displayName(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  model(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  manufacturer(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  hardwareRevision(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  firmwareVersion(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  hardwareAddress(obj) {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? (obj || new HardwareAddress()).__init(this.bb_pos + offset, this.bb) : null;
  }
  ipAddress(obj) {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? (obj || new Ipv4Address()).__init(this.bb_pos + offset, this.bb) : null;
  }
  boardType(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  /**
   * An enum listing all the board types supported by the firmware
   */
  officialBoardType() {
    const offset = this.bb.__offset(this.bb_pos, 22);
    return offset ? this.bb.readUint16(this.bb_pos + offset) : 0 /* UNKNOWN */;
  }
  hardwareIdentifier(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 24);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  /**
   * The version of the protocol it's using to communicate with server
   */
  networkProtocolVersion() {
    const offset = this.bb.__offset(this.bb_pos, 26);
    return offset ? this.bb.readUint16(this.bb_pos + offset) : null;
  }
  firmwareDate(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 28);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startHardwareInfo(builder) {
    builder.startObject(13);
  }
  static addMcuId(builder, mcuId) {
    builder.addFieldInt16(0, mcuId, 0 /* Other */);
  }
  static addDisplayName(builder, displayNameOffset) {
    builder.addFieldOffset(1, displayNameOffset, 0);
  }
  static addModel(builder, modelOffset) {
    builder.addFieldOffset(2, modelOffset, 0);
  }
  static addManufacturer(builder, manufacturerOffset) {
    builder.addFieldOffset(3, manufacturerOffset, 0);
  }
  static addHardwareRevision(builder, hardwareRevisionOffset) {
    builder.addFieldOffset(4, hardwareRevisionOffset, 0);
  }
  static addFirmwareVersion(builder, firmwareVersionOffset) {
    builder.addFieldOffset(5, firmwareVersionOffset, 0);
  }
  static addHardwareAddress(builder, hardwareAddressOffset) {
    builder.addFieldStruct(6, hardwareAddressOffset, 0);
  }
  static addIpAddress(builder, ipAddressOffset) {
    builder.addFieldStruct(7, ipAddressOffset, 0);
  }
  static addBoardType(builder, boardTypeOffset) {
    builder.addFieldOffset(8, boardTypeOffset, 0);
  }
  static addOfficialBoardType(builder, officialBoardType) {
    builder.addFieldInt16(9, officialBoardType, 0 /* UNKNOWN */);
  }
  static addHardwareIdentifier(builder, hardwareIdentifierOffset) {
    builder.addFieldOffset(10, hardwareIdentifierOffset, 0);
  }
  static addNetworkProtocolVersion(builder, networkProtocolVersion) {
    builder.addFieldInt16(11, networkProtocolVersion, 0);
  }
  static addFirmwareDate(builder, firmwareDateOffset) {
    builder.addFieldOffset(12, firmwareDateOffset, 0);
  }
  static endHardwareInfo(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new HardwareInfoT(
      this.mcuId(),
      this.displayName(),
      this.model(),
      this.manufacturer(),
      this.hardwareRevision(),
      this.firmwareVersion(),
      this.hardwareAddress() !== null ? this.hardwareAddress().unpack() : null,
      this.ipAddress() !== null ? this.ipAddress().unpack() : null,
      this.boardType(),
      this.officialBoardType(),
      this.hardwareIdentifier(),
      this.networkProtocolVersion(),
      this.firmwareDate()
    );
  }
  unpackTo(_o) {
    _o.mcuId = this.mcuId();
    _o.displayName = this.displayName();
    _o.model = this.model();
    _o.manufacturer = this.manufacturer();
    _o.hardwareRevision = this.hardwareRevision();
    _o.firmwareVersion = this.firmwareVersion();
    _o.hardwareAddress = this.hardwareAddress() !== null ? this.hardwareAddress().unpack() : null;
    _o.ipAddress = this.ipAddress() !== null ? this.ipAddress().unpack() : null;
    _o.boardType = this.boardType();
    _o.officialBoardType = this.officialBoardType();
    _o.hardwareIdentifier = this.hardwareIdentifier();
    _o.networkProtocolVersion = this.networkProtocolVersion();
    _o.firmwareDate = this.firmwareDate();
  }
};
var HardwareInfoT = class {
  constructor(mcuId = 0 /* Other */, displayName = null, model = null, manufacturer = null, hardwareRevision = null, firmwareVersion = null, hardwareAddress = null, ipAddress = null, boardType = null, officialBoardType = 0 /* UNKNOWN */, hardwareIdentifier = null, networkProtocolVersion = null, firmwareDate = null) {
    this.mcuId = mcuId;
    this.displayName = displayName;
    this.model = model;
    this.manufacturer = manufacturer;
    this.hardwareRevision = hardwareRevision;
    this.firmwareVersion = firmwareVersion;
    this.hardwareAddress = hardwareAddress;
    this.ipAddress = ipAddress;
    this.boardType = boardType;
    this.officialBoardType = officialBoardType;
    this.hardwareIdentifier = hardwareIdentifier;
    this.networkProtocolVersion = networkProtocolVersion;
    this.firmwareDate = firmwareDate;
  }
  mcuId;
  displayName;
  model;
  manufacturer;
  hardwareRevision;
  firmwareVersion;
  hardwareAddress;
  ipAddress;
  boardType;
  officialBoardType;
  hardwareIdentifier;
  networkProtocolVersion;
  firmwareDate;
  pack(builder) {
    const displayName = this.displayName !== null ? builder.createString(this.displayName) : 0;
    const model = this.model !== null ? builder.createString(this.model) : 0;
    const manufacturer = this.manufacturer !== null ? builder.createString(this.manufacturer) : 0;
    const hardwareRevision = this.hardwareRevision !== null ? builder.createString(this.hardwareRevision) : 0;
    const firmwareVersion = this.firmwareVersion !== null ? builder.createString(this.firmwareVersion) : 0;
    const boardType = this.boardType !== null ? builder.createString(this.boardType) : 0;
    const hardwareIdentifier = this.hardwareIdentifier !== null ? builder.createString(this.hardwareIdentifier) : 0;
    const firmwareDate = this.firmwareDate !== null ? builder.createString(this.firmwareDate) : 0;
    HardwareInfo.startHardwareInfo(builder);
    HardwareInfo.addMcuId(builder, this.mcuId);
    HardwareInfo.addDisplayName(builder, displayName);
    HardwareInfo.addModel(builder, model);
    HardwareInfo.addManufacturer(builder, manufacturer);
    HardwareInfo.addHardwareRevision(builder, hardwareRevision);
    HardwareInfo.addFirmwareVersion(builder, firmwareVersion);
    HardwareInfo.addHardwareAddress(builder, this.hardwareAddress !== null ? this.hardwareAddress.pack(builder) : 0);
    HardwareInfo.addIpAddress(builder, this.ipAddress !== null ? this.ipAddress.pack(builder) : 0);
    HardwareInfo.addBoardType(builder, boardType);
    HardwareInfo.addOfficialBoardType(builder, this.officialBoardType);
    HardwareInfo.addHardwareIdentifier(builder, hardwareIdentifier);
    if (this.networkProtocolVersion !== null)
      HardwareInfo.addNetworkProtocolVersion(builder, this.networkProtocolVersion);
    HardwareInfo.addFirmwareDate(builder, firmwareDate);
    return HardwareInfo.endHardwareInfo(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/hardware-info/hardware-status.ts
var flatbuffers11 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/log-data.ts
var flatbuffers10 = __toESM(require_js(), 1);
var LogData = class _LogData {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsLogData(bb, obj) {
    return (obj || new _LogData()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsLogData(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers10.SIZE_PREFIX_LENGTH);
    return (obj || new _LogData()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  message(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  data(index) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readUint8(this.bb.__vector(this.bb_pos + offset) + index) : 0;
  }
  dataLength() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  dataArray() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? new Uint8Array(this.bb.bytes().buffer, this.bb.bytes().byteOffset + this.bb.__vector(this.bb_pos + offset), this.bb.__vector_len(this.bb_pos + offset)) : null;
  }
  static startLogData(builder) {
    builder.startObject(2);
  }
  static addMessage(builder, messageOffset) {
    builder.addFieldOffset(0, messageOffset, 0);
  }
  static addData(builder, dataOffset) {
    builder.addFieldOffset(1, dataOffset, 0);
  }
  static createDataVector(builder, data) {
    builder.startVector(1, data.length, 1);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addInt8(data[i]);
    }
    return builder.endVector();
  }
  static startDataVector(builder, numElems) {
    builder.startVector(1, numElems, 1);
  }
  static endLogData(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createLogData(builder, messageOffset, dataOffset) {
    _LogData.startLogData(builder);
    _LogData.addMessage(builder, messageOffset);
    _LogData.addData(builder, dataOffset);
    return _LogData.endLogData(builder);
  }
  unpack() {
    return new LogDataT(
      this.message(),
      this.bb.createScalarList(this.data.bind(this), this.dataLength())
    );
  }
  unpackTo(_o) {
    _o.message = this.message();
    _o.data = this.bb.createScalarList(this.data.bind(this), this.dataLength());
  }
};
var LogDataT = class {
  constructor(message = null, data = []) {
    this.message = message;
    this.data = data;
  }
  message;
  data;
  pack(builder) {
    const message = this.message !== null ? builder.createString(this.message) : 0;
    const data = LogData.createDataVector(builder, this.data);
    return LogData.createLogData(
      builder,
      message,
      data
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/hardware-info/hardware-status.ts
var HardwareStatus = class _HardwareStatus {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsHardwareStatus(bb, obj) {
    return (obj || new _HardwareStatus()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsHardwareStatus(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers11.SIZE_PREFIX_LENGTH);
    return (obj || new _HardwareStatus()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  errorStatus() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : null;
  }
  ping() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readUint16(this.bb_pos + offset) : null;
  }
  /**
   * "Received Signal Strength Indicator" between device and wifi adapter in dBm
   */
  rssi() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readInt16(this.bb_pos + offset) : null;
  }
  /**
   * Temperature in degrees celsius
   */
  mcuTemp() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  batteryVoltage() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  batteryPctEstimate() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : null;
  }
  logData(obj) {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? (obj || new LogData()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  packetLoss() {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  packetsLost() {
    const offset = this.bb.__offset(this.bb_pos, 22);
    return offset ? this.bb.readInt32(this.bb_pos + offset) : null;
  }
  packetsReceived() {
    const offset = this.bb.__offset(this.bb_pos, 24);
    return offset ? this.bb.readInt32(this.bb_pos + offset) : null;
  }
  /**
   * Runtime estimate in microseconds
   */
  batteryRuntimeEstimate() {
    const offset = this.bb.__offset(this.bb_pos, 26);
    return offset ? this.bb.readInt64(this.bb_pos + offset) : null;
  }
  static startHardwareStatus(builder) {
    builder.startObject(12);
  }
  static addErrorStatus(builder, errorStatus) {
    builder.addFieldInt8(0, errorStatus, 0);
  }
  static addPing(builder, ping) {
    builder.addFieldInt16(2, ping, 0);
  }
  static addRssi(builder, rssi) {
    builder.addFieldInt16(3, rssi, 0);
  }
  static addMcuTemp(builder, mcuTemp) {
    builder.addFieldFloat32(4, mcuTemp, 0);
  }
  static addBatteryVoltage(builder, batteryVoltage) {
    builder.addFieldFloat32(5, batteryVoltage, 0);
  }
  static addBatteryPctEstimate(builder, batteryPctEstimate) {
    builder.addFieldInt8(6, batteryPctEstimate, 0);
  }
  static addLogData(builder, logDataOffset) {
    builder.addFieldOffset(7, logDataOffset, 0);
  }
  static addPacketLoss(builder, packetLoss) {
    builder.addFieldFloat32(8, packetLoss, 0);
  }
  static addPacketsLost(builder, packetsLost) {
    builder.addFieldInt32(9, packetsLost, 0);
  }
  static addPacketsReceived(builder, packetsReceived) {
    builder.addFieldInt32(10, packetsReceived, 0);
  }
  static addBatteryRuntimeEstimate(builder, batteryRuntimeEstimate) {
    builder.addFieldInt64(11, batteryRuntimeEstimate, BigInt(0));
  }
  static endHardwareStatus(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new HardwareStatusT(
      this.errorStatus(),
      this.ping(),
      this.rssi(),
      this.mcuTemp(),
      this.batteryVoltage(),
      this.batteryPctEstimate(),
      this.logData() !== null ? this.logData().unpack() : null,
      this.packetLoss(),
      this.packetsLost(),
      this.packetsReceived(),
      this.batteryRuntimeEstimate()
    );
  }
  unpackTo(_o) {
    _o.errorStatus = this.errorStatus();
    _o.ping = this.ping();
    _o.rssi = this.rssi();
    _o.mcuTemp = this.mcuTemp();
    _o.batteryVoltage = this.batteryVoltage();
    _o.batteryPctEstimate = this.batteryPctEstimate();
    _o.logData = this.logData() !== null ? this.logData().unpack() : null;
    _o.packetLoss = this.packetLoss();
    _o.packetsLost = this.packetsLost();
    _o.packetsReceived = this.packetsReceived();
    _o.batteryRuntimeEstimate = this.batteryRuntimeEstimate();
  }
};
var HardwareStatusT = class {
  constructor(errorStatus = null, ping = null, rssi = null, mcuTemp = null, batteryVoltage = null, batteryPctEstimate = null, logData = null, packetLoss = null, packetsLost = null, packetsReceived = null, batteryRuntimeEstimate = null) {
    this.errorStatus = errorStatus;
    this.ping = ping;
    this.rssi = rssi;
    this.mcuTemp = mcuTemp;
    this.batteryVoltage = batteryVoltage;
    this.batteryPctEstimate = batteryPctEstimate;
    this.logData = logData;
    this.packetLoss = packetLoss;
    this.packetsLost = packetsLost;
    this.packetsReceived = packetsReceived;
    this.batteryRuntimeEstimate = batteryRuntimeEstimate;
  }
  errorStatus;
  ping;
  rssi;
  mcuTemp;
  batteryVoltage;
  batteryPctEstimate;
  logData;
  packetLoss;
  packetsLost;
  packetsReceived;
  batteryRuntimeEstimate;
  pack(builder) {
    const logData = this.logData !== null ? this.logData.pack(builder) : 0;
    HardwareStatus.startHardwareStatus(builder);
    if (this.errorStatus !== null)
      HardwareStatus.addErrorStatus(builder, this.errorStatus);
    if (this.ping !== null)
      HardwareStatus.addPing(builder, this.ping);
    if (this.rssi !== null)
      HardwareStatus.addRssi(builder, this.rssi);
    if (this.mcuTemp !== null)
      HardwareStatus.addMcuTemp(builder, this.mcuTemp);
    if (this.batteryVoltage !== null)
      HardwareStatus.addBatteryVoltage(builder, this.batteryVoltage);
    if (this.batteryPctEstimate !== null)
      HardwareStatus.addBatteryPctEstimate(builder, this.batteryPctEstimate);
    HardwareStatus.addLogData(builder, logData);
    if (this.packetLoss !== null)
      HardwareStatus.addPacketLoss(builder, this.packetLoss);
    if (this.packetsLost !== null)
      HardwareStatus.addPacketsLost(builder, this.packetsLost);
    if (this.packetsReceived !== null)
      HardwareStatus.addPacketsReceived(builder, this.packetsReceived);
    if (this.batteryRuntimeEstimate !== null)
      HardwareStatus.addBatteryRuntimeEstimate(builder, this.batteryRuntimeEstimate);
    return HardwareStatus.endHardwareStatus(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/device-data/device-data.ts
var DeviceData = class _DeviceData {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsDeviceData(bb, obj) {
    return (obj || new _DeviceData()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsDeviceData(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers12.SIZE_PREFIX_LENGTH);
    return (obj || new _DeviceData()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  id(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new DeviceId()).__init(this.bb_pos + offset, this.bb) : null;
  }
  customName(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  /**
   * Mostly-static info about the device hardware
   */
  hardwareInfo(obj) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? (obj || new HardwareInfo()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  /**
   * General info about the status of the device
   */
  hardwareStatus(obj) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? (obj || new HardwareStatus()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  /**
   * Info about all trackers attached to this device
   */
  trackers(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? (obj || new TrackerData()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  trackersLength() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startDeviceData(builder) {
    builder.startObject(5);
  }
  static addId(builder, idOffset) {
    builder.addFieldStruct(0, idOffset, 0);
  }
  static addCustomName(builder, customNameOffset) {
    builder.addFieldOffset(1, customNameOffset, 0);
  }
  static addHardwareInfo(builder, hardwareInfoOffset) {
    builder.addFieldOffset(2, hardwareInfoOffset, 0);
  }
  static addHardwareStatus(builder, hardwareStatusOffset) {
    builder.addFieldOffset(3, hardwareStatusOffset, 0);
  }
  static addTrackers(builder, trackersOffset) {
    builder.addFieldOffset(4, trackersOffset, 0);
  }
  static createTrackersVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startTrackersVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endDeviceData(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new DeviceDataT(
      this.id() !== null ? this.id().unpack() : null,
      this.customName(),
      this.hardwareInfo() !== null ? this.hardwareInfo().unpack() : null,
      this.hardwareStatus() !== null ? this.hardwareStatus().unpack() : null,
      this.bb.createObjList(this.trackers.bind(this), this.trackersLength())
    );
  }
  unpackTo(_o) {
    _o.id = this.id() !== null ? this.id().unpack() : null;
    _o.customName = this.customName();
    _o.hardwareInfo = this.hardwareInfo() !== null ? this.hardwareInfo().unpack() : null;
    _o.hardwareStatus = this.hardwareStatus() !== null ? this.hardwareStatus().unpack() : null;
    _o.trackers = this.bb.createObjList(this.trackers.bind(this), this.trackersLength());
  }
};
var DeviceDataT = class {
  constructor(id = null, customName = null, hardwareInfo = null, hardwareStatus = null, trackers = []) {
    this.id = id;
    this.customName = customName;
    this.hardwareInfo = hardwareInfo;
    this.hardwareStatus = hardwareStatus;
    this.trackers = trackers;
  }
  id;
  customName;
  hardwareInfo;
  hardwareStatus;
  trackers;
  pack(builder) {
    const customName = this.customName !== null ? builder.createString(this.customName) : 0;
    const hardwareInfo = this.hardwareInfo !== null ? this.hardwareInfo.pack(builder) : 0;
    const hardwareStatus = this.hardwareStatus !== null ? this.hardwareStatus.pack(builder) : 0;
    const trackers = DeviceData.createTrackersVector(builder, builder.createObjectOffsetList(this.trackers));
    DeviceData.startDeviceData(builder);
    DeviceData.addId(builder, this.id !== null ? this.id.pack(builder) : 0);
    DeviceData.addCustomName(builder, customName);
    DeviceData.addHardwareInfo(builder, hardwareInfo);
    DeviceData.addHardwareStatus(builder, hardwareStatus);
    DeviceData.addTrackers(builder, trackers);
    return DeviceData.endDeviceData(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/server/server-guards.ts
var flatbuffers13 = __toESM(require_js(), 1);
var ServerGuards = class _ServerGuards {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsServerGuards(bb, obj) {
    return (obj || new _ServerGuards()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsServerGuards(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers13.SIZE_PREFIX_LENGTH);
    return (obj || new _ServerGuards()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  canDoMounting() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  canDoYawReset() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  canDoUserHeightCalibration() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startServerGuards(builder) {
    builder.startObject(3);
  }
  static addCanDoMounting(builder, canDoMounting) {
    builder.addFieldInt8(0, +canDoMounting, 0);
  }
  static addCanDoYawReset(builder, canDoYawReset) {
    builder.addFieldInt8(1, +canDoYawReset, 0);
  }
  static addCanDoUserHeightCalibration(builder, canDoUserHeightCalibration) {
    builder.addFieldInt8(2, +canDoUserHeightCalibration, 0);
  }
  static endServerGuards(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createServerGuards(builder, canDoMounting, canDoYawReset, canDoUserHeightCalibration) {
    _ServerGuards.startServerGuards(builder);
    _ServerGuards.addCanDoMounting(builder, canDoMounting);
    _ServerGuards.addCanDoYawReset(builder, canDoYawReset);
    _ServerGuards.addCanDoUserHeightCalibration(builder, canDoUserHeightCalibration);
    return _ServerGuards.endServerGuards(builder);
  }
  unpack() {
    return new ServerGuardsT(
      this.canDoMounting(),
      this.canDoYawReset(),
      this.canDoUserHeightCalibration()
    );
  }
  unpackTo(_o) {
    _o.canDoMounting = this.canDoMounting();
    _o.canDoYawReset = this.canDoYawReset();
    _o.canDoUserHeightCalibration = this.canDoUserHeightCalibration();
  }
};
var ServerGuardsT = class {
  constructor(canDoMounting = false, canDoYawReset = false, canDoUserHeightCalibration = false) {
    this.canDoMounting = canDoMounting;
    this.canDoYawReset = canDoYawReset;
    this.canDoUserHeightCalibration = canDoUserHeightCalibration;
  }
  canDoMounting;
  canDoYawReset;
  canDoUserHeightCalibration;
  pack(builder) {
    return ServerGuards.createServerGuards(
      builder,
      this.canDoMounting,
      this.canDoYawReset,
      this.canDoUserHeightCalibration
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/stay-aligned/stay-aligned-pose.ts
var flatbuffers14 = __toESM(require_js(), 1);
var StayAlignedPose = class _StayAlignedPose {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStayAlignedPose(bb, obj) {
    return (obj || new _StayAlignedPose()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStayAlignedPose(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers14.SIZE_PREFIX_LENGTH);
    return (obj || new _StayAlignedPose()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  upperLegAngleInDeg() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  lowerLegAngleInDeg() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  footAngleInDeg() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  static startStayAlignedPose(builder) {
    builder.startObject(3);
  }
  static addUpperLegAngleInDeg(builder, upperLegAngleInDeg) {
    builder.addFieldFloat32(0, upperLegAngleInDeg, 0);
  }
  static addLowerLegAngleInDeg(builder, lowerLegAngleInDeg) {
    builder.addFieldFloat32(1, lowerLegAngleInDeg, 0);
  }
  static addFootAngleInDeg(builder, footAngleInDeg) {
    builder.addFieldFloat32(2, footAngleInDeg, 0);
  }
  static endStayAlignedPose(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStayAlignedPose(builder, upperLegAngleInDeg, lowerLegAngleInDeg, footAngleInDeg) {
    _StayAlignedPose.startStayAlignedPose(builder);
    _StayAlignedPose.addUpperLegAngleInDeg(builder, upperLegAngleInDeg);
    _StayAlignedPose.addLowerLegAngleInDeg(builder, lowerLegAngleInDeg);
    _StayAlignedPose.addFootAngleInDeg(builder, footAngleInDeg);
    return _StayAlignedPose.endStayAlignedPose(builder);
  }
  unpack() {
    return new StayAlignedPoseT(
      this.upperLegAngleInDeg(),
      this.lowerLegAngleInDeg(),
      this.footAngleInDeg()
    );
  }
  unpackTo(_o) {
    _o.upperLegAngleInDeg = this.upperLegAngleInDeg();
    _o.lowerLegAngleInDeg = this.lowerLegAngleInDeg();
    _o.footAngleInDeg = this.footAngleInDeg();
  }
};
var StayAlignedPoseT = class {
  constructor(upperLegAngleInDeg = 0, lowerLegAngleInDeg = 0, footAngleInDeg = 0) {
    this.upperLegAngleInDeg = upperLegAngleInDeg;
    this.lowerLegAngleInDeg = lowerLegAngleInDeg;
    this.footAngleInDeg = footAngleInDeg;
  }
  upperLegAngleInDeg;
  lowerLegAngleInDeg;
  footAngleInDeg;
  pack(builder) {
    return StayAlignedPose.createStayAlignedPose(
      builder,
      this.upperLegAngleInDeg,
      this.lowerLegAngleInDeg,
      this.footAngleInDeg
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/data-feed-update.ts
var DataFeedUpdate = class _DataFeedUpdate {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsDataFeedUpdate(bb, obj) {
    return (obj || new _DataFeedUpdate()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsDataFeedUpdate(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers15.SIZE_PREFIX_LENGTH);
    return (obj || new _DataFeedUpdate()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  devices(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new DeviceData()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  devicesLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  syntheticTrackers(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? (obj || new TrackerData()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  syntheticTrackersLength() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  /**
   * This must represent a set, where there is no more than one bone for a `BodyPart`.
   */
  bones(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? (obj || new Bone()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  bonesLength() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  stayAlignedPose(obj) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? (obj || new StayAlignedPose()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  index() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0;
  }
  serverGuards(obj) {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? (obj || new ServerGuards()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startDataFeedUpdate(builder) {
    builder.startObject(6);
  }
  static addDevices(builder, devicesOffset) {
    builder.addFieldOffset(0, devicesOffset, 0);
  }
  static createDevicesVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startDevicesVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static addSyntheticTrackers(builder, syntheticTrackersOffset) {
    builder.addFieldOffset(1, syntheticTrackersOffset, 0);
  }
  static createSyntheticTrackersVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startSyntheticTrackersVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static addBones(builder, bonesOffset) {
    builder.addFieldOffset(2, bonesOffset, 0);
  }
  static createBonesVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startBonesVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static addStayAlignedPose(builder, stayAlignedPoseOffset) {
    builder.addFieldOffset(3, stayAlignedPoseOffset, 0);
  }
  static addIndex(builder, index) {
    builder.addFieldInt8(4, index, 0);
  }
  static addServerGuards(builder, serverGuardsOffset) {
    builder.addFieldOffset(5, serverGuardsOffset, 0);
  }
  static endDataFeedUpdate(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new DataFeedUpdateT(
      this.bb.createObjList(this.devices.bind(this), this.devicesLength()),
      this.bb.createObjList(this.syntheticTrackers.bind(this), this.syntheticTrackersLength()),
      this.bb.createObjList(this.bones.bind(this), this.bonesLength()),
      this.stayAlignedPose() !== null ? this.stayAlignedPose().unpack() : null,
      this.index(),
      this.serverGuards() !== null ? this.serverGuards().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.devices = this.bb.createObjList(this.devices.bind(this), this.devicesLength());
    _o.syntheticTrackers = this.bb.createObjList(this.syntheticTrackers.bind(this), this.syntheticTrackersLength());
    _o.bones = this.bb.createObjList(this.bones.bind(this), this.bonesLength());
    _o.stayAlignedPose = this.stayAlignedPose() !== null ? this.stayAlignedPose().unpack() : null;
    _o.index = this.index();
    _o.serverGuards = this.serverGuards() !== null ? this.serverGuards().unpack() : null;
  }
};
var DataFeedUpdateT = class {
  constructor(devices = [], syntheticTrackers = [], bones = [], stayAlignedPose = null, index = 0, serverGuards = null) {
    this.devices = devices;
    this.syntheticTrackers = syntheticTrackers;
    this.bones = bones;
    this.stayAlignedPose = stayAlignedPose;
    this.index = index;
    this.serverGuards = serverGuards;
  }
  devices;
  syntheticTrackers;
  bones;
  stayAlignedPose;
  index;
  serverGuards;
  pack(builder) {
    const devices = DataFeedUpdate.createDevicesVector(builder, builder.createObjectOffsetList(this.devices));
    const syntheticTrackers = DataFeedUpdate.createSyntheticTrackersVector(builder, builder.createObjectOffsetList(this.syntheticTrackers));
    const bones = DataFeedUpdate.createBonesVector(builder, builder.createObjectOffsetList(this.bones));
    const stayAlignedPose = this.stayAlignedPose !== null ? this.stayAlignedPose.pack(builder) : 0;
    const serverGuards = this.serverGuards !== null ? this.serverGuards.pack(builder) : 0;
    DataFeedUpdate.startDataFeedUpdate(builder);
    DataFeedUpdate.addDevices(builder, devices);
    DataFeedUpdate.addSyntheticTrackers(builder, syntheticTrackers);
    DataFeedUpdate.addBones(builder, bones);
    DataFeedUpdate.addStayAlignedPose(builder, stayAlignedPose);
    DataFeedUpdate.addIndex(builder, this.index);
    DataFeedUpdate.addServerGuards(builder, serverGuards);
    return DataFeedUpdate.endDataFeedUpdate(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/poll-data-feed.ts
var flatbuffers16 = __toESM(require_js(), 1);
var PollDataFeed = class _PollDataFeed {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsPollDataFeed(bb, obj) {
    return (obj || new _PollDataFeed()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsPollDataFeed(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers16.SIZE_PREFIX_LENGTH);
    return (obj || new _PollDataFeed()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  config(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new DataFeedConfig()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startPollDataFeed(builder) {
    builder.startObject(1);
  }
  static addConfig(builder, configOffset) {
    builder.addFieldOffset(0, configOffset, 0);
  }
  static endPollDataFeed(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createPollDataFeed(builder, configOffset) {
    _PollDataFeed.startPollDataFeed(builder);
    _PollDataFeed.addConfig(builder, configOffset);
    return _PollDataFeed.endPollDataFeed(builder);
  }
  unpack() {
    return new PollDataFeedT(
      this.config() !== null ? this.config().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.config = this.config() !== null ? this.config().unpack() : null;
  }
};
var PollDataFeedT = class {
  constructor(config = null) {
    this.config = config;
  }
  config;
  pack(builder) {
    const config = this.config !== null ? this.config.pack(builder) : 0;
    return PollDataFeed.createPollDataFeed(
      builder,
      config
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/start-data-feed.ts
var flatbuffers17 = __toESM(require_js(), 1);
var StartDataFeed = class _StartDataFeed {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStartDataFeed(bb, obj) {
    return (obj || new _StartDataFeed()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStartDataFeed(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers17.SIZE_PREFIX_LENGTH);
    return (obj || new _StartDataFeed()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  dataFeeds(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new DataFeedConfig()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  dataFeedsLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startStartDataFeed(builder) {
    builder.startObject(1);
  }
  static addDataFeeds(builder, dataFeedsOffset) {
    builder.addFieldOffset(0, dataFeedsOffset, 0);
  }
  static createDataFeedsVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startDataFeedsVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endStartDataFeed(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStartDataFeed(builder, dataFeedsOffset) {
    _StartDataFeed.startStartDataFeed(builder);
    _StartDataFeed.addDataFeeds(builder, dataFeedsOffset);
    return _StartDataFeed.endStartDataFeed(builder);
  }
  unpack() {
    return new StartDataFeedT(
      this.bb.createObjList(this.dataFeeds.bind(this), this.dataFeedsLength())
    );
  }
  unpackTo(_o) {
    _o.dataFeeds = this.bb.createObjList(this.dataFeeds.bind(this), this.dataFeedsLength());
  }
};
var StartDataFeedT = class {
  constructor(dataFeeds = []) {
    this.dataFeeds = dataFeeds;
  }
  dataFeeds;
  pack(builder) {
    const dataFeeds = StartDataFeed.createDataFeedsVector(builder, builder.createObjectOffsetList(this.dataFeeds));
    return StartDataFeed.createStartDataFeed(
      builder,
      dataFeeds
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/data-feed-message.ts
var DataFeedMessage = /* @__PURE__ */ ((DataFeedMessage2) => {
  DataFeedMessage2[DataFeedMessage2["NONE"] = 0] = "NONE";
  DataFeedMessage2[DataFeedMessage2["PollDataFeed"] = 1] = "PollDataFeed";
  DataFeedMessage2[DataFeedMessage2["StartDataFeed"] = 2] = "StartDataFeed";
  DataFeedMessage2[DataFeedMessage2["DataFeedUpdate"] = 3] = "DataFeedUpdate";
  DataFeedMessage2[DataFeedMessage2["DataFeedConfig"] = 4] = "DataFeedConfig";
  return DataFeedMessage2;
})(DataFeedMessage || {});
function unionToDataFeedMessage(type, accessor) {
  switch (DataFeedMessage[type]) {
    case "NONE":
      return null;
    case "PollDataFeed":
      return accessor(new PollDataFeed());
    case "StartDataFeed":
      return accessor(new StartDataFeed());
    case "DataFeedUpdate":
      return accessor(new DataFeedUpdate());
    case "DataFeedConfig":
      return accessor(new DataFeedConfig());
    default:
      return null;
  }
}

// vendor/solarxr-protocol/src/solarxr-protocol/data-feed/data-feed-message-header.ts
var DataFeedMessageHeader = class _DataFeedMessageHeader {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsDataFeedMessageHeader(bb, obj) {
    return (obj || new _DataFeedMessageHeader()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsDataFeedMessageHeader(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers18.SIZE_PREFIX_LENGTH);
    return (obj || new _DataFeedMessageHeader()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  messageType() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  message(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__union(obj, this.bb_pos + offset) : null;
  }
  static startDataFeedMessageHeader(builder) {
    builder.startObject(2);
  }
  static addMessageType(builder, messageType) {
    builder.addFieldInt8(0, messageType, 0 /* NONE */);
  }
  static addMessage(builder, messageOffset) {
    builder.addFieldOffset(1, messageOffset, 0);
  }
  static endDataFeedMessageHeader(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createDataFeedMessageHeader(builder, messageType, messageOffset) {
    _DataFeedMessageHeader.startDataFeedMessageHeader(builder);
    _DataFeedMessageHeader.addMessageType(builder, messageType);
    _DataFeedMessageHeader.addMessage(builder, messageOffset);
    return _DataFeedMessageHeader.endDataFeedMessageHeader(builder);
  }
  unpack() {
    return new DataFeedMessageHeaderT(
      this.messageType(),
      (() => {
        const temp = unionToDataFeedMessage(this.messageType(), this.message.bind(this));
        if (temp === null) {
          return null;
        }
        return temp.unpack();
      })()
    );
  }
  unpackTo(_o) {
    _o.messageType = this.messageType();
    _o.message = (() => {
      const temp = unionToDataFeedMessage(this.messageType(), this.message.bind(this));
      if (temp === null) {
        return null;
      }
      return temp.unpack();
    })();
  }
};
var DataFeedMessageHeaderT = class {
  constructor(messageType = 0 /* NONE */, message = null) {
    this.messageType = messageType;
    this.message = message;
  }
  messageType;
  message;
  pack(builder) {
    const message = builder.createObjectOffset(this.message);
    return DataFeedMessageHeader.createDataFeedMessageHeader(
      builder,
      this.messageType,
      message
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/pub-sub/pub-sub-header.ts
var flatbuffers28 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/pub-sub/message.ts
var flatbuffers24 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/bytes.ts
var flatbuffers19 = __toESM(require_js(), 1);
var Bytes = class _Bytes {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsBytes(bb, obj) {
    return (obj || new _Bytes()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsBytes(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers19.SIZE_PREFIX_LENGTH);
    return (obj || new _Bytes()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  b(index) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb.__vector(this.bb_pos + offset) + index) : 0;
  }
  bLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  bArray() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? new Uint8Array(this.bb.bytes().buffer, this.bb.bytes().byteOffset + this.bb.__vector(this.bb_pos + offset), this.bb.__vector_len(this.bb_pos + offset)) : null;
  }
  static startBytes(builder) {
    builder.startObject(1);
  }
  static addB(builder, bOffset) {
    builder.addFieldOffset(0, bOffset, 0);
  }
  static createBVector(builder, data) {
    builder.startVector(1, data.length, 1);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addInt8(data[i]);
    }
    return builder.endVector();
  }
  static startBVector(builder, numElems) {
    builder.startVector(1, numElems, 1);
  }
  static endBytes(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createBytes(builder, bOffset) {
    _Bytes.startBytes(builder);
    _Bytes.addB(builder, bOffset);
    return _Bytes.endBytes(builder);
  }
  unpack() {
    return new BytesT(
      this.bb.createScalarList(this.b.bind(this), this.bLength())
    );
  }
  unpackTo(_o) {
    _o.b = this.bb.createScalarList(this.b.bind(this), this.bLength());
  }
};
var BytesT = class {
  constructor(b = []) {
    this.b = b;
  }
  b;
  pack(builder) {
    const b = Bytes.createBVector(builder, this.b);
    return Bytes.createBytes(
      builder,
      b
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/string-table.ts
var flatbuffers20 = __toESM(require_js(), 1);
var StringTable = class _StringTable {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStringTable(bb, obj) {
    return (obj || new _StringTable()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStringTable(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers20.SIZE_PREFIX_LENGTH);
    return (obj || new _StringTable()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  s(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startStringTable(builder) {
    builder.startObject(1);
  }
  static addS(builder, sOffset) {
    builder.addFieldOffset(0, sOffset, 0);
  }
  static endStringTable(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStringTable(builder, sOffset) {
    _StringTable.startStringTable(builder);
    _StringTable.addS(builder, sOffset);
    return _StringTable.endStringTable(builder);
  }
  unpack() {
    return new StringTableT(
      this.s()
    );
  }
  unpackTo(_o) {
    _o.s = this.s();
  }
};
var StringTableT = class {
  constructor(s = null) {
    this.s = s;
  }
  s;
  pack(builder) {
    const s = this.s !== null ? builder.createString(this.s) : 0;
    return StringTable.createStringTable(
      builder,
      s
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/pub-sub/key-values.ts
var flatbuffers21 = __toESM(require_js(), 1);
var KeyValues = class _KeyValues {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsKeyValues(bb, obj) {
    return (obj || new _KeyValues()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsKeyValues(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers21.SIZE_PREFIX_LENGTH);
    return (obj || new _KeyValues()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  keys(index, optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb.__vector(this.bb_pos + offset) + index * 4, optionalEncoding) : null;
  }
  keysLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  values(index, optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__string(this.bb.__vector(this.bb_pos + offset) + index * 4, optionalEncoding) : null;
  }
  valuesLength() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startKeyValues(builder) {
    builder.startObject(2);
  }
  static addKeys(builder, keysOffset) {
    builder.addFieldOffset(0, keysOffset, 0);
  }
  static createKeysVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startKeysVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static addValues(builder, valuesOffset) {
    builder.addFieldOffset(1, valuesOffset, 0);
  }
  static createValuesVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startValuesVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endKeyValues(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createKeyValues(builder, keysOffset, valuesOffset) {
    _KeyValues.startKeyValues(builder);
    _KeyValues.addKeys(builder, keysOffset);
    _KeyValues.addValues(builder, valuesOffset);
    return _KeyValues.endKeyValues(builder);
  }
  unpack() {
    return new KeyValuesT(
      this.bb.createScalarList(this.keys.bind(this), this.keysLength()),
      this.bb.createScalarList(this.values.bind(this), this.valuesLength())
    );
  }
  unpackTo(_o) {
    _o.keys = this.bb.createScalarList(this.keys.bind(this), this.keysLength());
    _o.values = this.bb.createScalarList(this.values.bind(this), this.valuesLength());
  }
};
var KeyValuesT = class {
  constructor(keys = [], values = []) {
    this.keys = keys;
    this.values = values;
  }
  keys;
  values;
  pack(builder) {
    const keys = KeyValues.createKeysVector(builder, builder.createObjectOffsetList(this.keys));
    const values = KeyValues.createValuesVector(builder, builder.createObjectOffsetList(this.values));
    return KeyValues.createKeyValues(
      builder,
      keys,
      values
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/pub-sub/payload.ts
var Payload = /* @__PURE__ */ ((Payload2) => {
  Payload2[Payload2["NONE"] = 0] = "NONE";
  Payload2[Payload2["solarxr_protocol_datatypes_StringTable"] = 1] = "solarxr_protocol_datatypes_StringTable";
  Payload2[Payload2["solarxr_protocol_datatypes_Bytes"] = 2] = "solarxr_protocol_datatypes_Bytes";
  Payload2[Payload2["KeyValues"] = 3] = "KeyValues";
  return Payload2;
})(Payload || {});
function unionToPayload(type, accessor) {
  switch (Payload[type]) {
    case "NONE":
      return null;
    case "solarxr_protocol_datatypes_StringTable":
      return accessor(new StringTable());
    case "solarxr_protocol_datatypes_Bytes":
      return accessor(new Bytes());
    case "KeyValues":
      return accessor(new KeyValues());
    default:
      return null;
  }
}

// vendor/solarxr-protocol/src/solarxr-protocol/pub-sub/topic-handle.ts
var flatbuffers22 = __toESM(require_js(), 1);
var TopicHandle = class _TopicHandle {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTopicHandle(bb, obj) {
    return (obj || new _TopicHandle()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTopicHandle(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers22.SIZE_PREFIX_LENGTH);
    return (obj || new _TopicHandle()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  id() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint16(this.bb_pos + offset) : 0;
  }
  static startTopicHandle(builder) {
    builder.startObject(1);
  }
  static addId(builder, id) {
    builder.addFieldInt16(0, id, 0);
  }
  static endTopicHandle(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTopicHandle(builder, id) {
    _TopicHandle.startTopicHandle(builder);
    _TopicHandle.addId(builder, id);
    return _TopicHandle.endTopicHandle(builder);
  }
  unpack() {
    return new TopicHandleT(
      this.id()
    );
  }
  unpackTo(_o) {
    _o.id = this.id();
  }
};
var TopicHandleT = class {
  constructor(id = 0) {
    this.id = id;
  }
  id;
  pack(builder) {
    return TopicHandle.createTopicHandle(
      builder,
      this.id
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/pub-sub/topic-id.ts
var flatbuffers23 = __toESM(require_js(), 1);
var TopicId = class _TopicId {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTopicId(bb, obj) {
    return (obj || new _TopicId()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTopicId(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers23.SIZE_PREFIX_LENGTH);
    return (obj || new _TopicId()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  organization(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  appName(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  topic(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startTopicId(builder) {
    builder.startObject(3);
  }
  static addOrganization(builder, organizationOffset) {
    builder.addFieldOffset(0, organizationOffset, 0);
  }
  static addAppName(builder, appNameOffset) {
    builder.addFieldOffset(1, appNameOffset, 0);
  }
  static addTopic(builder, topicOffset) {
    builder.addFieldOffset(2, topicOffset, 0);
  }
  static endTopicId(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTopicId(builder, organizationOffset, appNameOffset, topicOffset) {
    _TopicId.startTopicId(builder);
    _TopicId.addOrganization(builder, organizationOffset);
    _TopicId.addAppName(builder, appNameOffset);
    _TopicId.addTopic(builder, topicOffset);
    return _TopicId.endTopicId(builder);
  }
  unpack() {
    return new TopicIdT(
      this.organization(),
      this.appName(),
      this.topic()
    );
  }
  unpackTo(_o) {
    _o.organization = this.organization();
    _o.appName = this.appName();
    _o.topic = this.topic();
  }
};
var TopicIdT = class {
  constructor(organization = null, appName = null, topic = null) {
    this.organization = organization;
    this.appName = appName;
    this.topic = topic;
  }
  organization;
  appName;
  topic;
  pack(builder) {
    const organization = this.organization !== null ? builder.createString(this.organization) : 0;
    const appName = this.appName !== null ? builder.createString(this.appName) : 0;
    const topic = this.topic !== null ? builder.createString(this.topic) : 0;
    return TopicId.createTopicId(
      builder,
      organization,
      appName,
      topic
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/pub-sub/topic.ts
var Topic = /* @__PURE__ */ ((Topic2) => {
  Topic2[Topic2["NONE"] = 0] = "NONE";
  Topic2[Topic2["TopicHandle"] = 1] = "TopicHandle";
  Topic2[Topic2["TopicId"] = 2] = "TopicId";
  return Topic2;
})(Topic || {});
function unionToTopic(type, accessor) {
  switch (Topic[type]) {
    case "NONE":
      return null;
    case "TopicHandle":
      return accessor(new TopicHandle());
    case "TopicId":
      return accessor(new TopicId());
    default:
      return null;
  }
}

// vendor/solarxr-protocol/src/solarxr-protocol/pub-sub/message.ts
var Message = class _Message {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsMessage(bb, obj) {
    return (obj || new _Message()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsMessage(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers24.SIZE_PREFIX_LENGTH);
    return (obj || new _Message()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  topicType() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  topic(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__union(obj, this.bb_pos + offset) : null;
  }
  payloadType() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  payload(obj) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.__union(obj, this.bb_pos + offset) : null;
  }
  static startMessage(builder) {
    builder.startObject(4);
  }
  static addTopicType(builder, topicType) {
    builder.addFieldInt8(0, topicType, 0 /* NONE */);
  }
  static addTopic(builder, topicOffset) {
    builder.addFieldOffset(1, topicOffset, 0);
  }
  static addPayloadType(builder, payloadType) {
    builder.addFieldInt8(2, payloadType, 0 /* NONE */);
  }
  static addPayload(builder, payloadOffset) {
    builder.addFieldOffset(3, payloadOffset, 0);
  }
  static endMessage(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createMessage(builder, topicType, topicOffset, payloadType, payloadOffset) {
    _Message.startMessage(builder);
    _Message.addTopicType(builder, topicType);
    _Message.addTopic(builder, topicOffset);
    _Message.addPayloadType(builder, payloadType);
    _Message.addPayload(builder, payloadOffset);
    return _Message.endMessage(builder);
  }
  unpack() {
    return new MessageT(
      this.topicType(),
      (() => {
        const temp = unionToTopic(this.topicType(), this.topic.bind(this));
        if (temp === null) {
          return null;
        }
        return temp.unpack();
      })(),
      this.payloadType(),
      (() => {
        const temp = unionToPayload(this.payloadType(), this.payload.bind(this));
        if (temp === null) {
          return null;
        }
        return temp.unpack();
      })()
    );
  }
  unpackTo(_o) {
    _o.topicType = this.topicType();
    _o.topic = (() => {
      const temp = unionToTopic(this.topicType(), this.topic.bind(this));
      if (temp === null) {
        return null;
      }
      return temp.unpack();
    })();
    _o.payloadType = this.payloadType();
    _o.payload = (() => {
      const temp = unionToPayload(this.payloadType(), this.payload.bind(this));
      if (temp === null) {
        return null;
      }
      return temp.unpack();
    })();
  }
};
var MessageT = class {
  constructor(topicType = 0 /* NONE */, topic = null, payloadType = 0 /* NONE */, payload = null) {
    this.topicType = topicType;
    this.topic = topic;
    this.payloadType = payloadType;
    this.payload = payload;
  }
  topicType;
  topic;
  payloadType;
  payload;
  pack(builder) {
    const topic = builder.createObjectOffset(this.topic);
    const payload = builder.createObjectOffset(this.payload);
    return Message.createMessage(
      builder,
      this.topicType,
      topic,
      this.payloadType,
      payload
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/pub-sub/subscription-request.ts
var flatbuffers25 = __toESM(require_js(), 1);
var SubscriptionRequest = class _SubscriptionRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSubscriptionRequest(bb, obj) {
    return (obj || new _SubscriptionRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSubscriptionRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers25.SIZE_PREFIX_LENGTH);
    return (obj || new _SubscriptionRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  topicType() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  topic(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__union(obj, this.bb_pos + offset) : null;
  }
  static startSubscriptionRequest(builder) {
    builder.startObject(2);
  }
  static addTopicType(builder, topicType) {
    builder.addFieldInt8(0, topicType, 0 /* NONE */);
  }
  static addTopic(builder, topicOffset) {
    builder.addFieldOffset(1, topicOffset, 0);
  }
  static endSubscriptionRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSubscriptionRequest(builder, topicType, topicOffset) {
    _SubscriptionRequest.startSubscriptionRequest(builder);
    _SubscriptionRequest.addTopicType(builder, topicType);
    _SubscriptionRequest.addTopic(builder, topicOffset);
    return _SubscriptionRequest.endSubscriptionRequest(builder);
  }
  unpack() {
    return new SubscriptionRequestT(
      this.topicType(),
      (() => {
        const temp = unionToTopic(this.topicType(), this.topic.bind(this));
        if (temp === null) {
          return null;
        }
        return temp.unpack();
      })()
    );
  }
  unpackTo(_o) {
    _o.topicType = this.topicType();
    _o.topic = (() => {
      const temp = unionToTopic(this.topicType(), this.topic.bind(this));
      if (temp === null) {
        return null;
      }
      return temp.unpack();
    })();
  }
};
var SubscriptionRequestT = class {
  constructor(topicType = 0 /* NONE */, topic = null) {
    this.topicType = topicType;
    this.topic = topic;
  }
  topicType;
  topic;
  pack(builder) {
    const topic = builder.createObjectOffset(this.topic);
    return SubscriptionRequest.createSubscriptionRequest(
      builder,
      this.topicType,
      topic
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/pub-sub/topic-handle-request.ts
var flatbuffers26 = __toESM(require_js(), 1);
var TopicHandleRequest = class _TopicHandleRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTopicHandleRequest(bb, obj) {
    return (obj || new _TopicHandleRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTopicHandleRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers26.SIZE_PREFIX_LENGTH);
    return (obj || new _TopicHandleRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  id(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TopicId()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startTopicHandleRequest(builder) {
    builder.startObject(1);
  }
  static addId(builder, idOffset) {
    builder.addFieldOffset(0, idOffset, 0);
  }
  static endTopicHandleRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTopicHandleRequest(builder, idOffset) {
    _TopicHandleRequest.startTopicHandleRequest(builder);
    _TopicHandleRequest.addId(builder, idOffset);
    return _TopicHandleRequest.endTopicHandleRequest(builder);
  }
  unpack() {
    return new TopicHandleRequestT(
      this.id() !== null ? this.id().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.id = this.id() !== null ? this.id().unpack() : null;
  }
};
var TopicHandleRequestT = class {
  constructor(id = null) {
    this.id = id;
  }
  id;
  pack(builder) {
    const id = this.id !== null ? this.id.pack(builder) : 0;
    return TopicHandleRequest.createTopicHandleRequest(
      builder,
      id
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/pub-sub/topic-mapping.ts
var flatbuffers27 = __toESM(require_js(), 1);
var TopicMapping = class _TopicMapping {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTopicMapping(bb, obj) {
    return (obj || new _TopicMapping()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTopicMapping(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers27.SIZE_PREFIX_LENGTH);
    return (obj || new _TopicMapping()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  id(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TopicId()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  handle(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? (obj || new TopicHandle()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startTopicMapping(builder) {
    builder.startObject(2);
  }
  static addId(builder, idOffset) {
    builder.addFieldOffset(0, idOffset, 0);
  }
  static addHandle(builder, handleOffset) {
    builder.addFieldOffset(1, handleOffset, 0);
  }
  static endTopicMapping(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new TopicMappingT(
      this.id() !== null ? this.id().unpack() : null,
      this.handle() !== null ? this.handle().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.id = this.id() !== null ? this.id().unpack() : null;
    _o.handle = this.handle() !== null ? this.handle().unpack() : null;
  }
};
var TopicMappingT = class {
  constructor(id = null, handle = null) {
    this.id = id;
    this.handle = handle;
  }
  id;
  handle;
  pack(builder) {
    const id = this.id !== null ? this.id.pack(builder) : 0;
    const handle = this.handle !== null ? this.handle.pack(builder) : 0;
    TopicMapping.startTopicMapping(builder);
    TopicMapping.addId(builder, id);
    TopicMapping.addHandle(builder, handle);
    return TopicMapping.endTopicMapping(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/pub-sub/pub-sub-union.ts
var PubSubUnion = /* @__PURE__ */ ((PubSubUnion2) => {
  PubSubUnion2[PubSubUnion2["NONE"] = 0] = "NONE";
  PubSubUnion2[PubSubUnion2["Message"] = 1] = "Message";
  PubSubUnion2[PubSubUnion2["SubscriptionRequest"] = 2] = "SubscriptionRequest";
  PubSubUnion2[PubSubUnion2["TopicHandleRequest"] = 3] = "TopicHandleRequest";
  PubSubUnion2[PubSubUnion2["TopicMapping"] = 4] = "TopicMapping";
  return PubSubUnion2;
})(PubSubUnion || {});
function unionToPubSubUnion(type, accessor) {
  switch (PubSubUnion[type]) {
    case "NONE":
      return null;
    case "Message":
      return accessor(new Message());
    case "SubscriptionRequest":
      return accessor(new SubscriptionRequest());
    case "TopicHandleRequest":
      return accessor(new TopicHandleRequest());
    case "TopicMapping":
      return accessor(new TopicMapping());
    default:
      return null;
  }
}

// vendor/solarxr-protocol/src/solarxr-protocol/pub-sub/pub-sub-header.ts
var PubSubHeader = class _PubSubHeader {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsPubSubHeader(bb, obj) {
    return (obj || new _PubSubHeader()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsPubSubHeader(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers28.SIZE_PREFIX_LENGTH);
    return (obj || new _PubSubHeader()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  uType() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  u(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__union(obj, this.bb_pos + offset) : null;
  }
  static startPubSubHeader(builder) {
    builder.startObject(2);
  }
  static addUType(builder, uType) {
    builder.addFieldInt8(0, uType, 0 /* NONE */);
  }
  static addU(builder, uOffset) {
    builder.addFieldOffset(1, uOffset, 0);
  }
  static endPubSubHeader(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createPubSubHeader(builder, uType, uOffset) {
    _PubSubHeader.startPubSubHeader(builder);
    _PubSubHeader.addUType(builder, uType);
    _PubSubHeader.addU(builder, uOffset);
    return _PubSubHeader.endPubSubHeader(builder);
  }
  unpack() {
    return new PubSubHeaderT(
      this.uType(),
      (() => {
        const temp = unionToPubSubUnion(this.uType(), this.u.bind(this));
        if (temp === null) {
          return null;
        }
        return temp.unpack();
      })()
    );
  }
  unpackTo(_o) {
    _o.uType = this.uType();
    _o.u = (() => {
      const temp = unionToPubSubUnion(this.uType(), this.u.bind(this));
      if (temp === null) {
        return null;
      }
      return temp.unpack();
    })();
  }
};
var PubSubHeaderT = class {
  constructor(uType = 0 /* NONE */, u = null) {
    this.uType = uType;
    this.u = u;
  }
  uType;
  u;
  pack(builder) {
    const u = builder.createObjectOffset(this.u);
    return PubSubHeader.createPubSubHeader(
      builder,
      this.uType,
      u
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/rpc-message-header.ts
var flatbuffers160 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/transaction-id.ts
var TransactionId = class {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  /**
   * This is expected to overflow, networking logic should handle this case.
   */
  id() {
    return this.bb.readUint32(this.bb_pos);
  }
  static sizeOf() {
    return 4;
  }
  static createTransactionId(builder, id) {
    builder.prep(4, 4);
    builder.writeInt32(id);
    return builder.offset();
  }
  unpack() {
    return new TransactionIdT(
      this.id()
    );
  }
  unpackTo(_o) {
    _o.id = this.id();
  }
};
var TransactionIdT = class {
  constructor(id = 0) {
    this.id = id;
  }
  id;
  pack(builder) {
    return TransactionId.createTransactionId(
      builder,
      this.id
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/add-unknown-device-request.ts
var flatbuffers29 = __toESM(require_js(), 1);
var AddUnknownDeviceRequest = class _AddUnknownDeviceRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsAddUnknownDeviceRequest(bb, obj) {
    return (obj || new _AddUnknownDeviceRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsAddUnknownDeviceRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers29.SIZE_PREFIX_LENGTH);
    return (obj || new _AddUnknownDeviceRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  macAddress(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startAddUnknownDeviceRequest(builder) {
    builder.startObject(1);
  }
  static addMacAddress(builder, macAddressOffset) {
    builder.addFieldOffset(0, macAddressOffset, 0);
  }
  static endAddUnknownDeviceRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createAddUnknownDeviceRequest(builder, macAddressOffset) {
    _AddUnknownDeviceRequest.startAddUnknownDeviceRequest(builder);
    _AddUnknownDeviceRequest.addMacAddress(builder, macAddressOffset);
    return _AddUnknownDeviceRequest.endAddUnknownDeviceRequest(builder);
  }
  unpack() {
    return new AddUnknownDeviceRequestT(
      this.macAddress()
    );
  }
  unpackTo(_o) {
    _o.macAddress = this.macAddress();
  }
};
var AddUnknownDeviceRequestT = class {
  constructor(macAddress = null) {
    this.macAddress = macAddress;
  }
  macAddress;
  pack(builder) {
    const macAddress = this.macAddress !== null ? builder.createString(this.macAddress) : 0;
    return AddUnknownDeviceRequest.createAddUnknownDeviceRequest(
      builder,
      macAddress
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/assign-tracker-request.ts
var flatbuffers30 = __toESM(require_js(), 1);
var AssignTrackerRequest = class _AssignTrackerRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsAssignTrackerRequest(bb, obj) {
    return (obj || new _AssignTrackerRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsAssignTrackerRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers30.SIZE_PREFIX_LENGTH);
    return (obj || new _AssignTrackerRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackerId(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerId()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  bodyPosition() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  mountingOrientation(obj) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? (obj || new Quat()).__init(this.bb_pos + offset, this.bb) : null;
  }
  displayName(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  allowDriftCompensation() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startAssignTrackerRequest(builder) {
    builder.startObject(5);
  }
  static addTrackerId(builder, trackerIdOffset) {
    builder.addFieldOffset(0, trackerIdOffset, 0);
  }
  static addBodyPosition(builder, bodyPosition) {
    builder.addFieldInt8(1, bodyPosition, 0 /* NONE */);
  }
  static addMountingOrientation(builder, mountingOrientationOffset) {
    builder.addFieldStruct(2, mountingOrientationOffset, 0);
  }
  static addDisplayName(builder, displayNameOffset) {
    builder.addFieldOffset(3, displayNameOffset, 0);
  }
  static addAllowDriftCompensation(builder, allowDriftCompensation) {
    builder.addFieldInt8(4, +allowDriftCompensation, 0);
  }
  static endAssignTrackerRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new AssignTrackerRequestT(
      this.trackerId() !== null ? this.trackerId().unpack() : null,
      this.bodyPosition(),
      this.mountingOrientation() !== null ? this.mountingOrientation().unpack() : null,
      this.displayName(),
      this.allowDriftCompensation()
    );
  }
  unpackTo(_o) {
    _o.trackerId = this.trackerId() !== null ? this.trackerId().unpack() : null;
    _o.bodyPosition = this.bodyPosition();
    _o.mountingOrientation = this.mountingOrientation() !== null ? this.mountingOrientation().unpack() : null;
    _o.displayName = this.displayName();
    _o.allowDriftCompensation = this.allowDriftCompensation();
  }
};
var AssignTrackerRequestT = class {
  constructor(trackerId = null, bodyPosition = 0 /* NONE */, mountingOrientation = null, displayName = null, allowDriftCompensation = false) {
    this.trackerId = trackerId;
    this.bodyPosition = bodyPosition;
    this.mountingOrientation = mountingOrientation;
    this.displayName = displayName;
    this.allowDriftCompensation = allowDriftCompensation;
  }
  trackerId;
  bodyPosition;
  mountingOrientation;
  displayName;
  allowDriftCompensation;
  pack(builder) {
    const trackerId = this.trackerId !== null ? this.trackerId.pack(builder) : 0;
    const displayName = this.displayName !== null ? builder.createString(this.displayName) : 0;
    AssignTrackerRequest.startAssignTrackerRequest(builder);
    AssignTrackerRequest.addTrackerId(builder, trackerId);
    AssignTrackerRequest.addBodyPosition(builder, this.bodyPosition);
    AssignTrackerRequest.addMountingOrientation(builder, this.mountingOrientation !== null ? this.mountingOrientation.pack(builder) : 0);
    AssignTrackerRequest.addDisplayName(builder, displayName);
    AssignTrackerRequest.addAllowDriftCompensation(builder, this.allowDriftCompensation);
    return AssignTrackerRequest.endAssignTrackerRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/auto-bone-apply-request.ts
var flatbuffers31 = __toESM(require_js(), 1);
var AutoBoneApplyRequest = class _AutoBoneApplyRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsAutoBoneApplyRequest(bb, obj) {
    return (obj || new _AutoBoneApplyRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsAutoBoneApplyRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers31.SIZE_PREFIX_LENGTH);
    return (obj || new _AutoBoneApplyRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startAutoBoneApplyRequest(builder) {
    builder.startObject(0);
  }
  static endAutoBoneApplyRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createAutoBoneApplyRequest(builder) {
    _AutoBoneApplyRequest.startAutoBoneApplyRequest(builder);
    return _AutoBoneApplyRequest.endAutoBoneApplyRequest(builder);
  }
  unpack() {
    return new AutoBoneApplyRequestT();
  }
  unpackTo(_o) {
  }
};
var AutoBoneApplyRequestT = class {
  constructor() {
  }
  pack(builder) {
    return AutoBoneApplyRequest.createAutoBoneApplyRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/auto-bone-cancel-recording-request.ts
var flatbuffers32 = __toESM(require_js(), 1);
var AutoBoneCancelRecordingRequest = class _AutoBoneCancelRecordingRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsAutoBoneCancelRecordingRequest(bb, obj) {
    return (obj || new _AutoBoneCancelRecordingRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsAutoBoneCancelRecordingRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers32.SIZE_PREFIX_LENGTH);
    return (obj || new _AutoBoneCancelRecordingRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startAutoBoneCancelRecordingRequest(builder) {
    builder.startObject(0);
  }
  static endAutoBoneCancelRecordingRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createAutoBoneCancelRecordingRequest(builder) {
    _AutoBoneCancelRecordingRequest.startAutoBoneCancelRecordingRequest(builder);
    return _AutoBoneCancelRecordingRequest.endAutoBoneCancelRecordingRequest(builder);
  }
  unpack() {
    return new AutoBoneCancelRecordingRequestT();
  }
  unpackTo(_o) {
  }
};
var AutoBoneCancelRecordingRequestT = class {
  constructor() {
  }
  pack(builder) {
    return AutoBoneCancelRecordingRequest.createAutoBoneCancelRecordingRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/auto-bone-epoch-response.ts
var flatbuffers34 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/skeleton-part.ts
var flatbuffers33 = __toESM(require_js(), 1);
var SkeletonPart = class _SkeletonPart {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSkeletonPart(bb, obj) {
    return (obj || new _SkeletonPart()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSkeletonPart(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers33.SIZE_PREFIX_LENGTH);
    return (obj || new _SkeletonPart()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  bone() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  value() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  static startSkeletonPart(builder) {
    builder.startObject(2);
  }
  static addBone(builder, bone) {
    builder.addFieldInt8(0, bone, 0 /* NONE */);
  }
  static addValue(builder, value) {
    builder.addFieldFloat32(1, value, 0);
  }
  static endSkeletonPart(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSkeletonPart(builder, bone, value) {
    _SkeletonPart.startSkeletonPart(builder);
    _SkeletonPart.addBone(builder, bone);
    _SkeletonPart.addValue(builder, value);
    return _SkeletonPart.endSkeletonPart(builder);
  }
  unpack() {
    return new SkeletonPartT(
      this.bone(),
      this.value()
    );
  }
  unpackTo(_o) {
    _o.bone = this.bone();
    _o.value = this.value();
  }
};
var SkeletonPartT = class {
  constructor(bone = 0 /* NONE */, value = 0) {
    this.bone = bone;
    this.value = value;
  }
  bone;
  value;
  pack(builder) {
    return SkeletonPart.createSkeletonPart(
      builder,
      this.bone,
      this.value
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/auto-bone-epoch-response.ts
var AutoBoneEpochResponse = class _AutoBoneEpochResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsAutoBoneEpochResponse(bb, obj) {
    return (obj || new _AutoBoneEpochResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsAutoBoneEpochResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers34.SIZE_PREFIX_LENGTH);
    return (obj || new _AutoBoneEpochResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  currentEpoch() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint32(this.bb_pos + offset) : 0;
  }
  totalEpochs() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readUint32(this.bb_pos + offset) : 0;
  }
  /**
   * The current error value. This can be any positive number, where lower is better.
   */
  epochError() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  /**
   * A list of the current estimated body proportions.
   */
  adjustedSkeletonParts(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? (obj || new SkeletonPart()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  adjustedSkeletonPartsLength() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startAutoBoneEpochResponse(builder) {
    builder.startObject(4);
  }
  static addCurrentEpoch(builder, currentEpoch) {
    builder.addFieldInt32(0, currentEpoch, 0);
  }
  static addTotalEpochs(builder, totalEpochs) {
    builder.addFieldInt32(1, totalEpochs, 0);
  }
  static addEpochError(builder, epochError) {
    builder.addFieldFloat32(2, epochError, 0);
  }
  static addAdjustedSkeletonParts(builder, adjustedSkeletonPartsOffset) {
    builder.addFieldOffset(3, adjustedSkeletonPartsOffset, 0);
  }
  static createAdjustedSkeletonPartsVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startAdjustedSkeletonPartsVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endAutoBoneEpochResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createAutoBoneEpochResponse(builder, currentEpoch, totalEpochs, epochError, adjustedSkeletonPartsOffset) {
    _AutoBoneEpochResponse.startAutoBoneEpochResponse(builder);
    _AutoBoneEpochResponse.addCurrentEpoch(builder, currentEpoch);
    _AutoBoneEpochResponse.addTotalEpochs(builder, totalEpochs);
    _AutoBoneEpochResponse.addEpochError(builder, epochError);
    _AutoBoneEpochResponse.addAdjustedSkeletonParts(builder, adjustedSkeletonPartsOffset);
    return _AutoBoneEpochResponse.endAutoBoneEpochResponse(builder);
  }
  unpack() {
    return new AutoBoneEpochResponseT(
      this.currentEpoch(),
      this.totalEpochs(),
      this.epochError(),
      this.bb.createObjList(this.adjustedSkeletonParts.bind(this), this.adjustedSkeletonPartsLength())
    );
  }
  unpackTo(_o) {
    _o.currentEpoch = this.currentEpoch();
    _o.totalEpochs = this.totalEpochs();
    _o.epochError = this.epochError();
    _o.adjustedSkeletonParts = this.bb.createObjList(this.adjustedSkeletonParts.bind(this), this.adjustedSkeletonPartsLength());
  }
};
var AutoBoneEpochResponseT = class {
  constructor(currentEpoch = 0, totalEpochs = 0, epochError = 0, adjustedSkeletonParts = []) {
    this.currentEpoch = currentEpoch;
    this.totalEpochs = totalEpochs;
    this.epochError = epochError;
    this.adjustedSkeletonParts = adjustedSkeletonParts;
  }
  currentEpoch;
  totalEpochs;
  epochError;
  adjustedSkeletonParts;
  pack(builder) {
    const adjustedSkeletonParts = AutoBoneEpochResponse.createAdjustedSkeletonPartsVector(builder, builder.createObjectOffsetList(this.adjustedSkeletonParts));
    return AutoBoneEpochResponse.createAutoBoneEpochResponse(
      builder,
      this.currentEpoch,
      this.totalEpochs,
      this.epochError,
      adjustedSkeletonParts
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/auto-bone-process-request.ts
var flatbuffers35 = __toESM(require_js(), 1);
var AutoBoneProcessRequest = class _AutoBoneProcessRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsAutoBoneProcessRequest(bb, obj) {
    return (obj || new _AutoBoneProcessRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsAutoBoneProcessRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers35.SIZE_PREFIX_LENGTH);
    return (obj || new _AutoBoneProcessRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  processType() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  static startAutoBoneProcessRequest(builder) {
    builder.startObject(1);
  }
  static addProcessType(builder, processType) {
    builder.addFieldInt8(0, processType, 0 /* NONE */);
  }
  static endAutoBoneProcessRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createAutoBoneProcessRequest(builder, processType) {
    _AutoBoneProcessRequest.startAutoBoneProcessRequest(builder);
    _AutoBoneProcessRequest.addProcessType(builder, processType);
    return _AutoBoneProcessRequest.endAutoBoneProcessRequest(builder);
  }
  unpack() {
    return new AutoBoneProcessRequestT(
      this.processType()
    );
  }
  unpackTo(_o) {
    _o.processType = this.processType();
  }
};
var AutoBoneProcessRequestT = class {
  constructor(processType = 0 /* NONE */) {
    this.processType = processType;
  }
  processType;
  pack(builder) {
    return AutoBoneProcessRequest.createAutoBoneProcessRequest(
      builder,
      this.processType
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/auto-bone-process-status-response.ts
var flatbuffers36 = __toESM(require_js(), 1);
var AutoBoneProcessStatusResponse = class _AutoBoneProcessStatusResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsAutoBoneProcessStatusResponse(bb, obj) {
    return (obj || new _AutoBoneProcessStatusResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsAutoBoneProcessStatusResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers36.SIZE_PREFIX_LENGTH);
    return (obj || new _AutoBoneProcessStatusResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  processType() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  /**
   * The current count. This value is -1 if there is nothing to report.
   */
  current() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readUint32(this.bb_pos + offset) : 0;
  }
  /**
   * The total count. This value is -1 if there is nothing to report.
   */
  total() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readUint32(this.bb_pos + offset) : 0;
  }
  /**
   * True if the operation has completed with any result, successful or not.
   */
  completed() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  /**
   * True if the completed operation was successful, only observe if `completed` is true.
   */
  success() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  /**
   * The time remaining in seconds. This value is -1 if there is nothing to report.
   */
  eta() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  static startAutoBoneProcessStatusResponse(builder) {
    builder.startObject(7);
  }
  static addProcessType(builder, processType) {
    builder.addFieldInt8(0, processType, 0 /* NONE */);
  }
  static addCurrent(builder, current) {
    builder.addFieldInt32(2, current, 0);
  }
  static addTotal(builder, total) {
    builder.addFieldInt32(3, total, 0);
  }
  static addCompleted(builder, completed) {
    builder.addFieldInt8(4, +completed, 0);
  }
  static addSuccess(builder, success) {
    builder.addFieldInt8(5, +success, 0);
  }
  static addEta(builder, eta) {
    builder.addFieldFloat32(6, eta, 0);
  }
  static endAutoBoneProcessStatusResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createAutoBoneProcessStatusResponse(builder, processType, current, total, completed, success, eta) {
    _AutoBoneProcessStatusResponse.startAutoBoneProcessStatusResponse(builder);
    _AutoBoneProcessStatusResponse.addProcessType(builder, processType);
    _AutoBoneProcessStatusResponse.addCurrent(builder, current);
    _AutoBoneProcessStatusResponse.addTotal(builder, total);
    _AutoBoneProcessStatusResponse.addCompleted(builder, completed);
    _AutoBoneProcessStatusResponse.addSuccess(builder, success);
    _AutoBoneProcessStatusResponse.addEta(builder, eta);
    return _AutoBoneProcessStatusResponse.endAutoBoneProcessStatusResponse(builder);
  }
  unpack() {
    return new AutoBoneProcessStatusResponseT(
      this.processType(),
      this.current(),
      this.total(),
      this.completed(),
      this.success(),
      this.eta()
    );
  }
  unpackTo(_o) {
    _o.processType = this.processType();
    _o.current = this.current();
    _o.total = this.total();
    _o.completed = this.completed();
    _o.success = this.success();
    _o.eta = this.eta();
  }
};
var AutoBoneProcessStatusResponseT = class {
  constructor(processType = 0 /* NONE */, current = 0, total = 0, completed = false, success = false, eta = 0) {
    this.processType = processType;
    this.current = current;
    this.total = total;
    this.completed = completed;
    this.success = success;
    this.eta = eta;
  }
  processType;
  current;
  total;
  completed;
  success;
  eta;
  pack(builder) {
    return AutoBoneProcessStatusResponse.createAutoBoneProcessStatusResponse(
      builder,
      this.processType,
      this.current,
      this.total,
      this.completed,
      this.success,
      this.eta
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/auto-bone-stop-recording-request.ts
var flatbuffers37 = __toESM(require_js(), 1);
var AutoBoneStopRecordingRequest = class _AutoBoneStopRecordingRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsAutoBoneStopRecordingRequest(bb, obj) {
    return (obj || new _AutoBoneStopRecordingRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsAutoBoneStopRecordingRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers37.SIZE_PREFIX_LENGTH);
    return (obj || new _AutoBoneStopRecordingRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startAutoBoneStopRecordingRequest(builder) {
    builder.startObject(0);
  }
  static endAutoBoneStopRecordingRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createAutoBoneStopRecordingRequest(builder) {
    _AutoBoneStopRecordingRequest.startAutoBoneStopRecordingRequest(builder);
    return _AutoBoneStopRecordingRequest.endAutoBoneStopRecordingRequest(builder);
  }
  unpack() {
    return new AutoBoneStopRecordingRequestT();
  }
  unpackTo(_o) {
  }
};
var AutoBoneStopRecordingRequestT = class {
  constructor() {
  }
  pack(builder) {
    return AutoBoneStopRecordingRequest.createAutoBoneStopRecordingRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/cancel-user-height-calibration.ts
var flatbuffers38 = __toESM(require_js(), 1);
var CancelUserHeightCalibration = class _CancelUserHeightCalibration {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsCancelUserHeightCalibration(bb, obj) {
    return (obj || new _CancelUserHeightCalibration()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsCancelUserHeightCalibration(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers38.SIZE_PREFIX_LENGTH);
    return (obj || new _CancelUserHeightCalibration()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startCancelUserHeightCalibration(builder) {
    builder.startObject(0);
  }
  static endCancelUserHeightCalibration(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createCancelUserHeightCalibration(builder) {
    _CancelUserHeightCalibration.startCancelUserHeightCalibration(builder);
    return _CancelUserHeightCalibration.endCancelUserHeightCalibration(builder);
  }
  unpack() {
    return new CancelUserHeightCalibrationT();
  }
  unpackTo(_o) {
  }
};
var CancelUserHeightCalibrationT = class {
  constructor() {
  }
  pack(builder) {
    return CancelUserHeightCalibration.createCancelUserHeightCalibration(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/change-keybind-request.ts
var flatbuffers40 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/keybind.ts
var flatbuffers39 = __toESM(require_js(), 1);
var Keybind = class _Keybind {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsKeybind(bb, obj) {
    return (obj || new _Keybind()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsKeybind(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers39.SIZE_PREFIX_LENGTH);
    return (obj || new _Keybind()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  keybindId() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* FULL_RESET */;
  }
  keybindNameId(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  keybindValue(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  keybindDelay() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  static startKeybind(builder) {
    builder.startObject(4);
  }
  static addKeybindId(builder, keybindId) {
    builder.addFieldInt8(0, keybindId, 0 /* FULL_RESET */);
  }
  static addKeybindNameId(builder, keybindNameIdOffset) {
    builder.addFieldOffset(1, keybindNameIdOffset, 0);
  }
  static addKeybindValue(builder, keybindValueOffset) {
    builder.addFieldOffset(2, keybindValueOffset, 0);
  }
  static addKeybindDelay(builder, keybindDelay) {
    builder.addFieldFloat32(3, keybindDelay, 0);
  }
  static endKeybind(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createKeybind(builder, keybindId, keybindNameIdOffset, keybindValueOffset, keybindDelay) {
    _Keybind.startKeybind(builder);
    _Keybind.addKeybindId(builder, keybindId);
    _Keybind.addKeybindNameId(builder, keybindNameIdOffset);
    _Keybind.addKeybindValue(builder, keybindValueOffset);
    _Keybind.addKeybindDelay(builder, keybindDelay);
    return _Keybind.endKeybind(builder);
  }
  unpack() {
    return new KeybindT(
      this.keybindId(),
      this.keybindNameId(),
      this.keybindValue(),
      this.keybindDelay()
    );
  }
  unpackTo(_o) {
    _o.keybindId = this.keybindId();
    _o.keybindNameId = this.keybindNameId();
    _o.keybindValue = this.keybindValue();
    _o.keybindDelay = this.keybindDelay();
  }
};
var KeybindT = class {
  constructor(keybindId = 0 /* FULL_RESET */, keybindNameId = null, keybindValue = null, keybindDelay = 0) {
    this.keybindId = keybindId;
    this.keybindNameId = keybindNameId;
    this.keybindValue = keybindValue;
    this.keybindDelay = keybindDelay;
  }
  keybindId;
  keybindNameId;
  keybindValue;
  keybindDelay;
  pack(builder) {
    const keybindNameId = this.keybindNameId !== null ? builder.createString(this.keybindNameId) : 0;
    const keybindValue = this.keybindValue !== null ? builder.createString(this.keybindValue) : 0;
    return Keybind.createKeybind(
      builder,
      this.keybindId,
      keybindNameId,
      keybindValue,
      this.keybindDelay
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/change-keybind-request.ts
var ChangeKeybindRequest = class _ChangeKeybindRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsChangeKeybindRequest(bb, obj) {
    return (obj || new _ChangeKeybindRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsChangeKeybindRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers40.SIZE_PREFIX_LENGTH);
    return (obj || new _ChangeKeybindRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  keybind(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new Keybind()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startChangeKeybindRequest(builder) {
    builder.startObject(1);
  }
  static addKeybind(builder, keybindOffset) {
    builder.addFieldOffset(0, keybindOffset, 0);
  }
  static endChangeKeybindRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createChangeKeybindRequest(builder, keybindOffset) {
    _ChangeKeybindRequest.startChangeKeybindRequest(builder);
    _ChangeKeybindRequest.addKeybind(builder, keybindOffset);
    return _ChangeKeybindRequest.endChangeKeybindRequest(builder);
  }
  unpack() {
    return new ChangeKeybindRequestT(
      this.keybind() !== null ? this.keybind().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.keybind = this.keybind() !== null ? this.keybind().unpack() : null;
  }
};
var ChangeKeybindRequestT = class {
  constructor(keybind = null) {
    this.keybind = keybind;
  }
  keybind;
  pack(builder) {
    const keybind = this.keybind !== null ? this.keybind.pack(builder) : 0;
    return ChangeKeybindRequest.createChangeKeybindRequest(
      builder,
      keybind
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/change-mag-toggle-request.ts
var flatbuffers41 = __toESM(require_js(), 1);
var ChangeMagToggleRequest = class _ChangeMagToggleRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsChangeMagToggleRequest(bb, obj) {
    return (obj || new _ChangeMagToggleRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsChangeMagToggleRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers41.SIZE_PREFIX_LENGTH);
    return (obj || new _ChangeMagToggleRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackerId(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerId()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  enable() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startChangeMagToggleRequest(builder) {
    builder.startObject(2);
  }
  static addTrackerId(builder, trackerIdOffset) {
    builder.addFieldOffset(0, trackerIdOffset, 0);
  }
  static addEnable(builder, enable) {
    builder.addFieldInt8(1, +enable, 0);
  }
  static endChangeMagToggleRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createChangeMagToggleRequest(builder, trackerIdOffset, enable) {
    _ChangeMagToggleRequest.startChangeMagToggleRequest(builder);
    _ChangeMagToggleRequest.addTrackerId(builder, trackerIdOffset);
    _ChangeMagToggleRequest.addEnable(builder, enable);
    return _ChangeMagToggleRequest.endChangeMagToggleRequest(builder);
  }
  unpack() {
    return new ChangeMagToggleRequestT(
      this.trackerId() !== null ? this.trackerId().unpack() : null,
      this.enable()
    );
  }
  unpackTo(_o) {
    _o.trackerId = this.trackerId() !== null ? this.trackerId().unpack() : null;
    _o.enable = this.enable();
  }
};
var ChangeMagToggleRequestT = class {
  constructor(trackerId = null, enable = false) {
    this.trackerId = trackerId;
    this.enable = enable;
  }
  trackerId;
  enable;
  pack(builder) {
    const trackerId = this.trackerId !== null ? this.trackerId.pack(builder) : 0;
    return ChangeMagToggleRequest.createChangeMagToggleRequest(
      builder,
      trackerId,
      this.enable
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/change-settings-request.ts
var flatbuffers63 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/auto-bone-settings.ts
var flatbuffers42 = __toESM(require_js(), 1);
var AutoBoneSettings = class _AutoBoneSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsAutoBoneSettings(bb, obj) {
    return (obj || new _AutoBoneSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsAutoBoneSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers42.SIZE_PREFIX_LENGTH);
    return (obj || new _AutoBoneSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  cursorIncrement() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readInt32(this.bb_pos + offset) : null;
  }
  minDataDistance() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readInt32(this.bb_pos + offset) : null;
  }
  maxDataDistance() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readInt32(this.bb_pos + offset) : null;
  }
  numEpochs() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readInt32(this.bb_pos + offset) : null;
  }
  printEveryNumEpochs() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? this.bb.readInt32(this.bb_pos + offset) : null;
  }
  initialAdjustRate() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  adjustRateDecay() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  slideErrorFactor() {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  offsetSlideErrorFactor() {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  footHeightOffsetErrorFactor() {
    const offset = this.bb.__offset(this.bb_pos, 22);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  bodyProportionErrorFactor() {
    const offset = this.bb.__offset(this.bb_pos, 24);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  heightErrorFactor() {
    const offset = this.bb.__offset(this.bb_pos, 26);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  positionErrorFactor() {
    const offset = this.bb.__offset(this.bb_pos, 28);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  positionOffsetErrorFactor() {
    const offset = this.bb.__offset(this.bb_pos, 30);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  calcInitError() {
    const offset = this.bb.__offset(this.bb_pos, 32);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  randomizeFrameOrder() {
    const offset = this.bb.__offset(this.bb_pos, 34);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  scaleEachStep() {
    const offset = this.bb.__offset(this.bb_pos, 36);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  sampleCount() {
    const offset = this.bb.__offset(this.bb_pos, 38);
    return offset ? this.bb.readInt32(this.bb_pos + offset) : null;
  }
  sampleRateMs() {
    const offset = this.bb.__offset(this.bb_pos, 40);
    return offset ? this.bb.readInt64(this.bb_pos + offset) : null;
  }
  saveRecordings() {
    const offset = this.bb.__offset(this.bb_pos, 42);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  useSkeletonHeight() {
    const offset = this.bb.__offset(this.bb_pos, 44);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  randSeed() {
    const offset = this.bb.__offset(this.bb_pos, 46);
    return offset ? this.bb.readInt64(this.bb_pos + offset) : null;
  }
  static startAutoBoneSettings(builder) {
    builder.startObject(22);
  }
  static addCursorIncrement(builder, cursorIncrement) {
    builder.addFieldInt32(0, cursorIncrement, 0);
  }
  static addMinDataDistance(builder, minDataDistance) {
    builder.addFieldInt32(1, minDataDistance, 0);
  }
  static addMaxDataDistance(builder, maxDataDistance) {
    builder.addFieldInt32(2, maxDataDistance, 0);
  }
  static addNumEpochs(builder, numEpochs) {
    builder.addFieldInt32(3, numEpochs, 0);
  }
  static addPrintEveryNumEpochs(builder, printEveryNumEpochs) {
    builder.addFieldInt32(4, printEveryNumEpochs, 0);
  }
  static addInitialAdjustRate(builder, initialAdjustRate) {
    builder.addFieldFloat32(5, initialAdjustRate, 0);
  }
  static addAdjustRateDecay(builder, adjustRateDecay) {
    builder.addFieldFloat32(6, adjustRateDecay, 0);
  }
  static addSlideErrorFactor(builder, slideErrorFactor) {
    builder.addFieldFloat32(7, slideErrorFactor, 0);
  }
  static addOffsetSlideErrorFactor(builder, offsetSlideErrorFactor) {
    builder.addFieldFloat32(8, offsetSlideErrorFactor, 0);
  }
  static addFootHeightOffsetErrorFactor(builder, footHeightOffsetErrorFactor) {
    builder.addFieldFloat32(9, footHeightOffsetErrorFactor, 0);
  }
  static addBodyProportionErrorFactor(builder, bodyProportionErrorFactor) {
    builder.addFieldFloat32(10, bodyProportionErrorFactor, 0);
  }
  static addHeightErrorFactor(builder, heightErrorFactor) {
    builder.addFieldFloat32(11, heightErrorFactor, 0);
  }
  static addPositionErrorFactor(builder, positionErrorFactor) {
    builder.addFieldFloat32(12, positionErrorFactor, 0);
  }
  static addPositionOffsetErrorFactor(builder, positionOffsetErrorFactor) {
    builder.addFieldFloat32(13, positionOffsetErrorFactor, 0);
  }
  static addCalcInitError(builder, calcInitError) {
    builder.addFieldInt8(14, +calcInitError, 0);
  }
  static addRandomizeFrameOrder(builder, randomizeFrameOrder) {
    builder.addFieldInt8(15, +randomizeFrameOrder, 0);
  }
  static addScaleEachStep(builder, scaleEachStep) {
    builder.addFieldInt8(16, +scaleEachStep, 0);
  }
  static addSampleCount(builder, sampleCount) {
    builder.addFieldInt32(17, sampleCount, 0);
  }
  static addSampleRateMs(builder, sampleRateMs) {
    builder.addFieldInt64(18, sampleRateMs, BigInt(0));
  }
  static addSaveRecordings(builder, saveRecordings) {
    builder.addFieldInt8(19, +saveRecordings, 0);
  }
  static addUseSkeletonHeight(builder, useSkeletonHeight) {
    builder.addFieldInt8(20, +useSkeletonHeight, 0);
  }
  static addRandSeed(builder, randSeed) {
    builder.addFieldInt64(21, randSeed, BigInt(0));
  }
  static endAutoBoneSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createAutoBoneSettings(builder, cursorIncrement, minDataDistance, maxDataDistance, numEpochs, printEveryNumEpochs, initialAdjustRate, adjustRateDecay, slideErrorFactor, offsetSlideErrorFactor, footHeightOffsetErrorFactor, bodyProportionErrorFactor, heightErrorFactor, positionErrorFactor, positionOffsetErrorFactor, calcInitError, randomizeFrameOrder, scaleEachStep, sampleCount, sampleRateMs, saveRecordings, useSkeletonHeight, randSeed) {
    _AutoBoneSettings.startAutoBoneSettings(builder);
    if (cursorIncrement !== null)
      _AutoBoneSettings.addCursorIncrement(builder, cursorIncrement);
    if (minDataDistance !== null)
      _AutoBoneSettings.addMinDataDistance(builder, minDataDistance);
    if (maxDataDistance !== null)
      _AutoBoneSettings.addMaxDataDistance(builder, maxDataDistance);
    if (numEpochs !== null)
      _AutoBoneSettings.addNumEpochs(builder, numEpochs);
    if (printEveryNumEpochs !== null)
      _AutoBoneSettings.addPrintEveryNumEpochs(builder, printEveryNumEpochs);
    if (initialAdjustRate !== null)
      _AutoBoneSettings.addInitialAdjustRate(builder, initialAdjustRate);
    if (adjustRateDecay !== null)
      _AutoBoneSettings.addAdjustRateDecay(builder, adjustRateDecay);
    if (slideErrorFactor !== null)
      _AutoBoneSettings.addSlideErrorFactor(builder, slideErrorFactor);
    if (offsetSlideErrorFactor !== null)
      _AutoBoneSettings.addOffsetSlideErrorFactor(builder, offsetSlideErrorFactor);
    if (footHeightOffsetErrorFactor !== null)
      _AutoBoneSettings.addFootHeightOffsetErrorFactor(builder, footHeightOffsetErrorFactor);
    if (bodyProportionErrorFactor !== null)
      _AutoBoneSettings.addBodyProportionErrorFactor(builder, bodyProportionErrorFactor);
    if (heightErrorFactor !== null)
      _AutoBoneSettings.addHeightErrorFactor(builder, heightErrorFactor);
    if (positionErrorFactor !== null)
      _AutoBoneSettings.addPositionErrorFactor(builder, positionErrorFactor);
    if (positionOffsetErrorFactor !== null)
      _AutoBoneSettings.addPositionOffsetErrorFactor(builder, positionOffsetErrorFactor);
    if (calcInitError !== null)
      _AutoBoneSettings.addCalcInitError(builder, calcInitError);
    if (randomizeFrameOrder !== null)
      _AutoBoneSettings.addRandomizeFrameOrder(builder, randomizeFrameOrder);
    if (scaleEachStep !== null)
      _AutoBoneSettings.addScaleEachStep(builder, scaleEachStep);
    if (sampleCount !== null)
      _AutoBoneSettings.addSampleCount(builder, sampleCount);
    if (sampleRateMs !== null)
      _AutoBoneSettings.addSampleRateMs(builder, sampleRateMs);
    if (saveRecordings !== null)
      _AutoBoneSettings.addSaveRecordings(builder, saveRecordings);
    if (useSkeletonHeight !== null)
      _AutoBoneSettings.addUseSkeletonHeight(builder, useSkeletonHeight);
    if (randSeed !== null)
      _AutoBoneSettings.addRandSeed(builder, randSeed);
    return _AutoBoneSettings.endAutoBoneSettings(builder);
  }
  unpack() {
    return new AutoBoneSettingsT(
      this.cursorIncrement(),
      this.minDataDistance(),
      this.maxDataDistance(),
      this.numEpochs(),
      this.printEveryNumEpochs(),
      this.initialAdjustRate(),
      this.adjustRateDecay(),
      this.slideErrorFactor(),
      this.offsetSlideErrorFactor(),
      this.footHeightOffsetErrorFactor(),
      this.bodyProportionErrorFactor(),
      this.heightErrorFactor(),
      this.positionErrorFactor(),
      this.positionOffsetErrorFactor(),
      this.calcInitError(),
      this.randomizeFrameOrder(),
      this.scaleEachStep(),
      this.sampleCount(),
      this.sampleRateMs(),
      this.saveRecordings(),
      this.useSkeletonHeight(),
      this.randSeed()
    );
  }
  unpackTo(_o) {
    _o.cursorIncrement = this.cursorIncrement();
    _o.minDataDistance = this.minDataDistance();
    _o.maxDataDistance = this.maxDataDistance();
    _o.numEpochs = this.numEpochs();
    _o.printEveryNumEpochs = this.printEveryNumEpochs();
    _o.initialAdjustRate = this.initialAdjustRate();
    _o.adjustRateDecay = this.adjustRateDecay();
    _o.slideErrorFactor = this.slideErrorFactor();
    _o.offsetSlideErrorFactor = this.offsetSlideErrorFactor();
    _o.footHeightOffsetErrorFactor = this.footHeightOffsetErrorFactor();
    _o.bodyProportionErrorFactor = this.bodyProportionErrorFactor();
    _o.heightErrorFactor = this.heightErrorFactor();
    _o.positionErrorFactor = this.positionErrorFactor();
    _o.positionOffsetErrorFactor = this.positionOffsetErrorFactor();
    _o.calcInitError = this.calcInitError();
    _o.randomizeFrameOrder = this.randomizeFrameOrder();
    _o.scaleEachStep = this.scaleEachStep();
    _o.sampleCount = this.sampleCount();
    _o.sampleRateMs = this.sampleRateMs();
    _o.saveRecordings = this.saveRecordings();
    _o.useSkeletonHeight = this.useSkeletonHeight();
    _o.randSeed = this.randSeed();
  }
};
var AutoBoneSettingsT = class {
  constructor(cursorIncrement = null, minDataDistance = null, maxDataDistance = null, numEpochs = null, printEveryNumEpochs = null, initialAdjustRate = null, adjustRateDecay = null, slideErrorFactor = null, offsetSlideErrorFactor = null, footHeightOffsetErrorFactor = null, bodyProportionErrorFactor = null, heightErrorFactor = null, positionErrorFactor = null, positionOffsetErrorFactor = null, calcInitError = null, randomizeFrameOrder = null, scaleEachStep = null, sampleCount = null, sampleRateMs = null, saveRecordings = null, useSkeletonHeight = null, randSeed = null) {
    this.cursorIncrement = cursorIncrement;
    this.minDataDistance = minDataDistance;
    this.maxDataDistance = maxDataDistance;
    this.numEpochs = numEpochs;
    this.printEveryNumEpochs = printEveryNumEpochs;
    this.initialAdjustRate = initialAdjustRate;
    this.adjustRateDecay = adjustRateDecay;
    this.slideErrorFactor = slideErrorFactor;
    this.offsetSlideErrorFactor = offsetSlideErrorFactor;
    this.footHeightOffsetErrorFactor = footHeightOffsetErrorFactor;
    this.bodyProportionErrorFactor = bodyProportionErrorFactor;
    this.heightErrorFactor = heightErrorFactor;
    this.positionErrorFactor = positionErrorFactor;
    this.positionOffsetErrorFactor = positionOffsetErrorFactor;
    this.calcInitError = calcInitError;
    this.randomizeFrameOrder = randomizeFrameOrder;
    this.scaleEachStep = scaleEachStep;
    this.sampleCount = sampleCount;
    this.sampleRateMs = sampleRateMs;
    this.saveRecordings = saveRecordings;
    this.useSkeletonHeight = useSkeletonHeight;
    this.randSeed = randSeed;
  }
  cursorIncrement;
  minDataDistance;
  maxDataDistance;
  numEpochs;
  printEveryNumEpochs;
  initialAdjustRate;
  adjustRateDecay;
  slideErrorFactor;
  offsetSlideErrorFactor;
  footHeightOffsetErrorFactor;
  bodyProportionErrorFactor;
  heightErrorFactor;
  positionErrorFactor;
  positionOffsetErrorFactor;
  calcInitError;
  randomizeFrameOrder;
  scaleEachStep;
  sampleCount;
  sampleRateMs;
  saveRecordings;
  useSkeletonHeight;
  randSeed;
  pack(builder) {
    return AutoBoneSettings.createAutoBoneSettings(
      builder,
      this.cursorIncrement,
      this.minDataDistance,
      this.maxDataDistance,
      this.numEpochs,
      this.printEveryNumEpochs,
      this.initialAdjustRate,
      this.adjustRateDecay,
      this.slideErrorFactor,
      this.offsetSlideErrorFactor,
      this.footHeightOffsetErrorFactor,
      this.bodyProportionErrorFactor,
      this.heightErrorFactor,
      this.positionErrorFactor,
      this.positionOffsetErrorFactor,
      this.calcInitError,
      this.randomizeFrameOrder,
      this.scaleEachStep,
      this.sampleCount,
      this.sampleRateMs,
      this.saveRecordings,
      this.useSkeletonHeight,
      this.randSeed
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/drift-compensation-settings.ts
var flatbuffers43 = __toESM(require_js(), 1);
var DriftCompensationSettings = class _DriftCompensationSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsDriftCompensationSettings(bb, obj) {
    return (obj || new _DriftCompensationSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsDriftCompensationSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers43.SIZE_PREFIX_LENGTH);
    return (obj || new _DriftCompensationSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  enabled() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  prediction() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  /**
   * 0 to 1. A higher value results in more yaw drift compensation
   */
  amount() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  /**
   * Number of previous resets to take into account when calculating yaw drift
   */
  maxResets() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readUint16(this.bb_pos + offset) : 0;
  }
  static startDriftCompensationSettings(builder) {
    builder.startObject(4);
  }
  static addEnabled(builder, enabled) {
    builder.addFieldInt8(0, +enabled, 0);
  }
  static addPrediction(builder, prediction) {
    builder.addFieldInt8(1, +prediction, 0);
  }
  static addAmount(builder, amount) {
    builder.addFieldFloat32(2, amount, 0);
  }
  static addMaxResets(builder, maxResets) {
    builder.addFieldInt16(3, maxResets, 0);
  }
  static endDriftCompensationSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createDriftCompensationSettings(builder, enabled, prediction, amount, maxResets) {
    _DriftCompensationSettings.startDriftCompensationSettings(builder);
    _DriftCompensationSettings.addEnabled(builder, enabled);
    _DriftCompensationSettings.addPrediction(builder, prediction);
    _DriftCompensationSettings.addAmount(builder, amount);
    _DriftCompensationSettings.addMaxResets(builder, maxResets);
    return _DriftCompensationSettings.endDriftCompensationSettings(builder);
  }
  unpack() {
    return new DriftCompensationSettingsT(
      this.enabled(),
      this.prediction(),
      this.amount(),
      this.maxResets()
    );
  }
  unpackTo(_o) {
    _o.enabled = this.enabled();
    _o.prediction = this.prediction();
    _o.amount = this.amount();
    _o.maxResets = this.maxResets();
  }
};
var DriftCompensationSettingsT = class {
  constructor(enabled = false, prediction = false, amount = 0, maxResets = 0) {
    this.enabled = enabled;
    this.prediction = prediction;
    this.amount = amount;
    this.maxResets = maxResets;
  }
  enabled;
  prediction;
  amount;
  maxResets;
  pack(builder) {
    return DriftCompensationSettings.createDriftCompensationSettings(
      builder,
      this.enabled,
      this.prediction,
      this.amount,
      this.maxResets
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/filtering-settings.ts
var flatbuffers44 = __toESM(require_js(), 1);
var FilteringSettings = class _FilteringSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsFilteringSettings(bb, obj) {
    return (obj || new _FilteringSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsFilteringSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers44.SIZE_PREFIX_LENGTH);
    return (obj || new _FilteringSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  type() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  /**
   * 0 to 1. A higher value results in more smoothing or prediction
   */
  amount() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  static startFilteringSettings(builder) {
    builder.startObject(2);
  }
  static addType(builder, type) {
    builder.addFieldInt8(0, type, 0 /* NONE */);
  }
  static addAmount(builder, amount) {
    builder.addFieldFloat32(1, amount, 0);
  }
  static endFilteringSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createFilteringSettings(builder, type, amount) {
    _FilteringSettings.startFilteringSettings(builder);
    _FilteringSettings.addType(builder, type);
    _FilteringSettings.addAmount(builder, amount);
    return _FilteringSettings.endFilteringSettings(builder);
  }
  unpack() {
    return new FilteringSettingsT(
      this.type(),
      this.amount()
    );
  }
  unpackTo(_o) {
    _o.type = this.type();
    _o.amount = this.amount();
  }
};
var FilteringSettingsT = class {
  constructor(type = 0 /* NONE */, amount = 0) {
    this.type = type;
    this.amount = amount;
  }
  type;
  amount;
  pack(builder) {
    return FilteringSettings.createFilteringSettings(
      builder,
      this.type,
      this.amount
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/hidsettings.ts
var flatbuffers45 = __toESM(require_js(), 1);
var HIDSettings = class _HIDSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsHIDSettings(bb, obj) {
    return (obj || new _HIDSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsHIDSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers45.SIZE_PREFIX_LENGTH);
    return (obj || new _HIDSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackersOverHid() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startHIDSettings(builder) {
    builder.startObject(1);
  }
  static addTrackersOverHid(builder, trackersOverHid) {
    builder.addFieldInt8(0, +trackersOverHid, 0);
  }
  static endHIDSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createHIDSettings(builder, trackersOverHid) {
    _HIDSettings.startHIDSettings(builder);
    _HIDSettings.addTrackersOverHid(builder, trackersOverHid);
    return _HIDSettings.endHIDSettings(builder);
  }
  unpack() {
    return new HIDSettingsT(
      this.trackersOverHid()
    );
  }
  unpackTo(_o) {
    _o.trackersOverHid = this.trackersOverHid();
  }
};
var HIDSettingsT = class {
  constructor(trackersOverHid = false) {
    this.trackersOverHid = trackersOverHid;
  }
  trackersOverHid;
  pack(builder) {
    return HIDSettings.createHIDSettings(
      builder,
      this.trackersOverHid
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/oscrouter-settings.ts
var flatbuffers47 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/oscsettings.ts
var flatbuffers46 = __toESM(require_js(), 1);
var OSCSettings = class _OSCSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsOSCSettings(bb, obj) {
    return (obj || new _OSCSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsOSCSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers46.SIZE_PREFIX_LENGTH);
    return (obj || new _OSCSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  enabled() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  portIn() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readUint16(this.bb_pos + offset) : 0;
  }
  portOut() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readUint16(this.bb_pos + offset) : 0;
  }
  address(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startOSCSettings(builder) {
    builder.startObject(4);
  }
  static addEnabled(builder, enabled) {
    builder.addFieldInt8(0, +enabled, 0);
  }
  static addPortIn(builder, portIn) {
    builder.addFieldInt16(1, portIn, 0);
  }
  static addPortOut(builder, portOut) {
    builder.addFieldInt16(2, portOut, 0);
  }
  static addAddress(builder, addressOffset) {
    builder.addFieldOffset(3, addressOffset, 0);
  }
  static endOSCSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createOSCSettings(builder, enabled, portIn, portOut, addressOffset) {
    _OSCSettings.startOSCSettings(builder);
    _OSCSettings.addEnabled(builder, enabled);
    _OSCSettings.addPortIn(builder, portIn);
    _OSCSettings.addPortOut(builder, portOut);
    _OSCSettings.addAddress(builder, addressOffset);
    return _OSCSettings.endOSCSettings(builder);
  }
  unpack() {
    return new OSCSettingsT(
      this.enabled(),
      this.portIn(),
      this.portOut(),
      this.address()
    );
  }
  unpackTo(_o) {
    _o.enabled = this.enabled();
    _o.portIn = this.portIn();
    _o.portOut = this.portOut();
    _o.address = this.address();
  }
};
var OSCSettingsT = class {
  constructor(enabled = false, portIn = 0, portOut = 0, address = null) {
    this.enabled = enabled;
    this.portIn = portIn;
    this.portOut = portOut;
    this.address = address;
  }
  enabled;
  portIn;
  portOut;
  address;
  pack(builder) {
    const address = this.address !== null ? builder.createString(this.address) : 0;
    return OSCSettings.createOSCSettings(
      builder,
      this.enabled,
      this.portIn,
      this.portOut,
      address
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/oscrouter-settings.ts
var OSCRouterSettings = class _OSCRouterSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsOSCRouterSettings(bb, obj) {
    return (obj || new _OSCRouterSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsOSCRouterSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers47.SIZE_PREFIX_LENGTH);
    return (obj || new _OSCRouterSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  oscSettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new OSCSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startOSCRouterSettings(builder) {
    builder.startObject(1);
  }
  static addOscSettings(builder, oscSettingsOffset) {
    builder.addFieldOffset(0, oscSettingsOffset, 0);
  }
  static endOSCRouterSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createOSCRouterSettings(builder, oscSettingsOffset) {
    _OSCRouterSettings.startOSCRouterSettings(builder);
    _OSCRouterSettings.addOscSettings(builder, oscSettingsOffset);
    return _OSCRouterSettings.endOSCRouterSettings(builder);
  }
  unpack() {
    return new OSCRouterSettingsT(
      this.oscSettings() !== null ? this.oscSettings().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.oscSettings = this.oscSettings() !== null ? this.oscSettings().unpack() : null;
  }
};
var OSCRouterSettingsT = class {
  constructor(oscSettings = null) {
    this.oscSettings = oscSettings;
  }
  oscSettings;
  pack(builder) {
    const oscSettings = this.oscSettings !== null ? this.oscSettings.pack(builder) : 0;
    return OSCRouterSettings.createOSCRouterSettings(
      builder,
      oscSettings
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/resets-settings.ts
var flatbuffers48 = __toESM(require_js(), 1);
var ResetsSettings = class _ResetsSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsResetsSettings(bb, obj) {
    return (obj || new _ResetsSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsResetsSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers48.SIZE_PREFIX_LENGTH);
    return (obj || new _ResetsSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  resetMountingFeet() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  armsMountingResetMode() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* BACK */;
  }
  yawResetSmoothTime() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  saveMountingReset() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  resetHmdPitch() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startResetsSettings(builder) {
    builder.startObject(5);
  }
  static addResetMountingFeet(builder, resetMountingFeet) {
    builder.addFieldInt8(0, +resetMountingFeet, 0);
  }
  static addArmsMountingResetMode(builder, armsMountingResetMode) {
    builder.addFieldInt8(1, armsMountingResetMode, 0 /* BACK */);
  }
  static addYawResetSmoothTime(builder, yawResetSmoothTime) {
    builder.addFieldFloat32(2, yawResetSmoothTime, 0);
  }
  static addSaveMountingReset(builder, saveMountingReset) {
    builder.addFieldInt8(3, +saveMountingReset, 0);
  }
  static addResetHmdPitch(builder, resetHmdPitch) {
    builder.addFieldInt8(4, +resetHmdPitch, 0);
  }
  static endResetsSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createResetsSettings(builder, resetMountingFeet, armsMountingResetMode, yawResetSmoothTime, saveMountingReset, resetHmdPitch) {
    _ResetsSettings.startResetsSettings(builder);
    _ResetsSettings.addResetMountingFeet(builder, resetMountingFeet);
    _ResetsSettings.addArmsMountingResetMode(builder, armsMountingResetMode);
    _ResetsSettings.addYawResetSmoothTime(builder, yawResetSmoothTime);
    _ResetsSettings.addSaveMountingReset(builder, saveMountingReset);
    _ResetsSettings.addResetHmdPitch(builder, resetHmdPitch);
    return _ResetsSettings.endResetsSettings(builder);
  }
  unpack() {
    return new ResetsSettingsT(
      this.resetMountingFeet(),
      this.armsMountingResetMode(),
      this.yawResetSmoothTime(),
      this.saveMountingReset(),
      this.resetHmdPitch()
    );
  }
  unpackTo(_o) {
    _o.resetMountingFeet = this.resetMountingFeet();
    _o.armsMountingResetMode = this.armsMountingResetMode();
    _o.yawResetSmoothTime = this.yawResetSmoothTime();
    _o.saveMountingReset = this.saveMountingReset();
    _o.resetHmdPitch = this.resetHmdPitch();
  }
};
var ResetsSettingsT = class {
  constructor(resetMountingFeet = false, armsMountingResetMode = 0 /* BACK */, yawResetSmoothTime = 0, saveMountingReset = false, resetHmdPitch = false) {
    this.resetMountingFeet = resetMountingFeet;
    this.armsMountingResetMode = armsMountingResetMode;
    this.yawResetSmoothTime = yawResetSmoothTime;
    this.saveMountingReset = saveMountingReset;
    this.resetHmdPitch = resetHmdPitch;
  }
  resetMountingFeet;
  armsMountingResetMode;
  yawResetSmoothTime;
  saveMountingReset;
  resetHmdPitch;
  pack(builder) {
    return ResetsSettings.createResetsSettings(
      builder,
      this.resetMountingFeet,
      this.armsMountingResetMode,
      this.yawResetSmoothTime,
      this.saveMountingReset,
      this.resetHmdPitch
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/stay-aligned-settings.ts
var flatbuffers49 = __toESM(require_js(), 1);
var StayAlignedSettings = class _StayAlignedSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStayAlignedSettings(bb, obj) {
    return (obj || new _StayAlignedSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStayAlignedSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers49.SIZE_PREFIX_LENGTH);
    return (obj || new _StayAlignedSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  enabled() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  extraYawCorrection() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  hideYawCorrection() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  standingEnabled() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  standingUpperLegAngle() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  standingLowerLegAngle() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  standingFootAngle() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  sittingEnabled() {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  sittingUpperLegAngle() {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  sittingLowerLegAngle() {
    const offset = this.bb.__offset(this.bb_pos, 22);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  sittingFootAngle() {
    const offset = this.bb.__offset(this.bb_pos, 24);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  flatEnabled() {
    const offset = this.bb.__offset(this.bb_pos, 26);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  flatUpperLegAngle() {
    const offset = this.bb.__offset(this.bb_pos, 28);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  flatLowerLegAngle() {
    const offset = this.bb.__offset(this.bb_pos, 30);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  flatFootAngle() {
    const offset = this.bb.__offset(this.bb_pos, 32);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  setupComplete() {
    const offset = this.bb.__offset(this.bb_pos, 34);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startStayAlignedSettings(builder) {
    builder.startObject(16);
  }
  static addEnabled(builder, enabled) {
    builder.addFieldInt8(0, +enabled, 0);
  }
  static addExtraYawCorrection(builder, extraYawCorrection) {
    builder.addFieldInt8(1, +extraYawCorrection, 0);
  }
  static addHideYawCorrection(builder, hideYawCorrection) {
    builder.addFieldInt8(2, +hideYawCorrection, 0);
  }
  static addStandingEnabled(builder, standingEnabled) {
    builder.addFieldInt8(3, +standingEnabled, 0);
  }
  static addStandingUpperLegAngle(builder, standingUpperLegAngle) {
    builder.addFieldFloat32(4, standingUpperLegAngle, 0);
  }
  static addStandingLowerLegAngle(builder, standingLowerLegAngle) {
    builder.addFieldFloat32(5, standingLowerLegAngle, 0);
  }
  static addStandingFootAngle(builder, standingFootAngle) {
    builder.addFieldFloat32(6, standingFootAngle, 0);
  }
  static addSittingEnabled(builder, sittingEnabled) {
    builder.addFieldInt8(7, +sittingEnabled, 0);
  }
  static addSittingUpperLegAngle(builder, sittingUpperLegAngle) {
    builder.addFieldFloat32(8, sittingUpperLegAngle, 0);
  }
  static addSittingLowerLegAngle(builder, sittingLowerLegAngle) {
    builder.addFieldFloat32(9, sittingLowerLegAngle, 0);
  }
  static addSittingFootAngle(builder, sittingFootAngle) {
    builder.addFieldFloat32(10, sittingFootAngle, 0);
  }
  static addFlatEnabled(builder, flatEnabled) {
    builder.addFieldInt8(11, +flatEnabled, 0);
  }
  static addFlatUpperLegAngle(builder, flatUpperLegAngle) {
    builder.addFieldFloat32(12, flatUpperLegAngle, 0);
  }
  static addFlatLowerLegAngle(builder, flatLowerLegAngle) {
    builder.addFieldFloat32(13, flatLowerLegAngle, 0);
  }
  static addFlatFootAngle(builder, flatFootAngle) {
    builder.addFieldFloat32(14, flatFootAngle, 0);
  }
  static addSetupComplete(builder, setupComplete) {
    builder.addFieldInt8(15, +setupComplete, 0);
  }
  static endStayAlignedSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStayAlignedSettings(builder, enabled, extraYawCorrection, hideYawCorrection, standingEnabled, standingUpperLegAngle, standingLowerLegAngle, standingFootAngle, sittingEnabled, sittingUpperLegAngle, sittingLowerLegAngle, sittingFootAngle, flatEnabled, flatUpperLegAngle, flatLowerLegAngle, flatFootAngle, setupComplete) {
    _StayAlignedSettings.startStayAlignedSettings(builder);
    _StayAlignedSettings.addEnabled(builder, enabled);
    _StayAlignedSettings.addExtraYawCorrection(builder, extraYawCorrection);
    _StayAlignedSettings.addHideYawCorrection(builder, hideYawCorrection);
    _StayAlignedSettings.addStandingEnabled(builder, standingEnabled);
    _StayAlignedSettings.addStandingUpperLegAngle(builder, standingUpperLegAngle);
    _StayAlignedSettings.addStandingLowerLegAngle(builder, standingLowerLegAngle);
    _StayAlignedSettings.addStandingFootAngle(builder, standingFootAngle);
    _StayAlignedSettings.addSittingEnabled(builder, sittingEnabled);
    _StayAlignedSettings.addSittingUpperLegAngle(builder, sittingUpperLegAngle);
    _StayAlignedSettings.addSittingLowerLegAngle(builder, sittingLowerLegAngle);
    _StayAlignedSettings.addSittingFootAngle(builder, sittingFootAngle);
    _StayAlignedSettings.addFlatEnabled(builder, flatEnabled);
    _StayAlignedSettings.addFlatUpperLegAngle(builder, flatUpperLegAngle);
    _StayAlignedSettings.addFlatLowerLegAngle(builder, flatLowerLegAngle);
    _StayAlignedSettings.addFlatFootAngle(builder, flatFootAngle);
    _StayAlignedSettings.addSetupComplete(builder, setupComplete);
    return _StayAlignedSettings.endStayAlignedSettings(builder);
  }
  unpack() {
    return new StayAlignedSettingsT(
      this.enabled(),
      this.extraYawCorrection(),
      this.hideYawCorrection(),
      this.standingEnabled(),
      this.standingUpperLegAngle(),
      this.standingLowerLegAngle(),
      this.standingFootAngle(),
      this.sittingEnabled(),
      this.sittingUpperLegAngle(),
      this.sittingLowerLegAngle(),
      this.sittingFootAngle(),
      this.flatEnabled(),
      this.flatUpperLegAngle(),
      this.flatLowerLegAngle(),
      this.flatFootAngle(),
      this.setupComplete()
    );
  }
  unpackTo(_o) {
    _o.enabled = this.enabled();
    _o.extraYawCorrection = this.extraYawCorrection();
    _o.hideYawCorrection = this.hideYawCorrection();
    _o.standingEnabled = this.standingEnabled();
    _o.standingUpperLegAngle = this.standingUpperLegAngle();
    _o.standingLowerLegAngle = this.standingLowerLegAngle();
    _o.standingFootAngle = this.standingFootAngle();
    _o.sittingEnabled = this.sittingEnabled();
    _o.sittingUpperLegAngle = this.sittingUpperLegAngle();
    _o.sittingLowerLegAngle = this.sittingLowerLegAngle();
    _o.sittingFootAngle = this.sittingFootAngle();
    _o.flatEnabled = this.flatEnabled();
    _o.flatUpperLegAngle = this.flatUpperLegAngle();
    _o.flatLowerLegAngle = this.flatLowerLegAngle();
    _o.flatFootAngle = this.flatFootAngle();
    _o.setupComplete = this.setupComplete();
  }
};
var StayAlignedSettingsT = class {
  constructor(enabled = false, extraYawCorrection = false, hideYawCorrection = false, standingEnabled = false, standingUpperLegAngle = 0, standingLowerLegAngle = 0, standingFootAngle = 0, sittingEnabled = false, sittingUpperLegAngle = 0, sittingLowerLegAngle = 0, sittingFootAngle = 0, flatEnabled = false, flatUpperLegAngle = 0, flatLowerLegAngle = 0, flatFootAngle = 0, setupComplete = false) {
    this.enabled = enabled;
    this.extraYawCorrection = extraYawCorrection;
    this.hideYawCorrection = hideYawCorrection;
    this.standingEnabled = standingEnabled;
    this.standingUpperLegAngle = standingUpperLegAngle;
    this.standingLowerLegAngle = standingLowerLegAngle;
    this.standingFootAngle = standingFootAngle;
    this.sittingEnabled = sittingEnabled;
    this.sittingUpperLegAngle = sittingUpperLegAngle;
    this.sittingLowerLegAngle = sittingLowerLegAngle;
    this.sittingFootAngle = sittingFootAngle;
    this.flatEnabled = flatEnabled;
    this.flatUpperLegAngle = flatUpperLegAngle;
    this.flatLowerLegAngle = flatLowerLegAngle;
    this.flatFootAngle = flatFootAngle;
    this.setupComplete = setupComplete;
  }
  enabled;
  extraYawCorrection;
  hideYawCorrection;
  standingEnabled;
  standingUpperLegAngle;
  standingLowerLegAngle;
  standingFootAngle;
  sittingEnabled;
  sittingUpperLegAngle;
  sittingLowerLegAngle;
  sittingFootAngle;
  flatEnabled;
  flatUpperLegAngle;
  flatLowerLegAngle;
  flatFootAngle;
  setupComplete;
  pack(builder) {
    return StayAlignedSettings.createStayAlignedSettings(
      builder,
      this.enabled,
      this.extraYawCorrection,
      this.hideYawCorrection,
      this.standingEnabled,
      this.standingUpperLegAngle,
      this.standingLowerLegAngle,
      this.standingFootAngle,
      this.sittingEnabled,
      this.sittingUpperLegAngle,
      this.sittingLowerLegAngle,
      this.sittingFootAngle,
      this.flatEnabled,
      this.flatUpperLegAngle,
      this.flatLowerLegAngle,
      this.flatFootAngle,
      this.setupComplete
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/steam-vrtrackers-setting.ts
var flatbuffers50 = __toESM(require_js(), 1);
var SteamVRTrackersSetting = class _SteamVRTrackersSetting {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSteamVRTrackersSetting(bb, obj) {
    return (obj || new _SteamVRTrackersSetting()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSteamVRTrackersSetting(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers50.SIZE_PREFIX_LENGTH);
    return (obj || new _SteamVRTrackersSetting()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  waist() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  chest() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  automaticTrackerToggle() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  leftFoot() {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  rightFoot() {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  leftKnee() {
    const offset = this.bb.__offset(this.bb_pos, 22);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  rightKnee() {
    const offset = this.bb.__offset(this.bb_pos, 24);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  leftElbow() {
    const offset = this.bb.__offset(this.bb_pos, 26);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  rightElbow() {
    const offset = this.bb.__offset(this.bb_pos, 28);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  leftHand() {
    const offset = this.bb.__offset(this.bb_pos, 30);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  rightHand() {
    const offset = this.bb.__offset(this.bb_pos, 32);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startSteamVRTrackersSetting(builder) {
    builder.startObject(15);
  }
  static addWaist(builder, waist) {
    builder.addFieldInt8(0, +waist, 0);
  }
  static addChest(builder, chest) {
    builder.addFieldInt8(1, +chest, 0);
  }
  static addAutomaticTrackerToggle(builder, automaticTrackerToggle) {
    builder.addFieldInt8(6, +automaticTrackerToggle, 0);
  }
  static addLeftFoot(builder, leftFoot) {
    builder.addFieldInt8(7, +leftFoot, 0);
  }
  static addRightFoot(builder, rightFoot) {
    builder.addFieldInt8(8, +rightFoot, 0);
  }
  static addLeftKnee(builder, leftKnee) {
    builder.addFieldInt8(9, +leftKnee, 0);
  }
  static addRightKnee(builder, rightKnee) {
    builder.addFieldInt8(10, +rightKnee, 0);
  }
  static addLeftElbow(builder, leftElbow) {
    builder.addFieldInt8(11, +leftElbow, 0);
  }
  static addRightElbow(builder, rightElbow) {
    builder.addFieldInt8(12, +rightElbow, 0);
  }
  static addLeftHand(builder, leftHand) {
    builder.addFieldInt8(13, +leftHand, 0);
  }
  static addRightHand(builder, rightHand) {
    builder.addFieldInt8(14, +rightHand, 0);
  }
  static endSteamVRTrackersSetting(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSteamVRTrackersSetting(builder, waist, chest, automaticTrackerToggle, leftFoot, rightFoot, leftKnee, rightKnee, leftElbow, rightElbow, leftHand, rightHand) {
    _SteamVRTrackersSetting.startSteamVRTrackersSetting(builder);
    _SteamVRTrackersSetting.addWaist(builder, waist);
    _SteamVRTrackersSetting.addChest(builder, chest);
    _SteamVRTrackersSetting.addAutomaticTrackerToggle(builder, automaticTrackerToggle);
    _SteamVRTrackersSetting.addLeftFoot(builder, leftFoot);
    _SteamVRTrackersSetting.addRightFoot(builder, rightFoot);
    _SteamVRTrackersSetting.addLeftKnee(builder, leftKnee);
    _SteamVRTrackersSetting.addRightKnee(builder, rightKnee);
    _SteamVRTrackersSetting.addLeftElbow(builder, leftElbow);
    _SteamVRTrackersSetting.addRightElbow(builder, rightElbow);
    _SteamVRTrackersSetting.addLeftHand(builder, leftHand);
    _SteamVRTrackersSetting.addRightHand(builder, rightHand);
    return _SteamVRTrackersSetting.endSteamVRTrackersSetting(builder);
  }
  unpack() {
    return new SteamVRTrackersSettingT(
      this.waist(),
      this.chest(),
      this.automaticTrackerToggle(),
      this.leftFoot(),
      this.rightFoot(),
      this.leftKnee(),
      this.rightKnee(),
      this.leftElbow(),
      this.rightElbow(),
      this.leftHand(),
      this.rightHand()
    );
  }
  unpackTo(_o) {
    _o.waist = this.waist();
    _o.chest = this.chest();
    _o.automaticTrackerToggle = this.automaticTrackerToggle();
    _o.leftFoot = this.leftFoot();
    _o.rightFoot = this.rightFoot();
    _o.leftKnee = this.leftKnee();
    _o.rightKnee = this.rightKnee();
    _o.leftElbow = this.leftElbow();
    _o.rightElbow = this.rightElbow();
    _o.leftHand = this.leftHand();
    _o.rightHand = this.rightHand();
  }
};
var SteamVRTrackersSettingT = class {
  constructor(waist = false, chest = false, automaticTrackerToggle = false, leftFoot = false, rightFoot = false, leftKnee = false, rightKnee = false, leftElbow = false, rightElbow = false, leftHand = false, rightHand = false) {
    this.waist = waist;
    this.chest = chest;
    this.automaticTrackerToggle = automaticTrackerToggle;
    this.leftFoot = leftFoot;
    this.rightFoot = rightFoot;
    this.leftKnee = leftKnee;
    this.rightKnee = rightKnee;
    this.leftElbow = leftElbow;
    this.rightElbow = rightElbow;
    this.leftHand = leftHand;
    this.rightHand = rightHand;
  }
  waist;
  chest;
  automaticTrackerToggle;
  leftFoot;
  rightFoot;
  leftKnee;
  rightKnee;
  leftElbow;
  rightElbow;
  leftHand;
  rightHand;
  pack(builder) {
    return SteamVRTrackersSetting.createSteamVRTrackersSetting(
      builder,
      this.waist,
      this.chest,
      this.automaticTrackerToggle,
      this.leftFoot,
      this.rightFoot,
      this.leftKnee,
      this.rightKnee,
      this.leftElbow,
      this.rightElbow,
      this.leftHand,
      this.rightHand
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tap-detection-settings.ts
var flatbuffers51 = __toESM(require_js(), 1);
var TapDetectionSettings = class _TapDetectionSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTapDetectionSettings(bb, obj) {
    return (obj || new _TapDetectionSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTapDetectionSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers51.SIZE_PREFIX_LENGTH);
    return (obj || new _TapDetectionSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  fullResetDelay() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  fullResetEnabled() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  fullResetTaps() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : null;
  }
  yawResetDelay() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  yawResetEnabled() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  yawResetTaps() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : null;
  }
  mountingResetDelay() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  mountingResetEnabled() {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  mountingResetTaps() {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : null;
  }
  /**
   * If true, disables reset behavior of tap detection and sends a
   * TapDetectionSetupNotification, each time 2 taps are detected on any tracker
   */
  setupMode() {
    const offset = this.bb.__offset(this.bb_pos, 22);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  numberTrackersOverThreshold() {
    const offset = this.bb.__offset(this.bb_pos, 24);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : null;
  }
  yawResetTracker() {
    const offset = this.bb.__offset(this.bb_pos, 26);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : null;
  }
  fullResetTracker() {
    const offset = this.bb.__offset(this.bb_pos, 28);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : null;
  }
  mountingResetTracker() {
    const offset = this.bb.__offset(this.bb_pos, 30);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : null;
  }
  static startTapDetectionSettings(builder) {
    builder.startObject(14);
  }
  static addFullResetDelay(builder, fullResetDelay) {
    builder.addFieldFloat32(0, fullResetDelay, 0);
  }
  static addFullResetEnabled(builder, fullResetEnabled) {
    builder.addFieldInt8(1, +fullResetEnabled, 0);
  }
  static addFullResetTaps(builder, fullResetTaps) {
    builder.addFieldInt8(2, fullResetTaps, 0);
  }
  static addYawResetDelay(builder, yawResetDelay) {
    builder.addFieldFloat32(3, yawResetDelay, 0);
  }
  static addYawResetEnabled(builder, yawResetEnabled) {
    builder.addFieldInt8(4, +yawResetEnabled, 0);
  }
  static addYawResetTaps(builder, yawResetTaps) {
    builder.addFieldInt8(5, yawResetTaps, 0);
  }
  static addMountingResetDelay(builder, mountingResetDelay) {
    builder.addFieldFloat32(6, mountingResetDelay, 0);
  }
  static addMountingResetEnabled(builder, mountingResetEnabled) {
    builder.addFieldInt8(7, +mountingResetEnabled, 0);
  }
  static addMountingResetTaps(builder, mountingResetTaps) {
    builder.addFieldInt8(8, mountingResetTaps, 0);
  }
  static addSetupMode(builder, setupMode) {
    builder.addFieldInt8(9, +setupMode, 0);
  }
  static addNumberTrackersOverThreshold(builder, numberTrackersOverThreshold) {
    builder.addFieldInt8(10, numberTrackersOverThreshold, 0);
  }
  static addYawResetTracker(builder, yawResetTracker) {
    builder.addFieldInt8(11, yawResetTracker, 0);
  }
  static addFullResetTracker(builder, fullResetTracker) {
    builder.addFieldInt8(12, fullResetTracker, 0);
  }
  static addMountingResetTracker(builder, mountingResetTracker) {
    builder.addFieldInt8(13, mountingResetTracker, 0);
  }
  static endTapDetectionSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTapDetectionSettings(builder, fullResetDelay, fullResetEnabled, fullResetTaps, yawResetDelay, yawResetEnabled, yawResetTaps, mountingResetDelay, mountingResetEnabled, mountingResetTaps, setupMode, numberTrackersOverThreshold, yawResetTracker, fullResetTracker, mountingResetTracker) {
    _TapDetectionSettings.startTapDetectionSettings(builder);
    if (fullResetDelay !== null)
      _TapDetectionSettings.addFullResetDelay(builder, fullResetDelay);
    if (fullResetEnabled !== null)
      _TapDetectionSettings.addFullResetEnabled(builder, fullResetEnabled);
    if (fullResetTaps !== null)
      _TapDetectionSettings.addFullResetTaps(builder, fullResetTaps);
    if (yawResetDelay !== null)
      _TapDetectionSettings.addYawResetDelay(builder, yawResetDelay);
    if (yawResetEnabled !== null)
      _TapDetectionSettings.addYawResetEnabled(builder, yawResetEnabled);
    if (yawResetTaps !== null)
      _TapDetectionSettings.addYawResetTaps(builder, yawResetTaps);
    if (mountingResetDelay !== null)
      _TapDetectionSettings.addMountingResetDelay(builder, mountingResetDelay);
    if (mountingResetEnabled !== null)
      _TapDetectionSettings.addMountingResetEnabled(builder, mountingResetEnabled);
    if (mountingResetTaps !== null)
      _TapDetectionSettings.addMountingResetTaps(builder, mountingResetTaps);
    if (setupMode !== null)
      _TapDetectionSettings.addSetupMode(builder, setupMode);
    if (numberTrackersOverThreshold !== null)
      _TapDetectionSettings.addNumberTrackersOverThreshold(builder, numberTrackersOverThreshold);
    if (yawResetTracker !== null)
      _TapDetectionSettings.addYawResetTracker(builder, yawResetTracker);
    if (fullResetTracker !== null)
      _TapDetectionSettings.addFullResetTracker(builder, fullResetTracker);
    if (mountingResetTracker !== null)
      _TapDetectionSettings.addMountingResetTracker(builder, mountingResetTracker);
    return _TapDetectionSettings.endTapDetectionSettings(builder);
  }
  unpack() {
    return new TapDetectionSettingsT(
      this.fullResetDelay(),
      this.fullResetEnabled(),
      this.fullResetTaps(),
      this.yawResetDelay(),
      this.yawResetEnabled(),
      this.yawResetTaps(),
      this.mountingResetDelay(),
      this.mountingResetEnabled(),
      this.mountingResetTaps(),
      this.setupMode(),
      this.numberTrackersOverThreshold(),
      this.yawResetTracker(),
      this.fullResetTracker(),
      this.mountingResetTracker()
    );
  }
  unpackTo(_o) {
    _o.fullResetDelay = this.fullResetDelay();
    _o.fullResetEnabled = this.fullResetEnabled();
    _o.fullResetTaps = this.fullResetTaps();
    _o.yawResetDelay = this.yawResetDelay();
    _o.yawResetEnabled = this.yawResetEnabled();
    _o.yawResetTaps = this.yawResetTaps();
    _o.mountingResetDelay = this.mountingResetDelay();
    _o.mountingResetEnabled = this.mountingResetEnabled();
    _o.mountingResetTaps = this.mountingResetTaps();
    _o.setupMode = this.setupMode();
    _o.numberTrackersOverThreshold = this.numberTrackersOverThreshold();
    _o.yawResetTracker = this.yawResetTracker();
    _o.fullResetTracker = this.fullResetTracker();
    _o.mountingResetTracker = this.mountingResetTracker();
  }
};
var TapDetectionSettingsT = class {
  constructor(fullResetDelay = null, fullResetEnabled = null, fullResetTaps = null, yawResetDelay = null, yawResetEnabled = null, yawResetTaps = null, mountingResetDelay = null, mountingResetEnabled = null, mountingResetTaps = null, setupMode = null, numberTrackersOverThreshold = null, yawResetTracker = null, fullResetTracker = null, mountingResetTracker = null) {
    this.fullResetDelay = fullResetDelay;
    this.fullResetEnabled = fullResetEnabled;
    this.fullResetTaps = fullResetTaps;
    this.yawResetDelay = yawResetDelay;
    this.yawResetEnabled = yawResetEnabled;
    this.yawResetTaps = yawResetTaps;
    this.mountingResetDelay = mountingResetDelay;
    this.mountingResetEnabled = mountingResetEnabled;
    this.mountingResetTaps = mountingResetTaps;
    this.setupMode = setupMode;
    this.numberTrackersOverThreshold = numberTrackersOverThreshold;
    this.yawResetTracker = yawResetTracker;
    this.fullResetTracker = fullResetTracker;
    this.mountingResetTracker = mountingResetTracker;
  }
  fullResetDelay;
  fullResetEnabled;
  fullResetTaps;
  yawResetDelay;
  yawResetEnabled;
  yawResetTaps;
  mountingResetDelay;
  mountingResetEnabled;
  mountingResetTaps;
  setupMode;
  numberTrackersOverThreshold;
  yawResetTracker;
  fullResetTracker;
  mountingResetTracker;
  pack(builder) {
    return TapDetectionSettings.createTapDetectionSettings(
      builder,
      this.fullResetDelay,
      this.fullResetEnabled,
      this.fullResetTaps,
      this.yawResetDelay,
      this.yawResetEnabled,
      this.yawResetTaps,
      this.mountingResetDelay,
      this.mountingResetEnabled,
      this.mountingResetTaps,
      this.setupMode,
      this.numberTrackersOverThreshold,
      this.yawResetTracker,
      this.fullResetTracker,
      this.mountingResetTracker
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/timeout-settings.ts
var flatbuffers52 = __toESM(require_js(), 1);
var TimeoutSettings = class _TimeoutSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTimeoutSettings(bb, obj) {
    return (obj || new _TimeoutSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTimeoutSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers52.SIZE_PREFIX_LENGTH);
    return (obj || new _TimeoutSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  duration() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  static startTimeoutSettings(builder) {
    builder.startObject(1);
  }
  static addDuration(builder, duration) {
    builder.addFieldFloat32(0, duration, 0);
  }
  static endTimeoutSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTimeoutSettings(builder, duration) {
    _TimeoutSettings.startTimeoutSettings(builder);
    _TimeoutSettings.addDuration(builder, duration);
    return _TimeoutSettings.endTimeoutSettings(builder);
  }
  unpack() {
    return new TimeoutSettingsT(
      this.duration()
    );
  }
  unpackTo(_o) {
    _o.duration = this.duration();
  }
};
var TimeoutSettingsT = class {
  constructor(duration = 0) {
    this.duration = duration;
  }
  duration;
  pack(builder) {
    return TimeoutSettings.createTimeoutSettings(
      builder,
      this.duration
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/vmcoscsettings.ts
var flatbuffers53 = __toESM(require_js(), 1);
var VMCOSCSettings = class _VMCOSCSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsVMCOSCSettings(bb, obj) {
    return (obj || new _VMCOSCSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsVMCOSCSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers53.SIZE_PREFIX_LENGTH);
    return (obj || new _VMCOSCSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  oscSettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new OSCSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  anchorHip() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  mirrorTracking() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startVMCOSCSettings(builder) {
    builder.startObject(4);
  }
  static addOscSettings(builder, oscSettingsOffset) {
    builder.addFieldOffset(0, oscSettingsOffset, 0);
  }
  static addAnchorHip(builder, anchorHip) {
    builder.addFieldInt8(2, +anchorHip, 0);
  }
  static addMirrorTracking(builder, mirrorTracking) {
    builder.addFieldInt8(3, +mirrorTracking, 0);
  }
  static endVMCOSCSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createVMCOSCSettings(builder, oscSettingsOffset, anchorHip, mirrorTracking) {
    _VMCOSCSettings.startVMCOSCSettings(builder);
    _VMCOSCSettings.addOscSettings(builder, oscSettingsOffset);
    _VMCOSCSettings.addAnchorHip(builder, anchorHip);
    _VMCOSCSettings.addMirrorTracking(builder, mirrorTracking);
    return _VMCOSCSettings.endVMCOSCSettings(builder);
  }
  unpack() {
    return new VMCOSCSettingsT(
      this.oscSettings() !== null ? this.oscSettings().unpack() : null,
      this.anchorHip(),
      this.mirrorTracking()
    );
  }
  unpackTo(_o) {
    _o.oscSettings = this.oscSettings() !== null ? this.oscSettings().unpack() : null;
    _o.anchorHip = this.anchorHip();
    _o.mirrorTracking = this.mirrorTracking();
  }
};
var VMCOSCSettingsT = class {
  constructor(oscSettings = null, anchorHip = false, mirrorTracking = false) {
    this.oscSettings = oscSettings;
    this.anchorHip = anchorHip;
    this.mirrorTracking = mirrorTracking;
  }
  oscSettings;
  anchorHip;
  mirrorTracking;
  pack(builder) {
    const oscSettings = this.oscSettings !== null ? this.oscSettings.pack(builder) : 0;
    return VMCOSCSettings.createVMCOSCSettings(
      builder,
      oscSettings,
      this.anchorHip,
      this.mirrorTracking
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/vrcoscsettings.ts
var flatbuffers55 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/osctrackers-setting.ts
var flatbuffers54 = __toESM(require_js(), 1);
var OSCTrackersSetting = class _OSCTrackersSetting {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsOSCTrackersSetting(bb, obj) {
    return (obj || new _OSCTrackersSetting()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsOSCTrackersSetting(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers54.SIZE_PREFIX_LENGTH);
    return (obj || new _OSCTrackersSetting()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  head() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  chest() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  waist() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  knees() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  feet() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  elbows() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  hands() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startOSCTrackersSetting(builder) {
    builder.startObject(7);
  }
  static addHead(builder, head) {
    builder.addFieldInt8(0, +head, 0);
  }
  static addChest(builder, chest) {
    builder.addFieldInt8(1, +chest, 0);
  }
  static addWaist(builder, waist) {
    builder.addFieldInt8(2, +waist, 0);
  }
  static addKnees(builder, knees) {
    builder.addFieldInt8(3, +knees, 0);
  }
  static addFeet(builder, feet) {
    builder.addFieldInt8(4, +feet, 0);
  }
  static addElbows(builder, elbows) {
    builder.addFieldInt8(5, +elbows, 0);
  }
  static addHands(builder, hands) {
    builder.addFieldInt8(6, +hands, 0);
  }
  static endOSCTrackersSetting(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createOSCTrackersSetting(builder, head, chest, waist, knees, feet, elbows, hands) {
    _OSCTrackersSetting.startOSCTrackersSetting(builder);
    _OSCTrackersSetting.addHead(builder, head);
    _OSCTrackersSetting.addChest(builder, chest);
    _OSCTrackersSetting.addWaist(builder, waist);
    _OSCTrackersSetting.addKnees(builder, knees);
    _OSCTrackersSetting.addFeet(builder, feet);
    _OSCTrackersSetting.addElbows(builder, elbows);
    _OSCTrackersSetting.addHands(builder, hands);
    return _OSCTrackersSetting.endOSCTrackersSetting(builder);
  }
  unpack() {
    return new OSCTrackersSettingT(
      this.head(),
      this.chest(),
      this.waist(),
      this.knees(),
      this.feet(),
      this.elbows(),
      this.hands()
    );
  }
  unpackTo(_o) {
    _o.head = this.head();
    _o.chest = this.chest();
    _o.waist = this.waist();
    _o.knees = this.knees();
    _o.feet = this.feet();
    _o.elbows = this.elbows();
    _o.hands = this.hands();
  }
};
var OSCTrackersSettingT = class {
  constructor(head = false, chest = false, waist = false, knees = false, feet = false, elbows = false, hands = false) {
    this.head = head;
    this.chest = chest;
    this.waist = waist;
    this.knees = knees;
    this.feet = feet;
    this.elbows = elbows;
    this.hands = hands;
  }
  head;
  chest;
  waist;
  knees;
  feet;
  elbows;
  hands;
  pack(builder) {
    return OSCTrackersSetting.createOSCTrackersSetting(
      builder,
      this.head,
      this.chest,
      this.waist,
      this.knees,
      this.feet,
      this.elbows,
      this.hands
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/vrcoscsettings.ts
var VRCOSCSettings = class _VRCOSCSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsVRCOSCSettings(bb, obj) {
    return (obj || new _VRCOSCSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsVRCOSCSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers55.SIZE_PREFIX_LENGTH);
    return (obj || new _VRCOSCSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  oscSettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new OSCSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  trackers(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? (obj || new OSCTrackersSetting()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  oscqueryEnabled() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startVRCOSCSettings(builder) {
    builder.startObject(3);
  }
  static addOscSettings(builder, oscSettingsOffset) {
    builder.addFieldOffset(0, oscSettingsOffset, 0);
  }
  static addTrackers(builder, trackersOffset) {
    builder.addFieldOffset(1, trackersOffset, 0);
  }
  static addOscqueryEnabled(builder, oscqueryEnabled) {
    builder.addFieldInt8(2, +oscqueryEnabled, 0);
  }
  static endVRCOSCSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new VRCOSCSettingsT(
      this.oscSettings() !== null ? this.oscSettings().unpack() : null,
      this.trackers() !== null ? this.trackers().unpack() : null,
      this.oscqueryEnabled()
    );
  }
  unpackTo(_o) {
    _o.oscSettings = this.oscSettings() !== null ? this.oscSettings().unpack() : null;
    _o.trackers = this.trackers() !== null ? this.trackers().unpack() : null;
    _o.oscqueryEnabled = this.oscqueryEnabled();
  }
};
var VRCOSCSettingsT = class {
  constructor(oscSettings = null, trackers = null, oscqueryEnabled = false) {
    this.oscSettings = oscSettings;
    this.trackers = trackers;
    this.oscqueryEnabled = oscqueryEnabled;
  }
  oscSettings;
  trackers;
  oscqueryEnabled;
  pack(builder) {
    const oscSettings = this.oscSettings !== null ? this.oscSettings.pack(builder) : 0;
    const trackers = this.trackers !== null ? this.trackers.pack(builder) : 0;
    VRCOSCSettings.startVRCOSCSettings(builder);
    VRCOSCSettings.addOscSettings(builder, oscSettings);
    VRCOSCSettings.addTrackers(builder, trackers);
    VRCOSCSettings.addOscqueryEnabled(builder, this.oscqueryEnabled);
    return VRCOSCSettings.endVRCOSCSettings(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/vrmsettings.ts
var flatbuffers56 = __toESM(require_js(), 1);
var VRMSettings = class _VRMSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsVRMSettings(bb, obj) {
    return (obj || new _VRMSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsVRMSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers56.SIZE_PREFIX_LENGTH);
    return (obj || new _VRMSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  vrmJson(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startVRMSettings(builder) {
    builder.startObject(1);
  }
  static addVrmJson(builder, vrmJsonOffset) {
    builder.addFieldOffset(0, vrmJsonOffset, 0);
  }
  static endVRMSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createVRMSettings(builder, vrmJsonOffset) {
    _VRMSettings.startVRMSettings(builder);
    _VRMSettings.addVrmJson(builder, vrmJsonOffset);
    return _VRMSettings.endVRMSettings(builder);
  }
  unpack() {
    return new VRMSettingsT(
      this.vrmJson()
    );
  }
  unpackTo(_o) {
    _o.vrmJson = this.vrmJson();
  }
};
var VRMSettingsT = class {
  constructor(vrmJson = null) {
    this.vrmJson = vrmJson;
  }
  vrmJson;
  pack(builder) {
    const vrmJson = this.vrmJson !== null ? builder.createString(this.vrmJson) : 0;
    return VRMSettings.createVRMSettings(
      builder,
      vrmJson
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/velocity-settings.ts
var flatbuffers57 = __toESM(require_js(), 1);
var VelocitySettings = class _VelocitySettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsVelocitySettings(bb, obj) {
    return (obj || new _VelocitySettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsVelocitySettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers57.SIZE_PREFIX_LENGTH);
    return (obj || new _VelocitySettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  sendDerivedVelocity() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startVelocitySettings(builder) {
    builder.startObject(1);
  }
  static addSendDerivedVelocity(builder, sendDerivedVelocity) {
    builder.addFieldInt8(0, +sendDerivedVelocity, 0);
  }
  static endVelocitySettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createVelocitySettings(builder, sendDerivedVelocity) {
    _VelocitySettings.startVelocitySettings(builder);
    _VelocitySettings.addSendDerivedVelocity(builder, sendDerivedVelocity);
    return _VelocitySettings.endVelocitySettings(builder);
  }
  unpack() {
    return new VelocitySettingsT(
      this.sendDerivedVelocity()
    );
  }
  unpackTo(_o) {
    _o.sendDerivedVelocity = this.sendDerivedVelocity();
  }
};
var VelocitySettingsT = class {
  constructor(sendDerivedVelocity = false) {
    this.sendDerivedVelocity = sendDerivedVelocity;
  }
  sendDerivedVelocity;
  pack(builder) {
    return VelocitySettings.createVelocitySettings(
      builder,
      this.sendDerivedVelocity
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/settings/model-settings.ts
var flatbuffers62 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/settings/leg-tweaks-settings.ts
var flatbuffers58 = __toESM(require_js(), 1);
var LegTweaksSettings = class _LegTweaksSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsLegTweaksSettings(bb, obj) {
    return (obj || new _LegTweaksSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsLegTweaksSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers58.SIZE_PREFIX_LENGTH);
    return (obj || new _LegTweaksSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  correctionStrength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  static startLegTweaksSettings(builder) {
    builder.startObject(1);
  }
  static addCorrectionStrength(builder, correctionStrength) {
    builder.addFieldFloat32(0, correctionStrength, 0);
  }
  static endLegTweaksSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createLegTweaksSettings(builder, correctionStrength) {
    _LegTweaksSettings.startLegTweaksSettings(builder);
    if (correctionStrength !== null)
      _LegTweaksSettings.addCorrectionStrength(builder, correctionStrength);
    return _LegTweaksSettings.endLegTweaksSettings(builder);
  }
  unpack() {
    return new LegTweaksSettingsT(
      this.correctionStrength()
    );
  }
  unpackTo(_o) {
    _o.correctionStrength = this.correctionStrength();
  }
};
var LegTweaksSettingsT = class {
  constructor(correctionStrength = null) {
    this.correctionStrength = correctionStrength;
  }
  correctionStrength;
  pack(builder) {
    return LegTweaksSettings.createLegTweaksSettings(
      builder,
      this.correctionStrength
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/settings/model-ratios.ts
var flatbuffers59 = __toESM(require_js(), 1);
var ModelRatios = class _ModelRatios {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsModelRatios(bb, obj) {
    return (obj || new _ModelRatios()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsModelRatios(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers59.SIZE_PREFIX_LENGTH);
    return (obj || new _ModelRatios()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  imputeWaistFromChestHip() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  imputeWaistFromChestLegs() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  imputeHipFromChestLegs() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  imputeHipFromWaistLegs() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  /**
   * Hip's yaw and roll is set to the average of legs when 1.0
   */
  interpHipLegs() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  /**
   * Knee trackers' yaw and roll is set to the lower leg's when 1.0
   */
  interpKneeTrackerAnkle() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  /**
   * Upper leg's yaw and roll is set to the lower leg's when 1.0
   */
  interpKneeAnkle() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  static startModelRatios(builder) {
    builder.startObject(7);
  }
  static addImputeWaistFromChestHip(builder, imputeWaistFromChestHip) {
    builder.addFieldFloat32(0, imputeWaistFromChestHip, 0);
  }
  static addImputeWaistFromChestLegs(builder, imputeWaistFromChestLegs) {
    builder.addFieldFloat32(1, imputeWaistFromChestLegs, 0);
  }
  static addImputeHipFromChestLegs(builder, imputeHipFromChestLegs) {
    builder.addFieldFloat32(2, imputeHipFromChestLegs, 0);
  }
  static addImputeHipFromWaistLegs(builder, imputeHipFromWaistLegs) {
    builder.addFieldFloat32(3, imputeHipFromWaistLegs, 0);
  }
  static addInterpHipLegs(builder, interpHipLegs) {
    builder.addFieldFloat32(4, interpHipLegs, 0);
  }
  static addInterpKneeTrackerAnkle(builder, interpKneeTrackerAnkle) {
    builder.addFieldFloat32(5, interpKneeTrackerAnkle, 0);
  }
  static addInterpKneeAnkle(builder, interpKneeAnkle) {
    builder.addFieldFloat32(6, interpKneeAnkle, 0);
  }
  static endModelRatios(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createModelRatios(builder, imputeWaistFromChestHip, imputeWaistFromChestLegs, imputeHipFromChestLegs, imputeHipFromWaistLegs, interpHipLegs, interpKneeTrackerAnkle, interpKneeAnkle) {
    _ModelRatios.startModelRatios(builder);
    if (imputeWaistFromChestHip !== null)
      _ModelRatios.addImputeWaistFromChestHip(builder, imputeWaistFromChestHip);
    if (imputeWaistFromChestLegs !== null)
      _ModelRatios.addImputeWaistFromChestLegs(builder, imputeWaistFromChestLegs);
    if (imputeHipFromChestLegs !== null)
      _ModelRatios.addImputeHipFromChestLegs(builder, imputeHipFromChestLegs);
    if (imputeHipFromWaistLegs !== null)
      _ModelRatios.addImputeHipFromWaistLegs(builder, imputeHipFromWaistLegs);
    if (interpHipLegs !== null)
      _ModelRatios.addInterpHipLegs(builder, interpHipLegs);
    if (interpKneeTrackerAnkle !== null)
      _ModelRatios.addInterpKneeTrackerAnkle(builder, interpKneeTrackerAnkle);
    if (interpKneeAnkle !== null)
      _ModelRatios.addInterpKneeAnkle(builder, interpKneeAnkle);
    return _ModelRatios.endModelRatios(builder);
  }
  unpack() {
    return new ModelRatiosT(
      this.imputeWaistFromChestHip(),
      this.imputeWaistFromChestLegs(),
      this.imputeHipFromChestLegs(),
      this.imputeHipFromWaistLegs(),
      this.interpHipLegs(),
      this.interpKneeTrackerAnkle(),
      this.interpKneeAnkle()
    );
  }
  unpackTo(_o) {
    _o.imputeWaistFromChestHip = this.imputeWaistFromChestHip();
    _o.imputeWaistFromChestLegs = this.imputeWaistFromChestLegs();
    _o.imputeHipFromChestLegs = this.imputeHipFromChestLegs();
    _o.imputeHipFromWaistLegs = this.imputeHipFromWaistLegs();
    _o.interpHipLegs = this.interpHipLegs();
    _o.interpKneeTrackerAnkle = this.interpKneeTrackerAnkle();
    _o.interpKneeAnkle = this.interpKneeAnkle();
  }
};
var ModelRatiosT = class {
  constructor(imputeWaistFromChestHip = null, imputeWaistFromChestLegs = null, imputeHipFromChestLegs = null, imputeHipFromWaistLegs = null, interpHipLegs = null, interpKneeTrackerAnkle = null, interpKneeAnkle = null) {
    this.imputeWaistFromChestHip = imputeWaistFromChestHip;
    this.imputeWaistFromChestLegs = imputeWaistFromChestLegs;
    this.imputeHipFromChestLegs = imputeHipFromChestLegs;
    this.imputeHipFromWaistLegs = imputeHipFromWaistLegs;
    this.interpHipLegs = interpHipLegs;
    this.interpKneeTrackerAnkle = interpKneeTrackerAnkle;
    this.interpKneeAnkle = interpKneeAnkle;
  }
  imputeWaistFromChestHip;
  imputeWaistFromChestLegs;
  imputeHipFromChestLegs;
  imputeHipFromWaistLegs;
  interpHipLegs;
  interpKneeTrackerAnkle;
  interpKneeAnkle;
  pack(builder) {
    return ModelRatios.createModelRatios(
      builder,
      this.imputeWaistFromChestHip,
      this.imputeWaistFromChestLegs,
      this.imputeHipFromChestLegs,
      this.imputeHipFromWaistLegs,
      this.interpHipLegs,
      this.interpKneeTrackerAnkle,
      this.interpKneeAnkle
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/settings/model-toggles.ts
var flatbuffers60 = __toESM(require_js(), 1);
var ModelToggles = class _ModelToggles {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsModelToggles(bb, obj) {
    return (obj || new _ModelToggles()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsModelToggles(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers60.SIZE_PREFIX_LENGTH);
    return (obj || new _ModelToggles()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  extendedSpine() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  extendedPelvis() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  extendedKnee() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  forceArmsFromHmd() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  floorClip() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  skatingCorrection() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  toeSnap() {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  footPlant() {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  selfLocalization() {
    const offset = this.bb.__offset(this.bb_pos, 22);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  usePosition() {
    const offset = this.bb.__offset(this.bb_pos, 24);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  enforceConstraints() {
    const offset = this.bb.__offset(this.bb_pos, 26);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  correctConstraints() {
    const offset = this.bb.__offset(this.bb_pos, 28);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  static startModelToggles(builder) {
    builder.startObject(13);
  }
  static addExtendedSpine(builder, extendedSpine) {
    builder.addFieldInt8(0, +extendedSpine, 0);
  }
  static addExtendedPelvis(builder, extendedPelvis) {
    builder.addFieldInt8(1, +extendedPelvis, 0);
  }
  static addExtendedKnee(builder, extendedKnee) {
    builder.addFieldInt8(2, +extendedKnee, 0);
  }
  static addForceArmsFromHmd(builder, forceArmsFromHmd) {
    builder.addFieldInt8(3, +forceArmsFromHmd, 0);
  }
  static addFloorClip(builder, floorClip) {
    builder.addFieldInt8(4, +floorClip, 0);
  }
  static addSkatingCorrection(builder, skatingCorrection) {
    builder.addFieldInt8(5, +skatingCorrection, 0);
  }
  static addToeSnap(builder, toeSnap) {
    builder.addFieldInt8(7, +toeSnap, 0);
  }
  static addFootPlant(builder, footPlant) {
    builder.addFieldInt8(8, +footPlant, 0);
  }
  static addSelfLocalization(builder, selfLocalization) {
    builder.addFieldInt8(9, +selfLocalization, 0);
  }
  static addUsePosition(builder, usePosition) {
    builder.addFieldInt8(10, +usePosition, 0);
  }
  static addEnforceConstraints(builder, enforceConstraints) {
    builder.addFieldInt8(11, +enforceConstraints, 0);
  }
  static addCorrectConstraints(builder, correctConstraints) {
    builder.addFieldInt8(12, +correctConstraints, 0);
  }
  static endModelToggles(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createModelToggles(builder, extendedSpine, extendedPelvis, extendedKnee, forceArmsFromHmd, floorClip, skatingCorrection, toeSnap, footPlant, selfLocalization, usePosition, enforceConstraints, correctConstraints) {
    _ModelToggles.startModelToggles(builder);
    if (extendedSpine !== null)
      _ModelToggles.addExtendedSpine(builder, extendedSpine);
    if (extendedPelvis !== null)
      _ModelToggles.addExtendedPelvis(builder, extendedPelvis);
    if (extendedKnee !== null)
      _ModelToggles.addExtendedKnee(builder, extendedKnee);
    if (forceArmsFromHmd !== null)
      _ModelToggles.addForceArmsFromHmd(builder, forceArmsFromHmd);
    if (floorClip !== null)
      _ModelToggles.addFloorClip(builder, floorClip);
    if (skatingCorrection !== null)
      _ModelToggles.addSkatingCorrection(builder, skatingCorrection);
    if (toeSnap !== null)
      _ModelToggles.addToeSnap(builder, toeSnap);
    if (footPlant !== null)
      _ModelToggles.addFootPlant(builder, footPlant);
    if (selfLocalization !== null)
      _ModelToggles.addSelfLocalization(builder, selfLocalization);
    if (usePosition !== null)
      _ModelToggles.addUsePosition(builder, usePosition);
    if (enforceConstraints !== null)
      _ModelToggles.addEnforceConstraints(builder, enforceConstraints);
    if (correctConstraints !== null)
      _ModelToggles.addCorrectConstraints(builder, correctConstraints);
    return _ModelToggles.endModelToggles(builder);
  }
  unpack() {
    return new ModelTogglesT(
      this.extendedSpine(),
      this.extendedPelvis(),
      this.extendedKnee(),
      this.forceArmsFromHmd(),
      this.floorClip(),
      this.skatingCorrection(),
      this.toeSnap(),
      this.footPlant(),
      this.selfLocalization(),
      this.usePosition(),
      this.enforceConstraints(),
      this.correctConstraints()
    );
  }
  unpackTo(_o) {
    _o.extendedSpine = this.extendedSpine();
    _o.extendedPelvis = this.extendedPelvis();
    _o.extendedKnee = this.extendedKnee();
    _o.forceArmsFromHmd = this.forceArmsFromHmd();
    _o.floorClip = this.floorClip();
    _o.skatingCorrection = this.skatingCorrection();
    _o.toeSnap = this.toeSnap();
    _o.footPlant = this.footPlant();
    _o.selfLocalization = this.selfLocalization();
    _o.usePosition = this.usePosition();
    _o.enforceConstraints = this.enforceConstraints();
    _o.correctConstraints = this.correctConstraints();
  }
};
var ModelTogglesT = class {
  constructor(extendedSpine = null, extendedPelvis = null, extendedKnee = null, forceArmsFromHmd = null, floorClip = null, skatingCorrection = null, toeSnap = null, footPlant = null, selfLocalization = null, usePosition = null, enforceConstraints = null, correctConstraints = null) {
    this.extendedSpine = extendedSpine;
    this.extendedPelvis = extendedPelvis;
    this.extendedKnee = extendedKnee;
    this.forceArmsFromHmd = forceArmsFromHmd;
    this.floorClip = floorClip;
    this.skatingCorrection = skatingCorrection;
    this.toeSnap = toeSnap;
    this.footPlant = footPlant;
    this.selfLocalization = selfLocalization;
    this.usePosition = usePosition;
    this.enforceConstraints = enforceConstraints;
    this.correctConstraints = correctConstraints;
  }
  extendedSpine;
  extendedPelvis;
  extendedKnee;
  forceArmsFromHmd;
  floorClip;
  skatingCorrection;
  toeSnap;
  footPlant;
  selfLocalization;
  usePosition;
  enforceConstraints;
  correctConstraints;
  pack(builder) {
    return ModelToggles.createModelToggles(
      builder,
      this.extendedSpine,
      this.extendedPelvis,
      this.extendedKnee,
      this.forceArmsFromHmd,
      this.floorClip,
      this.skatingCorrection,
      this.toeSnap,
      this.footPlant,
      this.selfLocalization,
      this.usePosition,
      this.enforceConstraints,
      this.correctConstraints
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/settings/skeleton-height.ts
var flatbuffers61 = __toESM(require_js(), 1);
var SkeletonHeight = class _SkeletonHeight {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSkeletonHeight(bb, obj) {
    return (obj || new _SkeletonHeight()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSkeletonHeight(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers61.SIZE_PREFIX_LENGTH);
    return (obj || new _SkeletonHeight()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  hmdHeight() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  floorHeight() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  static startSkeletonHeight(builder) {
    builder.startObject(2);
  }
  static addHmdHeight(builder, hmdHeight) {
    builder.addFieldFloat32(0, hmdHeight, 0);
  }
  static addFloorHeight(builder, floorHeight) {
    builder.addFieldFloat32(1, floorHeight, 0);
  }
  static endSkeletonHeight(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSkeletonHeight(builder, hmdHeight, floorHeight) {
    _SkeletonHeight.startSkeletonHeight(builder);
    if (hmdHeight !== null)
      _SkeletonHeight.addHmdHeight(builder, hmdHeight);
    if (floorHeight !== null)
      _SkeletonHeight.addFloorHeight(builder, floorHeight);
    return _SkeletonHeight.endSkeletonHeight(builder);
  }
  unpack() {
    return new SkeletonHeightT(
      this.hmdHeight(),
      this.floorHeight()
    );
  }
  unpackTo(_o) {
    _o.hmdHeight = this.hmdHeight();
    _o.floorHeight = this.floorHeight();
  }
};
var SkeletonHeightT = class {
  constructor(hmdHeight = null, floorHeight = null) {
    this.hmdHeight = hmdHeight;
    this.floorHeight = floorHeight;
  }
  hmdHeight;
  floorHeight;
  pack(builder) {
    return SkeletonHeight.createSkeletonHeight(
      builder,
      this.hmdHeight,
      this.floorHeight
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/settings/model-settings.ts
var ModelSettings = class _ModelSettings {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsModelSettings(bb, obj) {
    return (obj || new _ModelSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsModelSettings(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers62.SIZE_PREFIX_LENGTH);
    return (obj || new _ModelSettings()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  toggles(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new ModelToggles()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  ratios(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? (obj || new ModelRatios()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  legTweaks(obj) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? (obj || new LegTweaksSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  skeletonHeight(obj) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? (obj || new SkeletonHeight()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startModelSettings(builder) {
    builder.startObject(4);
  }
  static addToggles(builder, togglesOffset) {
    builder.addFieldOffset(0, togglesOffset, 0);
  }
  static addRatios(builder, ratiosOffset) {
    builder.addFieldOffset(1, ratiosOffset, 0);
  }
  static addLegTweaks(builder, legTweaksOffset) {
    builder.addFieldOffset(2, legTweaksOffset, 0);
  }
  static addSkeletonHeight(builder, skeletonHeightOffset) {
    builder.addFieldOffset(3, skeletonHeightOffset, 0);
  }
  static endModelSettings(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new ModelSettingsT(
      this.toggles() !== null ? this.toggles().unpack() : null,
      this.ratios() !== null ? this.ratios().unpack() : null,
      this.legTweaks() !== null ? this.legTweaks().unpack() : null,
      this.skeletonHeight() !== null ? this.skeletonHeight().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.toggles = this.toggles() !== null ? this.toggles().unpack() : null;
    _o.ratios = this.ratios() !== null ? this.ratios().unpack() : null;
    _o.legTweaks = this.legTweaks() !== null ? this.legTweaks().unpack() : null;
    _o.skeletonHeight = this.skeletonHeight() !== null ? this.skeletonHeight().unpack() : null;
  }
};
var ModelSettingsT = class {
  constructor(toggles = null, ratios = null, legTweaks = null, skeletonHeight = null) {
    this.toggles = toggles;
    this.ratios = ratios;
    this.legTweaks = legTweaks;
    this.skeletonHeight = skeletonHeight;
  }
  toggles;
  ratios;
  legTweaks;
  skeletonHeight;
  pack(builder) {
    const toggles = this.toggles !== null ? this.toggles.pack(builder) : 0;
    const ratios = this.ratios !== null ? this.ratios.pack(builder) : 0;
    const legTweaks = this.legTweaks !== null ? this.legTweaks.pack(builder) : 0;
    const skeletonHeight = this.skeletonHeight !== null ? this.skeletonHeight.pack(builder) : 0;
    ModelSettings.startModelSettings(builder);
    ModelSettings.addToggles(builder, toggles);
    ModelSettings.addRatios(builder, ratios);
    ModelSettings.addLegTweaks(builder, legTweaks);
    ModelSettings.addSkeletonHeight(builder, skeletonHeight);
    return ModelSettings.endModelSettings(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/change-settings-request.ts
var ChangeSettingsRequest = class _ChangeSettingsRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsChangeSettingsRequest(bb, obj) {
    return (obj || new _ChangeSettingsRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsChangeSettingsRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers63.SIZE_PREFIX_LENGTH);
    return (obj || new _ChangeSettingsRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  steamVrTrackers(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new SteamVRTrackersSetting()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  filtering(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? (obj || new FilteringSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  driftCompensation(obj) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? (obj || new DriftCompensationSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  oscRouter(obj) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? (obj || new OSCRouterSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  vrcOsc(obj) {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? (obj || new VRCOSCSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  vmcOsc(obj) {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? (obj || new VMCOSCSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  modelSettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? (obj || new ModelSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  tapDetectionSettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? (obj || new TapDetectionSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  autoBoneSettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? (obj || new AutoBoneSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  resetsSettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 22);
    return offset ? (obj || new ResetsSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  stayAligned(obj) {
    const offset = this.bb.__offset(this.bb_pos, 24);
    return offset ? (obj || new StayAlignedSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  hidSettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 26);
    return offset ? (obj || new HIDSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  timeout(obj) {
    const offset = this.bb.__offset(this.bb_pos, 28);
    return offset ? (obj || new TimeoutSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  velocitySettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 30);
    return offset ? (obj || new VelocitySettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  vrm(obj) {
    const offset = this.bb.__offset(this.bb_pos, 32);
    return offset ? (obj || new VRMSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startChangeSettingsRequest(builder) {
    builder.startObject(15);
  }
  static addSteamVrTrackers(builder, steamVrTrackersOffset) {
    builder.addFieldOffset(0, steamVrTrackersOffset, 0);
  }
  static addFiltering(builder, filteringOffset) {
    builder.addFieldOffset(1, filteringOffset, 0);
  }
  static addDriftCompensation(builder, driftCompensationOffset) {
    builder.addFieldOffset(2, driftCompensationOffset, 0);
  }
  static addOscRouter(builder, oscRouterOffset) {
    builder.addFieldOffset(3, oscRouterOffset, 0);
  }
  static addVrcOsc(builder, vrcOscOffset) {
    builder.addFieldOffset(4, vrcOscOffset, 0);
  }
  static addVmcOsc(builder, vmcOscOffset) {
    builder.addFieldOffset(5, vmcOscOffset, 0);
  }
  static addModelSettings(builder, modelSettingsOffset) {
    builder.addFieldOffset(6, modelSettingsOffset, 0);
  }
  static addTapDetectionSettings(builder, tapDetectionSettingsOffset) {
    builder.addFieldOffset(7, tapDetectionSettingsOffset, 0);
  }
  static addAutoBoneSettings(builder, autoBoneSettingsOffset) {
    builder.addFieldOffset(8, autoBoneSettingsOffset, 0);
  }
  static addResetsSettings(builder, resetsSettingsOffset) {
    builder.addFieldOffset(9, resetsSettingsOffset, 0);
  }
  static addStayAligned(builder, stayAlignedOffset) {
    builder.addFieldOffset(10, stayAlignedOffset, 0);
  }
  static addHidSettings(builder, hidSettingsOffset) {
    builder.addFieldOffset(11, hidSettingsOffset, 0);
  }
  static addTimeout(builder, timeoutOffset) {
    builder.addFieldOffset(12, timeoutOffset, 0);
  }
  static addVelocitySettings(builder, velocitySettingsOffset) {
    builder.addFieldOffset(13, velocitySettingsOffset, 0);
  }
  static addVrm(builder, vrmOffset) {
    builder.addFieldOffset(14, vrmOffset, 0);
  }
  static endChangeSettingsRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new ChangeSettingsRequestT(
      this.steamVrTrackers() !== null ? this.steamVrTrackers().unpack() : null,
      this.filtering() !== null ? this.filtering().unpack() : null,
      this.driftCompensation() !== null ? this.driftCompensation().unpack() : null,
      this.oscRouter() !== null ? this.oscRouter().unpack() : null,
      this.vrcOsc() !== null ? this.vrcOsc().unpack() : null,
      this.vmcOsc() !== null ? this.vmcOsc().unpack() : null,
      this.modelSettings() !== null ? this.modelSettings().unpack() : null,
      this.tapDetectionSettings() !== null ? this.tapDetectionSettings().unpack() : null,
      this.autoBoneSettings() !== null ? this.autoBoneSettings().unpack() : null,
      this.resetsSettings() !== null ? this.resetsSettings().unpack() : null,
      this.stayAligned() !== null ? this.stayAligned().unpack() : null,
      this.hidSettings() !== null ? this.hidSettings().unpack() : null,
      this.timeout() !== null ? this.timeout().unpack() : null,
      this.velocitySettings() !== null ? this.velocitySettings().unpack() : null,
      this.vrm() !== null ? this.vrm().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.steamVrTrackers = this.steamVrTrackers() !== null ? this.steamVrTrackers().unpack() : null;
    _o.filtering = this.filtering() !== null ? this.filtering().unpack() : null;
    _o.driftCompensation = this.driftCompensation() !== null ? this.driftCompensation().unpack() : null;
    _o.oscRouter = this.oscRouter() !== null ? this.oscRouter().unpack() : null;
    _o.vrcOsc = this.vrcOsc() !== null ? this.vrcOsc().unpack() : null;
    _o.vmcOsc = this.vmcOsc() !== null ? this.vmcOsc().unpack() : null;
    _o.modelSettings = this.modelSettings() !== null ? this.modelSettings().unpack() : null;
    _o.tapDetectionSettings = this.tapDetectionSettings() !== null ? this.tapDetectionSettings().unpack() : null;
    _o.autoBoneSettings = this.autoBoneSettings() !== null ? this.autoBoneSettings().unpack() : null;
    _o.resetsSettings = this.resetsSettings() !== null ? this.resetsSettings().unpack() : null;
    _o.stayAligned = this.stayAligned() !== null ? this.stayAligned().unpack() : null;
    _o.hidSettings = this.hidSettings() !== null ? this.hidSettings().unpack() : null;
    _o.timeout = this.timeout() !== null ? this.timeout().unpack() : null;
    _o.velocitySettings = this.velocitySettings() !== null ? this.velocitySettings().unpack() : null;
    _o.vrm = this.vrm() !== null ? this.vrm().unpack() : null;
  }
};
var ChangeSettingsRequestT = class {
  constructor(steamVrTrackers = null, filtering = null, driftCompensation = null, oscRouter = null, vrcOsc = null, vmcOsc = null, modelSettings = null, tapDetectionSettings = null, autoBoneSettings = null, resetsSettings = null, stayAligned = null, hidSettings = null, timeout2 = null, velocitySettings = null, vrm = null) {
    this.steamVrTrackers = steamVrTrackers;
    this.filtering = filtering;
    this.driftCompensation = driftCompensation;
    this.oscRouter = oscRouter;
    this.vrcOsc = vrcOsc;
    this.vmcOsc = vmcOsc;
    this.modelSettings = modelSettings;
    this.tapDetectionSettings = tapDetectionSettings;
    this.autoBoneSettings = autoBoneSettings;
    this.resetsSettings = resetsSettings;
    this.stayAligned = stayAligned;
    this.hidSettings = hidSettings;
    this.timeout = timeout2;
    this.velocitySettings = velocitySettings;
    this.vrm = vrm;
  }
  steamVrTrackers;
  filtering;
  driftCompensation;
  oscRouter;
  vrcOsc;
  vmcOsc;
  modelSettings;
  tapDetectionSettings;
  autoBoneSettings;
  resetsSettings;
  stayAligned;
  hidSettings;
  timeout;
  velocitySettings;
  vrm;
  pack(builder) {
    const steamVrTrackers = this.steamVrTrackers !== null ? this.steamVrTrackers.pack(builder) : 0;
    const filtering = this.filtering !== null ? this.filtering.pack(builder) : 0;
    const driftCompensation = this.driftCompensation !== null ? this.driftCompensation.pack(builder) : 0;
    const oscRouter = this.oscRouter !== null ? this.oscRouter.pack(builder) : 0;
    const vrcOsc = this.vrcOsc !== null ? this.vrcOsc.pack(builder) : 0;
    const vmcOsc = this.vmcOsc !== null ? this.vmcOsc.pack(builder) : 0;
    const modelSettings = this.modelSettings !== null ? this.modelSettings.pack(builder) : 0;
    const tapDetectionSettings = this.tapDetectionSettings !== null ? this.tapDetectionSettings.pack(builder) : 0;
    const autoBoneSettings = this.autoBoneSettings !== null ? this.autoBoneSettings.pack(builder) : 0;
    const resetsSettings = this.resetsSettings !== null ? this.resetsSettings.pack(builder) : 0;
    const stayAligned = this.stayAligned !== null ? this.stayAligned.pack(builder) : 0;
    const hidSettings = this.hidSettings !== null ? this.hidSettings.pack(builder) : 0;
    const timeout2 = this.timeout !== null ? this.timeout.pack(builder) : 0;
    const velocitySettings = this.velocitySettings !== null ? this.velocitySettings.pack(builder) : 0;
    const vrm = this.vrm !== null ? this.vrm.pack(builder) : 0;
    ChangeSettingsRequest.startChangeSettingsRequest(builder);
    ChangeSettingsRequest.addSteamVrTrackers(builder, steamVrTrackers);
    ChangeSettingsRequest.addFiltering(builder, filtering);
    ChangeSettingsRequest.addDriftCompensation(builder, driftCompensation);
    ChangeSettingsRequest.addOscRouter(builder, oscRouter);
    ChangeSettingsRequest.addVrcOsc(builder, vrcOsc);
    ChangeSettingsRequest.addVmcOsc(builder, vmcOsc);
    ChangeSettingsRequest.addModelSettings(builder, modelSettings);
    ChangeSettingsRequest.addTapDetectionSettings(builder, tapDetectionSettings);
    ChangeSettingsRequest.addAutoBoneSettings(builder, autoBoneSettings);
    ChangeSettingsRequest.addResetsSettings(builder, resetsSettings);
    ChangeSettingsRequest.addStayAligned(builder, stayAligned);
    ChangeSettingsRequest.addHidSettings(builder, hidSettings);
    ChangeSettingsRequest.addTimeout(builder, timeout2);
    ChangeSettingsRequest.addVelocitySettings(builder, velocitySettings);
    ChangeSettingsRequest.addVrm(builder, vrm);
    return ChangeSettingsRequest.endChangeSettingsRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/change-skeleton-config-request.ts
var flatbuffers64 = __toESM(require_js(), 1);
var ChangeSkeletonConfigRequest = class _ChangeSkeletonConfigRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsChangeSkeletonConfigRequest(bb, obj) {
    return (obj || new _ChangeSkeletonConfigRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsChangeSkeletonConfigRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers64.SIZE_PREFIX_LENGTH);
    return (obj || new _ChangeSkeletonConfigRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  bone() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  value() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  static startChangeSkeletonConfigRequest(builder) {
    builder.startObject(2);
  }
  static addBone(builder, bone) {
    builder.addFieldInt8(0, bone, 0 /* NONE */);
  }
  static addValue(builder, value) {
    builder.addFieldFloat32(1, value, 0);
  }
  static endChangeSkeletonConfigRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createChangeSkeletonConfigRequest(builder, bone, value) {
    _ChangeSkeletonConfigRequest.startChangeSkeletonConfigRequest(builder);
    _ChangeSkeletonConfigRequest.addBone(builder, bone);
    _ChangeSkeletonConfigRequest.addValue(builder, value);
    return _ChangeSkeletonConfigRequest.endChangeSkeletonConfigRequest(builder);
  }
  unpack() {
    return new ChangeSkeletonConfigRequestT(
      this.bone(),
      this.value()
    );
  }
  unpackTo(_o) {
    _o.bone = this.bone();
    _o.value = this.value();
  }
};
var ChangeSkeletonConfigRequestT = class {
  constructor(bone = 0 /* NONE */, value = 0) {
    this.bone = bone;
    this.value = value;
  }
  bone;
  value;
  pack(builder) {
    return ChangeSkeletonConfigRequest.createChangeSkeletonConfigRequest(
      builder,
      this.bone,
      this.value
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/clear-drift-compensation-request.ts
var flatbuffers65 = __toESM(require_js(), 1);
var ClearDriftCompensationRequest = class _ClearDriftCompensationRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsClearDriftCompensationRequest(bb, obj) {
    return (obj || new _ClearDriftCompensationRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsClearDriftCompensationRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers65.SIZE_PREFIX_LENGTH);
    return (obj || new _ClearDriftCompensationRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startClearDriftCompensationRequest(builder) {
    builder.startObject(0);
  }
  static endClearDriftCompensationRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createClearDriftCompensationRequest(builder) {
    _ClearDriftCompensationRequest.startClearDriftCompensationRequest(builder);
    return _ClearDriftCompensationRequest.endClearDriftCompensationRequest(builder);
  }
  unpack() {
    return new ClearDriftCompensationRequestT();
  }
  unpackTo(_o) {
  }
};
var ClearDriftCompensationRequestT = class {
  constructor() {
  }
  pack(builder) {
    return ClearDriftCompensationRequest.createClearDriftCompensationRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/clear-mounting-reset-request.ts
var flatbuffers66 = __toESM(require_js(), 1);
var ClearMountingResetRequest = class _ClearMountingResetRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsClearMountingResetRequest(bb, obj) {
    return (obj || new _ClearMountingResetRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsClearMountingResetRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers66.SIZE_PREFIX_LENGTH);
    return (obj || new _ClearMountingResetRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startClearMountingResetRequest(builder) {
    builder.startObject(0);
  }
  static endClearMountingResetRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createClearMountingResetRequest(builder) {
    _ClearMountingResetRequest.startClearMountingResetRequest(builder);
    return _ClearMountingResetRequest.endClearMountingResetRequest(builder);
  }
  unpack() {
    return new ClearMountingResetRequestT();
  }
  unpackTo(_o) {
  }
};
var ClearMountingResetRequestT = class {
  constructor() {
  }
  pack(builder) {
    return ClearMountingResetRequest.createClearMountingResetRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/close-serial-request.ts
var flatbuffers67 = __toESM(require_js(), 1);
var CloseSerialRequest = class _CloseSerialRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsCloseSerialRequest(bb, obj) {
    return (obj || new _CloseSerialRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsCloseSerialRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers67.SIZE_PREFIX_LENGTH);
    return (obj || new _CloseSerialRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startCloseSerialRequest(builder) {
    builder.startObject(0);
  }
  static endCloseSerialRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createCloseSerialRequest(builder) {
    _CloseSerialRequest.startCloseSerialRequest(builder);
    return _CloseSerialRequest.endCloseSerialRequest(builder);
  }
  unpack() {
    return new CloseSerialRequestT();
  }
  unpackTo(_o) {
  }
};
var CloseSerialRequestT = class {
  constructor() {
  }
  pack(builder) {
    return CloseSerialRequest.createCloseSerialRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/detect-stay-aligned-relaxed-pose-request.ts
var flatbuffers68 = __toESM(require_js(), 1);
var DetectStayAlignedRelaxedPoseRequest = class _DetectStayAlignedRelaxedPoseRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsDetectStayAlignedRelaxedPoseRequest(bb, obj) {
    return (obj || new _DetectStayAlignedRelaxedPoseRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsDetectStayAlignedRelaxedPoseRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers68.SIZE_PREFIX_LENGTH);
    return (obj || new _DetectStayAlignedRelaxedPoseRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  pose() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* STANDING */;
  }
  static startDetectStayAlignedRelaxedPoseRequest(builder) {
    builder.startObject(1);
  }
  static addPose(builder, pose) {
    builder.addFieldInt8(0, pose, 0 /* STANDING */);
  }
  static endDetectStayAlignedRelaxedPoseRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createDetectStayAlignedRelaxedPoseRequest(builder, pose) {
    _DetectStayAlignedRelaxedPoseRequest.startDetectStayAlignedRelaxedPoseRequest(builder);
    _DetectStayAlignedRelaxedPoseRequest.addPose(builder, pose);
    return _DetectStayAlignedRelaxedPoseRequest.endDetectStayAlignedRelaxedPoseRequest(builder);
  }
  unpack() {
    return new DetectStayAlignedRelaxedPoseRequestT(
      this.pose()
    );
  }
  unpackTo(_o) {
    _o.pose = this.pose();
  }
};
var DetectStayAlignedRelaxedPoseRequestT = class {
  constructor(pose = 0 /* STANDING */) {
    this.pose = pose;
  }
  pose;
  pack(builder) {
    return DetectStayAlignedRelaxedPoseRequest.createDetectStayAlignedRelaxedPoseRequest(
      builder,
      this.pose
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/enable-stay-aligned-request.ts
var flatbuffers69 = __toESM(require_js(), 1);
var EnableStayAlignedRequest = class _EnableStayAlignedRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsEnableStayAlignedRequest(bb, obj) {
    return (obj || new _EnableStayAlignedRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsEnableStayAlignedRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers69.SIZE_PREFIX_LENGTH);
    return (obj || new _EnableStayAlignedRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  enable() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startEnableStayAlignedRequest(builder) {
    builder.startObject(1);
  }
  static addEnable(builder, enable) {
    builder.addFieldInt8(0, +enable, 0);
  }
  static endEnableStayAlignedRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createEnableStayAlignedRequest(builder, enable) {
    _EnableStayAlignedRequest.startEnableStayAlignedRequest(builder);
    _EnableStayAlignedRequest.addEnable(builder, enable);
    return _EnableStayAlignedRequest.endEnableStayAlignedRequest(builder);
  }
  unpack() {
    return new EnableStayAlignedRequestT(
      this.enable()
    );
  }
  unpackTo(_o) {
    _o.enable = this.enable();
  }
};
var EnableStayAlignedRequestT = class {
  constructor(enable = false) {
    this.enable = enable;
  }
  enable;
  pack(builder) {
    return EnableStayAlignedRequest.createEnableStayAlignedRequest(
      builder,
      this.enable
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/enable-steam-vrdriver-request.ts
var flatbuffers70 = __toESM(require_js(), 1);
var EnableSteamVRDriverRequest = class _EnableSteamVRDriverRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsEnableSteamVRDriverRequest(bb, obj) {
    return (obj || new _EnableSteamVRDriverRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsEnableSteamVRDriverRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers70.SIZE_PREFIX_LENGTH);
    return (obj || new _EnableSteamVRDriverRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startEnableSteamVRDriverRequest(builder) {
    builder.startObject(0);
  }
  static endEnableSteamVRDriverRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createEnableSteamVRDriverRequest(builder) {
    _EnableSteamVRDriverRequest.startEnableSteamVRDriverRequest(builder);
    return _EnableSteamVRDriverRequest.endEnableSteamVRDriverRequest(builder);
  }
  unpack() {
    return new EnableSteamVRDriverRequestT();
  }
  unpackTo(_o) {
  }
};
var EnableSteamVRDriverRequestT = class {
  constructor() {
  }
  pack(builder) {
    return EnableSteamVRDriverRequest.createEnableSteamVRDriverRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/firmware-update-request.ts
var flatbuffers75 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/otafirmware-update.ts
var flatbuffers72 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/firmware-part.ts
var flatbuffers71 = __toESM(require_js(), 1);
var FirmwarePart = class _FirmwarePart {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsFirmwarePart(bb, obj) {
    return (obj || new _FirmwarePart()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsFirmwarePart(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers71.SIZE_PREFIX_LENGTH);
    return (obj || new _FirmwarePart()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  url(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  /**
   * Offset of the firmware, used when flashing to the mcu, it indicates where to write this file in memory
   * Will be ignored in the case of OTA flashing
   */
  offset() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readUint32(this.bb_pos + offset) : 0;
  }
  digest(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startFirmwarePart(builder) {
    builder.startObject(3);
  }
  static addUrl(builder, urlOffset) {
    builder.addFieldOffset(0, urlOffset, 0);
  }
  static addOffset(builder, offset) {
    builder.addFieldInt32(1, offset, 0);
  }
  static addDigest(builder, digestOffset) {
    builder.addFieldOffset(2, digestOffset, 0);
  }
  static endFirmwarePart(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createFirmwarePart(builder, urlOffset, offset, digestOffset) {
    _FirmwarePart.startFirmwarePart(builder);
    _FirmwarePart.addUrl(builder, urlOffset);
    _FirmwarePart.addOffset(builder, offset);
    _FirmwarePart.addDigest(builder, digestOffset);
    return _FirmwarePart.endFirmwarePart(builder);
  }
  unpack() {
    return new FirmwarePartT(
      this.url(),
      this.offset(),
      this.digest()
    );
  }
  unpackTo(_o) {
    _o.url = this.url();
    _o.offset = this.offset();
    _o.digest = this.digest();
  }
};
var FirmwarePartT = class {
  constructor(url2 = null, offset = 0, digest = null) {
    this.url = url2;
    this.offset = offset;
    this.digest = digest;
  }
  url;
  offset;
  digest;
  pack(builder) {
    const url2 = this.url !== null ? builder.createString(this.url) : 0;
    const digest = this.digest !== null ? builder.createString(this.digest) : 0;
    return FirmwarePart.createFirmwarePart(
      builder,
      url2,
      this.offset,
      digest
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/otafirmware-update.ts
var OTAFirmwareUpdate = class _OTAFirmwareUpdate {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsOTAFirmwareUpdate(bb, obj) {
    return (obj || new _OTAFirmwareUpdate()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsOTAFirmwareUpdate(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers72.SIZE_PREFIX_LENGTH);
    return (obj || new _OTAFirmwareUpdate()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  /**
   * id of the device, this refer to the actual DeviceId from the protocol
   */
  deviceId(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new DeviceId()).__init(this.bb_pos + offset, this.bb) : null;
  }
  /**
   * A table containing the url and offset of the firmware bin file
   */
  firmwarePart(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? (obj || new FirmwarePart()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startOTAFirmwareUpdate(builder) {
    builder.startObject(2);
  }
  static addDeviceId(builder, deviceIdOffset) {
    builder.addFieldStruct(0, deviceIdOffset, 0);
  }
  static addFirmwarePart(builder, firmwarePartOffset) {
    builder.addFieldOffset(1, firmwarePartOffset, 0);
  }
  static endOTAFirmwareUpdate(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new OTAFirmwareUpdateT(
      this.deviceId() !== null ? this.deviceId().unpack() : null,
      this.firmwarePart() !== null ? this.firmwarePart().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.deviceId = this.deviceId() !== null ? this.deviceId().unpack() : null;
    _o.firmwarePart = this.firmwarePart() !== null ? this.firmwarePart().unpack() : null;
  }
};
var OTAFirmwareUpdateT = class {
  constructor(deviceId = null, firmwarePart = null) {
    this.deviceId = deviceId;
    this.firmwarePart = firmwarePart;
  }
  deviceId;
  firmwarePart;
  pack(builder) {
    const firmwarePart = this.firmwarePart !== null ? this.firmwarePart.pack(builder) : 0;
    OTAFirmwareUpdate.startOTAFirmwareUpdate(builder);
    OTAFirmwareUpdate.addDeviceId(builder, this.deviceId !== null ? this.deviceId.pack(builder) : 0);
    OTAFirmwareUpdate.addFirmwarePart(builder, firmwarePart);
    return OTAFirmwareUpdate.endOTAFirmwareUpdate(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/serial-firmware-update.ts
var flatbuffers74 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/serial-device-port.ts
var flatbuffers73 = __toESM(require_js(), 1);
var SerialDevicePort = class _SerialDevicePort {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSerialDevicePort(bb, obj) {
    return (obj || new _SerialDevicePort()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSerialDevicePort(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers73.SIZE_PREFIX_LENGTH);
    return (obj || new _SerialDevicePort()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  port(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startSerialDevicePort(builder) {
    builder.startObject(1);
  }
  static addPort(builder, portOffset) {
    builder.addFieldOffset(0, portOffset, 0);
  }
  static endSerialDevicePort(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSerialDevicePort(builder, portOffset) {
    _SerialDevicePort.startSerialDevicePort(builder);
    _SerialDevicePort.addPort(builder, portOffset);
    return _SerialDevicePort.endSerialDevicePort(builder);
  }
  unpack() {
    return new SerialDevicePortT(
      this.port()
    );
  }
  unpackTo(_o) {
    _o.port = this.port();
  }
};
var SerialDevicePortT = class {
  constructor(port = null) {
    this.port = port;
  }
  port;
  pack(builder) {
    const port = this.port !== null ? builder.createString(this.port) : 0;
    return SerialDevicePort.createSerialDevicePort(
      builder,
      port
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/serial-firmware-update.ts
var SerialFirmwareUpdate = class _SerialFirmwareUpdate {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSerialFirmwareUpdate(bb, obj) {
    return (obj || new _SerialFirmwareUpdate()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSerialFirmwareUpdate(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers74.SIZE_PREFIX_LENGTH);
    return (obj || new _SerialFirmwareUpdate()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  /**
   * id of the device, this refer to a serial port id
   */
  deviceId(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new SerialDevicePort()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  /**
   * Will make the server ask for the tracker to be manually rebooted by the user
   * after the tracker is done flashing
   */
  needManualReboot() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  ssid(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  password(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  /**
   * A list of urls and offsets of the different firmware files to flash
   */
  firmwarePart(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? (obj || new FirmwarePart()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  firmwarePartLength() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startSerialFirmwareUpdate(builder) {
    builder.startObject(5);
  }
  static addDeviceId(builder, deviceIdOffset) {
    builder.addFieldOffset(0, deviceIdOffset, 0);
  }
  static addNeedManualReboot(builder, needManualReboot) {
    builder.addFieldInt8(1, +needManualReboot, 0);
  }
  static addSsid(builder, ssidOffset) {
    builder.addFieldOffset(2, ssidOffset, 0);
  }
  static addPassword(builder, passwordOffset) {
    builder.addFieldOffset(3, passwordOffset, 0);
  }
  static addFirmwarePart(builder, firmwarePartOffset) {
    builder.addFieldOffset(4, firmwarePartOffset, 0);
  }
  static createFirmwarePartVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startFirmwarePartVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endSerialFirmwareUpdate(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSerialFirmwareUpdate(builder, deviceIdOffset, needManualReboot, ssidOffset, passwordOffset, firmwarePartOffset) {
    _SerialFirmwareUpdate.startSerialFirmwareUpdate(builder);
    _SerialFirmwareUpdate.addDeviceId(builder, deviceIdOffset);
    _SerialFirmwareUpdate.addNeedManualReboot(builder, needManualReboot);
    _SerialFirmwareUpdate.addSsid(builder, ssidOffset);
    _SerialFirmwareUpdate.addPassword(builder, passwordOffset);
    _SerialFirmwareUpdate.addFirmwarePart(builder, firmwarePartOffset);
    return _SerialFirmwareUpdate.endSerialFirmwareUpdate(builder);
  }
  unpack() {
    return new SerialFirmwareUpdateT(
      this.deviceId() !== null ? this.deviceId().unpack() : null,
      this.needManualReboot(),
      this.ssid(),
      this.password(),
      this.bb.createObjList(this.firmwarePart.bind(this), this.firmwarePartLength())
    );
  }
  unpackTo(_o) {
    _o.deviceId = this.deviceId() !== null ? this.deviceId().unpack() : null;
    _o.needManualReboot = this.needManualReboot();
    _o.ssid = this.ssid();
    _o.password = this.password();
    _o.firmwarePart = this.bb.createObjList(this.firmwarePart.bind(this), this.firmwarePartLength());
  }
};
var SerialFirmwareUpdateT = class {
  constructor(deviceId = null, needManualReboot = false, ssid = null, password = null, firmwarePart = []) {
    this.deviceId = deviceId;
    this.needManualReboot = needManualReboot;
    this.ssid = ssid;
    this.password = password;
    this.firmwarePart = firmwarePart;
  }
  deviceId;
  needManualReboot;
  ssid;
  password;
  firmwarePart;
  pack(builder) {
    const deviceId = this.deviceId !== null ? this.deviceId.pack(builder) : 0;
    const ssid = this.ssid !== null ? builder.createString(this.ssid) : 0;
    const password = this.password !== null ? builder.createString(this.password) : 0;
    const firmwarePart = SerialFirmwareUpdate.createFirmwarePartVector(builder, builder.createObjectOffsetList(this.firmwarePart));
    return SerialFirmwareUpdate.createSerialFirmwareUpdate(
      builder,
      deviceId,
      this.needManualReboot,
      ssid,
      password,
      firmwarePart
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/firmware-update-method.ts
var FirmwareUpdateMethod = /* @__PURE__ */ ((FirmwareUpdateMethod2) => {
  FirmwareUpdateMethod2[FirmwareUpdateMethod2["NONE"] = 0] = "NONE";
  FirmwareUpdateMethod2[FirmwareUpdateMethod2["OTAFirmwareUpdate"] = 1] = "OTAFirmwareUpdate";
  FirmwareUpdateMethod2[FirmwareUpdateMethod2["SerialFirmwareUpdate"] = 2] = "SerialFirmwareUpdate";
  return FirmwareUpdateMethod2;
})(FirmwareUpdateMethod || {});
function unionToFirmwareUpdateMethod(type, accessor) {
  switch (FirmwareUpdateMethod[type]) {
    case "NONE":
      return null;
    case "OTAFirmwareUpdate":
      return accessor(new OTAFirmwareUpdate());
    case "SerialFirmwareUpdate":
      return accessor(new SerialFirmwareUpdate());
    default:
      return null;
  }
}

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/firmware-update-request.ts
var FirmwareUpdateRequest = class _FirmwareUpdateRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsFirmwareUpdateRequest(bb, obj) {
    return (obj || new _FirmwareUpdateRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsFirmwareUpdateRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers75.SIZE_PREFIX_LENGTH);
    return (obj || new _FirmwareUpdateRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  methodType() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  method(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__union(obj, this.bb_pos + offset) : null;
  }
  static startFirmwareUpdateRequest(builder) {
    builder.startObject(2);
  }
  static addMethodType(builder, methodType) {
    builder.addFieldInt8(0, methodType, 0 /* NONE */);
  }
  static addMethod(builder, methodOffset) {
    builder.addFieldOffset(1, methodOffset, 0);
  }
  static endFirmwareUpdateRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createFirmwareUpdateRequest(builder, methodType, methodOffset) {
    _FirmwareUpdateRequest.startFirmwareUpdateRequest(builder);
    _FirmwareUpdateRequest.addMethodType(builder, methodType);
    _FirmwareUpdateRequest.addMethod(builder, methodOffset);
    return _FirmwareUpdateRequest.endFirmwareUpdateRequest(builder);
  }
  unpack() {
    return new FirmwareUpdateRequestT(
      this.methodType(),
      (() => {
        const temp = unionToFirmwareUpdateMethod(this.methodType(), this.method.bind(this));
        if (temp === null) {
          return null;
        }
        return temp.unpack();
      })()
    );
  }
  unpackTo(_o) {
    _o.methodType = this.methodType();
    _o.method = (() => {
      const temp = unionToFirmwareUpdateMethod(this.methodType(), this.method.bind(this));
      if (temp === null) {
        return null;
      }
      return temp.unpack();
    })();
  }
};
var FirmwareUpdateRequestT = class {
  constructor(methodType = 0 /* NONE */, method = null) {
    this.methodType = methodType;
    this.method = method;
  }
  methodType;
  method;
  pack(builder) {
    const method = builder.createObjectOffset(this.method);
    return FirmwareUpdateRequest.createFirmwareUpdateRequest(
      builder,
      this.methodType,
      method
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/firmware-update-status-response.ts
var flatbuffers77 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/device-id-table.ts
var flatbuffers76 = __toESM(require_js(), 1);
var DeviceIdTable = class _DeviceIdTable {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsDeviceIdTable(bb, obj) {
    return (obj || new _DeviceIdTable()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsDeviceIdTable(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers76.SIZE_PREFIX_LENGTH);
    return (obj || new _DeviceIdTable()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  id(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new DeviceId()).__init(this.bb_pos + offset, this.bb) : null;
  }
  static startDeviceIdTable(builder) {
    builder.startObject(1);
  }
  static addId(builder, idOffset) {
    builder.addFieldStruct(0, idOffset, 0);
  }
  static endDeviceIdTable(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createDeviceIdTable(builder, idOffset) {
    _DeviceIdTable.startDeviceIdTable(builder);
    _DeviceIdTable.addId(builder, idOffset);
    return _DeviceIdTable.endDeviceIdTable(builder);
  }
  unpack() {
    return new DeviceIdTableT(
      this.id() !== null ? this.id().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.id = this.id() !== null ? this.id().unpack() : null;
  }
};
var DeviceIdTableT = class {
  constructor(id = null) {
    this.id = id;
  }
  id;
  pack(builder) {
    return DeviceIdTable.createDeviceIdTable(
      builder,
      this.id !== null ? this.id.pack(builder) : 0
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/firmware-update-device-id.ts
var FirmwareUpdateDeviceId = /* @__PURE__ */ ((FirmwareUpdateDeviceId2) => {
  FirmwareUpdateDeviceId2[FirmwareUpdateDeviceId2["NONE"] = 0] = "NONE";
  FirmwareUpdateDeviceId2[FirmwareUpdateDeviceId2["solarxr_protocol_datatypes_DeviceIdTable"] = 1] = "solarxr_protocol_datatypes_DeviceIdTable";
  FirmwareUpdateDeviceId2[FirmwareUpdateDeviceId2["SerialDevicePort"] = 2] = "SerialDevicePort";
  return FirmwareUpdateDeviceId2;
})(FirmwareUpdateDeviceId || {});
function unionToFirmwareUpdateDeviceId(type, accessor) {
  switch (FirmwareUpdateDeviceId[type]) {
    case "NONE":
      return null;
    case "solarxr_protocol_datatypes_DeviceIdTable":
      return accessor(new DeviceIdTable());
    case "SerialDevicePort":
      return accessor(new SerialDevicePort());
    default:
      return null;
  }
}

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/firmware-update-status-response.ts
var FirmwareUpdateStatusResponse = class _FirmwareUpdateStatusResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsFirmwareUpdateStatusResponse(bb, obj) {
    return (obj || new _FirmwareUpdateStatusResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsFirmwareUpdateStatusResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers77.SIZE_PREFIX_LENGTH);
    return (obj || new _FirmwareUpdateStatusResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  deviceIdType() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  deviceId(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__union(obj, this.bb_pos + offset) : null;
  }
  status() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* DOWNLOADING */;
  }
  /**
   * from 0 to 100
   */
  progress() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readInt8(this.bb_pos + offset) : 0;
  }
  static startFirmwareUpdateStatusResponse(builder) {
    builder.startObject(4);
  }
  static addDeviceIdType(builder, deviceIdType) {
    builder.addFieldInt8(0, deviceIdType, 0 /* NONE */);
  }
  static addDeviceId(builder, deviceIdOffset) {
    builder.addFieldOffset(1, deviceIdOffset, 0);
  }
  static addStatus(builder, status) {
    builder.addFieldInt8(2, status, 0 /* DOWNLOADING */);
  }
  static addProgress(builder, progress) {
    builder.addFieldInt8(3, progress, 0);
  }
  static endFirmwareUpdateStatusResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createFirmwareUpdateStatusResponse(builder, deviceIdType, deviceIdOffset, status, progress) {
    _FirmwareUpdateStatusResponse.startFirmwareUpdateStatusResponse(builder);
    _FirmwareUpdateStatusResponse.addDeviceIdType(builder, deviceIdType);
    _FirmwareUpdateStatusResponse.addDeviceId(builder, deviceIdOffset);
    _FirmwareUpdateStatusResponse.addStatus(builder, status);
    _FirmwareUpdateStatusResponse.addProgress(builder, progress);
    return _FirmwareUpdateStatusResponse.endFirmwareUpdateStatusResponse(builder);
  }
  unpack() {
    return new FirmwareUpdateStatusResponseT(
      this.deviceIdType(),
      (() => {
        const temp = unionToFirmwareUpdateDeviceId(this.deviceIdType(), this.deviceId.bind(this));
        if (temp === null) {
          return null;
        }
        return temp.unpack();
      })(),
      this.status(),
      this.progress()
    );
  }
  unpackTo(_o) {
    _o.deviceIdType = this.deviceIdType();
    _o.deviceId = (() => {
      const temp = unionToFirmwareUpdateDeviceId(this.deviceIdType(), this.deviceId.bind(this));
      if (temp === null) {
        return null;
      }
      return temp.unpack();
    })();
    _o.status = this.status();
    _o.progress = this.progress();
  }
};
var FirmwareUpdateStatusResponseT = class {
  constructor(deviceIdType = 0 /* NONE */, deviceId = null, status = 0 /* DOWNLOADING */, progress = 0) {
    this.deviceIdType = deviceIdType;
    this.deviceId = deviceId;
    this.status = status;
    this.progress = progress;
  }
  deviceIdType;
  deviceId;
  status;
  progress;
  pack(builder) {
    const deviceId = builder.createObjectOffset(this.deviceId);
    return FirmwareUpdateStatusResponse.createFirmwareUpdateStatusResponse(
      builder,
      this.deviceIdType,
      deviceId,
      this.status,
      this.progress
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/firmware-update-stop-queues-request.ts
var flatbuffers78 = __toESM(require_js(), 1);
var FirmwareUpdateStopQueuesRequest = class _FirmwareUpdateStopQueuesRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsFirmwareUpdateStopQueuesRequest(bb, obj) {
    return (obj || new _FirmwareUpdateStopQueuesRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsFirmwareUpdateStopQueuesRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers78.SIZE_PREFIX_LENGTH);
    return (obj || new _FirmwareUpdateStopQueuesRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startFirmwareUpdateStopQueuesRequest(builder) {
    builder.startObject(0);
  }
  static endFirmwareUpdateStopQueuesRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createFirmwareUpdateStopQueuesRequest(builder) {
    _FirmwareUpdateStopQueuesRequest.startFirmwareUpdateStopQueuesRequest(builder);
    return _FirmwareUpdateStopQueuesRequest.endFirmwareUpdateStopQueuesRequest(builder);
  }
  unpack() {
    return new FirmwareUpdateStopQueuesRequestT();
  }
  unpackTo(_o) {
  }
};
var FirmwareUpdateStopQueuesRequestT = class {
  constructor() {
  }
  pack(builder) {
    return FirmwareUpdateStopQueuesRequest.createFirmwareUpdateStopQueuesRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/forget-device-request.ts
var flatbuffers79 = __toESM(require_js(), 1);
var ForgetDeviceRequest = class _ForgetDeviceRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsForgetDeviceRequest(bb, obj) {
    return (obj || new _ForgetDeviceRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsForgetDeviceRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers79.SIZE_PREFIX_LENGTH);
    return (obj || new _ForgetDeviceRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  macAddress(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startForgetDeviceRequest(builder) {
    builder.startObject(1);
  }
  static addMacAddress(builder, macAddressOffset) {
    builder.addFieldOffset(0, macAddressOffset, 0);
  }
  static endForgetDeviceRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createForgetDeviceRequest(builder, macAddressOffset) {
    _ForgetDeviceRequest.startForgetDeviceRequest(builder);
    _ForgetDeviceRequest.addMacAddress(builder, macAddressOffset);
    return _ForgetDeviceRequest.endForgetDeviceRequest(builder);
  }
  unpack() {
    return new ForgetDeviceRequestT(
      this.macAddress()
    );
  }
  unpackTo(_o) {
    _o.macAddress = this.macAddress();
  }
};
var ForgetDeviceRequestT = class {
  constructor(macAddress = null) {
    this.macAddress = macAddress;
  }
  macAddress;
  pack(builder) {
    const macAddress = this.macAddress !== null ? builder.createString(this.macAddress) : 0;
    return ForgetDeviceRequest.createForgetDeviceRequest(
      builder,
      macAddress
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/heartbeat-request.ts
var flatbuffers80 = __toESM(require_js(), 1);
var HeartbeatRequest = class _HeartbeatRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsHeartbeatRequest(bb, obj) {
    return (obj || new _HeartbeatRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsHeartbeatRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers80.SIZE_PREFIX_LENGTH);
    return (obj || new _HeartbeatRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startHeartbeatRequest(builder) {
    builder.startObject(0);
  }
  static endHeartbeatRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createHeartbeatRequest(builder) {
    _HeartbeatRequest.startHeartbeatRequest(builder);
    return _HeartbeatRequest.endHeartbeatRequest(builder);
  }
  unpack() {
    return new HeartbeatRequestT();
  }
  unpackTo(_o) {
  }
};
var HeartbeatRequestT = class {
  constructor() {
  }
  pack(builder) {
    return HeartbeatRequest.createHeartbeatRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/heartbeat-response.ts
var flatbuffers81 = __toESM(require_js(), 1);
var HeartbeatResponse = class _HeartbeatResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsHeartbeatResponse(bb, obj) {
    return (obj || new _HeartbeatResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsHeartbeatResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers81.SIZE_PREFIX_LENGTH);
    return (obj || new _HeartbeatResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startHeartbeatResponse(builder) {
    builder.startObject(0);
  }
  static endHeartbeatResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createHeartbeatResponse(builder) {
    _HeartbeatResponse.startHeartbeatResponse(builder);
    return _HeartbeatResponse.endHeartbeatResponse(builder);
  }
  unpack() {
    return new HeartbeatResponseT();
  }
  unpackTo(_o) {
  }
};
var HeartbeatResponseT = class {
  constructor() {
  }
  pack(builder) {
    return HeartbeatResponse.createHeartbeatResponse(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/height-request.ts
var flatbuffers82 = __toESM(require_js(), 1);
var HeightRequest = class _HeightRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsHeightRequest(bb, obj) {
    return (obj || new _HeightRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsHeightRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers82.SIZE_PREFIX_LENGTH);
    return (obj || new _HeightRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startHeightRequest(builder) {
    builder.startObject(0);
  }
  static endHeightRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createHeightRequest(builder) {
    _HeightRequest.startHeightRequest(builder);
    return _HeightRequest.endHeightRequest(builder);
  }
  unpack() {
    return new HeightRequestT();
  }
  unpackTo(_o) {
  }
};
var HeightRequestT = class {
  constructor() {
  }
  pack(builder) {
    return HeightRequest.createHeightRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/height-response.ts
var flatbuffers83 = __toESM(require_js(), 1);
var HeightResponse = class _HeightResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsHeightResponse(bb, obj) {
    return (obj || new _HeightResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsHeightResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers83.SIZE_PREFIX_LENGTH);
    return (obj || new _HeightResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  minHeight() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  maxHeight() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  static startHeightResponse(builder) {
    builder.startObject(2);
  }
  static addMinHeight(builder, minHeight) {
    builder.addFieldFloat32(0, minHeight, 0);
  }
  static addMaxHeight(builder, maxHeight) {
    builder.addFieldFloat32(1, maxHeight, 0);
  }
  static endHeightResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createHeightResponse(builder, minHeight, maxHeight) {
    _HeightResponse.startHeightResponse(builder);
    _HeightResponse.addMinHeight(builder, minHeight);
    _HeightResponse.addMaxHeight(builder, maxHeight);
    return _HeightResponse.endHeightResponse(builder);
  }
  unpack() {
    return new HeightResponseT(
      this.minHeight(),
      this.maxHeight()
    );
  }
  unpackTo(_o) {
    _o.minHeight = this.minHeight();
    _o.maxHeight = this.maxHeight();
  }
};
var HeightResponseT = class {
  constructor(minHeight = 0, maxHeight = 0) {
    this.minHeight = minHeight;
    this.maxHeight = maxHeight;
  }
  minHeight;
  maxHeight;
  pack(builder) {
    return HeightResponse.createHeightResponse(
      builder,
      this.minHeight,
      this.maxHeight
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/ignore-tracking-checklist-step-request.ts
var flatbuffers84 = __toESM(require_js(), 1);
var IgnoreTrackingChecklistStepRequest = class _IgnoreTrackingChecklistStepRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsIgnoreTrackingChecklistStepRequest(bb, obj) {
    return (obj || new _IgnoreTrackingChecklistStepRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsIgnoreTrackingChecklistStepRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers84.SIZE_PREFIX_LENGTH);
    return (obj || new _IgnoreTrackingChecklistStepRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  stepId() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* UNKNOWN */;
  }
  ignore() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startIgnoreTrackingChecklistStepRequest(builder) {
    builder.startObject(2);
  }
  static addStepId(builder, stepId) {
    builder.addFieldInt8(0, stepId, 0 /* UNKNOWN */);
  }
  static addIgnore(builder, ignore) {
    builder.addFieldInt8(1, +ignore, 0);
  }
  static endIgnoreTrackingChecklistStepRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createIgnoreTrackingChecklistStepRequest(builder, stepId, ignore) {
    _IgnoreTrackingChecklistStepRequest.startIgnoreTrackingChecklistStepRequest(builder);
    _IgnoreTrackingChecklistStepRequest.addStepId(builder, stepId);
    _IgnoreTrackingChecklistStepRequest.addIgnore(builder, ignore);
    return _IgnoreTrackingChecklistStepRequest.endIgnoreTrackingChecklistStepRequest(builder);
  }
  unpack() {
    return new IgnoreTrackingChecklistStepRequestT(
      this.stepId(),
      this.ignore()
    );
  }
  unpackTo(_o) {
    _o.stepId = this.stepId();
    _o.ignore = this.ignore();
  }
};
var IgnoreTrackingChecklistStepRequestT = class {
  constructor(stepId = 0 /* UNKNOWN */, ignore = false) {
    this.stepId = stepId;
    this.ignore = ignore;
  }
  stepId;
  ignore;
  pack(builder) {
    return IgnoreTrackingChecklistStepRequest.createIgnoreTrackingChecklistStepRequest(
      builder,
      this.stepId,
      this.ignore
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/installed-info-request.ts
var flatbuffers85 = __toESM(require_js(), 1);
var InstalledInfoRequest = class _InstalledInfoRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsInstalledInfoRequest(bb, obj) {
    return (obj || new _InstalledInfoRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsInstalledInfoRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers85.SIZE_PREFIX_LENGTH);
    return (obj || new _InstalledInfoRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startInstalledInfoRequest(builder) {
    builder.startObject(0);
  }
  static endInstalledInfoRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createInstalledInfoRequest(builder) {
    _InstalledInfoRequest.startInstalledInfoRequest(builder);
    return _InstalledInfoRequest.endInstalledInfoRequest(builder);
  }
  unpack() {
    return new InstalledInfoRequestT();
  }
  unpackTo(_o) {
  }
};
var InstalledInfoRequestT = class {
  constructor() {
  }
  pack(builder) {
    return InstalledInfoRequest.createInstalledInfoRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/installed-info-response.ts
var flatbuffers86 = __toESM(require_js(), 1);
var InstalledInfoResponse = class _InstalledInfoResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsInstalledInfoResponse(bb, obj) {
    return (obj || new _InstalledInfoResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsInstalledInfoResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers86.SIZE_PREFIX_LENGTH);
    return (obj || new _InstalledInfoResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  isUdevInstalled() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  isWayland() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startInstalledInfoResponse(builder) {
    builder.startObject(2);
  }
  static addIsUdevInstalled(builder, isUdevInstalled) {
    builder.addFieldInt8(0, +isUdevInstalled, 0);
  }
  static addIsWayland(builder, isWayland) {
    builder.addFieldInt8(1, +isWayland, 0);
  }
  static endInstalledInfoResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createInstalledInfoResponse(builder, isUdevInstalled, isWayland) {
    _InstalledInfoResponse.startInstalledInfoResponse(builder);
    _InstalledInfoResponse.addIsUdevInstalled(builder, isUdevInstalled);
    _InstalledInfoResponse.addIsWayland(builder, isWayland);
    return _InstalledInfoResponse.endInstalledInfoResponse(builder);
  }
  unpack() {
    return new InstalledInfoResponseT(
      this.isUdevInstalled(),
      this.isWayland()
    );
  }
  unpackTo(_o) {
    _o.isUdevInstalled = this.isUdevInstalled();
    _o.isWayland = this.isWayland();
  }
};
var InstalledInfoResponseT = class {
  constructor(isUdevInstalled = false, isWayland = false) {
    this.isUdevInstalled = isUdevInstalled;
    this.isWayland = isWayland;
  }
  isUdevInstalled;
  isWayland;
  pack(builder) {
    return InstalledInfoResponse.createInstalledInfoResponse(
      builder,
      this.isUdevInstalled,
      this.isWayland
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/keybind-request.ts
var flatbuffers87 = __toESM(require_js(), 1);
var KeybindRequest = class _KeybindRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsKeybindRequest(bb, obj) {
    return (obj || new _KeybindRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsKeybindRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers87.SIZE_PREFIX_LENGTH);
    return (obj || new _KeybindRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  keybindId() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* FULL_RESET */;
  }
  static startKeybindRequest(builder) {
    builder.startObject(1);
  }
  static addKeybindId(builder, keybindId) {
    builder.addFieldInt8(0, keybindId, 0 /* FULL_RESET */);
  }
  static endKeybindRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createKeybindRequest(builder, keybindId) {
    _KeybindRequest.startKeybindRequest(builder);
    _KeybindRequest.addKeybindId(builder, keybindId);
    return _KeybindRequest.endKeybindRequest(builder);
  }
  unpack() {
    return new KeybindRequestT(
      this.keybindId()
    );
  }
  unpackTo(_o) {
    _o.keybindId = this.keybindId();
  }
};
var KeybindRequestT = class {
  constructor(keybindId = 0 /* FULL_RESET */) {
    this.keybindId = keybindId;
  }
  keybindId;
  pack(builder) {
    return KeybindRequest.createKeybindRequest(
      builder,
      this.keybindId
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/keybind-response.ts
var flatbuffers88 = __toESM(require_js(), 1);
var KeybindResponse = class _KeybindResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsKeybindResponse(bb, obj) {
    return (obj || new _KeybindResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsKeybindResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers88.SIZE_PREFIX_LENGTH);
    return (obj || new _KeybindResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  keybind(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new Keybind()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  keybindLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  defaultKeybinds(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? (obj || new Keybind()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  defaultKeybindsLength() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startKeybindResponse(builder) {
    builder.startObject(2);
  }
  static addKeybind(builder, keybindOffset) {
    builder.addFieldOffset(0, keybindOffset, 0);
  }
  static createKeybindVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startKeybindVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static addDefaultKeybinds(builder, defaultKeybindsOffset) {
    builder.addFieldOffset(1, defaultKeybindsOffset, 0);
  }
  static createDefaultKeybindsVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startDefaultKeybindsVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endKeybindResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createKeybindResponse(builder, keybindOffset, defaultKeybindsOffset) {
    _KeybindResponse.startKeybindResponse(builder);
    _KeybindResponse.addKeybind(builder, keybindOffset);
    _KeybindResponse.addDefaultKeybinds(builder, defaultKeybindsOffset);
    return _KeybindResponse.endKeybindResponse(builder);
  }
  unpack() {
    return new KeybindResponseT(
      this.bb.createObjList(this.keybind.bind(this), this.keybindLength()),
      this.bb.createObjList(this.defaultKeybinds.bind(this), this.defaultKeybindsLength())
    );
  }
  unpackTo(_o) {
    _o.keybind = this.bb.createObjList(this.keybind.bind(this), this.keybindLength());
    _o.defaultKeybinds = this.bb.createObjList(this.defaultKeybinds.bind(this), this.defaultKeybindsLength());
  }
};
var KeybindResponseT = class {
  constructor(keybind = [], defaultKeybinds = []) {
    this.keybind = keybind;
    this.defaultKeybinds = defaultKeybinds;
  }
  keybind;
  defaultKeybinds;
  pack(builder) {
    const keybind = KeybindResponse.createKeybindVector(builder, builder.createObjectOffsetList(this.keybind));
    const defaultKeybinds = KeybindResponse.createDefaultKeybindsVector(builder, builder.createObjectOffsetList(this.defaultKeybinds));
    return KeybindResponse.createKeybindResponse(
      builder,
      keybind,
      defaultKeybinds
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/leg-tweaks-tmp-change.ts
var flatbuffers89 = __toESM(require_js(), 1);
var LegTweaksTmpChange = class _LegTweaksTmpChange {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsLegTweaksTmpChange(bb, obj) {
    return (obj || new _LegTweaksTmpChange()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsLegTweaksTmpChange(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers89.SIZE_PREFIX_LENGTH);
    return (obj || new _LegTweaksTmpChange()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  floorClip() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  skatingCorrection() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  toeSnap() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  footPlant() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  static startLegTweaksTmpChange(builder) {
    builder.startObject(4);
  }
  static addFloorClip(builder, floorClip) {
    builder.addFieldInt8(0, +floorClip, 0);
  }
  static addSkatingCorrection(builder, skatingCorrection) {
    builder.addFieldInt8(1, +skatingCorrection, 0);
  }
  static addToeSnap(builder, toeSnap) {
    builder.addFieldInt8(2, +toeSnap, 0);
  }
  static addFootPlant(builder, footPlant) {
    builder.addFieldInt8(3, +footPlant, 0);
  }
  static endLegTweaksTmpChange(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createLegTweaksTmpChange(builder, floorClip, skatingCorrection, toeSnap, footPlant) {
    _LegTweaksTmpChange.startLegTweaksTmpChange(builder);
    if (floorClip !== null)
      _LegTweaksTmpChange.addFloorClip(builder, floorClip);
    if (skatingCorrection !== null)
      _LegTweaksTmpChange.addSkatingCorrection(builder, skatingCorrection);
    if (toeSnap !== null)
      _LegTweaksTmpChange.addToeSnap(builder, toeSnap);
    if (footPlant !== null)
      _LegTweaksTmpChange.addFootPlant(builder, footPlant);
    return _LegTweaksTmpChange.endLegTweaksTmpChange(builder);
  }
  unpack() {
    return new LegTweaksTmpChangeT(
      this.floorClip(),
      this.skatingCorrection(),
      this.toeSnap(),
      this.footPlant()
    );
  }
  unpackTo(_o) {
    _o.floorClip = this.floorClip();
    _o.skatingCorrection = this.skatingCorrection();
    _o.toeSnap = this.toeSnap();
    _o.footPlant = this.footPlant();
  }
};
var LegTweaksTmpChangeT = class {
  constructor(floorClip = null, skatingCorrection = null, toeSnap = null, footPlant = null) {
    this.floorClip = floorClip;
    this.skatingCorrection = skatingCorrection;
    this.toeSnap = toeSnap;
    this.footPlant = footPlant;
  }
  floorClip;
  skatingCorrection;
  toeSnap;
  footPlant;
  pack(builder) {
    return LegTweaksTmpChange.createLegTweaksTmpChange(
      builder,
      this.floorClip,
      this.skatingCorrection,
      this.toeSnap,
      this.footPlant
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/leg-tweaks-tmp-clear.ts
var flatbuffers90 = __toESM(require_js(), 1);
var LegTweaksTmpClear = class _LegTweaksTmpClear {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsLegTweaksTmpClear(bb, obj) {
    return (obj || new _LegTweaksTmpClear()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsLegTweaksTmpClear(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers90.SIZE_PREFIX_LENGTH);
    return (obj || new _LegTweaksTmpClear()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  floorClip() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  skatingCorrection() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  toeSnap() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  footPlant() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startLegTweaksTmpClear(builder) {
    builder.startObject(4);
  }
  static addFloorClip(builder, floorClip) {
    builder.addFieldInt8(0, +floorClip, 0);
  }
  static addSkatingCorrection(builder, skatingCorrection) {
    builder.addFieldInt8(1, +skatingCorrection, 0);
  }
  static addToeSnap(builder, toeSnap) {
    builder.addFieldInt8(2, +toeSnap, 0);
  }
  static addFootPlant(builder, footPlant) {
    builder.addFieldInt8(3, +footPlant, 0);
  }
  static endLegTweaksTmpClear(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createLegTweaksTmpClear(builder, floorClip, skatingCorrection, toeSnap, footPlant) {
    _LegTweaksTmpClear.startLegTweaksTmpClear(builder);
    _LegTweaksTmpClear.addFloorClip(builder, floorClip);
    _LegTweaksTmpClear.addSkatingCorrection(builder, skatingCorrection);
    _LegTweaksTmpClear.addToeSnap(builder, toeSnap);
    _LegTweaksTmpClear.addFootPlant(builder, footPlant);
    return _LegTweaksTmpClear.endLegTweaksTmpClear(builder);
  }
  unpack() {
    return new LegTweaksTmpClearT(
      this.floorClip(),
      this.skatingCorrection(),
      this.toeSnap(),
      this.footPlant()
    );
  }
  unpackTo(_o) {
    _o.floorClip = this.floorClip();
    _o.skatingCorrection = this.skatingCorrection();
    _o.toeSnap = this.toeSnap();
    _o.footPlant = this.footPlant();
  }
};
var LegTweaksTmpClearT = class {
  constructor(floorClip = false, skatingCorrection = false, toeSnap = false, footPlant = false) {
    this.floorClip = floorClip;
    this.skatingCorrection = skatingCorrection;
    this.toeSnap = toeSnap;
    this.footPlant = footPlant;
  }
  floorClip;
  skatingCorrection;
  toeSnap;
  footPlant;
  pack(builder) {
    return LegTweaksTmpClear.createLegTweaksTmpClear(
      builder,
      this.floorClip,
      this.skatingCorrection,
      this.toeSnap,
      this.footPlant
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/mag-toggle-request.ts
var flatbuffers91 = __toESM(require_js(), 1);
var MagToggleRequest = class _MagToggleRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsMagToggleRequest(bb, obj) {
    return (obj || new _MagToggleRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsMagToggleRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers91.SIZE_PREFIX_LENGTH);
    return (obj || new _MagToggleRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackerId(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerId()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startMagToggleRequest(builder) {
    builder.startObject(1);
  }
  static addTrackerId(builder, trackerIdOffset) {
    builder.addFieldOffset(0, trackerIdOffset, 0);
  }
  static endMagToggleRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createMagToggleRequest(builder, trackerIdOffset) {
    _MagToggleRequest.startMagToggleRequest(builder);
    _MagToggleRequest.addTrackerId(builder, trackerIdOffset);
    return _MagToggleRequest.endMagToggleRequest(builder);
  }
  unpack() {
    return new MagToggleRequestT(
      this.trackerId() !== null ? this.trackerId().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.trackerId = this.trackerId() !== null ? this.trackerId().unpack() : null;
  }
};
var MagToggleRequestT = class {
  constructor(trackerId = null) {
    this.trackerId = trackerId;
  }
  trackerId;
  pack(builder) {
    const trackerId = this.trackerId !== null ? this.trackerId.pack(builder) : 0;
    return MagToggleRequest.createMagToggleRequest(
      builder,
      trackerId
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/mag-toggle-response.ts
var flatbuffers92 = __toESM(require_js(), 1);
var MagToggleResponse = class _MagToggleResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsMagToggleResponse(bb, obj) {
    return (obj || new _MagToggleResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsMagToggleResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers92.SIZE_PREFIX_LENGTH);
    return (obj || new _MagToggleResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackerId(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerId()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  enable() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startMagToggleResponse(builder) {
    builder.startObject(2);
  }
  static addTrackerId(builder, trackerIdOffset) {
    builder.addFieldOffset(0, trackerIdOffset, 0);
  }
  static addEnable(builder, enable) {
    builder.addFieldInt8(1, +enable, 0);
  }
  static endMagToggleResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createMagToggleResponse(builder, trackerIdOffset, enable) {
    _MagToggleResponse.startMagToggleResponse(builder);
    _MagToggleResponse.addTrackerId(builder, trackerIdOffset);
    _MagToggleResponse.addEnable(builder, enable);
    return _MagToggleResponse.endMagToggleResponse(builder);
  }
  unpack() {
    return new MagToggleResponseT(
      this.trackerId() !== null ? this.trackerId().unpack() : null,
      this.enable()
    );
  }
  unpackTo(_o) {
    _o.trackerId = this.trackerId() !== null ? this.trackerId().unpack() : null;
    _o.enable = this.enable();
  }
};
var MagToggleResponseT = class {
  constructor(trackerId = null, enable = false) {
    this.trackerId = trackerId;
    this.enable = enable;
  }
  trackerId;
  enable;
  pack(builder) {
    const trackerId = this.trackerId !== null ? this.trackerId.pack(builder) : 0;
    return MagToggleResponse.createMagToggleResponse(
      builder,
      trackerId,
      this.enable
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/new-serial-device-response.ts
var flatbuffers94 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/serial-device.ts
var flatbuffers93 = __toESM(require_js(), 1);
var SerialDevice = class _SerialDevice {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSerialDevice(bb, obj) {
    return (obj || new _SerialDevice()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSerialDevice(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers93.SIZE_PREFIX_LENGTH);
    return (obj || new _SerialDevice()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  port(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  name(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  type() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* ESP_TRACKER */;
  }
  static startSerialDevice(builder) {
    builder.startObject(3);
  }
  static addPort(builder, portOffset) {
    builder.addFieldOffset(0, portOffset, 0);
  }
  static addName(builder, nameOffset) {
    builder.addFieldOffset(1, nameOffset, 0);
  }
  static addType(builder, type) {
    builder.addFieldInt8(2, type, 0 /* ESP_TRACKER */);
  }
  static endSerialDevice(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSerialDevice(builder, portOffset, nameOffset, type) {
    _SerialDevice.startSerialDevice(builder);
    _SerialDevice.addPort(builder, portOffset);
    _SerialDevice.addName(builder, nameOffset);
    _SerialDevice.addType(builder, type);
    return _SerialDevice.endSerialDevice(builder);
  }
  unpack() {
    return new SerialDeviceT(
      this.port(),
      this.name(),
      this.type()
    );
  }
  unpackTo(_o) {
    _o.port = this.port();
    _o.name = this.name();
    _o.type = this.type();
  }
};
var SerialDeviceT = class {
  constructor(port = null, name = null, type = 0 /* ESP_TRACKER */) {
    this.port = port;
    this.name = name;
    this.type = type;
  }
  port;
  name;
  type;
  pack(builder) {
    const port = this.port !== null ? builder.createString(this.port) : 0;
    const name = this.name !== null ? builder.createString(this.name) : 0;
    return SerialDevice.createSerialDevice(
      builder,
      port,
      name,
      this.type
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/new-serial-device-response.ts
var NewSerialDeviceResponse = class _NewSerialDeviceResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsNewSerialDeviceResponse(bb, obj) {
    return (obj || new _NewSerialDeviceResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsNewSerialDeviceResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers94.SIZE_PREFIX_LENGTH);
    return (obj || new _NewSerialDeviceResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  device(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new SerialDevice()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startNewSerialDeviceResponse(builder) {
    builder.startObject(1);
  }
  static addDevice(builder, deviceOffset) {
    builder.addFieldOffset(0, deviceOffset, 0);
  }
  static endNewSerialDeviceResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createNewSerialDeviceResponse(builder, deviceOffset) {
    _NewSerialDeviceResponse.startNewSerialDeviceResponse(builder);
    _NewSerialDeviceResponse.addDevice(builder, deviceOffset);
    return _NewSerialDeviceResponse.endNewSerialDeviceResponse(builder);
  }
  unpack() {
    return new NewSerialDeviceResponseT(
      this.device() !== null ? this.device().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.device = this.device() !== null ? this.device().unpack() : null;
  }
};
var NewSerialDeviceResponseT = class {
  constructor(device = null) {
    this.device = device;
  }
  device;
  pack(builder) {
    const device = this.device !== null ? this.device.pack(builder) : 0;
    return NewSerialDeviceResponse.createNewSerialDeviceResponse(
      builder,
      device
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/open-serial-request.ts
var flatbuffers95 = __toESM(require_js(), 1);
var OpenSerialRequest = class _OpenSerialRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsOpenSerialRequest(bb, obj) {
    return (obj || new _OpenSerialRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsOpenSerialRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers95.SIZE_PREFIX_LENGTH);
    return (obj || new _OpenSerialRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  /**
   * Automatically pick the first serial device available
   */
  auto() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  port(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startOpenSerialRequest(builder) {
    builder.startObject(2);
  }
  static addAuto(builder, auto) {
    builder.addFieldInt8(0, +auto, 0);
  }
  static addPort(builder, portOffset) {
    builder.addFieldOffset(1, portOffset, 0);
  }
  static endOpenSerialRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createOpenSerialRequest(builder, auto, portOffset) {
    _OpenSerialRequest.startOpenSerialRequest(builder);
    _OpenSerialRequest.addAuto(builder, auto);
    _OpenSerialRequest.addPort(builder, portOffset);
    return _OpenSerialRequest.endOpenSerialRequest(builder);
  }
  unpack() {
    return new OpenSerialRequestT(
      this.auto(),
      this.port()
    );
  }
  unpackTo(_o) {
    _o.auto = this.auto();
    _o.port = this.port();
  }
};
var OpenSerialRequestT = class {
  constructor(auto = false, port = null) {
    this.auto = auto;
    this.port = port;
  }
  auto;
  port;
  pack(builder) {
    const port = this.port !== null ? builder.createString(this.port) : 0;
    return OpenSerialRequest.createOpenSerialRequest(
      builder,
      this.auto,
      port
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/open-uri-request.ts
var flatbuffers96 = __toESM(require_js(), 1);
var OpenUriRequest = class _OpenUriRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsOpenUriRequest(bb, obj) {
    return (obj || new _OpenUriRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsOpenUriRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers96.SIZE_PREFIX_LENGTH);
    return (obj || new _OpenUriRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startOpenUriRequest(builder) {
    builder.startObject(0);
  }
  static endOpenUriRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createOpenUriRequest(builder) {
    _OpenUriRequest.startOpenUriRequest(builder);
    return _OpenUriRequest.endOpenUriRequest(builder);
  }
  unpack() {
    return new OpenUriRequestT();
  }
  unpackTo(_o) {
  }
};
var OpenUriRequestT = class {
  constructor() {
  }
  pack(builder) {
    return OpenUriRequest.createOpenUriRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/open-uri-response.ts
var flatbuffers97 = __toESM(require_js(), 1);
var OpenUriResponse = class _OpenUriResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsOpenUriResponse(bb, obj) {
    return (obj || new _OpenUriResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsOpenUriResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers97.SIZE_PREFIX_LENGTH);
    return (obj || new _OpenUriResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  success() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startOpenUriResponse(builder) {
    builder.startObject(1);
  }
  static addSuccess(builder, success) {
    builder.addFieldInt8(0, +success, 0);
  }
  static endOpenUriResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createOpenUriResponse(builder, success) {
    _OpenUriResponse.startOpenUriResponse(builder);
    _OpenUriResponse.addSuccess(builder, success);
    return _OpenUriResponse.endOpenUriResponse(builder);
  }
  unpack() {
    return new OpenUriResponseT(
      this.success()
    );
  }
  unpackTo(_o) {
    _o.success = this.success();
  }
};
var OpenUriResponseT = class {
  constructor(success = false) {
    this.success = success;
  }
  success;
  pack(builder) {
    return OpenUriResponse.createOpenUriResponse(
      builder,
      this.success
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/overlay-display-mode-change-request.ts
var flatbuffers98 = __toESM(require_js(), 1);
var OverlayDisplayModeChangeRequest = class _OverlayDisplayModeChangeRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsOverlayDisplayModeChangeRequest(bb, obj) {
    return (obj || new _OverlayDisplayModeChangeRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsOverlayDisplayModeChangeRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers98.SIZE_PREFIX_LENGTH);
    return (obj || new _OverlayDisplayModeChangeRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  isVisible() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  isMirrored() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : null;
  }
  static startOverlayDisplayModeChangeRequest(builder) {
    builder.startObject(2);
  }
  static addIsVisible(builder, isVisible) {
    builder.addFieldInt8(0, +isVisible, 0);
  }
  static addIsMirrored(builder, isMirrored) {
    builder.addFieldInt8(1, +isMirrored, 0);
  }
  static endOverlayDisplayModeChangeRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createOverlayDisplayModeChangeRequest(builder, isVisible, isMirrored) {
    _OverlayDisplayModeChangeRequest.startOverlayDisplayModeChangeRequest(builder);
    if (isVisible !== null)
      _OverlayDisplayModeChangeRequest.addIsVisible(builder, isVisible);
    if (isMirrored !== null)
      _OverlayDisplayModeChangeRequest.addIsMirrored(builder, isMirrored);
    return _OverlayDisplayModeChangeRequest.endOverlayDisplayModeChangeRequest(builder);
  }
  unpack() {
    return new OverlayDisplayModeChangeRequestT(
      this.isVisible(),
      this.isMirrored()
    );
  }
  unpackTo(_o) {
    _o.isVisible = this.isVisible();
    _o.isMirrored = this.isMirrored();
  }
};
var OverlayDisplayModeChangeRequestT = class {
  constructor(isVisible = null, isMirrored = null) {
    this.isVisible = isVisible;
    this.isMirrored = isMirrored;
  }
  isVisible;
  isMirrored;
  pack(builder) {
    return OverlayDisplayModeChangeRequest.createOverlayDisplayModeChangeRequest(
      builder,
      this.isVisible,
      this.isMirrored
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/overlay-display-mode-request.ts
var flatbuffers99 = __toESM(require_js(), 1);
var OverlayDisplayModeRequest = class _OverlayDisplayModeRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsOverlayDisplayModeRequest(bb, obj) {
    return (obj || new _OverlayDisplayModeRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsOverlayDisplayModeRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers99.SIZE_PREFIX_LENGTH);
    return (obj || new _OverlayDisplayModeRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startOverlayDisplayModeRequest(builder) {
    builder.startObject(0);
  }
  static endOverlayDisplayModeRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createOverlayDisplayModeRequest(builder) {
    _OverlayDisplayModeRequest.startOverlayDisplayModeRequest(builder);
    return _OverlayDisplayModeRequest.endOverlayDisplayModeRequest(builder);
  }
  unpack() {
    return new OverlayDisplayModeRequestT();
  }
  unpackTo(_o) {
  }
};
var OverlayDisplayModeRequestT = class {
  constructor() {
  }
  pack(builder) {
    return OverlayDisplayModeRequest.createOverlayDisplayModeRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/overlay-display-mode-response.ts
var flatbuffers100 = __toESM(require_js(), 1);
var OverlayDisplayModeResponse = class _OverlayDisplayModeResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsOverlayDisplayModeResponse(bb, obj) {
    return (obj || new _OverlayDisplayModeResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsOverlayDisplayModeResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers100.SIZE_PREFIX_LENGTH);
    return (obj || new _OverlayDisplayModeResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  isVisible() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  isMirrored() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startOverlayDisplayModeResponse(builder) {
    builder.startObject(2);
  }
  static addIsVisible(builder, isVisible) {
    builder.addFieldInt8(0, +isVisible, 0);
  }
  static addIsMirrored(builder, isMirrored) {
    builder.addFieldInt8(1, +isMirrored, 0);
  }
  static endOverlayDisplayModeResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createOverlayDisplayModeResponse(builder, isVisible, isMirrored) {
    _OverlayDisplayModeResponse.startOverlayDisplayModeResponse(builder);
    _OverlayDisplayModeResponse.addIsVisible(builder, isVisible);
    _OverlayDisplayModeResponse.addIsMirrored(builder, isMirrored);
    return _OverlayDisplayModeResponse.endOverlayDisplayModeResponse(builder);
  }
  unpack() {
    return new OverlayDisplayModeResponseT(
      this.isVisible(),
      this.isMirrored()
    );
  }
  unpackTo(_o) {
    _o.isVisible = this.isVisible();
    _o.isMirrored = this.isMirrored();
  }
};
var OverlayDisplayModeResponseT = class {
  constructor(isVisible = false, isMirrored = false) {
    this.isVisible = isVisible;
    this.isMirrored = isMirrored;
  }
  isVisible;
  isMirrored;
  pack(builder) {
    return OverlayDisplayModeResponse.createOverlayDisplayModeResponse(
      builder,
      this.isVisible,
      this.isMirrored
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/record-bvhrequest.ts
var flatbuffers101 = __toESM(require_js(), 1);
var RecordBVHRequest = class _RecordBVHRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsRecordBVHRequest(bb, obj) {
    return (obj || new _RecordBVHRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsRecordBVHRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers101.SIZE_PREFIX_LENGTH);
    return (obj || new _RecordBVHRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  stop() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  path(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startRecordBVHRequest(builder) {
    builder.startObject(2);
  }
  static addStop(builder, stop) {
    builder.addFieldInt8(0, +stop, 0);
  }
  static addPath(builder, pathOffset) {
    builder.addFieldOffset(1, pathOffset, 0);
  }
  static endRecordBVHRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createRecordBVHRequest(builder, stop, pathOffset) {
    _RecordBVHRequest.startRecordBVHRequest(builder);
    _RecordBVHRequest.addStop(builder, stop);
    _RecordBVHRequest.addPath(builder, pathOffset);
    return _RecordBVHRequest.endRecordBVHRequest(builder);
  }
  unpack() {
    return new RecordBVHRequestT(
      this.stop(),
      this.path()
    );
  }
  unpackTo(_o) {
    _o.stop = this.stop();
    _o.path = this.path();
  }
};
var RecordBVHRequestT = class {
  constructor(stop = false, path = null) {
    this.stop = stop;
    this.path = path;
  }
  stop;
  path;
  pack(builder) {
    const path = this.path !== null ? builder.createString(this.path) : 0;
    return RecordBVHRequest.createRecordBVHRequest(
      builder,
      this.stop,
      path
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/record-bvhstatus.ts
var flatbuffers102 = __toESM(require_js(), 1);
var RecordBVHStatus = class _RecordBVHStatus {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsRecordBVHStatus(bb, obj) {
    return (obj || new _RecordBVHStatus()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsRecordBVHStatus(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers102.SIZE_PREFIX_LENGTH);
    return (obj || new _RecordBVHStatus()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  recording() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startRecordBVHStatus(builder) {
    builder.startObject(1);
  }
  static addRecording(builder, recording) {
    builder.addFieldInt8(0, +recording, 0);
  }
  static endRecordBVHStatus(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createRecordBVHStatus(builder, recording) {
    _RecordBVHStatus.startRecordBVHStatus(builder);
    _RecordBVHStatus.addRecording(builder, recording);
    return _RecordBVHStatus.endRecordBVHStatus(builder);
  }
  unpack() {
    return new RecordBVHStatusT(
      this.recording()
    );
  }
  unpackTo(_o) {
    _o.recording = this.recording();
  }
};
var RecordBVHStatusT = class {
  constructor(recording = false) {
    this.recording = recording;
  }
  recording;
  pack(builder) {
    return RecordBVHStatus.createRecordBVHStatus(
      builder,
      this.recording
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/record-bvhstatus-request.ts
var flatbuffers103 = __toESM(require_js(), 1);
var RecordBVHStatusRequest = class _RecordBVHStatusRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsRecordBVHStatusRequest(bb, obj) {
    return (obj || new _RecordBVHStatusRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsRecordBVHStatusRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers103.SIZE_PREFIX_LENGTH);
    return (obj || new _RecordBVHStatusRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startRecordBVHStatusRequest(builder) {
    builder.startObject(0);
  }
  static endRecordBVHStatusRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createRecordBVHStatusRequest(builder) {
    _RecordBVHStatusRequest.startRecordBVHStatusRequest(builder);
    return _RecordBVHStatusRequest.endRecordBVHStatusRequest(builder);
  }
  unpack() {
    return new RecordBVHStatusRequestT();
  }
  unpackTo(_o) {
  }
};
var RecordBVHStatusRequestT = class {
  constructor() {
  }
  pack(builder) {
    return RecordBVHStatusRequest.createRecordBVHStatusRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/reset-request.ts
var flatbuffers104 = __toESM(require_js(), 1);
var ResetRequest = class _ResetRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsResetRequest(bb, obj) {
    return (obj || new _ResetRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsResetRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers104.SIZE_PREFIX_LENGTH);
    return (obj || new _ResetRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  resetType() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* Yaw */;
  }
  /**
   * Which body parts to reset. Server handles it if empty (usually all)
   */
  bodyParts(index) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readUint8(this.bb.__vector(this.bb_pos + offset) + index) : 0;
  }
  bodyPartsLength() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  bodyPartsArray() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? new Uint8Array(this.bb.bytes().buffer, this.bb.bytes().byteOffset + this.bb.__vector(this.bb_pos + offset), this.bb.__vector_len(this.bb_pos + offset)) : null;
  }
  delay() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : null;
  }
  static startResetRequest(builder) {
    builder.startObject(3);
  }
  static addResetType(builder, resetType) {
    builder.addFieldInt8(0, resetType, 0 /* Yaw */);
  }
  static addBodyParts(builder, bodyPartsOffset) {
    builder.addFieldOffset(1, bodyPartsOffset, 0);
  }
  static createBodyPartsVector(builder, data) {
    builder.startVector(1, data.length, 1);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addInt8(data[i]);
    }
    return builder.endVector();
  }
  static startBodyPartsVector(builder, numElems) {
    builder.startVector(1, numElems, 1);
  }
  static addDelay(builder, delay) {
    builder.addFieldFloat32(2, delay, 0);
  }
  static endResetRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createResetRequest(builder, resetType, bodyPartsOffset, delay) {
    _ResetRequest.startResetRequest(builder);
    _ResetRequest.addResetType(builder, resetType);
    _ResetRequest.addBodyParts(builder, bodyPartsOffset);
    if (delay !== null)
      _ResetRequest.addDelay(builder, delay);
    return _ResetRequest.endResetRequest(builder);
  }
  unpack() {
    return new ResetRequestT(
      this.resetType(),
      this.bb.createScalarList(this.bodyParts.bind(this), this.bodyPartsLength()),
      this.delay()
    );
  }
  unpackTo(_o) {
    _o.resetType = this.resetType();
    _o.bodyParts = this.bb.createScalarList(this.bodyParts.bind(this), this.bodyPartsLength());
    _o.delay = this.delay();
  }
};
var ResetRequestT = class {
  constructor(resetType = 0 /* Yaw */, bodyParts = [], delay = null) {
    this.resetType = resetType;
    this.bodyParts = bodyParts;
    this.delay = delay;
  }
  resetType;
  bodyParts;
  delay;
  pack(builder) {
    const bodyParts = ResetRequest.createBodyPartsVector(builder, this.bodyParts);
    return ResetRequest.createResetRequest(
      builder,
      this.resetType,
      bodyParts,
      this.delay
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/reset-response.ts
var flatbuffers105 = __toESM(require_js(), 1);
var ResetResponse = class _ResetResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsResetResponse(bb, obj) {
    return (obj || new _ResetResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsResetResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers105.SIZE_PREFIX_LENGTH);
    return (obj || new _ResetResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  resetType() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* Yaw */;
  }
  status() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* STARTED */;
  }
  /**
   * Should return the body parts reseted / being reset
   */
  bodyParts(index) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readUint8(this.bb.__vector(this.bb_pos + offset) + index) : 0;
  }
  bodyPartsLength() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  bodyPartsArray() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? new Uint8Array(this.bb.bytes().buffer, this.bb.bytes().byteOffset + this.bb.__vector(this.bb_pos + offset), this.bb.__vector_len(this.bb_pos + offset)) : null;
  }
  /**
   * gives the time in seconds passed since the start of the reset
   * is 0 when status == FINISHED
   * starts at 0
   */
  progress() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readInt32(this.bb_pos + offset) : 0;
  }
  duration() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? this.bb.readInt32(this.bb_pos + offset) : 0;
  }
  static startResetResponse(builder) {
    builder.startObject(5);
  }
  static addResetType(builder, resetType) {
    builder.addFieldInt8(0, resetType, 0 /* Yaw */);
  }
  static addStatus(builder, status) {
    builder.addFieldInt8(1, status, 0 /* STARTED */);
  }
  static addBodyParts(builder, bodyPartsOffset) {
    builder.addFieldOffset(2, bodyPartsOffset, 0);
  }
  static createBodyPartsVector(builder, data) {
    builder.startVector(1, data.length, 1);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addInt8(data[i]);
    }
    return builder.endVector();
  }
  static startBodyPartsVector(builder, numElems) {
    builder.startVector(1, numElems, 1);
  }
  static addProgress(builder, progress) {
    builder.addFieldInt32(3, progress, 0);
  }
  static addDuration(builder, duration) {
    builder.addFieldInt32(4, duration, 0);
  }
  static endResetResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createResetResponse(builder, resetType, status, bodyPartsOffset, progress, duration) {
    _ResetResponse.startResetResponse(builder);
    _ResetResponse.addResetType(builder, resetType);
    _ResetResponse.addStatus(builder, status);
    _ResetResponse.addBodyParts(builder, bodyPartsOffset);
    _ResetResponse.addProgress(builder, progress);
    _ResetResponse.addDuration(builder, duration);
    return _ResetResponse.endResetResponse(builder);
  }
  unpack() {
    return new ResetResponseT(
      this.resetType(),
      this.status(),
      this.bb.createScalarList(this.bodyParts.bind(this), this.bodyPartsLength()),
      this.progress(),
      this.duration()
    );
  }
  unpackTo(_o) {
    _o.resetType = this.resetType();
    _o.status = this.status();
    _o.bodyParts = this.bb.createScalarList(this.bodyParts.bind(this), this.bodyPartsLength());
    _o.progress = this.progress();
    _o.duration = this.duration();
  }
};
var ResetResponseT = class {
  constructor(resetType = 0 /* Yaw */, status = 0 /* STARTED */, bodyParts = [], progress = 0, duration = 0) {
    this.resetType = resetType;
    this.status = status;
    this.bodyParts = bodyParts;
    this.progress = progress;
    this.duration = duration;
  }
  resetType;
  status;
  bodyParts;
  progress;
  duration;
  pack(builder) {
    const bodyParts = ResetResponse.createBodyPartsVector(builder, this.bodyParts);
    return ResetResponse.createResetResponse(
      builder,
      this.resetType,
      this.status,
      bodyParts,
      this.progress,
      this.duration
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/reset-stay-aligned-relaxed-pose-request.ts
var flatbuffers106 = __toESM(require_js(), 1);
var ResetStayAlignedRelaxedPoseRequest = class _ResetStayAlignedRelaxedPoseRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsResetStayAlignedRelaxedPoseRequest(bb, obj) {
    return (obj || new _ResetStayAlignedRelaxedPoseRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsResetStayAlignedRelaxedPoseRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers106.SIZE_PREFIX_LENGTH);
    return (obj || new _ResetStayAlignedRelaxedPoseRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  pose() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* STANDING */;
  }
  static startResetStayAlignedRelaxedPoseRequest(builder) {
    builder.startObject(1);
  }
  static addPose(builder, pose) {
    builder.addFieldInt8(0, pose, 0 /* STANDING */);
  }
  static endResetStayAlignedRelaxedPoseRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createResetStayAlignedRelaxedPoseRequest(builder, pose) {
    _ResetStayAlignedRelaxedPoseRequest.startResetStayAlignedRelaxedPoseRequest(builder);
    _ResetStayAlignedRelaxedPoseRequest.addPose(builder, pose);
    return _ResetStayAlignedRelaxedPoseRequest.endResetStayAlignedRelaxedPoseRequest(builder);
  }
  unpack() {
    return new ResetStayAlignedRelaxedPoseRequestT(
      this.pose()
    );
  }
  unpackTo(_o) {
    _o.pose = this.pose();
  }
};
var ResetStayAlignedRelaxedPoseRequestT = class {
  constructor(pose = 0 /* STANDING */) {
    this.pose = pose;
  }
  pose;
  pack(builder) {
    return ResetStayAlignedRelaxedPoseRequest.createResetStayAlignedRelaxedPoseRequest(
      builder,
      this.pose
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/save-file-notification.ts
var flatbuffers107 = __toESM(require_js(), 1);
var SaveFileNotification = class _SaveFileNotification {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSaveFileNotification(bb, obj) {
    return (obj || new _SaveFileNotification()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSaveFileNotification(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers107.SIZE_PREFIX_LENGTH);
    return (obj || new _SaveFileNotification()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  /**
   * Binary data of the file
   */
  data(index) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb.__vector(this.bb_pos + offset) + index) : 0;
  }
  dataLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  dataArray() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? new Uint8Array(this.bb.bytes().buffer, this.bb.bytes().byteOffset + this.bb.__vector(this.bb_pos + offset), this.bb.__vector_len(this.bb_pos + offset)) : null;
  }
  mimeType(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  fileExtension(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  /**
   * Directory recommended to save the file on
   */
  expectedDir() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : null;
  }
  expectedFilename(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startSaveFileNotification(builder) {
    builder.startObject(5);
  }
  static addData(builder, dataOffset) {
    builder.addFieldOffset(0, dataOffset, 0);
  }
  static createDataVector(builder, data) {
    builder.startVector(1, data.length, 1);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addInt8(data[i]);
    }
    return builder.endVector();
  }
  static startDataVector(builder, numElems) {
    builder.startVector(1, numElems, 1);
  }
  static addMimeType(builder, mimeTypeOffset) {
    builder.addFieldOffset(1, mimeTypeOffset, 0);
  }
  static addFileExtension(builder, fileExtensionOffset) {
    builder.addFieldOffset(2, fileExtensionOffset, 0);
  }
  static addExpectedDir(builder, expectedDir) {
    builder.addFieldInt8(3, expectedDir, 0);
  }
  static addExpectedFilename(builder, expectedFilenameOffset) {
    builder.addFieldOffset(4, expectedFilenameOffset, 0);
  }
  static endSaveFileNotification(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSaveFileNotification(builder, dataOffset, mimeTypeOffset, fileExtensionOffset, expectedDir, expectedFilenameOffset) {
    _SaveFileNotification.startSaveFileNotification(builder);
    _SaveFileNotification.addData(builder, dataOffset);
    _SaveFileNotification.addMimeType(builder, mimeTypeOffset);
    _SaveFileNotification.addFileExtension(builder, fileExtensionOffset);
    if (expectedDir !== null)
      _SaveFileNotification.addExpectedDir(builder, expectedDir);
    _SaveFileNotification.addExpectedFilename(builder, expectedFilenameOffset);
    return _SaveFileNotification.endSaveFileNotification(builder);
  }
  unpack() {
    return new SaveFileNotificationT(
      this.bb.createScalarList(this.data.bind(this), this.dataLength()),
      this.mimeType(),
      this.fileExtension(),
      this.expectedDir(),
      this.expectedFilename()
    );
  }
  unpackTo(_o) {
    _o.data = this.bb.createScalarList(this.data.bind(this), this.dataLength());
    _o.mimeType = this.mimeType();
    _o.fileExtension = this.fileExtension();
    _o.expectedDir = this.expectedDir();
    _o.expectedFilename = this.expectedFilename();
  }
};
var SaveFileNotificationT = class {
  constructor(data = [], mimeType = null, fileExtension = null, expectedDir = null, expectedFilename = null) {
    this.data = data;
    this.mimeType = mimeType;
    this.fileExtension = fileExtension;
    this.expectedDir = expectedDir;
    this.expectedFilename = expectedFilename;
  }
  data;
  mimeType;
  fileExtension;
  expectedDir;
  expectedFilename;
  pack(builder) {
    const data = SaveFileNotification.createDataVector(builder, this.data);
    const mimeType = this.mimeType !== null ? builder.createString(this.mimeType) : 0;
    const fileExtension = this.fileExtension !== null ? builder.createString(this.fileExtension) : 0;
    const expectedFilename = this.expectedFilename !== null ? builder.createString(this.expectedFilename) : 0;
    return SaveFileNotification.createSaveFileNotification(
      builder,
      data,
      mimeType,
      fileExtension,
      this.expectedDir,
      expectedFilename
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/serial-devices-request.ts
var flatbuffers108 = __toESM(require_js(), 1);
var SerialDevicesRequest = class _SerialDevicesRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSerialDevicesRequest(bb, obj) {
    return (obj || new _SerialDevicesRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSerialDevicesRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers108.SIZE_PREFIX_LENGTH);
    return (obj || new _SerialDevicesRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startSerialDevicesRequest(builder) {
    builder.startObject(0);
  }
  static endSerialDevicesRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSerialDevicesRequest(builder) {
    _SerialDevicesRequest.startSerialDevicesRequest(builder);
    return _SerialDevicesRequest.endSerialDevicesRequest(builder);
  }
  unpack() {
    return new SerialDevicesRequestT();
  }
  unpackTo(_o) {
  }
};
var SerialDevicesRequestT = class {
  constructor() {
  }
  pack(builder) {
    return SerialDevicesRequest.createSerialDevicesRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/serial-devices-response.ts
var flatbuffers109 = __toESM(require_js(), 1);
var SerialDevicesResponse = class _SerialDevicesResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSerialDevicesResponse(bb, obj) {
    return (obj || new _SerialDevicesResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSerialDevicesResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers109.SIZE_PREFIX_LENGTH);
    return (obj || new _SerialDevicesResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  devices(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new SerialDevice()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  devicesLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startSerialDevicesResponse(builder) {
    builder.startObject(1);
  }
  static addDevices(builder, devicesOffset) {
    builder.addFieldOffset(0, devicesOffset, 0);
  }
  static createDevicesVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startDevicesVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endSerialDevicesResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSerialDevicesResponse(builder, devicesOffset) {
    _SerialDevicesResponse.startSerialDevicesResponse(builder);
    _SerialDevicesResponse.addDevices(builder, devicesOffset);
    return _SerialDevicesResponse.endSerialDevicesResponse(builder);
  }
  unpack() {
    return new SerialDevicesResponseT(
      this.bb.createObjList(this.devices.bind(this), this.devicesLength())
    );
  }
  unpackTo(_o) {
    _o.devices = this.bb.createObjList(this.devices.bind(this), this.devicesLength());
  }
};
var SerialDevicesResponseT = class {
  constructor(devices = []) {
    this.devices = devices;
  }
  devices;
  pack(builder) {
    const devices = SerialDevicesResponse.createDevicesVector(builder, builder.createObjectOffsetList(this.devices));
    return SerialDevicesResponse.createSerialDevicesResponse(
      builder,
      devices
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/serial-tracker-custom-command-request.ts
var flatbuffers110 = __toESM(require_js(), 1);
var SerialTrackerCustomCommandRequest = class _SerialTrackerCustomCommandRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSerialTrackerCustomCommandRequest(bb, obj) {
    return (obj || new _SerialTrackerCustomCommandRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSerialTrackerCustomCommandRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers110.SIZE_PREFIX_LENGTH);
    return (obj || new _SerialTrackerCustomCommandRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  command(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startSerialTrackerCustomCommandRequest(builder) {
    builder.startObject(1);
  }
  static addCommand(builder, commandOffset) {
    builder.addFieldOffset(0, commandOffset, 0);
  }
  static endSerialTrackerCustomCommandRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSerialTrackerCustomCommandRequest(builder, commandOffset) {
    _SerialTrackerCustomCommandRequest.startSerialTrackerCustomCommandRequest(builder);
    _SerialTrackerCustomCommandRequest.addCommand(builder, commandOffset);
    return _SerialTrackerCustomCommandRequest.endSerialTrackerCustomCommandRequest(builder);
  }
  unpack() {
    return new SerialTrackerCustomCommandRequestT(
      this.command()
    );
  }
  unpackTo(_o) {
    _o.command = this.command();
  }
};
var SerialTrackerCustomCommandRequestT = class {
  constructor(command = null) {
    this.command = command;
  }
  command;
  pack(builder) {
    const command = this.command !== null ? builder.createString(this.command) : 0;
    return SerialTrackerCustomCommandRequest.createSerialTrackerCustomCommandRequest(
      builder,
      command
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/serial-tracker-factory-reset-request.ts
var flatbuffers111 = __toESM(require_js(), 1);
var SerialTrackerFactoryResetRequest = class _SerialTrackerFactoryResetRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSerialTrackerFactoryResetRequest(bb, obj) {
    return (obj || new _SerialTrackerFactoryResetRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSerialTrackerFactoryResetRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers111.SIZE_PREFIX_LENGTH);
    return (obj || new _SerialTrackerFactoryResetRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startSerialTrackerFactoryResetRequest(builder) {
    builder.startObject(0);
  }
  static endSerialTrackerFactoryResetRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSerialTrackerFactoryResetRequest(builder) {
    _SerialTrackerFactoryResetRequest.startSerialTrackerFactoryResetRequest(builder);
    return _SerialTrackerFactoryResetRequest.endSerialTrackerFactoryResetRequest(builder);
  }
  unpack() {
    return new SerialTrackerFactoryResetRequestT();
  }
  unpackTo(_o) {
  }
};
var SerialTrackerFactoryResetRequestT = class {
  constructor() {
  }
  pack(builder) {
    return SerialTrackerFactoryResetRequest.createSerialTrackerFactoryResetRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/serial-tracker-get-info-request.ts
var flatbuffers112 = __toESM(require_js(), 1);
var SerialTrackerGetInfoRequest = class _SerialTrackerGetInfoRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSerialTrackerGetInfoRequest(bb, obj) {
    return (obj || new _SerialTrackerGetInfoRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSerialTrackerGetInfoRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers112.SIZE_PREFIX_LENGTH);
    return (obj || new _SerialTrackerGetInfoRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startSerialTrackerGetInfoRequest(builder) {
    builder.startObject(0);
  }
  static endSerialTrackerGetInfoRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSerialTrackerGetInfoRequest(builder) {
    _SerialTrackerGetInfoRequest.startSerialTrackerGetInfoRequest(builder);
    return _SerialTrackerGetInfoRequest.endSerialTrackerGetInfoRequest(builder);
  }
  unpack() {
    return new SerialTrackerGetInfoRequestT();
  }
  unpackTo(_o) {
  }
};
var SerialTrackerGetInfoRequestT = class {
  constructor() {
  }
  pack(builder) {
    return SerialTrackerGetInfoRequest.createSerialTrackerGetInfoRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/serial-tracker-get-wifi-scan-request.ts
var flatbuffers113 = __toESM(require_js(), 1);
var SerialTrackerGetWifiScanRequest = class _SerialTrackerGetWifiScanRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSerialTrackerGetWifiScanRequest(bb, obj) {
    return (obj || new _SerialTrackerGetWifiScanRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSerialTrackerGetWifiScanRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers113.SIZE_PREFIX_LENGTH);
    return (obj || new _SerialTrackerGetWifiScanRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startSerialTrackerGetWifiScanRequest(builder) {
    builder.startObject(0);
  }
  static endSerialTrackerGetWifiScanRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSerialTrackerGetWifiScanRequest(builder) {
    _SerialTrackerGetWifiScanRequest.startSerialTrackerGetWifiScanRequest(builder);
    return _SerialTrackerGetWifiScanRequest.endSerialTrackerGetWifiScanRequest(builder);
  }
  unpack() {
    return new SerialTrackerGetWifiScanRequestT();
  }
  unpackTo(_o) {
  }
};
var SerialTrackerGetWifiScanRequestT = class {
  constructor() {
  }
  pack(builder) {
    return SerialTrackerGetWifiScanRequest.createSerialTrackerGetWifiScanRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/serial-tracker-reboot-request.ts
var flatbuffers114 = __toESM(require_js(), 1);
var SerialTrackerRebootRequest = class _SerialTrackerRebootRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSerialTrackerRebootRequest(bb, obj) {
    return (obj || new _SerialTrackerRebootRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSerialTrackerRebootRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers114.SIZE_PREFIX_LENGTH);
    return (obj || new _SerialTrackerRebootRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startSerialTrackerRebootRequest(builder) {
    builder.startObject(0);
  }
  static endSerialTrackerRebootRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSerialTrackerRebootRequest(builder) {
    _SerialTrackerRebootRequest.startSerialTrackerRebootRequest(builder);
    return _SerialTrackerRebootRequest.endSerialTrackerRebootRequest(builder);
  }
  unpack() {
    return new SerialTrackerRebootRequestT();
  }
  unpackTo(_o) {
  }
};
var SerialTrackerRebootRequestT = class {
  constructor() {
  }
  pack(builder) {
    return SerialTrackerRebootRequest.createSerialTrackerRebootRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/serial-update-response.ts
var flatbuffers115 = __toESM(require_js(), 1);
var SerialUpdateResponse = class _SerialUpdateResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSerialUpdateResponse(bb, obj) {
    return (obj || new _SerialUpdateResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSerialUpdateResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers115.SIZE_PREFIX_LENGTH);
    return (obj || new _SerialUpdateResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  log(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  closed() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  device(obj) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? (obj || new SerialDevice()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startSerialUpdateResponse(builder) {
    builder.startObject(3);
  }
  static addLog(builder, logOffset) {
    builder.addFieldOffset(0, logOffset, 0);
  }
  static addClosed(builder, closed) {
    builder.addFieldInt8(1, +closed, 0);
  }
  static addDevice(builder, deviceOffset) {
    builder.addFieldOffset(2, deviceOffset, 0);
  }
  static endSerialUpdateResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new SerialUpdateResponseT(
      this.log(),
      this.closed(),
      this.device() !== null ? this.device().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.log = this.log();
    _o.closed = this.closed();
    _o.device = this.device() !== null ? this.device().unpack() : null;
  }
};
var SerialUpdateResponseT = class {
  constructor(log = null, closed = false, device = null) {
    this.log = log;
    this.closed = closed;
    this.device = device;
  }
  log;
  closed;
  device;
  pack(builder) {
    const log = this.log !== null ? builder.createString(this.log) : 0;
    const device = this.device !== null ? this.device.pack(builder) : 0;
    SerialUpdateResponse.startSerialUpdateResponse(builder);
    SerialUpdateResponse.addLog(builder, log);
    SerialUpdateResponse.addClosed(builder, this.closed);
    SerialUpdateResponse.addDevice(builder, device);
    return SerialUpdateResponse.endSerialUpdateResponse(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/server-infos-request.ts
var flatbuffers116 = __toESM(require_js(), 1);
var ServerInfosRequest = class _ServerInfosRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsServerInfosRequest(bb, obj) {
    return (obj || new _ServerInfosRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsServerInfosRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers116.SIZE_PREFIX_LENGTH);
    return (obj || new _ServerInfosRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startServerInfosRequest(builder) {
    builder.startObject(0);
  }
  static endServerInfosRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createServerInfosRequest(builder) {
    _ServerInfosRequest.startServerInfosRequest(builder);
    return _ServerInfosRequest.endServerInfosRequest(builder);
  }
  unpack() {
    return new ServerInfosRequestT();
  }
  unpackTo(_o) {
  }
};
var ServerInfosRequestT = class {
  constructor() {
  }
  pack(builder) {
    return ServerInfosRequest.createServerInfosRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/server-infos-response.ts
var flatbuffers117 = __toESM(require_js(), 1);
var ServerInfosResponse = class _ServerInfosResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsServerInfosResponse(bb, obj) {
    return (obj || new _ServerInfosResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsServerInfosResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers117.SIZE_PREFIX_LENGTH);
    return (obj || new _ServerInfosResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  localIp(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startServerInfosResponse(builder) {
    builder.startObject(1);
  }
  static addLocalIp(builder, localIpOffset) {
    builder.addFieldOffset(0, localIpOffset, 0);
  }
  static endServerInfosResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createServerInfosResponse(builder, localIpOffset) {
    _ServerInfosResponse.startServerInfosResponse(builder);
    _ServerInfosResponse.addLocalIp(builder, localIpOffset);
    return _ServerInfosResponse.endServerInfosResponse(builder);
  }
  unpack() {
    return new ServerInfosResponseT(
      this.localIp()
    );
  }
  unpackTo(_o) {
    _o.localIp = this.localIp();
  }
};
var ServerInfosResponseT = class {
  constructor(localIp = null) {
    this.localIp = localIp;
  }
  localIp;
  pack(builder) {
    const localIp = this.localIp !== null ? builder.createString(this.localIp) : 0;
    return ServerInfosResponse.createServerInfosResponse(
      builder,
      localIp
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/set-pause-tracking-request.ts
var flatbuffers118 = __toESM(require_js(), 1);
var SetPauseTrackingRequest = class _SetPauseTrackingRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSetPauseTrackingRequest(bb, obj) {
    return (obj || new _SetPauseTrackingRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSetPauseTrackingRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers118.SIZE_PREFIX_LENGTH);
    return (obj || new _SetPauseTrackingRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  /**
   * Pauses skeleton tracking if true, resumes skeleton tracking if false.
   */
  pauseTracking() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startSetPauseTrackingRequest(builder) {
    builder.startObject(1);
  }
  static addPauseTracking(builder, pauseTracking) {
    builder.addFieldInt8(0, +pauseTracking, 0);
  }
  static endSetPauseTrackingRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSetPauseTrackingRequest(builder, pauseTracking) {
    _SetPauseTrackingRequest.startSetPauseTrackingRequest(builder);
    _SetPauseTrackingRequest.addPauseTracking(builder, pauseTracking);
    return _SetPauseTrackingRequest.endSetPauseTrackingRequest(builder);
  }
  unpack() {
    return new SetPauseTrackingRequestT(
      this.pauseTracking()
    );
  }
  unpackTo(_o) {
    _o.pauseTracking = this.pauseTracking();
  }
};
var SetPauseTrackingRequestT = class {
  constructor(pauseTracking = false) {
    this.pauseTracking = pauseTracking;
  }
  pauseTracking;
  pack(builder) {
    return SetPauseTrackingRequest.createSetPauseTrackingRequest(
      builder,
      this.pauseTracking
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/set-wifi-request.ts
var flatbuffers119 = __toESM(require_js(), 1);
var SetWifiRequest = class _SetWifiRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSetWifiRequest(bb, obj) {
    return (obj || new _SetWifiRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSetWifiRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers119.SIZE_PREFIX_LENGTH);
    return (obj || new _SetWifiRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  ssid(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  password(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startSetWifiRequest(builder) {
    builder.startObject(2);
  }
  static addSsid(builder, ssidOffset) {
    builder.addFieldOffset(0, ssidOffset, 0);
  }
  static addPassword(builder, passwordOffset) {
    builder.addFieldOffset(1, passwordOffset, 0);
  }
  static endSetWifiRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSetWifiRequest(builder, ssidOffset, passwordOffset) {
    _SetWifiRequest.startSetWifiRequest(builder);
    _SetWifiRequest.addSsid(builder, ssidOffset);
    _SetWifiRequest.addPassword(builder, passwordOffset);
    return _SetWifiRequest.endSetWifiRequest(builder);
  }
  unpack() {
    return new SetWifiRequestT(
      this.ssid(),
      this.password()
    );
  }
  unpackTo(_o) {
    _o.ssid = this.ssid();
    _o.password = this.password();
  }
};
var SetWifiRequestT = class {
  constructor(ssid = null, password = null) {
    this.ssid = ssid;
    this.password = password;
  }
  ssid;
  password;
  pack(builder) {
    const ssid = this.ssid !== null ? builder.createString(this.ssid) : 0;
    const password = this.password !== null ? builder.createString(this.password) : 0;
    return SetWifiRequest.createSetWifiRequest(
      builder,
      ssid,
      password
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/settings-request.ts
var flatbuffers120 = __toESM(require_js(), 1);
var SettingsRequest = class _SettingsRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSettingsRequest(bb, obj) {
    return (obj || new _SettingsRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSettingsRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers120.SIZE_PREFIX_LENGTH);
    return (obj || new _SettingsRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startSettingsRequest(builder) {
    builder.startObject(0);
  }
  static endSettingsRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSettingsRequest(builder) {
    _SettingsRequest.startSettingsRequest(builder);
    return _SettingsRequest.endSettingsRequest(builder);
  }
  unpack() {
    return new SettingsRequestT();
  }
  unpackTo(_o) {
  }
};
var SettingsRequestT = class {
  constructor() {
  }
  pack(builder) {
    return SettingsRequest.createSettingsRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/settings-reset-request.ts
var flatbuffers121 = __toESM(require_js(), 1);
var SettingsResetRequest = class _SettingsResetRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSettingsResetRequest(bb, obj) {
    return (obj || new _SettingsResetRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSettingsResetRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers121.SIZE_PREFIX_LENGTH);
    return (obj || new _SettingsResetRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startSettingsResetRequest(builder) {
    builder.startObject(0);
  }
  static endSettingsResetRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSettingsResetRequest(builder) {
    _SettingsResetRequest.startSettingsResetRequest(builder);
    return _SettingsResetRequest.endSettingsResetRequest(builder);
  }
  unpack() {
    return new SettingsResetRequestT();
  }
  unpackTo(_o) {
  }
};
var SettingsResetRequestT = class {
  constructor() {
  }
  pack(builder) {
    return SettingsResetRequest.createSettingsResetRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/settings-response.ts
var flatbuffers122 = __toESM(require_js(), 1);
var SettingsResponse = class _SettingsResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSettingsResponse(bb, obj) {
    return (obj || new _SettingsResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSettingsResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers122.SIZE_PREFIX_LENGTH);
    return (obj || new _SettingsResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  steamVrTrackers(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new SteamVRTrackersSetting()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  filtering(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? (obj || new FilteringSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  driftCompensation(obj) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? (obj || new DriftCompensationSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  oscRouter(obj) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? (obj || new OSCRouterSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  vrcOsc(obj) {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? (obj || new VRCOSCSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  vmcOsc(obj) {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? (obj || new VMCOSCSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  modelSettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? (obj || new ModelSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  tapDetectionSettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? (obj || new TapDetectionSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  autoBoneSettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? (obj || new AutoBoneSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  resetsSettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 22);
    return offset ? (obj || new ResetsSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  stayAligned(obj) {
    const offset = this.bb.__offset(this.bb_pos, 24);
    return offset ? (obj || new StayAlignedSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  hidSettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 26);
    return offset ? (obj || new HIDSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  timeout(obj) {
    const offset = this.bb.__offset(this.bb_pos, 28);
    return offset ? (obj || new TimeoutSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  velocitySettings(obj) {
    const offset = this.bb.__offset(this.bb_pos, 30);
    return offset ? (obj || new VelocitySettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  vrm(obj) {
    const offset = this.bb.__offset(this.bb_pos, 32);
    return offset ? (obj || new VRMSettings()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startSettingsResponse(builder) {
    builder.startObject(15);
  }
  static addSteamVrTrackers(builder, steamVrTrackersOffset) {
    builder.addFieldOffset(0, steamVrTrackersOffset, 0);
  }
  static addFiltering(builder, filteringOffset) {
    builder.addFieldOffset(1, filteringOffset, 0);
  }
  static addDriftCompensation(builder, driftCompensationOffset) {
    builder.addFieldOffset(2, driftCompensationOffset, 0);
  }
  static addOscRouter(builder, oscRouterOffset) {
    builder.addFieldOffset(3, oscRouterOffset, 0);
  }
  static addVrcOsc(builder, vrcOscOffset) {
    builder.addFieldOffset(4, vrcOscOffset, 0);
  }
  static addVmcOsc(builder, vmcOscOffset) {
    builder.addFieldOffset(5, vmcOscOffset, 0);
  }
  static addModelSettings(builder, modelSettingsOffset) {
    builder.addFieldOffset(6, modelSettingsOffset, 0);
  }
  static addTapDetectionSettings(builder, tapDetectionSettingsOffset) {
    builder.addFieldOffset(7, tapDetectionSettingsOffset, 0);
  }
  static addAutoBoneSettings(builder, autoBoneSettingsOffset) {
    builder.addFieldOffset(8, autoBoneSettingsOffset, 0);
  }
  static addResetsSettings(builder, resetsSettingsOffset) {
    builder.addFieldOffset(9, resetsSettingsOffset, 0);
  }
  static addStayAligned(builder, stayAlignedOffset) {
    builder.addFieldOffset(10, stayAlignedOffset, 0);
  }
  static addHidSettings(builder, hidSettingsOffset) {
    builder.addFieldOffset(11, hidSettingsOffset, 0);
  }
  static addTimeout(builder, timeoutOffset) {
    builder.addFieldOffset(12, timeoutOffset, 0);
  }
  static addVelocitySettings(builder, velocitySettingsOffset) {
    builder.addFieldOffset(13, velocitySettingsOffset, 0);
  }
  static addVrm(builder, vrmOffset) {
    builder.addFieldOffset(14, vrmOffset, 0);
  }
  static endSettingsResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new SettingsResponseT(
      this.steamVrTrackers() !== null ? this.steamVrTrackers().unpack() : null,
      this.filtering() !== null ? this.filtering().unpack() : null,
      this.driftCompensation() !== null ? this.driftCompensation().unpack() : null,
      this.oscRouter() !== null ? this.oscRouter().unpack() : null,
      this.vrcOsc() !== null ? this.vrcOsc().unpack() : null,
      this.vmcOsc() !== null ? this.vmcOsc().unpack() : null,
      this.modelSettings() !== null ? this.modelSettings().unpack() : null,
      this.tapDetectionSettings() !== null ? this.tapDetectionSettings().unpack() : null,
      this.autoBoneSettings() !== null ? this.autoBoneSettings().unpack() : null,
      this.resetsSettings() !== null ? this.resetsSettings().unpack() : null,
      this.stayAligned() !== null ? this.stayAligned().unpack() : null,
      this.hidSettings() !== null ? this.hidSettings().unpack() : null,
      this.timeout() !== null ? this.timeout().unpack() : null,
      this.velocitySettings() !== null ? this.velocitySettings().unpack() : null,
      this.vrm() !== null ? this.vrm().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.steamVrTrackers = this.steamVrTrackers() !== null ? this.steamVrTrackers().unpack() : null;
    _o.filtering = this.filtering() !== null ? this.filtering().unpack() : null;
    _o.driftCompensation = this.driftCompensation() !== null ? this.driftCompensation().unpack() : null;
    _o.oscRouter = this.oscRouter() !== null ? this.oscRouter().unpack() : null;
    _o.vrcOsc = this.vrcOsc() !== null ? this.vrcOsc().unpack() : null;
    _o.vmcOsc = this.vmcOsc() !== null ? this.vmcOsc().unpack() : null;
    _o.modelSettings = this.modelSettings() !== null ? this.modelSettings().unpack() : null;
    _o.tapDetectionSettings = this.tapDetectionSettings() !== null ? this.tapDetectionSettings().unpack() : null;
    _o.autoBoneSettings = this.autoBoneSettings() !== null ? this.autoBoneSettings().unpack() : null;
    _o.resetsSettings = this.resetsSettings() !== null ? this.resetsSettings().unpack() : null;
    _o.stayAligned = this.stayAligned() !== null ? this.stayAligned().unpack() : null;
    _o.hidSettings = this.hidSettings() !== null ? this.hidSettings().unpack() : null;
    _o.timeout = this.timeout() !== null ? this.timeout().unpack() : null;
    _o.velocitySettings = this.velocitySettings() !== null ? this.velocitySettings().unpack() : null;
    _o.vrm = this.vrm() !== null ? this.vrm().unpack() : null;
  }
};
var SettingsResponseT = class {
  constructor(steamVrTrackers = null, filtering = null, driftCompensation = null, oscRouter = null, vrcOsc = null, vmcOsc = null, modelSettings = null, tapDetectionSettings = null, autoBoneSettings = null, resetsSettings = null, stayAligned = null, hidSettings = null, timeout2 = null, velocitySettings = null, vrm = null) {
    this.steamVrTrackers = steamVrTrackers;
    this.filtering = filtering;
    this.driftCompensation = driftCompensation;
    this.oscRouter = oscRouter;
    this.vrcOsc = vrcOsc;
    this.vmcOsc = vmcOsc;
    this.modelSettings = modelSettings;
    this.tapDetectionSettings = tapDetectionSettings;
    this.autoBoneSettings = autoBoneSettings;
    this.resetsSettings = resetsSettings;
    this.stayAligned = stayAligned;
    this.hidSettings = hidSettings;
    this.timeout = timeout2;
    this.velocitySettings = velocitySettings;
    this.vrm = vrm;
  }
  steamVrTrackers;
  filtering;
  driftCompensation;
  oscRouter;
  vrcOsc;
  vmcOsc;
  modelSettings;
  tapDetectionSettings;
  autoBoneSettings;
  resetsSettings;
  stayAligned;
  hidSettings;
  timeout;
  velocitySettings;
  vrm;
  pack(builder) {
    const steamVrTrackers = this.steamVrTrackers !== null ? this.steamVrTrackers.pack(builder) : 0;
    const filtering = this.filtering !== null ? this.filtering.pack(builder) : 0;
    const driftCompensation = this.driftCompensation !== null ? this.driftCompensation.pack(builder) : 0;
    const oscRouter = this.oscRouter !== null ? this.oscRouter.pack(builder) : 0;
    const vrcOsc = this.vrcOsc !== null ? this.vrcOsc.pack(builder) : 0;
    const vmcOsc = this.vmcOsc !== null ? this.vmcOsc.pack(builder) : 0;
    const modelSettings = this.modelSettings !== null ? this.modelSettings.pack(builder) : 0;
    const tapDetectionSettings = this.tapDetectionSettings !== null ? this.tapDetectionSettings.pack(builder) : 0;
    const autoBoneSettings = this.autoBoneSettings !== null ? this.autoBoneSettings.pack(builder) : 0;
    const resetsSettings = this.resetsSettings !== null ? this.resetsSettings.pack(builder) : 0;
    const stayAligned = this.stayAligned !== null ? this.stayAligned.pack(builder) : 0;
    const hidSettings = this.hidSettings !== null ? this.hidSettings.pack(builder) : 0;
    const timeout2 = this.timeout !== null ? this.timeout.pack(builder) : 0;
    const velocitySettings = this.velocitySettings !== null ? this.velocitySettings.pack(builder) : 0;
    const vrm = this.vrm !== null ? this.vrm.pack(builder) : 0;
    SettingsResponse.startSettingsResponse(builder);
    SettingsResponse.addSteamVrTrackers(builder, steamVrTrackers);
    SettingsResponse.addFiltering(builder, filtering);
    SettingsResponse.addDriftCompensation(builder, driftCompensation);
    SettingsResponse.addOscRouter(builder, oscRouter);
    SettingsResponse.addVrcOsc(builder, vrcOsc);
    SettingsResponse.addVmcOsc(builder, vmcOsc);
    SettingsResponse.addModelSettings(builder, modelSettings);
    SettingsResponse.addTapDetectionSettings(builder, tapDetectionSettings);
    SettingsResponse.addAutoBoneSettings(builder, autoBoneSettings);
    SettingsResponse.addResetsSettings(builder, resetsSettings);
    SettingsResponse.addStayAligned(builder, stayAligned);
    SettingsResponse.addHidSettings(builder, hidSettings);
    SettingsResponse.addTimeout(builder, timeout2);
    SettingsResponse.addVelocitySettings(builder, velocitySettings);
    SettingsResponse.addVrm(builder, vrm);
    return SettingsResponse.endSettingsResponse(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/skeleton-config-request.ts
var flatbuffers123 = __toESM(require_js(), 1);
var SkeletonConfigRequest = class _SkeletonConfigRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSkeletonConfigRequest(bb, obj) {
    return (obj || new _SkeletonConfigRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSkeletonConfigRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers123.SIZE_PREFIX_LENGTH);
    return (obj || new _SkeletonConfigRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startSkeletonConfigRequest(builder) {
    builder.startObject(0);
  }
  static endSkeletonConfigRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSkeletonConfigRequest(builder) {
    _SkeletonConfigRequest.startSkeletonConfigRequest(builder);
    return _SkeletonConfigRequest.endSkeletonConfigRequest(builder);
  }
  unpack() {
    return new SkeletonConfigRequestT();
  }
  unpackTo(_o) {
  }
};
var SkeletonConfigRequestT = class {
  constructor() {
  }
  pack(builder) {
    return SkeletonConfigRequest.createSkeletonConfigRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/skeleton-config-response.ts
var flatbuffers124 = __toESM(require_js(), 1);
var SkeletonConfigResponse = class _SkeletonConfigResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSkeletonConfigResponse(bb, obj) {
    return (obj || new _SkeletonConfigResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSkeletonConfigResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers124.SIZE_PREFIX_LENGTH);
    return (obj || new _SkeletonConfigResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  skeletonParts(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new SkeletonPart()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  skeletonPartsLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  userHeight() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  static startSkeletonConfigResponse(builder) {
    builder.startObject(2);
  }
  static addSkeletonParts(builder, skeletonPartsOffset) {
    builder.addFieldOffset(0, skeletonPartsOffset, 0);
  }
  static createSkeletonPartsVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startSkeletonPartsVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static addUserHeight(builder, userHeight) {
    builder.addFieldFloat32(1, userHeight, 0);
  }
  static endSkeletonConfigResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSkeletonConfigResponse(builder, skeletonPartsOffset, userHeight) {
    _SkeletonConfigResponse.startSkeletonConfigResponse(builder);
    _SkeletonConfigResponse.addSkeletonParts(builder, skeletonPartsOffset);
    _SkeletonConfigResponse.addUserHeight(builder, userHeight);
    return _SkeletonConfigResponse.endSkeletonConfigResponse(builder);
  }
  unpack() {
    return new SkeletonConfigResponseT(
      this.bb.createObjList(this.skeletonParts.bind(this), this.skeletonPartsLength()),
      this.userHeight()
    );
  }
  unpackTo(_o) {
    _o.skeletonParts = this.bb.createObjList(this.skeletonParts.bind(this), this.skeletonPartsLength());
    _o.userHeight = this.userHeight();
  }
};
var SkeletonConfigResponseT = class {
  constructor(skeletonParts = [], userHeight = 0) {
    this.skeletonParts = skeletonParts;
    this.userHeight = userHeight;
  }
  skeletonParts;
  userHeight;
  pack(builder) {
    const skeletonParts = SkeletonConfigResponse.createSkeletonPartsVector(builder, builder.createObjectOffsetList(this.skeletonParts));
    return SkeletonConfigResponse.createSkeletonConfigResponse(
      builder,
      skeletonParts,
      this.userHeight
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/skeleton-reset-all-request.ts
var flatbuffers125 = __toESM(require_js(), 1);
var SkeletonResetAllRequest = class _SkeletonResetAllRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsSkeletonResetAllRequest(bb, obj) {
    return (obj || new _SkeletonResetAllRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsSkeletonResetAllRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers125.SIZE_PREFIX_LENGTH);
    return (obj || new _SkeletonResetAllRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startSkeletonResetAllRequest(builder) {
    builder.startObject(0);
  }
  static endSkeletonResetAllRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createSkeletonResetAllRequest(builder) {
    _SkeletonResetAllRequest.startSkeletonResetAllRequest(builder);
    return _SkeletonResetAllRequest.endSkeletonResetAllRequest(builder);
  }
  unpack() {
    return new SkeletonResetAllRequestT();
  }
  unpackTo(_o) {
  }
};
var SkeletonResetAllRequestT = class {
  constructor() {
  }
  pack(builder) {
    return SkeletonResetAllRequest.createSkeletonResetAllRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/start-user-height-calibration.ts
var flatbuffers126 = __toESM(require_js(), 1);
var StartUserHeightCalibration = class _StartUserHeightCalibration {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStartUserHeightCalibration(bb, obj) {
    return (obj || new _StartUserHeightCalibration()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStartUserHeightCalibration(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers126.SIZE_PREFIX_LENGTH);
    return (obj || new _StartUserHeightCalibration()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startStartUserHeightCalibration(builder) {
    builder.startObject(0);
  }
  static endStartUserHeightCalibration(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStartUserHeightCalibration(builder) {
    _StartUserHeightCalibration.startStartUserHeightCalibration(builder);
    return _StartUserHeightCalibration.endStartUserHeightCalibration(builder);
  }
  unpack() {
    return new StartUserHeightCalibrationT();
  }
  unpackTo(_o) {
  }
};
var StartUserHeightCalibrationT = class {
  constructor() {
  }
  pack(builder) {
    return StartUserHeightCalibration.createStartUserHeightCalibration(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/start-wifi-provisioning-request.ts
var flatbuffers127 = __toESM(require_js(), 1);
var StartWifiProvisioningRequest = class _StartWifiProvisioningRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStartWifiProvisioningRequest(bb, obj) {
    return (obj || new _StartWifiProvisioningRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStartWifiProvisioningRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers127.SIZE_PREFIX_LENGTH);
    return (obj || new _StartWifiProvisioningRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  ssid(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  password(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  port(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startStartWifiProvisioningRequest(builder) {
    builder.startObject(3);
  }
  static addSsid(builder, ssidOffset) {
    builder.addFieldOffset(0, ssidOffset, 0);
  }
  static addPassword(builder, passwordOffset) {
    builder.addFieldOffset(1, passwordOffset, 0);
  }
  static addPort(builder, portOffset) {
    builder.addFieldOffset(2, portOffset, 0);
  }
  static endStartWifiProvisioningRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStartWifiProvisioningRequest(builder, ssidOffset, passwordOffset, portOffset) {
    _StartWifiProvisioningRequest.startStartWifiProvisioningRequest(builder);
    _StartWifiProvisioningRequest.addSsid(builder, ssidOffset);
    _StartWifiProvisioningRequest.addPassword(builder, passwordOffset);
    _StartWifiProvisioningRequest.addPort(builder, portOffset);
    return _StartWifiProvisioningRequest.endStartWifiProvisioningRequest(builder);
  }
  unpack() {
    return new StartWifiProvisioningRequestT(
      this.ssid(),
      this.password(),
      this.port()
    );
  }
  unpackTo(_o) {
    _o.ssid = this.ssid();
    _o.password = this.password();
    _o.port = this.port();
  }
};
var StartWifiProvisioningRequestT = class {
  constructor(ssid = null, password = null, port = null) {
    this.ssid = ssid;
    this.password = password;
    this.port = port;
  }
  ssid;
  password;
  port;
  pack(builder) {
    const ssid = this.ssid !== null ? builder.createString(this.ssid) : 0;
    const password = this.password !== null ? builder.createString(this.password) : 0;
    const port = this.port !== null ? builder.createString(this.port) : 0;
    return StartWifiProvisioningRequest.createStartWifiProvisioningRequest(
      builder,
      ssid,
      password,
      port
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/status-system-fixed.ts
var flatbuffers128 = __toESM(require_js(), 1);
var StatusSystemFixed = class _StatusSystemFixed {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStatusSystemFixed(bb, obj) {
    return (obj || new _StatusSystemFixed()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStatusSystemFixed(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers128.SIZE_PREFIX_LENGTH);
    return (obj || new _StatusSystemFixed()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  fixedStatusId() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint32(this.bb_pos + offset) : 0;
  }
  static startStatusSystemFixed(builder) {
    builder.startObject(1);
  }
  static addFixedStatusId(builder, fixedStatusId) {
    builder.addFieldInt32(0, fixedStatusId, 0);
  }
  static endStatusSystemFixed(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStatusSystemFixed(builder, fixedStatusId) {
    _StatusSystemFixed.startStatusSystemFixed(builder);
    _StatusSystemFixed.addFixedStatusId(builder, fixedStatusId);
    return _StatusSystemFixed.endStatusSystemFixed(builder);
  }
  unpack() {
    return new StatusSystemFixedT(
      this.fixedStatusId()
    );
  }
  unpackTo(_o) {
    _o.fixedStatusId = this.fixedStatusId();
  }
};
var StatusSystemFixedT = class {
  constructor(fixedStatusId = 0) {
    this.fixedStatusId = fixedStatusId;
  }
  fixedStatusId;
  pack(builder) {
    return StatusSystemFixed.createStatusSystemFixed(
      builder,
      this.fixedStatusId
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/status-system-request.ts
var flatbuffers129 = __toESM(require_js(), 1);
var StatusSystemRequest = class _StatusSystemRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStatusSystemRequest(bb, obj) {
    return (obj || new _StatusSystemRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStatusSystemRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers129.SIZE_PREFIX_LENGTH);
    return (obj || new _StatusSystemRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startStatusSystemRequest(builder) {
    builder.startObject(0);
  }
  static endStatusSystemRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStatusSystemRequest(builder) {
    _StatusSystemRequest.startStatusSystemRequest(builder);
    return _StatusSystemRequest.endStatusSystemRequest(builder);
  }
  unpack() {
    return new StatusSystemRequestT();
  }
  unpackTo(_o) {
  }
};
var StatusSystemRequestT = class {
  constructor() {
  }
  pack(builder) {
    return StatusSystemRequest.createStatusSystemRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/status-system-response.ts
var flatbuffers136 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/status-message.ts
var flatbuffers135 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/status-public-network.ts
var flatbuffers130 = __toESM(require_js(), 1);
var StatusPublicNetwork = class _StatusPublicNetwork {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStatusPublicNetwork(bb, obj) {
    return (obj || new _StatusPublicNetwork()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStatusPublicNetwork(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers130.SIZE_PREFIX_LENGTH);
    return (obj || new _StatusPublicNetwork()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  adapters(index, optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb.__vector(this.bb_pos + offset) + index * 4, optionalEncoding) : null;
  }
  adaptersLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startStatusPublicNetwork(builder) {
    builder.startObject(1);
  }
  static addAdapters(builder, adaptersOffset) {
    builder.addFieldOffset(0, adaptersOffset, 0);
  }
  static createAdaptersVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startAdaptersVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endStatusPublicNetwork(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStatusPublicNetwork(builder, adaptersOffset) {
    _StatusPublicNetwork.startStatusPublicNetwork(builder);
    _StatusPublicNetwork.addAdapters(builder, adaptersOffset);
    return _StatusPublicNetwork.endStatusPublicNetwork(builder);
  }
  unpack() {
    return new StatusPublicNetworkT(
      this.bb.createScalarList(this.adapters.bind(this), this.adaptersLength())
    );
  }
  unpackTo(_o) {
    _o.adapters = this.bb.createScalarList(this.adapters.bind(this), this.adaptersLength());
  }
};
var StatusPublicNetworkT = class {
  constructor(adapters = []) {
    this.adapters = adapters;
  }
  adapters;
  pack(builder) {
    const adapters = StatusPublicNetwork.createAdaptersVector(builder, builder.createObjectOffsetList(this.adapters));
    return StatusPublicNetwork.createStatusPublicNetwork(
      builder,
      adapters
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/status-steam-vrdisconnected.ts
var flatbuffers131 = __toESM(require_js(), 1);
var StatusSteamVRDisconnected = class _StatusSteamVRDisconnected {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStatusSteamVRDisconnected(bb, obj) {
    return (obj || new _StatusSteamVRDisconnected()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStatusSteamVRDisconnected(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers131.SIZE_PREFIX_LENGTH);
    return (obj || new _StatusSteamVRDisconnected()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  bridgeSettingsName(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startStatusSteamVRDisconnected(builder) {
    builder.startObject(1);
  }
  static addBridgeSettingsName(builder, bridgeSettingsNameOffset) {
    builder.addFieldOffset(0, bridgeSettingsNameOffset, 0);
  }
  static endStatusSteamVRDisconnected(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStatusSteamVRDisconnected(builder, bridgeSettingsNameOffset) {
    _StatusSteamVRDisconnected.startStatusSteamVRDisconnected(builder);
    _StatusSteamVRDisconnected.addBridgeSettingsName(builder, bridgeSettingsNameOffset);
    return _StatusSteamVRDisconnected.endStatusSteamVRDisconnected(builder);
  }
  unpack() {
    return new StatusSteamVRDisconnectedT(
      this.bridgeSettingsName()
    );
  }
  unpackTo(_o) {
    _o.bridgeSettingsName = this.bridgeSettingsName();
  }
};
var StatusSteamVRDisconnectedT = class {
  constructor(bridgeSettingsName = null) {
    this.bridgeSettingsName = bridgeSettingsName;
  }
  bridgeSettingsName;
  pack(builder) {
    const bridgeSettingsName = this.bridgeSettingsName !== null ? builder.createString(this.bridgeSettingsName) : 0;
    return StatusSteamVRDisconnected.createStatusSteamVRDisconnected(
      builder,
      bridgeSettingsName
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/status-tracker-error.ts
var flatbuffers132 = __toESM(require_js(), 1);
var StatusTrackerError = class _StatusTrackerError {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStatusTrackerError(bb, obj) {
    return (obj || new _StatusTrackerError()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStatusTrackerError(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers132.SIZE_PREFIX_LENGTH);
    return (obj || new _StatusTrackerError()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackerId(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerId()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  trackerIdLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startStatusTrackerError(builder) {
    builder.startObject(1);
  }
  static addTrackerId(builder, trackerIdOffset) {
    builder.addFieldOffset(0, trackerIdOffset, 0);
  }
  static createTrackerIdVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startTrackerIdVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endStatusTrackerError(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStatusTrackerError(builder, trackerIdOffset) {
    _StatusTrackerError.startStatusTrackerError(builder);
    _StatusTrackerError.addTrackerId(builder, trackerIdOffset);
    return _StatusTrackerError.endStatusTrackerError(builder);
  }
  unpack() {
    return new StatusTrackerErrorT(
      this.bb.createObjList(this.trackerId.bind(this), this.trackerIdLength())
    );
  }
  unpackTo(_o) {
    _o.trackerId = this.bb.createObjList(this.trackerId.bind(this), this.trackerIdLength());
  }
};
var StatusTrackerErrorT = class {
  constructor(trackerId = []) {
    this.trackerId = trackerId;
  }
  trackerId;
  pack(builder) {
    const trackerId = StatusTrackerError.createTrackerIdVector(builder, builder.createObjectOffsetList(this.trackerId));
    return StatusTrackerError.createStatusTrackerError(
      builder,
      trackerId
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/status-tracker-reset.ts
var flatbuffers133 = __toESM(require_js(), 1);
var StatusTrackerReset = class _StatusTrackerReset {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStatusTrackerReset(bb, obj) {
    return (obj || new _StatusTrackerReset()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStatusTrackerReset(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers133.SIZE_PREFIX_LENGTH);
    return (obj || new _StatusTrackerReset()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackerId(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerId()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  trackerIdLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startStatusTrackerReset(builder) {
    builder.startObject(1);
  }
  static addTrackerId(builder, trackerIdOffset) {
    builder.addFieldOffset(0, trackerIdOffset, 0);
  }
  static createTrackerIdVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startTrackerIdVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endStatusTrackerReset(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStatusTrackerReset(builder, trackerIdOffset) {
    _StatusTrackerReset.startStatusTrackerReset(builder);
    _StatusTrackerReset.addTrackerId(builder, trackerIdOffset);
    return _StatusTrackerReset.endStatusTrackerReset(builder);
  }
  unpack() {
    return new StatusTrackerResetT(
      this.bb.createObjList(this.trackerId.bind(this), this.trackerIdLength())
    );
  }
  unpackTo(_o) {
    _o.trackerId = this.bb.createObjList(this.trackerId.bind(this), this.trackerIdLength());
  }
};
var StatusTrackerResetT = class {
  constructor(trackerId = []) {
    this.trackerId = trackerId;
  }
  trackerId;
  pack(builder) {
    const trackerId = StatusTrackerReset.createTrackerIdVector(builder, builder.createObjectOffsetList(this.trackerId));
    return StatusTrackerReset.createStatusTrackerReset(
      builder,
      trackerId
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/status-unassigned-hmd.ts
var flatbuffers134 = __toESM(require_js(), 1);
var StatusUnassignedHMD = class _StatusUnassignedHMD {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStatusUnassignedHMD(bb, obj) {
    return (obj || new _StatusUnassignedHMD()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStatusUnassignedHMD(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers134.SIZE_PREFIX_LENGTH);
    return (obj || new _StatusUnassignedHMD()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackerId(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerId()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startStatusUnassignedHMD(builder) {
    builder.startObject(1);
  }
  static addTrackerId(builder, trackerIdOffset) {
    builder.addFieldOffset(0, trackerIdOffset, 0);
  }
  static endStatusUnassignedHMD(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStatusUnassignedHMD(builder, trackerIdOffset) {
    _StatusUnassignedHMD.startStatusUnassignedHMD(builder);
    _StatusUnassignedHMD.addTrackerId(builder, trackerIdOffset);
    return _StatusUnassignedHMD.endStatusUnassignedHMD(builder);
  }
  unpack() {
    return new StatusUnassignedHMDT(
      this.trackerId() !== null ? this.trackerId().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.trackerId = this.trackerId() !== null ? this.trackerId().unpack() : null;
  }
};
var StatusUnassignedHMDT = class {
  constructor(trackerId = null) {
    this.trackerId = trackerId;
  }
  trackerId;
  pack(builder) {
    const trackerId = this.trackerId !== null ? this.trackerId.pack(builder) : 0;
    return StatusUnassignedHMD.createStatusUnassignedHMD(
      builder,
      trackerId
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/status-data.ts
var StatusData = /* @__PURE__ */ ((StatusData2) => {
  StatusData2[StatusData2["NONE"] = 0] = "NONE";
  StatusData2[StatusData2["StatusTrackerReset"] = 1] = "StatusTrackerReset";
  StatusData2[StatusData2["StatusTrackerError"] = 2] = "StatusTrackerError";
  StatusData2[StatusData2["StatusSteamVRDisconnected"] = 3] = "StatusSteamVRDisconnected";
  StatusData2[StatusData2["StatusUnassignedHMD"] = 4] = "StatusUnassignedHMD";
  StatusData2[StatusData2["StatusPublicNetwork"] = 5] = "StatusPublicNetwork";
  return StatusData2;
})(StatusData || {});
function unionToStatusData(type, accessor) {
  switch (StatusData[type]) {
    case "NONE":
      return null;
    case "StatusTrackerReset":
      return accessor(new StatusTrackerReset());
    case "StatusTrackerError":
      return accessor(new StatusTrackerError());
    case "StatusSteamVRDisconnected":
      return accessor(new StatusSteamVRDisconnected());
    case "StatusUnassignedHMD":
      return accessor(new StatusUnassignedHMD());
    case "StatusPublicNetwork":
      return accessor(new StatusPublicNetwork());
    default:
      return null;
  }
}

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/status-message.ts
var StatusMessage = class _StatusMessage {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStatusMessage(bb, obj) {
    return (obj || new _StatusMessage()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStatusMessage(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers135.SIZE_PREFIX_LENGTH);
    return (obj || new _StatusMessage()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  /**
   * The status ID
   */
  id() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint32(this.bb_pos + offset) : 0;
  }
  /**
   * This should be prioritized in the GUI in some way if true
   */
  prioritized() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  dataType() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  data(obj) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.__union(obj, this.bb_pos + offset) : null;
  }
  static startStatusMessage(builder) {
    builder.startObject(4);
  }
  static addId(builder, id) {
    builder.addFieldInt32(0, id, 0);
  }
  static addPrioritized(builder, prioritized) {
    builder.addFieldInt8(1, +prioritized, 0);
  }
  static addDataType(builder, dataType) {
    builder.addFieldInt8(2, dataType, 0 /* NONE */);
  }
  static addData(builder, dataOffset) {
    builder.addFieldOffset(3, dataOffset, 0);
  }
  static endStatusMessage(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStatusMessage(builder, id, prioritized, dataType, dataOffset) {
    _StatusMessage.startStatusMessage(builder);
    _StatusMessage.addId(builder, id);
    _StatusMessage.addPrioritized(builder, prioritized);
    _StatusMessage.addDataType(builder, dataType);
    _StatusMessage.addData(builder, dataOffset);
    return _StatusMessage.endStatusMessage(builder);
  }
  unpack() {
    return new StatusMessageT(
      this.id(),
      this.prioritized(),
      this.dataType(),
      (() => {
        const temp = unionToStatusData(this.dataType(), this.data.bind(this));
        if (temp === null) {
          return null;
        }
        return temp.unpack();
      })()
    );
  }
  unpackTo(_o) {
    _o.id = this.id();
    _o.prioritized = this.prioritized();
    _o.dataType = this.dataType();
    _o.data = (() => {
      const temp = unionToStatusData(this.dataType(), this.data.bind(this));
      if (temp === null) {
        return null;
      }
      return temp.unpack();
    })();
  }
};
var StatusMessageT = class {
  constructor(id = 0, prioritized = false, dataType = 0 /* NONE */, data = null) {
    this.id = id;
    this.prioritized = prioritized;
    this.dataType = dataType;
    this.data = data;
  }
  id;
  prioritized;
  dataType;
  data;
  pack(builder) {
    const data = builder.createObjectOffset(this.data);
    return StatusMessage.createStatusMessage(
      builder,
      this.id,
      this.prioritized,
      this.dataType,
      data
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/status-system-response.ts
var StatusSystemResponse = class _StatusSystemResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStatusSystemResponse(bb, obj) {
    return (obj || new _StatusSystemResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStatusSystemResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers136.SIZE_PREFIX_LENGTH);
    return (obj || new _StatusSystemResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  currentStatuses(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new StatusMessage()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  currentStatusesLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startStatusSystemResponse(builder) {
    builder.startObject(1);
  }
  static addCurrentStatuses(builder, currentStatusesOffset) {
    builder.addFieldOffset(0, currentStatusesOffset, 0);
  }
  static createCurrentStatusesVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startCurrentStatusesVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endStatusSystemResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStatusSystemResponse(builder, currentStatusesOffset) {
    _StatusSystemResponse.startStatusSystemResponse(builder);
    _StatusSystemResponse.addCurrentStatuses(builder, currentStatusesOffset);
    return _StatusSystemResponse.endStatusSystemResponse(builder);
  }
  unpack() {
    return new StatusSystemResponseT(
      this.bb.createObjList(this.currentStatuses.bind(this), this.currentStatusesLength())
    );
  }
  unpackTo(_o) {
    _o.currentStatuses = this.bb.createObjList(this.currentStatuses.bind(this), this.currentStatusesLength());
  }
};
var StatusSystemResponseT = class {
  constructor(currentStatuses = []) {
    this.currentStatuses = currentStatuses;
  }
  currentStatuses;
  pack(builder) {
    const currentStatuses = StatusSystemResponse.createCurrentStatusesVector(builder, builder.createObjectOffsetList(this.currentStatuses));
    return StatusSystemResponse.createStatusSystemResponse(
      builder,
      currentStatuses
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/status-system-update.ts
var flatbuffers137 = __toESM(require_js(), 1);
var StatusSystemUpdate = class _StatusSystemUpdate {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStatusSystemUpdate(bb, obj) {
    return (obj || new _StatusSystemUpdate()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStatusSystemUpdate(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers137.SIZE_PREFIX_LENGTH);
    return (obj || new _StatusSystemUpdate()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  newStatus(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new StatusMessage()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startStatusSystemUpdate(builder) {
    builder.startObject(1);
  }
  static addNewStatus(builder, newStatusOffset) {
    builder.addFieldOffset(0, newStatusOffset, 0);
  }
  static endStatusSystemUpdate(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStatusSystemUpdate(builder, newStatusOffset) {
    _StatusSystemUpdate.startStatusSystemUpdate(builder);
    _StatusSystemUpdate.addNewStatus(builder, newStatusOffset);
    return _StatusSystemUpdate.endStatusSystemUpdate(builder);
  }
  unpack() {
    return new StatusSystemUpdateT(
      this.newStatus() !== null ? this.newStatus().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.newStatus = this.newStatus() !== null ? this.newStatus().unpack() : null;
  }
};
var StatusSystemUpdateT = class {
  constructor(newStatus = null) {
    this.newStatus = newStatus;
  }
  newStatus;
  pack(builder) {
    const newStatus = this.newStatus !== null ? this.newStatus.pack(builder) : 0;
    return StatusSystemUpdate.createStatusSystemUpdate(
      builder,
      newStatus
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/stop-wifi-provisioning-request.ts
var flatbuffers138 = __toESM(require_js(), 1);
var StopWifiProvisioningRequest = class _StopWifiProvisioningRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsStopWifiProvisioningRequest(bb, obj) {
    return (obj || new _StopWifiProvisioningRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsStopWifiProvisioningRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers138.SIZE_PREFIX_LENGTH);
    return (obj || new _StopWifiProvisioningRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startStopWifiProvisioningRequest(builder) {
    builder.startObject(0);
  }
  static endStopWifiProvisioningRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createStopWifiProvisioningRequest(builder) {
    _StopWifiProvisioningRequest.startStopWifiProvisioningRequest(builder);
    return _StopWifiProvisioningRequest.endStopWifiProvisioningRequest(builder);
  }
  unpack() {
    return new StopWifiProvisioningRequestT();
  }
  unpackTo(_o) {
  }
};
var StopWifiProvisioningRequestT = class {
  constructor() {
  }
  pack(builder) {
    return StopWifiProvisioningRequest.createStopWifiProvisioningRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tap-detection-setup-notification.ts
var flatbuffers139 = __toESM(require_js(), 1);
var TapDetectionSetupNotification = class _TapDetectionSetupNotification {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTapDetectionSetupNotification(bb, obj) {
    return (obj || new _TapDetectionSetupNotification()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTapDetectionSetupNotification(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers139.SIZE_PREFIX_LENGTH);
    return (obj || new _TapDetectionSetupNotification()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackerId(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerId()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startTapDetectionSetupNotification(builder) {
    builder.startObject(1);
  }
  static addTrackerId(builder, trackerIdOffset) {
    builder.addFieldOffset(0, trackerIdOffset, 0);
  }
  static endTapDetectionSetupNotification(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTapDetectionSetupNotification(builder, trackerIdOffset) {
    _TapDetectionSetupNotification.startTapDetectionSetupNotification(builder);
    _TapDetectionSetupNotification.addTrackerId(builder, trackerIdOffset);
    return _TapDetectionSetupNotification.endTapDetectionSetupNotification(builder);
  }
  unpack() {
    return new TapDetectionSetupNotificationT(
      this.trackerId() !== null ? this.trackerId().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.trackerId = this.trackerId() !== null ? this.trackerId().unpack() : null;
  }
};
var TapDetectionSetupNotificationT = class {
  constructor(trackerId = null) {
    this.trackerId = trackerId;
  }
  trackerId;
  pack(builder) {
    const trackerId = this.trackerId !== null ? this.trackerId.pack(builder) : 0;
    return TapDetectionSetupNotification.createTapDetectionSetupNotification(
      builder,
      trackerId
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-checklist-request.ts
var flatbuffers140 = __toESM(require_js(), 1);
var TrackingChecklistRequest = class _TrackingChecklistRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackingChecklistRequest(bb, obj) {
    return (obj || new _TrackingChecklistRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackingChecklistRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers140.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackingChecklistRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startTrackingChecklistRequest(builder) {
    builder.startObject(0);
  }
  static endTrackingChecklistRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTrackingChecklistRequest(builder) {
    _TrackingChecklistRequest.startTrackingChecklistRequest(builder);
    return _TrackingChecklistRequest.endTrackingChecklistRequest(builder);
  }
  unpack() {
    return new TrackingChecklistRequestT();
  }
  unpackTo(_o) {
  }
};
var TrackingChecklistRequestT = class {
  constructor() {
  }
  pack(builder) {
    return TrackingChecklistRequest.createTrackingChecklistRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-checklist-response.ts
var flatbuffers148 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-checklist-step.ts
var flatbuffers147 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-checklist-need-calibration.ts
var flatbuffers141 = __toESM(require_js(), 1);
var TrackingChecklistNeedCalibration = class _TrackingChecklistNeedCalibration {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackingChecklistNeedCalibration(bb, obj) {
    return (obj || new _TrackingChecklistNeedCalibration()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackingChecklistNeedCalibration(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers141.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackingChecklistNeedCalibration()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackersId(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerId()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  trackersIdLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startTrackingChecklistNeedCalibration(builder) {
    builder.startObject(1);
  }
  static addTrackersId(builder, trackersIdOffset) {
    builder.addFieldOffset(0, trackersIdOffset, 0);
  }
  static createTrackersIdVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startTrackersIdVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endTrackingChecklistNeedCalibration(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTrackingChecklistNeedCalibration(builder, trackersIdOffset) {
    _TrackingChecklistNeedCalibration.startTrackingChecklistNeedCalibration(builder);
    _TrackingChecklistNeedCalibration.addTrackersId(builder, trackersIdOffset);
    return _TrackingChecklistNeedCalibration.endTrackingChecklistNeedCalibration(builder);
  }
  unpack() {
    return new TrackingChecklistNeedCalibrationT(
      this.bb.createObjList(this.trackersId.bind(this), this.trackersIdLength())
    );
  }
  unpackTo(_o) {
    _o.trackersId = this.bb.createObjList(this.trackersId.bind(this), this.trackersIdLength());
  }
};
var TrackingChecklistNeedCalibrationT = class {
  constructor(trackersId = []) {
    this.trackersId = trackersId;
  }
  trackersId;
  pack(builder) {
    const trackersId = TrackingChecklistNeedCalibration.createTrackersIdVector(builder, builder.createObjectOffsetList(this.trackersId));
    return TrackingChecklistNeedCalibration.createTrackingChecklistNeedCalibration(
      builder,
      trackersId
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-checklist-public-networks.ts
var flatbuffers142 = __toESM(require_js(), 1);
var TrackingChecklistPublicNetworks = class _TrackingChecklistPublicNetworks {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackingChecklistPublicNetworks(bb, obj) {
    return (obj || new _TrackingChecklistPublicNetworks()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackingChecklistPublicNetworks(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers142.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackingChecklistPublicNetworks()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  adapters(index, optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb.__vector(this.bb_pos + offset) + index * 4, optionalEncoding) : null;
  }
  adaptersLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startTrackingChecklistPublicNetworks(builder) {
    builder.startObject(1);
  }
  static addAdapters(builder, adaptersOffset) {
    builder.addFieldOffset(0, adaptersOffset, 0);
  }
  static createAdaptersVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startAdaptersVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endTrackingChecklistPublicNetworks(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTrackingChecklistPublicNetworks(builder, adaptersOffset) {
    _TrackingChecklistPublicNetworks.startTrackingChecklistPublicNetworks(builder);
    _TrackingChecklistPublicNetworks.addAdapters(builder, adaptersOffset);
    return _TrackingChecklistPublicNetworks.endTrackingChecklistPublicNetworks(builder);
  }
  unpack() {
    return new TrackingChecklistPublicNetworksT(
      this.bb.createScalarList(this.adapters.bind(this), this.adaptersLength())
    );
  }
  unpackTo(_o) {
    _o.adapters = this.bb.createScalarList(this.adapters.bind(this), this.adaptersLength());
  }
};
var TrackingChecklistPublicNetworksT = class {
  constructor(adapters = []) {
    this.adapters = adapters;
  }
  adapters;
  pack(builder) {
    const adapters = TrackingChecklistPublicNetworks.createAdaptersVector(builder, builder.createObjectOffsetList(this.adapters));
    return TrackingChecklistPublicNetworks.createTrackingChecklistPublicNetworks(
      builder,
      adapters
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-checklist-steam-vrdisconnected.ts
var flatbuffers143 = __toESM(require_js(), 1);
var TrackingChecklistSteamVRDisconnected = class _TrackingChecklistSteamVRDisconnected {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackingChecklistSteamVRDisconnected(bb, obj) {
    return (obj || new _TrackingChecklistSteamVRDisconnected()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackingChecklistSteamVRDisconnected(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers143.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackingChecklistSteamVRDisconnected()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  bridgeSettingsName(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  /**
   * Is the driver installed?
   */
  driverInstalled() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  /**
   * Has the driver been blocked due to SteamVR's "safe mode"?
   */
  driverBlockedBySafeMode() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  /**
   * Is the driver enabled in SteamVR settings?
   */
  driverEnabled() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startTrackingChecklistSteamVRDisconnected(builder) {
    builder.startObject(4);
  }
  static addBridgeSettingsName(builder, bridgeSettingsNameOffset) {
    builder.addFieldOffset(0, bridgeSettingsNameOffset, 0);
  }
  static addDriverInstalled(builder, driverInstalled) {
    builder.addFieldInt8(1, +driverInstalled, 0);
  }
  static addDriverBlockedBySafeMode(builder, driverBlockedBySafeMode) {
    builder.addFieldInt8(2, +driverBlockedBySafeMode, 0);
  }
  static addDriverEnabled(builder, driverEnabled) {
    builder.addFieldInt8(3, +driverEnabled, 0);
  }
  static endTrackingChecklistSteamVRDisconnected(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTrackingChecklistSteamVRDisconnected(builder, bridgeSettingsNameOffset, driverInstalled, driverBlockedBySafeMode, driverEnabled) {
    _TrackingChecklistSteamVRDisconnected.startTrackingChecklistSteamVRDisconnected(builder);
    _TrackingChecklistSteamVRDisconnected.addBridgeSettingsName(builder, bridgeSettingsNameOffset);
    _TrackingChecklistSteamVRDisconnected.addDriverInstalled(builder, driverInstalled);
    _TrackingChecklistSteamVRDisconnected.addDriverBlockedBySafeMode(builder, driverBlockedBySafeMode);
    _TrackingChecklistSteamVRDisconnected.addDriverEnabled(builder, driverEnabled);
    return _TrackingChecklistSteamVRDisconnected.endTrackingChecklistSteamVRDisconnected(builder);
  }
  unpack() {
    return new TrackingChecklistSteamVRDisconnectedT(
      this.bridgeSettingsName(),
      this.driverInstalled(),
      this.driverBlockedBySafeMode(),
      this.driverEnabled()
    );
  }
  unpackTo(_o) {
    _o.bridgeSettingsName = this.bridgeSettingsName();
    _o.driverInstalled = this.driverInstalled();
    _o.driverBlockedBySafeMode = this.driverBlockedBySafeMode();
    _o.driverEnabled = this.driverEnabled();
  }
};
var TrackingChecklistSteamVRDisconnectedT = class {
  constructor(bridgeSettingsName = null, driverInstalled = false, driverBlockedBySafeMode = false, driverEnabled = false) {
    this.bridgeSettingsName = bridgeSettingsName;
    this.driverInstalled = driverInstalled;
    this.driverBlockedBySafeMode = driverBlockedBySafeMode;
    this.driverEnabled = driverEnabled;
  }
  bridgeSettingsName;
  driverInstalled;
  driverBlockedBySafeMode;
  driverEnabled;
  pack(builder) {
    const bridgeSettingsName = this.bridgeSettingsName !== null ? builder.createString(this.bridgeSettingsName) : 0;
    return TrackingChecklistSteamVRDisconnected.createTrackingChecklistSteamVRDisconnected(
      builder,
      bridgeSettingsName,
      this.driverInstalled,
      this.driverBlockedBySafeMode,
      this.driverEnabled
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-checklist-tracker-error.ts
var flatbuffers144 = __toESM(require_js(), 1);
var TrackingChecklistTrackerError = class _TrackingChecklistTrackerError {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackingChecklistTrackerError(bb, obj) {
    return (obj || new _TrackingChecklistTrackerError()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackingChecklistTrackerError(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers144.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackingChecklistTrackerError()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackersId(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerId()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  trackersIdLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startTrackingChecklistTrackerError(builder) {
    builder.startObject(1);
  }
  static addTrackersId(builder, trackersIdOffset) {
    builder.addFieldOffset(0, trackersIdOffset, 0);
  }
  static createTrackersIdVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startTrackersIdVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endTrackingChecklistTrackerError(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTrackingChecklistTrackerError(builder, trackersIdOffset) {
    _TrackingChecklistTrackerError.startTrackingChecklistTrackerError(builder);
    _TrackingChecklistTrackerError.addTrackersId(builder, trackersIdOffset);
    return _TrackingChecklistTrackerError.endTrackingChecklistTrackerError(builder);
  }
  unpack() {
    return new TrackingChecklistTrackerErrorT(
      this.bb.createObjList(this.trackersId.bind(this), this.trackersIdLength())
    );
  }
  unpackTo(_o) {
    _o.trackersId = this.bb.createObjList(this.trackersId.bind(this), this.trackersIdLength());
  }
};
var TrackingChecklistTrackerErrorT = class {
  constructor(trackersId = []) {
    this.trackersId = trackersId;
  }
  trackersId;
  pack(builder) {
    const trackersId = TrackingChecklistTrackerError.createTrackersIdVector(builder, builder.createObjectOffsetList(this.trackersId));
    return TrackingChecklistTrackerError.createTrackingChecklistTrackerError(
      builder,
      trackersId
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-checklist-tracker-reset.ts
var flatbuffers145 = __toESM(require_js(), 1);
var TrackingChecklistTrackerReset = class _TrackingChecklistTrackerReset {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackingChecklistTrackerReset(bb, obj) {
    return (obj || new _TrackingChecklistTrackerReset()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackingChecklistTrackerReset(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers145.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackingChecklistTrackerReset()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackersId(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerId()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  trackersIdLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startTrackingChecklistTrackerReset(builder) {
    builder.startObject(1);
  }
  static addTrackersId(builder, trackersIdOffset) {
    builder.addFieldOffset(0, trackersIdOffset, 0);
  }
  static createTrackersIdVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startTrackersIdVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endTrackingChecklistTrackerReset(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTrackingChecklistTrackerReset(builder, trackersIdOffset) {
    _TrackingChecklistTrackerReset.startTrackingChecklistTrackerReset(builder);
    _TrackingChecklistTrackerReset.addTrackersId(builder, trackersIdOffset);
    return _TrackingChecklistTrackerReset.endTrackingChecklistTrackerReset(builder);
  }
  unpack() {
    return new TrackingChecklistTrackerResetT(
      this.bb.createObjList(this.trackersId.bind(this), this.trackersIdLength())
    );
  }
  unpackTo(_o) {
    _o.trackersId = this.bb.createObjList(this.trackersId.bind(this), this.trackersIdLength());
  }
};
var TrackingChecklistTrackerResetT = class {
  constructor(trackersId = []) {
    this.trackersId = trackersId;
  }
  trackersId;
  pack(builder) {
    const trackersId = TrackingChecklistTrackerReset.createTrackersIdVector(builder, builder.createObjectOffsetList(this.trackersId));
    return TrackingChecklistTrackerReset.createTrackingChecklistTrackerReset(
      builder,
      trackersId
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-checklist-unassigned-hmd.ts
var flatbuffers146 = __toESM(require_js(), 1);
var TrackingChecklistUnassignedHMD = class _TrackingChecklistUnassignedHMD {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackingChecklistUnassignedHMD(bb, obj) {
    return (obj || new _TrackingChecklistUnassignedHMD()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackingChecklistUnassignedHMD(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers146.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackingChecklistUnassignedHMD()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  trackerId(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackerId()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  static startTrackingChecklistUnassignedHMD(builder) {
    builder.startObject(1);
  }
  static addTrackerId(builder, trackerIdOffset) {
    builder.addFieldOffset(0, trackerIdOffset, 0);
  }
  static endTrackingChecklistUnassignedHMD(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTrackingChecklistUnassignedHMD(builder, trackerIdOffset) {
    _TrackingChecklistUnassignedHMD.startTrackingChecklistUnassignedHMD(builder);
    _TrackingChecklistUnassignedHMD.addTrackerId(builder, trackerIdOffset);
    return _TrackingChecklistUnassignedHMD.endTrackingChecklistUnassignedHMD(builder);
  }
  unpack() {
    return new TrackingChecklistUnassignedHMDT(
      this.trackerId() !== null ? this.trackerId().unpack() : null
    );
  }
  unpackTo(_o) {
    _o.trackerId = this.trackerId() !== null ? this.trackerId().unpack() : null;
  }
};
var TrackingChecklistUnassignedHMDT = class {
  constructor(trackerId = null) {
    this.trackerId = trackerId;
  }
  trackerId;
  pack(builder) {
    const trackerId = this.trackerId !== null ? this.trackerId.pack(builder) : 0;
    return TrackingChecklistUnassignedHMD.createTrackingChecklistUnassignedHMD(
      builder,
      trackerId
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-checklist-extra-data.ts
var TrackingChecklistExtraData = /* @__PURE__ */ ((TrackingChecklistExtraData2) => {
  TrackingChecklistExtraData2[TrackingChecklistExtraData2["NONE"] = 0] = "NONE";
  TrackingChecklistExtraData2[TrackingChecklistExtraData2["TrackingChecklistTrackerReset"] = 1] = "TrackingChecklistTrackerReset";
  TrackingChecklistExtraData2[TrackingChecklistExtraData2["TrackingChecklistTrackerError"] = 2] = "TrackingChecklistTrackerError";
  TrackingChecklistExtraData2[TrackingChecklistExtraData2["TrackingChecklistSteamVRDisconnected"] = 3] = "TrackingChecklistSteamVRDisconnected";
  TrackingChecklistExtraData2[TrackingChecklistExtraData2["TrackingChecklistUnassignedHMD"] = 4] = "TrackingChecklistUnassignedHMD";
  TrackingChecklistExtraData2[TrackingChecklistExtraData2["TrackingChecklistNeedCalibration"] = 5] = "TrackingChecklistNeedCalibration";
  TrackingChecklistExtraData2[TrackingChecklistExtraData2["TrackingChecklistPublicNetworks"] = 6] = "TrackingChecklistPublicNetworks";
  return TrackingChecklistExtraData2;
})(TrackingChecklistExtraData || {});
function unionToTrackingChecklistExtraData(type, accessor) {
  switch (TrackingChecklistExtraData[type]) {
    case "NONE":
      return null;
    case "TrackingChecklistTrackerReset":
      return accessor(new TrackingChecklistTrackerReset());
    case "TrackingChecklistTrackerError":
      return accessor(new TrackingChecklistTrackerError());
    case "TrackingChecklistSteamVRDisconnected":
      return accessor(new TrackingChecklistSteamVRDisconnected());
    case "TrackingChecklistUnassignedHMD":
      return accessor(new TrackingChecklistUnassignedHMD());
    case "TrackingChecklistNeedCalibration":
      return accessor(new TrackingChecklistNeedCalibration());
    case "TrackingChecklistPublicNetworks":
      return accessor(new TrackingChecklistPublicNetworks());
    default:
      return null;
  }
}

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-checklist-step.ts
var TrackingChecklistStep = class _TrackingChecklistStep {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackingChecklistStep(bb, obj) {
    return (obj || new _TrackingChecklistStep()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackingChecklistStep(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers147.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackingChecklistStep()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  id() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* UNKNOWN */;
  }
  valid() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  enabled() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  visibility() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* ALWAYS */;
  }
  optional() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  ignorable() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  extraDataType() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  extraData(obj) {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? this.bb.__union(obj, this.bb_pos + offset) : null;
  }
  static startTrackingChecklistStep(builder) {
    builder.startObject(8);
  }
  static addId(builder, id) {
    builder.addFieldInt8(0, id, 0 /* UNKNOWN */);
  }
  static addValid(builder, valid) {
    builder.addFieldInt8(1, +valid, 0);
  }
  static addEnabled(builder, enabled) {
    builder.addFieldInt8(2, +enabled, 0);
  }
  static addVisibility(builder, visibility) {
    builder.addFieldInt8(3, visibility, 0 /* ALWAYS */);
  }
  static addOptional(builder, optional) {
    builder.addFieldInt8(4, +optional, 0);
  }
  static addIgnorable(builder, ignorable) {
    builder.addFieldInt8(5, +ignorable, 0);
  }
  static addExtraDataType(builder, extraDataType) {
    builder.addFieldInt8(6, extraDataType, 0 /* NONE */);
  }
  static addExtraData(builder, extraDataOffset) {
    builder.addFieldOffset(7, extraDataOffset, 0);
  }
  static endTrackingChecklistStep(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTrackingChecklistStep(builder, id, valid, enabled, visibility, optional, ignorable, extraDataType, extraDataOffset) {
    _TrackingChecklistStep.startTrackingChecklistStep(builder);
    _TrackingChecklistStep.addId(builder, id);
    _TrackingChecklistStep.addValid(builder, valid);
    _TrackingChecklistStep.addEnabled(builder, enabled);
    _TrackingChecklistStep.addVisibility(builder, visibility);
    _TrackingChecklistStep.addOptional(builder, optional);
    _TrackingChecklistStep.addIgnorable(builder, ignorable);
    _TrackingChecklistStep.addExtraDataType(builder, extraDataType);
    _TrackingChecklistStep.addExtraData(builder, extraDataOffset);
    return _TrackingChecklistStep.endTrackingChecklistStep(builder);
  }
  unpack() {
    return new TrackingChecklistStepT(
      this.id(),
      this.valid(),
      this.enabled(),
      this.visibility(),
      this.optional(),
      this.ignorable(),
      this.extraDataType(),
      (() => {
        const temp = unionToTrackingChecklistExtraData(this.extraDataType(), this.extraData.bind(this));
        if (temp === null) {
          return null;
        }
        return temp.unpack();
      })()
    );
  }
  unpackTo(_o) {
    _o.id = this.id();
    _o.valid = this.valid();
    _o.enabled = this.enabled();
    _o.visibility = this.visibility();
    _o.optional = this.optional();
    _o.ignorable = this.ignorable();
    _o.extraDataType = this.extraDataType();
    _o.extraData = (() => {
      const temp = unionToTrackingChecklistExtraData(this.extraDataType(), this.extraData.bind(this));
      if (temp === null) {
        return null;
      }
      return temp.unpack();
    })();
  }
};
var TrackingChecklistStepT = class {
  constructor(id = 0 /* UNKNOWN */, valid = false, enabled = false, visibility = 0 /* ALWAYS */, optional = false, ignorable = false, extraDataType = 0 /* NONE */, extraData = null) {
    this.id = id;
    this.valid = valid;
    this.enabled = enabled;
    this.visibility = visibility;
    this.optional = optional;
    this.ignorable = ignorable;
    this.extraDataType = extraDataType;
    this.extraData = extraData;
  }
  id;
  valid;
  enabled;
  visibility;
  optional;
  ignorable;
  extraDataType;
  extraData;
  pack(builder) {
    const extraData = builder.createObjectOffset(this.extraData);
    return TrackingChecklistStep.createTrackingChecklistStep(
      builder,
      this.id,
      this.valid,
      this.enabled,
      this.visibility,
      this.optional,
      this.ignorable,
      this.extraDataType,
      extraData
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-checklist-response.ts
var TrackingChecklistResponse = class _TrackingChecklistResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackingChecklistResponse(bb, obj) {
    return (obj || new _TrackingChecklistResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackingChecklistResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers148.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackingChecklistResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  steps(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TrackingChecklistStep()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  stepsLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  ignoredSteps(index) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readUint8(this.bb.__vector(this.bb_pos + offset) + index) : 0;
  }
  ignoredStepsLength() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  ignoredStepsArray() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? new Uint8Array(this.bb.bytes().buffer, this.bb.bytes().byteOffset + this.bb.__vector(this.bb_pos + offset), this.bb.__vector_len(this.bb_pos + offset)) : null;
  }
  static startTrackingChecklistResponse(builder) {
    builder.startObject(2);
  }
  static addSteps(builder, stepsOffset) {
    builder.addFieldOffset(0, stepsOffset, 0);
  }
  static createStepsVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startStepsVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static addIgnoredSteps(builder, ignoredStepsOffset) {
    builder.addFieldOffset(1, ignoredStepsOffset, 0);
  }
  static createIgnoredStepsVector(builder, data) {
    builder.startVector(1, data.length, 1);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addInt8(data[i]);
    }
    return builder.endVector();
  }
  static startIgnoredStepsVector(builder, numElems) {
    builder.startVector(1, numElems, 1);
  }
  static endTrackingChecklistResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTrackingChecklistResponse(builder, stepsOffset, ignoredStepsOffset) {
    _TrackingChecklistResponse.startTrackingChecklistResponse(builder);
    _TrackingChecklistResponse.addSteps(builder, stepsOffset);
    _TrackingChecklistResponse.addIgnoredSteps(builder, ignoredStepsOffset);
    return _TrackingChecklistResponse.endTrackingChecklistResponse(builder);
  }
  unpack() {
    return new TrackingChecklistResponseT(
      this.bb.createObjList(this.steps.bind(this), this.stepsLength()),
      this.bb.createScalarList(this.ignoredSteps.bind(this), this.ignoredStepsLength())
    );
  }
  unpackTo(_o) {
    _o.steps = this.bb.createObjList(this.steps.bind(this), this.stepsLength());
    _o.ignoredSteps = this.bb.createScalarList(this.ignoredSteps.bind(this), this.ignoredStepsLength());
  }
};
var TrackingChecklistResponseT = class {
  constructor(steps = [], ignoredSteps = []) {
    this.steps = steps;
    this.ignoredSteps = ignoredSteps;
  }
  steps;
  ignoredSteps;
  pack(builder) {
    const steps = TrackingChecklistResponse.createStepsVector(builder, builder.createObjectOffsetList(this.steps));
    const ignoredSteps = TrackingChecklistResponse.createIgnoredStepsVector(builder, this.ignoredSteps);
    return TrackingChecklistResponse.createTrackingChecklistResponse(
      builder,
      steps,
      ignoredSteps
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-pause-state-request.ts
var flatbuffers149 = __toESM(require_js(), 1);
var TrackingPauseStateRequest = class _TrackingPauseStateRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackingPauseStateRequest(bb, obj) {
    return (obj || new _TrackingPauseStateRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackingPauseStateRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers149.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackingPauseStateRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startTrackingPauseStateRequest(builder) {
    builder.startObject(0);
  }
  static endTrackingPauseStateRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTrackingPauseStateRequest(builder) {
    _TrackingPauseStateRequest.startTrackingPauseStateRequest(builder);
    return _TrackingPauseStateRequest.endTrackingPauseStateRequest(builder);
  }
  unpack() {
    return new TrackingPauseStateRequestT();
  }
  unpackTo(_o) {
  }
};
var TrackingPauseStateRequestT = class {
  constructor() {
  }
  pack(builder) {
    return TrackingPauseStateRequest.createTrackingPauseStateRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/tracking-pause-state-response.ts
var flatbuffers150 = __toESM(require_js(), 1);
var TrackingPauseStateResponse = class _TrackingPauseStateResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsTrackingPauseStateResponse(bb, obj) {
    return (obj || new _TrackingPauseStateResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsTrackingPauseStateResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers150.SIZE_PREFIX_LENGTH);
    return (obj || new _TrackingPauseStateResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  /**
   * Skeleton tracking is paused if true, skeleton tracking is unpaused if false.
   */
  trackingPaused() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startTrackingPauseStateResponse(builder) {
    builder.startObject(1);
  }
  static addTrackingPaused(builder, trackingPaused) {
    builder.addFieldInt8(0, +trackingPaused, 0);
  }
  static endTrackingPauseStateResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createTrackingPauseStateResponse(builder, trackingPaused) {
    _TrackingPauseStateResponse.startTrackingPauseStateResponse(builder);
    _TrackingPauseStateResponse.addTrackingPaused(builder, trackingPaused);
    return _TrackingPauseStateResponse.endTrackingPauseStateResponse(builder);
  }
  unpack() {
    return new TrackingPauseStateResponseT(
      this.trackingPaused()
    );
  }
  unpackTo(_o) {
    _o.trackingPaused = this.trackingPaused();
  }
};
var TrackingPauseStateResponseT = class {
  constructor(trackingPaused = false) {
    this.trackingPaused = trackingPaused;
  }
  trackingPaused;
  pack(builder) {
    return TrackingPauseStateResponse.createTrackingPauseStateResponse(
      builder,
      this.trackingPaused
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/unknown-device-handshake-notification.ts
var flatbuffers151 = __toESM(require_js(), 1);
var UnknownDeviceHandshakeNotification = class _UnknownDeviceHandshakeNotification {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsUnknownDeviceHandshakeNotification(bb, obj) {
    return (obj || new _UnknownDeviceHandshakeNotification()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsUnknownDeviceHandshakeNotification(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers151.SIZE_PREFIX_LENGTH);
    return (obj || new _UnknownDeviceHandshakeNotification()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  macAddress(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startUnknownDeviceHandshakeNotification(builder) {
    builder.startObject(1);
  }
  static addMacAddress(builder, macAddressOffset) {
    builder.addFieldOffset(0, macAddressOffset, 0);
  }
  static endUnknownDeviceHandshakeNotification(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createUnknownDeviceHandshakeNotification(builder, macAddressOffset) {
    _UnknownDeviceHandshakeNotification.startUnknownDeviceHandshakeNotification(builder);
    _UnknownDeviceHandshakeNotification.addMacAddress(builder, macAddressOffset);
    return _UnknownDeviceHandshakeNotification.endUnknownDeviceHandshakeNotification(builder);
  }
  unpack() {
    return new UnknownDeviceHandshakeNotificationT(
      this.macAddress()
    );
  }
  unpackTo(_o) {
    _o.macAddress = this.macAddress();
  }
};
var UnknownDeviceHandshakeNotificationT = class {
  constructor(macAddress = null) {
    this.macAddress = macAddress;
  }
  macAddress;
  pack(builder) {
    const macAddress = this.macAddress !== null ? builder.createString(this.macAddress) : 0;
    return UnknownDeviceHandshakeNotification.createUnknownDeviceHandshakeNotification(
      builder,
      macAddress
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/user-height-recording-status-response.ts
var flatbuffers152 = __toESM(require_js(), 1);
var UserHeightRecordingStatusResponse = class _UserHeightRecordingStatusResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsUserHeightRecordingStatusResponse(bb, obj) {
    return (obj || new _UserHeightRecordingStatusResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsUserHeightRecordingStatusResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers152.SIZE_PREFIX_LENGTH);
    return (obj || new _UserHeightRecordingStatusResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  hmdHeight() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  status() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  static startUserHeightRecordingStatusResponse(builder) {
    builder.startObject(2);
  }
  static addHmdHeight(builder, hmdHeight) {
    builder.addFieldFloat32(0, hmdHeight, 0);
  }
  static addStatus(builder, status) {
    builder.addFieldInt8(1, status, 0 /* NONE */);
  }
  static endUserHeightRecordingStatusResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createUserHeightRecordingStatusResponse(builder, hmdHeight, status) {
    _UserHeightRecordingStatusResponse.startUserHeightRecordingStatusResponse(builder);
    _UserHeightRecordingStatusResponse.addHmdHeight(builder, hmdHeight);
    _UserHeightRecordingStatusResponse.addStatus(builder, status);
    return _UserHeightRecordingStatusResponse.endUserHeightRecordingStatusResponse(builder);
  }
  unpack() {
    return new UserHeightRecordingStatusResponseT(
      this.hmdHeight(),
      this.status()
    );
  }
  unpackTo(_o) {
    _o.hmdHeight = this.hmdHeight();
    _o.status = this.status();
  }
};
var UserHeightRecordingStatusResponseT = class {
  constructor(hmdHeight = 0, status = 0 /* NONE */) {
    this.hmdHeight = hmdHeight;
    this.status = status;
  }
  hmdHeight;
  status;
  pack(builder) {
    return UserHeightRecordingStatusResponse.createUserHeightRecordingStatusResponse(
      builder,
      this.hmdHeight,
      this.status
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/vrcconfig-setting-toggle-mute.ts
var flatbuffers153 = __toESM(require_js(), 1);
var VRCConfigSettingToggleMute = class _VRCConfigSettingToggleMute {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsVRCConfigSettingToggleMute(bb, obj) {
    return (obj || new _VRCConfigSettingToggleMute()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsVRCConfigSettingToggleMute(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers153.SIZE_PREFIX_LENGTH);
    return (obj || new _VRCConfigSettingToggleMute()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  key(optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__string(this.bb_pos + offset, optionalEncoding) : null;
  }
  static startVRCConfigSettingToggleMute(builder) {
    builder.startObject(1);
  }
  static addKey(builder, keyOffset) {
    builder.addFieldOffset(0, keyOffset, 0);
  }
  static endVRCConfigSettingToggleMute(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createVRCConfigSettingToggleMute(builder, keyOffset) {
    _VRCConfigSettingToggleMute.startVRCConfigSettingToggleMute(builder);
    _VRCConfigSettingToggleMute.addKey(builder, keyOffset);
    return _VRCConfigSettingToggleMute.endVRCConfigSettingToggleMute(builder);
  }
  unpack() {
    return new VRCConfigSettingToggleMuteT(
      this.key()
    );
  }
  unpackTo(_o) {
    _o.key = this.key();
  }
};
var VRCConfigSettingToggleMuteT = class {
  constructor(key = null) {
    this.key = key;
  }
  key;
  pack(builder) {
    const key = this.key !== null ? builder.createString(this.key) : 0;
    return VRCConfigSettingToggleMute.createVRCConfigSettingToggleMute(
      builder,
      key
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/vrcconfig-state-change-response.ts
var flatbuffers157 = __toESM(require_js(), 1);

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/vrcconfig-recommended-values.ts
var flatbuffers154 = __toESM(require_js(), 1);
var VRCConfigRecommendedValues = class _VRCConfigRecommendedValues {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsVRCConfigRecommendedValues(bb, obj) {
    return (obj || new _VRCConfigRecommendedValues()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsVRCConfigRecommendedValues(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers154.SIZE_PREFIX_LENGTH);
    return (obj || new _VRCConfigRecommendedValues()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  legacyMode() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  shoulderTrackingDisabled() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  userHeight() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  calibrationRange() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  calibrationVisuals() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  trackerModel() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* UNKNOWN */;
  }
  spineMode(index) {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? this.bb.readUint8(this.bb.__vector(this.bb_pos + offset) + index) : 0;
  }
  spineModeLength() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  spineModeArray() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? new Uint8Array(this.bb.bytes().buffer, this.bb.bytes().byteOffset + this.bb.__vector(this.bb_pos + offset), this.bb.__vector_len(this.bb_pos + offset)) : null;
  }
  avatarMeasurementType() {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* UNKNOWN */;
  }
  shoulderWidthCompensation() {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startVRCConfigRecommendedValues(builder) {
    builder.startObject(9);
  }
  static addLegacyMode(builder, legacyMode) {
    builder.addFieldInt8(0, +legacyMode, 0);
  }
  static addShoulderTrackingDisabled(builder, shoulderTrackingDisabled) {
    builder.addFieldInt8(1, +shoulderTrackingDisabled, 0);
  }
  static addUserHeight(builder, userHeight) {
    builder.addFieldFloat32(2, userHeight, 0);
  }
  static addCalibrationRange(builder, calibrationRange) {
    builder.addFieldFloat32(3, calibrationRange, 0);
  }
  static addCalibrationVisuals(builder, calibrationVisuals) {
    builder.addFieldInt8(4, +calibrationVisuals, 0);
  }
  static addTrackerModel(builder, trackerModel) {
    builder.addFieldInt8(5, trackerModel, 0 /* UNKNOWN */);
  }
  static addSpineMode(builder, spineModeOffset) {
    builder.addFieldOffset(6, spineModeOffset, 0);
  }
  static createSpineModeVector(builder, data) {
    builder.startVector(1, data.length, 1);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addInt8(data[i]);
    }
    return builder.endVector();
  }
  static startSpineModeVector(builder, numElems) {
    builder.startVector(1, numElems, 1);
  }
  static addAvatarMeasurementType(builder, avatarMeasurementType) {
    builder.addFieldInt8(7, avatarMeasurementType, 0 /* UNKNOWN */);
  }
  static addShoulderWidthCompensation(builder, shoulderWidthCompensation) {
    builder.addFieldInt8(8, +shoulderWidthCompensation, 0);
  }
  static endVRCConfigRecommendedValues(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createVRCConfigRecommendedValues(builder, legacyMode, shoulderTrackingDisabled, userHeight, calibrationRange, calibrationVisuals, trackerModel, spineModeOffset, avatarMeasurementType, shoulderWidthCompensation) {
    _VRCConfigRecommendedValues.startVRCConfigRecommendedValues(builder);
    _VRCConfigRecommendedValues.addLegacyMode(builder, legacyMode);
    _VRCConfigRecommendedValues.addShoulderTrackingDisabled(builder, shoulderTrackingDisabled);
    _VRCConfigRecommendedValues.addUserHeight(builder, userHeight);
    _VRCConfigRecommendedValues.addCalibrationRange(builder, calibrationRange);
    _VRCConfigRecommendedValues.addCalibrationVisuals(builder, calibrationVisuals);
    _VRCConfigRecommendedValues.addTrackerModel(builder, trackerModel);
    _VRCConfigRecommendedValues.addSpineMode(builder, spineModeOffset);
    _VRCConfigRecommendedValues.addAvatarMeasurementType(builder, avatarMeasurementType);
    _VRCConfigRecommendedValues.addShoulderWidthCompensation(builder, shoulderWidthCompensation);
    return _VRCConfigRecommendedValues.endVRCConfigRecommendedValues(builder);
  }
  unpack() {
    return new VRCConfigRecommendedValuesT(
      this.legacyMode(),
      this.shoulderTrackingDisabled(),
      this.userHeight(),
      this.calibrationRange(),
      this.calibrationVisuals(),
      this.trackerModel(),
      this.bb.createScalarList(this.spineMode.bind(this), this.spineModeLength()),
      this.avatarMeasurementType(),
      this.shoulderWidthCompensation()
    );
  }
  unpackTo(_o) {
    _o.legacyMode = this.legacyMode();
    _o.shoulderTrackingDisabled = this.shoulderTrackingDisabled();
    _o.userHeight = this.userHeight();
    _o.calibrationRange = this.calibrationRange();
    _o.calibrationVisuals = this.calibrationVisuals();
    _o.trackerModel = this.trackerModel();
    _o.spineMode = this.bb.createScalarList(this.spineMode.bind(this), this.spineModeLength());
    _o.avatarMeasurementType = this.avatarMeasurementType();
    _o.shoulderWidthCompensation = this.shoulderWidthCompensation();
  }
};
var VRCConfigRecommendedValuesT = class {
  constructor(legacyMode = false, shoulderTrackingDisabled = false, userHeight = 0, calibrationRange = 0, calibrationVisuals = false, trackerModel = 0 /* UNKNOWN */, spineMode = [], avatarMeasurementType = 0 /* UNKNOWN */, shoulderWidthCompensation = false) {
    this.legacyMode = legacyMode;
    this.shoulderTrackingDisabled = shoulderTrackingDisabled;
    this.userHeight = userHeight;
    this.calibrationRange = calibrationRange;
    this.calibrationVisuals = calibrationVisuals;
    this.trackerModel = trackerModel;
    this.spineMode = spineMode;
    this.avatarMeasurementType = avatarMeasurementType;
    this.shoulderWidthCompensation = shoulderWidthCompensation;
  }
  legacyMode;
  shoulderTrackingDisabled;
  userHeight;
  calibrationRange;
  calibrationVisuals;
  trackerModel;
  spineMode;
  avatarMeasurementType;
  shoulderWidthCompensation;
  pack(builder) {
    const spineMode = VRCConfigRecommendedValues.createSpineModeVector(builder, this.spineMode);
    return VRCConfigRecommendedValues.createVRCConfigRecommendedValues(
      builder,
      this.legacyMode,
      this.shoulderTrackingDisabled,
      this.userHeight,
      this.calibrationRange,
      this.calibrationVisuals,
      this.trackerModel,
      spineMode,
      this.avatarMeasurementType,
      this.shoulderWidthCompensation
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/vrcconfig-validity.ts
var flatbuffers155 = __toESM(require_js(), 1);
var VRCConfigValidity = class _VRCConfigValidity {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsVRCConfigValidity(bb, obj) {
    return (obj || new _VRCConfigValidity()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsVRCConfigValidity(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers155.SIZE_PREFIX_LENGTH);
    return (obj || new _VRCConfigValidity()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  legacyModeOk() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  shoulderTrackingOk() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  userHeightOk() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  calibrationRangeOk() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  calibrationVisualsOk() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  trackerModelOk() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  spineModeOk() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  avatarMeasurementTypeOk() {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  shoulderWidthCompensationOk() {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startVRCConfigValidity(builder) {
    builder.startObject(9);
  }
  static addLegacyModeOk(builder, legacyModeOk) {
    builder.addFieldInt8(0, +legacyModeOk, 0);
  }
  static addShoulderTrackingOk(builder, shoulderTrackingOk) {
    builder.addFieldInt8(1, +shoulderTrackingOk, 0);
  }
  static addUserHeightOk(builder, userHeightOk) {
    builder.addFieldInt8(2, +userHeightOk, 0);
  }
  static addCalibrationRangeOk(builder, calibrationRangeOk) {
    builder.addFieldInt8(3, +calibrationRangeOk, 0);
  }
  static addCalibrationVisualsOk(builder, calibrationVisualsOk) {
    builder.addFieldInt8(4, +calibrationVisualsOk, 0);
  }
  static addTrackerModelOk(builder, trackerModelOk) {
    builder.addFieldInt8(5, +trackerModelOk, 0);
  }
  static addSpineModeOk(builder, spineModeOk) {
    builder.addFieldInt8(6, +spineModeOk, 0);
  }
  static addAvatarMeasurementTypeOk(builder, avatarMeasurementTypeOk) {
    builder.addFieldInt8(7, +avatarMeasurementTypeOk, 0);
  }
  static addShoulderWidthCompensationOk(builder, shoulderWidthCompensationOk) {
    builder.addFieldInt8(8, +shoulderWidthCompensationOk, 0);
  }
  static endVRCConfigValidity(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createVRCConfigValidity(builder, legacyModeOk, shoulderTrackingOk, userHeightOk, calibrationRangeOk, calibrationVisualsOk, trackerModelOk, spineModeOk, avatarMeasurementTypeOk, shoulderWidthCompensationOk) {
    _VRCConfigValidity.startVRCConfigValidity(builder);
    _VRCConfigValidity.addLegacyModeOk(builder, legacyModeOk);
    _VRCConfigValidity.addShoulderTrackingOk(builder, shoulderTrackingOk);
    _VRCConfigValidity.addUserHeightOk(builder, userHeightOk);
    _VRCConfigValidity.addCalibrationRangeOk(builder, calibrationRangeOk);
    _VRCConfigValidity.addCalibrationVisualsOk(builder, calibrationVisualsOk);
    _VRCConfigValidity.addTrackerModelOk(builder, trackerModelOk);
    _VRCConfigValidity.addSpineModeOk(builder, spineModeOk);
    _VRCConfigValidity.addAvatarMeasurementTypeOk(builder, avatarMeasurementTypeOk);
    _VRCConfigValidity.addShoulderWidthCompensationOk(builder, shoulderWidthCompensationOk);
    return _VRCConfigValidity.endVRCConfigValidity(builder);
  }
  unpack() {
    return new VRCConfigValidityT(
      this.legacyModeOk(),
      this.shoulderTrackingOk(),
      this.userHeightOk(),
      this.calibrationRangeOk(),
      this.calibrationVisualsOk(),
      this.trackerModelOk(),
      this.spineModeOk(),
      this.avatarMeasurementTypeOk(),
      this.shoulderWidthCompensationOk()
    );
  }
  unpackTo(_o) {
    _o.legacyModeOk = this.legacyModeOk();
    _o.shoulderTrackingOk = this.shoulderTrackingOk();
    _o.userHeightOk = this.userHeightOk();
    _o.calibrationRangeOk = this.calibrationRangeOk();
    _o.calibrationVisualsOk = this.calibrationVisualsOk();
    _o.trackerModelOk = this.trackerModelOk();
    _o.spineModeOk = this.spineModeOk();
    _o.avatarMeasurementTypeOk = this.avatarMeasurementTypeOk();
    _o.shoulderWidthCompensationOk = this.shoulderWidthCompensationOk();
  }
};
var VRCConfigValidityT = class {
  constructor(legacyModeOk = false, shoulderTrackingOk = false, userHeightOk = false, calibrationRangeOk = false, calibrationVisualsOk = false, trackerModelOk = false, spineModeOk = false, avatarMeasurementTypeOk = false, shoulderWidthCompensationOk = false) {
    this.legacyModeOk = legacyModeOk;
    this.shoulderTrackingOk = shoulderTrackingOk;
    this.userHeightOk = userHeightOk;
    this.calibrationRangeOk = calibrationRangeOk;
    this.calibrationVisualsOk = calibrationVisualsOk;
    this.trackerModelOk = trackerModelOk;
    this.spineModeOk = spineModeOk;
    this.avatarMeasurementTypeOk = avatarMeasurementTypeOk;
    this.shoulderWidthCompensationOk = shoulderWidthCompensationOk;
  }
  legacyModeOk;
  shoulderTrackingOk;
  userHeightOk;
  calibrationRangeOk;
  calibrationVisualsOk;
  trackerModelOk;
  spineModeOk;
  avatarMeasurementTypeOk;
  shoulderWidthCompensationOk;
  pack(builder) {
    return VRCConfigValidity.createVRCConfigValidity(
      builder,
      this.legacyModeOk,
      this.shoulderTrackingOk,
      this.userHeightOk,
      this.calibrationRangeOk,
      this.calibrationVisualsOk,
      this.trackerModelOk,
      this.spineModeOk,
      this.avatarMeasurementTypeOk,
      this.shoulderWidthCompensationOk
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/vrcconfig-values.ts
var flatbuffers156 = __toESM(require_js(), 1);
var VRCConfigValues = class _VRCConfigValues {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsVRCConfigValues(bb, obj) {
    return (obj || new _VRCConfigValues()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsVRCConfigValues(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers156.SIZE_PREFIX_LENGTH);
    return (obj || new _VRCConfigValues()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  legacyMode() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  shoulderTrackingDisabled() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  userHeight() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  calibrationRange() {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? this.bb.readFloat32(this.bb_pos + offset) : 0;
  }
  calibrationVisuals() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  trackerModel() {
    const offset = this.bb.__offset(this.bb_pos, 14);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* UNKNOWN */;
  }
  spineMode() {
    const offset = this.bb.__offset(this.bb_pos, 16);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* UNKNOWN */;
  }
  avatarMeasurementType() {
    const offset = this.bb.__offset(this.bb_pos, 18);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* UNKNOWN */;
  }
  shoulderWidthCompensation() {
    const offset = this.bb.__offset(this.bb_pos, 20);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  static startVRCConfigValues(builder) {
    builder.startObject(9);
  }
  static addLegacyMode(builder, legacyMode) {
    builder.addFieldInt8(0, +legacyMode, 0);
  }
  static addShoulderTrackingDisabled(builder, shoulderTrackingDisabled) {
    builder.addFieldInt8(1, +shoulderTrackingDisabled, 0);
  }
  static addUserHeight(builder, userHeight) {
    builder.addFieldFloat32(2, userHeight, 0);
  }
  static addCalibrationRange(builder, calibrationRange) {
    builder.addFieldFloat32(3, calibrationRange, 0);
  }
  static addCalibrationVisuals(builder, calibrationVisuals) {
    builder.addFieldInt8(4, +calibrationVisuals, 0);
  }
  static addTrackerModel(builder, trackerModel) {
    builder.addFieldInt8(5, trackerModel, 0 /* UNKNOWN */);
  }
  static addSpineMode(builder, spineMode) {
    builder.addFieldInt8(6, spineMode, 0 /* UNKNOWN */);
  }
  static addAvatarMeasurementType(builder, avatarMeasurementType) {
    builder.addFieldInt8(7, avatarMeasurementType, 0 /* UNKNOWN */);
  }
  static addShoulderWidthCompensation(builder, shoulderWidthCompensation) {
    builder.addFieldInt8(8, +shoulderWidthCompensation, 0);
  }
  static endVRCConfigValues(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createVRCConfigValues(builder, legacyMode, shoulderTrackingDisabled, userHeight, calibrationRange, calibrationVisuals, trackerModel, spineMode, avatarMeasurementType, shoulderWidthCompensation) {
    _VRCConfigValues.startVRCConfigValues(builder);
    _VRCConfigValues.addLegacyMode(builder, legacyMode);
    _VRCConfigValues.addShoulderTrackingDisabled(builder, shoulderTrackingDisabled);
    _VRCConfigValues.addUserHeight(builder, userHeight);
    _VRCConfigValues.addCalibrationRange(builder, calibrationRange);
    _VRCConfigValues.addCalibrationVisuals(builder, calibrationVisuals);
    _VRCConfigValues.addTrackerModel(builder, trackerModel);
    _VRCConfigValues.addSpineMode(builder, spineMode);
    _VRCConfigValues.addAvatarMeasurementType(builder, avatarMeasurementType);
    _VRCConfigValues.addShoulderWidthCompensation(builder, shoulderWidthCompensation);
    return _VRCConfigValues.endVRCConfigValues(builder);
  }
  unpack() {
    return new VRCConfigValuesT(
      this.legacyMode(),
      this.shoulderTrackingDisabled(),
      this.userHeight(),
      this.calibrationRange(),
      this.calibrationVisuals(),
      this.trackerModel(),
      this.spineMode(),
      this.avatarMeasurementType(),
      this.shoulderWidthCompensation()
    );
  }
  unpackTo(_o) {
    _o.legacyMode = this.legacyMode();
    _o.shoulderTrackingDisabled = this.shoulderTrackingDisabled();
    _o.userHeight = this.userHeight();
    _o.calibrationRange = this.calibrationRange();
    _o.calibrationVisuals = this.calibrationVisuals();
    _o.trackerModel = this.trackerModel();
    _o.spineMode = this.spineMode();
    _o.avatarMeasurementType = this.avatarMeasurementType();
    _o.shoulderWidthCompensation = this.shoulderWidthCompensation();
  }
};
var VRCConfigValuesT = class {
  constructor(legacyMode = false, shoulderTrackingDisabled = false, userHeight = 0, calibrationRange = 0, calibrationVisuals = false, trackerModel = 0 /* UNKNOWN */, spineMode = 0 /* UNKNOWN */, avatarMeasurementType = 0 /* UNKNOWN */, shoulderWidthCompensation = false) {
    this.legacyMode = legacyMode;
    this.shoulderTrackingDisabled = shoulderTrackingDisabled;
    this.userHeight = userHeight;
    this.calibrationRange = calibrationRange;
    this.calibrationVisuals = calibrationVisuals;
    this.trackerModel = trackerModel;
    this.spineMode = spineMode;
    this.avatarMeasurementType = avatarMeasurementType;
    this.shoulderWidthCompensation = shoulderWidthCompensation;
  }
  legacyMode;
  shoulderTrackingDisabled;
  userHeight;
  calibrationRange;
  calibrationVisuals;
  trackerModel;
  spineMode;
  avatarMeasurementType;
  shoulderWidthCompensation;
  pack(builder) {
    return VRCConfigValues.createVRCConfigValues(
      builder,
      this.legacyMode,
      this.shoulderTrackingDisabled,
      this.userHeight,
      this.calibrationRange,
      this.calibrationVisuals,
      this.trackerModel,
      this.spineMode,
      this.avatarMeasurementType,
      this.shoulderWidthCompensation
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/vrcconfig-state-change-response.ts
var VRCConfigStateChangeResponse = class _VRCConfigStateChangeResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsVRCConfigStateChangeResponse(bb, obj) {
    return (obj || new _VRCConfigStateChangeResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsVRCConfigStateChangeResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers157.SIZE_PREFIX_LENGTH);
    return (obj || new _VRCConfigStateChangeResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  isSupported() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? !!this.bb.readInt8(this.bb_pos + offset) : false;
  }
  validity(obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? (obj || new VRCConfigValidity()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  state(obj) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? (obj || new VRCConfigValues()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  recommended(obj) {
    const offset = this.bb.__offset(this.bb_pos, 10);
    return offset ? (obj || new VRCConfigRecommendedValues()).__init(this.bb.__indirect(this.bb_pos + offset), this.bb) : null;
  }
  muted(index, optionalEncoding) {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? this.bb.__string(this.bb.__vector(this.bb_pos + offset) + index * 4, optionalEncoding) : null;
  }
  mutedLength() {
    const offset = this.bb.__offset(this.bb_pos, 12);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startVRCConfigStateChangeResponse(builder) {
    builder.startObject(5);
  }
  static addIsSupported(builder, isSupported) {
    builder.addFieldInt8(0, +isSupported, 0);
  }
  static addValidity(builder, validityOffset) {
    builder.addFieldOffset(1, validityOffset, 0);
  }
  static addState(builder, stateOffset) {
    builder.addFieldOffset(2, stateOffset, 0);
  }
  static addRecommended(builder, recommendedOffset) {
    builder.addFieldOffset(3, recommendedOffset, 0);
  }
  static addMuted(builder, mutedOffset) {
    builder.addFieldOffset(4, mutedOffset, 0);
  }
  static createMutedVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startMutedVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endVRCConfigStateChangeResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  unpack() {
    return new VRCConfigStateChangeResponseT(
      this.isSupported(),
      this.validity() !== null ? this.validity().unpack() : null,
      this.state() !== null ? this.state().unpack() : null,
      this.recommended() !== null ? this.recommended().unpack() : null,
      this.bb.createScalarList(this.muted.bind(this), this.mutedLength())
    );
  }
  unpackTo(_o) {
    _o.isSupported = this.isSupported();
    _o.validity = this.validity() !== null ? this.validity().unpack() : null;
    _o.state = this.state() !== null ? this.state().unpack() : null;
    _o.recommended = this.recommended() !== null ? this.recommended().unpack() : null;
    _o.muted = this.bb.createScalarList(this.muted.bind(this), this.mutedLength());
  }
};
var VRCConfigStateChangeResponseT = class {
  constructor(isSupported = false, validity = null, state = null, recommended = null, muted = []) {
    this.isSupported = isSupported;
    this.validity = validity;
    this.state = state;
    this.recommended = recommended;
    this.muted = muted;
  }
  isSupported;
  validity;
  state;
  recommended;
  muted;
  pack(builder) {
    const validity = this.validity !== null ? this.validity.pack(builder) : 0;
    const state = this.state !== null ? this.state.pack(builder) : 0;
    const recommended = this.recommended !== null ? this.recommended.pack(builder) : 0;
    const muted = VRCConfigStateChangeResponse.createMutedVector(builder, builder.createObjectOffsetList(this.muted));
    VRCConfigStateChangeResponse.startVRCConfigStateChangeResponse(builder);
    VRCConfigStateChangeResponse.addIsSupported(builder, this.isSupported);
    VRCConfigStateChangeResponse.addValidity(builder, validity);
    VRCConfigStateChangeResponse.addState(builder, state);
    VRCConfigStateChangeResponse.addRecommended(builder, recommended);
    VRCConfigStateChangeResponse.addMuted(builder, muted);
    return VRCConfigStateChangeResponse.endVRCConfigStateChangeResponse(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/vrcconfig-state-request.ts
var flatbuffers158 = __toESM(require_js(), 1);
var VRCConfigStateRequest = class _VRCConfigStateRequest {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsVRCConfigStateRequest(bb, obj) {
    return (obj || new _VRCConfigStateRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsVRCConfigStateRequest(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers158.SIZE_PREFIX_LENGTH);
    return (obj || new _VRCConfigStateRequest()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static startVRCConfigStateRequest(builder) {
    builder.startObject(0);
  }
  static endVRCConfigStateRequest(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createVRCConfigStateRequest(builder) {
    _VRCConfigStateRequest.startVRCConfigStateRequest(builder);
    return _VRCConfigStateRequest.endVRCConfigStateRequest(builder);
  }
  unpack() {
    return new VRCConfigStateRequestT();
  }
  unpackTo(_o) {
  }
};
var VRCConfigStateRequestT = class {
  constructor() {
  }
  pack(builder) {
    return VRCConfigStateRequest.createVRCConfigStateRequest(builder);
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/wifi-provisioning-status-response.ts
var flatbuffers159 = __toESM(require_js(), 1);
var WifiProvisioningStatusResponse = class _WifiProvisioningStatusResponse {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsWifiProvisioningStatusResponse(bb, obj) {
    return (obj || new _WifiProvisioningStatusResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsWifiProvisioningStatusResponse(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers159.SIZE_PREFIX_LENGTH);
    return (obj || new _WifiProvisioningStatusResponse()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  status() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  static startWifiProvisioningStatusResponse(builder) {
    builder.startObject(1);
  }
  static addStatus(builder, status) {
    builder.addFieldInt8(0, status, 0 /* NONE */);
  }
  static endWifiProvisioningStatusResponse(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createWifiProvisioningStatusResponse(builder, status) {
    _WifiProvisioningStatusResponse.startWifiProvisioningStatusResponse(builder);
    _WifiProvisioningStatusResponse.addStatus(builder, status);
    return _WifiProvisioningStatusResponse.endWifiProvisioningStatusResponse(builder);
  }
  unpack() {
    return new WifiProvisioningStatusResponseT(
      this.status()
    );
  }
  unpackTo(_o) {
    _o.status = this.status();
  }
};
var WifiProvisioningStatusResponseT = class {
  constructor(status = 0 /* NONE */) {
    this.status = status;
  }
  status;
  pack(builder) {
    return WifiProvisioningStatusResponse.createWifiProvisioningStatusResponse(
      builder,
      this.status
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/rpc-message.ts
var RpcMessage = /* @__PURE__ */ ((RpcMessage2) => {
  RpcMessage2[RpcMessage2["NONE"] = 0] = "NONE";
  RpcMessage2[RpcMessage2["HeartbeatRequest"] = 1] = "HeartbeatRequest";
  RpcMessage2[RpcMessage2["HeartbeatResponse"] = 2] = "HeartbeatResponse";
  RpcMessage2[RpcMessage2["ResetRequest"] = 3] = "ResetRequest";
  RpcMessage2[RpcMessage2["ResetResponse"] = 4] = "ResetResponse";
  RpcMessage2[RpcMessage2["AssignTrackerRequest"] = 5] = "AssignTrackerRequest";
  RpcMessage2[RpcMessage2["SettingsRequest"] = 6] = "SettingsRequest";
  RpcMessage2[RpcMessage2["SettingsResponse"] = 7] = "SettingsResponse";
  RpcMessage2[RpcMessage2["ChangeSettingsRequest"] = 8] = "ChangeSettingsRequest";
  RpcMessage2[RpcMessage2["ClearDriftCompensationRequest"] = 9] = "ClearDriftCompensationRequest";
  RpcMessage2[RpcMessage2["RecordBVHRequest"] = 10] = "RecordBVHRequest";
  RpcMessage2[RpcMessage2["RecordBVHStatus"] = 11] = "RecordBVHStatus";
  RpcMessage2[RpcMessage2["SkeletonConfigRequest"] = 12] = "SkeletonConfigRequest";
  RpcMessage2[RpcMessage2["ChangeSkeletonConfigRequest"] = 13] = "ChangeSkeletonConfigRequest";
  RpcMessage2[RpcMessage2["SkeletonResetAllRequest"] = 14] = "SkeletonResetAllRequest";
  RpcMessage2[RpcMessage2["SkeletonConfigResponse"] = 15] = "SkeletonConfigResponse";
  RpcMessage2[RpcMessage2["OpenSerialRequest"] = 16] = "OpenSerialRequest";
  RpcMessage2[RpcMessage2["CloseSerialRequest"] = 17] = "CloseSerialRequest";
  RpcMessage2[RpcMessage2["SetWifiRequest"] = 18] = "SetWifiRequest";
  RpcMessage2[RpcMessage2["SerialUpdateResponse"] = 19] = "SerialUpdateResponse";
  RpcMessage2[RpcMessage2["AutoBoneProcessRequest"] = 20] = "AutoBoneProcessRequest";
  RpcMessage2[RpcMessage2["AutoBoneProcessStatusResponse"] = 21] = "AutoBoneProcessStatusResponse";
  RpcMessage2[RpcMessage2["AutoBoneEpochResponse"] = 22] = "AutoBoneEpochResponse";
  RpcMessage2[RpcMessage2["OverlayDisplayModeRequest"] = 23] = "OverlayDisplayModeRequest";
  RpcMessage2[RpcMessage2["OverlayDisplayModeChangeRequest"] = 24] = "OverlayDisplayModeChangeRequest";
  RpcMessage2[RpcMessage2["OverlayDisplayModeResponse"] = 25] = "OverlayDisplayModeResponse";
  RpcMessage2[RpcMessage2["SerialTrackerRebootRequest"] = 26] = "SerialTrackerRebootRequest";
  RpcMessage2[RpcMessage2["SerialTrackerGetInfoRequest"] = 27] = "SerialTrackerGetInfoRequest";
  RpcMessage2[RpcMessage2["SerialTrackerFactoryResetRequest"] = 28] = "SerialTrackerFactoryResetRequest";
  RpcMessage2[RpcMessage2["SerialDevicesRequest"] = 29] = "SerialDevicesRequest";
  RpcMessage2[RpcMessage2["SerialDevicesResponse"] = 30] = "SerialDevicesResponse";
  RpcMessage2[RpcMessage2["NewSerialDeviceResponse"] = 31] = "NewSerialDeviceResponse";
  RpcMessage2[RpcMessage2["StartWifiProvisioningRequest"] = 32] = "StartWifiProvisioningRequest";
  RpcMessage2[RpcMessage2["StopWifiProvisioningRequest"] = 33] = "StopWifiProvisioningRequest";
  RpcMessage2[RpcMessage2["WifiProvisioningStatusResponse"] = 34] = "WifiProvisioningStatusResponse";
  RpcMessage2[RpcMessage2["ServerInfosRequest"] = 35] = "ServerInfosRequest";
  RpcMessage2[RpcMessage2["ServerInfosResponse"] = 36] = "ServerInfosResponse";
  RpcMessage2[RpcMessage2["LegTweaksTmpChange"] = 37] = "LegTweaksTmpChange";
  RpcMessage2[RpcMessage2["LegTweaksTmpClear"] = 38] = "LegTweaksTmpClear";
  RpcMessage2[RpcMessage2["TapDetectionSetupNotification"] = 39] = "TapDetectionSetupNotification";
  RpcMessage2[RpcMessage2["SetPauseTrackingRequest"] = 40] = "SetPauseTrackingRequest";
  RpcMessage2[RpcMessage2["StatusSystemRequest"] = 41] = "StatusSystemRequest";
  RpcMessage2[RpcMessage2["StatusSystemResponse"] = 42] = "StatusSystemResponse";
  RpcMessage2[RpcMessage2["StatusSystemUpdate"] = 43] = "StatusSystemUpdate";
  RpcMessage2[RpcMessage2["StatusSystemFixed"] = 44] = "StatusSystemFixed";
  RpcMessage2[RpcMessage2["ClearMountingResetRequest"] = 45] = "ClearMountingResetRequest";
  RpcMessage2[RpcMessage2["HeightRequest"] = 46] = "HeightRequest";
  RpcMessage2[RpcMessage2["HeightResponse"] = 47] = "HeightResponse";
  RpcMessage2[RpcMessage2["AutoBoneApplyRequest"] = 48] = "AutoBoneApplyRequest";
  RpcMessage2[RpcMessage2["AutoBoneStopRecordingRequest"] = 49] = "AutoBoneStopRecordingRequest";
  RpcMessage2[RpcMessage2["AutoBoneCancelRecordingRequest"] = 50] = "AutoBoneCancelRecordingRequest";
  RpcMessage2[RpcMessage2["SaveFileNotification"] = 51] = "SaveFileNotification";
  RpcMessage2[RpcMessage2["TrackingPauseStateRequest"] = 52] = "TrackingPauseStateRequest";
  RpcMessage2[RpcMessage2["TrackingPauseStateResponse"] = 53] = "TrackingPauseStateResponse";
  RpcMessage2[RpcMessage2["SerialTrackerGetWifiScanRequest"] = 54] = "SerialTrackerGetWifiScanRequest";
  RpcMessage2[RpcMessage2["UnknownDeviceHandshakeNotification"] = 55] = "UnknownDeviceHandshakeNotification";
  RpcMessage2[RpcMessage2["AddUnknownDeviceRequest"] = 56] = "AddUnknownDeviceRequest";
  RpcMessage2[RpcMessage2["ForgetDeviceRequest"] = 57] = "ForgetDeviceRequest";
  RpcMessage2[RpcMessage2["FirmwareUpdateRequest"] = 58] = "FirmwareUpdateRequest";
  RpcMessage2[RpcMessage2["FirmwareUpdateStatusResponse"] = 59] = "FirmwareUpdateStatusResponse";
  RpcMessage2[RpcMessage2["FirmwareUpdateStopQueuesRequest"] = 60] = "FirmwareUpdateStopQueuesRequest";
  RpcMessage2[RpcMessage2["SettingsResetRequest"] = 61] = "SettingsResetRequest";
  RpcMessage2[RpcMessage2["MagToggleRequest"] = 62] = "MagToggleRequest";
  RpcMessage2[RpcMessage2["MagToggleResponse"] = 63] = "MagToggleResponse";
  RpcMessage2[RpcMessage2["ChangeMagToggleRequest"] = 64] = "ChangeMagToggleRequest";
  RpcMessage2[RpcMessage2["RecordBVHStatusRequest"] = 65] = "RecordBVHStatusRequest";
  RpcMessage2[RpcMessage2["VRCConfigStateRequest"] = 66] = "VRCConfigStateRequest";
  RpcMessage2[RpcMessage2["VRCConfigStateChangeResponse"] = 67] = "VRCConfigStateChangeResponse";
  RpcMessage2[RpcMessage2["EnableStayAlignedRequest"] = 68] = "EnableStayAlignedRequest";
  RpcMessage2[RpcMessage2["DetectStayAlignedRelaxedPoseRequest"] = 69] = "DetectStayAlignedRelaxedPoseRequest";
  RpcMessage2[RpcMessage2["ResetStayAlignedRelaxedPoseRequest"] = 70] = "ResetStayAlignedRelaxedPoseRequest";
  RpcMessage2[RpcMessage2["SerialTrackerCustomCommandRequest"] = 71] = "SerialTrackerCustomCommandRequest";
  RpcMessage2[RpcMessage2["VRCConfigSettingToggleMute"] = 72] = "VRCConfigSettingToggleMute";
  RpcMessage2[RpcMessage2["TrackingChecklistRequest"] = 73] = "TrackingChecklistRequest";
  RpcMessage2[RpcMessage2["TrackingChecklistResponse"] = 74] = "TrackingChecklistResponse";
  RpcMessage2[RpcMessage2["IgnoreTrackingChecklistStepRequest"] = 75] = "IgnoreTrackingChecklistStepRequest";
  RpcMessage2[RpcMessage2["StartUserHeightCalibration"] = 76] = "StartUserHeightCalibration";
  RpcMessage2[RpcMessage2["CancelUserHeightCalibration"] = 77] = "CancelUserHeightCalibration";
  RpcMessage2[RpcMessage2["UserHeightRecordingStatusResponse"] = 78] = "UserHeightRecordingStatusResponse";
  RpcMessage2[RpcMessage2["KeybindRequest"] = 79] = "KeybindRequest";
  RpcMessage2[RpcMessage2["ChangeKeybindRequest"] = 80] = "ChangeKeybindRequest";
  RpcMessage2[RpcMessage2["KeybindResponse"] = 81] = "KeybindResponse";
  RpcMessage2[RpcMessage2["InstalledInfoRequest"] = 82] = "InstalledInfoRequest";
  RpcMessage2[RpcMessage2["InstalledInfoResponse"] = 83] = "InstalledInfoResponse";
  RpcMessage2[RpcMessage2["OpenUriRequest"] = 84] = "OpenUriRequest";
  RpcMessage2[RpcMessage2["OpenUriResponse"] = 85] = "OpenUriResponse";
  RpcMessage2[RpcMessage2["EnableSteamVRDriverRequest"] = 86] = "EnableSteamVRDriverRequest";
  return RpcMessage2;
})(RpcMessage || {});
function unionToRpcMessage(type, accessor) {
  switch (RpcMessage[type]) {
    case "NONE":
      return null;
    case "HeartbeatRequest":
      return accessor(new HeartbeatRequest());
    case "HeartbeatResponse":
      return accessor(new HeartbeatResponse());
    case "ResetRequest":
      return accessor(new ResetRequest());
    case "ResetResponse":
      return accessor(new ResetResponse());
    case "AssignTrackerRequest":
      return accessor(new AssignTrackerRequest());
    case "SettingsRequest":
      return accessor(new SettingsRequest());
    case "SettingsResponse":
      return accessor(new SettingsResponse());
    case "ChangeSettingsRequest":
      return accessor(new ChangeSettingsRequest());
    case "ClearDriftCompensationRequest":
      return accessor(new ClearDriftCompensationRequest());
    case "RecordBVHRequest":
      return accessor(new RecordBVHRequest());
    case "RecordBVHStatus":
      return accessor(new RecordBVHStatus());
    case "SkeletonConfigRequest":
      return accessor(new SkeletonConfigRequest());
    case "ChangeSkeletonConfigRequest":
      return accessor(new ChangeSkeletonConfigRequest());
    case "SkeletonResetAllRequest":
      return accessor(new SkeletonResetAllRequest());
    case "SkeletonConfigResponse":
      return accessor(new SkeletonConfigResponse());
    case "OpenSerialRequest":
      return accessor(new OpenSerialRequest());
    case "CloseSerialRequest":
      return accessor(new CloseSerialRequest());
    case "SetWifiRequest":
      return accessor(new SetWifiRequest());
    case "SerialUpdateResponse":
      return accessor(new SerialUpdateResponse());
    case "AutoBoneProcessRequest":
      return accessor(new AutoBoneProcessRequest());
    case "AutoBoneProcessStatusResponse":
      return accessor(new AutoBoneProcessStatusResponse());
    case "AutoBoneEpochResponse":
      return accessor(new AutoBoneEpochResponse());
    case "OverlayDisplayModeRequest":
      return accessor(new OverlayDisplayModeRequest());
    case "OverlayDisplayModeChangeRequest":
      return accessor(new OverlayDisplayModeChangeRequest());
    case "OverlayDisplayModeResponse":
      return accessor(new OverlayDisplayModeResponse());
    case "SerialTrackerRebootRequest":
      return accessor(new SerialTrackerRebootRequest());
    case "SerialTrackerGetInfoRequest":
      return accessor(new SerialTrackerGetInfoRequest());
    case "SerialTrackerFactoryResetRequest":
      return accessor(new SerialTrackerFactoryResetRequest());
    case "SerialDevicesRequest":
      return accessor(new SerialDevicesRequest());
    case "SerialDevicesResponse":
      return accessor(new SerialDevicesResponse());
    case "NewSerialDeviceResponse":
      return accessor(new NewSerialDeviceResponse());
    case "StartWifiProvisioningRequest":
      return accessor(new StartWifiProvisioningRequest());
    case "StopWifiProvisioningRequest":
      return accessor(new StopWifiProvisioningRequest());
    case "WifiProvisioningStatusResponse":
      return accessor(new WifiProvisioningStatusResponse());
    case "ServerInfosRequest":
      return accessor(new ServerInfosRequest());
    case "ServerInfosResponse":
      return accessor(new ServerInfosResponse());
    case "LegTweaksTmpChange":
      return accessor(new LegTweaksTmpChange());
    case "LegTweaksTmpClear":
      return accessor(new LegTweaksTmpClear());
    case "TapDetectionSetupNotification":
      return accessor(new TapDetectionSetupNotification());
    case "SetPauseTrackingRequest":
      return accessor(new SetPauseTrackingRequest());
    case "StatusSystemRequest":
      return accessor(new StatusSystemRequest());
    case "StatusSystemResponse":
      return accessor(new StatusSystemResponse());
    case "StatusSystemUpdate":
      return accessor(new StatusSystemUpdate());
    case "StatusSystemFixed":
      return accessor(new StatusSystemFixed());
    case "ClearMountingResetRequest":
      return accessor(new ClearMountingResetRequest());
    case "HeightRequest":
      return accessor(new HeightRequest());
    case "HeightResponse":
      return accessor(new HeightResponse());
    case "AutoBoneApplyRequest":
      return accessor(new AutoBoneApplyRequest());
    case "AutoBoneStopRecordingRequest":
      return accessor(new AutoBoneStopRecordingRequest());
    case "AutoBoneCancelRecordingRequest":
      return accessor(new AutoBoneCancelRecordingRequest());
    case "SaveFileNotification":
      return accessor(new SaveFileNotification());
    case "TrackingPauseStateRequest":
      return accessor(new TrackingPauseStateRequest());
    case "TrackingPauseStateResponse":
      return accessor(new TrackingPauseStateResponse());
    case "SerialTrackerGetWifiScanRequest":
      return accessor(new SerialTrackerGetWifiScanRequest());
    case "UnknownDeviceHandshakeNotification":
      return accessor(new UnknownDeviceHandshakeNotification());
    case "AddUnknownDeviceRequest":
      return accessor(new AddUnknownDeviceRequest());
    case "ForgetDeviceRequest":
      return accessor(new ForgetDeviceRequest());
    case "FirmwareUpdateRequest":
      return accessor(new FirmwareUpdateRequest());
    case "FirmwareUpdateStatusResponse":
      return accessor(new FirmwareUpdateStatusResponse());
    case "FirmwareUpdateStopQueuesRequest":
      return accessor(new FirmwareUpdateStopQueuesRequest());
    case "SettingsResetRequest":
      return accessor(new SettingsResetRequest());
    case "MagToggleRequest":
      return accessor(new MagToggleRequest());
    case "MagToggleResponse":
      return accessor(new MagToggleResponse());
    case "ChangeMagToggleRequest":
      return accessor(new ChangeMagToggleRequest());
    case "RecordBVHStatusRequest":
      return accessor(new RecordBVHStatusRequest());
    case "VRCConfigStateRequest":
      return accessor(new VRCConfigStateRequest());
    case "VRCConfigStateChangeResponse":
      return accessor(new VRCConfigStateChangeResponse());
    case "EnableStayAlignedRequest":
      return accessor(new EnableStayAlignedRequest());
    case "DetectStayAlignedRelaxedPoseRequest":
      return accessor(new DetectStayAlignedRelaxedPoseRequest());
    case "ResetStayAlignedRelaxedPoseRequest":
      return accessor(new ResetStayAlignedRelaxedPoseRequest());
    case "SerialTrackerCustomCommandRequest":
      return accessor(new SerialTrackerCustomCommandRequest());
    case "VRCConfigSettingToggleMute":
      return accessor(new VRCConfigSettingToggleMute());
    case "TrackingChecklistRequest":
      return accessor(new TrackingChecklistRequest());
    case "TrackingChecklistResponse":
      return accessor(new TrackingChecklistResponse());
    case "IgnoreTrackingChecklistStepRequest":
      return accessor(new IgnoreTrackingChecklistStepRequest());
    case "StartUserHeightCalibration":
      return accessor(new StartUserHeightCalibration());
    case "CancelUserHeightCalibration":
      return accessor(new CancelUserHeightCalibration());
    case "UserHeightRecordingStatusResponse":
      return accessor(new UserHeightRecordingStatusResponse());
    case "KeybindRequest":
      return accessor(new KeybindRequest());
    case "ChangeKeybindRequest":
      return accessor(new ChangeKeybindRequest());
    case "KeybindResponse":
      return accessor(new KeybindResponse());
    case "InstalledInfoRequest":
      return accessor(new InstalledInfoRequest());
    case "InstalledInfoResponse":
      return accessor(new InstalledInfoResponse());
    case "OpenUriRequest":
      return accessor(new OpenUriRequest());
    case "OpenUriResponse":
      return accessor(new OpenUriResponse());
    case "EnableSteamVRDriverRequest":
      return accessor(new EnableSteamVRDriverRequest());
    default:
      return null;
  }
}

// vendor/solarxr-protocol/src/solarxr-protocol/rpc/rpc-message-header.ts
var RpcMessageHeader = class _RpcMessageHeader {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsRpcMessageHeader(bb, obj) {
    return (obj || new _RpcMessageHeader()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsRpcMessageHeader(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers160.SIZE_PREFIX_LENGTH);
    return (obj || new _RpcMessageHeader()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  /**
   * For a request, this identifies the request. For a response, this corresponds
   * to the request that it is responding to.
   */
  txId(obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new TransactionId()).__init(this.bb_pos + offset, this.bb) : null;
  }
  messageType() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.readUint8(this.bb_pos + offset) : 0 /* NONE */;
  }
  message(obj) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.__union(obj, this.bb_pos + offset) : null;
  }
  static startRpcMessageHeader(builder) {
    builder.startObject(3);
  }
  static addTxId(builder, txIdOffset) {
    builder.addFieldStruct(0, txIdOffset, 0);
  }
  static addMessageType(builder, messageType) {
    builder.addFieldInt8(1, messageType, 0 /* NONE */);
  }
  static addMessage(builder, messageOffset) {
    builder.addFieldOffset(2, messageOffset, 0);
  }
  static endRpcMessageHeader(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createRpcMessageHeader(builder, txIdOffset, messageType, messageOffset) {
    _RpcMessageHeader.startRpcMessageHeader(builder);
    _RpcMessageHeader.addTxId(builder, txIdOffset);
    _RpcMessageHeader.addMessageType(builder, messageType);
    _RpcMessageHeader.addMessage(builder, messageOffset);
    return _RpcMessageHeader.endRpcMessageHeader(builder);
  }
  unpack() {
    return new RpcMessageHeaderT(
      this.txId() !== null ? this.txId().unpack() : null,
      this.messageType(),
      (() => {
        const temp = unionToRpcMessage(this.messageType(), this.message.bind(this));
        if (temp === null) {
          return null;
        }
        return temp.unpack();
      })()
    );
  }
  unpackTo(_o) {
    _o.txId = this.txId() !== null ? this.txId().unpack() : null;
    _o.messageType = this.messageType();
    _o.message = (() => {
      const temp = unionToRpcMessage(this.messageType(), this.message.bind(this));
      if (temp === null) {
        return null;
      }
      return temp.unpack();
    })();
  }
};
var RpcMessageHeaderT = class {
  constructor(txId = null, messageType = 0 /* NONE */, message = null) {
    this.txId = txId;
    this.messageType = messageType;
    this.message = message;
  }
  txId;
  messageType;
  message;
  pack(builder) {
    const message = builder.createObjectOffset(this.message);
    return RpcMessageHeader.createRpcMessageHeader(
      builder,
      this.txId !== null ? this.txId.pack(builder) : 0,
      this.messageType,
      message
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/message-bundle.ts
var MessageBundle = class _MessageBundle {
  bb = null;
  bb_pos = 0;
  __init(i, bb) {
    this.bb_pos = i;
    this.bb = bb;
    return this;
  }
  static getRootAsMessageBundle(bb, obj) {
    return (obj || new _MessageBundle()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  static getSizePrefixedRootAsMessageBundle(bb, obj) {
    bb.setPosition(bb.position() + flatbuffers161.SIZE_PREFIX_LENGTH);
    return (obj || new _MessageBundle()).__init(bb.readInt32(bb.position()) + bb.position(), bb);
  }
  dataFeedMsgs(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? (obj || new DataFeedMessageHeader()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  dataFeedMsgsLength() {
    const offset = this.bb.__offset(this.bb_pos, 4);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  rpcMsgs(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? (obj || new RpcMessageHeader()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  rpcMsgsLength() {
    const offset = this.bb.__offset(this.bb_pos, 6);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  pubSubMsgs(index, obj) {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? (obj || new PubSubHeader()).__init(this.bb.__indirect(this.bb.__vector(this.bb_pos + offset) + index * 4), this.bb) : null;
  }
  pubSubMsgsLength() {
    const offset = this.bb.__offset(this.bb_pos, 8);
    return offset ? this.bb.__vector_len(this.bb_pos + offset) : 0;
  }
  static startMessageBundle(builder) {
    builder.startObject(3);
  }
  static addDataFeedMsgs(builder, dataFeedMsgsOffset) {
    builder.addFieldOffset(0, dataFeedMsgsOffset, 0);
  }
  static createDataFeedMsgsVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startDataFeedMsgsVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static addRpcMsgs(builder, rpcMsgsOffset) {
    builder.addFieldOffset(1, rpcMsgsOffset, 0);
  }
  static createRpcMsgsVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startRpcMsgsVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static addPubSubMsgs(builder, pubSubMsgsOffset) {
    builder.addFieldOffset(2, pubSubMsgsOffset, 0);
  }
  static createPubSubMsgsVector(builder, data) {
    builder.startVector(4, data.length, 4);
    for (let i = data.length - 1; i >= 0; i--) {
      builder.addOffset(data[i]);
    }
    return builder.endVector();
  }
  static startPubSubMsgsVector(builder, numElems) {
    builder.startVector(4, numElems, 4);
  }
  static endMessageBundle(builder) {
    const offset = builder.endObject();
    return offset;
  }
  static createMessageBundle(builder, dataFeedMsgsOffset, rpcMsgsOffset, pubSubMsgsOffset) {
    _MessageBundle.startMessageBundle(builder);
    _MessageBundle.addDataFeedMsgs(builder, dataFeedMsgsOffset);
    _MessageBundle.addRpcMsgs(builder, rpcMsgsOffset);
    _MessageBundle.addPubSubMsgs(builder, pubSubMsgsOffset);
    return _MessageBundle.endMessageBundle(builder);
  }
  unpack() {
    return new MessageBundleT(
      this.bb.createObjList(this.dataFeedMsgs.bind(this), this.dataFeedMsgsLength()),
      this.bb.createObjList(this.rpcMsgs.bind(this), this.rpcMsgsLength()),
      this.bb.createObjList(this.pubSubMsgs.bind(this), this.pubSubMsgsLength())
    );
  }
  unpackTo(_o) {
    _o.dataFeedMsgs = this.bb.createObjList(this.dataFeedMsgs.bind(this), this.dataFeedMsgsLength());
    _o.rpcMsgs = this.bb.createObjList(this.rpcMsgs.bind(this), this.rpcMsgsLength());
    _o.pubSubMsgs = this.bb.createObjList(this.pubSubMsgs.bind(this), this.pubSubMsgsLength());
  }
};
var MessageBundleT = class {
  constructor(dataFeedMsgs = [], rpcMsgs = [], pubSubMsgs = []) {
    this.dataFeedMsgs = dataFeedMsgs;
    this.rpcMsgs = rpcMsgs;
    this.pubSubMsgs = pubSubMsgs;
  }
  dataFeedMsgs;
  rpcMsgs;
  pubSubMsgs;
  pack(builder) {
    const dataFeedMsgs = MessageBundle.createDataFeedMsgsVector(builder, builder.createObjectOffsetList(this.dataFeedMsgs));
    const rpcMsgs = MessageBundle.createRpcMsgsVector(builder, builder.createObjectOffsetList(this.rpcMsgs));
    const pubSubMsgs = MessageBundle.createPubSubMsgsVector(builder, builder.createObjectOffsetList(this.pubSubMsgs));
    return MessageBundle.createMessageBundle(
      builder,
      dataFeedMsgs,
      rpcMsgs,
      pubSubMsgs
    );
  }
};

// vendor/solarxr-protocol/src/solarxr-protocol/datatypes/hardware-info/firmware-status-mask.ts
var flatbuffers162 = __toESM(require_js(), 1);

// shared/protocol.ts
var SOLARXR_DEFAULT_PORT = 21110;
function buildStartDataFeed(opts) {
  const cfg = new DataFeedConfigT();
  cfg.minimumTimeSinceLast = Math.max(0, Math.min(65535, Math.round(1e3 / opts.hz)));
  cfg.boneMask = opts.bones;
  if (opts.devices) {
    const trackerMask = new TrackerDataMaskT();
    trackerMask.info = true;
    trackerMask.status = true;
    trackerMask.rotation = true;
    trackerMask.rotationReferenceAdjusted = true;
    trackerMask.tps = true;
    const dataMask = new DeviceDataMaskT();
    dataMask.deviceData = true;
    dataMask.trackerData = trackerMask;
    cfg.dataMask = dataMask;
  }
  const start = new StartDataFeedT();
  start.dataFeeds = [cfg];
  const header = new DataFeedMessageHeaderT();
  header.messageType = 2 /* StartDataFeed */;
  header.message = start;
  const bundle = new MessageBundleT();
  bundle.dataFeedMsgs = [header];
  return finish(bundle);
}
var txCounter = 1;
var MOUNTING_PRESETS = {
  depan: [0, 1, 0, 0],
  "depan-kiri": [0, 0.924, 0, 0.383],
  kiri: [0, 0.707, 0, 0.707],
  "belakang-kiri": [0, 0.383, 0, 0.924],
  "depan-kanan": [0, -0.924, 0, 0.383],
  kanan: [0, -0.707, 0, 0.707],
  "belakang-kanan": [0, -0.383, 0, 0.924],
  belakang: [0, 0, 0, 1]
};
function buildAssignTracker(deviceId, trackerNum, bodyPart, mounting = null, allowDriftCompensation = false) {
  const req = new AssignTrackerRequestT();
  req.trackerId = new TrackerIdT(new DeviceIdT(deviceId), trackerNum);
  req.bodyPosition = bodyPart;
  req.mountingOrientation = mounting ? new QuatT(...mounting) : null;
  req.allowDriftCompensation = allowDriftCompensation;
  const header = new RpcMessageHeaderT();
  header.txId = new TransactionIdT(txCounter++);
  header.messageType = 5 /* AssignTrackerRequest */;
  header.message = req;
  const bundle = new MessageBundleT();
  bundle.rpcMsgs = [header];
  return finish(bundle);
}
function finish(bundle) {
  const fbb = new import_flatbuffers.Builder(256);
  fbb.finish(bundle.pack(fbb));
  return new Uint8Array(fbb.asUint8Array());
}
function decodeBundle(data) {
  const bundle = MessageBundle.getRootAsMessageBundle(new import_flatbuffers.ByteBuffer(data)).unpack();
  const out = { updates: [], resetResponses: [], pingReplies: [], otherRpc: [] };
  for (const h of bundle.dataFeedMsgs) {
    if (h.messageType === 3 /* DataFeedUpdate */ && h.message) {
      out.updates.push(h.message);
    }
  }
  for (const h of bundle.rpcMsgs) {
    if (h.messageType === 4 /* ResetResponse */ && h.message) {
      out.resetResponses.push(h.message);
    } else if (h.messageType === 53 /* TrackingPauseStateResponse */ && h.txId) {
      out.pingReplies.push(h.txId.id);
    } else {
      out.otherRpc.push(h.messageType);
    }
  }
  return out;
}
function bodyPartName(bp) {
  return BodyPart[bp] ?? `#${bp}`;
}
function fbString(v) {
  if (v == null) return "";
  return typeof v === "string" ? v : new TextDecoder().decode(v);
}

// scripts/assign-tracker.ts
var argv = process.argv.slice(2);
var url = `ws://localhost:${SOLARXR_DEFAULT_PORT}`;
var assigns = [];
for (let i = 0; i < argv.length; i++) {
  const a = argv[i];
  if (a === "--url") {
    url = argv[++i];
    continue;
  }
  if (a === "--help" || a === "-h") {
    console.log(`Pemakaian: ${process.env.NM_PERINTAH ?? "npm run assign --"} [<dev>.<trk>=<BODY_PART>[:orientasi] ...] [--url ws://...]`);
    console.log("BODY_PART: " + Object.keys(BodyPart).filter((k) => isNaN(Number(k)) && !/THUMB|INDEX|MIDDLE|RING|LITTLE/.test(k)).join(", "));
    console.log("Orientasi: " + Object.keys(MOUNTING_PRESETS).join(", "));
    process.exit(0);
  }
  const m = /^(\d+)\.(\d+)=([A-Z_]+)(?::([a-z-]+))?$/.exec(a);
  if (!m) fail(`Argumen tidak dikenali: ${a}  (contoh: 1.0=CHEST atau 3.0=LEFT_UPPER_LEG:depan)`);
  const part = BodyPart[m[3]];
  if (part === void 0) fail(`BODY_PART tidak dikenal: ${m[3]} (lihat --help)`);
  let mount = null;
  if (m[4]) {
    mount = MOUNTING_PRESETS[m[4]];
    if (!mount) fail(`Orientasi tidak dikenal: ${m[4]} (lihat --help)`);
  }
  assigns.push({ dev: Number(m[1]), trk: Number(m[2]), part, mount });
}
function fail(msg) {
  console.error(msg);
  process.exit(2);
}
function mountName(q) {
  if (!q) return "-";
  const yaw = (y, w) => 2 * Math.atan2(y, w) * 180 / Math.PI;
  const diff = (a, b) => Math.abs(((a - b) % 360 + 540) % 360 - 180);
  const deg = yaw(q.y, q.w);
  const hit = Object.entries(MOUNTING_PRESETS).find(([, p]) => diff(yaw(p[1], p[3]), deg) < 3);
  return hit ? hit[0] : `${deg.toFixed(0)}\xB0`;
}
function printList(devices) {
  console.log("  ID     nama                       body_part          status        bat%  orientasi");
  let n = 0;
  for (const d of devices) {
    for (const t of d.trackers) {
      if (t.info?.isHmd) continue;
      n++;
      const name = fbString(t.info?.customName) || fbString(t.info?.displayName) || fbString(d.hardwareInfo?.displayName) || "-";
      console.log(
        `  ${`${d.id?.id}.${t.trackerId?.trackerNum ?? 0}`.padEnd(6)} ${name.slice(0, 26).padEnd(26)} ${bodyPartName(t.info?.bodyPart ?? 0 /* NONE */).padEnd(18)} ${(TrackerStatus[t.status] ?? "?").padEnd(13)} ${String(d.hardwareStatus?.batteryPctEstimate ?? "-").padEnd(5)} ${mountName(t.info?.mountingOrientation)}`
      );
    }
  }
  if (!n) console.log("  (tidak ada tracker terhubung \u2014 cek WiFi tracker & port UDP 6969)");
}
var ws = new wrapper_default(url);
var opened = false;
var timeout = setTimeout(
  () => fail(
    opened ? "Server tracking berjalan, tetapi belum ada tracker yang tersambung (10 s).\nCek: tracker menyala, WiFi-nya sama dengan hotspot laptop, port UDP 6969 tidak diblokir firewall." : `Tidak ada data dari ${url} dalam 10 s. Server sudah jalan?`
  ),
  1e4
);
var phase = "list";
ws.on("open", () => {
  opened = true;
  ws.send(buildStartDataFeed({ hz: 5, bones: false, devices: true }));
});
ws.on("error", (e) => fail(`Gagal konek ke ${url}: ${e.message}`));
ws.on("message", (data, isBinary) => {
  if (!isBinary) return;
  const buf = Array.isArray(data) ? Buffer.concat(data) : Buffer.from(data);
  const upd = decodeBundle(new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength)).updates.find(
    (u) => u.devices.length > 0
  );
  if (!upd) return;
  if (phase === "list") {
    if (!assigns.length) {
      printList(upd.devices);
      clearTimeout(timeout);
      ws.close();
      return;
    }
    for (const a of assigns) {
      const dev = upd.devices.find((d) => d.id?.id === a.dev);
      const trk = dev?.trackers.find((t) => (t.trackerId?.trackerNum ?? 0) === a.trk);
      if (!trk) {
        console.error(`Tracker ${a.dev}.${a.trk} tidak ditemukan \u2014 dilewati.`);
        continue;
      }
      ws.send(buildAssignTracker(a.dev, a.trk, a.part, a.mount, trk.info?.allowDriftCompensation ?? false));
      console.log(
        `\u2192 ${a.dev}.${a.trk} = ${bodyPartName(a.part)}` + (a.mount ? " (orientasi diubah)" : ` (orientasi tetap: ${mountName(trk.info?.mountingOrientation)})`)
      );
    }
    if (assigns.some((a) => !a.mount))
      console.log(
        "\nOrientasi pemasangan tidak diubah. Kalau condong ke depan terbaca ke samping (atau sebaliknya),\norientasinya salah. Ukur & perbaiki otomatis:  npm run diag -- --uji <BODY_PART> --terapkan"
      );
    phase = "verify";
    setTimeout(() => {
      assigns.length = 0;
      phase = "list";
    }, 1e3);
  }
});
