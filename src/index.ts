/*!
 * send
 * Copyright(c) 2012 TJ Holowaychuk
 * Copyright(c) 2014-2022 Douglas Christopher Wilson
 * MIT Licensed
 */

'use strict'

import type { Stats } from 'node:fs'
import type { IncomingMessage, OutgoingHttpHeader, OutgoingHttpHeaders, ServerResponse } from 'node:http'
import type { Stream as NodeStream, Readable } from 'node:stream'
import type { StringValue } from 'ms'
import type { Range, Ranges, Result as RangeResult } from 'range-parser'

/**
 * Module dependencies.
 *
 * Loaded with `require` and typed with `typeof import(...)`, so the compiled
 * output calls them directly, with no interop helpers in between.
 *
 * 1.2.1 uses the global Buffer; NodeBuffer is the same object, from
 * node:buffer.
 * @private
 */

const { Buffer: NodeBuffer } = require('node:buffer') as typeof import('node:buffer')
const createError = require('http-errors') as typeof import('http-errors')
const debug = (require('debug') as typeof import('debug'))('send')
const encodeUrl = require('encodeurl') as typeof import('encodeurl')
const escapeHtml = require('escape-html') as typeof import('escape-html')
const etag = require('etag') as typeof import('etag')
const fresh = require('fresh') as typeof import('fresh')
const fs = require('fs') as typeof import('fs')
const http = require('http') as typeof import('http')
const mime = require('mime-types') as typeof import('mime-types')
const ms = require('ms') as typeof import('ms')
const onFinished = require('on-finished') as typeof import('on-finished')
const parseRange = require('range-parser') as typeof import('range-parser')
const path = require('path') as typeof import('path')
const statuses = require('statuses') as typeof import('statuses')
const Stream = require('stream') as typeof import('stream')
const util = require('util') as typeof import('util')
const nodeRemoveHeader = http.ServerResponse.prototype.removeHeader

/** `fs.createReadStream()`'s options object (`@types/node` doesn't export its name). */
type ReadStreamOptions = Exclude<Parameters<typeof fs.createReadStream>[1], BufferEncoding | undefined>

/**
 * The options, as this module reads them: any object (or nothing). Each
 * option is also passed on to `fs.createReadStream()`, with `start` and `end`
 * replaced by the range being sent. maxAge and maxage are typed as documented
 * (a number or an `ms` string), for the three lines that convert them.
 * @private
 */
interface OptionsLike extends ReadStreamOptions {
  acceptRanges?: unknown
  cacheControl?: unknown
  dotfiles?: unknown
  end?: number | undefined
  etag?: unknown
  extensions?: unknown
  immutable?: unknown
  index?: unknown
  lastModified?: unknown
  maxAge?: number | string | undefined
  maxage?: number | string | undefined
  root?: string | undefined
  start?: number | undefined
  [option: string]: unknown
}

/**
 * What `error()` is given with the status: the error that caused it, or (for
 * a 416) only the headers to send. An error's own `headers` are sent too.
 * @private
 */
interface ErrorDetails {
  headers?: OutgoingHttpHeaders | undefined
}

/**
 * The stream as this module sees it: its fields, and its methods with the
 * types they really have (the exported `send.SendStream` is @types/send's).
 * @private
 */
interface Self extends NodeStream {
  options: OptionsLike
  path: string
  req: IncomingMessage
  res: ServerResponse
  _acceptRanges: boolean
  _cacheControl: boolean
  _etag: boolean
  _dotfiles: unknown
  _extensions: string[]
  _immutable: boolean
  _index: string[]
  _lastModified: boolean
  _maxage: number
  _root: string | null
  error(status: number, err?: (Error & ErrorDetails) | ErrorDetails): boolean | void
  hasTrailingSlash(): boolean
  isConditionalGET(): string | undefined
  isPreconditionFailure(): boolean
  removeContentHeaderFields(): void
  notModified(): void
  headersAlreadySent(): void
  isCachable(): boolean
  onStatError(error: NodeJS.ErrnoException): void
  isFresh(): boolean
  isRangeFresh(): boolean
  redirect(path: string): void
  pipe<T extends NodeJS.WritableStream>(res: T): T
  send(path: string, stat: Stats): boolean | void
  sendFile(path: string): void
  sendIndex(path: string): void
  stream(path: string, options: OptionsLike, length?: number): void
  type(path: string): void
  setHeader(path: string, stat: Stats): void
}

/**
 * What hasListeners() reads from an emitter: an EventEmitter always has
 * listenerCount() (since Node.js 3.2), but 1.2.1 checks for it.
 * @private
 */
interface Listenable {
  listenerCount?: ((type: string) => number) | undefined
  listeners(type: string): unknown[]
}

/**
 * The constructor's view of `this`: `_maxage` holds the raw option until the
 * constructor converts it to milliseconds.
 * @private
 */
type SelfInit = Omit<Self, '_maxage'> & { _maxage: number | string | undefined }

/**
 * `SendStream`, which `send()` calls with `new` (a function declaration has
 * no construct signature of its own).
 * @private
 */
interface SendStreamConstructor {
  new (req: IncomingMessage, path: string, options?: OptionsLike): send.SendStream
}

/**
 * Path function references.
 * @private
 */

const extname = path.extname
const join = path.join
const normalize = path.normalize
const resolve = path.resolve
const sep = path.sep

/**
 * Regular expression for identifying a bytes Range header.
 * @private
 */

const BYTES_RANGE_REGEXP = /^ *bytes=/

/**
 * The headers about the content, which a 304 doesn't have.
 * @private
 */

const CONTENT_HEADERS = ['Content-Encoding', 'Content-Language', 'Content-Length', 'Content-Range', 'Content-Type']

/**
 * Maximum value allowed for the max age.
 * @private
 */

const MAX_MAXAGE = 60 * 60 * 24 * 365 * 1000 // 1 year

/**
 * Regular expression to match a path with a directory up component.
 * @private
 */

const UP_PATH_REGEXP = /(?:^|[\\/])\.\.(?:[\\/]|$)/

/**
 * Module exports.
 *
 * `export =` compiles to `module.exports = send` alone. A file with an ES
 * `export` (even of types only) also gets tsc's `__esModule` marker, which
 * `import` then lists as a name; 1.2.1 has none.
 * @public
 */

export = send

/**
 * Return a `SendStream` for `req` and `path`.
 *
 * @param {object} req
 * @param {string} path
 * @param {object} [options]
 * @return {SendStream}
 * @public
 */

function send(req: Readable, path: string, options?: send.SendOptions): send.SendStream {
  return new (SendStream as unknown as SendStreamConstructor)(
    req as IncomingMessage,
    path,
    options as OptionsLike | undefined
  )
}

/**
 * Initialize a `SendStream` with the given `path`.
 *
 * @param {Request} req
 * @param {String} path
 * @param {object} [options]
 * @private
 */

function SendStream(this: SelfInit, req: IncomingMessage, path: string, options?: OptionsLike) {
  Stream.call(this)

  const opts = options || {}

  this.options = opts
  this.path = path
  this.req = req

  this._acceptRanges = opts.acceptRanges !== undefined ? Boolean(opts.acceptRanges) : true

  this._cacheControl = opts.cacheControl !== undefined ? Boolean(opts.cacheControl) : true

  this._etag = opts.etag !== undefined ? Boolean(opts.etag) : true

  this._dotfiles = opts.dotfiles !== undefined ? opts.dotfiles : 'ignore'

  if (this._dotfiles !== 'ignore' && this._dotfiles !== 'allow' && this._dotfiles !== 'deny') {
    throw new TypeError('dotfiles option must be "allow", "deny", or "ignore"')
  }

  this._extensions = opts.extensions !== undefined ? normalizeList(opts.extensions, 'extensions option') : []

  this._immutable = opts.immutable !== undefined ? Boolean(opts.immutable) : false

  this._index = opts.index !== undefined ? normalizeList(opts.index, 'index option') : ['index.html']

  this._lastModified = opts.lastModified !== undefined ? Boolean(opts.lastModified) : true

  this._maxage = opts.maxAge || opts.maxage
  this._maxage = typeof this._maxage === 'string' ? ms(this._maxage as StringValue) : Number(this._maxage)
  this._maxage = !isNaN(this._maxage) ? Math.min(Math.max(0, this._maxage), MAX_MAXAGE) : 0

  this._root = opts.root ? resolveRoot(opts.root) : null
}

// the last root that resolve() gave back unchanged
let resolvedRoot: string | undefined

/**
 * Resolve a root folder. serve-static passes the same resolved root for every
 * request, so the last one is remembered. Only a root that resolves to itself
 * is: any other depends on the working directory, which can change.
 *
 * @param {string} root
 * @return {string}
 * @private
 */

function resolveRoot(root: string): string {
  if (root === resolvedRoot) return root

  const resolved = resolve(root)
  if (resolved === root) resolvedRoot = root
  return resolved
}

/**
 * Inherits from `Stream`.
 */

util.inherits(SendStream, Stream)

/**
 * Emit error with `status`.
 *
 * @param {number} status
 * @param {Error} [err]
 * @private
 */

SendStream.prototype.error = function error(
  this: Self,
  status: number,
  err?: (Error & ErrorDetails) | ErrorDetails
): boolean | void {
  // emit if listeners instead of responding
  if (hasListeners(this, 'error')) {
    return this.emit('error', createHttpError(status, err))
  }

  const res = this.res
  const msg = statuses.message[status] || String(status)
  const doc = createHtmlDocument('Error', escapeHtml(msg))

  // clear existing headers
  clearHeaders(res)

  // add error headers
  if (err && err.headers) {
    setHeaders(res, err.headers)
  }

  // send basic response
  res.statusCode = status
  res.setHeader('Content-Type', 'text/html; charset=UTF-8')
  res.setHeader('Content-Length', NodeBuffer.byteLength(doc))
  res.setHeader('Content-Security-Policy', "default-src 'none'")
  res.setHeader('X-Content-Type-Options', 'nosniff')
  res.end(doc)
}

/**
 * Check if the pathname ends with "/".
 *
 * @return {boolean}
 * @private
 */

SendStream.prototype.hasTrailingSlash = function hasTrailingSlash(this: Self): boolean {
  return this.path[this.path.length - 1] === '/'
}

/**
 * Check if this is a conditional GET request.
 *
 * @return {Boolean}
 * @api private
 */

SendStream.prototype.isConditionalGET = function isConditionalGET(this: Self): string | undefined {
  return (
    this.req.headers['if-match'] ||
    this.req.headers['if-unmodified-since'] ||
    this.req.headers['if-none-match'] ||
    this.req.headers['if-modified-since']
  )
}

/**
 * Check if the request preconditions failed.
 *
 * @return {boolean}
 * @private
 */

SendStream.prototype.isPreconditionFailure = function isPreconditionFailure(this: Self): boolean {
  const req = this.req
  const res = this.res

  // if-match
  const match = req.headers['if-match']
  if (match) {
    const etag = res.getHeader('ETag')
    return (
      !etag ||
      (match !== '*' &&
        parseTokenList(match).every(function (match) {
          return match !== etag && match !== 'W/' + etag && 'W/' + match !== etag
        }))
    )
  }

  // if-unmodified-since
  const unmodifiedSince = parseHttpDate(req.headers['if-unmodified-since'])
  if (!isNaN(unmodifiedSince)) {
    const lastModified = parseHttpDate(res.getHeader('Last-Modified'))
    return isNaN(lastModified) || lastModified > unmodifiedSince
  }

  return false
}

/**
 * Strip various content header fields for a change in entity.
 *
 * @private
 */

SendStream.prototype.removeContentHeaderFields = function removeContentHeaderFields(this: Self): void {
  const res = this.res

  // only those that are set: Node's removeHeader deletes the property of one
  // that isn't too, which costs much more than asking. Another one, as a mock in
  // a test has, is always called: there may be no hasHeader that goes with it
  for (const name of CONTENT_HEADERS) {
    if (res.removeHeader !== nodeRemoveHeader || res.hasHeader(name)) res.removeHeader(name)
  }
}

/**
 * End the response with `body`. Not in send 1.2.1: Node refuses some headers only
 * now, such as a `Trailer` next to a Content-Length. This runs inside a callback of
 * `fs`, where a throw would end the process, so it becomes an error.
 */

function end(stream: Self, body?: string): void {
  try {
    if (body === undefined) stream.res.end()
    else stream.res.end(body)
  } catch (err) {
    stream.error(500, err as Error)
  }
}

/**
 * Respond with 304 not modified.
 *
 * @api private
 */

SendStream.prototype.notModified = function notModified(this: Self): void {
  const res = this.res
  debug('not modified')
  this.removeContentHeaderFields()
  res.statusCode = 304

  // Not in send 1.2.1: Node refuses a Trailer here, which a response without a body
  // has no use for, and keeps the response without a body: a page for an error
  // would never arrive
  try {
    res.end()
  } catch {
    res.removeHeader('Trailer')
    end(this)
  }
}

/**
 * Raise error that headers already sent.
 *
 * @api private
 */

SendStream.prototype.headersAlreadySent = function headersAlreadySent(this: Self): void {
  const err = new Error("Can't set headers after they are sent.")
  debug('headers already sent')
  this.error(500, err)
}

/**
 * Check if the request is cacheable, aka
 * responded with 2xx or 304 (see RFC 2616 section 14.2{5,6}).
 *
 * @return {Boolean}
 * @api private
 */

SendStream.prototype.isCachable = function isCachable(this: Self): boolean {
  const statusCode = this.res.statusCode
  return (statusCode >= 200 && statusCode < 300) || statusCode === 304
}

/**
 * Handle stat() error.
 *
 * @param {Error} error
 * @private
 */

SendStream.prototype.onStatError = function onStatError(this: Self, error: NodeJS.ErrnoException): void {
  switch (error.code) {
    case 'ENAMETOOLONG':
    case 'ENOENT':
    case 'ENOTDIR':
      this.error(404, error)
      break
    default:
      this.error(500, error)
      break
  }
}

/**
 * Check if the cache is fresh.
 *
 * @return {Boolean}
 * @api private
 */

SendStream.prototype.isFresh = function isFresh(this: Self): boolean {
  return fresh(this.req.headers, {
    etag: this.res.getHeader('ETag'),
    'last-modified': this.res.getHeader('Last-Modified')
  })
}

/**
 * Check if the range is fresh.
 *
 * @return {Boolean}
 * @api private
 */

SendStream.prototype.isRangeFresh = function isRangeFresh(this: Self): boolean {
  const ifRange = this.req.headers['if-range']

  if (!ifRange) {
    return true
  }

  // if-range as etag
  if (ifRange.indexOf('"') !== -1) {
    const etag = this.res.getHeader('ETag')
    return Boolean(etag && ifRange.indexOf(etag as string) !== -1)
  }

  // if-range as modified date
  const lastModified = this.res.getHeader('Last-Modified')
  return parseHttpDate(lastModified) <= parseHttpDate(ifRange)
}

/**
 * Redirect to path.
 *
 * @param {string} path
 * @private
 */

SendStream.prototype.redirect = function redirect(this: Self, path: string): void {
  const res = this.res

  if (hasListeners(this, 'directory')) {
    this.emit('directory', res, path)
    return
  }

  if (this.hasTrailingSlash()) {
    this.error(403)
    return
  }

  const loc = encodeUrl(collapseLeadingSlashes(this.path + '/'))
  const doc = createHtmlDocument('Redirecting', 'Redirecting to ' + escapeHtml(loc))

  // redirect
  res.statusCode = 301
  res.setHeader('Content-Type', 'text/html; charset=UTF-8')
  if (!res.getHeader?.('Transfer-Encoding')) res.setHeader('Content-Length', NodeBuffer.byteLength(doc))
  res.setHeader('Content-Security-Policy', "default-src 'none'")
  res.setHeader('X-Content-Type-Options', 'nosniff')
  res.setHeader('Location', loc)
  end(this, doc)
}

/**
 * Pipe to `res.
 *
 * @param {Stream} res
 * @return {Stream} res
 * @api public
 */

SendStream.prototype.pipe = function pipe<T extends NodeJS.WritableStream>(this: Self, res: T): T {
  // root path
  const root = this._root

  // references
  this.res = res as unknown as ServerResponse

  // decode the path
  let path = decode(this.path)
  if (path === -1) {
    this.error(400)
    return res
  }

  // null byte(s)
  if (~path.indexOf('\0')) {
    this.error(400)
    return res
  }

  let parts: string[]
  if (root !== null) {
    // normalize
    if (path) {
      path = normalize('.' + sep + path)
    }

    // malicious path
    if (UP_PATH_REGEXP.test(path)) {
      debug('malicious path "%s"', path)
      this.error(403)
      return res
    }

    // explode path parts
    parts = path.split(sep)

    // join from optional root dir (join normalizes)
    path = join(root, path)
  } else {
    // ".." is malicious without "root"
    if (UP_PATH_REGEXP.test(path)) {
      debug('malicious path "%s"', path)
      this.error(403)
      return res
    }

    // explode path parts
    parts = normalize(path).split(sep)

    // resolve the path
    path = resolve(path)
  }

  // dotfile handling
  if (containsDotFile(parts)) {
    debug('%s dotfile "%s"', this._dotfiles, path)
    switch (this._dotfiles) {
      case 'allow':
        break
      case 'deny':
        this.error(403)
        return res
      case 'ignore':
      default:
        this.error(404)
        return res
    }
  }

  // index file support
  if (this._index.length && this.hasTrailingSlash()) {
    this.sendIndex(path)
    return res
  }

  this.sendFile(path)
  return res
}

/**
 * Transfer `path`.
 *
 * @param {String} path
 * @api public
 */

SendStream.prototype.send = function send(this: Self, path: string, stat: Stats): boolean | void {
  let len = stat.size
  const options = this.options
  const opts: OptionsLike = {}
  const res = this.res
  const req = this.req
  let ranges: string | undefined | RangeResult | Ranges = req.headers.range
  let offset = options.start || 0

  if (res.headersSent) {
    // impossible to send now
    this.headersAlreadySent()
    return
  }

  debug('pipe "%s"', path)

  // set header fields
  this.setHeader(path, stat)

  // set content-type
  this.type(path)

  // conditional GET support
  if (this.isConditionalGET()) {
    if (this.isPreconditionFailure()) {
      this.error(412)
      return
    }

    if (this.isCachable() && this.isFresh()) {
      this.notModified()
      return
    }
  }

  // adjust len to start/end options
  len = Math.max(0, len - offset)
  if (options.end !== undefined) {
    const bytes = options.end - offset + 1
    if (len > bytes) len = Math.max(0, bytes)
  }

  // Range support
  if (this._acceptRanges && BYTES_RANGE_REGEXP.test(ranges as string)) {
    // parse
    ranges = parseRange(len, ranges as string, {
      combine: true
    })

    // If-Range support
    if (!this.isRangeFresh()) {
      debug('range stale')
      ranges = -2
    }

    // unsatisfiable
    if (ranges === -1) {
      debug('range unsatisfiable')

      // Content-Range
      res.setHeader('Content-Range', contentRange('bytes', len))

      // 416 Requested Range Not Satisfiable
      return this.error(416, {
        headers: { 'Content-Range': res.getHeader('Content-Range') }
      })
    }

    // valid (syntactically invalid/multiple ranges are treated as a regular response)
    if (ranges !== -2 && ranges.length === 1) {
      debug('range %j', ranges)

      // Content-Range
      res.statusCode = 206
      res.setHeader('Content-Range', contentRange('bytes', len, ranges[0]))

      // adjust for requested range
      offset += (ranges[0] as Range).start
      len = (ranges[0] as Range).end - (ranges[0] as Range).start + 1
    }
  }

  // clone options
  for (const prop in options) {
    opts[prop] = options[prop]
  }

  // set read options
  opts.start = offset
  opts.end = Math.max(offset, offset + len - 1)

  // content-length. Not in send 1.2.1: a client refuses it next to a
  // Transfer-Encoding (RFC 9112 section 6.2)
  if (!res.getHeader('Transfer-Encoding')) res.setHeader('Content-Length', len)

  // HEAD support
  if (req.method === 'HEAD') {
    end(this)
    return
  }

  this.stream(path, opts, len)
}

/**
 * Transfer file for `path`.
 *
 * @param {String} path
 * @api private
 */
SendStream.prototype.sendFile = function sendFile(this: Self, path: string): void {
  let i = 0
  const self = this

  debug('stat "%s"', path)
  fs.stat(path, function onstat(err, stat) {
    const pathEndsWithSep = path[path.length - 1] === sep
    if (err && err.code === 'ENOENT' && !extname(path) && !pathEndsWithSep) {
      // not found, check extensions
      return next(err)
    }
    if (err) return self.onStatError(err)
    if (stat.isDirectory()) return self.redirect(path)
    if (pathEndsWithSep) return self.error(404)
    self.emit('file', path, stat)
    self.send(path, stat)
  })

  function next(err?: NodeJS.ErrnoException): boolean | void {
    if (self._extensions.length <= i) {
      return err ? self.onStatError(err) : self.error(404)
    }

    const p = path + '.' + self._extensions[i++]

    debug('stat "%s"', p)
    fs.stat(p, function (err, stat) {
      if (err) return next(err)
      if (stat.isDirectory()) return next()
      self.emit('file', p, stat)
      self.send(p, stat)
    })
  }
}

/**
 * Transfer index for `path`.
 *
 * @param {String} path
 * @api private
 */
SendStream.prototype.sendIndex = function sendIndex(this: Self, path: string): void {
  let i = -1
  const self = this

  function next(err?: NodeJS.ErrnoException): boolean | void {
    if (++i >= self._index.length) {
      if (err) return self.onStatError(err)
      return self.error(404)
    }

    const p = join(path, self._index[i] as string)

    debug('stat "%s"', p)
    fs.stat(p, function (err, stat) {
      if (err) return next(err)
      if (stat.isDirectory()) return next()
      self.emit('file', p, stat)
      self.send(p, stat)
    })
  }

  next()
}

/**
 * Stream `path` to the response.
 *
 * @param {String} path
 * @param {Object} options
 * @api private
 */

SendStream.prototype.stream = function stream(
  this: Self,
  path: string,
  options: OptionsLike,
  length: number | undefined = undefined
): void {
  const self = this
  const res = this.res

  // pipe
  const stream = fs.createReadStream(path, options)
  this.emit('stream', stream)
  if (length === 0) {
    // Not in send 1.2.1: `end` can't be before `start`, so one byte is read for a
    // body of 0 bytes. When an empty file had got its content by then, that byte
    // went out after the response, and the client couldn't read the next one on
    // the connection
    stream.resume().on('end', () => end(self))
  } else {
    stream.pipe(res)
  }

  // cleanup
  function cleanup() {
    stream.destroy()
  }

  // response finished, cleanup
  onFinished(res, cleanup)

  // error handling
  stream.on('error', function onerror(err) {
    // clean up stream early
    cleanup()

    // error
    self.onStatError(err)
  })

  // end
  stream.on('end', function onend() {
    // Not in send 1.2.1: the file has got shorter since its size was read, as when
    // it's replaced in place. The client would wait for the bytes that
    // Content-Length promised until the connection times out. A stream of another
    // class, from a replaced fs.createReadStream, may not count its bytes
    if (length !== undefined && stream.bytesRead < length && stream instanceof fs.ReadStream) {
      res.destroy()
      if (hasListeners(self, 'error')) {
        self.error(
          500,
          new Error(`The file ended after ${stream.bytesRead} of ${length} bytes: it changed while it was sent`)
        )
      }
      return
    }
    self.emit('end')
  })
}

/**
 * Set content-type based on `path`
 * if it hasn't been explicitly set.
 *
 * @param {String} path
 * @api private
 */

SendStream.prototype.type = function type(this: Self, path: string): void {
  const res = this.res

  if (res.getHeader('Content-Type')) return

  const ext = extname(path)
  const type = mime.contentType(ext) || 'application/octet-stream'

  debug('content-type %s', type)
  res.setHeader('Content-Type', type)
}

/**
 * Set response header fields, most
 * fields may be pre-defined.
 *
 * @param {String} path
 * @param {Object} stat
 * @api private
 */

SendStream.prototype.setHeader = function setHeader(this: Self, path: string, stat: Stats): void {
  const res = this.res

  this.emit('headers', res, path, stat)

  if (this._acceptRanges && !res.getHeader('Accept-Ranges')) {
    debug('accept ranges')
    res.setHeader('Accept-Ranges', 'bytes')
  }

  if (this._cacheControl && !res.getHeader('Cache-Control')) {
    let cacheControl = 'public, max-age=' + Math.floor(this._maxage / 1000)

    if (this._immutable) {
      cacheControl += ', immutable'
    }

    debug('cache-control %s', cacheControl)
    res.setHeader('Cache-Control', cacheControl)
  }

  if (this._lastModified && !res.getHeader('Last-Modified')) {
    const modified = stat.mtime.toUTCString()
    debug('modified %s', modified)
    res.setHeader('Last-Modified', modified)
  }

  if (this._etag && !res.getHeader('ETag')) {
    const val = etag(stat)
    debug('etag %s', val)
    res.setHeader('ETag', val)
  }
}

/**
 * Clear all headers from a response.
 *
 * @param {object} res
 * @private
 */

function clearHeaders(res: ServerResponse): void {
  for (const header of res.getHeaderNames()) {
    res.removeHeader(header)
  }
}

/**
 * Collapse all leading slashes into a single slash
 *
 * @param {string} str
 * @private
 */
function collapseLeadingSlashes(str: string): string {
  // 1.2.1's `var i` is read after the loop
  let i: number
  for (i = 0; i < str.length; i++) {
    if (str[i] !== '/') {
      break
    }
  }

  return i > 1 ? '/' + str.substr(i) : str
}

/**
 * Determine if path parts contain a dotfile.
 *
 * @api private
 */

function containsDotFile(parts: string[]): boolean {
  for (let i = 0; i < parts.length; i++) {
    const part = parts[i] as string
    if (part.length > 1 && part[0] === '.') {
      return true
    }
  }

  return false
}

/**
 * Create a Content-Range header.
 *
 * @param {string} type
 * @param {number} size
 * @param {array} [range]
 */

function contentRange(type: string, size: number, range?: Range): string {
  return type + ' ' + (range ? range.start + '-' + range.end : '*') + '/' + size
}

/**
 * Create a minimal HTML document.
 *
 * @param {string} title
 * @param {string} body
 * @private
 */

function createHtmlDocument(title: string, body: string): string {
  return (
    '<!DOCTYPE html>\n' +
    '<html lang="en">\n' +
    '<head>\n' +
    '<meta charset="utf-8">\n' +
    '<title>' +
    title +
    '</title>\n' +
    '</head>\n' +
    '<body>\n' +
    '<pre>' +
    body +
    '</pre>\n' +
    '</body>\n' +
    '</html>\n'
  )
}

/**
 * Create a HttpError object from simple arguments.
 *
 * @param {number} status
 * @param {Error|object} err
 * @private
 */

function createHttpError(status: number, err?: (Error & ErrorDetails) | ErrorDetails) {
  if (!err) {
    return createError(status)
  }

  return err instanceof Error ? createError(status, err, { expose: false }) : createError(status, err)
}

/**
 * decodeURIComponent.
 *
 * Allows V8 to only deoptimize this fn instead of all
 * of send().
 *
 * @param {String} path
 * @api private
 */

function decode(path: string): string | -1 {
  try {
    return decodeURIComponent(path)
  } catch {
    return -1
  }
}

/**
 * Determine if emitter has listeners of a given type.
 *
 * The way to do this check is done three different ways in Node.js >= 0.10
 * so this consolidates them into a minimal set using instance methods.
 *
 * @param {EventEmitter} emitter
 * @param {string} type
 * @returns {boolean}
 * @private
 */

function hasListeners(emitter: Listenable, type: string): boolean {
  const count =
    typeof emitter.listenerCount !== 'function' ? emitter.listeners(type).length : emitter.listenerCount(type)

  return count > 0
}

/**
 * Normalize the index option into an array.
 *
 * @param {boolean|string|array} val
 * @param {string} name
 * @private
 */

function normalizeList(val: unknown, name: string): string[] {
  const list = ([] as unknown[]).concat(val || [])

  for (let i = 0; i < list.length; i++) {
    if (typeof list[i] !== 'string') {
      throw new TypeError(name + ' must be array of strings or false')
    }
  }

  return list as string[]
}

/**
 * Parse an HTTP Date into a number.
 *
 * @param {string} date
 * @private
 */

function parseHttpDate(date: OutgoingHttpHeader | undefined): number {
  const timestamp = date && Date.parse(date as string)

  return typeof timestamp === 'number' ? timestamp : NaN
}

/**
 * Parse a HTTP token list.
 *
 * @param {string} str
 * @private
 */

function parseTokenList(str: string): string[] {
  let end = 0
  const list: string[] = []
  let start = 0

  // gather tokens
  for (let i = 0, len = str.length; i < len; i++) {
    switch (str.charCodeAt(i)) {
      case 0x20 /*   */:
        if (start === end) {
          start = end = i + 1
        }
        break
      case 0x2c /* , */:
        if (start !== end) {
          list.push(str.substring(start, end))
        }
        start = end = i + 1
        break
      default:
        end = i + 1
        break
    }
  }

  // final token
  if (start !== end) {
    list.push(str.substring(start, end))
  }

  return list
}

/**
 * Set an object of headers on a response.
 *
 * @param {object} res
 * @param {object} headers
 * @private
 */

function setHeaders(res: ServerResponse, headers: OutgoingHttpHeaders): void {
  const keys = Object.keys(headers)

  for (let i = 0; i < keys.length; i++) {
    const key = keys[i] as string
    res.setHeader(key, headers[key] as OutgoingHttpHeader)
  }
}

/**
 * The types this module exports, merged with the function (types only, so
 * nothing is emitted). They are @types/send 1.2's (DefinitelyTyped, MIT), so
 * code typed against it compiles unchanged.
 * @public
 */

declare namespace send {
  /** The options send() takes. */
  export interface SendOptions {
    /**
     * Enable or disable accepting ranged requests, defaults to true.
     * Disabling this will not send Accept-Ranges and ignore the contents of the Range request header.
     */
    acceptRanges?: boolean | undefined

    /**
     * Enable or disable setting Cache-Control response header, defaults to true.
     * Disabling this will ignore the maxAge option.
     */
    cacheControl?: boolean | undefined

    /**
     * Set how "dotfiles" are treated when encountered.
     * A dotfile is a file or directory that begins with a dot (".").
     * Note this check is done on the path itself without checking if the path actually exists on the disk.
     * If root is specified, only the dotfiles above the root are checked (i.e. the root itself can be within a dotfile when when set to "deny").
     * 'allow' No special treatment for dotfiles.
     * 'deny' Send a 403 for any request for a dotfile.
     * 'ignore' Pretend like the dotfile does not exist and 404.
     * The default value is similar to 'ignore', with the exception that this default will not ignore the files within a directory that begins with a dot, for backward-compatibility.
     */
    dotfiles?: 'allow' | 'deny' | 'ignore' | undefined

    /**
     * Byte offset at which the stream ends, defaults to the length of the file minus 1.
     * The end is inclusive in the stream, meaning end: 3 will include the 4th byte in the stream.
     */
    end?: number | undefined

    /**
     * Enable or disable etag generation, defaults to true.
     */
    etag?: boolean | undefined

    /**
     * If a given file doesn't exist, try appending one of the given extensions, in the given order.
     * By default, this is disabled (set to false).
     * An example value that will serve extension-less HTML files: ['html', 'htm'].
     * This is skipped if the requested file already has an extension.
     */
    extensions?: string[] | string | boolean | undefined

    /**
     * Enable or disable the immutable directive in the Cache-Control response header, defaults to false.
     * If set to true, the maxAge option should also be specified to enable caching.
     * The immutable directive will prevent supported clients from making conditional requests during the life of the maxAge option to check if the file has changed.
     * @default false
     */
    immutable?: boolean | undefined

    /**
     * By default send supports "index.html" files, to disable this set false or to supply a new index pass a string or an array in preferred order.
     */
    index?: string[] | string | boolean | undefined

    /**
     * Enable or disable Last-Modified header, defaults to true.
     * Uses the file system's last modified value.
     */
    lastModified?: boolean | undefined

    /**
     * Provide a max-age in milliseconds for http caching, defaults to 0.
     * This can also be a string accepted by the ms module.
     */
    maxAge?: string | number | undefined

    /**
     * Serve files relative to path.
     */
    root?: string | undefined

    /**
     * Byte offset at which the stream starts, defaults to 0.
     * The start is inclusive, meaning start: 2 will include the 3rd byte in the stream.
     */
    start?: number | undefined
  }

  /** The stream send() returns. */
  export interface SendStream extends NodeStream {
    /**
     * Emit error with `status`.
     */
    error(status: number, error?: Error): void

    /**
     * Check if the pathname ends with "/".
     */
    hasTrailingSlash(): boolean

    /**
     * Check if this is a conditional GET request.
     */
    isConditionalGET(): boolean

    /**
     * Strip content-* header fields.
     */
    removeContentHeaderFields(): void

    /**
     * Respond with 304 not modified.
     */
    notModified(): void

    /**
     * Raise error that headers already sent.
     */
    headersAlreadySent(): void

    /**
     * Check if the request is cacheable, aka responded with 2xx or 304 (see RFC 2616 section 14.2{5,6}).
     */
    isCachable(): boolean

    /**
     * Handle stat() error.
     */
    onStatError(error: Error): void

    /**
     * Check if the cache is fresh.
     */
    isFresh(): boolean

    /**
     * Check if the range is fresh.
     */
    isRangeFresh(): boolean

    /**
     * Redirect to path.
     */
    redirect(path: string): void

    /**
     * Pipe to `res`.
     */
    pipe<T extends NodeJS.WritableStream>(res: T): T

    /**
     * Transfer `path`.
     */
    send(path: string, stat?: Stats): void

    /**
     * Transfer file for `path`.
     */
    sendFile(path: string): void

    /**
     * Transfer index for `path`.
     */
    sendIndex(path: string): void

    /**
     * Transfer index for `path`.
     */
    stream(path: string, options?: {}): void

    /**
     * Set content-type based on `path` if it hasn't been explicitly set.
     */
    type(path: string): void

    /**
     * Set response header fields, most fields may be pre-defined.
     */
    setHeader(path: string, stat: Stats): void
  }
}
