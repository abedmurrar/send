'use strict'

// The fork must behave exactly as send 1.2.1 does. `reference` is the npm
// package itself, installed as send-1.2.1, on the same dependencies.
//
// Each case runs twice, once with each module, on its own real HTTP server,
// with the same path, options, listeners and request; the two observations
// must be equal:
//
//   * send() itself: what it throws for the options, every read of the
//     options object (through a Proxy that logs each property read and key
//     listing, in order with everything else, so the reads send() makes
//     while it builds the stream and while it sends are compared too), and
//     the stream it returns (its class, own keys and prototype methods).
//   * The path: files, directories with and without a trailing slash, index
//     files, dotfiles and files in dot directories, encoded and malformed
//     paths, `..`, null bytes, repeated and back slashes, a name too long
//     for the file system, the empty path, with a root or as an absolute
//     path without one.
//   * The options: root, dotfiles, extensions, index, maxAge and maxage (as
//     numbers and `ms` strings), immutable, etag, lastModified,
//     acceptRanges, cacheControl, start and end, options passed through to
//     fs.createReadStream() (highWaterMark, flags), and values send()
//     rejects, coerces or hands to fs.createReadStream(), which throws.
//     (Not an end before start, whose answer depends on timing: see
//     framesTheBody().)
//   * The request: GET, HEAD or POST, with Range (in many forms), If-Range,
//     If-Match, If-None-Match, If-Modified-Since, If-Unmodified-Since and
//     Cache-Control, after the app set headers, a status or wrote a byte.
//   * The events: `error`, `directory`, `file`, `headers`, `stream` and
//     `end`, each with no listener or with one that records its arguments
//     (described: paths relative to the fixtures, stats by size, errors by
//     class, status, message, expose, code and headers) and responds, sets
//     headers, calls error() or throws. A throw that escapes (as from a
//     `headers` listener, which send 1.2.1 doesn't catch) is caught by a
//     domain and recorded.
//   * The answer: the status, the headers (without Date), the body.
//
// fast-check picks the cases with a fixed seed (PROPERTY_SEED to change it;
// PROPERTY_RUNS for the number of runs), so every run checks the same ones.

const { after, before, describe, it } = require('node:test')
const assert = require('node:assert')
const { Buffer } = require('node:buffer')
const { execFileSync } = require('node:child_process')
// domains catch what a listener (or fs.createReadStream()) throws inside
// send's fs.stat() callbacks, which would otherwise end the test process
const domain = require('node:domain')
const fs = require('node:fs')
const http = require('node:http')
const path = require('node:path')
const { Stream } = require('node:stream')
const createError = require('http-errors')
const etag = require('etag')
const fc = require('fast-check')
const fork = require('..')
const reference = require('send-1.2.1')

const SEED = Number(process.env.PROPERTY_SEED) || 1021
const RUNS = Number(process.env.PROPERTY_RUNS) || 1000

const fixtures = path.join(__dirname, 'fixtures')
const fixturesPosix = fixtures.replace(/\\/g, '/')
const MTIME = new Date('2026-01-01T00:00:00Z')

// the fixtures' ETags, known once their times are fixed
const etags = {}

// a fixed time for the fixtures, so Last-Modified and the ETag don't depend
// on the checkout
before(function () {
  for (const file of walk(fixtures)) fs.utimesSync(file, MTIME, MTIME)
  for (const name of ['name.txt', 'nums.txt', 'pets/index.html']) {
    etags[name] = etag(fs.statSync(path.join(fixtures, name)))
  }
})

function walk(dir) {
  const out = []
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name)
    if (entry.isDirectory()) out.push(...walk(full))
    else out.push(full)
  }
  return out
}

// --- the servers -------------------------------------------------------------

// One server per module; each request carries the case in `current`, set
// just before it is sent.
const current = new Map()
const servers = new Map()

function startServer(lib) {
  const server = http.createServer(function (req, res) {
    current.get(lib).handle(req, res)
  })
  return new Promise((resolve) => server.listen(0, '127.0.0.1', () => resolve(server)))
}

before(async function () {
  for (const lib of [fork, reference]) servers.set(lib, await startServer(lib))
})

after(function () {
  for (const server of servers.values()) server.close()
})

function request(lib, spec) {
  const { port } = servers.get(lib).address()
  return new Promise((resolve) => {
    const req = http.request(
      { host: '127.0.0.1', port, method: spec.method, path: '/', headers: spec.headers, agent: false },
      function (res) {
        const chunks = []
        res.on('data', (chunk) => chunks.push(chunk))
        res.on('error', (err) => resolve({ clientError: err.code || err.message }))
        res.on('end', () => {
          const headers = { ...res.headers }
          delete headers.date
          delete headers.connection
          delete headers['keep-alive']
          resolve({ status: res.statusCode, headers, body: Buffer.concat(chunks).toString('latin1') })
        })
      }
    )
    req.setTimeout(5000, () => req.destroy(new Error('timeout')))
    req.on('error', (err) => resolve({ clientError: err.code || err.message }))
    req.end()
  })
}

// --- describing what happened ------------------------------------------------

function rel(file) {
  return typeof file === 'string' ? path.relative(fixtures, file) : typeof file
}

function describeError(err) {
  if (!(err instanceof Error)) return { value: String(err) }
  const out = {
    class: err.constructor.name,
    name: err.name,
    message: err.message,
    status: err.status,
    statusCode: err.statusCode,
    expose: err.expose,
    code: err.code,
    httpError: err instanceof createError.HttpError
  }
  if (err.headers) out.headers = err.headers
  return out
}

function describeStream(stream) {
  const proto = Object.getPrototypeOf(stream)
  return {
    class: stream.constructor.name,
    isStream: stream instanceof Stream,
    keys: Object.keys(stream).sort(),
    methods: Object.getOwnPropertyNames(proto).map((name) => {
      const value = proto[name]
      return typeof value === 'function' ? [name, value.name, value.length] : [name, typeof value]
    })
  }
}

// --- building a case ---------------------------------------------------------

// the options, read through a Proxy that logs each read and key listing
function buildOptions(spec, log) {
  if (spec === undefined) return undefined
  if (spec === null) return null
  const target = {}
  for (const [key, value] of spec) target[key] = value
  return new Proxy(target, {
    get(t, key, receiver) {
      log.push(['read', String(key)])
      return Reflect.get(t, key, receiver)
    },
    ownKeys(t) {
      log.push(['keys'])
      return Reflect.ownKeys(t)
    }
  })
}

function sendPath(spec) {
  // without a root, send() is given an absolute path, as in 1.2.1's tests
  return spec.absolute ? fixturesPosix + spec.path : spec.path
}

function observe(lib, spec) {
  const log = []
  const options = buildOptions(spec.options, log)
  const result = { log }

  return new Promise((resolve) => {
    let finished = false
    let response
    let serverClosed = false
    function done() {
      if (finished || !response || !serverClosed) return
      finished = true
      // let anything still queued (an `end` event) land in the log first
      setImmediate(() => resolve({ ...result, response }))
    }

    current.set(lib, {
      handle(req, res) {
        res.on('close', () => {
          serverClosed = true
          done()
        })
        const d = domain.create()
        d.on('error', function (err) {
          log.push(['uncaught', describeError(err)])
          if (!res.writableEnded) {
            if (!res.headersSent) {
              res.removeHeader('Content-Length')
              res.statusCode = 599
            }
            res.end('uncaught')
          }
        })
        d.run(() => handle(lib, spec, options, log, result, req, res))
      }
    })

    request(lib, spec).then((r) => {
      response = r
      done()
    })
  })
}

function handle(lib, spec, options, log, result, req, res) {
  switch (spec.preamble) {
    case 'content-type':
      res.setHeader('Content-Type', 'application/x-custom')
      break
    case 'headers':
      res.setHeader('Cache-Control', 'no-store')
      res.setHeader('ETag', '"preset"')
      res.setHeader('Last-Modified', 'Wed, 01 Jan 2025 00:00:00 GMT')
      res.setHeader('Content-Language', 'en-US')
      res.setHeader('X-Foo', 'bar')
      break
    case 'status':
      res.statusCode = 500
      break
    case 'write':
      res.write('0')
      break
  }

  let stream
  try {
    stream = lib(req, sendPath(spec), options)
  } catch (err) {
    result.threw = describeError(err)
    res.statusCode = 500
    res.end('threw')
    return
  }
  result.stream = describeStream(stream)
  result.ownOptions = stream.options === options || (options == null && typeof stream.options)

  if (spec.noListenerCount) stream.listenerCount = undefined

  const listeners = spec.listeners
  if (listeners.error) {
    stream.on('error', function onError(err) {
      log.push(['error', this === stream, arguments.length, describeError(err)])
      if (res.headersSent) {
        res.end(' - ' + err.message)
        return
      }
      // the length send() may have set is the file's
      res.removeHeader('Content-Length')
      res.statusCode = err.status
      res.end('error ' + err.status)
    })
  }
  if (listeners.directory) {
    stream.on('directory', function onDirectory(response, dir) {
      log.push(['directory', this === stream, response === res, rel(dir), arguments.length])
      if (listeners.directory === 'error') {
        this.error(spec.directoryStatus)
        return
      }
      res.end('directory ' + rel(dir))
    })
  }
  if (listeners.file) {
    stream.on('file', function onFile(file, stat) {
      log.push(['file', this === stream, rel(file), stat.size, stat.isFile(), arguments.length])
      if (listeners.file === 'throw') throw new Error('file listener failed')
    })
  }
  if (listeners.headers) {
    stream.on('headers', function onHeaders(response, file, stat) {
      log.push(['headers', this === stream, response === res, rel(file), stat.size, arguments.length])
      switch (listeners.headers) {
        case 'set':
          response.setHeader('Cache-Control', 'no-cache')
          response.setHeader('Content-Type', 'text/x-custom')
          response.setHeader('ETag', 'W/"everything"')
          response.setHeader('Accept-Ranges', 'none')
          break
        case 'throw':
          throw new Error('headers listener failed')
      }
    })
  }
  if (listeners.stream) {
    stream.on('stream', function onStream(readStream) {
      log.push([
        'stream',
        this === stream,
        rel(readStream.path),
        readStream.start,
        readStream.end,
        readStream.readableHighWaterMark,
        readStream.readableEncoding,
        arguments.length
      ])
      if (listeners.stream === 'error') {
        readStream.on('open', function () {
          readStream.emit('error', new Error('boom!'))
        })
      }
    })
  }
  if (listeners.end) {
    stream.on('end', function onEnd() {
      log.push(['end', this === stream, arguments.length])
    })
  }

  result.piped = stream.pipe(res) === res
}

async function same(spec) {
  const ours = await observe(fork, spec)
  const theirs = await observe(reference, spec)
  assert.deepStrictEqual(ours, theirs)
}

// --- the cases ---------------------------------------------------------------

// paths to files and directories that are there, and every other kind
const FOUND = [
  '',
  '/',
  '/name.txt',
  '/name',
  '/nums.txt',
  '/nums',
  '/empty.txt',
  '/no_ext',
  '/do..ts.txt',
  '/some%20thing.txt',
  '/tobi.html',
  '/tobi',
  '/thing.html.html',
  '/pets',
  '/pets/',
  '/pets/index.html',
  '/.hidden.txt',
  '/.mine/name.txt',
  '/name.d/name.txt',
  '/snow%20%E2%98%83/'
]

const OTHER = [
  '/some thing.txt',
  '/some%99thing.txt',
  '/some%00thing.txt',
  '/name.txt%00',
  '/%',
  '/%zz',
  '/tobi.html/',
  '/thing.html',
  '/thing',
  '/pets/.hidden',
  '/.hidden',
  '/.mine',
  '/.mine/',
  '/.mine/.hidden',
  '/.nothere',
  '/.what/name.txt',
  '/name.d',
  '/name.d/',
  '/name.dir/name.txt',
  '/snow%20%E2%98%83',
  '/snow ☃/',
  '/pets/../name.txt',
  '/pets/../../send.js',
  '/../name.txt',
  '/..',
  '/pets/..',
  '/pets/%2e%2e/name.txt',
  '/./name.txt',
  '/name%2etxt',
  '//pets',
  '///pets',
  '//name.txt',
  '/\\name.txt',
  '/pets\\..\\name.txt',
  '/missing',
  '/missing/',
  '/missing.txt',
  `/${'foobar'.repeat(100)}`,
  `/pets/${'a'.repeat(300)}/`
]

const PATHS = [...FOUND, ...OTHER]

// one of `usual`, or now and then one of `rare`
function mostly(usual, rare) {
  return fc.oneof(
    { weight: 6, arbitrary: fc.constantFrom(...usual) },
    { weight: 1, arbitrary: fc.constantFrom(...rare) }
  )
}

const flag = fc.constantFrom(true, false, undefined, null, 0, 1, '', 'yes')

const optionEntry = fc.oneof(
  fc.tuple(fc.constant('dotfiles'), mostly(['allow', 'deny', 'ignore', undefined], ['bogus', null, 0])),
  fc.tuple(
    fc.constant('extensions'),
    mostly([false, 'txt', 'html', ['htm', 'html', 'txt'], ['file', 'dir'], [], undefined, null], [42, true, [1]])
  ),
  fc.tuple(
    fc.constant('index'),
    mostly(
      [
        false,
        'index.html',
        'tobi.html',
        'pets',
        'default.htm',
        ['default.htm', 'index.html'],
        ['pets', 'name.txt'],
        [],
        undefined,
        null
      ],
      [true, 42, [null]]
    )
  ),
  fc.tuple(
    fc.constantFrom('maxAge', 'maxage'),
    fc.oneof(
      fc.constantFrom(0, -1, 1000, 123956, 1e12, Number.NaN, Number.POSITIVE_INFINITY, '1h', '30d', '2y', 'bogus'),
      fc.constantFrom('', '1000', ' 5s', true, null, undefined, {}, []),
      fc.integer({ min: -100000, max: 100000000 })
    )
  ),
  fc.tuple(fc.constantFrom('immutable', 'etag', 'lastModified', 'acceptRanges', 'cacheControl'), flag),
  // (start values fs.createReadStream() throws for among them; cases whose
  // end would make a negative or too short Content-Length are left out, see
  // framesTheBody())
  fc.tuple(
    fc.constant('start'),
    fc.oneof(fc.integer({ min: 0, max: 12 }), mostly([undefined, null, 0, Number.NaN], ['3', -1, 1.5]))
  ),
  fc.tuple(fc.constant('end'), fc.oneof(fc.integer({ min: 0, max: 12 }), mostly([undefined, Number.NaN, '7'], [null]))),
  // passed through to fs.createReadStream()
  fc.tuple(fc.constant('highWaterMark'), fc.constantFrom(1, 2, 64)),
  fc.tuple(fc.constant('flags'), fc.constantFrom('r', 'rs'))
)

const ROOTS = {
  fixtures,
  'fixtures/': fixtures + '/',
  pets: path.join(fixtures, 'pets'),
  'name.txt': path.join(fixtures, 'name.txt'),
  relative: path.relative(process.cwd(), fixtures),
  dotdot: fixtures + '/../fixtures',
  mine: path.join(fixtures, '.mine')
}

// the root: the fixtures mostly, another directory, a file, a relative
// path, none (then send() is given an absolute path), or one resolve() throws
// for
const rootSpec = fc.oneof(
  { weight: 8, arbitrary: fc.constant('fixtures') },
  { weight: 4, arbitrary: fc.constantFrom('fixtures/', 'pets', 'name.txt', 'relative', 'dotdot', 'mine') },
  { weight: 3, arbitrary: fc.constant('none') },
  { weight: 1, arbitrary: fc.constantFrom('', undefined, null) },
  { weight: 1, arbitrary: fc.constantFrom(42, true) }
)

function rootEntry(root) {
  return ['root', typeof root === 'string' && root in ROOTS ? ROOTS[root] : root]
}

const optionsSpec = fc.oneof(
  { weight: 1, arbitrary: fc.constantFrom(undefined, null) },
  { weight: 6, arbitrary: fc.uniqueArray(optionEntry, { selector: (entry) => entry[0], maxLength: 6 }) }
)

// conditional header values, from the fixtures' real validators and dates
const VALIDATOR = {
  etag: (name) => etags[name],
  strong: (name) => etags[name].slice(2),
  'listed etag': (name) => '"foo", ' + etags[name],
  'listed strong': (name) => '"foo",' + etags[name].slice(2) + ' ,'
}
const DATES = {
  same: MTIME.toUTCString(),
  earlier: new Date(MTIME - 60000).toUTCString(),
  later: new Date(+MTIME + 60000).toUTCString()
}

const validator = fc.oneof(
  fc
    .tuple(fc.constantFrom(...Object.keys(VALIDATOR)), fc.constantFrom('name.txt', 'nums.txt', 'pets/index.html'))
    .map(([kind, name]) => VALIDATOR[kind](name)),
  fc.constantFrom(...Object.values(DATES)),
  fc.constantFrom('*', '"foo"', ' "foo",, "bar" ,', 'W/"everything"', '"preset"', 'foo', '')
)

// each header now and then (a Range more often), so a case has a few at most
function sometimes(arbitrary, weight = 1) {
  return fc.oneof({ weight: 4, arbitrary: fc.constant(undefined) }, { weight, arbitrary })
}

const headersSpec = fc
  .record({
    range: sometimes(
      fc.constantFrom(
        'bytes=0-4',
        'bytes=0-0',
        'bytes=2-5',
        'bytes=-3',
        'bytes=3-',
        'bytes=9-50',
        'bytes=2-50',
        'bytes=1-1,3-',
        'bytes=1-2,3-5',
        'bytes=5-1',
        'bytes=-0',
        'bytes=',
        ' bytes=0-1',
        'items=0-4',
        'asdf'
      ),
      3
    ),
    'if-range': sometimes(validator, 2),
    'if-match': sometimes(validator),
    'if-none-match': sometimes(validator),
    'if-modified-since': sometimes(fc.oneof(fc.constantFrom(...Object.values(DATES)), fc.constantFrom('bogus', ''))),
    'if-unmodified-since': sometimes(fc.oneof(fc.constantFrom(...Object.values(DATES)), fc.constantFrom('foo', ''))),
    'cache-control': sometimes(fc.constantFrom('no-cache', 'max-age=0'))
  })
  .map((headers) => Object.fromEntries(Object.entries(headers).filter(([, value]) => value !== undefined)))

const listenersSpec = fc.record({
  error: fc.constantFrom(undefined, undefined, 'respond'),
  directory: fc.constantFrom(undefined, undefined, 'end', 'error'),
  file: mostly([undefined, 'record', 'record'], ['throw']),
  headers: mostly([undefined, 'record', 'set'], ['throw']),
  stream: mostly([undefined, 'record', 'record'], ['error']),
  end: fc.constantFrom(undefined, 'record')
})

const caseSpec = fc
  .record({
    path: fc.oneof(
      { weight: 3, arbitrary: fc.constantFrom(...FOUND) },
      { weight: 2, arbitrary: fc.constantFrom(...OTHER) }
    ),
    root: rootSpec,
    rootFirst: fc.boolean(),
    options: optionsSpec,
    method: fc.constantFrom('GET', 'GET', 'GET', 'HEAD', 'POST'),
    headers: headersSpec,
    preamble: mostly([undefined, undefined, undefined, undefined, 'content-type', 'headers', 'status'], ['write']),
    listeners: listenersSpec,
    directoryStatus: fc.constantFrom(404, 499),
    noListenerCount: mostly([false], [true])
  })
  .map(({ root, rootFirst, options, ...rest }) => {
    // Without listenerCount() an `error` listener can't be called here: the
    // domain module's emit() calls it for every `error` event (but the
    // fallback in hasListeners() still counts none, and `directory` ones)
    if (rest.noListenerCount) rest.listeners = { ...rest.listeners, error: undefined }
    // with no root, the path is absolute
    if (options == null || root === 'none') return { ...rest, options, absolute: true }
    const entry = rootEntry(root)
    return { ...rest, options: rootFirst ? [entry, ...options] : [...options, entry], absolute: !entry[1] }
  })
  .filter(framesTheBody)

// An end option before start makes send 1.2.1 set a Content-Length of 0 or less
// and still read a byte (or, by HEAD, answer with it); the client then fails
// or not depending on timing, so the two answers can't be compared.
function framesTheBody(spec) {
  if (!Array.isArray(spec.options)) return true
  const opts = Object.fromEntries(spec.options)
  return opts.end === undefined || !(opts.end - (opts.start || 0) + 1 < 1)
}

const NO_LISTENERS = {}

// --- the properties ----------------------------------------------------------

describe('property: the same as send 1.2.1', function () {
  it('send() and its stream, on random paths, options, listeners and requests', async function () {
    await fc.assert(fc.asyncProperty(caseSpec, same), { numRuns: RUNS, seed: SEED })
  })

  it('every path, with and without a root, by GET and HEAD, with the default options', async function () {
    for (const p of PATHS) {
      for (const absolute of [false, true]) {
        for (const method of ['GET', 'HEAD']) {
          for (const listeners of [NO_LISTENERS, { error: 'respond', file: 'record', end: 'record' }]) {
            await same({
              path: p,
              absolute,
              options: absolute ? undefined : [['root', fixtures]],
              method,
              headers: {},
              listeners
            })
          }
        }
      }
    }
  })

  it('every option value, alone, on a file, a directory and an index', async function () {
    const entries = fc.sample(optionEntry, { numRuns: 300, seed: SEED })
    for (const root of ['fixtures', 'fixtures/', 'pets', 'name.txt', 'relative', 'dotdot', 'mine', '', null, 42]) {
      entries.push(rootEntry(root))
    }
    for (const entry of entries) {
      for (const p of ['/nums.txt', '/pets', '/pets/', '/name', '/.mine/name.txt']) {
        const options = entry[0] === 'root' ? [entry] : [rootEntry('fixtures'), entry]
        const absolute = entry[0] === 'root' && !entry[1]
        await same({
          path: p,
          absolute,
          options,
          method: 'GET',
          headers: { range: 'bytes=1-3' },
          listeners: NO_LISTENERS
        })
      }
    }
  })

  it('the export: a function of the same name, length and own properties', function () {
    const describeFn = (fn) => ({
      type: typeof fn,
      name: fn.name,
      length: fn.length,
      keys: Reflect.ownKeys(fn).map(String).sort(),
      prototype: Object.getOwnPropertyNames(fn.prototype).sort()
    })
    assert.deepStrictEqual(describeFn(fork), describeFn(reference))
  })
})

describe('property: what `import` sees, as send 1.2.1', function () {
  // Node's own import, in a child process: the names it lists come from
  // cjs-module-lexer reading the compiled file, so an `__esModule` marker or
  // an export it can't see changes them
  it('the same names, and default is module.exports', function () {
    const script = [
      "import { createRequire } from 'node:module'",
      "import { pathToFileURL } from 'node:url'",
      'const require = createRequire(import.meta.url)',
      'const [ours, theirs] = process.argv.slice(1)',
      'const a = await import(pathToFileURL(ours).href)',
      'const b = await import(pathToFileURL(theirs).href)',
      'console.log(JSON.stringify({ ours: Object.keys(a), theirs: Object.keys(b), same: a.default === require(ours) }))'
    ].join('\n')
    const out = JSON.parse(
      execFileSync(
        process.execPath,
        ['--input-type=module', '-e', script, require.resolve('..'), require.resolve('send-1.2.1')],
        { encoding: 'utf8' }
      )
    )
    assert.deepStrictEqual(out.ours, out.theirs)
    assert.strictEqual(out.same, true)
  })
})
