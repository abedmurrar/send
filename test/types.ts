// The hand-written index.d.ts and the implementation's types must describe
// the same module: each is assignable to the other.
import send = require('..')
import type implementation = require('../src/index')
import type { Stats } from 'node:fs'
import { createServer } from 'node:http'

type Implementation = typeof implementation

const declared: typeof send = null as unknown as Implementation
const implemented: Implementation = send
void declared
void implemented

// the namespace's types and the source's are the same types
type Same<A, B> = [A] extends [B] ? ([B] extends [A] ? true : false) : false
const sameOptions: Same<send.SendOptions, implementation.SendOptions> = true
const sameStream: Same<send.SendStream, implementation.SendStream> = true
void [sameOptions, sameStream]

// what users of @types/send 1.2 write
createServer(function onRequest(req, res) {
  const stream: send.SendStream = send(req, req.url as string, {
    acceptRanges: true,
    cacheControl: false,
    dotfiles: 'deny',
    etag: false,
    extensions: ['html', 'htm'],
    immutable: true,
    index: false,
    lastModified: false,
    maxAge: '1d',
    root: '/www/public',
    start: 0,
    end: 10
  })
  stream.on('error', function onError(err: Error & { status?: number }) {
    res.statusCode = err.status || 500
    res.end(err.message)
  })
  stream.on('directory', function onDirectory(this: send.SendStream) {
    this.error(404)
  })
  stream.on('headers', function onHeaders(response: typeof res, path: string, stat: Stats) {
    response.setHeader('X-Path', path)
    void stat
  })
  const piped: typeof res = stream.pipe(res)
  void piped
  const hasSlash: boolean = stream.hasTrailingSlash()
  void hasSlash
})

const options: send.SendOptions = { maxAge: 1000, index: 'index.html', extensions: 'html' }
void options

// @ts-expect-error the path is a string
send(null as unknown as import('node:http').IncomingMessage, 42)
// @ts-expect-error dotfiles is "allow", "deny" or "ignore"
const badOptions: send.SendOptions = { dotfiles: 'bogus' }
void badOptions
