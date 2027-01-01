'use strict'

process.env.NO_DEPRECATION = 'send'

const { describe, it } = require('node:test')
const after = require('after')
const assert = require('assert')
const fs = require('fs')
const http = require('http')
const os = require('os')
const path = require('path')
const { PassThrough } = require('stream')
const request = require('supertest')
const send = require('..')

// test server

const dateRegExp = /^\w{3}, \d+ \w+ \d+ \d+:\d+:\d+ \w+$/
const fixtures = path.join(__dirname, 'fixtures')
const app = http.createServer(function (req, res) {
  function error(err) {
    res.statusCode = err.status
    res.end(http.STATUS_CODES[err.status])
  }

  send(req, req.url, { root: fixtures }).on('error', error).pipe(res)
})

describe('send(file).pipe(res)', function () {
  it('should stream the file contents', function (t, done) {
    request(app).get('/name.txt').expect('Content-Length', '4').expect(200, 'tobi', done)
  })

  it('should stream a zero-length file', function (t, done) {
    request(app).get('/empty.txt').expect('Content-Length', '0').expect(200, '', done)
  })

  it('should decode the given path as a URI', function (t, done) {
    request(app).get('/some%20thing.txt').expect(200, 'hey', done)
  })

  it('should serve files with dots in name', function (t, done) {
    request(app).get('/do..ts.txt').expect(200, '...', done)
  })

  it('should treat a malformed URI as a bad request', function (t, done) {
    request(app).get('/some%99thing.txt').expect(400, 'Bad Request', done)
  })

  it('should 400 on NULL bytes', function (t, done) {
    request(app).get('/some%00thing.txt').expect(400, 'Bad Request', done)
  })

  it('should treat an ENAMETOOLONG as a 404', function (t, done) {
    const path = Array(100).join('foobar')
    request(app)
      .get('/' + path)
      .expect(404, done)
  })

  it('should handle headers already sent error', function (t, done) {
    const app = http.createServer(function (req, res) {
      res.write('0')
      send(req, req.url, { root: fixtures })
        .on('error', function (err) {
          res.end(' - ' + err.message)
        })
        .pipe(res)
    })
    request(app).get('/name.txt').expect(200, "0 - Can't set headers after they are sent.", done)
  })

  it('should support HEAD', function (t, done) {
    request(app).head('/name.txt').expect(200).expect('Content-Length', '4').expect(shouldNotHaveBody()).end(done)
  })

  it('should add an ETag header field', function (t, done) {
    request(app)
      .get('/name.txt')
      .expect('etag', /^W\/"[^"]+"$/)
      .end(done)
  })

  it('should add a Date header field', function (t, done) {
    request(app).get('/name.txt').expect('date', dateRegExp, done)
  })

  it('should add a Last-Modified header field', function (t, done) {
    request(app).get('/name.txt').expect('last-modified', dateRegExp, done)
  })

  it('should add a Accept-Ranges header field', function (t, done) {
    request(app).get('/name.txt').expect('Accept-Ranges', 'bytes', done)
  })

  it('should 404 if the file does not exist', function (t, done) {
    request(app).get('/meow').expect(404, 'Not Found', done)
  })

  it('should emit ENOENT if the file does not exist', function (t, done) {
    const app = http.createServer(function (req, res) {
      send(req, req.url, { root: fixtures })
        .on('error', function (err) {
          res.end(err.statusCode + ' ' + err.code)
        })
        .pipe(res)
    })

    request(app).get('/meow').expect(200, '404 ENOENT', done)
  })

  it('should not override content-type', function (t, done) {
    const app = http.createServer(function (req, res) {
      res.setHeader('Content-Type', 'application/x-custom')
      send(req, req.url, { root: fixtures }).pipe(res)
    })
    request(app).get('/name.txt').expect('Content-Type', 'application/x-custom', done)
  })

  it('should set Content-Type via mime map', function (t, done) {
    request(app)
      .get('/name.txt')
      .expect('Content-Type', 'text/plain; charset=utf-8')
      .expect(200, function (err) {
        if (err) return done(err)
        request(app).get('/tobi.html').expect('Content-Type', 'text/html; charset=utf-8').expect(200, done)
      })
  })

  it('should default Content-Type to octet-stream', function (t, done) {
    request(app).get('/no_ext').expect('Content-Type', 'application/octet-stream').expect(200, done)
  })

  it('should 404 if file disappears after stat, before open', function (t, done) {
    const app = http.createServer(function (req, res) {
      send(req, req.url, { root: 'test/fixtures' })
        .on('file', function () {
          // simulate file ENOENT after on open, after stat
          const fn = this.send
          this.send = function (path, stat) {
            fn.call(this, path + '__xxx_no_exist', stat)
          }
        })
        .pipe(res)
    })

    request(app).get('/name.txt').expect(404, done)
  })

  it('should 500 on file stream error', function (t, done) {
    const app = http.createServer(function (req, res) {
      send(req, req.url, { root: 'test/fixtures' })
        .on('stream', function (stream) {
          // simulate file error
          stream.on('open', function () {
            stream.emit('error', new Error('boom!'))
          })
        })
        .pipe(res)
    })

    request(app).get('/name.txt').expect(500, done)
  })

  // send 1.2.1 sent a byte after a response of 0 bytes, or left the client waiting
  describe('a file that changes while it is sent', function () {
    // two requests on one connection, to a server that never closes one itself
    async function answers(t, content, onheaders, options, onerror) {
      const root = fs.mkdtempSync(path.join(os.tmpdir(), 'send-changed-'))
      const file = path.join(root, 'file.txt')
      const events = []
      const server = http.createServer(function (req, res) {
        fs.writeFileSync(file, content)
        const stream = send(req, 'file.txt', { root, ...options })
        stream.on('headers', () => onheaders(file)).on('end', () => events.push('end'))
        if (onerror) stream.on('error', (err) => events.push([err.status, err.message]))
        stream.pipe(res)
      })
      const agent = new http.Agent({ keepAlive: true, maxSockets: 1 })
      server.keepAliveTimeout = 0
      await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
      t.after(function () {
        agent.destroy()
        server.closeAllConnections()
        server.close()
        fs.rmSync(root, { recursive: true })
      })
      const get = () =>
        new Promise(function (resolve, reject) {
          const req = http.get({ agent, host: '127.0.0.1', port: server.address().port }, function (res) {
            let body = ''
            res.on('data', (chunk) => (body += chunk))
            res.on('end', () => resolve([res.headers['content-length'], body]))
            res.on('error', (err) => resolve([res.headers['content-length'], body, err.code]))
          })
          req.on('error', reject)
        })
      return { all: [await get(), await get()], events }
    }

    it('should send nothing of an empty file that gets its content', async function (t) {
      const { all, events } = await answers(t, '', (file) => fs.writeFileSync(file, 'content'))
      assert.deepStrictEqual(all, [
        ['0', ''],
        ['0', '']
      ])
      assert.deepStrictEqual(events, ['end', 'end'])
    })

    for (const end of [2, 1]) {
      it('should send nothing for start: 3, end: ' + end, async function (t) {
        const { all } = await answers(t, '0123456789', () => {}, { start: 3, end })
        assert.deepStrictEqual(all, [
          ['0', ''],
          ['0', '']
        ])
      })
    }

    for (const onerror of [true, false]) {
      it(
        'should close the connection when it gets shorter, ' + (onerror ? 'with' : 'without') + ' an error listener',
        async function (t) {
          const cut = (file) => fs.truncateSync(file, 1000)
          const { all, events } = await answers(t, 'x'.repeat(5000), cut, {}, onerror)
          const short = ['5000', 'x'.repeat(1000), 'ECONNRESET']
          assert.deepStrictEqual(all, [short, short])
          const error = [500, 'The file ended after 1000 of 5000 bytes: it changed while it was sent']
          assert.deepStrictEqual(events, onerror ? [error, error] : [])
        }
      )
    }

    it('should trust another class of stream, which may not count its bytes', async function (t) {
      const { createReadStream } = fs
      t.after(() => (fs.createReadStream = createReadStream))
      fs.createReadStream = function () {
        const stream = Object.assign(new PassThrough(), { bytesRead: 0 })
        stream.end('content')
        return stream
      }
      const { all, events } = await answers(t, 'content', () => {}, {}, true)
      assert.deepStrictEqual(all, [
        ['7', 'content'],
        ['7', 'content']
      ])
      assert.deepStrictEqual(events, ['end', 'end'])
    })
  })

  describe('"headers" event', function () {
    it('should fire when sending file', function (t, done) {
      const cb = after(2, done)
      const server = http.createServer(function (req, res) {
        send(req, req.url, { root: fixtures })
          .on('headers', function () {
            cb()
          })
          .pipe(res)
      })

      request(server).get('/name.txt').expect(200, 'tobi', cb)
    })

    it('should not fire on 404', function (t, done) {
      const cb = after(1, done)
      const server = http.createServer(function (req, res) {
        send(req, req.url, { root: fixtures })
          .on('headers', function () {
            cb()
          })
          .pipe(res)
      })

      request(server).get('/bogus').expect(404, cb)
    })

    it('should fire on index', function (t, done) {
      const cb = after(2, done)
      const server = http.createServer(function (req, res) {
        send(req, req.url, { root: fixtures })
          .on('headers', function () {
            cb()
          })
          .pipe(res)
      })

      request(server).get('/pets/').expect(200, /tobi/, cb)
    })

    it('should not fire on redirect', function (t, done) {
      const cb = after(1, done)
      const server = http.createServer(function (req, res) {
        send(req, req.url, { root: fixtures })
          .on('headers', function () {
            cb()
          })
          .pipe(res)
      })

      request(server).get('/pets').expect(301, cb)
    })

    it('should provide path', function (t, done) {
      const cb = after(2, done)
      const server = http.createServer(function (req, res) {
        send(req, req.url, { root: fixtures }).on('headers', onHeaders).pipe(res)
      })

      function onHeaders(res, filePath) {
        assert.ok(filePath)
        assert.strictEqual(path.normalize(filePath), path.normalize(path.join(fixtures, 'name.txt')))
        cb()
      }

      request(server).get('/name.txt').expect(200, 'tobi', cb)
    })

    it('should provide stat', function (t, done) {
      const cb = after(2, done)
      const server = http.createServer(function (req, res) {
        send(req, req.url, { root: fixtures }).on('headers', onHeaders).pipe(res)
      })

      function onHeaders(res, path, stat) {
        assert.ok(stat)
        assert.ok('ctime' in stat)
        assert.ok('mtime' in stat)
        cb()
      }

      request(server).get('/name.txt').expect(200, 'tobi', cb)
    })

    it('should allow altering headers', function (t, done) {
      const server = http.createServer(function (req, res) {
        send(req, req.url, { root: fixtures }).on('headers', onHeaders).pipe(res)
      })

      function onHeaders(res, path, stat) {
        res.setHeader('Cache-Control', 'no-cache')
        res.setHeader('Content-Type', 'text/x-custom')
        res.setHeader('ETag', 'W/"everything"')
        res.setHeader('X-Created', stat.ctime.toUTCString())
      }

      request(server)
        .get('/name.txt')
        .expect(200)
        .expect('Cache-Control', 'no-cache')
        .expect('Content-Type', 'text/x-custom')
        .expect('ETag', 'W/"everything"')
        .expect('X-Created', dateRegExp)
        .expect('tobi')
        .end(done)
    })
  })

  describe('when "directory" listeners are present', function () {
    it('should be called when sending directory', function (t, done) {
      const server = http.createServer(function (req, res) {
        send(req, req.url, { root: fixtures }).on('directory', onDirectory).pipe(res)
      })

      function onDirectory(res) {
        res.statusCode = 400
        res.end('No directory for you')
      }

      request(server).get('/pets').expect(400, 'No directory for you', done)
    })

    it('should be called with path', function (t, done) {
      const server = http.createServer(function (req, res) {
        send(req, req.url, { root: fixtures }).on('directory', onDirectory).pipe(res)
      })

      function onDirectory(res, dirPath) {
        res.end(path.normalize(dirPath))
      }

      request(server)
        .get('/pets')
        .expect(200, path.normalize(path.join(fixtures, 'pets')), done)
    })
  })

  describe('when no "directory" listeners are present', function () {
    it('should redirect directories to trailing slash', function (t, done) {
      request(createServer({ root: fixtures }))
        .get('/pets')
        .expect('Location', '/pets/')
        .expect(301, done)
    })

    it('should respond with an HTML redirect', function (t, done) {
      request(createServer({ root: fixtures }))
        .get('/pets')
        .expect('Location', '/pets/')
        .expect('Content-Type', /html/)
        .expect(301, />Redirecting to \/pets\/</, done)
    })

    it('should respond with default Content-Security-Policy', function (t, done) {
      request(createServer({ root: fixtures }))
        .get('/pets')
        .expect('Location', '/pets/')
        .expect('Content-Security-Policy', "default-src 'none'")
        .expect(301, done)
    })

    it('should not redirect to protocol-relative locations', function (t, done) {
      request(createServer({ root: fixtures }))
        .get('//pets')
        .expect('Location', '/pets/')
        .expect(301, done)
    })

    it('should respond with an HTML redirect', function (t, done) {
      const app = http.createServer(function (req, res) {
        send(req, req.url.replace('/snow', '/snow ☃'), { root: 'test/fixtures' }).pipe(res)
      })

      request(app)
        .get('/snow')
        .expect('Location', '/snow%20%E2%98%83/')
        .expect('Content-Type', /html/)
        .expect(301, />Redirecting to \/snow%20%E2%98%83\/</, done)
    })
  })

  describe('when no "error" listeners are present', function () {
    it('should respond to errors directly', function (t, done) {
      request(createServer({ root: fixtures }))
        .get('/foobar')
        .expect(404, />Not Found</, done)
    })

    it('should respond with default Content-Security-Policy', function (t, done) {
      request(createServer({ root: fixtures }))
        .get('/foobar')
        .expect('Content-Security-Policy', "default-src 'none'")
        .expect(404, done)
    })

    it('should remove all previously-set headers', function (t, done) {
      const server = createServer({ root: fixtures }, function (req, res) {
        res.setHeader('X-Foo', 'bar')
      })

      request(server).get('/foobar').expect(shouldNotHaveHeader('X-Foo')).expect(404, done)
    })
  })

  describe('with conditional-GET', function () {
    it('should remove Content headers with 304', function (t, done) {
      const server = createServer({ root: fixtures }, function (req, res) {
        res.setHeader('Content-Language', 'en-US')
        res.setHeader('Content-Location', 'http://localhost/name.txt')
        res.setHeader('Contents', 'foo')
      })

      request(server)
        .get('/name.txt')
        .expect(200, function (err, res) {
          if (err) return done(err)
          request(server)
            .get('/name.txt')
            .set('If-None-Match', res.headers.etag)
            .expect(shouldNotHaveHeader('Content-Language'))
            .expect(shouldNotHaveHeader('Content-Length'))
            .expect(shouldNotHaveHeader('Content-Type'))
            .expect('Content-Location', 'http://localhost/name.txt')
            .expect('Contents', 'foo')
            .expect(304, done)
        })
    })

    it('should not remove all Content-* headers', function (t, done) {
      const server = createServer({ root: fixtures }, function (req, res) {
        res.setHeader('Content-Location', 'http://localhost/name.txt')
        res.setHeader('Content-Security-Policy', "default-src 'self'")
      })

      request(server)
        .get('/name.txt')
        .expect(200, function (err, res) {
          if (err) return done(err)
          request(server)
            .get('/name.txt')
            .set('If-None-Match', res.headers.etag)
            .expect(shouldNotHaveHeader('Content-Length'))
            .expect(shouldNotHaveHeader('Content-Type'))
            .expect('Content-Location', 'http://localhost/name.txt')
            .expect('Content-Security-Policy', "default-src 'self'")
            .expect(304, done)
        })
    })

    describe('where "If-Match" is set', function () {
      it('should respond with 200 when "*"', function (t, done) {
        request(app).get('/name.txt').set('If-Match', '*').expect(200, done)
      })

      it('should respond with 412 when ETag unmatched', function (t, done) {
        request(app).get('/name.txt').set('If-Match', ' "foo",, "bar" ,').expect(412, done)
      })

      it('should respond with 200 when ETag matched', function (t, done) {
        request(app)
          .get('/name.txt')
          .expect(200, function (err, res) {
            if (err) return done(err)
            request(app)
              .get('/name.txt')
              .set('If-Match', '"foo", "bar", ' + res.headers.etag)
              .expect(200, done)
          })
      })
    })

    describe('where "If-Modified-Since" is set', function () {
      it('should respond with 304 when unmodified', function (t, done) {
        request(app)
          .get('/name.txt')
          .expect(200, function (err, res) {
            if (err) return done(err)
            request(app).get('/name.txt').set('If-Modified-Since', res.headers['last-modified']).expect(304, done)
          })
      })

      it('should respond with 200 when modified', function (t, done) {
        request(app)
          .get('/name.txt')
          .expect(200, function (err, res) {
            if (err) return done(err)
            const lmod = new Date(res.headers['last-modified'])
            const date = new Date(lmod - 60000)
            request(app).get('/name.txt').set('If-Modified-Since', date.toUTCString()).expect(200, 'tobi', done)
          })
      })
    })

    describe('where "If-None-Match" is set', function () {
      it('should respond with 304 when ETag matched', function (t, done) {
        request(app)
          .get('/name.txt')
          .expect(200, function (err, res) {
            if (err) return done(err)
            request(app).get('/name.txt').set('If-None-Match', res.headers.etag).expect(304, done)
          })
      })

      it('should respond with 200 when ETag unmatched', function (t, done) {
        request(app)
          .get('/name.txt')
          .expect(200, function (err, res) {
            if (err) return done(err)
            request(app).get('/name.txt').set('If-None-Match', '"123"').expect(200, 'tobi', done)
          })
      })
    })

    describe('where "If-Unmodified-Since" is set', function () {
      it('should respond with 200 when unmodified', function (t, done) {
        request(app)
          .get('/name.txt')
          .expect(200, function (err, res) {
            if (err) return done(err)
            request(app).get('/name.txt').set('If-Unmodified-Since', res.headers['last-modified']).expect(200, done)
          })
      })

      it('should respond with 412 when modified', function (t, done) {
        request(app)
          .get('/name.txt')
          .expect(200, function (err, res) {
            if (err) return done(err)
            const lmod = new Date(res.headers['last-modified'])
            const date = new Date(lmod - 60000).toUTCString()
            request(app).get('/name.txt').set('If-Unmodified-Since', date).expect(412, done)
          })
      })

      it('should respond with 200 when invalid date', function (t, done) {
        request(app).get('/name.txt').set('If-Unmodified-Since', 'foo').expect(200, done)
      })
    })
  })

  describe('with Range request', function () {
    it('should support byte ranges', function (t, done) {
      request(app).get('/nums.txt').set('Range', 'bytes=0-4').expect(206, '12345', done)
    })

    it('should ignore non-byte ranges', function (t, done) {
      request(app).get('/nums.txt').set('Range', 'items=0-4').expect(200, '123456789', done)
    })

    it('should be inclusive', function (t, done) {
      request(app).get('/nums.txt').set('Range', 'bytes=0-0').expect(206, '1', done)
    })

    it('should set Content-Range', function (t, done) {
      request(app).get('/nums.txt').set('Range', 'bytes=2-5').expect('Content-Range', 'bytes 2-5/9').expect(206, done)
    })

    it('should support -n', function (t, done) {
      request(app).get('/nums.txt').set('Range', 'bytes=-3').expect(206, '789', done)
    })

    it('should support n-', function (t, done) {
      request(app).get('/nums.txt').set('Range', 'bytes=3-').expect(206, '456789', done)
    })

    it('should respond with 206 "Partial Content"', function (t, done) {
      request(app).get('/nums.txt').set('Range', 'bytes=0-4').expect(206, done)
    })

    it('should set Content-Length to the # of octets transferred', function (t, done) {
      request(app).get('/nums.txt').set('Range', 'bytes=2-3').expect('Content-Length', '2').expect(206, '34', done)
    })

    describe('when last-byte-pos of the range is greater the length', function () {
      it('is taken to be equal to one less than the length', function (t, done) {
        request(app)
          .get('/nums.txt')
          .set('Range', 'bytes=2-50')
          .expect('Content-Range', 'bytes 2-8/9')
          .expect(206, done)
      })

      it('should adapt the Content-Length accordingly', function (t, done) {
        request(app).get('/nums.txt').set('Range', 'bytes=2-50').expect('Content-Length', '7').expect(206, done)
      })
    })

    describe('when the first- byte-pos of the range is greater length', function () {
      it('should respond with 416', function (t, done) {
        request(app).get('/nums.txt').set('Range', 'bytes=9-50').expect('Content-Range', 'bytes */9').expect(416, done)
      })

      it('should emit error 416 with content-range header', function (t, done) {
        const server = http.createServer(function (req, res) {
          send(req, req.url, { root: fixtures })
            .on('error', function (err) {
              res.setHeader('X-Content-Range', err.headers['Content-Range'])
              res.statusCode = err.statusCode
              res.end(err.message)
            })
            .pipe(res)
        })

        request(server)
          .get('/nums.txt')
          .set('Range', 'bytes=9-50')
          .expect('X-Content-Range', 'bytes */9')
          .expect(416, done)
      })
    })

    describe('when syntactically invalid', function () {
      it('should respond with 200 and the entire contents', function (t, done) {
        request(app).get('/nums.txt').set('Range', 'asdf').expect(200, '123456789', done)
      })
    })

    describe('when multiple ranges', function () {
      it('should respond with 200 and the entire contents', function (t, done) {
        request(app)
          .get('/nums.txt')
          .set('Range', 'bytes=1-1,3-')
          .expect(shouldNotHaveHeader('Content-Range'))
          .expect(200, '123456789', done)
      })

      it('should respond with 206 is all ranges can be combined', function (t, done) {
        request(app)
          .get('/nums.txt')
          .set('Range', 'bytes=1-2,3-5')
          .expect('Content-Range', 'bytes 1-5/9')
          .expect(206, '23456', done)
      })
    })

    describe('when if-range present', function () {
      it('should respond with parts when etag unchanged', function (t, done) {
        request(app)
          .get('/nums.txt')
          .expect(200, function (err, res) {
            if (err) return done(err)
            const etag = res.headers.etag

            request(app).get('/nums.txt').set('If-Range', etag).set('Range', 'bytes=0-0').expect(206, '1', done)
          })
      })

      it('should respond with 200 when etag changed', function (t, done) {
        request(app)
          .get('/nums.txt')
          .expect(200, function (err, res) {
            if (err) return done(err)
            const etag = res.headers.etag.replace(/"(.)/, '"0$1')

            request(app).get('/nums.txt').set('If-Range', etag).set('Range', 'bytes=0-0').expect(200, '123456789', done)
          })
      })

      it('should respond with parts when modified unchanged', function (t, done) {
        request(app)
          .get('/nums.txt')
          .expect(200, function (err, res) {
            if (err) return done(err)
            const modified = res.headers['last-modified']

            request(app).get('/nums.txt').set('If-Range', modified).set('Range', 'bytes=0-0').expect(206, '1', done)
          })
      })

      it('should respond with 200 when modified changed', function (t, done) {
        request(app)
          .get('/nums.txt')
          .expect(200, function (err, res) {
            if (err) return done(err)
            const modified = Date.parse(res.headers['last-modified']) - 20000

            request(app)
              .get('/nums.txt')
              .set('If-Range', new Date(modified).toUTCString())
              .set('Range', 'bytes=0-0')
              .expect(200, '123456789', done)
          })
      })

      it('should respond with 200 when invalid value', function (t, done) {
        request(app).get('/nums.txt').set('If-Range', 'foo').set('Range', 'bytes=0-0').expect(200, '123456789', done)
      })
    })
  })

  describe('when "options" is specified', function () {
    it('should support start/end', function (t, done) {
      request(createServer({ root: fixtures, start: 3, end: 5 }))
        .get('/nums.txt')
        .expect(200, '456', done)
    })

    it('should adjust too large end', function (t, done) {
      request(createServer({ root: fixtures, start: 3, end: 90 }))
        .get('/nums.txt')
        .expect(200, '456789', done)
    })

    it('should support start/end with Range request', function (t, done) {
      request(createServer({ root: fixtures, start: 0, end: 2 }))
        .get('/nums.txt')
        .set('Range', 'bytes=-2')
        .expect(206, '23', done)
    })

    it('should support start/end with unsatisfiable Range request', function (t, done) {
      request(createServer({ root: fixtures, start: 0, end: 2 }))
        .get('/nums.txt')
        .set('Range', 'bytes=5-9')
        .expect('Content-Range', 'bytes */3')
        .expect(416, done)
    })
  })
})

describe('send(file, options)', function () {
  describe('acceptRanges', function () {
    it('should support disabling accept-ranges', function (t, done) {
      request(createServer({ acceptRanges: false, root: fixtures }))
        .get('/nums.txt')
        .expect(shouldNotHaveHeader('Accept-Ranges'))
        .expect(200, done)
    })

    it('should ignore requested range', function (t, done) {
      request(createServer({ acceptRanges: false, root: fixtures }))
        .get('/nums.txt')
        .set('Range', 'bytes=0-2')
        .expect(shouldNotHaveHeader('Accept-Ranges'))
        .expect(shouldNotHaveHeader('Content-Range'))
        .expect(200, '123456789', done)
    })
  })

  describe('cacheControl', function () {
    it('should support disabling cache-control', function (t, done) {
      request(createServer({ cacheControl: false, root: fixtures }))
        .get('/name.txt')
        .expect(shouldNotHaveHeader('Cache-Control'))
        .expect(200, done)
    })

    it('should ignore maxAge option', function (t, done) {
      request(createServer({ cacheControl: false, maxAge: 1000, root: fixtures }))
        .get('/name.txt')
        .expect(shouldNotHaveHeader('Cache-Control'))
        .expect(200, done)
    })
  })

  describe('etag', function () {
    it('should support disabling etags', function (t, done) {
      request(createServer({ etag: false, root: fixtures }))
        .get('/name.txt')
        .expect(shouldNotHaveHeader('ETag'))
        .expect(200, done)
    })
  })

  describe('extensions', function () {
    it('should reject numbers', function (t, done) {
      request(createServer({ extensions: 42, root: fixtures }))
        .get('/pets/')
        .expect(500, /TypeError: extensions option/, done)
    })

    it('should reject true', function (t, done) {
      request(createServer({ extensions: true, root: fixtures }))
        .get('/pets/')
        .expect(500, /TypeError: extensions option/, done)
    })

    it('should be not be enabled by default', function (t, done) {
      request(createServer({ root: fixtures }))
        .get('/tobi')
        .expect(404, done)
    })

    it('should be configurable', function (t, done) {
      request(createServer({ extensions: 'txt', root: fixtures }))
        .get('/name')
        .expect(200, 'tobi', done)
    })

    it('should support disabling extensions', function (t, done) {
      request(createServer({ extensions: false, root: fixtures }))
        .get('/name')
        .expect(404, done)
    })

    it('should support fallbacks', function (t, done) {
      request(createServer({ extensions: ['htm', 'html', 'txt'], root: fixtures }))
        .get('/name')
        .expect(200, '<p>tobi</p>', done)
    })

    it('should 404 if nothing found', function (t, done) {
      request(createServer({ extensions: ['htm', 'html', 'txt'], root: fixtures }))
        .get('/bob')
        .expect(404, done)
    })

    it('should skip directories', function (t, done) {
      request(createServer({ extensions: ['file', 'dir'], root: fixtures }))
        .get('/name')
        .expect(404, done)
    })

    it('should not search if file has extension', function (t, done) {
      request(createServer({ extensions: 'html', root: fixtures }))
        .get('/thing.html')
        .expect(404, done)
    })
  })

  describe('lastModified', function () {
    it('should support disabling last-modified', function (t, done) {
      request(createServer({ lastModified: false, root: fixtures }))
        .get('/name.txt')
        .expect(shouldNotHaveHeader('Last-Modified'))
        .expect(200, done)
    })
  })

  describe('dotfiles', function () {
    it('should default to "ignore"', function (t, done) {
      request(createServer({ root: fixtures }))
        .get('/.hidden.txt')
        .expect(404, done)
    })

    it('should ignore file within dotfile directory', function (t, done) {
      request(createServer({ root: fixtures }))
        .get('/.mine/name.txt')
        .expect(404, done)
    })

    it('should reject bad value', function (t, done) {
      request(createServer({ dotfiles: 'bogus' }))
        .get('/name.txt')
        .expect(500, /dotfiles/, done)
    })

    describe('when "allow"', function (done) {
      it('should send dotfile', function (t, done) {
        request(createServer({ dotfiles: 'allow', root: fixtures }))
          .get('/.hidden.txt')
          .expect(200, 'secret', done)
      })

      it('should send within dotfile directory', function (t, done) {
        request(createServer({ dotfiles: 'allow', root: fixtures }))
          .get('/.mine/name.txt')
          .expect(200, /tobi/, done)
      })

      it('should 404 for non-existent dotfile', function (t, done) {
        request(createServer({ dotfiles: 'allow', root: fixtures }))
          .get('/.nothere')
          .expect(404, done)
      })
    })

    describe('when "deny"', function (done) {
      it('should 403 for dotfile', function (t, done) {
        request(createServer({ dotfiles: 'deny', root: fixtures }))
          .get('/.hidden.txt')
          .expect(403, done)
      })

      it('should 403 for dotfile directory', function (t, done) {
        request(createServer({ dotfiles: 'deny', root: fixtures }))
          .get('/.mine')
          .expect(403, done)
      })

      it('should 403 for dotfile directory with trailing slash', function (t, done) {
        request(createServer({ dotfiles: 'deny', root: fixtures }))
          .get('/.mine/')
          .expect(403, done)
      })

      it('should 403 for file within dotfile directory', function (t, done) {
        request(createServer({ dotfiles: 'deny', root: fixtures }))
          .get('/.mine/name.txt')
          .expect(403, done)
      })

      it('should 403 for non-existent dotfile', function (t, done) {
        request(createServer({ dotfiles: 'deny', root: fixtures }))
          .get('/.nothere')
          .expect(403, done)
      })

      it('should 403 for non-existent dotfile directory', function (t, done) {
        request(createServer({ dotfiles: 'deny', root: fixtures }))
          .get('/.what/name.txt')
          .expect(403, done)
      })

      it('should 403 for dotfile in directory', function (t, done) {
        request(createServer({ dotfiles: 'deny', root: fixtures }))
          .get('/pets/.hidden')
          .expect(403, done)
      })

      it('should 403 for dotfile in dotfile directory', function (t, done) {
        request(createServer({ dotfiles: 'deny', root: fixtures }))
          .get('/.mine/.hidden')
          .expect(403, done)
      })

      it('should send files in root dotfile directory', function (t, done) {
        request(createServer({ dotfiles: 'deny', root: path.join(fixtures, '.mine') }))
          .get('/name.txt')
          .expect(200, /tobi/, done)
      })

      it('should 403 for dotfile without root', function (t, done) {
        const server = http.createServer(function onRequest(req, res) {
          send(req, fixtures + '/.mine' + req.url, { dotfiles: 'deny' }).pipe(res)
        })

        request(server).get('/name.txt').expect(403, done)
      })
    })

    describe('when "ignore"', function (done) {
      it('should 404 for dotfile', function (t, done) {
        request(createServer({ dotfiles: 'ignore', root: fixtures }))
          .get('/.hidden.txt')
          .expect(404, done)
      })

      it('should 404 for dotfile directory', function (t, done) {
        request(createServer({ dotfiles: 'ignore', root: fixtures }))
          .get('/.mine')
          .expect(404, done)
      })

      it('should 404 for dotfile directory with trailing slash', function (t, done) {
        request(createServer({ dotfiles: 'ignore', root: fixtures }))
          .get('/.mine/')
          .expect(404, done)
      })

      it('should 404 for file within dotfile directory', function (t, done) {
        request(createServer({ dotfiles: 'ignore', root: fixtures }))
          .get('/.mine/name.txt')
          .expect(404, done)
      })

      it('should 404 for non-existent dotfile', function (t, done) {
        request(createServer({ dotfiles: 'ignore', root: fixtures }))
          .get('/.nothere')
          .expect(404, done)
      })

      it('should 404 for non-existent dotfile directory', function (t, done) {
        request(createServer({ dotfiles: 'ignore', root: fixtures }))
          .get('/.what/name.txt')
          .expect(404, done)
      })

      it('should send files in root dotfile directory', function (t, done) {
        request(createServer({ dotfiles: 'ignore', root: path.join(fixtures, '.mine') }))
          .get('/name.txt')
          .expect(200, /tobi/, done)
      })

      it('should 404 for dotfile without root', function (t, done) {
        const server = http.createServer(function onRequest(req, res) {
          send(req, fixtures + '/.mine' + req.url, { dotfiles: 'ignore' }).pipe(res)
        })

        request(server).get('/name.txt').expect(404, done)
      })
    })
  })

  describe('immutable', function () {
    it('should default to false', function (t, done) {
      request(createServer({ root: fixtures }))
        .get('/name.txt')
        .expect('Cache-Control', 'public, max-age=0', done)
    })

    it('should set immutable directive in Cache-Control', function (t, done) {
      request(createServer({ immutable: true, maxAge: '1h', root: fixtures }))
        .get('/name.txt')
        .expect('Cache-Control', 'public, max-age=3600, immutable', done)
    })
  })

  describe('maxAge', function () {
    it('should default to 0', function (t, done) {
      request(createServer({ root: fixtures }))
        .get('/name.txt')
        .expect('Cache-Control', 'public, max-age=0', done)
    })

    it('should floor to integer', function (t, done) {
      request(createServer({ maxAge: 123956, root: fixtures }))
        .get('/name.txt')
        .expect('Cache-Control', 'public, max-age=123', done)
    })

    it('should accept string', function (t, done) {
      request(createServer({ maxAge: '30d', root: fixtures }))
        .get('/name.txt')
        .expect('Cache-Control', 'public, max-age=2592000', done)
    })

    it('should max at 1 year', function (t, done) {
      request(createServer({ maxAge: '2y', root: fixtures }))
        .get('/name.txt')
        .expect('Cache-Control', 'public, max-age=31536000', done)
    })
  })

  describe('index', function () {
    it('should reject numbers', function (t, done) {
      request(createServer({ root: fixtures, index: 42 }))
        .get('/pets/')
        .expect(500, /TypeError: index option/, done)
    })

    it('should reject true', function (t, done) {
      request(createServer({ root: fixtures, index: true }))
        .get('/pets/')
        .expect(500, /TypeError: index option/, done)
    })

    it('should default to index.html', function (t, done) {
      request(createServer({ root: fixtures }))
        .get('/pets/')
        .expect(fs.readFileSync(path.join(fixtures, 'pets', 'index.html'), 'utf8'), done)
    })

    it('should be configurable', function (t, done) {
      request(createServer({ root: fixtures, index: 'tobi.html' }))
        .get('/')
        .expect(200, '<p>tobi</p>', done)
    })

    it('should support disabling', function (t, done) {
      request(createServer({ root: fixtures, index: false }))
        .get('/pets/')
        .expect(403, done)
    })

    it('should support fallbacks', function (t, done) {
      request(createServer({ root: fixtures, index: ['default.htm', 'index.html'] }))
        .get('/pets/')
        .expect(200, fs.readFileSync(path.join(fixtures, 'pets', 'index.html'), 'utf8'), done)
    })

    it('should 404 if no index file found (file)', function (t, done) {
      request(createServer({ root: fixtures, index: 'default.htm' }))
        .get('/pets/')
        .expect(404, done)
    })

    it('should 404 if no index file found (dir)', function (t, done) {
      request(createServer({ root: fixtures, index: 'pets' }))
        .get('/')
        .expect(404, done)
    })

    it('should not follow directories', function (t, done) {
      request(createServer({ root: fixtures, index: ['pets', 'name.txt'] }))
        .get('/')
        .expect(200, 'tobi', done)
    })

    it('should work without root', function (t, done) {
      const server = http.createServer(function (req, res) {
        const p = path.join(fixtures, 'pets').replace(/\\/g, '/') + '/'
        send(req, p, { index: ['index.html'] }).pipe(res)
      })

      request(server).get('/').expect(200, /tobi/, done)
    })

    it('should 404 if file path contains trailing slash (windows)', function (t, done) {
      request(createServer({ root: fixtures, index: false }))
        .get('/tobi.html/')
        .expect(404, done)
    })
  })

  describe('root', function () {
    describe('when given', function () {
      it('should join root', function (t, done) {
        request(createServer({ root: fixtures }))
          .get('/pets/../name.txt')
          .expect(200, 'tobi', done)
      })

      it('should work with trailing slash', function (t, done) {
        const app = http.createServer(function (req, res) {
          send(req, req.url, { root: fixtures + '/' }).pipe(res)
        })

        request(app).get('/name.txt').expect(200, 'tobi', done)
      })

      it('should keep two roots apart, whichever came last', async function () {
        const roots = { one: path.join(fixtures, 'pets'), two: fixtures }
        const app = http.createServer(function (req, res) {
          send(req, req.headers.file, { root: roots[req.headers.root] }).pipe(res)
        })

        for (const root of ['one', 'one', 'two', 'two', 'one', 'two']) {
          const file = root === 'one' ? '/index.html' : '/name.txt'
          const res = await request(app).get('/').set('File', file).set('Root', root).expect(200)
          assert.strictEqual(res.text, fs.readFileSync(path.join(roots[root], file), 'utf8'))
        }
      })

      it('should resolve a relative root from the working directory of each request', async function () {
        const before = process.cwd()
        const app = createServer({ root: '.' })

        try {
          process.chdir(fixtures)
          await request(app).get('/name.txt').expect(200, 'tobi')
          process.chdir(path.join(fixtures, 'pets'))
          await request(app).get('/name.txt').expect(404)
          process.chdir(fixtures)
          await request(app).get('/name.txt').expect(200, 'tobi')
        } finally {
          process.chdir(before)
        }
      })

      it('should work with empty path', function (t, done) {
        const app = http.createServer(function (req, res) {
          send(req, '', { root: fixtures }).pipe(res)
        })

        request(app)
          .get('/name.txt')
          .expect(301, /Redirecting to/, done)
      })

      //
      // NOTE: This is not a real part of the API, but
      //       over time this has become something users
      //       are doing, so this will prevent unseen
      //       regressions around this use-case.
      //
      it('should try as file with empty path', function (t, done) {
        const app = http.createServer(function (req, res) {
          send(req, '', { root: path.join(fixtures, 'name.txt') }).pipe(res)
        })

        request(app).get('/').expect(200, 'tobi', done)
      })

      it('should restrict paths to within root', function (t, done) {
        request(createServer({ root: fixtures }))
          .get('/pets/../../send.js')
          .expect(403, done)
      })

      it('should allow .. in root', function (t, done) {
        const app = http.createServer(function (req, res) {
          send(req, req.url, { root: fixtures + '/../fixtures' }).pipe(res)
        })

        request(app).get('/pets/../../send.js').expect(403, done)
      })

      it('should not allow root transversal', function (t, done) {
        request(createServer({ root: path.join(fixtures, 'name.d') }))
          .get('/../name.dir/name.txt')
          .expect(403, done)
      })

      it('should not allow root path disclosure', function (t, done) {
        request(createServer({ root: fixtures }))
          .get('/pets/../../fixtures/name.txt')
          .expect(403, done)
      })
    })

    describe('when missing', function () {
      it('should consider .. malicious', function (t, done) {
        const app = http.createServer(function (req, res) {
          send(req, fixtures + req.url).pipe(res)
        })

        request(app).get('/../send.js').expect(403, done)
      })

      it('should still serve files with dots in name', function (t, done) {
        const app = http.createServer(function (req, res) {
          send(req, fixtures + req.url).pipe(res)
        })

        request(app).get('/do..ts.txt').expect(200, '...', done)
      })
    })
  })
})

// Added in the fork, not in 1.2.1's tests: these reach the branches of
// index.js that 1.2.1's tests leave out (on Linux, or on Windows), for 100%
// coverage. Each checks 1.2.1's behaviour; test/property.js compares it.
describe("fork additions (not in send 1.2.1's tests)", function () {
  it('should send a 304 to a response made by hand, without hasHeader', function (t, done) {
    // as in tests without a server: only the functions that send 1.2.1 calls
    const headers = {}
    const res = {
      statusCode: 200,
      headers,
      setHeader(name, value) {
        headers[name.toLowerCase()] = value
      },
      getHeader: (name) => headers[name.toLowerCase()],
      removeHeader(name) {
        delete headers[name.toLowerCase()]
      },
      end(body) {
        assert.strictEqual(res.statusCode, 304)
        assert.strictEqual(body, undefined)
        assert.strictEqual(headers['content-length'], undefined)
        done()
      }
    }
    res.setHeader('Content-Length', '5')
    const req = { method: 'GET', url: '/name.txt', headers: { 'if-none-match': '*' } }
    send(req, req.url, { root: fixtures }).pipe(res)
  })

  it('should respond with the bare status when it has no message', function (t, done) {
    const server = http.createServer(function (req, res) {
      send(req, req.url, { root: fixtures })
        .on('directory', function () {
          this.error(499)
        })
        .pipe(res)
    })

    request(server)
      .get('/pets')
      .expect('Content-Type', 'text/html; charset=UTF-8')
      .expect(499, /<pre>499<\/pre>/, done)
  })

  it('should not respond with 304 when the status is not 2xx', function (t, done) {
    const server = createServer({ root: fixtures }, function (req, res) {
      res.statusCode = 500
    })

    request(server).get('/name.txt').set('If-None-Match', '*').expect(500, 'tobi', done)
  })

  it('should 404 when a path ending in a separator stats as a file', function (t, done) {
    // With index files off, a trailing separator goes straight to sendFile().
    // Linux and macOS fail "file/" with ENOTDIR before this point; Windows can
    // stat it as the file. Simulate that answer, and count that it ran.
    const file = path.join(fixtures, 'name.txt')
    const stubbed = stubStat(t, file + path.sep, function (cb) {
      fs.stat(file, cb)
    })
    const server = http.createServer(function (req, res) {
      send(req, '/name.txt/', { root: fixtures, index: false }).pipe(res)
    })

    request(server)
      .get('/')
      .expect(404, function (err) {
        if (!err) assert.strictEqual(stubbed.count, 1, 'the fs.stat stub was not used')
        done(err)
      })
  })

  // Windows reports these as ENOENT, so without a stub the other cases of
  // onStatError() only run on Linux and macOS.
  ;['ENAMETOOLONG', 'ENOTDIR'].forEach(function (code) {
    it('should 404 when stat fails with ' + code, function (t, done) {
      const file = path.join(fixtures, 'name.txt')
      const stubbed = stubStat(t, file, function (cb) {
        const err = new Error(code)
        err.code = code
        process.nextTick(cb, err)
      })
      const server = http.createServer(function (req, res) {
        send(req, '/name.txt', { root: fixtures }).pipe(res)
      })

      request(server)
        .get('/')
        .expect(404, function (err) {
          if (!err) assert.strictEqual(stubbed.count, 1, 'the fs.stat stub was not used')
          done(err)
        })
    })
  })

  it('should count listeners on an emitter without listenerCount()', function (t, done) {
    const server = http.createServer(function (req, res) {
      const stream = send(req, req.url, { root: fixtures })
      stream.listenerCount = undefined
      stream
        .on('error', function (err) {
          res.statusCode = err.status
          res.end('error ' + err.status)
        })
        .pipe(res)
    })

    request(server).get('/meow').expect(404, 'error 404', done)
  })
})

// replace fs.stat() for one path for the length of the test
function stubStat(t, target, answer) {
  const realStat = fs.stat
  const stubbed = { count: 0 }
  fs.stat = function (p, cb) {
    if (p !== target) return realStat.apply(fs, arguments)
    stubbed.count++
    fs.stat = realStat
    answer(cb)
  }
  t.after(function () {
    fs.stat = realStat
  })
  return stubbed
}

describe('headers that go wrong at the end of a response', function () {
  const trailer = (req, res) => res.setHeader('Trailer', 'X-Sum')
  const chunked = (req, res) => res.setHeader('Transfer-Encoding', 'chunked')

  // Node refuses a Trailer next to a Content-Length, in a callback of fs here
  it('should give a 500 for a HEAD request', function (t, done) {
    request(createServer({ root: fixtures }, trailer))
      .head('/name.txt')
      .expect(500, done)
  })

  it('should give a 500 for a redirect', function (t, done) {
    request(createServer({ root: fixtures }, trailer))
      .get('/pets')
      .expect(shouldNotHaveHeader('Trailer'))
      .expect(500, /Internal Server Error/, done)
  })

  it('should give a 500 for no bytes of a file', function (t, done) {
    request(createServer({ root: fixtures, start: 3, end: 2 }, trailer))
      .get('/nums.txt')
      .expect(500, /Internal Server Error/, done)
  })

  it('should leave it out of a 304', function (t, done) {
    request(createServer({ root: fixtures }, trailer))
      .get('/name.txt')
      .set('If-None-Match', '*')
      .expect(shouldNotHaveHeader('Trailer'))
      .expect(304, '', done)
  })

  // once only, as express-session does: a second try would hide the error
  it("should emit 'error' with what a replaced end() throws for a 304", function (t, done) {
    const server = http.createServer(function (req, res) {
      const { end } = res
      res.end = function () {
        res.end = end
        throw new Error('from end')
      }
      send(req, req.url, { root: fixtures })
        .on('error', function (err) {
          res.statusCode = err.status
          res.end(err.message)
        })
        .pipe(res)
    })
    request(server).get('/name.txt').set('If-None-Match', '*').expect(500, 'from end', done)
  })

  it("should emit 'error' with what Node throws", function (t, done) {
    const server = http.createServer(function (req, res) {
      trailer(req, res)
      send(req, req.url, { root: fixtures })
        .on('error', function (err) {
          res.removeHeader('Trailer')
          res.statusCode = err.status
          res.setHeader('X-Code', err.code)
          res.end()
        })
        .pipe(res)
    })
    request(server).head('/name.txt').expect('X-Code', 'ERR_HTTP_TRAILER_INVALID').expect(500, done)
  })

  // a client refuses both
  it('should have no Content-Length with a Transfer-Encoding', function (t, done) {
    request(createServer({ root: fixtures }, chunked))
      .get('/name.txt')
      .expect(shouldNotHaveHeader('Content-Length'))
      .expect(200, 'tobi', done)
  })

  it('should have no Content-Length with a Transfer-Encoding for a redirect', function (t, done) {
    request(createServer({ root: fixtures }, chunked))
      .get('/pets')
      .expect(shouldNotHaveHeader('Content-Length'))
      .expect('Location', '/pets/')
      .expect(301, done)
  })
})

function createServer(opts, fn) {
  return http.createServer(function onRequest(req, res) {
    try {
      fn && fn(req, res)
      send(req, req.url, opts).pipe(res)
    } catch (err) {
      res.statusCode = 500
      res.end(String(err))
    }
  })
}

function shouldNotHaveBody() {
  return function (res) {
    assert.ok(res.text === '' || res.text === undefined)
  }
}

function shouldNotHaveHeader(header) {
  return function (res) {
    assert.ok(!(header.toLowerCase() in res.headers), 'should not have header ' + header)
  }
}
