'use strict'
// A mock of the TradersPost API for the contract tests of every SDK: it answers the examples of the API description
// (fixtures.json, kept equal to the description by a test in the main repository) and records what it was sent, so a test
// can check what the SDK put on the wire. No dependencies: `node contract/server.js [port]`.
const http = require('node:http')
const fs = require('node:fs')
const path = require('node:path')

const fixtures = JSON.parse(
    fs.readFileSync(path.join(__dirname, 'fixtures.json'), 'utf8'),
)
const requests = []
// How many times an id of the flaky kind was asked since the last /__reset.
const flaky = new Map()

// A path carrying one of these ids (last group of a UUID) is answered with a problem, so a test can check the SDK's errors and
// retries with any operation that takes an id: 00000000-0000-0000-0000-000000000404 is a 404 (also 401, 402, 403, 409, 422, 429
// with Retry-After: 1, 500, 502, 503 with Retry-After: 0), and 00000000-0000-0000-0000-00000000f503 is a 503 the first time (and a 429 for
// f429) and the normal answer after that, to test a retry.
function scenario(pathname) {
    const fixed = pathname.match(/-0{9}(\d{3})(?:\/|$)/i)
    if (fixed !== null) return { status: Number(fixed[1]), once: false }
    const once = pathname.match(/-0{8}f(\d{3})(?:\/|$)/i)
    if (once !== null) return { status: Number(once[1]), once: true }
    return null
}

function problem(status, pathname) {
    const titles = {
        401: 'Unauthorized',
        402: 'Payment Required',
        403: 'Forbidden',
        404: 'Not Found',
        409: 'Conflict',
        422: 'Unprocessable Content',
        429: 'Too Many Requests',
        500: 'Internal Server Error',
        502: 'Bad Gateway',
        503: 'Service Unavailable',
    }
    const body = {
        type: 'about:blank',
        title: titles[status] || 'Error',
        status,
        code: (titles[status] || 'error').toLowerCase().replace(/ /g, '_'),
        detail: 'The mock answers ' + status + ' for ' + pathname + '.',
        docs_url:
            'https://docs.traderspost.io/docs/developer-resources/public-api-errors',
        request_id: 'req-' + status,
    }
    if (status === 422)
        body.errors = [
            {
                field: 'quantity',
                message: 'Must be a decimal sent as a string.',
            },
        ]
    return body
}

function route(method, pathname, query) {
    for (const key of Object.keys(fixtures.operations)) {
        const [m, target] = key.split(' ')
        const [template, queryString = ''] = target.split('?')
        const pattern = new RegExp(
            '^' + template.replace(/\{[^}]+\}/g, '[^/]+') + '$',
        )
        const wanted = new URLSearchParams(queryString)
        const matchesQuery = [...wanted].every(
            ([name, value]) => query.get(name) === value,
        )
        if (
            m === method &&
            pattern.test(pathname) &&
            matchesQuery &&
            (queryString !== '' || !hasQueryVariant(m, template, query))
        ) {
            return fixtures.operations[key]
        }
    }
    return null
}

// An operation with a variant for a query (`?dry_run=true`) answers its plain fixture only when the query is not that variant's.
function hasQueryVariant(method, template, query) {
    return Object.keys(fixtures.operations).some(key => {
        const [m, target] = key.split(' ')
        const [t, queryString = ''] = target.split('?')
        return (
            m === method &&
            t === template &&
            queryString !== '' &&
            [...new URLSearchParams(queryString)].every(
                ([name, value]) => query.get(name) === value,
            )
        )
    })
}

function send(response, status, body, type) {
    const payload = JSON.stringify(body)
    response.writeHead(status, {
        'Content-Type': type,
        'Content-Length': Buffer.byteLength(payload),
    })
    response.end(payload)
}

// Remembers the request for /__requests and returns its headers, lower-cased.
function record(request, url, raw) {
    const headers = {}
    for (const [name, value] of Object.entries(request.headers))
        headers[name.toLowerCase()] = value
    requests.push({
        method: request.method,
        path: url.pathname,
        query: Object.fromEntries(url.searchParams),
        headers,
        body: raw,
    })
    return headers
}

// Like the API: a body, when there is one, is a JSON object. The JSON text `null` is what a client that serializes an unset body sends.
function bodyIsNotAnObject(method, raw) {
    if (raw === '' || !['POST', 'PUT', 'PATCH'].includes(method)) return false
    try {
        const parsed = JSON.parse(raw)
        return (
            parsed === null ||
            typeof parsed !== 'object' ||
            Array.isArray(parsed)
        )
    } catch (error) {
        return true
    }
}

const server = http.createServer((request, response) => {
    const url = new URL(request.url, 'http://localhost')
    let raw = ''
    request.on('data', chunk => {
        raw += chunk
    })
    request.on('end', () => {
        if (url.pathname === '/__requests') {
            send(response, 200, requests, 'application/json')
            return
        }
        if (url.pathname === '/__reset') {
            requests.length = 0
            flaky.clear()
            send(response, 200, {}, 'application/json')
            return
        }

        const headers = record(request, url, raw)

        if (headers.authorization !== 'Bearer ' + fixtures.token) {
            send(
                response,
                fixtures.unauthorized.status,
                fixtures.unauthorized.body,
                'application/problem+json',
            )
            return
        }
        if (bodyIsNotAnObject(request.method, raw)) {
            send(
                response,
                400,
                {
                    type: 'about:blank',
                    title: 'Bad request',
                    status: 400,
                    code: 'invalid_json',
                    detail: 'The body must be a JSON object.',
                },
                'application/problem+json',
            )
            return
        }
        const wanted = scenario(url.pathname)
        if (wanted !== null) {
            const seen = (flaky.get(url.pathname) || 0) + 1
            flaky.set(url.pathname, seen)
            if (!wanted.once || seen === 1) {
                const extra =
                    wanted.status === 429
                        ? { 'Retry-After': '1' }
                        : wanted.status === 503
                          ? { 'Retry-After': '0' }
                          : {}
                const payload = JSON.stringify(
                    problem(wanted.status, url.pathname),
                )
                response.writeHead(wanted.status, {
                    'Content-Type': 'application/problem+json',
                    'Content-Length': Buffer.byteLength(payload),
                    'X-Request-Id': 'req-' + wanted.status,
                    ...extra,
                })
                response.end(payload)
                return
            }
        }
        const found = route(request.method, url.pathname, url.searchParams)
        if (found === null) {
            send(
                response,
                404,
                {
                    type: 'about:blank',
                    title: 'Not Found',
                    status: 404,
                    code: 'not_found',
                },
                'application/problem+json',
            )
            return
        }
        send(response, found.status, found.body, 'application/json')
    })
})

const port = Number(process.argv[2] || process.env.PORT || 8089)
server.listen(port, '127.0.0.1', () => console.log('listening ' + port))
