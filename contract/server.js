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
            send(response, 200, {}, 'application/json')
            return
        }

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

        if (headers.authorization !== 'Bearer ' + fixtures.token) {
            send(
                response,
                fixtures.unauthorized.status,
                fixtures.unauthorized.body,
                'application/problem+json',
            )
            return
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
