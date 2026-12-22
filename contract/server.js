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
// f429) and the normal answer after that, to test a retry. 00000000-0000-0000-0000-00000000a409 is a 409 idempotency_in_progress of a
// call still running (Retry-After: 1), ...00b409 the same code of a key kept by a call that may have been applied (no Retry-After).
function scenario(pathname) {
    const pending = pathname.match(/-0{8}([ab])409(?:\/|$)/i)
    if (pending !== null) {
        return {
            status: 409,
            once: false,
            code: 'idempotency_in_progress',
            retryAfter: pending[1].toLowerCase() === 'a' ? '1' : null,
        }
    }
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

// The OAuth endpoints of the API (RFC 6749, 7591, 8414, 9728), answered without a bearer token, like the real ones. What a test can rely on:
//   client ids   `contract-public` (no secret), `contract-confidential` (secret `contract-secret`, `client_secret_post` or HTTP Basic),
//                `contract-limited` (every token request is a 429 with Retry-After: 1)
//   codes        `contract-code` is good, `contract-used-code` is an `invalid_grant`
//   refresh      `contract-refresh` is good and answers a new refresh token (`contract-refresh-2`), `contract-revoked` is an `invalid_grant`
//   resource     only `https://api.traderspost.io` (with or without the slash), else `invalid_target`
//   others       any other client id is a public client (a secret sent for it is an `invalid_client`)
// As strict as src/OAuth (TokenEndpoint, TokenService, RegistrationEndpoint, RedirectUriPolicy): a missing code, refresh token, redirect_uri
// or code_verifier is an `invalid_request`; a code_verifier that is not 43 to 128 unreserved characters (RFC 7636) is an `invalid_grant`.
// The mock cannot know the challenge, so a test reads the authorization request it built and the token request from /__requests and
// compares S256(verifier) with the challenge.
const OAUTH_RESOURCE = 'https://api.traderspost.io'
const OAUTH_SCOPES = [
    'read:account',
    'read:trading',
    'write:config',
    'write:trading:paper',
    'write:trading:live',
    'stream:market',
    'stream:trading',
]

// What the contract grant carries: a refresh may ask for less, never for more.
const OAUTH_GRANT = ['read:account', 'read:trading']

// Every answer of these endpoints is one no cache may keep, as the real ones (EndpointResponse::noStore).
const NO_STORE = { 'Cache-Control': 'no-store', 'Pragma': 'no-cache' }

function oauthSend(response, status, body, extra) {
    const payload = JSON.stringify(body)
    response.writeHead(status, {
        'Content-Type': 'application/json',
        'Content-Length': Buffer.byteLength(payload),
        ...NO_STORE,
        ...(extra || {}),
    })
    response.end(payload)
}

function oauthError(response, status, error, description, extra) {
    oauthSend(
        response,
        status,
        { error, error_description: description },
        extra,
    )
}

// PHP's urldecode: `+` is a space, a `%` not followed by two hex digits stays as it is (never an error).
function urldecode(text) {
    const bytes = Buffer.from(text, 'utf8')
    const out = []
    for (let i = 0; i < bytes.length; i++) {
        const byte = bytes[i]
        const hex = bytes.toString('latin1', i + 1, i + 3)
        if (byte === 0x2b) out.push(0x20)
        else if (byte === 0x25 && /^[0-9A-Fa-f]{2}$/.test(hex)) {
            out.push(parseInt(hex, 16))
            i += 2
        } else out.push(byte)
    }
    return Buffer.from(out).toString('utf8')
}

class OAuthRefusal extends Error {
    constructor(status, error, description, extra) {
        super(description)
        this.status = status
        this.error = error
        this.extra = extra || {}
    }
}

// What TokenEndpoint::withBasicCredentials does: the credentials of an HTTP Basic header become form fields.
function withBasicCredentials(form, authorization) {
    const encoded = authorization.replace(/^\s*Basic\s*/i, '')
    const bad = () =>
        new OAuthRefusal(
            401,
            'invalid_client',
            'The OAuth client credentials are not valid.',
        )
    if (!/^[A-Za-z0-9+/]*={0,2}$/.test(encoded)) throw bad()
    const decoded = Buffer.from(encoded, 'base64').toString('utf8')
    const colon = decoded.indexOf(':')
    if (colon === -1) throw bad()
    const id = urldecode(decoded.slice(0, colon))
    const secret = urldecode(decoded.slice(colon + 1))
    if (
        form.has('client_secret') ||
        (form.has('client_id') && form.get('client_id') !== id)
    ) {
        throw new OAuthRefusal(
            400,
            'invalid_request',
            'Send the client credentials one way only.',
        )
    }
    if (id === '') throw bad()
    form.set('client_id', id)
    if (secret !== '') form.set('client_secret', secret)
}

function required(form, name) {
    const value = form.get(name)
    if (value === null || value === '') {
        throw new OAuthRefusal(
            400,
            'invalid_request',
            'A required token parameter is missing.',
        )
    }
    return value
}

function optional(form, name) {
    const value = form.get(name)
    return value === null || value === '' ? null : value
}

// OAuthConfiguration::acceptsResource: the API address with or without the trailing slash.
function acceptsResource(resource) {
    const canonical = value =>
        /^[A-Za-z][A-Za-z0-9+.-]*:\/\/[^/?#]+$/.test(value)
            ? value + '/'
            : value
    return canonical(resource) === canonical(OAUTH_RESOURCE)
}

function oauthMetadata(origin) {
    return {
        issuer: origin,
        authorization_endpoint: origin + '/oauth/authorize',
        token_endpoint: origin + '/oauth/token',
        registration_endpoint: origin + '/oauth/register',
        scopes_supported: OAUTH_SCOPES,
        response_types_supported: ['code'],
        grant_types_supported: ['authorization_code', 'refresh_token'],
        code_challenge_methods_supported: ['S256'],
        token_endpoint_auth_methods_supported: [
            'none',
            'client_secret_post',
            'client_secret_basic',
        ],
        authorization_response_iss_parameter_supported: true,
        client_id_metadata_document_supported: true,
    }
}

const MAX_REDIRECT_URIS = 20
const MAX_CLIENT_NAME = 100
const MAX_REDIRECT_LENGTH = 2048
const BROWSER_SCHEMES = [
    'javascript',
    'vbscript',
    'data',
    'blob',
    'file',
    'filesystem',
    'about',
    'ftp',
    'ws',
    'wss',
]

const SCHEME_AND_HOST = 'Each redirect URI must have a scheme and host.'
const FRAGMENT = 'A redirect URI must not contain a fragment.'

// The user information, host and port of what follows `//` (parse_url is approximated on the authority part).
function authorityOf(beforeFragment) {
    const afterSlashes = beforeFragment.slice(2)
    const end = afterSlashes.search(/[/?]/)
    const authority = end === -1 ? afterSlashes : afterSlashes.slice(0, end)
    const at = authority.lastIndexOf('@')
    const hostPort = at === -1 ? authority : authority.slice(at + 1)
    return {
        hasUserInfo: at !== -1,
        host: hostPort.replace(/:\d*$/, ''),
    }
}

// A redirect URI that names a host: https, or http on a loopback host, or an application scheme.
function hostedProblem(scheme, authority, hasFragment) {
    if (authority.hasUserInfo) {
        return 'A redirect URI must not contain user information.'
    }
    if (hasFragment) return FRAGMENT
    if (scheme === 'http' && !isLoopback(authority.host)) {
        return 'A redirect URI may use http only for loopback hosts.'
    }
    if (BROWSER_SCHEMES.includes(scheme)) {
        return 'A redirect URI must use https, loopback http, or an application scheme.'
    }
    return null
}

// No host: only a private-use scheme (a reverse domain name) with a path may go without one.
function hostlessProblem(scheme, rest, hasFragment, beforeFragment) {
    if (
        ['http', 'https'].includes(scheme) ||
        BROWSER_SCHEMES.includes(scheme) ||
        !scheme.includes('.') ||
        rest.startsWith('//')
    ) {
        return SCHEME_AND_HOST
    }
    if (hasFragment) return FRAGMENT
    return beforeFragment.replace(/\?.*$/s, '') === '' ? SCHEME_AND_HOST : null
}

// RedirectUriPolicy::problem: https, loopback http, or a private-use scheme with a dot and a path; null when usable.
function redirectProblem(uri) {
    if (uri.length > MAX_REDIRECT_LENGTH) {
        return 'A redirect URI must not exceed 2048 characters.'
    }
    const match = /^([A-Za-z][A-Za-z0-9+.-]*):(.*)$/s.exec(uri)
    if (match === null) return SCHEME_AND_HOST
    const scheme = match[1].toLowerCase()
    const rest = match[2]
    const hashAt = rest.indexOf('#')
    const hasFragment = hashAt !== -1
    const beforeFragment = hasFragment ? rest.slice(0, hashAt) : rest
    if (rest.startsWith('//')) {
        const authority = authorityOf(beforeFragment)
        if (authority.host !== '') {
            return hostedProblem(scheme, authority, hasFragment)
        }
    }
    return hostlessProblem(scheme, rest, hasFragment, beforeFragment)
}

function isLoopback(host) {
    return ['localhost', '127.0.0.1', '::1'].includes(
        host.replace(/^\[|\]$/g, '').toLowerCase(),
    )
}

const INVALID_METADATA = 'invalid_client_metadata'

// The redirect URIs of a registration: [error code, description], or null when usable.
function redirectListProblem(uris) {
    if (!Array.isArray(uris) || uris.length < 1) {
        return ['invalid_redirect_uri', 'The redirect URI list is not valid.']
    }
    if (uris.length > MAX_REDIRECT_URIS) {
        return ['invalid_redirect_uri', 'The redirect URI list is too large.']
    }
    for (const uri of uris) {
        const problem =
            typeof uri !== 'string' || uri === ''
                ? 'A redirect URI is not valid.'
                : redirectProblem(uri)
        if (problem !== null) return ['invalid_redirect_uri', problem]
    }
    return null
}

function isGivenAndNot(value, valid) {
    return value !== undefined && value !== null && !valid(value)
}

// The metadata of a registration other than its redirect URIs: [error code, description], or null when usable.
function metadataProblem(body) {
    const validName = name =>
        typeof name === 'string' &&
        name !== '' &&
        Buffer.byteLength(name) <= MAX_CLIENT_NAME
    if (isGivenAndNot(body.client_name, validName)) {
        return [INVALID_METADATA, 'The client name is not valid.']
    }
    const method = body.token_endpoint_auth_method ?? 'none'
    if (!['none', 'client_secret_post'].includes(method)) {
        return [
            INVALID_METADATA,
            'The client authentication method is not supported.',
        ]
    }
    for (const [field, wanted] of [
        ['grant_types', 'authorization_code'],
        ['response_types', 'code'],
    ]) {
        const supportsFlow = values =>
            Array.isArray(values) && values.includes(wanted)
        if (isGivenAndNot(body[field], supportsFlow)) {
            return [
                INVALID_METADATA,
                'The client metadata does not support the OAuth code flow.',
            ]
        }
    }
    return null
}

// The registration body as an object, or the [error code, description] that refuses the request.
function registrationBody(request, raw) {
    if (!(request.headers['content-type'] || '').includes('application/json')) {
        return {
            problem: [INVALID_METADATA, 'Registration requires a JSON body.'],
        }
    }
    let body
    try {
        body = JSON.parse(raw)
    } catch (error) {
        return {
            problem: [
                INVALID_METADATA,
                'The registration body is not valid JSON.',
            ],
        }
    }
    if (body === null || typeof body !== 'object') {
        return {
            problem: [
                INVALID_METADATA,
                'The registration body must be a JSON object.',
            ],
        }
    }
    // A JSON list is an array to PHP too, and has no redirect_uris.
    return { body: Array.isArray(body) ? {} : body }
}

function oauthRegister(request, response, raw) {
    const parsed = registrationBody(request, raw)
    const body = parsed.body
    const problem =
        parsed.problem ??
        redirectListProblem(body.redirect_uris) ??
        metadataProblem(body)
    if (problem !== null && problem !== undefined) {
        oauthError(response, 400, problem[0], problem[1])
        return
    }
    const method = body.token_endpoint_auth_method ?? 'none'
    const registered = {
        client_id:
            method === 'none' ? 'contract-public' : 'contract-confidential',
        client_id_issued_at: 1768000000,
        client_name: body.client_name || 'Application',
        redirect_uris: [...new Set(body.redirect_uris)],
        grant_types: ['authorization_code', 'refresh_token'],
        response_types: ['code'],
        token_endpoint_auth_method: method,
    }
    if (method !== 'none') {
        registered.client_secret = 'contract-secret'
        registered.client_secret_expires_at = 0
    }
    oauthSend(response, 201, registered)
}

// The client of a token request is refused (thrown), or may go on. `contract-confidential` has a secret, every other id is a public
// client (the real server knows its registered clients; the mock cannot, and a metadata-document client id is a URL).
function authenticateClient(form) {
    const id = form.get('client_id')
    const secret = optional(form, 'client_secret')
    if (id === 'contract-confidential') {
        if (secret !== 'contract-secret') {
            throw new OAuthRefusal(
                401,
                'invalid_client',
                'The OAuth client is not valid.',
            )
        }
    } else if (secret !== null) {
        throw new OAuthRefusal(
            401,
            'invalid_client',
            'The OAuth client is not valid.',
        )
    }
}

function oauthCodeGrant(response, form) {
    required(form, 'code')
    required(form, 'redirect_uri')
    const verifier = required(form, 'code_verifier')
    authenticateClient(form)
    if (form.get('code') !== 'contract-code') {
        throw new OAuthRefusal(
            400,
            'invalid_grant',
            'The authorization code is not valid.',
        )
    }
    if (!/^[A-Za-z0-9\-._~]{43,128}$/.test(verifier)) {
        throw new OAuthRefusal(
            400,
            'invalid_grant',
            'The PKCE verifier is not valid.',
        )
    }
    oauthSend(response, 200, {
        access_token: 'contract-access-1',
        token_type: 'Bearer',
        expires_in: 3600,
        refresh_token: 'contract-refresh',
        scope: 'read:account read:trading',
    })
}

// Refresh tokens that rotate, as the server's do: `contract-rot-<chain>.<n>` is good once, answers `contract-rot-<chain>.<n+1>`, and
// using an old one again revokes the whole chain. Every test names its own <chain>, so none shares state with another.
const rotations = new Map()

// Looks at a rotating token: null for any other token; else whether it is good, and `spend()` to use it up (an old one revokes the chain).
function oauthRotation(token) {
    const match = /^contract-rot-([A-Za-z0-9_-]+)\.(\d+)$/.exec(token || '')
    if (match === null) return null
    const chain = rotations.get(match[1]) || { current: 0, revoked: false }
    rotations.set(match[1], chain)
    const generation = Number(match[2])
    if (chain.revoked) return { valid: false, spend() {} }
    if (generation > chain.current) return { valid: false, spend() {} }
    if (generation < chain.current) {
        return {
            valid: false,
            spend() {
                chain.revoked = true
            },
        }
    }
    return {
        valid: true,
        spend() {
            chain.current += 1
            return 'contract-rot-' + match[1] + '.' + chain.current
        },
    }
}

function oauthRefreshGrant(response, form) {
    const token = required(form, 'refresh_token')
    authenticateClient(form)
    const notValid = new OAuthRefusal(
        400,
        'invalid_grant',
        'The refresh token is not valid.',
    )
    const rotation = oauthRotation(token)
    if (rotation !== null && !rotation.valid) {
        rotation.spend()
        throw notValid
    }
    if (rotation === null && token !== 'contract-refresh') throw notValid
    // Said before the old token is spent: a scope the grant never had is a request to fix, not a reason to lose the refresh token.
    const scope = optional(form, 'scope')
    const wanted =
        scope === null ? [] : scope.split(/\s+/).filter(s => s !== '')
    if (wanted.some(s => !OAUTH_GRANT.includes(s))) {
        throw new OAuthRefusal(
            400,
            'invalid_scope',
            'The scope is not one the grant has.',
        )
    }
    oauthSend(response, 200, {
        access_token: 'contract-access-2',
        token_type: 'Bearer',
        expires_in: 3600,
        refresh_token:
            rotation === null ? 'contract-refresh-2' : rotation.spend(),
        scope: wanted.length > 0 ? wanted.join(' ') : OAUTH_GRANT.join(' '),
    })
}

function oauthToken(request, response, raw, headers) {
    let basic = false
    try {
        if (
            !(request.headers['content-type'] || '').startsWith(
                'application/x-www-form-urlencoded',
            )
        ) {
            throw new OAuthRefusal(
                400,
                'invalid_request',
                'The body must be a form.',
            )
        }
        const form = new URLSearchParams(raw)
        const authorization = headers.authorization || ''
        basic = /^\s*Basic(\s|$)/i.test(authorization)
        if (basic) withBasicCredentials(form, authorization)
        const grant = required(form, 'grant_type')
        const clientId = required(form, 'client_id')
        if (clientId === 'contract-limited') {
            throw new OAuthRefusal(
                429,
                'temporarily_unavailable',
                'Too many token requests. Try again later.',
                { 'Retry-After': '1' },
            )
        }
        if (!['authorization_code', 'refresh_token'].includes(grant)) {
            throw new OAuthRefusal(
                400,
                'unsupported_grant_type',
                'The grant type is not supported.',
            )
        }
        const resource = optional(form, 'resource')
        if (resource !== null && !acceptsResource(resource)) {
            throw new OAuthRefusal(
                400,
                'invalid_target',
                'The resource is not valid.',
            )
        }
        if (grant === 'authorization_code') oauthCodeGrant(response, form)
        else oauthRefreshGrant(response, form)
    } catch (refusal) {
        if (!(refusal instanceof OAuthRefusal)) throw refusal
        oauthError(
            response,
            refusal.status,
            refusal.error,
            refusal.message,
            refusal.error === 'invalid_client' && basic
                ? {
                      ...refusal.extra,
                      'WWW-Authenticate':
                          'Basic realm="oauth", charset="UTF-8"',
                  }
                : refusal.extra,
        )
    }
}

// Answers the OAuth endpoints; false for any other path.
function oauth(request, response, url, raw, headers) {
    const origin = 'http://' + request.headers.host
    const post = request.method === 'POST'
    if (url.pathname === '/.well-known/oauth-authorization-server') {
        send(response, 200, oauthMetadata(origin), 'application/json')
    } else if (url.pathname === '/.well-known/oauth-protected-resource') {
        send(
            response,
            200,
            {
                resource: OAUTH_RESOURCE + '/',
                authorization_servers: [origin],
                scopes_supported: OAUTH_SCOPES,
                bearer_methods_supported: ['header'],
            },
            'application/json',
        )
    } else if (url.pathname === '/oauth/register' && post) {
        oauthRegister(request, response, raw)
    } else if (url.pathname === '/oauth/token' && post) {
        oauthToken(request, response, raw, headers)
    } else {
        return false
    }
    return true
}

// The mock's own endpoints; false for any other path.
function control(url, response) {
    if (url.pathname === '/__requests') {
        send(response, 200, requests, 'application/json')
        return true
    }
    if (url.pathname === '/__reset') {
        requests.length = 0
        flaky.clear()
        rotations.clear()
        send(response, 200, {}, 'application/json')
        return true
    }
    return false
}

const server = http.createServer((request, response) => {
    let raw = ''
    request.on('data', chunk => {
        raw += chunk
    })
    request.on('end', () => {
        try {
            handle(
                request,
                response,
                new URL(request.url, 'http://localhost'),
                raw,
            )
        } catch (error) {
            // Never crash: an answer the mock could not build is a 500 for that one request.
            console.error(error)
            if (!response.headersSent) {
                send(
                    response,
                    500,
                    { error: 'server_error' },
                    'application/json',
                )
            } else response.end()
        }
    })
})

// The failure a path asks for, written to the response; false when the request goes on to its route.
function failedOnPurpose(url, response) {
    const wanted = scenario(url.pathname)
    if (wanted === null) return false

    const seen = (flaky.get(url.pathname) || 0) + 1
    flaky.set(url.pathname, seen)
    if (wanted.once && seen !== 1) return false

    const after = wanted.retryAfter ?? { 429: '1', 503: '0' }[wanted.status]
    const extra = after === undefined ? {} : { 'Retry-After': after }
    const body = problem(wanted.status, url.pathname)
    if (wanted.code !== undefined) body.code = wanted.code
    const payload = JSON.stringify(body)
    response.writeHead(wanted.status, {
        'Content-Type': 'application/problem+json',
        'Content-Length': Buffer.byteLength(payload),
        'X-Request-Id': 'req-' + wanted.status,
        ...extra,
    })
    response.end(payload)
    return true
}

function handle(request, response, url, raw) {
    {
        if (control(url, response)) return

        const headers = record(request, url, raw)

        if (oauth(request, response, url, raw, headers)) return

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
        if (failedOnPurpose(url, response)) return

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
    }
}

const port = Number(process.argv[2] || process.env.PORT || 8089)
server.listen(port, '127.0.0.1', () => console.log('listening ' + port))
