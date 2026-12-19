// Fails when a package manifest in the composed tree declares a license other than Apache-2.0.
// Generators fill in "Unlicense" or the API description when nothing tells them otherwise.
const fs = require('fs')
const path = require('path')

const skipped = new Set(['node_modules', '.git', 'vendor', 'target', 'dist'])
const patterns = [
    [/^\s*license\s*=\s*"([^"]+)"/m, ['Cargo.toml', 'pyproject.toml']],
    [/"license"\s*:\s*"([^"]+)"/, ['package.json', 'composer.json']],
    [/\.license\s*=\s*"([^"]+)"/, ['traderspost.gemspec']],
    [/<PackageLicenseExpression>([^<]+)</, ['TradersPost.csproj']],
]

function files(dir) {
    return fs
        .readdirSync(dir, { withFileTypes: true })
        .filter(entry => !skipped.has(entry.name))
        .flatMap(entry => {
            const file = path.join(dir, entry.name)
            return entry.isDirectory() ? files(file) : [file]
        })
}

function wrongLicense(file) {
    const name = path.basename(file)
    const pattern = patterns.find(([, names]) => names.includes(name))
    const found = pattern
        ? fs.readFileSync(file, 'utf8').match(pattern[0])
        : null
    return found && found[1] !== 'Apache-2.0' ? found[1] : null
}

const problems = files(process.argv[2] ?? '.')
    .map(file => [file, wrongLicense(file)])
    .filter(([, license]) => license !== null)

for (const [file, license] of problems)
    console.error(`${file}: license is ${license}, expected Apache-2.0`)
if (problems.length > 0) process.exit(1)
console.log('licenses are Apache-2.0')
