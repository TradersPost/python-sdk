// Fails when a package manifest in the composed tree declares a license other than Apache-2.0.
// Generators fill in "Unlicense" or the API description when nothing tells them otherwise.
const fs = require('fs')
const path = require('path')

const root = process.argv[2] ?? '.'
const patterns = [
    [/^\s*license\s*=\s*"([^"]+)"/m, ['Cargo.toml', 'pyproject.toml']],
    [/"license"\s*:\s*"([^"]+)"/, ['package.json', 'composer.json']],
    [/\.license\s*=\s*"([^"]+)"/, ['traderspost.gemspec']],
    [/<PackageLicenseExpression>([^<]+)</, ['TradersPost.csproj']],
]
let bad = 0
const walk = dir => {
    for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
        if (
            ['node_modules', '.git', 'vendor', 'target', 'dist'].includes(
                entry.name,
            )
        )
            continue
        const file = path.join(dir, entry.name)
        if (entry.isDirectory()) walk(file)
        else
            for (const [re, names] of patterns) {
                if (!names.includes(entry.name)) continue
                const m = fs.readFileSync(file, 'utf8').match(re)
                if (m && m[1] !== 'Apache-2.0') {
                    console.error(
                        `${file}: license is ${m[1]}, expected Apache-2.0`,
                    )
                    bad++
                }
            }
    }
}
walk(root)
if (bad) process.exit(1)
console.log('licenses are Apache-2.0')
