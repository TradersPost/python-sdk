'use strict'
// Fails unless the first fenced code block of the README's "Quick start" section is exactly the example file, so the snippet a reader
// copies is code that CI compiles. Usage: node contract/check-readme.js README.md examples/quickstart.rb ruby
const fs = require('node:fs')

const [readmePath, examplePath, language] = process.argv.slice(2)
if (!readmePath || !examplePath || !language) {
    console.error(
        'usage: check-readme.js <README.md> <example file> <fence language>',
    )
    process.exit(2)
}

const readme = fs.readFileSync(readmePath, 'utf8').replace(/\r\n/g, '\n')
const start = readme.indexOf('\n## Quick start')
if (start === -1) {
    console.error(readmePath + ' has no "## Quick start" section')
    process.exit(1)
}
const rest = readme.slice(start + 1)
const end = rest.indexOf('\n## ', 3)
const section = end === -1 ? rest : rest.slice(0, end)
const match = new RegExp('```' + language + '\\n([\\s\\S]*?)```').exec(section)
if (!match) {
    console.error(
        'the Quick start section of ' +
            readmePath +
            ' has no ```' +
            language +
            ' block',
    )
    process.exit(1)
}

const normalize = text => text.replace(/\r\n/g, '\n').trim()
if (normalize(match[1]) !== normalize(fs.readFileSync(examplePath, 'utf8'))) {
    console.error(
        'the Quick start snippet of ' +
            readmePath +
            ' differs from ' +
            examplePath +
            ': they must be the same code',
    )
    process.exit(1)
}
console.log('README quick start equals ' + examplePath)
