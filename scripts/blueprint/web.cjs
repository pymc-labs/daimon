// Prints the files, classes, functions and links of web/src as JSON. Reads the source with the
// TypeScript compiler; never loads or runs the app. scan.py runs it through npx.
const fs = require('fs')
const path = require('path')
const searchPaths = process.env.PATH.split(path.delimiter)
const ts = require(require.resolve('typescript', { paths: searchPaths }))

process.chdir(process.argv[2])
const nodes = new Map()
const links = new Set()
const owners = new Map()
const files = fs
  .readdirSync('web/src', { recursive: true })
  .map((file) => 'web/src/' + file.split(path.sep).join('/'))
  .filter((file) => /\.tsx?$/.test(file) && !/(\/test\/|\.(test|spec|d)\.tsx?$)/.test(file))
  .sort()
const program = ts.createProgram(files, {
  target: ts.ScriptTarget.Latest,
  noLib: true,
  noEmit: true,
  jsx: ts.JsxEmit.ReactJSX,
  module: ts.ModuleKind.ESNext,
  moduleResolution: ts.ModuleResolutionKind.Bundler,
  paths: { '@/*': ['./web/src/*'] },
})
const checker = program.getTypeChecker()
const digest = (text) =>
  require('crypto').createHash('sha1').update(text).digest('hex').slice(0, 10)
const plain = (comment) => comment.replace(/^\s*(\/\*+|\/\/|\*+\/?)|\*+\/\s*$/gm, '').trim()

function leadingComment(source) {
  const [first] = ts.getLeadingCommentRanges(source.text, 0) || []
  if (!first) return ''
  if (first.kind === ts.SyntaxKind.MultiLineCommentTrivia)
    return plain(source.text.slice(first.pos, first.end))
  // Consecutive // lines are one comment.
  return plain(source.text.slice(first.pos).match(/^(\/\/.*\r?\n?)+/)[0])
}

// Numbered within their owner, so an edit above them does not rename them.
const callbacks = new Map()
function nextCallback(owner) {
  callbacks.set(owner, (callbacks.get(owner) || 0) + 1)
  return 'callback ' + callbacks.get(owner)
}

for (const file of files) {
  const source = program.getSourceFile(file)
  const written = [0] // nonblank lines above each line
  for (const line of source.text.split(/\r\n|[\n\r\u2028\u2029]/))
    written.push(written.at(-1) + Number(!!line.trim()))
  nodes.set(file, {
    id: file,
    parent: path.dirname(file),
    name: path.basename(file),
    kind: 'file',
    line: 1,
    doc: leadingComment(source),
    loc: written.at(-1),
    hash: digest(source.text),
    planned: !source.statements.length && /^\s*Concept:/m.test(leadingComment(source)),
  })
  const visit = (node, owner) => {
    if ((ts.isFunctionLike(node) && node.body) || ts.isClassLike(node)) {
      const line = source.getLineAndCharacterOfPosition(node.getStart()).line + 1
      const end = source.getLineAndCharacterOfPosition(node.end - 1).line + 1
      const name =
        node.name?.getText() ||
        node.parent.name?.getText() ||
        (ts.isConstructorDeclaration(node) ? 'constructor' : nextCallback(owner))
      let id = owner + (owner === file ? '::' : '.') + name
      while (nodes.has(id)) id += "'"
      nodes.set(id, {
        id,
        parent: owner,
        name,
        kind: ts.isClassLike(node) ? 'class' : 'function',
        line,
        doc: ts
          .getJSDocCommentsAndTags(node)
          .map((doc) => (typeof doc.comment === 'string' ? doc.comment : ''))
          .join(' '),
        loc: written[end] - written[line - 1],
        hash: digest(node.getText()),
      })
      owners.set(node, id)
      if (ts.isVariableDeclaration(node.parent)) owners.set(node.parent, id)
      owner = id
    }
    ts.forEachChild(node, (child) => visit(child, owner))
  }
  visit(source, file)
}

for (const file of files) {
  const visit = (node, owner) => {
    owner = owners.get(node) || owner
    const isUse =
      ts.isIdentifier(node) && node !== node.parent.name && !ts.isImportSpecifier(node.parent)
    if (isUse || (ts.isStringLiteral(node) && ts.isImportDeclaration(node.parent))) {
      let symbol = checker.getSymbolAtLocation(node)
      if (symbol?.flags & ts.SymbolFlags.Alias) symbol = checker.getAliasedSymbol(symbol)
      const declaration = symbol?.declarations?.[0]
      const target = owners.get(declaration) || declaration?.getSourceFile()?.fileName
      if (nodes.has(target) && target !== owner && target !== file)
        links.add(JSON.stringify([owner, target]))
    }
    ts.forEachChild(node, (child) => visit(child, owner))
  }
  visit(program.getSourceFile(file), file)
}
const list = [...links].map((link) => JSON.parse(link))
process.stdout.write(JSON.stringify({ nodes: [...nodes.values()], links: list }))
