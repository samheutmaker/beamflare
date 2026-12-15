/**
 * AST normalizer for esbuild/wrangler bundles targeting `tsbeam` (OTP 29 BEAM).
 *
 * Performs three semantics-preserving transforms on uploaded JS bundles:
 *  1. Splits comma-joined `super(), this.x = ...` statements inside constructors
 *     so class field initializers run right after `super()` instead of overwriting `this.x`.
 *  2. Rewrites named class expressions (`var X = class Y { ... }`) to IIFE-wrapped
 *     class declarations so `Y` is lexically visible inside methods/static blocks.
 *  3. For large flat bundles (>300 top-level bindings/statements), moves top-level
 *     module bindings into a single `__bf_s` scope object and chunks top-level
 *     initialization into `(() => { ... })()` blocks so BEAM's 1024 Y-register
 *     per-function limit (`beam_load.c`) is never exceeded.
 */
import fs from "node:fs"
import ts from "typescript"

function splitComma(node, out) {
  if (ts.isBinaryExpression(node) && node.operatorToken.kind === ts.SyntaxKind.CommaToken) {
    splitComma(node.left, out)
    splitComma(node.right, out)
  } else {
    out.push(node)
  }
}

function hasSuperKeyword(node) {
  let found = false
  function walk(n) {
    if (found) return
    if (n.kind === ts.SyntaxKind.SuperKeyword) {
      found = true
      return
    }
    if (ts.isFunctionLike(n) && !ts.isArrowFunction(n)) return
    ts.forEachChild(n, walk)
  }
  walk(node)
  return found
}

function applyEdits(src, edits) {
  if (edits.length === 0) return src
  edits.sort((a, b) => b.a - a.a)
  let out = src
  for (const e of edits) {
    out = out.slice(0, e.a) + e.text + out.slice(e.b)
  }
  return out
}

function passSplitSuperComma(src, fileName) {
  const sf = ts.createSourceFile(fileName, src, ts.ScriptTarget.Latest, true, ts.ScriptKind.JS)
  const edits = []
  function visit(n) {
    if (
      ts.isExpressionStatement(n) &&
      ts.isBinaryExpression(n.expression) &&
      n.expression.operatorToken.kind === ts.SyntaxKind.CommaToken &&
      hasSuperKeyword(n.expression)
    ) {
      const parts = []
      splitComma(n.expression, parts)
      const rep = "{ " + parts.map((x) => src.slice(x.getStart(sf), x.getEnd()) + ";").join(" ") + " }"
      edits.push({ a: n.getStart(sf), b: n.getEnd(), text: rep })
      return
    }
    if (
      ts.isIfStatement(n) &&
      ts.isBinaryExpression(n.expression) &&
      n.expression.operatorToken.kind === ts.SyntaxKind.CommaToken &&
      hasSuperKeyword(n.expression)
    ) {
      const parts = []
      splitComma(n.expression, parts)
      const cond = parts.pop()
      const prefix = parts.map((x) => src.slice(x.getStart(sf), x.getEnd()) + ";").join(" ")
      const condSrc = src.slice(cond.getStart(sf), cond.getEnd())
      const thenSrc = src.slice(n.thenStatement.getStart(sf), n.thenStatement.getEnd())
      const elseSrc = n.elseStatement
        ? " else " + src.slice(n.elseStatement.getStart(sf), n.elseStatement.getEnd())
        : ""
      edits.push({ a: n.getStart(sf), b: n.getEnd(), text: `{ ${prefix} if (${condSrc}) ${thenSrc}${elseSrc} }` })
      return
    }
    if (
      ts.isReturnStatement(n) &&
      n.expression &&
      ts.isBinaryExpression(n.expression) &&
      n.expression.operatorToken.kind === ts.SyntaxKind.CommaToken &&
      hasSuperKeyword(n.expression)
    ) {
      const parts = []
      splitComma(n.expression, parts)
      const last = parts.pop()
      const prefix = parts.map((x) => src.slice(x.getStart(sf), x.getEnd()) + ";").join(" ")
      const lastSrc = src.slice(last.getStart(sf), last.getEnd())
      edits.push({ a: n.getStart(sf), b: n.getEnd(), text: `{ ${prefix} return ${lastSrc}; }` })
      return
    }
    ts.forEachChild(n, visit)
  }
  visit(sf)
  return applyEdits(src, edits)
}

function passNamedClassExpressions(src, fileName) {
  const sf = ts.createSourceFile(fileName, src, ts.ScriptTarget.Latest, true, ts.ScriptKind.JS)
  const edits = []
  function visit(n) {
    if (ts.isClassExpression(n) && n.name) {
      const name = n.name.text
      const a = n.getStart(sf)
      const b = n.getEnd()
      edits.push({ a, b, text: `(() => { ${src.slice(a, b)}; return ${name}; })()` })
      return
    }
    ts.forEachChild(n, visit)
  }
  visit(sf)
  return applyEdits(src, edits)
}

function collectBindingNames(nameNode, targetSet) {
  if (!nameNode) return
  if (ts.isIdentifier(nameNode)) {
    targetSet.add(nameNode.text)
  } else if (ts.isObjectBindingPattern(nameNode) || ts.isArrayBindingPattern(nameNode)) {
    for (const el of nameNode.elements) {
      if (ts.isBindingElement(el)) collectBindingNames(el.name, targetSet)
    }
  }
}

function collectHoistedVarsInFunction(fnNode, out) {
  function walk(n) {
    if (n !== fnNode && (ts.isFunctionLike(n) || ts.isClassLike(n))) {
      // Do not descend into nested functions for var hoisting, except class heritage/computed
      return
    }
    if (ts.isVariableDeclarationList(n) && (n.flags & (ts.NodeFlags.Let | ts.NodeFlags.Const)) === 0) {
      for (const d of n.declarations) collectBindingNames(d.name, out)
    } else if (ts.isFunctionDeclaration(n) && n.name && n !== fnNode) {
      out.add(n.name.text)
    }
    ts.forEachChild(n, walk)
  }
  if (fnNode.body) walk(fnNode.body)
}

function collectBlockLexicals(blockNode, out) {
  for (const st of blockNode.statements) {
    if (ts.isVariableStatement(st)) {
      const flags = st.declarationList.flags
      if ((flags & (ts.NodeFlags.Let | ts.NodeFlags.Const)) !== 0) {
        for (const d of st.declarationList.declarations) collectBindingNames(d.name, out)
      }
    } else if (ts.isClassDeclaration(st) && st.name) {
      out.add(st.name.text)
    } else if (ts.isFunctionDeclaration(st) && st.name) {
      out.add(st.name.text)
    }
  }
}

function isIdentifierReference(id) {
  const parent = id.parent
  if (!parent) return false
  if (ts.isPropertyAccessExpression(parent) && parent.name === id) return false
  if (ts.isPropertyAssignment(parent) && parent.name === id) return false
  if (ts.isMethodDeclaration(parent) && parent.name === id) return false
  if (ts.isGetAccessorDeclaration(parent) && parent.name === id) return false
  if (ts.isSetAccessorDeclaration(parent) && parent.name === id) return false
  if (ts.isPropertyDeclaration(parent) && parent.name === id) return false
  if (ts.isBindingElement(parent) && parent.propertyName === id) return false
  if (ts.isBindingElement(parent) && parent.name === id) return false
  if (ts.isParameter(parent) && parent.name === id) return false
  if (ts.isVariableDeclaration(parent) && parent.name === id) return false
  if (ts.isFunctionDeclaration(parent) && parent.name === id) return false
  if (ts.isFunctionExpression(parent) && parent.name === id) return false
  if (ts.isClassDeclaration(parent) && parent.name === id) return false
  if (ts.isClassExpression(parent) && parent.name === id) return false
  if (ts.isImportClause(parent) || ts.isImportSpecifier(parent) || ts.isNamespaceImport(parent)) return false
  if (ts.isExportSpecifier(parent)) return false
  if (ts.isLabeledStatement(parent) && parent.label === id) return false
  if ((ts.isBreakStatement(parent) || ts.isContinueStatement(parent)) && parent.label === id) return false
  if (ts.isMetaProperty(parent)) return false
  return true
}

function hasTopLevelAwait(node) {
  let found = false
  function walk(n) {
    if (found) return
    if (ts.isAwaitExpression(n)) {
      found = true
      return
    }
    if (ts.isFunctionLike(n)) return
    ts.forEachChild(n, walk)
  }
  walk(node)
  return found
}

function passSplitLargeModule(src, fileName) {
  const sf = ts.createSourceFile(fileName, src, ts.ScriptTarget.Latest, true, ts.ScriptKind.JS)
  // Only rewrite when the module is large enough to risk BEAM's 1024 Y-register limit
  let topDeclCount = 0
  for (const st of sf.statements) {
    if (ts.isVariableStatement(st)) topDeclCount += st.declarationList.declarations.length
    else if (ts.isFunctionDeclaration(st) || ts.isClassDeclaration(st)) topDeclCount++
  }
  if (topDeclCount < 300 && sf.statements.length < 350) return src

  // Collect names that must stay real top-level lexical bindings (imports + exported declarations)
  const keepLocal = new Set()
  for (const st of sf.statements) {
    if (ts.isImportDeclaration(st)) {
      const clause = st.importClause
      if (clause?.name) keepLocal.add(clause.name.text)
      if (clause?.namedBindings) {
        if (ts.isNamespaceImport(clause.namedBindings)) {
          keepLocal.add(clause.namedBindings.name.text)
        } else if (ts.isNamedImports(clause.namedBindings)) {
          for (const el of clause.namedBindings.elements) keepLocal.add(el.name.text)
        }
      }
    } else if (ts.isExportAssignment(st)) {
      // keep default expr
    } else if (
      (ts.isVariableStatement(st) || ts.isFunctionDeclaration(st) || ts.isClassDeclaration(st)) &&
      st.modifiers?.some((m) => m.kind === ts.SyntaxKind.ExportKeyword)
    ) {
      if (ts.isVariableStatement(st)) {
        for (const d of st.declarationList.declarations) collectBindingNames(d.name, keepLocal)
      } else if (st.name) {
        keepLocal.add(st.name.text)
      }
    }
  }

  // Collect all simple top-level var/let/const/function/class names eligible for `__bf_s`
  const boxedNames = new Set()
  const topStmts = sf.statements
  for (const st of topStmts) {
    if (ts.isVariableStatement(st)) {
      if (st.modifiers?.some((m) => m.kind === ts.SyntaxKind.ExportKeyword)) continue
      for (const d of st.declarationList.declarations) {
        if (ts.isIdentifier(d.name) && !keepLocal.has(d.name.text)) {
          boxedNames.add(d.name.text)
        } else {
          // destructured top-level binding: keep local
          collectBindingNames(d.name, keepLocal)
        }
      }
    } else if ((ts.isFunctionDeclaration(st) || ts.isClassDeclaration(st)) && st.name) {
      if (st.modifiers?.some((m) => m.kind === ts.SyntaxKind.ExportKeyword)) continue
      if (!keepLocal.has(st.name.text)) boxedNames.add(st.name.text)
    }
  }
  for (const k of keepLocal) boxedNames.delete(k)

  // Rewrite every non-shadowed reference to a boxedName across the entire AST
  const refEdits = []
  const scopeStack = []
  const isShadowed = (name) => {
    for (let i = scopeStack.length - 1; i >= 0; i--) {
      if (scopeStack[i].has(name)) return true
    }
    return false
  }

  function walkRefs(n) {
    if (ts.isFunctionLike(n)) {
      // Computed method/accessor names (e.g. `get [sym]()`) evaluate in the OUTER scope!
      if (n.name && ts.isComputedPropertyName(n.name)) {
        walkRefs(n.name)
      }
      const local = new Set()
      if ((ts.isFunctionExpression(n) || ts.isFunctionDeclaration(n)) && n.name) {
        // Function expression name is visible inside its own body
        if (ts.isFunctionExpression(n)) local.add(n.name.text)
      }
      for (const p of n.parameters) collectBindingNames(p.name, local)
      collectHoistedVarsInFunction(n, local)
      scopeStack.push(local)
      // Walk parameter defaults (including nested BindingElement initializers / computed keys) and body
      const walkBindingPattern = (pat) => {
        if (!pat) return
        if (ts.isObjectBindingPattern(pat) || ts.isArrayBindingPattern(pat)) {
          for (const el of pat.elements) {
            if (ts.isBindingElement(el)) {
              if (el.propertyName && ts.isComputedPropertyName(el.propertyName)) {
                walkRefs(el.propertyName)
              }
              walkBindingPattern(el.name)
              if (el.initializer) walkRefs(el.initializer)
            }
          }
        }
      }
      for (const p of n.parameters) {
        walkBindingPattern(p.name)
        if (p.initializer) walkRefs(p.initializer)
      }
      if (n.body) walkRefs(n.body)
      scopeStack.pop()
      return
    }
    if (ts.isBlock(n)) {
      const local = new Set()
      collectBlockLexicals(n, local)
      scopeStack.push(local)
      ts.forEachChild(n, walkRefs)
      scopeStack.pop()
      return
    }
    if (ts.isCatchClause(n)) {
      const local = new Set()
      if (n.variableDeclaration) collectBindingNames(n.variableDeclaration.name, local)
      scopeStack.push(local)
      ts.forEachChild(n, walkRefs)
      scopeStack.pop()
      return
    }
    if (ts.isForStatement(n) || ts.isForInStatement(n) || ts.isForOfStatement(n)) {
      const local = new Set()
      const init = n.initializer
      if (init && ts.isVariableDeclarationList(init) && (init.flags & (ts.NodeFlags.Let | ts.NodeFlags.Const)) !== 0) {
        for (const d of init.declarations) collectBindingNames(d.name, local)
      }
      scopeStack.push(local)
      ts.forEachChild(n, walkRefs)
      scopeStack.pop()
      return
    }
    if (ts.isClassExpression(n) && n.name) {
      const local = new Set([n.name.text])
      scopeStack.push(local)
      ts.forEachChild(n, walkRefs)
      scopeStack.pop()
      return
    }
    if (ts.isShorthandPropertyAssignment(n)) {
      const name = n.name.text
      if (boxedNames.has(name) && !isShadowed(name)) {
        const a = n.name.getStart(sf)
        const b = n.name.getEnd()
        refEdits.push({ a, b, text: `${name}: __bf_s.${name}` })
      }
      if (n.objectAssignmentInitializer) walkRefs(n.objectAssignmentInitializer)
      return
    }
    if (ts.isIdentifier(n)) {
      const name = n.text
      if (boxedNames.has(name) && !isShadowed(name) && isIdentifierReference(n)) {
        refEdits.push({ a: n.getStart(sf), b: n.getEnd(), text: `__bf_s.${name}` })
      }
      return
    }
    ts.forEachChild(n, walkRefs)
  }

  for (const st of topStmts) {
    if (ts.isImportDeclaration(st) || ts.isExportDeclaration(st)) continue
    walkRefs(st)
  }

  // Build rewritten statement texts by applying refEdits scoped to each top-level statement
  refEdits.sort((a, b) => a.a - b.a)
  let editIdx = 0
  function sliceRewritten(start, end) {
    const localEdits = []
    while (editIdx < refEdits.length && refEdits[editIdx].a < start) editIdx++
    let j = editIdx
    while (j < refEdits.length && refEdits[j].a < end) {
      if (refEdits[j].b <= end) {
        localEdits.push({ a: refEdits[j].a - start, b: refEdits[j].b - start, text: refEdits[j].text })
      }
      j++
    }
    return applyEdits(src.slice(start, end), localEdits)
  }

  const importLines = []
  const hoistedFns = []
  const bodySegments = [] // Array of { kind: "chunkable", code } | { kind: "toplevel", code }
  const exportLines = []
  let exportCounter = 0

  for (const st of topStmts) {
    const stStart = st.getStart(sf)
    const stEnd = st.getEnd()
    if (ts.isImportDeclaration(st)) {
      importLines.push(src.slice(stStart, stEnd))
      continue
    }
    if (ts.isExportDeclaration(st)) {
      if (st.exportClause && ts.isNamedExports(st.exportClause) && !st.moduleSpecifier) {
        const specs = []
        for (const el of st.exportClause.elements) {
          const localName = (el.propertyName ?? el.name).text
          const exportName = el.name.text
          if (boxedNames.has(localName)) {
            const tmp = `__bf_exp_${exportCounter++}`
            exportLines.push(`const ${tmp} = __bf_s.${localName};`)
            specs.push(`${tmp} as ${exportName}`)
          } else {
            specs.push(el.propertyName ? `${el.propertyName.text} as ${exportName}` : exportName)
          }
        }
        exportLines.push(`export { ${specs.join(", ")} };`)
      } else {
        exportLines.push(src.slice(stStart, stEnd))
      }
      continue
    }
    if (ts.isExportAssignment(st)) {
      exportLines.push(sliceRewritten(stStart, stEnd))
      continue
    }
    if (ts.isFunctionDeclaration(st) && st.name && boxedNames.has(st.name.text)) {
      const fnName = st.name.text
      const fnText = sliceRewritten(stStart, stEnd)
      // Hoist function declarations before body chunks (JS hoisting semantics)
      hoistedFns.push(`__bf_s.${fnName} = (${fnText});`)
      continue
    }
    if (ts.isClassDeclaration(st) && st.name && boxedNames.has(st.name.text)) {
      const clsName = st.name.text
      const clsText = sliceRewritten(stStart, stEnd)
      bodySegments.push({ kind: "chunkable", code: `__bf_s.${clsName} = (() => { ${clsText}; return ${clsName}; })();` })
      continue
    }
    if (ts.isVariableStatement(st) && !st.modifiers?.some((m) => m.kind === ts.SyntaxKind.ExportKeyword)) {
      const allSimpleBoxed = st.declarationList.declarations.every(
        (d) => ts.isIdentifier(d.name) && boxedNames.has(d.name.text)
      )
      if (allSimpleBoxed) {
        const assigns = []
        for (const d of st.declarationList.declarations) {
          const varName = d.name.text
          if (d.initializer) {
            const initText = sliceRewritten(d.initializer.getStart(sf), d.initializer.getEnd())
            assigns.push(`__bf_s.${varName} = (${initText});`)
          }
        }
        if (assigns.length > 0) {
          bodySegments.push({
            kind: hasTopLevelAwait(st) ? "toplevel" : "chunkable",
            code: assigns.join("\n")
          })
        }
        continue
      }
      // Keep destructured/exported variable declarations at top-level module scope
      bodySegments.push({ kind: "toplevel", code: sliceRewritten(stStart, stEnd) })
      continue
    }
    if (ts.isVariableStatement(st) || ts.isFunctionDeclaration(st) || ts.isClassDeclaration(st)) {
      bodySegments.push({ kind: "toplevel", code: sliceRewritten(stStart, stEnd) })
      continue
    }
    // Any other statement (expression, if, try, etc.) — keep at top-level if it uses top-level await
    bodySegments.push({
      kind: hasTopLevelAwait(st) ? "toplevel" : "chunkable",
      code: sliceRewritten(stStart, stEnd)
    })
  }

  // Group hoisted functions and consecutive chunkable statements into small IIFE chunks (60 stmts each)
  // so every BEAM function stays well under the 1024 Y-register limit!
  const CHUNK_SIZE = 60
  const wrapChunks = (items) => {
    const out = []
    for (let i = 0; i < items.length; i += CHUNK_SIZE) {
      out.push(`(() => {\n${items.slice(i, i + CHUNK_SIZE).join("\n")}\n})();`)
    }
    return out
  }

  const emittedBody = []
  let pending = []
  const flushPending = () => {
    if (pending.length === 0) return
    emittedBody.push(...wrapChunks(pending))
    pending = []
  }
  for (const seg of bodySegments) {
    if (seg.kind === "toplevel") {
      flushPending()
      emittedBody.push(seg.code)
    } else {
      pending.push(seg.code)
    }
  }
  flushPending()

  return [
    ...importLines,
    `const __bf_s = Object.create(null);`,
    ...wrapChunks(hoistedFns),
    ...emittedBody,
    ...exportLines
  ].join("\n")
}

function passChunkLargeArrayLiterals(src, fileName) {
  const sf = ts.createSourceFile(fileName, src, ts.ScriptTarget.Latest, true, ts.ScriptKind.JS)
  const edits = []
  function visit(n) {
    if (
      ts.isArrayLiteralExpression(n) &&
      n.elements.length > 250 &&
      n.elements.every((el) => !ts.isSpreadElement(el) && !ts.isOmittedExpression(el))
    ) {
      const a = n.getStart(sf)
      const b = n.getEnd()
      const parts = []
      for (let i = 0; i < n.elements.length; i += 150) {
        const slice = n.elements.slice(i, i + 150).map((el) => src.slice(el.getStart(sf), el.getEnd()))
        parts.push(`(() => [${slice.join(",")}])()`)
      }
      edits.push({ a, b, text: `([].concat(${parts.join(",")}))` })
      return
    }
    ts.forEachChild(n, visit)
  }
  visit(sf)
  return applyEdits(src, edits)
}

function passNamedFunctionExpressions(src, fileName) {
  const sf = ts.createSourceFile(fileName, src, ts.ScriptTarget.Latest, true, ts.ScriptKind.JS)
  const edits = []
  function referencesName(body, name) {
    let found = false
    function walk(n) {
      if (found) return
      if (ts.isIdentifier(n) && n.text === name && isIdentifierReference(n)) {
        found = true
        return
      }
      ts.forEachChild(n, walk)
    }
    if (body) walk(body)
    return found
  }
  function visit(n) {
    if (ts.isFunctionExpression(n) && n.name && referencesName(n.body, n.name.text)) {
      const name = n.name.text
      const a = n.getStart(sf)
      const b = n.getEnd()
      edits.push({ a, b, text: `(() => { ${src.slice(a, b)}; return ${name}; })()` })
      return
    }
    ts.forEachChild(n, visit)
  }
  visit(sf)
  return applyEdits(src, edits)
}

function passStaticSelfRefToThis(src, fileName) {
  const sf = ts.createSourceFile(fileName, src, ts.ScriptTarget.Latest, true, ts.ScriptKind.JS)
  const edits = []
  function replaceInStatic(node, className) {
    function walk(n) {
      // Do not replace inside nested non-arrow functions/classes where `this` is rebound
      if (
        (ts.isFunctionLike(n) && !ts.isArrowFunction(n)) ||
        ts.isClassLike(n)
      ) {
        return
      }
      if (ts.isIdentifier(n) && n.text === className && isIdentifierReference(n)) {
        edits.push({ a: n.getStart(sf), b: n.getEnd(), text: "this" })
        return
      }
      ts.forEachChild(n, walk)
    }
    walk(node)
  }
  function visit(n) {
    if (ts.isClassLike(n) && n.name) {
      const clsName = n.name.text
      for (const member of n.members) {
        if (
          ts.isPropertyDeclaration(member) &&
          member.initializer &&
          member.modifiers?.some((m) => m.kind === ts.SyntaxKind.StaticKeyword)
        ) {
          replaceInStatic(member.initializer, clsName)
        } else if (ts.isClassStaticBlockDeclaration(member)) {
          replaceInStatic(member.body, clsName)
        }
      }
    }
    ts.forEachChild(n, visit)
  }
  visit(sf)
  return applyEdits(src, edits)
}

/**
 * Preserves `fn.toString()` source code for functions whose identifier has `.toString()`
 * invoked in the bundle (e.g. `seroval` / TanStack Start serializing deferred-promise
 * & stream helpers into `<script>` tags, since `sunbeam` returns `"function () { [native code] }"`).
 */
function passPreserveFunctionToString(src, fileName) {
  const sf = ts.createSourceFile(fileName, src, ts.ScriptTarget.Latest, true, ts.ScriptKind.JS)
  const toStringTargets = new Set()
  const inlineEdits = []
  function unwrapParens(expr) {
    let cur = expr
    while (ts.isParenthesizedExpression(cur)) cur = cur.expression
    return cur
  }
  function findCalls(n) {
    if (
      ts.isCallExpression(n) &&
      n.arguments.length === 0 &&
      ts.isPropertyAccessExpression(n.expression) &&
      n.expression.name.text === "toString"
    ) {
      const recv = unwrapParens(n.expression.expression)
      if (ts.isIdentifier(recv)) {
        toStringTargets.add(recv.text)
      } else if (ts.isArrowFunction(recv) || ts.isFunctionExpression(recv)) {
        const fnSrc = src.slice(recv.getStart(sf), recv.getEnd())
        inlineEdits.push({ a: n.getStart(sf), b: n.getEnd(), text: JSON.stringify(fnSrc) })
        return
      }
    }
    ts.forEachChild(n, findCalls)
  }
  findCalls(sf)
  if (toStringTargets.size === 0 && inlineEdits.length === 0) return src

  const edits = [...inlineEdits]
  function visitDecls(n) {
    if (
      ts.isVariableDeclaration(n) &&
      ts.isIdentifier(n.name) &&
      toStringTargets.has(n.name.text) &&
      n.initializer &&
      (ts.isArrowFunction(n.initializer) || ts.isFunctionExpression(n.initializer))
    ) {
      const a = n.initializer.getStart(sf)
      const b = n.initializer.getEnd()
      const fnSrc = src.slice(a, b)
      edits.push({
        a,
        b,
        text: `Object.defineProperty((${fnSrc}), "toString", { configurable: true, value: () => ${JSON.stringify(fnSrc)} })`
      })
      return
    }
    if (ts.isFunctionDeclaration(n) && n.name && toStringTargets.has(n.name.text)) {
      const a = n.getStart(sf)
      const b = n.getEnd()
      const fnSrc = src.slice(a, b)
      edits.push({
        a,
        b,
        text: `${fnSrc}\nObject.defineProperty(${n.name.text}, "toString", { configurable: true, value: () => ${JSON.stringify(fnSrc)} });`
      })
      return
    }
    ts.forEachChild(n, visitDecls)
  }
  visitDecls(sf)
  return applyEdits(src, edits)
}

/**
 * In JS non-unicode RegExps, `[\s-_]` treats `-` after a shorthand escape (`\s`, `\d`, `\w`, etc.)
 * as a literal hyphen, whereas Erlang's PCRE2 rejects it as an invalid range. Escape `\-` inside
 * character classes of non-`u`/`v` regex literals so libraries like `lucide-react` work cleanly.
 */
function sanitizeRegexPatternForPcre(pattern) {
  let out = ""
  let inClass = false
  for (let i = 0; i < pattern.length; i++) {
    const ch = pattern[i]
    if (ch === "\\" && i + 1 < pattern.length) {
      const next = pattern[i + 1]
      out += ch + next
      i++
      if (inClass && "dDsSwW".includes(next) && pattern[i + 1] === "-" && pattern[i + 2] && pattern[i + 2] !== "]") {
        out += "\\-"
        i++
      }
      continue
    }
    if (ch === "[" && !inClass) inClass = true
    else if (ch === "]" && inClass) inClass = false
    out += ch
  }
  return out
}

function passNormalizeRegexCharClasses(src, fileName) {
  if (!/\\[dDsSwW]-/.test(src)) return src
  const sf = ts.createSourceFile(fileName, src, ts.ScriptTarget.Latest, true, ts.ScriptKind.JS)
  const edits = []
  function visit(n) {
    if (ts.isRegularExpressionLiteral(n)) {
      const raw = n.getText(sf)
      const lastSlash = raw.lastIndexOf("/")
      if (lastSlash > 0) {
        const body = raw.slice(1, lastSlash)
        const flags = raw.slice(lastSlash + 1)
        if (!flags.includes("u") && !flags.includes("v")) {
          const fixed = sanitizeRegexPatternForPcre(body)
          if (fixed !== body) {
            edits.push({ a: n.getStart(sf), b: n.getEnd(), text: `/${fixed}/${flags}` })
          }
        }
      }
    }
    ts.forEachChild(n, visit)
  }
  visit(sf)
  return applyEdits(src, edits)
}

export function normalizeBundleSource(src, fileName = "index.js") {
  let out = passPreserveFunctionToString(src, fileName)
  out = passSplitLargeModule(out, fileName)
  return out
}

// CLI mode: `node normalizeBundle.mjs <fileOrDir> [moreFilesOrDirs...]`
if (process.argv[1] && process.argv[1].endsWith("normalizeBundle.mjs") && process.argv[2]) {
  const normalizeFile = (p) => {
    const src = fs.readFileSync(p, "utf8")
    const out = normalizeBundleSource(src, p)
    if (out !== src) fs.writeFileSync(p, out, "utf8")
  }
  const walk = (target) => {
    const st = fs.statSync(target)
    if (st.isDirectory()) {
      for (const ent of fs.readdirSync(target, { withFileTypes: true })) {
        const full = `${target}/${ent.name}`
        if (ent.isDirectory()) walk(full)
        else if (ent.isFile() && /\.(?:m?js|cjs)$/.test(ent.name) && !ent.name.startsWith("__bf_")) {
          normalizeFile(full)
        }
      }
    } else if (st.isFile()) {
      normalizeFile(target)
    }
  }
  for (const arg of process.argv.slice(2)) {
    walk(arg)
  }
}
