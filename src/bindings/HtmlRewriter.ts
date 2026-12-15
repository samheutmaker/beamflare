// ===========================================================================
// Cloudflare Workers `HTMLRewriter`
//
// Fast, streaming, spec-compliant HTMLRewriter implementation for Beamflare:
//   - Pre-compiled CSS selector engine (tag, *, #id, .class, all attribute
//     operators with i/s flags, compound, comma lists, descendant & child
//     combinators, :first-child, :nth-child(An+B), :not(...), :root)
//   - Incremental streaming tokenizer handling arbitrary chunk boundaries
//   - HTML5 void elements, raw-text elements (<script>, <style>, <textarea>,
//     <title>), SVG/MathML namespaces & self-closing tags, comments, DOCTYPE
//   - Full element, endTag, comment, text (with lastInTextNode), and document
//     (doctype, comments, text, end) handlers — both zero-await sync fast path
//     and seamless async Promise handler support
//   - Buffered single-string fast path (hits C-NIF sendWebResponse!) +
//     progressive chunk-by-chunk ReadableStream path
// ===========================================================================

export interface ContentOptions {
  readonly html?: boolean
}

export interface HtmlRewriterElement {
  tagName: string
  readonly attributes: IterableIterator<[string, string]>
  readonly removed: boolean
  readonly namespaceURI: string
  getAttribute(name: string): string | null
  hasAttribute(name: string): boolean
  setAttribute(name: string, value: string): this
  removeAttribute(name: string): this
  before(content: string, contentOptions?: ContentOptions): this
  after(content: string, contentOptions?: ContentOptions): this
  prepend(content: string, contentOptions?: ContentOptions): this
  append(content: string, contentOptions?: ContentOptions): this
  replace(content: string, contentOptions?: ContentOptions): this
  setInnerContent(content: string, contentOptions?: ContentOptions): this
  remove(): this
  removeAndKeepContent(): this
  onEndTag(handler: (endTag: HtmlRewriterEndTag) => void | Promise<void>): void
}

export interface HtmlRewriterEndTag {
  name: string
  readonly removed: boolean
  before(content: string, contentOptions?: ContentOptions): this
  after(content: string, contentOptions?: ContentOptions): this
  remove(): this
}

export interface HtmlRewriterComment {
  text: string
  readonly removed: boolean
  before(content: string, contentOptions?: ContentOptions): this
  after(content: string, contentOptions?: ContentOptions): this
  replace(content: string, contentOptions?: ContentOptions): this
  remove(): this
}

export interface HtmlRewriterText {
  readonly text: string
  readonly lastInTextNode: boolean
  readonly removed: boolean
  before(content: string, contentOptions?: ContentOptions): this
  after(content: string, contentOptions?: ContentOptions): this
  replace(content: string, contentOptions?: ContentOptions): this
  remove(): this
}

export interface HtmlRewriterDoctype {
  readonly name: string | null
  readonly publicId: string | null
  readonly systemId: string | null
}

export interface HtmlRewriterDocumentEnd {
  append(content: string, contentOptions?: ContentOptions): this
}

export interface ElementHandler {
  element?(element: HtmlRewriterElement): void | Promise<void>
  comments?(comment: HtmlRewriterComment): void | Promise<void>
  text?(text: HtmlRewriterText): void | Promise<void>
}

export interface DocumentHandler {
  doctype?(doctype: HtmlRewriterDoctype): void | Promise<void>
  comments?(comment: HtmlRewriterComment): void | Promise<void>
  text?(text: HtmlRewriterText): void | Promise<void>
  end?(end: HtmlRewriterDocumentEnd): void | Promise<void>
}

// ===========================================================================
// Constants & Helpers
// ===========================================================================

const NS_HTML = "http://www.w3.org/1999/xhtml"
const NS_SVG = "http://www.w3.org/2000/svg"
const NS_MATHML = "http://www.w3.org/1998/Math/MathML"

const VOID_ELEMENTS = new Set([
  "area",
  "base",
  "br",
  "col",
  "embed",
  "hr",
  "img",
  "input",
  "link",
  "meta",
  "param",
  "source",
  "track",
  "wbr"
])

const RAW_TEXT_ELEMENTS = new Set(["script", "style", "textarea", "title"])

const NULL_BODY_STATUSES = new Set([101, 204, 205, 304])

const ESCAPE_HTML_RE = /[&<>"']/

const escapeHtml = (input: string): string => {
  if (!ESCAPE_HTML_RE.test(input)) return input
  let out = ""
  let last = 0
  const len = input.length
  for (let i = 0; i < len; i++) {
    const ch = input.charCodeAt(i)
    let rep: string
    if (ch === 38) rep = "&amp;"
    else if (ch === 60) rep = "&lt;"
    else if (ch === 62) rep = "&gt;"
    else if (ch === 34) rep = "&quot;"
    else if (ch === 39) rep = "&#39;"
    else continue
    if (i > last) out += input.slice(last, i)
    out += rep
    last = i + 1
  }
  return last < len ? out + input.slice(last) : out
}

const escapeAttrValue = (input: string): string => {
  if (input.indexOf('"') === -1) return input
  return input.replace(/"/g, "&quot;")
}

const formatContent = (content: string, options?: ContentOptions): string => {
  const s = String(content)
  return options && options.html === true ? s : escapeHtml(s)
}

const isThenable = (v: unknown): v is Promise<void> =>
  v !== null && (typeof v === "object" || typeof v === "function") && typeof (v as any).then === "function"

const isAsciiAlpha = (c: number): boolean => (c >= 65 && c <= 90) || (c >= 97 && c <= 122)

const isWhitespace = (c: number): boolean => c === 32 || c === 9 || c === 10 || c === 13 || c === 12

const isTagNameChar = (c: number): boolean =>
  (c >= 65 && c <= 90) || (c >= 97 && c <= 122) || (c >= 48 && c <= 57) || c === 45 || c === 58 || c === 95

const findTagCloseGt = (buf: string, from: number): number => {
  let gt = buf.indexOf(">", from)
  if (gt === -1) return -1
  let pos = from
  while (pos < gt) {
    const dq = buf.indexOf('"', pos)
    const sq = buf.indexOf("'", pos)
    let qPos: number
    let qChar: string
    if (dq !== -1 && dq < gt && (sq === -1 || dq < sq)) {
      qPos = dq
      qChar = '"'
    } else if (sq !== -1 && sq < gt) {
      qPos = sq
      qChar = "'"
    } else {
      return gt
    }
    const closeQ = buf.indexOf(qChar, qPos + 1)
    if (closeQ === -1) return -1
    pos = closeQ + 1
    if (pos > gt) {
      gt = buf.indexOf(">", pos)
      if (gt === -1) return -1
    }
  }
  return gt
}

// ===========================================================================
// Pre-compiled CSS Selector Engine
// ===========================================================================

type AttrOp = "exists" | "=" | "~=" | "|=" | "^=" | "$=" | "*="

interface AttrMatcher {
  readonly name: string
  readonly op: AttrOp
  readonly value: string
  readonly valueLower: string
  readonly caseInsensitive: boolean
}

interface NthFormula {
  readonly a: number
  readonly b: number
}

interface SimpleSelector {
  readonly tag: string | null
  readonly ids: ReadonlyArray<string> | null
  readonly classes: ReadonlyArray<string> | null
  readonly attrs: ReadonlyArray<AttrMatcher> | null
  readonly firstChild: boolean
  readonly nthChildren: ReadonlyArray<NthFormula> | null
  readonly isRoot: boolean
  readonly nots: ReadonlyArray<ReadonlyArray<SimpleSelector>> | null
  readonly needsAttrs: boolean
}

type Combinator = " " | ">"

interface ComplexSelector {
  readonly parts: ReadonlyArray<SimpleSelector>
  readonly combinators: ReadonlyArray<Combinator>
  readonly subjectTag: string | null
  readonly hasCombinators: boolean
}

interface CompiledRule {
  readonly selector: ComplexSelector
  readonly handler: ElementHandler
  readonly order: number
}

const parseNthFormula = (raw: string): NthFormula => {
  const s = raw.trim().toLowerCase().replace(/\s+/g, "")
  if (s === "odd") return { a: 2, b: 1 }
  if (s === "even") return { a: 2, b: 0 }
  if (/^[+-]?\d+$/.test(s)) {
    return { a: 0, b: parseInt(s, 10) }
  }
  const m = s.match(/^([+-]?\d*)n([+-]\d+)?$/)
  if (!m) {
    throw new TypeError(`Invalid :nth-child() expression: '${raw}'`)
  }
  const aStr = m[1]
  const a = aStr === "" || aStr === "+" ? 1 : aStr === "-" ? -1 : parseInt(aStr, 10)
  const b = m[2] ? parseInt(m[2], 10) : 0
  return { a, b }
}

const matchesNth = (index: number, f: NthFormula): boolean => {
  if (f.a === 0) return index === f.b
  const diff = index - f.b
  return diff % f.a === 0 && diff / f.a >= 0
}

class SelectorParser {
  private pos = 0
  private readonly len: number

  constructor(private readonly src: string) {
    this.len = src.length
  }

  private skipWs(): void {
    while (this.pos < this.len && isWhitespace(this.src.charCodeAt(this.pos))) {
      this.pos++
    }
  }

  private readIdent(): string {
    const start = this.pos
    let out = ""
    while (this.pos < this.len) {
      const ch = this.src.charCodeAt(this.pos)
      if (ch === 92 && this.pos + 1 < this.len) {
        if (this.pos > start) out += this.src.slice(start, this.pos)
        out += this.src[this.pos + 1]
        this.pos += 2
        // Continue reading with `out` accumulation
        while (this.pos < this.len) {
          const c2 = this.src.charCodeAt(this.pos)
          if (c2 === 92 && this.pos + 1 < this.len) {
            out += this.src[this.pos + 1]
            this.pos += 2
          } else if (
            (c2 >= 65 && c2 <= 90) ||
            (c2 >= 97 && c2 <= 122) ||
            (c2 >= 48 && c2 <= 57) ||
            c2 === 45 ||
            c2 === 95 ||
            c2 >= 128
          ) {
            out += this.src[this.pos]
            this.pos++
          } else {
            break
          }
        }
        return out
      }
      if (
        (ch >= 65 && ch <= 90) ||
        (ch >= 97 && ch <= 122) ||
        (ch >= 48 && ch <= 57) ||
        ch === 45 ||
        ch === 95 ||
        ch >= 128
      ) {
        this.pos++
      } else {
        break
      }
    }
    return this.src.slice(start, this.pos)
  }

  private readBalancedParens(): string {
    // Assumes current char is '('
    this.pos++
    const start = this.pos
    let depth = 1
    let quote = 0
    while (this.pos < this.len && depth > 0) {
      const ch = this.src.charCodeAt(this.pos)
      if (quote !== 0) {
        if (ch === 92) this.pos += 2
        else {
          if (ch === quote) quote = 0
          this.pos++
        }
      } else if (ch === 34 || ch === 39) {
        quote = ch
        this.pos++
      } else if (ch === 40) {
        depth++
        this.pos++
      } else if (ch === 41) {
        depth--
        if (depth === 0) {
          const content = this.src.slice(start, this.pos)
          this.pos++
          return content
        }
        this.pos++
      } else {
        this.pos++
      }
    }
    throw new TypeError(`Unclosed '(' in selector '${this.src}'`)
  }

  private parseAttrSelector(): AttrMatcher {
    // Assumes current char is '['
    this.pos++
    this.skipWs()
    const rawName = this.readIdent()
    if (!rawName) {
      throw new TypeError(`Expected attribute name in selector '${this.src}'`)
    }
    const name = rawName.toLowerCase()
    this.skipWs()

    if (this.pos < this.len && this.src.charCodeAt(this.pos) === 93) {
      this.pos++
      return { name, op: "exists", value: "", valueLower: "", caseInsensitive: false }
    }

    let op: AttrOp
    const c0 = this.src.charCodeAt(this.pos)
    const c1 = this.pos + 1 < this.len ? this.src.charCodeAt(this.pos + 1) : 0
    if (c0 === 61) {
      op = "="
      this.pos++
    } else if (c1 === 61) {
      if (c0 === 126) op = "~="
      else if (c0 === 124) op = "|="
      else if (c0 === 94) op = "^="
      else if (c0 === 36) op = "$="
      else if (c0 === 42) op = "*="
      else throw new TypeError(`Invalid attribute operator in selector '${this.src}'`)
      this.pos += 2
    } else {
      throw new TypeError(`Expected attribute operator in selector '${this.src}'`)
    }

    this.skipWs()
    let value = ""
    if (this.pos < this.len) {
      const q = this.src.charCodeAt(this.pos)
      if (q === 34 || q === 39) {
        this.pos++
        while (this.pos < this.len) {
          const ch = this.src.charCodeAt(this.pos)
          if (ch === 92 && this.pos + 1 < this.len) {
            value += this.src[this.pos + 1]
            this.pos += 2
          } else if (ch === q) {
            this.pos++
            break
          } else {
            value += this.src[this.pos]
            this.pos++
          }
        }
      } else {
        const vStart = this.pos
        while (this.pos < this.len) {
          const ch = this.src.charCodeAt(this.pos)
          if (ch === 93 || isWhitespace(ch)) break
          this.pos++
        }
        value = this.src.slice(vStart, this.pos)
      }
    }

    this.skipWs()
    let caseInsensitive = false
    if (this.pos < this.len) {
      const flag = this.src.charCodeAt(this.pos)
      if (flag === 105 || flag === 73) {
        caseInsensitive = true
        this.pos++
        this.skipWs()
      } else if (flag === 115 || flag === 83) {
        caseInsensitive = false
        this.pos++
        this.skipWs()
      }
    }

    if (this.pos >= this.len || this.src.charCodeAt(this.pos) !== 93) {
      throw new TypeError(`Expected ']' in selector '${this.src}'`)
    }
    this.pos++
    return {
      name,
      op,
      value,
      valueLower: value.toLowerCase(),
      caseInsensitive
    }
  }

  parseSimpleSelector(): SimpleSelector {
    let tag: string | null = null
    let ids: Array<string> | null = null
    let classes: Array<string> | null = null
    let attrs: Array<AttrMatcher> | null = null
    let firstChild = false
    let nthChildren: Array<NthFormula> | null = null
    let isRoot = false
    let nots: Array<Array<SimpleSelector>> | null = null
    let consumedAny = false

    if (this.pos < this.len) {
      const c = this.src.charCodeAt(this.pos)
      if (c === 42) {
        // '*'
        this.pos++
        consumedAny = true
      } else if (isAsciiAlpha(c) || c === 95 || c === 45 || c >= 128) {
        tag = this.readIdent().toLowerCase()
        consumedAny = true
      }
    }

    while (this.pos < this.len) {
      const c = this.src.charCodeAt(this.pos)
      if (c === 35) {
        // #id
        this.pos++
        const id = this.readIdent()
        if (!id) throw new TypeError(`Expected id after '#' in selector '${this.src}'`)
        if (!ids) ids = []
        ids.push(id)
        consumedAny = true
      } else if (c === 46) {
        // .class
        this.pos++
        const cls = this.readIdent()
        if (!cls) throw new TypeError(`Expected class name after '.' in selector '${this.src}'`)
        if (!classes) classes = []
        classes.push(cls)
        consumedAny = true
      } else if (c === 91) {
        // [attr...]
        if (!attrs) attrs = []
        attrs.push(this.parseAttrSelector())
        consumedAny = true
      } else if (c === 58) {
        // :pseudo
        this.pos++
        const pseudo = this.readIdent().toLowerCase()
        if (pseudo === "first-child") {
          firstChild = true
          consumedAny = true
        } else if (pseudo === "root") {
          isRoot = true
          consumedAny = true
        } else if (pseudo === "nth-child") {
          if (this.pos >= this.len || this.src.charCodeAt(this.pos) !== 40) {
            throw new TypeError(`Expected '(' after ':nth-child' in selector '${this.src}'`)
          }
          const arg = this.readBalancedParens()
          if (!nthChildren) nthChildren = []
          nthChildren.push(parseNthFormula(arg))
          consumedAny = true
        } else if (pseudo === "not") {
          if (this.pos >= this.len || this.src.charCodeAt(this.pos) !== 40) {
            throw new TypeError(`Expected '(' after ':not' in selector '${this.src}'`)
          }
          const inner = this.readBalancedParens()
          const innerParser = new SelectorParser(inner)
          const innerList = innerParser.parseSimpleSelectorList()
          if (!nots) nots = []
          nots.push(innerList)
          consumedAny = true
        } else {
          throw new TypeError(`Unsupported pseudo-class ':${pseudo}' in selector '${this.src}'`)
        }
      } else {
        break
      }
    }

    if (!consumedAny) {
      throw new TypeError(`Unexpected token at position ${this.pos} in selector '${this.src}'`)
    }

    let needsAttrs = ids !== null || classes !== null || attrs !== null
    if (!needsAttrs && nots !== null) {
      for (let i = 0; i < nots.length && !needsAttrs; i++) {
        for (let j = 0; j < nots[i].length; j++) {
          if (nots[i][j].needsAttrs) {
            needsAttrs = true
            break
          }
        }
      }
    }

    return {
      tag,
      ids,
      classes,
      attrs,
      firstChild,
      nthChildren,
      isRoot,
      nots,
      needsAttrs
    }
  }

  parseSimpleSelectorList(): Array<SimpleSelector> {
    const list: Array<SimpleSelector> = []
    this.skipWs()
    if (this.pos >= this.len) {
      throw new TypeError(`Empty selector list in '${this.src}'`)
    }
    while (this.pos < this.len) {
      list.push(this.parseSimpleSelector())
      this.skipWs()
      if (this.pos < this.len && this.src.charCodeAt(this.pos) === 44) {
        this.pos++
        this.skipWs()
      } else {
        break
      }
    }
    if (this.pos < this.len) {
      throw new TypeError(`Unexpected trailing content in ':not(${this.src})'`)
    }
    return list
  }

  parseComplexSelector(): ComplexSelector {
    const parts: Array<SimpleSelector> = []
    const combinators: Array<Combinator> = []

    this.skipWs()
    parts.push(this.parseSimpleSelector())

    while (this.pos < this.len) {
      const beforeWs = this.pos
      this.skipWs()
      if (this.pos >= this.len) break
      const c = this.src.charCodeAt(this.pos)
      if (c === 44) break // ','
      if (c === 62) {
        // '>'
        this.pos++
        this.skipWs()
        combinators.push(">")
        parts.push(this.parseSimpleSelector())
      } else if (this.pos > beforeWs) {
        combinators.push(" ")
        parts.push(this.parseSimpleSelector())
      } else {
        throw new TypeError(`Unexpected character '${this.src[this.pos]}' in selector '${this.src}'`)
      }
    }

    return {
      parts,
      combinators,
      subjectTag: parts[parts.length - 1].tag,
      hasCombinators: combinators.length > 0
    }
  }

  parseSelectorList(): Array<ComplexSelector> {
    const out: Array<ComplexSelector> = []
    this.skipWs()
    if (this.pos >= this.len) {
      throw new TypeError("Selector cannot be empty")
    }
    while (this.pos < this.len) {
      out.push(this.parseComplexSelector())
      this.skipWs()
      if (this.pos < this.len) {
        if (this.src.charCodeAt(this.pos) === 44) {
          this.pos++
          this.skipWs()
          if (this.pos >= this.len) {
            throw new TypeError(`Trailing comma in selector '${this.src}'`)
          }
        } else {
          throw new TypeError(`Unexpected token '${this.src.slice(this.pos)}' in selector '${this.src}'`)
        }
      }
    }
    return out
  }
}

const SELECTOR_CACHE = new Map<string, ReadonlyArray<ComplexSelector>>()
const SELECTOR_CACHE_MAX = 512

const compileSelectorList = (selector: string): ReadonlyArray<ComplexSelector> => {
  if (typeof selector !== "string" || selector.length === 0) {
    throw new TypeError("Selector must be a non-empty string")
  }
  const cached = SELECTOR_CACHE.get(selector)
  if (cached !== undefined) return cached
  if (selector.trim().length === 0) {
    throw new TypeError("Selector must be a non-empty string")
  }
  const compiled = new SelectorParser(selector).parseSelectorList()
  if (SELECTOR_CACHE.size >= SELECTOR_CACHE_MAX) {
    SELECTOR_CACHE.clear()
  }
  SELECTOR_CACHE.set(selector, compiled)
  return compiled
}

// ===========================================================================
// Attribute Parsing & Selector Matching
// ===========================================================================

interface ParsedAttr {
  name: string
  value: string
  isBoolean: boolean
}

const ATTR_RE = /([^\s=\/>]+)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]+)))?/g

const parseAttributesFromRawTag = (rawTag: string, tagNameEnd: number): Array<ParsedAttr> => {
  const attrs: Array<ParsedAttr> = []
  const end = rawTag.length - 1
  if (tagNameEnd >= end) return attrs
  const attrSlice = rawTag.slice(tagNameEnd, end)
  ATTR_RE.lastIndex = 0
  let m: RegExpExecArray | null
  while ((m = ATTR_RE.exec(attrSlice)) !== null) {
    const name = m[1].toLowerCase()
    let dup = false
    for (let k = 0; k < attrs.length; k++) {
      if (attrs[k].name === name) {
        dup = true
        break
      }
    }
    if (dup) continue
    if (m[2] !== undefined) {
      attrs.push({ name, value: m[2], isBoolean: false })
    } else if (m[3] !== undefined) {
      attrs.push({ name, value: m[3], isBoolean: false })
    } else if (m[4] !== undefined) {
      attrs.push({ name, value: m[4], isBoolean: false })
    } else {
      attrs.push({ name, value: "", isBoolean: true })
    }
  }
  return attrs
}

const getAttrFromList = (attrs: ReadonlyArray<ParsedAttr>, name: string): string | null => {
  for (let i = 0; i < attrs.length; i++) {
    if (attrs[i].name === name) return attrs[i].value
  }
  return null
}

const hasClassToken = (classValue: string, token: string): boolean => {
  const tLen = token.length
  if (tLen === 0 || classValue.length < tLen) return false
  let idx = classValue.indexOf(token)
  while (idx !== -1) {
    const beforeOk = idx === 0 || isWhitespace(classValue.charCodeAt(idx - 1))
    const afterPos = idx + tLen
    const afterOk = afterPos === classValue.length || isWhitespace(classValue.charCodeAt(afterPos))
    if (beforeOk && afterOk) return true
    idx = classValue.indexOf(token, idx + 1)
  }
  return false
}

const matchesAttrMatcher = (attrs: ReadonlyArray<ParsedAttr>, m: AttrMatcher): boolean => {
  const raw = getAttrFromList(attrs, m.name)
  if (raw === null) return false
  if (m.op === "exists") return true
  const val = m.caseInsensitive ? raw.toLowerCase() : raw
  const target = m.caseInsensitive ? m.valueLower : m.value
  switch (m.op) {
    case "=":
      return val === target
    case "~=":
      if (target.length === 0) return false
      for (let i = 0; i < target.length; i++) {
        if (isWhitespace(target.charCodeAt(i))) return false
      }
      return hasClassToken(val, target)
    case "|=":
      return val === target || (val.length > target.length && val.startsWith(target) && val.charCodeAt(target.length) === 45)
    case "^=":
      return target.length > 0 && val.startsWith(target)
    case "$=":
      return target.length > 0 && val.endsWith(target)
    case "*=":
      return target.length > 0 && val.includes(target)
  }
}

interface ElementMatchTarget {
  readonly originalTagName: string
  readonly siblingIndex: number
  readonly isRootElement: boolean
  readonly rawTag: string
  readonly tagNameEnd: number
  attrsCache: Array<ParsedAttr> | null
}

const ensureTargetAttrs = (el: ElementMatchTarget): Array<ParsedAttr> => {
  if (el.attrsCache === null) {
    el.attrsCache = parseAttributesFromRawTag(el.rawTag, el.tagNameEnd)
  }
  return el.attrsCache
}

const matchesSimpleSelector = (el: ElementMatchTarget, sel: SimpleSelector): boolean => {
  if (sel.tag !== null && sel.tag !== el.originalTagName) return false
  if (sel.firstChild && el.siblingIndex !== 1) return false
  if (sel.isRoot && !el.isRootElement) return false
  if (sel.nthChildren !== null) {
    for (let i = 0; i < sel.nthChildren.length; i++) {
      if (!matchesNth(el.siblingIndex, sel.nthChildren[i])) return false
    }
  }
  if (sel.needsAttrs) {
    const attrs = ensureTargetAttrs(el)
    if (sel.ids !== null) {
      const idVal = getAttrFromList(attrs, "id")
      if (idVal === null) return false
      for (let i = 0; i < sel.ids.length; i++) {
        if (idVal !== sel.ids[i]) return false
      }
    }
    if (sel.classes !== null) {
      const clsVal = getAttrFromList(attrs, "class")
      if (clsVal === null) return false
      for (let i = 0; i < sel.classes.length; i++) {
        if (!hasClassToken(clsVal, sel.classes[i])) return false
      }
    }
    if (sel.attrs !== null) {
      for (let i = 0; i < sel.attrs.length; i++) {
        if (!matchesAttrMatcher(attrs, sel.attrs[i])) return false
      }
    }
  }
  if (sel.nots !== null) {
    for (let i = 0; i < sel.nots.length; i++) {
      const group = sel.nots[i]
      for (let j = 0; j < group.length; j++) {
        if (matchesSimpleSelector(el, group[j])) return false
      }
    }
  }
  return true
}

const matchesComplexSelector = (
  subject: ElementMatchTarget,
  stack: ReadonlyArray<OpenElementFrame>,
  sel: ComplexSelector
): boolean => {
  const parts = sel.parts
  const lastIdx = parts.length - 1
  if (!matchesSimpleSelector(subject, parts[lastIdx])) return false
  if (!sel.hasCombinators) return true

  // Match ancestors from right to left (stack[0] is virtual document root)
  const matchAt = (partIdx: number, stackIdx: number): boolean => {
    const comb = sel.combinators[partIdx]
    const targetPart = parts[partIdx]
    if (comb === ">") {
      if (stackIdx < 1) return false
      const parent = stack[stackIdx]
      if (!matchesSimpleSelector(parent, targetPart)) return false
      return partIdx === 0 ? true : matchAt(partIdx - 1, stackIdx - 1)
    } else {
      // Descendant combinator (' ')
      for (let s = stackIdx; s >= 1; s--) {
        if (matchesSimpleSelector(stack[s], targetPart)) {
          if (partIdx === 0 || matchAt(partIdx - 1, s - 1)) return true
        }
      }
      return false
    }
  }

  return matchAt(lastIdx - 1, stack.length - 1)
}

// ===========================================================================
// Mutable API Objects (Element, EndTag, Comment, Text, Doctype, DocumentEnd)
// ===========================================================================

class ElementImpl implements HtmlRewriterElement {
  private _tagName: string
  readonly originalTagName: string
  readonly namespaceURI: string
  private readonly rawTag: string
  private readonly tagNameEnd: number
  private readonly selfClosing: boolean
  private _attrs: Array<ParsedAttr> | null
  private _modified?: boolean

  private _removed?: boolean
  replacement?: string | null
  removeKeepContent?: boolean
  innerContentReplaced?: boolean
  innerContent?: string | null

  beforeChunks?: Array<string>
  afterChunks?: Array<string>
  prependChunks?: Array<string>
  appendChunks?: Array<string>
  endTagHandlers?: Array<(endTag: HtmlRewriterEndTag) => void | Promise<void>>

  constructor(
    tagName: string,
    rawTag: string,
    tagNameEnd: number,
    selfClosing: boolean,
    namespaceURI: string,
    parsedAttrs: Array<ParsedAttr> | null
  ) {
    this._tagName = tagName
    this.originalTagName = tagName
    this.rawTag = rawTag
    this.tagNameEnd = tagNameEnd
    this.selfClosing = selfClosing
    this.namespaceURI = namespaceURI
    this._attrs = parsedAttrs
  }

  get tagName(): string {
    return this._tagName
  }

  set tagName(val: string) {
    const next = String(val).toLowerCase()
    if (next !== this._tagName) {
      this._tagName = next
      this._modified = true
    }
  }

  get removed(): boolean {
    return this._removed === true
  }

  private ensureAttrs(): Array<ParsedAttr> {
    if (this._attrs === null) {
      this._attrs = parseAttributesFromRawTag(this.rawTag, this.tagNameEnd)
    }
    return this._attrs
  }

  get attributes(): IterableIterator<[string, string]> {
    const list = this.ensureAttrs()
    const pairs: Array<[string, string]> = new Array(list.length)
    for (let i = 0; i < list.length; i++) {
      pairs[i] = [list[i].name, list[i].value]
    }
    return pairs[Symbol.iterator]()
  }

  getAttribute(name: string): string | null {
    const key = String(name).toLowerCase()
    const list = this.ensureAttrs()
    for (let i = 0; i < list.length; i++) {
      if (list[i].name === key) return list[i].value
    }
    return null
  }

  hasAttribute(name: string): boolean {
    const key = String(name).toLowerCase()
    const list = this.ensureAttrs()
    for (let i = 0; i < list.length; i++) {
      if (list[i].name === key) return true
    }
    return false
  }

  setAttribute(name: string, value: string): this {
    const key = String(name).toLowerCase()
    const val = String(value)
    const list = this.ensureAttrs()
    this._modified = true
    for (let i = 0; i < list.length; i++) {
      if (list[i].name === key) {
        list[i].value = val
        list[i].isBoolean = false
        return this
      }
    }
    list.push({ name: key, value: val, isBoolean: false })
    return this
  }

  removeAttribute(name: string): this {
    const key = String(name).toLowerCase()
    const list = this.ensureAttrs()
    for (let i = 0; i < list.length; i++) {
      if (list[i].name === key) {
        list.splice(i, 1)
        this._modified = true
        break
      }
    }
    return this
  }

  before(content: string, contentOptions?: ContentOptions): this {
    if (!this.beforeChunks) this.beforeChunks = []
    this.beforeChunks.push(formatContent(content, contentOptions))
    return this
  }

  after(content: string, contentOptions?: ContentOptions): this {
    if (!this.afterChunks) this.afterChunks = []
    this.afterChunks.unshift(formatContent(content, contentOptions))
    return this
  }

  prepend(content: string, contentOptions?: ContentOptions): this {
    if (!this.prependChunks) this.prependChunks = []
    this.prependChunks.unshift(formatContent(content, contentOptions))
    return this
  }

  append(content: string, contentOptions?: ContentOptions): this {
    if (!this.appendChunks) this.appendChunks = []
    this.appendChunks.push(formatContent(content, contentOptions))
    return this
  }

  replace(content: string, contentOptions?: ContentOptions): this {
    this._removed = true
    this.replacement = formatContent(content, contentOptions)
    return this
  }

  setInnerContent(content: string, contentOptions?: ContentOptions): this {
    this.innerContentReplaced = true
    this.innerContent = formatContent(content, contentOptions)
    this.prependChunks = undefined
    this.appendChunks = undefined
    return this
  }

  remove(): this {
    this._removed = true
    this.replacement = null
    return this
  }

  removeAndKeepContent(): this {
    this.removeKeepContent = true
    return this
  }

  onEndTag(handler: (endTag: HtmlRewriterEndTag) => void | Promise<void>): void {
    if (typeof handler !== "function") {
      throw new TypeError("onEndTag handler must be a function")
    }
    if (!this.endTagHandlers) this.endTagHandlers = []
    this.endTagHandlers.push(handler)
  }

  serializeStartTag(): string {
    if (!this._modified) return this.rawTag
    const list = this.ensureAttrs()
    let out = `<${this._tagName}`
    for (let i = 0; i < list.length; i++) {
      const a = list[i]
      if (a.isBoolean) {
        out += ` ${a.name}`
      } else {
        out += ` ${a.name}="${escapeAttrValue(a.value)}"`
      }
    }
    if (this.selfClosing && this.namespaceURI !== NS_HTML) {
      out += " />"
    } else {
      out += ">"
    }
    return out
  }
}

class EndTagImpl implements HtmlRewriterEndTag {
  private _name: string
  private _removed = false
  beforeChunks: Array<string> | null = null
  afterChunks: Array<string> | null = null

  constructor(name: string) {
    this._name = name
  }

  get name(): string {
    return this._name
  }

  set name(val: string) {
    this._name = String(val).toLowerCase()
  }

  get removed(): boolean {
    return this._removed
  }

  before(content: string, contentOptions?: ContentOptions): this {
    if (!this.beforeChunks) this.beforeChunks = []
    this.beforeChunks.push(formatContent(content, contentOptions))
    return this
  }

  after(content: string, contentOptions?: ContentOptions): this {
    if (!this.afterChunks) this.afterChunks = []
    this.afterChunks.unshift(formatContent(content, contentOptions))
    return this
  }

  remove(): this {
    this._removed = true
    return this
  }
}

class CommentImpl implements HtmlRewriterComment {
  private _text: string
  private _modified = false
  private _removed = false
  replacement: string | null = null
  beforeChunks: Array<string> | null = null
  afterChunks: Array<string> | null = null

  constructor(
    text: string,
    readonly rawComment: string
  ) {
    this._text = text
  }

  get text(): string {
    return this._text
  }

  set text(val: string) {
    this._text = String(val)
    this._modified = true
  }

  get removed(): boolean {
    return this._removed
  }

  before(content: string, contentOptions?: ContentOptions): this {
    if (!this.beforeChunks) this.beforeChunks = []
    this.beforeChunks.push(formatContent(content, contentOptions))
    return this
  }

  after(content: string, contentOptions?: ContentOptions): this {
    if (!this.afterChunks) this.afterChunks = []
    this.afterChunks.unshift(formatContent(content, contentOptions))
    return this
  }

  replace(content: string, contentOptions?: ContentOptions): this {
    this._removed = true
    this.replacement = formatContent(content, contentOptions)
    return this
  }

  remove(): this {
    this._removed = true
    this.replacement = null
    return this
  }

  emitTo(out: Array<string>): void {
    if (this.beforeChunks) {
      for (let i = 0; i < this.beforeChunks.length; i++) out.push(this.beforeChunks[i])
    }
    if (!this._removed) {
      out.push(this._modified ? `<!--${this._text}-->` : this.rawComment)
    } else if (this.replacement !== null) {
      out.push(this.replacement)
    }
    if (this.afterChunks) {
      for (let i = 0; i < this.afterChunks.length; i++) out.push(this.afterChunks[i])
    }
  }
}

class TextChunkImpl implements HtmlRewriterText {
  private _removed = false
  replacement: string | null = null
  beforeChunks: Array<string> | null = null
  afterChunks: Array<string> | null = null

  constructor(
    readonly text: string,
    readonly lastInTextNode: boolean
  ) {}

  get removed(): boolean {
    return this._removed
  }

  before(content: string, contentOptions?: ContentOptions): this {
    if (!this.beforeChunks) this.beforeChunks = []
    this.beforeChunks.push(formatContent(content, contentOptions))
    return this
  }

  after(content: string, contentOptions?: ContentOptions): this {
    if (!this.afterChunks) this.afterChunks = []
    this.afterChunks.unshift(formatContent(content, contentOptions))
    return this
  }

  replace(content: string, contentOptions?: ContentOptions): this {
    this._removed = true
    this.replacement = formatContent(content, contentOptions)
    return this
  }

  remove(): this {
    this._removed = true
    this.replacement = null
    return this
  }

  emitTo(out: Array<string>): void {
    if (this.beforeChunks) {
      for (let i = 0; i < this.beforeChunks.length; i++) out.push(this.beforeChunks[i])
    }
    if (!this._removed) {
      if (this.text.length > 0) out.push(this.text)
    } else if (this.replacement !== null) {
      out.push(this.replacement)
    }
    if (this.afterChunks) {
      for (let i = 0; i < this.afterChunks.length; i++) out.push(this.afterChunks[i])
    }
  }
}

class DocumentEndImpl implements HtmlRewriterDocumentEnd {
  readonly chunks: Array<string> = []

  append(content: string, contentOptions?: ContentOptions): this {
    this.chunks.push(formatContent(content, contentOptions))
    return this
  }
}

// ===========================================================================
// Stack Frame & Streaming Tokenizer / Rewriter Session
// ===========================================================================

interface OpenElementFrame extends ElementMatchTarget {
  readonly originalTagName: string
  readonly effectiveTagName: string
  readonly rawTag: string
  readonly tagNameEnd: number
  readonly namespaceURI: string
  readonly siblingIndex: number
  readonly isRootElement: boolean
  childElementCount: number
  attrsCache: Array<ParsedAttr> | null
  readonly suppressChildren?: boolean
  readonly suppressEndTag?: boolean
  readonly removed?: boolean
  readonly appendChunks?: Array<string> | null
  readonly afterChunks?: Array<string> | null
  readonly endTagHandlers?: Array<(endTag: HtmlRewriterEndTag) => void | Promise<void>> | null
  readonly textHandlers?: Array<(t: HtmlRewriterText) => void | Promise<void>> | null
  readonly commentHandlers?: Array<(c: HtmlRewriterComment) => void | Promise<void>> | null
}

const makeRootFrame = (): OpenElementFrame => ({
  originalTagName: "",
  effectiveTagName: "",
  rawTag: "",
  tagNameEnd: 0,
  namespaceURI: NS_HTML,
  siblingIndex: 0,
  isRootElement: false,
  childElementCount: 0,
  attrsCache: []
})

const parseDoctype = (raw: string): HtmlRewriterDoctype => {
  // raw starts with <!DOCTYPE (case-insensitive) and ends with >
  const inner = raw.slice(9, raw.length - 1).trim()
  if (!inner) return { name: null, publicId: null, systemId: null }

  // Match: name [PUBLIC "pub" ["sys"] | SYSTEM "sys"]
  const mPub = inner.match(/^([^\s>]+)\s+PUBLIC\s+(?:"([^"]*)"|'([^']*)')(?:\s+(?:"([^"]*)"|'([^']*)'))?/i)
  if (mPub) {
    const pub = mPub[2] !== undefined ? mPub[2] : (mPub[3] ?? null)
    const sys = mPub[4] !== undefined ? mPub[4] : (mPub[5] ?? null)
    return { name: mPub[1].toLowerCase(), publicId: pub, systemId: sys }
  }
  const mSys = inner.match(/^([^\s>]+)\s+SYSTEM\s+(?:"([^"]*)"|'([^']*)')/i)
  if (mSys) {
    const sys = mSys[2] !== undefined ? mSys[2] : (mSys[3] ?? null)
    return { name: mSys[1].toLowerCase(), publicId: null, systemId: sys }
  }
  const mName = inner.match(/^([^\s>]+)/)
  return {
    name: mName ? mName[1].toLowerCase() : null,
    publicId: null,
    systemId: null
  }
}

interface RewriterPlan {
  readonly rulesByTag: ReadonlyMap<string, ReadonlyArray<CompiledRule>>
  readonly universalRules: ReadonlyArray<CompiledRule>
  readonly hasAnyElementRules: boolean
  readonly docDoctypeHandlers: ReadonlyArray<(d: HtmlRewriterDoctype) => void | Promise<void>>
  readonly docCommentHandlers: ReadonlyArray<(c: HtmlRewriterComment) => void | Promise<void>>
  readonly docTextHandlers: ReadonlyArray<(t: HtmlRewriterText) => void | Promise<void>>
  readonly docEndHandlers: ReadonlyArray<(e: HtmlRewriterDocumentEnd) => void | Promise<void>>
}

class RewriterSession {
  private readonly plan: RewriterPlan
  private readonly stack: Array<OpenElementFrame> = [makeRootFrame()]
  private out: Array<string> = []
  private carry = ""
  private buf = ""
  private pos = 0
  private isEof = false

  private suppressedDepth = 0
  private activeTextHandlerCount = 0
  private activeCommentHandlerCount = 0
  private rawTextTag: string | null = null
  private inTextNode = false
  private eofFinalized = false

  constructor(plan: RewriterPlan) {
    this.plan = plan
  }

  takeOutput(): string {
    if (this.out.length === 0) return ""
    const str = this.out.length === 1 ? this.out[0] : this.out.join("")
    this.out = []
    return str
  }

  feed(chunk: string, isEof: boolean): Promise<void> | null {
    this.buf = this.carry.length > 0 ? this.carry + chunk : chunk
    this.carry = ""
    this.pos = 0
    this.isEof = isEof

    const pending = this.runLoop()
    if (pending === null) return null
    return this.finishAsync(pending)
  }

  private async finishAsync(firstPending: Promise<void>): Promise<void> {
    await firstPending
    while (true) {
      const next = this.runLoop()
      if (next === null) return
      await next
    }
  }

  private runLoop(): Promise<void> | null {
    const buf = this.buf
    const len = buf.length

    while (this.pos < len) {
      // RAWTEXT / RCDATA mode (<script>, <style>, <textarea>, <title>)
      if (this.rawTextTag !== null) {
        const pending = this.stepRawText(buf, len)
        if (pending !== null) return pending
        if (this.pos >= len) break
        continue
      }

      // DATA mode: jump directly to next '<' using native indexOf
      const textStart = this.pos
      let searchFrom = this.pos
      let markupPos = -1

      while (searchFrom < len) {
        const lt = buf.indexOf("<", searchFrom)
        if (lt === -1) {
          // Pure text to end of current buffer
          const textSlice = buf.slice(textStart)
          this.pos = len
          const p = this.emitText(textSlice, this.isEof)
          if (p !== null) return p
          markupPos = -2
          break
        }

        // Check char after '<'
        if (lt + 1 >= len) {
          if (!this.isEof) {
            // Trailing '<' at chunk boundary — carry into next chunk
            this.carry = "<"
            this.pos = len
            if (lt > textStart) {
              const p = this.emitText(buf.slice(textStart, lt), false)
              if (p !== null) return p
            }
            markupPos = -2
            break
          } else {
            // Literal '<' at EOF
            const textSlice = buf.slice(textStart)
            this.pos = len
            const p = this.emitText(textSlice, true)
            if (p !== null) return p
            markupPos = -2
            break
          }
        }

        const c1 = buf.charCodeAt(lt + 1)
        if (isAsciiAlpha(c1) || c1 === 47 || c1 === 33 || c1 === 63) {
          // Potential start tag, end tag, comment/doctype, or PI
          // If it's '</' at end of chunk with no char after '/', carry
          if (c1 === 47 && lt + 2 >= len && !this.isEof) {
            this.carry = buf.slice(lt)
            this.pos = len
            if (lt > textStart) {
              const p = this.emitText(buf.slice(textStart, lt), false)
              if (p !== null) return p
            }
            markupPos = -2
            break
          }
          markupPos = lt
          break
        }

        // Literal '<' (e.g. "a < b" or "<3"): stay inside text run!
        searchFrom = lt + 1
      }

      if (markupPos === -2) break
      if (markupPos === -1) break

      // We have a markup token at `markupPos`.
      // First flush any preceding text (or close an open streaming text node).
      if (markupPos > textStart) {
        const textSlice = buf.slice(textStart, markupPos)
        this.pos = markupPos
        const p = this.emitText(textSlice, true)
        if (p !== null) return p
      } else if (this.inTextNode) {
        this.pos = markupPos
        const p = this.emitText("", true)
        if (p !== null) return p
      }

      // Now parse the markup token starting at `markupPos`
      const c1 = buf.charCodeAt(markupPos + 1)
      if (isAsciiAlpha(c1)) {
        const p = this.parseStartTag(buf, len, markupPos)
        if (p !== null) return p
      } else if (c1 === 47) {
        // '</...'
        const p = this.parseEndTag(buf, len, markupPos)
        if (p !== null) return p
      } else if (c1 === 33) {
        // '<!...'
        const p = this.parseBangMarkup(buf, len, markupPos)
        if (p !== null) return p
      } else {
        // '<?...' processing instruction / bogus comment
        const gt = buf.indexOf(">", markupPos + 2)
        if (gt === -1) {
          if (!this.isEof) {
            this.carry = buf.slice(markupPos)
            this.pos = len
            break
          }
          if (this.suppressedDepth === 0) this.out.push(buf.slice(markupPos))
          this.pos = len
          break
        }
        if (this.suppressedDepth === 0) this.out.push(buf.slice(markupPos, gt + 1))
        this.pos = gt + 1
      }
    }

    if (this.isEof && !this.eofFinalized) {
      return this.finalizeEof()
    }
    return null
  }

  private finalizeEof(): Promise<void> | null {
    // Close trailing open text node if any
    if (this.inTextNode) {
      const p = this.emitText("", true)
      if (p !== null) return p
    }
    // Flush any unclosed non-root elements (emit append & after, do not invent missing end tags)
    while (this.stack.length > 1) {
      const frame = this.stack.pop()!
      if (frame.suppressChildren) this.suppressedDepth--
      if (frame.textHandlers) this.activeTextHandlerCount -= frame.textHandlers.length
      if (frame.commentHandlers) this.activeCommentHandlerCount -= frame.commentHandlers.length
      if (this.suppressedDepth === 0) {
        if (!frame.removed && frame.appendChunks) {
          for (let i = 0; i < frame.appendChunks.length; i++) this.out.push(frame.appendChunks[i])
        }
        if (frame.afterChunks) {
          for (let i = 0; i < frame.afterChunks.length; i++) this.out.push(frame.afterChunks[i])
        }
      }
    }

    this.eofFinalized = true
    const endHandlers = this.plan.docEndHandlers
    if (endHandlers.length === 0) return null

    const docEnd = new DocumentEndImpl()
    for (let i = 0; i < endHandlers.length; i++) {
      const res = endHandlers[i](docEnd)
      if (isThenable(res)) {
        return this.continueDocEndAsync(res, endHandlers, i + 1, docEnd)
      }
    }
    for (let i = 0; i < docEnd.chunks.length; i++) this.out.push(docEnd.chunks[i])
    return null
  }

  private async continueDocEndAsync(
    firstPromise: Promise<void>,
    handlers: ReadonlyArray<(e: HtmlRewriterDocumentEnd) => void | Promise<void>>,
    nextIdx: number,
    docEnd: DocumentEndImpl
  ): Promise<void> {
    await firstPromise
    for (let i = nextIdx; i < handlers.length; i++) {
      const res = handlers[i](docEnd)
      if (isThenable(res)) await res
    }
    for (let i = 0; i < docEnd.chunks.length; i++) this.out.push(docEnd.chunks[i])
  }

  // -------------------------------------------------------------------------
  // RAWTEXT / RCDATA Scanner (<script>, <style>, <textarea>, <title>)
  // -------------------------------------------------------------------------

  private stepRawText(buf: string, len: number): Promise<void> | null {
    const tag = this.rawTextTag!
    const tagLen = tag.length
    const startPos = this.pos
    let scan = startPos

    while (scan < len) {
      const idx = buf.indexOf("</", scan)
      if (idx === -1) {
        // No "</" found in remaining buffer.
        // Only need to carry if the very last char is '<' (could be start of "</tag>").
        if (!this.isEof && buf.charCodeAt(len - 1) === 60) {
          const textSlice = buf.slice(startPos, len - 1)
          this.carry = "<"
          this.pos = len
          if (textSlice.length > 0) {
            return this.emitText(textSlice, false)
          }
          return null
        }
        const textSlice = buf.slice(startPos)
        this.pos = len
        return this.emitText(textSlice, this.isEof)
      }

      const afterSlash = idx + 2
      if (afterSlash + tagLen > len) {
        if (!this.isEof) {
          // Potential split closing tag like "</scr" + "ipt>"
          const partial = buf.slice(afterSlash).toLowerCase()
          if (tag.startsWith(partial)) {
            const textSlice = buf.slice(startPos, idx)
            this.carry = buf.slice(idx)
            this.pos = len
            if (textSlice.length > 0) {
              return this.emitText(textSlice, false)
            }
            return null
          }
          scan = afterSlash
          continue
        }
        // EOF: can't be a full closing tag, treat rest as raw text
        const textSlice = buf.slice(startPos)
        this.pos = len
        return this.emitText(textSlice, true)
      }

      // Check case-insensitive tag match
      const candidate = buf.slice(afterSlash, afterSlash + tagLen).toLowerCase()
      if (candidate === tag) {
        const delimIdx = afterSlash + tagLen
        if (delimIdx >= len) {
          if (!this.isEof) {
            const textSlice = buf.slice(startPos, idx)
            this.carry = buf.slice(idx)
            this.pos = len
            if (textSlice.length > 0) {
              return this.emitText(textSlice, false)
            }
            return null
          }
          // EOF with truncated "</script"
          const textSlice = buf.slice(startPos)
          this.pos = len
          return this.emitText(textSlice, true)
        }
        const delim = buf.charCodeAt(delimIdx)
        if (delim === 62 || delim === 47 || isWhitespace(delim)) {
          // Real closing tag found! Find closing '>'
          const gt = buf.indexOf(">", delimIdx)
          if (gt === -1) {
            if (!this.isEof) {
              const textSlice = buf.slice(startPos, idx)
              this.carry = buf.slice(idx)
              this.pos = len
              if (textSlice.length > 0) {
                return this.emitText(textSlice, false)
              }
              return null
            }
            const textSlice = buf.slice(startPos)
            this.pos = len
            return this.emitText(textSlice, true)
          }
          // Emit raw text before closing tag, then exit rawTextTag and let parseEndTag handle it!
          this.rawTextTag = null
          this.pos = idx
          if (idx > startPos) {
            return this.emitText(buf.slice(startPos, idx), true)
          }
          if (this.inTextNode) {
            return this.emitText("", true)
          }
          return null
        }
      }

      scan = afterSlash
    }

    return null
  }

  // -------------------------------------------------------------------------
  // Text Emission
  // -------------------------------------------------------------------------

  private emitText(text: string, lastInTextNode: boolean): Promise<void> | null {
    this.inTextNode = !lastInTextNode
    if (this.suppressedDepth > 0) return null

    const hasDocText = this.plan.docTextHandlers.length > 0
    if (this.activeTextHandlerCount === 0 && !hasDocText) {
      if (text.length > 0) this.out.push(text)
      return null
    }

    const handlers: Array<(t: HtmlRewriterText) => void | Promise<void>> = []
    if (this.activeTextHandlerCount > 0) {
      for (let i = 1; i < this.stack.length; i++) {
        const th = this.stack[i].textHandlers
        if (th) {
          for (let j = 0; j < th.length; j++) handlers.push(th[j])
        }
      }
    }
    if (hasDocText) {
      for (let i = 0; i < this.plan.docTextHandlers.length; i++) {
        handlers.push(this.plan.docTextHandlers[i])
      }
    }

    const chunkObj = new TextChunkImpl(text, lastInTextNode)
    for (let i = 0; i < handlers.length; i++) {
      const res = handlers[i](chunkObj)
      if (isThenable(res)) {
        return this.continueTextAsync(res, handlers, i + 1, chunkObj)
      }
    }
    chunkObj.emitTo(this.out)
    return null
  }

  private async continueTextAsync(
    firstPromise: Promise<void>,
    handlers: ReadonlyArray<(t: HtmlRewriterText) => void | Promise<void>>,
    nextIdx: number,
    chunkObj: TextChunkImpl
  ): Promise<void> {
    await firstPromise
    for (let i = nextIdx; i < handlers.length; i++) {
      const res = handlers[i](chunkObj)
      if (isThenable(res)) await res
    }
    chunkObj.emitTo(this.out)
  }

  // -------------------------------------------------------------------------
  // Start Tag Parsing & Matching
  // -------------------------------------------------------------------------

  private parseStartTag(buf: string, len: number, lt: number): Promise<void> | null {
    // Scan to closing '>' respecting quoted attribute values
    let i = lt + 2
    while (i < len && isTagNameChar(buf.charCodeAt(i))) i++
    const tagNameEnd = i

    const gt = i < len && buf.charCodeAt(i) === 62 ? i : findTagCloseGt(buf, i)

    if (gt === -1) {
      if (!this.isEof) {
        this.carry = buf.slice(lt)
        this.pos = len
        return null
      }
      if (this.suppressedDepth === 0) this.out.push(buf.slice(lt))
      this.pos = len
      return null
    }

    this.pos = gt + 1
    const rawTag = buf.slice(lt, gt + 1)
    const originalTagName = buf.slice(lt + 1, tagNameEnd).toLowerCase()
    const selfClosingSlash = gt > tagNameEnd && buf.charCodeAt(gt - 1) === 47

    const parent = this.stack[this.stack.length - 1]
    const parentNs = parent.namespaceURI
    let elemNs = parentNs
    if (originalTagName === "svg") elemNs = NS_SVG
    else if (originalTagName === "math") elemNs = NS_MATHML
    else if (parentNs === NS_SVG && originalTagName === "foreignobject") elemNs = NS_HTML

    const isVoid =
      (elemNs === NS_HTML && VOID_ELEMENTS.has(originalTagName)) ||
      (elemNs !== NS_HTML && selfClosingSlash)

    // Increment parent's child element counter for :first-child / :nth-child
    const siblingIndex = ++parent.childElementCount
    const isRootElement = this.stack.length === 1

    // If we are inside a suppressed subtree (removed / replaced / setInnerContent ancestor),
    // only maintain stack balance and rawTextTag mode — do not run handlers or emit!
    if (this.suppressedDepth > 0) {
      if (!isVoid) {
        this.stack.push({
          originalTagName,
          effectiveTagName: originalTagName,
          rawTag,
          tagNameEnd: tagNameEnd - lt,
          namespaceURI: elemNs,
          siblingIndex,
          isRootElement,
          childElementCount: 0,
          attrsCache: null,
          suppressEndTag: true,
          removed: true
        })
        if (elemNs === NS_HTML && RAW_TEXT_ELEMENTS.has(originalTagName)) {
          this.rawTextTag = originalTagName
        }
      }
      return null
    }

    // Fast path: check candidate rules (indexed by subjectTag + universalRules)
    const tagRules = this.plan.rulesByTag.get(originalTagName)
    const univRules = this.plan.universalRules

    if (!tagRules && univRules.length === 0) {
      // Zero matching selectors possible! Emit rawTag directly with minimal map literal!
      this.out.push(rawTag)
      if (!isVoid) {
        this.stack.push({
          originalTagName,
          effectiveTagName: originalTagName,
          rawTag,
          tagNameEnd: tagNameEnd - lt,
          namespaceURI: elemNs,
          siblingIndex,
          isRootElement,
          childElementCount: 0,
          attrsCache: null
        })
        if (elemNs === NS_HTML && RAW_TEXT_ELEMENTS.has(originalTagName)) {
          this.rawTextTag = originalTagName
        }
      }
      return null
    }

    const relTagEnd = tagNameEnd - lt
    const matchTarget: ElementMatchTarget = {
      originalTagName,
      siblingIndex,
      isRootElement,
      rawTag,
      tagNameEnd: relTagEnd,
      attrsCache: null
    }

    // Collect matching rules in registration order (merge two already-sorted lists)
    let matched: Array<CompiledRule> | null = null
    if (tagRules && univRules.length === 0) {
      for (let k = 0; k < tagRules.length; k++) {
        const rule = tagRules[k]
        if (matchesComplexSelector(matchTarget, this.stack, rule.selector)) {
          if (!matched) matched = []
          matched.push(rule)
        }
      }
    } else if (!tagRules) {
      for (let k = 0; k < univRules.length; k++) {
        const rule = univRules[k]
        if (matchesComplexSelector(matchTarget, this.stack, rule.selector)) {
          if (!matched) matched = []
          matched.push(rule)
        }
      }
    } else {
      let a = 0
      let b = 0
      while (a < tagRules.length || b < univRules.length) {
        let rule: CompiledRule
        if (b >= univRules.length || (a < tagRules.length && tagRules[a].order <= univRules[b].order)) {
          rule = tagRules[a++]
        } else {
          rule = univRules[b++]
        }
        if (matchesComplexSelector(matchTarget, this.stack, rule.selector)) {
          if (!matched) matched = []
          matched.push(rule)
        }
      }
    }
    const attrsCache = matchTarget.attrsCache

    if (matched === null) {
      // No selector matched this element
      this.out.push(rawTag)
      if (!isVoid) {
        this.stack.push({
          originalTagName,
          effectiveTagName: originalTagName,
          rawTag,
          tagNameEnd: relTagEnd,
          namespaceURI: elemNs,
          siblingIndex,
          isRootElement,
          childElementCount: 0,
          attrsCache
        })
        if (elemNs === NS_HTML && RAW_TEXT_ELEMENTS.has(originalTagName)) {
          this.rawTextTag = originalTagName
        }
      }
      return null
    }

    // Deduplicate identical ElementHandler instances from comma-separated selectors
    // (a single `.on("h1, .title", handler)` matching `<h1 class="title">` must only invoke `handler` ONCE!)
    let uniqueHandlers: Array<ElementHandler>
    if (matched.length === 1) {
      uniqueHandlers = [matched[0].handler]
    } else {
      uniqueHandlers = []
      const seenOrders = new Set<number>()
      for (let k = 0; k < matched.length; k++) {
        const r = matched[k]
        if (!seenOrders.has(r.order)) {
          seenOrders.add(r.order)
          uniqueHandlers.push(r.handler)
        }
      }
    }

    const elObj = new ElementImpl(originalTagName, rawTag, relTagEnd, selfClosingSlash, elemNs, attrsCache)
    let textHandlers: Array<(t: HtmlRewriterText) => void | Promise<void>> | null = null
    let commentHandlers: Array<(c: HtmlRewriterComment) => void | Promise<void>> | null = null

    for (let k = 0; k < uniqueHandlers.length; k++) {
      const h = uniqueHandlers[k]
      if (h.text) {
        if (!textHandlers) textHandlers = []
        textHandlers.push(h.text.bind(h))
      }
      if (h.comments) {
        if (!commentHandlers) commentHandlers = []
        commentHandlers.push(h.comments.bind(h))
      }
    }

    // Run element() handlers in registration order
    for (let k = 0; k < uniqueHandlers.length; k++) {
      const h = uniqueHandlers[k]
      if (h.element) {
        const res = h.element(elObj)
        if (isThenable(res)) {
          return this.continueStartTagAsync(
            res,
            uniqueHandlers,
            k + 1,
            elObj,
            isVoid,
            elemNs,
            rawTag,
            relTagEnd,
            siblingIndex,
            isRootElement,
            textHandlers,
            commentHandlers
          )
        }
      }
    }

    this.commitStartTag(
      elObj,
      isVoid,
      elemNs,
      rawTag,
      relTagEnd,
      siblingIndex,
      isRootElement,
      textHandlers,
      commentHandlers
    )
    return null
  }

  private async continueStartTagAsync(
    firstPromise: Promise<void>,
    handlers: ReadonlyArray<ElementHandler>,
    nextIdx: number,
    elObj: ElementImpl,
    isVoid: boolean,
    elemNs: string,
    rawTag: string,
    relTagEnd: number,
    siblingIndex: number,
    isRootElement: boolean,
    textHandlers: Array<(t: HtmlRewriterText) => void | Promise<void>> | null,
    commentHandlers: Array<(c: HtmlRewriterComment) => void | Promise<void>> | null
  ): Promise<void> {
    await firstPromise
    for (let k = nextIdx; k < handlers.length; k++) {
      const h = handlers[k]
      if (h.element) {
        const res = h.element(elObj)
        if (isThenable(res)) await res
      }
    }
    this.commitStartTag(
      elObj,
      isVoid,
      elemNs,
      rawTag,
      relTagEnd,
      siblingIndex,
      isRootElement,
      textHandlers,
      commentHandlers
    )
  }

  private commitStartTag(
    el: ElementImpl,
    isVoid: boolean,
    elemNs: string,
    rawTag: string,
    relTagEnd: number,
    siblingIndex: number,
    isRootElement: boolean,
    textHandlers: Array<(t: HtmlRewriterText) => void | Promise<void>> | null,
    commentHandlers: Array<(c: HtmlRewriterComment) => void | Promise<void>> | null
  ): void {
    // 1. Emit `before`
    if (el.beforeChunks) {
      for (let i = 0; i < el.beforeChunks.length; i++) this.out.push(el.beforeChunks[i])
    }

    // 2. Void / self-closing element: emit start tag (or replacement) + `after`, do not push onto stack!
    if (isVoid) {
      if (el.removed) {
        if (el.replacement !== undefined && el.replacement !== null) this.out.push(el.replacement)
      } else if (!el.removeKeepContent) {
        this.out.push(el.serializeStartTag())
      }
      if (el.afterChunks) {
        for (let i = 0; i < el.afterChunks.length; i++) this.out.push(el.afterChunks[i])
      }
      return
    }

    // 3. Non-void element
    let suppressChildren = false
    let suppressEndTag = el.removeKeepContent === true

    if (el.removed) {
      if (el.replacement !== undefined && el.replacement !== null) this.out.push(el.replacement)
      suppressChildren = true
      suppressEndTag = true
    } else if (el.innerContentReplaced) {
      if (!el.removeKeepContent) this.out.push(el.serializeStartTag())
      if (el.prependChunks) {
        for (let i = 0; i < el.prependChunks.length; i++) this.out.push(el.prependChunks[i])
      }
      if (el.innerContent !== undefined && el.innerContent !== null) this.out.push(el.innerContent)
      suppressChildren = true
    } else {
      if (!el.removeKeepContent) this.out.push(el.serializeStartTag())
      if (el.prependChunks) {
        for (let i = 0; i < el.prependChunks.length; i++) this.out.push(el.prependChunks[i])
      }
    }

    if (suppressChildren) {
      this.suppressedDepth++
    }
    const activeTh = suppressChildren ? null : textHandlers
    const activeCh = suppressChildren ? null : commentHandlers
    if (activeTh) this.activeTextHandlerCount += activeTh.length
    if (activeCh) this.activeCommentHandlerCount += activeCh.length

    this.stack.push({
      originalTagName: el.originalTagName,
      effectiveTagName: el.tagName,
      rawTag,
      tagNameEnd: relTagEnd,
      namespaceURI: elemNs,
      siblingIndex,
      isRootElement,
      childElementCount: 0,
      attrsCache: null,
      suppressChildren,
      suppressEndTag,
      removed: el.removed,
      appendChunks: el.removed ? null : el.appendChunks,
      afterChunks: el.afterChunks,
      endTagHandlers: el.removed ? null : el.endTagHandlers,
      textHandlers: activeTh,
      commentHandlers: activeCh
    })

    if (elemNs === NS_HTML && RAW_TEXT_ELEMENTS.has(el.originalTagName)) {
      this.rawTextTag = el.originalTagName
    }
  }

  // -------------------------------------------------------------------------
  // End Tag Parsing
  // -------------------------------------------------------------------------

  private parseEndTag(buf: string, len: number, lt: number): Promise<void> | null {
    const gt = buf.indexOf(">", lt + 2)
    if (gt === -1) {
      if (!this.isEof) {
        this.carry = buf.slice(lt)
        this.pos = len
        return null
      }
      if (this.suppressedDepth === 0) this.out.push(buf.slice(lt))
      this.pos = len
      return null
    }

    this.pos = gt + 1
    const rawEndTag = buf.slice(lt, gt + 1)

    // Extract end tag name
    let i = lt + 2
    while (i < gt && isTagNameChar(buf.charCodeAt(i))) i++
    const closeName = buf.slice(lt + 2, i).toLowerCase()

    // Find matching open frame on stack
    let matchIdx = -1
    for (let s = this.stack.length - 1; s >= 1; s--) {
      if (this.stack[s].originalTagName === closeName) {
        matchIdx = s
        break
      }
    }

    if (matchIdx === -1) {
      // Stray end tag — emit verbatim if not suppressed
      if (this.suppressedDepth === 0) this.out.push(rawEndTag)
      return null
    }

    // Implicitly close any unclosed inner elements above matchIdx
    while (this.stack.length - 1 > matchIdx) {
      const inner = this.stack.pop()!
      if (inner.suppressChildren) this.suppressedDepth--
      if (inner.textHandlers) this.activeTextHandlerCount -= inner.textHandlers.length
      if (inner.commentHandlers) this.activeCommentHandlerCount -= inner.commentHandlers.length
      if (this.suppressedDepth === 0) {
        if (!inner.removed && inner.appendChunks) {
          for (let k = 0; k < inner.appendChunks.length; k++) this.out.push(inner.appendChunks[k])
        }
        if (inner.afterChunks) {
          for (let k = 0; k < inner.afterChunks.length; k++) this.out.push(inner.afterChunks[k])
        }
      }
    }

    const frame = this.stack.pop()!
    if (frame.suppressChildren) this.suppressedDepth--
    if (frame.textHandlers) this.activeTextHandlerCount -= frame.textHandlers.length
    if (frame.commentHandlers) this.activeCommentHandlerCount -= frame.commentHandlers.length

    // If an ancestor is still suppressing us, emit nothing
    if (this.suppressedDepth > 0) return null

    // If this element itself was removed/replaced, only emit its `after` chunks
    if (frame.removed) {
      if (frame.afterChunks) {
        for (let k = 0; k < frame.afterChunks.length; k++) this.out.push(frame.afterChunks[k])
      }
      return null
    }

    // Fast path: no endTagHandlers and no append/after/rename/suppress
    if (
      !frame.endTagHandlers &&
      !frame.appendChunks &&
      !frame.afterChunks &&
      !frame.suppressEndTag &&
      frame.effectiveTagName === frame.originalTagName
    ) {
      this.out.push(rawEndTag)
      return null
    }

    // Emit element's `append` chunks
    if (frame.appendChunks) {
      for (let k = 0; k < frame.appendChunks.length; k++) this.out.push(frame.appendChunks[k])
    }

    // Run `onEndTag` handlers if present
    if (frame.endTagHandlers) {
      const endTagObj = new EndTagImpl(frame.effectiveTagName)
      for (let k = 0; k < frame.endTagHandlers.length; k++) {
        const res = frame.endTagHandlers[k](endTagObj)
        if (isThenable(res)) {
          return this.continueEndTagAsync(res, frame.endTagHandlers, k + 1, endTagObj, frame, rawEndTag)
        }
      }
      this.commitEndTag(endTagObj, frame, rawEndTag)
      return null
    }

    // Emit closing tag + `after` chunks
    if (!frame.suppressEndTag) {
      if (frame.effectiveTagName !== frame.originalTagName) {
        this.out.push(`</${frame.effectiveTagName}>`)
      } else {
        this.out.push(rawEndTag)
      }
    }
    if (frame.afterChunks) {
      for (let k = 0; k < frame.afterChunks.length; k++) this.out.push(frame.afterChunks[k])
    }
    return null
  }

  private async continueEndTagAsync(
    firstPromise: Promise<void>,
    handlers: ReadonlyArray<(e: HtmlRewriterEndTag) => void | Promise<void>>,
    nextIdx: number,
    endTagObj: EndTagImpl,
    frame: OpenElementFrame,
    rawEndTag: string
  ): Promise<void> {
    await firstPromise
    for (let k = nextIdx; k < handlers.length; k++) {
      const res = handlers[k](endTagObj)
      if (isThenable(res)) await res
    }
    this.commitEndTag(endTagObj, frame, rawEndTag)
  }

  private commitEndTag(endTagObj: EndTagImpl, frame: OpenElementFrame, rawEndTag: string): void {
    if (endTagObj.beforeChunks) {
      for (let k = 0; k < endTagObj.beforeChunks.length; k++) this.out.push(endTagObj.beforeChunks[k])
    }
    if (!frame.suppressEndTag && !endTagObj.removed) {
      if (endTagObj.name !== frame.originalTagName) {
        this.out.push(`</${endTagObj.name}>`)
      } else {
        this.out.push(rawEndTag)
      }
    }
    if (endTagObj.afterChunks) {
      for (let k = 0; k < endTagObj.afterChunks.length; k++) this.out.push(endTagObj.afterChunks[k])
    }
    if (frame.afterChunks) {
      for (let k = 0; k < frame.afterChunks.length; k++) this.out.push(frame.afterChunks[k])
    }
  }

  // -------------------------------------------------------------------------
  // Comments, DOCTYPE, CDATA (`<!...`)
  // -------------------------------------------------------------------------

  private parseBangMarkup(buf: string, len: number, lt: number): Promise<void> | null {
    const rem = len - lt

    // Need enough characters to distinguish `<!--`, `<!DOCTYPE`, `<![CDATA[`
    if (!this.isEof && rem < 9) {
      const prefix = buf.slice(lt).toUpperCase()
      if (
        "<!--".startsWith(prefix) ||
        "<!DOCTYPE".startsWith(prefix) ||
        "<![CDATA[".startsWith(prefix)
      ) {
        this.carry = buf.slice(lt)
        this.pos = len
        return null
      }
    }

    // 1. HTML Comment (`<!-- ... -->`)
    if (rem >= 4 && buf.charCodeAt(lt + 2) === 45 && buf.charCodeAt(lt + 3) === 45) {
      // Handle HTML5 short comments `<!-->` and `<!--->`
      if (rem >= 5 && buf.charCodeAt(lt + 4) === 62) {
        this.pos = lt + 5
        return this.emitComment("", buf.slice(lt, lt + 5))
      }
      if (rem >= 6 && buf.charCodeAt(lt + 4) === 45 && buf.charCodeAt(lt + 5) === 62) {
        this.pos = lt + 6
        return this.emitComment("", buf.slice(lt, lt + 6))
      }
      const closeIdx = buf.indexOf("-->", lt + 4)
      if (closeIdx === -1) {
        if (!this.isEof) {
          this.carry = buf.slice(lt)
          this.pos = len
          return null
        }
        const raw = buf.slice(lt)
        const body = buf.slice(lt + 4)
        this.pos = len
        return this.emitComment(body, raw)
      }
      const raw = buf.slice(lt, closeIdx + 3)
      const body = buf.slice(lt + 4, closeIdx)
      this.pos = closeIdx + 3
      return this.emitComment(body, raw)
    }

    // 2. DOCTYPE (`<!DOCTYPE ...>`)
    if (rem >= 9 && buf.slice(lt, lt + 9).toUpperCase() === "<!DOCTYPE") {
      const gt = buf.indexOf(">", lt + 9)
      if (gt === -1) {
        if (!this.isEof) {
          this.carry = buf.slice(lt)
          this.pos = len
          return null
        }
        if (this.suppressedDepth === 0) this.out.push(buf.slice(lt))
        this.pos = len
        return null
      }
      const raw = buf.slice(lt, gt + 1)
      this.pos = gt + 1
      if (this.suppressedDepth === 0) {
        this.out.push(raw)
        const dHandlers = this.plan.docDoctypeHandlers
        if (dHandlers.length > 0) {
          const dt = parseDoctype(raw)
          for (let i = 0; i < dHandlers.length; i++) {
            const res = dHandlers[i](dt)
            if (isThenable(res)) {
              return this.continueDoctypeAsync(res, dHandlers, i + 1, dt)
            }
          }
        }
      }
      return null
    }

    // 3. CDATA (`<![CDATA[...]]>`)
    if (rem >= 9 && buf.slice(lt, lt + 9) === "<![CDATA[") {
      const endCdata = buf.indexOf("]]>", lt + 9)
      if (endCdata === -1) {
        if (!this.isEof) {
          this.carry = buf.slice(lt)
          this.pos = len
          return null
        }
        if (this.suppressedDepth === 0) this.out.push(buf.slice(lt))
        this.pos = len
        return null
      }
      if (this.suppressedDepth === 0) this.out.push(buf.slice(lt, endCdata + 3))
      this.pos = endCdata + 3
      return null
    }

    // 4. Bogus comment / other `<!...>`
    const gt = buf.indexOf(">", lt + 2)
    if (gt === -1) {
      if (!this.isEof) {
        this.carry = buf.slice(lt)
        this.pos = len
        return null
      }
      if (this.suppressedDepth === 0) this.out.push(buf.slice(lt))
      this.pos = len
      return null
    }
    if (this.suppressedDepth === 0) this.out.push(buf.slice(lt, gt + 1))
    this.pos = gt + 1
    return null
  }

  private async continueDoctypeAsync(
    firstPromise: Promise<void>,
    handlers: ReadonlyArray<(d: HtmlRewriterDoctype) => void | Promise<void>>,
    nextIdx: number,
    dt: HtmlRewriterDoctype
  ): Promise<void> {
    await firstPromise
    for (let i = nextIdx; i < handlers.length; i++) {
      const res = handlers[i](dt)
      if (isThenable(res)) await res
    }
  }

  private emitComment(text: string, rawComment: string): Promise<void> | null {
    if (this.suppressedDepth > 0) return null

    const hasDocComments = this.plan.docCommentHandlers.length > 0
    if (this.activeCommentHandlerCount === 0 && !hasDocComments) {
      this.out.push(rawComment)
      return null
    }

    const handlers: Array<(c: HtmlRewriterComment) => void | Promise<void>> = []
    if (this.activeCommentHandlerCount > 0) {
      for (let i = 1; i < this.stack.length; i++) {
        const ch = this.stack[i].commentHandlers
        if (ch) {
          for (let j = 0; j < ch.length; j++) handlers.push(ch[j])
        }
      }
    }
    if (hasDocComments) {
      for (let i = 0; i < this.plan.docCommentHandlers.length; i++) {
        handlers.push(this.plan.docCommentHandlers[i])
      }
    }

    const commentObj = new CommentImpl(text, rawComment)
    for (let i = 0; i < handlers.length; i++) {
      const res = handlers[i](commentObj)
      if (isThenable(res)) {
        return this.continueCommentAsync(res, handlers, i + 1, commentObj)
      }
    }
    commentObj.emitTo(this.out)
    return null
  }

  private async continueCommentAsync(
    firstPromise: Promise<void>,
    handlers: ReadonlyArray<(c: HtmlRewriterComment) => void | Promise<void>>,
    nextIdx: number,
    commentObj: CommentImpl
  ): Promise<void> {
    await firstPromise
    for (let i = nextIdx; i < handlers.length; i++) {
      const res = handlers[i](commentObj)
      if (isThenable(res)) await res
    }
    commentObj.emitTo(this.out)
  }
}

// ===========================================================================
// Public `HTMLRewriter` Class
// ===========================================================================

const cloneHeadersWithoutContentLength = (src: Headers): Headers => {
  const out = new Headers()
  src.forEach((v, k) => {
    const lower = k.toLowerCase()
    if (lower === "content-length" || lower === "set-cookie") return
    out.append(k, v)
  })
  const setCookies: ReadonlyArray<string> =
    typeof (src as any).getSetCookie === "function"
      ? (src as any).getSetCookie()
      : src.get("set-cookie")
      ? [src.get("set-cookie")!]
      : []
  for (let i = 0; i < setCookies.length; i++) {
    out.append("set-cookie", setCookies[i])
  }
  return out
}

export class HTMLRewriter {
  private readonly rulesByTag = new Map<string, Array<CompiledRule>>()
  private readonly universalRules: Array<CompiledRule> = []
  private readonly docDoctypeHandlers: Array<(d: HtmlRewriterDoctype) => void | Promise<void>> = []
  private readonly docCommentHandlers: Array<(c: HtmlRewriterComment) => void | Promise<void>> = []
  private readonly docTextHandlers: Array<(t: HtmlRewriterText) => void | Promise<void>> = []
  private readonly docEndHandlers: Array<(e: HtmlRewriterDocumentEnd) => void | Promise<void>> = []
  private nextRuleOrder = 0

  on(selector: string, handlers: ElementHandler): this {
    if (!handlers || typeof handlers !== "object") {
      throw new TypeError("ElementHandler must be an object")
    }
    const compiled = compileSelectorList(selector)
    const order = this.nextRuleOrder++
    for (let i = 0; i < compiled.length; i++) {
      const sel = compiled[i]
      const rule: CompiledRule = { selector: sel, handler: handlers, order }
      if (sel.subjectTag !== null) {
        let list = this.rulesByTag.get(sel.subjectTag)
        if (!list) {
          list = []
          this.rulesByTag.set(sel.subjectTag, list)
        }
        list.push(rule)
      } else {
        this.universalRules.push(rule)
      }
    }
    return this
  }

  onDocument(handlers: DocumentHandler): this {
    if (!handlers || typeof handlers !== "object") {
      throw new TypeError("DocumentHandler must be an object")
    }
    if (typeof handlers.doctype === "function") {
      this.docDoctypeHandlers.push(handlers.doctype.bind(handlers))
    }
    if (typeof handlers.comments === "function") {
      this.docCommentHandlers.push(handlers.comments.bind(handlers))
    }
    if (typeof handlers.text === "function") {
      this.docTextHandlers.push(handlers.text.bind(handlers))
    }
    if (typeof handlers.end === "function") {
      this.docEndHandlers.push(handlers.end.bind(handlers))
    }
    return this
  }

  private buildPlan(): RewriterPlan {
    return {
      rulesByTag: this.rulesByTag,
      universalRules: this.universalRules,
      hasAnyElementRules: this.rulesByTag.size > 0 || this.universalRules.length > 0,
      docDoctypeHandlers: this.docDoctypeHandlers,
      docCommentHandlers: this.docCommentHandlers,
      docTextHandlers: this.docTextHandlers,
      docEndHandlers: this.docEndHandlers
    }
  }

  transform(response: Response): Response {
    if (!response || typeof response !== "object") {
      throw new TypeError("HTMLRewriter.transform() expects a Response")
    }
    if (response.bodyUsed) {
      throw new TypeError("Body has already been used.")
    }

    const status = response.status
    const statusText = response.statusText
    const headers = cloneHeadersWithoutContentLength(response.headers)
    const plan = this.buildPlan()
    const isNullBodyStatus = NULL_BODY_STATUSES.has(status)

    // Fast Path 1: Buffered string Response (`new Response("<html>...")`)
    // Runs 100% synchronously when all handlers are synchronous (zero ReadableStream,
    // zero TextEncoder/TextDecoder, hits C-NIF http.sendWebResponse in Gateway.ts!).
    const rawText: unknown = (response as any).__beamflareRawText
    const isMarkedStream = Boolean((response as any).__beamflareStream)
    if (typeof rawText === "string" && !isMarkedStream) {
      try {
        Object.defineProperty(response, "bodyUsed", {
          value: true,
          writable: true,
          enumerable: true,
          configurable: true
        })
      } catch {}

      const session = new RewriterSession(plan)
      const pending = session.feed(rawText, true)
      if (pending === null) {
        const out = session.takeOutput()
        return new Response(isNullBodyStatus && out.length === 0 ? null : out, {
          status,
          statusText,
          headers
        })
      }

      // Async handler fired on buffered input: emit via ReadableStream once resolved
      const enc = new TextEncoder()
      const stream = new ReadableStream<Uint8Array>({
        async start(controller) {
          try {
            await pending
            const out = session.takeOutput()
            if (out.length > 0) controller.enqueue(enc.encode(out))
            controller.close()
          } catch (err) {
            controller.error(err)
          }
        }
      })
      return new Response(stream, { status, statusText, headers })
    }

    // Fast Path 2: Null-body Response (e.g. `new Response(null, { status: 204 })`)
    const body = response.body
    if (body === null || body === undefined) {
      const session = new RewriterSession(plan)
      const pending = session.feed("", true)
      if (pending === null) {
        const out = session.takeOutput()
        return new Response(isNullBodyStatus || out.length === 0 ? null : out, {
          status,
          statusText,
          headers
        })
      }
      const enc = new TextEncoder()
      const stream = new ReadableStream<Uint8Array>({
        async start(controller) {
          try {
            await pending
            const out = session.takeOutput()
            if (out.length > 0) controller.enqueue(enc.encode(out))
            controller.close()
          } catch (err) {
            controller.error(err)
          }
        }
      })
      return new Response(stream, { status, statusText, headers })
    }

    // Streaming Path: Progressive chunk-by-chunk ReadableStream transformation!
    const reader = body.getReader()
    const decoder = new TextDecoder("utf-8")
    const encoder = new TextEncoder()
    const session = new RewriterSession(plan)

    const outStream = new ReadableStream<Uint8Array>({
      async pull(controller) {
        try {
          while (true) {
            const { done, value } = await reader.read()
            if (done) {
              const tail = decoder.decode()
              const pending = session.feed(tail, true)
              if (pending !== null) await pending
              const finalOut = session.takeOutput()
              if (finalOut.length > 0) {
                controller.enqueue(encoder.encode(finalOut))
              }
              controller.close()
              return
            }

            const rawChunk: unknown = value
            const str =
              typeof rawChunk === "string"
                ? rawChunk
                : rawChunk instanceof Uint8Array
                ? decoder.decode(rawChunk, { stream: true })
                : rawChunk instanceof ArrayBuffer
                ? decoder.decode(new Uint8Array(rawChunk), { stream: true })
                : decoder.decode(new Uint8Array(rawChunk as any), { stream: true })

            const pending = session.feed(str, false)
            if (pending !== null) await pending
            const produced = session.takeOutput()
            if (produced.length > 0) {
              controller.enqueue(encoder.encode(produced))
              return
            }
          }
        } catch (err) {
          try {
            await reader.cancel(err)
          } catch {}
          controller.error(err)
        }
      },
      async cancel(reason) {
        try {
          await reader.cancel(reason)
        } catch {}
      }
    })

    return new Response(outStream, {
      status,
      statusText,
      headers
    })
  }
}