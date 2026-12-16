const b4a = require('b4a')

class Mappings {
  constructor({ disabled = false } = {}) {
    this.disabled = disabled
    this.known = new Map()
    this.reverse = new Map()
    this.unmapped = new Set()
    this.dirty = false
    this._flushed = null
  }

  resolve(key) {
    if (this.known.size === 0) return key
    const known = this.known.get(b4a.toString(key, 'hex'))
    return known === undefined ? key : known
  }

  unresolve(key) {
    if (this.reverse.size === 0) return key
    const from = this.reverse.get(b4a.toString(key, 'hex'))
    return from === undefined ? key : from
  }

  add(mappings, { persisted = false } = {}) {
    if (this.disabled) return
    for (const { from, to } of mappings) {
      if (b4a.equals(from, to)) continue
      const hex = b4a.toString(from, 'hex')
      if (this.known.has(hex) || this.unmapped.has(hex)) continue
      this.known.set(hex, to)
      this.reverse.set(b4a.toString(to, 'hex'), from)
      this._flushed = null
      if (!persisted) this.dirty = true
    }
  }

  // reverse is kept so loaded pointers still write the original key
  unmap(from) {
    const hex = b4a.toString(from, 'hex')
    if (!this.known.delete(hex)) return
    this.unmapped.add(hex)
    this._flushed = null
    this.dirty = true
  }

  flush() {
    this.dirty = false
    if (this.known.size === 0) return null

    if (this._flushed === null) {
      this._flushed = []
      for (const [hex, to] of this.known) this._flushed.push({ from: b4a.from(hex, 'hex'), to })
    }

    return this._flushed
  }
}

module.exports = Mappings
