const b4a = require('b4a')

const MAX_ENTRIES = 1024
const MAX_BYTES = 1024 * 1024

module.exports = async function importEntries(destination, source) {
  if (destination === source) throw new Error('Cannot import a bee into itself')

  // Capture a pending undo before ready() clears it. Selected sources, including
  // unopened checkouts, are pinned immediately; only unselected sources wait.
  const unbatch = source.unbatch
  if (!source.root) await source.ready()
  const pinned = unbatch > 0 ? source.undo(unbatch) : source.snapshot()

  let batch = null
  let entries = 0
  let bytes = 0

  try {
    if (sharesEnabledMappings(destination, pinned)) {
      throw new Error('Import destination and source must not share enabled core mappings')
    }

    await destination.ready()

    if (!destination.writable) throw new Error('Import destination must be writable')

    const context = destination.context
    const assigned = context.local
    await assigned.ready()

    const head = destination.head()
    if (head.length !== 0) throw new Error('Import destination must be a genesis bee')

    if (!b4a.equals(head.key, assigned.key)) {
      throw new Error('Import destination must be rooted in its local core')
    }

    // getLocalContext() returns this context only when the local key resolves to
    // the active core, so context.core is the writer target.
    if (!b4a.equals(context.mappings.resolve(assigned.key), assigned.key)) {
      throw new Error('Import destination must write to its local core')
    }
    if (!context.core.writable) throw new Error('Import destination must be writable')
    if (context.core.length !== 0) {
      throw new Error('Import destination must be a fresh bee with no blocks')
    }

    // A checkout can select a root before its core has opened, so open the core
    // before reading the pinned head, then materialise any pending undo.
    await pinned.ready()
    await pinned.bootstrap(pinned.config)
    if (b4a.equals(context.core.key, pinned.head().key)) {
      throw new Error('Import destination must use a core distinct from the source')
    }

    for await (const entry of pinned.createReadStream()) {
      const value = entry.value
      const size = entry.key.byteLength + (value === null ? 0 : value.byteLength)

      if (batch !== null && (entries >= MAX_ENTRIES || bytes + size > MAX_BYTES)) {
        await batch.flush()
        batch = null
        entries = 0
        bytes = 0
      }

      if (batch === null) batch = destination.write()
      batch.tryPut(entry.key, value)
      entries++
      bytes += size
    }

    if (batch !== null) await batch.flush()
  } finally {
    if (batch !== null && !batch.closed) await batch.close()
    await pinned.close()
  }
}

function sharesEnabledMappings(destination, source) {
  const mappings = destination.context.mappings
  return !mappings.disabled && mappings === source.context.mappings
}
