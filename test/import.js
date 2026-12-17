const test = require('brittle')
const b4a = require('b4a')
const Corestore = require('corestore')
const Bee = require('../')
const { create } = require('./helpers')

const MAX_BYTES = 1024 * 1024

function key(i) {
  return b4a.from(i.toString(16).padStart(8, '0'), 'hex')
}

async function entries(bee) {
  const out = []
  for await (const e of bee.createReadStream()) out.push([e.key, e.value])
  return out
}

async function twoBatches(t) {
  const storage = await t.tmp()
  const source = new Bee(new Corestore(storage))
  await source.ready()
  const w1 = source.write()
  w1.tryPut(b4a.from('a'), b4a.from('1'))
  w1.tryPut(b4a.from('b'), b4a.from('2'))
  await w1.flush()
  const firstLength = source.core.length
  const w2 = source.write()
  w2.tryPut(b4a.from('c'), b4a.from('3'))
  await w2.flush()
  await source.close()
  return { storage, firstLength }
}

test('import copies compat entries and reopens independently', async function (t) {
  const expected = [
    [b4a.from('a'), b4a.alloc(0)],
    [b4a.from('b'), null],
    [b4a.from('c'), b4a.from([0, 255, 1, 2])],
    [b4a.from('d'), b4a.alloc(2048, 0xab)]
  ]

  const source = new Bee(new Corestore(await t.tmp()), { t: 5 })
  await source.ready()
  const w = source.write({ compat: true })
  for (const [k, v] of expected) w.tryPut(k, v)
  await w.flush()
  const sourceKey = source.head().key

  const storage = await t.tmp()
  const destination = new Bee(new Corestore(storage))
  await destination.ready()
  const importing = destination.import(source)
  source.move({ length: 0 })
  await importing

  t.alike(await entries(destination), expected, 'copies the selected version')
  t.is(source.head().length, 0, 'source remains moved')
  t.is(b4a.equals(destination.head().key, sourceKey), false, 'uses its own core')
  const head = destination.head()
  await destination.close()
  await source.close()

  const reopened = new Bee(new Corestore(storage))
  t.teardown(() => reopened.close())
  await reopened.ready()
  t.alike(await entries(reopened), expected, 'reopens without the source')
  t.alike(reopened.head(), head, 'keeps the imported head')
})

test('import pins unopened checkouts and pending undos', async function (t) {
  const first = [
    [b4a.from('a'), b4a.from('1')],
    [b4a.from('b'), b4a.from('2')]
  ]

  for (const kind of ['checkout', 'undo']) {
    const { storage, firstLength } = await twoBatches(t)
    const destination = await create(t)
    await destination.ready()

    const source = new Bee(new Corestore(storage))
    t.teardown(() => source.close())
    const view = kind === 'checkout' ? source.checkout({ length: firstLength }) : source.undo(1)
    t.teardown(() => view.close())
    if (kind === 'checkout') t.is(view.head().key, null, 'checkout core is not open')
    else t.is(view.head(), null, 'undo has not selected a version')

    await destination.import(view)

    t.alike(await entries(destination), first, kind + ': copies the selected version')
    t.is((await source.get(b4a.from('c'))).value.toString(), '3', kind + ': source stays latest')
    t.is((await view.get(b4a.from('a'))).value.toString(), '1', kind + ': caller view stays usable')
  }
})

test('import bounds ordinary write batches by count and raw bytes', async function (t) {
  const source = await create(t)
  await source.ready()
  const w = source.write()
  for (let i = 0; i < 1024; i++) w.tryPut(key(i), b4a.from('v'))
  w.tryPut(key(1024), b4a.alloc(MAX_BYTES / 2 - 4, 0x11))
  w.tryPut(key(1025), b4a.alloc(MAX_BYTES / 2 - 4, 0x22))
  w.tryPut(key(1026), b4a.from('v'))
  w.tryPut(key(1027), b4a.alloc(MAX_BYTES, 0x33))
  w.tryPut(key(1028), b4a.from('v'))
  w.tryPut(key(1029), b4a.from('v'))
  await w.flush()

  const destination = await create(t)
  await destination.import(source)

  // 1,024 small entries hit the count cap, two entries fill exactly 1 MiB raw
  // bytes and a tiny entry overflows them, an oversized entry flushes alone,
  // and two trailing entries form a small tail.
  const prefixes = []
  for await (const change of destination.createChangesStream()) {
    const view = destination.checkout(change.head)
    prefixes.push((await entries(view)).length)
    await view.close()
  }
  prefixes.reverse()
  t.alike(prefixes, [1024, 1026, 1027, 1028, 1030], 'matches the batch caps')
})

test('import propagates destination append failures after partial progress', async function (t) {
  const source = await create(t)
  await source.ready()
  const w = source.write()
  for (let i = 0; i < 2050; i++) w.tryPut(key(i), b4a.from('v'))
  await w.flush()

  const destination = await create(t)
  await destination.ready()
  const core = destination.context.getLocalContext().core
  const append = core.append
  const fault = new Error('append failed')
  let appends = 0
  core.append = function (...args) {
    return ++appends === 2 ? Promise.reject(fault) : append.apply(this, args)
  }

  let err = null
  try {
    await destination.import(source)
  } catch (e) {
    err = e
  } finally {
    core.append = append
  }

  t.is(err, fault, 'rethrows the original append error')
  t.is(appends, 2, 'stops at the second batch')
  t.ok(destination.head().length > 0, 'keeps the completed batch')
  t.is((await destination.get(key(0))).value.toString(), 'v', 'partial destination is readable')
  t.is(source.closed || destination.closed, false, 'caller bees stay open')

  const retry = await create(t)
  await retry.import(source)
  t.is((await retry.get(key(2049))).value.toString(), 'v', 'retry copies the whole source')
})

test('import rejects invalid destinations without writing', async function (t) {
  const source = await create(t)
  await source.ready()
  const w = source.write()
  w.tryPut(b4a.from('a'), b4a.from('1'))
  await w.flush()

  await t.exception(source.import(source), /itself/, 'rejects the same bee')

  const readOnly = source.snapshot()
  t.teardown(() => readOnly.close())
  await t.exception(readOnly.import(source), /writable/, 'rejects a read-only destination')

  const sharedStore = new Corestore(await t.tmp())
  const a = new Bee(sharedStore)
  const b = new Bee(sharedStore)
  t.teardown(() => a.close())
  t.teardown(() => b.close())
  await a.ready()
  await b.ready()
  await t.exception(b.import(a), /core/, 'rejects a destination on the source core')

  const used = await create(t)
  await used.ready()
  const w2 = used.write()
  w2.tryPut(b4a.from('b'), b4a.from('2'))
  await w2.flush()
  await t.exception(used.import(source), /genesis/, 'rejects a populated destination')
  used.move({ length: 0 })
  await t.exception(used.import(source), /fresh|blocks/, 'rejects a rewound destination')

  const foreign = await create(t)
  await foreign.ready()
  foreign.move({ key: source.core.key, length: 0, writable: true })
  await t.exception(foreign.import(source), /local core/, 'rejects a non-local destination')

  t.is((await source.get(b4a.from('a'))).value.toString(), '1', 'source stays readable')
  t.is(source.closed, false, 'source stays open')
})

test('import rejects a source checkout sharing enabled mappings with the destination', async function (t) {
  const store = new Corestore(await t.tmp())
  const destination = new Bee(store, { mappings: true })
  t.teardown(() => destination.close())
  await destination.ready()

  const otherCore = store.get({ name: 'other' })
  const other = new Bee(store, { core: otherCore, view: true })
  t.teardown(() => other.close())
  await other.ready()
  const w = other.write()
  w.tryPut(b4a.from('a'), b4a.from('1'))
  await w.flush()

  const source = destination.checkout({ key: otherCore.key, length: otherCore.length })
  t.teardown(() => source.close())
  await source.ready()

  const otherLength = otherCore.length
  const destinationHead = destination.head()

  await t.exception(destination.import(source), /mapping/, 'rejects shared enabled mappings')

  t.is(destination.core.length, 0, 'appends nothing to the destination core')
  t.alike(destination.head(), destinationHead, 'keeps the destination head')
  t.is(otherCore.length, otherLength, 'appends nothing to the source core')
  t.is((await other.get(b4a.from('a'))).value.toString(), '1', 'source stays readable')
})

test('import supports independent trees with mappings enabled', async function (t) {
  const source = new Bee(new Corestore(await t.tmp()), { mappings: true })
  t.teardown(() => source.close())
  await source.ready()
  const w = source.write()
  w.tryPut(b4a.from('a'), b4a.from('1'))
  await w.flush()

  const destination = new Bee(new Corestore(await t.tmp()), { mappings: true })
  t.teardown(() => destination.close())
  await destination.ready()

  await destination.import(source)
  t.is((await destination.get(b4a.from('a'))).value.toString(), '1', 'copies entries')
})

test('import leaves a fresh destination empty for an empty source', async function (t) {
  const source = await create(t)
  const destination = await create(t)
  await destination.ready()
  await destination.import(source)
  t.is(destination.core.length, 0, 'appends no blocks')
  t.is(destination.head().length, 0, 'destination stays empty')
})
