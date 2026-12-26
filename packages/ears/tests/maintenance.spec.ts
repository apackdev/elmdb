import { afterEach, describe, expect, it } from 'vitest';
import {
  createEarsEngine,
  EarsError,
  type AfterClock,
  type AutoMaintainOptions,
  type CrossProcessWakeSource,
  type EarsDatabase,
  type EarsEngine,
  type Schema,
} from '../src/index.ts';
import { createTemporaryDatabases, openDatabase } from '../src/database/index.ts';

const emb = { kind: 'vector', fields: ['title'], dims: 2 } as const;
const withIndexes = (vectors: Record<string, typeof emb>): Schema => ({
  types: { Doc: { fields: { title: { type: 'string' } }, indexes: { ...vectors, byRefs: { kind: 'rank', relations: ['refs'] } } } },
  relations: { refs: { cardinality: 'manyToMany', endpoints: [{ source: 'Doc', target: 'Doc' }] } },
});
const schema = withIndexes({ emb });

const temps = createTemporaryDatabases();
const others: EarsDatabase[] = [];
afterEach(() => {
  for (const database of others.splice(0)) database.close();
  temps.disposeAll();
});

/** Another handle on the database at `path`. */
function openAgain(path: string): EarsDatabase {
  const database = openDatabase({ path });
  others.push(database);
  return database;
}

interface Timer {
  readonly dueMs: number;
  readonly background: boolean;
  readonly run: () => void;
}

/** A clock whose timers a test can look at. */
function createClock() {
  let nowMs = 0;
  const timers = new Set<Timer>();
  const clock: AfterClock = {
    now: () => nowMs,
    after(delayMs, run, background = false) {
      const timer = { dueMs: nowMs + delayMs, background, run };
      timers.add(timer);
      return () => timers.delete(timer);
    },
  };
  const next = (): Timer | undefined => [...timers].sort((a, b) => a.dueMs - b.dueMs)[0];
  return {
    clock,
    /** How long until each timer fires, and whether it keeps the process alive. */
    waits: () => [...timers].map(timer => `${timer.dueMs - nowMs}${timer.background ? ' in the background' : ''}`),
    /** Fires the next timer. */
    fire() {
      const timer = next()!;
      timers.delete(timer);
      nowMs = Math.max(nowMs, timer.dueMs);
      timer.run();
    },
    /** Fires timers until none is left, or until one is due after `ms`. Returns how many. */
    settle(ms = 1_000): number {
      const end = nowMs + ms;
      let fired = 0;
      for (let timer = next(); timer !== undefined && timer.dueMs <= end; timer = next()) {
        this.fire();
        if (++fired > 1_000) throw new Error('maintenance does not come to rest');
      }
      return fired;
    },
  };
}

function createWake() {
  const listeners = new Set<() => void>();
  let subscriptions = 0;
  const source: CrossProcessWakeSource = {
    subscribe(onWake) {
      subscriptions++;
      listeners.add(onWake);
      return () => listeners.delete(onWake);
    },
  };
  return {
    source,
    wake: () => { for (const listener of [...listeners]) listener(); },
    get listening() { return listeners.size; },
    get subscriptions() { return subscriptions; },
  };
}

function hasWork(database: EarsDatabase): boolean {
  return database.indexStatus().some(({ state, pendingCount, rankResidualL1 }) =>
    state !== 'ready' || (pendingCount ?? 0) > 0 || (rankResidualL1 ?? 0) > 0);
}

/** Leaves work for the vector index. */
function writeVector(engine: EarsEngine): void {
  engine.setEmbeddings('emb', engine.create('Doc', { title: 'a' }), [[1, 0]]);
}

describe('autoMaintain', () => {
  function open(autoMaintain: AutoMaintainOptions = {}, crossProcessWake: CrossProcessWakeSource | false = false) {
    const time = createClock();
    const { database, path } = temps.open({ schema });
    const engine = createEarsEngine({ database, clock: time.clock, crossProcessWake, autoMaintain: { activeDelayMs: 1, ...autoMaintain } });
    time.settle();
    expect(hasWork(database)).toBe(false);
    return { time, database, path, engine };
  }

  it('does the work that a commit leaves, whichever engine on the handle or raw call made it', () => {
    const { time, database } = open();
    const sibling = createEarsEngine({ database, clock: time.clock, crossProcessWake: false });
    sibling.create('Doc', { title: 'a' }, 'a');
    sibling.create('Doc', { title: 'b' }, 'b');
    const writes: Record<string, () => void> = {
      'another engine writes vectors': () => sibling.setEmbeddings('emb', 'a', [[1, 0]]),
      'another engine links': () => { sibling.link('a', 'refs', 'b'); },
      'another engine runs a unit': () => { sibling.transact(() => sibling.setEmbeddings('emb', 'b', [[0, 1]])); },
      'the handle writes vectors': () => database.setEmbeddings('emb', 'a', [[0, 1]]),
      'the handle runs a unit': () => { database.transact(() => sibling.link('b', 'refs', 'a')); },
      'another engine declares an index': () => {
        sibling.admin.setSchema(withIndexes({ emb, again: emb }));
        sibling.setEmbeddings('again', 'a', [[0, 1]]);
      },
    };
    for (const [name, write] of Object.entries(writes)) {
      write();
      expect(hasWork(database), name).toBe(true);
      time.settle();
      expect(hasWork(database), name).toBe(false);
      expect(time.waits(), name).toEqual([]);
    }
  });

  it('is not woken by a unit that wrote nothing, a counter, a cursor or maintenance itself', () => {
    const { time, engine, database } = open();
    engine.transact(() => engine.get('nobody'));
    expect(() => engine.transact(() => {
      writeVector(engine);
      throw new Error('undo');
    })).toThrow('undo');
    database.setCounter('c', 5);
    database.nextCounter('c');
    engine.admin.resetCursor('nobody');
    engine.admin.driveBackgroundWork();
    engine.admin.flush();
    engine.admin.rebuild();
    expect(time.waits()).toEqual([]);
  });

  it('does the work that another handle or process left when it hears of the commit, without keeping the process alive', () => {
    const wake = createWake();
    const { time, engine, database, path } = open({}, wake.source);
    const elsewhere = createEarsEngine({ database: openAgain(path) });
    writeVector(elsewhere);
    expect(time.waits()).toEqual([]);
    wake.wake();
    wake.wake();
    expect(time.waits()).toEqual(['1 in the background']);
    time.fire();
    expect(hasWork(database)).toBe(false);
    time.settle();

    // Nothing is left to do, so the slice doesn't take the write lock.
    let slices = 0;
    const drive = database.driveBackgroundWork.bind(database);
    database.driveBackgroundWork = max => { slices++; return drive(max); };
    elsewhere.create('Doc', { title: 'b' });
    elsewhere.admin.driveBackgroundWork();
    while (hasWork(database)) elsewhere.admin.driveBackgroundWork();
    wake.wake();
    expect(time.settle()).toBe(1);
    expect(slices).toBe(0);

    // A watch shares the subscription, and closing ends it.
    const watch = engine.watch(() => engine.query.of('Doc').count(), () => {});
    expect(wake.subscriptions).toBe(1);
    watch.stop();
    expect(wake.listening).toBe(1);
    engine.admin.close();
    expect(wake.listening).toBe(0);
    expect(time.waits()).toEqual([]);
  });

  it('hears of another handle by itself', async () => {
    const { database, path } = temps.open({ schema });
    createEarsEngine({ database, autoMaintain: { activeDelayMs: 1 } });
    const elsewhere = createEarsEngine({ database: openAgain(path) });
    writeVector(elsewhere);
    expect(elsewhere.admin.stats().hnswPendingCount > 0).toBe(true);
    await expect.poll(() => hasWork(database), { timeout: 5_000 }).toBe(false);
  });

  it('starts after the read or the unit that it is created in', () => {
    for (const scope of ['read', 'transact'] as const) {
      const wake = createWake();
      const { database } = temps.open({ schema });
      writeVector(createEarsEngine({ database }));
      const time = createClock();
      const errors: EarsError[] = [];
      database[scope](() => {
        createEarsEngine({
          database, clock: time.clock, crossProcessWake: wake.source, autoMaintain: { onError: error => errors.push(error) },
        });
      });
      expect(wake.listening).toBe(1);
      time.settle();
      expect(hasWork(database)).toBe(false);
      expect(errors).toEqual([]);
    }
  });

  it('without crossProcessWake, looks for work when the application asks what was committed elsewhere', () => {
    const { time, engine, database, path } = open();
    const elsewhere = createEarsEngine({ database: openAgain(path) });
    for (const ask of [() => engine.admin.changedElsewhere(), () => engine.watches.catchUpCrossProcess()]) {
      writeVector(elsewhere);
      time.settle();
      expect(hasWork(database)).toBe(true);
      ask();
      time.settle();
      expect(hasWork(database)).toBe(false);
    }
  });

  it('waits from a replacement of the database until it is adopted, and then does its work', () => {
    const source = temps.open({ schema });
    writeVector(createEarsEngine({ database: source.database }));
    source.database.close();
    const wake = createWake();
    const errors: EarsError[] = [];
    const { time, engine, database, path } = open({ onError: error => errors.push(error) }, wake.source);
    createEarsEngine({ database: openAgain(path) }).admin.replaceWith(source.path);
    wake.wake();
    time.settle();
    expect(time.waits()).toEqual([]);
    expect(errors).toEqual([]);

    expect(engine.admin.adoptReplacement(engine.admin.replacedElsewhere()!)).toBe(true);
    expect(hasWork(database)).toBe(true);
    time.settle();
    expect(hasWork(database)).toBe(false);
  });

  it('tries again after a failure, less and less often, until it succeeds', () => {
    const wake = createWake();
    const errors: EarsError[] = [];
    const { time, engine, database } = open({ onError: error => errors.push(error) }, wake.source);
    const drive = database.driveBackgroundWork.bind(database);
    let failing = true;
    database.driveBackgroundWork = max => {
      if (failing) throw new EarsError('DATABASE_LOCKED', 'someone else writes');
      return drive(max);
    };
    writeVector(engine);
    expect(time.waits()).toEqual(['1']);
    for (const waitMs of [50, 100, 200, 400, 800, 1_600, 3_200, 6_400, 12_800, 25_600, 30_000, 30_000]) {
      time.fire();
      expect(time.waits()).toEqual([`${waitMs} in the background`]);
    }
    expect(errors.map(({ code }) => code)).toEqual(Array(12).fill('DATABASE_LOCKED'));
    // Others may commit all the time, and don't shorten the wait. A commit here does, once.
    wake.wake();
    expect(time.waits()).toEqual(['30000 in the background']);
    writeVector(engine);
    expect(time.waits()).toEqual(['1']);
    time.fire();
    expect(time.waits()).toEqual(['30000 in the background']);

    failing = false;
    time.fire();
    expect(hasWork(database)).toBe(false);
    time.settle();
    expect(time.waits()).toEqual([]);

    // The next failure is the first again.
    failing = true;
    writeVector(engine);
    time.fire();
    expect(time.waits()).toEqual(['50 in the background']);
    engine.admin.close();
    expect(time.waits()).toEqual([]);
  });

  it('tries again no later than the idle interval', () => {
    const { time, engine, database } = open({ idleIntervalMs: 70, onError: () => {} });
    expect(time.waits()).toEqual(['70 in the background']);
    database.driveBackgroundWork = () => { throw new EarsError('DATABASE_LOCKED', 'someone else writes'); };
    writeVector(engine);
    for (const waitMs of [50, 70, 70]) {
      time.fire();
      expect(time.waits()).toEqual([`${waitMs} in the background`]);
    }
  });
});
