import { compile } from '@dafengzhen/derivative-matcher';

import type {
  AsyncMiddleware,
  DispatchFailure,
  DispatchResult,
  EmitArgs,
  EmitOptions,
  EventBusOptions,
  EventBusPlatform,
  EventContext,
  EventMap,
  EventPattern,
  Listener,
  ListenerOptions,
  Middleware,
  MiddlewareOptions,
  Observer,
  ObserverOptions,
  SubscriptionOptions,
  Unsubscribe,
  WaitForOptions,
} from './types.js';

import { EventScope } from './event-scope.js';
import { abortReason, onAbort } from './lifecycle.js';
import { createPlatform } from './platform.js';

interface Dispatch<E extends object> {
  delivered: number;
  readonly errors: DispatchFailure<E>[];
  readonly event: EventContext<E>;
  readonly generation: number;
  readonly listeners: ListenerEntry<E>[];
  readonly middleware: MiddlewareEntry<E>[];
  pending?: RetainedEvent<E>;
}

interface ListenerEntry<E extends object> {
  active: boolean;
  readonly filter?: ObserverOptions<E>['filter'];
  readonly handler: Observer<E>;
  readonly matches?: (type: keyof E) => boolean;
  off: Unsubscribe;
  readonly once: boolean;
  readonly order: number;
  readonly priority: number;
}

interface MiddlewareEntry<E extends object> {
  active: boolean;
  readonly async: boolean;
  readonly handler: AsyncMiddleware<E> | Middleware<E>;
  readonly matches: (type: keyof E) => boolean;
  off: Unsubscribe;
}

interface RetainedEvent<E extends object> {
  readonly event: EventContext<E>;
  readonly untilDelivered: boolean;
}

/** Explicit subscriptions, deterministic delivery, and instance-owned lifecycle. */
export class EventBus<E extends object = EventMap> {
  get disposed(): boolean {
    return this.lifecycle.signal.aborted;
  }
  private eventId = 0;
  private readonly exact = new Map<keyof E, Set<ListenerEntry<E>>>();
  private generation = 0;
  private readonly lifecycle: AbortController;
  private readonly middleware = new Set<MiddlewareEntry<E>>();
  private readonly observers = new Set<ListenerEntry<E>>();
  private readonly options: EventBusOptions<E>;
  private readonly platform: EventBusPlatform;
  private readonly retained = new Map<keyof E, RetainedEvent<E>>();
  private sequence = 0;

  private readonly waits = new Set<(reason: unknown) => void>();

  constructor(options: EventBusOptions<E> = {}) {
    const retainedLimit = options.retainedLimit ?? 100;
    if (!Number.isSafeInteger(retainedLimit) || retainedLimit < 0) {
      throw new RangeError('retainedLimit must be a nonnegative safe integer.');
    }
    this.options = { ...options, retainedLimit };
    this.platform = createPlatform(options.platform);
    this.lifecycle = this.platform.createAbortController();
  }

  /** Remove subscriptions, middleware and retained data; reject pending waitFor calls. */
  clear(): void {
    this.generation += 1;
    for (const fail of this.waits) {
      fail(this.platform.createError('EventBus was cleared', 'AbortError'));
    }
    for (const entries of this.exact.values()) {
      for (const entry of entries) {
        entry.off();
      }
    }
    for (const entry of this.observers) {
      entry.off();
    }
    for (const entry of this.middleware) {
      entry.off();
    }
    this.clearRetained();
  }

  /** Forget retained data without removing subscriptions. Omit type to forget all. */
  clearRetained(type?: keyof E): void {
    if (type === undefined) {
      this.retained.clear();
    } else {
      this.retained.delete(type);
    }
  }

  dispose(): void {
    if (!this.disposed) {
      this.lifecycle.abort(this.platform.createError('The operation was aborted', 'AbortError'));
      this.clear();
    }
  }

  /** Synchronous delivery. Async handlers are an error; use emitAsync for them. */
  emit(...args: EmitArgs<E>): DispatchResult<E> {
    const state = this.prepare(args);
    if (state.middleware.some((entry) => entry.async)) {
      throw new TypeError('Async middleware registered for this event: use emitAsync().');
    }
    this.runSync(state, 0, () => {
      state.pending = this.retain(state.event, args[2]?.retain);
      for (const entry of state.listeners) {
        if (this.halted(state)) {
          break;
        }
        this.invokeSync(entry, state, 'listener');
      }
    });
    return this.finish(state);
  }

  /** Sequential delivery, awaiting each listener and middleware before continuing. */
  async emitAsync(...args: EmitArgs<E>): Promise<DispatchResult<E>> {
    const state = this.prepare(args);
    const run = async (index: number): Promise<void> => {
      if (this.halted(state)) {
        return;
      }
      const entry = state.middleware[index];
      if (!entry) {
        state.pending = this.retain(state.event, args[2]?.retain);
        for (const listener of state.listeners) {
          if (this.halted(state)) {
            break;
          }
          if (!this.startListener(listener, state, 'listener')) {
            continue;
          }
          try {
            await listener.handler(state.event);
          } catch (error) {
            this.failure(state, error, 'listener');
          }
        }
        return;
      }
      if (!entry.active) {
        return run(index + 1);
      }
      let called = false;
      let open = true;
      let downstream: Promise<void> | undefined;
      try {
        await entry.handler(state.event, () => {
          if (called || !open) {
            throw new Error('next() must be called once, before middleware completes.');
          }
          called = true;
          downstream = run(index + 1);
          return downstream;
        });
      } catch (error) {
        this.failure(state, error, 'middleware');
      } finally {
        open = false;
        // Drain next() even when middleware forgot to await it.
        await downstream;
      }
    };
    await run(0);
    return this.finish(state);
  }

  listenerCount(type?: keyof E): number {
    if (type !== undefined) {
      return (
        (this.exact.get(type)?.size ?? 0) +
        [...this.observers].filter((entry) => !entry.matches || entry.matches(type)).length
      );
    }
    return [...this.exact.values()].reduce(
      (count, entries) => count + entries.size,
      this.observers.size,
    );
  }

  on<K extends keyof E>(
    type: K,
    listener: Listener<E, NoInfer<K>>,
    options?: ListenerOptions<E, NoInfer<K>>,
  ): Unsubscribe {
    this.assertActive();
    const filter = options?.filter;
    return this.subscribe(
      (event) => listener(event.payload as E[K], event as EventContext<E, K>),
      options,
      {
        filter: filter && ((event) => filter(event.payload as E[K], event as EventContext<E, K>)),
        type,
      },
    );
  }

  onAny(observer: Observer<E>, options?: ObserverOptions<E>): Unsubscribe {
    this.assertActive();
    return this.subscribe(observer, options, { filter: options?.filter });
  }

  once<K extends keyof E>(
    type: K,
    listener: Listener<E, NoInfer<K>>,
    options?: Omit<ListenerOptions<E, NoInfer<K>>, 'once'>,
  ): Unsubscribe {
    return this.on(type, listener, { ...options, once: true });
  }

  onPattern(
    pattern: EventPattern,
    observer: Observer<E>,
    options?: ObserverOptions<E>,
  ): Unsubscribe {
    this.assertActive();
    return this.subscribe(observer, options, {
      filter: options?.filter,
      matches: compilePattern(pattern),
    });
  }

  scope(): EventScope<E> {
    this.assertActive();
    return new EventScope(this, this.lifecycle.signal, this.platform);
  }

  use(middleware: Middleware<E>, options?: MiddlewareOptions): Unsubscribe {
    return this.addMiddleware(middleware, false, options);
  }

  useAsync(middleware: AsyncMiddleware<E>, options?: MiddlewareOptions): Unsubscribe {
    return this.addMiddleware(middleware, true, options);
  }

  waitFor<K extends keyof E>(
    type: K,
    options: WaitForOptions<E, NoInfer<K>> = {},
  ): Promise<EventContext<E, K>> {
    return new Promise((resolve, reject) => {
      this.assertActive();
      if (
        options.timeout !== undefined &&
        (!Number.isFinite(options.timeout) ||
          options.timeout < 0 ||
          options.timeout > 2_147_483_647)
      ) {
        throw new RangeError('timeout must be between 0 and 2147483647 milliseconds.');
      }
      let off: Unsubscribe = () => {};
      let detachSignal: Unsubscribe = () => {};
      let timer: unknown;
      let hasTimer = false;
      let settled = false;
      const filter = options.filter;
      const cleanup = () => {
        settled = true;
        off();
        detachSignal();
        this.waits.delete(fail);
        if (hasTimer) {
          this.platform.clearTimeout(timer);
          hasTimer = false;
        }
      };
      const fail = (reason: unknown) => {
        cleanup();
        reject(reason);
      };
      this.waits.add(fail);
      detachSignal = onAbort(options, (signal) => fail(abortReason(signal, this.platform)));
      if (settled) {
        return;
      }
      try {
        if (options.timeout !== undefined) {
          timer = this.platform.setTimeout(
            () => fail(this.platform.createError('Timed out waiting for an event', 'TimeoutError')),
            options.timeout,
          );
          hasTimer = true;
        }
        off = this.on(
          type,
          (_, event) => {
            cleanup();
            resolve(event);
          },
          {
            filter:
              filter &&
              ((payload, event) => {
                if (settled) {
                  return false;
                }
                try {
                  const matches = callSync(
                    filter,
                    [payload, event],
                    'Event filters must be synchronous.',
                  );
                  return matches && !settled;
                } catch (error) {
                  fail(error);
                  return false;
                }
              }),
            once: true,
            replay: options.replay,
          },
        );
        // Replay can settle synchronously before on() returns its unsubscribe handle.
        if (settled) {
          off();
        }
      } catch (error) {
        fail(error);
      }
    });
  }

  private addMiddleware(
    handler: AsyncMiddleware<E> | Middleware<E>,
    async: boolean,
    options: MiddlewareOptions = {},
  ): Unsubscribe {
    this.assertActive();
    let detach: Unsubscribe = () => {};
    const entry: MiddlewareEntry<E> = {
      active: true,
      async,
      handler,
      matches: options.pattern === undefined ? () => true : compilePattern(options.pattern),
      off: () => {
        entry.active = false;
        this.middleware.delete(entry);
        detach();
      },
    };
    this.middleware.add(entry);
    detach = onAbort(options, entry.off);
    return entry.off;
  }

  private assertActive(): void {
    if (this.disposed) {
      throw new Error('EventBus has been disposed.');
    }
  }

  private context(
    type: keyof E,
    payload: E[keyof E],
    id: number,
    timestamp: number,
    meta: Readonly<Record<string, unknown>>,
    replayed = false,
  ): EventContext<E> {
    let stopped = false;
    return Object.freeze({
      id,
      meta,
      payload,
      get propagationStopped() {
        return stopped;
      },
      replayed,
      stopPropagation() {
        stopped = true;
      },
      timestamp,
      type,
    }) as EventContext<E>;
  }

  private failure(state: Dispatch<E>, error: unknown, phase: DispatchFailure<E>['phase']): void {
    state.errors.push(Object.freeze({ error, event: state.event, phase }));
  }

  private finish(state: Dispatch<E>): DispatchResult<E> {
    const unhandled: unknown[] = [];
    for (const failure of state.errors) {
      if (this.options.onError) {
        try {
          callSync(this.options.onError, [failure], 'onError must be synchronous.');
        } catch (error) {
          unhandled.push(error);
        }
      } else {
        unhandled.push(failure.error);
      }
    }
    if (unhandled.length) {
      throw new AggregateError(unhandled, 'Event dispatch failed.');
    }
    return Object.freeze({
      delivered: state.delivered,
      errors: Object.freeze(state.errors),
      event: state.event,
    });
  }

  private halted(state: Dispatch<E>): boolean {
    return this.disposed || state.generation !== this.generation || state.event.propagationStopped;
  }

  private invokeSync(
    entry: ListenerEntry<E>,
    state: Dispatch<E>,
    phase: 'listener' | 'replay',
  ): void {
    if (!this.startListener(entry, state, phase)) {
      return;
    }
    try {
      callSync(entry.handler, [state.event]);
    } catch (error) {
      this.failure(state, error, phase);
    }
  }

  private prepare(args: EmitArgs<E>): Dispatch<E> {
    this.assertActive();
    const [type, payload, options] = args;
    const event = this.context(
      type,
      payload as E[keyof E],
      ++this.eventId,
      Date.now(),
      Object.freeze({ ...options?.meta }),
    );
    const listeners = [...(this.exact.get(type) ?? [])];
    const exactCount = listeners.length;
    // Snapshot observers before invoking custom matchers.
    // oxlint-disable-next-line unicorn/no-useless-spread
    for (const entry of [...this.observers]) {
      if (!entry.matches || entry.matches(type)) {
        listeners.push(entry);
      }
    }
    if (
      listeners.length > 1 &&
      (listeners.length !== exactCount || listeners.some((entry) => entry.priority !== 0))
    ) {
      listeners.sort((a, b) => b.priority - a.priority || a.order - b.order);
    }
    return {
      delivered: 0,
      errors: [],
      event,
      generation: this.generation,
      listeners,
      middleware: [...this.middleware].filter((entry) => entry.matches(type)),
    };
  }

  private retain(
    event: EventContext<E>,
    mode: EmitOptions['retain'],
  ): RetainedEvent<E> | undefined {
    const limit = this.options.retainedLimit!;
    if (!mode || limit === 0) {
      return;
    }
    const saved = { event, untilDelivered: mode === 'until-delivered' };
    this.retained.delete(event.type);
    this.retained.set(event.type, saved);
    if (this.retained.size > limit) {
      this.retained.delete(this.retained.keys().next().value!);
    }
    return saved.untilDelivered ? saved : undefined;
  }

  private runSync(state: Dispatch<E>, index: number, deliver: Unsubscribe): void {
    if (this.halted(state)) {
      return;
    }
    const entry = state.middleware[index];
    if (!entry) {
      deliver();
      return;
    }
    if (!entry.active) {
      this.runSync(state, index + 1, deliver);
      return;
    }
    let called = false;
    let open = true;
    try {
      callSync(entry.handler as Middleware<E>, [
        state.event,
        () => {
          if (called || !open) {
            throw new Error('next() must be called once, before middleware completes.');
          }
          called = true;
          this.runSync(state, index + 1, deliver);
        },
      ]);
    } catch (error) {
      this.failure(state, error, 'middleware');
    } finally {
      open = false;
    }
  }

  private startListener(
    entry: ListenerEntry<E>,
    state: Dispatch<E>,
    phase: 'listener' | 'replay',
  ): boolean {
    if (!entry.active) {
      return false;
    }
    if (entry.filter) {
      try {
        if (!callSync(entry.filter, [state.event], 'Event filters must be synchronous.')) {
          return false;
        }
      } catch (error) {
        this.failure(state, error, phase);
        return false;
      }
      if (!entry.active || this.halted(state)) {
        return false;
      }
    }
    if (state.pending) {
      // Reentrant or concurrent delivery may have consumed or replaced this value.
      if (this.retained.get(state.event.type) === state.pending) {
        this.retained.delete(state.event.type);
      } else if (phase === 'replay') {
        return false;
      }
      state.pending = undefined;
    }
    if (entry.once) {
      entry.off();
    }
    state.delivered += 1;
    return true;
  }

  private subscribe(
    handler: Observer<E>,
    options: SubscriptionOptions = {},
    { filter, matches, type }: { type?: keyof E } & Pick<ListenerEntry<E>, 'filter' | 'matches'>,
  ): Unsubscribe {
    const priority = options.priority ?? 0;
    if (!Number.isFinite(priority)) {
      throw new RangeError('priority must be finite.');
    }
    const entries =
      type === undefined ? this.observers : (this.exact.get(type) ?? new Set<ListenerEntry<E>>());
    if (type !== undefined) {
      this.exact.set(type, entries);
    }
    let detach: Unsubscribe = () => {};
    const entry: ListenerEntry<E> = {
      active: true,
      filter,
      handler,
      matches,
      off: () => {
        if (entry.active) {
          entry.active = false;
          entries.delete(entry);
          detach();
          if (type !== undefined && entries.size === 0 && this.exact.get(type) === entries) {
            this.exact.delete(type);
          }
        }
      },
      once: options.once ?? false,
      order: this.sequence++,
      priority,
    };
    entries.add(entry);
    detach = onAbort(options, entry.off);
    if (entry.active && options.replay) {
      try {
        // Broad subscriptions need a snapshot because replay callbacks can change retained data.
        const savedEvents =
          type === undefined ? Array.from(this.retained.values()) : [this.retained.get(type)];
        for (const saved of savedEvents) {
          if (!entry.active || this.disposed) {
            break;
          }
          if (!saved || (matches && !matches(saved.event.type))) {
            continue;
          }
          const { id, meta, payload, timestamp, type: savedType } = saved.event;
          if (saved.untilDelivered && this.retained.get(savedType) !== saved) {
            continue;
          }
          const state: Dispatch<E> = {
            delivered: 0,
            errors: [],
            event: this.context(savedType, payload, id, timestamp, meta, true),
            generation: this.generation,
            listeners: [],
            middleware: [],
            pending: saved.untilDelivered ? saved : undefined,
          };
          this.invokeSync(entry, state, 'replay');
          if (state.errors.length > 0) {
            this.finish(state);
          }
        }
      } catch (error) {
        entry.off();
        throw error;
      }
    }
    return entry.off;
  }
}

export function createEventBus<E extends object = EventMap>(
  options?: EventBusOptions<E>,
): EventBus<E> {
  return new EventBus<E>(options);
}

/** Observe rejected promises when a callback that must be synchronous returns a promise. */
function callSync<Args extends unknown[], Result>(
  callback: (...args: Args) => Result,
  args: Args,
  message = 'Async handler encountered: use emitAsync() (or avoid async replay).',
): Result {
  const value = callback(...args);
  if (isThenable(value)) {
    void Promise.resolve(value).catch(() => {});
    throw new TypeError(message);
  }
  return value;
}

function compilePattern(pattern: EventPattern): (type: PropertyKey) => boolean {
  const matcher = typeof pattern === 'string' ? compile(pattern) : pattern;
  // Own the cursor: g/y regexes and caller mutations cannot affect matching.
  if (matcher instanceof RegExp) {
    const regex = new RegExp(matcher.source, matcher.flags);
    return (type) => {
      regex.lastIndex = 0;
      return typeof type === 'string' && regex.test(type);
    };
  }
  return (type) => typeof type === 'string' && matcher.test(type);
}

function isThenable(value: unknown): value is PromiseLike<unknown> {
  return (
    value !== null &&
    (typeof value === 'object' || typeof value === 'function') &&
    typeof (value as PromiseLike<unknown>).then === 'function'
  );
}
