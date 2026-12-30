import { useCallback, useEffect, useMemo, useRef, useSyncExternalStore } from "react";
import {
  BehaviorSubject,
  Observable,
  Subject,
  Subscription,
  catchError,
  distinctUntilChanged,
  map,
  merge,
  of,
  scan,
  skip,
} from "rxjs";
import {
  MonitorRejectCodes,
  MonitorStoreActionTypes,
} from "../protocol/monitorConstants";
import {
  executeControlHttpAction,
  executeEquipmentControlHttpAction,
  type ControlHttpDispatchPayload,
  type ControlPlaneConfig,
  type EquipmentControlHttpDispatchPayload,
} from "./controlPlaneClient";
import type { AuxTargetSnapshot } from "./monitorAuxHydration";
import {
  INITIAL_MONITOR_STORE_STATE,
  reduceMonitorStore,
  type MonitorStoreEvent,
  type MonitorStoreState,
  type SseServerMessage,
} from "./monitorStoreReducer";
import { createLiveMonitorStream, type LiveStreamConfig } from "./monitorTransport";

export {
  INITIAL_MONITOR_STORE_STATE,
  reduceMonitorStore,
  type MonitorStoreEvent,
  type MonitorStoreState,
  type SseServerMessage,
};

/**
 * Golden Exemplar RxJS Observable Reactive Store for Monarch v0.4 Monitor UI (R-25 / R-30).
 *
 * - `start()` / `stop()` lifecycle is React 18 StrictMode-safe (cleanly tears down & re-attaches
 *   RxJS subscriptions without leaving a dead/completed `BehaviorSubject` on simulated remount).
 * - External streams are wrapped with `catchError` so upstream transport faults never terminate `intent$`.
 * - React components read strictly via `useMonitorStoreState` (`useSyncExternalStore`) — zero raw `.subscribe()`.
 */

function resilientExternalStream(
  source$: Observable<MonitorStoreEvent>
): Observable<MonitorStoreEvent> {
  return source$.pipe(
    catchError((err: unknown) =>
      of<MonitorStoreEvent>({
        type: MonitorStoreActionTypes.SseMessage,
        message: {
          kind: "disconnected",
          code: MonitorRejectCodes.UI_SSE_STREAM_DISCONNECTED,
          detail: err instanceof Error ? err.message : String(err),
        },
      })
    )
  );
}

export class MonitorRxStore {
  private readonly intent$ = new Subject<MonitorStoreEvent>();
  private readonly stateSubject$: BehaviorSubject<MonitorStoreState>;
  private readonly externalEvents$: Observable<MonitorStoreEvent> | undefined;
  private coreSubscription: Subscription | undefined;
  private attachedSubs = new Subscription();

  public readonly state$: Observable<MonitorStoreState>;

  constructor(
    initialState: MonitorStoreState = INITIAL_MONITOR_STORE_STATE,
    externalEvents$?: Observable<MonitorStoreEvent>
  ) {
    this.stateSubject$ = new BehaviorSubject<MonitorStoreState>(initialState);
    this.state$ = this.stateSubject$.asObservable();
    this.externalEvents$ = externalEvents$;
    this.ensureStarted();
  }

  public ensureStarted(): void {
    if (this.coreSubscription !== undefined) {
      return;
    }
    const seed = this.stateSubject$.getValue();
    const merged$ =
      this.externalEvents$ === undefined
        ? this.intent$.asObservable()
        : merge(this.intent$.asObservable(), resilientExternalStream(this.externalEvents$));

    this.coreSubscription = merged$
      .pipe(scan(reduceMonitorStore, seed))
      .subscribe((nextState) => {
        this.stateSubject$.next(nextState);
      });
  }

  public stop(): void {
    if (this.coreSubscription !== undefined) {
      this.coreSubscription.unsubscribe();
      this.coreSubscription = undefined;
    }
    this.attachedSubs.unsubscribe();
    this.attachedSubs = new Subscription();
  }

  public getSnapshot(): MonitorStoreState {
    return this.stateSubject$.getValue();
  }

  public dispatch(event: MonitorStoreEvent): void {
    this.ensureStarted();
    this.intent$.next(event);
  }

  public submitControlHttp(
    cfg: ControlPlaneConfig,
    payload: ControlHttpDispatchPayload
  ): void {
    this.dispatchAsyncControl(() =>
      new Observable<MonitorStoreEvent>((subscriber) => {
        const controller = new AbortController();
        void executeControlHttpAction(cfg, payload, controller.signal).then((evt) => {
          if (!controller.signal.aborted) {
            subscriber.next(evt);
          }
          subscriber.complete();
        });
        return (): void => {
          controller.abort();
        };
      })
    );
  }

  public submitEquipmentControlHttp(
    cfg: ControlPlaneConfig,
    payload: EquipmentControlHttpDispatchPayload
  ): void {
    this.dispatchAsyncControl(() =>
      new Observable<MonitorStoreEvent>((subscriber) => {
        const controller = new AbortController();
        void executeEquipmentControlHttpAction(cfg, payload, controller.signal).then((evt) => {
          if (!controller.signal.aborted) {
            subscriber.next(evt);
          }
          subscriber.complete();
        });
        return (): void => {
          controller.abort();
        };
      })
    );
  }

  private dispatchAsyncControl(buildRequest$: () => Observable<MonitorStoreEvent>): void {
    this.ensureStarted();
    const sub = buildRequest$()
      .pipe(
        catchError((err: unknown) =>
          of<MonitorStoreEvent>({
            type: MonitorStoreActionTypes.ControlActionResult,
            ok: false,
            code: MonitorRejectCodes.UI_CONTROL_ACTION_FAILED,
            detail: err instanceof Error ? err.message : String(err),
          })
        )
      )
      .subscribe((evt) => {
        this.intent$.next(evt);
        this.attachedSubs.remove(sub);
      });
    this.attachedSubs.add(sub);
  }

  public attachSource(source$: Observable<MonitorStoreEvent>): () => void {
    this.ensureStarted();
    const sub = resilientExternalStream(source$).subscribe((evt) => {
      this.intent$.next(evt);
    });
    this.attachedSubs.add(sub);
    return (): void => {
      sub.unsubscribe();
      this.attachedSubs.remove(sub);
    };
  }

  public select$<T>(
    selector: (state: MonitorStoreState) => T,
    comparator?: (prev: T, curr: T) => boolean
  ): Observable<T> {
    return this.state$.pipe(
      map(selector),
      comparator === undefined
        ? distinctUntilChanged()
        : distinctUntilChanged(comparator)
    );
  }

  public dispose(): void {
    this.stop();
    this.attachedSubs.unsubscribe();
    this.intent$.complete();
    this.stateSubject$.complete();
  }
}

/**
 * React 18 `useSyncExternalStore`-backed bridge for `MonitorRxStore` (tear-free, StrictMode-safe).
 */
export function useMonitorStoreState(store: MonitorRxStore): MonitorStoreState {
  const subscribe = useCallback(
    (onStoreChange: () => void): (() => void) => {
      const sub = store.state$.pipe(skip(1)).subscribe(() => {
        onStoreChange();
      });
      return (): void => {
        sub.unsubscribe();
      };
    },
    [store]
  );
  const getSnapshot = useCallback((): MonitorStoreState => store.getSnapshot(), [store]);
  return useSyncExternalStore(subscribe, getSnapshot, getSnapshot);
}

/**
 * StrictMode-safe owned store & live RxJS transport lifecycle hook (P0-4, P1-7, P2-1).
 * Unconditionally calls all hooks on every render; keys live transport effect on primitive fields.
 */
export function useMonitorSession(
  externalStore?: MonitorRxStore,
  liveConfig?: LiveStreamConfig
): MonitorRxStore {
  const ownedRef = useRef<MonitorRxStore | undefined>(undefined);
  if (externalStore === undefined && ownedRef.current === undefined) {
    ownedRef.current = new MonitorRxStore(INITIAL_MONITOR_STORE_STATE);
  }
  const activeStore = useMemo(
    () =>
      externalStore ??
      ownedRef.current ??
      new MonitorRxStore(INITIAL_MONITOR_STORE_STATE),
    [externalStore]
  );
  const isOwned = externalStore === undefined;
  const isLiveMode = useMonitorStoreState(activeStore).ui.dataSourceMode === "Live";
  const baseUrl = liveConfig?.baseUrl;
  const readToken = liveConfig?.readToken;
  const pageLimit = liveConfig?.pageLimit;

  useEffect(() => {
    if (!isOwned) {
      return undefined;
    }
    activeStore.ensureStarted();
    return (): void => {
      activeStore.stop();
    };
  }, [activeStore, isOwned]);

  useEffect(() => {
    if (
      !isLiveMode ||
      baseUrl === undefined ||
      readToken === undefined ||
      pageLimit === undefined
    ) {
      return undefined;
    }
    return activeStore.attachSource(
      createLiveMonitorStream(
        { baseUrl, readToken, pageLimit },
        (): AuxTargetSnapshot => {
          const snap = activeStore.getSnapshot();
          return {
            controlPlaneId: snap.controlPlane?.singletonId,
            workOrders: snap.workOrders,
            lots: snap.lots,
            areas: snap.areas,
            custodyPools: snap.custodyPools,
            deliveryTransfers: snap.deliveryTransfers,
            custodyReBatches: snap.custodyReBatches,
          };
        }
      )
    );
  }, [activeStore, isLiveMode, baseUrl, readToken, pageLimit]);

  return activeStore;
}
