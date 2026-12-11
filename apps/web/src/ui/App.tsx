import { useCallback, useEffect, useRef, useState } from 'react';
import { TelemetryEventSchema, type TelemetryEvent, type TelemetryEventType } from '@typekafka/domain/telemetry';
import { FlowDiagram } from './FlowDiagram.js';
import { EventLog } from './EventLog.js';
import { OrderForm } from './OrderForm.js';

const MAX_EVENTS = 200;
// Pause between revealed diagram steps so a beginner can follow the journey.
const STEP_DELAY_MS = 1300;

// Canonical pipeline order. Kafka may deliver telemetry events out of the order
// they were produced (events for one order share a partition key, but producers
// emit them in a non-logical order and retries/interleaving can reorder them).
// We always reveal steps in this logical sequence so the diagram lights up
// 1 -> 2 -> 3 ... regardless of arrival order.
const CANONICAL: TelemetryEventType[] = [
  'produced',
  'consumed',
  'parsed',
  'committed',
  'retrying',
  'retry-parked',
  'retry-scheduled',
  'dead-lettered',
  'invalid-to-dlq',
  'payment-recorded',
  'duplicate-skipped',
];

export function App() {
  const [events, setEvents] = useState<TelemetryEvent[]>([]);
  // `trail` is the canonical-ordered list of stages revealed so far (diagram
  // fills in step by step and stays lit); `current` is the latest (pulses).
  const [trail, setTrail] = useState<TelemetryEventType[]>([]);
  const [current, setCurrent] = useState<TelemetryEventType | null>(null);
  const [connected, setConnected] = useState(false);
  const [closedPermanently, setClosedPermanently] = useState(false);
  const [lastOrder, setLastOrder] = useState<string | null>(null);
  const [reconnectNonce, setReconnectNonce] = useState(0);

  // Telemetry types received for the ACTIVE order (deduped), the canonical
  // sequence revealed so far, and whether new arrivals are pending.
  const arrivedRef = useRef<Set<TelemetryEventType>>(new Set());
  const activeOrderRef = useRef<string | null>(null);
  const revealedRef = useRef<TelemetryEventType[]>([]);
  const dirtyRef = useRef(false);
  const playingRef = useRef(false);
  // Generation counter: bumped on every new order / reconnect / unmount so
  // an in-flight play() loop (sleeping between steps) cancels immediately
  // instead of revealing the previous order's remaining steps.
  const playGenRef = useRef(0);

  const cancellableSleep = useCallback(async (ms: number, gen: number) => {
    await new Promise((r) => setTimeout(r, ms));
    return gen === playGenRef.current;
  }, []);

  const play = useCallback(async () => {
    if (playingRef.current) return;
    playingRef.current = true;
    const gen = playGenRef.current;
    try {
      while (gen === playGenRef.current) {
        const next = CANONICAL.find(
          (t) => arrivedRef.current.has(t) && !revealedRef.current.includes(t),
        );
        if (!next) {
          if (!dirtyRef.current) break;
          dirtyRef.current = false;
          if (!(await cancellableSleep(150, gen))) break;
          continue;
        }
        const updated = [...revealedRef.current, next];
        revealedRef.current = updated;
        setTrail(updated);
        setCurrent(next);
        if (!(await cancellableSleep(STEP_DELAY_MS, gen))) break;
      }
    } finally {
      if (gen === playGenRef.current) playingRef.current = false;
    }
  }, [cancellableSleep]);

  useEffect(() => {
    const source = new EventSource('/api/events');
    source.onopen = () => {
      setConnected(true);
      setClosedPermanently(false);
    };
    source.onerror = () => {
      setConnected(false);
      // CLOSED = permanent failure (e.g. 401 from auth, 503 at capacity):
      // EventSource stops retrying, so surface a manual reconnect control
      // instead of leaving a silently dead diagram.
      if (source.readyState === EventSource.CLOSED) {
        setClosedPermanently(true);
      }
    };
    source.onmessage = (event) => {
      try {
        const parsed = TelemetryEventSchema.safeParse(JSON.parse(event.data as string));
        if (!parsed.success) return; // drop malformed frames, keep listening
        const telemetry = parsed.data;
        setEvents((prev) => [...prev.slice(-(MAX_EVENTS - 1)), telemetry]);
        // Diagram state is scoped to the active order: telemetry for other
        // orders (concurrent producer traffic) goes to the log only.
        const active = activeOrderRef.current;
        if (active === null || telemetry.orderId === active) {
          arrivedRef.current.add(telemetry.type);
          dirtyRef.current = true;
          void play();
        }
      } catch {
        // ignore malformed frames
      }
    };
    return () => source.close();
  }, [reconnectNonce, play]);

  useEffect(() => {
    return () => {
      playGenRef.current += 1;
      playingRef.current = false;
    };
  }, []);

  const handlePlaced = useCallback(
    (orderId: string, oversized: boolean) => {
      setLastOrder(orderId);
      activeOrderRef.current = orderId;
      // start a fresh, paced journey for this order (cancels any in-flight
      // playback for the previous order)
      playGenRef.current += 1;
      playingRef.current = false;
      arrivedRef.current = new Set();
      revealedRef.current = [];
      dirtyRef.current = false;
      setTrail([]);
      setCurrent(null);
      if (oversized) {
        arrivedRef.current.add('retrying');
        dirtyRef.current = true;
        void play();
      }
    },
    [play],
  );

  const reconnect = useCallback(() => {
    playGenRef.current += 1;
    playingRef.current = false;
    setClosedPermanently(false);
    setReconnectNonce((n) => n + 1);
  }, []);

  return (
    <div style={{ fontFamily: 'system-ui, sans-serif', padding: 24, maxWidth: 1100, margin: '0 auto' }}>
      <header>
        <h1>Node.js Kafka — live flow</h1>
        <p>
          Place an order, then watch it travel in logical order:{' '}
          <code>produce → consume → parse → commit → payment recorded</code>. Each step lights up
          with a short pause so the journey is easy to follow.
        </p>
        <div style={{ margin: '12px 0' }} role="status" aria-live="polite">
          <span
            aria-hidden="true"
            style={{
              display: 'inline-block',
              width: 10,
              height: 10,
              borderRadius: 5,
              background: connected ? '#2e7d32' : '#c62828',
              marginRight: 6,
            }}
          />
          {connected ? 'SSE connected' : 'SSE disconnected'}
        </div>
        {closedPermanently && (
          <p role="alert" style={{ color: '#b71c1c' }}>
            The live connection closed permanently (server may require authentication or be at
            capacity). Trail updates have stopped.{' '}
            <button type="button" onClick={reconnect}>
              Reconnect
            </button>
          </p>
        )}
      </header>
      <main>
        <section aria-label="Message flow diagram">
          <FlowDiagram activeSteps={trail} current={current} />
        </section>
        <section aria-label="Place an order">
          <OrderForm onPlaced={handlePlaced} />
        </section>
        {lastOrder && (
          <p>
            Order <code>{lastOrder}</code> placed.
          </p>
        )}
        <section aria-label="Live event log">
          <EventLog events={events} />
        </section>
      </main>
    </div>
  );
}
