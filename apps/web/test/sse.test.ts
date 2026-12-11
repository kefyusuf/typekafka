import { describe, expect, it, vi } from 'vitest';
import type { Response } from 'express';
import type { TelemetryEvent } from '@typekafka/domain/telemetry';
import { SseHub } from '../src/sse.js';

function fakeRes(overrides: { write?: () => boolean } = {}) {
  const res = {
    writableEnded: false,
    destroyed: false,
    writes: [] as string[],
    ended: false,
    write(frame: string) {
      this.writes.push(frame);
      return overrides.write ? overrides.write() : true;
    },
    end() {
      this.ended = true;
      this.writableEnded = true;
    },
  };
  return res as unknown as Response & { writes: string[]; ended: boolean };
}

const event = (n: number): TelemetryEvent => ({
  type: 'produced',
  topic: 'orders.created',
  eventId: `e${n}`,
  orderId: 'ORD-1',
  partition: 0,
  offset: String(n),
  message: 'm',
  concept: 'c',
  occurredAt: new Date().toISOString(),
});

describe('SseHub', () => {
  it('rejects clients beyond maxClients', () => {
    const hub = new SseHub({ maxClients: 2 });
    expect(hub.add(fakeRes())).toBe(true);
    expect(hub.add(fakeRes())).toBe(true);
    expect(hub.add(fakeRes())).toBe(false);
    expect(hub.clientCount).toBe(2);
    hub.close();
  });

  it('frames carry monotonic id: lines', () => {
    const hub = new SseHub();
    const res = fakeRes();
    hub.add(res);
    hub.broadcast(event(1));
    hub.broadcast(event(2));
    expect(res.writes[0]).toContain('id: 1\n');
    expect(res.writes[1]).toContain('id: 2\n');
    hub.close();
  });

  it('replays buffered frames newer than Last-Event-ID on reconnect', () => {
    const hub = new SseHub({ replayBufferSize: 2 });
    const first = fakeRes();
    hub.add(first);
    hub.broadcast(event(1));
    hub.broadcast(event(2));
    hub.broadcast(event(3));
    hub.remove(first);

    const second = fakeRes();
    hub.add(second, '1');
    // Buffer holds ids 2,3 (bounded ring); replay delivers both, in order.
    expect(second.writes).toHaveLength(2);
    expect(second.writes[0]).toContain('id: 2\n');
    expect(second.writes[1]).toContain('id: 3\n');
    hub.close();
  });

  it('isolates a throwing client: others still receive broadcasts', () => {
    const hub = new SseHub();
    const bad = fakeRes({
      write: () => {
        throw new Error('socket exploded');
      },
    });
    const good = fakeRes();
    hub.add(bad);
    hub.add(good);

    expect(() => hub.broadcast(event(1))).not.toThrow();
    expect(good.writes).toHaveLength(1);
    expect(hub.clientCount).toBe(1); // bad dropped

    hub.close();
  });

  it('ends and drops backpressured clients (write() === false)', () => {
    const hub = new SseHub();
    const slow = fakeRes({ write: () => false });
    const other = fakeRes();
    hub.add(slow);
    hub.add(other);

    hub.broadcast(event(1));

    expect(slow.ended).toBe(true);
    expect(hub.clientCount).toBe(1);
    expect(other.writes).toHaveLength(1);
    hub.close();
  });

  it('drops destroyed clients without writing', () => {
    const hub = new SseHub();
    const dead = fakeRes();
    (dead as unknown as { destroyed: boolean }).destroyed = true;
    const live = fakeRes();
    hub.add(dead);
    hub.add(live);

    hub.broadcast(event(1));

    expect(dead.writes).toHaveLength(0);
    expect(live.writes).toHaveLength(1);
    expect(hub.clientCount).toBe(1);
    hub.close();
  });

  it('heartbeats are unref-ed and stop after close', () => {
    vi.useFakeTimers();
    try {
      const hub = new SseHub({ heartbeatMs: 1000 });
      const res = fakeRes();
      hub.add(res);
      vi.advanceTimersByTime(2500);
      const pings = res.writes.filter((w) => w.includes(': ping'));
      expect(pings.length).toBeGreaterThanOrEqual(2);
      hub.close();
      const after = res.writes.length;
      vi.advanceTimersByTime(3000);
      expect(res.writes).toHaveLength(after);
    } finally {
      vi.useRealTimers();
    }
  });
});
