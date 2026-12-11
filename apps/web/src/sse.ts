import type { Response } from 'express';
import type { TelemetryEvent } from '@typekafka/domain/telemetry';

export interface SseHubOptions {
  /** Max simultaneous SSE clients; `add` rejects beyond this. Default 100. */
  maxClients?: number;
  /** Bounded ring buffer of recent frames for Last-Event-ID replay. Default 100. */
  replayBufferSize?: number;
  /** Heartbeat interval ms. Default 15000. */
  heartbeatMs?: number;
}

/**
 * Server-Sent Events fan-out hub, hardened for production-shaped load:
 * - bounded client count (`add` returns false → caller responds 503)
 *   instead of unbounded FD/memory growth;
 * - per-client safe writes: dead/destroyed sockets are dropped, a throwing
 *   socket never aborts broadcast/heartbeat for healthy clients, and a
 *   backpressured client (write() === false) is ended rather than allowed
 *   to accumulate unbounded kernel/app buffers;
 * - every frame carries a monotonically increasing `id:` and the last
 *   N frames are kept in a ring buffer so reconnecting clients can replay
 *   via `Last-Event-ID`;
 * - heartbeat timer is `unref()`ed (cannot hold the process open alone).
 */
export class SseHub {
  private readonly clients = new Set<Response>();
  private readonly maxClients: number;
  private readonly replayBufferSize: number;
  private readonly heartbeatMs: number;
  private replay: Array<{ id: number; frame: string }> = [];
  private nextId = 1;
  private heartbeat: NodeJS.Timeout | null = null;

  constructor(options: SseHubOptions = {}) {
    this.maxClients = options.maxClients ?? 100;
    this.replayBufferSize = options.replayBufferSize ?? 100;
    this.heartbeatMs = options.heartbeatMs ?? 15_000;
  }

  get clientCount(): number {
    return this.clients.size;
  }

  /**
   * Register a client. Returns false when at capacity (caller should
   * respond 503 WITHOUT flushing SSE headers). When `lastEventId` is given,
   * buffered frames newer than it are replayed immediately.
   */
  add(res: Response, lastEventId?: string): boolean {
    if (this.clients.size >= this.maxClients) return false;
    this.clients.add(res);
    if (!this.heartbeat) {
      this.heartbeat = setInterval(() => {
        for (const client of [...this.clients]) {
          this.safeWrite(client, ': ping\n\n');
        }
      }, this.heartbeatMs);
      // Never let the heartbeat alone keep the process alive.
      this.heartbeat.unref?.();
    }
    const since = lastEventId === undefined ? NaN : Number(lastEventId);
    if (Number.isInteger(since)) {
      for (const entry of this.replay) {
        if (entry.id > since) this.safeWrite(res, entry.frame);
      }
    }
    return true;
  }

  remove(res: Response): void {
    this.clients.delete(res);
    if (this.clients.size === 0 && this.heartbeat) {
      clearInterval(this.heartbeat);
      this.heartbeat = null;
    }
  }

  broadcast(event: TelemetryEvent): void {
    const id = this.nextId++;
    const frame = `id: ${id}\ndata: ${JSON.stringify(event)}\n\n`;
    this.replay.push({ id, frame });
    if (this.replay.length > this.replayBufferSize) this.replay.shift();
    for (const client of [...this.clients]) {
      this.safeWrite(client, frame);
    }
  }

  /**
   * Write one frame to one client safely. Returns false (and drops the
   * client) when the socket is ended/destroyed, the write throws, or the
   * client is backpressured — a slow consumer must not stall the hub.
   */
  private safeWrite(res: Response, frame: string): boolean {
    if (res.writableEnded || res.destroyed) {
      this.remove(res);
      return false;
    }
    try {
      const drained = res.write(frame);
      if (!drained) {
        res.end();
        this.remove(res);
        return false;
      }
      return true;
    } catch {
      this.remove(res);
      return false;
    }
  }

  /** Tear down: stop the heartbeat and end every open client stream. */
  close(): void {
    if (this.heartbeat) {
      clearInterval(this.heartbeat);
      this.heartbeat = null;
    }
    for (const client of this.clients) {
      try {
        client.end();
      } catch {
        /* already gone */
      }
    }
    this.clients.clear();
    this.replay = [];
  }
}
