import type React from 'react';
import type { TelemetryEventType } from '@typekafka/domain/telemetry';
import './flow.css';

interface Props {
  activeSteps: TelemetryEventType[];
  current: TelemetryEventType | null;
}

type StageState = 'current' | 'done' | 'idle';
type StageKey = 'produce' | 'consume' | 'payment' | 'dlq';

// Which telemetry event types light up each node, and which "stage" number they
// map to so the journey can be labelled 1, 2, 3, 4 ... as it progresses.
// Every CANONICAL telemetry type maps to a stage (retry* and
// duplicate-skipped belong to the consume stage).
const KINDS: Record<StageKey, TelemetryEventType[]> = {
  produce: ['produced'],
  consume: [
    'consumed',
    'parsed',
    'committed',
    'retrying',
    'retry-parked',
    'retry-scheduled',
    'duplicate-skipped',
  ],
  payment: ['payment-recorded'],
  dlq: ['dead-lettered', 'invalid-to-dlq'],
};

/** Accent colours meeting WCAG 2.1 AA contrast (>= 4.5:1) on white. */
export const FLOW_ACCENTS: Record<StageKey, string> = {
  produce: '#bf360c',
  consume: '#2e7d32',
  payment: '#6a1b9a',
  dlq: '#b71c1c',
};

function eventStage(t: TelemetryEventType): StageKey | null {
  if (t === 'produced') return 'produce';
  if (KINDS.consume.includes(t)) return 'consume';
  if (KINDS.payment.includes(t)) return 'payment';
  if (KINDS.dlq.includes(t)) return 'dlq';
  return null;
}

// Assign 1-based step numbers to stages in the order they first activate.
function stageNumbers(activeSteps: TelemetryEventType[]): Partial<Record<StageKey, number>> {
  const out: Partial<Record<StageKey, number>> = {};
  let n = 0;
  for (const t of activeSteps) {
    const s = eventStage(t);
    if (s && out[s] === undefined) {
      n += 1;
      out[s] = n;
    }
  }
  return out;
}

function stageState(
  activeSteps: TelemetryEventType[],
  current: TelemetryEventType | null,
  kinds: TelemetryEventType[],
): StageState {
  if (current && kinds.includes(current)) return 'current';
  if (kinds.some((k) => activeSteps.includes(k))) return 'done';
  return 'idle';
}

// Idle colours chosen for >= 4.5:1 contrast (was #aaa/#ccc at ~2:1).
const idleBox: React.CSSProperties = {
  border: '1px solid #757575',
  borderRadius: 6,
  padding: '8px 12px',
  background: '#fafafa',
  fontSize: 14,
  color: '#595959',
  transition: 'all 300ms',
  display: 'flex',
  alignItems: 'center',
  gap: 8,
};

const idleEdge: React.CSSProperties = {
  color: '#595959',
  fontWeight: 400,
  transition: 'all 300ms',
};

function boxStyle(state: StageState, accent: string): React.CSSProperties {
  if (state === 'idle') return idleBox;
  return {
    border: `2px solid ${accent}`,
    borderRadius: 6,
    padding: '7px 12px',
    fontSize: 14,
    background: '#fff',
    color: accent,
    fontWeight: state === 'current' ? 700 : 600,
    ['--pulse' as string]: `${accent}73`,
    transition: 'all 300ms',
    display: 'flex',
    alignItems: 'center',
    gap: 8,
  } as React.CSSProperties;
}

function edgeStyle(state: StageState, accent: string): React.CSSProperties {
  if (state === 'idle') return idleEdge;
  return { color: accent, fontWeight: state === 'current' ? 700 : 600, transition: 'all 300ms' };
}

const badgeStyle = (accent: string): React.CSSProperties => ({
  display: 'inline-flex',
  alignItems: 'center',
  justifyContent: 'center',
  width: 20,
  height: 20,
  borderRadius: '50%',
  background: accent,
  color: '#fff',
  fontSize: 12,
  fontWeight: 700,
  flexShrink: 0,
});

interface NodeProps {
  label: string;
  accent: string;
  state: StageState;
  step?: number;
}

function Node({ label, accent, state, step }: NodeProps) {
  const isCurrent = state === 'current';
  return (
    <div
      style={boxStyle(state, accent)}
      className={isCurrent ? 'flow-diagram-current' : undefined}
      aria-current={isCurrent ? 'step' : undefined}
    >
      {step !== undefined && (
        <span style={badgeStyle(accent)} aria-hidden="true">
          {step}
        </span>
      )}
      <span>
        {label}
        {isCurrent && <span className="flow-sr-current"> (current step)</span>}
      </span>
    </div>
  );
}

export function FlowDiagram({ activeSteps, current }: Props) {
  const s = (k: TelemetryEventType[]) => stageState(activeSteps, current, k);
  const nums = stageNumbers(activeSteps);
  return (
    <div style={{ border: '1px solid #757575', borderRadius: 8, padding: 16, margin: '16px 0', background: '#fff' }}>
      <div style={{ display: 'flex', alignItems: 'center', gap: 12, flexWrap: 'wrap' }}>
        <Node label="Producer" accent={FLOW_ACCENTS.produce} state={s(KINDS.produce)} step={nums.produce} />
        <div style={edgeStyle(s(KINDS.produce), FLOW_ACCENTS.produce)}>→ produce</div>
        <Node label="orders.created" accent={FLOW_ACCENTS.produce} state={s(KINDS.produce)} step={nums.produce} />
        <div style={edgeStyle(s(KINDS.consume), FLOW_ACCENTS.consume)}>→ consume</div>
        <Node label="Consumer" accent={FLOW_ACCENTS.consume} state={s(KINDS.consume)} step={nums.consume} />
      </div>
      <div style={{ marginTop: 12, display: 'flex', alignItems: 'center', gap: 12, flexWrap: 'wrap', paddingLeft: 4 }}>
        <span style={{ color: '#595959', fontSize: 13 }}>Consumer branch:</span>
        <div style={edgeStyle(s(KINDS.payment), FLOW_ACCENTS.payment)}>→ payments completed</div>
        <Node label="payments.completed" accent={FLOW_ACCENTS.payment} state={s(KINDS.payment)} step={nums.payment} />
        <div style={edgeStyle(s(KINDS.payment), FLOW_ACCENTS.payment)}>→ payment recorded</div>
      </div>
      <div style={{ marginTop: 12, display: 'flex', alignItems: 'center', gap: 12, flexWrap: 'wrap', paddingLeft: 4 }}>
        <span style={{ color: '#595959', fontSize: 13 }}>on oversized:</span>
        <div style={edgeStyle(s(KINDS.dlq), FLOW_ACCENTS.dlq)}>→ DLQ</div>
        <Node label="orders.dlq" accent={FLOW_ACCENTS.dlq} state={s(KINDS.dlq)} step={nums.dlq} />
      </div>
    </div>
  );
}
