import { describe, expect, it } from 'vitest';
import { TYPE_COLORS } from '../src/ui/EventLog.js';
import { FLOW_ACCENTS } from '../src/ui/FlowDiagram.js';

/** WCAG 2.x relative luminance + contrast ratio. */
function luminance(hex: string): number {
  const rgb = [0, 2, 4].map(
    (i) => parseInt(hex.slice(1 + i, 3 + i), 16) / 255,
  );
  const linear = rgb.map((c) => (c <= 0.03928 ? c / 12.92 : ((c + 0.055) / 1.055) ** 2.4));
  return 0.2126 * linear[0]! + 0.7152 * linear[1]! + 0.0722 * linear[2]!;
}

function contrastRatio(a: string, b: string): number {
  const [hi, lo] = [luminance(a), luminance(b)].sort((x, y) => y - x);
  return (hi! + 0.05) / (lo! + 0.05);
}

describe('WCAG 2.1 AA badge contrast', () => {
  it('every EventLog badge colour passes >= 4.5:1 with white text', () => {
    for (const [type, color] of Object.entries(TYPE_COLORS) as Array<[string, string]>) {
      const ratio = contrastRatio(color, '#ffffff');
      expect(ratio, `${type} ${color} ratio ${ratio.toFixed(2)}`).toBeGreaterThanOrEqual(4.5);
    }
  });

  it('every FlowDiagram accent passes >= 4.5:1 as text on white', () => {
    for (const [stage, color] of Object.entries(FLOW_ACCENTS) as Array<[string, string]>) {
      const ratio = contrastRatio(color, '#ffffff');
      expect(ratio, `${stage} ${color} ratio ${ratio.toFixed(2)}`).toBeGreaterThanOrEqual(4.5);
    }
  });
});
