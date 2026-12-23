import { describe, expect, it } from 'vitest';
import { livePosition } from './livePosition';
import type { LiveSession } from './types';

const at = Date.parse('2026-12-23T12:00:00Z');
const session = (extra: Partial<LiveSession> = {}) =>
	({ state: 'playing', position_ms: 60_000, item: { duration_ms: 600_000 }, ...extra }) as LiveSession;
const ago = (ms: number) => new Date(at - ms).toISOString();

describe('livePosition', () => {
	it('moves on from the observation', () => {
		expect(livePosition(session(), at, at + 5000)).toBe(65_000);
		expect(livePosition(session({ state: 'paused' }), at, at + 5000)).toBe(60_000);
	});
	it('adds the age of the position report', () => {
		expect(livePosition(session({ position_at: ago(8000) }), at, at + 5000)).toBe(73_000);
	});
	it('ignores a report time that only a wrong clock explains', () => {
		expect(livePosition(session({ position_at: ago(-8000) }), at, at)).toBe(60_000);
		expect(livePosition(session({ position_at: ago(3_600_000) }), at, at)).toBe(60_000);
	});
	it('stops at the end', () => {
		expect(livePosition(session(), at, at + 3_600_000)).toBe(600_000);
	});
});
