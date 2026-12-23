import type { LiveSession } from './types';

/** Position interpolated from the last observation while playing. */
export function livePosition(s: LiveSession, observedAt: number | null, now: number): number {
	let pos = s.position_ms;
	if (s.state === 'playing' && observedAt) {
		pos += Math.max(0, now - observedAt);
		// The position can be older than the observation. A larger difference
		// means the media server's clock is off, not an old report.
		const age = s.position_at ? observedAt - Date.parse(s.position_at) : 0;
		if (age > 0 && age <= 60_000) pos += age;
	}
	const dur = s.item.duration_ms;
	return dur && dur > 0 ? Math.min(pos, dur) : pos;
}
