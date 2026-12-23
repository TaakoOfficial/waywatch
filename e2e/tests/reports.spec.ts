// The picture that chat channels get for a report, seen through the editor's
// preview. No channel is contacted.

import { expect, test } from '../support/fixtures.ts';

test('a report preview shows the picture that chat channels get', async ({ page }) => {
	await page.goto('/reports');
	await page.getByRole('button', { name: 'New report' }).first().click();
	const dialog = page.getByRole('dialog');
	await expect(dialog.getByRole('checkbox', { name: /Send as a picture/ }).or(dialog.getByText('No notification channels exist yet'))).toBeVisible();
	await dialog.getByRole('button', { name: /preview/i }).first().click();
	await dialog.getByRole('radio', { name: 'Chat picture' }).click();
	const img = dialog.locator('img[src^="data:image/png"]');
	await expect(img).toBeVisible();
	expect(await img.evaluate((el: HTMLImageElement) => el.naturalWidth)).toBe(1720);
	await expect(img).toHaveAttribute('alt', /Plays/);
	await page.screenshot({ path: test.info().outputPath('preview.png') });
	await dialog.getByRole('radio', { name: 'Chat text' }).click();
	await expect(dialog.getByText('Channels that cannot show the picture get this text')).toBeVisible();
});
