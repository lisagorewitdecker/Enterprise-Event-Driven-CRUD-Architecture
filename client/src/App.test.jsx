// @vitest-environment jsdom
import { afterEach, describe, expect, it, vi } from 'vitest';
import { cleanup, fireEvent, render, screen, waitFor } from '@testing-library/react';
import App from './App';

afterEach(() => {
  cleanup();
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
});

describe('App authentication flow', () => {
  it('shows the API token login screen before authentication', () => {
    render(<App />);

    expect(screen.getByRole('heading', { name: 'Order Dashboard' })).toBeTruthy();
    expect(screen.getByLabelText('API token')).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Connect' })).toBeTruthy();
  });

  it('sends the bearer token and renders returned orders', async () => {
    const order = {
      id: 12,
      order_number: 'ORD-12',
      status: 'FULFILLED',
      customer_name: 'Ada Lovelace',
      item_name: 'Widget',
      quantity: 2,
      total_amount: 15.5,
    };
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({
      status: 200,
      ok: true,
      json: async () => [order],
    }));

    render(<App />);
    fireEvent.change(screen.getByLabelText('API token'), { target: { value: 'test-api-token' } });
    fireEvent.click(screen.getByRole('button', { name: 'Connect' }));

    expect(await screen.findByText('ORD-12')).toBeTruthy();
    await waitFor(() => expect(globalThis.fetch).toHaveBeenCalledWith('/api/orders', {
      headers: { Authorization: 'Bearer test-api-token' },
    }));
  });

  it('trims surrounding whitespace from a pasted API token', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({
      status: 200,
      ok: true,
      json: async () => [],
    }));

    render(<App />);
    fireEvent.change(screen.getByLabelText('API token'), { target: { value: ' \ntest-api-token\n ' } });
    fireEvent.click(screen.getByRole('button', { name: 'Connect' }));

    await waitFor(() => expect(globalThis.fetch).toHaveBeenCalledWith('/api/orders', {
      headers: { Authorization: 'Bearer test-api-token' },
    }));
  });

  it('rejects whitespace-only API tokens without making a request', () => {
    const fetch = vi.fn();
    vi.stubGlobal('fetch', fetch);

    render(<App />);
    fireEvent.change(screen.getByLabelText('API token'), { target: { value: ' \n  ' } });
    fireEvent.click(screen.getByRole('button', { name: 'Connect' }));

    expect(screen.getByRole('alert').textContent).toBe('Enter an API token.');
    expect(fetch).not.toHaveBeenCalled();
  });

  it('returns to login with an error when the API rejects the token', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ status: 401, ok: false }));

    render(<App />);
    fireEvent.change(screen.getByLabelText('API token'), { target: { value: 'rejected-token' } });
    fireEvent.click(screen.getByRole('button', { name: 'Connect' }));

    expect((await screen.findByRole('alert')).textContent).toBe('The API token was rejected. Check the token and try again.');
    expect(screen.getByLabelText('API token')).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Connect' })).toBeTruthy();
  });
});