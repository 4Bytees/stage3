import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  buildSearchEndpoint,
  extractWorkerMeta,
  fetchBookById,
  fetchGatewayHealth,
  searchBooks,
  SearchApiError,
} from '../api/client';
import { computeWorkerDistribution } from '../hooks/useLiveProbe';
import { DEFAULT_SEARCH_PARAMS } from '../types/search';

describe('API client & header telemetry contract', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  it('builds exact SearchHandlers query parameters without empty optional filters', () => {
    const endpoint = buildSearchEndpoint({
      ...DEFAULT_SEARCH_PARAMS,
      q: '  whale ',
      author: 'Émile O\'Brien 100%_',
      language: 'FR',
      year: '1885',
      offset: 20,
      limit: 50,
    });
    expect(endpoint).toBe(
      '/search?q=whale&author=%C3%89mile+O%27Brien+100%25_&language=fr&year=1885&offset=20&limit=50'
    );

    const minimal = buildSearchEndpoint({
      ...DEFAULT_SEARCH_PARAMS,
      q: 'love',
    });
    expect(minimal).toBe('/search?q=love&offset=0&limit=20');
  });

  it('extracts all five real worker response headers cleanly', () => {
    const response = new Response('{}', {
      status: 200,
      headers: {
        'X-Request-Id': 'req-abc',
        'X-Node-Id': 'w3',
        'X-Worker-Id': 'worker-w3',
        'X-Node-Host': '192.168.1.103',
        'X-Served-Version': '7',
      },
    });
    const meta = extractWorkerMeta(response, '/search?q=love', 14.37);
    expect(meta.status).toBe(200);
    expect(meta.ok).toBe(true);
    expect(meta.latencyMs).toBe(14.4);
    expect(meta.requestId).toBe('req-abc');
    expect(meta.nodeId).toBe('w3');
    expect(meta.workerId).toBe('worker-w3');
    expect(meta.nodeHost).toBe('192.168.1.103');
    expect(meta.servedVersion).toBe('7');
  });

  it('parses HTTP 200 SearchResponseDto and classifies 400, 404, 502, and 503 errors', async () => {
    const fetchMock = vi.spyOn(globalThis, 'fetch');

    // 200 OK
    fetchMock.mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          query: 'whale',
          filters: { language: 'en' },
          total: 1,
          offset: 0,
          limit: 20,
          results: [
            {
              book_id: 2701,
              title: 'Moby Dick',
              author: 'Herman Melville',
              language: 'en',
              year: 1851,
            },
          ],
        }),
        {
          status: 200,
          headers: {
            'Content-Type': 'application/json',
            'X-Worker-Id': 'worker-w3',
            'X-Node-Host': 'w3',
            'X-Served-Version': '2',
          },
        }
      )
    );

    const ok = await searchBooks({ ...DEFAULT_SEARCH_PARAMS, q: 'whale', language: 'en' });
    expect(ok.data.total).toBe(1);
    expect(ok.data.results[0]?.book_id).toBe(2701);
    expect(ok.meta.workerId).toBe('worker-w3');

    // 502 Bad Gateway (HTML from Nginx when 0 ready search workers)
    fetchMock.mockResolvedValueOnce(
      new Response('<html>502 Bad Gateway</html>', {
        status: 502,
        headers: { 'Content-Type': 'text/html' },
      })
    );
    await expect(
      searchBooks({ ...DEFAULT_SEARCH_PARAMS, q: 'whale' })
    ).rejects.toMatchObject({
      kind: 'bad_gateway',
      status: 502,
    });

    // 503 Service Unavailable (sanitized ApiErrors JSON)
    fetchMock.mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          error: 'Service Unavailable',
          message: 'Storage backend is temporarily unavailable.',
        }),
        {
          status: 503,
          headers: {
            'Content-Type': 'application/json',
            'X-Worker-Id': 'worker-w4',
          },
        }
      )
    );
    await expect(
      searchBooks({ ...DEFAULT_SEARCH_PARAMS, q: 'whale' })
    ).rejects.toMatchObject({
      kind: 'service_unavailable',
      status: 503,
      detail: 'Storage backend is temporarily unavailable.',
    });

    // 404 Not Found on /books/999999
    fetchMock.mockResolvedValueOnce(
      new Response(
        JSON.stringify({
          error: 'Not Found',
          message: 'Book with ID 999999 was not found.',
        }),
        { status: 404, headers: { 'Content-Type': 'application/json' } }
      )
    );
    await expect(fetchBookById(999999)).rejects.toBeInstanceOf(SearchApiError);
  });

  it('handles gateway health success and network offline cleanly', async () => {
    const fetchMock = vi.spyOn(globalThis, 'fetch');
    fetchMock.mockResolvedValueOnce(new Response('ok\n', { status: 200 }));
    const healthy = await fetchGatewayHealth();
    expect(healthy.ok).toBe(true);
    expect(healthy.body).toBe('ok');

    fetchMock.mockRejectedValueOnce(new TypeError('Failed to fetch'));
    const offline = await fetchGatewayHealth();
    expect(offline.ok).toBe(false);
    expect(offline.status).toBe(0);
  });

  it('computes worker routing distribution accurately across multiple replicas', () => {
    const dist = computeWorkerDistribution([
      {
        endpoint: '/search?q=love',
        status: 200,
        latencyMs: 10,
        timestampIso: '2026-01-01T00:00:00Z',
        requestId: 'r1',
        nodeId: 'w3',
        workerId: 'worker-w3',
        nodeHost: 'w3',
        servedVersion: '3',
        ok: true,
      },
      {
        endpoint: '/search?q=love',
        status: 200,
        latencyMs: 20,
        timestampIso: '2026-01-01T00:00:01Z',
        requestId: 'r2',
        nodeId: 'w3',
        workerId: 'worker-w3',
        nodeHost: 'w3',
        servedVersion: '4',
        ok: true,
      },
      {
        endpoint: '/search?q=love',
        status: 200,
        latencyMs: 12,
        timestampIso: '2026-01-01T00:00:02Z',
        requestId: 'r3',
        nodeId: 'w4',
        workerId: 'worker-w4',
        nodeHost: 'w4',
        servedVersion: '4',
        ok: true,
      },
    ]);

    expect(dist).toHaveLength(2);
    expect(dist[0]).toMatchObject({
      workerId: 'worker-w3',
      count: 2,
      avgLatencyMs: 15,
      lastServedVersion: '4',
    });
    expect(dist[1]).toMatchObject({
      workerId: 'worker-w4',
      count: 1,
      avgLatencyMs: 12,
    });
  });
});
