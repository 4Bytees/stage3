import { useCallback, useEffect, useRef, useState } from 'react';
import { fetchFilters, SearchApiError } from '../api/client';
import type { FiltersResponseDto, WorkerResponseMeta } from '../types/search';

export interface UseFiltersState {
  languages: string[];
  years: number[];
  loading: boolean;
  error: SearchApiError | null;
  lastMeta: WorkerResponseMeta | null;
  refresh: () => void;
}

export function useFilters(onTrace?: (meta: WorkerResponseMeta) => void): UseFiltersState {
  const [data, setData] = useState<FiltersResponseDto>({ languages: [], years: [] });
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<SearchApiError | null>(null);
  const [lastMeta, setLastMeta] = useState<WorkerResponseMeta | null>(null);
  const abortRef = useRef<AbortController | null>(null);
  const onTraceRef = useRef(onTrace);
  onTraceRef.current = onTrace;

  const load = useCallback(() => {
    abortRef.current?.abort();
    const controller = new AbortController();
    abortRef.current = controller;

    setLoading(true);
    setError(null);

    fetchFilters(controller.signal)
      .then((res) => {
        setData(res.data);
        setLastMeta(res.meta);
        onTraceRef.current?.(res.meta);
      })
      .catch((err: unknown) => {
        if (err instanceof DOMException && err.name === 'AbortError') {
          return;
        }
        if (err instanceof SearchApiError) {
          setError(err);
          if (err.meta) {
            setLastMeta(err.meta);
            onTraceRef.current?.(err.meta);
          }
        }
      })
      .finally(() => {
        if (!controller.signal.aborted) {
          setLoading(false);
        }
      });
  }, []);

  useEffect(() => {
    load();
    return () => abortRef.current?.abort();
  }, [load]);

  return {
    languages: data.languages,
    years: data.years,
    loading,
    error,
    lastMeta,
    refresh: load,
  };
}
