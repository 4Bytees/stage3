export const SUPPORTED_LANGUAGES = [
  'en',
  'es',
  'fr',
  'de',
  'it',
  'pt',
  'la',
  'nl',
  'ru',
  'zh',
  'ja',
  'el',
] as const;

export type SupportedLanguage = (typeof SUPPORTED_LANGUAGES)[number];

export const LANGUAGE_LABELS: Record<SupportedLanguage, string> = {
  en: 'English',
  es: 'Spanish',
  fr: 'French',
  de: 'German',
  it: 'Italian',
  pt: 'Portuguese',
  la: 'Latin',
  nl: 'Dutch',
  ru: 'Russian',
  zh: 'Chinese',
  ja: 'Japanese',
  el: 'Greek',
};

export function formatLanguageLabel(code: string): string {
  const normalized = code.trim().toLowerCase() as SupportedLanguage;
  const label = LANGUAGE_LABELS[normalized];
  return label ? `${normalized.toUpperCase()} · ${label}` : code.toUpperCase();
}

/** Exact JSON contract of com.fourbytees.common.model.Book */
export interface BookDto {
  book_id: number;
  title: string | null;
  author: string | null;
  language: string | null;
  year: number | null;
}

/** Exact JSON contract of filters object echoed by GET /search */
export interface SearchFiltersApplied {
  author?: string;
  language?: string;
  year?: string;
}

/** Exact JSON contract returned by SearchHandlers.search() on HTTP 200 */
export interface SearchResponseDto {
  query: string;
  filters: SearchFiltersApplied;
  total: number;
  offset: number;
  limit: number;
  results: BookDto[];
}

/** Exact JSON contract returned by SearchHandlers.filters() on HTTP 200 */
export interface FiltersResponseDto {
  languages: string[];
  years: number[];
}

/** Exact sanitized JSON error payload built by ApiErrors.java */
export interface ApiErrorBody {
  error: string;
  message?: string;
}

/** Query parameters accepted by SearchHandlers.search() */
export interface SearchQueryParams {
  q: string;
  author: string;
  language: string;
  year: string;
  offset: number;
  limit: number;
}

export const DEFAULT_SEARCH_PARAMS: SearchQueryParams = {
  q: '',
  author: '',
  language: '',
  year: '',
  offset: 0,
  limit: 20,
};

/** Real observability metadata extracted strictly from gateway/worker HTTP headers */
export interface WorkerResponseMeta {
  endpoint: string;
  status: number;
  latencyMs: number;
  timestampIso: string;
  requestId: string | null;
  nodeId: string | null;
  workerId: string | null;
  nodeHost: string | null;
  servedVersion: string | null;
  ok: boolean;
}

export interface GatewayHealthDto {
  ok: boolean;
  status: number;
  body: string;
  latencyMs: number;
  timestampIso: string;
}

export interface ApiSuccess<T> {
  data: T;
  meta: WorkerResponseMeta;
}

export type ApiErrorKind =
  | 'bad_request'
  | 'not_found'
  | 'bad_gateway'
  | 'service_unavailable'
  | 'server_error'
  | 'timeout'
  | 'network';
