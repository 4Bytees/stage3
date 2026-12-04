import { AlertTriangle, RefreshCw, ServerCrash, WifiOff } from 'lucide-react';
import type { SearchApiError } from '../api/client';

interface ErrorBannerProps {
  error: SearchApiError;
  onRetry?: () => void;
}

export function ErrorBanner({ error, onRetry }: ErrorBannerProps) {
  const isWarning = error.kind === 'bad_request' || error.kind === 'not_found';
  const isNetwork = error.kind === 'network' || error.kind === 'timeout';
  const isGateway = error.kind === 'bad_gateway' || error.kind === 'service_unavailable';

  const toneClasses = isWarning
    ? 'border-amber-500/35 bg-amber-500/10 text-amber-950 dark:text-amber-200'
    : 'border-rose-500/35 bg-rose-500/10 text-rose-950 dark:text-rose-200';

  const Icon = isNetwork ? WifiOff : isGateway ? ServerCrash : AlertTriangle;

  return (
    <div
      role="alert"
      className={`rounded-2xl border p-4 shadow-sm ${toneClasses}`}
    >
      <div className="flex flex-wrap items-start justify-between gap-3">
        <div className="flex items-start gap-3">
          <Icon className="mt-0.5 h-5 w-5 shrink-0" />
          <div className="space-y-1">
            <div className="flex flex-wrap items-center gap-2">
              <h3 className="text-sm font-semibold">{error.errorTitle}</h3>
              {error.status > 0 && (
                <span className="rounded-md bg-black/10 px-1.5 py-0.5 font-mono text-[11px] font-semibold dark:bg-white/10">
                  HTTP {error.status}
                </span>
              )}
              {error.meta?.workerId && (
                <span className="rounded-md bg-black/10 px-1.5 py-0.5 font-mono text-[11px] dark:bg-white/10">
                  {error.meta.workerId}
                </span>
              )}
            </div>
            <p className="text-sm opacity-90">{error.detail}</p>
            {error.kind === 'bad_gateway' && (
              <p className="text-xs opacity-75">
                Tip: If the cluster just started, Consul health checks and{' '}
                <code className="font-mono">consul-template</code> SIGHUP reload typically converge
                within 2–5 seconds.
              </p>
            )}
          </div>
        </div>

        {onRetry && !isWarning && (
          <button
            type="button"
            onClick={onRetry}
            className="inline-flex items-center gap-1.5 rounded-xl border border-current/25 bg-white/70 px-3 py-1.5 text-xs font-semibold transition hover:bg-white dark:bg-slate-950/50 dark:hover:bg-slate-950"
          >
            <RefreshCw className="h-3.5 w-3.5" />
            Retry
          </button>
        )}
      </div>
    </div>
  );
}
