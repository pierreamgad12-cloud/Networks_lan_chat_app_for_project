"""
metrics.py - Real-time server statistics for monitoring/debugging.

Counters are cheap (plain integers). Rates are computed from one-second buckets,
so the dashboard can show "messages/second" and a 60-second history graph.
"""
import collections
import time


class Metrics:
    def __init__(self):
        self.started = time.time()
        self.counters = collections.Counter()
        self.buckets = collections.OrderedDict()           # epoch-second -> Counter
        self.proc_times = collections.deque(maxlen=2000)   # server processing time of 'send' (s)
        self.events = collections.deque(maxlen=60)         # human-readable log for the dashboard

    # -- recording ---------------------------------------------------------
    def _bucket(self):
        sec = int(time.time())
        b = self.buckets.get(sec)
        if b is None:
            b = self.buckets[sec] = collections.Counter()
            while len(self.buckets) > 70:
                self.buckets.popitem(last=False)
        return b

    def inc(self, name, n=1):
        self.counters[name] += n
        self._bucket()[name] += n

    def observe_processing(self, seconds):
        self.proc_times.append(seconds)

    def event(self, text):
        self.events.append({"t": time.strftime("%H:%M:%S"), "msg": text})

    # -- reporting ---------------------------------------------------------
    def series(self, name, n=60):
        """Last n one-second values (oldest first); the final value is the current partial second."""
        now = int(time.time())
        return [self.buckets.get(now - i, {}).get(name, 0) for i in range(n - 1, -1, -1)]

    def rate(self, name, window=5):
        """Average per-second rate over the last `window` COMPLETED seconds."""
        vals = self.series(name, window + 1)[:-1]
        return sum(vals) / window

    def snapshot(self, gauges):
        times = sorted(self.proc_times)
        avg = (sum(times) / len(times) * 1000) if times else 0.0
        p95 = (times[int(len(times) * 0.95) - 1] * 1000) if len(times) >= 20 else (times[-1] * 1000 if times else 0.0)
        c = self.counters
        return {
            "uptime_s": round(time.time() - self.started, 1),
            **gauges,
            "messages_total": c["messages"],
            "duplicates_suppressed": c["duplicates"],
            "msgs_per_sec": round(self.rate("messages"), 2),
            "bytes_in_per_sec": round(self.rate("bytes_in")),
            "bytes_out_per_sec": round(self.rate("bytes_out")),
            "bytes_in_total": c["bytes_in"],
            "bytes_out_total": c["bytes_out"],
            "tcp_connections_opened": c["conn_opened"],
            "tcp_connections_closed": c["conn_closed"],
            "http_requests": c["http_requests"],
            "errors": c["errors"],
            "kicked_slow_clients": c["kicked"],
            "send_processing_ms": {"avg": round(avg, 3), "p95": round(p95, 3)},
            "series": {"messages": self.series("messages"),
                       "bytes_out": self.series("bytes_out")},
            "events": list(self.events)[-30:],
        }
