#!/usr/bin/env python3
"""semaphore_impl - Counting/weighted semaphores with rate limiting."""
import threading, time, sys, argparse, collections

class FairSemaphore:
    def __init__(self, permits):
        self._permits = permits; self._max = permits
        self._lock = threading.Lock()
        self._waiters = collections.deque()

    def acquire(self, n=1, timeout=None):
        event = threading.Event()
        with self._lock:
            if self._permits >= n and not self._waiters:
                self._permits -= n; return True
            self._waiters.append((n, event))
        ok = event.wait(timeout)
        if not ok:
            with self._lock:
                self._waiters = collections.deque(w for w in self._waiters if w[1] is not event)
            return False
        return True

    def release(self, n=1):
        with self._lock:
            self._permits += n
            while self._waiters:
                needed, event = self._waiters[0]
                if self._permits >= needed:
                    self._permits -= needed
                    self._waiters.popleft()
                    event.set()
                else: break

    @property
    def available(self): return self._permits

class RateLimiter:
    def __init__(self, rate, per=1.0):
        self._rate = rate; self._per = per
        self._allowance = rate; self._last = time.time()
        self._lock = threading.Lock()

    def acquire(self, timeout=None):
        deadline = time.time() + timeout if timeout else None
        while True:
            with self._lock:
                now = time.time()
                self._allowance += (now - self._last) * (self._rate / self._per)
                self._last = now
                if self._allowance > self._rate: self._allowance = self._rate
                if self._allowance >= 1.0:
                    self._allowance -= 1.0; return True
            if deadline and time.time() >= deadline: return False
            time.sleep(0.01)

class ResourcePool:
    def __init__(self, resources):
        self._available = list(resources); self._in_use = {}
        self._sem = FairSemaphore(len(resources))
        self._lock = threading.Lock()

    def acquire(self, timeout=None):
        if not self._sem.acquire(timeout=timeout): return None
        with self._lock:
            res = self._available.pop(0)
            self._in_use[threading.current_thread().ident] = res
            return res

    def release(self):
        with self._lock:
            tid = threading.current_thread().ident
            if tid in self._in_use:
                self._available.append(self._in_use.pop(tid))
                self._sem.release()

    def stats(self):
        return {"available": len(self._available), "in_use": len(self._in_use)}

def demo():
    print("=== Fair Semaphore ===")
    sem = FairSemaphore(3)
    log = []
    def worker(wid):
        sem.acquire()
        log.append(f"w{wid} acquired")
        time.sleep(0.05)
        sem.release()
        log.append(f"w{wid} released")
    threads = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
    for t in threads: t.start()
    for t in threads: t.join()
    print(f"Operations: {len(log)}")

    print("\n=== Rate Limiter ===")
    rl = RateLimiter(10, per=1.0)
    count, t0 = 0, time.time()
    while time.time() - t0 < 0.5:
        if rl.acquire(timeout=0.01): count += 1
    print(f"Allowed {count} in 0.5s (rate=10/s)")

    print("\n=== Resource Pool ===")
    pool = ResourcePool([f"conn-{i}" for i in range(3)])
    def use_pool(wid):
        r = pool.acquire(timeout=2)
        if r:
            time.sleep(0.03)
            pool.release()
    threads = [threading.Thread(target=use_pool, args=(i,)) for i in range(10)]
    for t in threads: t.start()
    for t in threads: t.join()
    print(f"Pool: {pool.stats()}")

def main():
    p = argparse.ArgumentParser(description="Semaphores and rate limiting")
    p.add_argument("--demo", action="store_true")
    args = p.parse_args()
    if args.demo: demo()
    else: p.print_help()

if __name__ == "__main__":
    main()
