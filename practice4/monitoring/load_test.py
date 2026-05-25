#!/usr/bin/env python3
"""Load test for Queue Monitor."""
import asyncio, random, time, argparse, httpx

async def run(base_url, total, conc):
    eps = [("GET","/health"),("GET","/api/v1/queues"),("GET","/api/v1/metrics/current"),("GET","/api/v1/incidents"),("GET","/api/v1/alerts/rules")]
    results = {"ok":0,"err":0,"lat":[]}
    sem = asyncio.Semaphore(conc)
    async def req(client, m, p):
        async with sem:
            s = time.time()
            try:
                r = await client.request(m, f"{base_url}{p}", timeout=10)
                results["lat"].append(time.time()-s)
                results["ok" if r.status_code<400 else "err"] += 1
            except: results["err"] += 1
    t0 = time.time()
    async with httpx.AsyncClient() as c:
        for i in range(3):
            await c.post(f"{base_url}/api/v1/queues", json={"name":f"LT{i}","broker_type":"rabbitmq","broker_host":"rabbitmq","broker_port":15672,"queue_name":f"lt.{i}"}, timeout=10)
        tasks = [req(c, *random.choice(eps)) for _ in range(total)]
        await asyncio.gather(*tasks)
    dur = time.time()-t0
    lat = sorted(results["lat"])
    if lat:
        print(f"\n{'='*50}\nLoad Test Results\n{'='*50}")
        print(f"  Requests: {total}\n  OK: {results['ok']}\n  Errors: {results['err']}")
        print(f"  Duration: {dur:.2f}s\n  RPS: {total/dur:.1f}")
        print(f"  p50: {lat[len(lat)//2]*1000:.1f}ms\n  p95: {lat[int(len(lat)*0.95)]*1000:.1f}ms")

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://localhost:8000")
    ap.add_argument("--requests", type=int, default=200)
    ap.add_argument("--concurrency", type=int, default=10)
    a = ap.parse_args()
    asyncio.run(run(a.base_url, a.requests, a.concurrency))
