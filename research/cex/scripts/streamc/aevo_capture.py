"""Read-only Aevo public WS capture: book-ticker + trades for thin perps, logs every raw frame."""
import asyncio, json, sys, time
sys.path.insert(0, sys.argv[1])
from ws_http_lib import capture_ws_stream

OUT = sys.argv[2]
INSTS = ["DOGE-PERP", "XRP-PERP", "SUI-PERP", "XMR-PERP", "SOL-PERP"]
frames = []

def on_frame(txt, op, wall_ms, ws):
    frames.append({"wall_ms": wall_ms, "raw": txt})

async def main():
    subs = [json.dumps({"op": "subscribe", "data": [f"book-ticker:{i}", f"trades:{i}"]}) for i in INSTS]
    res = await capture_ws_stream("aevo", "wss://ws.aevo.xyz", subs, duration_s=float(sys.argv[3]), on_frame=on_frame)
    with open(OUT, "w") as f:
        for fr in frames:
            f.write(json.dumps(fr) + "\n")
    print("frames", len(frames), "ok", res.get("ok"), res.get("error"))

asyncio.run(main())
