# Distributed Key-Value Store Simulation

This project simulates a small distributed key-value store that demonstrates:

- Consistent hashing for key routing across nodes.
- Dynamic node join/leave with rebalancing and limited key movement.
- A caching layer with LRU + TTL policy for faster repeated reads.
- Node failure/recovery behavior (limited availability).
- Client transparency: users interact only with `put(key, value)` and `get(key)`.

## Files

- `distributed_kv_sim.py`: full simulation and demo runner.

## Run

```bash
python distributed_kv_sim.py
```

## Expected Data Used in Demo

- `user:101` -> `{"name": "Alice"}`
- `user:102` -> `{"name": "Bob"}`
- `user:103` -> `{"name": "Charlie"}`
- `user:104` -> `{"name": "Diana"}`
- `user:105` -> `{"name": "Eve"}`
- `user:106` -> `{"name": "Frank"}`

## Notes

- Replication factor is set to 2 in the demo to provide basic availability.
- Cache TTL and capacity are intentionally small so cache behavior is easy to observe.
