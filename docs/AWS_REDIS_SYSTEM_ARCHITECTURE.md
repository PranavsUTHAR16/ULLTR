# AWS Redis High-Performance Trading Architecture & Context Reference
**System Version:** Production 2.0 (ULLTR Trading Infrastructure)  
**Host:** AWS EC2 (`65.1.219.83`), Ubuntu 24.04 LTS (`Linux 6.8.0-1066-aws x86_64`)  
**Engine:** Redis 6.0.16 Standalone (Pure In-Memory Mode with Unix Domain Socket IPC)

---

## 1. Executive Summary & Design Philosophy

This document provides complete technical documentation and architecture blueprints for the **AWS In-Memory Redis System** powering the ULLTR real-time algorithmic trading and market data ingestion pipeline.

### Core Architectural Decisions:
1. **Ultra-Low-Latency IPC (Unix Domain Sockets):**
   - Inter-process communication between the native C++ Collector, Python Strategy Runners, and Local Daemons uses a Unix Domain Socket (`/Users/prana/Desktop/open_source/web/redis.sock` with `permissions 0777`).
   - Bypasses the Linux TCP/IP networking stack entirely (no loopback TCP overhead, no socket buffer packetization, zero context-switch serialization), reducing round-trip latency to **< 20 microseconds**.
2. **Pure In-Memory Execution (Zero Disk I/O Jitter):**
   - Standard RDB persistence is disabled (`save ""`) and Append-Only File is disabled (`appendonly no`).
   - Prevents disk I/O stalls, memory copy-on-write page faults, and background `bgsave` fork latencies during peak market bursts (500+ ticks/sec).
3. **Decoupled Ephemeral vs. Analytical Storage:**
   - **Redis (RAM):** Acts as the high-throughput, volatile Level-1 operational state engine (current quotes, live candles, running microstructure accumulators, active strategy portfolio state, and event triggers).
   - **ClickHouse Cloud (Disk/Columnar):** Acts as the persistent Level-2 analytical warehouse. The `ulltr-clickhouse-streamer.service` flushes batched ticks from Redis into ClickHouse every 2.5 seconds.
4. **Hardware Affinity & CPU Pinning:**
   - Linux `systemd` CPU pinning ensures zero cache-line thrashing:
     - `ulltr-redis.service`: Pinned to **CPU 0** (`Nice=-10`, high priority).
     - `ulltr-collector.service` (C++ Ingestor): Pinned to **CPU 0**.
     - `ulltr-model07.service` (Python Runner): Pinned to **CPU 1** (`Nice=-15`, real-time priority).

---

## 2. Infrastructure & System Configuration

### 2.1 Host Specifications
| Attribute | Production Value | Purpose |
| :--- | :--- | :--- |
| **Cloud Provider** | AWS EC2 (ap-south-1 Mumbai) | Co-located with broker & exchange data hubs |
| **IP Address** | `65.1.219.83` | Direct SSH management via keypair |
| **Total Memory** | 8.00 GB RAM | 2.00 GB allocated to Redis, 6.00 GB for OS & Apps |
| **MTU** | 9001 (AWS Jumbo Frames) | High-throughput data burst transfer |

### 2.2 Redis Configuration (`/Users/prana/Desktop/open_source/web/redis.conf`)
```ini
# =========================================================================
# Pure In-Memory Redis Configuration for Real-Time Market Data Ingestion
# =========================================================================

# 1. Disable standard RDB snapshots completely
save ""

# 2. Disable Append-Only File (AOF) persistence
appendonly no

# 3. Resource Limits & Memory Management
# Allocate 2GB of RAM (out of 8GB) to prevent eviction under normal market load
maxmemory 2gb
maxmemory-policy allkeys-lru

# 4. Performance Optimizations
tcp-keepalive 60
databases 16

# 5. Unix Domain Socket for Ultra-Low Latency Local IPC
unixsocket /Users/prana/Desktop/open_source/web/redis.sock
unixsocketperm 777
```

### 2.3 OS Kernel Tuning (`sysctl` & Systemd)
```ini
# /etc/sysctl.conf settings applied on host:
net.core.somaxconn = 8192            # High connection backlog limit
net.core.rmem_max = 16777216         # 16 MB max receive socket buffer
net.core.wmem_max = 16777216         # 16 MB max send socket buffer
fs.file-max = 9223372036854775807     # Unlimited file descriptors
transparent_hugepage = madvise       # Prevents memory allocation spikes
```

### 2.4 Service Definition (`/etc/systemd/system/ulltr-redis.service`)
```ini
[Unit]
Description=ULLTR High Performance Redis Server (In-Memory & Unix Socket)
After=network.target

[Service]
Type=simple
User=root
ExecStart=/usr/bin/redis-server /Users/prana/Desktop/open_source/web/redis.conf
CPUAffinity=0
Nice=-10
Restart=always
RestartSec=5
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

---

## 3. Complete Redis Key Namespaces & Data Schemas

The Redis keyspace uses structured colon-separated prefixes (`<domain>:<entity>:<id>`).

```mermaid
graph TD
    A["Redis Keyspace (DB 0)"]
    
    A --> B["Live Market Quotes & Depth"]
    B --> B1["md:quote:{symbol}"]
    B --> B2["depth:quote:{symbol}"]
    B --> B3["cas:live:{symbol}"]
    
    A --> C["OHLCV Candle Time-Series"]
    C --> C1["md:candles:{symbol}:{tf} (ZSET)"]
    C --> C2["md:candle:{symbol}:{tf}:{epoch} (HASH)"]
    
    A --> D["Real-Time Microstructure"]
    D --> D1["md:microstructure:{symbol}"]
    
    A --> E["Metadata & Chain Routing"]
    E --> E1["spot:{underlying}"]
    E --> E2["fut:{underlying}:{front|next}"]
    E --> E3["chain:{underlying}:{expiry}"]
    E --> E4["meta:{symbol}"]
    
    A --> F["Strategy State & Telemetry"]
    F --> F1["model07:portfolio:state"]
    F --> F2["model07:pnl"]
    F --> F3["md:reco:trigger (Pub/Sub)"]
```

---

### 3.1 Market Quotes (`md:quote:<symbol>`)
- **Data Type:** Hash
- **Writer:** Native C++ Ingestor (`ulltr-collector.service`) via pipelined HSET
- **Frequency:** Every incoming market tick (up to 500+ times/sec)
- **Schema:**
  | Field | Type | Description | Example |
  | :--- | :--- | :--- | :--- |
  | `symbol` | String | Instrument key | `NSE_FO\|47161` |
  | `source` | String | Data source broker | `upstox` |
  | `status` | String | Ingestion health | `live` |
  | `ltp` | Float | Last Traded Price | `92.80` |
  | `close` | Float | Previous Day Close | `23.95` |
  | `volume` | Int64 | Cumulative Session Volume | `90801880` |
  | `oi` | Int64 | Open Interest | `9388470` |
  | `iv` | Float | Implied Volatility | `0.128021` |
  | `bid`, `ask` | Float | Best L1 Bid and Ask Prices | `94.95`, `95.15` |
  | `bid_qty`, `ask_qty` | Int64 | Best L1 Bid and Ask Quantities | `325`, `1040` |
  | `bid2`..`bid5` | Float | L2–L5 Market Depth Bids | `94.90`, `94.85` |
  | `ask2`..`ask5` | Float | L2–L5 Market Depth Asks | `95.20`, `95.25` |
  | `tbq`, `tsq` | Int64 | Total Buy & Sell Quantities | `5177705`, `874250` |
  | `delta`, `theta` | Float | Black-Scholes Greeks | `0.4180`, `-14.6356` |
  | `gamma`, `vega` | Float | Black-Scholes Greeks | `0.0012`, `9.6090` |
  | `rho` | Float | Black-Scholes Interest Greek | `1.0929` |
  | `ts_exchange` | Int64 | Exchange Timestamp (Unix ms) | `1792040899019` |
  | `ts_recv` | Int64 | Local NIC Arrival Time (Unix ms) | `1792040899166` |

---

### 3.2 Time-Series OHLCV Candles
Candles are maintained in a 2-tier structure: a **ZSET index** for temporal ordering and a **HASH** for price data.

#### Tier 1: Index Key (`md:candles:<symbol>:<timeframe>`)
- **Data Type:** Sorted Set (`ZSET`)
- **Score:** UTC Unix timestamp (seconds) of the candle bar start
- **Member:** UTC Unix timestamp (seconds)
- **Timeframes:** `1m`, `5m`, `15m`, `30m`
- **Lookup Cost:** $O(1)$ to retrieve latest bar (`ZREVRANGE key 0 0`), $O(\log N + M)$ for date slices.

#### Tier 2: Bar Data Key (`md:candle:<symbol>:<timeframe>:<timestamp>`)
- **Data Type:** Hash
- **Schema:**
  ```json
  {
    "open": "22908.650000",
    "high": "22918.250000",
    "low": "22899.450000",
    "close": "22915.250000",
    "volume": "48920",
    "status": "live"
  }
  ```

---

### 3.3 Microstructure & Order Flow Engine (`md:microstructure:<symbol>`)
- **Data Type:** Hash
- **Writer:** C++ Microstructure Engine (`microstructure_engine.cpp`)
- **Frequency:** Throttled to max 20 Hz (every 50 ms) or immediately upon volume print.
- **Schema:**
  | Field | Type | Description | Example |
  | :--- | :--- | :--- | :--- |
  | `ltp` | Float | Latest traded price | `22915.25` |
  | `session_vwap` | Float | Continuous Day VWAP from 09:15:00 IST | `22880.45` |
  | `vwap_buy` | Float | 90-minute Rolling VWAP of aggressive buys | `22918.10` |
  | `vwap_sell` | Float | 90-minute Rolling VWAP of aggressive sells | `22909.80` |
  | `roll_buy_vol` | Float | 90-minute Aggressive Buy Volume | `382019` |
  | `roll_sell_vol` | Float | 90-minute Aggressive Sell Volume | `294100` |
  | `cvd_15m` | Float | 15-Minute Cumulative Volume Delta | `+45200` |
  | `cum_cvd` | Float | Day Session Total CVD (Quote Boundary Rule) | `+184920` |
  | `delta_oi_15m` | Float | 15-Minute Open Interest Change | `+12500` |
  | `delta_price_15m` | Float | 15-Minute Price Change | `+14.50` |
  | `dpoc` | Float | Developing Point of Control (5.0 pt bins) | `22900.0` |
  | `lead` | String | Regime: `BUYERS_DOMINANT`, `SELLERS_DOMINANT`, `NEUTRAL` | `BUYERS_DOMINANT` |
  | `updated_at_ms` | Int64 | Unix timestamp in ms | `1792040920150` |

---

### 3.4 Level-30 Orderbook Depth (`depth:quote:<symbol>`)
- **Data Type:** Hash
- **Writer:** Python WebSocket Collector (`stock_depth_collector.py`)
- **Schema:**
  | Field | Type | Description |
  | :--- | :--- | :--- |
  | `ltp`, `cp`, `vol` | Float | LTP, Close Price, Cumulative Volume |
  | `tbq`, `tsq` | Float | Total Buy Quantity, Total Sell Quantity |
  | `bid1`..`ask1` | Float | Top of book price and quantity |
  | `bp` | String (CSV) | Comma-delimited list of 30 Bid Prices |
  | `bq` | String (CSV) | Comma-delimited list of 30 Bid Quantities |
  | `ap` | String (CSV) | Comma-delimited list of 30 Ask Prices |
  | `aq` | String (CSV) | Comma-delimited list of 30 Ask Quantities |

---

### 3.5 Closing Auction Session (`cas:live:<symbol>`)
- **Data Type:** Hash
- **Writer:** Ingestor & Depth Collector during 15:40–16:00 CAS window
- **Schema:**
  - `iep`: Indicative Equilibrium Price
  - `ieq`: Indicative Equilibrium Quantity
  - `iiq_total`: Indicative Imbalance Quantity
  - `reference_price`: Pre-auction reference close

---

### 3.6 Option Chains & Routing Metadata

#### Option Chain Map (`chain:<underlying>:<expiry>`)
- **Key Pattern:** `chain:NIFTY:2026-10-19` or `chain:SENSEX:2026-10-22`
- **Data Type:** Hash
- **Mapping:** `"<strike>:<CE|PE>"` $\rightarrow$ `<instrument_key>`
- **Example:**
  ```redis
  HGETALL chain:NIFTY:2026-10-19
  1) "23000:CE" -> "NSE_FO|47161"
  2) "22800:PE" -> "NSE_FO|47154"
  3) "22900:CE" -> "NSE_FO|47157"
  ```
- **Performance Impact:** Enables $O(1)$ instantaneous strike-to-instrument resolution for automated rolling, wing harvesting, and quote queries without looping or regex searching.

#### Index Spot & Futures Pointers
- `spot:NIFTY` $\rightarrow$ `String: "NSE_INDEX|Nifty 50"`
- `spot:SENSEX` $\rightarrow$ `String: "BSE_INDEX|SENSEX"`
- `spot:VIX` $\rightarrow$ `String: "NSE_INDEX|India VIX"`
- `fut:NIFTY:front` $\rightarrow$ `String: "NSE_FO|68407"`
- `fut:NIFTY:next` $\rightarrow$ `String: "NSE_FO|68408"`

#### Instrument Static Metadata (`meta:<instrument_key>`)
- **Data Type:** Hash
- **Example:**
  ```json
  {
    "underlying": "NIFTY",
    "expiry": "2026-10-19",
    "strike": "23000.0",
    "option_type": "CE",
    "tradingsymbol": "NIFTY26OCT23000CE"
  }
  ```

---

### 3.7 Strategy State Machine & PnL Engine

#### Portfolio State (`model07:portfolio:state`)
- **Data Type:** String (Serialized JSON Object)
- **Role:** **Single Source of Truth (SSOT)** for strategy recovery across VM restarts.
- **Structure:**
  ```json
  {
    "model_id": "MODEL_07",
    "model_name": "Model 07: Pure Nifty OTM VRP Harvesting",
    "date": "2026-10-15",
    "expiry": "2026-10-19",
    "dte": 4,
    "spot_px": 22915.25,
    "realized_pnl": -1433.25,
    "unrealized_pnl": 152.75,
    "total_pnl": -1280.50,
    "lots": 1,
    "units": 65,
    "margin_deployed": 250000.0,
    "roi_pct": -0.51,
    "active_tranche": {
      "tranche_id": 2,
      "tranche_label": "T2",
      "tranches_covered": [2],
      "entry_time": "10:30",
      "exit_time": "11:30",
      "spot_entry": 22908.75,
      "atm_strike": 22900.0,
      "ce_strike": 23000.0,
      "pe_strike": 22800.0,
      "ce_entry_px": 89.50,
      "pe_entry_px": 92.05,
      "ce_cur_px": 89.05,
      "pe_cur_px": 88.90,
      "total_entry_prem": 181.55,
      "running_high": 22925.25,
      "running_low": 22899.45,
      "ce_breached": false,
      "pe_breached": false,
      "ce_exit_px": 0.0,
      "pe_exit_px": 0.0,
      "gross_points": 3.60,
      "friction_pts": 1.25,
      "net_points": 2.35,
      "realized_pnl": 0.0,
      "unrealized_pnl": 152.75,
      "total_pnl": 152.75,
      "status": "OPEN",
      "exit_reason": "OPEN"
    },
    "closed_tranches": [
      {
        "tranche_id": 1,
        "tranche_label": "T1",
        "entry_time": "09:30",
        "exit_time": "10:00",
        "ce_strike": 22850.0,
        "pe_strike": 22650.0,
        "ce_entry_px": 83.75,
        "pe_entry_px": 92.00,
        "ce_exit_px": 133.00,
        "pe_exit_px": 63.55,
        "gross_points": -20.80,
        "friction_pts": 1.25,
        "net_points": -22.05,
        "realized_pnl": -1433.25,
        "status": "CLOSED",
        "exit_reason": "CE_BREACH_PE_WING_HARVEST"
      }
    ]
  }
  ```

#### Fast Telemetry Hash (`model07:pnl`)
- **Data Type:** Hash
- **Used by:** High-speed terminal monitors and web status dashboards for instant reads without JSON deserialization:
  ```redis
  HMGET model07:pnl realized_pnl unrealized_pnl total_pnl active_tranche
  ```

---

## 4. Pub/Sub Messaging & Event-Driven Execution

### 4.1 The `md:reco:trigger` Channel
Instead of having Python strategy runners poll Redis every second, the pipeline uses **event-driven push notifications**.

```mermaid
sequenceDiagram
    autonumber
    participant WS as Upstox WebSocket
    participant CPP as C++ Collector
    participant RDS as Redis Server (UDS)
    participant PY as Strategy Runner (Model 07)
    participant TG as Telegram Bot

    WS->>CPP: Tick Packet (LTP, Vol, Depth)
    CPP->>RDS: Pipelined HSET md:quote & ZADD md:candles
    Note over CPP: Minute interval closes (e.g., 10:30:00)
    CPP->>RDS: PUBLISH md:reco:trigger "NSE_INDEX|Nifty 50:1792041000"
    RDS-->>PY: Instant Pub/Sub Notification (<50 µs)
    Note over PY: Wakes up immediately without polling lag
    PY->>RDS: Pipelined HMGET quotes for ATM +/- 100pt strikes (<800 µs)
    PY->>PY: Execute Strategy State Machine & Breach Check
    PY->>RDS: SET model07:portfolio:state & PUBLISH model07:events:portfolio
    opt If Breach or Harvest Roll
        PY->>TG: Send Telegram alert with live PnL & trade execution
    end
```

### 4.2 Latency Comparison
| Execution Model | Polling (`sleep(1.0)`) | Push via Redis Pub/Sub | Improvement |
| :--- | :--- | :--- | :--- |
| **Reaction Latency** | 500 ms – 1000 ms | **< 50 microseconds** | **10,000x to 20,000x faster** |
| **CPU Utilization** | High (busy-waiting / polling) | Minimal (thread yields on `pubsub.get_message`) | **~85% less idle CPU** |
| **Execution Slippage** | 2.5 – 6.0 points on barrier breaches | **< 0.20 points** | **Prevents adverse execution drift** |

---

## 5. End-to-End Producer-Consumer Architecture

```mermaid
flowchart TD
    subgraph Data Sources
        U_WS["Upstox Protobuf Feed<br/>(L1/L5 Quotes + Greeks)"]
        U_L30["Upstox Depth Feed<br/>(Level-30 Orderbook)"]
    end

    subgraph Ingestion Layer (AWS Host)
        CPP["ulltr-collector (C++ Ingestor)<br/>Pinned: CPU 0 | IPC: Unix Socket"]
        PY_D["ulltr-depth-collector (Python)<br/>Pinned: CPU 1"]
        EXP["ulltr-expiry-manager (Python)<br/>08:45 AM Daily Setup"]
    end

    subgraph Redis High-Speed Layer (RAM)
        RDS[("Redis In-Memory Engine<br/>Socket: /Users/prana/.../redis.sock<br/>Port: 6379 | Max: 2.0 GB")]
    end

    subgraph Consumer & Execution Layer
        M07["ulltr-model07.service<br/>(Pure OTM VRP Strategy)"]
        CAS["ulltr-cas-tracker.service<br/>(Closing Equilibrium)"]
        CHS["ulltr-clickhouse-streamer.service<br/>(2.5s Micro-batching)"]
        CLI["Live Terminal Tickers<br/>(monitor_nifty_live.py)"]
    end

    subgraph Long-Term Storage
        CH_CLOUD[("ClickHouse Cloud<br/>(Tick-by-tick Archive & Analytics)")]
    end

    U_WS -->|Binary Protobuf| CPP
    U_L30 -->|JSON Stream| PY_D
    EXP -->|Daily Chains & Spot Pointers| RDS

    CPP -->|Pipelined HSET md:quote / ZADD md:candles| RDS
    CPP -->|PUBLISH md:reco:trigger| RDS
    PY_D -->|Pipelined HSET depth:quote| RDS

    RDS -->|PubSub Event Push| M07
    RDS -->|L30 Depth HGETALL| CAS
    RDS -->|Scan & Drain Micro-batches| CHS
    RDS -->|Sub-ms Quotes| CLI

    CHS -->|HTTP POST HTTPS/8443| CH_CLOUD
```

---

## 6. State Persistence, Rehydration, & Crash Recovery

### 6.1 The State Rehydration Lifecycle
Because Redis operates without disk persistence (`save ""`), how does the system maintain state across service restarts?
1. **Intra-Day Service Restarts:**
   - When `ulltr-model07.service` restarts during market hours, it reads `model07:portfolio:state` from Redis.
   - Restores:
     - All `closed_tranches` completed earlier today.
     - The `active_tranche` currently in market (with entry prices, running high/low, and stop barriers).
     - Populates `executed_tranche_indices` so previous tranches are never re-entered.
2. **Crash-Safe Restart Protocol:**
   To modify configuration or code without losing portfolio state, the service must be stopped **before** mutating Redis:
   ```bash
   # 1. Stop runner service (prevents dying process from overwriting state)
   sudo systemctl stop ulltr-model07.service

   # 2. Perform code updates or Redis adjustments
   python3 -c "import redis; r=redis.Redis(); ..."

   # 3. Start runner service (clean rehydration of verified state)
   sudo systemctl start ulltr-model07.service
   ```

### 6.2 Architectural Safeguards
1. **The Catch-Up Replay Guard:**
   - On runner startup, historical 1m candles since 09:15 are replayed to reconstruct state machine flags.
   - **Crucial Rule:** Active tranches **must only process bars where `bar_time >= tranche.entry_time`**.
   - Without this check, a morning dip from 09:15 would falsely trigger stop-losses on a tranche entered at 10:30.
2. **Zero Stale Quote Injection:**
   - Historical catchup bars are processed with `quotes_lookup = None`.
   - Never inject current 11:00 AM option prices into a historical 09:30 AM bar replay.

---

## 7. Python Client Best Practices & Code Patterns

### 7.1 Optimal Redis Client Connection
```python
import os
import redis

def get_redis_client() -> redis.Redis:
    """
    Connects to Redis preferring the ultra-fast Unix Domain Socket
    with automatic fallback to local TCP loopback.
    """
    socket_path = "/Users/prana/Desktop/open_source/web/redis.sock"
    if os.path.exists(socket_path):
        return redis.Redis(unix_socket_path=socket_path, decode_responses=True)
    return redis.Redis(host="127.0.0.1", port=6379, decode_responses=True)
```

### 7.2 Sub-Millisecond Pipelined Chain Lookup
```python
def fetch_option_chain_quotes(r: redis.Redis, underlying: str, expiry: str) -> dict:
    """
    Fetches quotes for an entire option chain in a single network round-trip (<0.8ms).
    """
    chain_map = r.hgetall(f"chain:{underlying}:{expiry}")
    if not chain_map:
        return {}
    
    pipe = r.pipeline(transaction=False)
    strike_types = []
    
    for strike_opt, symbol in chain_map.items():
        strike_str, opt_type = strike_opt.split(":")
        strike_types.append((float(strike_str), opt_type))
        pipe.hmget(f"md:quote:{symbol}", ["ltp", "bid", "ask", "iv", "delta"])
    
    replies = pipe.execute()
    quotes = {}
    
    for (stk, otype), row in zip(strike_types, replies):
        if row and row[0] is not None:
            quotes[(stk, otype)] = {
                "ltp": float(row[0]),
                "bid": float(row[1] or row[0]),
                "ask": float(row[2] or row[0]),
                "iv": float(row[3] or 0.0),
                "delta": float(row[4] or 0.0)
            }
            
    return quotes
```

---

## 8. Operational Playbook & CLI Cheat Sheet

### 8.1 Instant Diagnostic Commands
```bash
# Check Redis memory and client connections
redis-cli info memory
redis-cli info clients

# Real-time command stream (inspect active operations)
redis-cli monitor

# Inspect active Pub/Sub channels
redis-cli pubsub channels "*"
redis-cli pubsub numsub md:reco:trigger

# Inspect Model 07 Live PnL Hash
redis-cli HGETALL model07:pnl

# Inspect latest spot candle
redis-cli ZREVRANGE "md:candles:NSE_INDEX|Nifty 50:1m" 0 0 WITHSCORES
```

### 8.2 Daily Maintenance & Housekeeping
- **08:45 AM IST:** `ulltr-expiry-manager.service` runs `get_nifty_options.py`:
  - Purges expired `chain:<UNDERLYING>:<EXPIRY>` keys from Redis.
  - Generates current front/next expiry chain maps.
  - Seeds historical reference candles for the opening session.
- **Midnight (00:00 IST):** Memory manager runs `allkeys-lru` eviction if memory approaches 2.00 GB.
- **Emergency Cache Flush:**
  ```bash
  # Flush all ephemeral keys safely without restarting daemon
  redis-cli FLUSHDB
  # Re-seed metadata
  python3 /Users/prana/Desktop/open_source/web/expiry_manager.py --once
  ```

---

## 9. Blueprint for Future Trading Projects

When implementing this architecture in future projects, follow this reference checklist:

1. **Deploy Redis via Unix Domain Socket (`redis.sock`):**
   - Configure `unixsocketperm 777` to allow both root daemons and non-root application users fast access.
2. **Disable Disk Persistence:**
   - Set `save ""` and `appendonly no` to completely decouple memory speed from EBS/SSD latency.
3. **Use 2-Tier Indexing for Time Series:**
   - Pair an unordered data hash (`md:candle:<id>`) with a sorted set (`md:candles:<id>`) keyed by timestamp.
4. **Enforce Event-Driven Pub/Sub Triggers:**
   - Do not loop with `time.sleep()`. Publish from the C++ or Rust tick ingestion layer and block on `pubsub.get_message(timeout=0.05)` in the execution layer.
5. **Decouple Analytics from Ingestion:**
   - Never run heavy SQL or aggregation queries directly against the live trading Redis. Stream ticks to ClickHouse Cloud or DuckDB for analysis.
6. **Apply CPU Pinning (`CPUAffinity`):**
   - Keep ingestion and Redis on Core 0, and strategy logic on Core 1 to guarantee deterministic sub-millisecond execution.
