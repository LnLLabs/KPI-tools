# KPI-tools

Tools for Cardano mainnet KPI metrics.

## Plutus fees index range

Standalone script that indexes Cardano mainnet blocks in-memory for a requested UTC time window and computes **Plutus execution fees** (script-only component). Uses UTxO RPC for block streaming (range scan, no persistent storage).

### Setup

```bash
pip install -r requirements.txt
```

### Credentials

- **--api-key**: Demeter UTxO RPC key (required).
- **--blockfrost-project-id**: Blockfrost project ID for bootstrap (recommended; avoids Koios 429 rate limits).

### Usage

```bash
python scripts/plutus_fees_index_range.py \
  --utxorpc-endpoint "cardano-mainnet.utxorpc-m1.demeter.run:443" \
  --api-key "YOUR_DMTR_KEY" \
  --blockfrost-project-id "YOUR_BLOCKFROST_PROJECT_ID" \
  --start "2026-01-01T00:00:00Z" \
  --end "2026-01-02T00:00:00Z"
```

- **--start**, **--end**: UTC time range (ISO-8601, e.g. `2024-01-01T00:00:00Z`).
- **--utxorpc-endpoint**: UTxO RPC host:port.
- **--api-key**: Demeter UTxORPC token (sent as `dmtr-api-key` header).
- **--blockfrost-project-id**: Blockfrost project ID for bootstrap (preferred; slot+hash derived via Blockfrost, no Koios).
- **--bootstrap-blockfrost-url**: Blockfrost API base (default: mainnet).
- **--start-slot**, **--start-hash**, **--start-height**: Optional explicit start block for DumpHistory.
- **--no-koios-bootstrap**: Disable bootstrap fallback. If used without Blockfrost, you must provide `--start-slot` and `--start-hash`.
- **--bootstrap-koios-url**: Koios URL used when Blockfrost is not configured.
- **--dump-batch-size**: Blocks per DumpHistory request (default 25; reduce if hitting 4MB limit).
- **--verbose**: Include per-redeemer breakdown in JSON.
- **--json-only**: Print only JSON, no human summary.

### Output

- Machine-readable JSON:
  - Core totals: `start_utc`, `end_utc`, `block_count`, `tx_count`, `tx_with_plutus_count`, `redeemer_count`, `plutus_fees_lovelace`, `plutus_fees_ada`
  - Period aggregates: `period_totals.epochly[]`, `period_totals.monthly[]`, `period_totals.weekly[]`, `period_totals.daily[]`
  - Period stats: `period_stats.epochly`, `period_stats.monthly`, `period_stats.weekly`, `period_stats.daily` (max/min/average)
  - Chart data: `chart.granularity` and `chart.series[]` (hour/day buckets with lovelace + ADA)
  - Optional `tx_breakdown` with `--verbose`
- Human summary: totals, period sections, max/min/average per period, ASCII chart (unless `--json-only`).

### Assumptions

- **Metric**: Sum of Plutus redeemer execution cost per tx, computed from redeemer ex-units using current protocol `prices.memory` and `prices.steps`.
- **Data source**: UTxO RPC `SyncService.DumpHistory` (historical block dumps).
- **Time filter**: Block timestamps; blocks in `[start, end]` are included.

### Caveats

- **Intersection requirement**: DumpHistory needs a valid start block (slot+hash). Use `--blockfrost-project-id` (recommended) or Koios for bootstrap; or provide `--start-slot` and `--start-hash` with `--no-koios-bootstrap`.
- **Provider rate limits**: Demeter/Koios limits may apply; use smaller windows when needed.

## Plutus fees created

Script that returns **Plutus execution fees** (script-only component) for a given UTC time range on Cardano mainnet, using **UTxO RPC**. (Alternative implementation; see **Plutus fees index range** for the standalone indexer.)

### Setup

```bash
pip install -r requirements.txt
```

### Credentials

Pass your Demeter key via `--api-key`.

### Usage

```bash
python scripts/plutus_fees_created.py \
  --utxorpc-endpoint "cardano-mainnet.utxorpc-m1.demeter.run:443" \
  --api-key "YOUR_DMTR_KEY" \
  --start "2026-01-01T00:00:00Z" \
  --end "2026-01-02T00:00:00Z"
```

- **--start**, **--end**: UTC time range (ISO-8601, e.g. `2024-01-01T00:00:00Z`).
- **--utxorpc-endpoint**: UTxO RPC host:port.
- **--api-key**: Demeter UTxORPC token (sent as `dmtr-api-key` metadata).
- **--start-slot**, **--start-hash**, **--start-height**: Optional explicit intersection point for `FollowTip`.
- **--no-koios-bootstrap**: Disable Koios bootstrap. If used, you must provide `--start-slot` and `--start-hash`.
- **--bootstrap-koios-url**: Optional Koios URL used only to map timestamp -> start block ref.
- **--verbose**: Include per-redeemer breakdown in JSON.
- **--json-only**: Print only JSON, no human summary.

### Output

- Machine-readable JSON:
  - Core totals: `start_utc`, `end_utc`, `block_count`, `tx_count`, `tx_with_plutus_count`, `redeemer_count`, `plutus_fees_lovelace`
  - Pretty period aggregates: `period_totals.yearly[]`, `period_totals.monthly[]`, `period_totals.daily[]`
  - Chart data: `chart.granularity` and `chart.series[]` (hour/day buckets with lovelace + ADA)
  - Optional `tx_breakdown` with `--verbose`
- Human summary:
  - Totals in lovelace + ADA
  - Yearly/Monthly/Daily fee sections
  - ASCII chart (auto hour granularity for short ranges, day granularity for longer ranges)

### Assumptions

- **Metric**: Sum of Plutus redeemer execution cost per tx, computed from UTxO RPC redeemer ex-units using current protocol `prices.memory` and `prices.steps`.
- **UTxO RPC source**: block/tx/redeemer data is streamed from `SyncService.FollowTip`.
- **Time filter**: Block timestamps are used to include blocks in `[start, end]`.

### Caveats

- **Intersection requirement**: UTxO RPC `FollowTip` needs a valid block intersection point (slot+hash). The script can bootstrap this from Koios unless `--no-koios-bootstrap` is used.
- **Provider rate limits**: Demeter/Koios limits can still apply; use smaller windows when needed.

## Average chain density

Script that returns the **lowest per-epoch chain density** for a given UTC time range on Cardano mainnet, using the [Koios](https://koios.rest/) API. Density is computed per epoch (blocks in that epoch / slots per epoch); the script returns the minimum density among all epochs that overlap the time stretch.

### Usage

```bash
python scripts/chain_density_average.py --start "2026-01-01T00:00:00Z" --end "2026-01-02T00:00:00Z"
```

- **--start**, **--end**: UTC time range (ISO-8601, e.g. `2024-01-01T00:00:00Z`).
- **--koios-base-url**: Koios API base (default: `https://api.koios.rest/api/v1`).
- **--koios-config**: Koios config path (default: `config/koios.json`).
- **--page-size**: Blocks per page (1–1000, default 1000).
- **--json-only**: Print only JSON, no human summary.

### Output

- Machine-readable JSON:
  - `start_utc`, `end_utc`, `start_ts`, `end_ts`
  - `epochs_in_range`: list of epoch numbers overlapping the range
  - `slots_per_epoch`: slots used for the density denominator (from epoch_params or 432000)
  - `per_epoch`: list of `{epoch_no, block_count, slots_per_epoch, chain_density}` per epoch
  - `min_chain_density`: lowest chain density among those epochs
  - `min_chain_density_epoch_no`: epoch number where the minimum occurred
- Human summary: range, epochs in range, slots per epoch, and lowest density (with epoch).

### Assumptions

- **Metric**: Per-epoch chain density = block count in that epoch / slots per epoch. The script returns the **minimum** of these densities over all epochs that overlap the time range.
- **Time filter**: Blocks in range determine which epochs are considered; for each such epoch, the **full epoch** block count is used (not only blocks in the range).
- **Slots per epoch**: From Koios `epoch_params` when available, otherwise 432000 (mainnet).

### Caveats

- **Full-epoch counts**: For each epoch in range, the script fetches the full epoch block count (paginated), so ranges spanning many epochs can take longer and more requests.
- **Rate limits**: Koios may return 429; the script retries with exponential backoff. For large ranges, use a smaller `--page-size` or run in off-peak times.
- **Pagination**: Blocks are fetched in pages (max 1000 per request). Very long ranges can take many requests.

## Plutus execution units consumed

Script that returns **Plutus CPU units consumed** and **Plutus memory units consumed** for a given UTC time range on Cardano mainnet, using the [Koios](https://koios.rest/) API.

### Usage

```bash
python scripts/plutus_units_consumed.py --start "2026-01-01T00:00:00Z" --end "2026-01-02T00:00:00Z"
```

- **--start**, **--end**: UTC time range (ISO-8601, e.g. `2024-01-01T00:00:00Z`).
- **--koios-base-url**: Koios API base (default: `https://api.koios.rest/api/v1`).
- **--koios-config**: Koios config path (default: `config/koios.json`).
- **--page-size**: Blocks per page (1–1000, default 1000).
- **--json-only**: Print only JSON, no human summary.
- **--csv PATH**: Write a one-row CSV export to `PATH`.

### Output

- Machine-readable JSON:
  - Core totals: `start_utc`, `end_utc`, `block_count`, `tx_count`, `tx_with_plutus_count`, `redeemer_count`
  - Consumed units: `cpu_units_consumed`, `mem_units_consumed`
  - Available units estimate: `cpu_units_available`, `mem_units_available`
  - Utilization percentages: `cpu_percent_of_available`, `mem_percent_of_available`
  - Availability source note: `availability_estimation`
- Human summary:
  - Consumed vs available CPU and Mem units
  - CPU% and Mem% of available execution capacity
- CSV export (with `--csv`): one row containing all core totals, consumed/available units, percentages, and availability source.

### Assumptions

- **Consumed metric**: Sum of redeemer execution units from `tx_info.plutus_contracts[].input.redeemer` fields (`ex_units_steps` / `ex_units_mem`, with compatibility fallbacks).
- **Available metric**: Per-block capacity from epoch protocol parameters (`max_block_ex_steps`, `max_block_ex_mem`) multiplied by block count in the selected range.
- **Coverage fallback**: If epoch parameters are missing for some blocks, current `/cli_protocol_params` limits are used for uncovered blocks.
- **Time filter**: Based on block timestamps; all blocks with `block_time` in `[start, end]` are included.
