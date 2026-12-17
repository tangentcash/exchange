<div align="center">
    <br />
    <img src="https://github.com/tangentcash/cash/blob/main/var/favicon.png?raw=true" alt="Tangent Protocol Logo" width="100" />
    <h3>Tangent Exchange</h3>
</div>
<div align="center">

[![Project website](https://img.shields.io/badge/Tangent-Exchange-b0f406.svg?logo=data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHhtbG5zOnhsaW5rPSJodHRwOi8vd3d3LnczLm9yZy8xOTk5L3hsaW5rIiB2ZXJzaW9uPSIxLjEiIHdpZHRoPSI2NDBweCIgaGVpZ2h0PSI2NDBweCIgc3R5bGU9InNoYXBlLXJlbmRlcmluZzpnZW9tZXRyaWNQcmVjaXNpb247IHRleHQtcmVuZGVyaW5nOmdlb21ldHJpY1ByZWNpc2lvbjsgaW1hZ2UtcmVuZGVyaW5nOm9wdGltaXplUXVhbGl0eTsgZmlsbC1ydWxlOmV2ZW5vZGQ7IGNsaXAtcnVsZTpldmVub2RkIj4gDQogICAgPHJlY3QgZmlsbD0iI2IwZjQwNiIgeD0iMCIgeT0iMCIgd2lkdGg9IjY0MCIgaGVpZ2h0PSI2NDAiIHJ4PSIxNjAiIHJ5PSIxNjAiLz4NCiAgICA8cGF0aCBmaWxsPSIjMDAwMDAwIiBkPSJNIDMwNS41LDEzOS41IEMgMzA4LjI2NSwxMzkuNzk4IDMxMC43NjUsMTQwLjc5OCAzMTMsMTQyLjVDIDMyMC44MzksMTUyLjg1MyAzMjguMTcyLDE2My41MiAzMzUsMTc0LjVDIDM0Ny45MTQsMTk1LjMyNSAzNjAuNTgxLDIxNi4zMjUgMzczLDIzNy41QyA0MDguNDI2LDI5Mi41ODcgNDQzLjQyNiwzNDcuOTIgNDc4LDQwMy41QyA0ODQuMzAyLDQxNC4xMjEgNDkwLjEzNiw0MjQuOTU1IDQ5NS41LDQzNkMgNDk0LjA4NCw0MzguODM1IDQ5Mi40MTcsNDQxLjUwMiA0OTAuNSw0NDRDIDM3Ni44MzQsNDQ0LjUgMjYzLjE2Nyw0NDQuNjY3IDE0OS41LDQ0NC41QyAxNDcuODE5LDQ0MS43OTcgMTQ2LjE1Myw0MzkuMTMxIDE0NC41LDQzNi41QyAxNDcuNjMzLDQyOC41MTkgMTUxLjQ2Nyw0MjAuODUyIDE1Niw0MTMuNUMgMTc4Ljc0OCwzNzcuNjczIDIwMS4yNDgsMzQxLjY3MyAyMjMuNSwzMDUuNUMgMjM1Ljk2OSwyODUuMjQ4IDI0OC45NjksMjY1LjI0OCAyNjIuNSwyNDUuNUMgMjY0LjE0NSwyNDQuMzA0IDI2NS44MTEsMjQzLjMwNCAyNjcuNSwyNDIuNUMgMjczLjE3OSwyNDMuMzM5IDI3Ny4zNDYsMjQ2LjMzOSAyODAsMjUxLjVDIDI5Ny4wMjUsMjc3Ljg0OSAzMTMuMTkyLDMwNC42ODIgMzI4LjUsMzMyQyAzMjMuNTk1LDM0MC44OTkgMzE2LjI2MiwzNDYuODk5IDMwNi41LDM1MC4wQyAzMDMuNTE4LDM1MC40OTggMzAwLjUxOCwzNTAuNjY1IDI5Ny41LDM1MC41QyAyOTYuMzEyLDM0OS42MzYgMjk1LjE0NSwzNDguNjM2IDI5NCwzNDcuNUMgMjg2LjMwNCwzMzQuOTkyIDI3OC40NywzMjIuNjYgMjcwLjUsMzEwLjVDIDI2OS4xOTIsMzA2LjU5NyAyNjcuNjkyLDMwNi41OTcgMjY2LDMxMC41QyAyNDkuMDYyLDMzOC40MzMgMjMxLjcyOSwzNjYuMDk5IDIxNCwzOTMuNSBDIDIxMS4yNzQsMzk3LjYxOSAyMDkuMTA3LDQwMS45NTIgMjA3LjUsNDA2LjVDIDIxNy4wNDMsNDA2LjYyOSAyMjYuMzc3LDQwNi42MjkgMjM1LjUsNDA2LjVDIDI4OS4yNjQsNDA3LjgzIDM0Mi45MzEsNDA3LjgzIDM5Ni41LDQwNi41QyA0MDguNSw0MDYuNSA0MDguNSw0MDYuNSA0MDguNSw0MDYuNSIgLz4NCjwvc3ZnPg==)](https://tangent.cash)
[![Discord server](https://img.shields.io/badge/Discord-Server-5865f2?logo=discord)](https://discord.gg/TyubmucCTB)

</div>

## Project Information

Tangent Exchange is a decentralized trading analytics system on the Tangent Protocol blockchain, offering a trustless, peer-to-peer infrastructure. It combines a sophisticated order book with automated liquidity pools, enabling seamless cross-chain trading through a unified interface. This project does not faciliate any actual trading and it doesn't hold or process user funds/payments, instead it builds a reliable data source for UI apps by analyzing the data from deployed smart contracts present in **src/abi** directory.

### Order Book & Trading Logic
The platform supports a diverse range of order types, including market, limit, stop, stop-limit, and trailing orders. Execution strategies are flexible, allowing users to configure policies like **GTC**, **AON**, **IOC**, and **FOK**. Users also gain access to real-time market depth with iceberg order support and historical price series.

### Liquidity & Asset Management
Complementing the order book are **Automated Market Making (AMM)** pools featuring concentrated liquidity, where providers can define custom min/max price ranges. The system tracks real-time balances, distinguishing between available funds and those locked in orders or pools. Users can discover assets via handles, chains, or checksums, with support for poly-assets (synthetic representations of external assets) to bridge multiple blockchains.

### Architecture & Performance

Tangent Exchange prioritizes speed and reliability through a robust technical stack:
*   **Database:** Built on **PostgreSQL** with the **TimescaleDB** extension for efficient time-series storage.
*   **Caching:** Uses **NodeCache** for in-memory storage of high-frequency data like asset mappings.
*   **Real-time Streaming:** **WebSocket** channels deliver instant updates on orders, trades, and market data.
*   **Background Sync:** Automated jobs handle price updates, data cleanup, and precomputed market metrics.

### Interoperability & Security

The exchange acts as a relay server, monitoring specific blockchain events (Config, Order, Pool, Swap, AssetTier) to maintain state. It enforces strict **input validation** and **asset whitelisting** for oracle queries, ensuring only trusted assets receive automated off-chain pricing while all other assets may build their price charts only from the on-chain data. All transactions benefit from blockchain-secured finality, while the database utilizes foreign key constraints to maintain integrity.

_Oracle data is used to build the pricing charts and is available only on the running instance and is not synced between the peers_

### Key Trading Features
*   **Dynamic Routing:** Multi-hop pathfinding with slippage constraints.
*   **Cross-Asset Pairs:** Synthetic pairs derived from underlying asset relationships.
*   **Tiered Fees:** Dynamic maker/taker fees based on volume and configurable exponents.
*   **Maintenance Jobs:** Automated cleanup for orphaned assets and inactive trading pairs.

### Relay API

The relay (`src/service/relay.ts`) serves the public HTTP API and the websocket channel.

**Conventions**
*   Routes are registered per verb as GET or POST (below); GET takes parameters in the query string, POST in a JSON body. Every value — query or body — is JSON-decoded when possible (`amount=0.5` arrives as a number, handles as strings), and every route is callable over the websocket channel regardless of its verb. Responses use a single envelope: `{ "error": null, "result": … }` or `{ "error": "message", "result": null }` (plus `retryAfter` for rate-limited booking calls).
*   **Assets** are referenced by handle (`CHAIN`, `CHAIN:TOKEN`, `CHAIN:TOKEN:CONTRACT_ADDRESS` — e.g. `BTC`, `ETH:USDC:0x…`, native `TAN`), compact-hex asset id, or internal numeric id. Parameter names indicate the expected form: `*Hash`/`handle` take a handle/asset id, while `chain`/`token`/`contractAddress` take split components (resolved via `AssetId.fromHandle`). **Ids** (`pairId`, `orderId`, `poolId`) are numeric (decimal or hex accepted).
*   **Amounts/prices** are decimals; **`slippage`** is a fraction within `[0; 1]` (`0.005` = 0.5%); **`interval`** is in seconds; **`page`** is 0-based pagination. **Accounts** are addressed by `account` (Tangent address) or `id` (internal id), with optional `resync` to bypass cached balances.
*   Stable data (global metrics, fully closed candle series) is served with long `Cache-Control` max-age headers.

**Assets & chains**

| Route | Params | Result |
|---|---|---|
| `GET /assets` | `base`? | bootstrap bundle: price descriptors, chain descriptors, contracts, tip, fiat rate |
| `GET /asset/prices` | — | price descriptors per symbol |
| `GET /asset/descriptors` | — | registered chains (divisibility, finality, token/composition/routing policies) |
| `GET /asset/query` | `query`? | up to 1024 asset handles matching a symbol/term; without a term, the first 1024 indexed assets |
| `GET /asset` | one of `id` \| `handle` \| `chain`+`token`+`contractAddress` | internal id + asset resolution |

**Market data**

| Route | Params | Result |
|---|---|---|
| `GET /market` | `id` \| `accountId` | contract record |
| `GET /contracts`, `GET /contract` | `type` (dex/dlp/ams/uap) | registered contracts |
| `GET /market/metrics` | — | global counts and volume |
| `GET /market/rate` | `base` | fiat rate for the base handle |
| `GET /market/pairs` | — | aggregated pairs |
| `GET /market/pair` | `primaryAssetHash`, `secondaryAssetHash`, `createIfNotExists`? | one pair |
| `GET /market/pair/assets` | `pairId` | underlying assets of a pair |
| `GET /market/pair/logs` | `pairId`, `page` | trade/activity log |
| `GET /market/pair/price/series` | `pairId`, `interval`, `page` | candles `[time, volume, open, low, high, close]` |
| `GET /market/pair/price/levels` | `pairId`, `levels` (≤128) | depth ask/bid (concentrated curves included) |
| `GET /market/pools`, `GET /market/pool` | `page` / `id` | pools and best pools |
| `GET /market/pools/delegated`, `GET /market/pool/delegated` | — / `id` | delegated pools |
| `GET /market/assets` | `assetHash`, `liquidity`? | assets tradeable against one asset, optional DEX liquidity |
| `GET /market/price` | `primaryAssetHash`, `secondaryAssetHash`, `interval`? | last price or TWAP |
| `GET /market/price/history` | `assetHashes` (comma list), `interval`, `points` (≤31) | price history |
| `GET /market/order` | `id` | one order |
| `GET /market/paths` | `assetHashIn`, `assetHashOut`, `amountIn`, `slippage` | routed swap paths: per-hop legs with min/max output |

**Accounts**

| Route | Params | Result |
|---|---|---|
| `GET /account` | account | internal id resolution |
| `GET /account/balances` | account, `resync`? | available/unavailable per asset + price |
| `GET /account/orders` | account, `pairId`?, `active`?, `page` | orders |
| `GET /account/pools` | account, `pairId`?, `active`?, `page` | pools |
| `GET /account/pools/delegated` | account, `pairId`?, `active`?, `page` | delegated pools |
| `GET /account/delegations` | account | delegation states |
| `GET /account/tiers` | account, `pairId` | volume and maker/taker fee tiers per pair side |

**Cross-chain swaps (AMS)**

| Route | Params | Result |
|---|---|---|
| `GET /swaps` | `asset`, `amount`, `id`? | booking lookup (bookings are unique by asset + exact amount) |
| `GET /swaps/history` | `publicKey`/`publicKeys`, `status`/`statuses`, `page` | booking history |
| `GET /swaps/quote` | `assetOut`, `amount`?, `assetIn`?+`slippage`? (in/out asset ids or handles) | wallet-facing bridge selection: bridge instance and fee rates, signed send fee quota, routed on-chain path |
| `POST /swaps` | `asset`, `amount`, `publicKey`, `referral`? | reserve a booking (rate-limited, see below); returns the exact booked `amount` |
| `POST /swaps/preview` | `depositHash`, `bridgeHash`, `routingAddress`, `tokenPath`, `feePath`, `feeQuote`?, `signature` | simulated settlement: gas, output asset/amount |
| `POST /swaps/spend` | same as preview | executes settlement (swap + bridge withdrawal) |
| `POST /swaps/respend` | `depositHash`, `broadcastHash`, `bridgeHash`, `routingAddress`, `feeQuote`?, `signature` | retries a failed withdrawal |
| `GET /swaps/estimation` | `mode`, `from`, `to`, `amount`, `slippage`? — see **Swap Estimation** below | cost quote of the requested settlement way with human-readable assets |

**Websocket channel (`/`)** — one JSON message per call: `{ "id": …, "method": "get:/market/paths", "params": { … } }`, where the method is the HTTP verb plus the route path (`get:/…`, `post:/…`); the response is the same envelope with the request `id` echoed. `{"method": "post://", "params": {"accounts": ["<address>", …]}}` subscribes the connection to account-scoped events. Events are pushed as `{ "event": [<type>, <data>] }` (no `id`): `chain` `{ t }` — block height; `contract` `{}`; `order` `{}`; `pool` `{ id, a }` — pool id, active flag; `dp` `{}`; `trade` `{ p, s, b, a, d, r, q }` — primary/secondary asset ids, quote base, account, side, price, quantity; `level` `{}`; `booking` `{ a, m }` — asset id, amount. Block-driven events (`chain`, `contract`, `order`, `pool`, `dp`, `trade`, `level`) are delivered after each block finishes processing as a single bundle event `["bundle", [[<type>, <data>], …]]`, ordered per channel and filtered to the subscriptions of each connection; clients unpack the bundle and apply the inner events in order. `booking` stays immediate. The separate `/prices` websocket is the peer-to-peer price batch feed (exchange-to-exchange traffic, not a client API).

### Anti-DoS: Booking Rate Limits

Swap booking submissions (`POST /swaps`, also via the websocket channel) are throttled with two in-memory scopes:
*   **Per instance** — global bookings per minute across all clients (`bookingsPerMinute`, default `64`).
*   **Per user** — bookings per minute keyed by client address (`bookingsPerIpPerMinute`, default `1`).

Configured in `relay.rateLimits` of `indexer.json`. Nothing is written to the database: client addresses live only as per-process salted SHA-256 hashes with sliding 60-second windows. When a limit is hit the relay rejects the call with a message and a structured `retryAfter` field (seconds until the next slot frees). Which address to trust is set by `relay.ipSource`: `direct` (default, socket address — use when no reverse proxy is in front, e.g. local/regtest instances; spoofing headers is then impossible), `x-real-ip` (nginx-fronted deployments), or `x-forwarded-for` (leftmost entry).

### Swap Estimation

`GET /swaps/estimation` quotes the full cost of swapping token A into token B for one settlement way, chosen by the caller — for external integrations that do not work with internal asset ids (complementing the wallet-facing `GET /swaps/quote`):

*   **`mode`** — required, `onchain` or `crosschain`; anything else is rejected. The response is that one quote flattened at the top level, discriminated by the echoed `mode` field — an `onchain` result never carries bridge fields, a `crosschain` result never carries network-fee fields.
*   **`from` / `to`** — human-readable token specs: `CHAIN` (`BTC`, `TAN`), `CHAIN:TOKEN` (`ETH:USDC`) or `CHAIN:TOKEN:CONTRACT_ADDRESS` (`ETH:USDC:0x...`); raw asset ids (hex/decimal) are accepted too. Specs resolve through `AssetId.fromHandle` into Tangent asset handles.
*   **`amount`** — amount of the input asset. **`slippage`** — fraction within `[0; 1)` (default `0.005` = 0.5%), applied cumulatively along the route.
*   **`mode=onchain`** — direct swap inside the Tangent network: route legs with per-leg execution price and min/max output, expected receive, worst receive within slippage, effective rate, price impact vs a near-zero-size reference fill, `fillable` (liquidity can fill the whole amount within slippage; swaps are all-or-none), and the current network `gasPrice` in TAN (the on-chain transaction fee is gasPrice x gas used, paid by the sender).
*   **`mode=crosschain`** — atomic swap using Tangent as intermediary: lock the input on its source chain, swap through Tangent liquidity, release the output on the destination chain. Same route/receive fields plus the selected bridge, the destination network fee (`sendFee`, denominated in the destination chain base asset, signed-quote expiry included), that fee converted into units of the output asset (`sendFeeCost`, expected and worst), and `net` receive after the fee is deducted from the output. The source-chain lock fee is paid by the sender at deposit time and is not included. `depositPrecision`/`validityBlocks` expose the AMS booking constraints.

`available`/`reason` explain any inability (no liquidity route, no bridge supply, output consumed by the destination fee, both assets native to Tangent, …). To compare settlement ways, request the same trade twice with each `mode`; each is cached for 15 seconds per mode/asset pair/amount/slippage (`expiresIn`).

## Dependencies
* [bignumber.js](https://github.com/MikeMcl/bignumber.js)
* [fastify](https://github.com/fastify/fastify)
* [node-cache](https://github.com/valery-mesh/node-cache)
* [postgres](https://github.com/porsager/postgres)
* [tangentsdk](https://github.com/tangentcash/sdk)
* [@fastify/cors](https://github.com/fastify/fastify-cors)
* [@fastify/websocket](https://github.com/fastify/fastify-websocket)

## License
This project is licensed under the MIT license