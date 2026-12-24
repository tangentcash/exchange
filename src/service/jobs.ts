import { AssetId } from 'tangentsdk';
import { Exchange } from './exchange'
import { Blockchain } from './blockchain';
import { Peers } from './peers';
import { QuoteResult, Quotes, symbolOf } from './market';
import { OrderSide, Trade } from '../types';
import { Log } from '../logging';
import BigNumber from 'bignumber.js';

export class Jobs {
    static assetPrices: {
        blacklist: Set<string>,
        timeout: NodeJS.Timeout | null,
    } = {
        blacklist: new Set<string>(),
        timeout: null
    };
    static assetCleanup: NodeJS.Timeout | null = null;
    static pairCleanup: NodeJS.Timeout | null = null;
    static marketData: NodeJS.Timeout | null = null;
    static preattestationData: {
        interval: number,
        timeout: NodeJS.Timeout | null
    } = {
        interval: 30_000,
        timeout: null
    };

    static async runAssetPrices(interval: number, runDeferred?: boolean): Promise<void> {
        return new Promise<void>((resolve, reject) => {
            if (this.assetPrices.timeout != null)
                return resolve();

            this.assetPrices.timeout = setTimeout(async () => {
                try {
                    const baseSymbol = Quotes.globalBase();
                    if (!baseSymbol)
                        throw new Error('global base must be set');

                    const base = AssetId.fromHandle(baseSymbol);
                    const assets = (await Exchange.getAssetHandles()).sort((a, b) => Number(Quotes.aliasOf(symbolOf(a)) != symbolOf(a)) - Number(Quotes.aliasOf(symbolOf(b)) != symbolOf(b)));
                    const cache: Record<string, Omit<Trade, 'id' | 'pairId'>> = { };
                    const trades: { asset: AssetId, trade: Omit<Trade, 'id' | 'pairId'> }[] = [];
                    const fits = { realtime: 0, fallback: 0, currency: 0, cache: 0 };
                    const native = new AssetId().id;
                    for (let i = 0; i < assets.length; i++) {
                        const asset = assets[i];
                        if (asset.id == native || this.assetPrices.blacklist.has(asset.id))
                            continue;

                        const symbol = symbolOf(asset);
                        const parent = cache[symbol];
                        try {
                            const price: QuoteResult = parent ? { value: parent.price, source: 'cache' } : await Quotes.crossPriceOf(asset, base);
                            const delta = 2 * Math.random() - 1;
                            let trade: Omit<Trade, 'id' | 'pairId'> = parent ? parent : {
                                side: delta > 0 ? OrderSide.Buy : OrderSide.Sell,
                                price: price.value.multipliedBy(1 + delta * 0.0001),
                                quantity: new BigNumber(0),
                                time: new Date()
                            };
                            ++fits[price.source];
                            if (!parent)
                                cache[symbol] = trade;

                            trades.push({ asset: asset, trade: trade });
                        } catch (exception: any) {
                            Log.info(`job ${symbol} market sync failed:`, exception);
                            if (Quotes.isWhitelistingError(exception))
                                this.assetPrices.blacklist.add(asset.id);
                        }
                    }

                    try {
                        await Exchange.isolate((connection) => Exchange.setOracleTrades(trades, connection));
                    } catch (exception) {
                        Log.info('job market sync failed:', exception);
                    }

                    Log.info(`job market sync: OK complete (trades: ${trades.length}/${assets.length}, realtime: ${fits.realtime}, fallback: ${fits.fallback}, currency: ${fits.currency}, cache: ${fits.cache})`);
                    Peers.broadcast(trades);
                    this.assetPrices.timeout = null;
                    resolve();
                } catch (exception) {
                    this.assetPrices.timeout = null;
                    reject(exception);
                }
                this.runAssetPrices(interval, true);
            }, runDeferred ? interval : 0);
        });
    }
    static async runAssetCleanup(interval: number, runDeferred?: boolean): Promise<void> {
        return new Promise<void>((resolve, reject) => {
            this.assetCleanup = setTimeout(async () => {
                try {
                    try {
                        const result = await Exchange.eraseGarbageAssets();
                        Log.info(`job asset cleanup: ${result} assets erased`);
                    } catch (exception) {
                        Log.error(`job asset cleanup error:`, exception);
                    }

                    this.assetCleanup = null;
                    resolve();
                } catch (exception) {
                    this.assetCleanup = null;
                    reject(exception);
                }
                Exchange.clearCache();
                this.runAssetCleanup(interval, true);
            }, runDeferred ? interval : 0);
        });
    }
    static async runPairCleanup(interval: number, runDeferred?: boolean): Promise<void> {
        return new Promise<void>((resolve, reject) => {
            this.pairCleanup = setTimeout(async () => {
                try {
                    try {
                        const result = await Exchange.eraseGarbagePairs();
                        Log.info(`job pair cleanup: ${result} pairs erased`);
                    } catch (exception) {
                        Log.error(`job pair cleanup error:`, exception);
                    }

                    this.pairCleanup = null;
                    resolve();
                } catch (exception) {
                    this.pairCleanup = null;
                    reject(exception);
                }
                Exchange.clearCache();
                this.runPairCleanup(interval, true);
            }, runDeferred ? interval : 0);
        });
    }
    static async runMarketData(interval: number, runDeferred?: boolean): Promise<void> {
        return new Promise<void>((resolve, reject) => {
            this.marketData = setTimeout(async () => {
                try {
                    try {
                        await Exchange.precomputeMarketData();
                        Log.info(`job market data: OK`);
                    } catch (exception) {
                        Log.error(`job market data error:`, exception);
                    }

                    this.marketData = null;
                    resolve();
                } catch (exception) {
                    this.marketData = null;
                    reject(exception);
                }
                this.runMarketData(interval, true);
            }, runDeferred ? interval : 0);
        });
    }
    static async runPreattestationsData(config?: { interval?: number }, runDeferred?: boolean): Promise<void> {
        const { promise, resolve } = Promise.withResolvers<void>();
        if (this.preattestationData.timeout != null) {
            resolve();
            return promise;
        }

        if (typeof config?.interval == 'number' && config.interval > 0)
            this.preattestationData.interval = config.interval;

        this.preattestationData.timeout = setTimeout(async () => {
            try {
                if (await Exchange.hasPendingBookings()) {
                    await Blockchain.pollPreattestations();
                    Log.info('job preattestations pull: OK complete');
                }
            } catch (exception) {
                Log.error('job preattestations pull error:', exception);
            }

            this.preattestationData.timeout = null;
            this.runPreattestationsData(config, true);
            resolve();
        }, runDeferred ? this.preattestationData.interval : 0);
        return promise;
    }
}