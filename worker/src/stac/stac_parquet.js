import { parquetMetadataAsync, parquetRead, parquetSchema } from 'hyparquet';
import { fetchWithRetry } from '../lib/request.js';
import { sharedRangeCache } from '../lib/range_cache.js';
import { etagMismatch, strongEtag } from '../lib/http_etag.js';
import { DEFAULT_SOURCE_REFRESH_MS } from '../lib/cache_policy.js';

const SEARCH_COLUMNS = ['id', 'bbox', 'geometry', 'datetime', 'start_datetime', 'end_datetime', 'properties'];
const MAX_INDEX_BYTES = 256 * 1024 * 1024;
const MAX_RANGE_BYTES = 16 * 1024 * 1024;
const METADATA_BYTES = 2 * 1024 * 1024;

async function readBytes(response, expected) {
  if (Number(response.headers.get('content-length')) > expected) {
    await response.body?.cancel();
    throw new Error('Index range response is larger than requested');
  }
  const bytes = new Uint8Array(expected);
  let offset = 0;
  for await (const chunk of response.body) {
    if (offset + chunk.length > expected) throw new Error('Index range response is larger than requested');
    bytes.set(chunk, offset); offset += chunk.length;
  }
  if (offset !== expected) throw new Error('Truncated index range response');
  return bytes;
}

/** Request-scoped readers, with only completed metadata and ranges shared. */
export class STACParquet {
  constructor(logger, { rangeCache = sharedRangeCache, refreshMs = DEFAULT_SOURCE_REFRESH_MS } = {}) {
    this.logger = logger;
    this.rangeCache = rangeCache;
    this.refreshMs = refreshMs;
    this.metadataCache = new Map();
  }

  async open(url, state) {
    let cached = this.metadataCache.get(url);
    if (cached && this.refreshMs > 0 && Date.now() - cached.created >= this.refreshMs) {
      this.metadataCache.delete(url); cached = undefined;
    }
    let byteLength = cached?.byteLength;
    let etag = cached?.etag;
    if (byteLength === undefined) {
      const response = await fetchWithRetry(url, { method: 'HEAD' });
      if (!response.ok) throw new Error(`Index HEAD returned HTTP ${response.status}`);
      byteLength = Number(response.headers.get('content-length'));
      etag = strongEtag(response.headers);
      if (!Number.isSafeInteger(byteLength) || byteLength < 8 || byteLength > MAX_INDEX_BYTES) throw new Error('Invalid index length');
    }
    // Indexes can change in place. Only a strong ETag identifies reusable ranges.
    const reader = this.rangeCache.forRequest({ shared: !!etag });
    const source = { url: new URL(url) };
    if (etag) {
      source.url.searchParams.set('iomaps-stac-etag', etag);
      state.rangeUrl = source.url.href;
      try { state.edge = await globalThis.caches?.open('stac-ranges-v1'); }
      catch (error) { this.logger.error(`STAC range cache unavailable: ${error.message}`); }
    }
    const file = { byteLength, slice: async (start, end = byteLength) => {
      if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start < 0 || end <= start || end > byteLength || end - start > MAX_RANGE_BYTES) {
        throw new Error('Invalid or oversized index byte range');
      }
      const bytes = await reader.fetch({ source, offset: start, length: end - start }, async () => {
        let key;
        if (state.edge) {
          key = new URL(source.url);
          key.searchParams.set('iomaps-stac-range', `${start}-${end}`);
          state.keys.add(key.href);
          let hit;
          try { hit = await state.edge.match(key.href); }
          catch (error) { this.logger.error(`STAC range cache read failed: ${error.message}`); }
          if (hit) return readBytes(hit, end - start);
        }
        const response = await fetchWithRetry(url, { headers: { Range: `bytes=${start}-${end - 1}` } });
        const contentRange = response.headers.get('content-range');
        if (response.status !== 206 || contentRange !== `bytes ${start}-${end - 1}/${byteLength}`) {
          await response.body?.cancel();
          throw new Error(`Invalid index range response: HTTP ${response.status}, ${contentRange}`);
        }
        if (etagMismatch(etag, strongEtag(response.headers), { requireReceived: true })) {
          await response.body?.cancel();
          throw new Error('Index changed during range read');
        }
        const result = await readBytes(response, end - start);
        // Write to the edge cache only after Parquet decoding succeeds.
        if (key) state.downloads.set(key.href, result);
        return result;
      });
      return bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
    } };
    let metadata = cached?.metadata;
    if (!metadata) {
      metadata = await parquetMetadataAsync(file, { initialFetchSize: 64 * 1024 });
      const bytes = JSON.stringify(metadata, (_, v) => typeof v === 'bigint' ? String(v) : v).length * 2;
      if (bytes <= METADATA_BYTES) {
        let total = [...this.metadataCache.values()].reduce((sum, entry) => sum + entry.bytes, 0);
        while (this.metadataCache.size && total + bytes > METADATA_BYTES) {
          const oldest = this.metadataCache.keys().next().value;
          total -= this.metadataCache.get(oldest).bytes; this.metadataCache.delete(oldest);
        }
        this.metadataCache.set(url, { metadata, byteLength, etag, bytes, created: Date.now() });
      }
    } else {
      this.metadataCache.delete(url); this.metadataCache.set(url, cached);
    }
    return { file, metadata };
  }

  async read(url, { searchOnly = false, rowStart, rowEnd, positions } = {}) {
    if (positions?.length === 0) return [];
    const state = { keys: new Set(), downloads: new Map() };
    try {
      const { file, metadata } = await this.open(url, state);
      const names = parquetSchema(metadata).children.map(c => c.element.name);
      const columns = searchOnly ? SEARCH_COLUMNS.filter(name => names.includes(name)) : undefined;
      let rows;
      // Hyparquet 1.25 misdecodes some dictionary strings with offset indexes.
      // Row-group and column pruning work without that optional page-level path.
      const options = { file, metadata, rowFormat: 'object', utf8: false, columns, rowStart, rowEnd };
      if (positions) {
        rows = [];
        let groupStart = 0;
        for (const group of metadata.row_groups) {
          const groupEnd = groupStart + Number(group.num_rows);
          const selected = positions.filter(position => position >= groupStart && position < groupEnd);
          // Skip unrelated groups and release temporary decoded columns between groups.
          if (selected.length) await parquetRead({ ...options, rowStart: selected[0], rowEnd: selected.at(-1) + 1,
            onComplete: values => { for (const position of selected) rows.push(values[position - selected[0]]); } });
          groupStart = groupEnd;
        }
      } else await parquetRead({ ...options, onComplete: values => { rows = values; } });
      for (const [key, bytes] of state.downloads) {
        try {
          // Cache API rejects 206, so store validated ranges as HTTP 200.
          await state.edge.put(key, new Response(bytes, { headers: { 'Cache-Control': 'public, max-age=86400' } }));
        } catch (error) { this.logger.error(`STAC range cache write failed: ${error.message}`); }
      }
      return rows;
    } catch (error) {
      this.metadataCache.delete(url);
      if (state.rangeUrl) this.rangeCache.invalidate(state.rangeUrl);
      for (const key of state.keys) {
        try { await state.edge?.delete(key); }
        catch (cacheError) { this.logger.error(`STAC range cache invalidation failed: ${cacheError.message}`); }
      }
      throw error;
    }
  }
}
