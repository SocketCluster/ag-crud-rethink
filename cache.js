const AsyncStreamEmitter = require('async-stream-emitter');

let Cache = function (options) {
  AsyncStreamEmitter.call(this);
  this._cache = {};
  this.options = options || {};
  this.cacheDuration = this.options.cacheDuration || 10000;
  this.cacheDisabled = !!this.options.cacheDisabled;
};

Cache.prototype = Object.create(AsyncStreamEmitter.prototype);

Cache.prototype._getResourcePath = function (query) {
  if (!query.type || !query.id) {
    return null;
  }
  return query.type + '/' + query.id;
};

Cache.prototype._simplifyQuery = function (query) {
  return {
    type: query.type,
    id: query.id
  };
};

Cache.prototype.set = function (query, data, resourcePath) {
  if (!resourcePath) {
    resourcePath = this._getResourcePath(query);
  }
  let entry = {
    resource: data
  };

  let existingCache = this._cache[resourcePath];
  if (existingCache && existingCache.timeout) {
    clearTimeout(existingCache.timeout);
  }

  entry.timeout = setTimeout(() => {
    let oldCacheEntry = this._cache[resourcePath] || {};
    delete this._cache[resourcePath];
    this.emit('expire', {
      query: this._simplifyQuery(query),
      oldCacheEntry
    });
  }, this.cacheDuration);

  this._cache[resourcePath] = entry;
};

Cache.prototype.clear = function (query) {
  let resourcePath = this._getResourcePath(query);

  let oldCacheEntry = this._cache[resourcePath];
  if (oldCacheEntry) {
    if (oldCacheEntry.timeout) {
      clearTimeout(oldCacheEntry.timeout);
    }
    delete this._cache[resourcePath];
    this.emit('clear', {
      query: this._simplifyQuery(query),
      oldCacheEntry
    });
  }
};

Cache.prototype.get = function (query, resourcePath) {
  if (!resourcePath) {
    resourcePath = this._getResourcePath(query);
  }
  let entry = this._cache[resourcePath] || {};
  return entry.resource;
};

/*
  Returns the resource from the cache, or loads it using the provider.

  Each field of a resource is read and subscribed to separately, so requests for the same
  resource must share a single database read; those which arrive while it is pending wait for
  its result.

  An entry is cleared when its resource changes (see _readResource in index.js). The change may
  come from another host, so it can arrive while a read is pending. The result of that read may
  be outdated; it is only given to the requests which were already waiting and is not cached.
  Later requests share a new read.

  The expiry is rolling: each hit extends it, so a busy resource stays in memory until it
  changes. With a fixed expiry, it would be read from the database again at regular intervals,
  and each of those reads could overlap with a realtime update and return an old value after
  clients have received the new one.
*/
Cache.prototype.pass = async function (query, provider) {
  if (this.cacheDisabled) {
    return provider();
  }

  let resourcePath = this._getResourcePath(query);
  if (!resourcePath) {
    // Bypass cache for unidentified resources.
    return provider();
  }

  let cacheEntry = this.get(query, resourcePath);

  if (cacheEntry) {
    this.emit('hit', {
       query,
       cacheEntry
    });
    if (cacheEntry.pending) {
      return cacheEntry.promise;
    }
    // Extend the timeout.
    this.set(query, cacheEntry, resourcePath);
    return cacheEntry.resource;
  }

  this.emit('miss', {query});
  cacheEntry = {
    pending: true,
    patch: {}
  };

  this.set(query, cacheEntry, resourcePath);
  cacheEntry.promise = this._load(query, provider, cacheEntry, resourcePath);
  this.emit('set', {
    query: this._simplifyQuery(query),
    cacheEntry
  });

  return cacheEntry.promise;
};

Cache.prototype._load = async function (query, provider, pendingEntry, resourcePath) {
  let data;
  try {
    data = await provider();
  } catch (error) {
    // Otherwise the entry would stay pending until it expires, and anything which reads
    // the resource in the meantime would get the same error.
    if (this.get(query, resourcePath) === pendingEntry) {
      this.clear(query);
    }
    throw error;
  }

  // If the entry was cleared during the read, the data may be outdated so it is not cached.
  if (this.get(query, resourcePath) !== pendingEntry) {
    return data;
  }

  if (data) {
    Object.assign(data, pendingEntry.patch);
  }

  let newCacheEntry = {
    resource: data
  };

  this.set(query, newCacheEntry, resourcePath);
  this.emit('set', {
    query: this._simplifyQuery(query),
    cacheEntry: newCacheEntry
  });

  return data;
};

Cache.prototype.update = function (query) {
  if (!query.value || typeof query.value !== 'object') return;
  let resourcePath = this._getResourcePath(query);
  if (resourcePath) {
    let cacheEntry = this.get(query, resourcePath);
    if (cacheEntry) {
      let target = cacheEntry.pending ? cacheEntry.patch : cacheEntry.resource;
      if (!target || typeof target !== 'object') return;
      for (let [field, value] of Object.entries(query.value)) {
        // Assigning to __proto__ would replace the cached object's prototype.
        if (field === '__proto__') continue;
        target[field] = value;
      }
      this.emit('update', {
        query,
        cacheEntry
      });
    }
  }
};

module.exports = Cache;
