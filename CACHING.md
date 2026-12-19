# Resource caching

This document explains how `ag-crud-rethink` caches resources, how the cache is kept up to date when several workers and hosts are involved, and which gaps remain.

The relevant code is in `cache.js` and in these functions of `index.js`: `_readResource`, `_scheduleResourceChannelCleanup` and `_cleanupResourceChannel`.

## Why there is a cache

Clients read and subscribe to each field of a resource separately. A page which shows 100 fields of a resource makes 100 reads and 100 subscriptions, and the access check of each subscription needs the resource too. Without a cache, each of these would be a database read.

Each worker has its own in-memory cache, with one entry per resource. It is used by:

- reads of a resource or of one of its fields
- the access check which is made when a client subscribes to a resource or field

It is not used by:

- views, which query the database for a list of IDs; the resources themselves are then read through the cache
- updates and deletes, which read the current resource from the database first

## Overview

1. `_readResource` subscribes the worker to the channel of the resource (`crud>Type/id`), unless it is already subscribed.
2. `Cache.pass` returns the cached resource, or loads it from the database.
3. Every create, update and delete publishes to that channel. Workers which receive the message clear their entry, so the next read goes to the database.
4. The subscription is dropped once the resource is no longer being read.

Anything which caches a resource must go through `_readResource`. An entry without a subscription would not be cleared when the resource changes.

With SCC (SocketCluster's horizontally scalable broker, `scc-broker`), the messages reach the workers of every host. Without it, they only reach the worker which published them.

Realtime updates do not depend on the cache. New field values are published to the channel of each field (`crud>Type/id/field`) and are sent directly to the clients which subscribe to it.

## Sharing database reads

When a resource is not cached, the first request adds a pending entry and starts a database read. Requests which arrive in the meantime wait for the promise of that entry, so there is one database read however many requests there are. If it fails, they all receive the error and the entry is removed, so that the next request tries again.

This applies per worker. With 4 workers, the same resource can be read from the database up to 4 times.

## Changes during a database read

A change can arrive while a database read is pending, possibly from another host:

| Step | Worker A | Worker B |
| --- | --- | --- |
| 1 | Starts to read the resource; the database returns the old value | |
| 2 | | Updates the resource and publishes the change |
| 3 | Receives the change and clears the pending entry | |
| 4 | Receives the old value from the database | |

At step 4, the old value is only given to the requests which were already waiting when the change arrived. It is not cached. Requests which arrive after step 3 share a new database read, which returns the new value.

There are no retries, so a client which keeps changing a resource cannot make a request loop. A change costs about one database read per worker, at most.

If the worker updates the resource itself while a read is pending, `Cache.update` keeps the new values in the `patch` of the pending entry, and they are applied to the result if the entry is still there.

## Why the expiry is rolling

An entry expires after `cacheDuration` (10 seconds by default), and each hit starts that time again. A busy resource therefore stays in memory until it changes.

With a fixed expiry, a busy resource would be read from the database again at regular intervals. Each of those reads could overlap with a realtime update, in which case a client could receive the new value in realtime and then the old value from its slower read.

The drawback is that if a change is missed, the outdated entry lasts for as long as the resource keeps being read. This is why it matters that changes are not missed, which is what the next two sections are about.

## Part 1: staying subscribed after a change (implemented)

Subscribing takes effect immediately within a worker, but takes time to reach SCC. Until then, the worker does not receive the changes made by other workers, and SCC does not send them later.

The subscription used to be dropped each time the resource changed, and created again by the next read. Every change was therefore followed by a short period during which another one could be missed, so quick edits from different hosts were the most likely way to end up with an outdated entry.

The subscription is now kept when the resource changes:

- When an entry is cleared, `_scheduleResourceChannelCleanup` starts a timer of `cacheDuration`. There is one timer per resource, which restarts each time its entry is cleared.
- When the timer ends, or when an entry expires, `_cleanupResourceChannel` drops the subscription, unless the resource has been cached again.

This also avoids an unsubscribe and a subscribe message for each change. The cost is that a worker can receive the changes of a resource for up to `cacheDuration` after it was last cleared, even if nothing reads it.

The table shows a simulation of 3 workers which constantly read and changed 20 resources, with a simulated database and simulated SCC delays. Each row is the total of 6 runs. Conflicts were far more frequent than in normal use, so the numbers show the effect of the change rather than what to expect in production.

| SCC delay | Version | Outdated entries at the end | Subscribe and unsubscribe messages |
| --- | --- | --- | --- |
| Up to 8 ms | Before | 1 of 360 | 82,462 |
| Up to 8 ms | After | 0 of 360 | 360 |
| Up to 20 ms | Before | 12 of 360 | 74,967 |
| Up to 20 ms | After | 0 of 360 | 360 |

## Part 2: the first read of a resource (remaining gap)

**This is not implemented.** A change can still be missed when a worker starts to read a resource which it is not subscribed to yet:

| Time | Worker A | Worker B (e.g. on another host) |
| --- | --- | --- |
| 0 ms | Subscribes to the resource and starts to read it | |
| 2 ms | Receives the value from the database and caches it | |
| 3 ms | Its subscription has not reached SCC yet | Updates the resource and publishes the change |
| 5 ms | Its subscription becomes active | |

Worker A never receives the change. Its entry stays outdated until the resource changes again, or until it has not been read for `cacheDuration`.

### Conditions and effect

- The change has to come from another worker, after the database was read and before the subscription became active. This is usually a few milliseconds. There is no gap if the subscription becomes active first.
- It can only happen when the worker is not subscribed yet, so not after each change.
- Reads which go through that worker return the old value in the meantime.
- Access checks use the same entry. If the missed change removed a user's access, that user can still read the resource or subscribe to it through that worker. A subscription which was approved in this way lasts until the client unsubscribes or disconnects.
- The database is not affected, and updates and deletes check access against the database.

### Possible fix

`scc-broker-client` emits a `subscribe` event when SCC has confirmed a subscription. The entry of the resource could be discarded once at that moment, while keeping the subscription, so that the next read gets the current value.

This needs a method in this module which discards an entry, and code in the application which calls it, since this module does not have access to the SCC client. It relies on part 1: if discarding an entry dropped the subscription, the next read would subscribe again and the cycle would repeat.

### Cost

- Up to one more database read each time a worker subscribes to a resource. It is per resource, not per field, and is only needed if the resource is read again after the confirmation.
- No added latency.
- Little effect if clients keep reading the same resources, but up to twice as many reads of individual resources if they mostly open different ones, for example when browsing through long lists.

It was left out because the gap is small and the cost depends on the application.

## Other limitations

- **SCC outages.** Messages which are published while a worker is disconnected from SCC are lost. Part 2 would not cover this fully.
- **Changes made outside of this module.** Writing to RethinkDB directly does not publish anything. Call `notifyUpdate` or `notifyResourceUpdate` afterwards to clear the cache and notify clients.
- **Several workers without SCC.** Workers do not receive each other's changes, so each one can return outdated resources. Use SCC or set `cacheDisabled` to `true`.

## Options

| Option | Default | Description |
| --- | --- | --- |
| `cacheDuration` | `10000` | How long an entry is kept after it was last read, in milliseconds. Also how long a subscription is kept after a change. |
| `cacheDisabled` | `false` | Reads every resource from the database. Defaults to `true` if there is no `agServer`. |

## Changing this code

Test the following, with delays on both the database and the messages between workers:

- Many simultaneous requests for a resource make one database read and one subscription.
- A change which arrives during a database read does not leave the old value in the cache, including if the older read finishes last.
- After all changes have stopped, the cache of every worker matches the database.
- No subscriptions or timers are left once resources are no longer being read.
