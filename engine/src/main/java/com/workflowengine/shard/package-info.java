/**
 * Shard ownership for history appends (Phase 21).
 *
 * <p>A <strong>shard</strong> is a fixed bucket of workflow executions.
 * {@code shard_id = floorMod(workflowId.hashCode(), shardCount)} and the value
 * stored at admission never changes. A <strong>lease</strong> in
 * {@code shard_lease} names the one server allowed to append history for that
 * shard. The <strong>epoch</strong> is the fencing token: it increases when a
 * server acquires, steals, or releases the lease, and an append that still
 * holds an older epoch is rejected. {@code leased_until} is read from the
 * engine {@code Clock}, so tests move time instead of sleeping.
 *
 * <p>Kafka stays the carrier. Each server uses its own consumer group and
 * drops a result for a shard it does not hold. The server that holds the shard
 * appends, including a cancel, a terminate, a heartbeat, and a retry promotion.
 * {@code GET}, a query, and an idempotent {@code POST} do not append and may
 * run on any server.
 */
package com.workflowengine.shard;
