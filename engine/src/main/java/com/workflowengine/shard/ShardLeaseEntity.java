package com.workflowengine.shard;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.time.Instant;

/**
 * One row of {@code shard_lease}: the server allowed to append history for a
 * shard, and the epoch that fences a previous server.
 *
 * <p>Phase 21. {@link ShardOwnership} is the only writer. {@code epoch} starts
 * at 1 and increases when a server acquires, steals, or releases the shard.
 * It is not JPA {@code @Version}. {@code ownerId} is null after a graceful
 * release so another server can take the shard without waiting for
 * {@code leasedUntil}. {@code leasedUntil} is an engine {@code Clock} instant,
 * not PostgreSQL {@code now()}.
 *
 * <p>Not thread-safe. Callers lock the row with {@code PESSIMISTIC_WRITE}
 * inside the transaction that acquires, renews, releases, or fences it.
 * Identity is {@code shardId}. Lombok generates the getters, setters, and the
 * JPA constructor.
 */
@Getter
@Setter
@NoArgsConstructor
@Entity
@Table(name = "shard_lease")
public class ShardLeaseEntity {

    /** Shard number, {@code 0} inclusive through the configured count exclusive. */
    @Id
    @Column(name = "shard_id", nullable = false)
    private int shardId;

    /**
     * Server that holds the lease, or null after a graceful release. At most
     * 128 characters, matching {@code workflow.shard.owner-id}.
     */
    @Column(name = "owner_id", length = 128)
    private String ownerId;

    /**
     * Fencing token. Greater than or equal to 1. A stale owner still carrying
     * an older value fails the append check.
     */
    @Column(name = "epoch", nullable = false)
    private long epoch;

    /**
     * Engine-clock instant through which {@code ownerId} holds the shard.
     * Null is not a live lease. Equal to the clock is already expired.
     */
    @Column(name = "leased_until")
    private Instant leasedUntil;
}
