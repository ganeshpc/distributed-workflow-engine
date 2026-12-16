package com.workflowengine.shard;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.support.TransactionTemplate;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Decides which executions this process may append history for.
 *
 * <p>Phase 21. A shard is {@code floorMod(workflowId.hashCode(), shardCount)}.
 * {@link UUID#hashCode()} is specified by Java and is stable across JVMs.
 * {@link Math#floorMod(int, int)} is used because a negative hash must still
 * land in {@code 0 .. shardCount-1}. The count is fixed for the life of the
 * database. Admission stores the value on the execution.
 *
 * <p>Ownership is a row in {@code shard_lease}. Acquiring, stealing, or
 * releasing a shard increments {@code epoch}. {@link #fence} runs inside the
 * caller's append transaction, locks that row, and throws when the owner or
 * the epoch is no longer the pair this process acquired. The row lock is held
 * until that transaction commits, so a new owner cannot land between the check
 * and the append. Renewal does not increment the epoch.
 *
 * <p>Renewal runs on a daemon thread named {@code shard-lease-}, not on the
 * {@code schedule-} thread. The engine {@link Clock} decides whether a lease
 * is live. A failed renew drops that shard before the method returns, and a
 * failed tick drops every shard: if ownership is uncertain, this process does
 * not append. {@link #crash} simulates process death by dropping local
 * ownership without releasing the rows. A renew or acquire already inside
 * its transaction rolls back when it sees that flag, so death cannot push
 * {@code leased_until} later or take a shard the process did not yet hold.
 * Graceful shutdown releases them
 * (owner cleared, epoch incremented) so a peer can take them immediately.
 *
 * <p>Preferred shards (empty configuration means all of them) are taken as
 * soon as they are free. A non-preferred shard is taken when its lease is not
 * live, which is how a dead owner's shards move, and how a graceful release is
 * picked up. A missing non-preferred row is left alone until one lease period
 * has passed on the engine clock, so two servers starting together do not
 * both grab every shard. A live epoch is extended only when this process
 * already stored that epoch. Another process with the same {@code owner_id}
 * does not adopt it.
 *
 * <p>This type is a Spring singleton. The local epoch map is guarded by one
 * monitor. That monitor is never held across a database call, so an append
 * transaction that already has a connection cannot deadlock the pool against
 * renewal. Not safe to call {@link #fence} outside a transaction.
 * {@link #prepareAppend} must be called with no transaction open, because it
 * commits its own.
 */
@Slf4j
@Component
public class ShardOwnership {

    private final EntityManager entityManager;
    private final TransactionTemplate tx;
    private final Clock clock;
    private final String ownerId;
    private final int shardCount;
    private final Duration lease;
    private final Duration renewEvery;
    private final Set<Integer> preferred;
    private final Instant startedAt;
    private final Map<Integer, Owned> owned = new HashMap<>();
    private final Object monitor = new Object();
    private final ScheduledExecutorService renewer;

    private volatile boolean crashed;
    private volatile boolean renewPaused;

    /**
     * Validates shard configuration and builds the renew thread. Leases are taken in {@link #start}.
     *
     * @param entityManager lease row lock and insert
     * @param transactionManager transactions for acquire, renew, and release
     * @param clock engine clock for {@code leased_until}; tests move this
     * @param shardCount fixed shard count, at least 1
     * @param ownerId this server's id, 1..128 characters; blank generates one
     * @param leaseMs how long a renew keeps the shard, in milliseconds
     * @param renewIntervalMs delay between renewals; must be shorter than the lease
     * @param prefer comma-separated shard ids or inclusive ranges such as
     * {@code 0-7}; blank means every shard
     */
    public ShardOwnership(
            EntityManager entityManager,
            PlatformTransactionManager transactionManager,
            Clock clock,
            @Value("${workflow.shard.count:16}") int shardCount,
            @Value("${workflow.shard.owner-id:}") String ownerId,
            @Value("${workflow.shard.lease-ms:30000}") long leaseMs,
            @Value("${workflow.shard.renew-interval-ms:10000}") long renewIntervalMs,
            @Value("${workflow.shard.prefer:}") String prefer
    ) {
        if (shardCount < 1 || shardCount > 4096) {
            throw new IllegalArgumentException("workflow.shard.count must be 1..4096");
        }
        if (leaseMs <= 0 || renewIntervalMs <= 0 || renewIntervalMs >= leaseMs) {
            throw new IllegalArgumentException("shard renew interval must be shorter than the lease");
        }
        String resolved = ownerId == null || ownerId.isBlank()
                ? UUID.randomUUID().toString()
                : ownerId.trim();
        if (resolved.length() > 128) {
            throw new IllegalArgumentException("workflow.shard.owner-id must be at most 128 characters");
        }
        this.entityManager = entityManager;
        this.tx = new TransactionTemplate(transactionManager);
        this.clock = clock;
        this.ownerId = resolved;
        this.shardCount = shardCount;
        this.lease = Duration.ofMillis(leaseMs);
        this.renewEvery = Duration.ofMillis(renewIntervalMs);
        this.preferred = parsePrefer(prefer, shardCount);
        this.startedAt = clock.instant();
        this.renewer = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "shard-lease-");
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * Takes preferred free shards, then starts the renew thread.
     */
    @PostConstruct
    public void start() {
        log.info("shard owner started ownerId={} shardCount={} leaseMs={} renewMs={} preferred={}",
                ownerId, shardCount, lease.toMillis(), renewEvery.toMillis(), preferred.size());
        leaseTick();
        renewer.scheduleWithFixedDelay(this::safeTick, renewEvery.toMillis(), renewEvery.toMillis(),
                TimeUnit.MILLISECONDS);
    }

    /**
     * Stops renewal and, unless {@link #crash} already ran, releases every
     * shard this process still holds.
     */
    @PreDestroy
    public void shutdown() {
        renewer.shutdown();
        try {
            if (!renewer.awaitTermination(5, TimeUnit.SECONDS)) {
                renewer.shutdownNow();
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            renewer.shutdownNow();
        }
        List<OwnedRelease> releasing;
        synchronized (monitor) {
            if (crashed) {
                return;
            }
            renewPaused = true;
            releasing = new ArrayList<>();
            for (Map.Entry<Integer, Owned> entry : owned.entrySet()) {
                releasing.add(new OwnedRelease(entry.getKey(), entry.getValue()));
            }
        }
        for (OwnedRelease held : releasing) {
            releaseOne(held.shard(), held.owned());
        }
    }

    /**
     * This server's lease owner id.
     *
     * @return non-blank id of at most 128 characters
     */
    public String ownerId() {
        return ownerId;
    }

    /**
     * Shard of an execution. Stable for the life of {@code workflowId}.
     *
     * @param workflowId execution id; not null
     * @return {@code 0} inclusive through the shard count exclusive
     */
    public int shardOf(UUID workflowId) {
        if (workflowId == null) {
            throw new IllegalArgumentException("workflowId is required");
        }
        return Math.floorMod(workflowId.hashCode(), shardCount);
    }

    /**
     * A new id whose shard this process currently holds.
     *
     * <p>Called on the request thread before the admit transaction. Does not
     * acquire shards it does not already hold.
     *
     * @return workflow id
     * @throws ShardNotOwnedException when this process holds no shard
     */
    public UUID workflowIdOnHeldShard() {
        int budget = shardCount * 64;
        for (int attempt = 0; attempt < budget; attempt++) {
            UUID candidate = UUID.randomUUID();
            if (holds(shardOf(candidate))) {
                return candidate;
            }
        }
        throw new ShardNotOwnedException("server " + ownerId + " holds no shard for a new execution");
    }

    /**
     * Whether the local lease is still inside its engine-clock deadline.
     *
     * @param shard shard id
     * @return false after {@link #crash}, after expiry, and after a failed renew
     */
    public boolean holds(int shard) {
        synchronized (monitor) {
            return holdsLocked(shard);
        }
    }

    /**
     * Shards whose local lease is currently inside its deadline.
     *
     * @return immutable snapshot
     */
    public Set<Integer> heldShards() {
        synchronized (monitor) {
            Instant now = clock.instant();
            Set<Integer> held = new HashSet<>();
            if (!crashed) {
                for (Map.Entry<Integer, Owned> entry : owned.entrySet()) {
                    if (entry.getValue().leasedUntil().isAfter(now)) {
                        held.add(entry.getKey());
                    }
                }
            }
            return Set.copyOf(held);
        }
    }

    /**
     * Whether background work for {@code shard} should run on this process.
     *
     * <p>True when the lease is held, when it is preferred, or when this
     * process still has a local epoch to renew. False after {@link #crash}.
     *
     * @param shard shard id
     * @return false when another server's live shard should be left alone
     */
    public boolean ownsOrPrefers(int shard) {
        synchronized (monitor) {
            if (crashed) {
                return false;
            }
            return holdsLocked(shard) || preferred.contains(shard) || owned.containsKey(shard);
        }
    }

    /**
     * Makes sure a local live lease exists, acquiring one when this process is
     * allowed to, and reports whether an append may be attempted.
     *
     * <p>Call with no transaction open. A shard this process does not prefer
     * and has never held returns false without locking the lease row.
     *
     * @param shard shard id
     * @return true when {@link #fence} can see a local epoch
     */
    public boolean prepareAppend(int shard) {
        synchronized (monitor) {
            if (crashed) {
                return false;
            }
            if (holdsLocked(shard)) {
                return true;
            }
            if (!preferred.contains(shard) && !owned.containsKey(shard)) {
                return false;
            }
        }
        return tryAcquire(shard);
    }

    /**
     * Locks {@code shard}'s lease and requires the epoch this process holds.
     *
     * <p>Must run inside the append transaction, before that transaction
     * dirties the instance. The pessimistic lock stays until the caller
     * commits or rolls back. The local map is not touched while that lock is
     * waited on. On rejection the matching local epoch is dropped and
     * {@link ShardNotOwnedException} is thrown, which rolls the append back.
     *
     * @param shard shard id stored on the execution
     * @throws ShardNotOwnedException when this process must not append
     */
    public void fence(int shard) {
        Owned local;
        synchronized (monitor) {
            if (crashed) {
                throw new ShardNotOwnedException("owner " + ownerId + " has crashed");
            }
            local = owned.get(shard);
            Instant now = clock.instant();
            if (local == null || !local.leasedUntil().isAfter(now)) {
                owned.remove(shard);
                throw new ShardNotOwnedException("shard " + shard + " is not held by " + ownerId);
            }
        }
        ShardLeaseEntity row = entityManager.find(
                ShardLeaseEntity.class, shard, LockModeType.PESSIMISTIC_WRITE);
        Instant now = clock.instant();
        if (row == null
                || !ownerId.equals(row.getOwnerId())
                || row.getEpoch() != local.epoch()
                || row.getLeasedUntil() == null
                || !row.getLeasedUntil().isAfter(now)) {
            dropEpoch(shard, local.epoch());
            throw new ShardNotOwnedException(
                    "shard " + shard + " fence rejected owner " + ownerId + " epoch " + local.epoch());
        }
    }

    /**
     * Renews leases this process holds and takes shards that are free or expired.
     *
     * <p>The {@code shard-lease-} thread calls this. Tests call it to avoid
     * waiting for the delay. A paused or crashed process does nothing.
     */
    public void leaseTick() {
        if (crashed || renewPaused) {
            return;
        }
        List<Integer> current;
        synchronized (monitor) {
            if (crashed || renewPaused) {
                return;
            }
            current = new ArrayList<>(owned.keySet());
        }
        for (int shard : current) {
            if (crashed || renewPaused) {
                return;
            }
            renewOne(shard);
        }
        for (int shard = 0; shard < shardCount; shard++) {
            if (crashed || renewPaused) {
                return;
            }
            if (!holds(shard)) {
                tryAcquire(shard);
            }
        }
    }

    /**
     * Drops local ownership and stops renewal without changing {@code shard_lease}.
     *
     * <p>This is process death, as opposed to {@link #shutdown()}. The rows
     * stay until {@code leased_until}, then a peer's {@link #leaseTick} takes
     * them and increments the epoch. Later {@link #shutdown} does not release
     * them again. A lease transaction that sees this flag rolls back instead
     * of committing a new deadline.
     */
    public void crash() {
        synchronized (monitor) {
            crashed = true;
            renewPaused = true;
            owned.clear();
        }
        log.warn("shard owner crashed ownerId={}", ownerId);
    }

    /**
     * Stops the renew thread from extending or dropping leases.
     *
     * <p>Tests use this so a stolen epoch is still local when the next append
     * runs. Production renewal is not paused.
     */
    public void pauseRenewal() {
        renewPaused = true;
    }

    /**
     * Lets {@link #leaseTick} run again after {@link #pauseRenewal()}.
     */
    public void resumeRenewal() {
        if (!crashed) {
            renewPaused = false;
        }
    }

    private void safeTick() {
        try {
            leaseTick();
        } catch (RuntimeException ex) {
            log.error("shard lease tick failed ownerId={}", ownerId, ex);
            synchronized (monitor) {
                owned.clear();
            }
        }
    }

    private void renewOne(int shard) {
        Owned local;
        synchronized (monitor) {
            local = owned.get(shard);
        }
        if (local == null || crashed || renewPaused) {
            return;
        }
        try {
            Outcome outcome = leaseTransaction(local.epoch(), () -> renewMutate(shard, local));
            synchronized (monitor) {
                if (!crashed) {
                    applyLocked(shard, outcome);
                }
            }
        } catch (RuntimeException ex) {
            dropEpoch(shard, local.epoch());
            log.error("shard renew failed shardId={} ownerId={}", shard, ownerId, ex);
        }
    }

    private boolean tryAcquire(int shard) {
        if (crashed) {
            return false;
        }
        Owned local;
        synchronized (monitor) {
            if (crashed) {
                return false;
            }
            if (holdsLocked(shard)) {
                return true;
            }
            local = owned.get(shard);
        }
        Outcome outcome;
        try {
            Long knownEpoch = local == null ? null : local.epoch();
            outcome = leaseTransaction(knownEpoch, () -> acquireMutate(shard, knownEpoch));
        } catch (DataIntegrityViolationException ex) {
            log.info("shard acquire race shardId={} ownerId={}", shard, ownerId);
            return false;
        } catch (RuntimeException ex) {
            if (local != null) {
                dropEpoch(shard, local.epoch());
            }
            log.error("shard acquire failed shardId={} ownerId={}", shard, ownerId, ex);
            return false;
        }
        if (outcome != null && !outcome.won() && outcome.forget()) {
            outcome = Outcome.forget(local == null ? -1 : local.epoch());
        }
        synchronized (monitor) {
            if (crashed) {
                return false;
            }
            applyLocked(shard, outcome);
            return holdsLocked(shard);
        }
    }

    /**
     * Runs one lease write. {@link #crash} rolls the transaction back so a
     * dead process cannot commit a later {@code leased_until} or a new owner.
     *
     * @param knownEpoch epoch this process already stored, or null
     * @param body mutation that runs only while this process has not crashed
     * @return the mutation's outcome, or a forget or miss when {@code crashed} is set
     */
    private Outcome leaseTransaction(Long knownEpoch, Supplier<Outcome> body) {
        try {
            return tx.execute(status -> {
                if (crashed) {
                    status.setRollbackOnly();
                    return knownEpoch == null ? Outcome.miss() : Outcome.forget(knownEpoch);
                }
                Outcome result = body.get();
                if (crashed) {
                    status.setRollbackOnly();
                    return knownEpoch == null ? Outcome.miss() : Outcome.forget(knownEpoch);
                }
                return result;
            });
        } catch (UnexpectedRollbackException ex) {
            return knownEpoch == null ? Outcome.miss() : Outcome.forget(knownEpoch);
        }
    }

    /**
     * Applies a committed lease result. Caller holds {@code monitor}. A forget
     * drops the map entry only when it still has {@code outcome}'s epoch, so a
     * newer acquire is not erased by a stale renew.
     *
     * @param shard shard id
     * @param outcome committed result; null is treated as a failed renew of nothing
     */
    private void applyLocked(int shard, Outcome outcome) {
        if (crashed) {
            return;
        }
        if (outcome == null || !outcome.won()) {
            if (outcome != null && outcome.forget()) {
                Owned current = owned.get(shard);
                if (current != null && current.epoch() == outcome.epoch()) {
                    owned.remove(shard);
                }
            }
            return;
        }
        Owned current = owned.get(shard);
        if (current != null && current.epoch() > outcome.epoch()) {
            return;
        }
        boolean changed = current == null || current.epoch() != outcome.epoch();
        owned.put(shard, new Owned(outcome.epoch(), outcome.leasedUntil()));
        if (changed) {
            log.info("shard acquired shardId={} ownerId={} epoch={}", shard, ownerId, outcome.epoch());
        }
    }

    private void dropEpoch(int shard, long epoch) {
        synchronized (monitor) {
            Owned current = owned.get(shard);
            if (current != null && current.epoch() == epoch) {
                owned.remove(shard);
            }
        }
    }

    /**
     * Extends {@code leased_until} when the row still has {@code local}'s epoch.
     * Does not increment the epoch. Runs inside the renew transaction.
     *
     * @param shard shard id
     * @param local epoch this renew is allowed to extend
     * @return forget of that epoch when the row was stolen
     */
    private Outcome renewMutate(int shard, Owned local) {
        ShardLeaseEntity row = locked(shard);
        if (row == null || !ownerId.equals(row.getOwnerId()) || row.getEpoch() != local.epoch()) {
            return Outcome.forget(local.epoch());
        }
        if (crashed) {
            return Outcome.forget(local.epoch());
        }
        Instant until = until(clock.instant());
        row.setLeasedUntil(until);
        return Outcome.won(row.getEpoch(), until);
    }

    /**
     * Inserts or steals {@code shard} when the lease is not live. A live lease
     * owned by someone else is not locked. Runs inside the acquire transaction.
     *
     * @param shard shard id
     * @param knownEpoch epoch this process already stored, or null when it has none
     * @return the epoch now held, or a miss
     */
    private Outcome acquireMutate(int shard, Long knownEpoch) {
        if (crashed) {
            return knownEpoch == null ? Outcome.miss() : Outcome.forget(knownEpoch);
        }
        Instant now = clock.instant();
        ShardLeaseEntity peek = entityManager.find(ShardLeaseEntity.class, shard);
        if (peek != null && activelyHeldByOther(peek, now)) {
            return Outcome.forget(-1);
        }
        ShardLeaseEntity row = locked(shard);
        if (row != null && activelyHeldByOther(row, now)) {
            return Outcome.forget(-1);
        }
        Instant until = until(now);
        if (row == null) {
            if (!preferred.contains(shard) && now.isBefore(startedAt.plus(lease))) {
                return Outcome.miss();
            }
            ShardLeaseEntity created = new ShardLeaseEntity();
            created.setShardId(shard);
            created.setOwnerId(ownerId);
            created.setEpoch(1L);
            created.setLeasedUntil(until);
            entityManager.persist(created);
            entityManager.flush();
            return Outcome.won(1L, until);
        }
        boolean mine = ownerId.equals(row.getOwnerId());
        boolean live = live(row, now);
        if (mine && live) {
            if (knownEpoch != null && knownEpoch.longValue() == row.getEpoch()) {
                row.setLeasedUntil(until);
                return Outcome.won(row.getEpoch(), until);
            }
            return Outcome.forget(knownEpoch == null ? -1L : knownEpoch);
        }
        long next = row.getEpoch() + 1;
        row.setOwnerId(ownerId);
        row.setEpoch(next);
        row.setLeasedUntil(until);
        return Outcome.won(next, until);
    }

    /**
     * Clears the owner and increments the epoch when {@code local} still holds
     * the row. Does not run while the map monitor is held.
     *
     * @param shard shard id
     * @param local epoch this shutdown is allowed to release
     */
    private void releaseOne(int shard, Owned local) {
        try {
            Boolean released = tx.execute(status -> {
                ShardLeaseEntity row = locked(shard);
                if (row == null || !ownerId.equals(row.getOwnerId()) || row.getEpoch() != local.epoch()) {
                    return false;
                }
                row.setOwnerId(null);
                row.setEpoch(row.getEpoch() + 1);
                row.setLeasedUntil(clock.instant().truncatedTo(ChronoUnit.MICROS));
                return true;
            });
            dropEpoch(shard, local.epoch());
            if (Boolean.TRUE.equals(released)) {
                log.info("shard released shardId={} ownerId={}", shard, ownerId);
            } else {
                log.warn("shard release skipped shardId={} ownerId={} reason=not_owner", shard, ownerId);
            }
        } catch (RuntimeException ex) {
            dropEpoch(shard, local.epoch());
            log.error("shard release failed shardId={} ownerId={}", shard, ownerId, ex);
        }
    }

    private ShardLeaseEntity locked(int shard) {
        return entityManager.find(ShardLeaseEntity.class, shard, LockModeType.PESSIMISTIC_WRITE);
    }

    private boolean holdsLocked(int shard) {
        if (crashed) {
            return false;
        }
        Owned local = owned.get(shard);
        return local != null && local.leasedUntil().isAfter(clock.instant());
    }

    private boolean activelyHeldByOther(ShardLeaseEntity row, Instant now) {
        return row.getOwnerId() != null && !ownerId.equals(row.getOwnerId()) && live(row, now);
    }

    private static boolean live(ShardLeaseEntity row, Instant now) {
        return row.getOwnerId() != null
                && row.getLeasedUntil() != null
                && row.getLeasedUntil().isAfter(now);
    }

    private Instant until(Instant now) {
        return now.plus(lease).truncatedTo(ChronoUnit.MICROS);
    }

    /**
     * Parses {@code workflow.shard.prefer}.
     *
     * @param text blank, a list, or inclusive ranges such as {@code 0-7,8}
     * @param count shard count
     * @return every shard when {@code text} is blank
     */
    static Set<Integer> parsePrefer(String text, int count) {
        if (text == null || text.isBlank()) {
            Set<Integer> all = new HashSet<>();
            for (int shard = 0; shard < count; shard++) {
                all.add(shard);
            }
            return Set.copyOf(all);
        }
        Set<Integer> parsed = new HashSet<>();
        for (String part : text.split(",")) {
            String token = part.trim();
            if (token.isEmpty()) {
                continue;
            }
            int dash = token.indexOf('-');
            if (dash > 0) {
                int start = Integer.parseInt(token.substring(0, dash).trim());
                int end = Integer.parseInt(token.substring(dash + 1).trim());
                if (end < start) {
                    throw new IllegalArgumentException("prefer range " + token);
                }
                for (int shard = start; shard <= end; shard++) {
                    parsed.add(checkShard(shard, count));
                }
            } else {
                parsed.add(checkShard(Integer.parseInt(token), count));
            }
        }
        if (parsed.isEmpty()) {
            throw new IllegalArgumentException("workflow.shard.prefer is empty");
        }
        return Set.copyOf(parsed);
    }

    private static int checkShard(int shard, int count) {
        if (shard < 0 || shard >= count) {
            throw new IllegalArgumentException("prefer shard " + shard + " is outside 0.." + (count - 1));
        }
        return shard;
    }

    /**
     * Local memory of one lease. {@code leasedUntil} is the instant this
     * process last wrote, truncated to microseconds.
     *
     * @param epoch fencing token acquired or renewed
     * @param leasedUntil engine-clock deadline, exclusive
     */
    private record Owned(long epoch, Instant leasedUntil) {
    }

    /**
     * Result of one lease transaction, applied to the local map only after commit.
     *
     * @param won true when this process holds the shard
     * @param forget true when a stale local epoch must be dropped
     * @param epoch epoch now held; unused when {@code won} is false
     * @param leasedUntil new deadline; unused when {@code won} is false
     */
    private record Outcome(boolean won, boolean forget, long epoch, Instant leasedUntil) {

        static Outcome won(long epoch, Instant leasedUntil) {
            return new Outcome(true, false, epoch, leasedUntil);
        }

        /**
         * Drops a local epoch only when the map still has {@code expectedEpoch}.
         *
         * @param expectedEpoch epoch that lost the lease; negative drops nothing
         */
        static Outcome forget(long expectedEpoch) {
            return new Outcome(false, true, expectedEpoch, null);
        }

        /** Leaves the local map as it is. */
        static Outcome miss() {
            return new Outcome(false, false, 0, null);
        }
    }

    /**
     * Shard id plus the epoch a shutdown is allowed to release.
     *
     * @param shard shard id
     * @param owned local lease copied under the monitor
     */
    private record OwnedRelease(int shard, Owned owned) {
    }
}
