package io.javaoperatorsdk.operator.processing.event.source.polling;

import io.fabric8.kubernetes.api.model.HasMetadata;
import io.javaoperatorsdk.operator.api.reconciler.EventSourceContext;
import io.javaoperatorsdk.operator.processing.event.Event;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * {@link PerResourcePollingEventSource} extension for eventually consistent external APIs.
 *
 * <p>When a dependent resource creates or updates an external resource, JOSDK optimistically caches the returned
 * object via {@link #handleRecentResourceCreate} / {@link #handleRecentResourceUpdate}. If a {@code readyPostcondition}
 * fails immediately due to eventual consistency, the subsequent poll observes the same object that is already cached,
 * so the base event source sees no {@code equals()} diff and emits no event. This class tracks optimistically cached
 * resources until a real poll confirms them and emits a reconciliation event on that first confirming poll.
 *
 * <p>Compatible with both JOSDK 5.5.x and 5.6.0+: starting in JOSDK 5.6.0, when the first poll right after a create
 * returns an empty result (or right after an update still returns the previous state), JOSDK assumes eventual
 * consistency or a polling race condition and retains the optimistically cached write in the cache for that single
 * poll. Checking the raw polled {@code newlyPolledResources} instead of relying solely on
 * {@code currentlyCachedResources.equals(previouslyCachedResources)} ensures we neither emit prematurely on a stale
 * poll nor drop tracking before the next poll actually confirms it.
 */
public class EventuallyConsistentPerResourcePollingEventSource<R, P extends HasMetadata, ID>
        extends PerResourcePollingEventSource<R, P, ID> {

    private static final Logger log = LoggerFactory.getLogger(EventuallyConsistentPerResourcePollingEventSource.class);

    private final Map<ResourceID, Map<ID, R>> unconfirmedOptimisticallyCachedResources = new HashMap<>();

    public EventuallyConsistentPerResourcePollingEventSource(
            Class<R> resourceClass,
            EventSourceContext<P> context,
            PerResourcePollingConfiguration<R, P, ID> config) {
        super(resourceClass, context, config);
    }

    @Override
    public synchronized void handleRecentResourceCreate(ResourceID primaryID, R resource) {
        super.handleRecentResourceCreate(primaryID, resource);
        markUnconfirmedIfOptimisticallyCached(primaryID, resource);
    }

    @Override
    public synchronized void handleRecentResourceUpdate(ResourceID primaryID, R resource, R previousVersionOfResource) {
        super.handleRecentResourceUpdate(primaryID, resource, previousVersionOfResource);
        markUnconfirmedIfOptimisticallyCached(primaryID, resource);
    }

    @Override
    protected synchronized void handleDelete(ResourceID primaryID) {
        removeUnconfirmedResources(primaryID);
        super.handleDelete(primaryID);
    }

    @Override
    protected synchronized void handleDelete(ResourceID primaryID, Set<ID> resourceIDs) {
        if (!isRunning()) {
            return;
        }

        removeUnconfirmedResources(primaryID, resourceIDs);
        super.handleDelete(primaryID, resourceIDs);
    }

    @Override
    protected synchronized void handleResources(ResourceID primaryID, Set<R> newlyPolledResources, boolean propagateEvent) {
        if (!isRunning() || !propagateEvent || !hasUnconfirmedResources(primaryID)) {
            super.handleResources(primaryID, newlyPolledResources, propagateEvent);
            return;
        }

        handleUnconfirmedResources(primaryID, newlyPolledResources);
    }

    private void handleUnconfirmedResources(ResourceID primaryID, Set<R> newlyPolledResources) {
        Set<R> previouslyCachedResources = cachedResourcesFor(primaryID);
        super.handleResources(primaryID, newlyPolledResources, true);
        Set<R> currentlyCachedResources = cachedResourcesFor(primaryID);

        boolean atLeastOneResourceIsConfirmedByNewlyPolledResources = confirmPolledResources(primaryID, newlyPolledResources);
        unmarkResourcesNoLongerOptimisticallyCached(primaryID, currentlyCachedResources);

        boolean superDidNotAlreadyEmitEventDueToCacheChange = currentlyCachedResources.equals(previouslyCachedResources);
        if (atLeastOneResourceIsConfirmedByNewlyPolledResources && superDidNotAlreadyEmitEventDueToCacheChange) {
            log.debug("Emitting event for {} ({}) after polling confirmed previously unconfirmed eventually consistent resource(s)", primaryID, name());
            getEventHandler().handleEvent(new Event(primaryID));
        }
    }

    private void markUnconfirmedIfOptimisticallyCached(ResourceID primaryID, R resource) {
        if (superWouldSkipEventOnMatchingPoll(primaryID, resource)) {
            addUnconfirmedResource(primaryID, resource);
        }
    }

    private boolean superWouldSkipEventOnMatchingPoll(ResourceID primaryID, R resource) {
        return cachedResourcesFor(primaryID).contains(resource);
    }

    private boolean confirmPolledResources(ResourceID primaryID, Set<R> newlyPolledResources) {
        Set<ID> confirmedIds = unconfirmedResourceIdsMatching(primaryID, newlyPolledResources::contains);
        if (!confirmedIds.isEmpty()) {
            removeUnconfirmedResources(primaryID, confirmedIds);
        }
        return !confirmedIds.isEmpty();
    }

    private void unmarkResourcesNoLongerOptimisticallyCached(ResourceID primaryID, Set<R> currentlyCachedResources) {
        Predicate<R> superWouldNoLongerSkipEventOnMatchingPoll = Predicate.not(currentlyCachedResources::contains);
        Set<ID> evictedOrReplacedIds = unconfirmedResourceIdsMatching(primaryID, superWouldNoLongerSkipEventOnMatchingPoll);
        if (!evictedOrReplacedIds.isEmpty()) {
            removeUnconfirmedResources(primaryID, evictedOrReplacedIds);
        }
    }

    private boolean hasUnconfirmedResources(ResourceID primaryID) {
        return unconfirmedOptimisticallyCachedResources.containsKey(primaryID);
    }

    private Set<ID> unconfirmedResourceIdsMatching(ResourceID primaryID, Predicate<R> resourcePredicate) {
        return unconfirmedOptimisticallyCachedResources.getOrDefault(primaryID, Map.of()).entrySet().stream()
                .filter(entry -> resourcePredicate.test(entry.getValue()))
                .map(Map.Entry::getKey)
                .collect(Collectors.toSet());
    }

    private void addUnconfirmedResource(ResourceID primaryID, R resource) {
        ID resourceId = resourceIDMapper.idFor(resource);
        unconfirmedOptimisticallyCachedResources.computeIfAbsent(primaryID, r -> new HashMap<>()).put(resourceId, resource);
    }

    private void removeUnconfirmedResources(ResourceID primaryID) {
        unconfirmedOptimisticallyCachedResources.remove(primaryID);
    }

    private void removeUnconfirmedResources(ResourceID primaryID, Set<ID> resourceIDs) {
        unconfirmedOptimisticallyCachedResources.computeIfPresent(primaryID, (r, unconfirmed) -> {
            unconfirmed.keySet().removeAll(resourceIDs);
            return unconfirmed.isEmpty() ? null : unconfirmed;
        });
    }

}
