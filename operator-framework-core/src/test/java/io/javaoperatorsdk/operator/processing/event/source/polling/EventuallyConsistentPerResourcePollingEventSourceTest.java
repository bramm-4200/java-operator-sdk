/*
 * Copyright Java Operator SDK Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *         http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.javaoperatorsdk.operator.processing.event.source.polling;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import io.javaoperatorsdk.operator.TestUtils;
import io.javaoperatorsdk.operator.api.reconciler.EventSourceContext;
import io.javaoperatorsdk.operator.processing.event.Event;
import io.javaoperatorsdk.operator.processing.event.EventHandler;
import io.javaoperatorsdk.operator.processing.event.ResourceID;
import io.javaoperatorsdk.operator.processing.event.source.AbstractEventSourceTestBase;
import io.javaoperatorsdk.operator.processing.event.source.IndexerResourceCache;
import io.javaoperatorsdk.operator.sample.simple.TestCustomResource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class EventuallyConsistentPerResourcePollingEventSourceTest
    extends AbstractEventSourceTestBase<
        EventuallyConsistentPerResourcePollingEventSource<
            EventuallyConsistentPerResourcePollingEventSourceTest.SampleResource,
            TestCustomResource,
            String>,
        EventHandler> {

  public static final int PERIOD = 150;
  private static final Set<SampleResource> STALE_POLLING_RESPONSE = Set.of();

  @SuppressWarnings("unchecked")
  private final PerResourcePollingEventSource.ResourceFetcher<SampleResource, TestCustomResource>
      supplier = mock(PerResourcePollingEventSource.ResourceFetcher.class);

  @SuppressWarnings("unchecked")
  private final IndexerResourceCache<TestCustomResource> resourceCache =
      mock(IndexerResourceCache.class);

  private final TestCustomResource testCustomResource = TestUtils.testCustomResource();
  private final ResourceID primaryId = ResourceID.fromResource(testCustomResource);

  @SuppressWarnings("unchecked")
  private final EventSourceContext<TestCustomResource> context = mock(EventSourceContext.class);

  private List<Event> emittedEvents;
  private String resourceId;

  @BeforeEach
  public void setup() {
    resourceId = RandomString.alphanumeric();
    emittedEvents = new ArrayList<>();

    when(resourceCache.get(any())).thenReturn(Optional.of(testCustomResource));
    when(supplier.fetchResources(any())).thenReturn(Set.of());
    when(context.getPrimaryCache()).thenReturn(resourceCache);

    setUpSource(
        new EventuallyConsistentPerResourcePollingEventSource<>(
            SampleResource.class,
            context,
            new PerResourcePollingConfigurationBuilder<SampleResource, TestCustomResource, String>(
                    supplier, Duration.ofMillis(PERIOD))
                .withResourceIDMapper(SampleResource::id)
                .build()),
        emittedEvents::add);
  }

  @Test
  void pollingAfterRecentCreateEmitsEventOnceWhenPolledResourceMatchesCache() {
    // Given create of new resource
    var created = new SampleResource(resourceId, RandomString.alphanumeric());
    source.handleRecentResourceCreate(primaryId, created);

    // When polling confirms the create
    source.handleResources(primaryId, Set.of(created), true);
    source.handleResources(
        primaryId,
        Set.of(created),
        true); // Don't emit a second event because response is unchanged

    // Then emit event once to reconcile
    assertThat(emittedEvents).containsExactly(new Event(primaryId));
  }

  @Test
  void pollingAfterRecentUpdateEmitsEventOnceWhenPolledResourceMatchesCache() {
    // Given update of resource
    var initial = new SampleResource(resourceId, RandomString.alphanumeric());
    var updated = new SampleResource(resourceId, RandomString.alphanumeric());
    source.handleResources(primaryId, Set.of(initial), false);
    source.handleRecentResourceUpdate(primaryId, updated, initial);

    // When polling confirms the update
    source.handleResources(primaryId, Set.of(updated), true);
    source.handleResources(primaryId, Set.of(updated), true);

    // Then emit event once to reconcile
    assertThat(emittedEvents).containsExactly(new Event(primaryId));
  }

  @Test
  void pollingAfterRecentCreateDoesNotEmitDuplicateEventWhenPolledResourceDiffersFromCache() {
    // Given create of new resource
    var created = new SampleResource(resourceId, RandomString.alphanumeric());
    var different = new SampleResource(resourceId, RandomString.alphanumeric());
    source.handleRecentResourceCreate(primaryId, created);

    // When polling returns a different state than cached
    source.handleResources(primaryId, Set.of(different), true);
    source.handleResources(primaryId, Set.of(different), true);

    // Then emit event once to reconcile
    assertThat(emittedEvents).containsExactly(new Event(primaryId));
  }

  @Test
  void pollingAfterRecentCreateEmitsSingleEventWhenPolledResultIsStillEmpty() {
    // Given create of new resource
    var created = new SampleResource(resourceId, RandomString.alphanumeric());
    source.handleRecentResourceCreate(primaryId, created);

    // When polling still returns empty
    source.handleResources(primaryId, STALE_POLLING_RESPONSE, true);
    source.handleResources(primaryId, STALE_POLLING_RESPONSE, true);

    // Then emit event once to reconcile
    assertThat(emittedEvents).containsExactly(new Event(primaryId));
  }

  @Test
  void pollingAfterRecentCreateAndStaleEmptyPollEmitsEventOnceWhenPolledResourceMatchesCache() {
    // Given create of new resource and not yet confirmed by polling
    var created = new SampleResource(resourceId, RandomString.alphanumeric());
    source.handleRecentResourceCreate(primaryId, created);
    source.handleResources(primaryId, STALE_POLLING_RESPONSE, true);

    emittedEvents.clear();

    // When subsequent polling confirms the create
    source.handleResources(primaryId, Set.of(created), true);
    source.handleResources(
        primaryId,
        Set.of(created),
        true); // Don't emit a second event because response is unchanged

    // Then emit event once to reconcile
    assertThat(emittedEvents).containsExactly(new Event(primaryId));
  }

  @Test
  void
      pollingAfterRecentUpdateAndStalePreviousStatePollEmitsEventOnceWhenPolledResourceMatchesCache() {
    // Given update of resource and not yet confirmed by polling
    var initial = new SampleResource(resourceId, RandomString.alphanumeric());
    var updated = new SampleResource(resourceId, RandomString.alphanumeric());
    source.handleResources(primaryId, Set.of(initial), false);
    source.handleRecentResourceUpdate(primaryId, updated, initial);

    var staleResponse = initial;
    source.handleResources(primaryId, Set.of(staleResponse), true);
    emittedEvents.clear();

    // When subsequent polling confirms the update
    source.handleResources(primaryId, Set.of(updated), true);
    source.handleResources(
        primaryId,
        Set.of(updated),
        true); // Don't emit a second event because response is unchanged

    // Then emit event once to reconcile
    assertThat(emittedEvents).containsExactly(new Event(primaryId));
  }

  @Test
  void pollingEmitsNoEventWhenResourceWasNotRecentlyCreatedOrUpdated() {
    // Given resource already loaded in cache without recent create or update
    var existing = new SampleResource(resourceId, RandomString.alphanumeric());
    source.handleResources(primaryId, Set.of(existing), false);

    // When polling returns the same resource
    source.handleResources(primaryId, Set.of(existing), true);

    // Then emit no event
    assertThat(emittedEvents).isEmpty();
  }

  @Test
  void handleDeleteClearsUnconfirmedTrackingForPrimary() {
    // Given create of new resource followed by delete of the primary
    var created = new SampleResource(resourceId, RandomString.alphanumeric());
    source.handleRecentResourceCreate(primaryId, created);
    source.handleDelete(primaryId);
    emittedEvents.clear();

    // When polling returns empty
    source.handleResources(primaryId, Set.of(), true);

    // Then emit no event
    assertThat(emittedEvents).isEmpty();
  }

  @Test
  void handleDeleteForSpecificResourceIdsClearsOnlyDeletedUnconfirmedResources() {
    // Given create of two resources followed by delete of only the first
    var first = new SampleResource(resourceId, RandomString.alphanumeric());
    var second = new SampleResource(RandomString.alphanumeric(), RandomString.alphanumeric());
    source.handleRecentResourceCreate(primaryId, first);
    source.handleRecentResourceCreate(primaryId, second);
    source.handleDelete(primaryId, Set.of(first.id()));
    emittedEvents.clear();

    // When polling confirms the remaining resource
    source.handleResources(primaryId, Set.of(second), true);

    // Then emit event once to reconcile
    assertThat(emittedEvents).containsExactly(new Event(primaryId));
  }

  record SampleResource(String id, String value) {}
}
