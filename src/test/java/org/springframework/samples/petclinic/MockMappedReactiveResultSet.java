package org.springframework.samples.petclinic;

import static org.mockito.Mockito.mock;

import com.datastax.dse.driver.api.mapper.reactive.MappedReactiveResultSet;
import com.datastax.oss.driver.api.core.cql.ColumnDefinitions;
import com.datastax.oss.driver.api.core.cql.ExecutionInfo;
import com.datastax.oss.driver.internal.core.cql.EmptyColumnDefinitions;

import edu.umd.cs.findbugs.annotations.NonNull;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/**
 * Mock implementation of a {@link MappedReactiveResultSet} (entity typed result set),
 * the companion of {@link MockReactiveResultSet} for the {@code @Select} mapper methods.
 */
public class MockMappedReactiveResultSet<EntityT> implements MappedReactiveResultSet<EntityT> {

  private final Publisher<EntityT> source;

  /** Empty result set (e.g. entity not found). */
  public MockMappedReactiveResultSet() {
    this.source = Flux.<EntityT>empty();
  }

  /** Result set yielding a single entity. */
  public MockMappedReactiveResultSet(EntityT row) {
    this.source = Flux.just(row);
  }

  /** {@inheritDoc} */
  @NonNull @Override
  public Publisher<? extends ColumnDefinitions> getColumnDefinitions() {
    return Flux.just(EmptyColumnDefinitions.INSTANCE);
  }

  /** {@inheritDoc} */
  @NonNull @Override
  public Publisher<? extends ExecutionInfo> getExecutionInfos() {
    return Mono.just(mock(ExecutionInfo.class));
  }

  /** {@inheritDoc} */
  @NonNull @Override
  public Publisher<Boolean> wasApplied() {
    return Mono.just(false);
  }

  /** {@inheritDoc} */
  @Override
  public void subscribe(Subscriber<? super EntityT> s) {
    source.subscribe(s);
  }
}
